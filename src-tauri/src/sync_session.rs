//! Syncing between devices, the session: the conversation two paired devices have to bring each other up to date.
//! It is a state machine that knows nothing of the network: it is given the messages that arrive and hands back
//! the ones to send (the transport, which comes later, only has to carry them, as JSON, and close when `done()`).
//! It does not hold the database either: each call is given the connection, so that nothing stays locked while
//! the session waits for the other device.
//!
//! Both devices do the same, so there is no client and no server:
//! 1. each sends `Hello` (protocol, schema version, device id) and checks the other's: same protocol, same
//!    schema (otherwise «update the app on the other device»), not itself, and paired (`sync_peers`);
//! 2. each asks the other for what comes after the last thing it took from it (`Want`, with the cursor it saved);
//! 3. the other answers with a `Batch` (at most `LIMITS`, nothing the asker wrote itself); the asker applies it
//!    (`sync_apply::apply`, one transaction) and, while there is more, asks again from where the batch ended;
//! 4. it is done when each has received everything and served everything.
//!
//! Between 3 and the apply, the files a batch names that the receiver does not have are brought first (`Need` /
//! `File` / `Gone`, see `sync_files`): the rows of a batch are not applied until the files they point at are in.
//!
//! The cursor is saved after a batch is applied and **only when nothing it carried is left waiting for a row that
//! has not arrived** (otherwise a session cut off there would lose that row): a session that is cut off, or
//! fails, starts again where the last good batch ended, and what it repeats is harmless (applying is idempotent).
//! A row still waiting when the other device has nothing more to send is dropped and counted.
//!
//! Known limit: a cursor follows the order of *the other device's* list of changes, which only holds what that
//! device itself wrote or settled (what it applied from us keeps our stamp and is left out of what it sends us).
//! With a third device the rows it forwards from the other would be behind the cursor and never arrive: syncing
//! is for two devices (a pair) for now.

use crate::sync::{export_batch, Batch, Change, Cursor, LIMITS};
use crate::sync_apply::{apply, Peer};
use crate::sync_files::{self, Incoming, Progress, Served};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::path::PathBuf;

/// Changes with the protocol; the other device must speak the same.
pub(crate) const PROTOCOL: u32 = 1;
/// A session that goes on for more messages than this (200 changes each) is not honest: it is cut off.
const MAX_MESSAGES: u32 = 100_000;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Msg {
    Hello {
        protocol: u32,
        schema: i64,
        device: String,
    },
    /// «Send me what comes after this» (`None`: everything).
    Want {
        after: Option<Cursor>,
    },
    Batch(Batch),
    /// «Send me this attachment, from this byte on».
    Need {
        file: String,
        offset: u64,
    },
    /// A chunk of an attachment (`data` is base64) and the size of the whole file.
    File {
        file: String,
        offset: u64,
        total: u64,
        data: String,
    },
    /// «I have nothing more to ask»: the transport ends the connection when both have said it (a device that is
    /// done may still be asked for files).
    Bye,
    /// «I do not have it».
    Gone {
        file: String,
    },
}

/// What a session did, for the interface to tell.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Summary {
    pub applied: u32,
    /// Changes that were not newer than what this device has.
    pub older: u32,
    /// Changes that did not pass the checks of `sync_apply` (a healthy device sends none).
    pub rejected: u32,
    /// Changes that needed a row that never arrived.
    pub dropped: u32,
    /// Rows the other device did not send for being too big.
    pub oversized: u32,
    /// Texts of this device that lost and were kept as a page «… (conflicto)».
    pub conflicts: u32,
    /// Pages deleted here that came back because the other device changed them afterwards.
    pub revived: u32,
    /// Pages deleted here because they were deleted on the other device.
    pub removed: u32,
    /// Attachments brought from the other device.
    pub files: u32,
    /// Attachments the other device did not have either.
    pub files_missing: u32,
    /// Attachments left out for being bigger than an attachment may be, or past the limit per batch.
    pub files_refused: u32,
}

pub(crate) struct Session {
    me: String,
    schema: i64,
    /// The attachments folder.
    files: PathBuf,
    peer: Option<String>,
    /// Where the last good batch ended: saved in `sync_peers`.
    committed: Option<Cursor>,
    /// Where the stream has got to: what to ask for next (ahead of `committed` while rows are waiting).
    ahead: Option<Cursor>,
    waiting: Vec<Change>,
    /// What the other device has of ours: the cursor of its last `Want`.
    seen: Option<Cursor>,
    /// A `Want` is out and its `Batch` has not come: no other `Batch` is accepted.
    asked: bool,
    received_all: bool,
    served_all: bool,
    messages: u32,
    /// A batch received whose files are being brought; it is applied when they are all in.
    held: Option<Batch>,
    wanted: VecDeque<String>,
    incoming: Option<Incoming>,
    pub summary: Summary,
}

impl Session {
    pub fn new(conn: &Connection, files: PathBuf) -> Result<Self, String> {
        Ok(Session {
            me: crate::sync::device_id(conn).map_err(|e| format!("No se pudo sincronizar: {e}"))?,
            schema: conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .map_err(|e| format!("No se pudo sincronizar: {e}"))?,
            files,
            peer: None,
            committed: None,
            ahead: None,
            waiting: Vec::new(),
            seen: None,
            asked: false,
            received_all: false,
            served_all: false,
            messages: 0,
            held: None,
            wanted: VecDeque::new(),
            incoming: None,
            summary: Summary::default(),
        })
    }

    /// The first message, sent as soon as the connection is open (by both sides).
    pub fn hello(&self) -> Msg {
        Msg::Hello {
            protocol: PROTOCOL,
            schema: self.schema,
            device: self.me.clone(),
        }
    }

    /// Both sides have everything: close the connection.
    pub fn done(&self) -> bool {
        self.received_all && self.served_all
    }

    /// The device on the other end, once it has said hello and been accepted.
    pub fn peer(&self) -> Option<&str> {
        self.peer.as_deref()
    }

    fn save_cursor(&self, conn: &Connection, peer: &str) -> Result<(), String> {
        // a cursor that cannot be written is saved as none: the next session starts over, which costs time and nothing else
        let json = self.committed.as_ref().and_then(|c| serde_json::to_string(c).ok()).unwrap_or_default();
        conn.execute("UPDATE sync_peers SET received_cursor = ?1 WHERE id = ?2", [json, peer.to_string()])
            .map_err(|e| format!("No se pudo sincronizar: {e}"))?;
        Ok(())
    }

    /// Handles a message from the other device and returns the ones to send back. An error ends the session (the
    /// caller closes the connection): it is a message to show, and what was applied before it stays.
    pub fn receive(&mut self, conn: &Connection, msg: Msg) -> Result<Vec<Msg>, String> {
        self.messages += 1;
        if self.messages > MAX_MESSAGES {
            return Err("La sincronización se alargó demasiado y se cortó".to_string());
        }
        let Some(peer) = self.peer.clone() else {
            return self.accept(conn, msg);
        };
        match msg {
            Msg::Hello { .. } => Err("El otro aparato ha repetido el saludo".to_string()),
            Msg::Bye => Ok(vec![]),
            Msg::Want { after } => {
                self.seen = after.clone();
                let batch = export_batch(conn, after.as_ref(), LIMITS, Some(&peer)).map_err(|e| format!("No se pudo sincronizar: {e}"))?;
                self.served_all = !batch.more;
                Ok(vec![Msg::Batch(batch)])
            }
            Msg::Batch(batch) => {
                if !self.asked {
                    return Err("El otro aparato ha mandado cambios que no se le habían pedido".to_string());
                }
                if batch.changes.len() > LIMITS.rows {
                    return Err("El otro aparato ha mandado un lote demasiado grande".to_string());
                }
                self.asked = false;
                self.summary.oversized += batch.oversized;
                let (wanted, skipped) = sync_files::missing(&self.files, &batch.changes);
                self.summary.files_refused += skipped;
                self.wanted = wanted.into();
                self.held = Some(batch);
                self.next_file(conn, &peer)
            }
            Msg::Need { file, offset } => Ok(vec![match sync_files::serve(&self.files, &file, offset)? {
                Served::Chunk { total, data } => Msg::File {
                    file,
                    offset,
                    total,
                    data: sync_files::encode(&data),
                },
                Served::Gone => Msg::Gone { file },
            }]),
            Msg::File { file, offset, total, data } => {
                let Some(incoming) = self.incoming.as_mut().filter(|i| i.name == file) else {
                    return Err("El otro aparato ha mandado un archivo que no se le había pedido".to_string());
                };
                match incoming.push(offset, total, &sync_files::decode(&data)?)? {
                    Progress::More => Ok(vec![Msg::Need { file, offset: incoming.offset() }]),
                    done => {
                        self.incoming = None;
                        match done {
                            Progress::Done => self.summary.files += 1,
                            _ => self.summary.files_refused += 1,
                        }
                        self.next_file(conn, &peer)
                    }
                }
            }
            Msg::Gone { file } => {
                if self.incoming.as_ref().is_none_or(|i| i.name != file) {
                    return Err("El otro aparato ha mandado un archivo que no se le había pedido".to_string());
                }
                self.incoming = None;
                self.summary.files_missing += 1;
                self.next_file(conn, &peer)
            }
        }
    }

    /// Asks for the next file the held batch needs; when there is none left, applies the batch.
    fn next_file(&mut self, conn: &Connection, peer: &str) -> Result<Vec<Msg>, String> {
        if let Some(file) = self.wanted.pop_front() {
            self.incoming = Some(Incoming::new(&self.files, &file)?);
            return Ok(vec![Msg::Need { file, offset: 0 }]);
        }
        match self.held.take() {
            Some(batch) => self.settle(conn, peer, batch),
            None => Ok(vec![]),
        }
    }

    /// Applies a batch (its files are in) and says what to do next.
    fn settle(&mut self, conn: &Connection, peer: &str, batch: Batch) -> Result<Vec<Msg>, String> {
        let mut changes = std::mem::take(&mut self.waiting);
        changes.extend(batch.changes);
        let report = apply(
            conn,
            changes,
            Some(&Peer {
                device: peer,
                seen: self.seen.as_ref(),
            }),
        )
        .map_err(|e| format!("No se pudo sincronizar: {e}"))?;
        self.summary.applied += report.applied;
        self.summary.older += report.older;
        self.summary.rejected += report.rejected;
        self.summary.conflicts += report.conflicts;
        self.summary.revived += report.revived;
        self.summary.removed += report.removed;
        self.waiting = report.pending;
        self.ahead = batch.next.or(self.ahead.take());
        if batch.more {
            if self.waiting.is_empty() {
                self.committed = self.ahead.clone();
                self.save_cursor(conn, peer)?;
            }
            self.asked = true;
            return Ok(vec![Msg::Want { after: self.ahead.clone() }]);
        }
        // the end of what the other device has: a row still waiting for another will not be helped by more
        self.summary.dropped += u32::try_from(self.waiting.len()).unwrap_or(u32::MAX);
        self.waiting.clear();
        self.committed = self.ahead.clone();
        self.save_cursor(conn, peer)?;
        self.received_all = true;
        Ok(vec![])
    }

    /// The first message must be the hello of a device we know.
    fn accept(&mut self, conn: &Connection, msg: Msg) -> Result<Vec<Msg>, String> {
        let Msg::Hello { protocol, schema, device } = msg else {
            return Err("El otro aparato no ha empezado con el saludo".to_string());
        };
        if protocol != PROTOCOL || schema != self.schema {
            return Err("Los dos aparatos necesitan la misma versión de la app: actualiza la del que la tenga más antigua".to_string());
        }
        if device == self.me {
            return Err("Se ha conectado el propio aparato".to_string());
        }
        let cursor: Option<String> = conn
            .query_row("SELECT received_cursor FROM sync_peers WHERE id = ?1", [&device], |r| r.get(0))
            .optional()
            .map_err(|e| format!("No se pudo sincronizar: {e}"))?;
        let Some(cursor) = cursor else {
            return Err("Ese aparato no está emparejado".to_string());
        };
        // a cursor that does not read (an older version wrote it) is a fresh start: it costs time, nothing else
        self.committed = serde_json::from_str(&cursor).ok();
        self.ahead = self.committed.clone();
        self.peer = Some(device);
        self.asked = true;
        Ok(vec![Msg::Want { after: self.committed.clone() }])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::{export_batch, install_capture};
    use crate::{boards, calendar, databases, db, tasks};
    use serde_json::{json, Value};
    use std::collections::VecDeque;

    /// A session whose attachments folder is somewhere that does not exist (until a file arrives).
    fn session(conn: &Connection) -> Result<Session, String> {
        Session::new(conn, scratch())
    }

    fn scratch() -> PathBuf {
        std::env::temp_dir().join(format!("albaro-sync-{}", uuid::Uuid::new_v4()))
    }

    fn device() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        db::harden(&conn).unwrap();
        db::run_migrations(&conn).unwrap();
        install_capture(&conn).unwrap();
        conn
    }

    /// Each device knows the other (what pairing will do).
    fn pair(a: &Connection, b: &Connection) {
        for (me, other) in [(a, b), (b, a)] {
            let id = crate::sync::device_id(other).unwrap();
            me.execute("INSERT INTO sync_peers (id, name, public_key) VALUES (?1, 'otro', ?1)", [id]).unwrap();
        }
    }

    fn export_all(conn: &Connection) -> Vec<Change> {
        let (mut all, mut after): (Vec<Change>, Option<Cursor>) = (vec![], None);
        loop {
            let batch = export_batch(conn, after.as_ref(), LIMITS, None).unwrap();
            after = batch.next.clone().or(after);
            all.extend(batch.changes);
            if !batch.more {
                return all;
            }
        }
    }

    /// The session handles the next text of its inbox, if there is one (what it answers goes to the other's).
    fn step(session: &mut Session, conn: &Connection, inbox: &mut VecDeque<String>, outbox: &mut VecDeque<String>) -> Result<bool, String> {
        let Some(text) = inbox.pop_front() else { return Ok(false) };
        let msg: Msg = serde_json::from_str(&text).unwrap();
        for reply in session.receive(conn, msg)? {
            outbox.push_back(serde_json::to_string(&reply).unwrap());
        }
        Ok(true)
    }

    /// Two sessions talking through two queues of JSON texts (as the network will carry them), `cut` messages
    /// in all and then the connection drops (`None`: until both are done). Returns whether both finished.
    fn talk(a: &Connection, b: &Connection, cut: Option<usize>) -> Result<(bool, Summary, Summary), String> {
        talk_in((a, scratch()), (b, scratch()), cut)
    }

    /// The same with the attachments folder of each device.
    fn talk_in(a: (&Connection, PathBuf), b: (&Connection, PathBuf), cut: Option<usize>) -> Result<(bool, Summary, Summary), String> {
        let ((a, dir_a), (b, dir_b)) = (a, b);
        let (mut sa, mut sb) = (Session::new(a, dir_a)?, Session::new(b, dir_b)?);
        let mut to_a: VecDeque<String> = VecDeque::from([serde_json::to_string(&sb.hello()).unwrap()]);
        let mut to_b: VecDeque<String> = VecDeque::from([serde_json::to_string(&sa.hello()).unwrap()]);
        let mut carried = 0;
        loop {
            if sa.done() && sb.done() {
                return Ok((true, sa.summary, sb.summary));
            }
            if cut.is_some_and(|c| carried >= c) {
                return Ok((false, sa.summary, sb.summary));
            }
            // alternate, so that the two are interleaved the way a network would
            let moved_a = step(&mut sa, a, &mut to_a, &mut to_b)?;
            let moved_b = step(&mut sb, b, &mut to_b, &mut to_a)?;
            carried += usize::from(moved_a) + usize::from(moved_b);
            let moved = moved_a || moved_b;
            assert!(moved, "both wait for the other");
        }
    }

    fn dump(conn: &Connection) -> String {
        let mut out = String::new();
        for change in export_all(conn) {
            out += &format!(
                "{} {} {} {} {}\n",
                change.tbl,
                change.key,
                change.hlc,
                change.deleted,
                change.row.map_or(String::new(), |r| Value::from(r).to_string())
            );
        }
        out
    }

    fn check_whole(conn: &Connection) {
        assert_eq!(conn.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
        assert_eq!(conn.query_row("PRAGMA foreign_key_check", [], |_| Ok(())).optional().unwrap(), None);
    }

    /// Sessions until the two are the same (what a session settles, like the tombstones of a cascade, is stamped
    /// anew and goes back in the next one: two or three are enough), then one more that must change nothing.
    fn sync(a: &Connection, b: &Connection) {
        let mut rounds = 0;
        while dump(a) != dump(b) {
            rounds += 1;
            assert!(rounds <= 4, "they do not converge:\n{}\n---\n{}", dump(a), dump(b));
            let (done, ..) = talk(a, b, None).unwrap();
            assert!(done);
        }
        let (_, sa, sb) = talk(a, b, None).unwrap();
        assert_eq!(
            (sa.applied, sa.rejected, sa.dropped, sb.applied, sb.rejected, sb.dropped),
            (0, 0, 0, 0, 0, 0),
            "{sa:?} {sb:?}"
        );
        assert_eq!(dump(a), dump(b));
        check_whole(a);
        check_whole(b);
    }

    fn doc(text: &str) -> Value {
        json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": text}]}]})
    }

    /// A little of everything, on one device.
    fn populate(conn: &Connection) {
        let page = db::create_page(conn, None).unwrap();
        db::save_page_content(conn, &page.id, &doc("una frase larga de corrido")).unwrap();
        db::create_page(conn, Some(&page.id)).unwrap();
        let database = databases::create_database_page(conn).unwrap();
        let database_id = database.own_database_id.clone().unwrap();
        let number = databases::add_property(conn, &database_id, "N", "number", &json!({})).unwrap();
        let row = databases::create_row(conn, &database_id).unwrap();
        databases::set_value(conn, &row.id, &number.id, &json!(5)).unwrap();
        let task = tasks::add_task(conn, "Comprar pan").unwrap();
        let board = boards::create_board(conn, "Casa").unwrap();
        boards::add_card(conn, &board.lists[0].id, &task.id, None).unwrap();
    }

    #[test]
    fn a_device_that_has_everything_brings_a_new_one_up_to_date_and_the_cursor_is_kept() {
        let (a, b) = (device(), device());
        pair(&a, &b);
        populate(&a);
        let (done, sa, sb) = talk(&a, &b, None).unwrap();
        assert!(done);
        assert_eq!((sa.applied, sb.rejected, sb.dropped), (0, 0, 0));
        assert!(sb.applied > 20, "{sb:?}");
        sync(&a, &b);
        // b's list holds only what a wrote: nothing of it goes back (the echo is left out)
        let (_, back, _) = talk(&a, &b, None).unwrap();
        assert_eq!((back.applied, back.older), (0, 0), "nothing travels back to where it came from");
        // the cursor is where the stream ended, and it is in the table
        let saved: String = b.query_row("SELECT received_cursor FROM sync_peers", [], |r| r.get(0)).unwrap();
        assert!(serde_json::from_str::<Cursor>(&saved).is_ok(), "{saved}");
    }

    #[test]
    fn a_session_refuses_what_it_should() {
        let (a, b, c) = (device(), device(), device());
        pair(&a, &b);
        let hello = |conn: &Connection| session(conn).unwrap().hello();
        let mut sa = session(&a).unwrap();
        // a stranger (not paired)
        assert_eq!(sa.receive(&a, hello(&c)).unwrap_err(), "Ese aparato no está emparejado");
        // the same device
        let mut sa = session(&a).unwrap();
        assert!(sa.receive(&a, hello(&a)).is_err());
        // another version of the protocol or of the schema
        for (protocol, schema) in [(PROTOCOL + 1, 24), (PROTOCOL, 23)] {
            let mut sa = session(&a).unwrap();
            let device = crate::sync::device_id(&b).unwrap();
            let err = sa.receive(&a, Msg::Hello { protocol, schema, device }).unwrap_err();
            assert!(err.contains("misma versión"), "{err}");
        }
        // anything before the hello, a second hello, changes nobody asked for, a batch that is too big
        let mut sa = session(&a).unwrap();
        assert!(sa.receive(&a, Msg::Want { after: None }).is_err());
        let mut sa = session(&a).unwrap();
        sa.receive(&a, hello(&b)).unwrap();
        assert!(sa.receive(&a, hello(&b)).is_err());
        sa.receive(&a, Msg::Batch(Batch::default())).unwrap(); // the one it asked for
        assert!(sa.receive(&a, Msg::Batch(Batch::default())).is_err(), "it asked once");
        let mut sa = session(&a).unwrap();
        sa.receive(&a, hello(&b)).unwrap();
        let change = Change {
            tbl: "pages".into(),
            key: "[]".into(),
            hlc: String::new(),
            deleted: true,
            row: None,
        };
        let big = Batch {
            changes: vec![change; LIMITS.rows + 1],
            ..Batch::default()
        };
        assert!(sa.receive(&a, Msg::Batch(big)).is_err());
        // a peer that never stops is cut off
        let mut sa = session(&a).unwrap();
        sa.receive(&a, hello(&b)).unwrap();
        sa.messages = MAX_MESSAGES - 1;
        sa.receive(&a, Msg::Want { after: None }).unwrap();
        assert!(sa.receive(&a, Msg::Want { after: None }).unwrap_err().contains("demasiado"));
    }

    fn texts(conn: &Connection) -> Vec<String> {
        let mut all: Vec<String> = conn
            .prepare("SELECT content FROM blocks WHERE type = 'doc'")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|c| c.unwrap())
            .filter(|c| c.contains("«"))
            .collect();
        all.sort();
        all
    }

    /// The summary says what the sync decided for the person, on the device it happened on: a text that lost and was
    /// kept as a copy, a page deleted here that came back, a page that went because it was deleted on the other.
    #[test]
    fn the_summary_counts_what_was_decided_for_the_person() {
        let (a, b) = (device(), device());
        pair(&a, &b);
        let (kept, edited, deleted) = (
            db::create_page(&a, None).unwrap().id,
            db::create_page(&a, None).unwrap().id,
            db::create_page(&a, None).unwrap().id,
        );
        sync(&a, &b);
        let count = |s: &Summary| (s.conflicts, s.revived, s.removed);

        // a text written on both: a's loses, and only a makes the copy
        db::save_page_content(&a, &kept, &doc("«de a»")).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        db::save_page_content(&b, &kept, &doc("«de b»")).unwrap();
        let (_, sa, sb) = talk(&a, &b, None).unwrap();
        assert_eq!((count(&sa), count(&sb)), ((1, 0, 0), (0, 0, 0)), "{sa:?} {sb:?}");

        // a deletes a page and b changes the page itself (its icon) afterwards: it comes back on a (the later
        // action wins), b loses nothing. (A text written under a deleted page does not bring it back: see `removed`.)
        db::delete_page(&a, &edited).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        db::set_page_icon(&b, &edited, Some("📌")).unwrap();
        let (_, sa, sb) = talk(&a, &b, None).unwrap();
        assert_eq!((count(&sa), count(&sb)), ((0, 1, 0), (0, 0, 0)), "{sa:?} {sb:?}");

        // a deletes a page nobody touched: it goes from b, which is told
        db::delete_page(&a, &deleted).unwrap();
        let (_, sa, sb) = talk(&a, &b, None).unwrap();
        assert_eq!((count(&sa), count(&sb)), ((0, 0, 0), (0, 0, 1)), "{sa:?} {sb:?}");
        // and nothing is told twice
        let (_, sa, sb) = talk(&a, &b, None).unwrap();
        assert_eq!((count(&sa), count(&sb)), ((0, 0, 0), (0, 0, 0)));
    }

    /// The same text edited on both devices before they met: the later one stays on both, and the one it
    /// overwrote is kept as a page «… (conflicto)» on both, once. Editing what the other device sent is not a conflict.
    #[test]
    fn a_text_edited_on_both_devices_keeps_the_later_one_and_the_other_as_a_copy() {
        let (a, b) = (device(), device());
        pair(&a, &b);
        let page = db::create_page(&a, None).unwrap().id;
        sync(&a, &b);

        db::save_page_content(&a, &page, &doc("«de a»")).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        db::save_page_content(&b, &page, &doc("«de b»")).unwrap();
        sync(&a, &b);
        for conn in [&a, &b] {
            assert_eq!(db::get_page_content(conn, &page).unwrap().unwrap(), doc("«de b»"), "the later text stays");
            let copies: Vec<String> = conn
                .prepare("SELECT p.id FROM pages p JOIN blocks b ON b.page_id = p.id WHERE b.content LIKE '%«de a»%'")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert_eq!(copies.len(), 1, "one copy of the text that lost: {copies:?}");
            assert_ne!(copies[0], page);
            let name = db::derive_page_title(conn, &copies[0]).unwrap();
            assert!(name.ends_with("(conflicto)"), "{name}");
        }
        assert_eq!(texts(&a), texts(&b));

        // nothing more is a conflict where one device goes on from what the other had
        let pages = |c: &Connection| c.query_row("SELECT COUNT(*) FROM pages", [], |r| r.get::<_, i64>(0)).unwrap();
        // the same text typed on both devices is not a conflict either
        db::save_page_content(&a, &page, &doc("«igual»")).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        db::save_page_content(&b, &page, &doc("«igual»")).unwrap();
        sync(&a, &b);
        assert_eq!((pages(&a), pages(&b)), (2, 2), "an identical text is not kept twice");
        // (1) a writes, they meet, b writes on top of it: a's text was seen
        std::thread::sleep(std::time::Duration::from_millis(5));
        db::save_page_content(&a, &page, &doc("«a otra vez»")).unwrap();
        talk(&a, &b, None).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        db::save_page_content(&b, &page, &doc("«b encima»")).unwrap();
        talk(&a, &b, None).unwrap();
        // (2) b writes twice with one session in between: what a has is b's own, and a's list may not say it has been seen
        for text in ["«b uno»", "«b dos»"] {
            std::thread::sleep(std::time::Duration::from_millis(5));
            db::save_page_content(&b, &page, &doc(text)).unwrap();
            talk(&a, &b, None).unwrap();
        }
        sync(&a, &b);
        assert_eq!((pages(&a), pages(&b)), (2, 2), "no copy was made");
        assert_eq!(db::get_page_content(&a, &page).unwrap().unwrap(), doc("«b dos»"));
    }

    // ------------------------------------------------------------ attachments

    fn bytes(len: usize, seed: u8) -> Vec<u8> {
        (0..len).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
    }

    fn image_doc(file: &str) -> Value {
        json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "una frase larga de corrido"}]}, {"type": "image", "attrs": {"file": file}}]})
    }

    /// Each device with its own attachments folder; they are removed when it is dropped.
    struct Dirs(PathBuf, PathBuf);
    impl Dirs {
        fn new() -> Self {
            Dirs(scratch(), scratch())
        }
    }
    impl Drop for Dirs {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
            let _ = std::fs::remove_dir_all(&self.1);
        }
    }

    fn leftovers(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .map(|d| d.flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect())
            .unwrap_or_default();
        names.sort();
        names
    }

    /// An image in a page text, a cover and a synced block made on one device are on the other afterwards, whole
    /// (the big one in several chunks) and before the rows that name them; a second session brings nothing.
    #[test]
    fn the_files_a_batch_names_arrive_before_its_rows() {
        let (a, b, dirs) = (device(), device(), Dirs::new());
        pair(&a, &b);
        let big = bytes(sync_files::CHUNK * 2 + 1000, 7);
        let small = crate::attachments::store_bytes(&dirs.0, &bytes(10, 1), "png").unwrap();
        let large = crate::attachments::store_bytes(&dirs.0, &big, "mp4").unwrap();
        let empty = crate::attachments::store_bytes(&dirs.0, &[], "txt").unwrap();
        let page = db::create_page(&a, None).unwrap().id;
        db::save_page_content(&a, &page, &image_doc(&large.file)).unwrap();
        let other = db::create_page(&a, None).unwrap().id;
        db::set_page_cover(&a, &other, Some(&format!("image:{}", small.file))).unwrap();
        let synced = uuid::Uuid::new_v4().to_string();
        db::save_synced_block(&a, &synced, &json!({"type": "doc", "content": [{"type": "image", "attrs": {"file": empty.file}}]})).unwrap();

        let (done, sa, sb) = talk_in((&a, dirs.0.clone()), (&b, dirs.1.clone()), None).unwrap();
        assert!(done);
        assert_eq!((sb.files, sb.files_missing, sb.files_refused, sb.rejected, sb.dropped), (3, 0, 0, 0, 0), "{sb:?}");
        assert_eq!(sa.files, 0);
        assert_eq!(std::fs::read(dirs.1.join(&large.file)).unwrap(), big);
        assert_eq!(std::fs::read(dirs.1.join(&small.file)).unwrap(), bytes(10, 1));
        assert!(dirs.1.join(&empty.file).is_file());
        assert_eq!(leftovers(&dirs.1).len(), 3, "no temp files: {:?}", leftovers(&dirs.1));
        assert_eq!(db::get_page_content(&b, &page).unwrap().unwrap(), image_doc(&large.file));
        // everything is there: a second session asks for nothing
        let (_, _, sb) = talk_in((&a, dirs.0.clone()), (&b, dirs.1.clone()), None).unwrap();
        assert_eq!((sb.files, sb.applied), (0, 0));
        sync(&a, &b);
    }

    /// A file the other device does not have is counted and the rows still arrive; one that is bigger than an
    /// attachment may be is refused and kept out.
    #[test]
    fn a_file_that_is_gone_or_too_big_does_not_stop_the_rows() {
        let (a, b, dirs) = (device(), device(), Dirs::new());
        pair(&a, &b);
        let gone = format!("{}.png", uuid::Uuid::new_v4());
        let page = db::create_page(&a, None).unwrap().id;
        db::save_page_content(&a, &page, &image_doc(&gone)).unwrap();
        let (done, _, sb) = talk_in((&a, dirs.0.clone()), (&b, dirs.1.clone()), None).unwrap();
        assert!(done);
        assert_eq!((sb.files, sb.files_missing, sb.rejected), (0, 1, 0), "{sb:?}");
        assert_eq!(db::get_page_content(&b, &page).unwrap().unwrap(), image_doc(&gone), "the text arrived anyway");
        assert!(leftovers(&dirs.1).is_empty(), "{:?}", leftovers(&dirs.1));

        // driven by hand, with two new devices: the other one says the file is over the limit
        let (a, b) = (device(), device());
        pair(&a, &b);
        let mut sb = Session::new(&b, dirs.1.clone()).unwrap();
        let name = format!("{}.bin", uuid::Uuid::new_v4());
        let page = db::create_page(&a, None).unwrap().id;
        db::save_page_content(&a, &page, &image_doc(&name)).unwrap();
        let a_id = crate::sync::device_id(&a).unwrap();
        sb.receive(
            &b,
            Msg::Hello {
                protocol: PROTOCOL,
                schema: sb.schema,
                device: a_id,
            },
        )
        .unwrap();
        let batch = export_batch(&a, None, LIMITS, None).unwrap();
        let reply = sb.receive(&b, Msg::Batch(batch)).unwrap();
        assert!(matches!(&reply[..], [Msg::Need { file, offset: 0 }] if *file == name), "{reply:?}");
        let over = Msg::File {
            file: name.clone(),
            offset: 0,
            total: crate::attachments::MAX_ATTACHMENT_BYTES + 1,
            data: String::new(),
        };
        sb.receive(&b, over).unwrap();
        assert_eq!((sb.summary.files, sb.summary.files_refused), (0, 1));
        assert!(!dirs.1.join(&name).exists());
        assert!(leftovers(&dirs.1).is_empty(), "{:?}", leftovers(&dirs.1));
    }

    /// The device that serves files and the one that asks for them each refuse what they should.
    #[test]
    fn files_are_only_asked_for_and_given_by_name() {
        let (a, b, dirs) = (device(), device(), Dirs::new());
        pair(&a, &b);
        std::fs::create_dir_all(&dirs.0).unwrap();
        std::fs::write(dirs.0.join("secreto.txt"), "no").unwrap();
        let b_id = crate::sync::device_id(&b).unwrap();
        let a_id = crate::sync::device_id(&a).unwrap();
        // not before the hello
        let mut sa = Session::new(&a, dirs.0.clone()).unwrap();
        assert!(sa.receive(&a, Msg::Need { file: "x.png".into(), offset: 0 }).is_err());
        let mut sa = Session::new(&a, dirs.0.clone()).unwrap();
        let schema = sa.schema;
        sa.receive(
            &a,
            Msg::Hello {
                protocol: PROTOCOL,
                schema,
                device: b_id,
            },
        )
        .unwrap();
        for bad in ["secreto.txt", "../secreto.txt", "..\\secreto.txt", "C:/x.png", "/etc/passwd", ""] {
            let err = sa.receive(&a, Msg::Need { file: bad.into(), offset: 0 }).unwrap_err();
            assert!(err.contains("nombre no válido"), "{bad}: {err}");
        }
        // a well-formed name this device does not have: «gone»
        let name = format!("{}.png", uuid::Uuid::new_v4());
        let reply = sa.receive(&a, Msg::Need { file: name.clone(), offset: 0 }).unwrap();
        assert_eq!(reply, vec![Msg::Gone { file: name }]);
        // past the end of a file
        let info = crate::attachments::store_bytes(&dirs.0, b"abcd", "txt").unwrap();
        assert!(sa
            .receive(
                &a,
                Msg::Need {
                    file: info.file.clone(),
                    offset: 5
                }
            )
            .is_err());
        let reply = sa
            .receive(
                &a,
                Msg::Need {
                    file: info.file.clone(),
                    offset: 4,
                },
            )
            .unwrap();
        assert!(matches!(reply[..], [Msg::File { total: 4, .. }]));

        // a file nobody asked for, or not the one being brought, or out of order, or a chunk that is too big
        let mut sb = Session::new(&b, dirs.1.clone()).unwrap();
        sb.receive(
            &b,
            Msg::Hello {
                protocol: PROTOCOL,
                schema,
                device: a_id,
            },
        )
        .unwrap();
        let chunk = |file: &str, offset: u64, total: u64, data: &[u8]| Msg::File {
            file: file.into(),
            offset,
            total,
            data: sync_files::encode(data),
        };
        assert!(sb.receive(&b, chunk(&info.file, 0, 4, b"abcd")).is_err(), "nothing was asked for");
        assert!(sb.receive(&b, Msg::Gone { file: info.file.clone() }).is_err());
        let page = db::create_page(&a, None).unwrap().id;
        db::save_page_content(&a, &page, &image_doc(&info.file)).unwrap();
        let batch = export_batch(&a, None, LIMITS, None).unwrap();
        sb.receive(&b, Msg::Batch(batch)).unwrap();
        let other = format!("{}.png", uuid::Uuid::new_v4());
        assert!(sb.receive(&b, chunk(&other, 0, 4, b"abcd")).is_err(), "not the one being brought");
        assert!(sb.receive(&b, chunk(&info.file, 2, 4, b"cd")).is_err(), "out of order");
        assert!(sb.receive(&b, chunk(&info.file, 0, 2, b"abcd")).is_err(), "more than the size");
        assert!(sb.receive(&b, chunk(&info.file, 0, 4, b"")).is_err(), "no progress");
        let big = vec![0; sync_files::CHUNK + 1];
        assert!(sb.receive(&b, chunk(&info.file, 0, 1 << 20, &big)).is_err(), "a chunk over the limit");
        let not_base64 = Msg::File {
            file: info.file.clone(),
            offset: 0,
            total: 4,
            data: "no es base64!".into(),
        };
        assert!(sb.receive(&b, not_base64).is_err());
        drop(sb);
        assert!(leftovers(&dirs.1).iter().all(|n| !n.starts_with(".tmp-")), "{:?}", leftovers(&dirs.1));
    }

    /// A connection that drops while a file is coming leaves no half file and no temp file, the rows are not
    /// applied (the cursor stays), and the next session brings it all.
    #[test]
    fn a_session_cut_in_the_middle_of_a_file_leaves_nothing_and_resumes() {
        let (a, b, dirs) = (device(), device(), Dirs::new());
        pair(&a, &b);
        let big = bytes(sync_files::CHUNK * 3, 3);
        let info = crate::attachments::store_bytes(&dirs.0, &big, "mp4").unwrap();
        let page = db::create_page(&a, None).unwrap().id;
        db::save_page_content(&a, &page, &image_doc(&info.file)).unwrap();
        // every cut point, from the greeting to the end
        let mut cuts = 0;
        for cut in 0..30 {
            let (done, ..) = talk_in((&a, dirs.0.clone()), (&b, dirs.1.clone()), Some(cut)).unwrap();
            if done {
                break;
            }
            cuts += 1;
            let here = dirs.1.join(&info.file);
            assert!(!here.exists() || std::fs::read(&here).unwrap() == big, "a name that exists is a whole file");
            assert!(leftovers(&dirs.1).iter().all(|n| !n.starts_with(".tmp-")), "cut {cut}: {:?}", leftovers(&dirs.1));
            if !here.exists() {
                assert_eq!(db::get_page_content(&b, &page).unwrap(), None, "cut {cut}: the text must wait for its file");
            }
        }
        assert!(cuts > 8, "the file came in chunks: {cuts}");
        let (done, ..) = talk_in((&a, dirs.0.clone()), (&b, dirs.1.clone()), None).unwrap();
        assert!(done);
        assert_eq!(std::fs::read(dirs.1.join(&info.file)).unwrap(), big);
        assert_eq!(db::get_page_content(&b, &page).unwrap().unwrap(), image_doc(&info.file));
    }

    /// A tiny generator, so that a seed gives the same run (the stamps still depend on the clock).
    struct Rng(u64);
    impl Rng {
        fn next(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            usize::try_from(self.0 % n as u64).unwrap()
        }
    }

    fn pick(conn: &Connection, rng: &mut Rng, sql: &str) -> Option<String> {
        let all: Vec<String> = conn.prepare(sql).unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        (!all.is_empty()).then(|| all[rng.next(all.len())].clone())
    }

    /// One thing a person could do on this device.
    fn act(conn: &Connection, rng: &mut Rng, step: usize) {
        let page = |rng: &mut Rng| pick(conn, rng, "SELECT id FROM pages WHERE kind = 'page' AND database_id IS NULL ORDER BY rowid");
        match rng.next(11) {
            0 | 1 => {
                let parent = if rng.next(2) == 0 { page(rng) } else { None };
                db::create_page(conn, parent.as_deref()).unwrap();
            }
            2 => {
                if let Some(id) = page(rng) {
                    db::rename_page(conn, &id, &format!("título {step}")).unwrap();
                }
            }
            3 | 4 => {
                if let Some(id) = page(rng) {
                    db::save_page_content(conn, &id, &doc(&format!("texto {step} con una frase larga de corrido"))).unwrap();
                }
            }
            5 => {
                if let Some(id) = page(rng) {
                    db::delete_page(conn, &id).unwrap();
                }
            }
            6 => {
                // a move, unless it would put a page inside itself
                if let (Some(id), Some(parent)) = (page(rng), page(rng)) {
                    let inside: bool = conn
                        .query_row(
                            "WITH RECURSIVE down(id) AS (SELECT ?1 UNION SELECT p.id FROM pages p JOIN down ON p.parent_id = down.id) SELECT EXISTS (SELECT 1 FROM down WHERE id = ?2)",
                            [&id, &parent],
                            |r| r.get(0),
                        )
                        .unwrap();
                    if !inside {
                        conn.execute("UPDATE pages SET parent_id = ?2 WHERE id = ?1", [&id, &parent]).unwrap();
                    }
                }
            }
            7 => {
                tasks::add_task(conn, &format!("tarea {step}")).unwrap();
            }
            8 => {
                let database = match pick(conn, rng, "SELECT id FROM databases WHERE role IS NULL ORDER BY rowid") {
                    Some(id) => id,
                    None => databases::create_database_page(conn).unwrap().own_database_id.unwrap(),
                };
                let number = match pick(conn, rng, &format!("SELECT id FROM properties WHERE database_id = '{database}' AND type = 'number'")) {
                    Some(id) => id,
                    None => databases::add_property(conn, &database, "N", "number", &json!({})).unwrap().id,
                };
                let row = match pick(conn, rng, &format!("SELECT id FROM pages WHERE database_id = '{database}' ORDER BY rowid")) {
                    Some(id) if rng.next(2) == 0 => id,
                    _ => databases::create_row(conn, &database).unwrap().id,
                };
                databases::set_value(conn, &row, &number, &json!(step)).unwrap();
            }
            9 => {
                if let Some(task) = pick(
                    conn,
                    rng,
                    "SELECT p.id FROM pages p JOIN databases d ON d.id = p.database_id WHERE d.role = 'tasks' ORDER BY p.rowid",
                ) {
                    let board = pick(conn, rng, "SELECT id FROM boards ORDER BY rowid").unwrap_or_else(|| boards::create_board(conn, "Casa").unwrap().id);
                    boards::add_cards(conn, &board, &[task]).ok();
                }
            }
            _ => {
                let entry = calendar::EntryInput {
                    task_id: None,
                    title: Some(format!("cita {step}")),
                    start: "2026-11-20T10:00".into(),
                    end: "2026-11-20T11:00".into(),
                    all_day: false,
                    color: None,
                    location: None,
                    note: None,
                    repeat: None,
                };
                if rng.next(3) == 0 {
                    if let Some(id) = pick(conn, rng, "SELECT id FROM calendar_entries ORDER BY rowid") {
                        calendar::delete_entry(conn, &id).unwrap();
                    }
                }
                calendar::create_entry(conn, &entry).unwrap();
            }
        }
    }

    /// The main test of the sync: two devices doing random things apart, syncing now and then (and now and
    /// then a connection that drops half way), end up the same row for row, stamp for stamp, and a session
    /// after that changes nothing.
    fn converges(seed: u64, rounds: usize) {
        let (a, b) = (device(), device());
        pair(&a, &b);
        let mut rng = Rng(seed);
        let mut step = 0;
        for round in 0..rounds {
            for conn in [&a, &b] {
                for _ in 0..rng.next(4) {
                    step += 1;
                    act(conn, &mut rng, step);
                }
            }
            if round % 3 == 0 {
                std::thread::sleep(std::time::Duration::from_millis(2)); // stamps of later steps are greater
            }
            match rng.next(6) {
                0 => {
                    sync(&a, &b);
                }
                1 => {
                    // cut off after a few messages: nothing is lost or doubled, the next session goes on
                    let cut = rng.next(14);
                    talk(&a, &b, Some(cut)).unwrap();
                    check_whole(&a);
                    check_whole(&b);
                }
                _ => {}
            }
        }
        sync(&a, &b);
        assert!(!export_all(&a).is_empty());
    }

    #[test]
    fn two_devices_doing_random_things_converge_seed_1() {
        converges(0x9E37_79B9_7F4A_7C15, 300);
    }

    #[test]
    fn two_devices_doing_random_things_converge_seed_2() {
        converges(0xD1B5_4A32_D192_ED03, 300);
    }

    #[test]
    fn two_devices_doing_random_things_converge_seed_3() {
        converges(0x2545_F491_4F6C_DD1D, 300);
    }

    /// The same, longer (a few minutes: every sync compares the whole of both databases). `cargo test -- --ignored`.
    #[test]
    #[ignore]
    fn two_devices_doing_random_things_converge_in_a_thousand_rounds() {
        for seed in [0x9E37_79B9_7F4A_7C15, 0xD1B5_4A32_D192_ED03, 0x2545_F491_4F6C_DD1D] {
            converges(seed, 1000);
        }
    }

    /// Everything `a` says to `b` in a whole session, as the network would carry it (JSON).
    fn transcript(a: &Connection, b: &Connection) -> Vec<Value> {
        let (mut sa, mut sb) = (session(a).unwrap(), session(b).unwrap());
        let mut to_a: VecDeque<String> = VecDeque::from([serde_json::to_string(&sb.hello()).unwrap()]);
        let mut to_b: VecDeque<String> = VecDeque::from([serde_json::to_string(&sa.hello()).unwrap()]);
        let mut said: Vec<Value> = vec![serde_json::from_str(to_b.front().unwrap()).unwrap()];
        while !(sa.done() && sb.done()) {
            let before = to_b.len();
            let moved_a = step(&mut sa, a, &mut to_a, &mut to_b).unwrap();
            said.extend(to_b.iter().skip(before).map(|text| serde_json::from_str::<Value>(text).unwrap()));
            let moved_b = step(&mut sb, b, &mut to_b, &mut to_a).unwrap();
            assert!(moved_a || moved_b);
        }
        said
    }

    /// Something wrong with a message, anywhere inside it.
    fn spoil_json(rng: &mut Rng, v: &mut Value, nasty: &[Value]) {
        let any = |rng: &mut Rng| nasty[rng.next(nasty.len())].clone();
        match v {
            Value::Object(map) if !map.is_empty() => {
                let keys: Vec<String> = map.keys().cloned().collect();
                let key = keys[rng.next(keys.len())].clone();
                match rng.next(5) {
                    0 => {
                        map.remove(&key);
                    }
                    1 => {
                        let value = any(rng);
                        map.insert(key, value);
                    }
                    2 => {
                        let value = any(rng);
                        map.insert(format!("extra{}", rng.next(5)), value);
                    }
                    3 if map.contains_key("kind") => {
                        let kinds = ["hello", "want", "batch", "need", "file", "bye", "gone"];
                        map.insert("kind".to_string(), json!(kinds[rng.next(kinds.len())]));
                    }
                    _ => {
                        if let Some(inner) = map.get_mut(&key) {
                            spoil_json(rng, inner, nasty);
                        }
                    }
                }
            }
            Value::Array(items) if !items.is_empty() => {
                let i = rng.next(items.len());
                match rng.next(3) {
                    0 => {
                        items.remove(i);
                    }
                    1 => items.push(any(rng)),
                    _ => spoil_json(rng, &mut items[i], nasty),
                }
            }
            other => *other = any(rng),
        }
    }

    /// Random messages, broken in every place, out of order, repeated and with strangers among them, handed to a
    /// session that has to answer or end with an error and **never** panic, never leave the database unsound, never
    /// touch what the device keeps for itself, never write outside its attachments folder, and never let in anything
    /// an honest device would not accept.
    fn talk_nonsense(seed: u64, runs: usize) {
        let mut rng = Rng(seed);
        let (a, b0) = (device(), device());
        pair(&a, &b0);
        for n in 0..60 {
            act(&a, &mut rng, n);
        }
        let good = transcript(&a, &b0);
        assert!(good.len() >= 3, "{}", good.len());
        let a_id = crate::sync::device_id(&a).unwrap();
        // a file name that would land outside the folder, if one were let through
        let marker = format!("albaro-pwned-{}", uuid::Uuid::new_v4());
        let nasty = [
            Value::Null,
            json!(true),
            json!(-1),
            json!(u64::MAX),
            json!(1e300),
            json!([]),
            json!({}),
            json!(".."),
            json!(""),
            json!("a\0b"),
            json!("é".repeat(40)),
            json!("x".repeat(70_000)),
            json!(format!("../{marker}")),
            json!(format!("..\\{marker}")),
            json!(format!("/{marker}")),
            json!("AAAA"),
            json!("!!!not base64!!!"),
        ];
        let strangers = [
            json!({"kind": "need", "file": format!("../{marker}"), "offset": 0}),
            json!({"kind": "need", "file": "x", "offset": u64::MAX}),
            json!({"kind": "file", "file": format!("../{marker}"), "offset": 0, "total": 3, "data": "AAAA"}),
            json!({"kind": "file", "file": "x", "offset": 0, "total": u64::MAX, "data": "AAAA"}),
            json!({"kind": "gone", "file": format!("../{marker}")}),
            json!({"kind": "bye"}),
            json!({"kind": "hello", "protocol": 1, "schema": 1, "device": "x"}),
            json!({"kind": "want", "after": {"hlc": "zz", "tbl": "pages", "key": "[\"a\"]"}}),
            json!({"kind": "want", "after": null}),
            json!({"kind": "batch", "changes": [], "next": null, "more": false, "oversized": 0}),
        ];
        let (mut parsed, mut turned_away, mut went_on) = (0, 0, 0);
        for run in 0..runs {
            let b = device();
            b.execute("INSERT INTO sync_peers (id, name, public_key) VALUES (?1, 'otro', ?1)", [&a_id]).unwrap();
            let own = crate::sync::device_id(&b).unwrap();
            let dir = scratch();
            let mut session = Session::new(&b, dir.clone()).unwrap();
            let mut messages = good.clone();
            for _ in 0..rng.next(4) {
                let i = rng.next(messages.len());
                spoil_json(&mut rng, &mut messages[i], &nasty);
            }
            match rng.next(6) {
                0 => messages.reverse(),
                1 => {
                    messages.remove(rng.next(messages.len()));
                }
                2 => {
                    let copy = messages[rng.next(messages.len())].clone();
                    messages.insert(rng.next(messages.len() + 1), copy);
                }
                3 => messages.insert(rng.next(messages.len() + 1), strangers[rng.next(strangers.len())].clone()),
                _ => {}
            }
            for value in messages {
                let Ok(msg) = serde_json::from_value::<Msg>(value) else {
                    turned_away += 1;
                    continue;
                };
                parsed += 1;
                match session.receive(&b, msg) {
                    Ok(_) => went_on += 1,
                    Err(_) => break, // an error ends the session
                }
            }
            check_whole(&b);
            assert_eq!(crate::sync::device_id(&b).unwrap(), own, "run {run}");
            let peers: Vec<String> = b
                .prepare("SELECT id FROM sync_peers")
                .unwrap()
                .query_map([], |r| r.get(0))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            assert_eq!(peers, std::slice::from_ref(&a_id), "run {run}");
            assert!(!std::env::temp_dir().join(&marker).exists(), "run {run}: something was written outside the folder");
            if run % 10 == 0 {
                // whatever got in is something an honest device accepts
                let fresh = device();
                let report = crate::sync_apply::apply(&fresh, export_all(&b), None).unwrap();
                assert_eq!(report.rejected, 0, "run {run}: {:?}", report.reasons);
                assert!(report.pending.is_empty(), "run {run}: {:?}", report.waiting_for);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
        // the runs did both: messages that were understood and answered, and others that were not
        assert!(
            parsed > runs && went_on > runs / 2 && turned_away > runs / 4,
            "{parsed} read, {went_on} answered, {turned_away} not read"
        );
    }

    #[test]
    fn nonsense_messages_break_nothing() {
        for seed in [0x9E37_79B9_7F4A_7C15, 0xD1B5_4A32_D192_ED03, 0x2545_F491_4F6C_DD1D] {
            talk_nonsense(seed, 150);
        }
    }

    /// The long run (`cargo test -- --ignored`).
    #[test]
    #[ignore = "slow: 3 seeds of 2000 runs"]
    fn nonsense_messages_break_nothing_for_long() {
        for seed in [0x9E37_79B9_7F4A_7C15, 0xD1B5_4A32_D192_ED03, 0x2545_F491_4F6C_DD1D] {
            talk_nonsense(seed, 2000);
        }
    }
}
