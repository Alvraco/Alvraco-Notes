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
//! The cursor is saved after a batch is applied and **only when nothing it carried is left waiting for a row that
//! has not arrived** (otherwise a session cut off there would lose that row): a session that is cut off, or
//! fails, starts again where the last good batch ended, and what it repeats is harmless (applying is idempotent).
//! A row still waiting when the other device has nothing more to send is dropped and counted.
//!
//! Known limit: a cursor follows the order of *the other device's* list of changes, which only holds what that
//! device itself wrote or settled (what it applied from us keeps our stamp and is left out of what it sends us).
//! With a third device the rows it forwards from the other would be behind the cursor and never arrive: syncing
//! is for two devices (a pair) for now.

#![allow(dead_code)] // waits for the network transport

use crate::sync::{export_batch, Batch, Change, Cursor, LIMITS};
use crate::sync_apply::{apply, Peer};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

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
}

/// What a session did, for the interface to tell.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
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
}

pub(crate) struct Session {
    me: String,
    schema: i64,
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
    pub summary: Summary,
}

impl Session {
    pub fn new(conn: &Connection) -> Result<Self, String> {
        Ok(Session {
            me: crate::sync::device_id(conn).map_err(|e| format!("No se pudo sincronizar: {e}"))?,
            schema: conn
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .map_err(|e| format!("No se pudo sincronizar: {e}"))?,
            peer: None,
            committed: None,
            ahead: None,
            waiting: Vec::new(),
            seen: None,
            asked: false,
            received_all: false,
            served_all: false,
            messages: 0,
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
                let mut changes = std::mem::take(&mut self.waiting);
                changes.extend(batch.changes);
                let report = apply(
                    conn,
                    changes,
                    Some(&Peer {
                        device: &peer,
                        seen: self.seen.as_ref(),
                    }),
                )
                .map_err(|e| format!("No se pudo sincronizar: {e}"))?;
                self.summary.applied += report.applied;
                self.summary.older += report.older;
                self.summary.rejected += report.rejected;
                self.waiting = report.pending;
                self.ahead = batch.next.or(self.ahead.take());
                if batch.more {
                    if self.waiting.is_empty() {
                        self.committed = self.ahead.clone();
                        self.save_cursor(conn, &peer)?;
                    }
                    self.asked = true;
                    return Ok(vec![Msg::Want { after: self.ahead.clone() }]);
                }
                // the end of what the other device has: a row still waiting for another will not be helped by more
                self.summary.dropped += u32::try_from(self.waiting.len()).unwrap_or(u32::MAX);
                self.waiting.clear();
                self.committed = self.ahead.clone();
                self.save_cursor(conn, &peer)?;
                self.received_all = true;
                Ok(vec![])
            }
        }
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
        let (mut sa, mut sb) = (Session::new(a)?, Session::new(b)?);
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
        let hello = |conn: &Connection| Session::new(conn).unwrap().hello();
        let mut sa = Session::new(&a).unwrap();
        // a stranger (not paired)
        assert_eq!(sa.receive(&a, hello(&c)).unwrap_err(), "Ese aparato no está emparejado");
        // the same device
        let mut sa = Session::new(&a).unwrap();
        assert!(sa.receive(&a, hello(&a)).is_err());
        // another version of the protocol or of the schema
        for (protocol, schema) in [(PROTOCOL + 1, 24), (PROTOCOL, 23)] {
            let mut sa = Session::new(&a).unwrap();
            let device = crate::sync::device_id(&b).unwrap();
            let err = sa.receive(&a, Msg::Hello { protocol, schema, device }).unwrap_err();
            assert!(err.contains("misma versión"), "{err}");
        }
        // anything before the hello, a second hello, changes nobody asked for, a batch that is too big
        let mut sa = Session::new(&a).unwrap();
        assert!(sa.receive(&a, Msg::Want { after: None }).is_err());
        let mut sa = Session::new(&a).unwrap();
        sa.receive(&a, hello(&b)).unwrap();
        assert!(sa.receive(&a, hello(&b)).is_err());
        sa.receive(&a, Msg::Batch(Batch::default())).unwrap(); // the one it asked for
        assert!(sa.receive(&a, Msg::Batch(Batch::default())).is_err(), "it asked once");
        let mut sa = Session::new(&a).unwrap();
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
        let mut sa = Session::new(&a).unwrap();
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
}
