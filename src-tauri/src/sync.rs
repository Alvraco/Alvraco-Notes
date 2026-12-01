//! Syncing between devices, first part: who this device is, the clock it stamps changes with and the list of
//! rows that exist (`sync_meta`: one entry per row of every synced table, with the stamp of its last change).
//! Nothing here touches the network, and nothing of it reaches the page.
//!
//! The `sync_*` tables belong to this device (its id, its peers, its bookkeeping): they are never synced and are
//! left out of the undo history (`history::install`).
//!
//! Capture: temporary triggers (like the history's, one set per connection) stamp `sync_meta` on every insert,
//! update and delete of a synced table, cascades included, so no command has to remember to. A delete leaves a
//! tombstone (`deleted = 1`). Whoever writes through the connection is captured, the page text and an undo too.

use crate::history::ident;
use crate::hlc::{Clock, Hlc};
use rusqlite::{functions::FunctionFlags, params, types::ValueRef, Connection};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// The tables of this version of the schema (migration 24). `sync_meta.key` is the row's primary key as a JSON
/// array, the same on every device.
pub(crate) const SCHEMA: &str = "
    CREATE TABLE sync_device (
        one INTEGER PRIMARY KEY CHECK (one = 1),
        id TEXT NOT NULL
    );
    CREATE TABLE sync_peers (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        public_key TEXT NOT NULL UNIQUE,
        received_cursor TEXT NOT NULL DEFAULT '',
        -- the last known addresses (`ip:port`, comma separated): where the pairing code said it was
        addrs TEXT NOT NULL DEFAULT '',
        last_sync TEXT NOT NULL DEFAULT ''
    );
    CREATE TABLE sync_meta (
        tbl TEXT NOT NULL,
        key TEXT NOT NULL,
        hlc TEXT NOT NULL,
        deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
        PRIMARY KEY (tbl, key)
    );
    CREATE INDEX idx_sync_meta_hlc ON sync_meta(hlc);";

pub(crate) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The tables whose rows travel: all but SQLite's own, the search index and the embeddings (derived: each device
/// rebuilds them), the trash (each device keeps its own; a deletion does travel, as a tombstone) and `sync_*`.
pub(crate) fn synced_tables(conn: &Connection) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare(
        "SELECT name FROM main.sqlite_master
         WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' AND name NOT LIKE 'page\\_search%' ESCAPE '\\'
           AND name NOT LIKE 'sync\\_%' ESCAPE '\\' AND name NOT IN ('page_embeddings', 'trash')
         ORDER BY name",
    )?;
    let names = stmt.query_map([], |r| r.get(0))?;
    names.collect()
}

/// The columns of the table's primary key, in order. A table without one cannot be synced (the rowid differs
/// from device to device).
fn primary_key(conn: &Connection, table: &str) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare("SELECT name FROM pragma_table_info(?1) WHERE pk > 0 ORDER BY pk")?;
    let names = stmt.query_map([table], |r| r.get(0))?;
    let columns: Vec<String> = names.collect::<rusqlite::Result<_>>()?;
    if columns.is_empty() {
        return Err(rusqlite::Error::InvalidParameterName(format!("table {table} has no primary key: it cannot be synced")));
    }
    Ok(columns)
}

/// First use (migration 24): gives this device its id and lists the rows that already exist, a table at a time
/// (rows with a stamp of their own only appear when they change).
pub(crate) fn start(conn: &Connection) -> rusqlite::Result<()> {
    let id = Uuid::new_v4().to_string();
    let mut clock = Clock::default();
    conn.execute("INSERT INTO sync_device (one, id) VALUES (1, ?1)", [&id])?;
    // One stamp per table, parents first: a batch is cut by stamp, so the rows another device receives first are
    // the ones the rest point at (by name, `blocks` would come before its pages and wait, batch after batch).
    let mut tables = synced_tables(conn)?;
    tables.sort_by_key(|t| crate::sync_apply::ORDER.iter().position(|o| o == t).unwrap_or(usize::MAX));
    for table in tables {
        let stamp = clock.tick(now_ms(), &id).to_string();
        let key = primary_key(conn, &table)?.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ");
        conn.execute(
            &format!("INSERT INTO sync_meta (tbl, key, hlc) SELECT ?1, json_array({key}), ?2 FROM {}", ident(&table)),
            [&table, &stamp],
        )?;
    }
    Ok(())
}

pub(crate) fn device_id(conn: &Connection) -> rusqlite::Result<String> {
    conn.query_row("SELECT id FROM sync_device", [], |r| r.get(0))
}

/// Registers `hlc_now()`, `hlc_observe()` and the capture triggers of every synced table on this connection. The
/// clock starts from the greatest stamp in `sync_meta` (every stamp ever issued ends up there, tombstones
/// included), so it keeps growing after a restart with the wall clock set back. `hlc_observe(stamp)` lets it see a
/// stamp from another device (what is written here afterwards is greater than it) and refuses one from a clock
/// more than a day ahead.
///
/// While `set_applying(conn, true)` is in force the triggers do nothing: what arrives from another device is
/// stamped with the stamp it came with, not as a change made here (it would travel back for ever).
pub(crate) fn install_capture(conn: &Connection) -> rusqlite::Result<()> {
    let device = device_id(conn)?;
    let newest: Option<String> = conn.query_row("SELECT max(hlc) FROM sync_meta", [], |r| r.get(0))?;
    let clock = Arc::new(Mutex::new(Clock::from_last(newest.and_then(|s| s.parse().ok()).as_ref())));
    let ticking = Arc::clone(&clock);
    // INNOCUOUS: it changes nothing outside itself, so it may run from a trigger even with `trusted_schema` off
    conn.create_scalar_function("hlc_now", 0, FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_INNOCUOUS, move |_| {
        Ok(ticking.lock().unwrap_or_else(PoisonError::into_inner).tick(now_ms(), &device).to_string())
    })?;
    conn.create_scalar_function("hlc_observe", 1, FunctionFlags::SQLITE_UTF8, move |ctx| {
        let stamp: String = ctx.get(0)?;
        let refuse = |why: String| rusqlite::Error::UserFunctionError(why.into());
        let remote: Hlc = stamp.parse().map_err(refuse)?;
        clock.lock().unwrap_or_else(PoisonError::into_inner).observe(&remote, now_ms()).map_err(refuse)?;
        Ok(true)
    })?;
    conn.execute_batch("CREATE TEMP TABLE _sync_applying (on_ INTEGER NOT NULL); INSERT INTO _sync_applying VALUES (0);")?;
    for table in synced_tables(conn)? {
        let pk = primary_key(conn, &table)?;
        let key = |row: &str| format!("json_array({})", pk.iter().map(|c| format!("{row}.{}", ident(c))).collect::<Vec<_>>().join(", "));
        let (t, tq) = (ident(&table), table.replace('\'', "''"));
        let upsert = "ON CONFLICT (tbl, key) DO UPDATE SET hlc = excluded.hlc, deleted = excluded.deleted";
        let live = format!("INSERT INTO sync_meta (tbl, key, hlc, deleted) VALUES ('{tq}', {}, hlc_now(), 0) {upsert};", key("new"));
        let gone = |row: &str| format!("INSERT INTO sync_meta (tbl, key, hlc, deleted) VALUES ('{tq}', {}, hlc_now(), 1) {upsert};", key(row));
        // a changed primary key is the old row going and a new one appearing
        let moved = format!(
            "INSERT INTO sync_meta (tbl, key, hlc, deleted) SELECT '{tq}', {old}, hlc_now(), 1 WHERE {old} IS NOT {new} {upsert};",
            old = key("old"),
            new = key("new")
        );
        let when = "WHEN (SELECT on_ FROM temp._sync_applying) = 0";
        conn.execute_batch(&format!(
            "CREATE TEMP TRIGGER {ti} AFTER INSERT ON main.{t} {when} BEGIN {live} END;
             CREATE TEMP TRIGGER {tu} AFTER UPDATE ON main.{t} {when} BEGIN {moved} {live} END;
             CREATE TEMP TRIGGER {td} AFTER DELETE ON main.{t} {when} BEGIN {deleted} END;",
            ti = ident(&format!("_sync_{table}_i")),
            tu = ident(&format!("_sync_{table}_u")),
            td = ident(&format!("_sync_{table}_d")),
            deleted = gone("old"),
        ))?;
    }
    Ok(())
}

/// Pauses (or resumes) the capture triggers. Inside a transaction it is undone with it.
pub(crate) fn set_applying(conn: &Connection, on: bool) -> rusqlite::Result<()> {
    conn.execute("UPDATE temp._sync_applying SET on_ = ?1", [on])?;
    Ok(())
}

/// Where an export stopped: the last entry sent. Entries are ordered by (stamp, table, key), not by stamp alone,
/// because many rows can share a stamp (the migration gives every existing row the same one) and a batch may
/// end in the middle of them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Cursor {
    pub hlc: String,
    pub tbl: String,
    pub key: String,
}

/// One row as it is now, or its tombstone (`row` is `None`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Change {
    pub tbl: String,
    pub key: String,
    pub hlc: String,
    pub deleted: bool,
    pub row: Option<Map<String, Value>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Batch {
    pub changes: Vec<Change>,
    /// Where to continue from; `None` only when there was nothing after the cursor.
    pub next: Option<Cursor>,
    /// There is more after `next`: ask again.
    pub more: bool,
    /// Rows left out for being bigger than `Limits::row_bytes` (the interface should say so).
    pub oversized: u32,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub rows: usize,
    pub bytes: usize,
    pub row_bytes: usize,
}

/// A batch holds at most 200 rows and about 1 MiB (one row always fits, whatever its size, up to `row_bytes`).
/// A row is at most a page's text (16 MiB, see `db::MAX_PAGE_BYTES`) plus what escaping it adds.
pub(crate) const LIMITS: Limits = Limits {
    rows: 200,
    bytes: 1024 * 1024,
    row_bytes: 32 * 1024 * 1024,
};

/// The row `key` names, as a JSON object by column name. `None` if it is not there (any more).
fn read_row(conn: &Connection, table: &str, pk: &[String], key: &str) -> rusqlite::Result<Option<(Map<String, Value>, usize)>> {
    let test = pk
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{} = json_extract(?1, '$[{i}]')", ident(c)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let mut stmt = conn.prepare(&format!("SELECT * FROM {} WHERE {test}", ident(table)))?;
    let names: Vec<String> = stmt.column_names().map(String::from).collect();
    let mut rows = stmt.query([key])?;
    let Some(row) = rows.next()? else { return Ok(None) };
    let (mut object, mut size) = (Map::new(), 0);
    for (i, name) in names.into_iter().enumerate() {
        let value = match row.get_ref(i)? {
            ValueRef::Null => Value::Null,
            ValueRef::Integer(n) => json!(n),
            ValueRef::Real(x) => json!(x),
            ValueRef::Text(t) => Value::String(String::from_utf8_lossy(t).into_owned()),
            // none of the synced tables has one; a silent hole would be worse than the error
            ValueRef::Blob(_) => return Err(rusqlite::Error::InvalidColumnType(i, name, rusqlite::types::Type::Blob)),
        };
        size += name.len() + 8 + if let Value::String(s) = &value { s.len() } else { 0 };
        object.insert(name, value);
    }
    Ok(Some((object, size)))
}

/// Everything that changed after `after` (`None`: from the start), at most one batch of it. Call again with
/// `next` while `more`. Each live entry carries the row as it is *now*, so an edit made twice travels once.
/// `to` is the device the batch is for: what it wrote itself is not sent back to it (it is left out, and the
/// cursor still moves past it), so the first sync does not return a whole database to where it came from.
pub(crate) fn export_batch(conn: &Connection, after: Option<&Cursor>, limits: Limits, to: Option<&str>) -> rusqlite::Result<Batch> {
    let from = after.cloned().unwrap_or_default();
    let mut stmt = conn.prepare("SELECT tbl, key, hlc, deleted FROM sync_meta WHERE (hlc, tbl, key) > (?1, ?2, ?3) ORDER BY hlc, tbl, key LIMIT ?4")?;
    let ask = i64::try_from(limits.rows.saturating_add(1)).unwrap_or(i64::MAX);
    let entries = stmt.query_map(params![from.hlc, from.tbl, from.key, ask], |r| {
        Ok((
            Cursor {
                tbl: r.get(0)?,
                key: r.get(1)?,
                hlc: r.get(2)?,
            },
            r.get::<_, bool>(3)?,
        ))
    })?;
    let entries: Vec<(Cursor, bool)> = entries.collect::<rusqlite::Result<_>>()?;
    let mut more = entries.len() > limits.rows;
    let tables = synced_tables(conn)?;
    let mut pks: HashMap<String, Vec<String>> = HashMap::new();
    let mut batch = Batch::default();
    let mut bytes = 0;
    for (cursor, deleted) in entries.into_iter().take(limits.rows) {
        let (mut row, mut size) = (None, cursor.key.len() + 64);
        // not a synced table (its name is used in SQL: only a synced one gets that far), or written by the device it is for (it has it)
        let skip = !tables.contains(&cursor.tbl) || to.is_some_and(|d| cursor.hlc.parse::<Hlc>().is_ok_and(|h| h.device == d));
        let send = if skip {
            false
        } else if deleted {
            true
        } else {
            if !pks.contains_key(&cursor.tbl) {
                pks.insert(cursor.tbl.clone(), primary_key(conn, &cursor.tbl)?);
            }
            match read_row(conn, &cursor.tbl, &pks[&cursor.tbl], &cursor.key)? {
                None => false, // listed as alive but gone: nothing to send
                Some((_, n)) if n > limits.row_bytes => {
                    batch.oversized += 1;
                    false
                }
                Some((object, n)) => {
                    (row, size) = (Some(object), size + n);
                    true
                }
            }
        };
        if send {
            if !batch.changes.is_empty() && bytes + size > limits.bytes {
                more = true;
                break;
            }
            bytes += size;
            batch.changes.push(Change {
                tbl: cursor.tbl.clone(),
                key: cursor.key.clone(),
                hlc: cursor.hlc.clone(),
                deleted,
                row,
            });
        }
        batch.next = Some(cursor);
    }
    batch.more = more;
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hlc::Hlc;
    use crate::{db, history};
    use rusqlite::params;

    fn conn_at(version: i64) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        db::harden(&conn).unwrap();
        db::run_migrations_up_to(&conn, version).unwrap();
        conn
    }

    #[test]
    fn migration_24_lists_every_existing_row_and_leaves_the_data_alone() {
        let conn = conn_at(23);
        let database = crate::databases::create_database_page(&conn).unwrap();
        let database_id = database.own_database_id.clone().unwrap();
        let prop = crate::databases::add_property(&conn, &database_id, "N", "number", &serde_json::json!({})).unwrap();
        let row = crate::databases::create_row(&conn, &database_id).unwrap();
        crate::databases::set_value(&conn, &row.id, &prop.id, &serde_json::json!(5)).unwrap();
        let state = |conn: &Connection| -> String {
            conn.query_row(
                "SELECT (SELECT group_concat(quote(id) || quote(parent_id), ',') FROM pages) || (SELECT group_concat(quote(id) || quote(content), ',') FROM blocks)
                        || (SELECT group_concat(quote(value), ',') FROM property_values)",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        let before = state(&conn);

        db::run_migrations(&conn).unwrap();
        assert_eq!(state(&conn), before, "nothing of the data changed");
        let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(version, 24);

        // one entry per row of every synced table
        let tables = synced_tables(&conn).unwrap();
        assert!(tables.len() > 10, "{tables:?}");
        for table in &tables {
            let rows: i64 = conn.query_row(&format!("SELECT COUNT(*) FROM \"{table}\""), [], |r| r.get(0)).unwrap();
            let listed: i64 = conn
                .query_row("SELECT COUNT(*) FROM sync_meta WHERE tbl = ?1 AND deleted = 0", [table], |r| r.get(0))
                .unwrap();
            assert_eq!(listed, rows, "{table}");
        }
        // a composite key is the same JSON array on every device
        let key: String = conn.query_row("SELECT key FROM sync_meta WHERE tbl = 'property_values'", [], |r| r.get(0)).unwrap();
        assert_eq!(key, serde_json::json!([row.id, prop.id]).to_string());
        // the device exists and every stamp is one
        let id = device_id(&conn).unwrap();
        assert!(Uuid::parse_str(&id).is_ok());
        let stamps: Vec<String> = conn
            .prepare("SELECT hlc FROM sync_meta")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(!stamps.is_empty() && stamps.iter().all(|s| s.parse::<Hlc>().is_ok_and(|h| h.device == id)));
        // a second run does nothing: same device, same list
        let meta = |c: &Connection| c.query_row("SELECT COUNT(*) FROM sync_meta", [], |r| r.get::<_, i64>(0)).unwrap();
        let count = meta(&conn);
        db::run_migrations(&conn).unwrap();
        assert_eq!((device_id(&conn).unwrap(), meta(&conn)), (id, count));
    }

    /// The first sync of a migrated database sends parents before children (every row is stamped once, by table):
    /// otherwise all the `blocks` come before their pages and wait, and re-trying them each batch takes minutes.
    #[test]
    fn migration_24_stamps_the_tables_parents_first() {
        let conn = conn_at(23);
        for _ in 0..3 {
            let page = db::create_page(&conn, None).unwrap();
            db::save_page_content(&conn, &page.id, &serde_json::json!({"type": "doc", "content": []})).unwrap();
        }
        db::run_migrations(&conn).unwrap();
        let stamp = |table: &str| -> String { conn.query_row("SELECT MIN(hlc) FROM sync_meta WHERE tbl = ?1", [table], |r| r.get(0)).unwrap() };
        assert!(stamp("pages") < stamp("blocks"));
        let order = crate::sync_apply::ORDER;
        let tables = synced_tables(&conn).unwrap();
        assert!(
            tables.iter().all(|t| order.contains(&t.as_str())) && tables.len() == order.len(),
            "ORDER lists the synced tables"
        );
        let first = export_batch(&conn, None, Limits { rows: 3, ..LIMITS }, None).unwrap();
        assert!(
            first.changes.iter().all(|c| c.tbl == "pages"),
            "{:?}",
            first.changes.iter().map(|c| &c.tbl).collect::<Vec<_>>()
        );
    }

    /// A table added by a later version must be decided on: synced (and captured) or left out on purpose.
    #[test]
    fn every_table_of_the_schema_is_synced_or_left_out_on_purpose() {
        let conn = conn_at(i64::MAX);
        assert_eq!(
            synced_tables(&conn).unwrap(),
            [
                "blocks",
                "board_cards",
                "board_lists",
                "boards",
                "calendar_entries",
                "calendar_exceptions",
                "databases",
                "page_links",
                "pages",
                "properties",
                "property_relations",
                "property_values",
                "synced_blocks",
                "views"
            ],
            "a new table: add it here (it travels, and needs a primary key) or exclude it in `synced_tables`"
        );
        for table in synced_tables(&conn).unwrap() {
            assert!(!primary_key(&conn, &table).unwrap().is_empty());
        }
        conn.execute_batch("CREATE TABLE no_key (a TEXT)").unwrap();
        assert!(primary_key(&conn, "no_key").is_err(), "a table without a primary key is an error, not a silent hole");
    }

    /// A connection with the capture triggers, the way the app has it.
    fn captured() -> Connection {
        let conn = conn_at(i64::MAX);
        install_capture(&conn).unwrap();
        conn
    }

    /// What `sync_meta` says about the rows of a table: (key, deleted), by key.
    fn meta(conn: &Connection, table: &str) -> Vec<(String, bool)> {
        let mut stmt = conn.prepare("SELECT key, deleted FROM sync_meta WHERE tbl = ?1 ORDER BY key").unwrap();
        let rows = stmt.query_map([table], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        rows.map(Result::unwrap).collect()
    }

    fn stamp(conn: &Connection, table: &str, key: &str) -> Hlc {
        let hlc: String = conn.query_row("SELECT hlc FROM sync_meta WHERE tbl = ?1 AND key = ?2", [table, key], |r| r.get(0)).unwrap();
        hlc.parse().unwrap()
    }

    fn key(parts: &[&str]) -> String {
        serde_json::json!(parts).to_string()
    }

    #[test]
    fn stamps_grow_across_changes_and_a_restart_with_the_clock_set_back() {
        let path = std::env::temp_dir().join(format!("albaro-sync-{}.db", Uuid::new_v4()));
        let open = || {
            let conn = Connection::open(&path).unwrap();
            db::harden(&conn).unwrap();
            db::run_migrations(&conn).unwrap();
            install_capture(&conn).unwrap();
            conn
        };
        let conn = open();
        let page = db::create_page(&conn, None).unwrap();
        let k = meta(&conn, "blocks")[0].0.clone(); // the title is in the page's text block
        let first = stamp(&conn, "blocks", &k);
        assert_eq!(first.device, device_id(&conn).unwrap());
        db::rename_page(&conn, &page.id, "uno").unwrap();
        let second = stamp(&conn, "blocks", &k);
        assert!(first < second, "each change gets a greater stamp");
        // the greatest stamp saved is an hour ahead of the wall clock (the clock was set back since): the
        // connection of the next launch still stamps above it
        let ahead = Hlc {
            ms: now_ms() + 3_600_000,
            counter: 5,
            device: device_id(&conn).unwrap(),
        };
        conn.execute("UPDATE sync_meta SET hlc = ?1 WHERE tbl = 'blocks'", params![ahead.to_string()]).unwrap();
        drop(conn);
        let conn = open();
        db::rename_page(&conn, &page.id, "dos").unwrap();
        assert!(stamp(&conn, "blocks", &k) > ahead);
        // a damaged stamp in the table does not stop writing
        conn.execute("UPDATE sync_meta SET hlc = 'x' WHERE tbl = 'blocks'", []).unwrap();
        drop(conn);
        db::rename_page(&open(), &page.id, "tres").unwrap();
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }

    /// The rule that keeps a table of a future version from going unsynced unnoticed: every table of the schema has
    /// its three triggers or is left out on purpose (derived, the trash, `sync_*`).
    #[test]
    fn every_synced_table_is_captured_and_nothing_else() {
        let conn = captured();
        let names = |sql: &str| -> Vec<String> {
            let mut stmt = conn.prepare(sql).unwrap();
            let rows = stmt.query_map([], |r| r.get(0)).unwrap();
            rows.map(Result::unwrap).collect()
        };
        let triggers = names("SELECT name FROM temp.sqlite_master WHERE type = 'trigger' AND name LIKE '\\_sync\\_%' ESCAPE '\\' ORDER BY name");
        let tables = synced_tables(&conn).unwrap();
        let mut expected: Vec<String> = tables.iter().flat_map(|t| ["d", "i", "u"].map(|k| format!("_sync_{t}_{k}"))).collect();
        expected.sort();
        assert_eq!(triggers, expected);
        let left_out: Vec<String> = names("SELECT name FROM main.sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\' ORDER BY name")
            .into_iter()
            .filter(|t| !tables.contains(t))
            .collect();
        assert_eq!(
            left_out,
            [
                "page_embeddings",
                "page_search",
                "page_search_config",
                "page_search_content",
                "page_search_data",
                "page_search_docsize",
                "page_search_idx",
                "sync_device",
                "sync_meta",
                "sync_peers",
                "trash"
            ]
        );
    }

    #[test]
    fn a_page_is_stamped_when_created_edited_and_left_a_tombstone_with_its_blocks_when_deleted() {
        let conn = captured();
        let page = db::create_page(&conn, None).unwrap();
        assert_eq!(meta(&conn, "pages"), [(key(&[&page.id]), false)]);
        assert_eq!(meta(&conn, "blocks").len(), 1, "its first block");
        // the text is a write like any other
        let block = stamp(&conn, "blocks", &meta(&conn, "blocks")[0].0);
        let doc = serde_json::json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "hola"}]}]});
        db::save_page_content(&conn, &page.id, &doc).unwrap();
        assert!(stamp(&conn, "blocks", &meta(&conn, "blocks")[0].0) > block);
        db::delete_page(&conn, &page.id).unwrap();
        assert_eq!(meta(&conn, "pages"), [(key(&[&page.id]), true)], "a tombstone, not a hole");
        assert!(meta(&conn, "blocks").iter().all(|(_, deleted)| *deleted), "the cascade left one for the block too");
        // the same key written again is alive again, with a newer stamp
        let tombstone = stamp(&conn, "pages", &key(&[&page.id]));
        conn.execute("INSERT INTO pages (id) VALUES (?1)", [&page.id]).unwrap();
        assert_eq!(meta(&conn, "pages"), [(key(&[&page.id]), false)]);
        assert!(stamp(&conn, "pages", &key(&[&page.id])) > tombstone);
    }

    #[test]
    fn a_composite_key_and_a_changed_key_are_captured() {
        let conn = captured();
        let database = crate::databases::create_database_page(&conn).unwrap();
        let database_id = database.own_database_id.clone().unwrap();
        let prop = crate::databases::add_property(&conn, &database_id, "N", "number", &serde_json::json!({})).unwrap();
        let row = crate::databases::create_row(&conn, &database_id).unwrap();
        crate::databases::set_value(&conn, &row.id, &prop.id, &serde_json::json!(5)).unwrap();
        let k = key(&[&row.id, &prop.id]);
        assert_eq!(meta(&conn, "property_values"), [(k.clone(), false)]);
        conn.execute("DELETE FROM property_values", []).unwrap();
        assert_eq!(meta(&conn, "property_values"), [(k, true)]);
        // a primary key that changes: the old key is a tombstone and the new one is alive
        let lone = db::create_page(&conn, None).unwrap();
        conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
        conn.execute("UPDATE pages SET id = 'nuevo' WHERE id = ?1", [&lone.id]).unwrap();
        let pages = meta(&conn, "pages");
        assert!(pages.contains(&(key(&[&lone.id]), true)) && pages.contains(&(key(&["nuevo"]), false)), "{pages:?}");
    }

    /// An undo is a change like any other: the page it brings back is alive again for the other devices.
    #[test]
    fn an_undo_and_the_untracked_page_text_are_captured_too() {
        let conn = Connection::open_in_memory().unwrap();
        db::harden(&conn).unwrap();
        db::run_migrations(&conn).unwrap();
        let h = history::Db::new(conn).unwrap(); // installs the capture
        let page = db::create_page(&h.lock().unwrap(), None).unwrap();
        db::delete_page(&h.lock().unwrap(), &page.id).unwrap();
        let state = || meta(&h.lock().unwrap(), "pages");
        assert_eq!(state(), [(key(&[&page.id]), true)]);
        assert!(h.undo().unwrap());
        assert_eq!(state(), [(key(&[&page.id]), false)]);
        let block_stamp = || {
            let conn = h.lock().unwrap();
            stamp(&conn, "blocks", &meta(&conn, "blocks")[0].0)
        };
        let before = block_stamp();
        {
            let conn = h.lock().unwrap().untracked();
            db::save_page_content(&conn, &page.id, &serde_json::json!({"type": "doc", "content": []})).unwrap();
        }
        assert!(block_stamp() > before);
    }

    #[test]
    fn the_sync_tables_are_not_in_the_undo_history() {
        let conn = Connection::open_in_memory().unwrap();
        db::harden(&conn).unwrap();
        db::run_migrations(&conn).unwrap();
        let h = history::Db::new(conn).unwrap();
        h.lock()
            .unwrap()
            .execute("INSERT INTO sync_meta (tbl, key, hlc) VALUES ('pages', '[\"x\"]', 'h')", [])
            .unwrap();
        assert!(!h.undo().unwrap(), "bookkeeping is not a step: Ctrl+Z would roll it back");
    }

    /// Asks until `more` is false; returns the batches.
    fn export_all(conn: &Connection, limits: Limits) -> Vec<Batch> {
        let (mut batches, mut after): (Vec<Batch>, Option<Cursor>) = (vec![], None);
        loop {
            let batch = export_batch(conn, after.as_ref(), limits, None).unwrap();
            after = batch.next.clone().or(after);
            let more = batch.more;
            batches.push(batch);
            assert!(batches.len() < 1000, "it never ends");
            if !more {
                return batches;
            }
        }
    }

    #[test]
    fn a_batch_carries_the_row_as_it_is_now_or_its_tombstone_and_survives_the_wire() {
        let conn = captured();
        let page = db::create_page(&conn, None).unwrap();
        let doc = serde_json::json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "hola \"mundo\""}]}]});
        db::save_page_content(&conn, &page.id, &doc).unwrap();
        db::save_page_content(&conn, &page.id, &doc).unwrap(); // saved twice, sent once
        let gone = db::create_page(&conn, None).unwrap();
        db::delete_page(&conn, &gone.id).unwrap();

        let batches = export_all(&conn, LIMITS);
        assert_eq!(batches.len(), 1);
        let wire = serde_json::to_string(&batches[0]).unwrap();
        let batch: Batch = serde_json::from_str(&wire).unwrap();
        assert_eq!(batch, batches[0]);
        let of = |tbl: &str| batch.changes.iter().filter(|c| c.tbl == tbl).collect::<Vec<_>>();
        let alive = of("pages").into_iter().find(|c| c.key == key(&[&page.id])).unwrap();
        assert_eq!(alive.row.as_ref().unwrap()["id"], page.id.as_str());
        assert!(!alive.deleted && alive.hlc.parse::<Hlc>().is_ok());
        let dead = of("pages").into_iter().find(|c| c.key == key(&[&gone.id])).unwrap();
        assert!(dead.deleted && dead.row.is_none());
        let text = of("blocks").into_iter().find(|c| !c.deleted).unwrap();
        let content: Value = serde_json::from_str(text.row.as_ref().unwrap()["content"].as_str().unwrap()).unwrap();
        assert_eq!(content, doc, "the text arrives as saved, quotes included");
        assert_eq!(of("blocks").iter().filter(|c| c.key == text.key).count(), 1);
        assert_eq!(batch.next.as_ref().map(|c| &c.hlc), batch.changes.iter().map(|c| &c.hlc).max());
        // nothing after the end
        let after = export_batch(&conn, batch.next.as_ref(), LIMITS, None).unwrap();
        assert!(after.changes.is_empty() && !after.more);
        // an edit after it is the only thing in the next batch
        db::rename_page(&conn, &page.id, "otro").unwrap();
        let after = export_batch(&conn, batch.next.as_ref(), LIMITS, None).unwrap();
        assert!(after.changes.iter().all(|c| c.tbl == "blocks" || c.tbl == "pages") && !after.changes.is_empty());
    }

    /// Hundreds of rows with the very same stamp (what the migration leaves) are split between batches
    /// without losing or repeating any.
    #[test]
    fn rows_with_the_same_stamp_are_split_across_batches_without_loss() {
        let conn = conn_at(i64::MAX);
        for i in 0..450 {
            conn.execute("INSERT INTO pages (id) VALUES (?1)", [format!("p{i:03}")]).unwrap();
        }
        conn.execute("INSERT INTO sync_meta (tbl, key, hlc) SELECT 'pages', json_array(id), 'same' FROM pages", [])
            .unwrap();
        let batches = export_all(&conn, LIMITS);
        assert_eq!(batches.iter().map(|b| b.changes.len()).collect::<Vec<_>>(), [200, 200, 50]);
        let mut keys: Vec<&str> = batches.iter().flat_map(|b| &b.changes).map(|c| c.key.as_str()).collect();
        keys.sort_unstable();
        keys.dedup();
        assert_eq!(keys.len(), 450);
        assert_eq!(batches.iter().filter(|b| b.more).count(), 2, "the last one says it is the last");
    }

    #[test]
    fn a_batch_stops_at_its_byte_limit_and_a_row_over_the_row_limit_is_left_out_and_counted() {
        let conn = conn_at(i64::MAX);
        let limits = Limits {
            rows: 200,
            bytes: 5_000,
            row_bytes: 4_000,
        };
        for (i, size) in [2_000, 2_000, 2_000, 4_500, 100].into_iter().enumerate() {
            let id = format!("p{i}");
            conn.execute("INSERT INTO pages (id) VALUES (?1)", [&id]).unwrap();
            conn.execute(
                "INSERT INTO blocks (id, page_id, type, content, position) VALUES (?1, ?1, 'doc', ?2, 0)",
                params![id, "x".repeat(size)],
            )
            .unwrap();
        }
        conn.execute("INSERT INTO sync_meta (tbl, key, hlc) SELECT 'blocks', json_array(id), 'h' || id FROM blocks", [])
            .unwrap();
        let batches = export_all(&conn, limits);
        let sizes: Vec<usize> = batches.iter().map(|b| b.changes.len()).collect();
        assert_eq!(
            sizes,
            [2, 2],
            "{sizes:?}: 2000+2000 fits, the third would pass 5000 and opens the next; the 4500 one never travels"
        );
        assert_eq!(batches.iter().map(|b| b.oversized).sum::<u32>(), 1);
        // a single row bigger than the batch limit still travels, alone, if it is under the row limit
        let alone = Limits {
            rows: 200,
            bytes: 10,
            row_bytes: 10_000,
        };
        assert_eq!(export_all(&conn, alone).iter().map(|b| b.changes.len()).sum::<usize>(), 5);
    }

    #[test]
    fn a_composite_key_row_and_a_row_that_is_gone_are_handled() {
        let conn = captured();
        let database = crate::databases::create_database_page(&conn).unwrap();
        let database_id = database.own_database_id.clone().unwrap();
        let prop = crate::databases::add_property(&conn, &database_id, "N", "number", &serde_json::json!({})).unwrap();
        let row = crate::databases::create_row(&conn, &database_id).unwrap();
        crate::databases::set_value(&conn, &row.id, &prop.id, &serde_json::json!(5)).unwrap();
        let batch = &export_all(&conn, LIMITS)[0];
        let value = batch.changes.iter().find(|c| c.tbl == "property_values").unwrap();
        assert_eq!(value.row.as_ref().unwrap()["property_id"], prop.id.as_str());
        // listed as alive but not there (a bookkeeping out of step): skipped, and the cursor still moves on
        conn.execute("INSERT INTO sync_meta (tbl, key, hlc) VALUES ('pages', '[\"ghost\"]', 'zzzz')", []).unwrap();
        let tail = export_batch(&conn, batch.next.as_ref(), LIMITS, None).unwrap();
        assert!(tail.changes.is_empty());
        assert_eq!(tail.next.map(|c| c.key), Some("[\"ghost\"]".to_string()));
        // a table that is not a synced one is never queried, whatever the bookkeeping says
        conn.execute("INSERT INTO sync_meta (tbl, key, hlc) VALUES ('sync_device', '[1]', 'zzzzz')", []).unwrap();
        assert!(export_all(&conn, LIMITS).iter().all(|b| b.changes.iter().all(|c| c.tbl != "sync_device")));
    }

    /// Run by hand (`cargo test --release perf_probe -- --ignored --nocapture`): what the sync bookkeeping costs on a big database.
    #[test]
    #[ignore = "timing probe"]
    fn perf_probe_with_a_big_database() {
        use std::time::Instant;
        let conn = conn_at(23);
        let text = "palabra ".repeat(250); // ~2 KB per page
        let doc = serde_json::json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": text}]}]});
        let ids: Vec<String> = {
            conn.execute_batch("BEGIN").unwrap();
            let ids = (0..20_000).map(|_| db::create_page(&conn, None).unwrap().id).collect::<Vec<_>>();
            for id in &ids {
                db::save_page_content(&conn, id, &doc).unwrap();
            }
            conn.execute_batch("COMMIT").unwrap();
            ids
        };
        let saves = |conn: &Connection| {
            let t = Instant::now();
            for i in 0..500 {
                db::save_page_content(conn, &ids[(i * 37) % ids.len()], &doc).unwrap();
            }
            t.elapsed() / 500
        };
        let plain = saves(&conn);
        let t = Instant::now();
        db::run_migrations(&conn).unwrap();
        println!("migrate v23 -> v24 with 20000 pages: {:?}", t.elapsed());
        let meta: i64 = conn.query_row("SELECT COUNT(*) FROM sync_meta", [], |r| r.get(0)).unwrap();
        let t = Instant::now();
        let db = history::Db::new(conn).unwrap();
        println!("install triggers: {:?}", t.elapsed());
        let guard = db.lock().unwrap();
        let captured = saves(&guard);
        println!("save of one page: {plain:?} without, {captured:?} with the capture ({meta} rows in sync_meta)");
        let t = Instant::now();
        let mut all = Vec::new();
        let mut after = None;
        loop {
            let b = export_batch(&guard, after.as_ref(), LIMITS, None).unwrap();
            all.push(b.changes);
            if !b.more {
                break;
            }
            after = b.next;
        }
        println!("export of everything: {} batches in {:?}", all.len(), t.elapsed());
        let fresh = conn_at(i64::MAX);
        let _ = db::run_migrations(&fresh);
        crate::sync::install_capture(&fresh).unwrap();
        let t = Instant::now();
        let (mut applied, mut other) = (0_u32, 0_usize);
        let mut waiting = Vec::new();
        for mut changes in all {
            changes.append(&mut waiting); // what waits is offered again with the next batch, as the session does
            let r = crate::sync_apply::apply(&fresh, changes, None).unwrap();
            applied += r.applied;
            other += r.rejected as usize;
            waiting = r.pending;
        }
        other += waiting.len();
        println!("apply of everything on a new device: {applied} applied, {other} rejected or waiting, in {:?}", t.elapsed());
    }
}
