//! Syncing between devices, applying what arrives. Nothing that comes over the network is trusted: a change is
//! written only after it has been checked as strictly as the same write made from the page would be (rule 1),
//! and a change that does not pass is counted and left out, never half applied.
//!
//! What a change is checked for, in this order:
//! 1. its table is one that travels, its key is the canonical key of its row and its stamp is a stamp;
//! 2. the row has exactly the table's columns, each of the declared type, no NUL, within a size limit; ids and
//!    timestamps have the form they always have;
//! 3. the row is the newest this device has seen (the greater stamp wins; the same stamp is the same change);
//! 4. what the row means: the text is a document the editor would save, a cover and an icon are what the page
//!    allows, a value fits its property, a view its database, an entry the calendar's rules, a page does not
//!    become its own ancestor;
//! 5. the database's own constraints and foreign keys.
//!
//! The order in which rows arrive is not the order they depend on each other in (a parent edited after its child
//! comes later in the list). A row that depends on one that is not here yet is not lost: `apply` tries it again
//! after the others, and hands back (`Report::pending`) what is still missing for the caller to offer again with
//! the next batch. Whatever is left when the session ends is dropped.
//!
//! A whole call is one transaction, each row inside a savepoint: a row that fails leaves nothing of itself.

use crate::calendar::{self, EntryInput, Repeat};
use crate::history::ident;
use crate::hlc::Hlc;
use crate::sync::{set_applying, synced_tables, Change, Cursor};
use crate::{databases, db, views};
use rusqlite::{params, params_from_iter, types::Value as Sql, Connection, ErrorCode, OptionalExtension};
use serde_json::{Map, Value};
use std::collections::HashMap;

/// A column holds at most this much, but the text of a page and of a synced block (they have limits of their own).
const MAX_FIELD_BYTES: usize = 64 * 1024;
/// How many times the rows still waiting for another one are tried again while that makes progress.
const MAX_PASSES: usize = 20;
/// How many rejections a report explains.
const MAX_REASONS: usize = 20;

/// Parents before the rows that point at them, so that most of a batch goes in at the first try.
pub(crate) const ORDER: [&str; 14] = [
    "pages",
    "databases",
    "properties",
    "synced_blocks",
    "blocks",
    "views",
    "property_values",
    "property_relations",
    "page_links",
    "calendar_entries",
    "calendar_exceptions",
    "boards",
    "board_lists",
    "board_cards",
];

/// Who a batch comes from, and how much of this device's own changes that device has seen (the cursor it
/// asked its last batch with: what is after it, it does not have). `None` where there is no such device.
pub(crate) struct Peer<'a> {
    pub device: &'a str,
    pub seen: Option<&'a Cursor>,
}

#[derive(Debug, Default)]
pub(crate) struct Report {
    pub applied: u32,
    /// Not newer than what this device has: the same change or an older one.
    pub older: u32,
    /// Not valid, or in conflict with a constraint (see `reasons`).
    pub rejected: u32,
    /// Why, for the first few.
    pub reasons: Vec<String>,
    /// Texts of this device that lost to the other device's and were kept as a page «… (conflicto)».
    pub conflicts: u32,
    /// Pages deleted here that came back because the other device changed them after the deletion.
    pub revived: u32,
    /// Pages deleted here because the other device deleted them (what was written here since is gone with them).
    pub removed: u32,
    /// Rows that need another one that is not here (yet): offer them again with the next batch.
    pub pending: Vec<Change>,
    /// What the first few of them wait for.
    pub waiting_for: Vec<String>,
}

impl Report {
    fn reject(&mut self, why: &str) {
        self.rejected += 1;
        if self.reasons.len() < MAX_REASONS {
            self.reasons.push(why.chars().take(200).collect());
        }
    }
}

/// What a change that went in decided for the person (counted once it is stored, not when it is tried).
#[derive(Default)]
struct Notes {
    conflicts: u32,
    revived: u32,
    removed: u32,
}

/// What `settle` needs to know about the change that is arriving, and where it says what it decided.
struct Arrival<'a> {
    peer: Option<&'a Peer<'a>>,
    notes: Notes,
}

enum Outcome {
    Applied(Notes),
    Older,
    Rejected(String),
    Pending(String),
}

/// Why a row cannot go in. `Reject`: never, as it is. `Pending`: not with what is here now.
enum Problem {
    Reject(String),
    Pending(String),
    Db(rusqlite::Error),
}

impl From<rusqlite::Error> for Problem {
    fn from(e: rusqlite::Error) -> Self {
        Problem::Db(e)
    }
}

fn reject<E: ToString>(e: E) -> Problem {
    Problem::Reject(e.to_string())
}

fn pending<E: ToString>(e: E) -> Problem {
    Problem::Pending(e.to_string())
}

struct Column {
    name: String,
    /// The declared type, upper case; empty for a column with none (`property_values.value`).
    kind: String,
    not_null: bool,
}

struct Table {
    columns: Vec<Column>,
    /// The primary key's columns, in order.
    key: Vec<String>,
    upsert: String,
    delete: String,
}

/// The tables allowed and what is known of each (loaded the first time one is needed).
struct Tables {
    allowed: Vec<String>,
    known: HashMap<String, Table>,
}

impl Tables {
    fn get(&mut self, conn: &Connection, name: &str) -> rusqlite::Result<Option<&Table>> {
        if !self.allowed.iter().any(|t| t == name) {
            return Ok(None); // the name is used in SQL: only a synced table gets that far
        }
        if !self.known.contains_key(name) {
            self.known.insert(name.to_string(), load_table(conn, name)?);
        }
        Ok(self.known.get(name))
    }
}

fn load_table(conn: &Connection, name: &str) -> rusqlite::Result<Table> {
    let mut stmt = conn.prepare("SELECT name, type, \"notnull\", pk FROM pragma_table_info(?1) ORDER BY cid")?;
    let rows = stmt.query_map([name], |r| {
        Ok((
            Column {
                name: r.get(0)?,
                kind: r.get::<_, String>(1)?.to_uppercase(),
                not_null: r.get(2)?,
            },
            r.get::<_, i64>(3)?,
        ))
    })?;
    let all: Vec<(Column, i64)> = rows.collect::<rusqlite::Result<_>>()?;
    let mut key: Vec<(i64, String)> = all.iter().filter(|(_, pk)| *pk > 0).map(|(c, pk)| (*pk, c.name.clone())).collect();
    key.sort();
    let key: Vec<String> = key.into_iter().map(|(_, c)| c).collect();
    let columns: Vec<Column> = all.into_iter().map(|(c, _)| c).collect();
    let t = ident(name);
    let names = columns.iter().map(|c| ident(&c.name)).collect::<Vec<_>>().join(", ");
    let marks = (1..=columns.len()).map(|i| format!("?{i}")).collect::<Vec<_>>().join(", ");
    let set = columns
        .iter()
        .filter(|c| !key.contains(&c.name))
        .map(|c| format!("{n} = excluded.{n}", n = ident(&c.name)))
        .collect::<Vec<_>>()
        .join(", ");
    let on_key = key.iter().map(|c| ident(c)).collect::<Vec<_>>().join(", ");
    // not `INSERT OR REPLACE`: replacing deletes the old row first, and its cascades would take the children with it
    let upsert = format!(
        "INSERT INTO {t} ({names}) VALUES ({marks}) ON CONFLICT ({on_key}) DO {}",
        if set.is_empty() { "NOTHING".to_string() } else { format!("UPDATE SET {set}") }
    );
    let delete = format!(
        "DELETE FROM {t} WHERE {}",
        key.iter().enumerate().map(|(i, c)| format!("{} = ?{}", ident(c), i + 1)).collect::<Vec<_>>().join(" AND ")
    );
    Ok(Table { columns, key, upsert, delete })
}

/// What an id looks like (a uuid, but not only: the first versions of the app wrote others). Bound as a
/// parameter and never put into SQL, so this is about the form, not about injection.
fn valid_id(s: &str) -> bool {
    (1..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// `datetime('now')` or an ISO stamp: digits and the few characters those use.
fn valid_stamp(s: &str) -> bool {
    s.len() <= 32 && s.bytes().all(|b| b.is_ascii_digit() || b" -:TZ.+".contains(&b))
}

fn max_bytes(table: &str, column: &str) -> usize {
    match (table, column) {
        ("blocks", "content") => db::MAX_PAGE_BYTES,
        ("synced_blocks", "content") => db::MAX_SYNCED_BYTES,
        _ => MAX_FIELD_BYTES,
    }
}

/// One value of a row as the column's declared type takes it.
fn to_sql(table: &str, column: &Column, value: &Value) -> Result<Sql, String> {
    let wrong = || format!("{table}.{}: not a {}", column.name, if column.kind.is_empty() { "number or text" } else { &column.kind });
    match (column.kind.as_str(), value) {
        (_, Value::Null) if column.not_null => Err(format!("{table}.{}: cannot be empty", column.name)),
        (_, Value::Null) => Ok(Sql::Null),
        ("TEXT" | "", Value::String(s)) => {
            if s.len() > max_bytes(table, &column.name) {
                return Err(format!("{table}.{}: too long", column.name));
            }
            if s.contains('\0') {
                return Err(format!("{table}.{}: has a NUL", column.name));
            }
            let (name, bad) = (column.name.as_str(), |s: &str| s.is_empty() || !valid_id(s));
            if (name == "id" || name.ends_with("_id")) && bad(s) {
                return Err(format!("{table}.{name}: not an id"));
            }
            if matches!(name, "created_at" | "updated_at") && !valid_stamp(s) {
                return Err(format!("{table}.{name}: not a timestamp"));
            }
            Ok(Sql::Text(s.clone()))
        }
        ("INTEGER", Value::Number(n)) => n.as_i64().map(Sql::Integer).ok_or_else(wrong),
        ("", Value::Number(n)) => match n.as_i64() {
            Some(i) => Ok(Sql::Integer(i)),
            None => n.as_f64().filter(|f| f.is_finite()).map(Sql::Real).ok_or_else(wrong),
        },
        _ => Err(wrong()),
    }
}

/// The key as the strings it is made of, when it is the canonical key of a row of this table.
fn key_parts(table: &Table, key: &str) -> Result<Vec<String>, String> {
    let Ok(Value::Array(items)) = serde_json::from_str::<Value>(key) else {
        return Err("key: not a list".to_string());
    };
    let parts: Option<Vec<String>> = items.iter().map(|v| v.as_str().map(str::to_string)).collect();
    let parts = parts.filter(|p| p.len() == table.key.len()).ok_or("key: not the table's key")?;
    // a key part is an id, or the day of a calendar exception: nothing that has to be escaped
    let canonical = Value::from(parts.clone()).to_string();
    if parts.iter().any(|p| !valid_id(p)) || canonical != key {
        return Err("key: not canonical".to_string());
    }
    Ok(parts)
}

/// The row's values in the table's column order, if it has exactly the columns of the table and each is as it
/// should be, and the key it travels under is its own.
fn row_values(name: &str, table: &Table, row: &Map<String, Value>, key: &[String]) -> Result<Vec<Sql>, String> {
    if row.len() != table.columns.len() {
        return Err(format!("{name}: not the columns of the table"));
    }
    let mut values = Vec::with_capacity(table.columns.len());
    for column in &table.columns {
        let value = row.get(&column.name).ok_or_else(|| format!("{name}: missing {}", column.name))?;
        values.push(to_sql(name, column, value)?);
    }
    for (column, part) in table.key.iter().zip(key) {
        if row.get(column).and_then(Value::as_str) != Some(part.as_str()) {
            return Err(format!("{name}: the key is not the row's"));
        }
    }
    Ok(values)
}

fn text<'a>(row: &'a Map<String, Value>, column: &str) -> Option<&'a str> {
    row.get(column)?.as_str()
}

fn exists(conn: &Connection, sql: &str, id: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(sql)?.exists([id])
}

/// What the row means, beyond its shape. Where it can only be told with other rows (the page a text belongs to,
/// the property a value is of) and they are not here, the row waits.
fn semantic(conn: &Connection, table: &str, row: &Map<String, Value>) -> Result<(), Problem> {
    let t = |column: &str| text(row, column);
    let int = |column: &str| row.get(column).and_then(Value::as_i64);
    match table {
        "pages" => {
            if let Some(icon) = t("icon") {
                databases::check_icon(Some(icon)).map_err(reject)?;
            }
            if t("cover").is_some_and(|c| !db::valid_cover(c)) {
                return Err(reject("Portada no válida"));
            }
            if !matches!(int("favorite"), Some(0 | 1)) {
                return Err(reject("pages.favorite: not 0 or 1"));
            }
            // a page under itself is never right; a loop through other pages is a conflict, settled in `settle`
            if t("id") == t("parent_id") && t("id").is_some() {
                return Err(reject("A page cannot be inside itself"));
            }
        }
        "blocks" => {
            if t("type") != Some("doc") || t("parent_id").is_some() {
                return Err(reject("blocks: only the text of a page"));
            }
            let kind: Option<String> = conn.query_row("SELECT kind FROM pages WHERE id = ?1", [t("page_id")], |r| r.get(0)).optional()?;
            let Some(kind) = kind else { return Err(pending("The page is not here yet")) };
            let doc: Value = serde_json::from_str(t("content").unwrap_or_default()).map_err(|_| reject("blocks.content: not JSON"))?;
            db::check_page_doc(&doc, Some(&kind)).map_err(reject)?;
        }
        "synced_blocks" => {
            let doc: Value = serde_json::from_str(t("content").unwrap_or_default()).map_err(|_| reject("synced_blocks.content: not JSON"))?;
            db::check_synced_doc(&doc).map_err(reject)?;
        }
        "databases" => {
            if !matches!(t("role"), None | Some(crate::tasks::ROLE)) {
                return Err(reject("databases.role: unknown"));
            }
        }
        "properties" => {
            databases::check_stored_property(t("name").unwrap_or_default(), t("type").unwrap_or_default(), t("config").unwrap_or_default(), t("icon")).map_err(reject)?;
        }
        "property_values" => {
            let property: Option<(String, String, String)> = conn
                .query_row("SELECT database_id, type, config FROM properties WHERE id = ?1", [t("property_id")], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })
                .optional()?;
            let Some((database_id, kind, config)) = property else {
                return Err(pending("The property is not here yet"));
            };
            let of: Option<Option<String>> = conn.query_row("SELECT database_id FROM pages WHERE id = ?1", [t("page_id")], |r| r.get(0)).optional()?;
            if of.flatten().as_deref() != Some(database_id.as_str()) {
                return Err(pending("The page is not a row of the property's database (yet)"));
            }
            databases::check_stored_value(&kind, &config, row.get("value").unwrap_or(&Value::Null)).map_err(pending)?;
        }
        "views" => {
            let (database, name, kind, config) = (
                t("database_id").unwrap_or_default(),
                t("name").unwrap_or_default(),
                t("type").unwrap_or_default(),
                t("config").unwrap_or_default(),
            );
            views::check_stored_view(conn, database, name, kind, config).map_err(pending)?;
        }
        "calendar_entries" => {
            if let Some(task) = t("task_id") {
                if !exists(conn, "SELECT 1 FROM pages WHERE id = ?1", task)? {
                    return Err(pending("The task is not here yet"));
                }
            }
            let all_day = match int("all_day") {
                Some(0) => false,
                Some(1) => true,
                _ => return Err(reject("calendar_entries.all_day: not 0 or 1")),
            };
            let repeat = t("recurrence")
                .map(|r| serde_json::from_str::<Repeat>(r).map_err(|_| reject("calendar_entries.recurrence: not a rule")))
                .transpose()?;
            let input = EntryInput {
                task_id: t("task_id").map(str::to_string),
                title: t("title").map(str::to_string),
                start: t("starts_at").unwrap_or_default().to_string(),
                end: t("ends_at").unwrap_or_default().to_string(),
                all_day,
                color: t("color").map(str::to_string),
                location: t("location").map(str::to_string),
                note: t("note").map(str::to_string),
                repeat,
            };
            calendar::check_entry(conn, &input).map_err(reject)?;
        }
        "calendar_exceptions" => {
            if !db::is_valid_iso_date(t("day").unwrap_or_default()) {
                return Err(reject("calendar_exceptions.day: not a date"));
            }
        }
        "boards" | "board_lists" if t("name").is_some_and(|n| n.chars().count() > crate::boards::MAX_NAME) => return Err(reject("The name is too long")),
        _ => {}
    }
    Ok(())
}

/// A constraint of the database that a row breaks: a missing parent waits, anything else is a no.
fn constraint(e: rusqlite::Error) -> Result<Outcome, rusqlite::Error> {
    match &e {
        rusqlite::Error::SqliteFailure(f, _) if f.code == ErrorCode::ConstraintViolation && f.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY => {
            Ok(Outcome::Pending("The row it belongs to is not here yet".to_string()))
        }
        rusqlite::Error::SqliteFailure(f, message) if f.code == ErrorCode::ConstraintViolation => {
            Ok(Outcome::Rejected(message.clone().unwrap_or_else(|| "A constraint of the table".to_string())))
        }
        _ => Err(e),
    }
}

/// Runs `write` with the capture on: a change this device makes to settle a conflict is a change like any other
/// (stamped here and sent on), unlike what arrives, which keeps its own stamp.
fn as_ours<T>(conn: &Connection, write: impl FnOnce() -> rusqlite::Result<T>) -> rusqlite::Result<T> {
    set_applying(conn, false)?;
    let done = write();
    set_applying(conn, true)?;
    done
}

/// Where two devices' changes cannot both stand, the same rule on both sides must pick the same one, so that
/// they end up equal. What is not a conflict (the greater stamp wins, a deletion included) is decided before.
/// Returns the stamp to store the row with (its own, or a new one when it was changed here) or `None` when the
/// row loses and is not stored. The rules:
///
/// - **A loop of pages** (a is moved into b on one device and b into a on the other): the edge with the lowest
///   stamp goes back to the top level, so the other move holds. If that edge is the incoming one, it is stored
///   with no parent; if it is one of ours, we change it. Either way the result is a change with a new stamp.
/// - **Two lists of tasks** (each device makes its own on first use; the app wants one): the one made first
///   (the lowest creation time, then the lowest id) stays the tasks list, the other becomes an ordinary database
///   with everything in it.
/// - **The same task twice on a board** (one card on each device, `UNIQUE (board_id, task_id)`): the lowest id stays.
/// - **A page's text edited on both devices before they met**: the later one stays (the greater stamp, as
///   everywhere), and ours, if it loses and the other device had not seen it (`Peer::seen`), is kept as a new page
///   «… (conflicto)» next to the original, so that nothing written is lost in silence. Only the device that loses
///   makes the copy, so there is one, and it goes to the other device like any new page.
/// - **Two texts for the same page** (a page's text is one row, made when the page is, or the first time it is
///   saved: a device that saves a page whose text has not arrived yet makes one of its own): the lowest id stays
///   and the other is deleted, which is a change like any other and goes on to the other device.
fn settle(
    conn: &Connection,
    table: &Table,
    name: &str,
    row: &Map<String, Value>,
    hlc: &str,
    values: &mut Option<Vec<Sql>>,
    arrival: &mut Arrival,
) -> rusqlite::Result<Option<String>> {
    let t = |column: &str| text(row, column);
    let own = Ok(Some(hlc.to_string()));
    match name {
        "pages" => {
            let (Some(id), Some(parent)) = (t("id"), t("parent_id")) else { return own };
            // the pages from the new parent up; the walk stops at the page itself, and UNION at a loop that was already there
            let mut stmt = conn.prepare_cached(
                "WITH RECURSIVE up(id) AS (SELECT ?1 UNION SELECT p.parent_id FROM pages p JOIN up ON p.id = up.id WHERE p.parent_id IS NOT NULL AND up.id <> ?2)
                 SELECT id, coalesce((SELECT hlc FROM sync_meta WHERE tbl = 'pages' AND key = json_array(up.id)), '') FROM up",
            )?;
            let path: Vec<(String, String)> = stmt.query_map([parent, id], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
            if !path.iter().any(|(page, _)| page == id) {
                return own;
            }
            // the other edges of the loop are the pages of the path before this one (this page's edge is the incoming one)
            match path.iter().filter(|(page, _)| page != id).min_by(|a, b| a.1.cmp(&b.1)) {
                Some((page, stamp)) if stamp.as_str() < hlc => {
                    as_ours(conn, || conn.execute("UPDATE pages SET parent_id = NULL WHERE id = ?1", [page]).map(|_| ()))?;
                    own
                }
                _ => {
                    set_column(table, values, "parent_id", Sql::Null);
                    Ok(Some(conn.query_row("SELECT hlc_now()", [], |r| r.get(0))?))
                }
            }
        }
        "databases" if t("role") == Some(crate::tasks::ROLE) => {
            let (Some(id), Some(created)) = (t("id"), t("created_at")) else { return own };
            let ours: Option<(String, String)> = conn
                .query_row("SELECT id, created_at FROM databases WHERE role = ?1 AND id <> ?2", params![crate::tasks::ROLE, id], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .optional()?;
            match ours {
                Some((other, other_created)) if (created, id) < (other_created.as_str(), other.as_str()) => {
                    as_ours(conn, || conn.execute("UPDATE databases SET role = NULL WHERE id = ?1", [&other]).map(|_| ()))?;
                }
                Some(_) => set_column(table, values, "role", Sql::Null),
                None => {}
            }
            own
        }
        "board_cards" => {
            let (Some(id), Some(board), Some(task)) = (t("id"), t("board_id"), t("task_id")) else {
                return own;
            };
            let ours: Option<String> = conn
                .query_row("SELECT id FROM board_cards WHERE board_id = ?1 AND task_id = ?2 AND id <> ?3", [board, task, id], |r| {
                    r.get(0)
                })
                .optional()?;
            match ours {
                Some(other) if id < other.as_str() => {
                    as_ours(conn, || conn.execute("DELETE FROM board_cards WHERE id = ?1", [&other]).map(|_| ()))?;
                    own
                }
                Some(_) => Ok(None),
                None => own,
            }
        }
        "properties" => {
            // A property that changes its kind or its options leaves values that no longer fit it. The app clears them
            // when the person makes the change; a change that arrives has to do the same, or the value that was set at
            // the same time on the other device would wait for an option that is gone and be dropped there but kept
            // here. A deletion is a change like any other (ours, so it goes on), and the same rule on both sides.
            let (Some(id), Some(kind), Some(config)) = (t("id"), t("type"), t("config")) else {
                return own;
            };
            let values: Vec<(String, Sql)> = conn
                .prepare_cached("SELECT page_id, value FROM property_values WHERE property_id = ?1")?
                .query_map([id], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            for (page, value) in values {
                // the column has no type: what is in it is shown as the JSON the check reads (the page's own copy)
                let stored = match value {
                    Sql::Text(s) => Value::String(s),
                    Sql::Integer(i) => Value::from(i),
                    Sql::Real(f) => Value::from(f),
                    _ => Value::Null,
                };
                if databases::check_stored_value(kind, config, &stored).is_err() {
                    as_ours(conn, || {
                        conn.execute("DELETE FROM property_values WHERE page_id = ?1 AND property_id = ?2", [&page, id]).map(|_| ())
                    })?;
                }
            }
            own
        }
        "blocks" => {
            let (Some(id), Some(page)) = (t("id"), t("page_id")) else { return own };
            let text = "FROM blocks WHERE page_id = ?1 AND parent_id IS NULL AND type = 'doc'";
            if conn.query_row(&format!("SELECT EXISTS (SELECT 1 {text} AND id < ?2)"), [page, id], |r| r.get(0))? {
                return Ok(None);
            }
            as_ours(conn, || conn.execute(&format!("DELETE {text} AND id > ?2"), [page, id]).map(|_| ()))?;
            if let (Some(peer), Some(content)) = (arrival.peer, t("content")) {
                arrival.notes.conflicts += u32::from(keep_unseen_text(conn, peer, id, content)?);
            }
            own
        }
        _ => own,
    }
}

/// The text with this id, as this device has it, is about to be overwritten by `incoming`: if it is ours (not
/// written by the device it comes from), that device has not seen it and it is not the same text, it becomes a
/// page of its own.
fn keep_unseen_text(conn: &Connection, peer: &Peer, id: &str, incoming: &str) -> rusqlite::Result<bool> {
    let key = serde_json::json!([id]).to_string();
    let local: Option<(String, String, String)> = conn
        .query_row(
            "SELECT b.page_id, b.content, m.hlc FROM blocks b JOIN sync_meta m ON m.tbl = 'blocks' AND m.key = ?2 WHERE b.id = ?1",
            [id, &key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((page, content, stamp)) = local else { return Ok(false) };
    let ours = stamp.parse::<Hlc>().is_ok_and(|h| h.device != peer.device);
    let unseen = peer
        .seen
        .is_none_or(|c| (stamp.as_str(), "blocks", key.as_str()) > (c.hlc.as_str(), c.tbl.as_str(), c.key.as_str()));
    let same = serde_json::from_str::<Value>(&content).ok() == serde_json::from_str::<Value>(incoming).ok();
    if !ours || !unseen || same {
        return Ok(false);
    }
    as_ours(conn, || keep_as_conflict_page(conn, &page, &content))?;
    Ok(true)
}

/// Keeps `content` (a text that is about to be written over) as a new page «… (conflicto)» next to `page`, so that
/// nothing written is lost in silence. It travels to the other devices like any new page.
pub(crate) fn keep_as_conflict_page(conn: &Connection, page: &str, content: &str) -> rusqlite::Result<()> {
    let (parent, row, kind): (Option<String>, Option<String>, String) = conn.query_row("SELECT parent_id, database_id, kind FROM pages WHERE id = ?1", [page], |r| {
        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
    })?;
    // a row of a database or a database page cannot hold a plain page: the copy goes to the top level
    let plain = row.is_none() && kind == "page";
    let copy = db::insert_page(conn, if plain { parent.as_deref() } else { None }, None, "page")?;
    conn.execute(
        "UPDATE blocks SET content = ?1 WHERE page_id = ?2 AND parent_id IS NULL AND type = 'doc'",
        [content, copy.id.as_str()],
    )?;
    let title: String = db::derive_page_title(conn, page)?.chars().take(150).collect();
    let name = format!("{title} ({})", crate::lang::pick("conflicto", "conflict"));
    db::rename_page(conn, &copy.id, &name).map_err(rusqlite::Error::InvalidParameterName)
}

fn set_column(table: &Table, values: &mut Option<Vec<Sql>>, column: &str, to: Sql) {
    if let (Some(values), Some(at)) = (values.as_mut(), table.columns.iter().position(|c| c.name == column)) {
        if let Some(v) = values.get_mut(at) {
            *v = to;
        }
    }
}

fn try_one(conn: &Connection, tables: &mut Tables, change: &Change, peer: Option<&Peer>) -> rusqlite::Result<Outcome> {
    match check_and_write(conn, tables, change, peer) {
        Ok(outcome) => Ok(outcome),
        Err(Problem::Reject(why)) => Ok(Outcome::Rejected(why)),
        Err(Problem::Pending(why)) => Ok(Outcome::Pending(why)),
        Err(Problem::Db(e)) => constraint(e),
    }
}

fn check_and_write(conn: &Connection, tables: &mut Tables, change: &Change, peer: Option<&Peer>) -> Result<Outcome, Problem> {
    let Some(table) = tables.get(conn, &change.tbl)? else {
        return Err(reject("A table that is not synced"));
    };
    let hlc: Hlc = change.hlc.parse().map_err(reject)?;
    // the clock sees every stamp that is a stamp; one from a clock a day ahead is refused (it would win everything)
    if hlc.too_far_ahead(crate::sync::now_ms()) {
        return Err(reject("The other device's clock is more than a day ahead"));
    }
    conn.query_row("SELECT hlc_observe(?1)", [&change.hlc], |_| Ok(()))?;
    let key = key_parts(table, &change.key).map_err(reject)?;
    let mut values = match (change.deleted, &change.row) {
        (true, None) => None,
        (false, Some(row)) => Some(row_values(&change.tbl, table, row, &key).map_err(reject)?),
        _ => return Err(reject("A deletion has no row and a row is not a deletion")),
    };
    // the greater stamp wins; the same one is the same change (an echo)
    let local: Option<(String, bool)> = conn
        .query_row("SELECT hlc, deleted FROM sync_meta WHERE tbl = ?1 AND key = ?2", [&change.tbl, &change.key], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    let was_deleted = local.as_ref().map(|(_, deleted)| *deleted);
    if local.and_then(|(l, _)| l.parse::<Hlc>().ok()).is_some_and(|l| l >= hlc) {
        return Ok(Outcome::Older);
    }
    if let Some(row) = &change.row {
        semantic(conn, &change.tbl, row)?;
    }
    conn.execute_batch("SAVEPOINT sync_row")?;
    let mut arrival = Arrival { peer, notes: Notes::default() };
    let written = (|| -> rusqlite::Result<bool> {
        let mut stamp = change.hlc.clone();
        if let Some(row) = &change.row {
            match settle(conn, table, &change.tbl, row, &change.hlc, &mut values, &mut arrival)? {
                Some(own) => stamp = own,
                None => return Ok(false),
            }
        }
        match &values {
            Some(values) => conn.prepare_cached(&table.upsert)?.execute(params_from_iter(values))?,
            // what the deletion takes with it (cascades) is deleted here too, and has to say so: with the capture
            // on, those rows get a tombstone of their own (the row's own is replaced just below, with the one it came with)
            None => as_ours(conn, || conn.prepare_cached(&table.delete)?.execute(params_from_iter(&key)))?,
        };
        conn.execute(
            "INSERT INTO sync_meta (tbl, key, hlc, deleted) VALUES (?1, ?2, ?3, ?4) ON CONFLICT (tbl, key) DO UPDATE SET hlc = excluded.hlc, deleted = excluded.deleted",
            params![change.tbl, change.key, stamp, change.deleted],
        )?;
        Ok(true)
    })();
    match written {
        Ok(stored) => {
            conn.execute_batch("RELEASE sync_row")?;
            if !stored {
                return Ok(Outcome::Older);
            }
            let mut notes = arrival.notes;
            if change.tbl == "pages" {
                notes.revived += u32::from(!change.deleted && was_deleted == Some(true));
                notes.removed += u32::from(change.deleted && was_deleted == Some(false));
            }
            Ok(Outcome::Applied(notes))
        }
        Err(e) => {
            conn.execute_batch("ROLLBACK TO sync_row; RELEASE sync_row")?;
            Err(e.into())
        }
    }
}

/// Applies a batch of changes from another device (and the rows an earlier call left waiting), as one
/// transaction. Needs the capture of `sync::install_capture` on this connection (the clock) and foreign keys on;
/// without them it refuses, so that nothing arrives unchecked. The caller runs it `untracked()`: what arrives is
/// not a step of this device's undo history. `peer` says who it is from, so that a text of ours that the arriving
/// one overwrites before that device has seen it is kept (see `settle`).
pub(crate) fn apply(conn: &Connection, changes: Vec<Change>, peer: Option<&Peer>) -> rusqlite::Result<Report> {
    let foreign_keys: bool = conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
    if !foreign_keys {
        return Err(rusqlite::Error::InvalidParameterName("foreign keys are off: what arrives would not be checked".to_string()));
    }
    let tx = conn.unchecked_transaction()?;
    set_applying(conn, true)?;
    let mut tables = Tables {
        allowed: synced_tables(conn)?,
        known: HashMap::new(),
    };
    let mut report = Report::default();
    let mut todo = changes;
    todo.sort_by_key(|c| ORDER.iter().position(|t| *t == c.tbl).unwrap_or(ORDER.len())); // stable: the order of arrival inside a table
    for _ in 0..MAX_PASSES {
        let mut waiting = Vec::new();
        let mut reasons = Vec::new();
        let mut progress = false;
        for change in todo {
            match try_one(conn, &mut tables, &change, peer)? {
                Outcome::Applied(notes) => {
                    report.applied += 1;
                    report.conflicts += notes.conflicts;
                    report.revived += notes.revived;
                    report.removed += notes.removed;
                    progress = true;
                }
                Outcome::Older => report.older += 1,
                Outcome::Rejected(why) => report.reject(&why),
                Outcome::Pending(why) => {
                    waiting.push(change);
                    reasons.push(why);
                }
            }
        }
        todo = waiting;
        report.waiting_for = reasons.into_iter().take(MAX_REASONS).collect();
        // what waits can only be placed by something that went in
        if todo.is_empty() || !progress {
            break;
        }
    }
    report.pending = todo;
    set_applying(conn, false)?;
    tx.commit()?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calendar::Freq;
    use crate::sync::{device_id, export_batch, install_capture, now_ms, Cursor, LIMITS};
    use crate::{boards, tasks};
    use serde_json::json;

    fn apply(conn: &Connection, changes: Vec<Change>) -> rusqlite::Result<Report> {
        super::apply(conn, changes, None)
    }

    /// A device: its own database, with the capture the app has.
    fn device() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        db::harden(&conn).unwrap();
        db::run_migrations(&conn).unwrap();
        install_capture(&conn).unwrap();
        conn
    }

    /// Everything the device would send, in the order it would send it.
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

    /// The same change with a newer stamp (a minute later, in the same device's name).
    fn newer(c: &Change) -> Change {
        let mut h: Hlc = c.hlc.parse().unwrap();
        h.ms += 60_000;
        Change { hlc: h.to_string(), ..c.clone() }
    }

    /// A newer version of the change with one column set.
    fn with(c: &Change, column: &str, value: Value) -> Change {
        let mut c = newer(c);
        c.row.as_mut().unwrap().insert(column.to_string(), value);
        c
    }

    fn first<'a>(changes: &'a [Change], table: &str) -> &'a Change {
        changes.iter().find(|c| c.tbl == table && !c.deleted).unwrap_or_else(|| panic!("no {table}"))
    }

    fn id_of(c: &Change) -> String {
        c.row.as_ref().unwrap()["id"].as_str().unwrap().to_string()
    }

    fn doc(text: &str) -> Value {
        json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": text}]}]})
    }

    struct Ids {
        page: String,
        child: String,
        number: String,
        row: String,
        task: String,
    }

    /// Something of every table that travels.
    fn populate(conn: &Connection) -> Ids {
        let page = db::create_page(conn, None).unwrap();
        db::set_page_icon(conn, &page.id, Some("📝")).unwrap();
        db::set_page_cover(conn, &page.id, Some("season:spring")).unwrap();
        db::save_page_content(conn, &page.id, &doc("una frase larga de corrido \"con comillas\"")).unwrap();
        let child = db::create_page(conn, Some(&page.id)).unwrap();
        let database = databases::create_database_page(conn).unwrap();
        let database_id = database.own_database_id.clone().unwrap();
        let number = databases::add_property(conn, &database_id, "N", "number", &json!({})).unwrap();
        let select = databases::add_property(conn, &database_id, "S", "select", &json!({"options": ["a", "b"]})).unwrap();
        let tags = databases::add_property(conn, &database_id, "T", "tags", &json!({"options": ["x", "y"]})).unwrap();
        let check = databases::add_property(conn, &database_id, "C", "checkbox", &json!({})).unwrap();
        let date = databases::add_property(conn, &database_id, "D", "date", &json!({})).unwrap();
        let place = databases::add_property(conn, &database_id, "P", "place", &json!({})).unwrap();
        let relation = databases::add_property(conn, &database_id, "R", "relation", &json!({"target": database_id})).unwrap();
        let row = databases::create_row(conn, &database_id).unwrap();
        let other = databases::create_row(conn, &database_id).unwrap();
        databases::set_value(conn, &row.id, &number.id, &json!(5)).unwrap();
        databases::set_value(conn, &row.id, &select.id, &json!("a")).unwrap();
        databases::set_value(conn, &row.id, &tags.id, &json!(["x", "y"])).unwrap();
        databases::set_value(conn, &row.id, &check.id, &json!(true)).unwrap();
        databases::set_value(conn, &row.id, &date.id, &json!("2026-11-20/2026-11-22")).unwrap();
        databases::set_value(conn, &row.id, &place.id, &json!({"name": "Casa", "lat": 40.4, "lng": -3.7})).unwrap();
        databases::set_value(conn, &row.id, &relation.id, &json!([other.id])).unwrap();
        let view = views::create_view(conn, &database_id, "Tablero", "board").unwrap();
        views::update_view_config(conn, &view.id, &json!({"sorts": [{"property": number.id, "direction": "asc"}]})).unwrap();
        db::save_synced_block(conn, &uuid::Uuid::new_v4().to_string(), &doc("compartido")).unwrap();

        let task = tasks::add_task(conn, "Comprar pan").unwrap();
        tasks::link_page(conn, &task.id, &page.id).unwrap();
        let board = boards::create_board(conn, "Casa").unwrap();
        boards::add_card(conn, &board.lists[0].id, &task.id, None).unwrap();
        let rule = Repeat {
            freq: Freq::Weekly,
            interval: 1,
            weekdays: vec![],
            until: None,
            count: Some(4),
            nth: None,
            last_day: false,
        };
        let entry = |task_id: Option<String>, title: Option<&str>, repeat: Option<Repeat>| EntryInput {
            task_id,
            title: title.map(str::to_string),
            start: "2026-11-20T10:00".into(),
            end: "2026-11-20T11:00".into(),
            all_day: false,
            color: Some("blue".into()),
            location: Some("Casa".into()),
            note: None,
            repeat,
        };
        let scheduled = calendar::create_entry(conn, &entry(Some(task.id.clone()), None, Some(rule))).unwrap();
        calendar::create_entry(conn, &entry(None, Some("Cita"), None)).unwrap();
        conn.execute("INSERT INTO calendar_exceptions (entry_id, day) VALUES (?1, '2026-11-27')", [&scheduled.id])
            .unwrap();
        Ids {
            page: page.id,
            child: child.id,
            number: number.id,
            row: row.id,
            task: task.id,
        }
    }

    fn stamp(c: &Change) -> Hlc {
        c.hlc.parse().unwrap()
    }

    #[test]
    fn a_whole_device_arrives_intact_and_is_not_captured_again() {
        let (a, b) = (device(), device());
        populate(&a);
        let sent = export_all(&a);
        let mut seen: Vec<&str> = sent.iter().map(|c| c.tbl.as_str()).collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen, synced_tables(&a).unwrap(), "the fixture has something of every table that travels");
        assert!(export_all(&b).is_empty(), "a new device has nothing");

        let report = apply(&b, sent.clone()).unwrap();
        assert_eq!((report.rejected, report.pending.len(), report.older), (0, 0, 0), "{report:?}");
        assert_eq!(report.applied as usize, sent.len());
        assert_eq!(export_all(&b), sent, "row for row, stamp for stamp");
        let flag: i64 = b.query_row("SELECT on_ FROM temp._sync_applying", [], |r| r.get(0)).unwrap();
        assert_eq!(flag, 0, "the capture is back on");
        assert_eq!(b.query_row("PRAGMA foreign_key_check", [], |_| Ok(())).optional().unwrap(), None);

        // what it applied is searchable, as if written here
        let found: i64 = b.query_row("SELECT COUNT(*) FROM page_search WHERE page_search MATCH 'corrido'", [], |r| r.get(0)).unwrap();
        assert_eq!(found, 1);
        // a change made here afterwards is captured, with a stamp above everything that arrived and this device's id
        let last = sent.iter().map(stamp).max().unwrap();
        db::rename_page(&b, &id_of(first(&sent, "pages")), "mío").unwrap();
        let mine: Vec<Change> = export_all(&b).into_iter().filter(|c| stamp(c).device == device_id(&b).unwrap()).collect();
        assert!(!mine.is_empty() && mine.iter().all(|c| stamp(c) > last));
        // and it goes back the other way
        let back = apply(&a, export_all(&b)).unwrap();
        assert_eq!((back.rejected, back.pending.len()), (0, 0));
        assert_eq!(export_all(&a), export_all(&b));
    }

    #[test]
    fn applying_the_same_changes_twice_changes_nothing() {
        let (a, b) = (device(), device());
        populate(&a);
        let sent = export_all(&a);
        apply(&b, sent.clone()).unwrap();
        let before = export_all(&b);
        let again = apply(&b, sent.clone()).unwrap();
        assert_eq!((again.applied, again.older as usize, again.rejected), (0, sent.len(), 0));
        assert_eq!(export_all(&b), before);
    }

    #[test]
    fn the_newer_stamp_wins_and_a_deletion_is_a_change_like_any_other() {
        let (a, b) = (device(), device());
        let ids = populate(&a);
        apply(&b, export_all(&a)).unwrap();
        let old = export_all(&a);
        let title_of = |conn: &Connection| serde_json::to_string(&db::get_page_content(conn, &ids.page).unwrap().unwrap()).unwrap();

        // b edits the title; a's older copy of that text does not undo it
        db::rename_page(&b, &ids.page, "de b").unwrap();
        let stale = apply(&b, old.clone()).unwrap();
        assert_eq!((stale.applied, stale.rejected), (0, 0));
        assert!(title_of(&b).contains("de b"));
        // a newer text from a replaces it
        std::thread::sleep(std::time::Duration::from_millis(5));
        db::rename_page(&a, &ids.page, "de a").unwrap();
        let fresh = apply(&b, export_all(&a)).unwrap();
        assert!(fresh.applied > 0 && fresh.rejected == 0, "{fresh:?}");
        assert!(title_of(&b).contains("de a"));

        // a deletion arrives as a tombstone and takes what hangs from the page with it
        db::delete_page(&a, &ids.page).unwrap();
        let gone = apply(&b, export_all(&a)).unwrap();
        assert_eq!(gone.rejected, 0, "{gone:?}");
        let left: i64 = b
            .query_row("SELECT COUNT(*) FROM pages WHERE id IN (?1, ?2)", [&ids.page, &ids.child], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 0);
        // what the deletion took with it is a tombstone here too (with a stamp of this device's: both settle on the later)
        exchange(&a, &b);
        // an older live copy of the page does not bring it back
        let ghost = apply(&b, old).unwrap();
        assert_eq!(ghost.applied, 0, "{ghost:?}");
        let left: i64 = b.query_row("SELECT COUNT(*) FROM pages WHERE id = ?1", [&ids.page], |r| r.get(0)).unwrap();
        assert_eq!(left, 0);
    }

    #[test]
    fn a_tombstone_for_a_row_that_is_not_here_is_kept_so_an_older_copy_cannot_come_after_it() {
        let (a, b) = (device(), device());
        let page = db::create_page(&a, None).unwrap();
        let live = export_all(&a);
        db::delete_page(&a, &page.id).unwrap();
        let tombstones = export_all(&a);
        assert!(tombstones.iter().all(|c| c.deleted));
        let report = apply(&b, tombstones).unwrap();
        assert_eq!((report.applied as usize, report.rejected), (2, 0), "{report:?}");
        assert_eq!(apply(&b, live).unwrap().applied, 0);
        assert_eq!(b.query_row("SELECT COUNT(*) FROM pages", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    }

    #[test]
    fn a_child_that_comes_before_its_parent_waits_for_it() {
        let (a, b) = (device(), device());
        let parent = db::create_page(&a, None).unwrap();
        let child = db::create_page(&a, Some(&parent.id)).unwrap();
        let pages: Vec<Change> = export_all(&a).into_iter().filter(|c| c.tbl == "pages").collect();
        let of = |id: &str| pages.iter().find(|c| c.key.contains(id)).unwrap().clone();
        // in the same call, in the wrong order
        let report = apply(&b, vec![of(&child.id), of(&parent.id)]).unwrap();
        assert_eq!((report.applied, report.pending.len(), report.rejected), (2, 0, 0), "{report:?}");

        // across calls: the child alone waits and is handed back; with its parent it goes in
        let c = device();
        let first = apply(&c, vec![of(&child.id)]).unwrap();
        assert_eq!((first.applied, first.pending.len()), (0, 1));
        assert!(!first.waiting_for.is_empty());
        let mut next = first.pending;
        next.push(of(&parent.id));
        let second = apply(&c, next).unwrap();
        assert_eq!((second.applied, second.pending.len()), (2, 0));
        assert_eq!(export_all(&c), export_all(&b).into_iter().filter(|c| c.tbl == "pages").collect::<Vec<_>>());
    }

    #[test]
    fn what_depends_on_a_deleted_parent_never_comes_in() {
        let (a, b) = (device(), device());
        let parent = db::create_page(&a, None).unwrap();
        let child = db::create_page(&a, Some(&parent.id)).unwrap();
        let child_change = export_all(&a).into_iter().find(|c| c.tbl == "pages" && c.key.contains(&child.id)).unwrap();
        db::delete_page(&a, &parent.id).unwrap();
        apply(&b, export_all(&a)).unwrap(); // the tombstones
        let report = apply(&b, vec![newer(&child_change)]).unwrap();
        assert_eq!((report.applied, report.pending.len()), (0, 1), "it waits for a parent that will not come");
        assert_eq!(b.query_row("SELECT COUNT(*) FROM pages WHERE id = ?1", [&child.id], |r| r.get::<_, i64>(0)).unwrap(), 0);
    }

    /// Changes that must not go in, and why. Each is made from a good one of the same kind.
    fn bad_changes(sent: &[Change]) -> Vec<(&'static str, Change)> {
        let page = first(sent, "pages");
        let block = first(sent, "blocks");
        let prop = first(sent, "properties");
        let number = sent
            .iter()
            .find(|c| c.tbl == "property_values" && c.row.as_ref().unwrap()["value"].as_f64() == Some(5.0))
            .unwrap();
        let entry = first(sent, "calendar_entries");
        let card = first(sent, "board_cards");
        let set_key = |c: &Change, key: &str| Change { key: key.to_string(), ..newer(c) };
        let table = |c: &Change, tbl: &str| Change { tbl: tbl.to_string(), ..newer(c) };
        let without = |c: &Change, column: &str| {
            let mut c = newer(c);
            c.row.as_mut().unwrap().remove(column);
            c
        };
        let page_id = id_of(page);
        let big_doc = json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "x".repeat(db::MAX_PAGE_BYTES)}]}]}).to_string();
        let bad_image = json!({"type": "doc", "content": [{"type": "image", "attrs": {"file": "../../secreto.png"}}]}).to_string();
        let bad_link = json!({"type": "doc", "content": [{"type": "webBookmark", "attrs": {"url": "javascript:alert(1)"}}]}).to_string();
        // the same task on the same board, under another id
        let mut other_card = with(card, "id", json!("otra-tarjeta"));
        other_card.key = json!(["otra-tarjeta"]).to_string();
        vec![
            ("a table that is not synced", table(page, "sync_device")),
            ("the trash", table(page, "trash")),
            ("a table name with SQL", table(page, "pages\"; DROP TABLE pages; --")),
            ("a table that does not exist", table(page, "nope")),
            ("a column missing", without(page, "favorite")),
            ("a column that does not exist", with(page, "extra", json!(1))),
            ("text where a number goes", with(page, "favorite", json!("1"))),
            ("a fraction where an integer goes", with(page, "favorite", json!(0.5))),
            ("a flag that is neither 0 nor 1", with(page, "favorite", json!(7))),
            ("an array", with(page, "icon", json!(["a"]))),
            ("an object", with(page, "icon", json!({"a": 1}))),
            ("a boolean", with(page, "icon", json!(true))),
            ("null where a value is required", with(page, "kind", Value::Null)),
            ("a kind that does not exist", with(page, "kind", json!("secret"))),
            ("an id that is not an id", with(page, "parent_id", json!("a'; --"))),
            ("an id too long", with(page, "parent_id", json!("a".repeat(65)))),
            ("a NUL", with(page, "icon", json!("a\0b"))),
            ("a NUL where nothing else would stop it", with(entry, "note", json!("a\0b"))),
            ("an icon with markup", with(page, "icon", json!("<img>"))),
            ("a cover that leaves the folder", with(page, "cover", json!("image:../secreto.png"))),
            ("a cover from nowhere", with(page, "cover", json!("https://example.com/x.png"))),
            ("a timestamp that is not", with(page, "updated_at", json!("'; DROP"))),
            ("a field far too big", with(page, "icon", json!("x".repeat(70_000)))),
            ("a key that is not a list", set_key(page, "pages")),
            ("a key of the wrong length", set_key(page, &json!(["a", "b"]).to_string())),
            ("a key that is not the row's", set_key(page, &json!(["otra"]).to_string())),
            ("a key that is not canonical", set_key(page, &format!("[ \"{page_id}\" ]"))),
            ("a stamp that is not one", Change { hlc: "zz".into(), ..newer(page) }),
            ("a stamp from a clock two days ahead", {
                let mut h = stamp(page);
                h.ms = now_ms() + 2 * 24 * 3_600_000;
                Change {
                    hlc: h.to_string(),
                    ..newer(page)
                }
            }),
            ("a deletion that carries a row", Change { deleted: true, ..newer(page) }),
            ("a row that says it is a deletion", Change { row: None, ..newer(page) }),
            ("a page inside itself", with(page, "parent_id", json!(page_id))),
            ("text that is not JSON", with(block, "content", json!("{no"))),
            ("text that is not a document", with(block, "content", json!("[1,2]"))),
            ("text with an attachment outside the folder", with(block, "content", json!(bad_image))),
            ("text with a link that is not http", with(block, "content", json!(bad_link))),
            ("text over the limit", with(block, "content", json!(big_doc))),
            ("a block that is not the page's text", with(block, "type", json!("paragraph"))),
            ("a block inside a block", with(block, "parent_id", json!(id_of(block)))),
            ("a block of a page that is not there", with(block, "page_id", json!("no-existe"))),
            ("a property of a kind that does not exist", with(prop, "type", json!("ssh"))),
            ("a property config with a key it does not have", with(prop, "config", json!("{\"script\":1}"))),
            ("a property config that is not JSON", with(prop, "config", json!("nope"))),
            ("a property name that is empty", with(prop, "name", json!(""))),
            ("a number that is text", with(number, "value", json!("abc"))),
            ("a value that is nothing", with(number, "value", Value::Null)),
            ("a calendar entry that ends before it starts", with(entry, "ends_at", json!("2026-11-20T09:00"))),
            ("a calendar entry with a rule that is not one", with(entry, "recurrence", json!("{\"freq\":\"hourly\"}"))),
            ("a calendar entry with a day that is not", with(entry, "starts_at", json!("2026-02-30T10:00"))),
            ("a calendar entry of a task that is not here", with(entry, "task_id", json!("no-existe"))),
            ("a second card of the same task on the same board", other_card),
        ]
    }

    #[test]
    fn what_is_wrong_is_left_out_whole_without_panicking_and_the_good_ones_still_go_in() {
        let (a, b) = (device(), device());
        populate(&a);
        let sent = export_all(&a);
        apply(&b, sent.clone()).unwrap();
        let before = export_all(&b);

        for (what, change) in bad_changes(&sent) {
            let report = apply(&b, vec![change]).unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!(report.applied, 0, "{what}: {report:?}");
            assert_eq!(export_all(&b), before, "{what}: nothing of it stays");
            let integrity: String = b.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
            assert_eq!(integrity, "ok", "{what}");
        }
        // ... and a bad one in the same call as a good one does not take the good one down
        let page = first(&sent, "pages");
        let good = with(page, "icon", json!("⭐"));
        let mut mixed: Vec<Change> = bad_changes(&sent).into_iter().map(|(_, c)| c).collect();
        mixed.insert(mixed.len() / 2, good);
        let report = apply(&b, mixed).unwrap();
        assert_eq!(report.applied, 1, "{report:?}");
        let icon: String = b.query_row("SELECT icon FROM pages WHERE id = ?1", [id_of(page)], |r| r.get(0)).unwrap();
        assert_eq!(icon, "⭐");
        assert!(report.rejected > 20 && report.reasons.len() == MAX_REASONS, "{report:?}");
    }

    #[test]
    fn a_value_has_to_fit_its_property() {
        let (a, b) = (device(), device());
        populate(&a);
        let sent = export_all(&a);
        apply(&b, sent.clone()).unwrap();
        let fits = |c: &Change, v: Value| apply(&b, vec![with(c, "value", v)]).unwrap().applied == 1;
        let mut kinds = vec![];
        for c in sent.iter().filter(|c| c.tbl == "property_values") {
            let now = c.row.as_ref().unwrap()["value"].clone();
            // what is there already is valid: the same value, newer, goes in
            assert!(fits(c, now.clone()), "{now}");
            let property = c.row.as_ref().unwrap()["property_id"].as_str().unwrap().to_string();
            let kind: String = b.query_row("SELECT type FROM properties WHERE id = ?1", [&property], |r| r.get(0)).unwrap();
            let nonsense = match kind.as_str() {
                "number" | "checkbox" | "date" => json!("no es de este tipo"),
                "select" => json!("z"),
                "tags" => json!("[\"z\"]"),
                "place" => json!("{\"lat\":500,\"lng\":0}"),
                other => panic!("{other}"),
            };
            assert!(!fits(c, nonsense), "{kind}");
            kinds.push(kind);
        }
        kinds.sort();
        assert_eq!(kinds, ["checkbox", "date", "number", "place", "select", "tags"]);
        let number = sent
            .iter()
            .find(|c| c.tbl == "property_values" && c.row.as_ref().unwrap()["value"].as_f64() == Some(5.0))
            .unwrap();
        assert!(fits(&newer(number), json!(6.5)), "the ones above were the same stamp: this one is newer than them");
    }

    #[test]
    fn a_stamp_a_day_ahead_is_refused_but_one_a_bit_ahead_moves_the_clock() {
        let (a, b) = (device(), device());
        let page = db::create_page(&a, None).unwrap();
        let change = first(&export_all(&a), "pages").clone();
        let ahead = |ms: u64| {
            let mut h = stamp(&change);
            h.ms = ms;
            Change {
                hlc: h.to_string(),
                ..change.clone()
            }
        };
        let day = 24 * 3_600_000;
        assert_eq!(apply(&b, vec![ahead(now_ms() + day + 60_000)]).unwrap().rejected, 1);
        let hour = now_ms() + 3_600_000;
        assert_eq!(apply(&b, vec![ahead(hour)]).unwrap().applied, 1);
        b.execute("UPDATE pages SET icon = 'x' WHERE id = ?1", [&page.id]).unwrap();
        let mine = export_all(&b).iter().map(stamp).max().unwrap();
        assert!(mine.ms >= hour && mine.device == device_id(&b).unwrap(), "what is written here after it is above it");
    }

    #[test]
    fn the_foreign_keys_are_respected_not_overridden() {
        let b = device();
        // foreign keys are on: with them off it refuses to write anything
        b.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
        assert!(apply(&b, vec![]).is_err());
    }

    /// Every column of every row, one at a time, set to odd values: nothing panics, whatever goes in is read
    /// back as it was sent, and the database stays whole.
    /// Values that no column should take without a second look.
    fn nasty_values() -> Vec<Value> {
        vec![
            Value::Null,
            json!(true),
            json!(""),
            json!(" "),
            json!(-1),
            json!(i64::MAX),
            json!(1e300),
            json!([]),
            json!({}),
            json!("../.."),
            json!("a\0b"),
            json!("é".repeat(40)),
            json!("{}"),
            json!("[]"),
            json!("null"),
            json!("x".repeat(70_000)),
            // JSON that reads like a page and is not one
            json!(r#"{"type":"doc","content":[{"type":"nope"}]}"#),
            json!(r#"{"type":"doc","content":[{"type":"paragraph","content":[{"type":"text","text":"x","marks":[{"type":"link","attrs":{"href":"javascript:alert(1)"}}]}]}]}"#),
            json!(r#"{"type":"doc","content":[{"type":"image","attrs":{"src":"../../x"}}]}"#),
            json!(r#"{"type":"paragraph"}"#),
        ]
    }

    #[test]
    fn no_value_in_any_column_makes_anything_break() {
        let (a, b) = (device(), device());
        populate(&a);
        let sent = export_all(&a);
        apply(&b, sent.clone()).unwrap();
        let nasty = nasty_values();
        let mut tried = 0;
        for change in sent.iter().filter(|c| !c.deleted) {
            for column in change.row.as_ref().unwrap().keys() {
                for value in &nasty {
                    let changed = with(change, column, value.clone());
                    let report = apply(&b, vec![changed.clone()]).unwrap();
                    tried += 1;
                    if report.applied == 1 {
                        let read = export_all(&b).into_iter().find(|c| c.tbl == change.tbl && c.key == change.key).unwrap();
                        assert_eq!(read.row.unwrap()[column], *value, "{} {column}", change.tbl);
                        // the original back (newer than it), so that one change does not build on another
                        apply(&b, vec![with(&changed, column, change.row.as_ref().unwrap()[column].clone())]).unwrap();
                    }
                }
            }
        }
        assert!(tried > 2_000, "{tried}");
        assert_eq!(b.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
        assert_eq!(b.query_row("PRAGMA foreign_key_check", [], |_| Ok(())).optional().unwrap(), None);
    }

    /// A tiny generator, so that a seed gives the same run.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            usize::try_from(self.0 % n as u64).unwrap()
        }
    }

    /// What a device keeps for itself: its id, who it is paired with and its own trash. Nothing that arrives may
    /// touch it, whatever it says.
    fn own_things(conn: &Connection) -> String {
        let mut out = String::new();
        for table in ["sync_device", "sync_peers", "trash"] {
            let mut stmt = conn.prepare(&format!("SELECT * FROM {table} ORDER BY 1")).unwrap();
            let columns = stmt.column_count();
            let mut rows = stmt.query([]).unwrap();
            while let Some(row) = rows.next().unwrap() {
                for i in 0..columns {
                    out += &match row.get_ref(i).unwrap() {
                        rusqlite::types::ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
                        other => format!("{other:?}"),
                    };
                    out.push('|');
                }
                out += "\n";
            }
        }
        out
    }

    /// Makes one thing wrong with a change, of the kinds a broken or hostile device could send.
    fn spoil(rng: &mut Rng, c: &mut Change, pool: &[Change], nasty: &[Value]) {
        match rng.next(9) {
            // a column with a value it should not have
            0..=2 => {
                if let Some(row) = c.row.as_mut() {
                    let columns: Vec<String> = row.keys().cloned().collect();
                    if !columns.is_empty() {
                        // half of the time the text of a page or the config of something: where the checks are the longest
                        let column = if row.contains_key("content") && rng.next(2) == 0 {
                            "content".to_string()
                        } else {
                            columns[rng.next(columns.len())].clone()
                        };
                        row.insert(column, nasty[rng.next(nasty.len())].clone());
                    }
                }
            }
            // a column missing, or one more
            3 => {
                if let Some(row) = c.row.as_mut() {
                    if rng.next(2) == 0 {
                        if let Some(first) = row.keys().next().cloned() {
                            row.remove(&first);
                        }
                    } else {
                        row.insert(format!("extra{}", rng.next(9)), json!(1));
                    }
                }
            }
            // a table that is not on the list, or that is not a table
            4 => {
                let names = [
                    "sqlite_master",
                    "pages; DROP TABLE pages",
                    "sync_peers",
                    "sync_device",
                    "trash",
                    "sync_meta",
                    "page_embeddings",
                    "",
                    "PAGES",
                ];
                c.tbl = names[rng.next(names.len())].to_string();
            }
            // a key that is not the one of the row
            5 => {
                let keys = ["", "[]", "[\"\"]", "[1]", "[\"a\",\"b\",\"c\"]", "null", "{\"id\":1}", "[\"x\"]", "[\"../\"]", "not json"];
                c.key = keys[rng.next(keys.len())].to_string();
            }
            // a stamp that is not one, or one from the far future
            6 => match rng.next(4) {
                0 => c.hlc = "garbage".to_string(),
                1 => c.hlc = String::new(),
                _ => {
                    if let Ok(mut h) = c.hlc.parse::<Hlc>() {
                        h.ms = h.ms.saturating_add(48 * 3_600_000);
                        c.hlc = h.to_string();
                    }
                }
            },
            // a deletion that carries a row, or a live row that carries none
            7 => c.deleted = !c.deleted,
            // the row of another table
            _ => c.row = pool[rng.next(pool.len())].row.clone(),
        }
    }

    /// Random batches of wrong and right changes, many wrong things at once, in any order and repeated: nothing
    /// panics, nothing the device keeps for itself changes, the database stays sound and **whatever got in is
    /// something an honest device would have accepted** (it goes into a new device without a single rejection).
    fn fuzz(seed: u64, rounds: usize) {
        let a = device();
        let ids = populate(&a);
        let pool = export_all(&a);
        // the device that is attacked, as it starts: everything of `a`, a paired device and a page in its trash
        let start = || {
            let b = device();
            apply(&b, pool.clone()).unwrap();
            b.execute("INSERT INTO sync_peers (id, name, public_key) VALUES ('p', 'otro', 'k')", []).unwrap();
            crate::trash::move_to_trash(&b, &ids.child).unwrap();
            b
        };
        let mut b = start();
        let mut own = own_things(&b);
        assert!(own.contains("otro") && own.lines().count() >= 3, "{own}");
        let honest = |b: &Connection, round: usize| {
            assert_eq!(b.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok", "round {round}");
            assert_eq!(b.query_row("PRAGMA foreign_key_check", [], |_| Ok(())).optional().unwrap(), None, "round {round}");
            // the validators asked of what is stored, not of what arrives: a check that was left out shows up here
            let texts: Vec<(String, String)> = b
                .prepare("SELECT b.content, p.kind FROM blocks b JOIN pages p ON p.id = b.page_id WHERE b.type = 'doc' AND b.parent_id IS NULL")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            for (content, kind) in texts {
                let doc: Value = serde_json::from_str(&content).unwrap_or_else(|_| panic!("round {round}: a text that is not JSON"));
                db::check_page_doc(&doc, Some(&kind)).unwrap_or_else(|e| panic!("round {round}: a text that is not valid: {e}"));
            }
            let properties: Vec<(String, String, String, Option<String>)> = b
                .prepare("SELECT name, type, config, icon FROM properties")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect();
            for (name, kind, config, icon) in properties {
                databases::check_stored_property(&name, &kind, &config, icon.as_deref()).unwrap_or_else(|e| panic!("round {round}: a property that is not valid: {e}"));
            }
            let fresh = device();
            let report = apply(&fresh, export_all(b)).unwrap();
            assert_eq!(report.rejected, 0, "round {round}: {:?}", report.reasons);
            assert!(report.pending.is_empty(), "round {round}: {:?}", report.waiting_for);
        };
        let nasty = nasty_values();
        let mut rng = Rng(seed);
        let (mut applied, mut refused) = (0, 0);
        for round in 0..rounds {
            let mut batch = vec![];
            for _ in 0..=rng.next(12) {
                let mut c = pool[rng.next(pool.len())].clone();
                if rng.next(5) != 0 {
                    // a later stamp, so that about half of them win over what is there
                    let mut h: Hlc = c.hlc.parse().unwrap();
                    h.ms += u64::try_from(rng.next(36_000_000)).unwrap();
                    c.hlc = h.to_string();
                }
                for _ in 0..rng.next(4) {
                    spoil(&mut rng, &mut c, &pool, &nasty);
                }
                if rng.next(6) == 0 {
                    batch.push(c.clone());
                }
                batch.push(c);
            }
            for i in (1..batch.len()).rev() {
                batch.swap(i, rng.next(i + 1));
            }
            let report = apply(&b, batch).unwrap_or_else(|e| panic!("round {round}: {e}"));
            applied += report.applied;
            refused += report.rejected;
            assert_eq!(own_things(&b), own, "round {round}");
            // every so often a new start: after a while the stamps of the device are above anything the pool can say
            if round % 100 == 99 {
                honest(&b, round);
                b = start();
                own = own_things(&b);
            }
        }
        honest(&b, rounds);
        // the run did both things: let things in and turn things away
        let rounds = u32::try_from(rounds).unwrap();
        assert!(applied > rounds / 4 && refused > rounds, "{applied} in, {refused} out");
    }

    #[test]
    fn random_batches_of_wrong_changes_break_nothing() {
        for seed in [0x9E37_79B9_7F4A_7C15, 0xD1B5_4A32_D192_ED03, 0x0123_4567_89AB_CDEF] {
            fuzz(seed, 300);
        }
    }

    /// The long run (`cargo test -- --ignored`).
    #[test]
    #[ignore = "slow: 3 seeds of 5000 rounds"]
    fn random_batches_of_wrong_changes_break_nothing_for_long() {
        for seed in [0x9E37_79B9_7F4A_7C15, 0xD1B5_4A32_D192_ED03, 0x0123_4567_89AB_CDEF] {
            fuzz(seed, 5000);
        }
    }

    /// What `a` and `b` each did in the same stretch of time, exchanged, is the same on both (the session's own
    /// test, with random operations, comes with the session).
    #[test]
    fn two_devices_that_edit_apart_and_exchange_end_up_the_same() {
        let (a, b) = (device(), device());
        let ids = populate(&a);
        apply(&b, export_all(&a)).unwrap();
        db::rename_page(&a, &ids.page, "de a").unwrap();
        db::rename_page(&b, &ids.page, "de b").unwrap();
        db::rename_page(&a, &ids.child, "hija de a").unwrap();
        databases::set_value(&b, &ids.row, &ids.number, &json!(9)).unwrap();
        tasks::add_task(&a, "solo en a").unwrap();
        db::delete_page(&b, &ids.task).unwrap();
        let (from_a, from_b) = (export_all(&a), export_all(&b));
        let r1 = apply(&b, from_a).unwrap();
        let r2 = apply(&a, from_b).unwrap();
        assert_eq!((r1.rejected, r2.rejected), (0, 0), "{r1:?} {r2:?}");
        // a second round, with what the first left waiting
        apply(&b, r1.pending.into_iter().chain(export_all(&a)).collect()).unwrap();
        apply(&a, r2.pending.into_iter().chain(export_all(&b)).collect()).unwrap();
        assert_eq!(export_all(&a), export_all(&b));
    }

    /// Both devices send everything they have, a few times over: nothing is rejected and they end up equal, row
    /// for row and stamp for stamp, with a database that is whole.
    fn exchange(a: &Connection, b: &Connection) {
        for _ in 0..3 {
            let (from_a, from_b) = (export_all(a), export_all(b));
            let (r1, r2) = (apply(b, from_a).unwrap(), apply(a, from_b).unwrap());
            assert_eq!((r1.rejected, r2.rejected), (0, 0), "{r1:?} {r2:?}");
        }
        let (ea, eb) = (export_all(a), export_all(b));
        let line = |c: &Change| {
            format!(
                "{} {} {} {} {}",
                c.tbl,
                c.key,
                c.hlc,
                c.deleted,
                c.row.as_ref().map_or(String::new(), |r| Value::from(r.clone()).to_string().chars().take(300).collect())
            )
        };
        let only = |x: &[Change], y: &[Change]| x.iter().filter(|c| !y.contains(c)).map(line).collect::<Vec<_>>();
        assert!(ea == eb, "only in a: {:#?}\nonly in b: {:#?}", only(&ea, &eb), only(&eb, &ea));
        for conn in [a, b] {
            assert_eq!(conn.query_row("PRAGMA integrity_check", [], |r| r.get::<_, String>(0)).unwrap(), "ok");
            assert_eq!(conn.query_row("PRAGMA foreign_key_check", [], |_| Ok(())).optional().unwrap(), None);
        }
    }

    /// Found by the random batches: a device removes an option of a tags property while the other, not knowing it,
    /// chooses it for a row. The one that got the new options waited for an option that was gone and dropped the
    /// value; the other kept a value its property no longer has. Now the arriving property clears what no longer
    /// fits, on both, and they end up the same.
    #[test]
    fn an_option_removed_on_one_device_and_chosen_on_the_other_ends_the_same() {
        let (a, b, ids) = synced_pair();
        let tags: String = a.query_row("SELECT id FROM properties WHERE type = 'tags'", [], |r| r.get(0)).unwrap();
        let value = |c: &Connection| -> Option<String> {
            c.query_row("SELECT value FROM property_values WHERE page_id = ?1 AND property_id = ?2", [&ids.row, &tags], |r| r.get(0))
                .optional()
                .unwrap()
        };
        pause();
        databases::set_select_options(&a, &tags, &json!(["y"])).unwrap();
        pause();
        databases::set_value(&b, &ids.row, &tags, &json!(["x"])).unwrap();
        assert!(value(&b).is_some());
        pause();
        exchange(&a, &b);
        assert_eq!((value(&a), value(&b)), (None, None));
        // and what does fit stays
        pause();
        databases::set_value(&b, &ids.row, &tags, &json!(["y"])).unwrap();
        exchange(&a, &b);
        assert_eq!(value(&a), value(&b));
        assert!(value(&a).is_some());
    }

    /// What follows in a test happens after what came before, on any device (the stamps carry the millisecond).
    fn pause() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    fn synced_pair() -> (Connection, Connection, Ids) {
        let (a, b) = (device(), device());
        let ids = populate(&a);
        apply(&b, export_all(&a)).unwrap();
        (a, b, ids)
    }

    fn title(conn: &Connection, page: &str) -> String {
        serde_json::to_string(&db::get_page_content(conn, page).unwrap().unwrap()).unwrap()
    }

    fn parent_of(conn: &Connection, page: &str) -> Option<String> {
        conn.query_row("SELECT parent_id FROM pages WHERE id = ?1", [page], |r| r.get(0)).unwrap()
    }

    /// The pages whose text holds `needle`, apart from `except`.
    fn pages_holding(conn: &Connection, needle: &str, except: &str) -> Vec<String> {
        let mut stmt = conn.prepare("SELECT page_id FROM blocks WHERE type = 'doc' AND content LIKE ?1 AND page_id <> ?2").unwrap();
        stmt.query_map([format!("%{needle}%"), except.to_string()], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    }

    /// Found on the real devices: the page is open on `a`, whose editor shows the text it read; `b` writes the page
    /// and syncs; the text lands in `a`'s database, but the editor does not know and its next autosave wrote over
    /// it. The other device then took that as the newer text and the line that `b` wrote was nowhere any more, not
    /// even as a copy (`a` had already received it, so `b` had no reason to keep it).
    #[test]
    fn an_editor_that_saves_after_a_text_arrived_keeps_the_one_it_replaces_as_a_copy() {
        let (a, b, ids) = synced_pair();
        let opened = db::open_page_content(&a, &ids.page).unwrap();
        pause();
        db::save_page_content(&b, &ids.page, &doc("la línea del otro aparato")).unwrap();
        exchange(&a, &b);
        assert_eq!(db::get_page_content(&a, &ids.page).unwrap().unwrap(), doc("la línea del otro aparato"));
        pause();
        // the editor, which still shows what it read, saves
        let editor = doc("lo que escribe el editor que no lo sabía");
        let saved = db::save_page_content_checked(&a, &ids.page, &editor, Some(&opened.version)).unwrap();
        assert!(saved.conflict, "the text of the other device was written over without being kept");
        assert_eq!(db::get_page_content(&a, &ids.page).unwrap().unwrap(), editor, "the editor's text is the later one");
        exchange(&a, &b);
        for conn in [&a, &b] {
            assert_eq!(db::get_page_content(conn, &ids.page).unwrap().unwrap(), editor);
            let copies = pages_holding(conn, "la línea del otro aparato", &ids.page);
            assert_eq!(copies.len(), 1, "exactly one copy of the text that was written over, on both devices");
            assert!(db::derive_page_title(conn, &copies[0]).unwrap().contains("onflict"));
        }
    }

    /// Nothing is a conflict unless a text from another device came in since the editor read the page: its own
    /// saves one after the other, what this device itself wrote in between, no base at all (an importer), and the
    /// same text arriving.
    #[test]
    fn an_editor_save_is_not_a_conflict_unless_another_device_wrote_in_between() {
        let (a, b, ids) = synced_pair();
        let pages = |conn: &Connection| -> i64 { conn.query_row("SELECT COUNT(*) FROM pages", [], |r| r.get(0)).unwrap() };
        let before = pages(&a);
        // its own saves, one after the other, each with the token of the last
        let opened = db::open_page_content(&a, &ids.page).unwrap();
        pause();
        let first = db::save_page_content_checked(&a, &ids.page, &doc("uno"), Some(&opened.version)).unwrap();
        pause();
        let second = db::save_page_content_checked(&a, &ids.page, &doc("dos"), Some(&first.version)).unwrap();
        assert!(!first.conflict && !second.conflict && first.version != second.version);
        // this device changing the text itself (the sidebar rename, the AI, a checklist) is not "another device"
        pause();
        db::rename_page(&a, &ids.page, "renombrada aquí").unwrap();
        let third = db::save_page_content_checked(&a, &ids.page, &doc("tres"), Some(&second.version)).unwrap();
        assert!(!third.conflict);
        // a text from the other device arrives; with no base the save is as it always was
        pause();
        db::save_page_content(&b, &ids.page, &doc("del otro")).unwrap();
        exchange(&a, &b);
        pause();
        let blind = db::save_page_content_checked(&a, &ids.page, &doc("sin base"), None).unwrap();
        assert!(!blind.conflict);
        // and a text that arrives equal to the one the editor saves keeps no copy
        pause();
        db::save_page_content(&b, &ids.page, &doc("igual")).unwrap();
        exchange(&a, &b);
        let same = db::save_page_content_checked(&a, &ids.page, &doc("igual"), Some(&blind.version)).unwrap();
        assert!(!same.conflict);
        assert_eq!(pages(&a), before, "no copy was made");
    }

    /// A text that is refused is refused before anything is kept: no copy of the other text is left behind.
    #[test]
    fn a_refused_editor_save_leaves_no_copy() {
        let (a, b, ids) = synced_pair();
        let opened = db::open_page_content(&a, &ids.page).unwrap();
        pause();
        db::save_page_content(&b, &ids.page, &doc("del otro")).unwrap();
        exchange(&a, &b);
        let pages: i64 = a.query_row("SELECT COUNT(*) FROM pages", [], |r| r.get(0)).unwrap();
        assert!(db::save_page_content_checked(&a, &ids.page, &json!({"type": "nope"}), Some(&opened.version)).is_err());
        assert_eq!(a.query_row("SELECT COUNT(*) FROM pages", [], |r| r.get::<_, i64>(0)).unwrap(), pages);
        assert_eq!(db::get_page_content(&a, &ids.page).unwrap().unwrap(), doc("del otro"));
    }

    /// Of the six cases a conflict can take, the ones settled by the greater stamp alone: the later of two edits
    /// of the same page stays, the later of two moves stays, a deletion on both sides is a deletion.
    #[test]
    fn the_later_edit_or_move_stays_and_a_deletion_on_both_sides_is_one() {
        let (a, b, ids) = synced_pair();
        db::rename_page(&a, &ids.page, "de a").unwrap();
        pause();
        db::rename_page(&b, &ids.page, "de b").unwrap();
        // the child is moved under another page by one and to the top by the other: the later move wins
        let (other, doomed) = (db::create_page(&a, None).unwrap().id, db::create_page(&a, None).unwrap().id);
        exchange(&a, &b);
        a.execute("UPDATE pages SET parent_id = ?1 WHERE id = ?2", [&other, &ids.child]).unwrap();
        pause();
        b.execute("UPDATE pages SET parent_id = NULL WHERE id = ?1", [&ids.child]).unwrap();
        db::delete_page(&a, &doomed).unwrap();
        db::delete_page(&b, &doomed).unwrap();
        exchange(&a, &b);
        assert!(title(&a, &ids.page).contains("de b") && title(&b, &ids.page).contains("de b"));
        assert_eq!((parent_of(&a, &ids.child), parent_of(&b, &ids.child)), (None, None));
        let left: i64 = a.query_row("SELECT COUNT(*) FROM pages WHERE id = ?1", [&doomed], |r| r.get(0)).unwrap();
        assert_eq!(left, 0);
    }

    /// Edit against deletion: the last action wins, a deletion included (a page brought back by a later edit
    /// comes back without what the deletion took with it). Either way both end the same, nothing is left hanging.
    #[test]
    fn an_edit_against_a_deletion_ends_the_same_on_both_whoever_was_last() {
        for deleted_last in [false, true] {
            let (a, b, ids) = synced_pair();
            if deleted_last {
                db::rename_page(&b, &ids.page, "de b").unwrap();
                pause();
                db::delete_page(&a, &ids.page).unwrap();
            } else {
                db::delete_page(&a, &ids.page).unwrap();
                pause();
                db::rename_page(&b, &ids.page, "de b").unwrap();
            }
            exchange(&a, &b);
            let left: i64 = a.query_row("SELECT COUNT(*) FROM pages WHERE id = ?1", [&ids.page], |r| r.get(0)).unwrap();
            if deleted_last {
                assert_eq!(left, 0, "the later deletion stays");
            }
        }
    }

    /// A child made on one device under a page that the other deleted never comes in, and does not hold the
    /// exchange up: both end without it.
    #[test]
    fn a_child_of_a_deleted_page_does_not_come_back() {
        let (a, b, ids) = synced_pair();
        db::delete_page(&a, &ids.page).unwrap();
        pause();
        let orphan = db::create_page(&b, Some(&ids.page)).unwrap().id;
        exchange(&a, &b);
        for conn in [&a, &b] {
            let left: i64 = conn
                .query_row("SELECT COUNT(*) FROM pages WHERE id IN (?1, ?2)", [&ids.page, &orphan], |r| r.get(0))
                .unwrap();
            assert_eq!(left, 0);
        }
    }

    /// A relation taken away on one device and added to on the other: each is a row of its own, the later change
    /// of each row stays.
    #[test]
    fn a_relation_removed_on_one_side_and_added_on_the_other_ends_the_same() {
        let (a, b, ids) = synced_pair();
        let relation: String = a.query_row("SELECT property_id FROM property_relations LIMIT 1", [], |r| r.get(0)).unwrap();
        let other: String = a.query_row("SELECT target_id FROM property_relations LIMIT 1", [], |r| r.get(0)).unwrap();
        let third = databases::create_row(
            &b,
            &a.query_row("SELECT database_id FROM properties WHERE id = ?1", [&relation], |r| r.get::<_, String>(0))
                .unwrap(),
        )
        .unwrap()
        .id;
        exchange(&a, &b);
        databases::set_value(&a, &ids.row, &relation, &json!([])).unwrap();
        pause();
        databases::set_value(&b, &ids.row, &relation, &json!([other, third])).unwrap();
        exchange(&a, &b);
        let targets = |conn: &Connection| -> Vec<String> {
            let mut stmt = conn.prepare("SELECT target_id FROM property_relations WHERE page_id = ?1 ORDER BY target_id").unwrap();
            stmt.query_map([&ids.row], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap()
        };
        assert_eq!(targets(&a), targets(&b));
        assert!(targets(&a).contains(&third), "the later change, the one that added it, stays");
    }

    /// Two moves that together make a loop (a into b on one device, b into a on the other): the older move goes
    /// back to the top and the later one holds, on both. Nothing is rejected, so nothing diverges.
    #[test]
    fn a_loop_of_pages_is_broken_the_same_way_on_both_devices() {
        let (a, b) = (device(), device());
        let (x, y, z) = (
            db::create_page(&a, None).unwrap().id,
            db::create_page(&a, None).unwrap().id,
            db::create_page(&a, None).unwrap().id,
        );
        apply(&b, export_all(&a)).unwrap();
        let into = |conn: &Connection, page: &str, parent: &str| conn.execute("UPDATE pages SET parent_id = ?1 WHERE id = ?2", [parent, page]).unwrap();

        into(&a, &x, &y); // older
        pause();
        into(&b, &y, &x); // later
        exchange(&a, &b);
        for conn in [&a, &b] {
            assert_eq!((parent_of(conn, &x), parent_of(conn, &y)), (None, Some(x.clone())), "the older move is the one undone");
        }

        // a loop of three, whose edges are spread over the two devices
        for conn in [&a, &b] {
            conn.execute("UPDATE pages SET parent_id = NULL", []).unwrap();
        }
        exchange(&a, &b);
        into(&a, &x, &y);
        pause();
        into(&a, &y, &z);
        pause();
        into(&b, &z, &x);
        exchange(&a, &b);
        for conn in [&a, &b] {
            // no page is its own ancestor, and the latest move (z into x) is the one that held
            let ancestors: i64 = conn
                .query_row(
                    "WITH RECURSIVE up(start, id, n) AS (SELECT id, parent_id, 1 FROM pages WHERE parent_id IS NOT NULL UNION ALL SELECT up.start, p.parent_id, n + 1 FROM pages p JOIN up ON p.id = up.id WHERE p.parent_id IS NOT NULL AND n < 10)
                     SELECT COUNT(*) FROM up WHERE start = id",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(ancestors, 0);
            assert_eq!(parent_of(conn, &z), Some(x.clone()));
        }
    }

    /// Each device makes its own list of tasks the first time it opens the manager. The one made first stays the
    /// tasks list on both; the other becomes an ordinary database with everything in it, and what was scheduled
    /// or put on a board from it still comes across.
    #[test]
    fn two_lists_of_tasks_become_one_and_the_other_an_ordinary_database() {
        let (a, b) = (device(), device());
        let (base_a, base_b) = (tasks::ensure_task_base(&a).unwrap(), tasks::ensure_task_base(&b).unwrap());
        a.execute("UPDATE databases SET created_at = '2020-01-01 00:00:00' WHERE id = ?1", [&base_a.database_id])
            .unwrap();
        let (mine, theirs) = (tasks::add_task(&a, "de a").unwrap(), tasks::add_task(&b, "de b").unwrap());
        let board = boards::create_board(&b, "Casa").unwrap();
        boards::add_card(&b, &board.lists[0].id, &theirs.id, None).unwrap();
        let entry = EntryInput {
            task_id: Some(theirs.id.clone()),
            title: None,
            start: "2026-11-20T10:00".into(),
            end: "2026-11-20T11:00".into(),
            all_day: false,
            color: None,
            location: None,
            note: None,
            repeat: None,
        };
        calendar::create_entry(&b, &entry).unwrap();
        exchange(&a, &b);
        for conn in [&a, &b] {
            let role = |id: &str| -> Option<String> { conn.query_row("SELECT role FROM databases WHERE id = ?1", [id], |r| r.get(0)).unwrap() };
            assert_eq!((role(&base_a.database_id).as_deref(), role(&base_b.database_id)), (Some("tasks"), None));
            assert_eq!(tasks::existing(conn).unwrap().unwrap().database_id, base_a.database_id);
            let of = |task: &str| -> String { conn.query_row("SELECT database_id FROM pages WHERE id = ?1", [task], |r| r.get(0)).unwrap() };
            assert_eq!(
                (of(&mine.id), of(&theirs.id)),
                (base_a.database_id.clone(), base_b.database_id.clone()),
                "nothing is moved or lost"
            );
            let counts: (i64, i64) = conn
                .query_row(
                    "SELECT (SELECT COUNT(*) FROM calendar_entries WHERE task_id = ?1), (SELECT COUNT(*) FROM board_cards WHERE task_id = ?1)",
                    [&theirs.id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(counts, (1, 1));
        }
        // the older one is the tasks list whichever device receives first
        let (c, d) = (device(), device());
        let (base_c, base_d) = (tasks::ensure_task_base(&c).unwrap(), tasks::ensure_task_base(&d).unwrap());
        d.execute("UPDATE databases SET created_at = '2020-01-01 00:00:00' WHERE id = ?1", [&base_d.database_id])
            .unwrap();
        exchange(&c, &d);
        assert_eq!(
            (tasks::existing(&c).unwrap().unwrap().database_id, tasks::existing(&d).unwrap().unwrap().database_id),
            (base_d.database_id.clone(), base_d.database_id.clone())
        );
        assert_ne!(base_c.database_id, tasks::existing(&c).unwrap().unwrap().database_id);
    }

    /// The same task put on the same board on both devices makes two cards, and the table allows one: the card
    /// with the lowest id stays on both, whichever arrives first.
    #[test]
    fn the_same_task_on_the_same_board_from_two_devices_keeps_one_card() {
        let (a, b, _) = synced_pair();
        let other_task = tasks::add_task(&a, "otra").unwrap().id;
        exchange(&a, &b);
        let list: String = a.query_row("SELECT id FROM board_lists LIMIT 1", [], |r| r.get(0)).unwrap();
        let (card_a, card_b) = (
            boards::add_card(&a, &list, &other_task, None).unwrap().id,
            boards::add_card(&b, &list, &other_task, None).unwrap().id,
        );
        exchange(&a, &b);
        for conn in [&a, &b] {
            let cards: Vec<String> = conn
                .prepare("SELECT id FROM board_cards WHERE task_id = ?1")
                .unwrap()
                .query_map([&other_task], |r| r.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(cards, [card_a.clone().min(card_b.clone())]);
        }
    }

    /// A page whose text has not arrived (a session cut off between the two) is saved on one device, which makes a
    /// text of its own; then the real one arrives. One text stays on both: the one with the lowest id.
    #[test]
    fn two_texts_for_the_same_page_leave_the_one_with_the_lowest_id_on_both() {
        let (a, b) = (device(), device());
        let page = db::create_page(&a, None).unwrap().id;
        db::save_page_content(&a, &page, &doc("de a")).unwrap();
        let sent = export_all(&a);
        apply(&b, sent.iter().filter(|c| c.tbl != "blocks").cloned().collect()).unwrap();
        db::save_page_content(&b, &page, &doc("de b")).unwrap();
        exchange(&a, &b);
        for conn in [&a, &b] {
            let texts: Vec<String> = conn
                .prepare("SELECT id FROM blocks WHERE page_id = ?1 AND type = 'doc'")
                .unwrap()
                .query_map([&page], |r| r.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(texts.len(), 1, "{texts:?}");
        }
        let lowest: String = a.query_row("SELECT id FROM blocks WHERE page_id = ?1", [&page], |r| r.get(0)).unwrap();
        assert_eq!(
            lowest,
            b.query_row::<String, _, _>("SELECT id FROM blocks WHERE page_id = ?1", [&page], |r| r.get(0)).unwrap()
        );
    }
}
