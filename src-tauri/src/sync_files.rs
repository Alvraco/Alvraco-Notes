//! Syncing between devices, attachments: an image, a video or a file is not a row, it is a file next to the
//! database that rows (the text of a page, a synced block, a cover) point at by name. A name is a random uuid, so it
//! means the same file on every device.
//!
//! Before the rows of a batch are applied, the device that receives them asks for the files they name that it does
//! not have, one at a time and in chunks (a message stays small however big the file is). A file only gets its
//! final name once it is complete, so a name that exists is a file that is whole, and a connection that drops leaves
//! nothing behind but a temp file that the sweep at startup removes.

use crate::attachments::{valid_attachment_name, MAX_ATTACHMENT_BYTES, TMP_PREFIX};
use crate::sync::Change;
use base64::Engine;
use serde_json::Value;
use std::fs;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;

/// Bytes of a file in each message.
pub(crate) const CHUNK: usize = 256 * 1024;
/// Files asked for per batch: a page text can name thousands, and a device cannot be made to download them all
/// at once. Known limit: those past it are not asked for again, the rows that name them are applied as they are.
pub(crate) const MAX_FILES_PER_BATCH: usize = 500;

fn collect(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(s) if valid_attachment_name(s) => out.push(s.clone()),
        Value::Array(items) => items.iter().for_each(|v| collect(v, out)),
        Value::Object(map) => map.values().for_each(|v| collect(v, out)),
        _ => {}
    }
}

/// The attachments a row names: a text is looked at the way it is saved (a node whose attribute is exactly a file
/// name), a cover is `image:<name>`. Names that are not well formed are not names (`apply` rejects those rows).
fn names_in(change: &Change) -> Vec<String> {
    let Some(row) = &change.row else { return vec![] };
    let mut out = vec![];
    match change.tbl.as_str() {
        "blocks" | "synced_blocks" => {
            if let Some(Ok(doc)) = row.get("content").and_then(Value::as_str).map(serde_json::from_str::<Value>) {
                collect(&doc, &mut out);
            }
        }
        "pages" => {
            if let Some(name) = row.get("cover").and_then(Value::as_str).and_then(|c| c.strip_prefix("image:")) {
                if valid_attachment_name(name) {
                    out.push(name.to_string());
                }
            }
        }
        _ => {}
    }
    out
}

/// The files these changes name that are not in `dir`, once each, and how many more there were than
/// `MAX_FILES_PER_BATCH`.
pub(crate) fn missing(dir: &Path, changes: &[Change]) -> (Vec<String>, u32) {
    let mut seen = std::collections::HashSet::new();
    let mut need = vec![];
    let mut skipped = 0;
    for name in changes.iter().flat_map(names_in) {
        if !seen.insert(name.clone()) || dir.join(&name).is_file() {
            continue;
        }
        if need.len() < MAX_FILES_PER_BATCH {
            need.push(name);
        } else {
            skipped += 1;
        }
    }
    (need, skipped)
}

pub(crate) enum Served {
    Chunk {
        total: u64,
        data: Vec<u8>,
    },
    /// This device does not have it (any more).
    Gone,
}

/// The chunk of file `name` that starts at `offset`. A name that is not an attachment name is an error, not a path
/// to try: it is what stands between the other device and the rest of the disk.
pub(crate) fn serve(dir: &Path, name: &str, offset: u64) -> Result<Served, String> {
    if !valid_attachment_name(name) {
        return Err("El otro aparato ha pedido un archivo con un nombre no válido".to_string());
    }
    let Ok(mut file) = fs::File::open(dir.join(name)) else { return Ok(Served::Gone) };
    let Ok(total) = file.metadata().map(|m| m.len()) else { return Ok(Served::Gone) };
    if offset > total {
        return Err("El otro aparato ha pedido más allá del final de un archivo".to_string());
    }
    let mut data = Vec::new();
    if file.seek(SeekFrom::Start(offset)).and_then(|_| file.take(CHUNK as u64).read_to_end(&mut data)).is_err() {
        return Ok(Served::Gone);
    }
    Ok(Served::Chunk { total, data })
}

pub(crate) fn encode(data: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(data)
}

pub(crate) fn decode(text: &str) -> Result<Vec<u8>, String> {
    if text.len() > CHUNK / 3 * 4 + 8 {
        return Err("El otro aparato ha mandado un trozo de archivo que no encaja".to_string());
    }
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .map_err(|_| "El otro aparato ha mandado un trozo de archivo que no encaja".to_string())
}

pub(crate) enum Progress {
    More,
    Done,
    /// The other device says the file is bigger than an attachment may be: nothing is kept.
    TooBig,
}

/// A file on its way in: written to a temp file, renamed to its name when it is whole, removed if it is dropped
/// before.
pub(crate) struct Incoming {
    pub name: String,
    dir: PathBuf,
    tmp: PathBuf,
    file: Option<fs::File>,
    total: Option<u64>,
    received: u64,
}

impl Incoming {
    pub fn new(dir: &Path, name: &str) -> Result<Self, String> {
        fs::create_dir_all(dir).map_err(|e| format!("No se pudo guardar el archivo: {e}"))?;
        crate::fsprivate::keep_private(dir);
        let tmp = dir.join(format!("{TMP_PREFIX}{}", Uuid::new_v4()));
        let file = fs::File::create(&tmp).map_err(|e| format!("No se pudo guardar el archivo: {e}"))?;
        Ok(Incoming {
            name: name.to_string(),
            dir: dir.to_path_buf(),
            tmp,
            file: Some(file),
            total: None,
            received: 0,
        })
    }

    /// Where the next chunk has to start.
    pub fn offset(&self) -> u64 {
        self.received
    }

    pub fn push(&mut self, offset: u64, total: u64, data: &[u8]) -> Result<Progress, String> {
        let misfit = || "El otro aparato ha mandado un trozo de archivo que no encaja".to_string();
        if total > MAX_ATTACHMENT_BYTES {
            return Ok(Progress::TooBig);
        }
        if offset != self.received || self.total.is_some_and(|t| t != total) || data.len() > CHUNK {
            return Err(misfit());
        }
        let end = self.received + data.len() as u64;
        // a chunk that does not move forward would keep the session busy for nothing
        if end > total || (data.is_empty() && end < total) {
            return Err(misfit());
        }
        self.total = Some(total);
        let file = self.file.as_mut().ok_or_else(misfit)?;
        file.write_all(data).map_err(|e| format!("No se pudo guardar el archivo: {e}"))?;
        self.received = end;
        if end < total {
            return Ok(Progress::More);
        }
        // closed before it is renamed (Windows will not move an open file)
        drop(self.file.take());
        fs::rename(&self.tmp, self.dir.join(&self.name)).map_err(|e| format!("No se pudo guardar el archivo: {e}"))?;
        crate::fsprivate::keep_private(&self.dir.join(&self.name));
        Ok(Progress::Done)
    }
}

impl Drop for Incoming {
    fn drop(&mut self) {
        drop(self.file.take());
        // after a successful rename there is nothing at `tmp`, and this fails harmlessly
        let _ = fs::remove_file(&self.tmp);
    }
}
