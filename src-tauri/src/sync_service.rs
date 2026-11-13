//! Syncing between devices, inside the app: the settings (off until the user turns it on), the key that is this
//! device's identity, the node that listens while the app is open, and the commands the page uses.
//!
//! The key is a file in the data folder, readable by its owner only, like the database it belongs with: a copy of
//! that folder is a copy of the device (its id is in the database), so nothing is gained by keeping the key
//! elsewhere. A key that cannot be read is an error, never a new key: a new one would leave every paired device
//! not knowing this one.

use crate::attachments::AttachmentsDir;
use crate::db::DbState;
use crate::sync_net::{clean_name, Host, Node, Paired};
use crate::sync_session::Summary;
use iroh::SecretKey;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tauri::{AppHandle, Emitter, Manager, State};
use tokio::sync::Mutex;

/// What the network layer needs from the app.
#[derive(Clone)]
pub struct AppHost(AppHandle);

impl Host for AppHost {
    fn with_db<R>(&self, f: impl FnOnce(&Connection) -> Result<R, String>) -> Result<R, String> {
        let state = self.0.state::<DbState>();
        // what arrives from another device is not for Ctrl+Z to undo: it is the other device's doing
        let guard = state.0.lock().map_err(|_| "No se pudo sincronizar".to_string())?.untracked();
        f(&guard)
    }

    fn files(&self) -> PathBuf {
        self.0.state::<AttachmentsDir>().0.clone()
    }

    fn synced(&self, summary: &Summary) {
        if summary.applied > 0 {
            // the page reads again what it shows
            let _ = self.0.emit("sync-changed", ());
        }
    }
}

#[derive(Default)]
pub struct SyncState {
    node: Mutex<Option<Arc<Node<AppHost>>>>,
}

// -------------------------------------------------------------- settings

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(default)]
struct Config {
    enabled: bool,
    /// How this device is shown on the others (they get it when pairing).
    name: String,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            enabled: false,
            // nothing personal: the name of the computer can carry the name of its owner
            name: format!("AlbaRo Notes ({})", std::env::consts::OS),
        }
    }
}

fn data_dir(app: &AppHandle) -> Result<PathBuf, String> {
    app.path().app_data_dir().map_err(|e| e.to_string())
}

fn load_config(path: &Path) -> Config {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|t| serde_json::from_str::<Config>(&t).ok())
        .filter(|c| clean_name(&c.name).is_ok())
        .unwrap_or_default()
}

/// Written whole to a temp file and renamed, so a crash leaves the old settings, not half of the new.
fn write_private(path: &Path, text: &str) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, text).map_err(|e| format!("No se pudo guardar el archivo: {e}"))?;
    crate::fsprivate::keep_private(&tmp);
    std::fs::rename(&tmp, path).map_err(|e| format!("No se pudo guardar el archivo: {e}"))
}

fn save_config(path: &Path, config: &Config) -> Result<(), String> {
    write_private(path, &serde_json::to_string(config).map_err(|e| e.to_string())?)
}

// ------------------------------------------------------------------- key

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn from_hex(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.is_ascii() {
        return None;
    }
    let mut out = [0u8; 32];
    for (byte, pair) in out.iter_mut().zip(text.as_bytes().chunks(2)) {
        *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(out)
}

/// The key of this device: read from its file, or made the first time.
fn load_key(path: &Path) -> Result<SecretKey, String> {
    match std::fs::read_to_string(path) {
        Ok(text) => from_hex(text.trim())
            .map(|bytes| SecretKey::from_bytes(&bytes))
            .ok_or_else(|| "La clave de este aparato está dañada; no se cambia para no perder los emparejamientos".to_string()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let key = SecretKey::generate();
            write_private(path, &to_hex(&key.to_bytes()))?;
            Ok(key)
        }
        Err(e) => Err(format!("No se pudo leer la clave de este aparato: {e}")),
    }
}

// ------------------------------------------------------------------ node

async fn start_node(app: &AppHandle) -> Result<Arc<Node<AppHost>>, String> {
    let dir = data_dir(app)?;
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let key = load_key(&dir.join("sync-key"))?;
    let config = load_config(&dir.join("sync-config.json"));
    let node = Node::start(AppHost(app.clone()), key, config.name, None).await?;
    node.run();
    Ok(Arc::new(node))
}

/// At startup: if syncing was turned on, listen again.
pub fn start(app: AppHandle) {
    tauri::async_runtime::spawn(async move {
        let enabled = data_dir(&app).map(|d| load_config(&d.join("sync-config.json")).enabled).unwrap_or(false);
        if !enabled {
            return;
        }
        match start_node(&app).await {
            Ok(node) => *app.state::<SyncState>().node.lock().await = Some(node),
            Err(e) => eprintln!("syncing could not start: {e}"),
        }
    });
}

async fn running(state: &SyncState) -> Result<Arc<Node<AppHost>>, String> {
    state.node.lock().await.clone().ok_or_else(|| "La sincronización está apagada".to_string())
}

// -------------------------------------------------------------- commands

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerInfo {
    id: String,
    name: String,
    /// `YYYY-MM-DD HH:MM:SS` (UTC), empty if they never synced.
    last_sync: String,
    /// Whether this device knows where the other is (otherwise the other has to start it).
    can_start: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    enabled: bool,
    name: String,
    device_id: String,
    pairing_open: bool,
    peers: Vec<PeerInfo>,
}

fn peers(conn: &Connection) -> Result<Vec<PeerInfo>, String> {
    let mut stmt = conn
        .prepare("SELECT id, name, last_sync, addrs FROM sync_peers ORDER BY name, id")
        .map_err(|e| e.to_string())?;
    let rows = stmt
        .query_map([], |r| {
            Ok(PeerInfo {
                id: r.get(0)?,
                name: r.get(1)?,
                last_sync: r.get(2)?,
                can_start: !r.get::<_, String>(3)?.is_empty(),
            })
        })
        .map_err(|e| e.to_string())?;
    rows.collect::<Result<_, _>>().map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn sync_status(app: AppHandle, state: State<'_, SyncState>) -> Result<Status, String> {
    let config = load_config(&data_dir(&app)?.join("sync-config.json"));
    let node = state.node.lock().await.clone();
    let host = AppHost(app);
    let (device_id, peers) = host.with_db(|c| Ok((crate::sync::device_id(c).map_err(|e| e.to_string())?, peers(c)?)))?;
    Ok(Status {
        enabled: node.is_some(),
        name: config.name,
        device_id,
        pairing_open: node.is_some_and(|n| n.pairing_open()),
        peers,
    })
}

/// Turns syncing on (starts listening) or off (stops). Off by default.
#[tauri::command]
pub async fn sync_set_enabled(app: AppHandle, state: State<'_, SyncState>, enabled: bool) -> Result<(), String> {
    let path = data_dir(&app)?.join("sync-config.json");
    let mut slot = state.node.lock().await;
    if enabled && slot.is_none() {
        *slot = Some(start_node(&app).await?);
    } else if !enabled {
        if let Some(node) = slot.take() {
            node.stop().await;
        }
    }
    save_config(&path, &Config { enabled, ..load_config(&path) })
}

/// Renames this device. The others see the new name the next time they pair.
#[tauri::command]
pub async fn sync_set_name(app: AppHandle, state: State<'_, SyncState>, name: String) -> Result<(), String> {
    let path = data_dir(&app)?.join("sync-config.json");
    let name = clean_name(&name)?;
    save_config(&path, &Config { name, ..load_config(&path) })?;
    // the node introduces itself with the name it started with
    let mut slot = state.node.lock().await;
    if let Some(node) = slot.take() {
        node.stop().await;
        *slot = Some(start_node(&app).await?);
    }
    Ok(())
}

/// Opens the pairing window and returns the code to show (as text, for another device to type or scan).
#[tauri::command]
pub async fn sync_offer_pairing(state: State<'_, SyncState>) -> Result<String, String> {
    running(&state).await?.offer_pairing().await
}

#[tauri::command]
pub async fn sync_cancel_pairing(state: State<'_, SyncState>) -> Result<(), String> {
    running(&state).await?.cancel_pairing();
    Ok(())
}

/// Pairs with the device that shows this code.
#[tauri::command]
pub async fn sync_pair(state: State<'_, SyncState>, code: String) -> Result<Paired, String> {
    running(&state).await?.pair(&code).await
}

#[tauri::command]
pub async fn sync_now(state: State<'_, SyncState>, peer: String) -> Result<Summary, String> {
    // the node is taken out of the lock first: a sync can take minutes
    running(&state).await?.sync_with(&peer).await
}

/// Forgets a paired device. It does not take back what that device already has.
#[tauri::command]
pub async fn sync_forget(app: AppHandle, peer: String) -> Result<(), String> {
    AppHost(app).with_db(|c| c.execute("DELETE FROM sync_peers WHERE id = ?1", [&peer]).map(|_| ()).map_err(|e| e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("albaro-svc-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_key_is_made_once_and_kept() {
        let dir = scratch();
        let path = dir.join("sync-key");
        let first = load_key(&path).unwrap();
        assert_eq!(load_key(&path).unwrap().to_bytes(), first.to_bytes(), "the same key every time");
        assert_eq!(std::fs::read_to_string(&path).unwrap().len(), 64);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A key that does not read is never replaced: a new one would unpair the device from all the others.
    #[test]
    fn a_damaged_key_is_an_error_and_is_left_alone() {
        let dir = scratch();
        let path = dir.join("sync-key");
        for bad in ["", "abc", &"zz".repeat(32), &"é".repeat(32), &"a".repeat(65)] {
            std::fs::write(&path, bad).unwrap();
            assert!(load_key(&path).unwrap_err().contains("dañada"), "{bad}");
            assert_eq!(std::fs::read_to_string(&path).unwrap(), bad, "not rewritten");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn hex_round_trips() {
        let bytes: [u8; 32] = std::array::from_fn(|i| (i * 8) as u8);
        assert_eq!(from_hex(&to_hex(&bytes)), Some(bytes));
        assert_eq!(from_hex(&to_hex(&bytes).to_uppercase()), Some(bytes));
    }

    #[test]
    fn syncing_is_off_until_turned_on_and_a_bad_file_means_off() {
        let dir = scratch();
        let path = dir.join("sync-config.json");
        assert!(!load_config(&path).enabled, "no file");
        save_config(
            &path,
            &Config {
                enabled: true,
                name: "Mi móvil".into(),
            },
        )
        .unwrap();
        assert_eq!(
            load_config(&path),
            Config {
                enabled: true,
                name: "Mi móvil".into()
            }
        );
        for bad in ["", "{", "[]", r#"{"enabled": true, "name": ""}"#, r#"{"enabled": "yes"}"#] {
            std::fs::write(&path, bad).unwrap();
            assert!(!load_config(&path).enabled, "{bad}");
        }
        // a file with only some fields keeps the defaults for the rest
        std::fs::write(&path, r#"{"enabled": true}"#).unwrap();
        let loaded = load_config(&path);
        assert!(loaded.enabled && loaded.name.starts_with("AlbaRo Notes"));
        let _ = std::fs::remove_dir_all(dir);
    }
}
