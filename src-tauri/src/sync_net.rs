//! Syncing between devices, the network: QUIC connections between devices that know each other's public key,
//! carrying the messages of `sync_session` (and, once, the pairing).
//!
//! - **No servers.** The endpoint is built with `Builder::empty()`: no relay, no address lookup service, nothing
//!   that goes to the internet. A device is found only by the addresses it gave when it was paired (the last ones
//!   known). Those addresses must be of a local network: a pairing code naming a public address is refused, so
//!   that a code cannot make the app send packets to the internet.
//! - **Who may connect.** The key of a device is its identity, and QUIC proves it in the handshake. A connection for
//!   syncing is kept only if its key is the one of a paired device (`sync_peers`), and the `Hello` that follows must
//!   name that very device. Pairing is the only way in for a stranger, and it only works while a window opened by
//!   hand is open (two minutes, five wrong tries) with a secret of a single use that comes in the code.
//! - **Nothing is held while waiting.** The database is locked only while a message is handled (`Host::with_db`),
//!   never across an `await`.
//!
//! Known limits: the addresses of a device are those of the pairing code; if its address changes, syncing does not
//! find it until it is paired again (an automatic search on the local network will cover it). Handling a message
//! blocks a thread of the runtime for as long as the database takes.

use crate::sync_session::{Msg, Session, Summary};
use iroh::endpoint::{Builder, Connection, QuicTransportConfig, RecvStream, SendStream};
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey, TransportAddr};
use rusqlite::{Connection as Db, OptionalExtension};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use tokio::time::timeout;

pub(crate) const SYNC_ALPN: &[u8] = b"albaro-notes/sync/1";
pub(crate) const PAIR_ALPN: &[u8] = b"albaro-notes/pair/1";
/// The biggest message: a row may be 32 MiB (`sync::LIMITS`) and is escaped inside the JSON.
const MAX_FRAME: usize = 72 * 1024 * 1024;
/// A pairing message is a few hundred bytes. Anyone on the network can open a pairing connection, so it gets a
/// small limit: nothing big is allocated for a device that has not proved anything.
const PAIR_FRAME_MAX: usize = 4 * 1024;
/// Without a message for this long, the other device is given up on.
const IDLE: Duration = Duration::from_secs(60);
const SESSION_MAX: Duration = Duration::from_secs(30 * 60);
const CONNECT: Duration = Duration::from_secs(15);
/// The first try at the addresses a device gave: a device that is there answers in milliseconds, so a short wait
/// before looking for it elsewhere on the network (its address may have changed).
const FIRST_TRY: Duration = Duration::from_secs(5);
/// How many other addresses of the local network are tried at most when the known ones do not answer.
const MAX_SCAN: usize = 1024;
/// The other device's greeting comes as soon as the stream opens: without it after this long, the connection is
/// not working.
const GREETING: Duration = Duration::from_secs(5);
const PAIR_WINDOW: Duration = Duration::from_secs(120);
const PAIR_TRIES: u32 = 5;
/// Connections being handled at once: a device on the network cannot make this one do unlimited work.
const MAX_HANDSHAKES: usize = 4;

/// What the network needs from the app: the database (locked only for as long as the closure runs) and the folder
/// of attachments.
pub(crate) trait Host: Clone + Send + Sync + 'static {
    fn with_db<R>(&self, f: impl FnOnce(&Db) -> Result<R, String>) -> Result<R, String>;
    fn files(&self) -> PathBuf;
    /// A session ended well (the app tells the page, so that it reads again what changed).
    fn synced(&self, _summary: &Summary) {}
}

// -------------------------------------------------------------- the code

/// What a device shows (as a QR or as text) for another one to pair with it.
#[derive(Debug, PartialEq)]
pub(crate) struct Code {
    pub id: EndpointId,
    secret: String,
    pub addrs: Vec<SocketAddr>,
}

/// An address of a local network (or of this machine, only in the tests): never one of the internet.
fn local_addr(addr: &SocketAddr) -> bool {
    let ip = addr.ip();
    if ip.is_unspecified() || ip.is_multicast() || addr.port() == 0 {
        return false;
    }
    if ip.is_loopback() {
        return cfg!(test);
    }
    !crate::attachments::ip_is_public(ip)
}

fn invalid<T>() -> Result<T, String> {
    Err("El código de emparejamiento no es válido".to_string())
}

impl Code {
    pub fn encode(&self) -> String {
        let addrs: Vec<String> = self.addrs.iter().map(SocketAddr::to_string).collect();
        format!("albaro:1:{}:{}:{}", self.id, self.secret, addrs.join(","))
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let text = text.trim();
        if text.len() > 1024 {
            return invalid();
        }
        let mut parts = text.splitn(5, ':');
        let (Some("albaro"), Some("1"), Some(id), Some(secret), Some(addrs)) = (parts.next(), parts.next(), parts.next(), parts.next(), parts.next()) else {
            return invalid();
        };
        let id: EndpointId = id.parse().or_else(|_| invalid())?;
        if secret.len() != 32 || !secret.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return invalid();
        }
        let addrs: Vec<SocketAddr> = addrs.split(',').map(|a| a.parse().or_else(|_| invalid())).collect::<Result<_, _>>()?;
        if addrs.is_empty() || addrs.len() > 8 {
            return invalid();
        }
        if !addrs.iter().all(local_addr) {
            return Err("El código apunta a una dirección que no es de una red local".to_string());
        }
        Ok(Code {
            id,
            secret: secret.to_string(),
            addrs,
        })
    }
}

fn same_secret(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

// ----------------------------------------------------------------- peers

/// A device name that can be shown: no control characters, at most 64 characters, not empty.
pub(crate) fn clean_name(name: &str) -> Result<String, String> {
    let name: String = name.chars().filter(|c| !c.is_control()).take(64).collect::<String>().trim().to_string();
    if name.is_empty() {
        return Err("El nombre del otro aparato no es válido".to_string());
    }
    Ok(name)
}

/// Remembers a device as paired (replacing what was known of the same device or key: a fresh start).
fn add_peer(conn: &Db, id: &str, name: &str, key: &EndpointId, addrs: &[SocketAddr]) -> Result<(), String> {
    if !crate::validate::is_uuid(id) {
        return Err("El nombre del otro aparato no es válido".to_string());
    }
    let addrs: Vec<String> = addrs.iter().map(SocketAddr::to_string).collect();
    conn.execute("DELETE FROM sync_peers WHERE id = ?1 OR public_key = ?2", (id, key.to_string()))
        .and_then(|_| {
            conn.execute(
                "INSERT INTO sync_peers (id, name, public_key, addrs) VALUES (?1, ?2, ?3, ?4)",
                (id, name, key.to_string(), addrs.join(",")),
            )
        })
        .map_err(|e| format!("No se pudo emparejar: {e}"))?;
    Ok(())
}

/// The device id of the paired device that has this key.
fn peer_of_key(conn: &Db, key: &EndpointId) -> Result<Option<String>, String> {
    conn.query_row("SELECT id FROM sync_peers WHERE public_key = ?1", [key.to_string()], |r| r.get(0))
        .optional()
        .map_err(|e| format!("No se pudo sincronizar: {e}"))
}

/// Where to find a paired device: its key and the addresses it gave.
fn peer_target(conn: &Db, id: &str) -> Result<Option<(EndpointId, Vec<SocketAddr>)>, String> {
    let row: Option<(String, String)> = conn
        .query_row("SELECT public_key, addrs FROM sync_peers WHERE id = ?1", [id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()
        .map_err(|e| format!("No se pudo sincronizar: {e}"))?;
    Ok(row.and_then(|(key, addrs)| Some((key.parse().ok()?, addrs.split(',').filter_map(|a| a.parse().ok()).filter(local_addr).collect()))))
}

/// Where else a device may be when the addresses it gave do not answer (the router gave it another one): the
/// other hosts of this device's own /24 networks, at the ports it was known by. Only addresses of a local network
/// (`local_addr`), never more than `MAX_SCAN`; who answers is decided by its key, so a wrong guess costs a packet.
fn scan_candidates(own: &[SocketAddr], known: &[SocketAddr]) -> Vec<SocketAddr> {
    let ports: Vec<u16> = known.iter().map(SocketAddr::port).collect::<HashSet<_>>().into_iter().take(4).collect();
    let mut seen: HashSet<SocketAddr> = known.iter().copied().collect();
    let mut out = Vec::new();
    for mine in own.iter().filter(|a| local_addr(a)) {
        let IpAddr::V4(ip) = mine.ip() else { continue };
        let [a, b, c, _] = ip.octets();
        for host in 1..=254u8 {
            let candidate = Ipv4Addr::new(a, b, c, host);
            if candidate == ip {
                continue;
            }
            for port in &ports {
                let addr = SocketAddr::new(candidate.into(), *port);
                if out.len() < MAX_SCAN && seen.insert(addr) {
                    out.push(addr);
                }
            }
        }
    }
    out
}

/// Notes where a paired device was just reached from (or reached us from): its address changes when the router hands
/// out another one, and this is how the next sync finds it without pairing again. The new one goes first; the old ones
/// stay (a device with two networks is reached by either), up to 8.
fn learn_addr<H: Host>(host: &H, peer: &str, conn: &Connection) {
    let paths = conn.paths();
    let reached = paths.iter().find(|p| p.is_selected()).and_then(|p| match p.remote_addr() {
        TransportAddr::Ip(addr) => Some(*addr),
        _ => None,
    });
    let Some(addr) = reached.filter(local_addr) else { return };
    // a failure to write this down must not spoil a sync that worked
    let _ = host.with_db(|c| {
        let old: String = c.query_row("SELECT addrs FROM sync_peers WHERE id = ?1", [peer], |r| r.get(0)).map_err(|e| e.to_string())?;
        let mut all = vec![addr.to_string()];
        all.extend(old.split(',').filter(|a| !a.is_empty() && *a != addr.to_string()).map(str::to_string));
        all.truncate(8);
        c.execute("UPDATE sync_peers SET addrs = ?1 WHERE id = ?2", (all.join(","), peer))
            .map(|_| ())
            .map_err(|e| e.to_string())
    });
}

// ---------------------------------------------------------------- frames

fn lost<T>(e: impl std::fmt::Display) -> Result<T, String> {
    // the network library words its errors in English: they go to the log, the person gets a text that can be translated
    eprintln!("sync: connection lost: {e}");
    Err("Se perdió la conexión con el otro aparato".to_string())
}

/// A message is its length (4 bytes, big endian) and its JSON.
async fn write_frame<T: Serialize>(send: &mut SendStream, msg: &T) -> Result<(), String> {
    let body = serde_json::to_vec(msg).map_err(|_| "No se pudo enviar al otro aparato".to_string())?;
    if body.len() > MAX_FRAME {
        return Err("No se pudo enviar al otro aparato".to_string());
    }
    let mut out = Vec::with_capacity(body.len() + 4);
    out.extend_from_slice(&u32::try_from(body.len()).unwrap_or(u32::MAX).to_be_bytes());
    out.extend_from_slice(&body);
    send.write_all(&out).await.or_else(lost)
}

/// Fills `buf`; `false` if the other side had finished before sending anything.
async fn fill(recv: &mut RecvStream, buf: &mut [u8]) -> Result<bool, String> {
    let mut done = 0;
    while done < buf.len() {
        let Some(rest) = buf.get_mut(done..) else { break };
        match recv.read(rest).await.or_else(lost)? {
            Some(n) => done += n,
            None if done == 0 => return Ok(false),
            None => return Err("El otro aparato cortó la conexión".to_string()),
        }
    }
    Ok(true)
}

async fn read_frame<T: DeserializeOwned>(recv: &mut RecvStream, wait: Duration, max: usize) -> Result<Option<T>, String> {
    let silent = || "El otro aparato no responde".to_string();
    let mut head = [0u8; 4];
    if !timeout(wait, fill(recv, &mut head)).await.map_err(|_| silent())?? {
        return Ok(None);
    }
    let len = usize::try_from(u32::from_be_bytes(head)).unwrap_or(usize::MAX);
    if len > max {
        return Err("El otro aparato ha mandado un mensaje demasiado grande".to_string());
    }
    let mut body = vec![0u8; len];
    if !timeout(wait, fill(recv, &mut body)).await.map_err(|_| silent())?? {
        return Err("El otro aparato cortó la conexión".to_string());
    }
    serde_json::from_slice(&body)
        .map(Some)
        .map_err(|_| "El otro aparato ha mandado un mensaje ilegible".to_string())
}

// --------------------------------------------------------------- pairing

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum PairMsg {
    /// `addrs` are where the device that reads the code can be found (so that either can start a sync).
    Hello {
        secret: String,
        device: String,
        name: String,
        addrs: Vec<String>,
    },
    Accept {
        device: String,
        name: String,
    },
    Refused,
}

struct Offer {
    secret: String,
    until: Instant,
    tries: u32,
}

/// A device that has just been paired, for the interface to show.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct Paired {
    pub id: String,
    pub name: String,
}

fn window_open(offer: &Mutex<Option<Offer>>) -> bool {
    offer.lock().is_ok_and(|o| o.as_ref().is_some_and(|o| Instant::now() < o.until && o.tries < PAIR_TRIES))
}

pub(crate) struct Node<H: Host> {
    host: H,
    endpoint: Endpoint,
    name: String,
    offer: Arc<Mutex<Option<Offer>>>,
    permits: Arc<Semaphore>,
}

impl<H: Host> Node<H> {
    /// Binds the endpoint (`bind`: a given address, for the tests; `None`: every interface, any port) with the
    /// key of this device. It does not accept anything until `run`.
    pub async fn start(host: H, key: SecretKey, name: String, bind: Option<SocketAddr>) -> Result<Self, String> {
        let mut builder = Builder::empty()
            .crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .secret_key(key)
            // Some Wi-Fi drivers (seen on a Samsung phone) fail the first big segmented send with an I/O error: the
            // burst is lost and that connection never recovers, so the first sync after the app starts hangs for 30 s.
            // Segmentation only saves CPU on bulk transfers, and a sync is not worth that risk.
            .transport_config(QuicTransportConfig::builder().enable_segmentation_offload(false).build())
            .alpns(vec![SYNC_ALPN.to_vec(), PAIR_ALPN.to_vec()]);
        if let Some(addr) = bind {
            builder = builder
                .clear_ip_transports()
                .bind_addr(addr)
                .inspect_err(|e| eprintln!("sync: could not open the network: {e}"))
                .map_err(|_| "No se pudo abrir la red".to_string())?;
        }
        let endpoint = builder
            .bind()
            .await
            .inspect_err(|e| eprintln!("sync: could not open the network: {e}"))
            .map_err(|_| "No se pudo abrir la red".to_string())?;
        Ok(Node {
            host,
            endpoint,
            name: clean_name(&name)?,
            offer: Arc::new(Mutex::new(None)),
            permits: Arc::new(Semaphore::new(MAX_HANDSHAKES)),
        })
    }

    pub fn id(&self) -> EndpointId {
        self.endpoint.id()
    }

    /// The UDP port it listens on (IPv4).
    pub fn port(&self) -> Option<u16> {
        self.endpoint.bound_sockets().iter().find(|a| a.is_ipv4()).map(SocketAddr::port)
    }

    /// Starts accepting connections (until `stop`).
    pub fn run(&self) {
        let (endpoint, host, offer, permits, name) = (self.endpoint.clone(), self.host.clone(), self.offer.clone(), self.permits.clone(), self.name.clone());
        tokio::spawn(async move {
            while let Some(incoming) = endpoint.accept().await {
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    incoming.refuse();
                    continue;
                };
                let (host, offer, name) = (host.clone(), offer.clone(), name.clone());
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Ok(connecting) = incoming.accept() {
                        if let Ok(conn) = connecting.await {
                            // an error here ends only this connection: there is nobody to tell, so it goes to the log
                            if let Err(e) = Self::handle(&host, &offer, &name, conn).await {
                                eprintln!("sync: a session this device answered ended with an error: {e}");
                            }
                        }
                    }
                });
            }
        });
    }

    pub async fn stop(&self) {
        self.cancel_pairing();
        self.endpoint.close().await;
    }

    /// Whether a pairing code is out and still good.
    pub fn pairing_open(&self) -> bool {
        window_open(&self.offer)
    }

    async fn handle(host: &H, offer: &Mutex<Option<Offer>>, name: &str, conn: Connection) -> Result<(), String> {
        let remote = conn.remote_id();
        match conn.alpn() {
            a if a == SYNC_ALPN => {
                let Some(peer) = host.with_db(|c| peer_of_key(c, &remote))? else {
                    conn.close(1u32.into(), b"not paired");
                    return Ok(());
                };
                // before the session: once it is over the connection is closing and has no path left to ask about
                learn_addr(host, &peer, &conn);
                let summary = run_sync(host, &conn, false, &peer, &mut false).await?;
                touch_peer(host, &peer)?;
                host.synced(&summary);
                Ok(())
            }
            a if a == PAIR_ALPN => Self::answer_pairing(host, offer, name, &conn).await,
            _ => {
                conn.close(2u32.into(), b"unknown protocol");
                Ok(())
            }
        }
    }

    // ----- pairing: the device that shows the code

    /// Opens the pairing window (two minutes, one code) and returns the code to show. A new one replaces the old.
    pub async fn offer_pairing(&self) -> Result<String, String> {
        let secret = uuid::Uuid::new_v4().simple().to_string();
        let code = Code {
            id: self.id(),
            secret: secret.clone(),
            addrs: self.own_addrs().await?,
        };
        *self.offer.lock().map_err(|_| "No se pudo abrir el emparejamiento".to_string())? = Some(Offer {
            secret,
            until: Instant::now() + PAIR_WINDOW,
            tries: 0,
        });
        Ok(code.encode())
    }

    /// Where this device can be reached on a local network (the interfaces take a moment to be found).
    async fn own_addrs(&self) -> Result<Vec<SocketAddr>, String> {
        for _ in 0..20 {
            let addrs: Vec<SocketAddr> = self.endpoint.addr().ip_addrs().copied().filter(local_addr).take(8).collect();
            if !addrs.is_empty() {
                return Ok(addrs);
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Err("No se encontró la dirección de este aparato en la red local: conéctate a una red".to_string())
    }

    pub fn cancel_pairing(&self) {
        if let Ok(mut offer) = self.offer.lock() {
            *offer = None;
        }
    }

    async fn answer_pairing(host: &H, offer: &Mutex<Option<Offer>>, name: &str, conn: &Connection) -> Result<(), String> {
        // Nobody is being paired: nothing is read from a device that has not proved anything.
        if !window_open(offer) {
            conn.close(3u32.into(), b"pairing is closed");
            return Ok(());
        }
        let (mut send, mut recv) = timeout(CONNECT, conn.accept_bi())
            .await
            .map_err(|_| "El otro aparato no responde".to_string())?
            .or_else(lost)?;
        let Some(PairMsg::Hello {
            secret,
            device,
            name: other,
            addrs,
        }) = read_frame(&mut recv, Duration::from_secs(10), PAIR_FRAME_MAX).await?
        else {
            return Ok(());
        };
        // Decided under the lock, in one step: a window that is shut, expired or out of tries answers nobody, and a
        // right secret is used up as it is taken.
        let allowed = {
            let mut guard = offer.lock().map_err(|_| "No se pudo emparejar".to_string())?;
            match guard.as_mut() {
                Some(o) if Instant::now() < o.until && o.tries < PAIR_TRIES => {
                    if same_secret(&o.secret, &secret) {
                        *guard = None;
                        true
                    } else {
                        o.tries += 1;
                        false
                    }
                }
                _ => false,
            }
        };
        if !allowed {
            write_frame(&mut send, &PairMsg::Refused).await?;
            let _ = send.finish();
            let _ = timeout(Duration::from_secs(2), conn.closed()).await;
            return Ok(());
        }
        let key = conn.remote_id();
        let other = clean_name(&other)?;
        let addrs: Vec<SocketAddr> = addrs.iter().filter_map(|a| a.parse().ok()).filter(local_addr).take(8).collect();
        let id = host.with_db(|c| {
            add_peer(c, &device, &other, &key, &addrs)?;
            crate::sync::device_id(c).map_err(|e| format!("No se pudo emparejar: {e}"))
        })?;
        write_frame(
            &mut send,
            &PairMsg::Accept {
                device: id,
                name: name.to_string(),
            },
        )
        .await?;
        let _ = send.finish();
        let _ = timeout(Duration::from_secs(5), conn.closed()).await;
        Ok(())
    }

    // ----- pairing: the device that reads the code

    pub async fn pair(&self, code: &str) -> Result<Paired, String> {
        let code = Code::parse(code)?;
        let mut target = EndpointAddr::new(code.id);
        for addr in &code.addrs {
            target = target.with_ip_addr(*addr);
        }
        let conn = connect(&self.endpoint, target, PAIR_ALPN).await?;
        let own = self.host.with_db(|c| crate::sync::device_id(c).map_err(|e| format!("No se pudo emparejar: {e}")))?;
        let addrs = self.own_addrs().await.map(|a| a.iter().map(SocketAddr::to_string).collect()).unwrap_or_default();
        let (mut send, mut recv) = conn.open_bi().await.or_else(lost)?;
        write_frame(
            &mut send,
            &PairMsg::Hello {
                secret: code.secret.clone(),
                device: own,
                name: self.name.clone(),
                addrs,
            },
        )
        .await?;
        let answer: Option<PairMsg> = read_frame(&mut recv, Duration::from_secs(10), PAIR_FRAME_MAX).await?;
        let result = match answer {
            Some(PairMsg::Accept { device, name }) => {
                let name = clean_name(&name)?;
                self.host.with_db(|c| add_peer(c, &device, &name, &code.id, &code.addrs))?;
                Ok(Paired { id: device, name })
            }
            _ => Err("El código de emparejamiento no es válido o ha caducado".to_string()),
        };
        let _ = send.finish();
        conn.close(0u32.into(), b"done");
        // let the closing finish before the first sync on a new connection to the same device
        let _ = timeout(Duration::from_secs(1), conn.closed()).await;
        result
    }

    // ----- syncing

    /// Syncs with a paired device, at the addresses it gave.
    pub async fn sync_with(&self, peer: &str) -> Result<Summary, String> {
        let Some((key, addrs)) = self.host.with_db(|c| peer_target(c, peer))? else {
            return Err("Ese aparato no está emparejado".to_string());
        };
        if addrs.is_empty() {
            return Err("No se sabe dónde está el otro aparato: vuelve a emparejarlos".to_string());
        }
        let target_of = |addrs: &[SocketAddr]| addrs.iter().fold(EndpointAddr::new(key), |t, a| t.with_ip_addr(*a));
        let started = Instant::now();
        let mut target = target_of(&addrs);
        let mut first = connect_within(&self.endpoint, target.clone(), SYNC_ALPN, FIRST_TRY).await;
        if first.is_err() {
            // not where it said it was? the router may have given it another address: look around this network too
            let own: Vec<SocketAddr> = self.endpoint.addr().ip_addrs().copied().collect();
            let more = scan_candidates(&own, &addrs);
            if !more.is_empty() {
                let all: Vec<SocketAddr> = addrs.iter().chain(&more).copied().collect();
                target = target_of(&all);
                // the error of the first try is the one to show: it says what to check
                first = connect(&self.endpoint, target.clone(), SYNC_ALPN).await.map_err(|_| first.err().unwrap_or_default());
            }
        }
        let mut conn = first.inspect_err(|_| eprintln!("sync: no connection after {:?}", started.elapsed()))?;
        let connected = started.elapsed();
        let mut retried = false;
        loop {
            learn_addr(&self.host, peer, &conn);
            let mut greeted = false;
            match run_sync(&self.host, &conn, true, peer, &mut greeted).await {
                Ok(summary) => {
                    touch_peer(&self.host, peer)?;
                    self.host.synced(&summary);
                    return Ok(summary);
                }
                // A connection that opened but never greeted has been seen right after pairing (not understood, and
                // not reproduced at will): once more on a new connection, instead of making the person press again.
                Err(_) if !greeted && !retried => {
                    retried = true;
                    conn.close(4u32.into(), b"no greeting");
                    conn = connect(&self.endpoint, target.clone(), SYNC_ALPN).await?;
                }
                Err(e) => {
                    // a failure that took long is easier to explain with this: how long each phase lasted
                    eprintln!(
                        "sync: failed after {:?} (connected at {connected:?}, greeted: {greeted}, retried: {retried})",
                        started.elapsed()
                    );
                    return Err(e);
                }
            }
        }
    }
}

/// Notes that a sync with this device just ended well (on both sides: the one that called and the one that answered).
fn touch_peer<H: Host>(host: &H, peer: &str) -> Result<(), String> {
    host.with_db(|c| {
        c.execute("UPDATE sync_peers SET last_sync = datetime('now') WHERE id = ?1", [peer])
            .map(|_| ())
            .map_err(|e| e.to_string())
    })
}

async fn connect(endpoint: &Endpoint, target: EndpointAddr, alpn: &[u8]) -> Result<Connection, String> {
    connect_within(endpoint, target, alpn, CONNECT).await
}

async fn connect_within(endpoint: &Endpoint, target: EndpointAddr, alpn: &[u8], wait: Duration) -> Result<Connection, String> {
    match timeout(wait, endpoint.connect(target, alpn)).await {
        Ok(Ok(conn)) => Ok(conn),
        Ok(Err(e)) => {
            eprintln!("sync: could not connect: {e}");
            Err("No se pudo conectar con el otro aparato".to_string())
        }
        Err(_) => Err("No se encuentra el otro aparato: comprueba que está abierto y en la misma red. Si es un ordenador, prueba a sincronizar desde él: su cortafuegos puede estar bloqueando la entrada".to_string()),
    }
}

/// One session over a connection. `dialer` is the side that opened it: it opens the stream and closes the
/// connection at the end (the other waits for that, so that what it sent last is not lost).
/// `greeted` is set once the other device has said hello (so that a caller can tell a connection that never worked
/// from one that broke half way).
async fn run_sync<H: Host>(host: &H, conn: &Connection, dialer: bool, peer: &str, greeted: &mut bool) -> Result<Summary, String> {
    let (mut send, mut recv) = if dialer {
        conn.open_bi().await.or_else(lost)?
    } else {
        timeout(CONNECT, conn.accept_bi())
            .await
            .map_err(|_| "El otro aparato no responde".to_string())?
            .or_else(lost)?
    };
    let files = host.files();
    let mut session = host.with_db(|c| Session::new(c, files))?;
    write_frame(&mut send, &session.hello()).await?;
    let (deadline, mut sent_bye, mut got_bye) = (Instant::now() + SESSION_MAX, false, false);
    loop {
        if session.done() && !sent_bye {
            write_frame(&mut send, &Msg::Bye).await?;
            sent_bye = true;
        }
        if sent_bye && got_bye {
            break;
        }
        // the other device's hello comes as soon as the stream opens: a long silence before it is a lost connection
        let patience = if session.peer().is_none() { GREETING } else { IDLE };
        let wait = patience.min(deadline.saturating_duration_since(Instant::now()));
        if wait.is_zero() {
            return Err("La sincronización se alargó demasiado y se cortó".to_string());
        }
        let msg = match read_frame::<Msg>(&mut recv, wait, MAX_FRAME).await {
            Ok(Some(msg)) => msg,
            // The caller closes the connection as soon as it has our goodbye, and may do so before we read its own.
            // We sent ours only when we had everything and had served everything: it is the end, not a failure.
            Ok(None) if !dialer && sent_bye => break,
            Err(_) if !dialer && sent_bye && conn.close_reason().is_some() => break,
            Ok(None) => return Err("El otro aparato cortó la conexión".to_string()),
            Err(e) => return Err(e),
        };
        if msg == Msg::Bye {
            got_bye = true;
            continue;
        }
        let replies = host.with_db(|c| session.receive(c, msg))?;
        *greeted = session.peer().is_some();
        // the hello has to come from the device whose key this is: a paired device cannot pass for another
        if session.peer().is_some_and(|p| p != peer) {
            return Err("El otro aparato no es el que se emparejó".to_string());
        }
        for reply in replies {
            write_frame(&mut send, &reply).await?;
        }
    }
    let _ = send.finish();
    if dialer {
        conn.close(0u32.into(), b"done");
    } else {
        let _ = timeout(Duration::from_secs(5), conn.closed()).await;
    }
    Ok(session.summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::{export_batch, install_capture, Cursor, LIMITS};
    use crate::{db, tasks};
    use serde_json::json;

    /// The text of a cut connection is one the page can translate: the network library's own words (English) stay in
    /// the log and never reach the person.
    #[test]
    fn a_lost_connection_tells_the_person_a_text_that_can_be_translated() {
        let e = lost::<()>("connection lost").unwrap_err();
        assert_eq!(e, "Se perdió la conexión con el otro aparato");
        assert!(!e.contains("connection"));
    }

    #[derive(Clone)]
    struct TestHost {
        db: Arc<Mutex<Db>>,
        files: PathBuf,
        /// What `synced` was told, in order.
        told: Arc<Mutex<Vec<Summary>>>,
    }

    impl Host for TestHost {
        fn with_db<R>(&self, f: impl FnOnce(&Db) -> Result<R, String>) -> Result<R, String> {
            let guard = self.db.lock().map_err(|_| "poisoned".to_string())?;
            f(&guard)
        }
        fn files(&self) -> PathBuf {
            self.files.clone()
        }
        fn synced(&self, summary: &Summary) {
            self.told.lock().unwrap().push(summary.clone());
        }
    }

    fn host() -> TestHost {
        let conn = Db::open_in_memory().unwrap();
        db::harden(&conn).unwrap();
        db::run_migrations(&conn).unwrap();
        install_capture(&conn).unwrap();
        TestHost {
            db: Arc::new(Mutex::new(conn)),
            files: std::env::temp_dir().join(format!("albaro-net-{}", uuid::Uuid::new_v4())),
            told: Arc::new(Mutex::new(vec![])),
        }
    }

    async fn node(host: &TestHost, name: &str) -> Node<TestHost> {
        node_with(host, name, SecretKey::generate(), "127.0.0.1").await
    }

    /// `ip`: which loopback address it binds (two devices never share an address; 127.0.0.0/8 is all this machine's).
    async fn node_with(host: &TestHost, name: &str, key: SecretKey, ip: &str) -> Node<TestHost> {
        let node = Node::start(host.clone(), key, name.to_string(), Some(format!("{ip}:0").parse().unwrap())).await.unwrap();
        node.run();
        node
    }

    fn run<F: std::future::Future>(f: F) -> F::Output {
        tauri::async_runtime::block_on(f)
    }

    fn rows(host: &TestHost) -> Vec<String> {
        let conn = host.db.lock().unwrap();
        let (mut all, mut after): (Vec<String>, Option<Cursor>) = (vec![], None);
        loop {
            let batch = export_batch(&conn, after.as_ref(), LIMITS, None).unwrap();
            after = batch.next.clone().or(after);
            all.extend(batch.changes.iter().map(|c| format!("{} {} {} {:?}", c.tbl, c.key, c.hlc, c.row)));
            if !batch.more {
                return all;
            }
        }
    }

    fn peers(host: &TestHost) -> Vec<(String, String)> {
        let conn = host.db.lock().unwrap();
        let mut stmt = conn.prepare("SELECT id, name FROM sync_peers ORDER BY name").unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect()
    }

    fn device(host: &TestHost) -> String {
        host.with_db(|c| crate::sync::device_id(c).map_err(|e| e.to_string())).unwrap()
    }

    fn doc(file: &str) -> serde_json::Value {
        json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "una frase larga de corrido"}]}, {"type": "image", "attrs": {"file": file}}]})
    }

    async fn pair(a: &Node<TestHost>, b: &Node<TestHost>) -> Result<Paired, String> {
        let code = a.offer_pairing().await?;
        b.pair(&code).await
    }

    #[test]
    fn a_code_reads_back_and_refuses_what_is_not_a_local_address() {
        let id = SecretKey::generate().public();
        let secret = "0123456789abcdef0123456789abcdef";
        let good = format!("albaro:1:{id}:{secret}:192.168.1.5:4000,[fe80::1]:4001,10.0.0.2:5");
        let code = Code::parse(&good).unwrap();
        assert_eq!(code.addrs.len(), 3);
        assert_eq!(Code::parse(&code.encode()).unwrap(), code);
        assert_eq!(Code::parse(&format!("  {good}\n")).unwrap(), code);
        let many = ["10.0.0.1:1"; 9].join(",");
        let long = "x".repeat(1100);
        for bad in [
            format!("albaro:1:{id}:{secret}:8.8.8.8:4000"),
            format!("albaro:1:{id}:{secret}:192.168.1.5:4000,1.1.1.1:5"),
            format!("albaro:1:{id}:{secret}:[2606:4700::1111]:4000"),
            format!("albaro:1:{id}:{secret}:0.0.0.0:4000"),
            format!("albaro:1:{id}:{secret}:192.168.1.5:0"),
            format!("albaro:1:{id}:{secret}:"),
            format!("albaro:1:{id}:{secret}:localhost:4000"),
            format!("albaro:2:{id}:{secret}:192.168.1.5:4000"),
            format!("albaro:1:{id}:{}:192.168.1.5:4000", &secret[..31]),
            format!("albaro:1:{id}:{}:192.168.1.5:4000", secret.to_uppercase()),
            format!("albaro:1:nope:{secret}:192.168.1.5:4000"),
            format!("albaro:1:{id}:{secret}:{many}"),
            format!("albaro:1:{id}:{secret}:192.168.1.5:4000,{long}"),
            "algo".to_string(),
            String::new(),
        ] {
            assert!(Code::parse(&bad).is_err(), "{}", bad.chars().take(90).collect::<String>());
        }
    }

    fn stored_addrs(host: &TestHost) -> Vec<String> {
        let conn = host.db.lock().unwrap();
        let addrs: String = conn.query_row("SELECT addrs FROM sync_peers", [], |r| r.get(0)).unwrap();
        addrs.split(',').map(str::to_string).collect()
    }

    #[test]
    fn a_device_is_looked_for_in_its_own_network_and_at_its_known_port_only() {
        let own: Vec<SocketAddr> = vec![
            "192.168.1.107:5000".parse().unwrap(),
            "10.0.0.9:5000".parse().unwrap(),
            "8.8.8.8:5000".parse().unwrap(),
            "[fe80::1]:5000".parse().unwrap(),
        ];
        let known: Vec<SocketAddr> = vec!["192.168.1.250:54904".parse().unwrap()];
        let found = scan_candidates(&own, &known);
        // 254 hosts of each private /24, without this device itself and without the address already tried
        assert_eq!(found.len(), 252 + 253, "{}", found.len()); // 192.168.1.x: 254 minus itself and the known one; 10.0.0.x: 254 minus itself
        assert!(found.contains(&"192.168.1.104:54904".parse().unwrap()));
        assert!(found.contains(&"10.0.0.1:54904".parse().unwrap()));
        assert!(!found.contains(&"192.168.1.107:54904".parse().unwrap()), "not itself");
        assert!(!found.contains(&"192.168.1.250:54904".parse().unwrap()), "not what was already tried");
        assert!(found.iter().all(|a| a.port() == 54904 && local_addr(a)), "only the known port, only local networks");
        assert!(
            found
                .iter()
                .all(|a| a.ip().to_string().starts_with("192.168.1.") || a.ip().to_string().starts_with("10.0.0.")),
            "never a public one"
        );
        // many ports and many networks stay within the cap
        let many: Vec<SocketAddr> = (0..20).map(|i| format!("10.{i}.0.9:5000").parse().unwrap()).collect();
        let ports: Vec<SocketAddr> = (1..30).map(|p| format!("10.0.0.5:{p}00").parse().unwrap()).collect();
        assert!(scan_candidates(&many, &ports).len() <= MAX_SCAN);
        assert!(scan_candidates(&[], &known).is_empty());
    }

    /// The router gives a device another address: the one stored for it is wrong, and the sync still finds it (and
    /// both sides write down where the other really is).
    #[test]
    fn a_device_that_changed_address_is_found_again() {
        let (ha, hb) = (host(), host());
        run(async {
            let key = SecretKey::generate();
            let (a, b) = (node(&ha, "Portátil").await, node_with(&hb, "Móvil", key.clone(), "127.0.0.2").await);
            let code = a.offer_pairing().await.unwrap();
            b.pair(&code).await.unwrap();
            // the phone is restarted: a new endpoint remembers nothing of where the other one was
            b.stop().await;
            drop(b);
            let b = node_with(&hb, "Móvil", key, "127.0.0.2").await;
            let real = stored_addrs(&hb)[0].clone();
            let port = real.rsplit(':').next().unwrap().to_string();
            // b believes a is somewhere it is not (same port, another host of the network)
            let wrong = format!("127.0.0.9:{port}");
            hb.db.lock().unwrap().execute("UPDATE sync_peers SET addrs = ?1", [&wrong]).unwrap();
            ha.db.lock().unwrap().execute("UPDATE sync_peers SET addrs = '127.0.0.8:9'", []).unwrap();

            b.sync_with(&device(&ha)).await.unwrap();
            assert_eq!(stored_addrs(&hb)[0], real, "the dialer wrote down where it really found the other");
            assert!(stored_addrs(&hb).contains(&wrong), "and kept the old one");
            // the one that answered knows where the caller is now (it had a wrong address for it too)
            assert!(stored_addrs(&ha)[0].starts_with("127.0.0.2:"), "{:?}", stored_addrs(&ha));
            // and it can start the next sync itself
            a.sync_with(&device(&hb)).await.unwrap();
        });
    }

    /// Two devices pair with a code, and then bring each other up to date over the real connection: text, a task
    /// and an image that is a file, in both directions. The pairing is remembered on both sides.
    #[test]
    fn two_devices_pair_and_sync_over_a_real_connection() {
        let (ha, hb) = (host(), host());
        run(async {
            let (a, b) = (node(&ha, "Portátil").await, node(&hb, "Móvil").await);
            // b has things (and an image), a has nothing
            std::fs::create_dir_all(&hb.files).unwrap();
            let image = crate::attachments::store_bytes(&hb.files, &vec![7u8; crate::sync_files::CHUNK + 5], "png").unwrap();
            {
                let conn = hb.db.lock().unwrap();
                let page = db::create_page(&conn, None).unwrap();
                db::save_page_content(&conn, &page.id, &doc(&image.file)).unwrap();
                tasks::add_task(&conn, "Comprar pan").unwrap();
            }
            // a stranger cannot sync before pairing
            assert!(b.sync_with(&device(&ha)).await.is_err());

            let code = a.offer_pairing().await.unwrap();
            let paired = b.pair(&code).await.unwrap();
            assert_eq!((paired.id.as_str(), paired.name.as_str()), (device(&ha).as_str(), "Portátil"));
            assert_eq!(peers(&ha), vec![(device(&hb), "Móvil".to_string())]);
            assert_eq!(peers(&hb), vec![(device(&ha), "Portátil".to_string())]);

            // the one that has the data starts it
            let summary = b.sync_with(&device(&ha)).await.unwrap();
            assert_eq!((summary.applied, summary.rejected), (0, 0), "b takes nothing from an empty a: {summary:?}");
            assert_eq!(rows(&ha), rows(&hb), "a has all of b now");
            // a only answered, and still notes that they synced
            let answered: String = ha.db.lock().unwrap().query_row("SELECT last_sync FROM sync_peers", [], |r| r.get(0)).unwrap();
            assert!(!answered.is_empty(), "the one that answers notes the sync too");
            assert_eq!(std::fs::read(ha.files.join(&image.file)).unwrap(), vec![7u8; crate::sync_files::CHUNK + 5]);

            // and a change on a, started by a (it learned b's address when they paired)
            {
                let conn = ha.db.lock().unwrap();
                tasks::add_task(&conn, "Llamar").unwrap();
            }
            a.sync_with(&device(&hb)).await.unwrap();
            let again = b.sync_with(&device(&ha)).await.unwrap();
            assert_eq!(rows(&ha), rows(&hb));
            assert_eq!((again.rejected, again.dropped), (0, 0));
            for h in [&ha, &hb] {
                let last: String = h.db.lock().unwrap().query_row("SELECT last_sync FROM sync_peers", [], |r| r.get(0)).unwrap();
                assert!(!last.is_empty(), "the time of the last sync is kept, on the side that called and on the one that answered");
            }
            a.stop().await;
            b.stop().await;
        });
        let _ = std::fs::remove_dir_all(&ha.files);
        let _ = std::fs::remove_dir_all(&hb.files);
    }

    /// The window of pairing: one use, five wrong tries, two minutes, and only while it is open.
    #[test]
    fn the_pairing_window_is_narrow() {
        let (ha, hb, hc) = (host(), host(), host());
        run(async {
            let (a, b, c) = (node(&ha, "A").await, node(&hb, "B").await, node(&hc, "C").await);
            // closed: nobody pairs
            let closed = Code {
                id: a.id(),
                secret: "0123456789abcdef0123456789abcdef".into(),
                addrs: a.own_addrs().await.unwrap(),
            }
            .encode();
            assert!(b.pair(&closed).await.is_err(), "no window open");
            assert!(peers(&ha).is_empty() && peers(&hb).is_empty());

            // a wrong secret fails and leaves the window open
            let good = a.offer_pairing().await.unwrap();
            let wrong = Code {
                secret: "f".repeat(32),
                ..Code::parse(&good).unwrap()
            }
            .encode();
            assert!(b.pair(&wrong).await.unwrap_err().contains("no es válido"));
            assert!(peers(&ha).is_empty());
            // the right one works, once
            b.pair(&good).await.unwrap();
            assert_eq!(peers(&ha).len(), 1);
            assert!(c.pair(&good).await.is_err(), "a code is of a single use");
            assert_eq!(peers(&ha).len(), 1);

            // five wrong tries shut the window, even for the right code
            let good = a.offer_pairing().await.unwrap();
            let wrong = Code {
                secret: "e".repeat(32),
                ..Code::parse(&good).unwrap()
            }
            .encode();
            for _ in 0..PAIR_TRIES {
                assert!(c.pair(&wrong).await.is_err());
            }
            assert!(c.pair(&good).await.is_err(), "out of tries");
            assert!(peers(&hc).is_empty());

            // expired, and cancelled
            let good = a.offer_pairing().await.unwrap();
            a.offer.lock().unwrap().as_mut().unwrap().until = Instant::now();
            assert!(c.pair(&good).await.is_err(), "expired");
            let good = a.offer_pairing().await.unwrap();
            a.cancel_pairing();
            assert!(c.pair(&good).await.is_err(), "cancelled");
            assert!(peers(&hc).is_empty());
            for n in [a, b, c] {
                n.stop().await;
            }
        });
    }

    /// A device that is not paired gets nowhere, and a paired one cannot pass for another paired device.
    #[test]
    fn only_paired_devices_sync_and_each_is_who_it_says() {
        let (ha, hb, hc) = (host(), host(), host());
        run(async {
            let (a, b, c) = (node(&ha, "A").await, node(&hb, "B").await, node(&hc, "C").await);
            let addrs = a.own_addrs().await.unwrap();
            // c knows where a is and a's key, but a has never heard of c
            hc.with_db(|conn| add_peer(conn, &device(&ha), "A", &a.id(), &addrs)).unwrap();
            assert!(c.sync_with(&device(&ha)).await.is_err());
            assert!(peers(&ha).is_empty(), "nothing was written for a stranger");

            // b and c both paired with a; c says it is b
            pair(&a, &b).await.unwrap();
            pair(&a, &c).await.unwrap();
            let b_id = device(&hb);
            hc.with_db(|conn| conn.execute("UPDATE sync_device SET id = ?1", [&b_id]).map(|_| ()).map_err(|e| e.to_string()))
                .unwrap();
            let err = c.sync_with(&device(&ha)).await.unwrap_err();
            assert!(!err.is_empty(), "{err}");
            for n in [a, b, c] {
                n.stop().await;
            }
        });
    }

    /// The caller closes the connection as soon as it has the goodbye of the one that answers; that one may not have
    /// read the caller's own goodbye yet and sees the connection gone. It has everything it needs by then (it sent its
    /// own goodbye only when it was done), so the session ended well: it notes the sync and tells the page.
    #[test]
    fn a_session_ends_well_for_the_one_that_answers_when_the_caller_leaves_before_its_goodbye_is_read() {
        let (ha, hb) = (host(), host());
        run(async {
            let (a, b) = (node(&ha, "Portátil").await, node(&hb, "Móvil").await);
            {
                let conn = hb.db.lock().unwrap();
                let page = db::create_page(&conn, None).unwrap();
                db::save_page_content(
                    &conn,
                    &page.id,
                    &json!({"type": "doc", "content": [{"type": "paragraph", "content": [{"type": "text", "text": "una frase larga de corrido"}]}]}),
                )
                .unwrap();
            }
            pair(&a, &b).await.unwrap();
            // a caller that does the whole conversation, never says goodbye and leaves
            let (key, addrs) = hb.with_db(|c| peer_target(c, &device(&ha))).unwrap().unwrap();
            let target = addrs.iter().fold(EndpointAddr::new(key), |t, addr| t.with_ip_addr(*addr));
            let conn = connect(&b.endpoint, target, SYNC_ALPN).await.unwrap();
            let (mut send, mut recv) = conn.open_bi().await.unwrap();
            let files = hb.files();
            let mut session = hb.with_db(|c| Session::new(c, files)).unwrap();
            write_frame(&mut send, &session.hello()).await.unwrap();
            let mut got_bye = false;
            while !(got_bye && session.done()) {
                let msg: Msg = read_frame(&mut recv, Duration::from_secs(5), MAX_FRAME).await.unwrap().expect("the answer goes on");
                if msg == Msg::Bye {
                    got_bye = true;
                    continue;
                }
                for reply in hb.with_db(|c| session.receive(c, msg)).unwrap() {
                    write_frame(&mut send, &reply).await.unwrap();
                }
            }
            conn.close(0u32.into(), b"done");
            // the one that answered finishes: it notes the sync and tells the page what it took in
            let started = Instant::now();
            while ha.told.lock().unwrap().is_empty() && started.elapsed() < Duration::from_secs(5) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let told = ha.told.lock().unwrap().clone();
            assert_eq!(told.len(), 1, "a was told once that a session ended well");
            assert!(told.first().is_some_and(|s| s.applied > 0), "{told:?}");
            let last: String = ha.db.lock().unwrap().query_row("SELECT last_sync FROM sync_peers", [], |r| r.get(0)).unwrap();
            assert!(!last.is_empty(), "the sync is noted");
            a.stop().await;
            b.stop().await;
        });
        let _ = std::fs::remove_dir_all(&ha.files);
        let _ = std::fs::remove_dir_all(&hb.files);
    }

    /// A connection that opens and never greets is given up after a few seconds (not a minute) and tried once more
    /// on a new connection before the person is told.
    #[test]
    fn a_connection_that_never_greets_is_tried_twice_and_given_up_quickly() {
        let ha = host();
        run(async {
            let a = node(&ha, "A").await;
            // a device that accepts connections and says nothing
            let key = SecretKey::generate();
            let mute = Builder::empty()
                .crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .secret_key(key.clone())
                .alpns(vec![SYNC_ALPN.to_vec()])
                .clear_ip_transports()
                .bind_addr("127.0.0.1:0")
                .unwrap()
                .bind()
                .await
                .unwrap();
            let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (listener, count) = (mute.clone(), accepted.clone());
            tokio::spawn(async move {
                while let Some(incoming) = listener.accept().await {
                    count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tokio::spawn(async move {
                        if let Ok(conn) = incoming.accept().unwrap().await {
                            let _stream = conn.accept_bi().await;
                            tokio::time::sleep(Duration::from_secs(60)).await;
                        }
                    });
                }
            });
            let id = uuid::Uuid::new_v4().to_string();
            let addrs = mute.bound_sockets();
            ha.with_db(|c| add_peer(c, &id, "Mudo", &key.public(), &addrs)).unwrap();
            let started = Instant::now();
            let err = a.sync_with(&id).await.unwrap_err();
            let took = started.elapsed();
            assert!(err.contains("no responde"), "{err}");
            assert!(
                took > Duration::from_secs(2 * 5 - 1) && took < Duration::from_secs(2 * 5 + 4),
                "two tries of {GREETING:?}, not {took:?}"
            );
            assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 2, "a new connection for the second try");
            a.stop().await;
            mute.close().await;
        });
    }

    /// What the other devices remember of this one is its address and port: the port it asked for is the one it keeps.
    #[test]
    fn a_device_can_come_back_on_the_same_port() {
        let h = host();
        run(async {
            let first = node(&h, "A").await;
            let port = first.port().expect("a port");
            first.stop().await;
            drop(first);
            let again = Node::start(h.clone(), SecretKey::generate(), "A".into(), Some(SocketAddr::from(([127, 0, 0, 1], port))))
                .await
                .unwrap();
            assert_eq!(again.port(), Some(port));
            again.stop().await;
        });
    }

    /// Anyone on the network can open a pairing connection: a message that claims to be big is refused when its
    /// length is read, without waiting for (or allocating) the rest, and with no window open nothing is read.
    #[test]
    fn a_stranger_cannot_make_pairing_read_or_allocate_much() {
        let (ha, hc) = (host(), host());
        run(async {
            let (a, c) = (node(&ha, "A").await, node(&hc, "C").await);
            let _code = a.offer_pairing().await.unwrap();
            let mut target = EndpointAddr::new(a.id());
            for addr in a.own_addrs().await.unwrap() {
                target = target.with_ip_addr(addr);
            }
            let conn = connect(&c.endpoint, target.clone(), PAIR_ALPN).await.unwrap();
            let (mut send, mut recv) = conn.open_bi().await.unwrap();
            // «a message of a megabyte follows», and then only a few bytes
            send.write_all(&(1024u32 * 1024).to_be_bytes()).await.unwrap();
            send.write_all(b"{\"kind\":").await.unwrap();
            let started = Instant::now();
            // a refused message ends the conversation: the answer is the end of the stream, not a reply
            let answer: Result<Option<PairMsg>, String> = read_frame(&mut recv, Duration::from_secs(8), PAIR_FRAME_MAX).await;
            assert!(started.elapsed() < Duration::from_secs(4), "the length was refused at once, not after waiting for the body");
            assert!(!matches!(answer, Ok(Some(_))));
            assert!(peers(&ha).is_empty());

            // window shut: the connection is closed before anything is read
            a.cancel_pairing();
            let conn = connect(&c.endpoint, target, PAIR_ALPN).await.unwrap();
            // nothing is sent: a window that is shut does not even wait for the stranger to speak
            let (_send, mut recv) = conn.open_bi().await.unwrap();
            let started = Instant::now();
            let _: Result<Option<PairMsg>, String> = read_frame(&mut recv, Duration::from_secs(8), PAIR_FRAME_MAX).await;
            assert!(started.elapsed() < Duration::from_secs(4), "closed at once");
            for n in [a, c] {
                n.stop().await;
            }
        });
    }
}
