//! Cross-machine memory sync through one private git repo (`rem remote <url>`), cached in a bare
//! `<data_dir>/sync.git`. Each rem.db is a replica that owns `refs/rem/<project_key>/<replica_id>`:
//!   meta.json                            local session metadata + adopted_threads
//!   chunks/<first:012>-<last:012>.jsonl  redacted events, numbered by a per-replica wire_seq
//! Replicas write only their own ref and merge peers with idempotent upserts, so sync never conflicts.
//! Commits chain to their parent so pushes send only new objects; peers fetch `--depth=1`, so chunks
//! merged away by compaction are never downloaded.

use crate::db::{now_ms, redact_secrets_cow, Store};
use crate::project::{fnv1a_64, ProjectContext};
use rusqlite::{params, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::hash_map::RandomState;
use std::collections::HashSet;
use std::env;
use std::fs::{self, File, TryLockError};
use std::hash::BuildHasher;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

const LOCAL_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CHUNK_BYTES: usize = 4 << 20;
const COMPACT_THRESHOLD: usize = 64;
const COMPACT_BATCH: usize = 48;
const ZERO_OID: &str = "0000000000000000000000000000000000000000";

#[derive(Debug, Default, Serialize)]
pub struct RemoteSyncStats {
    pub exported_events: usize,
    pub imported_events: usize,
    pub peers_synced: usize,
    pub pushed: bool,
}

pub struct PeerStatus {
    pub replica_id: String,
    pub label: Option<String>,
    pub last_event_id: i64,
}

pub struct RemoteStatus {
    pub target: Option<String>,
    pub replica_id: String,
    pub project_key: Option<String>,
    pub export_seq: i64,
    pub peers: Vec<PeerStatus>,
    pub last_error: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct WireMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    sessions: Vec<WireSession>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    adopted: Vec<(String, String)>,
}

#[derive(Serialize, Deserialize)]
struct WireSession {
    session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thread_id: Option<String>,
    agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    git_sha: Option<String>,
    started_at: i64,
    updated_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    title_custom: bool,
}

#[derive(Serialize, Deserialize)]
struct WireEvent {
    wire_seq: i64,
    session_id: String,
    seq: i64,
    ts: i64,
    role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_name: Option<String>,
    content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    files_touched: Option<String>,
}

#[derive(Default)]
struct State {
    project_key: Option<String>,
    last_exported_id: i64,
    export_seq: i64,
    meta_hash: Option<String>,
    last_error: Option<String>,
}

pub fn data_dir() -> PathBuf {
    match env::var("REM_DATA_DIR") {
        Ok(d) if !d.trim().is_empty() => PathBuf::from(d.trim()),
        _ => PathBuf::from(env::var("HOME").unwrap_or_else(|_| ".".into())).join(".local/share/rem"),
    }
}

/// The private sync repo URL: `REM_REMOTE` (empty disables) overrides `<data_dir>/remote`.
pub fn target() -> Option<String> {
    let raw = match env::var("REM_REMOTE") {
        Ok(v) => v,
        Err(_) => fs::read_to_string(data_dir().join("remote")).ok()?,
    };
    let url = raw.trim();
    (!url.is_empty()).then(|| url.to_string())
}

pub fn set_target(url: Option<&str>) -> Result<(), String> {
    let cfg = data_dir().join("remote");
    match url.map(str::trim).filter(|u| !u.is_empty()) {
        None => match fs::remove_file(&cfg) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(format!("failed to clear {}: {e}", cfg.display())),
            _ => Ok(()),
        },
        Some(u) => fs::create_dir_all(data_dir())
            .and_then(|_| fs::write(&cfg, format!("{u}\n")))
            .map_err(|e| format!("failed to write {}: {e}", cfg.display())),
    }
}

fn machine_label() -> Option<String> {
    static LABEL: OnceLock<Option<String>> = OnceLock::new();
    LABEL
        .get_or_init(|| {
            let raw = env::var("HOSTNAME").ok().filter(|h| !h.trim().is_empty()).or_else(|| {
                let out = Command::new("hostname").stdin(Stdio::null()).output().ok()?;
                Some(String::from_utf8_lossy(&out.stdout).into_owned())
            })?;
            let host = raw.trim();
            let host = host.strip_suffix(".local").unwrap_or(host);
            (!host.is_empty()).then(|| host.chars().take(48).collect())
        })
        .clone()
}

/// This rem.db's sync identity: random and stored in the DB, so separate clones of one repo on one
/// machine never share a namespace, and moving a clone keeps it. A wiped DB gets a fresh id and
/// pulls its old one back like any other peer.
pub fn replica_id(store: &Store) -> String {
    let get = || {
        store
            .conn()
            .query_row("SELECT replica_id FROM remote_state WHERE id = 1", [], |r| r.get::<_, Option<String>>(0))
            .ok()
            .flatten()
    };
    get().unwrap_or_else(|| {
        let fresh = format!("{:016x}", RandomState::new().hash_one((now_ms(), std::process::id())));
        let _ = store.conn().execute(
            "UPDATE remote_state SET replica_id = COALESCE(replica_id, ?1) WHERE id = 1",
            [&fresh],
        );
        get().unwrap_or(fresh)
    })
}

pub fn status(store: &Store, ctx: &ProjectContext) -> RemoteStatus {
    let st = load_state(store);
    let peers = store
        .conn()
        .prepare("SELECT machine_id, label, last_event_id FROM remote_peers ORDER BY synced_at DESC")
        .and_then(|mut s| {
            s.query_map([], |r| {
                Ok(PeerStatus { replica_id: r.get(0)?, label: r.get(1)?, last_event_id: r.get(2)? })
            })?
            .collect()
        })
        .unwrap_or_default();
    RemoteStatus {
        target: target(),
        replica_id: replica_id(store),
        project_key: ctx.project_key(),
        export_seq: st.export_seq,
        peers,
        last_error: st.last_error,
    }
}

/// Pull peers and/or push this replica. A no-op without a configured target, without a git remote
/// for the project, or while another process is syncing the same rem.db.
pub fn sync_remote(
    store: &Store,
    ctx: &ProjectContext,
    pull: bool,
    push: bool,
    timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    let (Some(url), Some(key)) = (target(), ctx.project_key()) else {
        return Ok(RemoteSyncStats::default());
    };
    let sync_git = data_dir().join("sync.git");
    sync_with(store, &ctx.db_path, &key, &url, &sync_git, pull, push, timeout)
}

#[allow(clippy::too_many_arguments)]
fn sync_with(
    store: &Store,
    db_path: &Path,
    key: &str,
    url: &str,
    sync_git: &Path,
    pull: bool,
    push: bool,
    timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    // The OS releases the lock when the process dies, so a crash never wedges sync.
    let lock_path = db_path.with_extension("sync.lock");
    let lock = File::create(&lock_path).map_err(|e| format!("failed to open {}: {e}", lock_path.display()))?;
    if let Err(TryLockError::WouldBlock) = lock.try_lock() {
        return Ok(RemoteSyncStats::default());
    }
    let res = sync_locked(store, key, url, sync_git, pull, push, timeout);
    let _ = store.conn().execute(
        "UPDATE remote_state SET last_sync_ms = ?1, last_error = ?2 WHERE id = 1",
        params![now_ms(), res.as_ref().err()],
    );
    res
}

fn sync_locked(
    store: &Store,
    key: &str,
    url: &str,
    sync_git: &Path,
    pull: bool,
    push: bool,
    timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    // The namespace follows the project's remote URL; when it changes, re-export everything there.
    if load_state(store).project_key.as_deref() != Some(key) {
        let tx = Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
        let err = |e: rusqlite::Error| format!("failed to reset sync namespace: {e}");
        tx.execute(
            "UPDATE remote_state SET project_key = ?1, last_exported_id = 0, export_seq = 0, meta_hash = NULL WHERE id = 1",
            [key],
        )
        .map_err(err)?;
        tx.execute("DELETE FROM remote_peers", []).map_err(err)?;
        tx.commit().map_err(err)?;
    }
    let replica = replica_id(store);
    if !sync_git.join("HEAD").is_file() {
        fs::create_dir_all(sync_git).map_err(|e| format!("failed to create {}: {e}", sync_git.display()))?;
        git(sync_git, &["init", "--bare", "-q"], None, LOCAL_TIMEOUT)?;
    }
    let mut stats = RemoteSyncStats::default();
    // Pull before the first export (or after losing the local cache) so rows a peer already holds,
    // e.g. this machine's own history after a DB wipe, are marked remote instead of re-uploaded.
    let first = load_state(store).export_seq == 0 || rev_parse(sync_git, &format!("refs/rem/{key}/{replica}")).is_none();
    if pull || (push && first) {
        git_pull(store, sync_git, url, key, &replica, timeout, &mut stats)?;
    }
    if push {
        git_push(store, sync_git, url, key, &replica, timeout, &mut stats)?;
    }
    Ok(stats)
}

fn load_state(store: &Store) -> State {
    store
        .conn()
        .query_row(
            "SELECT project_key, last_exported_id, export_seq, meta_hash, last_error FROM remote_state WHERE id = 1",
            [],
            |r| {
                Ok(State {
                    project_key: r.get(0)?,
                    last_exported_id: r.get(1)?,
                    export_seq: r.get(2)?,
                    meta_hash: r.get(3)?,
                    last_error: r.get(4)?,
                })
            },
        )
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Pull
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn git_pull(
    store: &Store,
    sync_git: &Path,
    url: &str,
    key: &str,
    replica: &str,
    timeout: Duration,
    stats: &mut RemoteSyncStats,
) -> Result<(), String> {
    let prefix = format!("refs/remotes/rem/{key}/");
    let spec = format!("+refs/rem/{key}/*:{prefix}*");
    let fetch = ["fetch", "--depth=1", "--no-tags", "--no-write-fetch-head", "--prune", "-q", url, &spec];
    match git(sync_git, &fetch, None, timeout) {
        // A shallow fetch exits 1 silently when no refs match yet (first sync of a project).
        Err(e) if e.ends_with("failed: ") => {}
        res => {
            res?;
        }
    }
    let refs = git(sync_git, &["for-each-ref", "--format=%(refname) %(objectname)", &prefix], None, LOCAL_TIMEOUT)?;
    // One bad peer must not block the others; report the first failure after trying all.
    let mut first_err = None;
    for line in String::from_utf8_lossy(&refs).lines() {
        let Some((peer, oid)) = line.split_once(' ').and_then(|(r, o)| Some((r.strip_prefix(&prefix)?, o))) else {
            continue;
        };
        if peer == replica {
            continue;
        }
        match pull_peer(store, sync_git, peer, oid) {
            Ok(Some(n)) => {
                stats.imported_events += n;
                stats.peers_synced += 1;
            }
            Ok(None) => {}
            Err(e) => {
                first_err.get_or_insert(format!("peer {peer}: {e}"));
            }
        }
    }
    first_err.map_or(Ok(()), Err)
}

fn pull_peer(store: &Store, sync_git: &Path, peer: &str, ref_oid: &str) -> Result<Option<usize>, String> {
    let (watermark, seen_meta, seen_ref) = store
        .conn()
        .query_row(
            "SELECT last_event_id, meta_hash, ref_oid FROM remote_peers WHERE machine_id = ?1",
            [peer],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, Option<String>>(2)?)),
        )
        .unwrap_or((0, None, None));
    if seen_ref.as_deref() == Some(ref_oid) {
        return Ok(None);
    }
    let mut meta_oid = None;
    let mut chunks = Vec::new();
    for e in ls_tree(sync_git, ref_oid)? {
        if e.name == "meta.json" {
            meta_oid = (seen_meta.as_deref() != Some(e.oid.as_str())).then_some(e.oid);
        } else if let Some(c) = e.chunk().filter(|c| c.last > watermark) {
            chunks.push(c);
        }
    }
    chunks.sort_by_key(|c| c.first);
    let oids: Vec<&str> = meta_oid.iter().map(String::as_str).chain(chunks.iter().map(|c| c.oid.as_str())).collect();
    let mut blobs = cat_blobs(sync_git, &oids)?.into_iter();
    let meta = if meta_oid.is_some() {
        let raw = blobs.next().unwrap_or_default();
        Some(serde_json::from_slice::<WireMeta>(&raw).map_err(|e| format!("invalid meta.json: {e}"))?)
    } else {
        None
    };

    let tx = Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate).map_err(|e| e.to_string())?;
    let mut known = HashSet::new();
    if let Some(m) = &meta {
        for s in &m.sessions {
            store.merge_remote_session(
                &s.session_id,
                s.thread_id.as_deref(),
                &s.agent,
                s.branch.as_deref(),
                s.git_sha.as_deref(),
                s.started_at,
                s.updated_at,
                s.title.as_deref(),
                s.title_custom,
                Some(peer),
            )?;
            known.insert(s.session_id.clone());
        }
        let mut stmt = tx
            .prepare_cached("INSERT OR IGNORE INTO adopted_threads (thread_id, origin_root) VALUES (?1, ?2)")
            .map_err(|e| e.to_string())?;
        for (tid, root) in &m.adopted {
            stmt.execute([tid, root]).map_err(|e| e.to_string())?;
        }
    }
    let (mut added, mut high) = (0, watermark);
    for blob in blobs {
        for line in blob.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
            let ev: WireEvent = serde_json::from_slice(line).map_err(|e| format!("invalid chunk line: {e}"))?;
            if ev.wire_seq <= watermark {
                continue;
            }
            high = high.max(ev.wire_seq);
            if known.insert(ev.session_id.clone()) {
                // Placeholder keeps the FK valid; the peer's meta.json fills in the real agent.
                store.merge_remote_session(&ev.session_id, None, "remote", None, None, ev.ts, ev.ts, None, false, Some(peer))?;
            }
            added += store.append_imported_event(
                &ev.session_id,
                ev.seq,
                ev.ts,
                &ev.role,
                ev.tool_name.as_deref(),
                &ev.content,
                ev.files_touched.as_deref(),
            )? as usize;
        }
    }
    tx.execute(
        "INSERT INTO remote_peers (machine_id, label, last_event_id, meta_hash, ref_oid, synced_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(machine_id) DO UPDATE SET
            label = COALESCE(excluded.label, label),
            last_event_id = excluded.last_event_id,
            meta_hash = COALESCE(excluded.meta_hash, meta_hash),
            ref_oid = excluded.ref_oid,
            synced_at = excluded.synced_at",
        params![peer, meta.and_then(|m| m.label), high, meta_oid, ref_oid, now_ms()],
    )
    .map_err(|e| format!("update remote_peers failed: {e}"))?;
    tx.commit().map_err(|e| format!("commit import failed: {e}"))?;
    Ok(Some(added))
}

// ---------------------------------------------------------------------------
// Push
// ---------------------------------------------------------------------------

struct Export {
    meta: Vec<u8>,
    meta_hash: String,
    meta_changed: bool,
    chunks: Vec<(i64, i64, Vec<u8>)>,
    events: usize,
    last_id: i64,
    export_seq: i64,
}

/// Pre-sync `memory_append` sessions (`manual-<branch>-<day>`) collide across machines, so they are
/// exported under this replica's suffix; local rows stay untouched.
fn export_sid(sid: String, short: &str) -> String {
    if sid.starts_with("manual-") && !sid.contains('@') {
        format!("{sid}@{short}")
    } else {
        sid
    }
}

fn prepare_export(store: &Store, short: &str) -> Result<Export, String> {
    // One read transaction, so meta.json and the chunks are a consistent snapshot.
    let _snapshot = store.conn().unchecked_transaction().map_err(|e| e.to_string())?;
    let st = load_state(store);
    let err = |e: rusqlite::Error| format!("export query failed: {e}");

    let sessions = store
        .conn()
        .prepare_cached(
            "SELECT session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title, title_custom
             FROM sessions WHERE machine_id IS NULL ORDER BY session_id",
        )
        .and_then(|mut s| {
            s.query_map([], |r| {
                Ok(WireSession {
                    session_id: export_sid(r.get(0)?, short),
                    thread_id: r.get(1)?,
                    agent: r.get(2)?,
                    branch: r.get(3)?,
                    git_sha: r.get(4)?,
                    started_at: r.get(5)?,
                    updated_at: r.get(6)?,
                    title: r.get::<_, Option<String>>(7)?.map(|t| redact_secrets_cow(&t).into_owned()),
                    title_custom: r.get::<_, i64>(8)? != 0,
                })
            })?
            .collect::<Result<Vec<_>, _>>()
        })
        .map_err(err)?;
    let adopted = store
        .conn()
        .prepare_cached("SELECT thread_id, origin_root FROM adopted_threads ORDER BY thread_id")
        .and_then(|mut s| s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<Result<Vec<_>, _>>())
        .map_err(err)?;
    let meta = serde_json::to_vec(&WireMeta { label: machine_label(), sessions, adopted }).map_err(|e| e.to_string())?;
    let meta_hash = format!("{:016x}", fnv1a_64(&meta));

    let (mut chunks, mut buf) = (Vec::new(), Vec::new());
    let (mut seq, mut last_id, mut events) = (st.export_seq, st.last_exported_id, 0);
    let mut first = seq + 1;
    let mut stmt = store
        .conn()
        .prepare_cached(
            "SELECT id, session_id, seq, ts, role, tool_name, content, files_touched
             FROM events WHERE id > ?1 AND is_remote = 0 ORDER BY id",
        )
        .map_err(err)?;
    let mut rows = stmt.query([st.last_exported_id]).map_err(err)?;
    while let Some(r) = rows.next().map_err(err)? {
        seq += 1;
        let ev = WireEvent {
            wire_seq: seq,
            session_id: export_sid(r.get(1).map_err(err)?, short),
            seq: r.get(2).map_err(err)?,
            ts: r.get(3).map_err(err)?,
            role: r.get(4).map_err(err)?,
            tool_name: r.get(5).map_err(err)?,
            content: redact_secrets_cow(&r.get::<_, String>(6).map_err(err)?).into_owned(),
            files_touched: r.get(7).map_err(err)?,
        };
        serde_json::to_writer(&mut buf, &ev).map_err(|e| e.to_string())?;
        buf.push(b'\n');
        last_id = r.get(0).map_err(err)?;
        events += 1;
        // Cap chunks so the first export of a large DB never exceeds git host blob limits.
        if buf.len() >= MAX_CHUNK_BYTES {
            chunks.push((first, seq, std::mem::take(&mut buf)));
            first = seq + 1;
        }
    }
    if !buf.is_empty() {
        chunks.push((first, seq, buf));
    }
    Ok(Export {
        meta_changed: st.meta_hash.as_deref() != Some(meta_hash.as_str()),
        meta,
        meta_hash,
        chunks,
        events,
        last_id,
        export_seq: seq,
    })
}

#[allow(clippy::too_many_arguments)]
fn git_push(
    store: &Store,
    sync_git: &Path,
    url: &str,
    key: &str,
    replica: &str,
    timeout: Duration,
    stats: &mut RemoteSyncStats,
) -> Result<(), String> {
    let local_ref = format!("refs/rem/{key}/{replica}");
    let tracking = format!("refs/remotes/rem/{key}/{replica}");
    let remote_tip = rev_parse(sync_git, &tracking);
    // A lost local cache resumes from the remote tip, so earlier chunks are kept.
    let base = rev_parse(sync_git, &local_ref).or_else(|| remote_tip.clone());
    let ex = prepare_export(store, &replica[..8.min(replica.len())])?;

    let mut tip = base.clone();
    if ex.events > 0 || ex.meta_changed {
        let (mut meta_oid, mut chunks) = (None, Vec::new());
        if let Some(b) = &base {
            for e in ls_tree(sync_git, b)? {
                if e.name == "meta.json" {
                    meta_oid = Some(e.oid);
                } else if let Some(c) = e.chunk() {
                    chunks.push(c);
                }
            }
        }
        for (first, last, bytes) in &ex.chunks {
            let oid = hash_object(sync_git, bytes)?;
            chunks.push(Chunk { first: *first, last: *last, oid, size: bytes.len() });
        }
        compact(sync_git, &mut chunks)?;
        let meta_oid = match meta_oid {
            Some(oid) if !ex.meta_changed => oid,
            _ => hash_object(sync_git, &ex.meta)?,
        };
        let mut listing = String::new();
        for c in &chunks {
            listing.push_str(&format!("100644 blob {}\t{}\n", c.oid, c.name()));
        }
        let mut root = format!("100644 blob {meta_oid}\tmeta.json\n");
        if !chunks.is_empty() {
            root.push_str(&format!("040000 tree {}\tchunks\n", git_line(sync_git, &["mktree"], Some(listing.as_bytes()))?));
        }
        let tree = git_line(sync_git, &["mktree"], Some(root.as_bytes()))?;
        let mut args = vec!["-c", "user.name=rem", "-c", "user.email=rem@localhost", "commit-tree", tree.as_str(), "-m", "rem sync"];
        if let Some(b) = &base {
            args.extend(["-p", b.as_str()]);
        }
        let commit = git_line(sync_git, &args, None)?;
        git(sync_git, &["update-ref", &local_ref, &commit, base.as_deref().unwrap_or(ZERO_OID)], None, LOCAL_TIMEOUT)?;
        // Durable in sync.git now; if the push below fails it is retried from the local ref.
        store
            .conn()
            .execute(
                "UPDATE remote_state SET last_exported_id = ?1, export_seq = ?2, meta_hash = ?3 WHERE id = 1",
                params![ex.last_id, ex.export_seq, ex.meta_hash],
            )
            .map_err(|e| format!("failed to update export cursor: {e}"))?;
        stats.exported_events = ex.events;
        tip = Some(commit);
    }

    let Some(tip) = tip.filter(|t| remote_tip.as_ref() != Some(t)) else {
        return Ok(());
    };
    let lease = format!("--force-with-lease={local_ref}:{}", remote_tip.as_deref().unwrap_or(""));
    git(sync_git, &["push", "--no-verify", "-q", &lease, url, &format!("{local_ref}:{local_ref}")], None, timeout)?;
    git(sync_git, &["update-ref", &tracking, &tip], None, LOCAL_TIMEOUT)?;
    stats.pushed = true;
    Ok(())
}

/// Merge the first run of >= 2 adjacent chunks that fits in MAX_CHUNK_BYTES, skipping chunks that
/// are already full, so the tree stays small however large the history grows.
fn compact(sync_git: &Path, chunks: &mut Vec<Chunk>) -> Result<(), String> {
    if chunks.len() <= COMPACT_THRESHOLD {
        return Ok(());
    }
    chunks.sort_by_key(|c| c.first);
    for i in 0..chunks.len() {
        let (mut j, mut total) = (i, 0);
        while j < chunks.len() && j - i < COMPACT_BATCH && total + chunks[j].size <= MAX_CHUNK_BYTES {
            total += chunks[j].size;
            j += 1;
        }
        if j - i < 2 {
            continue;
        }
        let oids: Vec<&str> = chunks[i..j].iter().map(|c| c.oid.as_str()).collect();
        let merged = cat_blobs(sync_git, &oids)?.concat();
        let oid = hash_object(sync_git, &merged)?;
        let c = Chunk { first: chunks[i].first, last: chunks[j - 1].last, oid, size: merged.len() };
        chunks.splice(i..j, [c]);
        break;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Git plumbing
// ---------------------------------------------------------------------------

struct Chunk {
    first: i64,
    last: i64,
    oid: String,
    size: usize,
}

impl Chunk {
    fn name(&self) -> String {
        format!("{:012}-{:012}.jsonl", self.first, self.last)
    }
}

struct TreeEntry {
    name: String,
    oid: String,
    size: usize,
}

impl TreeEntry {
    fn chunk(&self) -> Option<Chunk> {
        let (a, b) = self.name.strip_prefix("chunks/")?.strip_suffix(".jsonl")?.split_once('-')?;
        let (first, last) = (a.parse().ok()?, b.parse().ok()?);
        Some(Chunk { first, last, oid: self.oid.clone(), size: self.size })
    }
}

fn ls_tree(sync_git: &Path, tree_ish: &str) -> Result<Vec<TreeEntry>, String> {
    let out = git(sync_git, &["ls-tree", "-r", "-l", "-z", tree_ish], None, LOCAL_TIMEOUT)?;
    Ok(out
        .split(|&b| b == 0)
        .filter_map(|rec| {
            let rec = std::str::from_utf8(rec).ok()?;
            let (header, name) = rec.split_once('\t')?;
            let mut f = header.split_whitespace().skip(2); // mode, type
            Some(TreeEntry { oid: f.next()?.to_string(), size: f.next()?.parse().ok()?, name: name.to_string() })
        })
        .collect())
}

/// Read blobs in `oids` order with one `cat-file --batch`; a missing object is an error so a
/// watermark never advances past data that wasn't imported.
fn cat_blobs(sync_git: &Path, oids: &[&str]) -> Result<Vec<Vec<u8>>, String> {
    if oids.is_empty() {
        return Ok(Vec::new());
    }
    let out = git(sync_git, &["cat-file", "--batch"], Some((oids.join("\n") + "\n").as_bytes()), LOCAL_TIMEOUT)?;
    let mut rest = out.as_slice();
    let mut blobs = Vec::with_capacity(oids.len());
    for oid in oids {
        let nl = rest.iter().position(|&b| b == b'\n').ok_or("truncated cat-file output")?;
        let size: usize = std::str::from_utf8(&rest[..nl])
            .ok()
            .and_then(|h| h.rsplit(' ').next()?.parse().ok())
            .ok_or_else(|| format!("missing object {oid}"))?;
        blobs.push(rest.get(nl + 1..nl + 1 + size).ok_or("truncated cat-file output")?.to_vec());
        rest = rest.get(nl + 2 + size..).unwrap_or_default();
    }
    Ok(blobs)
}

fn rev_parse(sync_git: &Path, refname: &str) -> Option<String> {
    // Loose refs are a plain file read; packed refs fall back to git.
    let loose = fs::read_to_string(sync_git.join(refname)).ok().map(|s| s.trim().to_string());
    loose
        .filter(|s| s.len() == 40)
        .or_else(|| git_line(sync_git, &["rev-parse", "--verify", "-q", refname], None).ok())
}

fn hash_object(sync_git: &Path, bytes: &[u8]) -> Result<String, String> {
    git_line(sync_git, &["hash-object", "-w", "--stdin"], Some(bytes))
}

fn git_line(sync_git: &Path, args: &[&str], input: Option<&[u8]>) -> Result<String, String> {
    git(sync_git, args, input, LOCAL_TIMEOUT).map(|o| String::from_utf8_lossy(&o).trim().to_string())
}

/// Non-interactive ssh defaults, unless the user set their own (`GIT_SSH_COMMAND`/`GIT_SSH` or
/// `core.sshCommand`, e.g. a dedicated key for the sync repo).
fn batch_ssh() -> Option<&'static str> {
    static USER_SSH: OnceLock<bool> = OnceLock::new();
    let user = *USER_SSH.get_or_init(|| {
        env::var_os("GIT_SSH_COMMAND").is_some()
            || env::var_os("GIT_SSH").is_some()
            || Command::new("git")
                .args(["config", "--get", "core.sshCommand"])
                .stdin(Stdio::null())
                .stderr(Stdio::null())
                .output()
                .is_ok_and(|o| o.status.success())
    });
    (!user).then_some("ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2")
}

/// Run git against the bare sync repo with a hard timeout; returns stdout on success.
fn git(git_dir: &Path, args: &[&str], input: Option<&[u8]>, timeout: Duration) -> Result<Vec<u8>, String> {
    let mut cmd = Command::new("git");
    cmd.arg("--git-dir")
        .arg(git_dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(ssh) = batch_ssh() {
        cmd.env("GIT_SSH_COMMAND", ssh);
    }
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut child = cmd.spawn().map_err(|e| format!("failed to run git: {e}"))?;
    let (stdin, stdout, stderr) = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    thread::scope(|s| {
        // Write stdin while draining both pipes so large payloads can't deadlock.
        if let (Some(bytes), Some(mut w)) = (input, stdin) {
            s.spawn(move || w.write_all(bytes));
        }
        let out = s.spawn(move || drain(stdout));
        let err = s.spawn(move || drain(stderr));
        let deadline = Instant::now() + timeout;
        let mut nap = Duration::from_micros(200);
        let status = loop {
            match child.try_wait() {
                Ok(Some(st)) => break Some(st),
                Ok(None) if Instant::now() < deadline => {
                    thread::sleep(nap);
                    nap = (nap * 2).min(Duration::from_millis(20));
                }
                _ => {
                    kill_group(&mut child);
                    break None;
                }
            }
        };
        let (out, err) = (out.join().unwrap_or_default(), err.join().unwrap_or_default());
        match status {
            Some(st) if st.success() => Ok(out),
            Some(_) => Err(format!("git {} failed: {}", args.join(" "), String::from_utf8_lossy(&err).trim())),
            None => Err(format!("git {} timed out after {}s", args.join(" "), timeout.as_secs())),
        }
    })
}

fn drain(pipe: Option<impl Read>) -> Vec<u8> {
    let mut buf = Vec::new();
    if let Some(mut p) = pipe {
        let _ = p.read_to_end(&mut buf);
    }
    buf
}

/// Kill git and its helpers (ssh, git-remote-https), which hold our pipes open after git dies.
fn kill_group(child: &mut Child) {
    #[cfg(unix)]
    let _ = Command::new("kill")
        .args(["-KILL", "--", &format!("-{}", child.id())])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Machine {
        ctx: ProjectContext,
        store: Store,
        sync_git: PathBuf,
    }

    impl Machine {
        fn new(base: &Path, repo: &str, origin: &str, cache: &str) -> Self {
            let dir = base.join(repo);
            fs::create_dir_all(&dir).unwrap();
            for args in [&["init", "-q"][..], &["remote", "add", "origin", origin]] {
                assert!(Command::new("git").args(args).current_dir(&dir).status().unwrap().success());
            }
            let ctx = ProjectContext::resolve(Some(&dir)).unwrap();
            let store = Store::open(&ctx.db_path).unwrap();
            Machine { ctx, store, sync_git: base.join(cache).join("sync.git") }
        }

        fn sync(&self, url: &Path) -> RemoteSyncStats {
            let key = self.ctx.project_key().unwrap();
            let url = url.to_string_lossy();
            sync_with(&self.store, &self.ctx.db_path, &key, &url, &self.sync_git, true, true, LOCAL_TIMEOUT).unwrap()
        }

        fn add(&self, sid: &str, seq: i64, content: &str) {
            self.store.upsert_session(sid, None, "claude-code", Some("main"), None, 100 + seq, None, false).unwrap();
            self.store.append_event(sid, Some(seq), 100 + seq, "user", None, content, None).unwrap();
        }

        fn chunk_count(&self) -> usize {
            let key = self.ctx.project_key().unwrap();
            let tip = rev_parse(&self.sync_git, &format!("refs/rem/{key}/{}", replica_id(&self.store))).unwrap();
            ls_tree(&self.sync_git, &tip).unwrap().iter().filter(|e| e.chunk().is_some()).count()
        }
    }

    fn mk_tmp(tag: &str) -> PathBuf {
        let p = env::temp_dir().join(format!("rem-remote-{tag}-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&p).unwrap();
        p
    }

    fn bare(base: &Path) -> PathBuf {
        let url = base.join("memory.git");
        fs::create_dir_all(&url).unwrap();
        git(&url, &["init", "--bare", "-q"], None, LOCAL_TIMEOUT).unwrap();
        url
    }

    fn count(store: &Store, sql: &str) -> i64 {
        store.conn().query_row(sql, [], |r| r.get(0)).unwrap()
    }

    #[test]
    fn machines_exchange_events_metadata_and_legacy_sessions() {
        let base = mk_tmp("roundtrip");
        let url = bare(&base);
        // Same project over SSH and HTTPS; `a2` is a second clone on machine A sharing its cache.
        let a = Machine::new(&base, "a/app", "git@github.com:Org/App.git", "cache-a");
        let a2 = Machine::new(&base, "a/app-copy", "git@github.com:Org/App.git", "cache-a");
        let b = Machine::new(&base, "b/app", "https://github.com/org/app.git", "cache-b");
        assert_ne!(replica_id(&a.store), replica_id(&a2.store));

        a.add("sa", 0, "hello from mac sk-ant-1234567890abcdef123456");
        b.store.upsert_session("sb", Some("t1"), "codex", Some("feat"), None, 105, Some("vps"), false).unwrap();
        b.store.append_event("sb", Some(0), 106, "assistant", None, "answer from vps", None).unwrap();
        // Legacy (pre-sync) memory_append sessions share an id across machines.
        a.add("manual-main-1", 0, "mac decision");
        b.add("manual-main-1", 0, "vps decision");
        a2.add("sc", 0, "second clone work");

        assert_eq!(a.sync(&url).exported_events, 2);
        assert_eq!(a2.sync(&url).exported_events, 1);
        let s = b.sync(&url);
        assert_eq!((s.imported_events, s.peers_synced, s.exported_events), (3, 2, 2));
        let s = a.sync(&url);
        assert_eq!((s.imported_events, s.exported_events), (3, 0));

        // Secrets are redacted, and the legacy collision keeps both decisions.
        let hits = b.store.search("hello", None, None, None, None, None, 10).unwrap();
        assert!(!hits[0].snippet.contains("1234567890abcdef"));
        assert_eq!(count(&a.store, "SELECT COUNT(*) FROM events WHERE content LIKE '%decision'"), 2);
        assert_eq!(count(&b.store, "SELECT COUNT(*) FROM sessions WHERE agent = 'remote'"), 0);

        // Late metadata (thread fill, custom title, adoption) propagates without new events.
        a.store.conn().execute("UPDATE sessions SET thread_id = 't1' WHERE session_id = 'sa'", []).unwrap();
        a.store.upsert_session("sa", None, "claude-code", None, None, 110, Some("Renamed"), true).unwrap();
        a.store.conn().execute("INSERT INTO adopted_threads VALUES ('tb', '/blog')", []).unwrap();
        let s = a.sync(&url);
        assert!(s.pushed && s.exported_events == 0);
        b.sync(&url);
        assert_eq!(b.store.read_thread("t1", 0, None, 0, &[]).unwrap().events.len(), 2);
        let sa = b.store.list_sessions(None, None, Some("t1"), None, 10).unwrap();
        assert_eq!(sa.iter().find(|x| x.session_id == "sa").unwrap().title.as_deref(), Some("Renamed"));
        assert_eq!(count(&b.store, "SELECT COUNT(*) FROM adopted_threads"), 1);

        // Placeholder sessions from a chunk that beat its meta.json get their real agent later.
        b.store.merge_remote_session("late", None, "remote", None, None, 1, 1, None, false, Some("x")).unwrap();
        b.store.merge_remote_session("late", None, "codex", None, None, 1, 1, None, false, Some("x")).unwrap();
        assert_eq!(count(&b.store, "SELECT COUNT(*) FROM sessions WHERE session_id = 'late' AND agent = 'codex'"), 1);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn chunks_are_capped_compacted_and_survive_a_db_wipe() {
        let base = mk_tmp("chunks");
        let url = bare(&base);
        let a = Machine::new(&base, "a/app", "git@github.com:org/app.git", "cache-a");
        let big = "x".repeat(30_000);
        for i in 0..200 {
            a.add("sa", i, &format!("{i} {big}"));
        }
        assert_eq!(a.sync(&url).exported_events, 200);
        assert!(a.chunk_count() >= 2, "a 6MB export must be split");

        // Small pushes keep compacting even though the first chunk is already full.
        for i in 200..200 + COMPACT_THRESHOLD as i64 + 10 {
            a.add("sa", i, &format!("turn {i}"));
            a.sync(&url);
        }
        assert!(a.chunk_count() <= COMPACT_THRESHOLD, "got {}", a.chunk_count());

        let total = count(&a.store, "SELECT COUNT(*) FROM events");
        let c = Machine::new(&base, "c/app", "https://github.com/org/app", "cache-c");
        assert_eq!(c.sync(&url).imported_events as i64, total);

        // Wipe A's DB and re-ingest the same transcript: nothing is uploaded twice.
        let old_replica = replica_id(&a.store);
        let Machine { ctx, store, sync_git } = a;
        drop(store);
        for ext in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(format!("{}{ext}", ctx.db_path.display()));
        }
        let a = Machine { store: Store::open(&ctx.db_path).unwrap(), ctx, sync_git };
        for i in 0..5 {
            a.add("sa", i, &format!("{i} {big}"));
        }
        assert_ne!(replica_id(&a.store), old_replica);
        let s = a.sync(&url);
        assert_eq!((s.imported_events as i64, s.exported_events), (total - 5, 0));
        a.add("sa", 9_999, "after wipe");
        assert_eq!(a.sync(&url).exported_events, 1);
        assert_eq!(c.sync(&url).imported_events, 1);
        let _ = fs::remove_dir_all(&base);
    }
}
