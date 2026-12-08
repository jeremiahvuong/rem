//! Cross-machine project memory sync over a single global private target:
//! either a private Git repo URL (zero-checkout bare cache in `<data_dir>/sync.git`)
//! or a synced local directory (Syncthing, iCloud, Tailscale Drive, NFS).
//!
//! Layout per `(project_key, machine_id)`:
//!   meta.json                              — local session metadata + adopted_threads
//!   chunks/<first_seq:012>-<last_seq:012>.jsonl — immutable, redacted event chunks
//!
//! Every machine writes only its own namespace and merges peers with commutative SQL upserts,
//! so sync is lock-free across machines, crash-safe, and strictly order-independent.

use crate::db::{now_ms, redact_secrets_cow, Store};
use crate::project::{fnv1a_64, ProjectContext};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::thread;
use std::time::{Duration, Instant};

const LEASE_MS: i64 = 30_000;
const LOCAL_GIT_TIMEOUT: Duration = Duration::from_secs(10);
const COMPACT_THRESHOLD: usize = 64;
const COMPACT_BATCH: usize = 48;
const MAX_COMPACT_BYTES: usize = 4 * 1024 * 1024;
const ZERO_OID: &str = "0000000000000000000000000000000000000000";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteTarget {
    Git(String),
    Dir(PathBuf),
}

impl RemoteTarget {
    pub fn display_str(&self) -> String {
        match self {
            RemoteTarget::Git(u) => u.clone(),
            RemoteTarget::Dir(p) => p.display().to_string(),
        }
    }
}

#[derive(Debug, Default, Serialize)]
pub struct RemoteSyncStats {
    pub exported_events: usize,
    pub imported_events: usize,
    pub peers_synced: usize,
    pub pushed: bool,
}

#[derive(Debug, Serialize)]
pub struct PeerStatus {
    pub machine_id: String,
    pub label: Option<String>,
    pub last_event_id: i64,
    pub synced_at: i64,
}

#[derive(Debug, Serialize)]
pub struct RemoteStatus {
    pub target: Option<String>,
    pub machine_id: String,
    pub machine_label: Option<String>,
    pub project_key: Option<String>,
    pub last_exported_id: i64,
    pub export_seq: i64,
    pub peers: Vec<PeerStatus>,
    pub last_sync_ms: i64,
    pub last_error: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct WireMeta {
    schema: u32,
    machine_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    machine_label: Option<String>,
    sessions: Vec<WireSession>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    adopted: Vec<(String, String)>,
}

#[derive(Debug, Serialize, Deserialize)]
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
    #[serde(default, skip_serializing_if = "is_false")]
    title_custom: bool,
}

#[derive(Debug, Serialize, Deserialize)]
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

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Debug, Clone)]
struct StateRow {
    project_key: Option<String>,
    last_exported_id: i64,
    export_seq: i64,
    meta_hash: Option<String>,
    last_sync_ms: i64,
    last_error: Option<String>,
}

#[derive(Debug, Clone)]
struct PeerRow {
    last_event_id: i64,
    meta_hash: Option<String>,
    ref_oid: Option<String>,
}

pub fn data_dir() -> PathBuf {
    if let Ok(d) = env::var("REM_DATA_DIR") {
        let trimmed = d.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    let home = env::var("HOME").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join(".local/share/rem")
}

pub fn configured_target_raw() -> Option<String> {
    if let Ok(v) = env::var("REM_REMOTE") {
        let t = v.trim();
        if !t.is_empty() {
            return Some(t.to_string());
        }
        return None;
    }
    let raw = fs::read_to_string(data_dir().join("remote")).ok()?;
    let line = raw.lines().next()?.trim();
    (!line.is_empty()).then(|| line.to_string())
}

pub fn configured_target() -> Option<RemoteTarget> {
    configured_target_raw().map(|s| parse_target(&s))
}

pub fn set_configured_target(raw: Option<&str>) -> Result<Option<RemoteTarget>, String> {
    let dir = data_dir();
    let cfg = dir.join("remote");
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => {
            if cfg.exists() {
                fs::remove_file(&cfg).map_err(|e| format!("failed to clear remote config: {e}"))?;
            }
            Ok(None)
        }
        Some(val) => {
            let target = parse_target(val);
            let stored = match &target {
                RemoteTarget::Git(u) => u.clone(),
                RemoteTarget::Dir(p) => {
                    fs::create_dir_all(p)
                        .map_err(|e| format!("failed to create sync dir {}: {e}", p.display()))?;
                    fs::canonicalize(p)
                        .unwrap_or_else(|_| p.clone())
                        .to_string_lossy()
                        .to_string()
                }
            };
            fs::create_dir_all(&dir)
                .map_err(|e| format!("failed to create {}: {e}", dir.display()))?;
            write_file_atomic(&cfg, format!("{stored}\n").as_bytes())?;
            Ok(Some(parse_target(&stored)))
        }
    }
}

pub fn parse_target(raw: &str) -> RemoteTarget {
    let trimmed = raw.trim();
    for scheme in ["https://", "http://", "ssh://", "git://", "file://"] {
        if trimmed.starts_with(scheme) {
            return RemoteTarget::Git(trimmed.to_string());
        }
    }
    // SCP-style git URL: `git@github.com:org/repo.git` (no leading slash, `@` before `:`).
    if !trimmed.starts_with('/') && !trimmed.starts_with('.') && !trimmed.starts_with('~') {
        if let (Some(at), Some(colon)) = (trimmed.find('@'), trimmed.find(':')) {
            let slash = trimmed.find('/').unwrap_or(trimmed.len());
            if at < colon && colon < slash {
                return RemoteTarget::Git(trimmed.to_string());
            }
        }
    }
    let expanded = expand_tilde(trimmed);
    let path = PathBuf::from(&expanded);
    if expanded.ends_with(".git") && (path.join("HEAD").is_file() || !path.exists()) {
        return RemoteTarget::Git(expanded);
    }
    RemoteTarget::Dir(path)
}

fn expand_tilde(s: &str) -> String {
    if let Some(rest) = s.strip_prefix("~/") {
        if let Ok(home) = env::var("HOME") {
            return format!("{home}/{rest}");
        }
    }
    s.to_string()
}

pub fn machine_id() -> String {
    if let Ok(v) = env::var("REM_MACHINE_ID") {
        let s = sanitize_id(&v);
        if !s.is_empty() {
            return s;
        }
    }
    let dir = data_dir();
    let path = dir.join("machine-id");
    if let Ok(raw) = fs::read_to_string(&path) {
        let s = sanitize_id(&raw);
        if !s.is_empty() {
            return s;
        }
    }
    // Reuse T3 Code's stable environment-id when present so T3 and rem share machine identity.
    let candidate = read_t3_environment_id()
        .map(|s| sanitize_id(&s))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(generate_random_id);

    let _ = fs::create_dir_all(&dir);
    // Atomic exclusive create prevents concurrent startups from choosing different IDs.
    match OpenOptions::new().write(true).create_new(true).open(&path) {
        Ok(mut f) => {
            let _ = f.write_all(format!("{candidate}\n").as_bytes());
            candidate
        }
        Err(_) => fs::read_to_string(&path)
            .ok()
            .map(|s| sanitize_id(&s))
            .filter(|s| !s.is_empty())
            .unwrap_or(candidate),
    }
}

pub fn short_machine_id() -> String {
    machine_id().chars().take(8).collect()
}

pub fn machine_label() -> Option<String> {
    static LABEL: OnceLock<Option<String>> = OnceLock::new();
    LABEL
        .get_or_init(|| {
            for var in ["REM_MACHINE_LABEL", "HOSTNAME", "COMPUTERNAME"] {
                if let Ok(v) = env::var(var) {
                    let clean = clean_hostname(&v);
                    if !clean.is_empty() {
                        return Some(clean);
                    }
                }
            }
            if let Ok(v) = fs::read_to_string("/etc/hostname") {
                let clean = clean_hostname(&v);
                if !clean.is_empty() {
                    return Some(clean);
                }
            }
            let out = Command::new("hostname")
                .stdin(Stdio::null())
                .output()
                .ok()?;
            if out.status.success() {
                let clean = clean_hostname(&String::from_utf8_lossy(&out.stdout));
                if !clean.is_empty() {
                    return Some(clean);
                }
            }
            None
        })
        .clone()
}

fn clean_hostname(raw: &str) -> String {
    let t = raw.trim();
    let stripped = t.strip_suffix(".local").unwrap_or(t);
    stripped.chars().take(48).collect()
}

fn read_t3_environment_id() -> Option<String> {
    let base = env::var("T3CODE_HOME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| PathBuf::from(s.trim()))
        .or_else(|| env::var("HOME").ok().map(|h| PathBuf::from(h).join(".t3")))?;
    let raw = fs::read_to_string(base.join("userdata/environment-id")).ok()?;
    let t = raw.trim();
    (!t.is_empty()).then(|| t.to_string())
}

fn generate_random_id() -> String {
    let mut bytes = [0u8; 16];
    let filled = File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .is_ok();
    if !filled {
        let seed = format!(
            "{}-{}-{}",
            now_ms(),
            std::process::id(),
            env::var("HOME").unwrap_or_default()
        );
        let h1 = fnv1a_64(seed.as_bytes());
        let h2 = fnv1a_64(&h1.to_le_bytes());
        bytes[..8].copy_from_slice(&h1.to_le_bytes());
        bytes[8..].copy_from_slice(&h2.to_le_bytes());
    }
    let mut out = String::with_capacity(32);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn sanitize_id(raw: &str) -> String {
    let s: String = raw
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .map(|c| c.to_ascii_lowercase())
        .take(64)
        .collect();
    s.trim_matches('-').to_string()
}

fn is_safe_segment(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 80
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn status(store: &Store, ctx: &ProjectContext) -> RemoteStatus {
    let st = load_state(store);
    let project_key = st.project_key.or_else(|| Some(ctx.project_key()));
    let mut peers = Vec::new();
    if let Ok(mut stmt) = store.conn().prepare_cached(
        "SELECT machine_id, label, last_event_id, synced_at FROM remote_peers ORDER BY synced_at DESC",
    ) {
        if let Ok(rows) = stmt.query_map([], |r| {
            Ok(PeerStatus {
                machine_id: r.get(0)?,
                label: r.get(1)?,
                last_event_id: r.get(2)?,
                synced_at: r.get(3)?,
            })
        }) {
            peers.extend(rows.flatten());
        }
    }
    RemoteStatus {
        target: configured_target().map(|t| t.display_str()),
        machine_id: machine_id(),
        machine_label: machine_label(),
        project_key,
        last_exported_id: st.last_exported_id,
        export_seq: st.export_seq,
        peers,
        last_sync_ms: st.last_sync_ms,
        last_error: st.last_error,
    }
}

/// Synchronize this project with the globally configured remote target (if any).
/// Never holds a SQLite transaction open during network or subprocess I/O.
pub fn sync_remote(
    store: &mut Store,
    ctx: &ProjectContext,
    pull: bool,
    push: bool,
    net_timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    let Some(target) = configured_target() else {
        return Ok(RemoteSyncStats::default());
    };
    sync_remote_with_target(store, ctx, &target, pull, push, net_timeout)
}

pub(crate) fn sync_remote_with_target(
    store: &mut Store,
    ctx: &ProjectContext,
    target: &RemoteTarget,
    pull: bool,
    push: bool,
    net_timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    let pid = std::process::id() as i64;
    if !acquire_lease(store, pid) {
        return Ok(RemoteSyncStats::default());
    }
    let res = (|| -> Result<RemoteSyncStats, String> {
        let project_key = ensure_project_key(store, ctx)?;
        let self_id = machine_id();
        let mut stats = RemoteSyncStats::default();

        match target {
            RemoteTarget::Dir(root) => {
                if pull {
                    dir_pull(store, root, &project_key, &self_id, &mut stats)?;
                }
                if push {
                    dir_push(store, root, &project_key, &self_id, &mut stats)?;
                }
            }
            RemoteTarget::Git(url) => {
                let sync_git = data_dir().join("sync.git");
                ensure_bare_repo(&sync_git)?;
                let mut fetched = false;
                if pull {
                    git_pull(store, &sync_git, url, &project_key, &self_id, net_timeout, &mut stats)?;
                    fetched = true;
                }
                if push {
                    git_push(
                        store,
                        &sync_git,
                        url,
                        &project_key,
                        &self_id,
                        fetched,
                        net_timeout,
                        &mut stats,
                    )?;
                }
            }
        }
        record_sync_outcome(store, Ok(()));
        Ok(stats)
    })();

    if let Err(ref e) = res {
        record_sync_outcome(store, Err(e));
    }
    release_lease(store, pid);
    res
}

fn acquire_lease(store: &Store, pid: i64) -> bool {
    let now = now_ms();
    let until = now + LEASE_MS;
    store
        .conn()
        .prepare_cached(
            "UPDATE remote_state
             SET lock_pid = ?1, lock_until_ms = ?2
             WHERE id = 1 AND (lock_until_ms < ?3 OR lock_pid = ?1)",
        )
        .and_then(|mut s| s.execute(params![pid, until, now]))
        .map(|n| n > 0)
        .unwrap_or(false)
}

fn release_lease(store: &Store, pid: i64) {
    if let Ok(mut s) = store.conn().prepare_cached(
        "UPDATE remote_state SET lock_pid = 0, lock_until_ms = 0 WHERE id = 1 AND lock_pid = ?1",
    ) {
        let _ = s.execute(params![pid]);
    }
}

fn record_sync_outcome(store: &Store, outcome: Result<(), &str>) {
    let now = now_ms();
    let err = outcome.err();
    if let Ok(mut s) = store.conn().prepare_cached(
        "UPDATE remote_state SET last_sync_ms = ?1, last_error = ?2 WHERE id = 1",
    ) {
        let _ = s.execute(params![now, err]);
    }
}

fn load_state(store: &Store) -> StateRow {
    store
        .conn()
        .prepare_cached(
            "SELECT project_key, last_exported_id, export_seq, meta_hash, last_sync_ms, last_error
             FROM remote_state WHERE id = 1",
        )
        .and_then(|mut s| {
            s.query_row([], |r| {
                Ok(StateRow {
                    project_key: r.get(0)?,
                    last_exported_id: r.get(1)?,
                    export_seq: r.get(2)?,
                    meta_hash: r.get(3)?,
                    last_sync_ms: r.get(4)?,
                    last_error: r.get(5)?,
                })
            })
        })
        .unwrap_or(StateRow {
            project_key: None,
            last_exported_id: 0,
            export_seq: 0,
            meta_hash: None,
            last_sync_ms: 0,
            last_error: None,
        })
}

fn ensure_project_key(store: &Store, ctx: &ProjectContext) -> Result<String, String> {
    if let Some(existing) = load_state(store).project_key.filter(|k| is_safe_segment(k)) {
        return Ok(existing);
    }
    let key = ctx.project_key();
    store
        .conn()
        .execute(
            "UPDATE remote_state SET project_key = ?1 WHERE id = 1",
            params![&key],
        )
        .map_err(|e| format!("failed to persist project_key: {e}"))?;
    Ok(key)
}

fn load_peer(store: &Store, machine_id: &str) -> PeerRow {
    store
        .conn()
        .prepare_cached(
            "SELECT last_event_id, meta_hash, ref_oid FROM remote_peers WHERE machine_id = ?1",
        )
        .and_then(|mut s| {
            s.query_row([machine_id], |r| {
                Ok(PeerRow {
                    last_event_id: r.get(0)?,
                    meta_hash: r.get(1)?,
                    ref_oid: r.get(2)?,
                })
            })
        })
        .unwrap_or(PeerRow {
            last_event_id: 0,
            meta_hash: None,
            ref_oid: None,
        })
}

// ---------------------------------------------------------------------------
// Export snapshot preparation (pure local SQLite reads, zero locks held after)
// ---------------------------------------------------------------------------

struct ExportBatch {
    meta_bytes: Vec<u8>,
    meta_hash: String,
    meta_changed: bool,
    chunk_name: Option<String>,
    chunk_bytes: Vec<u8>,
    event_count: usize,
    new_last_exported_id: i64,
    new_export_seq: i64,
}

fn prepare_export(store: &Store, self_id: &str) -> Result<ExportBatch, String> {
    let st = load_state(store);

    // 1. Build deterministic local metadata snapshot (local sessions + adopted_threads).
    let mut sessions = Vec::new();
    {
        let mut stmt = store
            .conn()
            .prepare_cached(
                "SELECT s.session_id, s.thread_id, s.agent, s.branch, s.git_sha,
                        s.started_at, s.updated_at, s.title, s.title_custom
                 FROM sessions s
                 WHERE s.machine_id IS NULL OR s.machine_id = ?1
                    OR EXISTS (SELECT 1 FROM events e WHERE e.session_id = s.session_id AND e.is_remote = 0)
                 ORDER BY s.session_id ASC",
            )
            .map_err(|e| format!("prepare export sessions failed: {e}"))?;
        let rows = stmt
            .query_map([self_id], |r| {
                let raw_title: Option<String> = r.get(7)?;
                let title = raw_title.map(|t| redact_secrets_cow(&t).into_owned());
                Ok(WireSession {
                    session_id: r.get(0)?,
                    thread_id: r.get(1)?,
                    agent: r.get(2)?,
                    branch: r.get(3)?,
                    git_sha: r.get(4)?,
                    started_at: r.get(5)?,
                    updated_at: r.get(6)?,
                    title,
                    title_custom: r.get::<_, i64>(8)? != 0,
                })
            })
            .map_err(|e| format!("query export sessions failed: {e}"))?;
        for row in rows {
            sessions.push(row.map_err(|e| e.to_string())?);
        }
    }

    let mut adopted = Vec::new();
    {
        let mut stmt = store
            .conn()
            .prepare_cached("SELECT thread_id, origin_root FROM adopted_threads ORDER BY thread_id ASC")
            .map_err(|e| format!("prepare export adopted failed: {e}"))?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| format!("query export adopted failed: {e}"))?;
        for row in rows {
            adopted.push(row.map_err(|e| e.to_string())?);
        }
    }

    let meta = WireMeta {
        schema: 1,
        machine_id: self_id.to_string(),
        machine_label: machine_label(),
        sessions,
        adopted,
    };
    let meta_bytes = serde_json::to_vec(&meta).map_err(|e| e.to_string())?;
    let meta_hash = format!("{:016x}", fnv1a_64(&meta_bytes));
    let meta_changed = st.meta_hash.as_deref() != Some(meta_hash.as_str())
        && (!meta.sessions.is_empty() || !meta.adopted.is_empty());

    // 2. Gather strictly monotonic new local events (`id > last_exported_id AND is_remote = 0`).
    let mut chunk_bytes = Vec::new();
    let mut event_count = 0usize;
    let mut max_local_id = st.last_exported_id;
    let mut next_wire_seq = st.export_seq;
    let mut first_wire_seq = 0i64;

    {
        let mut stmt = store
            .conn()
            .prepare_cached(
                "SELECT id, session_id, seq, ts, role, tool_name, content, files_touched
                 FROM events
                 WHERE id > ?1 AND is_remote = 0
                 ORDER BY id ASC",
            )
            .map_err(|e| format!("prepare export events failed: {e}"))?;
        let rows = stmt
            .query_map([st.last_exported_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, Option<String>>(7)?,
                ))
            })
            .map_err(|e| format!("query export events failed: {e}"))?;

        for row in rows {
            let (id, session_id, seq, ts, role, tool_name, content, files_touched) =
                row.map_err(|e| e.to_string())?;
            next_wire_seq += 1;
            if first_wire_seq == 0 {
                first_wire_seq = next_wire_seq;
            }
            let ev = WireEvent {
                wire_seq: next_wire_seq,
                session_id,
                seq,
                ts,
                role,
                tool_name,
                content: redact_secrets_cow(&content).into_owned(),
                files_touched,
            };
            serde_json::to_writer(&mut chunk_bytes, &ev).map_err(|e| e.to_string())?;
            chunk_bytes.push(b'\n');
            max_local_id = id;
            event_count += 1;
        }
    }

    let chunk_name = (event_count > 0).then(|| format_chunk_name(first_wire_seq, next_wire_seq));

    Ok(ExportBatch {
        meta_bytes,
        meta_hash,
        meta_changed,
        chunk_name,
        chunk_bytes,
        event_count,
        new_last_exported_id: max_local_id,
        new_export_seq: next_wire_seq,
    })
}

fn mark_exported(
    store: &Store,
    batch: &ExportBatch,
    ref_oid: Option<&str>,
) -> Result<(), String> {
    store
        .conn()
        .execute(
            "UPDATE remote_state
             SET last_exported_id = ?1,
                 export_seq = ?2,
                 meta_hash = ?3,
                 local_ref_oid = COALESCE(?4, local_ref_oid)
             WHERE id = 1",
            params![
                batch.new_last_exported_id,
                batch.new_export_seq,
                &batch.meta_hash,
                ref_oid
            ],
        )
        .map_err(|e| format!("failed to update export cursor: {e}"))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Atomic single-transaction import of meta.json + chunks
// ---------------------------------------------------------------------------

fn import_peer_payload(
    store: &mut Store,
    peer_id: &str,
    is_self_recovery: bool,
    meta_bytes: Option<&[u8]>,
    chunks: &[&[u8]],
    new_meta_hash: Option<&str>,
    new_ref_oid: Option<&str>,
    prev_watermark: i64,
) -> Result<(usize, i64), String> {
    let parsed_meta = match meta_bytes {
        Some(raw) => Some(
            serde_json::from_slice::<WireMeta>(raw)
                .map_err(|e| format!("invalid peer meta.json for {peer_id}: {e}"))?,
        ),
        None => None,
    };

    store
        .conn()
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(|e| format!("begin import tx failed: {e}"))?;

    let result: Result<(usize, i64), String> = (|| {
        let mut known_sessions: HashSet<String> = HashSet::new();
        let mut peer_label: Option<String> = None;

        if let Some(meta) = &parsed_meta {
            peer_label = meta.machine_label.clone();
            let owner = (!is_self_recovery).then_some(peer_id);
            for s in &meta.sessions {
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
                    owner,
                )?;
                known_sessions.insert(s.session_id.clone());
            }
            if !meta.adopted.is_empty() {
                let mut stmt = store
                    .conn()
                    .prepare_cached(
                        "INSERT OR IGNORE INTO adopted_threads (thread_id, origin_root) VALUES (?1, ?2)",
                    )
                    .map_err(|e| e.to_string())?;
                for (tid, root) in &meta.adopted {
                    stmt.execute(params![tid, root]).map_err(|e| e.to_string())?;
                }
            }
        }

        let mut added = 0usize;
        let mut max_wire_seq = prev_watermark;

        for raw_chunk in chunks {
            for line in raw_chunk.split(|&b| b == b'\n') {
                let line = trim_cr(line);
                if line.is_empty() {
                    continue;
                }
                let Ok(ev) = serde_json::from_slice::<WireEvent>(line) else {
                    continue;
                };
                if ev.wire_seq > max_wire_seq {
                    max_wire_seq = ev.wire_seq;
                }
                if ev.wire_seq <= prev_watermark {
                    continue;
                }
                // Belt-and-suspenders: ensure FK parent exists even if a chunk arrives before meta.json.
                if !known_sessions.contains(&ev.session_id) {
                    let owner = (!is_self_recovery).then_some(peer_id);
                    store.merge_remote_session(
                        &ev.session_id,
                        None,
                        "remote",
                        None,
                        None,
                        ev.ts,
                        ev.ts,
                        None,
                        false,
                        owner,
                    )?;
                    known_sessions.insert(ev.session_id.clone());
                }
                // Mark imported events `is_remote = 1` (including self-recovered ones) so they are
                // never re-exported, while self-recovered sessions keep `machine_id = NULL`.
                if store.append_imported_event(
                    &ev.session_id,
                    ev.seq,
                    ev.ts,
                    &ev.role,
                    ev.tool_name.as_deref(),
                    &ev.content,
                    ev.files_touched.as_deref(),
                    true,
                )? {
                    added += 1;
                }
            }
        }

        if is_self_recovery {
            store
                .conn()
                .execute(
                    "UPDATE remote_state
                     SET export_seq = MAX(export_seq, ?1),
                         local_ref_oid = COALESCE(?2, local_ref_oid)
                     WHERE id = 1",
                    params![max_wire_seq, new_ref_oid],
                )
                .map_err(|e| format!("update self recovery state failed: {e}"))?;
        } else {
            let now = now_ms();
            store
                .conn()
                .execute(
                    "INSERT INTO remote_peers (machine_id, label, last_event_id, meta_hash, ref_oid, synced_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                     ON CONFLICT(machine_id) DO UPDATE SET
                        label = COALESCE(excluded.label, remote_peers.label),
                        last_event_id = MAX(remote_peers.last_event_id, excluded.last_event_id),
                        meta_hash = COALESCE(excluded.meta_hash, remote_peers.meta_hash),
                        ref_oid = COALESCE(excluded.ref_oid, remote_peers.ref_oid),
                        synced_at = excluded.synced_at",
                    params![
                        peer_id,
                        peer_label,
                        max_wire_seq,
                        new_meta_hash,
                        new_ref_oid,
                        now
                    ],
                )
                .map_err(|e| format!("update remote_peers failed: {e}"))?;
        }

        Ok((added, max_wire_seq))
    })();

    match result {
        Ok(v) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit import tx failed: {e}"));
            }
            Ok(v)
        }
        Err(e) => {
            let _ = store.conn().execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

fn trim_cr(b: &[u8]) -> &[u8] {
    b.strip_suffix(b"\r").unwrap_or(b)
}

fn format_chunk_name(first_seq: i64, last_seq: i64) -> String {
    format!("{first_seq:012}-{last_seq:012}.jsonl")
}

fn parse_chunk_range(name: &str) -> Option<(i64, i64)> {
    let stem = name.strip_suffix(".jsonl")?;
    let (a, b) = stem.split_once('-')?;
    let first = a.parse::<i64>().ok()?;
    let last = b.parse::<i64>().ok()?;
    (first > 0 && last >= first).then_some((first, last))
}

// ---------------------------------------------------------------------------
// Synced Directory Backend (zero-subprocess, atomic temp+rename)
// ---------------------------------------------------------------------------

fn dir_pull(
    store: &mut Store,
    root: &Path,
    project_key: &str,
    self_id: &str,
    stats: &mut RemoteSyncStats,
) -> Result<(), String> {
    let proj_dir = root.join(project_key);
    let Ok(entries) = fs::read_dir(&proj_dir) else {
        return Ok(());
    };
    let self_needs_recovery = load_state(store).export_seq == 0;

    for entry in entries.flatten() {
        if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }
        let peer_id = entry.file_name().to_string_lossy().to_string();
        if !is_safe_segment(&peer_id) {
            continue;
        }
        let is_self = peer_id == self_id;
        if is_self && !self_needs_recovery {
            continue;
        }

        let peer_dir = entry.path();
        let peer = if is_self {
            PeerRow {
                last_event_id: 0,
                meta_hash: None,
                ref_oid: None,
            }
        } else {
            load_peer(store, &peer_id)
        };

        let meta_path = peer_dir.join("meta.json");
        let meta_raw = fs::read(&meta_path).ok();
        let meta_hash = meta_raw
            .as_ref()
            .map(|b| format!("{:016x}", fnv1a_64(b)));
        let meta_changed = meta_hash.is_some() && meta_hash != peer.meta_hash;

        let mut chunk_files: Vec<(i64, i64, PathBuf)> = Vec::new();
        if let Ok(chunks) = fs::read_dir(peer_dir.join("chunks")) {
            for ce in chunks.flatten() {
                let name = ce.file_name().to_string_lossy().to_string();
                if let Some((first, last)) = parse_chunk_range(&name) {
                    if last > peer.last_event_id {
                        chunk_files.push((first, last, ce.path()));
                    }
                }
            }
        }
        chunk_files.sort_by_key(|(first, last, _)| (*first, *last));

        if !meta_changed && chunk_files.is_empty() {
            continue;
        }

        let mut chunk_bufs = Vec::with_capacity(chunk_files.len());
        for (_, _, p) in &chunk_files {
            if let Ok(bytes) = fs::read(p) {
                chunk_bufs.push(bytes);
            }
        }
        let chunk_slices: Vec<&[u8]> = chunk_bufs.iter().map(Vec::as_slice).collect();
        let (added, _) = import_peer_payload(
            store,
            &peer_id,
            is_self,
            if meta_changed { meta_raw.as_deref() } else { None },
            &chunk_slices,
            meta_hash.as_deref(),
            None,
            peer.last_event_id,
        )?;
        stats.imported_events += added;
        if !is_self {
            stats.peers_synced += 1;
        }
    }
    Ok(())
}

fn dir_push(
    store: &Store,
    root: &Path,
    project_key: &str,
    self_id: &str,
    stats: &mut RemoteSyncStats,
) -> Result<(), String> {
    let batch = prepare_export(store, self_id)?;
    if !batch.meta_changed && batch.event_count == 0 {
        return Ok(());
    }
    let machine_dir = root.join(project_key).join(self_id);
    let chunks_dir = machine_dir.join("chunks");
    fs::create_dir_all(&chunks_dir)
        .map_err(|e| format!("failed to create sync dir {}: {e}", chunks_dir.display()))?;

    if let Some(name) = &batch.chunk_name {
        write_file_atomic(&chunks_dir.join(name), &batch.chunk_bytes)?;
        let _ = dir_compact_chunks(&chunks_dir);
    }
    if batch.meta_changed || !machine_dir.join("meta.json").exists() {
        write_file_atomic(&machine_dir.join("meta.json"), &batch.meta_bytes)?;
    }

    mark_exported(store, &batch, None)?;
    stats.exported_events += batch.event_count;
    stats.pushed = true;
    Ok(())
}

fn dir_compact_chunks(chunks_dir: &Path) -> Result<(), String> {
    let mut entries: Vec<(i64, i64, u64, PathBuf)> = Vec::new();
    for e in fs::read_dir(chunks_dir).map_err(|e| e.to_string())?.flatten() {
        let name = e.file_name().to_string_lossy().to_string();
        if let Some((first, last)) = parse_chunk_range(&name) {
            let len = e.metadata().map(|m| m.len()).unwrap_or(0);
            entries.push((first, last, len, e.path()));
        }
    }
    if entries.len() <= COMPACT_THRESHOLD {
        return Ok(());
    }
    entries.sort_by_key(|(f, l, _, _)| (*f, *l));

    let mut run: Vec<(i64, i64, PathBuf)> = Vec::new();
    let mut total_bytes = 0usize;
    for (first, last, len, path) in entries.into_iter().take(COMPACT_BATCH) {
        let len = len as usize;
        if !run.is_empty() && total_bytes + len > MAX_COMPACT_BYTES {
            break;
        }
        if let Some((_, prev_last, _)) = run.last() {
            if first != prev_last + 1 {
                break;
            }
        }
        total_bytes += len;
        run.push((first, last, path));
    }
    if run.len() < 2 {
        return Ok(());
    }

    let min_seq = run.first().unwrap().0;
    let max_seq = run.last().unwrap().1;
    let mut merged = Vec::with_capacity(total_bytes);
    for (_, _, p) in &run {
        merged.extend_from_slice(&fs::read(p).map_err(|e| e.to_string())?);
    }
    write_file_atomic(&chunks_dir.join(format_chunk_name(min_seq, max_seq)), &merged)?;
    for (_, _, p) in run {
        let _ = fs::remove_file(p);
    }
    Ok(())
}

fn write_file_atomic(dest: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = dest.parent().unwrap_or_else(|| Path::new("."));
    let name = dest
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file");
    let tmp = parent.join(format!(".{name}.tmp.{}.{}", std::process::id(), now_ms()));
    fs::write(&tmp, bytes).map_err(|e| format!("write {} failed: {e}", tmp.display()))?;
    fs::rename(&tmp, dest).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        format!("rename {} -> {} failed: {e}", tmp.display(), dest.display())
    })
}

// ---------------------------------------------------------------------------
// Bare Git Repo Backend (zero working tree, O(delta) packfile transfer)
// ---------------------------------------------------------------------------

fn ensure_bare_repo(sync_git: &Path) -> Result<(), String> {
    if sync_git.join("HEAD").is_file() {
        return Ok(());
    }
    fs::create_dir_all(sync_git)
        .map_err(|e| format!("failed to create {}: {e}", sync_git.display()))?;
    let out = git_run(sync_git, &["init", "--bare", "-q"], None, LOCAL_GIT_TIMEOUT)?;
    if !out.success {
        return Err(format!("git init --bare failed: {}", out.stderr_text()));
    }
    Ok(())
}

fn git_fetch_project(
    sync_git: &Path,
    url: &str,
    project_key: &str,
    net_timeout: Duration,
) -> Result<(), String> {
    let refspec = format!("+refs/rem/{project_key}/*:refs/remotes/rem/{project_key}/*");
    let out = git_run(
        sync_git,
        &["fetch", "--no-tags", "-q", url, &refspec],
        None,
        net_timeout,
    )?;
    if !out.success {
        let err = out.stderr_text();
        // A brand-new empty repo or project with no refs yet isn't an error.
        if err.contains("couldn't find remote ref") {
            return Ok(());
        }
        return Err(format!("git fetch failed: {err}"));
    }
    Ok(())
}

fn git_pull(
    store: &mut Store,
    sync_git: &Path,
    url: &str,
    project_key: &str,
    self_id: &str,
    net_timeout: Duration,
    stats: &mut RemoteSyncStats,
) -> Result<(), String> {
    git_fetch_project(sync_git, url, project_key, net_timeout)?;

    let prefix = format!("refs/remotes/rem/{project_key}/");
    let out = git_run(
        sync_git,
        &[
            "for-each-ref",
            "--format=%(refname) %(objectname)",
            &prefix,
        ],
        None,
        LOCAL_GIT_TIMEOUT,
    )?;
    if !out.success {
        return Err(format!("git for-each-ref failed: {}", out.stderr_text()));
    }

    let self_needs_recovery = load_state(store).export_seq == 0;
    let listing = String::from_utf8_lossy(&out.stdout);

    for line in listing.lines() {
        let Some((refname, ref_oid)) = line.trim().split_once(' ') else {
            continue;
        };
        let Some(peer_id) = refname.strip_prefix(&prefix) else {
            continue;
        };
        if !is_safe_segment(peer_id) || ref_oid.len() < 40 {
            continue;
        }
        let is_self = peer_id == self_id;
        if is_self {
            // If local ref is missing (e.g. sync.git was cleared), adopt remote tip so pushes chain cleanly.
            let local_ref = format!("refs/rem/{project_key}/{self_id}");
            if git_rev_parse(sync_git, &local_ref).is_none() {
                let _ = git_update_ref(sync_git, &local_ref, ref_oid, ZERO_OID);
            }
            if !self_needs_recovery {
                continue;
            }
        }

        let peer = if is_self {
            PeerRow {
                last_event_id: 0,
                meta_hash: None,
                ref_oid: None,
            }
        } else {
            load_peer(store, peer_id)
        };

        if !is_self && peer.ref_oid.as_deref() == Some(ref_oid) {
            continue;
        }

        let mut meta_oid: Option<String> = None;
        let mut needed_chunks: Vec<(i64, i64, String)> = Vec::new();
        for e in git_ls_tree_recursive(sync_git, ref_oid)? {
            if e.kind != "blob" {
                continue;
            }
            if e.name == "meta.json" {
                meta_oid = Some(e.oid);
            } else if let Some(chunk_name) = e.name.strip_prefix("chunks/") {
                if let Some((first, last)) = parse_chunk_range(chunk_name) {
                    if last > peer.last_event_id {
                        needed_chunks.push((first, last, e.oid));
                    }
                }
            }
        }
        let need_meta = meta_oid.as_deref().is_some() && meta_oid != peer.meta_hash;
        needed_chunks.sort_by_key(|(f, l, _)| (*f, *l));

        let mut batch_oids: Vec<&str> = Vec::new();
        if need_meta {
            if let Some(m) = meta_oid.as_deref() {
                batch_oids.push(m);
            }
        }
        for (_, _, oid) in &needed_chunks {
            batch_oids.push(oid.as_str());
        }

        let blobs = if batch_oids.is_empty() {
            HashMap::new()
        } else {
            git_cat_file_batch(sync_git, &batch_oids)?
        };

        let meta_bytes = if need_meta {
            meta_oid.as_deref().and_then(|o| blobs.get(o)).map(Vec::as_slice)
        } else {
            None
        };
        let chunk_slices: Vec<&[u8]> = needed_chunks
            .iter()
            .filter_map(|(_, _, o)| blobs.get(o).map(Vec::as_slice))
            .collect();

        let (added, _) = import_peer_payload(
            store,
            peer_id,
            is_self,
            meta_bytes,
            &chunk_slices,
            meta_oid.as_deref(),
            Some(ref_oid),
            peer.last_event_id,
        )?;
        stats.imported_events += added;
        if !is_self {
            stats.peers_synced += 1;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn git_push(
    store: &Store,
    sync_git: &Path,
    url: &str,
    project_key: &str,
    self_id: &str,
    already_fetched: bool,
    net_timeout: Duration,
    stats: &mut RemoteSyncStats,
) -> Result<(), String> {
    let local_ref = format!("refs/rem/{project_key}/{self_id}");
    let remote_tracking = format!("refs/remotes/rem/{project_key}/{self_id}");

    // Ensure local ref chains on top of an existing remote ref even on a fresh sync.git.
    let mut old_oid = git_rev_parse(sync_git, &local_ref);
    if old_oid.is_none() {
        if !already_fetched {
            git_fetch_project(sync_git, url, project_key, net_timeout)?;
        }
        if let Some(rt) = git_rev_parse(sync_git, &remote_tracking) {
            let _ = git_update_ref(sync_git, &local_ref, &rt, ZERO_OID);
            old_oid = Some(rt);
        }
    }

    let batch = prepare_export(store, self_id)?;
    let needs_commit = batch.event_count > 0 || batch.meta_changed;

    let new_oid = if needs_commit {
        let mut existing_meta_oid: Option<String> = None;
        let mut chunk_entries: Vec<(i64, i64, String, String)> = Vec::new(); // (first, last, oid, name)

        if let Some(tip) = old_oid.as_deref() {
            // Single recursive `ls-tree -r -z` fetches meta.json and all chunks/ blobs in one subprocess.
            for e in git_ls_tree_recursive(sync_git, tip)? {
                if e.kind != "blob" {
                    continue;
                }
                if e.name == "meta.json" {
                    existing_meta_oid = Some(e.oid);
                } else if let Some(chunk_name) = e.name.strip_prefix("chunks/") {
                    if let Some((f, l)) = parse_chunk_range(chunk_name) {
                        chunk_entries.push((f, l, e.oid, chunk_name.to_string()));
                    }
                }
            }
        }

        if let Some(name) = &batch.chunk_name {
            let oid = git_hash_object(sync_git, &batch.chunk_bytes)?;
            let (f, l) = parse_chunk_range(name).unwrap_or((1, 1));
            chunk_entries.push((f, l, oid, name.clone()));
        }

        // Self-bounding compaction: keep tree small for fast mktree and fast cold clones.
        if chunk_entries.len() > COMPACT_THRESHOLD {
            let _ = git_compact_chunks(sync_git, &mut chunk_entries);
        }

        let meta_oid = if batch.meta_changed || existing_meta_oid.is_none() {
            git_hash_object(sync_git, &batch.meta_bytes)?
        } else {
            existing_meta_oid.unwrap()
        };

        chunk_entries.sort_by(|a, b| a.3.cmp(&b.3));
        let chunks_tree_oid = if chunk_entries.is_empty() {
            None
        } else {
            let mut tree_input = String::new();
            for (_, _, oid, name) in &chunk_entries {
                tree_input.push_str("100644 blob ");
                tree_input.push_str(oid);
                tree_input.push('\t');
                tree_input.push_str(name);
                tree_input.push('\n');
            }
            Some(git_mktree(sync_git, tree_input.as_bytes())?)
        };

        let mut root_input = String::new();
        if let Some(ct) = chunks_tree_oid {
            root_input.push_str("040000 tree ");
            root_input.push_str(&ct);
            root_input.push_str("\tchunks\n");
        }
        root_input.push_str("100644 blob ");
        root_input.push_str(&meta_oid);
        root_input.push_str("\tmeta.json\n");
        let root_tree_oid = git_mktree(sync_git, root_input.as_bytes())?;

        let commit_oid = git_commit_tree(sync_git, &root_tree_oid, old_oid.as_deref())?;
        let expected_old = old_oid.as_deref().unwrap_or(ZERO_OID);
        git_update_ref(sync_git, &local_ref, &commit_oid, expected_old)?;

        // Commit is now durable in sync.git even if the network push is interrupted.
        mark_exported(store, &batch, Some(&commit_oid))?;
        stats.exported_events += batch.event_count;
        Some(commit_oid)
    } else {
        old_oid
    };

    // Push whenever we have a local commit ahead of the remote tracking ref.
    let Some(local_tip) = new_oid else {
        return Ok(());
    };
    let remote_tip = git_rev_parse(sync_git, &remote_tracking);
    if remote_tip.as_deref() == Some(local_tip.as_str()) {
        return Ok(());
    }

    let push_spec = format!("{local_ref}:{local_ref}");
    let out = git_run(
        sync_git,
        &["push", "--no-verify", "-q", url, &push_spec],
        None,
        net_timeout,
    )?;
    if !out.success {
        return Err(format!("git push failed: {}", out.stderr_text()));
    }
    // Keep remote-tracking ref in sync so subsequent idle runs skip pushing.
    let _ = git_run(
        sync_git,
        &["update-ref", &remote_tracking, &local_tip],
        None,
        LOCAL_GIT_TIMEOUT,
    );
    stats.pushed = true;
    Ok(())
}

fn git_compact_chunks(
    sync_git: &Path,
    entries: &mut Vec<(i64, i64, String, String)>,
) -> Result<(), String> {
    entries.sort_by_key(|(f, l, _, _)| (*f, *l));
    let mut run_len = 0usize;
    for i in 0..entries.len().min(COMPACT_BATCH) {
        if i > 0 && entries[i].0 != entries[i - 1].1 + 1 {
            break;
        }
        run_len = i + 1;
    }
    if run_len < 2 {
        return Ok(());
    }
    let oids: Vec<&str> = entries[..run_len].iter().map(|e| e.2.as_str()).collect();
    let blobs = git_cat_file_batch(sync_git, &oids)?;

    let mut merged = Vec::new();
    let mut taken = 0usize;
    for e in &entries[..run_len] {
        let Some(b) = blobs.get(&e.2) else {
            break;
        };
        if taken > 0 && merged.len() + b.len() > MAX_COMPACT_BYTES {
            break;
        }
        merged.extend_from_slice(b);
        taken += 1;
    }
    if taken < 2 {
        return Ok(());
    }
    let min_seq = entries[0].0;
    let max_seq = entries[taken - 1].1;
    let new_oid = git_hash_object(sync_git, &merged)?;
    let new_name = format_chunk_name(min_seq, max_seq);
    entries.drain(..taken);
    entries.push((min_seq, max_seq, new_oid, new_name));
    Ok(())
}

struct TreeEntry {
    kind: String,
    oid: String,
    name: String,
}

fn git_ls_tree_recursive(sync_git: &Path, tree_ish: &str) -> Result<Vec<TreeEntry>, String> {
    let out = git_run(
        sync_git,
        &["ls-tree", "-r", "-z", tree_ish],
        None,
        LOCAL_GIT_TIMEOUT,
    )?;
    if !out.success {
        return Err(format!("git ls-tree {tree_ish} failed: {}", out.stderr_text()));
    }
    let mut entries = Vec::new();
    for rec in out.stdout.split(|&b| b == 0) {
        if rec.is_empty() {
            continue;
        }
        let Some(tab) = rec.iter().position(|&b| b == b'\t') else {
            continue;
        };
        let header = String::from_utf8_lossy(&rec[..tab]);
        let name = String::from_utf8_lossy(&rec[tab + 1..]).to_string();
        let mut parts = header.split_whitespace();
        let _mode = parts.next();
        let Some(kind) = parts.next() else { continue };
        let Some(oid) = parts.next() else { continue };
        entries.push(TreeEntry {
            kind: kind.to_string(),
            oid: oid.to_string(),
            name,
        });
    }
    Ok(entries)
}

fn git_cat_file_batch(sync_git: &Path, oids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
    let mut input = String::with_capacity(oids.len() * 41);
    for oid in oids {
        input.push_str(oid);
        input.push('\n');
    }
    let out = git_run(
        sync_git,
        &["cat-file", "--batch"],
        Some(input.as_bytes()),
        LOCAL_GIT_TIMEOUT,
    )?;
    if !out.success {
        return Err(format!("git cat-file --batch failed: {}", out.stderr_text()));
    }

    let data = &out.stdout;
    let mut pos = 0usize;
    let mut map = HashMap::with_capacity(oids.len());
    while pos < data.len() {
        let Some(nl) = data[pos..].iter().position(|&b| b == b'\n') else {
            break;
        };
        let header = String::from_utf8_lossy(&data[pos..pos + nl]);
        pos += nl + 1;
        let parts: Vec<&str> = header.split_whitespace().collect();
        if parts.len() >= 3 && parts[1] != "missing" {
            if let Ok(size) = parts[2].parse::<usize>() {
                if pos + size <= data.len() {
                    map.insert(parts[0].to_string(), data[pos..pos + size].to_vec());
                    pos += size;
                    if pos < data.len() && data[pos] == b'\n' {
                        pos += 1;
                    }
                } else {
                    break;
                }
            }
        }
    }
    Ok(map)
}

fn git_rev_parse(sync_git: &Path, rev: &str) -> Option<String> {
    // Fast zero-subprocess lookup for loose refs (common path since gc.auto=0).
    if rev.starts_with("refs/") {
        if let Ok(raw) = fs::read_to_string(sync_git.join(rev)) {
            let s = raw.trim();
            if s.len() >= 40 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Some(s.to_string());
            }
        }
    }
    let out = git_run(
        sync_git,
        &["rev-parse", "--verify", "-q", rev],
        None,
        LOCAL_GIT_TIMEOUT,
    )
    .ok()?;
    if !out.success {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
    (s.len() >= 40).then_some(s)
}

fn git_hash_object(sync_git: &Path, bytes: &[u8]) -> Result<String, String> {
    let out = git_run(
        sync_git,
        &["hash-object", "-w", "--stdin"],
        Some(bytes),
        LOCAL_GIT_TIMEOUT,
    )?;
    if !out.success {
        return Err(format!("git hash-object failed: {}", out.stderr_text()));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn git_mktree(sync_git: &Path, entries: &[u8]) -> Result<String, String> {
    let out = git_run(sync_git, &["mktree"], Some(entries), LOCAL_GIT_TIMEOUT)?;
    if !out.success {
        return Err(format!("git mktree failed: {}", out.stderr_text()));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn git_commit_tree(
    sync_git: &Path,
    tree_oid: &str,
    parent: Option<&str>,
) -> Result<String, String> {
    let mut args = vec![
        "-c",
        "user.name=rem",
        "-c",
        "user.email=rem@local",
        "-c",
        "commit.gpgsign=false",
        "commit-tree",
        tree_oid,
    ];
    if let Some(p) = parent {
        args.push("-p");
        args.push(p);
    }
    args.push("-m");
    args.push("rem sync");
    let out = git_run(sync_git, &args, None, LOCAL_GIT_TIMEOUT)?;
    if !out.success {
        return Err(format!("git commit-tree failed: {}", out.stderr_text()));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn git_update_ref(
    sync_git: &Path,
    refname: &str,
    new_oid: &str,
    old_oid: &str,
) -> Result<(), String> {
    let out = git_run(
        sync_git,
        &["update-ref", refname, new_oid, old_oid],
        None,
        LOCAL_GIT_TIMEOUT,
    )?;
    if !out.success {
        return Err(format!("git update-ref failed: {}", out.stderr_text()));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Non-interactive, deadlock-free, timeout-enforced git subprocess runner
// ---------------------------------------------------------------------------

struct CmdOutput {
    success: bool,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl CmdOutput {
    fn stderr_text(&self) -> String {
        String::from_utf8_lossy(&self.stderr).trim().to_string()
    }
}

fn git_run(
    git_dir: &Path,
    args: &[&str],
    stdin_bytes: Option<&[u8]>,
    timeout: Duration,
) -> Result<CmdOutput, String> {
    let mut cmd = Command::new("git");
    cmd.arg("-c")
        .arg("gc.auto=0")
        .arg("--git-dir")
        .arg(git_dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .env("SSH_ASKPASS_REQUIRE", "never")
        .stdin(if stdin_bytes.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    if env::var_os("GIT_SSH_COMMAND").is_none() {
        cmd.env(
            "GIT_SSH_COMMAND",
            "ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2",
        );
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn git: {e}"))?;

    let mut child_stdin = child.stdin.take();
    let mut child_stdout = child.stdout.take();
    let mut child_stderr = child.stderr.take();

    // Drain stdout/stderr concurrently with writing stdin so >64KB pipes can never deadlock.
    let (stdout, stderr, timed_out, status) = thread::scope(|s| {
        let writer = stdin_bytes.map(|bytes| {
            s.spawn(move || {
                if let Some(mut sin) = child_stdin.take() {
                    let _ = sin.write_all(bytes);
                }
            })
        });
        let out_handle = s.spawn(move || {
            let mut buf = Vec::new();
            if let Some(mut sout) = child_stdout.take() {
                let _ = sout.read_to_end(&mut buf);
            }
            buf
        });
        let err_handle = s.spawn(move || {
            let mut buf = Vec::new();
            if let Some(mut serr) = child_stderr.take() {
                let _ = serr.read_to_end(&mut buf);
            }
            buf
        });

        let deadline = Instant::now() + timeout;
        let mut timed_out = false;
        let mut polls = 0u32;
        let status = loop {
            match child.try_wait() {
                Ok(Some(st)) => break Some(st),
                Ok(None) => {
                    if Instant::now() >= deadline {
                        timed_out = true;
                        let _ = child.kill();
                        break child.wait().ok();
                    }
                    // Adaptive poll: fast local git plumbing completes in ~1ms; network ops back off to 10ms.
                    let delay = if polls < 10 {
                        Duration::from_micros(500)
                    } else if polls < 30 {
                        Duration::from_millis(2)
                    } else {
                        Duration::from_millis(10)
                    };
                    polls = polls.saturating_add(1);
                    thread::sleep(delay);
                }
                Err(_) => break None,
            }
        };

        if let Some(w) = writer {
            let _ = w.join();
        }
        let stdout = out_handle.join().unwrap_or_default();
        let stderr = err_handle.join().unwrap_or_default();
        (stdout, stderr, timed_out, status)
    });

    if timed_out {
        return Err(format!("git {} timed out after {}s", args.first().copied().unwrap_or(""), timeout.as_secs()));
    }

    Ok(CmdOutput {
        success: status.map(|s| s.success()).unwrap_or(false),
        stdout,
        stderr,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_tmp(tag: &str) -> PathBuf {
        let p = env::temp_dir().join(format!(
            "rem-remote-{tag}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&p).unwrap();
        p
    }

    fn init_git_repo(dir: &Path, origin_url: &str) {
        fs::create_dir_all(dir).unwrap();
        let ok = Command::new("git")
            .args(["init", "-q"])
            .current_dir(dir)
            .status()
            .unwrap()
            .success();
        assert!(ok);
        let ok = Command::new("git")
            .args(["remote", "add", "origin", origin_url])
            .current_dir(dir)
            .status()
            .unwrap()
            .success();
        assert!(ok);
    }

    #[test]
    fn parses_git_urls_and_local_dirs() {
        assert!(matches!(
            parse_target("git@github.com:user/rem-memory.git"),
            RemoteTarget::Git(_)
        ));
        assert!(matches!(
            parse_target("https://github.com/user/rem-memory.git"),
            RemoteTarget::Git(_)
        ));
        assert!(matches!(
            parse_target("ssh://git@vps/srv/rem.git"),
            RemoteTarget::Git(_)
        ));
        assert!(matches!(
            parse_target("/tmp/nonexistent-sync-dir"),
            RemoteTarget::Dir(_)
        ));
        assert!(matches!(
            parse_target("/tmp/nonexistent-bare.git"),
            RemoteTarget::Git(_)
        ));
    }

    #[test]
    fn dir_backend_roundtrip_metadata_updates_compaction_and_self_recovery() {
        let base = mk_tmp("dir");
        let sync_dir = base.join("shared");
        let repo_a = base.join("mac/rem");
        let repo_b = base.join("vps/rem");
        // Same project via SSH on A and HTTPS on B.
        init_git_repo(&repo_a, "git@github.com:Example/Project.git");
        init_git_repo(&repo_b, "https://github.com/example/project.git");

        let ctx_a = ProjectContext::resolve(Some(&repo_a)).unwrap();
        let ctx_b = ProjectContext::resolve(Some(&repo_b)).unwrap();
        assert_eq!(ctx_a.project_key(), ctx_b.project_key());

        let store_a = Store::open(&ctx_a.db_path).unwrap();
        let mut store_b = Store::open(&ctx_b.db_path).unwrap();

        // Machine A creates a session (auto-title, no thread_id yet) + an event with a secret.
        store_a
            .upsert_session("sess-a", None, "claude-code", Some("main"), None, 1000, Some("auto title"), false)
            .unwrap();
        store_a
            .append_event("sess-a", Some(0), 1001, "user", None, "hello from mac sk-ant-1234567890abcdef123456", None)
            .unwrap();

        // Machine B creates its own session on the same shared thread.
        store_b
            .upsert_session("sess-b", Some("thread-1"), "codex", Some("feat"), None, 1005, Some("vps work"), false)
            .unwrap();
        store_b
            .append_event("sess-b", Some(0), 1006, "assistant", None, "answer from vps", Some("src/lib.rs"))
            .unwrap();

        let target = RemoteTarget::Dir(sync_dir.clone());
        let pk = ctx_a.project_key();

        // Push A, push B, pull A, pull B (passing distinct machine IDs explicitly via helper).
        let mut s = RemoteSyncStats::default();
        dir_push(&store_a, &sync_dir, &pk, "mac-1", &mut s).unwrap();
        assert_eq!(s.exported_events, 1);

        let mut s = RemoteSyncStats::default();
        dir_push(&store_b, &sync_dir, &pk, "vps-1", &mut s).unwrap();
        assert_eq!(s.exported_events, 1);

        let mut s = RemoteSyncStats::default();
        dir_pull(&mut store_b, &sync_dir, &pk, "vps-1", &mut s).unwrap();
        assert_eq!(s.imported_events, 1);
        assert_eq!(s.peers_synced, 1);

        // Verify secret was redacted and B does NOT re-export A's event (no echo loop).
        let hits = store_b.search("hello", None, None, None, None, None, 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert!(!hits[0].snippet.contains("1234567890abcdef"));
        let mut s = RemoteSyncStats::default();
        dir_push(&store_b, &sync_dir, &pk, "vps-1", &mut s).unwrap();
        assert_eq!(s.exported_events, 0);

        // Late metadata update on A: t3::try_fill sets thread_id, custom-title renames, and adopted_threads gains a row.
        store_a
            .conn()
            .execute("UPDATE sessions SET thread_id = 'thread-1' WHERE session_id = 'sess-a'", [])
            .unwrap();
        store_a
            .upsert_session("sess-a", None, "claude-code", Some("main"), None, 1010, Some("Renamed"), true)
            .unwrap();
        store_a
            .conn()
            .execute("INSERT INTO adopted_threads VALUES ('thread-blog', '/elsewhere/blog')", [])
            .unwrap();

        let mut s = RemoteSyncStats::default();
        dir_push(&store_a, &sync_dir, &pk, "mac-1", &mut s).unwrap();
        assert!(s.pushed);
        assert_eq!(s.exported_events, 0); // Metadata-only push!

        let mut s = RemoteSyncStats::default();
        dir_pull(&mut store_b, &sync_dir, &pk, "vps-1", &mut s).unwrap();
        // Now read_thread("thread-1") on B stitches A's turn AND B's turn chronologically!
        let page = store_b.read_thread("thread-1", 0, None, 0, &[]).unwrap();
        assert_eq!(page.events.len(), 2);
        assert_eq!(page.events[0].session_id, "sess-a");
        assert_eq!(page.events[1].session_id, "sess-b");
        let sessions_b = store_b.list_sessions(None, None, Some("thread-1"), None, 10).unwrap();
        let sess_a_on_b = sessions_b.iter().find(|x| x.session_id == "sess-a").unwrap();
        assert_eq!(sess_a_on_b.title.as_deref(), Some("Renamed"));
        let adopted_count: i64 = store_b
            .conn()
            .query_row("SELECT COUNT(*) FROM adopted_threads WHERE thread_id = 'thread-blog'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(adopted_count, 1);

        // Self-recovery: wipe A's rem.db completely, reopen, pull -> recovers BOTH A and B and keeps wire_seq monotonic!
        drop(store_a);
        let _ = fs::remove_file(&ctx_a.db_path);
        let _ = fs::remove_file(format!("{}-wal", ctx_a.db_path.display()));
        let _ = fs::remove_file(format!("{}-shm", ctx_a.db_path.display()));
        let mut store_a2 = Store::open(&ctx_a.db_path).unwrap();
        let mut s = RemoteSyncStats::default();
        dir_pull(&mut store_a2, &sync_dir, &pk, "mac-1", &mut s).unwrap();
        assert_eq!(s.imported_events, 2); // Recovered both sess-a and sess-b!

        // A new local event on recovered A gets wire_seq = 2 (> 1) so B imports it instead of skipping!
        store_a2
            .append_event("sess-a", Some(1), 2000, "user", None, "after db wipe", None)
            .unwrap();
        let mut s = RemoteSyncStats::default();
        dir_push(&store_a2, &sync_dir, &pk, "mac-1", &mut s).unwrap();
        assert_eq!(s.exported_events, 1);

        let mut s = RemoteSyncStats::default();
        dir_pull(&mut store_b, &sync_dir, &pk, "vps-1", &mut s).unwrap();
        assert_eq!(s.imported_events, 1);
        let hits = store_b.search("wipe", None, None, None, None, None, 10).unwrap();
        assert_eq!(hits.len(), 1);

        let _ = target;
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn git_bare_backend_two_machines_roundtrip_and_compaction() {
        let base = mk_tmp("git");
        let remote_bare = base.join("remote-memory.git");
        ensure_bare_repo(&remote_bare).unwrap();
        let sync_git_a = base.join("cache-a/sync.git");
        let sync_git_b = base.join("cache-b/sync.git");
        ensure_bare_repo(&sync_git_a).unwrap();
        ensure_bare_repo(&sync_git_b).unwrap();

        let repo_a = base.join("a/app");
        let repo_b = base.join("b/app");
        init_git_repo(&repo_a, "git@github.com:org/app.git");
        init_git_repo(&repo_b, "https://github.com/org/app.git");
        let ctx_a = ProjectContext::resolve(Some(&repo_a)).unwrap();
        let ctx_b = ProjectContext::resolve(Some(&repo_b)).unwrap();
        let pk = ctx_a.project_key();
        let url = remote_bare.to_string_lossy().to_string();

        let mut store_a = Store::open(&ctx_a.db_path).unwrap();
        let mut store_b = Store::open(&ctx_b.db_path).unwrap();

        // Pull on a brand-new empty remote repo must succeed with 0 events.
        let mut stats = RemoteSyncStats::default();
        git_pull(&mut store_a, &sync_git_a, &url, &pk, "mac-a", LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.imported_events, 0);

        store_a
            .upsert_session("sa", Some("t1"), "claude-code", Some("main"), Some("abc"), 100, Some("Mac work"), false)
            .unwrap();
        store_a
            .append_event("sa", Some(0), 101, "assistant", None, "implemented cache eviction", Some("src/cache.rs"))
            .unwrap();

        let mut stats = RemoteSyncStats::default();
        git_push(&store_a, &sync_git_a, &url, &pk, "mac-a", true, LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.exported_events, 1);
        assert!(stats.pushed);

        // Idle second push is a zero-work no-op.
        let mut stats = RemoteSyncStats::default();
        git_push(&store_a, &sync_git_a, &url, &pk, "mac-a", true, LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.exported_events, 0);
        assert!(!stats.pushed);

        // Machine B pulls from bare remote and finds A's event via FTS5.
        let mut stats = RemoteSyncStats::default();
        git_pull(&mut store_b, &sync_git_b, &url, &pk, "vps-b", LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.imported_events, 1);
        assert_eq!(stats.peers_synced, 1);
        let hits = store_b.search("eviction", None, None, None, None, None, 10).unwrap();
        assert_eq!(hits.len(), 1);

        // Machine B pushes a new event; Machine A pulls it.
        store_b
            .upsert_session("sb", Some("t1"), "codex", Some("main"), Some("def"), 200, Some("VPS tests"), false)
            .unwrap();
        store_b
            .append_event("sb", Some(0), 201, "decision", None, "use LRU with 256MB cap", None)
            .unwrap();
        let mut stats = RemoteSyncStats::default();
        git_push(&store_b, &sync_git_b, &url, &pk, "vps-b", true, LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.exported_events, 1);

        let mut stats = RemoteSyncStats::default();
        git_pull(&mut store_a, &sync_git_a, &url, &pk, "mac-a", LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.imported_events, 1);
        let page = store_a.read_thread("t1", 0, None, 0, &[]).unwrap();
        assert_eq!(page.events.len(), 2);

        // Verify git_compact_chunks coalesces > COMPACT_THRESHOLD chunks without losing any events.
        for i in 1..=(COMPACT_THRESHOLD as i64 + 3) {
            store_a
                .append_event("sa", Some(i), 300 + i, "user", None, &format!("turn {i}"), None)
                .unwrap();
            let mut s = RemoteSyncStats::default();
            git_push(&store_a, &sync_git_a, &url, &pk, "mac-a", true, LOCAL_GIT_TIMEOUT, &mut s).unwrap();
        }
        // Tree should have been compacted below threshold.
        let tip = git_rev_parse(&sync_git_a, &format!("refs/rem/{pk}/mac-a")).unwrap();
        let tree_count = git_ls_tree_recursive(&sync_git_a, &tip)
            .unwrap()
            .into_iter()
            .filter(|e| e.name.starts_with("chunks/"))
            .count();
        assert!(tree_count < COMPACT_THRESHOLD, "expected compaction, got {tree_count} chunks");

        // Machine B pulls all newly added events across the compaction boundary cleanly.
        let mut stats = RemoteSyncStats::default();
        git_pull(&mut store_b, &sync_git_b, &url, &pk, "vps-b", LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.imported_events, COMPACT_THRESHOLD + 3);

        // A brand-new Machine C cold-bootstraps and gets every single event from both A and B.
        let repo_c = base.join("c/app");
        let sync_git_c = base.join("cache-c/sync.git");
        ensure_bare_repo(&sync_git_c).unwrap();
        init_git_repo(&repo_c, "git@github.com:org/app.git");
        let ctx_c = ProjectContext::resolve(Some(&repo_c)).unwrap();
        let mut store_c = Store::open(&ctx_c.db_path).unwrap();
        let mut stats = RemoteSyncStats::default();
        git_pull(&mut store_c, &sync_git_c, &url, &pk, "box-c", LOCAL_GIT_TIMEOUT, &mut stats).unwrap();
        assert_eq!(stats.imported_events, COMPACT_THRESHOLD + 5); // 1 + 1 + (64+3)
        assert_eq!(stats.peers_synced, 2);

        let _ = fs::remove_dir_all(&base);
    }
}
