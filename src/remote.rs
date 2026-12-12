//! Cross-machine memory sync through one private Git repo (`rem remote <url>`).
//! Each rem.db has its own bare cache and owns `refs/rem/<project_key>/<replica_id>`:
//!   meta.json                            local session metadata + adopted_threads
//!   chunks/<first:012>-<last:012>.jsonl  redacted events, numbered by a per-replica wire_seq
//! A cursor describes a published commit. The bare cache can be discarded at any time.
//! Commits chain to their parent so pushes send only new objects; peers fetch `--depth=1`, so chunks
//! merged away by compaction are never downloaded.

use crate::db::{now_ms, redact_secrets_cow, Import, Store};
use crate::project::{fnv1a_64, ProjectContext, ProjectRemotes};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::env;
use std::fs::{self, OpenOptions, TryLockError};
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

// The stdio process sets this once, on EOF. Leave time to reap Git and its helpers.
pub(crate) static SHUTDOWN_DEADLINE: OnceLock<Instant> = OnceLock::new();

pub(crate) fn shutdown_due() -> bool {
    SHUTDOWN_DEADLINE.get().is_some_and(|d| *d <= Instant::now() + Duration::from_millis(100))
}

#[derive(Debug, Default, Serialize)]
pub struct RemoteSyncStats {
    pub exported_events: usize,
    pub imported_events: usize,
    pub peers_synced: usize,
    pub pushed: bool,
    pub busy: bool,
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

struct State {
    replica: String,
    legacy_suffix: String,
    project_key: Option<String>,
    target_hash: Option<String>,
    published_oid: Option<String>,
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

/// Keep URL credentials and query strings out of CLI output and SQL-readable errors.
pub fn display_target(url: &str) -> String {
    let url = url.split(['?', '#']).next().unwrap_or_default();
    if let Some((scheme, rest)) = url.split_once("://") {
        let authority = rest.split('/').next().unwrap_or_default();
        if let Some((_, host)) = authority.rsplit_once('@') {
            return format!("{scheme}://{host}{}", &rest[authority.len()..]);
        }
    }
    redact_secrets_cow(url).into_owned()
}

pub fn set_target(url: Option<&str>) -> Result<(), String> {
    let cfg = data_dir().join("remote");
    match url.map(str::trim).filter(|u| !u.is_empty()) {
        None => match fs::remove_file(&cfg) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(format!("failed to clear {}: {e}", cfg.display())),
            _ => Ok(()),
        },
        Some(u) => {
            let write = || -> std::io::Result<()> {
                fs::create_dir_all(data_dir())?;
                let mut opts = OpenOptions::new();
                opts.write(true).create(true).truncate(true);
                #[cfg(unix)]
                std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
                let mut file = opts.open(&cfg)?;
                #[cfg(unix)]
                file.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
                writeln!(file, "{u}")
            };
            write().map_err(|e| format!("failed to write {}: {e}", cfg.display()))
        }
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

pub fn replica_id(store: &Store) -> Result<String, String> {
    store.conn().query_row("SELECT replica_id FROM remote_state WHERE id = 1", [], |r| r.get(0))
        .map_err(|e| format!("failed to read replica ID: {e}"))
}

pub fn status(store: &Store, ctx: &ProjectContext) -> Result<RemoteStatus, String> {
    let st = load_state(store)?;
    let peers = store
        .conn()
        .prepare("SELECT machine_id, label, last_event_id FROM remote_peers ORDER BY synced_at DESC")
        .and_then(|mut s| {
            s.query_map([], |r| {
                Ok(PeerStatus { replica_id: r.get(0)?, label: r.get(1)?, last_event_id: r.get(2)? })
            })?.collect()
        })
        .map_err(|e| format!("failed to read remote peers: {e}"))?;
    Ok(RemoteStatus {
        target: target().map(|url| display_target(&url)),
        replica_id: st.replica,
        project_key: ctx.remotes().map(|r| r.key),
        export_seq: st.export_seq,
        peers,
        last_error: st.last_error,
    })
}

// The cache is disposable. Keying it by path gives copied DBs independent Git locks
// even before they discover that their shared replica has diverged.
fn cache_path(root: &Path, db: &Path) -> PathBuf {
    let hash = fnv1a_64(db.as_os_str().as_encoded_bytes());
    root.join("sync").join(format!("{hash:016x}.git"))
}

/// Synchronize an opted-in project with its private Git repository.
pub fn sync_remote(
    store: &Store,
    ctx: &ProjectContext,
    timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    let Some(url) = target() else {
        return Ok(RemoteSyncStats::default());
    };
    let Some(remotes) = ctx.remotes() else {
        return Ok(RemoteSyncStats::default());
    };
    sync_target(store, &ctx.db_path, &remotes, &url, true, timeout)
}

pub(crate) fn sync_target(
    store: &Store, db: &Path, remotes: &ProjectRemotes, url: &str, pull: bool, timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    sync_with(store, db, remotes, url, &cache_path(&data_dir(), db), pull, timeout)
}

fn sync_with(
    store: &Store,
    db_path: &Path,
    remotes: &ProjectRemotes,
    url: &str,
    sync_git: &Path,
    pull: bool,
    timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    // The OS releases the lock when the process dies, so a crash never wedges sync.
    let lock_path = db_path.with_extension("sync.lock");
    let lock = OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path)
        .map_err(|e| format!("failed to open {}: {e}", lock_path.display()))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(RemoteSyncStats { busy: true, ..Default::default() }),
        Err(TryLockError::Error(e)) => return Err(format!("failed to lock {}: {e}", lock_path.display())),
    }
    let res = if remotes.contains(url) {
        Err("Choose a separate private Git repository for memory sync. This target is the project's own remote.".into())
    } else {
        // Sequential imports and exports can otherwise fault an entire database into
        // memory. Use SQLite's bounded page cache, then restore the reader's settings.
        let conn = store.conn();
        let mmap = conn.pragma_query_value(None, "mmap_size", |r| r.get::<_, i64>(0)).ok();
        if mmap.is_some() {
            let _ = conn.pragma_update(None, "mmap_size", 0);
        }
        let result = sync_locked(store, &remotes.key, url, sync_git, pull, timeout);
        if let Some(size) = mmap {
            let _ = conn.pragma_update(None, "mmap_size", size);
        }
        result
    };
    // An idle sync must not invalidate the T3 cache in other readers.
    store.conn().execute(
        "UPDATE remote_state SET last_error = ?1 WHERE id = 1 AND last_error IS NOT ?1",
        [res.as_ref().err()],
    ).map_err(|e| format!("failed to record remote status: {e}"))?;
    res
}

fn sync_locked(
    store: &Store,
    key: &str,
    url: &str,
    sync_git: &Path,
    pull: bool,
    timeout: Duration,
) -> Result<RemoteSyncStats, String> {
    if !sync_git.join("HEAD").is_file() {
        fs::create_dir_all(sync_git).map_err(|e| format!("failed to create {}: {e}", sync_git.display()))?;
        git(sync_git, &["init", "--bare", "-q"], None, LOCAL_TIMEOUT)?;
    }
    let mut stats = RemoteSyncStats::default();
    let mut state = load_state(store)?;
    let target_hash = format!("{:016x}", fnv1a_64(display_target(url).as_bytes()));
    let same_target = state.target_hash.as_deref() == Some(&target_hash)
        && state.project_key.as_deref() == Some(key);
    let cached = rev_parse(sync_git, &format!("refs/rem/{key}/{}", state.replica));
    let mut peer_error = None;
    if pull || !same_target || state.last_error.is_some() || state.published_oid.is_none()
        || cached != state.published_oid
    {
        // Listing refs distinguishes an empty project from a failed transport, including
        // servers that print banners. Only changed peer tips need a shallow fetch.
        let prefix = format!("refs/rem/{key}/");
        let raw = git(sync_git, &["ls-remote", "--refs", "--", url, &format!("{prefix}*")], None, timeout)?;
        let listing = String::from_utf8_lossy(&raw);
        let refs: Vec<_> = listing.lines().filter_map(|line| {
            let (oid, name) = line.split_once('\t')?;
            Some((name.strip_prefix(&prefix)?, oid))
        }).collect();
        let own = refs.iter().find(|(id, _)| *id == state.replica).map(|&(_, oid)| oid);
        if !same_target || own != state.published_oid.as_deref() {
            // A copied or restored DB cannot assume the advertised tip is its own work.
            // Preserve that writer's ref and import it like any other peer. A fresh target
            // starts from SQLite with no shallow ancestry from a different repository.
            reset_namespace(store, key, &target_hash, own.is_some())?;
            state = load_state(store)?;
        }

        let mut changed = Vec::new();
        for (id, oid) in refs {
            let needed = if id == state.replica {
                cached.as_deref() != Some(oid)
            } else {
                !store.conn().query_row(
                    "SELECT EXISTS(SELECT 1 FROM remote_peers WHERE machine_id = ?1 AND ref_oid = ?2)",
                    [id, oid], |r| r.get::<_, bool>(0),
                ).map_err(|e| e.to_string())?
            };
            if needed {
                changed.push(id);
            }
        }
        if !changed.is_empty() {
            let specs: Vec<_> = changed.iter().map(|id| format!("+{prefix}{id}:{prefix}{id}")).collect();
            let mut args = vec!["fetch", "--depth=1", "--no-tags", "--no-write-fetch-head", "-q", "--", url];
            args.extend(specs.iter().map(String::as_str));
            git(sync_git, &args, None, timeout)?;
            for peer in changed {
                let oid = rev_parse(sync_git, &format!("{prefix}{peer}"))
                    .ok_or_else(|| format!("missing fetched ref for {peer}"))?;
                if peer == state.replica {
                    if Some(&oid) != state.published_oid.as_ref() {
                        return Err("replica advanced during fetch, retry sync".into());
                    }
                    continue;
                }
                match pull_peer(store, sync_git, peer, &oid, &state.legacy_suffix) {
                    Ok(n) => {
                        stats.imported_events += n;
                        stats.peers_synced += 1;
                    }
                    Err(e) => {
                        peer_error.get_or_insert(format!("peer {peer}: {e}"));
                    }
                }
            }
        }
    }
    match git_push(store, sync_git, url, key, &state, timeout)? {
        Publish::Unchanged => {}
        Publish::Pushed(n) => {
            stats.pushed = true;
            stats.exported_events = n;
        }
        Publish::StaleCursor => {
            // A restored cursor disagrees with the acknowledged tree. Import that
            // history under a fresh identity. Its first push has no parent to retry.
            reset_namespace(store, key, &target_hash, true)?;
            let mut retry = sync_locked(store, key, url, sync_git, true, timeout)?;
            retry.imported_events += stats.imported_events;
            return Ok(retry);
        }
    }
    peer_error.map_or(Ok(stats), Err)
}

fn reset_namespace(store: &Store, key: &str, target: &str, fork: bool) -> Result<(), String> {
    let err = |e: rusqlite::Error| format!("failed to reset sync state: {e}");
    let tx = Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate).map_err(err)?;
    tx.execute(
        "UPDATE remote_state SET project_key = ?1, target_hash = ?2,
           replica_id = CASE WHEN ?3 THEN lower(hex(randomblob(8))) ELSE replica_id END,
           published_oid = NULL, last_exported_id = 0, export_seq = 0, meta_hash = NULL WHERE id = 1",
        params![key, target, fork],
    ).map_err(err)?;
    // Rebuild routes in wire order so turns before a fork stay in the common history.
    tx.execute_batch("DELETE FROM remote_peers; DELETE FROM remote_duplicates; DELETE FROM remote_conflicts;")
        .map_err(err)?;
    tx.commit().map_err(err)
}

fn load_state(store: &Store) -> Result<State, String> {
    store.conn().query_row(
        "SELECT replica_id, project_key, target_hash, published_oid, last_exported_id,
                export_seq, meta_hash, last_error, legacy_suffix FROM remote_state WHERE id = 1",
        [],
        |r| Ok(State {
            replica: r.get(0)?, project_key: r.get(1)?, target_hash: r.get(2)?, published_oid: r.get(3)?,
            last_exported_id: r.get(4)?, export_seq: r.get(5)?, meta_hash: r.get(6)?, last_error: r.get(7)?,
            legacy_suffix: r.get(8)?,
        }),
    ).map_err(|e| format!("failed to read remote state: {e}"))
}

impl WireSession {
    fn merge(&self, store: &Store, id: &str, peer: &str) -> Result<(), String> {
        store.merge_remote_session(
            id, self.thread_id.as_deref(), &self.agent, self.branch.as_deref(), self.git_sha.as_deref(),
            self.started_at, self.updated_at, self.title.as_deref(), self.title_custom, Some(peer),
        )
    }
}

impl WireEvent {
    fn insert(&self, store: &Store, sid: &str) -> Result<Import, String> {
        store.append_imported_event(
            sid, self.seq, self.ts, &self.role, self.tool_name.as_deref(), &self.content, self.files_touched.as_deref(),
        )
    }

    fn import(
        &self,
        store: &Store,
        peer: &str,
        meta: Option<&WireMeta>,
        aliases: &mut HashMap<String, String>,
        known: &mut HashSet<String>,
    ) -> Result<usize, String> {
        let sid = &self.session_id;
        let id = aliases.get(sid).unwrap_or(sid);
        if !known.contains(sid) {
            // Some older replicas can publish a chunk before its metadata.
            store.merge_remote_session(id, None, "remote", None, None, self.ts, self.ts, None, false, Some(peer))?;
            known.insert(sid.clone());
        }
        match self.insert(store, id)? {
            Import::Inserted => return Ok(1),
            Import::Duplicate => return Ok(0),
            Import::Conflict => {}
        }

        // A distinct turn at the same sequence belongs to a different history.
        // Remember the route for later chunks and title changes.
        let fork = format!("{sid}:peer:{peer}");
        if *id == fork {
            return Err(format!("conflicting turn in {id} at {}", self.seq));
        }
        if let Some(s) = meta.and_then(|m| m.sessions.iter().find(|s| s.session_id == *sid)) {
            s.merge(store, &fork, peer)?;
        } else {
            store.conn().execute(
                "INSERT OR IGNORE INTO sessions (session_id, thread_id, agent, branch, git_sha, started_at,
                     updated_at, title, title_custom, machine_id)
                 SELECT ?2, thread_id, agent, branch, git_sha, started_at, updated_at, title,
                     title_custom, ?3 FROM sessions WHERE session_id = ?1",
                params![id, fork, peer],
            ).map_err(|e| format!("failed to fork remote session: {e}"))?;
        }
        store.conn().execute(
            "INSERT INTO remote_conflicts (machine_id, session_id, local_id) VALUES (?1, ?2, ?3)",
            params![peer, sid, fork],
        ).map_err(|e| format!("failed to record remote session fork: {e}"))?;
        let added = match self.insert(store, &fork)? {
            Import::Inserted => 1,
            Import::Duplicate => 0,
            Import::Conflict => return Err(format!("conflicting turn in {fork} at {}", self.seq)),
        };
        aliases.insert(sid.clone(), fork);
        Ok(added)
    }
}

fn pull_peer(store: &Store, sync_git: &Path, peer: &str, ref_oid: &str, legacy_suffix: &str) -> Result<usize, String> {
    let err = |e: rusqlite::Error| format!("import failed: {e}");
    let (mut high, seen_meta) = store.conn().query_row(
        "SELECT last_event_id, meta_hash FROM remote_peers WHERE machine_id = ?1",
        [peer], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
    ).optional().map_err(err)?.unwrap_or_default();
    // A restored DB may now see its own old publications as a peer. Map pre-sync
    // manual IDs back to their original local rows without changing those rows.
    let mut aliases: HashMap<String, String> = store.conn().prepare_cached(
        "SELECT session_id || '@' || ?2, session_id FROM sessions
         WHERE machine_id IS NULL AND session_id GLOB 'manual-*' AND instr(session_id, '@') = 0
         UNION ALL SELECT session_id, local_id FROM remote_conflicts WHERE machine_id = ?1",
    ).and_then(|mut s| s.query_map([peer, legacy_suffix], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()).map_err(err)?;
    let mut meta_oid = None;
    let mut chunks = Vec::new();
    for e in ls_tree(sync_git, ref_oid)? {
        if e.name == "meta.json" {
            meta_oid = (seen_meta.as_deref() != Some(e.oid.as_str())).then_some(e.oid);
        } else if let Some(c) = e.chunk().filter(|c| c.last > high) {
            chunks.push(c);
        }
    }
    chunks.sort_by_key(|c| c.first);
    let meta: Option<WireMeta> = if let Some(oid) = &meta_oid {
        let bytes = git(sync_git, &["cat-file", "blob", oid], None, LOCAL_TIMEOUT)?;
        Some(serde_json::from_slice(&bytes).map_err(|e| format!("invalid meta.json: {e}"))?)
    } else {
        None
    };

    let mut known = HashSet::new();
    let mut added = 0;
    let mut offset = 0;
    loop {
        // Read one bounded batch outside the write transaction. Commit the watermark
        // with the events, and acknowledge the ref only once its last batch is durable.
        let mut end = offset;
        let mut bytes = 0;
        while end < chunks.len() && (end == offset || bytes + chunks[end].size <= MAX_CHUNK_BYTES) {
            bytes += chunks[end].size;
            end += 1;
        }
        let oids: Vec<_> = chunks[offset..end].iter().map(|c| c.oid.as_str()).collect();
        let blobs = cat_blobs(sync_git, &oids)?;
        let tx = Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate).map_err(err)?;
        if let Some(m) = meta.as_ref().filter(|_| offset == 0) {
            for s in &m.sessions {
                let id = aliases.get(&s.session_id).unwrap_or(&s.session_id);
                s.merge(store, id, peer)?;
                known.insert(s.session_id.clone());
            }
            let mut stmt = tx.prepare_cached(
                "INSERT OR IGNORE INTO adopted_threads (thread_id, origin_root) VALUES (?1, ?2)",
            ).map_err(err)?;
            for (tid, root) in &m.adopted {
                stmt.execute([tid, root]).map_err(err)?;
            }
        }
        for (chunk, blob) in chunks[offset..end].iter().zip(blobs) {
            for line in blob.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
                let ev: WireEvent = serde_json::from_slice(line).map_err(|e| format!("invalid chunk line: {e}"))?;
                if ev.wire_seq <= high {
                    continue;
                }
                if high.checked_add(1) != Some(ev.wire_seq) || ev.wire_seq > chunk.last {
                    return Err(format!("unexpected wire sequence {} after {high}", ev.wire_seq));
                }
                high = ev.wire_seq;
                added += ev.import(store, peer, meta.as_ref(), &mut aliases, &mut known)?;
            }
            if high < chunk.last {
                return Err(format!("incomplete chunk ending at {}", chunk.last));
            }
        }
        let done = end == chunks.len();
        tx.execute(
            "INSERT INTO remote_peers (machine_id, label, last_event_id, meta_hash, ref_oid, synced_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(machine_id) DO UPDATE SET
                label = COALESCE(excluded.label, label),
                last_event_id = excluded.last_event_id,
                meta_hash = COALESCE(excluded.meta_hash, meta_hash),
                ref_oid = excluded.ref_oid,
                synced_at = excluded.synced_at",
            params![peer, meta.as_ref().and_then(|m| m.label.as_ref()), high, meta_oid,
                done.then_some(ref_oid), now_ms()],
        ).map_err(err)?;
        tx.commit().map_err(err)?;
        if done {
            return Ok(added);
        }
        offset = end;
    }
}

// ---------------------------------------------------------------------------
// Push
// ---------------------------------------------------------------------------

struct Export {
    meta: Vec<u8>,
    meta_hash: String,
    meta_changed: bool,
    chunks: Vec<Chunk>,
    events: usize,
    last_id: i64,
    export_seq: i64,
}

/// Pre-sync `memory_append` sessions (`manual-<branch>-<day>`) collide across machines, so they are
/// exported under the original replica's suffix even after a copy changes its publishing ID.
fn export_sid(sid: String, short: &str) -> String {
    if sid.starts_with("manual-") && !sid.contains('@') {
        format!("{sid}@{short}")
    } else {
        sid
    }
}

fn prepare_export(store: &Store, sync_git: &Path, st: &State) -> Result<Export, String> {
    // One read transaction, so meta.json and the chunks are a consistent snapshot.
    let _snapshot = store.conn().unchecked_transaction().map_err(|e| e.to_string())?;
    let short = &st.legacy_suffix;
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
             FROM events WHERE id > ?1 AND is_remote = 0
               AND NOT EXISTS (SELECT 1 FROM remote_duplicates WHERE event_id = events.id)
             ORDER BY id",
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
            tool_name: r.get::<_, Option<String>>(5).map_err(err)?.map(|s| redact_secrets_cow(&s).into_owned()),
            content: redact_secrets_cow(&r.get::<_, String>(6).map_err(err)?).into_owned(),
            files_touched: r.get::<_, Option<String>>(7).map_err(err)?.map(|s| redact_secrets_cow(&s).into_owned()),
        };
        serde_json::to_writer(&mut buf, &ev).map_err(|e| e.to_string())?;
        buf.push(b'\n');
        last_id = r.get(0).map_err(err)?;
        events += 1;
        // Cap chunks so the first export of a large DB never exceeds git host blob limits.
        if buf.len() >= MAX_CHUNK_BYTES {
            chunks.push(Chunk::write(sync_git, first, seq, &buf)?);
            buf.clear();
            first = seq + 1;
        }
    }
    if !buf.is_empty() {
        chunks.push(Chunk::write(sync_git, first, seq, &buf)?);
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

enum Publish {
    Unchanged,
    Pushed(usize),
    StaleCursor,
}

fn git_push(
    store: &Store,
    sync_git: &Path,
    url: &str,
    key: &str,
    st: &State,
    timeout: Duration,
) -> Result<Publish, String> {
    let ex = prepare_export(store, sync_git, st)?;
    if ex.events == 0 && !ex.meta_changed {
        return Ok(Publish::Unchanged);
    }
    let mut chunks = Vec::new();
    let mut meta_oid = None;
    if let Some(base) = &st.published_oid {
        for e in ls_tree(sync_git, base)? {
            if e.name == "meta.json" && !ex.meta_changed {
                meta_oid = Some(e.oid);
            } else if let Some(c) = e.chunk() {
                chunks.push(c);
            }
        }
        if chunks.iter().map(|c| c.last).max().unwrap_or(0) != st.export_seq {
            return Ok(Publish::StaleCursor);
        }
    }
    chunks.extend(ex.chunks);
    chunks.sort_by_key(|c| c.first);
    let mut last = 0;
    for c in &chunks {
        if c.first != last + 1 || c.last < c.first {
            return Err("inconsistent published chunk ranges".into());
        }
        last = c.last;
    }
    if last != ex.export_seq {
        return Err("published chunks do not match export cursor".into());
    }
    compact(sync_git, &mut chunks)?;
    let meta_oid = match meta_oid {
        Some(oid) => oid,
        None => hash_object(sync_git, &ex.meta)?,
    };
    let mut root = format!("100644 blob {meta_oid}\tmeta.json\n");
    if !chunks.is_empty() {
        let mut listing = String::new();
        for c in &chunks {
            listing.push_str(&format!("100644 blob {}\t{}\n", c.oid, c.name()));
        }
        let oid = git_line(sync_git, &["mktree"], Some(listing.as_bytes()))?;
        root.push_str(&format!("040000 tree {oid}\tchunks\n"));
    }
    let tree = git_line(sync_git, &["mktree"], Some(root.as_bytes()))?;
    let mut args = vec!["-c", "user.name=rem", "-c", "user.email=rem@localhost", "commit-tree", &tree, "-m", "rem sync"];
    if let Some(base) = &st.published_oid {
        args.extend(["-p", base]);
    }
    let commit = git_line(sync_git, &args, None)?;
    let name = format!("refs/rem/{key}/{}", st.replica);
    // Only extend our acknowledged parent. A concurrent writer or a copied DB must
    // never rewind the published ref, even if our local cache still has an older tip.
    let lease = format!("--force-with-lease={name}:{}", st.published_oid.as_deref().unwrap_or(""));
    git(sync_git, &["push", "--no-verify", "-q", &lease, "--", url, &format!("{commit}:{name}")], None, timeout)?;

    // Persist the tip and cursor together only after publication. Losing the cache
    // before or after this point cannot skip an unpublished turn.
    store.conn().execute(
        "UPDATE remote_state SET last_exported_id = ?1, export_seq = ?2, meta_hash = ?3,
             published_oid = ?4 WHERE id = 1",
        params![ex.last_id, ex.export_seq, ex.meta_hash, commit],
    ).map_err(|e| format!("failed to record published commit: {e}"))?;
    git(sync_git, &["update-ref", &name, &commit], None, LOCAL_TIMEOUT)?;
    Ok(Publish::Pushed(ex.events))
}

/// Merge the first run of >= 2 adjacent chunks that fits in MAX_CHUNK_BYTES, skipping chunks that
/// are already full, so the tree stays small however large the history grows.
fn compact(sync_git: &Path, chunks: &mut Vec<Chunk>) -> Result<(), String> {
    if chunks.len() <= COMPACT_THRESHOLD {
        return Ok(());
    }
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
    fn write(dir: &Path, first: i64, last: i64, bytes: &[u8]) -> Result<Self, String> {
        Ok(Self { first, last, oid: hash_object(dir, bytes)?, size: bytes.len() })
    }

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
fn batch_ssh(git_dir: &Path) -> Option<&'static str> {
    let configured = env::var_os("GIT_SSH_COMMAND").is_some()
        || env::var_os("GIT_SSH").is_some()
        || Command::new("git")
            .arg("--git-dir").arg(git_dir)
            .args(["config", "--get", "core.sshCommand"])
            .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null())
            .status().is_ok_and(|s| s.success());
    (!configured).then_some("ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2")
}

/// Run git against the bare sync repo with a hard timeout; returns stdout on success.
fn git(git_dir: &Path, args: &[&str], input: Option<&[u8]>, timeout: Duration) -> Result<Vec<u8>, String> {
    let action = args[0];
    if timeout.is_zero() || shutdown_due() {
        return Err(format!("git {action} timed out"));
    }
    let mut cmd = Command::new("git");
    cmd.arg("--git-dir")
        .arg(git_dir)
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let url = args.windows(2).find(|a| a[0] == "--").map(|a| a[1]);
    if url.is_some_and(|s| !s.starts_with("file://") && !Path::new(s).is_absolute()) {
        if let Some(ssh) = batch_ssh(git_dir) {
            cmd.env("GIT_SSH_COMMAND", ssh);
        }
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
                Ok(None) if Instant::now() < deadline && !shutdown_due() => {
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
            // Helpers may repeat a credential-bearing URL, or only part of it.
            Some(st) if err.is_empty() || url.is_some_and(|s| display_target(s) != s) => {
                Err(format!("git {action} failed ({st})"))
            }
            Some(_) => {
                let detail = String::from_utf8_lossy(&err);
                Err(format!("git {action} failed: {}", redact_secrets_cow(detail.trim())))
            }
            None => Err(format!("git {action} timed out")),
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
            let sync_git = cache_path(&base.join(cache), &ctx.db_path);
            Machine { ctx, store, sync_git }
        }

        fn try_sync(&self, url: &Path) -> Result<RemoteSyncStats, String> {
            let remotes = self.ctx.remotes().unwrap();
            let url = url.to_string_lossy();
            sync_with(&self.store, &self.ctx.db_path, &remotes, &url, &self.sync_git, true, LOCAL_TIMEOUT)
        }

        fn sync(&self, url: &Path) -> RemoteSyncStats {
            self.try_sync(url).unwrap()
        }

        fn add(&self, sid: &str, seq: i64, content: &str) {
            self.store.upsert_session(sid, None, "claude-code", Some("main"), None, 100 + seq, None, false).unwrap();
            self.store.append_event(sid, Some(seq), 100 + seq, "user", None, content, None).unwrap();
        }

        fn chunk_count(&self) -> usize {
            let key = self.ctx.remotes().unwrap().key;
            let tip = rev_parse(&self.sync_git, &format!("refs/rem/{key}/{}", replica_id(&self.store).unwrap())).unwrap();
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
        // Same project over SSH and HTTPS, including two clones sharing one data directory.
        let a = Machine::new(&base, "a/app", "git@github.com:Org/App.git", "cache-a");
        let a2 = Machine::new(&base, "a/app-copy", "git@github.com:Org/App.git", "cache-a");
        let b = Machine::new(&base, "b/app", "https://github.com/org/app.git", "cache-b");
        assert_ne!(replica_id(&a.store).unwrap(), replica_id(&a2.store).unwrap());
        assert_ne!(a.sync_git, a2.sync_git);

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
    fn lost_cache_and_interrupted_exports_keep_each_turn_once() {
        let base = mk_tmp("recovery");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache-a");
        let b = Machine::new(&base, "b", "git@github.com:org/app", "cache-b");
        a.add("s", 0, "first");
        a.sync(&url);
        let id = replica_id(&a.store).unwrap();
        fs::rename(&a.sync_git, base.join("old.git")).unwrap();
        a.add("s", 1, "second");
        assert!(a.sync(&url).pushed);
        assert_eq!(id, replica_id(&a.store).unwrap());
        assert_eq!(b.sync(&url).imported_events, 2);

        // A failed push can't be the only place the unacknowledged turn exists.
        git(&url, &["config", "receive.hideRefs", "refs/rem/"], None, LOCAL_TIMEOUT).unwrap();
        a.add("s", 2, "not pushed yet");
        assert!(a.try_sync(&url).is_err());
        git(&url, &["config", "--unset", "receive.hideRefs"], None, LOCAL_TIMEOUT).unwrap();
        fs::rename(&a.sync_git, base.join("interrupted.git")).unwrap();
        assert!(a.sync(&url).pushed);
        assert_eq!(b.sync(&url).imported_events, 1);
        assert_eq!(count(&b.store, "SELECT count(*) FROM events WHERE content = 'not pushed yet'"), 1);

        // Even a manually rolled-back cursor must not create overlapping chunk names.
        a.store.conn().execute("UPDATE remote_state SET export_seq = 0, last_exported_id = 0", []).unwrap();
        assert_eq!(a.sync(&url).exported_events, 0);
        assert_eq!(b.sync(&url).imported_events, 0);

        // Reusing an earlier namespace must not append a second 1..n chunk over the original.
        for remote in ["git@github.com:org/fork", "git@github.com:org/app"] {
            assert!(Command::new("git").args(["remote", "set-url", "origin", remote])
                .current_dir(&a.ctx.canonical_root).status().unwrap().success());
            a.sync(&url);
        }
        git(&url, &["fsck", "--no-reflogs"], None, LOCAL_TIMEOUT).unwrap();
        let c = Machine::new(&base, "c", "git@github.com:org/app", "cache-c");
        assert_eq!(c.sync(&url).imported_events, 3);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn switch_sync_repositories_after_several_shallow_fetches() {
        let base = mk_tmp("migrate");
        let first = bare(&base);
        let second = bare(&base.join("second"));
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache-a");
        let sync_uri = |m: &Machine, path: &Path| {
            let remotes = m.ctx.remotes().unwrap();
            let url = format!("file://{}", path.display());
            sync_with(&m.store, &m.ctx.db_path, &remotes, &url, &m.sync_git, true, LOCAL_TIMEOUT).unwrap()
        };
        for i in 0..3 {
            a.add("s", i, &format!("turn {i}"));
            sync_uri(&a, &first);
        }
        assert!(sync_uri(&a, &second).pushed);
        let b = Machine::new(&base, "b", "git@github.com:org/app", "cache-b");
        assert_eq!(sync_uri(&b, &second).imported_events, 3);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn offline_writers_keep_distinct_turns_and_skip_exact_duplicates_without_edits() {
        let base = mk_tmp("offline");
        let url = bare(&base);
        let new = |dir| Machine::new(&base, dir, "git@github.com:org/app", "cache");
        let (a, b, c) = (new("a"), new("b"), new("c"));
        for (m, turn) in [(&a, "from a"), (&b, "from b")] {
            m.store.conn().execute_batch(
                "CREATE TRIGGER no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'updated an event'); END;"
            ).unwrap();
            m.add("identical", 0, "same");
            m.add("named", 0, "shared opening");
            m.add("named", 1, turn);
            m.add("named", 2, &format!("{turn} again"));
        }
        a.sync(&url);
        assert_eq!(b.sync(&url).exported_events, 2);
        a.sync(&url);
        c.sync(&url);
        a.add("named", 3, "later update");
        a.sync(&url);
        assert_eq!(b.sync(&url).imported_events, 1);
        assert_eq!(c.sync(&url).imported_events, 1);
        // A fresh replay must deduplicate the opening before routing the split.
        b.sync(&bare(&base.join("other")));
        b.sync(&url);
        for m in [&a, &b, &c] {
            assert_eq!(m.sync(&url).imported_events, 0);
            assert_eq!(count(&m.store, "SELECT count(DISTINCT content) FROM events"), 7);
            assert_eq!(count(&m.store, "SELECT count(*) FROM events"), 7);
        }
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn side_chat_correction_and_capped_turn_reach_peer() {
        let base = mk_tmp("correction");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache-a");
        let b = Machine::new(&base, "b", "git@github.com:org/app", "cache-b");
        a.add("sid", 0, &"💡".repeat(12_000));
        let update = |tid| a.store.conn().execute("UPDATE sessions SET thread_id=?1 WHERE session_id='sid'", [tid]).unwrap();
        update("parent");
        a.sync(&url);
        b.sync(&url);
        assert_eq!(b.store.read_thread("parent", 0, None, 0, &[]).unwrap().events.len(), 1);
        update("side");
        assert_eq!(a.sync(&url).exported_events, 0);
        assert_eq!(b.sync(&url).imported_events, 0);
        let events = |m: &Machine| m.store.read_thread("side", 0, None, 0, &[]).unwrap().events;
        let remote = events(&b);
        assert_eq!(remote.len(), 1);
        assert_eq!(events(&a)[0].content, remote[0].content);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn bad_peer_reports_error_but_does_not_stop_other_writers() {
        let base = mk_tmp("malformed");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache-a");
        let b = Machine::new(&base, "b", "git@github.com:org/app", "cache-b");
        a.add("healthy", 0, "healthy");
        a.sync(&url);
        let key = a.ctx.remotes().unwrap().key;
        let bad = format!("refs/rem/{key}/0000000000000001");
        let oid = hash_object(&url, b"{").unwrap();
        let listing = format!("100644 blob {oid}\tmeta.json\n");
        let tree = git_line(&url, &["mktree"], Some(listing.as_bytes())).unwrap();
        git(&url, &["update-ref", &bad, &tree], None, LOCAL_TIMEOUT).unwrap();
        b.add("writer", 0, "pending");
        let err = b.try_sync(&url).unwrap_err();
        assert!(err.contains("invalid meta.json"), "{err}");
        assert_eq!(count(&b.store, "SELECT count(*) FROM events"), 2);
        let written = format!("refs/rem/{key}/{}", replica_id(&b.store).unwrap());
        assert!(rev_parse(&url, &written).is_some());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn divergent_copies_and_a_failed_cursor_write_never_replace_published_turns() {
        let base = mk_tmp("copies");
        let url = bare(&base);
        git(&url, &["config", "receive.fsckObjects", "true"], None, LOCAL_TIMEOUT).unwrap();
        let new = |dir| Machine::new(&base, dir, "git@github.com:org/app", "shared");
        let (a, b, observer) = (new("a"), new("b"), new("observer"));
        a.add("manual-main-1", 0, "before copy");
        a.sync(&url);
        let Machine { ctx, store, sync_git } = b;
        drop(store);
        fs::remove_file(&ctx.db_path).unwrap();
        a.store.conn().execute("VACUUM INTO ?1", [ctx.db_path.to_str().unwrap()]).unwrap();
        let b = Machine { store: Store::open(&ctx.db_path).unwrap(), ctx, sync_git };

        a.add("a", 0, "original");
        b.add("b", 0, "copy");
        a.sync(&url);
        assert_eq!(observer.sync(&url).imported_events, 2);
        assert_eq!(b.sync(&url).exported_events, 1);
        assert_ne!(replica_id(&a.store).unwrap(), replica_id(&b.store).unwrap());
        assert_eq!(observer.sync(&url).imported_events, 1);

        a.add("a", 1, "accepted before failure");
        a.store.conn().execute_batch(
            "CREATE TRIGGER fail_cursor BEFORE UPDATE OF published_oid ON remote_state
             WHEN NEW.published_oid IS NOT NULL BEGIN SELECT RAISE(ABORT, 'fail cursor'); END;"
        ).unwrap();
        assert!(a.try_sync(&url).unwrap_err().contains("fail cursor"));
        assert_eq!(observer.sync(&url).imported_events, 1);
        a.store.conn().execute_batch("DROP TRIGGER fail_cursor").unwrap();
        a.add("a", 2, "after failure");
        assert_eq!(a.sync(&url).exported_events, 1);
        assert_eq!(observer.sync(&url).imported_events, 1);
        for m in [&a, &b, &observer] {
            m.sync(&url);
            assert_eq!(count(&m.store, "SELECT count(*) FROM events"), 5);
            assert_eq!(count(&m.store, "SELECT count(DISTINCT content) FROM events"), 5);
        }
        git(&url, &["fsck", "--no-reflogs"], None, LOCAL_TIMEOUT).unwrap();
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn idle_sync_preserves_reader_cache_and_reports_a_busy_lock() {
        let base = mk_tmp("idle");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache");
        assert!(a.sync(&url).pushed);
        let reader = Store::open(&a.ctx.db_path).unwrap();
        let version = count(&reader, "PRAGMA data_version");
        assert!(!a.sync(&url).pushed);
        assert_eq!(count(&reader, "PRAGMA data_version"), version);

        let lock = fs::File::open(a.ctx.db_path.with_extension("sync.lock")).unwrap();
        lock.try_lock().unwrap();
        assert!(a.sync(&url).busy);
        drop(lock);
        assert!(!a.sync(&url).busy);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn protected_urls_stay_out_of_diagnostics_and_the_project_is_never_the_target() {
        let base = mk_tmp("origin");
        let url = bare(&base);
        let origin = format!("file://{}", url.display());
        let a = Machine::new(&base, "a", &origin, "cache");
        a.add("s", 0, "private");
        assert!(a.try_sync(&url).unwrap_err().contains("own remote"));
        assert!(git_line(&url, &["for-each-ref", "refs/rem"], None).unwrap().is_empty());
        let sensitive = "https://user:secret@host.invalid/org/repo?token=secret";
        assert_eq!(display_target(sensitive), "https://host.invalid/org/repo");
        let err = git(&url, &["ls-remote", "--", sensitive], None, Duration::ZERO).unwrap_err();
        assert!(!err.contains("secret"));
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
        let old_replica = replica_id(&a.store).unwrap();
        let Machine { ctx, store, sync_git } = a;
        drop(store);
        for ext in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(format!("{}{ext}", ctx.db_path.display()));
        }
        let a = Machine { store: Store::open(&ctx.db_path).unwrap(), ctx, sync_git };
        for i in 0..5 {
            a.add("sa", i, &format!("{i} {big}"));
        }
        assert_ne!(replica_id(&a.store).unwrap(), old_replica);
        let s = a.sync(&url);
        assert_eq!((s.imported_events as i64, s.exported_events), (total - 5, 0));
        a.add("sa", 9_999, "after wipe");
        assert_eq!(a.sync(&url).exported_events, 1);
        assert_eq!(c.sync(&url).imported_events, 1);
        let _ = fs::remove_dir_all(&base);
    }
}
