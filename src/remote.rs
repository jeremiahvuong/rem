//! Cross-machine memory sync through one private Git repo (`rem remote <url>`).
//! Each rem.db has its own bare cache and owns `refs/rem/<project_key>/<replica_id>`:
//!   meta.json                            local session metadata + adopted_threads
//!   chunks/<first:012>-<last:012>.jsonl  redacted events, numbered by a per-replica wire_seq
//! A cursor describes a published commit. The bare cache can be discarded at any time.
//! Commits chain to their parent so pushes send only new objects; peers fetch `--depth=1`, so chunks
//! merged away by compaction are never downloaded.

use crate::db::{now_ms, redact_secrets_cow, EventText, Store};
use crate::project::{fnv1a_64, git_for_dir, ProjectContext, ProjectRemotes};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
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
    SHUTDOWN_DEADLINE
        .get()
        .is_some_and(|d| *d <= Instant::now() + Duration::from_millis(100))
}

#[derive(Debug, Default, Serialize)]
pub struct RemoteSyncStats {
    pub exported_events: usize,
    pub imported_events: usize,
    pub peers_synced: usize,
    pub pushed: bool,
    pub busy: bool,
}

#[derive(Serialize, Deserialize)]
struct WireMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    label: Option<String>,
    sessions: Vec<WireSession>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    adopted: Vec<(String, String)>,
}

#[derive(Default, Serialize, Deserialize)]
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
    meta_gen: i64,
    exported_meta_gen: i64,
    exported_label: Option<String>,
}

pub fn data_dir() -> PathBuf {
    match env::var("REM_DATA_DIR") {
        Ok(d) if !d.trim().is_empty() => PathBuf::from(d.trim()),
        _ => {
            PathBuf::from(env::var("HOME").unwrap_or_else(|_| ".".into())).join(".local/share/rem")
        }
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
            return redacted(format!("{scheme}://{host}{}", &rest[authority.len()..]));
        }
    }
    redact_secrets_cow(url).into_owned()
}

pub fn set_target(url: Option<&str>) -> Result<(), String> {
    let cfg = data_dir().join("remote");
    match url.map(str::trim).filter(|u| !u.is_empty()) {
        None => match fs::remove_file(&cfg) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                Err(format!("failed to clear {}: {e}", cfg.display()))
            }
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
            let raw = env::var("HOSTNAME")
                .ok()
                .filter(|h| !h.trim().is_empty())
                .or_else(|| {
                    let out = Command::new("hostname")
                        .stdin(Stdio::null())
                        .output()
                        .ok()?;
                    Some(String::from_utf8_lossy(&out.stdout).into_owned())
                })?;
            let host = raw.trim();
            let host = host.strip_suffix(".local").unwrap_or(host);
            (!host.is_empty()).then(|| host.chars().take(48).collect())
        })
        .clone()
}

#[cfg(test)]
pub fn replica_id(store: &Store) -> Result<String, String> {
    Ok(load_state(store)?.replica)
}

pub fn print_status(store: &Store, ctx: &ProjectContext) -> Result<(), String> {
    let Some(url) = target() else { return Ok(()) };
    let st = load_state(store)?;
    let project = ctx.remotes();
    println!("remote       : {}", display_target(&url));
    println!(
        "project_key  : {}",
        project
            .as_ref()
            .map(ProjectRemotes::key)
            .transpose()?
            .unwrap_or("- (no git remote; not synced)")
    );
    println!(
        "replica_id   : {} (exported {} events)",
        st.replica, st.export_seq
    );
    let err = |e: rusqlite::Error| format!("failed to read remote peers: {e}");
    let mut stmt = store
        .conn()
        .prepare(
            "SELECT machine_id, label, last_event_id FROM remote_peers ORDER BY synced_at DESC",
        )
        .map_err(err)?;
    let mut rows = stmt.query([]).map_err(err)?;
    while let Some(row) = rows.next().map_err(err)? {
        let id: String = row.get(0).map_err(err)?;
        let label: Option<String> = row.get(1).map_err(err)?;
        let count: i64 = row.get(2).map_err(err)?;
        let label = label.map(|l| format!(" ({l})")).unwrap_or_default();
        println!("  peer       : {id}{label}, {count} events");
    }
    if let Some(err) = st.last_error {
        println!("last_error   : {err}");
    }
    Ok(())
}

// The cache is disposable. Keying it by path gives copied DBs independent Git locks
// even before they discover that their shared replica has diverged.
fn cache_path(root: &Path, db: &Path) -> PathBuf {
    let hash = fnv1a_64(db.as_os_str().as_encoded_bytes());
    root.join("sync").join(format!("{hash:016x}.git"))
}

/// A destination and its disposable Git cache. Both foreground and background
/// sync use the same project identity, lock and publication rules.
pub(crate) struct Remote {
    project: ProjectRemotes,
    url: String,
    git: PathBuf,
    timeout: Duration,
}

pub fn sync_remote(
    store: &Store,
    ctx: &ProjectContext,
    timeout: Duration,
) -> Result<Option<RemoteSyncStats>, String> {
    Remote::configured(ctx, timeout)
        .map(|remote| remote.sync(store, true))
        .transpose()
}

impl Remote {
    pub fn configured(ctx: &ProjectContext, timeout: Duration) -> Option<Self> {
        let url = target()?;
        let project = ctx.remotes()?;
        Some(Self {
            project,
            url,
            git: cache_path(&data_dir(), &ctx.db_path),
            timeout,
        })
    }

    pub fn sync(&self, store: &Store, pull: bool) -> Result<RemoteSyncStats, String> {
        // The OS releases this lock even if the process dies.
        let path = store.path().with_extension("sync.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|e| format!("failed to open {}: {e}", path.display()))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Ok(RemoteSyncStats {
                    busy: true,
                    ..Default::default()
                })
            }
            Err(TryLockError::Error(e)) => {
                return Err(format!("failed to lock {}: {e}", path.display()))
            }
        }
        let result = self.sync_locked(store, pull);
        // An idle sync must not invalidate the T3 cache in other readers.
        let recorded = store.conn().execute(
            "UPDATE remote_state SET last_error = ?1 WHERE id = 1 AND last_error IS NOT ?1",
            [result.as_ref().err()],
        );
        // A concurrent fork may briefly hold a copy of this descriptor until exec.
        lock.unlock()
            .map_err(|e| format!("failed to unlock {}: {e}", path.display()))?;
        recorded.map_err(|e| format!("failed to record remote status: {e}"))?;
        result
    }

    fn sync_locked(&self, store: &Store, pull: bool) -> Result<RemoteSyncStats, String> {
        if !self.git.join("HEAD").is_file() {
            fs::create_dir_all(&self.git)
                .map_err(|e| format!("failed to create {}: {e}", self.git.display()))?;
            local_git(&self.git, &["init", "--bare", "-q"], None)?;
        }
        self.project.check_destination(&self.git, &self.url)?;
        let mut stats = RemoteSyncStats::default();
        let mut state = load_state(store)?;
        let target = target_hash(&self.url);
        let ssh = if self.url.starts_with("file://") || Path::new(&self.url).is_absolute() {
            None
        } else {
            self.project.batch_ssh(&self.git)
        };
        loop {
            let changed = self.fetch(store, &mut state, &target, pull, ssh)?;
            let mut peer_error = None;
            for (peer, oid) in changed {
                match pull_peer(store, &self.git, &peer, &oid, &state.legacy_suffix) {
                    Ok(n) => {
                        stats.imported_events += n;
                        stats.peers_synced += 1;
                    }
                    Err(e) => {
                        peer_error.get_or_insert_with(|| format!("peer {peer}: {e}"));
                    }
                }
            }
            // A bad peer must not block publication of our own changes.
            match self.push(store, &state, ssh)? {
                Publish::Unchanged => {}
                Publish::Pushed(n) => {
                    stats.pushed = true;
                    stats.exported_events = n;
                }
                Publish::StaleCursor => {
                    // A new identity has no parent, so this can happen only once.
                    state = reset_namespace(store, self.project.key()?, &target, true)?;
                    stats.peers_synced = 0;
                    continue;
                }
            }
            return peer_error.map_or(Ok(stats), Err);
        }
    }

    /// Confirm ownership before publishing and fetch only changed tips. Listing
    /// refs distinguishes an empty project from a transport failure.
    fn fetch(
        &self,
        store: &Store,
        state: &mut State,
        target: &str,
        pull: bool,
        ssh: Option<&str>,
    ) -> Result<Vec<(String, String)>, String> {
        let key = self.project.key()?;
        let prefix = format!("refs/rem/{key}/");
        let same = state.target_hash.as_deref() == Some(target)
            && state.project_key.as_deref() == Some(key);
        let cached = state
            .published_oid
            .as_ref()
            .and_then(|_| rev_parse(&self.git, &format!("{prefix}{}", state.replica)));
        if !pull
            && same
            && state.last_error.is_none()
            && cached.is_some()
            && cached == state.published_oid
        {
            return Ok(Vec::new());
        }

        let raw = git(
            &self.git,
            &[
                "ls-remote",
                "--refs",
                "--",
                &self.url,
                &format!("{prefix}*"),
            ],
            None,
            self.timeout,
            ssh,
        )?;
        let listing = String::from_utf8_lossy(&raw);
        let refs = listing.lines().filter_map(|line| {
            let (oid, name) = line.split_once('\t')?;
            Some((name.strip_prefix(&prefix)?, oid))
        });
        let own = refs
            .clone()
            .find(|(id, _)| *id == state.replica)
            .map(|(_, oid)| oid);
        if !same || own != state.published_oid.as_deref() {
            // A divergent copy imports the previous writer as a peer. An empty
            // destination starts fresh, without shallow ancestry from another repo.
            *state = reset_namespace(store, key, target, own.is_some())?;
        }

        let err = |e: rusqlite::Error| format!("failed to check peer revision: {e}");
        let mut seen = store
            .conn()
            .prepare_cached("SELECT 1 FROM remote_peers WHERE machine_id = ?1 AND ref_oid = ?2")
            .map_err(err)?;
        let mut changed = Vec::new();
        for (id, oid) in refs {
            let current = if id == state.replica {
                cached.as_deref() == Some(oid)
            } else {
                seen.exists([id, oid]).map_err(err)?
            };
            if !current {
                changed.push(id);
            }
        }
        if changed.is_empty() {
            return Ok(Vec::new());
        }
        let specs: Vec<_> = changed
            .iter()
            .map(|id| format!("+{prefix}{id}:{prefix}{id}"))
            .collect();
        let mut args = vec![
            "fetch",
            "--depth=1",
            "--no-tags",
            "--no-write-fetch-head",
            "-q",
            "--",
            &self.url,
        ];
        args.extend(specs.iter().map(String::as_str));
        git(&self.git, &args, None, self.timeout, ssh)?;
        let mut peers = Vec::new();
        for id in changed {
            let oid = rev_parse(&self.git, &format!("{prefix}{id}"))
                .ok_or_else(|| format!("missing fetched ref for {id}"))?;
            if id != state.replica {
                peers.push((id.to_owned(), oid));
            } else if Some(&oid) != state.published_oid.as_ref() {
                return Err("replica advanced during fetch, retry sync".into());
            }
        }
        Ok(peers)
    }
}

fn target_hash(url: &str) -> String {
    format!("{:016x}", fnv1a_64(display_target(url).as_bytes()))
}

const UNEXPORTED: &str = "SELECT 1 FROM events WHERE id > ?1 AND is_remote = 0
    AND NOT EXISTS (SELECT 1 FROM remote_duplicates WHERE event_id = events.id) LIMIT 1";

fn has_unexported_events(store: &Store, last_exported_id: i64) -> Result<bool, String> {
    store
        .conn()
        .prepare_cached(UNEXPORTED)
        .and_then(|mut stmt| stmt.exists([last_exported_id]))
        .map_err(|e| format!("checking export cursor failed: {e}"))
}

impl State {
    fn exported(&self, store: &Store) -> Result<bool, String> {
        Ok(self.published_oid.is_some()
            && self.meta_hash.is_some()
            && self.meta_gen == self.exported_meta_gen
            && self.exported_label == machine_label()
            && !has_unexported_events(store, self.last_exported_id)?)
    }
}

pub(crate) fn has_pending_push(store: &Store, db_path: &Path, url: &str) -> Result<bool, String> {
    let state = load_state(store)?;
    let Some(key) = &state.project_key else {
        return Ok(true);
    };
    if state.last_error.is_some()
        || state.target_hash.as_deref() != Some(&target_hash(url))
        || !state.exported(store)?
    {
        return Ok(true);
    }
    let path = cache_path(&data_dir(), db_path).join(format!("refs/rem/{key}/{}", state.replica));
    Ok(!fs::read_to_string(path)
        .is_ok_and(|oid| Some(oid.trim()) == state.published_oid.as_deref()))
}

fn reset_namespace(store: &Store, key: &str, target: &str, fork: bool) -> Result<State, String> {
    let err = |e: rusqlite::Error| format!("failed to reset sync state: {e}");
    let tx =
        Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate).map_err(err)?;
    tx.execute(
        "UPDATE remote_state SET project_key = ?1, target_hash = ?2,
           replica_id = CASE WHEN ?3 THEN lower(hex(randomblob(8))) ELSE replica_id END,
           published_oid = NULL, last_exported_id = 0, export_seq = 0, meta_hash = NULL,
           exported_meta_gen = 0, exported_label = NULL, meta_gen = MAX(meta_gen, 1) WHERE id = 1",
        params![key, target, fork],
    )
    .map_err(err)?;
    // Rebuild routes in wire order so turns before a fork stay in the common history.
    // Only databases that actually sync need the export index.
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_events_local ON events(id) WHERE is_remote = 0;
         DELETE FROM remote_peers;
         DELETE FROM remote_duplicates;
         DELETE FROM remote_conflicts;",
    )
    .map_err(err)?;
    tx.commit().map_err(err)?;
    load_state(store)
}

fn load_state(store: &Store) -> Result<State, String> {
    store
        .conn()
        .query_row(
            "SELECT replica_id, project_key, target_hash, published_oid, last_exported_id,
                export_seq, meta_hash, last_error, legacy_suffix, meta_gen, exported_meta_gen, exported_label FROM remote_state WHERE id = 1",
            [],
            |r| {
                Ok(State {
                    replica: r.get(0)?,
                    project_key: r.get(1)?,
                    target_hash: r.get(2)?,
                    published_oid: r.get(3)?,
                    last_exported_id: r.get(4)?,
                    export_seq: r.get(5)?,
                    meta_hash: r.get(6)?,
                    last_error: r.get(7)?,
                    legacy_suffix: r.get(8)?,
                    meta_gen: r.get(9)?,
                    exported_meta_gen: r.get(10)?,
                    exported_label: r.get(11)?,
                })
            },
        )
        .map_err(|e| format!("failed to read remote state: {e}"))
}

impl WireSession {
    /// Only the owning replica can correct a handoff ID after T3 resolves a fork.
    fn merge(&self, store: &Store, id: &str, peer: &str) -> rusqlite::Result<()> {
        let title = self.title.as_deref().map(redact_secrets_cow);
        store.conn().prepare_cached(
            "INSERT INTO sessions (session_id, thread_id, agent, branch, git_sha, started_at,
                                   updated_at, title, machine_id, title_custom)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(session_id) DO UPDATE SET
                agent = CASE WHEN sessions.agent = 'remote' THEN excluded.agent ELSE sessions.agent END,
                thread_id = COALESCE(excluded.thread_id, sessions.thread_id),
                branch = CASE WHEN excluded.updated_at >= sessions.updated_at
                              THEN COALESCE(excluded.branch, sessions.branch)
                              ELSE COALESCE(sessions.branch, excluded.branch) END,
                git_sha = CASE WHEN excluded.updated_at >= sessions.updated_at
                               THEN COALESCE(excluded.git_sha, sessions.git_sha)
                               ELSE COALESCE(sessions.git_sha, excluded.git_sha) END,
                started_at = MIN(sessions.started_at, excluded.started_at),
                updated_at = MAX(sessions.updated_at, excluded.updated_at),
                title = CASE WHEN (excluded.title_custom, excluded.updated_at) >=
                                  (sessions.title_custom, sessions.updated_at)
                             THEN COALESCE(excluded.title, sessions.title)
                             ELSE COALESCE(sessions.title, excluded.title) END,
                title_custom = MAX(sessions.title_custom, excluded.title_custom)
             WHERE sessions.machine_id = excluded.machine_id",
        )?.execute(params![id, self.thread_id, self.agent, self.branch, self.git_sha, self.started_at,
            self.updated_at, title.as_deref(), peer, self.title_custom && title.is_some()])?;
        Ok(())
    }
}

enum Import {
    Inserted,
    Duplicate,
    Conflict,
}

impl WireEvent {
    fn insert(&self, store: &Store, sid: &str, peer: &str) -> rusqlite::Result<Import> {
        let db = store.conn();
        let text = EventText::new(
            self.tool_name.as_deref(),
            &self.content,
            self.files_touched.as_deref(),
        );
        // An empty slot in another writer's session is reserved for its next turn.
        let inserted = db.prepare_cached(
            "INSERT OR IGNORE INTO events (session_id, seq, ts, role, tool_name, content, files_touched, is_remote)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, 1 FROM sessions WHERE session_id = ?1 AND machine_id = ?8",
        )?.execute(params![sid, self.seq, self.ts, self.role, text.tool, text.content, text.files, peer])?;
        if inserted > 0 {
            return Ok(Import::Inserted);
        }
        let same = text.matching_row(db, sid, self.seq, self.ts, &self.role)?;
        let Some((id, remote)) = same else {
            return Ok(Import::Conflict);
        };
        if !remote {
            db.prepare_cached("INSERT OR IGNORE INTO remote_duplicates(event_id) VALUES (?1)")?
                .execute([id])?;
        }
        Ok(Import::Duplicate)
    }

    fn import(
        &self,
        store: &Store,
        peer: &str,
        sessions: &mut HashMap<String, Option<&WireSession>>,
        aliases: &mut HashMap<String, String>,
    ) -> Result<usize, String> {
        let err = |e: rusqlite::Error| format!("import failed: {e}");
        let sid = &self.session_id;
        let id = aliases.get(sid).unwrap_or(sid);
        let meta = match sessions.get(sid) {
            Some(meta) => *meta,
            None => {
                // Older replicas can publish a chunk before its metadata.
                WireSession {
                    agent: "remote".into(),
                    started_at: self.ts,
                    updated_at: self.ts,
                    ..Default::default()
                }
                .merge(store, id, peer)
                .map_err(err)?;
                sessions.insert(sid.clone(), None);
                None
            }
        };
        match self.insert(store, id, peer).map_err(err)? {
            Import::Inserted => return Ok(1),
            Import::Duplicate => return Ok(0),
            Import::Conflict => {}
        }

        // Route this and all subsequent turns from the divergent history together.
        let fork = format!("{sid}:peer:{peer}");
        if *id == fork {
            return Err(format!("conflicting turn in {id} at {}", self.seq));
        }
        meta.unwrap_or(&WireSession {
            agent: "remote".into(),
            started_at: self.ts,
            updated_at: self.ts,
            ..Default::default()
        })
        .merge(store, &fork, peer)
        .map_err(err)?;
        store.conn().execute(
            "INSERT INTO remote_conflicts (machine_id, session_id, local_id) VALUES (?1, ?2, ?3)",
            params![peer, sid, fork],
        ).map_err(err)?;
        let result = self.insert(store, &fork, peer).map_err(err)?;
        aliases.insert(sid.clone(), fork);
        match result {
            Import::Inserted => Ok(1),
            Import::Duplicate => Ok(0),
            Import::Conflict => Err(format!(
                "conflicting turn from {peer} in {sid} at {}",
                self.seq
            )),
        }
    }
}

// Bound memory during sequential scans and restore the reader even on error.
struct MmapGuard<'a>(&'a rusqlite::Connection, i64);

impl<'a> MmapGuard<'a> {
    fn new(store: &'a Store) -> Option<Self> {
        let conn = store.conn();
        let size = conn
            .pragma_query_value(None, "mmap_size", |r| r.get(0))
            .ok()?;
        if size == 0 {
            return None;
        }
        conn.pragma_update(None, "mmap_size", 0).ok()?;
        Some(Self(conn, size))
    }
}

impl Drop for MmapGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.pragma_update(None, "mmap_size", self.1);
    }
}

fn pull_peer(
    store: &Store,
    sync_git: &Path,
    peer: &str,
    ref_oid: &str,
    legacy_suffix: &str,
) -> Result<usize, String> {
    let _guard = MmapGuard::new(store);
    let err = |e: rusqlite::Error| format!("import failed: {e}");
    let (mut high, seen_meta) = store
        .conn()
        .query_row(
            "SELECT last_event_id, meta_hash FROM remote_peers WHERE machine_id = ?1",
            [peer],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?)),
        )
        .optional()
        .map_err(err)?
        .unwrap_or_default();
    // A restored DB may now see its own old publications as a peer. Map pre-sync
    // manual IDs back to their original local rows without changing those rows.
    let mut aliases: HashMap<String, String> = store
        .conn()
        .prepare_cached(
            "SELECT session_id || '@' || ?2, session_id FROM sessions s
         WHERE machine_id IS NULL AND session_id GLOB 'manual-*' AND instr(session_id, '@') = 0
           AND NOT EXISTS (SELECT 1 FROM remote_conflicts c
                           WHERE c.machine_id = ?1 AND c.session_id = s.session_id || '@' || ?2)
         UNION ALL SELECT session_id, local_id FROM remote_conflicts WHERE machine_id = ?1",
        )
        .and_then(|mut s| {
            s.query_map([peer, legacy_suffix], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        })
        .map_err(err)?;
    let Tree {
        meta: meta_oid,
        mut chunks,
    } = read_tree(sync_git, ref_oid)?;
    let changed = meta_oid != seen_meta;
    chunks.retain(|c| c.last > high);
    // A new fork needs the sender's metadata even when the snapshot's hash
    // hasn't changed. Read outside the write transaction and merge only changes.
    let meta: Option<WireMeta> =
        if let Some(oid) = meta_oid.as_ref().filter(|_| changed || !chunks.is_empty()) {
            let bytes = local_git(sync_git, &["cat-file", "blob", oid], None)?;
            Some(serde_json::from_slice(&bytes).map_err(|e| format!("invalid meta.json: {e}"))?)
        } else {
            None
        };

    let mut sessions = HashMap::new();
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
        let blobs = read_chunks(sync_git, &chunks[offset..end])?;
        let tx = Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate)
            .map_err(err)?;
        if let Some(m) = meta.as_ref().filter(|_| offset == 0) {
            for s in &m.sessions {
                if changed {
                    let id = aliases.get(&s.session_id).unwrap_or(&s.session_id);
                    s.merge(store, id, peer).map_err(err)?;
                }
                sessions.insert(s.session_id.clone(), Some(s));
            }
        }
        if let Some(m) = meta.as_ref().filter(|_| changed && offset == 0) {
            let mut stmt = tx.prepare_cached(
                "INSERT OR IGNORE INTO adopted_threads (thread_id, origin_root, is_remote) VALUES (?1, ?2, 1)",
            ).map_err(err)?;
            for (tid, root) in &m.adopted {
                stmt.execute([tid, root]).map_err(err)?;
            }
        }
        for (chunk, blob) in chunks[offset..end].iter().zip(blobs) {
            for line in blob.split(|&b| b == b'\n').filter(|l| !l.is_empty()) {
                let ev: WireEvent =
                    serde_json::from_slice(line).map_err(|e| format!("invalid chunk line: {e}"))?;
                if ev.wire_seq <= high {
                    continue;
                }
                if high.checked_add(1) != Some(ev.wire_seq) || ev.wire_seq > chunk.last {
                    return Err(format!(
                        "unexpected wire sequence {} after {high}",
                        ev.wire_seq
                    ));
                }
                high = ev.wire_seq;
                added += ev.import(store, peer, &mut sessions, &mut aliases)?;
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
            params![peer, meta.as_ref().and_then(|m| m.label.as_ref()), high, meta_oid.as_ref().filter(|_| done),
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
    meta_gen: i64,
    label: Option<String>,
    meta: Vec<u8>,
    meta_hash: String,
    chunks: Vec<Chunk>,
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

fn redacted(s: String) -> String {
    match redact_secrets_cow(&s) {
        std::borrow::Cow::Borrowed(_) => s,
        std::borrow::Cow::Owned(clean) => clean,
    }
}

fn metadata(store: &Store, short: &str) -> rusqlite::Result<WireMeta> {
    let sessions = store.conn().prepare_cached(
        "SELECT session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title, title_custom
         FROM sessions WHERE machine_id IS NULL AND (session_id NOT GLOB '*:local:????????'
             OR EXISTS (SELECT 1 FROM events WHERE events.session_id = sessions.session_id))
         ORDER BY session_id",
    )?.query_map([], |r| Ok(WireSession {
        session_id: export_sid(r.get(0)?, short),
        thread_id: r.get(1)?,
        agent: r.get(2)?,
        branch: r.get(3)?,
        git_sha: r.get(4)?,
        started_at: r.get(5)?,
        updated_at: r.get(6)?,
        title: r.get::<_, Option<String>>(7)?.map(redacted),
        title_custom: r.get(8)?,
    }))?.collect::<rusqlite::Result<_>>()?;
    let adopted = store.conn().prepare_cached(
        "SELECT thread_id, origin_root FROM adopted_threads WHERE is_remote = 0 ORDER BY thread_id",
    )?.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
    Ok(WireMeta {
        label: machine_label(),
        sessions,
        adopted,
    })
}

fn prepare_export(store: &Store, dir: &Path, st: &State) -> Result<Export, String> {
    // A single read transaction keeps the metadata and chunks consistent.
    let err = |e: rusqlite::Error| format!("export query failed: {e}");
    let _guard = MmapGuard::new(store);
    let tx = store.conn().unchecked_transaction().map_err(err)?;
    let meta_gen = tx
        .query_row("SELECT meta_gen FROM remote_state WHERE id = 1", [], |r| {
            r.get(0)
        })
        .map_err(err)?;
    let (meta, label) = {
        let snapshot = metadata(store, &st.legacy_suffix).map_err(err)?;
        (
            serde_json::to_vec(&snapshot).map_err(|e| e.to_string())?,
            snapshot.label,
        )
    };
    let meta_hash = format!("{:016x}", fnv1a_64(&meta));
    let mut stmt = tx
        .prepare_cached(
            "SELECT id, session_id, seq, ts, role, tool_name, content, files_touched
         FROM events WHERE id > ?1 AND is_remote = 0
           AND NOT EXISTS (SELECT 1 FROM remote_duplicates WHERE event_id = events.id)
         ORDER BY id",
        )
        .map_err(err)?;
    let mut seq = st.export_seq;
    let rows = stmt
        .query_map([st.last_exported_id], |r| {
            seq += 1;
            Ok((
                r.get(0)?,
                WireEvent {
                    wire_seq: seq,
                    session_id: export_sid(r.get(1)?, &st.legacy_suffix),
                    seq: r.get(2)?,
                    ts: r.get(3)?,
                    role: r.get(4)?,
                    tool_name: r.get::<_, Option<String>>(5)?.map(redacted),
                    content: redacted(r.get(6)?),
                    files_touched: r.get::<_, Option<String>>(7)?.map(redacted),
                },
            ))
        })
        .map_err(err)?;

    let (mut chunks, mut buf) = (Vec::new(), Vec::new());
    let (mut first, mut last_id) = (st.export_seq + 1, st.last_exported_id);
    for row in rows {
        let (id, ev) = row.map_err(err)?;
        last_id = id;
        serde_json::to_writer(&mut buf, &ev).map_err(|e| e.to_string())?;
        buf.push(b'\n');
        if buf.len() >= MAX_CHUNK_BYTES {
            chunks.push(Chunk::write(dir, first, ev.wire_seq, &buf)?);
            buf.clear();
            first = ev.wire_seq + 1;
        }
    }
    if !buf.is_empty() {
        chunks.push(Chunk::write(dir, first, seq, &buf)?);
    }
    Ok(Export {
        meta_gen,
        label,
        meta,
        meta_hash,
        chunks,
        last_id,
        export_seq: seq,
    })
}

enum Publish {
    Unchanged,
    Pushed(usize),
    StaleCursor,
}

impl Remote {
    fn push(&self, store: &Store, st: &State, ssh: Option<&str>) -> Result<Publish, String> {
        if st.exported(store)? {
            return Ok(Publish::Unchanged);
        }
        let dir = &self.git;
        let ex = prepare_export(store, dir, st)?;
        let events = (ex.export_seq - st.export_seq) as usize;
        let changed = st.meta_hash.as_ref() != Some(&ex.meta_hash);
        if !changed && events == 0 {
            store
                .conn()
                .execute(
                    "UPDATE remote_state SET exported_meta_gen = ?1, exported_label = ?2
                 WHERE id = 1 AND (exported_meta_gen IS NOT ?1 OR exported_label IS NOT ?2)",
                    params![ex.meta_gen, ex.label],
                )
                .map_err(|e| format!("failed to record metadata generation: {e}"))?;

            return Ok(Publish::Unchanged);
        }
        let Tree { meta, mut chunks } = st
            .published_oid
            .as_deref()
            .map(|base| read_tree(dir, base))
            .transpose()?
            .unwrap_or_default();
        if st.published_oid.is_some() && chunks.last().map_or(0, |c| c.last) != st.export_seq {
            return Ok(Publish::StaleCursor);
        }
        chunks.extend(ex.chunks);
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
        compact(dir, &mut chunks)?;
        let meta_oid = match meta {
            Some(oid) if !changed => oid,
            _ => hash_object(dir, &ex.meta)?,
        };
        let mut root = format!("100644 blob {meta_oid}\tmeta.json\n");
        if !chunks.is_empty() {
            let mut listing = String::new();
            for c in &chunks {
                listing.push_str(&format!("100644 blob {}\t{}\n", c.oid, c.name()));
            }
            let oid = git_line(dir, &["mktree"], Some(listing.as_bytes()))?;
            root.push_str(&format!("040000 tree {oid}\tchunks\n"));
        }
        let tree = git_line(dir, &["mktree"], Some(root.as_bytes()))?;
        let mut args = vec![
            "-c",
            "user.name=rem",
            "-c",
            "user.email=rem@localhost",
            "commit-tree",
            &tree,
            "-m",
            "rem sync",
        ];
        if let Some(base) = &st.published_oid {
            args.extend(["-p", base]);
        }
        let commit = git_line(dir, &args, None)?;
        let name = format!("refs/rem/{}/{}", self.project.key()?, st.replica);
        // Only extend our acknowledged parent. A concurrent writer or a copied DB must
        // never rewind the published ref, even if our local cache still has an older tip.
        let lease = format!(
            "--force-with-lease={name}:{}",
            st.published_oid.as_deref().unwrap_or("")
        );
        git(
            dir,
            &[
                "push",
                "--no-verify",
                "-q",
                &lease,
                "--",
                &self.url,
                &format!("{commit}:{name}"),
            ],
            None,
            self.timeout,
            ssh,
        )?;

        // Persist the tip and cursor together only after publication. Losing the cache
        // before or after this point cannot skip an unpublished turn.
        store
            .conn()
            .execute(
                "UPDATE remote_state SET last_exported_id = ?1, export_seq = ?2, meta_hash = ?3,
                 published_oid = ?4, exported_meta_gen = ?5, exported_label = ?6 WHERE id = 1",
                params![
                    ex.last_id,
                    ex.export_seq,
                    ex.meta_hash,
                    commit,
                    ex.meta_gen,
                    ex.label
                ],
            )
            .map_err(|e| format!("failed to record published commit: {e}"))?;
        local_git(dir, &["update-ref", &name, &commit], None)?;
        Ok(Publish::Pushed(events))
    }
}

/// Merge the first run of >= 2 adjacent chunks that fits in MAX_CHUNK_BYTES, skipping chunks that
/// are already full, so the tree stays small however large the history grows.
fn compact(sync_git: &Path, chunks: &mut Vec<Chunk>) -> Result<(), String> {
    if chunks.len() <= COMPACT_THRESHOLD {
        return Ok(());
    }
    for i in 0..chunks.len() {
        let (mut j, mut total) = (i, 0);
        while j < chunks.len() && j - i < COMPACT_BATCH && total + chunks[j].size <= MAX_CHUNK_BYTES
        {
            total += chunks[j].size;
            j += 1;
        }
        if j - i < 2 {
            continue;
        }
        let merged = read_chunks(sync_git, &chunks[i..j])?.concat();
        let c = Chunk::write(sync_git, chunks[i].first, chunks[j - 1].last, &merged)?;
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
        Ok(Self {
            first,
            last,
            oid: hash_object(dir, bytes)?,
            size: bytes.len(),
        })
    }

    fn name(&self) -> String {
        format!("{:012}-{:012}.jsonl", self.first, self.last)
    }
}

#[derive(Default)]
struct Tree {
    meta: Option<String>,
    chunks: Vec<Chunk>,
}

/// Parse each snapshot once, in wire order, for both import and publication.
fn read_tree(dir: &Path, commit: &str) -> Result<Tree, String> {
    let out = local_git(dir, &["ls-tree", "-r", "-l", "-z", commit], None)?;
    let mut tree = Tree::default();
    for rec in out.split(|&b| b == 0).filter(|r| !r.is_empty()) {
        let rec = std::str::from_utf8(rec).map_err(|_| "invalid Git tree entry")?;
        let (header, name) = rec.split_once('\t').ok_or("missing tree entry name")?;
        let mut fields = header.split_whitespace().skip(2); // mode, type
        let oid = fields.next().ok_or("missing object id")?.to_owned();
        if name == "meta.json" {
            tree.meta = Some(oid);
        } else if let Some(range) = name
            .strip_prefix("chunks/")
            .and_then(|n| n.strip_suffix(".jsonl"))
        {
            let (a, b) = range.split_once('-').ok_or("invalid chunk name")?;
            let first = a.parse().map_err(|_| "invalid chunk start")?;
            let last = b.parse().map_err(|_| "invalid chunk end")?;
            let size = fields
                .next()
                .and_then(|s| s.parse().ok())
                .ok_or("invalid chunk size")?;
            tree.chunks.push(Chunk {
                first,
                last,
                oid,
                size,
            });
        }
    }
    tree.chunks.sort_unstable_by_key(|c| c.first);
    Ok(tree)
}

/// Full-size chunks usually arrive alone. Read them directly without a second
/// buffer. For small chunks one Git process reads the whole batch in order.
fn read_chunks(dir: &Path, chunks: &[Chunk]) -> Result<Vec<Vec<u8>>, String> {
    match chunks {
        [] => return Ok(Vec::new()),
        [c] => return local_git(dir, &["cat-file", "blob", &c.oid], None).map(|b| vec![b]),
        _ => {}
    }
    let mut input = String::new();
    for c in chunks {
        input.push_str(&c.oid);
        input.push('\n');
    }
    let out = local_git(dir, &["cat-file", "--batch"], Some(input.as_bytes()))?;
    let mut rest = out.as_slice();
    let mut blobs = Vec::with_capacity(chunks.len());
    for c in chunks {
        let header = format!("{} blob {}\n", c.oid, c.size);
        let body = rest
            .strip_prefix(header.as_bytes())
            .ok_or_else(|| format!("missing object {}", c.oid))?;
        let (blob, tail) = body
            .split_at_checked(c.size)
            .ok_or("truncated cat-file output")?;
        blobs.push(blob.to_vec());
        rest = tail
            .strip_prefix(b"\n")
            .ok_or("truncated cat-file output")?;
    }
    Ok(blobs)
}

fn rev_parse(sync_git: &Path, refname: &str) -> Option<String> {
    // Loose refs are a plain file read; packed refs fall back to git.
    let loose = fs::read_to_string(sync_git.join(refname))
        .ok()
        .map(|s| s.trim().to_string());
    loose
        .filter(|s| s.len() == 40)
        .or_else(|| git_line(sync_git, &["rev-parse", "--verify", "-q", refname], None).ok())
}

fn hash_object(sync_git: &Path, bytes: &[u8]) -> Result<String, String> {
    git_line(sync_git, &["hash-object", "-w", "--stdin"], Some(bytes))
}

fn local_git(dir: &Path, args: &[&str], input: Option<&[u8]>) -> Result<Vec<u8>, String> {
    git(dir, args, input, LOCAL_TIMEOUT, None)
}

fn git_line(sync_git: &Path, args: &[&str], input: Option<&[u8]>) -> Result<String, String> {
    local_git(sync_git, args, input).map(|o| String::from_utf8_lossy(&o).trim().to_string())
}

/// Run git against the bare sync repo with a hard timeout; returns stdout on success.
fn git(
    git_dir: &Path,
    args: &[&str],
    input: Option<&[u8]>,
    timeout: Duration,
    ssh: Option<&str>,
) -> Result<Vec<u8>, String> {
    let action = args[0];
    if timeout.is_zero() || shutdown_due() {
        return Err(format!("git {action} timed out"));
    }
    let mut cmd = git_for_dir(git_dir);
    cmd.args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let url = args.windows(2).find(|a| a[0] == "--").map(|a| a[1]);
    if let Some(ssh) = ssh {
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
        let (out, err) = (
            out.join().unwrap_or_default(),
            err.join().unwrap_or_default(),
        );
        match status {
            Some(st) if st.success() => Ok(out),
            // Helpers may repeat a credential-bearing URL, or only part of it.
            Some(st) if err.is_empty() || url.is_some_and(|s| display_target(s) != s) => {
                Err(format!("git {action} failed ({st})"))
            }
            Some(_) => {
                let detail = String::from_utf8_lossy(&err);
                Err(format!(
                    "git {action} failed: {}",
                    redact_secrets_cow(detail.trim())
                ))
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
    use crate::db::ReadOptions;

    struct Machine {
        ctx: ProjectContext,
        store: Store,
        sync_git: PathBuf,
    }

    impl Machine {
        fn new(base: &Path, repo: &str, origin: &str, cache: &str) -> Self {
            let dir = base.join(repo);
            crate::project::tests::git(&dir, &["init", "-q"]);
            crate::project::tests::git(&dir, &["remote", "add", "origin", origin]);
            let ctx = ProjectContext::resolve(Some(&dir)).unwrap();
            let store = Store::open(&ctx.db_path).unwrap();
            let sync_git = cache_path(&base.join(cache), &ctx.db_path);
            Machine {
                ctx,
                store,
                sync_git,
            }
        }

        fn try_sync(&self, url: &Path) -> Result<RemoteSyncStats, String> {
            Remote {
                project: self.ctx.remotes().unwrap(),
                url: url.to_string_lossy().into_owned(),
                git: self.sync_git.clone(),
                timeout: LOCAL_TIMEOUT,
            }
            .sync(&self.store, true)
        }

        fn sync(&self, url: &Path) -> RemoteSyncStats {
            self.try_sync(url).unwrap()
        }

        fn add(&self, sid: &str, seq: i64, content: &str) {
            self.store
                .upsert_session(
                    sid,
                    None,
                    "claude-code",
                    Some("main"),
                    None,
                    100 + seq,
                    None,
                    false,
                )
                .unwrap();
            self.store
                .append_event(sid, Some(seq), 100 + seq, "user", None, content, None)
                .unwrap();
        }

        fn chunk_count(&self) -> usize {
            let project = self.ctx.remotes().unwrap();
            let key = project.key().unwrap();
            let tip = rev_parse(
                &self.sync_git,
                &format!("refs/rem/{key}/{}", replica_id(&self.store).unwrap()),
            )
            .unwrap();
            read_tree(&self.sync_git, &tip).unwrap().chunks.len()
        }
    }

    fn mk_tmp(tag: &str) -> PathBuf {
        let p = env::temp_dir().join(format!(
            "rem-remote-{tag}-{}-{}",
            std::process::id(),
            now_ms()
        ));
        fs::create_dir_all(&p).unwrap();
        p
    }

    fn bare(base: &Path) -> PathBuf {
        let url = base.join("memory.git");
        fs::create_dir_all(&url).unwrap();
        local_git(&url, &["init", "--bare", "-q"], None).unwrap();
        url
    }

    fn count(store: &Store, sql: &str) -> i64 {
        store.conn().query_row(sql, [], |r| r.get(0)).unwrap()
    }

    #[test]
    fn sync_uses_the_repository_behind_an_alias() {
        use crate::project::tests::git;
        let base = mk_tmp("alias");
        let url = bare(&base);
        let one = base.join("project");
        let two = base.join("project.git");
        for repo in [&one, &two] {
            git(repo, &["init", "--bare", "-q"]);
        }
        for (alias, first, second) in [
            (
                "upstream",
                "https://one.invalid/app.git",
                "https://two.invalid/app.git",
            ),
            ("team-app", one.to_str().unwrap(), two.to_str().unwrap()),
        ] {
            let new = |name, dest| {
                let m = Machine::new(&base, &format!("{alias}-{name}"), alias, "cache");
                let dir = &m.ctx.canonical_root;
                // The primary worktree's origin takes precedence over a shared upstream.
                git(dir, &["config", "extensions.worktreeConfig", "true"]);
                git(dir, &["config", "--unset", "remote.origin.url"]);
                git(dir, &["config", "--worktree", "remote.origin.url", alias]);
                git(
                    dir,
                    &["remote", "add", "upstream", "https://mirror.invalid/app"],
                );
                git(dir, &["config", &format!("url.{dest}.insteadOf"), alias]);
                m
            };
            let a = new("a", first);
            let b = new("b", second);
            let clone = Machine::new(&base, &format!("{alias}-c"), first, "cache");
            a.add("s", 0, "project one");
            a.sync(&url);
            assert_eq!(b.sync(&url).imported_events, 0, "{alias}");
            assert_eq!(clone.sync(&url).imported_events, 1, "{alias}");
        }
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn machines_exchange_events_metadata_and_legacy_sessions() {
        let base = mk_tmp("roundtrip");
        let url = bare(&base);
        // Same project over SSH and HTTPS, including two clones sharing one data directory.
        let a = Machine::new(&base, "a/app", "git@github.com:Org/App.git", "cache-a");
        let a2 = Machine::new(&base, "a/app-copy", "git@github.com:Org/App.git", "cache-a");
        let b = Machine::new(&base, "b/app", "https://github.com/org/app.git", "cache-b");
        assert_ne!(
            replica_id(&a.store).unwrap(),
            replica_id(&a2.store).unwrap()
        );
        assert_ne!(a.sync_git, a2.sync_git);

        a.add("sa", 0, "hello from mac sk-ant-1234567890abcdef123456");
        b.store
            .upsert_session(
                "sb",
                Some("t1"),
                "codex",
                Some("feat"),
                None,
                105,
                Some("vps"),
                false,
            )
            .unwrap();
        b.store
            .append_event(
                "sb",
                Some(0),
                106,
                "assistant",
                None,
                "answer from vps",
                None,
            )
            .unwrap();
        // Legacy (pre-sync) memory_append sessions share an id across machines.
        a.add("manual-main-1", 0, "mac decision");
        b.add("manual-main-1", 0, "vps decision");
        a2.add("sc", 0, "second clone work");

        assert_eq!(a.sync(&url).exported_events, 2);
        assert_eq!(a2.sync(&url).exported_events, 1);
        let s = b.sync(&url);
        assert_eq!(
            (s.imported_events, s.peers_synced, s.exported_events),
            (3, 2, 2)
        );
        let s = a.sync(&url);
        assert_eq!((s.imported_events, s.exported_events), (3, 0));

        // Secrets are redacted, and the legacy collision keeps both decisions.
        let hits = b
            .store
            .search("hello", None, None, None, None, None, 10)
            .unwrap();
        assert!(!hits[0].snippet.contains("1234567890abcdef"));
        assert_eq!(
            count(
                &a.store,
                "SELECT COUNT(*) FROM events WHERE content LIKE '%decision'"
            ),
            2
        );
        assert_eq!(
            count(
                &b.store,
                "SELECT COUNT(*) FROM sessions WHERE agent = 'remote'"
            ),
            0
        );

        // Late metadata (thread fill, custom title, adoption) propagates without new events.
        a.store
            .conn()
            .execute(
                "UPDATE sessions SET thread_id = 't1' WHERE session_id = 'sa'",
                [],
            )
            .unwrap();
        a.store
            .upsert_session(
                "sa",
                None,
                "claude-code",
                None,
                None,
                110,
                Some("Renamed"),
                true,
            )
            .unwrap();
        a.store
            .conn()
            .execute(
                "INSERT INTO adopted_threads (thread_id, origin_root) VALUES ('tb', '/blog')",
                [],
            )
            .unwrap();
        let s = a.sync(&url);
        assert!(s.pushed && s.exported_events == 0);
        b.sync(&url);
        assert_eq!(
            b.store
                .read_thread("t1", 0, None, ReadOptions::capped(0), &[])
                .unwrap()
                .events
                .len(),
            2
        );
        let sa = b
            .store
            .list_sessions(None, None, Some("t1"), None, 10)
            .unwrap();
        assert_eq!(
            sa.iter()
                .find(|x| x.session_id == "sa")
                .unwrap()
                .title
                .as_deref(),
            Some("Renamed")
        );
        assert_eq!(
            count(
                &b.store,
                "SELECT COUNT(*) FROM adopted_threads WHERE is_remote = 1"
            ),
            1
        );
        assert!(metadata(&b.store, "unused").unwrap().adopted.is_empty());

        // Placeholder sessions from a chunk that beat its meta.json get their real agent later.
        for agent in ["remote", "codex"] {
            WireSession {
                agent: agent.into(),
                ..Default::default()
            }
            .merge(&b.store, "late", "x")
            .unwrap();
        }
        assert_eq!(
            count(
                &b.store,
                "SELECT COUNT(*) FROM sessions WHERE session_id = 'late' AND agent = 'codex'"
            ),
            1
        );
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
        local_git(&url, &["config", "receive.hideRefs", "refs/rem/"], None).unwrap();
        a.add("s", 2, "not pushed yet");
        assert!(a.try_sync(&url).is_err());
        local_git(&url, &["config", "--unset", "receive.hideRefs"], None).unwrap();
        fs::rename(&a.sync_git, base.join("interrupted.git")).unwrap();
        assert!(a.sync(&url).pushed);
        assert_eq!(b.sync(&url).imported_events, 1);
        assert_eq!(
            count(
                &b.store,
                "SELECT count(*) FROM events WHERE content = 'not pushed yet'"
            ),
            1
        );

        // Even a manually rolled-back cursor must not create overlapping chunk names.
        a.store
            .conn()
            .execute(
                "UPDATE remote_state SET export_seq = 0, last_exported_id = 0",
                [],
            )
            .unwrap();
        assert_eq!(a.sync(&url).exported_events, 0);
        assert_eq!(b.sync(&url).imported_events, 0);

        // Reusing an earlier namespace must not append a second 1..n chunk over the original.
        for remote in ["git@github.com:org/fork", "git@github.com:org/app"] {
            assert!(Command::new("git")
                .args(["remote", "set-url", "origin", remote])
                .current_dir(&a.ctx.canonical_root)
                .status()
                .unwrap()
                .success());
            a.sync(&url);
        }
        local_git(&url, &["fsck", "--no-reflogs"], None).unwrap();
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
        let sync_uri =
            |m: &Machine, path: &Path| m.sync(Path::new(&format!("file://{}", path.display())));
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
    fn imported_tool_fields_match_local_redaction_on_replay() {
        let store = Store::in_memory();
        store.seed_session("s", None, "agent", 1);
        let raw = "sk-proj-1234567890abcdef1234567890";
        let ev = WireEvent {
            wire_seq: 1,
            session_id: "s".into(),
            seq: 0,
            ts: 1,
            role: "tool_call".into(),
            tool_name: Some(raw.into()),
            content: raw.into(),
            files_touched: Some(raw.into()),
        };
        WireSession {
            agent: "remote".into(),
            ..Default::default()
        }
        .merge(&store, "r", "peer")
        .unwrap();
        assert!(matches!(
            ev.insert(&store, "r", "peer").unwrap(),
            Import::Inserted
        ));
        assert!(matches!(
            ev.insert(&store, "r", "peer").unwrap(),
            Import::Duplicate
        ));
        store
            .append_event("s", Some(0), 1, &ev.role, Some(raw), raw, Some(raw))
            .unwrap();
        assert!(matches!(
            ev.insert(&store, "s", "peer").unwrap(),
            Import::Duplicate
        ));
        assert_eq!(count(&store, "SELECT count(*) FROM events
            WHERE tool_name = 'sk-proj-[REDACTED]' AND content = tool_name AND files_touched = tool_name"), 2);
    }

    #[test]
    fn legacy_tool_fields_match_without_editing_history_or_merging_distinct_redacted_calls() {
        let store = Store::in_memory();
        store.seed_session("s", None, "agent", 1);
        let raw = "sk-proj-1234567890abcdef1234567890";
        store
            .conn()
            .execute(
                "INSERT INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
             VALUES ('s', 0, 1, 'tool_call', ?1, 'read', ?1)",
                [raw],
            )
            .unwrap();
        let mut ev = WireEvent {
            wire_seq: 1,
            session_id: "s".into(),
            seq: 0,
            ts: 1,
            role: "tool_call".into(),
            tool_name: Some("sk-proj-[REDACTED]".into()),
            content: "read".into(),
            files_touched: Some("sk-proj-[REDACTED]".into()),
        };
        assert!(matches!(
            ev.insert(&store, "s", "peer").unwrap(),
            Import::Duplicate
        ));
        ev.ts = 2;
        assert!(matches!(
            ev.insert(&store, "s", "peer").unwrap(),
            Import::Conflict
        ));
        assert!(store
            .conn()
            .prepare("SELECT 1 FROM events WHERE tool_name = ?1 AND files_touched = ?1")
            .unwrap()
            .exists([raw])
            .unwrap());

        // Peer first. A later local call with a different secret needs its own slot.
        WireSession::default().merge(&store, "r", "peer").unwrap();
        assert!(matches!(
            ev.insert(&store, "r", "peer").unwrap(),
            Import::Inserted
        ));
        store.seed_session("r", None, "agent", 1);
        let other = "sk-proj-0000000000000000000000000";
        store
            .append_event("r", Some(0), 3, &ev.role, Some(other), "read", Some(other))
            .unwrap();
        assert_eq!(
            count(
                &store,
                "SELECT count(*) FROM events WHERE session_id GLOB 'r:local:*'
            AND ts = 3 AND tool_name = 'sk-proj-[REDACTED]' AND files_touched = tool_name"
            ),
            1
        );
    }

    #[test]
    fn offline_writers_keep_distinct_turns_and_skip_exact_duplicates_without_edits() {
        let base = mk_tmp("offline");
        let url = bare(&base);
        let new = |dir| Machine::new(&base, dir, "git@github.com:org/app", "cache");
        let (a, b, c) = (new("a"), new("b"), new("c"));
        for (m, turn, at) in [(&a, "from a", 101), (&b, "from b", 102)] {
            m.store.conn().execute_batch(
                "CREATE TRIGGER no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'updated an event'); END;"
            ).unwrap();
            // The first decision was copied. The next two were made independently.
            let sid = "rem~t~T";
            m.store.seed_session(sid, Some("T"), "agent", 100);
            for ts in [100, at] {
                m.store
                    .append_event(sid, None, ts, "decision", None, "approved", None)
                    .unwrap();
            }
            m.add("identical", 0, "same");
            m.add("named", 0, "shared opening");
            m.add("named", 1, turn);
            m.add("named", 2, &format!("{turn} again"));
        }
        a.sync(&url);
        assert_eq!(b.sync(&url).exported_events, 3);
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
            assert_eq!(
                count(&m.store, "SELECT count(DISTINCT content) FROM events"),
                8
            );
            assert_eq!(count(&m.store, "SELECT count(*) FROM events"), 10);
            assert_eq!(
                count(&m.store, "SELECT count(DISTINCT ts) FROM events JOIN sessions USING (session_id)
                 WHERE thread_id='T' AND role='decision' AND content='approved' AND ts IN (100,101,102)"),
                3
            );
        }
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn late_fork_uses_unchanged_peer_metadata_and_never_the_colliding_title() {
        let base = mk_tmp("fork-meta");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache");
        let b = Machine::new(&base, "b", "git@github.com:org/app", "cache");
        a.store
            .upsert_session(
                "s",
                Some("local"),
                "codex",
                None,
                None,
                200,
                Some("Local title"),
                true,
            )
            .unwrap();
        a.store
            .conn()
            .execute(
                "INSERT INTO adopted_threads(thread_id, origin_root) VALUES ('local', '/local')",
                [],
            )
            .unwrap();
        a.add("s", 0, "local");
        b.store
            .upsert_session(
                "s",
                Some("foreign"),
                "claude-code",
                Some("main"),
                None,
                200,
                None,
                false,
            )
            .unwrap();
        b.sync(&url);
        a.sync(&url);
        // This append doesn't change the session timestamps, so meta.json stays identical.
        b.store
            .append_event("s", Some(0), 150, "user", None, "foreignword", None)
            .unwrap();
        b.sync(&url);
        a.sync(&url);
        let hits = a
            .store
            .search("foreignword", Some("main"), None, None, None, None, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].thread_id.as_deref(), Some("foreign"));
        assert!(hits[0].title.is_none() && hits[0].origin.is_none());
        let sessions = a
            .store
            .list_sessions(None, None, Some("foreign"), None, 10)
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert!(sessions[0].origin.is_none());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn side_chat_correction_and_capped_turn_reach_peer() {
        let base = mk_tmp("correction");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache-a");
        let b = Machine::new(&base, "b", "git@github.com:org/app", "cache-b");
        a.add("sid", 0, &"💡".repeat(12_000));
        let update = |tid| {
            a.store
                .conn()
                .execute(
                    "UPDATE sessions SET thread_id=?1 WHERE session_id='sid'",
                    [tid],
                )
                .unwrap()
        };
        update("parent");
        a.sync(&url);
        b.sync(&url);
        assert_eq!(
            b.store
                .read_thread("parent", 0, None, ReadOptions::capped(0), &[])
                .unwrap()
                .events
                .len(),
            1
        );
        update("side");
        assert_eq!(a.sync(&url).exported_events, 0);
        assert_eq!(b.sync(&url).imported_events, 0);
        let events = |m: &Machine| {
            m.store
                .read_thread("side", 0, None, ReadOptions::capped(0), &[])
                .unwrap()
                .events
        };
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
        let project = a.ctx.remotes().unwrap();
        let key = project.key().unwrap();
        let bad = format!("refs/rem/{key}/0000000000000001");
        let oid = hash_object(&url, b"{").unwrap();
        let listing = format!("100644 blob {oid}\tmeta.json\n");
        let tree = git_line(&url, &["mktree"], Some(listing.as_bytes())).unwrap();
        local_git(&url, &["update-ref", &bad, &tree], None).unwrap();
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
        local_git(&url, &["config", "receive.fsckObjects", "true"], None).unwrap();
        let new = |dir| Machine::new(&base, dir, "git@github.com:org/app", "shared");
        let (a, b, observer) = (new("a"), new("b"), new("observer"));
        a.add("manual-main-1", 0, "before copy");
        a.sync(&url);
        let Machine {
            ctx,
            store,
            sync_git,
        } = b;
        drop(store);
        fs::remove_file(&ctx.db_path).unwrap();
        a.store
            .conn()
            .execute("VACUUM INTO ?1", [ctx.db_path.to_str().unwrap()])
            .unwrap();
        let b = Machine {
            store: Store::open(&ctx.db_path).unwrap(),
            ctx,
            sync_git,
        };

        // The copies share a legacy manual alias. Once the turns diverge,
        // the recorded conflict must win over that alias on subsequent pulls.
        a.add("manual-main-1", 1, "original");
        b.add("manual-main-1", 1, "copy");
        a.sync(&url);
        assert_eq!(observer.sync(&url).imported_events, 2);
        assert_eq!(b.sync(&url).exported_events, 1);
        assert_ne!(replica_id(&a.store).unwrap(), replica_id(&b.store).unwrap());
        assert_eq!(observer.sync(&url).imported_events, 1);

        a.add("manual-main-1", 2, "accepted before failure");
        a.store
            .conn()
            .execute_batch(
                "CREATE TRIGGER fail_cursor BEFORE UPDATE OF published_oid ON remote_state
             WHEN NEW.published_oid IS NOT NULL BEGIN SELECT RAISE(ABORT, 'fail cursor'); END;",
            )
            .unwrap();
        assert!(a.try_sync(&url).unwrap_err().contains("fail cursor"));
        assert_eq!(observer.sync(&url).imported_events, 1);
        a.store
            .conn()
            .execute_batch("DROP TRIGGER fail_cursor")
            .unwrap();
        a.add("manual-main-1", 3, "after failure");
        assert_eq!(a.sync(&url).exported_events, 1);
        assert_eq!(observer.sync(&url).imported_events, 1);
        for m in [&a, &b, &observer] {
            m.sync(&url);
            assert_eq!(count(&m.store, "SELECT count(*) FROM events"), 5);
            assert_eq!(
                count(&m.store, "SELECT count(DISTINCT content) FROM events"),
                5
            );
        }
        local_git(&url, &["fsck", "--no-reflogs"], None).unwrap();
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn idle_sync_preserves_reader_cache_and_reports_a_busy_lock() {
        let base = mk_tmp("idle");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache");
        assert!(a.sync(&url).pushed);
        let reader = Store::open(&a.ctx.db_path).unwrap();
        use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
        a.store
            .conn()
            .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Read {
                    table_name: "sessions" | "adopted_threads",
                    ..
                } => Authorization::Deny,
                _ => Authorization::Allow,
            }));
        let version = count(&reader, "PRAGMA data_version");
        assert!(!a.sync(&url).pushed);
        assert_eq!(count(&reader, "PRAGMA data_version"), version);

        let lock = fs::File::open(a.ctx.db_path.with_extension("sync.lock")).unwrap();
        lock.lock().unwrap();
        assert!(a.sync(&url).busy);
        lock.unlock().unwrap();
        assert!(!a.sync(&url).busy);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn pending_push_tracks_export_snapshot_and_loose_ref() {
        // Isolate the cache root from other tests and the user's data directory.
        if env::var_os("REM_TEST_PENDING").is_none() {
            let base = mk_tmp("pending");
            let status = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "remote::tests::pending_push_tracks_export_snapshot_and_loose_ref",
                ])
                .env("REM_TEST_PENDING", "1")
                .env("REM_DATA_DIR", &base)
                .status()
                .unwrap();
            fs::remove_dir_all(base).unwrap();
            assert!(status.success());
            return;
        }
        let base = data_dir();
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "");
        let pending = || has_pending_push(&a.store, &a.ctx.db_path, url.to_str().unwrap()).unwrap();
        let db = a.store.conn();
        a.add("s", 0, "first");
        assert!(pending());
        a.sync(&url);
        assert!(!pending());
        assert!(has_pending_push(&a.store, &a.ctx.db_path, "other").unwrap());
        let plan: String = db
            .query_row(&format!("EXPLAIN QUERY PLAN {UNEXPORTED}"), [0], |r| {
                r.get(3)
            })
            .unwrap();
        assert!(plan.contains("idx_events_local"), "{plan}");
        db.execute_batch("UPDATE remote_state SET last_error = 'offline'")
            .unwrap();
        assert!(pending());
        db.execute_batch(
            "UPDATE remote_state SET last_error = NULL;
            INSERT INTO events(session_id,seq,ts,role,content) VALUES ('s',1,2,'user','second')",
        )
        .unwrap();
        assert!(pending());
        assert_eq!(a.sync(&url).exported_events, 1);
        assert!(!pending());
        db.execute_batch(
            "UPDATE sessions SET title = 'updated' WHERE session_id = 's';
            CREATE TRIGGER during_push BEFORE UPDATE OF published_oid ON remote_state BEGIN
              UPDATE sessions SET title = 'later' WHERE session_id = 's';
            END;",
        )
        .unwrap();
        assert!(pending());
        assert!(a.sync(&url).pushed);
        assert!(pending());
        db.execute_batch("DROP TRIGGER during_push").unwrap();
        assert!(a.sync(&url).pushed);
        assert!(!pending());
        db.execute_batch("UPDATE remote_state SET last_exported_id = 1")
            .unwrap();
        assert!(pending());
        assert_eq!(a.sync(&url).exported_events, 1);
        assert!(!pending());
        fs::remove_dir_all(&a.sync_git).unwrap();
        assert!(pending());
    }

    #[test]
    fn generation_tracks_local_metadata_and_fork_eligibility() {
        let base = mk_tmp("generation");
        let url = bare(&base);
        let a = Machine::new(&base, "a", "git@github.com:org/app", "cache");
        let db = a.store.conn();
        let generation = || load_state(&a.store).unwrap().meta_gen;
        a.sync(&url);
        let initial = generation();
        db.execute_batch(
            "INSERT INTO sessions(session_id, agent, started_at, updated_at, machine_id)
                VALUES ('peer','agent',1,1,'remote');
            UPDATE sessions SET title = 'peer';
            INSERT INTO adopted_threads VALUES ('peer','/old',1);
            UPDATE adopted_threads SET origin_root = '/new';",
        )
        .unwrap();
        assert_eq!(generation(), initial);
        db.execute_batch("UPDATE adopted_threads SET is_remote = 0")
            .unwrap();
        assert!(a.sync(&url).pushed);
        db.execute_batch("INSERT INTO adopted_threads VALUES ('local','/local',0)")
            .unwrap();
        assert!(a.sync(&url).pushed);
        db.execute_batch(
            "INSERT INTO sessions(session_id, agent, started_at, updated_at)
            VALUES ('s:local:12345678','agent',1,1)",
        )
        .unwrap();
        assert!(!a.sync(&url).pushed);
        assert!(load_state(&a.store).unwrap().exported(&a.store).unwrap());
        let before = generation();
        db.execute_batch(
            "UPDATE sessions SET title = title;
            INSERT INTO events(session_id,seq,ts,role,content)
            VALUES ('s:local:12345678',0,1,'user','first')",
        )
        .unwrap();
        assert_eq!(generation(), before + 1);
        assert!(a.sync(&url).pushed);
        db.execute_batch(
            "DELETE FROM adopted_threads; DELETE FROM sessions WHERE session_id = 'peer'",
        )
        .unwrap();
        assert_eq!(generation(), before + 3);
        assert!(a.sync(&url).pushed);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn v7_upgrade_invalidates_only_metadata() {
        let base = mk_tmp("v7");
        let url = bare(&base);
        let mut a = Machine::new(&base, "a", "git@github.com:org/app", "cache");
        a.add("s", 0, "published");
        a.sync(&url);
        let old = load_state(&a.store).unwrap();
        let db = a.store.conn();
        let drops: String = db
            .query_row(
                "SELECT group_concat('DROP TRIGGER ' || name || ';','') FROM sqlite_schema
             WHERE type='trigger' AND name GLOB 'remote_meta_*'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        db.execute_batch(&drops).unwrap();
        db.execute_batch(
            "ALTER TABLE remote_state DROP COLUMN meta_gen;
            ALTER TABLE remote_state DROP COLUMN exported_meta_gen;
            ALTER TABLE remote_state DROP COLUMN exported_label;
            UPDATE remote_state SET last_error = 'offline';
            UPDATE sessions SET title = 'unpublished';
            PRAGMA user_version = 7;",
        )
        .unwrap();
        a.store = Store::open(&a.ctx.db_path).unwrap();
        let state = load_state(&a.store).unwrap();
        assert_eq!(count(&a.store, "PRAGMA user_version"), 8);
        assert_eq!(state.last_error.as_deref(), Some("offline"));
        assert_eq!(state.published_oid, old.published_oid);
        assert_eq!((state.meta_gen, state.exported_meta_gen), (1, 0));
        let result = a.sync(&url);
        assert!(result.pushed);
        assert_eq!(result.exported_events, 0);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn protected_urls_stay_out_of_diagnostics_and_the_project_is_never_the_target() {
        let base = mk_tmp("origin");
        let url = bare(&base);
        let origin = format!("file://{}", url.display());
        let a = Machine::new(&base, "a", &origin, "cache");
        a.add("s", 0, "private");
        assert!(a.try_sync(&url).unwrap_err().contains("own remote"));
        assert!(git_line(&url, &["for-each-ref", "refs/rem"], None)
            .unwrap()
            .is_empty());
        let sensitive = "https://user:secret@host.invalid/org/repo?token=secret";
        assert_eq!(display_target(sensitive), "https://host.invalid/org/repo");
        assert_eq!(
            display_target("https://user:pw@host/sk-proj-1234567890abcdef1234567890/repo"),
            "https://host/sk-proj-[REDACTED]/repo"
        );
        let err = git(
            &url,
            &["ls-remote", "--", sensitive],
            None,
            Duration::ZERO,
            None,
        )
        .unwrap_err();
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
        assert!(
            a.chunk_count() <= COMPACT_THRESHOLD,
            "got {}",
            a.chunk_count()
        );

        let total = count(&a.store, "SELECT COUNT(*) FROM events");
        let c = Machine::new(&base, "c/app", "https://github.com/org/app", "cache-c");
        assert_eq!(c.sync(&url).imported_events as i64, total);

        // Wipe A's DB and re-ingest the same transcript: nothing is uploaded twice.
        let old_replica = replica_id(&a.store).unwrap();
        let Machine {
            ctx,
            store,
            sync_git,
        } = a;
        drop(store);
        for ext in ["", "-wal", "-shm"] {
            let _ = fs::remove_file(format!("{}{ext}", ctx.db_path.display()));
        }
        let a = Machine {
            store: Store::open(&ctx.db_path).unwrap(),
            ctx,
            sync_git,
        };
        for i in 0..5 {
            a.add("sa", i, &format!("{i} {big}"));
        }
        assert_ne!(replica_id(&a.store).unwrap(), old_replica);
        let s = a.sync(&url);
        assert_eq!(
            (s.imported_events as i64, s.exported_events),
            (total - 5, 0)
        );
        a.add("sa", 9_999, "after wipe");
        assert_eq!(a.sync(&url).exported_events, 1);
        assert_eq!(c.sync(&url).imported_events, 1);
        let _ = fs::remove_dir_all(&base);
    }
}
