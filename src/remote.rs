//! Cross-machine memory sync through one private Git repo (`rem remote <url>`).
//! Each rem.db owns `refs/rem/<project_key>/<replica_id>`:
//!   meta.json                            local session metadata + adopted_threads
//!   chunks/<first:012>-<last:012>.jsonl  redacted events, numbered by wire_seq

use crate::db::{encode_payload, now_ms, redact_secrets_cow, EventText, Store};
use crate::project::{fnv1a_64, git_for_dir, ProjectContext, ProjectRemotes};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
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
const MAX_PUSH_CHUNKS: usize = 8;
/// Pushes per sync for background callers, so a large backlog never holds the sync lock for long.
pub const BG_PUSH_BATCHES: usize = 2;
const COMPACT_THRESHOLD: usize = 64;
const COMPACT_BATCH: usize = 48;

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
    /// The batch limit left events unpublished.
    pub more: bool,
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
    /// Commit handed to `git push` whose outcome was never recorded.
    pending_oid: Option<String>,
}

/// What one sync has to publish. Fixed when it starts, so steady writes cannot keep it running.
struct Goal {
    max_id: i64,
    meta_gen: i64,
}

pub fn data_dir() -> PathBuf {
    env::var("REM_DATA_DIR")
        .ok()
        .filter(|d| !d.trim().is_empty())
        .map(|d| PathBuf::from(d.trim()))
        .unwrap_or_else(|| crate::project::home_dir().unwrap_or_else(|| PathBuf::from(".")).join(".local/share/rem"))
}

pub fn target() -> Option<String> {
    let raw = env::var("REM_REMOTE")
        .ok()
        .or_else(|| fs::read_to_string(data_dir().join("remote")).ok())?;
    let url = raw.trim();
    (!url.is_empty()).then(|| url.into())
}

pub fn display_target(url: &str) -> String {
    let url = url.split(['?', '#']).next().unwrap_or_default();
    if let Some((scheme, rest)) = url.split_once("://") {
        let auth = rest.split('/').next().unwrap_or_default();
        if let Some((_, host)) = auth.rsplit_once('@') {
            return redacted(format!("{scheme}://{host}{}", &rest[auth.len()..]));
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
        Some(u) => (|| -> std::io::Result<()> {
            fs::create_dir_all(data_dir())?;
            let mut opts = OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
            let mut f = opts.open(&cfg)?;
            #[cfg(unix)]
            f.set_permissions(std::os::unix::fs::PermissionsExt::from_mode(0o600))?;
            writeln!(f, "{u}")
        })()
        .map_err(|e| format!("failed to write {}: {e}", cfg.display())),
    }
}

fn machine_label() -> Option<String> {
    static LABEL: OnceLock<Option<String>> = OnceLock::new();
    LABEL
        .get_or_init(|| {
            let raw = env::var("HOSTNAME")
                .ok()
                .filter(|h| !h.trim().is_empty())
                .or_else(|| env::var("COMPUTERNAME").ok().filter(|h| !h.trim().is_empty()))
                .or_else(|| {
                    let out = Command::new("hostname").stdin(Stdio::null()).output().ok()?;
                    Some(String::from_utf8_lossy(&out.stdout).into_owned())
                })?;
            let host = raw.trim().strip_suffix(".local").unwrap_or(raw.trim());
            (!host.is_empty()).then(|| host.chars().take(48).collect())
        })
        .clone()
}

pub fn print_status(store: &Store, ctx: &ProjectContext) -> Result<(), String> {
    let Some(url) = target() else { return Ok(()) };
    let st = load_state(store)?;
    let project = ctx.remotes();
    println!("remote       : {}", display_target(&url));
    println!(
        "project_key  : {}",
        project.as_ref().map(ProjectRemotes::key).transpose()?.unwrap_or("- (no git remote; not synced)")
    );
    println!("replica_id   : {} (exported {} events)", st.replica, st.export_seq);
    let err = |e: rusqlite::Error| format!("failed to read remote peers: {e}");
    let mut stmt = store
        .conn()
        .prepare("SELECT machine_id, label, last_event_id FROM remote_peers ORDER BY synced_at DESC")
        .map_err(err)?;
    let mut rows = stmt.query([]).map_err(err)?;
    while let Some(r) = rows.next().map_err(err)? {
        let (id, label, count): (String, Option<String>, i64) = (r.get(0).map_err(err)?, r.get(1).map_err(err)?, r.get(2).map_err(err)?);
        let label = label.map(|l| format!(" ({l})")).unwrap_or_default();
        println!("  peer       : {id}{label}, {count} events");
    }
    if let Some(err) = st.last_error {
        println!("last_error   : {err}");
    }
    Ok(())
}

fn cache_path(root: &Path, db: &Path) -> PathBuf {
    root.join("sync").join(format!("{:016x}.git", fnv1a_64(db.as_os_str().as_encoded_bytes())))
}

pub(crate) struct Remote {
    project: ProjectRemotes,
    url: String,
    git: PathBuf,
    timeout: Duration,
}

pub fn sync_remote(store: &Store, ctx: &ProjectContext, timeout: Duration, batches: usize) -> Result<Option<RemoteSyncStats>, String> {
    Remote::configured(ctx, timeout).map(|r| r.sync(store, true, batches)).transpose()
}

impl Remote {
    pub fn configured(ctx: &ProjectContext, timeout: Duration) -> Option<Self> {
        Some(Self {
            url: target()?,
            project: ctx.remotes()?,
            git: cache_path(&data_dir(), &ctx.db_path),
            timeout,
        })
    }

    pub fn sync(&self, store: &Store, pull: bool, batches: usize) -> Result<RemoteSyncStats, String> {
        let path = store.path().with_extension("sync.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|e| format!("failed to open {}: {e}", path.display()))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(RemoteSyncStats { busy: true, ..Default::default() }),
            Err(TryLockError::Error(e)) => return Err(format!("failed to lock {}: {e}", path.display())),
        }
        let result = self.sync_locked(store, pull, batches);
        let error = result.as_ref().err();
        let conn = store.conn();
        let recorded = conn.query_row(
            "SELECT last_error IS NOT ?1 FROM remote_state WHERE id = 1",
            [error],
            |r| r.get::<_, bool>(0),
        ).and_then(|changed| {
            if changed {
                conn.execute("UPDATE remote_state SET last_error = ?1 WHERE id = 1", [error])?;
            }
            Ok(())
        });
        lock.unlock().map_err(|e| format!("failed to unlock {}: {e}", path.display()))?;
        recorded.map_err(|e| format!("failed to record remote status: {e}"))?;
        result
    }

    fn sync_locked(&self, store: &Store, mut pull: bool, batches: usize) -> Result<RemoteSyncStats, String> {
        if !self.git.join("HEAD").is_file() {
            fs::create_dir_all(&self.git).map_err(|e| format!("failed to create {}: {e}", self.git.display()))?;
            local_git(&self.git, &["init", "--bare", "-q"], None)?;
        }
        self.project.check_destination(&self.git, &self.url)?;
        let (mut stats, mut state) = (RemoteSyncStats::default(), load_state(store)?);
        let max_id = store.conn()
            .query_row("SELECT COALESCE(MAX(id), 0) FROM events WHERE is_remote = 0", [], |r| r.get(0))
            .map_err(|e| format!("failed to read export bound: {e}"))?;
        let goal = Goal { max_id, meta_gen: state.meta_gen };
        let target = target_hash(&self.url);
        let ssh = if self.url.starts_with("file://") || Path::new(&self.url).is_absolute() {
            None
        } else {
            self.project.batch_ssh(&self.git)
        };
        loop {
            let changed = self.fetch(store, &mut state, &target, pull, ssh)?;
            let mut peer_error = None;
            // One fetch per peer: each import is recorded, so a slow peer costs only its own progress.
            for peer in changed {
                match self.fetch_ref(&peer, ssh).and_then(|oid| pull_peer(store, &self.git, &peer, &oid)) {
                    Ok(n) => {
                        stats.imported_events += n;
                        stats.peers_synced += 1;
                    }
                    Err(e) => {
                        peer_error.get_or_insert_with(|| format!("peer {peer}: {e}"));
                    }
                }
            }
            store.merge_fts(stats.imported_events);
            if self.push(store, &mut state, &goal, batches, ssh, &mut stats)? {
                return peer_error.map_or(Ok(stats), Err);
            }
            state = reset_namespace(store, self.project.key()?, &target, true)?;
            pull = true;
            stats.peers_synced = 0;
        }
    }

    fn ref_name(&self, replica: &str) -> Result<String, String> {
        Ok(format!("refs/rem/{}/{replica}", self.project.key()?))
    }

    fn fetch_ref(&self, replica: &str, ssh: Option<&str>) -> Result<String, String> {
        let name = self.ref_name(replica)?;
        let spec = format!("+{name}:{name}");
        git(&self.git, &["fetch", "--depth=1", "--no-tags", "--no-write-fetch-head", "-q", "--", &self.url, &spec], None, self.timeout, ssh)?;
        rev_parse(&self.git, &name).ok_or_else(|| format!("missing fetched ref for {replica}"))
    }

    /// Settles this replica's own ref and lists the peers that changed. Without `pull`, peers are listed only
    /// after a reset, which forgets what was imported and so which local turns peers already published.
    fn fetch(
        &self,
        store: &Store,
        state: &mut State,
        target: &str,
        pull: bool,
        ssh: Option<&str>,
    ) -> Result<Vec<String>, String> {
        let key = self.project.key()?;
        let prefix = self.ref_name("")?;
        let same = state.target_hash.as_deref() == Some(target) && state.project_key.as_deref() == Some(key);
        let cached = |st: &State| st.published_oid.is_some() && rev_parse(&self.git, &format!("{prefix}{}", st.replica)) == st.published_oid;
        if !pull && same && state.last_error.is_none() && state.pending_oid.is_none() && cached(state) {
            return Ok(Vec::new());
        }
        let raw = git(&self.git, &["ls-remote", "--refs", "--", &self.url, &format!("{prefix}*")], None, self.timeout, ssh)?;
        let listing = String::from_utf8_lossy(&raw);
        let refs = listing.lines().filter_map(|l| {
            let (oid, name) = l.split_once('\t')?;
            Some((name.strip_prefix(&prefix)?, oid))
        });
        let own = refs.clone().find(|(id, _)| *id == state.replica).map(|(_, oid)| oid);
        let mut list_peers = pull;
        if let Some(oid) = own.filter(|oid| same && state.pending_oid.as_deref() == Some(oid)) {
            // The remote accepted the last push, but rem never saw the reply.
            if !has_object(&self.git, oid)? {
                self.fetch_ref(&state.replica, ssh)?;
            }
            self.record_pending(store, state)?;
        } else if !same || own != state.published_oid.as_deref() {
            *state = reset_namespace(store, key, target, own.is_some())?;
            list_peers = true;
        }
        if state.published_oid.is_some() && !cached(state) && Some(self.fetch_ref(&state.replica, ssh)?) != state.published_oid {
            return Err("replica advanced during fetch, retry sync".into());
        }
        if !list_peers {
            return Ok(Vec::new());
        }
        let err = |e: rusqlite::Error| format!("failed to check peer revision: {e}");
        let mut seen = store.conn().prepare_cached("SELECT 1 FROM remote_peers WHERE machine_id = ?1 AND ref_oid = ?2").map_err(err)?;
        let mut changed = Vec::new();
        for (id, oid) in refs {
            if id != state.replica && !seen.exists([id, oid]).map_err(err)? {
                changed.push(id.to_owned());
            }
        }
        Ok(changed)
    }

    /// Publishes up to `batches` commits. Returns false when the published tree contradicts the export cursor.
    fn push(
        &self, store: &Store, st: &mut State, goal: &Goal, mut batches: usize, ssh: Option<&str>, stats: &mut RemoteSyncStats,
    ) -> Result<bool, String> {
        let dir = &self.git;
        let mut tree = None;
        if let Some(oid) = st.pending_oid.clone() {
            if has_object(dir, &oid)? {
                // Resend an unconfirmed commit unchanged: if the first push lands late, both are the same commit.
                self.send(st, &oid, ssh)?;
                stats.exported_events += self.record_pending(store, st)?;
                stats.pushed = true;
                batches = batches.saturating_sub(1);
            } else {
                // The local Git cache was deleted, and the commit with it. Its events are still unexported.
                store.conn().execute("UPDATE remote_state SET pending_oid = NULL WHERE id = 1", [])
                    .map_err(|e| format!("failed to clear pending commit: {e}"))?;
                st.pending_oid = None;
            }
        }
        for _ in 0..batches {
            if st.exported(store, goal)? {
                return Ok(true);
            }
            let ex = prepare_export(store, dir, st, goal.max_id)?;
            let events = (ex.export_seq - st.export_seq) as usize;
            let changed = ex.meta.as_ref().is_some_and(|(_, hash)| st.meta_hash.as_ref() != Some(hash));
            if !changed && events == 0 {
                store.conn().execute(
                    "UPDATE remote_state SET exported_meta_gen = ?1, exported_label = ?2
                     WHERE id = 1 AND (exported_meta_gen IS NOT ?1 OR exported_label IS NOT ?2)",
                    params![ex.meta_gen, ex.label],
                ).map_err(|e| format!("failed to record metadata generation: {e}"))?;
                return Ok(true);
            }
            let Tree { meta, mut chunks } = match tree.take() {
                Some(t) => t,
                None => st.published_oid.as_deref().map(|b| read_tree(dir, b)).transpose()?.unwrap_or_default(),
            };
            if st.published_oid.is_some() && chunks.last().map_or(0, |c| c.last) != st.export_seq {
                return Ok(false);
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
            let (meta_oid, meta_hash) = match (meta, ex.meta) {
                (Some(oid), _) if !changed => (oid, st.meta_hash.clone()),
                (_, Some((bytes, hash))) => (hash_object(dir, &bytes)?, Some(hash)),
                _ => return Err("published tree has no meta.json".into()),
            };
            let mut root = format!("100644 blob {meta_oid}\tmeta.json\n");
            if !chunks.is_empty() {
                let listing: String = chunks.iter().map(|c| format!("100644 blob {}\t{}\n", c.oid, c.name())).collect();
                let oid = git_line(dir, &["mktree"], Some(listing.as_bytes()))?;
                root.push_str(&format!("040000 tree {oid}\tchunks\n"));
            }
            let root = git_line(dir, &["mktree"], Some(root.as_bytes()))?;
            let mut args = vec!["-c", "user.name=rem", "-c", "user.email=rem@localhost", "commit-tree", &root, "-m", "rem sync"];
            if let Some(base) = &st.published_oid {
                args.extend(["-p", base]);
            }
            let commit = git_line(dir, &args, None)?;
            store.conn().execute("UPDATE remote_state SET pending_oid = ?1 WHERE id = 1", [&commit])
                .map_err(|e| format!("failed to record pending commit: {e}"))?;
            self.send(st, &commit, ssh)?;
            self.record(store, st, &commit, ex.last_id, ex.export_seq, meta_hash, ex.meta_gen, ex.label)?;
            tree = Some(Tree { meta: Some(meta_oid), chunks });
            stats.pushed = true;
            stats.exported_events += events;
        }
        stats.more = !st.exported(store, goal)?;
        Ok(true)
    }

    fn send(&self, st: &State, commit: &str, ssh: Option<&str>) -> Result<(), String> {
        let name = self.ref_name(&st.replica)?;
        let lease = format!("--force-with-lease={name}:{}", st.published_oid.as_deref().unwrap_or(""));
        git(&self.git, &["push", "--no-verify", "-q", &lease, "--", &self.url, &format!("{commit}:{name}")], None, self.timeout, ssh).map(drop)
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        &self, store: &Store, st: &mut State, commit: &str, last_id: i64, export_seq: i64,
        meta_hash: Option<String>, meta_gen: i64, label: Option<String>,
    ) -> Result<(), String> {
        store.conn().execute(
            "UPDATE remote_state SET last_exported_id = ?1, export_seq = ?2, meta_hash = ?3, published_oid = ?4,
             exported_meta_gen = ?5, exported_label = ?6, pending_oid = NULL WHERE id = 1",
            params![last_id, export_seq, meta_hash, commit, meta_gen, label],
        ).map_err(|e| format!("failed to record published commit: {e}"))?;
        local_git(&self.git, &["update-ref", &self.ref_name(&st.replica)?, commit], None)?;
        *st = load_state(store)?;
        Ok(())
    }

    /// Rebuilds the export cursor from the pending commit itself, now known to be published. The label and
    /// metadata may have changed since it was written, so the next pass has to compare them again.
    fn record_pending(&self, store: &Store, st: &mut State) -> Result<usize, String> {
        let commit = st.pending_oid.clone().ok_or("no pending commit")?;
        let Tree { meta, chunks } = read_tree(&self.git, &commit)?;
        let (mut last_id, mut export_seq) = (st.last_exported_id, st.export_seq);
        if let Some(chunk) = chunks.last().filter(|c| c.last > export_seq) {
            let blob = read_chunks(&self.git, std::slice::from_ref(chunk))?.concat();
            let line = blob.trim_ascii_end().rsplit(|&b| b == b'\n').next().unwrap_or_default();
            let ev: WireEvent = serde_json::from_slice(line).map_err(|e| format!("invalid chunk line: {e}"))?;
            last_id = store.conn()
                .query_row("SELECT id FROM events WHERE session_id = ?1 AND seq = ?2", params![ev.session_id, ev.seq], |r| r.get(0))
                .map_err(|e| format!("failed to locate the last published event: {e}"))?;
            export_seq = chunk.last;
        }
        let meta = meta.ok_or("published tree has no meta.json")?;
        let hash = meta_hash(&local_git(&self.git, &["cat-file", "blob", &meta], None)?);
        let events = (export_seq - st.export_seq) as usize;
        self.record(store, st, &commit, last_id, export_seq, Some(hash), 0, None)?;
        Ok(events)
    }
}

fn target_hash(url: &str) -> String {
    format!("{:016x}", fnv1a_64(display_target(url).as_bytes()))
}

fn meta_hash(meta: &[u8]) -> String {
    format!("{:016x}", fnv1a_64(meta))
}

impl State {
    fn exported(&self, store: &Store, goal: &Goal) -> Result<bool, String> {
        if self.published_oid.is_none()
            || self.meta_hash.is_none()
            || self.exported_meta_gen < goal.meta_gen
            || self.exported_label != machine_label()
        {
            return Ok(false);
        }
        let has_more = store
            .conn()
            .prepare_cached(
                "SELECT 1 FROM events WHERE id > ?1 AND id <= ?2 AND is_remote = 0
                 AND NOT EXISTS (SELECT 1 FROM remote_duplicates WHERE event_id = events.id) LIMIT 1",
            )
            .and_then(|mut s| s.exists([self.last_exported_id, goal.max_id]))
            .map_err(|e| format!("checking export cursor failed: {e}"))?;
        Ok(!has_more)
    }
}

pub(crate) fn has_pending_push(store: &Store, db_path: &Path, url: &str) -> Result<bool, String> {
    let st = load_state(store)?;
    let Some(key) = &st.project_key else { return Ok(true) };
    let goal = Goal { max_id: i64::MAX, meta_gen: st.meta_gen };
    if st.pending_oid.is_some()
        || st.last_error.is_some()
        || st.target_hash.as_deref() != Some(&target_hash(url))
        || !st.exported(store, &goal)?
    {
        return Ok(true);
    }
    let path = cache_path(&data_dir(), db_path).join(format!("refs/rem/{key}/{}", st.replica));
    Ok(!fs::read_to_string(path).is_ok_and(|oid| Some(oid.trim()) == st.published_oid.as_deref()))
}

fn reset_namespace(store: &Store, key: &str, target: &str, fork: bool) -> Result<State, String> {
    let err = |e: rusqlite::Error| format!("failed to reset sync state: {e}");
    let tx = Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate).map_err(err)?;
    tx.execute(
        "UPDATE remote_state SET project_key = ?1, target_hash = ?2,
           replica_id = CASE WHEN ?3 THEN lower(hex(randomblob(8))) ELSE replica_id END,
           published_oid = NULL, last_exported_id = 0, export_seq = 0, meta_hash = NULL,
           exported_meta_gen = 0, exported_label = NULL, pending_oid = NULL, meta_gen = MAX(meta_gen, 1) WHERE id = 1",
        params![key, target, fork],
    ).map_err(err)?;
    tx.execute_batch(
        "DELETE FROM remote_peers; DELETE FROM remote_duplicates; DELETE FROM remote_conflicts;",
    ).map_err(err)?;
    tx.commit().map_err(err)?;
    load_state(store)
}

fn load_state(store: &Store) -> Result<State, String> {
    store.conn().query_row(
        "SELECT replica_id, project_key, target_hash, published_oid, last_exported_id,
                export_seq, meta_hash, last_error, meta_gen, exported_meta_gen, exported_label, pending_oid
         FROM remote_state WHERE id = 1",
        [],
        |r| Ok(State {
            replica: r.get(0)?,
            project_key: r.get(1)?,
            target_hash: r.get(2)?,
            published_oid: r.get(3)?,
            last_exported_id: r.get(4)?,
            export_seq: r.get(5)?,
            meta_hash: r.get(6)?,
            last_error: r.get(7)?,
            meta_gen: r.get(8)?,
            exported_meta_gen: r.get(9)?,
            exported_label: r.get(10)?,
            pending_oid: r.get(11)?,
        }),
    ).map_err(|e| format!("failed to read remote state: {e}"))
}

impl WireSession {
    fn merge(&self, store: &Store, id: &str, peer: &str) -> rusqlite::Result<()> {
        let title = self.title.as_deref().map(redact_secrets_cow);
        store.conn().prepare_cached(
            "INSERT INTO sessions (session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title, machine_id, title_custom)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
             ON CONFLICT(session_id) DO UPDATE SET
                agent = CASE WHEN sessions.agent = 'remote' THEN excluded.agent ELSE sessions.agent END,
                thread_id = COALESCE(excluded.thread_id, sessions.thread_id),
                branch = CASE WHEN excluded.updated_at >= sessions.updated_at THEN COALESCE(excluded.branch, sessions.branch) ELSE COALESCE(sessions.branch, excluded.branch) END,
                git_sha = CASE WHEN excluded.updated_at >= sessions.updated_at THEN COALESCE(excluded.git_sha, sessions.git_sha) ELSE COALESCE(sessions.git_sha, excluded.git_sha) END,
                started_at = MIN(sessions.started_at, excluded.started_at),
                updated_at = MAX(sessions.updated_at, excluded.updated_at),
                title = CASE WHEN (excluded.title_custom, excluded.updated_at) >= (sessions.title_custom, sessions.updated_at)
                             THEN COALESCE(excluded.title, sessions.title) ELSE COALESCE(sessions.title, excluded.title) END,
                title_custom = MAX(sessions.title_custom, excluded.title_custom)
             WHERE sessions.machine_id = excluded.machine_id",
        )?.execute(params![
            id, self.thread_id, self.agent, self.branch, self.git_sha, self.started_at,
            self.updated_at, title.as_deref(), peer, self.title_custom && title.is_some()
        ])?;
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
        let text = EventText::new(self.tool_name.as_deref(), &self.content, self.files_touched.as_deref());
        let inserted = db.prepare_cached(
            "INSERT OR IGNORE INTO events (session_id, seq, ts, role, tool_name, payload, files_touched, is_remote)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, 1 FROM sessions WHERE session_id = ?1 AND machine_id = ?8",
        )?.execute(params![sid, self.seq, self.ts, self.role, text.tool, encode_payload(&text.content), text.files, peer])?;
        if inserted > 0 {
            return Ok(Import::Inserted);
        }
        let Some((id, remote)) = text.matching_row(db, sid, self.seq, self.ts, &self.role)? else {
            return Ok(Import::Conflict);
        };
        if !remote {
            db.prepare_cached("INSERT OR IGNORE INTO remote_duplicates(event_id) VALUES (?1)")?.execute([id])?;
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
        let placeholder = || WireSession { agent: "remote".into(), started_at: self.ts, updated_at: self.ts, ..Default::default() };
        let meta = match sessions.get(sid) {
            Some(m) => *m,
            None => {
                placeholder().merge(store, id, peer).map_err(err)?;
                sessions.insert(sid.clone(), None);
                None
            }
        };
        match self.insert(store, id, peer).map_err(err)? {
            Import::Inserted => return Ok(1),
            Import::Duplicate => return Ok(0),
            Import::Conflict => {}
        }
        let fork = format!("{sid}:peer:{peer}");
        if *id == fork {
            return Err(format!("conflicting turn in {id} at {}", self.seq));
        }
        meta.unwrap_or(&placeholder()).merge(store, &fork, peer).map_err(err)?;
        store.conn().execute(
            "INSERT INTO remote_conflicts (machine_id, session_id, local_id) VALUES (?1, ?2, ?3)",
            params![peer, sid, fork],
        ).map_err(err)?;
        let res = self.insert(store, &fork, peer).map_err(err)?;
        aliases.insert(sid.clone(), fork);
        match res {
            Import::Inserted => Ok(1),
            Import::Duplicate => Ok(0),
            Import::Conflict => Err(format!("conflicting turn from {peer} in {sid} at {}", self.seq)),
        }
    }
}

struct MmapGuard<'a>(&'a rusqlite::Connection, i64);

impl<'a> MmapGuard<'a> {
    fn new(store: &'a Store) -> Option<Self> {
        let conn = store.conn();
        let size = conn.pragma_query_value(None, "mmap_size", |r| r.get(0)).ok().filter(|&n| n != 0)?;
        conn.pragma_update(None, "mmap_size", 0).ok()?;
        Some(Self(conn, size))
    }
}

impl Drop for MmapGuard<'_> {
    fn drop(&mut self) {
        let _ = self.0.pragma_update(None, "mmap_size", self.1);
    }
}

fn pull_peer(store: &Store, sync_git: &Path, peer: &str, ref_oid: &str) -> Result<usize, String> {
    let _guard = MmapGuard::new(store);
    let err = |e: rusqlite::Error| format!("import failed: {e}");
    let (mut high, seen_meta) = store
        .conn()
        .query_row("SELECT last_event_id, meta_hash FROM remote_peers WHERE machine_id = ?1", [peer], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, Option<String>>(1)?))
        })
        .optional()
        .map_err(err)?
        .unwrap_or_default();
    let mut aliases: HashMap<String, String> = store
        .conn()
        .prepare_cached("SELECT session_id, local_id FROM remote_conflicts WHERE machine_id = ?1")
        .and_then(|mut s| s.query_map([peer], |r| Ok((r.get(0)?, r.get(1)?)))?.collect())
        .map_err(err)?;
    let Tree { meta: meta_oid, mut chunks } = read_tree(sync_git, ref_oid)?;
    let changed = meta_oid != seen_meta;
    chunks.retain(|c| c.last > high);
    let meta: Option<WireMeta> = if let Some(oid) = meta_oid.as_ref().filter(|_| changed || !chunks.is_empty()) {
        let bytes = local_git(sync_git, &["cat-file", "blob", oid], None)?;
        Some(serde_json::from_slice(&bytes).map_err(|e| format!("invalid meta.json: {e}"))?)
    } else {
        None
    };

    let (mut sessions, mut added, mut offset) = (HashMap::new(), 0, 0);
    loop {
        let (mut end, mut bytes) = (offset, 0);
        while end < chunks.len() && (end == offset || bytes + chunks[end].size <= MAX_CHUNK_BYTES) {
            bytes += chunks[end].size;
            end += 1;
        }
        let blobs = read_chunks(sync_git, &chunks[offset..end])?;
        let tx = Transaction::new_unchecked(store.conn(), TransactionBehavior::Immediate).map_err(err)?;
        if let Some(m) = meta.as_ref().filter(|_| offset == 0) {
            for s in &m.sessions {
                if changed {
                    s.merge(store, aliases.get(&s.session_id).unwrap_or(&s.session_id), peer).map_err(err)?;
                }
                sessions.insert(s.session_id.clone(), Some(s));
            }
            if changed {
                let mut stmt = tx.prepare_cached(
                    "INSERT OR IGNORE INTO adopted_threads (thread_id, origin_root, is_remote) VALUES (?1, ?2, 1)",
                ).map_err(err)?;
                for (tid, root) in &m.adopted {
                    stmt.execute([tid, root]).map_err(err)?;
                }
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
                label = COALESCE(excluded.label, label), last_event_id = excluded.last_event_id,
                meta_hash = COALESCE(excluded.meta_hash, meta_hash), ref_oid = excluded.ref_oid,
                synced_at = excluded.synced_at",
            params![peer, meta.as_ref().and_then(|m| m.label.as_ref()), high, meta_oid.as_ref().filter(|_| done), done.then_some(ref_oid), now_ms()],
        ).map_err(err)?;
        tx.commit().map_err(err)?;
        if done {
            return Ok(added);
        }
        offset = end;
    }
}

struct Export {
    meta_gen: i64,
    label: Option<String>,
    /// Bytes and hash, or `None` when nothing changed since the last export.
    meta: Option<(Vec<u8>, String)>,
    chunks: Vec<Chunk>,
    last_id: i64,
    export_seq: i64,
}

fn redacted(s: String) -> String {
    match redact_secrets_cow(&s) {
        Cow::Borrowed(_) => s,
        Cow::Owned(clean) => clean,
    }
}

fn export_meta(tx: &Transaction, label: Option<String>) -> Result<(Vec<u8>, String), String> {
    let err = |e: rusqlite::Error| format!("export query failed: {e}");
    let sessions = tx.prepare_cached(
        "SELECT session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title, title_custom
         FROM sessions WHERE machine_id IS NULL AND (session_id NOT GLOB '*:local:????????'
             OR EXISTS (SELECT 1 FROM events WHERE events.session_id = sessions.session_id))
         ORDER BY session_id",
    ).and_then(|mut s| s.query_map([], |r| Ok(WireSession {
        session_id: r.get(0)?,
        thread_id: r.get(1)?,
        agent: r.get(2)?,
        branch: r.get(3)?,
        git_sha: r.get(4)?,
        started_at: r.get(5)?,
        updated_at: r.get(6)?,
        title: r.get::<_, Option<String>>(7)?.map(redacted),
        title_custom: r.get(8)?,
    }))?.collect::<rusqlite::Result<_>>()).map_err(err)?;
    let adopted = tx.prepare_cached(
        "SELECT thread_id, origin_root FROM adopted_threads WHERE is_remote = 0 ORDER BY thread_id",
    ).and_then(|mut s| s.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()).map_err(err)?;
    let meta = serde_json::to_vec(&WireMeta { label, sessions, adopted }).map_err(|e| e.to_string())?;
    let hash = meta_hash(&meta);
    Ok((meta, hash))
}

/// Writes the next `MAX_PUSH_CHUNKS` chunks of unpublished events up to `max_id`, plus meta.json if it may have changed.
fn prepare_export(store: &Store, dir: &Path, st: &State, max_id: i64) -> Result<Export, String> {
    let err = |e: rusqlite::Error| format!("export query failed: {e}");
    let _guard = MmapGuard::new(store);
    let tx = store.conn().unchecked_transaction().map_err(err)?;
    let meta_gen: i64 = tx.query_row("SELECT meta_gen FROM remote_state WHERE id = 1", [], |r| r.get(0)).map_err(err)?;
    let label = machine_label();
    let fresh = st.meta_hash.is_some() && st.exported_meta_gen == meta_gen && st.exported_label == label;
    let meta = if fresh { None } else { Some(export_meta(&tx, label.clone())?) };
    let mut stmt = tx.prepare_cached(
        "SELECT id, session_id, seq, ts, role, tool_name, content, files_touched
         FROM events WHERE id > ?1 AND id <= ?2 AND is_remote = 0
           AND NOT EXISTS (SELECT 1 FROM remote_duplicates WHERE event_id = events.id)
         ORDER BY id",
    ).map_err(err)?;
    let mut seq = st.export_seq;
    let rows = stmt.query_map([st.last_exported_id, max_id], |r| {
        seq += 1;
        Ok((r.get::<_, i64>(0)?, WireEvent {
            wire_seq: seq,
            session_id: r.get(1)?,
            seq: r.get(2)?,
            ts: r.get(3)?,
            role: r.get(4)?,
            tool_name: r.get::<_, Option<String>>(5)?.map(redacted),
            content: redacted(r.get(6)?),
            files_touched: r.get::<_, Option<String>>(7)?.map(redacted),
        }))
    }).map_err(err)?;
    let (mut chunks, mut buf) = (Vec::new(), Vec::new());
    let (mut first, mut last_id, mut export_seq) = (st.export_seq + 1, st.last_exported_id, st.export_seq);
    for row in rows {
        let (id, ev) = row.map_err(err)?;
        (last_id, export_seq) = (id, ev.wire_seq);
        serde_json::to_writer(&mut buf, &ev).map_err(|e| e.to_string())?;
        buf.push(b'\n');
        if buf.len() >= MAX_CHUNK_BYTES {
            chunks.push(Chunk::write(dir, first, ev.wire_seq, &buf)?);
            buf.clear();
            first = ev.wire_seq + 1;
            if chunks.len() == MAX_PUSH_CHUNKS {
                break;
            }
        }
    }
    if !buf.is_empty() {
        chunks.push(Chunk::write(dir, first, export_seq, &buf)?);
    }
    Ok(Export { meta_gen, label, meta, chunks, last_id, export_seq })
}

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
        if j - i >= 2 {
            let merged = read_chunks(sync_git, &chunks[i..j])?.concat();
            let c = Chunk::write(sync_git, chunks[i].first, chunks[j - 1].last, &merged)?;
            chunks.splice(i..j, [c]);
            break;
        }
    }
    Ok(())
}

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

#[derive(Default)]
struct Tree {
    meta: Option<String>,
    chunks: Vec<Chunk>,
}

fn read_tree(dir: &Path, commit: &str) -> Result<Tree, String> {
    let out = local_git(dir, &["ls-tree", "-r", "-l", "-z", commit], None)?;
    let mut tree = Tree::default();
    for rec in out.split(|&b| b == 0).filter(|r| !r.is_empty()) {
        let rec = std::str::from_utf8(rec).map_err(|_| "invalid Git tree entry")?;
        let (header, name) = rec.split_once('\t').ok_or("missing tree entry name")?;
        let mut fields = header.split_whitespace().skip(2);
        let oid = fields.next().ok_or("missing object id")?.to_owned();
        if name == "meta.json" {
            tree.meta = Some(oid);
        } else if let Some(range) = name.strip_prefix("chunks/").and_then(|n| n.strip_suffix(".jsonl")) {
            let (a, b) = range.split_once('-').ok_or("invalid chunk name")?;
            let first = a.parse().map_err(|_| "invalid chunk start")?;
            let last = b.parse().map_err(|_| "invalid chunk end")?;
            let size = fields.next().and_then(|s| s.parse().ok()).ok_or("invalid chunk size")?;
            tree.chunks.push(Chunk { first, last, oid, size });
        }
    }
    tree.chunks.sort_unstable_by_key(|c| c.first);
    Ok(tree)
}

fn read_chunks(dir: &Path, chunks: &[Chunk]) -> Result<Vec<Vec<u8>>, String> {
    match chunks {
        [] => return Ok(Vec::new()),
        [c] => return local_git(dir, &["cat-file", "blob", &c.oid], None).map(|b| vec![b]),
        _ => {}
    }
    let input: String = chunks.iter().map(|c| format!("{}\n", c.oid)).collect();
    let out = local_git(dir, &["cat-file", "--batch"], Some(input.as_bytes()))?;
    let (mut rest, mut blobs) = (out.as_slice(), Vec::with_capacity(chunks.len()));
    for c in chunks {
        let header = format!("{} blob {}\n", c.oid, c.size);
        let body = rest.strip_prefix(header.as_bytes()).ok_or_else(|| format!("missing object {}", c.oid))?;
        let (blob, tail) = body.split_at_checked(c.size).ok_or("truncated cat-file output")?;
        blobs.push(blob.to_vec());
        rest = tail.strip_prefix(b"\n").ok_or("truncated cat-file output")?;
    }
    Ok(blobs)
}

fn rev_parse(sync_git: &Path, refname: &str) -> Option<String> {
    fs::read_to_string(sync_git.join(refname))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| s.len() == 40)
        .or_else(|| git_line(sync_git, &["rev-parse", "--verify", "-q", refname], None).ok())
}

fn has_object(dir: &Path, oid: &str) -> Result<bool, String> {
    git_line(dir, &["cat-file", "--batch-check"], Some(oid.as_bytes())).map(|s| !s.ends_with(" missing"))
}

fn hash_object(dir: &Path, bytes: &[u8]) -> Result<String, String> {
    git_line(dir, &["hash-object", "-w", "--stdin"], Some(bytes))
}

fn local_git(dir: &Path, args: &[&str], input: Option<&[u8]>) -> Result<Vec<u8>, String> {
    git(dir, args, input, LOCAL_TIMEOUT, None)
}

fn git_line(dir: &Path, args: &[&str], input: Option<&[u8]>) -> Result<String, String> {
    local_git(dir, args, input).map(|o| String::from_utf8_lossy(&o).trim().into())
}

fn git(git_dir: &Path, args: &[&str], input: Option<&[u8]>, timeout: Duration, ssh: Option<&str>) -> Result<Vec<u8>, String> {
    let action = args[0];
    if timeout.is_zero() || shutdown_due() {
        return Err(format!("git {action} timed out"));
    }
    let mut cmd = git_for_dir(git_dir);
    cmd.args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GCM_INTERACTIVE", "never")
        .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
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
        if let (Some(bytes), Some(mut w)) = (input, stdin) {
            s.spawn(move || w.write_all(bytes));
        }
        let out = s.spawn(move || drain(stdout));
        let err = s.spawn(move || drain(stderr));
        let (deadline, mut nap) = (Instant::now() + timeout, Duration::from_micros(200));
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
            Some(st) if err.is_empty() || url.is_some_and(|u| display_target(u) != u) => Err(format!("git {action} failed ({st})")),
            Some(_) => Err(format!("git {action} failed: {}", redact_secrets_cow(String::from_utf8_lossy(&err).trim()))),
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
