mod transcript;
pub(crate) use transcript::Transcript;

use crate::project::ProjectContext;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::limits::Limit;
use rusqlite::{
    params, types::ValueRef, Connection, OpenFlags, OptionalExtension, Transaction,
    TransactionBehavior,
};
use serde::Serialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_EVENT_CHARS: usize = 32_768;
pub const RESPONSE_BUDGET: usize = 256 * 1024;
// Space for row_count/rows/truncated or next_start/truncated (including delimiters).
pub const RESPONSE_RESERVE: usize = 64;
const DEFAULT_READ_EVENTS: i64 = 21;
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const SCHEMA_VERSION: i64 = 9;

pub(crate) fn native_session_id(id: &str) -> &str {
    id.rsplit_once(":local:")
        .filter(|(_, suffix)| suffix.len() == 8 && suffix.bytes().all(|b| b.is_ascii_hexdigit()))
        .map_or(id, |(native, _)| native)
}

pub fn is_manual_session_id(session_id: &str) -> bool {
    session_id.starts_with("rem~")
}

pub(crate) fn escape_manual_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '%' => out.push_str("%25"),
            ':' => out.push_str("%3A"),
            '~' => out.push_str("%7E"),
            _ => out.push(ch),
        }
    }
    out
}

pub(crate) fn unescape_manual_component(s: &str) -> Option<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        out.push(match ch {
            ':' | '~' => return None,
            '%' => match (chars.next()?, chars.next()?) {
                ('2', '5') => '%',
                ('3', 'A') => ':',
                ('7', 'E') => '~',
                _ => return None,
            },
            _ => ch,
        });
    }
    (!out.is_empty()).then_some(out)
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Open another app's SQLite db without creating or changing any file next to it.
/// With no `-wal` file every page is in the main file, so `immutable` reads it with no locks or
/// sidecars (a plain read-only open would create `-wal`/`-shm` in the other app's folder). While
/// the app has the db open, its `-wal`/`-shm` exist and a normal read-only open shares them.
pub(crate) fn open_foreign(path: &Path) -> Option<Connection> {
    let wal_exists = Path::new(&format!("{}-wal", path.display())).exists();
    let p = path
        .to_string_lossy()
        .replace('%', "%25")
        .replace('?', "%3f")
        .replace('#', "%23");
    let mode = if wal_exists { "mode=ro" } else { "immutable=1" };
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
        | OpenFlags::SQLITE_OPEN_URI
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let c = Connection::open_with_flags(format!("file:{p}?{mode}"), flags).ok()?;
    c.busy_timeout(Duration::from_millis(500)).ok()?;
    c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))
        .ok()?;
    Some(c)
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct Cursor {
    pub offset: u64,
    pub mtime: i64,
    pub seq: i64,
    // Optional hints. SQLite owns the offset, modification time and sequence.
    pub codex_id_hash: Option<u64>,
    pub fingerprint: Option<u64>,
}

pub struct Store {
    conn: Connection,
    db_path: PathBuf,
    ro_conn: Option<Connection>,
    pub(crate) cursor_cache: Option<((i64, u64), HashMap<String, Cursor>)>,
    pub(crate) last_t3_sync: Option<crate::t3::T3Cache>,
}

#[derive(Debug)]
pub(crate) enum AppendError {
    Conflict(String),
    Storage(String),
}

impl From<rusqlite::Error> for AppendError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage(error.to_string())
    }
}

impl From<String> for AppendError {
    fn from(message: String) -> Self {
        Self::Storage(message)
    }
}

impl From<AppendError> for String {
    fn from(error: AppendError) -> Self {
        match error {
            AppendError::Conflict(message) | AppendError::Storage(message) => message,
        }
    }
}

/// Local ingestion and peer imports must compare the same values they write.
pub(crate) struct EventText<'a> {
    pub tool: Option<Cow<'a, str>>,
    pub content: Cow<'a, str>,
    pub files: Option<Cow<'a, str>>,
}

impl<'a> EventText<'a> {
    pub fn new(tool: Option<&'a str>, content: &'a str, files: Option<&'a str>) -> Self {
        Self {
            tool: tool.map(redact_secrets_cow),
            content: sanitize_content_cow(content),
            files: files.map(redact_secrets_cow),
        }
    }

    pub fn matching_row(
        &self,
        db: &Connection,
        sid: &str,
        seq: i64,
        ts: i64,
        role: &str,
    ) -> rusqlite::Result<Option<(i64, bool)>> {
        let mut stmt = db.prepare_cached(
            "SELECT id, is_remote, ts, tool_name, files_touched FROM events
             WHERE session_id = ?1 AND seq = ?2 AND role = ?3 AND content = ?4",
        )?;
        let mut rows = stmt.query(params![sid, seq, role, self.content])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        // Manual turns have a real append time, including notes in pre-v7 provider sessions.
        let manual = is_manual_session_id(sid) || matches!(role, "handoff" | "decision" | "note");
        Ok(self
            .matches(row, Some(ts), !manual)?
            .then_some((row.get(0)?, row.get(1)?)))
    }

    // The SQL lookup checks role and content. Provider timestamps identify distinct
    // local turns, but a replay's fallback file mtime is not an event timestamp.
    fn matches(
        &self,
        row: &rusqlite::Row,
        ts: Option<i64>,
        allow_mtime_difference: bool,
    ) -> rusqlite::Result<bool> {
        // Older databases stored raw tool names and paths. Compare them in
        // memory so the original append-only rows remain untouched.
        let matches = |index, field: Option<&str>| -> rusqlite::Result<bool> {
            let old = row.get::<_, Option<String>>(index)?;
            Ok(old.as_deref() == field
                || old.as_deref().map(redact_secrets_cow).as_deref() == field)
        };
        let at = row.get::<_, i64>(2)?;
        if ts.is_some_and(|t| t != at) && (!allow_mtime_difference || self.lossy()) {
            return Ok(false);
        }
        Ok(matches(3, self.tool.as_deref())? && matches(4, self.files.as_deref())?)
    }

    fn lossy(&self) -> bool {
        [
            Some(self.content.as_ref()),
            self.tool.as_deref(),
            self.files.as_deref(),
        ]
        .into_iter()
        .flatten()
        .any(|s| s.contains("[REDACTED]") || s.contains("[PRIVATE KEY REDACTED]"))
    }
}

#[derive(Debug, Serialize)]
pub struct SessionSummary {
    pub session_id: String,
    pub thread_id: Option<String>,
    pub agent: String,
    pub branch: Option<String>,
    pub git_sha: Option<String>,
    pub started_at: i64,
    pub updated_at: i64,
    pub title: Option<String>,
    pub event_count: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct SearchHit {
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    pub seq: i64,
    pub ts: i64,
    pub agent: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files_touched: Option<String>,
    pub snippet: String,
    pub score: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct EventRecord {
    pub id: i64,
    pub session_id: String,
    pub seq: i64,
    pub ts: i64,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_name: Option<String>,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub files_touched: Option<String>,
}

pub struct ReadOptions {
    /// Cap all roles in bytes. Zero disables the cap. None caps only tool events.
    pub max_chars_per_event: Option<usize>,
    /// Serialized event bytes including commas, excluding brackets and metadata.
    pub max_bytes: Option<usize>,
}

impl ReadOptions {
    pub fn capped(cap: usize) -> Self {
        Self {
            max_chars_per_event: Some(cap),
            max_bytes: None,
        }
    }
}

#[derive(Debug, Default)]
pub struct ReadPage {
    pub events: Vec<EventRecord>,
    pub next_start: Option<i64>,
    pub truncated: bool,
}

#[derive(Debug, Default, Serialize)]
pub struct QueryResult {
    pub rows: Vec<Value>,
    pub truncated: bool,
}

#[derive(Debug, Serialize)]
pub struct DbStats {
    pub sessions: i64,
    pub events: i64,
    pub cursors: i64,
}

macro_rules! parent_and_origin {
    () => {
        " LEFT JOIN sessions p ON p.session_id = substr(s.session_id, 1, NULLIF(instr(s.session_id, ':subagent:'), 0) - 1)
             AND s.session_id GLOB '*:subagent:*' AND p.machine_id IS s.machine_id
             AND instr(s.session_id, ':peer:') = 0 AND instr(s.session_id, ':local:') = 0
          LEFT JOIN adopted_threads a ON a.thread_id = COALESCE(s.thread_id, p.thread_id) "
    };
}

macro_rules! fts_matches {
    () => {
        " FROM events_fts
          JOIN events e INDEXED BY idx_events_rank ON e.id = events_fts.rowid
          WHERE events_fts MATCH ?1
            AND (?2 IS NULL OR e.role = ?2)
            AND (?2 IS NOT NULL OR NOT e.is_echo)
            AND (?3 IS NULL OR COALESCE(e.files_touched, '') LIKE ?3)
            AND (?4 IS NULL OR e.ts >= ?4)
            AND (?5 IS NULL OR (e.session_id <> ?5 AND e.session_id NOT IN (
                SELECT session_id FROM sessions
                WHERE machine_id IS NULL
                  AND session_id BETWEEN ?5 || ':local:00000000' AND ?5 || ':local:ffffffff'
                  AND length(session_id) = length(?5) + length(':local:00000000')
                  AND substr(session_id, -8) NOT GLOB '*[^0-9a-fA-F]*'
            ))) "
    };
}

const HAS_MATCH: &str = concat!("SELECT EXISTS(SELECT 1", fts_matches!(), ")");

macro_rules! ranked_search {
    ($top:literal, $snippet:literal, $join:literal) => {
        concat!(
            $top,
            " bm25(events_fts, 1.0, 1.5) * CASE
                WHEN e.role IN ('decision', 'handoff', 'note') THEN 3.0
                WHEN e.role IN ('user', 'assistant') THEN 1.3
                ELSE 0.65 END AS score",
            fts_matches!(),
            "AND (?6 IS NULL OR EXISTS (
                SELECT 1 FROM sessions s",
            parent_and_origin!(),
            "WHERE s.session_id = e.session_id AND s.branch = ?6 AND a.origin_root IS NULL
            ))
            ORDER BY score, e.ts DESC, e.id ASC LIMIT ?7
            )
            SELECT e.session_id, s.thread_id, e.seq, e.ts, s.agent, s.branch, e.role, e.tool_name, e.files_touched, ",
            $snippet,
            ", top.score, a.origin_root, COALESCE(s.title, p.title) FROM top ",
            $join,
            " JOIN events e ON e.id = top.id
              JOIN sessions s ON s.session_id = e.session_id",
            parent_and_origin!(),
            "ORDER BY top.score, e.ts DESC, top.id ASC"
        )
    };
}

// Rank from the index alone, then fetch snippets by winning rowid.
const SEARCH: &str = ranked_search!(
    "WITH top AS MATERIALIZED (SELECT e.id,",
    "snippet(events_fts, 0, '[', ']', '...', 28)",
    "CROSS JOIN events_fts ON events_fts.rowid = top.id AND events_fts MATCH ?1"
);

// Repeating MATCH for every winner is costly for prefixes and large pages.
// Let SQLite run top as a coroutine so LIMIT can reject rows before snippet().
const SINGLE_PASS_SEARCH: &str = ranked_search!(
    "WITH top AS (SELECT e.id, snippet(events_fts, 0, '[', ']', '...', 28) AS snip,",
    "top.snip",
    ""
);

fn search_sql(query: &str, limit: i64) -> &'static str {
    if limit > 25 || query.split('"').step_by(2).any(|s| s.contains('*')) {
        SINGLE_PASS_SEARCH
    } else {
        SEARCH
    }
}

const READ_THREAD: &str = "SELECT e.id, e.session_id, e.seq, e.ts
    FROM events e
    JOIN sessions s ON s.session_id = e.session_id
    WHERE s.thread_id = ?1
      AND (?4 IS NULL OR instr(?4, ',' || e.role || ',') > 0)
    ORDER BY e.ts ASC, e.session_id ASC, e.seq ASC
    LIMIT ?2 OFFSET ?3";

impl Store {
    #[cfg(test)]
    pub(crate) fn in_memory() -> Self {
        Self::open(Path::new(":memory:")).unwrap()
    }

    #[cfg(test)]
    pub(crate) fn seed_session(&self, sid: &str, thread: Option<&str>, agent: &str, ts: i64) {
        self.upsert_session(sid, thread, agent, None, None, ts, None, false)
            .unwrap();
    }

    pub fn open(db_path: &Path) -> Result<Self, String> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create db dir {}: {e}", parent.display()))?;
        }
        Self::open_with_flags(db_path, OpenFlags::default())
    }

    fn open_with_flags(db_path: &Path, flags: OpenFlags) -> Result<Self, String> {
        let conn = Connection::open_with_flags(db_path, flags)
            .map_err(|e| format!("failed to open sqlite db {}: {e}", db_path.display()))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;
             PRAGMA temp_store = MEMORY;
             PRAGMA mmap_size = 268435456;
             PRAGMA cache_size = -16000;",
        )
        .map_err(|e| format!("failed to configure pragmas: {e}"))?;

        let store = Self {
            conn,
            db_path: db_path.to_path_buf(),
            ro_conn: None,
            cursor_cache: None,
            last_t3_sync: None,
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn path(&self) -> &Path {
        &self.db_path
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub(crate) fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    fn init_schema(&self) -> Result<(), String> {
        const POSITION_INDEX: &str =
            "CREATE INDEX IF NOT EXISTS idx_transcript_position ON transcript_events(file_id, position, part)";
        let ver: i64 = self
            .conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|e| format!("failed to read schema version: {e}"))?;
        // The first v7 build indexed only the pre-ordinal links.
        if ver == 7
            && self
                .conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_index_list('transcript_events')
                           WHERE name = 'idx_transcript_position' AND partial)",
                    [],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(|e| e.to_string())?
        {
            self.conn
                .execute_batch(&format!(
                "BEGIN IMMEDIATE; DROP INDEX idx_transcript_position; {POSITION_INDEX}; COMMIT;"
            ))
                .map_err(|e| format!("upgrading transcript position index failed: {e}"))?;
        }
        if ver >= SCHEMA_VERSION {
            return Ok(());
        }

        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(|e| format!("failed to start schema migration: {e}"))?;
        // A concurrent opener may have finished the upgrade while we waited for the lock.
        let ver: i64 = tx
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|e| e.to_string())?;
        if ver >= SCHEMA_VERSION {
            return Ok(());
        }
        let snapshot: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='legacy_cursors')",
            [], |r| r.get(0),
        ).map_err(|e| e.to_string())?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS sessions (
                    session_id   TEXT PRIMARY KEY,
                    thread_id    TEXT,
                    agent        TEXT NOT NULL,
                    branch       TEXT,
                    git_sha      TEXT,
                    started_at   INTEGER NOT NULL,
                    updated_at   INTEGER NOT NULL,
                    title        TEXT,
                    machine_id   TEXT,
                    title_custom INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS events (
                    id            INTEGER PRIMARY KEY AUTOINCREMENT,
                    session_id    TEXT NOT NULL REFERENCES sessions(session_id),
                    seq           INTEGER NOT NULL,
                    ts            INTEGER NOT NULL,
                    role          TEXT NOT NULL,
                    tool_name     TEXT,
                    content       TEXT NOT NULL,
                    files_touched TEXT,
                    is_remote     INTEGER NOT NULL DEFAULT 0,
                    UNIQUE(session_id, seq)
                );

                CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts DESC);
                CREATE INDEX IF NOT EXISTS idx_events_role ON events(role);
                CREATE INDEX IF NOT EXISTS idx_sessions_updated_at ON sessions(updated_at DESC);

                CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5(
                    content,
                    files_touched,
                    content='events',
                    content_rowid='id',
                    tokenize='porter unicode61'
                );

                CREATE TRIGGER IF NOT EXISTS events_ai AFTER INSERT ON events BEGIN
                    INSERT INTO events_fts(rowid, content, files_touched)
                    VALUES (new.id, new.content, COALESCE(new.files_touched, ''));
                END;

                CREATE TRIGGER IF NOT EXISTS events_ad AFTER DELETE ON events BEGIN
                    INSERT INTO events_fts(events_fts, rowid, content, files_touched)
                    VALUES ('delete', old.id, old.content, COALESCE(old.files_touched, ''));
                END;

                CREATE TRIGGER IF NOT EXISTS events_au AFTER UPDATE ON events BEGIN
                    INSERT INTO events_fts(events_fts, rowid, content, files_touched)
                    VALUES ('delete', old.id, old.content, COALESCE(old.files_touched, ''));
                    INSERT INTO events_fts(rowid, content, files_touched)
                    VALUES (new.id, new.content, COALESCE(new.files_touched, ''));
                END;

                CREATE TABLE IF NOT EXISTS ingest_cursors (
                    file_path   TEXT PRIMARY KEY,
                    byte_offset INTEGER NOT NULL,
                    mtime_ms    INTEGER NOT NULL,
                    next_seq    INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS transcript_files (
                    id INTEGER PRIMARY KEY,
                    path TEXT NOT NULL UNIQUE
                );

                CREATE TABLE IF NOT EXISTS legacy_cursors (
                    file_path TEXT PRIMARY KEY,
                    next_seq INTEGER NOT NULL
                ) WITHOUT ROWID;

                CREATE TABLE IF NOT EXISTS transcript_events (
                    event_id INTEGER PRIMARY KEY REFERENCES events(id),
                    file_id INTEGER NOT NULL REFERENCES transcript_files(id),
                    position INTEGER NOT NULL,
                    ordinal INTEGER,
                    part INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS manual_links (
                    provider_id TEXT PRIMARY KEY,
                    manual_id TEXT NOT NULL UNIQUE REFERENCES sessions(session_id)
                );

                CREATE TABLE IF NOT EXISTS adopted_threads (
                    thread_id   TEXT PRIMARY KEY,
                    origin_root TEXT NOT NULL,
                    is_remote   INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS db_meta (
                    key   TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS remote_state (
                    id               INTEGER PRIMARY KEY CHECK (id = 1),
                    replica_id       TEXT,
                    legacy_suffix    TEXT,
                    project_key      TEXT,
                    target_hash      TEXT,
                    published_oid    TEXT,
                    last_exported_id INTEGER NOT NULL DEFAULT 0,
                    export_seq       INTEGER NOT NULL DEFAULT 0,
                    meta_hash        TEXT,
                    meta_gen         INTEGER NOT NULL DEFAULT 1,
                    exported_meta_gen INTEGER NOT NULL DEFAULT 0,
                    exported_label   TEXT,
                    last_error       TEXT
                );

                INSERT OR IGNORE INTO remote_state (id) VALUES (1);

                CREATE TABLE IF NOT EXISTS remote_duplicates (
                    event_id INTEGER PRIMARY KEY REFERENCES events(id)
                );

                CREATE TABLE IF NOT EXISTS remote_conflicts (
                    machine_id TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    local_id   TEXT NOT NULL REFERENCES sessions(session_id),
                    PRIMARY KEY(machine_id, session_id)
                );

                CREATE TABLE IF NOT EXISTS remote_peers (
                    machine_id    TEXT PRIMARY KEY,
                    label         TEXT,
                    last_event_id INTEGER NOT NULL DEFAULT 0,
                    meta_hash     TEXT,
                    ref_oid       TEXT,
                    synced_at     INTEGER NOT NULL DEFAULT 0
                );",
        )
        .map_err(|e| format!("failed to initialize schema: {e}"))?;

        // Antigravity arguments may be truncated. Codex wraps calls in exec and escapes
        // results, so match the first sorted JSON key after stripping wrapper punctuation.
        let args = "substr(content, length('call_mcp_tool:') + 1)";
        let prefix = r#"replace(replace(replace(replace(substr(content, 1, 160),
                            '\', ''), '"', ''), ' ', ''), char(10), '')"#;
        // Changing this expression requires a schema bump, dropping idx_events_rank and recreating is_echo.
        let echo = format!(
            "INTEGER GENERATED ALWAYS AS (CASE role
                WHEN 'tool_call' THEN CASE WHEN tool_name = 'call_mcp_tool' THEN
                    CASE WHEN json_valid({args}) THEN
                        json_extract({args}, '$.ServerName') IS 'rem'
                        AND COALESCE(json_extract({args}, '$.ToolName'), '') GLOB 'memory_*'
                    ELSE 0 END
                ELSE (COALESCE(tool_name, '') || ' ' || substr(content, 1, 200))
                    GLOB '*mcp_*rem_*memory_*' END
                WHEN 'tool_result' THEN
                    {prefix} GLOB '*{{canonical_root:*' OR {prefix} GLOB '*{{db_path:*'
                    OR {prefix} GLOB '*{{end_seq:*' OR {prefix} GLOB '*{{row_count:*'
                ELSE 0 END) VIRTUAL"
        );
        // The initial v4 schema had no replica_id. Check columns inside the migration
        // transaction so simultaneous opens and interrupted upgrades are safe.
        for (table, column, ty) in [
            ("sessions", "thread_id", "TEXT"),
            ("sessions", "machine_id", "TEXT"),
            ("sessions", "title_custom", "INTEGER NOT NULL DEFAULT 0"),
            ("transcript_events", "ordinal", "INTEGER"),
            ("events", "is_remote", "INTEGER NOT NULL DEFAULT 0"),
            ("events", "is_echo", echo.as_str()),
            ("adopted_threads", "is_remote", "INTEGER NOT NULL DEFAULT 0"),
            ("remote_state", "replica_id", "TEXT"),
            ("remote_state", "legacy_suffix", "TEXT"),
            ("remote_state", "target_hash", "TEXT"),
            ("remote_state", "published_oid", "TEXT"),
            ("remote_state", "meta_gen", "INTEGER NOT NULL DEFAULT 1"),
            (
                "remote_state",
                "exported_meta_gen",
                "INTEGER NOT NULL DEFAULT 0",
            ),
            ("remote_state", "exported_label", "TEXT"),
        ] {
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_xinfo(?1) WHERE name = ?2 COLLATE NOCASE)",
                [table, column], |r| r.get(0),
            ).map_err(|e| e.to_string())?;
            if !exists {
                tx.execute(&format!("ALTER TABLE {table} ADD COLUMN {column} {ty}"), [])
                    .map_err(|e| format!("failed to migrate {table}.{column}: {e}"))?;
                // Before v6, local and synced adoptions were indistinguishable.
                // Where peers existed, let local T3 reconfirm the links before following them.
                if table == "adopted_threads" {
                    tx.execute("UPDATE adopted_threads SET is_remote = 1 WHERE EXISTS (SELECT 1 FROM remote_peers)", [])
                        .map_err(|e| format!("failed to migrate adopted threads: {e}"))?;
                }
            }
        }
        if ver < 6 {
            // Only pre-v6 errors could contain credentials from the Git command line.
            tx.execute_batch(
                "UPDATE remote_state SET replica_id = COALESCE(replica_id, lower(hex(randomblob(8)))),
                                         last_error = NULL WHERE id = 1;
                 UPDATE remote_state SET legacy_suffix = substr(replica_id, 1, 8) WHERE legacy_suffix IS NULL;",
            ).map_err(|e| format!("failed to migrate remote state: {e}"))?;
        }
        tx.execute_batch(&format!(
            "DROP INDEX IF EXISTS idx_events_session_seq;
             CREATE INDEX IF NOT EXISTS idx_events_rank ON events(id, role, ts, session_id, is_echo, files_touched);
             CREATE INDEX IF NOT EXISTS idx_events_thread ON events(session_id, ts, seq, role);
             CREATE INDEX IF NOT EXISTS idx_sessions_thread ON sessions(thread_id);
             {POSITION_INDEX};
             CREATE INDEX IF NOT EXISTS idx_transcript_ordinal ON transcript_events(file_id, ordinal, part);"
        )).map_err(|e| e.to_string())?;
        // Only inferred owners follow a provider. T3 also corrects local forks
        // when the native session belongs to a peer.
        for (name, action) in [("insert", "INSERT"), ("update", "UPDATE OF thread_id")] {
            tx.execute_batch(&format!(
                "DROP TRIGGER IF EXISTS link_manual_{name};
                 CREATE TRIGGER link_manual_{name} AFTER {action} ON sessions
                 WHEN NEW.thread_id IS NOT NULL AND NEW.session_id NOT GLOB 'rem~*'
                      AND NEW.machine_id IS NULL
                 BEGIN
                    UPDATE sessions SET thread_id = NEW.thread_id
                    WHERE session_id IN (
                        SELECT manual_id FROM manual_links WHERE provider_id = NEW.session_id
                        OR (NEW.session_id GLOB '*:local:????????'
                            AND provider_id = substr(NEW.session_id, 1, length(NEW.session_id) - 15))
                    ) AND machine_id IS NULL AND thread_id IS NOT NEW.thread_id;
                 END;"
            )).map_err(|e| format!("creating manual link trigger failed: {e}"))?;
        }
        // Mirror the local rows and fields selected by remote::metadata.
        for (name, action) in [
            ("sessions_ai", "INSERT ON sessions WHEN NEW.machine_id IS NULL"),
            ("sessions_au", "UPDATE ON sessions
                WHEN (OLD.machine_id IS NULL OR NEW.machine_id IS NULL)
                AND (OLD.session_id IS NOT NEW.session_id OR OLD.thread_id IS NOT NEW.thread_id
                  OR OLD.agent IS NOT NEW.agent OR OLD.branch IS NOT NEW.branch
                  OR OLD.git_sha IS NOT NEW.git_sha OR OLD.started_at IS NOT NEW.started_at
                  OR OLD.updated_at IS NOT NEW.updated_at OR OLD.title IS NOT NEW.title
                  OR OLD.title_custom IS NOT NEW.title_custom OR OLD.machine_id IS NOT NEW.machine_id)"),
            ("sessions_ad", "DELETE ON sessions WHEN OLD.machine_id IS NULL"),
            ("adopted_ai", "INSERT ON adopted_threads WHEN NEW.is_remote = 0"),
            ("adopted_au", "UPDATE ON adopted_threads
                WHEN (OLD.is_remote = 0 OR NEW.is_remote = 0)
                AND (OLD.thread_id IS NOT NEW.thread_id OR OLD.origin_root IS NOT NEW.origin_root
                  OR OLD.is_remote IS NOT NEW.is_remote)"),
            ("adopted_ad", "DELETE ON adopted_threads WHEN OLD.is_remote = 0"),
            ("local_fork_events_ai", "INSERT ON events WHEN NEW.session_id GLOB '*:local:????????'"),
        ] {
            tx.execute_batch(&format!(
                "DROP TRIGGER IF EXISTS remote_meta_{name};
                 CREATE TRIGGER remote_meta_{name} AFTER {action}
                 BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;"
            )).map_err(|e| format!("creating remote metadata trigger failed: {e}"))?;
        }
        if ver > 0 && !snapshot {
            // Snapshot once, before any live cursor can advance or be reset.
            tx.execute(
                "INSERT INTO legacy_cursors SELECT file_path, MAX(next_seq, 0) FROM ingest_cursors",
                [],
            )
            .map_err(|e| format!("saving legacy cursors failed: {e}"))?;
            self.link_unowned_notes()?;
        }
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)
            .and_then(|_| tx.commit())
            .map_err(|e| format!("failed to finish schema migration: {e}"))
    }

    pub fn load_all_cursors(&self) -> rusqlite::Result<HashMap<String, Cursor>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT file_path, byte_offset, mtime_ms, next_seq FROM ingest_cursors",
        )?;
        let rows = stmt.query_map([], |r| {
            let cursor = Cursor {
                offset: r.get(1)?,
                mtime: r.get(2)?,
                seq: r.get(3)?,
                ..Cursor::default()
            };
            Ok((r.get(0)?, cursor))
        })?;
        rows.collect()
    }

    pub fn query_read_only(&mut self, sql: &str, max_rows: usize) -> Result<QueryResult, String> {
        let conn = match &self.ro_conn {
            Some(conn) => conn,
            None => self.ro_conn.insert(open_read_only_conn(&self.db_path)?),
        };
        exec_read_only_query(conn, sql, max_rows)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn upsert_session(
        &self,
        session_id: &str,
        thread_id: Option<&str>,
        agent: &str,
        branch: Option<&str>,
        git_sha: Option<&str>,
        ts: i64,
        title: Option<&str>,
        overwrite_title: bool,
    ) -> Result<(), String> {
        let thread_id = thread_id.map(str::trim).filter(|s| !s.is_empty());
        let redacted_title = title.map(redact_secrets_cow);
        let custom_flag: i64 = if overwrite_title && redacted_title.is_some() {
            1
        } else {
            0
        };
        let mut stmt = self
            .conn
            .prepare_cached(
                "INSERT INTO sessions (session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title, title_custom)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7, ?9)
                 ON CONFLICT(session_id) DO UPDATE SET
                    thread_id = COALESCE(NULLIF(sessions.thread_id, ''), excluded.thread_id),
                    branch = COALESCE(excluded.branch, sessions.branch),
                    git_sha = COALESCE(excluded.git_sha, sessions.git_sha),
                    started_at = MIN(sessions.started_at, excluded.started_at),
                    updated_at = MAX(sessions.updated_at, excluded.updated_at),
                    title = CASE WHEN ?8 THEN COALESCE(excluded.title, sessions.title)
                                 ELSE COALESCE(sessions.title, excluded.title) END,
                    title_custom = MAX(sessions.title_custom, excluded.title_custom)
                 WHERE sessions.machine_id IS NULL",
            )
            .map_err(|e| format!("upsert_session prepare failed: {e}"))?;
        let mut apply = |id: &str| {
            stmt.execute(params![
                id,
                thread_id,
                agent,
                branch,
                git_sha,
                ts,
                redacted_title.as_deref(),
                overwrite_title,
                custom_flag
            ])
            .map_err(|e| format!("upsert_session failed: {e}"))
        };
        if apply(session_id)? == 0 && apply(&self.local_fork(session_id)?)? == 0 {
            return Err(format!("local fork of {session_id} belongs to a peer"));
        }
        Ok(())
    }

    // A local provider may start writing an ID already imported from a peer.
    // Keep the local fork stable even if the database changes publishing ID.
    fn local_fork(&self, sid: &str) -> Result<String, String> {
        let err = |e: rusqlite::Error| format!("failed to resolve local fork: {e}");
        let suffix = self
            .conn
            .prepare_cached("SELECT legacy_suffix FROM remote_state WHERE id = 1")
            .and_then(|mut s| s.query_row([], |r| r.get::<_, String>(0)))
            .map_err(err)?;
        // A copied database may have inherited the same suffix as a peer.
        // Skip peer-owned IDs in a stable order and reuse our fork on replay.
        let mut peer = self
            .conn
            .prepare_cached(
                "SELECT 1 FROM sessions WHERE session_id = ?1 AND machine_id IS NOT NULL",
            )
            .map_err(err)?;
        let mut n = u32::from_str_radix(&suffix, 16).map_err(|_| "invalid replica suffix")?;
        loop {
            let id = format!("{sid}:local:{n:08x}");
            if !peer.exists([&id]).map_err(err)? {
                return Ok(id);
            }
            n = n.wrapping_add(1);
        }
    }

    fn session_thread_id(&self, session_id: &str) -> Result<Option<String>, String> {
        self.conn
            .prepare_cached("SELECT thread_id FROM sessions WHERE session_id = ?1")
            .and_then(|mut stmt| stmt.query_row([session_id], |r| r.get(0)))
            .optional()
            .map(Option::flatten)
            .map_err(|e| format!("session_thread_id failed: {e}"))
    }

    /// V3 did not record how a non-null manual thread was chosen. Preserve
    /// those owners and register only the notes that still have no owner.
    fn link_unowned_notes(&self) -> Result<(), String> {
        let pending = self
            .conn
            .prepare_cached(
                "SELECT session_id FROM sessions
                 WHERE session_id GLOB 'rem~s~*' AND thread_id IS NULL AND machine_id IS NULL",
            )
            .and_then(|mut stmt| {
                stmt.query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|e| format!("listing unowned notes failed: {e}"))?;
        for sid in pending {
            let Some(parent) = sid
                .strip_prefix("rem~s~")
                .and_then(unescape_manual_component)
            else {
                continue;
            };
            self.link_manual(&parent, &sid)?;
            if let Some(thread) = self.session_thread_id(&parent)? {
                self.conn
                    .prepare_cached(
                        "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1 AND thread_id IS NULL",
                    )
                    .and_then(|mut stmt| stmt.execute(params![sid, thread]))
                    .map_err(|e| format!("linking note to thread failed: {e}"))?;
            }
        }
        Ok(())
    }

    fn link_manual(&self, parent: &str, manual: &str) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO manual_links(provider_id, manual_id) VALUES (?1, ?2)
                 ON CONFLICT(provider_id) DO NOTHING",
                params![parent, manual],
            )
            .map_err(|e| format!("linking manual session failed: {e}"))?;
        Ok(())
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn append_event(
        &self,
        session_id: &str,
        seq: Option<i64>,
        ts: i64,
        role: &str,
        tool_name: Option<&str>,
        raw_content: &str,
        files_touched: Option<&str>,
    ) -> Result<i64, AppendError> {
        if let Some(ordinal) = seq {
            let event = (
                role.into(),
                tool_name.map(String::from),
                raw_content.into(),
                files_touched.map(String::from),
            );
            Transcript::new(self, session_id, ordinal).ingest(
                session_id,
                ordinal as u64,
                Some(ts),
                ts,
                [event],
            )?;
            Ok(ordinal)
        } else {
            let text = EventText::new(tool_name, raw_content, files_touched);
            let seq = self.next_event_seq(session_id)?.unwrap();
            self.append_content(session_id, seq, ts, role, &text)?;
            Ok(seq)
        }
    }

    // Only allocate in sessions owned locally, after acquiring the write lock.
    fn next_event_seq(&self, sid: &str) -> rusqlite::Result<Option<i64>> {
        self.conn
            .prepare_cached(
                "SELECT (SELECT COALESCE(MAX(seq) + 1, 0) FROM events WHERE session_id = ?1)
             FROM sessions WHERE session_id = ?1 AND machine_id IS NULL",
            )?
            .query_row([sid], |r| r.get(0))
            .optional()
    }

    fn append_content(
        &self,
        sid: &str,
        seq: i64,
        ts: i64,
        role: &str,
        text: &EventText<'_>,
    ) -> rusqlite::Result<i64> {
        let mut stmt = self.conn.prepare_cached(
            "INSERT INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )?;
        stmt.insert(params![
            sid,
            seq,
            ts,
            role,
            text.tool,
            text.content,
            text.files
        ])
    }

    /// Atomically validate thread ownership, upsert a manual session, and append a manual event.
    #[allow(clippy::too_many_arguments)]
    pub fn append_manual_event(
        &self,
        session_id: &str,
        parent_session_id: Option<&str>,
        explicit_thread_id: Option<&str>,
        fallback_thread_id: Option<&str>,
        agent: &str,
        branch: Option<&str>,
        git_sha: Option<&str>,
        ts: i64,
        title: Option<&str>,
        role: &str,
        raw_content: &str,
        files_touched: Option<&str>,
    ) -> Result<(String, i64, Option<String>), String> {
        if !is_manual_session_id(session_id) {
            return Err("manual notes require a reserved session ID".into());
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(|e| format!("begin manual append tx failed: {e}"))?;
        // The peer may already own the canonical manual ID. Keep our copy
        // writable and stable across replica changes, just as for a transcript.
        let peer_owned = |sid: &str| {
            self.conn
                .prepare_cached(
                    "SELECT 1 FROM sessions WHERE session_id = ?1 AND machine_id IS NOT NULL",
                )
                .and_then(|mut stmt| stmt.exists([sid]))
                .map_err(|e| e.to_string())
        };
        let writable;
        let session_id = if peer_owned(session_id)? {
            writable = self.local_fork(session_id)?;
            &writable
        } else {
            session_id
        };
        let existing_thread = self.session_thread_id(session_id)?;
        if let (Some(old), Some(new)) = (existing_thread.as_deref(), explicit_thread_id) {
            if old != new {
                return Err(format!(
                    "manual session '{session_id}' already belongs to thread '{old}'; refusing to reassign to '{new}'"
                ));
            }
        }

        let unowned = existing_thread.is_none();
        let resolved_thread = if let Some(t) = explicit_thread_id {
            Some(t.to_owned())
        } else if let Some(t) = existing_thread {
            Some(t)
        } else if let Some(t) = fallback_thread_id {
            Some(t.to_owned())
        } else if let Some(parent) = parent_session_id {
            if peer_owned(parent)? {
                self.session_thread_id(&self.local_fork(parent)?)?
                    .or(self.session_thread_id(parent)?)
            } else {
                self.session_thread_id(parent)?
            }
        } else {
            None
        };

        self.upsert_session(
            session_id,
            resolved_thread.as_deref(),
            agent,
            branch,
            git_sha,
            ts,
            title,
            title.is_some(),
        )?;
        if let Some(parent) = parent_session_id {
            if explicit_thread_id.is_some() || (unowned && fallback_thread_id.is_some()) {
                // Only a caller thread actually used to assign ownership pins it.
                self.conn
                    .execute(
                        "DELETE FROM manual_links WHERE manual_id = ?1",
                        [session_id],
                    )
                    .map_err(|e| format!("pinning manual thread failed: {e}"))?;
            } else if unowned {
                self.link_manual(parent, session_id)?;
            }
        }
        let text = EventText::new(None, raw_content, files_touched);
        let seq = self
            .next_event_seq(session_id)
            .map_err(|e| e.to_string())?
            .ok_or("manual session is not writable")?;
        self.append_content(session_id, seq, ts, role, &text)
            .map_err(|e| format!("append manual event failed: {e}"))?;
        tx.commit()
            .map_err(|e| format!("commit manual append tx failed: {e}"))?;
        Ok((session_id.to_owned(), seq, resolved_thread))
    }

    pub fn list_sessions(
        &self,
        branch: Option<&str>,
        agent: Option<&str>,
        thread_id: Option<&str>,
        since_ms: Option<i64>,
        limit: i64,
    ) -> Result<Vec<SessionSummary>, String> {
        let limit = limit.clamp(1, 200);
        let mut stmt = self
            .conn
            .prepare_cached(concat!(
                "SELECT s.session_id, s.thread_id, s.agent, s.branch, s.git_sha, s.started_at, s.updated_at, s.title,
                        (SELECT COUNT(*) FROM events e WHERE e.session_id = s.session_id) AS event_count,
                        a.origin_root,
                        COALESCE(rp.label, s.machine_id)
                 FROM sessions s",
                parent_and_origin!(),
                "LEFT JOIN remote_peers rp ON rp.machine_id = s.machine_id
                 WHERE (?1 IS NULL OR (s.branch = ?1 AND a.origin_root IS NULL))
                   AND (?2 IS NULL OR s.agent = ?2)
                   AND (?3 IS NULL OR s.thread_id = ?3)
                   AND (?4 IS NULL OR s.updated_at >= ?4)
                   AND (s.session_id NOT GLOB '*:local:????????'
                        OR EXISTS (SELECT 1 FROM events WHERE session_id = s.session_id))
                 ORDER BY s.updated_at DESC
                 LIMIT ?5"
            ))
            .map_err(|e| format!("list_sessions prepare failed: {e}"))?;

        let rows = stmt
            .query_map(params![branch, agent, thread_id, since_ms, limit], |r| {
                Ok(SessionSummary {
                    session_id: r.get(0)?,
                    thread_id: r.get(1)?,
                    agent: r.get(2)?,
                    branch: r.get(3)?,
                    git_sha: r.get(4)?,
                    started_at: r.get(5)?,
                    updated_at: r.get(6)?,
                    title: r.get(7)?,
                    event_count: r.get(8)?,
                    origin: r.get(9)?,
                    machine: r.get(10)?,
                })
            })
            .map_err(|e| format!("list_sessions query failed: {e}"))?;

        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| format!("row error: {e}"))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn search(
        &self,
        query: &str,
        branch: Option<&str>,
        role: Option<&str>,
        file: Option<&str>,
        since_ms: Option<i64>,
        exclude_session: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SearchHit>, String> {
        let limit = limit.clamp(1, 100);
        let file = file.map(|f| format!("%{f}%"));
        run_fts_query(query, Vec::is_empty, |q| {
            let mut stmt = self.conn.prepare_cached(search_sql(q, limit))?;
            let rows = stmt.query_map(
                params![q, role, file, since_ms, exclude_session, branch, limit],
                |r| {
                    Ok(SearchHit {
                        session_id: r.get(0)?,
                        thread_id: r.get(1)?,
                        seq: r.get(2)?,
                        ts: r.get(3)?,
                        agent: r.get(4)?,
                        branch: r.get(5)?,
                        role: r.get(6)?,
                        tool_name: r.get(7)?,
                        files_touched: r.get(8)?,
                        snippet: r.get(9)?,
                        score: r.get(10)?,
                        origin: r.get(11)?,
                        title: r.get(12)?,
                    })
                },
            )?;
            rows.collect()
        })
    }

    pub fn has_match(
        &self,
        query: &str,
        role: Option<&str>,
        file: Option<&str>,
        since_ms: Option<i64>,
        exclude_session: Option<&str>,
    ) -> Result<bool, String> {
        let file = file.map(|f| format!("%{f}%"));
        let mut stmt = self
            .conn
            .prepare_cached(HAS_MATCH)
            .map_err(|e| format!("search prepare failed: {e}"))?;
        run_fts_query(
            query,
            |found| !found,
            |q| {
                stmt.query_row(params![q, role, file, since_ms, exclude_session], |r| {
                    r.get(0)
                })
            },
        )
    }

    /// Events of one session from `start_seq`, filtered by `roles` before the limit is applied.
    /// With `end_seq`, stops at that seq (inclusive, max 200); otherwise returns up to 21 events.
    /// `next_start` is the next matching seq, if any.
    pub fn read_session(
        &self,
        session_id: &str,
        start_seq: i64,
        end_seq: Option<i64>,
        opts: ReadOptions,
        roles: &[&str],
    ) -> Result<ReadPage, String> {
        let limit = if end_seq.is_some() {
            200
        } else {
            DEFAULT_READ_EVENTS
        };
        let mut stmt = self
            .conn
            .prepare_cached(
                "SELECT id, session_id, seq, ts, role, tool_name, content, files_touched
                 FROM events
                 WHERE session_id = ?1 AND seq >= ?2 AND (?3 IS NULL OR seq <= ?3)
                   AND (?4 IS NULL OR instr(?4, ',' || role || ',') > 0)
                 ORDER BY seq ASC
                 LIMIT ?5",
            )
            .map_err(|e| format!("read_session prepare failed: {e}"))?;
        let params = params![session_id, start_seq, end_seq, roles_csv(roles), limit + 1];
        collect_events(&mut stmt, params, limit as usize, opts, None)
    }

    /// Events of a thread in time order across its sessions, filtered by `roles` before
    /// `offset`/`limit` are applied. `next_start` is the offset of the next page, if any.
    pub fn read_thread(
        &self,
        thread_id: &str,
        offset: i64,
        end_offset: Option<i64>,
        opts: ReadOptions,
        roles: &[&str],
    ) -> Result<ReadPage, String> {
        let offset = offset.max(0);
        let limit = end_offset
            .map_or(DEFAULT_READ_EVENTS, |end| {
                end.saturating_sub(offset).saturating_add(1)
            })
            .clamp(1, 200);
        // Keep large event bodies out of the thread sort. Fetch them only as the page fills.
        let mut stmt = self
            .conn
            .prepare_cached(READ_THREAD)
            .map_err(|e| format!("read_thread prepare failed: {e}"))?;
        let body = self
            .conn
            .prepare_cached(
                "SELECT role, tool_name, content, files_touched FROM events WHERE id = ?1",
            )
            .map_err(|e| format!("read_thread prepare failed: {e}"))?;
        let params = params![thread_id, limit + 1, offset, roles_csv(roles)];
        let mut page = collect_events(&mut stmt, params, limit as usize, opts, Some(body))?;
        page.next_start = page.next_start.map(|_| offset + page.events.len() as i64);
        Ok(page)
    }

    pub fn stats(&self) -> Result<DbStats, String> {
        let count = |sql: &'static str| {
            self.conn
                .query_row(sql, [], |r| r.get(0))
                .map_err(|e| e.to_string())
        };
        Ok(DbStats {
            sessions: count("SELECT COUNT(*) FROM sessions")?,
            events: count("SELECT COUNT(*) FROM events")?,
            cursors: count("SELECT COUNT(*) FROM ingest_cursors")?,
        })
    }
}

fn roles_csv(roles: &[&str]) -> Option<String> {
    (!roles.is_empty()).then(|| format!(",{},", roles.join(",")))
}

struct ByteCounter(usize);

impl io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn serialized_json_len<T: Serialize>(val: &T) -> Result<usize, String> {
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, val).map_err(|e| e.to_string())?;
    Ok(counter.0)
}

/// Stop at the first omitted event. Session cursors use its seq, thread cursors use offsets.
fn collect_events(
    stmt: &mut rusqlite::CachedStatement<'_>,
    params: impl rusqlite::Params,
    limit: usize,
    opts: ReadOptions,
    mut body: Option<rusqlite::CachedStatement<'_>>,
) -> Result<ReadPage, String> {
    let mut rows = stmt
        .query(params)
        .map_err(|e| format!("read query failed: {e}"))?;
    let row_error = |e| format!("read row error: {e}");
    let mut page = ReadPage::default();
    let mut used = 0;
    while let Some(r) = rows.next().map_err(row_error)? {
        if page.events.len() == limit {
            page.next_start = Some(r.get(2).map_err(row_error)?);
            break;
        }
        let (id, session_id, seq, ts) = r.try_into().map_err(row_error)?;
        let (role, tool_name, mut content, files_touched): (String, _, String, _) = match &mut body
        {
            Some(stmt) => stmt
                .query_row([id], |row| row.try_into())
                .map_err(row_error)?,
            None => (
                r.get(4).map_err(row_error)?,
                r.get(5).map_err(row_error)?,
                r.get(6).map_err(row_error)?,
                r.get(7).map_err(row_error)?,
            ),
        };
        let cap = match opts.max_chars_per_event {
            Some(n) => n,
            None if role.starts_with("tool_") => 4_000,
            None => 0,
        };
        if cap > 0 && content.len() > cap {
            content = truncate_utf8(&content, cap);
        }
        let event = EventRecord {
            id,
            session_id,
            seq,
            ts,
            role,
            tool_name,
            content,
            files_touched,
        };
        if let Some(budget) = opts.max_bytes {
            used += serialized_json_len(&event)? + usize::from(!page.events.is_empty());
            if used > budget {
                if page.events.is_empty() {
                    return Err(format!(
                        "first event needs {used} bytes, with {budget} bytes available after reserving response metadata. Try a smaller max_chars_per_event or select specific fields with memory_query"
                    ));
                }
                page.next_start = Some(seq);
                page.truncated = true;
                break;
            }
        }
        page.events.push(event);
    }
    Ok(page)
}

fn require_initialized(ctx: &ProjectContext) -> Result<(), String> {
    if ctx.db_path.exists() {
        return Ok(());
    }
    Err(format!(
        "rem is not initialized for {} (no db at {}). Run `rem init` in this project to enable shared memory.",
        ctx.canonical_root.display(), ctx.db_path.display()
    ))
}

// Overrides must be checked before any schema migration. Only explicit init can claim a legacy DB.
fn verify_owner(
    conn: &Connection,
    ctx: &ProjectContext,
    allow_unbound: bool,
) -> Result<(), String> {
    let has_meta: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='db_meta')",
            [],
            |row| row.get(0),
        )
        .map_err(|e| e.to_string())?;
    let actual: Option<String> = if has_meta {
        conn.query_row("SELECT value FROM db_meta WHERE key='owner'", [], |row| {
            row.get(0)
        })
        .optional()
        .map_err(|e| e.to_string())?
    } else {
        None
    };
    let path = ctx.db_path.display();
    match actual {
        Some(owner) if owner == ctx.owner_key() => Ok(()),
        Some(owner) => Err(format!("override db {path} belongs to a different project ({owner})")),
        None if allow_unbound => Ok(()),
        None => Err(format!("override db {path} is not bound to a project. Run `rem init` in this project to bind it.")),
    }
}

pub fn open_or_init_verified(ctx: &ProjectContext) -> Result<Store, String> {
    if ctx.db_is_override && ctx.db_path.exists() {
        verify_owner(&open_read_only_conn(&ctx.db_path)?, ctx, true)?;
    }
    let store = Store::open(&ctx.db_path)?;
    // A default DB can later be selected through REM_DB_PATH.
    store
        .conn
        .execute(
            "INSERT OR IGNORE INTO db_meta (key, value) VALUES ('owner', ?1)",
            [ctx.owner_key()],
        )
        .map_err(|e| format!("failed to bind db owner: {e}"))?;
    if ctx.db_is_override {
        // Another process may have won the first insert.
        verify_owner(&store.conn, ctx, false)?;
    }
    Ok(store)
}

pub fn open_existing_verified(ctx: &ProjectContext) -> Result<Store, String> {
    if ctx.db_is_override {
        open_read_only_verified(ctx)?;
    } else {
        require_initialized(ctx)?;
    }
    Store::open_with_flags(
        &ctx.db_path,
        OpenFlags::default() & !OpenFlags::SQLITE_OPEN_CREATE,
    )
}

pub fn open_read_only_verified(ctx: &ProjectContext) -> Result<Connection, String> {
    require_initialized(ctx)?;
    let conn = open_read_only_conn(&ctx.db_path)?;
    if ctx.db_is_override {
        verify_owner(&conn, ctx, false)?;
    }
    Ok(conn)
}

fn open_read_only_conn(db_path: &Path) -> Result<Connection, String> {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("failed to open read-only connection: {e}"))?;

    conn.execute_batch(
        "PRAGMA query_only = ON;
         PRAGMA busy_timeout = 500;
         PRAGMA temp_store = MEMORY;
         PRAGMA mmap_size = 268435456;
         PRAGMA cache_size = -16000;",
    )
    .map_err(|e| format!("failed to set read-only pragma: {e}"))?;

    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 4 * 1024 * 1024);
    conn.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, 65_536);
    conn.set_limit(Limit::SQLITE_LIMIT_COLUMN, 64);
    conn.set_limit(Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 4_096);

    // SQLite can apply PRAGMAs during prepare, even under EXPLAIN.
    conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Select | AuthAction::Read { .. } | AuthAction::Recursive => {
            Authorization::Allow
        }
        AuthAction::Function { function_name }
            if !function_name.eq_ignore_ascii_case("load_extension")
                && !function_name.eq_ignore_ascii_case("fts3_tokenizer") =>
        {
            Authorization::Allow
        }
        // FTS5 reads `PRAGMA main.data_version` during virtual-table connection.
        AuthAction::Pragma {
            pragma_name: "data_version",
            pragma_value: None,
        } => Authorization::Allow,
        AuthAction::Pragma {
            pragma_name: "table_info" | "table_xinfo" | "index_list" | "index_info" | "index_xinfo",
            ..
        } => Authorization::Allow,
        _ => Authorization::Deny,
    }));

    Ok(conn)
}

pub(crate) fn exec_read_only_query(
    conn: &Connection,
    sql: &str,
    max_rows: usize,
) -> Result<QueryResult, String> {
    let deadline = Instant::now() + QUERY_TIMEOUT;
    conn.progress_handler(1000, Some(move || Instant::now() >= deadline));
    let result = collect_query_rows(conn, sql.trim(), max_rows.clamp(1, 500));
    conn.progress_handler(0, None::<fn() -> bool>);
    // SQLite can echo entire computed values. Leave room for the MCP schema hint.
    result.map_err(|e| truncate_utf8(&e, 4096))
}

fn collect_query_rows(conn: &Connection, sql: &str, cap: usize) -> Result<QueryResult, String> {
    if sql.is_empty() {
        return Err("empty SQL query".to_string());
    }
    let mut stmt = conn
        .prepare(sql)
        .map_err(|e| format!("SQL prepare error: {e}"))?;
    if !stmt.readonly() || stmt.column_count() == 0 {
        return Err("only read-only queries returning rows are permitted".to_string());
    }
    let col_names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();

    let mut rows = stmt
        .query([])
        .map_err(|e| format!("SQL query error: {e}"))?;
    let mut result = QueryResult::default();
    let mut used = 0;
    while let Some(row) = rows.next().map_err(|e| format!("SQL row error: {e}"))? {
        if result.rows.len() == cap {
            result.truncated = true;
            break;
        }
        let mut obj = Map::new();
        for (i, name) in col_names.iter().enumerate() {
            let val = match row.get_ref(i).map_err(|e| e.to_string())? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(n) => Value::from(n),
                ValueRef::Real(f) => Value::from(f),
                ValueRef::Text(bytes) => {
                    Value::String(truncate_utf8(&String::from_utf8_lossy(bytes), 8192))
                }
                ValueRef::Blob(bytes) => Value::String(format!("<blob {} bytes>", bytes.len())),
            };
            obj.insert(name.clone(), val);
        }
        let value = Value::Object(obj);
        used += serialized_json_len(&value)? + usize::from(!result.rows.is_empty());
        if used > RESPONSE_BUDGET - RESPONSE_RESERVE {
            if result.rows.is_empty() {
                return Err(format!(
                    "first query row ({used} bytes) exceeds {RESPONSE_BUDGET}-byte response budget; narrow the projection"
                ));
            }
            result.truncated = true;
            break;
        }
        result.rows.push(value);
    }
    Ok(result)
}

fn run_fts_query<T: Default>(
    query: &str,
    empty: impl Fn(&T) -> bool,
    mut run: impl FnMut(&str) -> rusqlite::Result<T>,
) -> Result<T, String> {
    if query.trim().is_empty() {
        return Ok(T::default());
    }
    let mut result = run(query)
        .or_else(|_| run(&escape_fts_query(query, true)))
        .or_else(|_| run(&escape_fts_query(query, false)));
    // Retry implicit AND as OR only when the stricter query found nothing.
    if result.as_ref().is_ok_and(empty) {
        if let Some(relaxed) = relaxed_or_query(query) {
            result = run(&relaxed);
        }
    }
    result.map_err(|e| format!("search query failed: {e}"))
}

fn escape_fts_query(raw: &str, keep_ops: bool) -> String {
    let tokens: Vec<String> = raw
        .split_whitespace()
        .map(|t| match t {
            "AND" | "OR" | "NOT" if keep_ops => t.to_string(),
            _ => format!("\"{}\"", t.replace('"', "\"\"")),
        })
        .collect();
    if tokens.is_empty() {
        "\"\"".to_string()
    } else {
        tokens.join(" ")
    }
}

/// OR-join the query's words for a fallback search; `None` if the caller wrote explicit
/// AND/OR/NOT or there is only one word.
fn relaxed_or_query(raw: &str) -> Option<String> {
    let words: Vec<&str> = raw.split_whitespace().collect();
    if words.len() < 2 || words.iter().any(|w| matches!(*w, "AND" | "OR" | "NOT")) {
        return None;
    }
    let quoted: Vec<String> = words
        .iter()
        .map(|w| w.trim_matches('"'))
        .filter(|w| !w.is_empty())
        .map(|w| format!("\"{}\"", w.replace('"', "\"\"")))
        .collect();
    (quoted.len() >= 2).then(|| quoted.join(" OR "))
}

pub fn sanitize_content_cow(input: &str) -> Cow<'_, str> {
    let redacted = redact_secrets_cow(input);
    // A peer can already have applied the byte cap, including our truncation notice.
    if redacted.len() > MAX_EVENT_CHARS && !already_truncated(&redacted) {
        Cow::Owned(truncate_utf8(&redacted, MAX_EVENT_CHARS))
    } else {
        redacted
    }
}

fn already_truncated(s: &str) -> bool {
    if s.len() > MAX_EVENT_CHARS + 48 {
        return false;
    }
    s.rsplit_once("\n...[truncated ")
        .is_some_and(|(body, rest)| {
            (MAX_EVENT_CHARS - 3..=MAX_EVENT_CHARS).contains(&body.len())
                && rest
                    .strip_suffix(" bytes]")
                    .is_some_and(|n| n.parse::<usize>().is_ok())
        })
}

pub fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_string();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    format!(
        "{}\n...[truncated {} bytes]",
        &s[..end],
        s.len().saturating_sub(end)
    )
}

#[cfg(test)]
pub fn redact_secrets(input: &str) -> String {
    redact_secrets_cow(input).into_owned()
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

fn is_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-' || b == b'.'
}

/// Single-pass, zero-allocation (when clean) secret redactor.
pub fn redact_secrets_cow(input: &str) -> Cow<'_, str> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut out: Option<String> = None;
    let mut last_copied = 0usize;
    let mut prev_emitted_byte: Option<u8> = None;
    let mut i = 0usize;

    while i < len {
        let b = bytes[i];
        match b {
            b'-' if bytes[i..].starts_with(b"-----BEGIN ") => {
                let after_begin = &input[i..];
                let line_end = after_begin.find('\n').unwrap_or(after_begin.len());
                let header_line = &after_begin[..line_end];
                if let Some(header_pos) = header_line.find("PRIVATE KEY-----") {
                    let buf = out.get_or_insert_with(|| String::with_capacity(len));
                    buf.push_str(&input[last_copied..i]);
                    buf.push_str("[PRIVATE KEY REDACTED]");
                    prev_emitted_byte = Some(b']');

                    let after_header = &after_begin[header_pos + 16..];
                    if let Some(end_idx) = after_header.find("-----END ") {
                        let tail = &after_header[end_idx..];
                        let end_line_len = tail.find('\n').unwrap_or(tail.len());
                        i = i + header_pos + 16 + end_idx + end_line_len;
                    } else {
                        i = len;
                    }
                    last_copied = i;
                    continue;
                }
                i += 11;
            }
            b's' | b'g' | b'x' | b'A' | b'B' => {
                let rest = &bytes[i..];
                let prefix: Option<&[u8]> = match b {
                    b's' => {
                        if rest.starts_with(b"sk-ant-") {
                            Some(b"sk-ant-")
                        } else if rest.starts_with(b"sk-proj-") {
                            Some(b"sk-proj-")
                        } else if rest.starts_with(b"sk-") {
                            Some(b"sk-")
                        } else {
                            None
                        }
                    }
                    b'g' => {
                        if rest.starts_with(b"ghp_") {
                            Some(b"ghp_")
                        } else if rest.starts_with(b"gho_") {
                            Some(b"gho_")
                        } else if rest.starts_with(b"ghu_") {
                            Some(b"ghu_")
                        } else if rest.starts_with(b"ghs_") {
                            Some(b"ghs_")
                        } else if rest.starts_with(b"github_pat_") {
                            Some(b"github_pat_")
                        } else {
                            None
                        }
                    }
                    b'x' => {
                        if rest.starts_with(b"xoxb-") {
                            Some(b"xoxb-")
                        } else if rest.starts_with(b"xoxp-") {
                            Some(b"xoxp-")
                        } else {
                            None
                        }
                    }
                    b'A' => {
                        if rest.starts_with(b"AKIA") {
                            Some(b"AKIA")
                        } else if rest.starts_with(b"AIza") {
                            Some(b"AIza")
                        } else {
                            None
                        }
                    }
                    b'B' => {
                        if rest.starts_with(b"Bearer ") {
                            Some(b"Bearer ")
                        } else {
                            None
                        }
                    }
                    _ => None,
                };

                if let Some(pfx) = prefix {
                    let boundary_byte = if i > last_copied {
                        Some(bytes[i - 1])
                    } else {
                        prev_emitted_byte
                    };
                    let at_word_boundary = boundary_byte.map(|c| !is_word_byte(c)).unwrap_or(true);
                    let after_pfx = &bytes[i + pfx.len()..];
                    let token_len = after_pfx.iter().take_while(|&&c| is_token_byte(c)).count();

                    if at_word_boundary && token_len >= 16 {
                        let buf = out.get_or_insert_with(|| String::with_capacity(len));
                        buf.push_str(&input[last_copied..i + pfx.len()]);
                        buf.push_str("[REDACTED]");
                        prev_emitted_byte = Some(b']');
                        i += pfx.len() + token_len;
                        last_copied = i;
                        continue;
                    }
                    // If `sk-ant-` or `sk-proj-` had <16 suffix chars, fall back to `sk-` (whose suffix
                    // includes `ant-`/`proj-`), matching the multi-pass behavior.
                    if at_word_boundary && (pfx == b"sk-ant-" || pfx == b"sk-proj-") {
                        let sk_after = &bytes[i + 3..];
                        let sk_len = sk_after.iter().take_while(|&&c| is_token_byte(c)).count();
                        if sk_len >= 16 {
                            let buf = out.get_or_insert_with(|| String::with_capacity(len));
                            buf.push_str(&input[last_copied..i + 3]);
                            buf.push_str("[REDACTED]");
                            prev_emitted_byte = Some(b']');
                            i += 3 + sk_len;
                            last_copied = i;
                            continue;
                        }
                    }
                    i += pfx.len();
                } else {
                    i += 1;
                }
            }
            _ => {
                i += 1;
            }
        }
    }

    match out {
        Some(mut buf) => {
            buf.push_str(&input[last_copied..]);
            Cow::Owned(buf)
        }
        None => Cow::Borrowed(input),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[test]
    fn v8_upgrade_indexes_existing_echoes_and_preserves_parent_boundaries() {
        let store = Store::in_memory();
        let db = store.conn();
        let check_role_index = || {
            let plan: String = db.query_row(
                "EXPLAIN QUERY PLAN SELECT * FROM events WHERE role = 'decision' ORDER BY ts DESC LIMIT 5",
                [], |r| r.get(3),
            ).unwrap();
            assert!(plan.contains("idx_events_role (role=?)"), "{plan}");
        };
        check_role_index();
        db.execute_batch(
            r#"DROP INDEX idx_events_rank;
               DROP INDEX idx_events_thread;
               ALTER TABLE events DROP COLUMN is_echo;
               CREATE INDEX idx_events_session_seq ON events(session_id, seq);
               INSERT INTO sessions(session_id, thread_id, agent, branch, started_at, updated_at, machine_id, title)
               VALUES ('s', 't', 'codex', 'main', 1, 1, NULL, 'parent'),
                      ('s:subagent:a', NULL, 'codex', 'main', 1, 1, NULL, NULL),
                      ('s:subagent:b', NULL, 'codex', 'main', 1, 1, 'peer', NULL),
                      ('s:subagent:c:peer:x', NULL, 'codex', 'main', 1, 1, NULL, NULL);
               INSERT INTO adopted_threads(thread_id, origin_root) VALUES ('t', '/other');
               INSERT INTO events(session_id, seq, ts, role, tool_name, content) VALUES
                   ('s', 0, 1, 'tool_call', NULL, 'mcp__rem__memory_search needle'),
                   ('s', 1, 2, 'tool_result', NULL, '{"row_count":1,"rows":["needle"]}'),
                   ('s', 2, 3, 'tool_call', 'call_mcp_tool', 'call_mcp_tool: {"query":"needle'),
                   ('s:subagent:a', 0, 4, 'user', NULL, 'needle'),
                   ('s:subagent:b', 0, 4, 'user', NULL, 'needle'),
                   ('s:subagent:c:peer:x', 0, 4, 'user', NULL, 'needle');"#,
        ).unwrap();
        db.pragma_update(None, "user_version", 8).unwrap();
        store.init_schema().unwrap();
        check_role_index();
        assert_eq!(
            db.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            9
        );
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM pragma_index_list('events')
                 WHERE name = 'idx_events_session_seq'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
        let search = |branch| {
            store
                .search("needle", branch, None, None, None, None, 10)
                .unwrap()
        };
        let all = search(None);
        assert_eq!(all.len(), 4);
        assert_eq!(all[0].title.as_deref(), Some("parent"));
        assert_eq!(all[3].seq, 2);
        let main = search(Some("main"));
        assert_eq!(main.len(), 2);
        assert_eq!(main[0].session_id, "s:subagent:b");
        assert_eq!(main[1].session_id, "s:subagent:c:peer:x");
        assert!(main.iter().all(|h| h.title.is_none()));
    }

    #[test]
    fn prefix_and_exact_search_return_the_same_filtered_page() {
        let store = Store::in_memory();
        store.conn().execute_batch(
            "INSERT INTO sessions(session_id, agent, branch, started_at, updated_at, title) VALUES
                ('', 'codex', 'main', 1, 1, 'parent'),
                (':subagent:a', 'codex', 'main', 1, 1, NULL),
                ('a', 'codex', 'main', 1, 1, 'parent'),
                ('a' || char(0) || ':subagent:b', 'codex', 'main', 1, 1, NULL),
                ('plain', 'codex', 'main', 1, 1, NULL),
                ('other', 'codex', 'dev', 1, 1, NULL);
             INSERT INTO events(session_id, seq, ts, role, content, files_touched) VALUES
                (':subagent:a', 0, 2, 'user', 'foobar', 'src/db.rs'),
                ('plain', 0, 2, 'user', 'foobar', 'src/db.rs'),
                ('a' || char(0) || ':subagent:b', 0, 2, 'user', 'foobar', 'src/db.rs'),
                ('plain', 1, 1, 'user', 'foobar', 'src/db.rs'),
                ('plain', 2, 3, 'decision', 'foobar', 'src/db.rs'),
                ('plain', 3, 3, 'user', 'foobar', 'other.rs'),
                ('other', 0, 3, 'user', 'foobar', 'src/db.rs'),
                ('', 0, 3, 'user', 'foobar', 'src/db.rs');",
        ).unwrap();
        let search = |q, limit| {
            store
                .search(
                    q,
                    Some("main"),
                    Some("user"),
                    Some("db.rs"),
                    Some(2),
                    Some(""),
                    limit,
                )
                .unwrap()
        };
        let hits = search("foo*", 15);
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[0].session_id, ":subagent:a");
        assert_eq!(hits[0].title.as_deref(), Some("parent"));
        assert_eq!(hits[1].session_id, "plain");
        assert_eq!(hits[1].title, None);
        assert_eq!(hits[2].session_id, "a\0:subagent:b");
        assert_eq!(hits[2].title, None);
        assert_eq!(search("foo*", 1)[0].session_id, ":subagent:a");
        for limit in [25, 26] {
            assert_eq!(
                serde_json::to_vec(&hits).unwrap(),
                serde_json::to_vec(&search("foobar", limit)).unwrap()
            );
        }
    }

    #[test]
    fn search_and_thread_plans_defer_event_bodies_until_after_ranking() {
        let store = Store::in_memory();
        let explain = |mode: &str, sql: &str, column: usize| {
            store
                .conn()
                .prepare(&format!("EXPLAIN {mode} {sql}"))
                .unwrap()
                .raw_query()
                .mapped(|r| r.get::<_, String>(column))
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
                .join("\n")
        };
        let plan = |sql| explain("QUERY PLAN", sql, 3);
        let search = plan(search_sql("foo", 25));
        assert!(search.contains("MATERIALIZE top"), "{search}");
        assert_eq!(search_sql("foo", 26), SINGLE_PASS_SEARCH);
        assert_eq!(search_sql(r#""foo*""#, 15), SEARCH);
        assert_eq!(search_sql(&escape_fts_query("foo*:", true), 15), SEARCH);
        assert_eq!(search_sql(r#""a""b*" foo*"#, 15), SINGLE_PASS_SEARCH);
        let prefix = search_sql("foo*", 15);
        assert_eq!(explain("", prefix, 1).matches("VFilter").count(), 1);
        let prefix = plan(prefix);
        assert!(prefix.contains("CO-ROUTINE top"), "{prefix}");
        for sql in [&search, &prefix, &plan(HAS_MATCH)] {
            assert!(sql.contains("idx_events_rank (id=?)"), "{sql}");
        }
        for sql in [&search, &prefix] {
            assert!(!sql.contains("SCAN s\n"), "{sql}");
        }
        let (_, outer) = search.split_once("SCAN top").unwrap();
        assert!(
            outer.contains("events_fts VIRTUAL TABLE INDEX 0:=M2"),
            "{search}"
        );
        assert!(!search.contains("BLOOM FILTER"), "{search}");
        let thread = plan(READ_THREAD);
        assert!(
            thread.contains("COVERING INDEX idx_events_thread"),
            "{thread}"
        );
    }

    #[test]
    fn legacy_sync_state_gets_a_stable_replica_id_and_drops_sensitive_errors() {
        let path =
            env::temp_dir().join(format!("rem-legacy-{}-{}.db", std::process::id(), now_ms()));
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TABLE remote_state (
                id INTEGER PRIMARY KEY, project_key TEXT, last_exported_id INTEGER DEFAULT 0,
                export_seq INTEGER DEFAULT 0, meta_hash TEXT, last_error TEXT
             );
             INSERT INTO remote_state (id, last_error) VALUES (1, 'legacy credentials');
             PRAGMA user_version = 4;",
            )
            .unwrap();
        let store = Store::open(&path).unwrap();
        let id = crate::remote::replica_id(&store).unwrap();
        assert_eq!(id.len(), 16);
        assert!(store
            .conn()
            .query_row("SELECT last_error IS NULL FROM remote_state", [], |r| r
                .get::<_, bool>(0))
            .unwrap());
        drop(store);
        assert_eq!(
            id,
            crate::remote::replica_id(&Store::open(&path).unwrap()).unwrap()
        );
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn legacy_peer_turn_in_a_local_session_does_not_swallow_the_next_local_turn() {
        let store = Store::in_memory();
        store.seed_session("s", Some("t"), "codex", 1);
        store
            .conn()
            .execute_batch(
                "INSERT INTO events(session_id, seq, ts, role, content, is_remote)
             VALUES ('s', 1, 1, 'user', 'other machine', 1);",
            )
            .unwrap();
        for _ in 0..2 {
            store
                .append_event("s", Some(1), 2, "user", None, "this machine", None)
                .unwrap();
        }
        let turns = store
            .read_thread("t", 0, None, ReadOptions::capped(0), &[])
            .unwrap()
            .events;
        assert_eq!(turns.len(), 2);
        assert_eq!(turns[0].content, "other machine");
        assert_eq!(turns[1].content, "this machine");
    }

    #[test]
    fn copied_database_keeps_a_writable_fork_when_the_original_claims_its_suffix() {
        let store = Store::in_memory();
        store.conn().execute_batch(
            "UPDATE remote_state SET legacy_suffix = 'ffffffff';
             INSERT INTO sessions(session_id, machine_id, agent, started_at, updated_at)
             VALUES ('s', 'peer', 'codex', 1, 1), ('s:local:ffffffff', 'original', 'codex', 1, 1);
             INSERT INTO events(session_id, seq, ts, role, content, is_remote)
             VALUES ('s', 0, 1, 'user', 'opening', 1), ('s:local:ffffffff', 1, 2, 'user', 'original', 1);"
        ).unwrap();
        store.seed_session("s", Some("local"), "codex", 2);
        store
            .append_event("s", Some(0), 1, "user", None, "opening", None)
            .unwrap();
        assert_eq!(
            store
                .list_sessions(None, None, None, None, 10)
                .unwrap()
                .len(),
            2
        );
        for _ in 0..2 {
            store
                .append_event("s", Some(1), 2, "user", None, "copied", None)
                .unwrap();
        }
        let sessions = store
            .list_sessions(None, None, Some("local"), None, 10)
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].event_count, 1);
        assert!(sessions[0].machine.is_none());
        // The caller's resolved fork moved past an occupied suffix. Only our
        // own fork should be excluded, not the other copy's matching prefix.
        let search = |q| {
            store
                .search(q, None, None, None, None, Some("s"), 10)
                .unwrap()
        };
        assert!(search("copied").is_empty());
        assert_eq!(search("original")[0].session_id, "s:local:ffffffff");
    }

    #[test]
    fn v5_sync_db_can_bind_an_owner_without_trusting_legacy_peer_labels() {
        let dir = crate::project::tests::temp_dir("sync-v5");
        let mut ctx = ProjectContext::resolve(Some(&dir)).unwrap();
        ctx.db_path = dir.join("old.db");
        ctx.db_is_override = true;
        Connection::open(&ctx.db_path).unwrap().execute_batch(
            "CREATE TABLE adopted_threads (thread_id TEXT PRIMARY KEY, origin_root TEXT NOT NULL);
             INSERT INTO adopted_threads VALUES ('t1', '/other');
             CREATE TABLE remote_peers (machine_id TEXT PRIMARY KEY, label TEXT, last_event_id INTEGER,
                 meta_hash TEXT, ref_oid TEXT, synced_at INTEGER);
             INSERT INTO remote_peers (machine_id) VALUES ('peer');
             PRAGMA user_version = 5;"
        ).unwrap();
        assert!(open_existing_verified(&ctx).is_err());
        let store = open_or_init_verified(&ctx).unwrap();
        assert!(store
            .conn()
            .query_row("SELECT is_remote FROM adopted_threads", [], |r| r
                .get::<_, bool>(0))
            .unwrap());
        assert!(open_existing_verified(&ctx).is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn migration_failure_rolls_back_new_columns_and_schema_version() {
        let path = env::temp_dir().join(format!(
            "rem-migration-{}-{}.db",
            std::process::id(),
            now_ms()
        ));
        let conn = Connection::open(&path).unwrap();
        // Reject the final update after the ALTER TABLE statements succeeded.
        conn.execute_batch(
            "CREATE TABLE remote_state (id INTEGER PRIMARY KEY, last_error TEXT);
             INSERT INTO remote_state VALUES (1, 'previous');
             CREATE TRIGGER reject_upgrade BEFORE UPDATE ON remote_state
             BEGIN SELECT RAISE(ABORT, 'blocked migration'); END;
             PRAGMA user_version = 4;",
        )
        .unwrap();
        assert!(Store::open(&path)
            .err()
            .unwrap()
            .contains("blocked migration"));
        assert_eq!(
            conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            4
        );
        assert!(conn.prepare("SELECT replica_id FROM remote_state").is_err());
        drop(conn);
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn session_titles_and_event_roundtrip() {
        let store = Store::in_memory();
        let redacted = "Debug sk-proj-[REDACTED] failure";
        for (ts, thread, title, custom, expected) in [
            (
                1000,
                Some("thread-1"),
                "Debug sk-proj-1234567890abcdef1234567890 failure",
                false,
                redacted,
            ),
            (1005, None, "Tool output", false, redacted),
            (1006, None, "Custom title", true, "Custom title"),
        ] {
            store
                .upsert_session(
                    "sess-1",
                    thread,
                    "claude-code",
                    Some("main"),
                    Some("abc1234"),
                    ts,
                    Some(title),
                    custom,
                )
                .unwrap();
            let sessions = store
                .list_sessions(None, None, Some("thread-1"), None, 10)
                .unwrap();
            assert_eq!(sessions[0].title.as_deref(), Some(expected));
            assert_eq!(sessions[0].thread_id.as_deref(), Some("thread-1"));
        }

        let s0 = store
            .append_event(
                "sess-1",
                None,
                1001,
                "assistant",
                None,
                "Fixed race condition in refreshToken inside src/auth.rs",
                Some("src/auth.rs"),
            )
            .unwrap();
        let s1 = store
            .append_event(
                "sess-1",
                None,
                1002,
                "handoff",
                None,
                "Second handoff",
                None,
            )
            .unwrap();
        assert_eq!((s0, s1), (0, 1));

        let hits = store
            .search("refreshToken", None, None, Some("auth.rs"), None, None, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].session_id, "sess-1");
        assert_eq!(hits[0].thread_id.as_deref(), Some("thread-1"));

        let events = store
            .read_session("sess-1", 0, Some(10), ReadOptions::capped(4096), &[])
            .unwrap()
            .events;
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn redacts_secrets_without_damaging_ordinary_words() {
        assert_eq!(
            redact_secrets("task-runner-configuration disk-cache-manager-1234567890"),
            "task-runner-configuration disk-cache-manager-1234567890"
        );
        assert_eq!(
            redact_secrets("token=sk-proj-1234567890abcdef1234567890 ok"),
            "token=sk-proj-[REDACTED] ok"
        );
        assert_eq!(
            redact_secrets("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abcdef123456"),
            "Authorization: Bearer [REDACTED]"
        );
        assert_eq!(
            redact_secrets("before -----BEGIN RSA PRIVATE KEY-----\nMIIE...\n-----END RSA PRIVATE KEY-----\nafter"),
            "before [PRIVATE KEY REDACTED]\nafter"
        );
        // A certificate block before a private key must not be swallowed.
        assert_eq!(
            redact_secrets("-----BEGIN CERTIFICATE-----\nCERT\n-----END CERTIFICATE-----\nkeep\n-----BEGIN PRIVATE KEY-----\nSECRET\n-----END PRIVATE KEY-----"),
            "-----BEGIN CERTIFICATE-----\nCERT\n-----END CERTIFICATE-----\nkeep\n[PRIVATE KEY REDACTED]"
        );
        // Short sk-ant- / sk-proj- suffixes (<16 after sk-ant-, >=16 after sk-) must still redact via sk-.
        assert_eq!(
            redact_secrets("key=sk-ant-123456789012 end"),
            "key=sk-[REDACTED] end"
        );
        assert_eq!(
            redact_secrets("key=sk-proj-12345678901 end"),
            "key=sk-[REDACTED] end"
        );
        // Large event that fits after PEM redaction must not be truncated.
        let big_pem = format!(
            "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\ntail_preserved",
            "A".repeat(MAX_EVENT_CHARS + 500)
        );
        let sanitized = sanitize_content_cow(&big_pem);
        assert_eq!(sanitized.as_ref(), "[PRIVATE KEY REDACTED]\ntail_preserved");
    }

    #[test]
    fn override_db_owner_binding_enforces_project_isolation_and_legacy_init() {
        let base = env::temp_dir().join(format!("rem-owner-{}", now_ms()));
        let (proj_a, proj_b) = (base.join("a"), base.join("b"));
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&proj_b).unwrap();
        let override_db = base.join("shared.db");

        let mut ctx_a = crate::project::ProjectContext::resolve(Some(&proj_a)).unwrap();
        ctx_a.db_path = override_db.clone();
        ctx_a.db_is_override = true;

        let mut ctx_b = crate::project::ProjectContext::resolve(Some(&proj_b)).unwrap();
        ctx_b.db_path = override_db.clone();
        ctx_b.db_is_override = true;

        // Legacy v3 override DB without db_meta must be rejected on non-init opens without writes.
        {
            let legacy = Connection::open(&override_db).unwrap();
            legacy
                .execute_batch(
                    "CREATE TABLE sessions (session_id TEXT PRIMARY KEY, thread_id TEXT, agent TEXT NOT NULL, branch TEXT, git_sha TEXT, started_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, title TEXT);
                     PRAGMA user_version = 3;",
                )
                .unwrap();
        }
        assert!(open_existing_verified(&ctx_a).is_err());
        assert!(open_read_only_verified(&ctx_a).is_err());
        let ver: i64 = Connection::open(&override_db)
            .unwrap()
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(ver, 3);

        let _store_a = open_or_init_verified(&ctx_a).unwrap();
        assert!(open_existing_verified(&ctx_a).is_ok());
        assert!(open_read_only_verified(&ctx_a).is_ok());

        assert!(open_or_init_verified(&ctx_b).is_err());
        assert!(open_existing_verified(&ctx_b).is_err());
        assert!(open_read_only_verified(&ctx_b).is_err());

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn read_only_query_enforces_limits_and_recovers_after_timeout() {
        let dir = env::temp_dir().join(format!("rem-timeout-{}", now_ms()));
        let mut store = Store::open(&dir.join("rem.db")).unwrap();
        let sql =
            "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c) SELECT COUNT(*) FROM c";
        assert!(store
            .query_read_only(sql, 10)
            .unwrap_err()
            .contains("interrupted"));
        assert_eq!(
            store.query_read_only("SELECT 1 AS n", 1).unwrap().rows[0]["n"],
            1
        );
        for (sql, reason) in [
            ("SELECT zeroblob(5000000)", "too big"),
            (&format!("SELECT '{}'", "x".repeat(70_000)), "too long"),
            (
                &format!("SELECT {}", ["1"; 65].join(",")),
                "too many columns",
            ),
            (
                &format!("SELECT 'a' LIKE '{}'", "a".repeat(5_000)),
                "pattern too complex",
            ),
        ] {
            let err = store.query_read_only(sql, 10).unwrap_err();
            assert!(err.contains(reason), "expected {reason}, got {err}");
        }
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn read_only_authorizer_blocks_side_effects_and_allows_fts_and_introspection() {
        let dir = env::temp_dir().join(format!("rem-auth-{}", now_ms()));
        let mut store = Store::open(&dir.join("rem.db")).unwrap();
        store.seed_session("s", None, "codex", 0);
        store
            .append_event("s", None, 1, "user", None, "test authorizer", None)
            .unwrap();

        // FTS5 needs PRAGMA main.data_version on first use of the cached connection.
        let sql = "SELECT snippet(events_fts, 0, '[', ']', '...', 10) AS snip,
                          highlight(events_fts, 0, '<', '>') AS hl
                   FROM events_fts WHERE events_fts MATCH 'authorizer' ORDER BY bm25(events_fts)";
        let fts = store.query_read_only(sql, 10).unwrap();
        assert_eq!(fts.rows[0]["snip"], "test [authorizer]");
        assert_eq!(fts.rows[0]["hl"], "test <authorizer>");
        assert!(!fts.truncated);

        let heap_limit = |s: &Store| {
            s.conn()
                .query_row("PRAGMA hard_heap_limit", [], |r| r.get::<_, i64>(0))
                .unwrap()
        };
        let before = heap_limit(&store);
        let target = dir.join("vacuum.db");
        for sql in [
            "EXPLAIN PRAGMA hard_heap_limit = 1000000000000",
            "EXPLAIN PRAGMA query_only = OFF",
            "EXPLAIN PRAGMA Busy_Timeout = 99999",
            "EXPLAIN PRAGMA case_sensitive_like = 1",
            "PRAGMA user_version",
            "PRAGMA data_version = 1",
            "ATTACH DATABASE ':memory:' AS extra",
            "EXPLAIN ATTACH DATABASE ':memory:' AS extra",
            "EXPLAIN DETACH DATABASE main",
            "EXPLAIN INSERT INTO events DEFAULT VALUES",
            "UPDATE events SET role = 'x'",
            "DELETE FROM events",
            "EXPLAIN CREATE TEMP TABLE scratch(x)",
            "EXPLAIN BEGIN",
            "SAVEPOINT sp1",
            "VACUUM",
            &format!("VACUUM INTO '{}'", target.display()),
            &format!("EXPLAIN VACUUM INTO '{}'", target.display()),
            "SELECT Load_Extension('nope')",
            "SELECT Fts3_Tokenizer('simple')",
            "   ",
            "-- only a comment",
        ] {
            assert!(store.query_read_only(sql, 10).is_err(), "allowed {sql}");
        }
        assert!(!target.exists());
        let count = store
            .query_read_only("SELECT COUNT(*) AS n FROM events", 10)
            .unwrap();
        assert_eq!(count.rows[0]["n"], 1);

        // Trailing statements are ignored. Neither global nor connection settings changed.
        let sql =
            "SELECT 1 AS n; PRAGMA hard_heap_limit = 1000000000000; PRAGMA case_sensitive_like = 1";
        assert_eq!(store.query_read_only(sql, 1).unwrap().rows[0]["n"], 1);
        assert_eq!(heap_limit(&store), before);
        assert_eq!(
            store
                .query_read_only("SELECT 'a' LIKE 'A' AS ci", 1)
                .unwrap()
                .rows[0]["ci"],
            1
        );

        for sql in [
            "/* comment */ SELECT row_number() OVER () FROM events",
            "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<3) SELECT * FROM c",
            "SELECT value FROM json_each('[1]')",
            "SELECT name FROM pragma_table_info('events')",
            "SELECT name FROM pragma_index_list('events')",
            "PRAGMA table_info('events')",
            "SELECT name FROM sqlite_schema",
            "EXPLAIN SELECT * FROM events",
            "EXPLAIN QUERY PLAN SELECT rowid FROM events_fts WHERE events_fts MATCH 'test'",
        ] {
            let result = store.query_read_only(sql, 10).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(!result.rows.is_empty(), "{sql}");
        }
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn adopted_sessions_and_subagents_label_origin_and_skip_branch_filter() {
        let store = Store::in_memory();

        for (sid, tid, ts) in [
            ("local-1", Some("t-local"), 1000),
            ("local-1:subagent:a1", None, 1001),
            ("blog-1", Some("t-blog"), 1002),
            ("blog-1:subagent:b1", None, 1003),
        ] {
            store
                .upsert_session(sid, tid, "claude-code", Some("main"), None, ts, None, false)
                .unwrap();
            store
                .append_event(sid, Some(0), ts, "assistant", None, "sharedterm", None)
                .unwrap();
        }
        store
            .conn()
            .execute(
                "INSERT INTO adopted_threads (thread_id, origin_root) VALUES ('t-blog', '/work/blog')",
                [],
            )
            .unwrap();

        let all = store.list_sessions(None, None, None, None, 10).unwrap();
        let origins: HashMap<_, _> = all
            .iter()
            .map(|s| (s.session_id.as_str(), s.origin.as_deref()))
            .collect();
        assert_eq!(origins["local-1"], None);
        assert_eq!(origins["local-1:subagent:a1"], None);
        assert_eq!(origins["blog-1"], Some("/work/blog"));
        assert_eq!(origins["blog-1:subagent:b1"], Some("/work/blog"));

        // `branch="main"` applies to local sessions only (both list and search).
        let local_list: Vec<_> = store
            .list_sessions(Some("main"), None, None, None, 10)
            .unwrap()
            .into_iter()
            .map(|s| s.session_id)
            .collect();
        assert_eq!(local_list, vec!["local-1:subagent:a1", "local-1"]);

        let main_hits = store
            .search("sharedterm", Some("main"), None, None, None, None, 10)
            .unwrap();
        assert_eq!(main_hits.len(), 2);
        assert!(main_hits.iter().all(|h| h.origin.is_none()));
    }

    #[test]
    fn role_weighted_search_boosts_decisions_and_suppresses_rem_self_echoes() {
        let store = Store::in_memory();
        store
            .upsert_session(
                "s1",
                None,
                "claude-code",
                Some("main"),
                None,
                1000,
                None,
                false,
            )
            .unwrap();
        let events = [
            ("tool_call", Some("mcp__rem__memory_append"), "mcp__rem__memory_append: {\"content\":\"cross-project adoption decision\"}"),
            ("tool_result", None, "{\"db_path\":\"/tmp/rem.db\",\"hits\":[{\"snippet\":\"cross-project adoption decision\"}]}"),
            ("decision", None, "User decision: cross-project adoption is automatic only."),
            // Pretty-printed rem output and a different server's memory tool.
            ("tool_result", None, "{\n  \"canonical_root\": \"/tmp\",\n  \"note\": \"cross-project adoption\"\n}"),
            ("tool_call", Some("mcp__memory__create_entities"), "cross-project adoption entity"),
            // Codex wraps the call and result in an exec script.
            ("tool_call", Some("exec"), "exec: await tools.mcp__rem__memory_search({query:\"cross-project adoption\"})"),
            ("tool_result", None, "Script completed\nOutput:\n[{\"type\":\"text\",\"text\":\"{\\\"db_path\\\":\\\"/tmp\\\",\\\"query\\\":\\\"cross-project adoption\\\"}\"}]"),
        ];
        for (i, (role, tool, text)) in events.into_iter().enumerate() {
            let seq = i as i64;
            store
                .append_event("s1", Some(seq), 1001 + seq, role, tool, text, None)
                .unwrap();
        }
        let search = |query, role| {
            store
                .search(query, None, role, None, None, None, 10)
                .unwrap()
        };
        let hits = search("cross-project adoption", None);
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].role, "decision");
        assert_eq!(
            hits[1].tool_name.as_deref(),
            Some("mcp__memory__create_entities")
        );
        assert_eq!(search("cross-project adoption", Some("tool_call")).len(), 3);
        assert!(search("cross-project AND nonexistentword", None).is_empty());
    }

    #[test]
    fn antigravity_wrappers_hide_only_rem_calls_before_limiting() {
        let store = Store::in_memory();
        store.seed_session("s", None, "antigravity", 1);
        let wrapper = |server, tool| {
            let args = serde_json::json!({
                "Arguments": {"query": "needle", "padding": "x".repeat(300)},
                "ServerName": server, "ToolName": tool,
            });
            format!("call_mcp_tool: {args}")
        };
        let calls = [
            wrapper("other", "memory_search"),
            wrapper("rem", "other_tool"),
            "call_mcp_tool: {\"Arguments\":\"needle".into(),
            "call_mcp_tool: {\"Arguments\":\"needle\",\"ServerName\":\"rem\"}".into(),
            wrapper("rem", "memory_search"),
        ];
        for (seq, content) in calls.iter().enumerate() {
            store
                .append_event(
                    "s",
                    Some(seq as i64),
                    seq as i64,
                    "tool_call",
                    Some("call_mcp_tool"),
                    content,
                    None,
                )
                .unwrap();
        }
        let search = |role, limit| {
            store
                .search("needle", None, role, None, None, None, limit)
                .unwrap()
        };
        let hits = search(None, 4);
        assert_eq!(hits.len(), 4);
        assert!(hits.iter().all(|h| h.seq != 4));
        assert_eq!(search(Some("tool_call"), 10).len(), 5);
    }

    #[test]
    fn search_excludes_only_the_exact_caller_session() {
        let store = Store::in_memory();
        for sid in ["live", "live:local:ordinary", "live:subagent:a", "older"] {
            store.seed_session(sid, None, "claude-code", 1000);
            store
                .append_event(sid, Some(0), 1000, "user", None, "roadmap", None)
                .unwrap();
        }
        let ids = |exclude| -> Vec<String> {
            let mut ids: Vec<_> = store
                .search("roadmap", None, None, None, None, exclude, 10)
                .unwrap()
                .into_iter()
                .map(|h| h.session_id)
                .collect();
            ids.sort();
            ids
        };
        assert_eq!(
            ids(None),
            ["live", "live:local:ordinary", "live:subagent:a", "older"]
        );
        assert_eq!(
            ids(Some("live")),
            ["live:local:ordinary", "live:subagent:a", "older"]
        );
    }

    #[test]
    fn relaxed_or_fallback() {
        let store = Store::in_memory();
        store
            .upsert_session("s1", None, "claude", Some("main"), None, 1000, None, false)
            .unwrap();
        store
            .append_event(
                "s1",
                Some(0),
                1001,
                "decision",
                None,
                "No idle cutoff for adopted threads.",
                None,
            )
            .unwrap();

        let search = |q| store.search(q, None, None, None, None, None, 5).unwrap();
        // Treat misplaced operators literally. Only the relaxed OR query finds "idle".
        for q in ["NOT NULL", "foo AND", "   "] {
            assert!(search(q).is_empty(), "{q}");
        }
        let hits = search("disable idle cutoff adopted threads");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].role, "decision");
    }

    #[test]
    fn ordinary_upserts_preserve_thread_mapping() {
        let store = Store::in_memory();
        let upsert = |thread, agent| {
            store
                .upsert_session("s", Some(thread), agent, None, None, 1, None, false)
                .unwrap();
            store
                .conn()
                .query_row("SELECT thread_id FROM sessions", [], |r| {
                    r.get::<_, Option<String>>(0)
                })
                .unwrap()
        };
        assert_eq!(upsert("   ", "codex"), None);
        assert_eq!(upsert("initial", "codex").as_deref(), Some("initial"));
        store
            .conn()
            .execute("UPDATE sessions SET thread_id = 'side'", [])
            .unwrap();
        assert_eq!(upsert("handoff", "codex").as_deref(), Some("side"));
        assert_eq!(upsert("manual", "agent").as_deref(), Some("side"));
        store
            .conn()
            .execute("UPDATE sessions SET thread_id = ''", [])
            .unwrap();
        assert_eq!(upsert("filled", "codex").as_deref(), Some("filled"));
    }

    #[test]
    fn replay_keeps_repeated_turns_when_ordinals_or_headers_move() {
        let store = Store::in_memory();
        store.seed_session("s", None, "codex", 1);
        let replay = |lines: &[(u64, &str)]| {
            let mut source = Transcript::new(&store, "log", 0);
            lines
                .iter()
                .map(|&(pos, text)| {
                    let event = ("user".into(), None, text.into(), None);
                    source.ingest("s", pos, None, 1, [event]).unwrap()
                })
                .sum::<usize>()
        };
        assert_eq!(replay(&[(100, "B"), (200, "B")]), 2);
        // Mix a pre-ordinal position link with a v7 link. The newly emitted
        // first line shifts both ordinals, then a larger header moves offsets.
        store
            .conn()
            .execute(
                "UPDATE transcript_events SET ordinal = NULL WHERE position = 100",
                [],
            )
            .unwrap();
        assert_eq!(replay(&[(0, "A"), (100, "B"), (200, "B")]), 1);
        assert_eq!(replay(&[(100, "A"), (200, "B"), (300, "B")]), 0);
        assert_eq!(replay(&[(200, "B"), (300, "B")]), 0);
        assert_eq!(replay(&[(200, "B"), (300, "B"), (400, "B")]), 1);
        // Without a timestamp, matching text alone cannot recover a moved turn.
        assert_eq!(replay(&[(500, "X"), (600, "Y"), (700, "Z"), (800, "B")]), 4);
    }

    #[test]
    fn replay_never_reuses_a_timestamp_match_or_crosses_parts() {
        let store = Store::in_memory();
        store.seed_session("s", None, "claude-code", 1);
        let line = |source: &mut Transcript, pos, texts: &[&str]| {
            let parts = texts
                .iter()
                .map(|text| ("user".into(), None, text.to_string(), None));
            source.ingest("s", pos, Some(42), 1, parts).unwrap()
        };
        assert_eq!(
            line(&mut Transcript::new(&store, "log", 0), 10, &["A", "B"]),
            2
        );
        // The first B is new, even though part 1 already contains B at the same time.
        for expected in [1, 0] {
            let mut source = Transcript::new(&store, "log", 0);
            assert_eq!(line(&mut source, 10, &["B", "B"]), expected);
            assert_eq!(line(&mut source, 20, &["B"]), expected);
        }
        let mut resumed = Transcript::new(&store, "log", 3);
        assert_eq!(line(&mut resumed, 30, &["B"]), 1);
        assert_eq!(
            line(&mut Transcript::new(&store, "other", 0), 10, &["B"]),
            1
        );
    }

    #[test]
    fn shifted_legacy_replay_does_not_claim_ambiguous_turns() {
        for case in ["other file", "note", "past cursor", "repeated timestamp"] {
            let store = Store::in_memory();
            store.seed_session("s", None, "codex", 1);
            let end = if case == "past cursor" { 1 } else { 3 };
            store
                .conn()
                .execute("INSERT INTO legacy_cursors VALUES ('log', ?1)", [end])
                .unwrap();
            if case == "other file" {
                store
                    .conn()
                    .execute("INSERT INTO legacy_cursors VALUES ('other', 2)", [])
                    .unwrap();
            }
            let role = if case == "note" { "note" } else { "user" };
            store
                .append_event("s", None, 1, role, None, "A", None)
                .unwrap();
            store
                .append_event("s", None, 2, "user", None, "B", None)
                .unwrap();
            if case == "repeated timestamp" {
                store
                    .append_event("s", None, 2, "user", None, "B", None)
                    .unwrap();
            }
            let rollouts = crate::sync::LegacyRollouts::default();
            let mut source = Transcript::new(&store, "log", 0);
            source.rollouts = Some(&rollouts);
            let event = ("user".into(), None, "B".into(), None);
            assert_eq!(
                source.ingest("s", 100, Some(2), 3, [event]).unwrap(),
                1,
                "{case}"
            );
        }
    }

    #[test]
    fn replay_matches_identical_legacy_turns_by_their_original_ordinal() {
        let store = Store::in_memory();
        store.seed_session("one", None, "codex", 1);
        for (ts, role, text) in [
            (10, "user", "A"),
            (15, "note", "manual"),
            (30, "user", "yes"),
        ] {
            store
                .append_event("one", None, ts, role, None, text, None)
                .unwrap();
        }
        for expected in [1, 0] {
            let mut transcript = Transcript::new(&store, "one.jsonl", 0);
            let mut added = 0;
            for (pos, ts, text) in [(100, 10, "A"), (200, 20, "yes"), (300, 30, "yes")] {
                let event = ("user".into(), None, text.into(), None);
                added += transcript
                    .ingest("one", pos, Some(ts), ts, [event])
                    .unwrap();
            }
            assert_eq!(added, expected);
        }
        let mut stmt = store.conn().prepare(
            "SELECT position, seq, ts FROM transcript_events JOIN events ON id = event_id ORDER BY position",
        ).unwrap();
        let rows = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<(i64, i64, i64)>>>()
            .unwrap();
        assert_eq!(rows, [(100, 0, 10), (200, 3, 20), (300, 2, 30)]);
    }

    #[test]
    fn caller_thread_claims_unowned_notes_before_the_first_handoff() {
        let store = Store::in_memory();
        let append = |sid: &str, thread: Option<&str>| {
            store
                .append_manual_event(
                    &format!("rem~s~{sid}"),
                    Some(sid),
                    None,
                    thread,
                    "agent",
                    None,
                    None,
                    1,
                    None,
                    "note",
                    "before sync",
                    None,
                )
                .unwrap();
        };
        let assign = |sid, thread| {
            store.seed_session(sid, Some(thread), "codex", 2);
        };
        append("one", None);
        append("one", Some("side"));
        assign("one", "parent");
        assert_eq!(
            store
                .read_thread("side", 0, None, ReadOptions::capped(0), &[])
                .unwrap()
                .events
                .len(),
            2
        );

        // An unused fallback must not pin a previously inherited owner.
        assign("two", "parent");
        append("two", None);
        append("two", Some("unused"));
        store
            .conn()
            .execute(
                "UPDATE sessions SET thread_id = 'corrected' WHERE session_id = 'two'",
                [],
            )
            .unwrap();
        assert_eq!(
            store.session_thread_id("rem~s~two").unwrap().as_deref(),
            Some("corrected")
        );
    }

    #[test]
    fn concurrent_manual_appends_allocate_distinct_seqs() {
        let path = env::temp_dir().join(format!("rem-concurrent-manual-{}.db", now_ms()));
        let start = std::sync::Arc::new(std::sync::Barrier::new(2));
        let worker = |tag: &'static str| {
            let store = Store::open(&path).unwrap();
            let start = start.clone();
            std::thread::spawn(move || {
                let mut seqs = Vec::new();
                start.wait();
                for i in 0..10 {
                    let (_, seq, tid) = store
                        .append_manual_event(
                            "rem~s~shared",
                            None,
                            Some("thread-shared"),
                            None,
                            "agent",
                            Some("main"),
                            None,
                            1000 + i,
                            None,
                            "note",
                            &format!("{tag}-{i}"),
                            None,
                        )
                        .unwrap();
                    assert_eq!(tid.as_deref(), Some("thread-shared"));
                    seqs.push(seq);
                }
                seqs
            })
        };

        let a = worker("a");
        let b = worker("b");
        let mut all_seqs = a.join().unwrap();
        all_seqs.extend(b.join().unwrap());
        all_seqs.sort_unstable();
        assert_eq!(all_seqs, (0..20).collect::<Vec<_>>());

        let store = Store::open(&path).unwrap();
        let events = store
            .read_session("rem~s~shared", 0, Some(30), ReadOptions::capped(4096), &[])
            .unwrap()
            .events;
        assert_eq!(events.len(), 20);
        drop(store);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }
}
