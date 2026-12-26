use crate::project::ProjectContext;
use crate::sync::ExtractedEvent;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::limits::Limit;
use rusqlite::{
    params, types::ValueRef, Connection, OpenFlags, OptionalExtension, Transaction,
    TransactionBehavior,
};
use serde::Serialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_EVENT_CHARS: usize = 32_768;
pub const RESPONSE_BUDGET: usize = 256 * 1024;
pub const RESPONSE_RESERVE: usize = 64;
const DEFAULT_READ_EVENTS: i64 = 21;
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const SCHEMA_VERSION: i64 = 10;

pub(crate) fn native_session_id(id: &str) -> &str {
    id.rsplit_once(":local:")
        .filter(|(_, s)| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .map_or(id, |(native, _)| native)
}

pub fn is_manual_session_id(session_id: &str) -> bool {
    session_id.starts_with("rem~")
}

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Open another app's SQLite db without creating or changing any file next to it.
pub(crate) fn open_foreign(path: &Path) -> Option<Connection> {
    let mode = if Path::new(&format!("{}-wal", path.display())).exists() {
        "mode=ro"
    } else {
        "immutable=1"
    };
    let p = crate::project::strip_verbatim(path.to_path_buf())
        .to_string_lossy()
        .replace('%', "%25")
        .replace('?', "%3f")
        .replace('#', "%23");
    let flags =
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI | OpenFlags::SQLITE_OPEN_NO_MUTEX;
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
    pub codex_id_hash: Option<u64>,
    pub fingerprint: Option<u64>,
    pub skip_scope: Option<u64>,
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
    fn from(e: rusqlite::Error) -> Self {
        Self::Storage(e.to_string())
    }
}

impl From<String> for AppendError {
    fn from(m: String) -> Self {
        Self::Storage(m)
    }
}

impl From<AppendError> for String {
    fn from(e: AppendError) -> Self {
        match e {
            AppendError::Conflict(m) | AppendError::Storage(m) => m,
        }
    }
}

/// Local ingestion and peer imports must compare the same sanitized values they write.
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
        let manual = is_manual_session_id(sid) || matches!(role, "handoff" | "decision" | "note");
        Ok(self
            .matches(row, Some(ts), !manual)?
            .then_some((row.get(0)?, row.get(1)?)))
    }

    fn matches(
        &self,
        row: &rusqlite::Row,
        ts: Option<i64>,
        allow_mtime_diff: bool,
    ) -> rusqlite::Result<bool> {
        let at: i64 = row.get(2)?;
        if ts.is_some_and(|t| t != at) && (!allow_mtime_diff || self.lossy()) {
            return Ok(false);
        }
        Ok(row.get_ref(3)?.as_str_or_null()? == self.tool.as_deref()
            && row.get_ref(4)?.as_str_or_null()? == self.files.as_deref())
    }

    fn lossy(&self) -> bool {
        [Some(self.content.as_ref()), self.tool.as_deref(), self.files.as_deref()]
            .into_iter()
            .flatten()
            .any(|s| s.contains("[REDACTED]") || s.contains("[PRIVATE KEY REDACTED]"))
    }
}

/// Per-file ingestion helper keeping source links, rewrite replay, and peer-fork routing atomic.
pub(crate) struct Transcript<'a> {
    store: &'a Store,
    path: &'a str,
    file_id: Option<i64>,
    has_links: bool,
    remaining: Option<HashSet<i64>>,
    local_tail: Option<(String, i64)>,
    pub next_seq: i64,
}

impl<'a> Transcript<'a> {
    pub fn new(store: &'a Store, path: &'a str, next_seq: i64) -> Self {
        Self {
            store,
            path,
            file_id: None,
            has_links: false,
            remaining: None,
            local_tail: None,
            next_seq,
        }
    }

    fn file_id(&mut self) -> rusqlite::Result<i64> {
        if let Some(id) = self.file_id {
            return Ok(id);
        }
        let db = self.store.conn();
        self.has_links = db
            .prepare_cached("INSERT INTO transcript_files(path) VALUES (?1) ON CONFLICT(path) DO NOTHING")?
            .execute([self.path])?
            == 0;
        let id: i64 = db
            .prepare_cached("SELECT id FROM transcript_files WHERE path = ?1")?
            .query_row([self.path], |r| r.get(0))?;
        if self.has_links && self.next_seq == 0 {
            let ids: HashSet<i64> = db
                .prepare_cached("SELECT event_id FROM transcript_events WHERE file_id = ?1")?
                .query_map([id], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            self.has_links = !ids.is_empty();
            self.remaining = Some(ids);
        }
        self.file_id = Some(id);
        Ok(id)
    }

    pub fn ingest(
        &mut self,
        sid: &str,
        position: u64,
        timestamp: Option<i64>,
        mtime: i64,
        events: impl IntoIterator<Item = ExtractedEvent>,
    ) -> Result<usize, AppendError> {
        let mut added = 0;
        for (part, (role, tool, content, files)) in events.into_iter().enumerate() {
            let file = self.file_id()?;
            let db = self.store.conn();
            let seq = self.next_seq;
            if self.local_tail.as_ref().is_none_or(|(id, _)| id != sid) {
                self.local_tail = self.store.next_event_seq(sid)?.map(|n| (sid.to_owned(), n));
            }
            let fork = self.local_tail.is_none();
            let local = fork.then(|| self.store.local_fork(sid)).transpose()?;
            let target = local.as_deref().unwrap_or(sid);
            let text = EventText::new(tool.as_deref(), &content, files.as_deref());
            let ts = timestamp.unwrap_or(mtime);

            if self.has_links
                && self.replay_linked(file, position, part, sid, target, &role, timestamp, &text)?
            {
                self.next_seq += 1;
                continue;
            }
            let existing = if fork {
                self.match_peer_turn(sid, &role, ts, &text)?
            } else {
                None
            };
            let id = match existing {
                Some(id) => id,
                None => self.append(target, fork, ts, &role, &text)?,
            };
            db.prepare_cached(
                "INSERT INTO transcript_events(event_id, file_id, position, part, ordinal)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )?
            .execute(params![id, file, position, part, seq])?;
            added += usize::from(existing.is_none());
            self.next_seq += 1;
        }
        Ok(added)
    }

    #[allow(clippy::too_many_arguments)]
    fn replay_linked(
        &mut self,
        file: i64,
        position: u64,
        part: usize,
        sid: &str,
        target: &str,
        role: &str,
        provider_ts: Option<i64>,
        text: &EventText<'_>,
    ) -> Result<bool, AppendError> {
        let db = self.store.conn();
        let seq = self.next_seq;
        let mut stmt = db.prepare_cached(
            "SELECT id, is_remote, ts, tool_name, files_touched, role = ?6 AND content = ?7,
                    x.anchored, x.aligned
             FROM (
                SELECT event_id, 1 AS anchored, position = ?4 AS aligned
                FROM transcript_events INDEXED BY idx_transcript_ordinal
                WHERE file_id = ?1 AND ordinal = ?3 AND part = ?2 AND position <= ?4
                UNION ALL
                SELECT event_id, 1, 0 FROM transcript_events
                WHERE file_id = ?1 AND position = ?4 AND part = ?2 AND ordinal IS NOT ?3
                UNION ALL
                SELECT event_id, 1, 0 FROM transcript_events INDEXED BY idx_transcript_ordinal
                WHERE file_id = ?1 AND ordinal = ?3 AND part = ?2 AND position > ?4
                UNION ALL
                SELECT t.event_id, 0, 0 FROM events e CROSS JOIN transcript_events t ON t.event_id = e.id
                WHERE e.ts = ?9 AND t.file_id = ?1 AND t.part = ?2 AND t.ordinal IS NOT ?3 AND t.position != ?4
             ) x CROSS JOIN events ON id = x.event_id
             WHERE session_id IN (?5, ?8)",
        )?;
        let replay_ts = self.remaining.as_ref().and(provider_ts);
        let mut rows = stmt.query(params![
            file, part, seq, position, sid, role, text.content, target, replay_ts
        ])?;
        let mut conflict = false;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            if self.remaining.as_ref().is_some_and(|ids| !ids.contains(&id)) {
                continue;
            }
            let remote: bool = row.get(1)?;
            if row.get::<_, bool>(5)? && text.matches(row, provider_ts, remote)? {
                if let Some(ids) = &mut self.remaining {
                    ids.remove(&id);
                    self.has_links = !ids.is_empty();
                }
                if !row.get::<_, bool>(7)? {
                    drop(rows);
                    db.prepare_cached(
                        "UPDATE transcript_events SET position = ?2, ordinal = ?3 WHERE event_id = ?1",
                    )?
                    .execute(params![id, position, seq])?;
                }
                return Ok(true);
            }
            conflict |= sid != target && !remote && row.get::<_, bool>(6)?;
        }
        if conflict {
            return Err(AppendError::Conflict(format!(
                "unresolved local turn conflict in {} at {seq}",
                redact_secrets_cow(target)
            )));
        }
        Ok(false)
    }

    fn match_peer_turn(
        &self,
        sid: &str,
        role: &str,
        ts: i64,
        text: &EventText<'_>,
    ) -> rusqlite::Result<Option<i64>> {
        let mut stmt = self.store.conn().prepare_cached(
            "SELECT e.id, e.is_remote, e.ts, e.tool_name, e.files_touched
             FROM events e LEFT JOIN transcript_events x ON x.event_id = e.id
             WHERE e.session_id = ?1 AND e.seq = ?2 AND e.is_remote AND x.event_id IS NULL
               AND e.role = ?3 AND e.content = ?4",
        )?;
        let mut rows = stmt.query(params![sid, self.next_seq, role, text.content])?;
        while let Some(row) = rows.next()? {
            if text.matches(row, Some(ts), true)? {
                return Ok(Some(row.get(0)?));
            }
        }
        Ok(None)
    }

    fn append(
        &mut self,
        target: &str,
        fork: bool,
        ts: i64,
        role: &str,
        text: &EventText<'_>,
    ) -> rusqlite::Result<i64> {
        let slot = if let (false, Some((_, next))) = (fork, &mut self.local_tail) {
            let slot = *next;
            *next += 1;
            slot
        } else {
            self.store
                .next_event_seq(target)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?
        };
        self.store.append_content(target, slot, ts, role, text)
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
    pub max_chars_per_event: Option<usize>,
    pub max_bytes: Option<usize>,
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

const SEARCH: &str = concat!(
    "WITH top AS MATERIALIZED (SELECT e.id, bm25(events_fts, 1.0, 1.5) * CASE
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
    SELECT e.session_id, s.thread_id, e.seq, e.ts, s.agent, s.branch, e.role, e.tool_name, e.files_touched,
           snippet(events_fts, 0, '[', ']', '...', 28), top.score, a.origin_root, COALESCE(s.title, p.title)
    FROM (SELECT 1 FROM top LIMIT 1)
      CROSS JOIN events_fts
      CROSS JOIN top ON top.id = events_fts.rowid
      CROSS JOIN events e ON e.id = top.id
      JOIN sessions s ON s.session_id = e.session_id",
    parent_and_origin!(),
    "WHERE events_fts MATCH ?1
    ORDER BY top.score, e.ts DESC, top.id ASC"
);

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS sessions (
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
    is_echo       INTEGER GENERATED ALWAYS AS (CASE role
        WHEN 'tool_call' THEN CASE WHEN tool_name = 'call_mcp_tool' THEN
            CASE WHEN json_valid(substr(content, length('call_mcp_tool:') + 1)) THEN
                json_extract(substr(content, length('call_mcp_tool:') + 1), '$.ServerName') IS 'rem'
                AND COALESCE(json_extract(substr(content, length('call_mcp_tool:') + 1), '$.ToolName'), '') GLOB 'memory_*'
            ELSE 0 END
        ELSE (COALESCE(tool_name, '') || ' ' || substr(content, 1, 200)) GLOB '*mcp_*rem_*memory_*' END
        WHEN 'tool_result' THEN
            replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{canonical_root:*'
            OR replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{db_path:*'
            OR replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{end_seq:*'
            OR replace(replace(replace(replace(substr(content, 1, 160), '\', ''), '"', ''), ' ', ''), char(10), '') GLOB '*{row_count:*'
        ELSE 0 END) VIRTUAL,
    UNIQUE(session_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts DESC);
CREATE INDEX IF NOT EXISTS idx_events_role ON events(role);
CREATE INDEX IF NOT EXISTS idx_events_rank ON events(id, role, ts, session_id, is_echo, files_touched);
CREATE INDEX IF NOT EXISTS idx_events_thread ON events(session_id, ts, seq, role);
CREATE INDEX IF NOT EXISTS idx_sessions_updated_at ON sessions(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_thread ON sessions(thread_id);

CREATE VIRTUAL TABLE IF NOT EXISTS events_fts USING fts5(
    content,
    files_touched,
    content='events',
    content_rowid='id',
    tokenize='porter unicode61'
);

CREATE TRIGGER IF NOT EXISTS events_ai AFTER INSERT ON events BEGIN
    INSERT INTO events_fts(rowid, content, files_touched) VALUES (new.id, new.content, COALESCE(new.files_touched, ''));
END;
CREATE TRIGGER IF NOT EXISTS events_ad AFTER DELETE ON events BEGIN
    INSERT INTO events_fts(events_fts, rowid, content, files_touched) VALUES ('delete', old.id, old.content, COALESCE(old.files_touched, ''));
END;
CREATE TRIGGER IF NOT EXISTS events_au AFTER UPDATE ON events BEGIN
    INSERT INTO events_fts(events_fts, rowid, content, files_touched) VALUES ('delete', old.id, old.content, COALESCE(old.files_touched, ''));
    INSERT INTO events_fts(rowid, content, files_touched) VALUES (new.id, new.content, COALESCE(new.files_touched, ''));
END;

CREATE TABLE IF NOT EXISTS ingest_cursors (
    file_path     TEXT PRIMARY KEY,
    byte_offset   INTEGER NOT NULL,
    mtime_ms      INTEGER NOT NULL,
    next_seq      INTEGER NOT NULL DEFAULT 0,
    codex_id_hash INTEGER,
    fingerprint   INTEGER,
    skip_scope    INTEGER
);

CREATE TABLE IF NOT EXISTS transcript_files (
    id   INTEGER PRIMARY KEY,
    path TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS transcript_events (
    event_id INTEGER PRIMARY KEY REFERENCES events(id),
    file_id  INTEGER NOT NULL REFERENCES transcript_files(id),
    position INTEGER NOT NULL,
    ordinal  INTEGER,
    part     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_transcript_position ON transcript_events(file_id, position, part);
CREATE INDEX IF NOT EXISTS idx_transcript_ordinal ON transcript_events(file_id, ordinal, part);

CREATE TABLE IF NOT EXISTS manual_links (
    provider_id TEXT PRIMARY KEY,
    manual_id   TEXT NOT NULL UNIQUE REFERENCES sessions(session_id)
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
    id                INTEGER PRIMARY KEY CHECK (id = 1),
    replica_id        TEXT,
    legacy_suffix     TEXT,
    project_key       TEXT,
    target_hash       TEXT,
    published_oid     TEXT,
    last_exported_id  INTEGER NOT NULL DEFAULT 0,
    export_seq        INTEGER NOT NULL DEFAULT 0,
    meta_hash         TEXT,
    meta_gen          INTEGER NOT NULL DEFAULT 1,
    exported_meta_gen INTEGER NOT NULL DEFAULT 0,
    exported_label    TEXT,
    last_error        TEXT
);

INSERT OR IGNORE INTO remote_state (id, replica_id) VALUES (1, lower(hex(randomblob(8))));
UPDATE remote_state SET legacy_suffix = substr(replica_id, 1, 8) WHERE id = 1 AND legacy_suffix IS NULL;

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
);
"#;

impl Store {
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

    fn init_schema(&self) -> Result<(), String> {
        let version = |c: &Connection| -> Result<i64, String> {
            c.pragma_query_value(None, "user_version", |r| r.get(0))
                .map_err(|e| format!("failed to read schema version: {e}"))
        };
        if version(&self.conn)? >= SCHEMA_VERSION {
            return Ok(());
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(|e| format!("failed to start schema init: {e}"))?;
        let ver = version(&tx)?;
        if ver >= SCHEMA_VERSION {
            return Ok(());
        }
        match ver {
            0 => {
                tx.execute_batch(SCHEMA_SQL)
                    .map_err(|e| format!("failed to initialize schema: {e}"))?;
                for (name, action) in [("insert", "INSERT"), ("update", "UPDATE OF thread_id")] {
                    tx.execute_batch(&format!(
                        "CREATE TRIGGER IF NOT EXISTS link_manual_{name} AFTER {action} ON sessions
                         WHEN NEW.thread_id IS NOT NULL AND NEW.session_id NOT GLOB 'rem~*' AND NEW.machine_id IS NULL
                         BEGIN
                            UPDATE sessions SET thread_id = NEW.thread_id
                            WHERE session_id IN (
                                SELECT manual_id FROM manual_links WHERE provider_id = NEW.session_id
                                OR (NEW.session_id GLOB '*:local:????????'
                                    AND provider_id = substr(NEW.session_id, 1, length(NEW.session_id) - 15))
                            ) AND machine_id IS NULL AND thread_id IS NOT NEW.thread_id;
                         END;"
                    ))
                    .map_err(|e| format!("creating manual link trigger failed: {e}"))?;
                }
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
                        "CREATE TRIGGER IF NOT EXISTS remote_meta_{name} AFTER {action}
                         BEGIN UPDATE remote_state SET meta_gen = meta_gen + 1 WHERE id = 1; END;"
                    ))
                    .map_err(|e| format!("creating remote metadata trigger failed: {e}"))?;
                }
            }
            9 => {
                for col in ["codex_id_hash", "fingerprint", "skip_scope"] {
                    let exists: bool = tx
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM pragma_table_xinfo('ingest_cursors') WHERE name = ?1)",
                            [col],
                            |r| r.get(0),
                        )
                        .map_err(|e| e.to_string())?;
                    if !exists {
                        tx.execute(&format!("ALTER TABLE ingest_cursors ADD COLUMN {col} INTEGER"), [])
                            .map_err(|e| format!("upgrading ingest_cursors.{col} failed: {e}"))?;
                    }
                }
            }
            _ => {
                return Err(format!(
                    "unsupported rem.db schema v{ver}; remove {} and re-run `rem init`",
                    self.db_path.display()
                ));
            }
        }
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)
            .and_then(|_| tx.commit())
            .map_err(|e| format!("failed to commit schema init: {e}"))
    }

    pub(crate) fn load_all_cursors(&self, scope: u64) -> rusqlite::Result<HashMap<String, Cursor>> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT file_path, byte_offset, mtime_ms, next_seq, codex_id_hash, fingerprint, skip_scope
             FROM ingest_cursors",
        )?;
        let rows = stmt.query_map([], |r| {
            let seq: i64 = r.get(3)?;
            let skip_scope = r.get::<_, Option<i64>>(6)?.map(|v| v as u64);
            let codex_id_hash = r
                .get::<_, Option<i64>>(4)?
                .map(|v| v as u64)
                .filter(|_| seq != 0 || skip_scope == Some(scope));
            Ok((
                r.get(0)?,
                Cursor {
                    offset: r.get(1)?,
                    mtime: r.get(2)?,
                    seq,
                    codex_id_hash,
                    fingerprint: r.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                    skip_scope,
                },
            ))
        })?;
        rows.collect()
    }

    pub fn query_read_only(&mut self, sql: &str, max_rows: usize) -> Result<QueryResult, String> {
        let conn = match &self.ro_conn {
            Some(c) => c,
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
        let title = title.map(redact_secrets_cow);
        let custom = i64::from(overwrite_title && title.is_some());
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
                id, thread_id, agent, branch, git_sha, ts, title.as_deref(), overwrite_title, custom
            ])
            .map_err(|e| format!("upsert_session failed: {e}"))
        };
        if apply(session_id)? == 0 && apply(&self.local_fork(session_id)?)? == 0 {
            return Err(format!("local fork of {session_id} belongs to a peer"));
        }
        Ok(())
    }

    fn local_fork(&self, sid: &str) -> Result<String, String> {
        let err = |e: rusqlite::Error| format!("failed to resolve local fork: {e}");
        let suffix: String = self
            .conn
            .prepare_cached("SELECT legacy_suffix FROM remote_state WHERE id = 1")
            .and_then(|mut s| s.query_row([], |r| r.get(0)))
            .map_err(err)?;
        let mut peer = self
            .conn
            .prepare_cached("SELECT 1 FROM sessions WHERE session_id = ?1 AND machine_id IS NOT NULL")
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

    pub(crate) fn session_thread_id(&self, session_id: &str) -> Result<Option<String>, String> {
        self.conn
            .prepare_cached("SELECT thread_id FROM sessions WHERE session_id = ?1")
            .and_then(|mut s| s.query_row([session_id], |r| r.get(0)))
            .optional()
            .map(Option::flatten)
            .map_err(|e| format!("session_thread_id failed: {e}"))
    }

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
        self.conn
            .prepare_cached(
                "INSERT INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )?
            .insert(params![sid, seq, ts, role, text.tool, text.content, text.files])
    }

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
        let peer_owned = |sid: &str| {
            self.conn
                .prepare_cached("SELECT 1 FROM sessions WHERE session_id = ?1 AND machine_id IS NOT NULL")
                .and_then(|mut s| s.exists([sid]))
                .map_err(|e| e.to_string())
        };
        let writable;
        let sid = if peer_owned(session_id)? {
            writable = self.local_fork(session_id)?;
            &writable
        } else {
            session_id
        };
        let existing_thread = self.session_thread_id(sid)?;
        if let (Some(old), Some(new)) = (existing_thread.as_deref(), explicit_thread_id) {
            if old != new {
                return Err(format!(
                    "manual session '{sid}' already belongs to thread '{old}'; refusing to reassign to '{new}'"
                ));
            }
        }
        let unowned = existing_thread.is_none();
        let resolved_thread = match explicit_thread_id
            .map(str::to_owned)
            .or(existing_thread)
            .or_else(|| fallback_thread_id.map(str::to_owned))
        {
            Some(t) => Some(t),
            None => match parent_session_id {
                Some(p) if peer_owned(p)? => self
                    .session_thread_id(&self.local_fork(p)?)?
                    .or(self.session_thread_id(p)?),
                Some(p) => self.session_thread_id(p)?,
                None => None,
            },
        };

        self.upsert_session(sid, resolved_thread.as_deref(), agent, branch, git_sha, ts, title, title.is_some())?;
        if let Some(parent) = parent_session_id {
            if explicit_thread_id.is_some() || (unowned && fallback_thread_id.is_some()) {
                self.conn
                    .execute("DELETE FROM manual_links WHERE manual_id = ?1", [sid])
                    .map_err(|e| format!("pinning manual thread failed: {e}"))?;
            } else if unowned {
                self.conn
                    .execute(
                        "INSERT INTO manual_links(provider_id, manual_id) VALUES (?1, ?2) ON CONFLICT(provider_id) DO NOTHING",
                        params![parent, sid],
                    )
                    .map_err(|e| format!("linking manual session failed: {e}"))?;
            }
        }
        let text = EventText::new(None, raw_content, files_touched);
        let seq = self
            .next_event_seq(sid)
            .map_err(|e| e.to_string())?
            .ok_or("manual session is not writable")?;
        self.append_content(sid, seq, ts, role, &text)
            .map_err(|e| format!("append manual event failed: {e}"))?;
        tx.commit().map_err(|e| format!("commit manual append tx failed: {e}"))?;
        Ok((sid.to_owned(), seq, resolved_thread))
    }

    pub fn list_sessions(
        &self,
        branch: Option<&str>,
        agent: Option<&str>,
        thread_id: Option<&str>,
        since_ms: Option<i64>,
        limit: i64,
    ) -> Result<Vec<SessionSummary>, String> {
        let mut stmt = self
            .conn
            .prepare_cached(concat!(
                "SELECT s.session_id, s.thread_id, s.agent, s.branch, s.git_sha, s.started_at, s.updated_at, s.title,
                        (SELECT COUNT(*) FROM events e WHERE e.session_id = s.session_id),
                        a.origin_root, COALESCE(rp.label, s.machine_id)
                 FROM sessions s",
                parent_and_origin!(),
                "LEFT JOIN remote_peers rp ON rp.machine_id = s.machine_id
                 WHERE (?1 IS NULL OR (s.branch = ?1 AND a.origin_root IS NULL))
                   AND (?2 IS NULL OR s.agent = ?2)
                   AND (?3 IS NULL OR s.thread_id = ?3)
                   AND (?4 IS NULL OR s.updated_at >= ?4)
                   AND (s.session_id NOT GLOB '*:local:????????'
                        OR EXISTS (SELECT 1 FROM events WHERE session_id = s.session_id))
                 ORDER BY s.updated_at DESC LIMIT ?5"
            ))
            .map_err(|e| format!("list_sessions failed: {e}"))?;
        stmt.query_map(params![branch, agent, thread_id, since_ms, limit.clamp(1, 200)], |r| {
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
        .and_then(|rows| rows.collect())
        .map_err(|e| format!("list_sessions failed: {e}"))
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
            let mut stmt = self.conn.prepare_cached(SEARCH)?;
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
        run_fts_query(query, |found| !found, |q| {
            stmt.query_row(params![q, role, file, since_ms, exclude_session], |r| r.get(0))
        })
    }

    pub fn read_session(
        &self,
        session_id: &str,
        start_seq: i64,
        end_seq: Option<i64>,
        opts: ReadOptions,
        roles: &[&str],
    ) -> Result<ReadPage, String> {
        let limit = if end_seq.is_some() { 200 } else { DEFAULT_READ_EVENTS };
        let mut stmt = self
            .conn
            .prepare_cached(
                "SELECT id, session_id, seq, ts, role, tool_name, content, files_touched
                 FROM events
                 WHERE session_id = ?1 AND seq >= ?2 AND (?3 IS NULL OR seq <= ?3)
                   AND (?4 IS NULL OR instr(?4, ',' || role || ',') > 0)
                 ORDER BY seq ASC LIMIT ?5",
            )
            .map_err(|e| format!("read_session prepare failed: {e}"))?;
        collect_events(&mut stmt, params![session_id, start_seq, end_seq, roles_csv(roles), limit + 1], limit as usize, opts, None)
    }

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
            .map_or(DEFAULT_READ_EVENTS, |end| end.saturating_sub(offset).saturating_add(1))
            .clamp(1, 200);
        let mut stmt = self
            .conn
            .prepare_cached(
                "SELECT e.id, e.session_id, e.seq, e.ts
                 FROM events e JOIN sessions s ON s.session_id = e.session_id
                 WHERE s.thread_id = ?1 AND (?4 IS NULL OR instr(?4, ',' || e.role || ',') > 0)
                 ORDER BY e.ts ASC, e.session_id ASC, e.seq ASC LIMIT ?2 OFFSET ?3",
            )
            .map_err(|e| format!("read_thread prepare failed: {e}"))?;
        let body = self
            .conn
            .prepare_cached("SELECT role, tool_name, content, files_touched FROM events WHERE id = ?1")
            .map_err(|e| format!("read_thread prepare failed: {e}"))?;
        let mut page = collect_events(&mut stmt, params![thread_id, limit + 1, offset, roles_csv(roles)], limit as usize, opts, Some(body))?;
        page.next_start = page.next_start.map(|_| offset + page.events.len() as i64);
        Ok(page)
    }

    pub fn stats(&self) -> Result<DbStats, String> {
        let count = |sql| self.conn.query_row(sql, [], |r| r.get(0)).map_err(|e| e.to_string());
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

pub(crate) fn serialized_json_len<T: Serialize>(val: &T) -> Result<usize, String> {
    struct Counter(usize);
    impl io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut c = Counter(0);
    serde_json::to_writer(&mut c, val).map_err(|e| e.to_string())?;
    Ok(c.0)
}

fn collect_events(
    stmt: &mut rusqlite::CachedStatement<'_>,
    params: impl rusqlite::Params,
    limit: usize,
    opts: ReadOptions,
    mut body: Option<rusqlite::CachedStatement<'_>>,
) -> Result<ReadPage, String> {
    let mut rows = stmt.query(params).map_err(|e| format!("read query failed: {e}"))?;
    let row_err = |e| format!("read row error: {e}");
    let mut page = ReadPage::default();
    let mut used = 0;
    while let Some(r) = rows.next().map_err(row_err)? {
        if page.events.len() == limit {
            page.next_start = Some(r.get(2).map_err(row_err)?);
            break;
        }
        let (id, session_id, seq, ts) = r.try_into().map_err(row_err)?;
        let (role, tool_name, mut content, files_touched): (String, _, String, _) = match &mut body {
            Some(s) => s.query_row([id], |row| row.try_into()).map_err(row_err)?,
            None => (
                r.get(4).map_err(row_err)?,
                r.get(5).map_err(row_err)?,
                r.get(6).map_err(row_err)?,
                r.get(7).map_err(row_err)?,
            ),
        };
        let cap = opts
            .max_chars_per_event
            .unwrap_or_else(|| if role.starts_with("tool_") { 4_000 } else { 0 });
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
        ctx.canonical_root.display(),
        ctx.db_path.display()
    ))
}

fn owners_match(stored: &str, expected: &str) -> bool {
    if stored == expected {
        return true;
    }
    #[cfg(windows)]
    for prefix in ["git:", "dir:"] {
        if let (Some(a), Some(b)) = (stored.strip_prefix(prefix), expected.strip_prefix(prefix)) {
            return crate::project::comparable_path(Path::new(a))
                == crate::project::comparable_path(Path::new(b));
        }
    }
    false
}

fn verify_owner(conn: &Connection, ctx: &ProjectContext, allow_unbound: bool) -> Result<(), String> {
    let has_meta: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='db_meta')",
            [],
            |r| r.get(0),
        )
        .map_err(|e| e.to_string())?;
    let actual = if has_meta {
        conn.query_row("SELECT value FROM db_meta WHERE key='owner'", [], |r| r.get::<_, String>(0))
            .optional()
            .map_err(|e| e.to_string())?
    } else {
        None
    };
    let path = ctx.db_path.display();
    match actual {
        Some(owner) if owners_match(&owner, &ctx.owner_key()) => Ok(()),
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
    store
        .conn
        .execute("INSERT OR IGNORE INTO db_meta (key, value) VALUES ('owner', ?1)", [ctx.owner_key()])
        .map_err(|e| format!("failed to bind db owner: {e}"))?;
    if ctx.db_is_override {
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
    Store::open_with_flags(&ctx.db_path, OpenFlags::default() & !OpenFlags::SQLITE_OPEN_CREATE)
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

    for (limit, value) in [
        (Limit::SQLITE_LIMIT_LENGTH, 4 * 1024 * 1024),
        (Limit::SQLITE_LIMIT_SQL_LENGTH, 65_536),
        (Limit::SQLITE_LIMIT_COLUMN, 64),
        (Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 4_096),
    ] {
        conn.set_limit(limit, value)
            .map_err(|e| format!("failed to set read-only limit: {e}"))?;
    }

    conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Select | AuthAction::Read { .. } | AuthAction::Recursive => Authorization::Allow,
        AuthAction::Function { function_name }
            if !function_name.eq_ignore_ascii_case("load_extension")
                && !function_name.eq_ignore_ascii_case("fts3_tokenizer") =>
        {
            Authorization::Allow
        }
        AuthAction::Pragma { pragma_name: "data_version", pragma_value: None }
        | AuthAction::Pragma {
            pragma_name: "table_info" | "table_xinfo" | "index_list" | "index_info" | "index_xinfo",
            ..
        } => Authorization::Allow,
        _ => Authorization::Deny,
    }))
    .map_err(|e| format!("failed to set read-only authorizer: {e}"))?;

    Ok(conn)
}

pub(crate) fn exec_read_only_query(
    conn: &Connection,
    sql: &str,
    max_rows: usize,
) -> Result<QueryResult, String> {
    let deadline = Instant::now() + QUERY_TIMEOUT;
    conn.progress_handler(1000, Some(move || Instant::now() >= deadline))
        .map_err(|e| format!("failed to set query timeout handler: {e}"))?;
    let result = collect_query_rows(conn, sql.trim(), max_rows.clamp(1, 500));
    let clear = conn
        .progress_handler(0, None::<fn() -> bool>)
        .map_err(|e| format!("failed to clear query timeout handler: {e}"));
    result.and_then(|res| clear.map(|()| res)).map_err(|e| truncate_utf8(&e, 4096))
}

fn collect_query_rows(conn: &Connection, sql: &str, cap: usize) -> Result<QueryResult, String> {
    if sql.is_empty() {
        return Err("empty SQL query".into());
    }
    let mut stmt = conn.prepare(sql).map_err(|e| format!("SQL prepare error: {e}"))?;
    if !stmt.readonly() || stmt.column_count() == 0 {
        return Err("only read-only queries returning rows are permitted".into());
    }
    let cols: Vec<String> = stmt.column_names().into_iter().map(String::from).collect();
    let mut rows = stmt.query([]).map_err(|e| format!("SQL query error: {e}"))?;
    let mut result = QueryResult::default();
    let mut used = 0;
    while let Some(row) = rows.next().map_err(|e| format!("SQL row error: {e}"))? {
        if result.rows.len() == cap {
            result.truncated = true;
            break;
        }
        let mut obj = Map::new();
        for (i, name) in cols.iter().enumerate() {
            let val = match row.get_ref(i).map_err(|e| e.to_string())? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(n) => Value::from(n),
                ValueRef::Real(f) => Value::from(f),
                ValueRef::Text(b) => Value::String(truncate_utf8(&String::from_utf8_lossy(b), 8192)),
                ValueRef::Blob(b) => Value::String(format!("<blob {} bytes>", b.len())),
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
    let mut res = run(query)
        .or_else(|_| run(&escape_fts_query(query, true)))
        .or_else(|_| run(&escape_fts_query(query, false)));
    if res.as_ref().is_ok_and(empty) {
        if let Some(relaxed) = relaxed_or_query(query) {
            res = run(&relaxed);
        }
    }
    res.map_err(|e| format!("search query failed: {e}"))
}

fn quote_fts(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn escape_fts_query(raw: &str, keep_ops: bool) -> String {
    let tokens: Vec<String> = raw
        .split_whitespace()
        .map(|t| match t {
            "AND" | "OR" | "NOT" if keep_ops => t.to_string(),
            _ => quote_fts(t),
        })
        .collect();
    if tokens.is_empty() { "\"\"".into() } else { tokens.join(" ") }
}

fn relaxed_or_query(raw: &str) -> Option<String> {
    if raw.contains('"') {
        return None;
    }
    let words: Vec<&str> = raw.split_whitespace().collect();
    if words.len() < 2 || words.iter().any(|w| matches!(*w, "AND" | "OR" | "NOT")) {
        return None;
    }
    Some(words.into_iter().map(quote_fts).collect::<Vec<_>>().join(" OR "))
}

pub fn sanitize_content_cow(input: &str) -> Cow<'_, str> {
    let redacted = redact_secrets_cow(input);
    if redacted.len() > MAX_EVENT_CHARS && !already_truncated(&redacted) {
        Cow::Owned(truncate_utf8(&redacted, MAX_EVENT_CHARS))
    } else {
        redacted
    }
}

fn already_truncated(s: &str) -> bool {
    s.len() <= MAX_EVENT_CHARS + 48
        && s.rsplit_once("\n...[truncated ").is_some_and(|(body, rest)| {
            (MAX_EVENT_CHARS - 3..=MAX_EVENT_CHARS).contains(&body.len())
                && rest.strip_suffix(" bytes]").is_some_and(|n| n.parse::<usize>().is_ok())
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
    format!("{}\n...[truncated {} bytes]", &s[..end], s.len().saturating_sub(end))
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

fn is_token_byte(b: u8) -> bool {
    is_word_byte(b) || b == b'.'
}

/// Single-pass, zero-allocation (when clean) secret redactor.
pub fn redact_secrets_cow(input: &str) -> Cow<'_, str> {
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut out: Option<String> = None;
    let mut last_copied = 0usize;
    let mut checked_until = 0;
    let mut prev_emitted: Option<u8> = None;
    let mut i = 0usize;

    while i < len {
        let rest = &bytes[i..];
        if bytes[i] == b'-' && i >= checked_until && rest.starts_with(b"-----BEGIN ") {
            let after = &input[i..];
            let line_end = after.find('\n').unwrap_or(after.len());
            if let Some(pos) = after[..line_end].find("PRIVATE KEY-----") {
                let buf = out.get_or_insert_with(|| String::with_capacity(len));
                buf.push_str(&input[last_copied..i]);
                buf.push_str("[PRIVATE KEY REDACTED]");
                prev_emitted = Some(b']');
                let tail = &after[pos + 16..];
                i = tail.find("-----END ").map_or(len, |e| {
                    let end_line = tail[e..].find('\n').unwrap_or(tail.len() - e);
                    i + pos + 16 + e + end_line
                });
                last_copied = i;
                continue;
            }
            checked_until = i + line_end;
            i += 11;
            continue;
        }
        let prefixes: &[&[u8]] = match bytes[i] {
            b's' => &[b"sk-ant-", b"sk-proj-", b"sk-"],
            b'g' => &[b"ghp_", b"gho_", b"ghu_", b"ghs_", b"github_pat_"],
            b'x' => &[b"xoxb-", b"xoxp-"],
            b'A' => &[b"AKIA", b"AIza"],
            b'B' => &[b"Bearer "],
            _ => {
                i += 1;
                continue;
            }
        };
        let prev = if i > last_copied { Some(bytes[i - 1]) } else { prev_emitted };
        let at_boundary = prev.is_none_or(|c| !is_word_byte(c));
        let mut matched = false;
        if at_boundary {
            for &pfx in prefixes {
                if rest.starts_with(pfx) {
                    let n = rest[pfx.len()..].iter().take_while(|&&c| is_token_byte(c)).count();
                    if n >= 16 {
                        let buf = out.get_or_insert_with(|| String::with_capacity(len));
                        buf.push_str(&input[last_copied..i + pfx.len()]);
                        buf.push_str("[REDACTED]");
                        prev_emitted = Some(b']');
                        i += pfx.len() + n;
                        last_copied = i;
                        matched = true;
                        break;
                    }
                }
            }
        }
        if !matched {
            i += 1;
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
