use rusqlite::{params, types::ValueRef, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior};
use serde::Serialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_EVENT_CHARS: usize = 32_768;
pub const MANUAL_SESSION_PREFIX: &str = "rem~";
const DEFAULT_READ_EVENTS: i64 = 21;
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const SCHEMA_VERSION: i64 = 3;

pub fn is_manual_session_id(session_id: &str) -> bool {
    session_id.starts_with(MANUAL_SESSION_PREFIX)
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
    c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(())).ok()?;
    Some(c)
}

pub struct Store {
    conn: Connection,
    db_path: PathBuf,
    ro_conn: Option<Connection>,
    pub(crate) last_t3_sync: Option<crate::t3::SyncStamp>,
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

#[derive(Debug)]
pub struct ReadPage {
    pub events: Vec<EventRecord>,
    pub next_start: Option<i64>,
}

// Compare exactly the values that will be persisted, including on legacy replay.
struct EventPayload<'a> {
    tool: Option<Cow<'a, str>>,
    content: Cow<'a, str>,
    files: Option<Cow<'a, str>>,
}

impl<'a> EventPayload<'a> {
    fn new(tool: Option<&'a str>, content: &'a str, files: Option<&'a str>) -> Self {
        Self {
            tool: tool.map(redact_secrets_cow),
            content: sanitize_content_cow(content),
            files: files.map(redact_secrets_cow),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct DbStats {
    pub sessions: i64,
    pub events: i64,
    pub cursors: i64,
}

/// Scoped to the file's write transaction. A position is a JSONL line's byte
/// offset or an Antigravity step index. A single record may emit several parts.
pub(crate) struct Transcript<'a> {
    store: &'a Store,
    path: &'a str,
    file_id: Option<i64>,
    legacy_end: i64,
    pub next_seq: i64,
}

impl<'a> Transcript<'a> {
    pub fn new(store: &'a Store, path: &'a str, next_seq: i64) -> Self {
        Self {
            store,
            path,
            file_id: None,
            legacy_end: 0,
            next_seq,
        }
    }

    pub fn ingest(
        &mut self,
        sid: &str,
        position: u64,
        ts: i64,
        events: impl IntoIterator<Item = crate::sync::ExtractedEvent>,
    ) -> Result<usize, String> {
        if is_manual_session_id(sid) {
            return Err(format!(
                "refusing to ingest into reserved manual session '{sid}'"
            ));
        }
        let mut added = 0;
        for (part, event) in events.into_iter().enumerate() {
            added += self
                .ingest_part(sid, position, part, ts, event)
                .map_err(|e| format!("ingesting {} at {position} failed: {e}", self.path))?;
            self.next_seq += 1;
        }
        Ok(added)
    }

    fn ingest_part(
        &mut self,
        sid: &str,
        position: u64,
        part: usize,
        ts: i64,
        (role, tool, text, files): crate::sync::ExtractedEvent,
    ) -> rusqlite::Result<usize> {
        let conn = &self.store.conn;
        let file_id = if let Some(id) = self.file_id {
            id
        } else {
            conn.prepare_cached(
                "INSERT INTO transcript_files(path) VALUES (?1) ON CONFLICT(path) DO NOTHING",
            )?
            .execute([self.path])?;
            // If all cursors were cleared before upgrading there is no file
            // history left. Allow best-effort recovery by ordinal in that case.
            let (id, end) = conn
                .prepare_cached(
                    "SELECT id, COALESCE(
                        (SELECT next_seq FROM legacy_cursors WHERE file_path = ?1),
                        CASE WHEN EXISTS (SELECT 1 FROM legacy_cursors) THEN 0 END
                     ) FROM transcript_files WHERE path = ?1",
                )?
                .query_row([self.path], |r| {
                    Ok((r.get(0)?, r.get::<_, Option<i64>>(1)?))
                })?;
            self.legacy_end = end.unwrap_or(i64::MAX);
            self.file_id = Some(id);
            id
        };
        let payload = EventPayload::new(tool.as_deref(), &text, files.as_deref());
        // Verify the payload because a truncated file can reuse a position. File
        // mtime is a fallback timestamp for all three providers and can change.
        let args = params![
            file_id,
            position,
            part,
            sid,
            role,
            payload.tool,
            payload.content,
            payload.files
        ];
        let replay: bool = conn
            .prepare_cached(
                "SELECT EXISTS(
                    SELECT 1 FROM transcript_events x JOIN events e ON e.id = x.event_id
                    WHERE x.file_id = ?1 AND x.position = ?2 AND x.part = ?3
                      AND e.session_id = ?4 AND e.role = ?5 AND e.tool_name IS ?6
                      AND e.content = ?7 AND e.files_touched IS ?8
                )",
            )?
            .query_row(args, |r| r.get(0))?;
        if replay {
            return Ok(0);
        }

        // V3 stored the file ordinal as seq. A note in that slot means the
        // turn was skipped, even if the next turn has identical content.
        let legacy = if self.next_seq < self.legacy_end {
            conn.prepare_cached(
                "SELECT e.id
                 FROM events e LEFT JOIN transcript_events x ON x.event_id = e.id
                 WHERE e.session_id = ?1 AND e.seq = ?2 AND x.event_id IS NULL
                   AND e.role = ?3 AND e.tool_name IS ?4 AND e.content = ?5 AND e.files_touched IS ?6",
            )?
            .query_row(
                params![sid, self.next_seq, role, payload.tool, payload.content, payload.files],
                |r| r.get(0),
            )
            .optional()?
        } else {
            None
        };
        let event_id = match legacy {
            Some(id) => id,
            None => self.store.append_content(sid, ts, &role, &payload)?.0,
        };
        conn.prepare_cached(
            "INSERT INTO transcript_events(event_id, file_id, position, part) VALUES (?1, ?2, ?3, ?4)",
        )?.execute(params![event_id, file_id, position, part])?;
        Ok(usize::from(legacy.is_none()))
    }
}

impl Store {
    pub fn open(db_path: &Path) -> Result<Self, String> {
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("failed to create db dir {}: {e}", parent.display()))?;
        }
        let conn = Connection::open(db_path)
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
            last_t3_sync: None,
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    pub(crate) fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    fn init_schema(&self) -> Result<(), String> {
        // Other builds have higher user_version values without these tables.
        // Creating the snapshot and all source metadata commits atomically.
        let installed = || {
            self.conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='legacy_cursors')",
                    [],
                    |r| r.get::<_, bool>(0),
                )
                .map_err(|e| format!("checking transcript schema failed: {e}"))
        };
        if installed()? {
            return Ok(());
        }

        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(|e| format!("begin schema migration failed: {e}"))?;
        // Another process may already have captured the pre-upgrade cursors.
        if installed()? {
            return Ok(());
        }
        let ver: i64 = tx
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .map_err(|e| format!("reading schema version failed: {e}"))?;
        self.conn
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS sessions (
                    session_id TEXT PRIMARY KEY,
                    thread_id  TEXT,
                    agent      TEXT NOT NULL,
                    branch     TEXT,
                    git_sha    TEXT,
                    started_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    title      TEXT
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
                    UNIQUE(session_id, seq)
                );

                CREATE INDEX IF NOT EXISTS idx_events_session_seq ON events(session_id, seq);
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
                    part INTEGER NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_transcript_position
                    ON transcript_events(file_id, position, part);

                CREATE TABLE IF NOT EXISTS manual_links (
                    provider_id TEXT PRIMARY KEY,
                    manual_id TEXT NOT NULL UNIQUE REFERENCES sessions(session_id)
                );

                CREATE TABLE IF NOT EXISTS known_roots (
                    root TEXT PRIMARY KEY
                );

                CREATE TABLE IF NOT EXISTS adopted_threads (
                    thread_id   TEXT PRIMARY KEY,
                    origin_root TEXT NOT NULL
                );",
            )
            .map_err(|e| format!("failed to initialize schema: {e}"))?;

        // Safe migration for DBs created before thread_id existed.
        let _ = self
            .conn
            .execute("ALTER TABLE sessions ADD COLUMN thread_id TEXT", []);
        self.conn
            .execute(
                "CREATE INDEX IF NOT EXISTS idx_sessions_thread ON sessions(thread_id)",
                [],
            )
            .map_err(|e| format!("failed to create thread_id index: {e}"))?;
        // Only inferred owners follow a provider. Include T3's later corrections,
        // which arrive via UPDATE even if the transcript itself hasn't changed.
        for (name, action) in [("insert", "INSERT"), ("update", "UPDATE OF thread_id")] {
            tx.execute_batch(&format!(
                "CREATE TRIGGER IF NOT EXISTS link_manual_{name} AFTER {action} ON sessions
                 WHEN NEW.thread_id IS NOT NULL AND NEW.session_id NOT GLOB 'rem~*'
                 BEGIN
                    UPDATE sessions SET thread_id = NEW.thread_id
                    WHERE session_id = (SELECT manual_id FROM manual_links WHERE provider_id = NEW.session_id)
                      AND thread_id IS NOT NEW.thread_id;
                 END;"
            ))
            .map_err(|e| format!("creating manual link trigger failed: {e}"))?;
        }
        if ver > 0 {
            // Snapshot once. Live cursors can be reset or advance on the very
            // first sync, and a known empty file is different from a lost cursor.
            tx.execute(
                "INSERT INTO legacy_cursors SELECT file_path, MAX(next_seq, 0) FROM ingest_cursors",
                [],
            )
            .map_err(|e| format!("saving legacy cursors failed: {e}"))?;
            self.link_unowned_notes()?;
        }
        if ver < SCHEMA_VERSION {
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)
                .map_err(|e| format!("updating schema version failed: {e}"))?;
        }
        tx.commit()
            .map_err(|e| format!("committing schema failed: {e}"))
    }

    pub fn record_and_load_roots(&mut self, current: &[PathBuf]) -> Vec<PathBuf> {
        let mut all = Vec::new();
        if let Ok(mut stmt) = self.conn.prepare_cached("SELECT root FROM known_roots") {
            if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                for s in rows.flatten() {
                    let p = PathBuf::from(s);
                    if !all.contains(&p) {
                        all.push(p);
                    }
                }
            }
        }
        // Only acquire a write lock when a genuinely new root appears.
        for r in current {
            if !all.contains(r) {
                if let Ok(mut stmt) = self
                    .conn
                    .prepare_cached("INSERT OR IGNORE INTO known_roots (root) VALUES (?1)")
                {
                    let _ = stmt.execute(params![r.to_string_lossy().as_ref()]);
                }
                all.push(r.clone());
            }
        }
        all
    }

    pub fn load_all_cursors(&self) -> HashMap<String, (u64, i64, i64)> {
        let mut map = HashMap::new();
        if let Ok(mut stmt) = self
            .conn
            .prepare_cached("SELECT file_path, byte_offset, mtime_ms, next_seq FROM ingest_cursors")
        {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)? as u64,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            }) {
                for (path, off, mtime, seq) in rows.flatten() {
                    map.insert(path, (off, mtime, seq));
                }
            }
        }
        map
    }

    pub fn query_read_only(&mut self, sql: &str, max_rows: usize) -> Result<Vec<Value>, String> {
        if self.ro_conn.is_none() {
            let conn = open_read_only_conn(&self.db_path)?;
            self.ro_conn = Some(conn);
        }
        exec_read_only_query(self.ro_conn.as_ref().unwrap(), sql, max_rows)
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
        let redacted_title = title.map(redact_secrets_cow);
        let mut stmt = self
            .conn
            .prepare_cached(
                "INSERT INTO sessions (session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7)
                 ON CONFLICT(session_id) DO UPDATE SET
                    thread_id = COALESCE(excluded.thread_id, sessions.thread_id),
                    branch = COALESCE(excluded.branch, sessions.branch),
                    git_sha = COALESCE(excluded.git_sha, sessions.git_sha),
                    updated_at = MAX(sessions.updated_at, excluded.updated_at),
                    title = CASE WHEN ?8 THEN COALESCE(excluded.title, sessions.title)
                                 ELSE COALESCE(sessions.title, excluded.title) END",
            )
            .map_err(|e| format!("upsert_session prepare failed: {e}"))?;
        stmt.execute(params![
            session_id,
            thread_id,
            agent,
            branch,
            git_sha,
            ts,
            redacted_title.as_deref(),
            overwrite_title
        ])
        .map_err(|e| format!("upsert_session failed: {e}"))?;
        Ok(())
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
                 WHERE session_id GLOB 'rem~s~*' AND thread_id IS NULL",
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

    pub fn append_event(
        &self,
        session_id: &str,
        ts: i64,
        role: &str,
        tool_name: Option<&str>,
        raw_content: &str,
        files_touched: Option<&str>,
    ) -> Result<i64, String> {
        let payload = EventPayload::new(tool_name, raw_content, files_touched);
        self.append_content(session_id, ts, role, &payload)
            .map(|(_, seq)| seq)
            .map_err(|e| format!("append_event failed: {e}"))
    }

    fn append_content(
        &self,
        session_id: &str,
        ts: i64,
        role: &str,
        payload: &EventPayload<'_>,
    ) -> rusqlite::Result<(i64, i64)> {
        // Single-statement INSERT ... SELECT MAX(seq)+1 is atomic under SQLite's writer serialization.
        let mut stmt = self.conn.prepare_cached(
            "INSERT INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
             VALUES (
                 ?1,
                 (SELECT COALESCE(MAX(seq) + 1, 0) FROM events WHERE session_id = ?1),
                 ?2, ?3, ?4, ?5, ?6
             )
             RETURNING id, seq",
        )?;
        stmt.query_row(
            params![session_id, ts, role, payload.tool, payload.content, payload.files],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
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
    ) -> Result<(i64, Option<String>), String> {
        if !is_manual_session_id(session_id) {
            return Err("manual notes require a reserved session ID".into());
        }
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)
            .map_err(|e| format!("begin manual append tx failed: {e}"))?;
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
            self.session_thread_id(parent)?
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
        let seq = self.append_event(session_id, ts, role, None, raw_content, files_touched)?;
        tx.commit()
            .map_err(|e| format!("commit manual append tx failed: {e}"))?;
        Ok((seq, resolved_thread))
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
            .prepare_cached(
                "SELECT s.session_id, s.thread_id, s.agent, s.branch, s.git_sha, s.started_at, s.updated_at, s.title,
                        (SELECT COUNT(*) FROM events e WHERE e.session_id = s.session_id) AS event_count,
                        a.origin_root
                 FROM sessions s
                 LEFT JOIN sessions p ON p.session_id = substr(s.session_id, 1, instr(s.session_id || ':', ':') - 1)
                 LEFT JOIN adopted_threads a ON a.thread_id = p.thread_id
                 WHERE (?1 IS NULL OR (s.branch = ?1 AND a.origin_root IS NULL))
                   AND (?2 IS NULL OR s.agent = ?2)
                   AND (?3 IS NULL OR s.thread_id = ?3)
                   AND (?4 IS NULL OR s.updated_at >= ?4)
                 ORDER BY s.updated_at DESC
                 LIMIT ?5",
            )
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
                })
            })
            .map_err(|e| format!("list_sessions query failed: {e}"))?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("row error: {e}"))?);
        }
        Ok(out)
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
        if query.trim().is_empty() {
            return Ok(Vec::new());
        }
        let limit = limit.clamp(1, 100);
        let file_like = file.map(|f| format!("%{f}%"));
        let run = |q: &str| {
            self.run_fts_query(q, branch, role, file_like.as_deref(), since_ms, exclude_session, limit)
        };

        let hits = run(query)
            .or_else(|_| run(&escape_fts_query(query, true)))
            .or_else(|_| run(&escape_fts_query(query, false)))?;
        // Implicit AND found nothing: retry as OR so natural-language queries still rank partial matches.
        if hits.is_empty() {
            if let Some(relaxed) = relaxed_or_query(query) {
                return run(&relaxed);
            }
        }
        Ok(hits)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_fts_query(
        &self,
        fts_query: &str,
        branch: Option<&str>,
        role: Option<&str>,
        file_like: Option<&str>,
        since_ms: Option<i64>,
        exclude_session: Option<&str>,
        limit: i64,
    ) -> Result<Vec<SearchHit>, String> {
        let mut stmt = self
            .conn
            .prepare_cached(
                "SELECT e.session_id, s.thread_id, e.seq, e.ts, s.agent, s.branch, e.role, e.tool_name, e.files_touched,
                        snippet(events_fts, 0, '[', ']', '...', 28) AS snip,
                        bm25(events_fts, 1.0, 1.5) * CASE
                            WHEN e.role IN ('decision', 'handoff', 'note') THEN 3.0
                            WHEN e.role IN ('user', 'assistant') THEN 1.3
                            ELSE 0.65
                        END AS score,
                        a.origin_root,
                        COALESCE(s.title, p.title)
                 FROM events_fts
                 JOIN events e ON e.id = events_fts.rowid
                 JOIN sessions s ON s.session_id = e.session_id
                 LEFT JOIN sessions p ON p.session_id = substr(s.session_id, 1, instr(s.session_id || ':', ':') - 1)
                 LEFT JOIN adopted_threads a ON a.thread_id = p.thread_id
                 WHERE events_fts MATCH ?1
                   AND (?2 IS NULL OR (s.branch = ?2 AND a.origin_root IS NULL))
                   AND (?3 IS NULL OR e.role = ?3)
                   -- Hide rem's own tool calls/results (echoes of earlier searches) unless a role is requested.
                   -- Codex calls MCP tools from inside an `exec` script, so calls are matched on name or content.
                   -- Results are matched on rem's first (sorted) JSON key near the start, ignoring the quoting,
                   -- escaping and indentation that Codex and Antigravity wrap them in.
                   AND (?3 IS NOT NULL OR NOT (
                       (e.role = 'tool_call' AND CASE WHEN e.tool_name = 'call_mcp_tool' THEN (
                           -- Antigravity puts the server and tool after potentially long arguments.
                           -- A capped event may end mid-JSON. Keep it searchable if we can't tell.
                           SELECT CASE WHEN json_valid(args) THEN
                               json_extract(args, '$.ServerName') IS 'rem'
                               AND COALESCE(json_extract(args, '$.ToolName'), '') GLOB 'memory_*'
                           ELSE 0 END
                           FROM (SELECT substr(e.content, length('call_mcp_tool:') + 1) AS args)
                       ) ELSE (COALESCE(e.tool_name, '') || ' ' || substr(e.content, 1, 200))
                           GLOB '*mcp_*rem_*memory_*' END)
                       OR (e.role = 'tool_result' AND (
                           SELECT n GLOB '*{canonical_root:*' OR n GLOB '*{db_path:*'
                               OR n GLOB '*{end_seq:*' OR n GLOB '*{row_count:*'
                           FROM (SELECT replace(replace(replace(replace(substr(e.content, 1, 160),
                               '\\', ''), '\"', ''), ' ', ''), char(10), '') AS n)
                       ))
                   ))
                   AND (?4 IS NULL OR COALESCE(e.files_touched, '') LIKE ?4)
                   AND (?5 IS NULL OR e.ts >= ?5)
                   AND (?7 IS NULL OR e.session_id <> ?7)
                 ORDER BY score ASC, e.ts DESC
                 LIMIT ?6",
            )
            .map_err(|e| format!("search prepare failed: {e}"))?;

        let rows = stmt
            .query_map(
                params![fts_query, branch, role, file_like, since_ms, limit, exclude_session],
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
            )
            .map_err(|e| format!("search query failed: {e}"))?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("search row error: {e}"))?);
        }
        Ok(out)
    }

    /// Events of one session from `start_seq`, filtered by `roles` before the limit is applied.
    /// With `end_seq`, stops at that seq (inclusive, max 200); otherwise returns up to 21 events.
    /// `next_start` is the next matching seq, if any.
    pub fn read_session(
        &self,
        session_id: &str,
        start_seq: i64,
        end_seq: Option<i64>,
        max_chars_per_event: usize,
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
                 ORDER BY seq ASC
                 LIMIT ?5",
            )
            .map_err(|e| format!("read_session prepare failed: {e}"))?;
        let params = params![session_id, start_seq, end_seq, roles_csv(roles), limit + 1];
        let mut events = collect_events(&mut stmt, params, max_chars_per_event)?;
        let next_start = (events.len() as i64 > limit).then(|| events.pop().unwrap().seq);
        Ok(ReadPage { events, next_start })
    }

    /// Events of a thread in time order across its sessions, filtered by `roles` before
    /// `offset`/`limit` are applied. `next_start` is the offset of the next page, if any.
    pub fn read_thread(
        &self,
        thread_id: &str,
        offset: i64,
        end_offset: Option<i64>,
        max_chars_per_event: usize,
        roles: &[&str],
    ) -> Result<ReadPage, String> {
        let offset = offset.max(0);
        let limit = end_offset
            .map_or(DEFAULT_READ_EVENTS, |end| {
                end.saturating_sub(offset).saturating_add(1)
            })
            .clamp(1, 200);
        let mut stmt = self
            .conn
            .prepare_cached(
                "SELECT e.id, e.session_id, e.seq, e.ts, e.role, e.tool_name, e.content, e.files_touched
                 FROM events e
                 JOIN sessions s ON s.session_id = e.session_id
                 WHERE s.thread_id = ?1
                   AND (?4 IS NULL OR instr(?4, ',' || e.role || ',') > 0)
                 ORDER BY e.ts ASC, e.session_id ASC, e.seq ASC
                 LIMIT ?2 OFFSET ?3",
            )
            .map_err(|e| format!("read_thread prepare failed: {e}"))?;
        let params = params![thread_id, limit + 1, offset, roles_csv(roles)];
        let mut events = collect_events(&mut stmt, params, max_chars_per_event)?;
        let next_start = (events.len() as i64 > limit).then(|| {
            events.pop();
            offset + limit
        });
        Ok(ReadPage { events, next_start })
    }

    pub fn stats(&self) -> Result<DbStats, String> {
        let sessions: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let events: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        let cursors: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM ingest_cursors", [], |r| r.get(0))
            .map_err(|e| e.to_string())?;
        Ok(DbStats {
            sessions,
            events,
            cursors,
        })
    }
}

fn roles_csv(roles: &[&str]) -> Option<String> {
    (!roles.is_empty()).then(|| format!(",{},", roles.join(",")))
}

/// Maps `id, session_id, seq, ts, role, tool_name, content, files_touched` rows to events.
fn collect_events(
    stmt: &mut rusqlite::CachedStatement<'_>,
    params: impl rusqlite::Params,
    max_chars_per_event: usize,
) -> Result<Vec<EventRecord>, String> {
    let rows = stmt
        .query_map(params, |r| {
            let mut content: String = r.get(6)?;
            if max_chars_per_event > 0 && content.len() > max_chars_per_event {
                content = truncate_utf8(&content, max_chars_per_event);
            }
            Ok(EventRecord {
                id: r.get(0)?,
                session_id: r.get(1)?,
                seq: r.get(2)?,
                ts: r.get(3)?,
                role: r.get(4)?,
                tool_name: r.get(5)?,
                content,
                files_touched: r.get(7)?,
            })
        })
        .map_err(|e| format!("read query failed: {e}"))?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|e| format!("read row error: {e}"))
}

fn open_read_only_conn(db_path: &Path) -> Result<Connection, String> {
    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("failed to open read-only connection: {e}"))?;

    conn.execute_batch(
        "PRAGMA query_only = ON;
         PRAGMA busy_timeout = 5000;
         PRAGMA temp_store = MEMORY;
         PRAGMA mmap_size = 268435456;",
    )
    .map_err(|e| format!("failed to set read-only pragma: {e}"))?;
    Ok(conn)
}

#[cfg(test)]
pub fn read_only_query(db_path: &Path, sql: &str, max_rows: usize) -> Result<Vec<Value>, String> {
    let conn = open_read_only_conn(db_path)?;
    exec_read_only_query(&conn, sql, max_rows)
}

fn exec_read_only_query(conn: &Connection, sql: &str, max_rows: usize) -> Result<Vec<Value>, String> {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();
    if !(upper.starts_with("SELECT") || upper.starts_with("WITH") || upper.starts_with("EXPLAIN")) {
        return Err("only read-only SELECT / WITH / EXPLAIN queries are permitted".to_string());
    }

    // Guard against runaway user SQL freezing the single-threaded MCP server.
    let deadline = Instant::now() + QUERY_TIMEOUT;
    conn.progress_handler(1000, Some(move || Instant::now() >= deadline));

    let res = (|| -> Result<Vec<Value>, String> {
        let mut stmt = conn
            .prepare(trimmed)
            .map_err(|e| format!("SQL prepare error: {e}"))?;
        let col_names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();

        let mut rows = stmt
            .query([])
            .map_err(|e| format!("SQL query error: {e}"))?;
        let mut results = Vec::new();
        let cap = max_rows.clamp(1, 500);

        while let Some(row) = rows.next().map_err(|e| format!("SQL row error: {e}"))? {
            if results.len() >= cap {
                break;
            }
            let mut obj = Map::new();
            for (i, name) in col_names.iter().enumerate() {
                let val = match row.get_ref(i).map_err(|e| e.to_string())? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(n) => Value::from(n),
                    ValueRef::Real(f) => Value::from(f),
                    ValueRef::Text(bytes) => {
                        let s = String::from_utf8_lossy(bytes);
                        if s.len() > 8192 {
                            Value::String(truncate_utf8(&s, 8192))
                        } else {
                            Value::String(s.into_owned())
                        }
                    }
                    ValueRef::Blob(bytes) => Value::String(format!("<blob {} bytes>", bytes.len())),
                };
                obj.insert(name.clone(), val);
            }
            results.push(Value::Object(obj));
        }

        Ok(results)
    })();

    conn.progress_handler(0, None::<fn() -> bool>);
    res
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
    if redacted.len() > MAX_EVENT_CHARS {
        Cow::Owned(truncate_utf8(&redacted, MAX_EVENT_CHARS))
    } else {
        redacted
    }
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
    fn roundtrip_append_search_read_and_readonly_sql() {
        let path = env::temp_dir().join(format!("rem-test-{}.db", now_ms()));
        let store = Store::open(&path).unwrap();
        store
            .upsert_session(
                "sess-1",
                Some("thread-1"),
                "claude-code",
                Some("main"),
                Some("abc1234"),
                1000,
                Some("Fix auth"),
                false,
            )
            .unwrap();
        // Auto-title must not overwrite existing title.
        store
            .upsert_session(
                "sess-1",
                None,
                "claude-code",
                Some("main"),
                Some("abc1234"),
                1005,
                Some("Tool output"),
                false,
            )
            .unwrap();
        let sessions = store
            .list_sessions(None, None, Some("thread-1"), None, 10)
            .unwrap();
        assert_eq!(sessions[0].title.as_deref(), Some("Fix auth"));
        assert_eq!(sessions[0].thread_id.as_deref(), Some("thread-1"));

        // Explicit overwrite (e.g. custom-title) must overwrite.
        store
            .upsert_session(
                "sess-1",
                None,
                "claude-code",
                Some("main"),
                Some("abc1234"),
                1006,
                Some("Custom Title"),
                true,
            )
            .unwrap();
        let sessions = store.list_sessions(None, None, None, None, 10).unwrap();
        assert_eq!(sessions[0].title.as_deref(), Some("Custom Title"));

        let s0 = store
            .append_event(
                "sess-1",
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
            .read_session("sess-1", 0, Some(10), 4096, &[])
            .unwrap()
            .events;
        assert_eq!(events.len(), 2);

        let rows = read_only_query(&path, "SELECT COUNT(*) AS n FROM events", 10).unwrap();
        assert_eq!(rows[0]["n"], 2);
        assert!(read_only_query(&path, "DELETE FROM events", 10).is_err());

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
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
    fn record_and_load_roots_sees_external_inserts() {
        let path = env::temp_dir().join(format!("rem-roots-{}.db", now_ms()));
        let mut s1 = Store::open(&path).unwrap();
        let mut s2 = Store::open(&path).unwrap();
        let r1 = PathBuf::from("/tmp/wt1");
        let r2 = PathBuf::from("/tmp/wt2");
        assert_eq!(s1.record_and_load_roots(&[r1.clone()]), vec![r1.clone()]);
        s2.record_and_load_roots(&[r2.clone()]);
        let loaded = s1.record_and_load_roots(&[r1.clone()]);
        assert!(loaded.contains(&r1) && loaded.contains(&r2));
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn session_title_is_redacted() {
        let path = env::temp_dir().join(format!("rem-title-redact-{}.db", now_ms()));
        let store = Store::open(&path).unwrap();
        store
            .upsert_session(
                "s-secret",
                None,
                "claude-code",
                Some("main"),
                None,
                1000,
                Some("Debug sk-proj-1234567890abcdef1234567890 failure"),
                false,
            )
            .unwrap();
        let sessions = store.list_sessions(None, None, None, None, 10).unwrap();
        assert_eq!(
            sessions[0].title.as_deref(),
            Some("Debug sk-proj-[REDACTED] failure")
        );
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn query_timeout_aborts_runaway_sql() {
        let path = env::temp_dir().join(format!("rem-timeout-{}.db", now_ms()));
        let _store = Store::open(&path).unwrap();
        let res = read_only_query(
            &path,
            "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c) SELECT COUNT(*) FROM c",
            10,
        );
        assert!(res.is_err());
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn adopted_sessions_and_subagents_label_origin_and_skip_branch_filter() {
        let path = env::temp_dir().join(format!("rem-origin-{}.db", now_ms()));
        let store = Store::open(&path).unwrap();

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
                .append_event(sid, ts, "assistant", None, "sharedterm", None)
                .unwrap();
        }
        store
            .conn()
            .execute(
                "INSERT INTO adopted_threads (thread_id, origin_root) VALUES ('t-blog', '/work/blog')",
                [],
            )
            .unwrap();

        // Adopted sessions and their subagents carry the origin folder.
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

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn role_weighted_search_boosts_decisions_and_suppresses_rem_self_echoes() {
        let path = env::temp_dir().join(format!("rem-rank-{}.db", now_ms()));
        let store = Store::open(&path).unwrap();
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
        store
            .append_event(
                "s1",
                1001,
                "tool_call",
                Some("mcp__rem__memory_append"),
                "mcp__rem__memory_append: {\"content\":\"cross-project adoption decision\"}",
                None,
            )
            .unwrap();
        store
            .append_event(
                "s1",
                1002,
                "tool_result",
                None,
                "{\"db_path\":\"/tmp/rem.db\",\"hits\":[{\"snippet\":\"cross-project adoption decision\"}]}",
                None,
            )
            .unwrap();
        store
            .append_event(
                "s1",
                1003,
                "decision",
                None,
                "User decision: cross-project adoption is automatic only.",
                None,
            )
            .unwrap();

        // Antigravity pretty-prints rem results; another server's memory tool is not rem.
        store
            .append_event(
                "s1",
                1004,
                "tool_result",
                None,
                "{\n  \"canonical_root\": \"/tmp\",\n  \"note\": \"cross-project adoption\"\n}",
                None,
            )
            .unwrap();
        store
            .append_event(
                "s1",
                1005,
                "tool_call",
                Some("mcp__memory__create_entities"),
                "cross-project adoption entity",
                None,
            )
            .unwrap();
        // Codex wraps the call in an `exec` script and the result in its script output.
        store
            .append_event(
                "s1",
                1006,
                "tool_call",
                Some("exec"),
                "exec: await tools.mcp__rem__memory_search({query:\"cross-project adoption\"})",
                None,
            )
            .unwrap();
        store
            .append_event(
                "s1",
                1007,
                "tool_result",
                None,
                "Script completed\nOutput:\n[{\"type\":\"text\",\"text\":\"{\\\"db_path\\\":\\\"/tmp\\\",\\\"query\\\":\\\"cross-project adoption\\\"}\"}]",
                None,
            )
            .unwrap();

        // Default search (role = None) suppresses rem self-echoes and puts decision first.
        let hits = store
            .search("cross-project adoption", None, None, None, None, None, 10)
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].role, "decision");
        assert_eq!(hits[1].tool_name.as_deref(), Some("mcp__memory__create_entities"));

        // Escaping a hyphenated token keeps explicit boolean operators intact.
        let none = store
            .search(
                "cross-project AND nonexistentword",
                None,
                None,
                None,
                None,
                None,
                10,
            )
            .unwrap();
        assert!(none.is_empty());

        // Explicit role="tool_call" still finds raw append-only tool_call events.
        let raw_calls = store
            .search(
                "cross-project adoption",
                None,
                Some("tool_call"),
                None,
                None,
                None,
                10,
            )
            .unwrap();
        assert_eq!(raw_calls.len(), 3);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn antigravity_wrappers_hide_only_rem_calls_before_limiting() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .upsert_session("s", None, "antigravity", None, None, 1, None, false)
            .unwrap();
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
        let path = env::temp_dir().join(format!("rem-exclude-{}.db", now_ms()));
        let store = Store::open(&path).unwrap();
        for sid in ["live", "live:subagent:a", "older"] {
            store
                .upsert_session(sid, None, "claude-code", None, None, 1000, None, false)
                .unwrap();
            store
                .append_event(sid, 1000, "user", None, "roadmap", None)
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
        assert_eq!(ids(None), ["live", "live:subagent:a", "older"]);
        assert_eq!(ids(Some("live")), ["live:subagent:a", "older"]);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn relaxed_or_fallback() {
        let path = env::temp_dir().join(format!("rem-relaxed-{}.db", now_ms()));
        let store = Store::open(&path).unwrap();
        store
            .upsert_session("s1", None, "claude", Some("main"), None, 1000, None, false)
            .unwrap();
        store
            .append_event(
                "s1",
                1001,
                "decision",
                None,
                "No idle cutoff for adopted threads.",
                None,
            )
            .unwrap();

        // Bare/misplaced boolean operators fall back to literal matching instead of throwing an FTS5 error.
        assert!(store.search("NOT NULL", None, None, None, None, None, 10).is_ok());
        assert!(store.search("foo AND", None, None, None, None, None, 10).is_ok());
        assert!(store.search("   ", None, None, None, None, None, 10).unwrap().is_empty());

        // Non-verbatim word ("disable") fails strict AND and falls back to OR.
        let hits = store
            .search(
                "disable idle cutoff adopted threads",
                None,
                None,
                None,
                None,
                None,
                5,
            )
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].role, "decision");

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn transcript_parts_replay_independently_and_reject_manual_ids() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .upsert_session("s1", None, "claude-code", None, None, 1000, None, false)
            .unwrap();
        let part = || ("assistant".into(), None, "same".into(), None);
        let mut source = Transcript::new(&store, "claude.jsonl", 0);
        assert_eq!(source.ingest("s1", 0, 1001, [part(), part()]).unwrap(), 2);
        let mut replay = Transcript::new(&store, "claude.jsonl", 0);
        assert_eq!(replay.ingest("s1", 0, 1002, [part(), part()]).unwrap(), 0);
        let err = replay.ingest("rem~s~s1", 0, 1003, [part()]).unwrap_err();
        assert!(err.contains("reserved manual session"));
    }

    #[test]
    fn replay_compares_the_redacted_tool_content_and_files() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .upsert_session("s", None, "codex", None, None, 0, None, false)
            .unwrap();
        let raw = "sk-proj-1234567890abcdef1234567890";
        for expected in [1, 0] {
            let mut transcript = Transcript::new(&store, "test.jsonl", 0);
            let part = (
                "tool_call".into(),
                Some(raw.into()),
                raw.into(),
                Some(raw.into()),
            );
            assert_eq!(transcript.ingest("s", 0, 1, [part]).unwrap(), expected);
        }
        let page = store.read_session("s", 0, None, 0, &[]).unwrap();
        assert_eq!(page.events.len(), 1);
        let event = &page.events[0];
        let redacted = "sk-proj-[REDACTED]";
        assert_eq!(event.content, redacted);
        assert_eq!(event.tool_name.as_deref(), Some(redacted));
        assert_eq!(event.files_touched.as_deref(), Some(redacted));
    }

    #[test]
    fn replay_matches_identical_legacy_turns_by_their_original_ordinal() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        store
            .upsert_session("one", None, "codex", None, None, 1, None, false)
            .unwrap();
        for (ts, role, text) in [
            (10, "user", "A"),
            (15, "note", "manual"),
            (30, "user", "yes"),
        ] {
            store
                .append_event("one", ts, role, None, text, None)
                .unwrap();
        }
        for expected in [1, 0] {
            let mut transcript = Transcript::new(&store, "one.jsonl", 0);
            let mut added = 0;
            for (pos, ts, text) in [(100, 10, "A"), (200, 20, "yes"), (300, 30, "yes")] {
                let event = ("user".into(), None, text.into(), None);
                added += transcript.ingest("one", pos, ts, [event]).unwrap();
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
        let store = Store::open(Path::new(":memory:")).unwrap();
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
            store
                .upsert_session(sid, Some(thread), "codex", None, None, 2, None, false)
                .unwrap();
        };
        append("one", None);
        append("one", Some("side"));
        assign("one", "parent");
        assert_eq!(
            store
                .read_thread("side", 0, None, 0, &[])
                .unwrap()
                .events
                .len(),
            2
        );

        // An unused fallback must not pin a previously inherited owner.
        assign("two", "parent");
        append("two", None);
        append("two", Some("unused"));
        assign("two", "corrected");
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
                    let (seq, tid) = store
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
            .read_session("rem~s~shared", 0, Some(30), 4096, &[])
            .unwrap()
            .events;
        assert_eq!(events.len(), 20);
        drop(store);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }
}
