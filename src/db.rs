use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::limits::Limit;
use rusqlite::{params, types::ValueRef, Connection, OpenFlags};
use serde::Serialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_EVENT_CHARS: usize = 32_768;
pub const RESPONSE_BUDGET: usize = 256 * 1024;
const DEFAULT_READ_EVENTS: i64 = 21;
const DEFAULT_TOOL_CHARS: usize = 4_000;
const QUERY_ENVELOPE_RESERVE: usize = 64;
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
const SCHEMA_VERSION: i64 = 3;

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

#[derive(Debug, Copy, Clone, Default)]
pub struct ReadOptions {
    /// `None`: cap only `tool_*` events at 4,000 bytes; `Some(0)`: uncapped; `Some(n)`: cap all roles at `n` bytes.
    pub max_chars_per_event: Option<usize>,
    /// Maximum serialized bytes for the `events` array elements (excluding `[]` and metadata envelope).
    pub max_bytes: Option<usize>,
}

impl ReadOptions {
    pub fn capped(max_chars_per_event: usize) -> Self {
        Self {
            max_chars_per_event: Some(max_chars_per_event),
            max_bytes: None,
        }
    }
}

#[derive(Debug)]
pub struct ReadPage {
    pub events: Vec<EventRecord>,
    pub next_start: Option<i64>,
    pub truncated: bool,
}

#[derive(Debug)]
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
        let ver: i64 = self
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap_or(0);
        if ver >= SCHEMA_VERSION {
            return Ok(());
        }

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
        let _ = self
            .conn
            .execute_batch(&format!("PRAGMA user_version = {SCHEMA_VERSION};"));
        Ok(())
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

    pub fn query_read_only(&mut self, sql: &str, max_rows: usize) -> Result<QueryResult, String> {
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

    pub fn append_event(
        &self,
        session_id: &str,
        seq: Option<i64>,
        ts: i64,
        role: &str,
        tool_name: Option<&str>,
        raw_content: &str,
        files_touched: Option<&str>,
    ) -> Result<i64, String> {
        let content = sanitize_content_cow(raw_content);

        if let Some(explicit_seq) = seq {
            let mut stmt = self
                .conn
                .prepare_cached(
                    "INSERT OR IGNORE INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                )
                .map_err(|e| format!("append_event prepare failed: {e}"))?;
            stmt.execute(params![
                session_id,
                explicit_seq,
                ts,
                role,
                tool_name,
                content.as_ref(),
                files_touched
            ])
            .map_err(|e| format!("append_event failed: {e}"))?;
            return Ok(explicit_seq);
        }

        // Single-statement INSERT ... SELECT MAX(seq)+1 is atomic under SQLite's writer serialization.
        let mut stmt = self
            .conn
            .prepare_cached(
                "INSERT INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
                 VALUES (
                     ?1,
                     (SELECT COALESCE(MAX(seq) + 1, 0) FROM events WHERE session_id = ?1),
                     ?2, ?3, ?4, ?5, ?6
                 )
                 RETURNING seq",
            )
            .map_err(|e| format!("append_event prepare failed: {e}"))?;
        stmt.query_row(
            params![session_id, ts, role, tool_name, content.as_ref(), files_touched],
            |r| r.get::<_, i64>(0),
        )
        .map_err(|e| format!("append_event failed: {e}"))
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
                 ORDER BY seq ASC
                 LIMIT ?5",
            )
            .map_err(|e| format!("read_session prepare failed: {e}"))?;
        let params = params![session_id, start_seq, end_seq, roles_csv(roles), limit + 1];
        let (events, next_start, truncated) = collect_events(&mut stmt, params, limit as usize, opts)?;
        Ok(ReadPage {
            events,
            next_start,
            truncated,
        })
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
        let (events, next_seq, truncated) = collect_events(&mut stmt, params, limit as usize, opts)?;
        let next_start = next_seq.map(|_| offset + events.len() as i64);
        Ok(ReadPage {
            events,
            next_start,
            truncated,
        })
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

/// Maps `id, session_id, seq, ts, role, tool_name, content, files_touched` rows to events,
/// stopping early when `limit` or `opts.max_bytes` is reached.
/// Returns `(events, first_omitted_seq, truncated_by_bytes)`.
fn collect_events(
    stmt: &mut rusqlite::CachedStatement<'_>,
    params: impl rusqlite::Params,
    limit: usize,
    opts: ReadOptions,
) -> Result<(Vec<EventRecord>, Option<i64>, bool), String> {
    let mut rows = stmt
        .query(params)
        .map_err(|e| format!("read query failed: {e}"))?;
    let mut events = Vec::new();
    let mut used_bytes = 0usize;

    while let Some(r) = rows.next().map_err(|e| format!("read row error: {e}"))? {
        if events.len() >= limit {
            let next_seq: i64 = r.get(2).map_err(|e| format!("read row error: {e}"))?;
            return Ok((events, Some(next_seq), false));
        }

        let role: String = r.get(4).map_err(|e| format!("read row error: {e}"))?;
        let mut content: String = r.get(6).map_err(|e| format!("read row error: {e}"))?;
        let cap = match opts.max_chars_per_event {
            Some(0) => None,
            Some(n) => Some(n),
            None if role.starts_with("tool_") => Some(DEFAULT_TOOL_CHARS),
            None => None,
        };
        if let Some(max_chars) = cap {
            if content.len() > max_chars {
                content = truncate_utf8(&content, max_chars);
            }
        }
        let ev = EventRecord {
            id: r.get(0).map_err(|e| format!("read row error: {e}"))?,
            session_id: r.get(1).map_err(|e| format!("read row error: {e}"))?,
            seq: r.get(2).map_err(|e| format!("read row error: {e}"))?,
            ts: r.get(3).map_err(|e| format!("read row error: {e}"))?,
            role,
            tool_name: r.get(5).map_err(|e| format!("read row error: {e}"))?,
            content,
            files_touched: r.get(7).map_err(|e| format!("read row error: {e}"))?,
        };

        if let Some(budget) = opts.max_bytes {
            let ev_bytes = serialized_json_len(&ev)?;
            let next_used = if events.is_empty() {
                ev_bytes
            } else {
                used_bytes + 1 + ev_bytes
            };
            if next_used > budget {
                if events.is_empty() {
                    return Err(format!(
                        "first event needs {ev_bytes} bytes, with {budget} bytes available after reserving response metadata. Try a smaller max_chars_per_event or select specific fields with memory_query"
                    ));
                }
                return Ok((events, Some(ev.seq), true));
            }
            used_bytes = next_used;
        }

        events.push(ev);
    }

    Ok((events, None, false))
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
         PRAGMA mmap_size = 268435456;",
    )
    .map_err(|e| format!("failed to set read-only pragma: {e}"))?;

    conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 4 * 1024 * 1024);
    conn.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, 65_536);
    conn.set_limit(Limit::SQLITE_LIMIT_COLUMN, 64);
    conn.set_limit(Limit::SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 4_096);

    // Installed once after setup pragmas: blocks prepare-time PRAGMA side effects,
    // ATTACH/DETACH, writes, temp DDL, transaction control, and dangerous functions.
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
        // Read-only schema introspection (e.g. `pragma_table_info('events')`).
        AuthAction::Pragma {
            pragma_name: "table_info" | "table_xinfo" | "index_list" | "index_info" | "index_xinfo",
            ..
        } => Authorization::Allow,
        _ => Authorization::Deny,
    }));

    Ok(conn)
}

#[cfg(test)]
pub fn read_only_query(db_path: &Path, sql: &str, max_rows: usize) -> Result<QueryResult, String> {
    let conn = open_read_only_conn(db_path)?;
    exec_read_only_query(&conn, sql, max_rows)
}

fn exec_read_only_query(conn: &Connection, sql: &str, max_rows: usize) -> Result<QueryResult, String> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err("empty SQL query".to_string());
    }

    // Guard against runaway user SQL freezing the single-threaded MCP server.
    let deadline = Instant::now() + QUERY_TIMEOUT;
    conn.progress_handler(1000, Some(move || Instant::now() >= deadline));

    let res = (|| -> Result<QueryResult, String> {
        let mut stmt = conn
            .prepare(trimmed)
            .map_err(|e| format!("SQL prepare error: {e}"))?;
        if !stmt.readonly() || stmt.column_count() == 0 {
            return Err("only read-only queries returning rows are permitted".to_string());
        }
        let col_names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();

        let mut rows = stmt
            .query([])
            .map_err(|e| format!("SQL query error: {e}"))?;
        let mut results = Vec::new();
        let mut used_bytes = 0usize;
        let mut truncated = false;
        let cap = max_rows.clamp(1, 500);
        let max_rows_bytes = RESPONSE_BUDGET.saturating_sub(QUERY_ENVELOPE_RESERVE);

        while let Some(row) = rows.next().map_err(|e| format!("SQL row error: {e}"))? {
            if results.len() >= cap {
                truncated = true;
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
            let row_val = Value::Object(obj);
            let row_bytes = serialized_json_len(&row_val)?;
            let next_used = if results.is_empty() {
                row_bytes
            } else {
                used_bytes + 1 + row_bytes
            };
            if next_used > max_rows_bytes {
                if results.is_empty() {
                    return Err(format!(
                        "first query row ({row_bytes} bytes) exceeds {RESPONSE_BUDGET}-byte response budget; narrow the projection"
                    ));
                }
                truncated = true;
                break;
            }
            used_bytes = next_used;
            results.push(row_val);
        }

        Ok(QueryResult {
            rows: results,
            truncated,
        })
    })();

    conn.progress_handler(0, None::<fn() -> bool>);
    // SQLite diagnostics can echo entire computed values. Leave room for the MCP schema hint.
    res.map_err(|e| truncate_utf8(&e, 4096))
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

        let res = read_only_query(&path, "SELECT COUNT(*) AS n FROM events", 10).unwrap();
        assert_eq!(res.rows[0]["n"], 2);
        assert!(!res.truncated);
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
        let mut store = Store::open(&path).unwrap();
        let res = store.query_read_only(
            "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c) SELECT COUNT(*) FROM c",
            10,
        );
        assert!(res.is_err());
        // Cached read-only connection must remain usable after a timeout.
        let ok = store.query_read_only("SELECT 1 AS n", 10).unwrap();
        assert_eq!(ok.rows[0]["n"], 1);
        assert!(!ok.truncated);
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn read_only_authorizer_blocks_side_effects_and_allows_fts_and_introspection() {
        let path = env::temp_dir().join(format!("rem-auth-{}.db", now_ms()));
        let mut store = Store::open(&path).unwrap();
        store
            .upsert_session(
                "s1",
                Some("t1"),
                "claude-code",
                Some("main"),
                None,
                1000,
                Some("Auth test"),
                false,
            )
            .unwrap();
        store
            .append_event(
                "s1",
                Some(0),
                1001,
                "assistant",
                None,
                "SQLite authorizer prevents prepare-time PRAGMA side effects",
                Some("src/db.rs"),
            )
            .unwrap();
        store
            .append_event(
                "s1",
                Some(1),
                1002,
                "user",
                None,
                r#"{"tags":["sqlite","fts5"]}"#,
                None,
            )
            .unwrap();

        // Fresh cached connection's very first query exercises FTS5 (`PRAGMA main.data_version`).
        let fts = store
            .query_read_only(
                "SELECT e.seq, bm25(events_fts) AS rank,
                        snippet(events_fts, 0, '[', ']', '...', 10) AS snip,
                        highlight(events_fts, 0, '<', '>') AS hl
                 FROM events_fts
                 JOIN events e ON e.id = events_fts.rowid
                 WHERE events_fts MATCH 'authorizer'",
                10,
            )
            .unwrap();
        assert_eq!(fts.rows.len(), 1);
        assert_eq!(fts.rows[0]["seq"], 0);
        assert!(fts.rows[0]["snip"].as_str().unwrap().contains("[authorizer]"));
        assert!(fts.rows[0]["hl"].as_str().unwrap().contains("<authorizer>"));

        // Capture writer heap limit before testing process-wide PRAGMA protection.
        let heap_before: i64 = store
            .conn()
            .query_row("PRAGMA hard_heap_limit", [], |r| r.get(0))
            .unwrap();

        let vacuum_target = env::temp_dir().join(format!("rem-vac-{}.db", now_ms()));
        let denied = [
            "EXPLAIN PRAGMA hard_heap_limit = 1000000000000",
            "EXPLAIN PRAGMA query_only = OFF",
            "EXPLAIN PRAGMA busy_timeout = 99999",
            "EXPLAIN PRAGMA Busy_Timeout = 99999",
            "EXPLAIN PRAGMA case_sensitive_like = 1",
            "PRAGMA user_version",
            "PRAGMA data_version = 1",
            "ATTACH DATABASE ':memory:' AS extra",
            "EXPLAIN ATTACH DATABASE ':memory:' AS extra",
            "DETACH DATABASE main",
            "EXPLAIN DETACH DATABASE main",
            "INSERT INTO sessions(session_id, agent, started_at, updated_at) VALUES('x','a',0,0)",
            "EXPLAIN INSERT INTO sessions(session_id, agent, started_at, updated_at) VALUES('x','a',0,0)",
            "DELETE FROM events",
            "UPDATE events SET role = 'x'",
            "CREATE TEMP TABLE scratch(x)",
            "EXPLAIN CREATE TEMP TABLE scratch(x)",
            "BEGIN",
            "EXPLAIN BEGIN",
            "SAVEPOINT sp1",
            "VACUUM",
            &format!("VACUUM INTO '{}'", vacuum_target.display()),
            &format!("EXPLAIN VACUUM INTO '{}'", vacuum_target.display()),
            "SELECT load_extension('nope')",
            "SELECT Load_Extension('nope')",
            "SELECT fts3_tokenizer('simple')",
            "SELECT Fts3_Tokenizer('simple')",
            "",
            "   ",
            "-- only a comment",
            "/* only a block comment */",
        ];
        for sql in denied {
            assert!(
                store.query_read_only(sql, 10).is_err(),
                "expected query to be rejected: {sql}"
            );
        }
        assert!(!vacuum_target.exists());

        // Process-wide heap limit and cached connection settings must be untouched.
        let heap_after: i64 = store
            .conn()
            .query_row("PRAGMA hard_heap_limit", [], |r| r.get(0))
            .unwrap();
        assert_eq!(heap_before, heap_after);
        let like_ci = store
            .query_read_only("SELECT ('a' LIKE 'A') AS ci", 10)
            .unwrap();
        assert_eq!(like_ci.rows[0]["ci"], 1);

        // Trailing statements after the first are never executed.
        let multi = store
            .query_read_only(
                "SELECT 1 AS n; PRAGMA hard_heap_limit = 1000000000000; PRAGMA case_sensitive_like = 1",
                10,
            )
            .unwrap();
        assert_eq!(multi.rows[0]["n"], 1);
        let heap_after_multi: i64 = store
            .conn()
            .query_row("PRAGMA hard_heap_limit", [], |r| r.get(0))
            .unwrap();
        assert_eq!(heap_before, heap_after_multi);
        assert_eq!(
            store
                .query_read_only("SELECT ('a' LIKE 'A') AS ci", 10)
                .unwrap()
                .rows[0]["ci"],
            1
        );

        // Legitimate read SQL: comments, VALUES, CTEs, JSON, windows, introspection, EXPLAIN.
        let allowed = [
            "/* lead comment */ SELECT COUNT(*) AS n FROM events",
            "-- line comment\nWITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x < 3) SELECT x FROM c",
            "VALUES (1, 'a'), (2, 'b')",
            "SELECT value FROM events, json_each(events.content, '$.tags') WHERE events.seq = 1",
            "SELECT seq, row_number() OVER (ORDER BY seq DESC) AS rn FROM events",
            "SELECT name FROM pragma_table_info('events')",
            "SELECT name FROM pragma_index_list('events')",
            "PRAGMA table_info('events')",
            "SELECT name FROM sqlite_schema WHERE type = 'table'",
            "EXPLAIN SELECT * FROM events",
            "EXPLAIN QUERY PLAN SELECT rowid FROM events_fts WHERE events_fts MATCH 'authorizer'",
        ];
        for sql in allowed {
            let res = store
                .query_read_only(sql, 20)
                .unwrap_or_else(|e| panic!("expected query to succeed: {sql} ({e})"));
            assert!(!res.rows.is_empty(), "expected rows for: {sql}");
        }

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(format!("{}-wal", path.display()));
        let _ = std::fs::remove_file(format!("{}-shm", path.display()));
    }

    #[test]
    fn read_only_query_enforces_runtime_limits_and_response_budget() {
        let path = env::temp_dir().join(format!("rem-limits-{}.db", now_ms()));
        let mut store = Store::open(&path).unwrap();
        store
            .upsert_session("s1", None, "codex", None, None, 1000, None, false)
            .unwrap();
        for seq in 0..45 {
            store
                .append_event(
                    "s1",
                    Some(seq),
                    1000 + seq,
                    "assistant",
                    None,
                    &"a".repeat(8_000),
                    None,
                )
                .unwrap();
        }

        // Runtime limits: length, SQL length, column count, LIKE pattern length.
        assert!(store.query_read_only("SELECT zeroblob(5000000)", 10).is_err());
        assert!(store
            .query_read_only("SELECT length(randomblob(100000000))", 10)
            .is_err());
        let huge_sql = format!("SELECT '{}'", "x".repeat(70_000));
        assert!(store.query_read_only(&huge_sql, 10).is_err());
        let too_many_cols = format!(
            "SELECT {}",
            (0..65).map(|i| format!("{i} AS c{i}")).collect::<Vec<_>>().join(",")
        );
        assert!(store.query_read_only(&too_many_cols, 10).is_err());
        let long_like = format!("SELECT 'a' LIKE '{}'", "a".repeat(5_000));
        assert!(store.query_read_only(&long_like, 10).is_err());

        // Exact row boundary vs one extra row.
        let exact = store
            .query_read_only("SELECT seq FROM events WHERE seq < 2 ORDER BY seq", 2)
            .unwrap();
        assert_eq!(exact.rows.len(), 2);
        assert!(!exact.truncated);
        let plus_one = store
            .query_read_only("SELECT seq FROM events WHERE seq < 3 ORDER BY seq", 2)
            .unwrap();
        assert_eq!(plus_one.rows.len(), 2);
        assert!(plus_one.truncated);

        // Byte budget stops early and keeps compact JSON <= RESPONSE_BUDGET.
        let big = store
            .query_read_only("SELECT seq, content FROM events ORDER BY seq", 100)
            .unwrap();
        assert!(big.truncated);
        assert!(!big.rows.is_empty() && big.rows.len() < 45);
        let serialized = serde_json::to_string(&serde_json::json!({
            "row_count": big.rows.len(),
            "rows": big.rows,
            "truncated": true
        }))
        .unwrap();
        assert!(serialized.len() <= RESPONSE_BUDGET);
        // Explorer `/api/sql` returns `json!(res.rows)` as a plain JSON array.
        assert!(serde_json::json!(big.rows).is_array());

        // Escaped text (each quote expands to `\"`) is accounted for accurately.
        let escaped_sql = "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i < 30) \
                           SELECT i, replace(printf('%.*c', 8000, 'x'), 'x', '\"') AS q FROM c";
        let escaped = store.query_read_only(escaped_sql, 100).unwrap();
        assert!(escaped.truncated);
        let escaped_json = serde_json::to_string(&serde_json::json!({
            "row_count": escaped.rows.len(),
            "rows": escaped.rows,
            "truncated": true
        }))
        .unwrap();
        assert!(escaped_json.len() <= RESPONSE_BUDGET);

        // Wide row (18 cols * 8000 B ~= 144 KB): first fits, second (~288 KB > 256 KiB) truncates.
        let wide_cols = (0..18)
            .map(|i| format!("printf('%.*c', 8000, 'w') AS c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let wide = store
            .query_read_only(
                &format!("SELECT {wide_cols} FROM (VALUES(1),(2))"),
                10,
            )
            .unwrap();
        assert_eq!(wide.rows.len(), 1);
        assert!(wide.truncated);

        // Oversized first row (40 cols * 8 KiB ~= 320 KiB > 256 KiB) errors cleanly.
        let oversized_cols = (0..40)
            .map(|i| format!("printf('%.*c', 8000, 'z') AS c{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        assert!(store
            .query_read_only(&format!("SELECT {oversized_cols}"), 10)
            .is_err());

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
                Some(0),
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
                Some(1),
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
                Some(2),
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
                Some(3),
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
                Some(4),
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
                Some(5),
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
                Some(6),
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
        let path = env::temp_dir().join(format!("rem-exclude-{}.db", now_ms()));
        let store = Store::open(&path).unwrap();
        for sid in ["live", "live:subagent:a", "older"] {
            store
                .upsert_session(sid, None, "claude-code", None, None, 1000, None, false)
                .unwrap();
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
                Some(0),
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
}
