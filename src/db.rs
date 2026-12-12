use rusqlite::{params, types::ValueRef, Connection, OpenFlags};
use serde::Serialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_EVENT_CHARS: usize = 32_768;
const MAX_FILES_TOUCHED_CHARS: usize = 4_096;
const MAX_TITLE_CHARS: usize = 512;
const MAX_PEM_LOOKAHEAD: usize = 16_384;
const DEFAULT_READ_EVENTS: i64 = 21;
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

#[derive(Debug)]
pub struct ReadPage {
    pub events: Vec<EventRecord>,
    pub next_start: Option<i64>,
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
        let redacted_title = title.map(|t| sanitize_bounded_cow(t, MAX_TITLE_CHARS));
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
        let tool_name = tool_name.map(redact_secrets_cow);
        let files_touched =
            files_touched.map(|f| sanitize_bounded_cow(f, MAX_FILES_TOUCHED_CHARS));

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
                tool_name.as_deref(),
                content.as_ref(),
                files_touched.as_deref()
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
            params![
                session_id,
                ts,
                role,
                tool_name.as_deref(),
                content.as_ref(),
                files_touched.as_deref()
            ],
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

fn sanitize_bounded_cow(input: &str, max_bytes: usize) -> Cow<'_, str> {
    let redacted = redact_secrets_cow(input);
    if redacted.len() > max_bytes {
        Cow::Owned(truncate_utf8(&redacted, max_bytes))
    } else {
        redacted
    }
}

pub fn sanitize_content_cow(input: &str) -> Cow<'_, str> {
    sanitize_bounded_cow(input, MAX_EVENT_CHARS)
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

fn is_bearer_body_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'~' | b'+' | b'/' | b'-')
}

fn is_url_val_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'-' | b'_' | b'.' | b'~' | b'%' | b'+' | b'/' | b'=' | b':' | b'@'
        )
}

fn query_param_min_len(norm: &[u8]) -> Option<usize> {
    match norm {
        b"xamzsignature"
        | b"xamzsecuritytoken"
        | b"xamzcredential"
        | b"xgoogsignature"
        | b"xgoogcredential" => Some(1),
        b"apikey"
        | b"accesstoken"
        | b"refreshtoken"
        | b"authtoken"
        | b"clientsecret"
        | b"apisecret"
        | b"secretkey"
        | b"privatekey"
        | b"sig"
        | b"signature" => Some(8),
        b"token" | b"secret" | b"idtoken" => Some(12),
        b"auth" => Some(16),
        _ => None,
    }
}

fn match_secret_query_param(bytes: &[u8], i: usize) -> Option<(usize, usize)> {
    let name_start = match bytes[i] {
        b'?' => i + 1,
        b'&' => {
            if bytes[i + 1..].len() >= 4 && bytes[i + 1..i + 5].eq_ignore_ascii_case(b"amp;") {
                i + 5
            } else {
                i + 1
            }
        }
        b'\\' => {
            if bytes[i..].starts_with(b"\\u0026") {
                i + 6
            } else {
                return None;
            }
        }
        _ => return None,
    };

    if !bytes.get(name_start).is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }

    let mut norm = [0u8; 24];
    let mut nlen = 0usize;
    let mut p = name_start;
    let limit = (name_start + 32).min(bytes.len());
    while p < limit {
        let c = bytes[p];
        if c.is_ascii_alphanumeric() {
            if nlen == norm.len() {
                return None;
            }
            norm[nlen] = c.to_ascii_lowercase();
            nlen += 1;
            p += 1;
        } else if c == b'_' || c == b'-' {
            p += 1;
        } else {
            break;
        }
    }

    if bytes.get(p) != Some(&b'=') {
        return None;
    }
    let min_len = query_param_min_len(&norm[..nlen])?;

    let val_start = p + 1;
    let mut v = val_start;
    while v < bytes.len() {
        if is_url_val_byte(bytes[v]) {
            v += 1;
        } else if bytes[v] == b'\\' {
            let bs = bytes[v..].iter().take_while(|&&c| c == b'\\').count();
            if (bs == 1 || bs == 2) && bytes.get(v + bs) == Some(&b'/') {
                v += bs + 1;
            } else {
                break;
            }
        } else {
            break;
        }
    }
    while v > val_start && bytes[v - 1] == b'.' {
        v -= 1;
    }

    (v - val_start >= min_len).then_some((val_start, v))
}

fn parse_pem_private_header(bytes: &[u8], start: usize) -> Option<(&[u8], usize)> {
    let label_start = start + 11; // after "-----BEGIN "
    let limit = (label_start + 64).min(bytes.len());
    let mut p = label_start;
    while p < limit {
        if bytes[p..].starts_with(b"-----") {
            let label = &bytes[label_start..p];
            if label == b"PRIVATE KEY"
                || label.ends_with(b" PRIVATE KEY")
                || label.ends_with(b" PRIVATE KEY BLOCK")
            {
                return Some((label, p + 5));
            }
            return None;
        }
        let c = bytes[p];
        if c.is_ascii_uppercase() || c.is_ascii_digit() || c == b' ' || c == b'-' {
            p += 1;
        } else {
            return None;
        }
    }
    None
}

fn detect_escaped_newline(bytes: &[u8], pos: usize) -> Option<(usize, usize)> {
    let bs = bytes[pos..].iter().take_while(|&&c| c == b'\\').count();
    if bs == 0 {
        return None;
    }
    let after = pos + bs;
    if bytes.get(after) == Some(&b'n') {
        return Some((bs, after + 1));
    }
    if bytes.get(after) == Some(&b'r') {
        let next = after + 1;
        if bytes[next..].len() > bs
            && bytes[next..next + bs].iter().all(|&c| c == b'\\')
            && bytes[next + bs] == b'n'
        {
            return Some((bs, next + bs + 1));
        }
    }
    None
}

fn detect_line_break(bytes: &[u8], pos: usize) -> Option<(usize, usize)> {
    if bytes.get(pos) == Some(&b'\r') && bytes.get(pos + 1) == Some(&b'\n') {
        Some((0, pos + 2))
    } else if bytes.get(pos) == Some(&b'\n') {
        Some((0, pos + 1))
    } else {
        detect_escaped_newline(bytes, pos)
    }
}

fn find_matching_pem_footer(bytes: &[u8], header_end: usize, label: &[u8]) -> Option<usize> {
    let ws_end = header_end
        + bytes[header_end..]
            .iter()
            .take_while(|&&c| c == b' ' || c == b'\t')
            .count();
    let inline = match bytes.get(ws_end) {
        None => return None,
        Some(b'`' | b'"' | b'\'' | b')' | b']' | b',' | b'.' | b';') => return None,
        _ => detect_line_break(bytes, ws_end).is_none(),
    };

    let limit = if inline {
        (header_end + MAX_PEM_LOOKAHEAD).min(bytes.len())
    } else {
        bytes.len()
    };
    let mut p = header_end;
    while p < limit {
        match bytes[p] {
            b'"' => return None,
            b'\n' | b'\r' if inline => return None,
            b'-' if bytes[p..].starts_with(b"-----") => {
                let tail = &bytes[p + 5..];
                if tail.starts_with(b"BEGIN ") {
                    return None;
                }
                if let Some(after_end) = tail.strip_prefix(b"END ") {
                    if after_end.starts_with(label)
                        && after_end[label.len()..].starts_with(b"-----")
                    {
                        return Some(p + 9 + label.len() + 5);
                    }
                    return None;
                }
                p += 5;
            }
            _ => p += 1,
        }
    }
    None
}

fn next_pem_line(bytes: &[u8], start: usize, esc_bs: usize) -> (usize, Option<usize>) {
    if esc_bs == 0 {
        let mut p = start;
        while p < bytes.len() {
            match bytes[p] {
                b'\n' => return (p, Some(p + 1)),
                b'\r' => {
                    let next = if bytes.get(p + 1) == Some(&b'\n') {
                        p + 2
                    } else {
                        p + 1
                    };
                    return (p, Some(next));
                }
                _ => p += 1,
            }
        }
        return (bytes.len(), None);
    }

    let mut p = start;
    while p < bytes.len() {
        match bytes[p] {
            b'"' => return (p, None),
            b'\\' => {
                if let Some((bs, next)) = detect_escaped_newline(bytes, p) {
                    if bs == esc_bs {
                        return (p, Some(next));
                    }
                }
                let bs = bytes[p..].iter().take_while(|&&c| c == b'\\').count();
                if bs < esc_bs && bytes.get(p + bs) == Some(&b'"') {
                    return (p, None);
                }
                p = (p + bs + 1).min(bytes.len());
            }
            _ => p += 1,
        }
    }
    (bytes.len(), None)
}

fn trim_pem_line(mut s: &[u8], esc_bs: usize) -> &[u8] {
    loop {
        if let Some(&first) = s.first() {
            if first == b' ' || first == b'\t' {
                s = &s[1..];
                continue;
            }
            if esc_bs > 0
                && s.len() > esc_bs
                && s[..esc_bs].iter().all(|&c| c == b'\\')
                && s[esc_bs] == b't'
            {
                s = &s[esc_bs + 1..];
                continue;
            }
        }
        break;
    }
    loop {
        if let Some(&last) = s.last() {
            if last == b' ' || last == b'\t' {
                s = &s[..s.len() - 1];
                continue;
            }
            if esc_bs > 0
                && s.len() > esc_bs
                && last == b't'
                && s[s.len() - 1 - esc_bs..s.len() - 1]
                    .iter()
                    .all(|&c| c == b'\\')
            {
                s = &s[..s.len() - 1 - esc_bs];
                continue;
            }
        }
        break;
    }
    s
}

fn is_pem_meta_line(trimmed: &[u8]) -> bool {
    const HEADERS: &[&[u8]] = &[
        b"proc-type:",
        b"dek-info:",
        b"version:",
        b"comment:",
        b"messageid:",
        b"hash:",
        b"charset:",
    ];
    HEADERS
        .iter()
        .any(|h| trimmed.len() >= h.len() && trimmed[..h.len()].eq_ignore_ascii_case(h))
}

fn parse_pem_b64_line(line: &[u8], esc_bs: usize) -> Option<(usize, bool, bool)> {
    if line.is_empty() {
        return None;
    }
    let pgp_crc = line[0] == b'=';
    let mut p = usize::from(pgp_crc);
    let mut logical_len = usize::from(pgp_crc);
    let mut seen_pad = false;
    let mut has_non_lower = pgp_crc;

    while p < line.len() {
        let c = line[p];
        if c == b'=' {
            if pgp_crc {
                return None;
            }
            seen_pad = true;
            has_non_lower = true;
            logical_len += 1;
            p += 1;
        } else if !seen_pad && (c.is_ascii_alphanumeric() || c == b'+' || c == b'/') {
            has_non_lower |= !c.is_ascii_lowercase();
            logical_len += 1;
            p += 1;
        } else if !seen_pad && esc_bs > 0 && c == b'\\' {
            let bs = line[p..].iter().take_while(|&&x| x == b'\\').count();
            if (1..=esc_bs).contains(&bs) && line.get(p + bs) == Some(&b'/') {
                has_non_lower = true;
                logical_len += 1;
                p += bs + 1;
            } else {
                return None;
            }
        } else {
            return None;
        }
    }

    if pgp_crc && logical_len != 5 {
        return None;
    }
    Some((logical_len, seen_pad, has_non_lower))
}

fn consume_optional_pgp_crc(bytes: &[u8], next_pos: Option<usize>, esc_bs: usize) -> Option<usize> {
    let np = next_pos?;
    let (ce, _) = next_pem_line(bytes, np, esc_bs);
    let t = trim_pem_line(&bytes[np..ce], esc_bs);
    (t.first() == Some(&b'=') && parse_pem_b64_line(t, esc_bs).is_some()).then_some(ce)
}

fn unmatched_pem_body_end(bytes: &[u8], header_end: usize) -> usize {
    let ws_end = header_end
        + bytes[header_end..]
            .iter()
            .take_while(|&&c| c == b' ' || c == b'\t')
            .count();

    let Some((esc_bs, mut pos)) = detect_line_break(bytes, ws_end) else {
        // Inline truncated key: `-----BEGIN PRIVATE KEY----- MIIEpAIBAAKCAQEA...`
        if ws_end > header_end {
            let run = bytes[ws_end..]
                .iter()
                .take_while(|&&c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'/' | b'='))
                .count();
            if run >= 16 {
                return ws_end + run;
            }
        }
        return header_end;
    };

    let mut consumed_end = header_end;
    let mut seen_b64 = false;
    let mut pre_body_bytes = 0usize;

    loop {
        let (content_end, next_pos) = next_pem_line(bytes, pos, esc_bs);
        let trimmed = trim_pem_line(&bytes[pos..content_end], esc_bs);

        if trimmed.is_empty() {
            if seen_b64 {
                break;
            }
            pre_body_bytes += next_pos.unwrap_or(content_end) - pos;
            if pre_body_bytes > MAX_PEM_LOOKAHEAD {
                break;
            }
        } else if trimmed.starts_with(b"-----") {
            break;
        } else if !seen_b64 && is_pem_meta_line(trimmed) {
            consumed_end = content_end;
            pre_body_bytes += next_pos.unwrap_or(content_end) - pos;
            if pre_body_bytes > MAX_PEM_LOOKAHEAD {
                break;
            }
        } else if let Some((b64_len, ends_eq, has_non_lower)) =
            parse_pem_b64_line(trimmed, esc_bs)
        {
            let pgp_crc = trimmed[0] == b'=';
            if !seen_b64 {
                if !pgp_crc && (b64_len >= 16 || (b64_len >= 4 && ends_eq)) {
                    seen_b64 = true;
                    consumed_end = content_end;
                    if ends_eq {
                        if let Some(ce) = consume_optional_pgp_crc(bytes, next_pos, esc_bs) {
                            consumed_end = ce;
                        }
                        break;
                    }
                } else {
                    break;
                }
            } else if pgp_crc {
                consumed_end = content_end;
                break;
            } else if b64_len >= 16 {
                consumed_end = content_end;
                if ends_eq {
                    if let Some(ce) = consume_optional_pgp_crc(bytes, next_pos, esc_bs) {
                        consumed_end = ce;
                    }
                    break;
                }
            } else {
                // Short final base64 fragment after established key material.
                let next_is_boundary = next_pos.is_none_or(|np| {
                    let (ce, _) = next_pem_line(bytes, np, esc_bs);
                    let t = trim_pem_line(&bytes[np..ce], esc_bs);
                    t.is_empty()
                        || t.starts_with(b"-----")
                        || t.starts_with(b"...[truncated")
                        || (t.first() == Some(&b'=') && parse_pem_b64_line(t, esc_bs).is_some())
                });
                if ends_eq || has_non_lower || next_is_boundary {
                    consumed_end = content_end;
                    if let Some(ce) = consume_optional_pgp_crc(bytes, next_pos, esc_bs) {
                        consumed_end = ce;
                    }
                }
                break;
            }
        } else {
            break;
        }

        match next_pos {
            Some(np) if np < bytes.len() => pos = np,
            _ => break,
        }
    }

    consumed_end
}

#[inline]
fn emit_redaction(
    out: &mut Option<String>,
    input: &str,
    last_copied: &mut usize,
    keep_until: usize,
    marker: &str,
    next_i: usize,
    prev_emitted_byte: &mut Option<u8>,
) {
    let buf = out.get_or_insert_with(|| String::with_capacity(input.len()));
    buf.push_str(&input[*last_copied..keep_until]);
    buf.push_str(marker);
    *prev_emitted_byte = marker.as_bytes().last().copied();
    *last_copied = next_i;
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
                if let Some((label, header_end)) = parse_pem_private_header(bytes, i) {
                    let end_idx = find_matching_pem_footer(bytes, header_end, label)
                        .unwrap_or_else(|| unmatched_pem_body_end(bytes, header_end));
                    emit_redaction(
                        &mut out,
                        input,
                        &mut last_copied,
                        i,
                        "[PRIVATE KEY REDACTED]",
                        end_idx,
                        &mut prev_emitted_byte,
                    );
                    i = end_idx;
                    continue;
                }
                i += 11;
            }
            b's' | b'g' | b'x' | b'A' => {
                let boundary_byte = if i > last_copied {
                    Some(bytes[i - 1])
                } else {
                    prev_emitted_byte
                };
                if boundary_byte.is_some_and(is_word_byte) {
                    i += 1;
                    continue;
                }
                let rest = &bytes[i..];
                if b == b'A' && rest.starts_with(b"ASIA") {
                    if rest.len() >= 20
                        && rest[4..20]
                            .iter()
                            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
                        && rest.get(20).is_none_or(|&c| !is_word_byte(c))
                    {
                        emit_redaction(
                            &mut out,
                            input,
                            &mut last_copied,
                            i + 4,
                            "[REDACTED]",
                            i + 20,
                            &mut prev_emitted_byte,
                        );
                        i += 20;
                        continue;
                    }
                    i += 4;
                    continue;
                }

                let group: &[&[u8]] = match b {
                    b's' => &[b"sk-proj-", b"sk-ant-", b"sk_live_", b"sk-"],
                    b'g' => &[
                        b"github_pat_",
                        b"glpat-",
                        b"ghp_",
                        b"gho_",
                        b"ghu_",
                        b"ghs_",
                        b"ghr_",
                    ],
                    b'x' => &[b"xoxb-", b"xoxp-", b"xoxa-", b"xoxr-", b"xoxs-", b"xapp-"],
                    b'A' => &[b"AKIA", b"AIza"],
                    _ => &[],
                };
                let mut matched = false;
                for &pfx in group {
                    if rest.starts_with(pfx) {
                        let token_len = rest[pfx.len()..]
                            .iter()
                            .take_while(|&&c| is_token_byte(c))
                            .count();
                        if token_len >= 16 {
                            let next_i = i + pfx.len() + token_len;
                            emit_redaction(
                                &mut out,
                                input,
                                &mut last_copied,
                                i + pfx.len(),
                                "[REDACTED]",
                                next_i,
                                &mut prev_emitted_byte,
                            );
                            i = next_i;
                            matched = true;
                            break;
                        }
                    }
                }
                if !matched {
                    i += 1;
                }
            }
            b'b' | b'B' => {
                let rest = &bytes[i..];
                if rest.len() >= 7 && (rest[1] | 0x20) == b'e' {
                    let boundary_byte = if i > last_copied {
                        Some(bytes[i - 1])
                    } else {
                        prev_emitted_byte
                    };
                    if boundary_byte.is_none_or(|c| !is_word_byte(c))
                        && rest[..6].eq_ignore_ascii_case(b"bearer")
                        && matches!(rest[6], b' ' | b'\t')
                    {
                        let ws_len = rest[6..]
                            .iter()
                            .take_while(|&&c| c == b' ' || c == b'\t')
                            .count();
                        let pfx_len = 6 + ws_len;
                        let after = &rest[pfx_len..];
                        let mut body_len = after
                            .iter()
                            .take_while(|&&c| is_bearer_body_byte(c))
                            .count();
                        let pad_len = after[body_len..]
                            .iter()
                            .take_while(|&&c| c == b'=')
                            .count();
                        if pad_len == 0 {
                            while body_len > 0 && after[body_len - 1] == b'.' {
                                body_len -= 1;
                            }
                        }
                        let token_len = body_len + pad_len;
                        if body_len > 0 && token_len >= 16 {
                            let next_i = i + pfx_len + token_len;
                            emit_redaction(
                                &mut out,
                                input,
                                &mut last_copied,
                                i + pfx_len,
                                "[REDACTED]",
                                next_i,
                                &mut prev_emitted_byte,
                            );
                            i = next_i;
                            continue;
                        }
                        i += pfx_len;
                        continue;
                    }
                }
                i += 1;
            }
            b'?' | b'&' | b'\\' => {
                if let Some((val_start, val_end)) = match_secret_query_param(bytes, i) {
                    emit_redaction(
                        &mut out,
                        input,
                        &mut last_copied,
                        val_start,
                        "[REDACTED]",
                        val_end,
                        &mut prev_emitted_byte,
                    );
                    i = val_end;
                    continue;
                }
                i += 1;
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
            format!(
                "call_mcp_tool: {}",
                serde_json::json!({
                    "Arguments": {
                        "query": "needle",
                        "key": "-----BEGIN PRIVATE KEY-----\nMIIEpAIBAAKCAQEA1234567890\n-----END PRIVATE KEY-----\n"
                    },
                    "ServerName": "rem",
                    "ToolName": "memory_search"
                })
            ),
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
        // Private key inside Arguments must not wipe ServerName/ToolName, so self-echo hiding stays intact.
        let pem_ev = store.read_session("s", 5, Some(5), 4096, &[]).unwrap().events;
        let json_part = pem_ev[0].content.strip_prefix("call_mcp_tool: ").unwrap();
        let parsed: Value = serde_json::from_str(json_part).unwrap();
        assert_eq!(parsed["ServerName"], "rem");
        assert_eq!(parsed["ToolName"], "memory_search");
        assert_eq!(parsed["Arguments"]["key"], "[PRIVATE KEY REDACTED]\n");

        let search = |role, limit| {
            store
                .search("needle", None, role, None, None, None, limit)
                .unwrap()
        };
        let hits = search(None, 4);
        assert_eq!(hits.len(), 4);
        assert!(hits.iter().all(|h| h.seq != 4 && h.seq != 5));
        assert_eq!(search(Some("tool_call"), 10).len(), 6);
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

    #[test]
    fn write_boundary_sanitizes_files_touched_tool_name_and_titles() {
        let store = Store::open(Path::new(":memory:")).unwrap();
        let long_title = format!(
            "{} https://s3.amazonaws.com/b/k?X-Amz-Signature=titlecanary9876543210 {}",
            "t".repeat(500),
            "z".repeat(40)
        );
        store
            .upsert_session("s1", None, "claude-code", Some("main"), None, 1000, Some(&long_title), false)
            .unwrap();
        let sessions = store.list_sessions(None, None, None, None, 10).unwrap();
        let stored_title = sessions[0].title.as_deref().unwrap();
        assert!(!stored_title.contains("titlecanary9876543210"));
        assert!(stored_title.contains("[truncated"));
        assert!(stored_title.contains("X-Amz-Signature=[REDACTED]") || stored_title.len() < 560);
        // Existing overwrite semantics: overwrite=false keeps existing title, overwrite=true replaces it.
        store
            .upsert_session("s1", None, "claude-code", Some("main"), None, 1001, Some("ignored"), false)
            .unwrap();
        assert_eq!(store.list_sessions(None, None, None, None, 10).unwrap()[0].title.as_deref(), Some(stored_title));
        store
            .upsert_session("s1", None, "claude-code", Some("main"), None, 1002, Some("Explicit ?sig=secretvalue123456"), true)
            .unwrap();
        assert_eq!(
            store.list_sessions(None, None, None, None, 10).unwrap()[0].title.as_deref(),
            Some("Explicit ?sig=[REDACTED]")
        );

        // Explicit-seq INSERT: secret exclusively in files_touched + ordinary filename control.
        let canary_explicit = "canaryexplicit99887766";
        store
            .append_event(
                "s1",
                Some(0),
                1010,
                "tool_call",
                Some("call_mcp_tool"),
                "clean explicit content",
                Some(&format!(
                    "src/ordinary_file.rs https://storage.googleapis.com/b/o?X-Goog-Signature={canary_explicit}"
                )),
            )
            .unwrap();
        // Auto-seq INSERT: secret exclusively in files_touched.
        let canary_auto = "canaryauto5544332211";
        let auto_seq = store
            .append_event(
                "s1",
                None,
                1011,
                "tool_call",
                Some("mcp__memory__create_entities"),
                "clean auto content",
                Some(&format!("src/other.rs sk-proj-{canary_auto}")),
            )
            .unwrap();
        assert_eq!(auto_seq, 1);
        // None stays SQL NULL; tool_name secret redacts while ordinary MCP names survive.
        store
            .append_event(
                "s1",
                None,
                1012,
                "tool_call",
                Some("fetch?X-Amz-Signature=toolcanary123456"),
                "clean null files",
                None,
            )
            .unwrap();
        // Oversized Unicode files_touched truncates safely on a UTF-8 boundary.
        let big_files = format!(
            "{} https://x.test/f?sig=bigfilecanary123456",
            "é/".repeat(2500)
        );
        store
            .append_event("s1", None, 1013, "assistant", None, "clean big files", Some(&big_files))
            .unwrap();

        // read_session assertions.
        let evs = store.read_session("s1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs[0].tool_name.as_deref(), Some("call_mcp_tool"));
        assert_eq!(
            evs[0].files_touched.as_deref(),
            Some("src/ordinary_file.rs https://storage.googleapis.com/b/o?X-Goog-Signature=[REDACTED]")
        );
        assert_eq!(evs[1].tool_name.as_deref(), Some("mcp__memory__create_entities"));
        assert_eq!(evs[1].files_touched.as_deref(), Some("src/other.rs sk-proj-[REDACTED]"));
        assert_eq!(evs[2].tool_name.as_deref(), Some("fetch?X-Amz-Signature=[REDACTED]"));
        assert_eq!(evs[2].files_touched, None);
        let trunc_files = evs[3].files_touched.as_deref().unwrap();
        assert!(!trunc_files.contains("bigfilecanary123456"));
        assert!(trunc_files.contains("[truncated"));
        assert!(trunc_files.len() <= MAX_FILES_TOUCHED_CHARS + 64);

        // Direct SQL assertions on events and FTS5 column-specific MATCH.
        let fts_count = |q: &str| -> i64 {
            store
                .conn()
                .query_row("SELECT COUNT(*) FROM events_fts WHERE events_fts MATCH ?1", params![q], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(fts_count(&format!("files_touched:{canary_explicit}")), 0);
        assert_eq!(fts_count(&format!("files_touched:{canary_auto}")), 0);
        assert_eq!(fts_count("files_touched:ordinary_file"), 1);
        let null_check: Option<String> = store
            .conn()
            .query_row("SELECT files_touched FROM events WHERE session_id = 's1' AND seq = 2", [], |r| r.get(0))
            .unwrap();
        assert!(null_check.is_none());

        // Search hits: secret yields 0 hits; file LIKE filtering on ordinary filename still works.
        assert!(store.search(canary_explicit, None, None, None, None, None, 10).unwrap().is_empty());
        assert!(store.search(canary_auto, None, None, None, None, None, 10).unwrap().is_empty());
        let hits = store
            .search("clean explicit", None, Some("tool_call"), Some("ordinary_file.rs"), None, None, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert!(!hits[0].files_touched.as_deref().unwrap().contains(canary_explicit));
    }

    #[test]
    fn redacts_bearer_signed_urls_prefixes_and_bounded_pems() {
        // Bearer: case-insensitive, repeated spaces/tabs, RFC 6750 +/~==, adjacent punctuation, boundaries.
        assert_eq!(
            redact_secrets("authorization: bearer eyJhbGciOiJIUzI1NiJ9.abcdef123456"),
            "authorization: bearer [REDACTED]"
        );
        assert_eq!(
            redact_secrets("AUTHORIZATION: BEARER   YWJjZGVmZ2hpamtsbW5vcHFyc3R1+abc/def~1=="),
            "AUTHORIZATION: BEARER   [REDACTED]"
        );
        assert_eq!(
            redact_secrets("Header:\tBeArEr\t\tabcdef1234567890+/~="),
            "Header:\tBeArEr\t\t[REDACTED]"
        );
        assert_eq!(
            redact_secrets("(bearer abcdef1234567890), \"Bearer abcdef1234567890\"; Sent bearer abcdef1234567890."),
            "(bearer [REDACTED]), \"Bearer [REDACTED]\"; Sent bearer [REDACTED]."
        );
        assert_eq!(
            redact_secrets("forbearer abcdef1234567890 bearer short123"),
            "forbearer abcdef1234567890 bearer short123"
        );

        // Signed URLs: AWS, GCS, Azure SAS, percent encoding, all-letter values, multi-param, &amp;, JSON \u0026 & \/.
        assert_eq!(
            redact_secrets(
                "https://s3.amazonaws.com/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Security-Token=IQoJb3JpZ2luX2Vj&X-Amz-Signature=deadbeef&X-Amz-Expires=300"
            ),
            "https://s3.amazonaws.com/b/k?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=[REDACTED]&X-Amz-Security-Token=[REDACTED]&X-Amz-Signature=[REDACTED]&X-Amz-Expires=300"
        );
        assert_eq!(
            redact_secrets("gs://b/k?X-Goog-Credential=svc@proj.iam.gserviceaccount.com/2026&X-Goog-Signature=abcdef"),
            "gs://b/k?X-Goog-Credential=[REDACTED]&X-Goog-Signature=[REDACTED]"
        );
        assert_eq!(
            redact_secrets("https://acct.blob.core.windows.net/c/b?sv=2022-11-02&sp=r&sig=AbCdEfGhIjKlMnOp%2B%2F%3D%3D#frag"),
            "https://acct.blob.core.windows.net/c/b?sv=2022-11-02&sp=r&sig=[REDACTED]#frag"
        );
        assert_eq!(
            redact_secrets("https://api.test/v1?access_token=allletterstokenvalue&amp;api_key=lettersonlykey&token=twelveletter&auth=sixteenletterkey"),
            "https://api.test/v1?access_token=[REDACTED]&amp;api_key=[REDACTED]&token=[REDACTED]&auth=[REDACTED]"
        );
        let json_url = r#"{"url":"https://s3.test/b/k?X-Amz-Credential=abc\/def\/ghi\u0026X-Amz-Signature=deadbeef","ok":true}"#;
        let json_url_redacted = redact_secrets(json_url);
        let parsed_url: Value = serde_json::from_str(&json_url_redacted).unwrap();
        assert_eq!(
            parsed_url["url"],
            "https://s3.test/b/k?X-Amz-Credential=[REDACTED]&X-Amz-Signature=[REDACTED]"
        );
        assert_eq!(parsed_url["ok"], true);

        // Negative cases: ordinary code assignments, non-secret query params, ordinary paths.
        for clean in [
            "max_tokens=4096",
            "token = get_token()",
            "password=config.password",
            "monkey=banana12345",
            "https://x.test/item?key=ordinary_cache_key_12345&code=ERR_SOME_LONG_CODE",
            "/api/read?session_id=0123456789abcdef012345&policy=standard_policy_12345",
            "src/auth/token_manager.rs /Users/dev/project/secret_key.md",
            "?sig=sha256&token=short12345&auth=oauth2_google",
        ] {
            assert_eq!(redact_secrets(clean), clean, "false positive on {clean}");
            assert!(matches!(redact_secrets_cow(clean), Cow::Borrowed(_)));
        }

        // Prefixes: all added prefixes + ASIA shape validation.
        for (pfx, tok) in [
            ("ghr_", "1234567890abcdef1234"),
            ("glpat-", "1234567890abcdef1234"),
            ("xoxa-", "1234567890abcdef1234"),
            ("xoxr-", "1234567890abcdef1234"),
            ("xoxs-", "1234567890abcdef1234"),
            ("xapp-", "1234567890abcdef1234"),
            ("sk_live_", "1234567890abcdef1234"),
        ] {
            assert_eq!(redact_secrets(&format!("v={pfx}{tok}")), format!("v={pfx}[REDACTED]"));
        }
        assert_eq!(redact_secrets("ASIA1234567890ABCDEF."), "ASIA[REDACTED].");
        for bad_asia in [
            "ASIAN_PACIFIC_ISLANDER",
            "ASIA1234567890ABCDE",    // 15 chars
            "ASIA1234567890ABCDEFG",  // 17 chars
            "ASIA1234567890abcdef",   // lowercase
            "ASIA1234567890ABCDEF_X", // word char after 16
            "myASIA1234567890ABCDEF", // no left boundary
        ] {
            assert_eq!(redact_secrets(bad_asia), bad_asia, "bad ASIA redacted: {bad_asia}");
        }

        // Matched PEMs: EC, OpenSSH, encrypted, PGP, inline suffix, one-line JSON, cert-before-key one line.
        assert_eq!(
            redact_secrets("-----BEGIN EC PRIVATE KEY-----\nMHcCAQEE\n-----END EC PRIVATE KEY----- after"),
            "[PRIVATE KEY REDACTED] after"
        );
        assert_eq!(
            redact_secrets("-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaA==\n-----END OPENSSH PRIVATE KEY-----"),
            "[PRIVATE KEY REDACTED]"
        );
        assert_eq!(
            redact_secrets("-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,0123\n\nMIIE\n-----END RSA PRIVATE KEY-----\nok"),
            "[PRIVATE KEY REDACTED]\nok"
        );
        assert_eq!(
            redact_secrets("-----BEGIN PGP PRIVATE KEY BLOCK-----\nVersion: GnuPG v2\n\nlQOYBG==\n=aB12\n-----END PGP PRIVATE KEY BLOCK-----\nok"),
            "[PRIVATE KEY REDACTED]\nok"
        );
        let one_line_json = r#"{"content":"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n","file_path":"/x/y.pem","other":"keep me"}"#;
        let parsed_pem: Value = serde_json::from_str(&redact_secrets(one_line_json)).unwrap();
        assert_eq!(parsed_pem["content"], "[PRIVATE KEY REDACTED]\n");
        assert_eq!(parsed_pem["file_path"], "/x/y.pem");
        assert_eq!(parsed_pem["other"], "keep me");

        let cert_and_key_json = r#"{"a":"-----BEGIN CERTIFICATE-----\nCERT\n-----END CERTIFICATE-----","mid":"keep","b":"-----BEGIN PRIVATE KEY-----\nSECRET\n-----END PRIVATE KEY-----","tail":"ok"}"#;
        let parsed_ck: Value = serde_json::from_str(&redact_secrets(cert_and_key_json)).unwrap();
        assert_eq!(parsed_ck["a"], "-----BEGIN CERTIFICATE-----\nCERT\n-----END CERTIFICATE-----");
        assert_eq!(parsed_ck["mid"], "keep");
        assert_eq!(parsed_ck["b"], "[PRIVATE KEY REDACTED]");
        assert_eq!(parsed_ck["tail"], "ok");

        // Unmatched PEMs: bare header + prose, truncated EOF, escaped JSON, indented YAML, unrelated cert footer, nested BEGIN, oversized continuous payload.
        assert_eq!(
            redact_secrets("Check `-----BEGIN RSA PRIVATE KEY-----` in parser. Next step: deploy."),
            "Check `[PRIVATE KEY REDACTED]` in parser. Next step: deploy."
        );
        assert_eq!(
            redact_secrets("-----BEGIN PRIVATE KEY-----\nUnrelated prose that should survive."),
            "[PRIVATE KEY REDACTED]\nUnrelated prose that should survive."
        );
        assert_eq!(
            redact_secrets("-----BEGIN PRIVATE KEY-----\nMIIEpAIBAAKCAQEA1234567890\nabc"),
            "[PRIVATE KEY REDACTED]"
        );
        let unclosed_json = r#"{"pem":"-----BEGIN PRIVATE KEY-----\nMIIEpAIBAAKCAQEA\/1234567890\nQkJC==","keep":"yes"}"#;
        let parsed_unclosed: Value = serde_json::from_str(&redact_secrets(unclosed_json)).unwrap();
        assert_eq!(parsed_unclosed["pem"], "[PRIVATE KEY REDACTED]");
        assert_eq!(parsed_unclosed["keep"], "yes");
        assert_eq!(
            redact_secrets("key: |\n  -----BEGIN PRIVATE KEY-----\n  MIIEpAIBAAKCAQEA1234567890\n  QkJC==\nother: value"),
            "key: |\n  [PRIVATE KEY REDACTED]\nother: value"
        );
        assert_eq!(
            redact_secrets("-----BEGIN PRIVATE KEY-----\nMIIEpAIBAAKCAQEA1234567890\n-----END CERTIFICATE-----\nkeep"),
            "[PRIVATE KEY REDACTED]\n-----END CERTIFICATE-----\nkeep"
        );
        assert_eq!(
            redact_secrets("-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA1234567890\n-----BEGIN EC PRIVATE KEY-----\nECBODY1234567890ABCD\n-----END EC PRIVATE KEY-----\ntail"),
            "[PRIVATE KEY REDACTED]\n[PRIVATE KEY REDACTED]\ntail"
        );
        let huge_unclosed = format!(
            "-----BEGIN PRIVATE KEY-----\n{}\nUnrelated tail survives",
            "MIIEpAIBAAKCAQEA1234567890abcdefMIIEpAIBAAKCAQEA1234567890abcdef\n".repeat(600)
        );
        assert_eq!(
            redact_secrets(&huge_unclosed),
            "[PRIVATE KEY REDACTED]\n\nUnrelated tail survives"
        );

        // Invariants: UTF-8 safety, idempotency, and zero-alloc Borrowed on large clean mixed input.
        let utf8_case = "🔑 bearer abcdef1234567890 — https://x.test?sig=0123456789abcdef — -----BEGIN PRIVATE KEY-----\nMIIEpAIBAAKCAQEA1234567890\n日本語";
        let once = redact_secrets(utf8_case);
        assert_eq!(
            once,
            "🔑 bearer [REDACTED] — https://x.test?sig=[REDACTED] — [PRIVATE KEY REDACTED]\n日本語"
        );
        assert!(matches!(redact_secrets_cow(&once), Cow::Borrowed(s) if s == once));

        let big_clean = "fn foo(x: &str) -> Result<(), Error> { let b = bar? && baz; let s = \"session_id=12345\"; Ok(()) }\n".repeat(10_000);
        assert!(matches!(redact_secrets_cow(&big_clean), Cow::Borrowed(_)));
    }
}
