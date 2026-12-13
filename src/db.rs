use rusqlite::{params, types::ValueRef, Connection, OpenFlags};
use serde::Serialize;
use serde_json::{Map, Value};
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_EVENT_CHARS: usize = 32_768;
const MAX_FILES_TOUCHED_BYTES: usize = 4_096;
const MAX_TITLE_BYTES: usize = 512;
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
        let redacted_title = title.map(|t| sanitize(t, MAX_TITLE_BYTES));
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
        let content = sanitize(raw_content, MAX_EVENT_CHARS);
        let tool_name = tool_name.map(redact_secrets);
        let files_touched = files_touched.map(|f| sanitize(f, MAX_FILES_TOUCHED_BYTES));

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

fn sanitize(input: &str, max_bytes: usize) -> Cow<'_, str> {
    let redacted = redact_secrets(input);
    if redacted.len() > max_bytes {
        Cow::Owned(truncate_utf8(&redacted, max_bytes))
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

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

fn next_unescaped_byte(s: &[u8], i: usize) -> Option<(u8, usize)> {
    let b = *s.get(i)?;
    if b != b'\\' {
        return Some((b, i + 1));
    }
    let j = i + s[i..].iter().position(|&c| c != b'\\')?;
    let escaped = match s[j] {
        b'n' => b'\n',
        b'r' => b'\r',
        b't' => b'\t',
        b'/' | b'"' | b'\'' => s[j],
        b'u' => {
            let hex = std::str::from_utf8(s.get(j + 1..j + 5)?).ok()?;
            let code = u16::from_str_radix(hex, 16).ok()?;
            return Some((u8::try_from(code).unwrap_or(0xff), j + 5));
        }
        _ => return None,
    };
    Some((escaped, j + 1))
}

fn scan(s: &[u8], mut i: usize, accept: impl Fn(u8) -> bool) -> usize {
    while let Some((b, next)) = next_unescaped_byte(s, i) {
        if !accept(b) {
            break;
        }
        i = next;
    }
    i
}

fn horizontal(b: u8) -> bool {
    matches!(b, b' ' | b'\t')
}

fn base64_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/')
}

fn secret_value_range(s: &[u8], start: usize, end: usize, min_len: usize) -> Option<(usize, usize)> {
    if end - start < min_len {
        return None;
    }
    let mut trimmed = end;
    while trimmed > start && matches!(s[trimmed - 1], b'.' | b',' | b';' | b')' | b'\'') {
        trimmed -= 1;
    }
    if (trimmed == start && min_len == 1) || &s[start..trimmed] == b"[REDACTED]" {
        return None;
    }
    Some((start, if trimmed - start >= min_len { trimmed } else { end }))
}

fn bearer_range(s: &[u8]) -> Option<(usize, usize)> {
    let mut i = 0;
    for expected in b"bearer" {
        let (b, next) = next_unescaped_byte(s, i)?;
        if !b.eq_ignore_ascii_case(expected) {
            return None;
        }
        i = next;
    }
    let start = scan(s, i, horizontal);
    if start == i {
        return None;
    }
    let body = scan(s, start, |b| base64_byte(b) || matches!(b, b'.' | b'_' | b'~' | b'-'));
    if body == start {
        return None;
    }
    secret_value_range(s, start, scan(s, body, |b| b == b'='), 16)
}

#[inline]
fn token_range(s: &[u8]) -> Option<(usize, usize)> {
    if s.len() < b"sk-".len() + 16 {
        return None;
    }
    if s.starts_with(b"ASIA") {
        let id = s.get(4..20)?;
        return (id.iter().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            && s.get(20).is_none_or(|&b| !is_word_byte(b)))
        .then_some((4, 20));
    }
    let prefixes: &[&[u8]] = match s[0] {
        b's' => &[b"sk-proj-", b"sk-ant-", b"sk_live_", b"sk-"],
        b'g' => &[b"github_pat_", b"glpat-", b"ghp_", b"gho_", b"ghu_", b"ghs_", b"ghr_"],
        b'x' => &[b"xoxb-", b"xoxp-", b"xoxa-", b"xoxr-", b"xoxs-", b"xapp-"],
        b'A' => &[b"AKIA", b"AIza"],
        _ => return None,
    };
    prefixes.iter().find_map(|&prefix| {
        let tail = s.strip_prefix(prefix)?;
        let len = tail.iter().take_while(|&&b| is_word_byte(b) || b == b'.').count();
        (len >= 16).then_some((prefix.len(), prefix.len() + len))
    })
}

fn closes_literal(s: &[u8], next: usize) -> bool {
    let whitespace = |b: u8| b.is_ascii_whitespace();
    let mut i = scan(s, next, whitespace);
    if s[next..i].iter().any(|&b| matches!(b, b'\n' | b'\r')) {
        return true;
    }
    match next_unescaped_byte(s, i) {
        None | Some((b',' | b')' | b']' | b'}' | b';' | b':', _)) => return true,
        Some((b'+', after)) => i = scan(s, after, whitespace),
        _ => {}
    }
    i > next && matches!(next_unescaped_byte(s, i), Some((b'"' | b'\'', _)))
}

fn query_range(s: &[u8], mut start: usize) -> Option<(usize, usize)> {
    if s.get(start..start + 4).is_some_and(|p| p.eq_ignore_ascii_case(b"amp;")) {
        start += 4;
    }
    let mut normalized = [0; 32];
    let mut name_len = 0;
    loop {
        let (b, next) = next_unescaped_byte(s, start)?;
        start = next;
        match b {
            b'=' => break,
            b'-' | b'_' => continue,
            b'a'..=b'z' | b'A'..=b'Z' => {
                *normalized.get_mut(name_len)? = b.to_ascii_lowercase();
                name_len += 1;
            }
            _ => return None,
        }
    }
    let min_len = match &normalized[..name_len] {
        b"xamzsignature" | b"xamzsecuritytoken" | b"xamzcredential" | b"xgoogsignature"
        | b"xgoogcredential" | b"clientsecret" | b"apisecret" | b"secretkey" | b"privatekey" => 1,
        b"apikey" | b"accesstoken" | b"refreshtoken" | b"authtoken" | b"sig" | b"signature" => 8,
        b"token" | b"secret" | b"idtoken" => 12,
        b"auth" => 16,
        _ => return None,
    };
    if s[start..].starts_with(PEM_BEGIN) || s[start..].starts_with(PEM_MARKER.as_bytes()) {
        return None;
    }
    let mut end = start;
    while let Some((b, next)) = next_unescaped_byte(s, end) {
        if b.is_ascii_whitespace() || matches!(b, b'&' | b'#' | b'"' | b'\\' | b'<' | b'>' | b'`')
            || b == b'\'' && closes_literal(s, next)
        {
            break;
        }
        end = next;
    }
    secret_value_range(s, start, end, min_len)
}

fn skip_line_numbers(s: &[u8], mut i: usize) -> usize {
    loop {
        let mut pos = scan(s, i, |b| b.is_ascii_whitespace());
        while s.get(pos) == Some(&b'\\') && matches!(s.get(pos + 1), Some(b'\n' | b'\r')) {
            pos = scan(s, pos + 1, |b| b.is_ascii_whitespace());
        }
        let digits = scan(s, pos, |b| b.is_ascii_digit());
        if !(1..=9).contains(&(digits - pos)) {
            return pos;
        }
        let sep = scan(s, digits, horizontal);
        i = match next_unescaped_byte(s, sep) {
            Some((b'|' | b':', next)) => next,
            Some((0xff, next)) if s[sep..next].ends_with(b"u2192") => next,
            _ if s[sep..].starts_with("→".as_bytes()) => sep + "→".len(),
            _ => sep,
        };
        if i == digits {
            return pos;
        }
    }
}

const ARMOR_HEADERS: &[&[u8]] =
    &[b"Proc-Type:", b"DEK-Info:", b"Version:", b"Comment:", b"MessageID:", b"Hash:", b"Charset:"];

fn armor_header(s: &[u8]) -> bool {
    ARMOR_HEADERS.iter().any(|h| s.get(..h.len()).is_some_and(|v| v.eq_ignore_ascii_case(h)))
}

fn escape_width(encoded_len: usize) -> usize {
    1 << encoded_len.trailing_zeros()
}

#[derive(Clone, Copy, Default)]
struct QuoteState {
    stack: [(u8, usize, bool); 8],
    top: usize,
    pos: usize,
}

impl QuoteState {
    // Advance incrementally to `to`, keeping total quote-context work linear even with many PEM headers.
    fn advance(&mut self, bytes: &[u8], to: usize) {
        let slice = &bytes[..to.min(bytes.len())];
        let mut i = self.pos;
        if let Some(nl) = slice[i..].iter().rposition(|&b| matches!(b, b'\n' | b'\r')) {
            self.top = 0;
            i += nl + 1;
        }
        while i < slice.len() {
            let in_single_outer = self.stack[..self.top].iter().any(|&(sq, _, _)| sq == b'\'');
            let slashes = slice[i..].iter().take_while(|&&b| b == b'\\').count();
            let qpos = i + slashes;
            if in_single_outer && slashes % 2 == 0 {
                if slice[qpos..].starts_with(b"'\\''") {
                    i = qpos + 4;
                    continue;
                }
                if slice[qpos..].starts_with(br#"'"'"'"#) {
                    i = qpos + 5;
                    continue;
                }
            }
            if let Some(&q @ (b'"' | b'\'')) = slice.get(qpos) {
                let w = if in_single_outer
                    && q == b'"'
                    && slashes % 4 == 2
                    && !(qpos + 1 < slice.len() && closes_literal(slice, qpos + 1))
                {
                    2
                } else {
                    escape_width(slashes + 1)
                };
                if let Some(pos) = self.stack[..self.top]
                    .iter()
                    .rposition(|&(sq, sw, _)| sq == q && sw == w)
                {
                    self.top = pos;
                } else if self.top < self.stack.len()
                    && (self.top == 0
                        || q == b'\''
                        || self.stack[self.top - 1].0 == b'\''
                        || w > self.stack[self.top - 1].1)
                {
                    let head = slice[..i].trim_ascii_end();
                    let json = q == b'"'
                        && (matches!(head.last(), Some(b','))
                            || head
                                .strip_suffix(b":")
                                .is_some_and(|p| p.trim_ascii_end().ends_with(b"\""))
                            || head.strip_suffix(b"[").is_some_and(|p| {
                                matches!(p.trim_ascii_end().last(), Some(b':' | b',' | b'[' | b'\''))
                            }));
                    self.stack[self.top] = (q, w, json);
                    self.top += 1;
                }
                i = qpos + 1;
            } else {
                i = (qpos + 1).min(slice.len());
            }
        }
        self.pos = slice.len();
    }

    fn current(&self) -> Option<(u8, usize, bool, bool)> {
        if self.top == 0 {
            return None;
        }
        let (q, w, json) = self.stack[self.top - 1];
        let wrapped = self.stack[..self.top - 1].iter().any(|&(oq, _, _)| oq != q);
        Some((q, w, json, wrapped))
    }
}

// Returns `(weak, strong)` PEM continuation flags; scans at most 128 base64 bytes.
fn pem_continuation(s: &[u8], line: usize) -> (bool, bool) {
    if s[line..].starts_with(b"MII") || armor_header(&s[line..]) || s[line..].starts_with(PEM_END) {
        return (true, true);
    }
    let mut i = line;
    let mut n = 0;
    let mut has_sym_or_digit = false;
    while n < 128 {
        let Some((b, next)) = next_unescaped_byte(s, i) else {
            break;
        };
        if !base64_byte(b) {
            has_sym_or_digit |= b == b'=';
            break;
        }
        n += 1;
        has_sym_or_digit |= b.is_ascii_digit() || matches!(b, b'+' | b'/');
        i = next;
        if n >= 16 && has_sym_or_digit {
            return (true, true);
        }
    }
    (n >= 16, n >= 16 && has_sym_or_digit)
}

fn is_pad_terminator(s: &[u8], p: usize, pad_len: usize, open_quote: Option<(u8, usize)>) -> bool {
    if s[p..].starts_with(b"...") || s[p..].starts_with("…".as_bytes()) {
        return true;
    }
    match next_unescaped_byte(s, p) {
        None => true,
        Some((b, np)) => {
            horizontal(b)
                || matches!(b, b'\n' | b'\r' | b';' | b',' | b')' | b'}' | b']')
                || (b == b'`'
                    && s.get(np).is_none_or(|&c| {
                        c.is_ascii_whitespace()
                            || matches!(c, b',' | b'.' | b';' | b':' | b')' | b']' | b'}' | b'<' | b'"' | b'\'')
                    }))
                || (b == b'<'
                    && s.get(np) == Some(&b'/')
                    && {
                        let tag = scan(s, np + 1, |c| c.is_ascii_alphanumeric());
                        tag > np + 1 && s.get(tag) == Some(&b'>')
                    })
                || (b == b'.'
                    && (next_unescaped_byte(s, np)
                        .is_none_or(|(c, _)| !is_word_byte(c) && c != b'/' && c != b'.')
                        || (pad_len == 2
                            && s.get(np) == Some(&b'.')
                            && s.get(np + 1)
                                .is_none_or(|&c| !is_word_byte(c) && c != b'/' && c != b'.'))))
                || open_quote.is_some_and(|(oq, ow)| {
                    b == oq
                        && (np - p == ow || (oq == b'"' && np - p < ow && closes_literal(s, np)))
                        && s.get(np).is_none_or(|&c| !is_word_byte(c))
                })
        }
    }
}

fn is_all_alpha_key(chunk: &[u8]) -> bool {
    chunk.len() >= 16
        && chunk
            .windows(2)
            .any(|w| w[0].is_ascii_uppercase() && w[1].is_ascii_uppercase())
}

fn is_space_b64_chunk(
    s: &[u8],
    pos: usize,
    prev_strong: bool,
    open_quote: Option<(u8, usize)>,
) -> bool {
    if pem_continuation(s, pos).1 {
        return true;
    }
    let d = scan(s, pos, base64_byte);
    let p = scan(s, d, |b| b == b'=');
    if d == pos || p - d > 2 {
        return false;
    }
    if p > d && d - pos >= 2 && is_pad_terminator(s, p, p - d, open_quote) {
        return true;
    }
    if d - pos >= 16 && (s[p..].starts_with(b"...") || s[p..].starts_with("…".as_bytes())) {
        return true;
    }
    if p == d && is_all_alpha_key(&s[pos..d]) {
        return true;
    }
    if prev_strong && p == d {
        let delim_after_p = matches!(
            next_unescaped_byte(s, scan(s, p, horizontal)).map(|(b, _)| b),
            None | Some(b'"' | b'\'' | b'\n' | b'\r' | b';' | b',' | b')' | b'}' | b']')
        );
        if delim_after_p
            && (d - pos >= 16
                || (d - pos >= 4
                    && s[pos..d].iter().any(|&b| b.is_ascii_digit() || matches!(b, b'+' | b'/'))))
        {
            return true;
        }
    }
    false
}

fn has_blank_line(s: &[u8], next: usize, line: usize) -> bool {
    let mut p = next;
    while p < line {
        let Some((b, n)) = next_unescaped_byte(s, p) else {
            break;
        };
        if matches!(b, b'\n' | b'\r') {
            return true;
        }
        p = n;
    }
    false
}

fn first_quote_closes(s: &[u8], start: usize, oq: u8, ow: usize) -> bool {
    let mut p = start;
    while p < s.len() {
        let Some((b, next)) = next_unescaped_byte(s, p) else {
            p += s[p..].iter().take_while(|&&c| c == b'\\').count().max(1);
            continue;
        };
        if matches!(b, b'\n' | b'\r') {
            return false;
        }
        if b == oq {
            let prev_content = p > 0
                && (s[p - 1].is_ascii_alphanumeric()
                    || matches!(s[p - 1], b'=' | b'+' | b'/' | b'.' | b')' | b']'));
            let width_ok =
                next - p == ow || (oq == b'"' && next - p < ow && closes_literal(s, next));
            return prev_content && width_ok && s.get(next).is_none_or(|&c| !is_word_byte(c));
        }
        p = next;
    }
    false
}

// True when `line` starts a genuine multi-line PEM continuation (base64 chunks / armor headers /
// PGP CRC24 checksum) that reaches `-----END `, EOF/`...`, or cleanly closes the enclosing quote.
// Caches both true and false outcomes in `continued_cache` (`(walk_end, result)`) to stay O(N).
fn closes_continued_pem(
    s: &[u8],
    mut line: usize,
    mut blank_before: bool,
    open: Option<(u8, usize, bool, bool)>,
    continued_cache: &mut (usize, bool),
) -> bool {
    if line < continued_cache.0 {
        return continued_cache.1;
    }
    let mut saw_body = false;
    let mut saw_non_hex = false;
    let mut saw_pem_body = false;
    let mut cache_ret = |end_pos: usize, res: bool| {
        if end_pos > continued_cache.0 {
            *continued_cache = (end_pos, res);
        }
        res
    };
    loop {
        if s[line..].starts_with(PEM_END) {
            return cache_ret(line, true);
        }
        if s[line..].starts_with(PEM_BEGIN) {
            return cache_ret(line, false);
        }
        if let Some((b'=', mut p)) = next_unescaped_byte(s, line) {
            let mut ok = true;
            for _ in 0..4 {
                if let Some((_, next)) = next_unescaped_byte(s, p).filter(|&(b, _)| base64_byte(b)) {
                    p = next;
                } else {
                    ok = false;
                    break;
                }
            }
            if !ok || next_unescaped_byte(s, p).is_some_and(|(b, _)| base64_byte(b)) {
                return cache_ret(line, false);
            }
            let end = scan(s, p, horizontal);
            return match next_unescaped_byte(s, end) {
                Some((b'\n' | b'\r', next)) => {
                    line = skip_line_numbers(s, next);
                    if line <= end {
                        return cache_ret(end, false);
                    }
                    continue;
                }
                Some((q, next)) => {
                    let closes = open.is_some_and(|(oq, ow, _, _)| {
                        q == oq
                            && (next - end == ow
                                || (oq == b'"' && next - end < ow && closes_literal(s, next)))
                            && s.get(next).is_none_or(|&c| !is_word_byte(c))
                    });
                    cache_ret(next, closes)
                }
                None => cache_ret(end, open.is_none() || saw_non_hex),
            };
        }
        if !saw_body && armor_header(&s[line..]) {
            let mut p = line;
            let mut nl = None;
            while p < s.len() {
                if s[p..].starts_with(PEM_BEGIN) {
                    return cache_ret(p, false);
                }
                let Some((b, next)) = next_unescaped_byte(s, p) else {
                    p += s[p..].iter().take_while(|&&c| c == b'\\').count().max(1);
                    continue;
                };
                if matches!(b, b'\n' | b'\r') {
                    let next_line = skip_line_numbers(s, next);
                    blank_before |= has_blank_line(s, next, next_line);
                    nl = Some(next_line);
                    break;
                }
                p = next;
            }
            let Some(next_line) = nl.filter(|&n| n > line) else {
                return cache_ret(p, false);
            };
            line = next_line;
            continue;
        }
        let mut d = scan(s, line, base64_byte);
        let mut pad = scan(s, d, |b| b == b'=');
        let strong = pem_continuation(s, line).1;
        let non_hex = d > line && s[line..d].iter().any(|b| !b.is_ascii_hexdigit());
        let line_is_pem = s[line..].starts_with(b"MII")
            || (strong && non_hex && (d - line >= 28 || saw_non_hex));
        let mut end = scan(s, pad, horizontal);
        if d > line && pad - d <= 2 {
            // Advance across space-separated base64 chunks on the same line when we already have a strong non-hex chunk.
            let open_quote = open.map(|(oq, ow, _, _)| (oq, ow));
            if strong && non_hex {
                while end > pad && is_space_b64_chunk(s, end, true, open_quote) {
                    let nd = scan(s, end, base64_byte);
                    let np = scan(s, nd, |b| b == b'=');
                    if nd == end || np - nd > 2 {
                        break;
                    }
                    d = nd;
                    pad = np;
                    end = scan(s, pad, horizontal);
                }
            }
            let at_ellipsis = s[end..].starts_with(b"...") || s[end..].starts_with("…".as_bytes());
            let valid_tail = strong || pad > d || (saw_pem_body && d - line >= 4);
            let strong_non_hex_end = (saw_non_hex && valid_tail) || line_is_pem;
            let Some((b, next)) = next_unescaped_byte(s, end) else {
                let ok = (open.is_none() && (saw_body || strong)) || strong_non_hex_end;
                return cache_ret(end, ok);
            };
            if at_ellipsis && strong_non_hex_end {
                return cache_ret(end, true);
            }
            if let Some((oq, ow, _, _)) = open {
                let matches_quote = b == oq
                    && (next - end == ow
                        || (oq == b'"'
                            && (saw_non_hex || non_hex)
                            && next - end < ow
                            && closes_literal(s, next)))
                    && s.get(next).is_none_or(|&c| !is_word_byte(c));
                if matches_quote {
                    let ok = valid_tail || (blank_before && saw_non_hex);
                    return cache_ret(next, ok);
                }
            }
            if matches!(b, b'\n' | b'\r') {
                let next_line = skip_line_numbers(s, next);
                if next_line > line
                    && (strong
                        || (saw_body && (pad > d || d - line >= 4))
                        || (d - line >= 4 && s[next_line..].starts_with(PEM_END)))
                {
                    saw_non_hex |= non_hex;
                    saw_pem_body |= line_is_pem;
                    saw_body = true;
                    line = next_line;
                    continue;
                }
                return cache_ret(line, false);
            }
            if strong && non_hex {
                if let Some((oq, ow, _, _)) = open {
                    if first_quote_closes(s, end, oq, ow) {
                        return cache_ret(end, true);
                    }
                }
                return cache_ret(end, false);
            }
        }
        if (blank_before && saw_non_hex) || saw_pem_body {
            if let Some((oq, ow, _, _)) = open {
                if first_quote_closes(s, line, oq, ow) {
                    return cache_ret(line, true);
                }
            }
        }
        return cache_ret(line, false);
    }
}

fn has_strong_pem_in(s: &[u8], start: usize, end: usize) -> bool {
    let mut i = start;
    while i < end {
        if s[i..].starts_with(PEM_END) || armor_header(&s[i..]) {
            return true;
        }
        let Some((b, next)) = next_unescaped_byte(s, i) else {
            i += s[i..end].iter().take_while(|&&c| c == b'\\').count().max(1);
            continue;
        };
        if !base64_byte(b) {
            i = next;
            continue;
        }
        let d = scan(s, i, base64_byte).min(end);
        if pem_continuation(s, i).1 {
            return true;
        }
        let p = scan(s, d, |c| c == b'=').min(end);
        let padded = p > d
            && p - d <= 2
            && d - i >= 4
            && next_unescaped_byte(s, p).is_none_or(|(c, _)| !base64_byte(c));
        let all_alpha_key = d - i >= 16
            && s[i..d]
                .windows(2)
                .any(|w| w[0].is_ascii_uppercase() && w[1].is_ascii_uppercase());
        if padded || all_alpha_key {
            return true;
        }
        i = p.max(next);
    }
    false
}

fn armor_metadata_end(
    s: &[u8],
    mut pos: usize,
    depth: Option<usize>,
    open: Option<(u8, usize, bool, bool)>,
    continued_cache: &mut (usize, bool),
) -> usize {
    let mut newline = None::<(usize, usize, bool)>;
    let mut clipped = None;
    let mut soft_clipped = None;
    let mut clip_splits = false;
    let mut no_cont_until = [0usize; 2];
    let mut header_check_until = [0usize; 2];
    let mut quote_parity = 0usize;
    while pos < s.len() && !s[pos..].starts_with(PEM_BEGIN) {
        if skip_html_break(s, pos).is_some() {
            return clipped.or(soft_clipped).unwrap_or(pos);
        }
        if s[pos..].starts_with(b"'\\''") {
            quote_parity ^= 1;
            pos += 4;
            continue;
        }
        if s[pos..].starts_with(br#"'"'"'"#) {
            quote_parity ^= 1;
            pos += 5;
            continue;
        }
        let slashes = s[pos..].iter().take_while(|&&b| b == b'\\').count();
        let Some((b, next)) = next_unescaped_byte(s, pos) else {
            pos += slashes;
            continue;
        };
        if matches!(b, b'"' | b'\'') {
            quote_parity ^= 1;
        }
        if matches!(b, b'\n' | b'\r') {
            if slashes == 0 {
                let line = skip_line_numbers(s, next);
                let blank_before = has_blank_line(s, next, line);
                if depth.is_some_and(|d| d > 0) {
                    if let Some(c) = clipped.or(soft_clipped) {
                        return if closes_continued_pem(s, line, blank_before, open, continued_cache) {
                            pos
                        } else {
                            c
                        };
                    }
                    return pos;
                }
                if let Some(c) = clipped.or(soft_clipped) {
                    if !closes_continued_pem(s, line, blank_before, open, continued_cache) {
                        return newline
                            .filter(|&(_, nl, cont)| cont && nl > c)
                            .map_or(c, |(_, nl, _)| nl);
                    }
                }
                return pos;
            }
            let w = escape_width(slashes);
            match depth {
                Some(0) => {}
                Some(d) if slashes / d % 2 == 1 => {
                    let start = pos + slashes - d;
                    let line = skip_line_numbers(s, next);
                    let (continues, strong) = pem_continuation(s, line);
                    if let Some(c) = clipped.or(soft_clipped) {
                        let split_continues = next_unescaped_byte(s, line)
                            .is_some_and(|(q, _)| matches!(q, b'"' | b'\''))
                            && {
                                let (next_lit, split) = pem_line_start(s, line);
                                split.is_some() && pem_continuation(s, next_lit).0
                            };
                        if !split_continues
                            && (!continues
                                || (clipped.is_some()
                                    && !strong
                                    && open.is_some_and(|(oq, _, _, wrapped)| oq == b'"' && !wrapped && line == next)))
                        {
                            return c;
                        }
                    }
                    let upgrade = newline.is_none_or(|(_, _, cont)| !cont)
                        && if newline.is_some() { strong } else { continues };
                    if matches!(next_unescaped_byte(s, line), Some((b'"' | b'\'', _)))
                        || (line > next && continues)
                        || upgrade
                    {
                        return start;
                    }
                    newline.get_or_insert((d, start, continues));
                    pos = line;
                    continue;
                }
                Some(d) if w < d => {
                    let start = pos + slashes - w;
                    if let Some(c) = clipped.or(soft_clipped) {
                        let line = skip_line_numbers(s, next);
                        let blank_before = has_blank_line(s, next, line);
                        return if closes_continued_pem(s, line, blank_before, open, continued_cache) {
                            start
                        } else {
                            c
                        };
                    }
                    return start;
                }
                Some(_) => {}
                None if newline.is_none_or(|(nw, nl, cont)| {
                    w < nw || !cont || (!clip_splits && clipped.or(soft_clipped).is_some_and(|c| nl < c))
                }) => {
                    let narrower = newline.is_none_or(|(nw, _, _)| w < nw);
                    let clipped_any = clipped.is_some() || soft_clipped.is_some();
                    let need_cont = clipped_any || !narrower;
                    if need_cont && next < no_cont_until[quote_parity] {
                        pos = next;
                        continue;
                    }
                    let line = pem_line_start(s, next).0;
                    let (weak, strong) = pem_continuation(s, line);
                    let continues = if !clipped_any && !narrower { strong } else { weak };
                    if !need_cont || continues {
                        newline = Some((w, pos + slashes - w, continues));
                    } else {
                        no_cont_until[quote_parity] = line;
                    }
                }
                None => {}
            }
        } else if let Some((oq, ow, json, wrapped)) = open {
            if matches!(b, b'"' | b'\'') && depth != Some(0) {
                let w = escape_width(slashes + 1);
                let end = next - w;
                if depth.is_some_and(|d| d > 0 && (slashes / d) % 2 == 1) {
                    pos = next;
                    continue;
                }
                // Inside opposite-quote repr (`'{"key": "..."}'` or `"'...'"`), doubled `\\"` / `\\'`
                // (slashes % 4 == 2) may be an escaped inner quote; defer until a newline or close resolves it.
                let ambiguous_py = wrapped && b == oq && slashes % 4 == 2;
                let outer_w = (!ambiguous_py)
                    .then(|| next_unescaped_byte(s, next))
                    .flatten()
                    .filter(|&(q, p)| q == b'"' && (p - next < w || b == b'\'' && wrapped) && closes_literal(s, p))
                    .map(|(_, p)| p - next);
                let resolve_line_end = |max_nw: usize| {
                    newline.and_then(|(nw, nl, cont)| {
                        let post_clip = cont && clipped.or(soft_clipped).is_some_and(|c| nl > c);
                        if post_clip
                            || ((depth.is_some() || nw <= max_nw)
                                && (cont || !has_strong_pem_in(s, nl, end)))
                        {
                            Some(nl)
                        } else {
                            None
                        }
                    })
                };
                if !ambiguous_py && b == b'"' && oq == b'"' && w < ow && closes_literal(s, next) {
                    return resolve_line_end(ow).or(clipped).unwrap_or(end);
                }
                if b == oq && w == ow && (outer_w.is_some() || depth.is_none_or(|d| w <= d)) {
                    let max_nw = outer_w.map_or(if wrapped { 2 } else { w }, |ow2| w.max(ow2).max(if wrapped { 2 } else { 0 }));
                    if outer_w.is_some() {
                        return resolve_line_end(max_nw).or(clipped).or(soft_clipped).unwrap_or(end);
                    }
                    if closes_literal(s, next) {
                        if clipped.is_none() && end >= header_check_until[quote_parity] {
                            let next_hdr = pem_line_start(s, end).0;
                            if armor_header(&s[next_hdr..]) {
                                return end;
                            }
                            header_check_until[quote_parity] = next_hdr;
                        }
                        let after = scan(s, next, horizontal);
                        let after_byte = next_unescaped_byte(s, after);
                        let hard_close = match after_byte {
                            None | Some((b'}' | b']' | b';' | b'\n' | b'\r', _)) => true,
                            Some((b',', comma_next)) => {
                                let sib = scan(s, comma_next, |c| c.is_ascii_whitespace());
                                matches!(
                                    next_unescaped_byte(s, sib),
                                    None | Some((b'"' | b'\'' | b'{' | b'[' | b'-', _))
                                ) || s.get(sib).is_some_and(u8::is_ascii_digit)
                                    || s[sib..].starts_with(b"true")
                                    || s[sib..].starts_with(b"false")
                                    || s[sib..].starts_with(b"null")
                            }
                            _ => false,
                        };
                        if !ambiguous_py && hard_close && s.get(after).is_none() {
                            return resolve_line_end(max_nw).or(clipped).or(soft_clipped).unwrap_or(end);
                        }
                        if !ambiguous_py && json && matches!(after_byte, None | Some((b',' | b'}' | b']' | b'\n' | b'\r', _))) {
                            return resolve_line_end(max_nw).or(clipped).or(soft_clipped).unwrap_or(end);
                        }
                        if clipped.is_none() && soft_clipped.is_none() {
                            no_cont_until = [0; 2];
                            clip_splits = newline.is_some_and(|(_, nl, _)| {
                                nl < end && scan(s, nl, |b| b.is_ascii_whitespace()) >= end
                            }) && {
                                let (next_lit, split) = pem_line_start(s, end);
                                split.is_some() && pem_continuation(s, next_lit).0
                            };
                        }
                        if hard_close && !ambiguous_py {
                            clipped.get_or_insert(end);
                        } else {
                            soft_clipped.get_or_insert(end);
                        }
                    }
                }
            }
        }
        pos = next;
    }
    match (newline, clipped.or(soft_clipped)) {
        (Some((_, nl, cont)), Some(c)) if !cont || nl < c => {
            if cont && clip_splits {
                nl
            } else {
                c
            }
        }
        (Some((_, nl, _)), _) => nl,
        (None, Some(c)) => c,
        (None, None) => pos,
    }
}

fn pem_line_start(s: &[u8], i: usize) -> (usize, Option<std::ops::Range<usize>>) {
    let mut pos = skip_line_numbers(s, i);
    let mut split = None;
    while let Some((quote @ (b'"' | b'\''), next)) = next_unescaped_byte(s, pos) {
        let join = scan(s, next, |b| b.is_ascii_whitespace() || matches!(b, b'+' | b','));
        let open = skip_line_numbers(s, join);
        let Some((q @ (b'"' | b'\''), start)) = next_unescaped_byte(s, open) else {
            break;
        };
        if s[next..join].contains(&b',') {
            let close = scan(s, start, |b| b != q);
            if let Some((_, end)) = next_unescaped_byte(s, close) {
                if s.get(scan(s, end, |b| b.is_ascii_whitespace())) == Some(&b':') {
                    break;
                }
            }
        } else if q != quote {
            break;
        }
        split.get_or_insert(pos..next);
        pos = skip_line_numbers(s, start);
    }
    (pos, split)
}

const PEM_BEGIN: &[u8] = b"-----BEGIN ";
const PEM_END: &[u8] = b"-----END ";
const PEM_MARKER: &str = "[PRIVATE KEY REDACTED]";

fn skip_ws_and_cont(s: &[u8], i: usize) -> usize {
    let mut pos = scan(s, i, |b| b.is_ascii_whitespace());
    while s.get(pos) == Some(&b'\\') && matches!(s.get(pos + 1), Some(b'\n' | b'\r')) {
        pos = scan(s, pos + 1, |b| b.is_ascii_whitespace());
    }
    pos
}

fn match_prefix_skeleton(rest: &[u8], pfx: &[u8]) -> Option<usize> {
    let (mut ri, mut pi) = (0, 0);
    while pi < pfx.len() {
        if pfx[pi].is_ascii_digit() {
            while pi < pfx.len() && pfx[pi].is_ascii_digit() {
                pi += 1;
            }
            let d0 = ri;
            while ri < rest.len() && rest[ri].is_ascii_digit() {
                ri += 1;
            }
            if !(1..=9).contains(&(ri - d0)) {
                return None;
            }
        } else if horizontal(pfx[pi]) {
            let prev_alnum = pi > 0 && pfx[pi - 1].is_ascii_alphanumeric();
            while pi < pfx.len() && horizontal(pfx[pi]) {
                pi += 1;
            }
            let h0 = ri;
            while ri < rest.len() && horizontal(rest[ri]) {
                ri += 1;
            }
            if pi == pfx.len() {
                if ri == h0 && prev_alnum && !rest.get(ri).is_none_or(|b| b.is_ascii_whitespace()) {
                    return None;
                }
            } else if ri == h0 {
                return None;
            }
        } else {
            if rest.get(ri) != Some(&pfx[pi]) {
                return None;
            }
            ri += 1;
            pi += 1;
        }
    }
    Some(ri)
}

fn strip_line_prefix(s: &[u8], mut pos: usize, prefix: Option<&[u8]>) -> (usize, bool) {
    let Some(pfx) = prefix else {
        return (skip_line_numbers(s, pos), false);
    };
    let mut matched_any = false;
    loop {
        let p = skip_ws_and_cont(s, pos);
        if let Some(len) = match_prefix_skeleton(&s[p..], pfx) {
            matched_any = true;
            pos = scan(s, p + len, horizontal);
            if !matches!(s.get(pos), Some(b'\n' | b'\r')) {
                return (pos, true);
            }
            continue;
        }
        return (if matched_any { p } else { skip_line_numbers(s, p) }, false);
    }
}

fn advance_pem_line(
    s: &[u8],
    start: usize,
    prefix: Option<&[u8]>,
) -> (usize, Option<std::ops::Range<usize>>, bool) {
    if prefix.is_some() {
        let raw_ws_end = s[start..]
            .iter()
            .position(|&b| !b.is_ascii_whitespace())
            .map_or(s.len(), |n| start + n);
        if s[start..raw_ws_end].iter().any(|&b| matches!(b, b'\n' | b'\r')) {
            let (p, matched) = strip_line_prefix(s, start, prefix);
            if matched || !matches!(next_unescaped_byte(s, p), Some((b'"' | b'\'', _))) {
                return (p, None, matched);
            }
        }
    }
    let (n, sp) = pem_line_start(s, start);
    if sp.is_none() {
        let (p, matched) = strip_line_prefix(s, n, prefix);
        (p, None, matched)
    } else {
        (n, sp, false)
    }
}

fn skip_html_break(s: &[u8], mut pos: usize) -> Option<usize> {
    let mut matched = false;
    loop {
        let probe = if matched {
            scan(s, pos, |b| b.is_ascii_whitespace())
        } else {
            pos
        };
        let rest = &s[probe..];
        let mut step = None;
        for tag in [
            b"<br>" as &[u8],
            b"<br/>",
            b"<br />",
            b"&#10;",
            b"&#xa;",
            b"&#x0a;",
            b"&#13;",
            b"&#xd;",
            b"&#x0d;",
        ] {
            if rest.get(..tag.len()).is_some_and(|v| v.eq_ignore_ascii_case(tag)) {
                step = Some(probe + tag.len());
                break;
            }
        }
        let Some(next) = step else {
            return matched.then_some(pos);
        };
        matched = true;
        pos = next;
    }
}

fn infer_multiline_quote(bytes: &[u8], i: usize) -> Option<(u8, usize)> {
    let mut prev = i;
    while prev > 0 && bytes[prev - 1].is_ascii_whitespace() {
        prev -= 1;
    }
    if prev == i
        || prev == 0
        || !bytes[prev..i].iter().any(|&c| matches!(c, b'\n' | b'\r'))
        || !matches!(bytes[prev - 1], b'"' | b'\'')
    {
        return None;
    }
    let q = bytes[prev - 1];
    let q_run = bytes[..prev].iter().rev().take_while(|&&c| c == q).count();
    let check_end = match q_run {
        1 => prev,
        3 => prev - 2,
        _ => return None,
    };
    let line_start = bytes[..check_end]
        .iter()
        .rposition(|&c| matches!(c, b'\n' | b'\r'))
        .map_or(0, |nl| nl + 1);
    let mut qs = QuoteState::default();
    qs.advance(&bytes[line_start..check_end], check_end - line_start);
    qs.current()
        .filter(|&(oq, ow, _, _)| oq == q && ow == 1)
        .map(|(oq, ow, _, _)| (oq, ow))
}

#[derive(Default)]
struct PemTok {
    len: usize,
    prefix: [u8; 4],
    prev_tok_byte: Option<u8>,
    has_upper: bool,
    has_lower: bool,
    has_upper2: bool,
    prev_upper: bool,
    has_digit: bool,
    has_plus: bool,
    slash_count: usize,
    non_hex: bool,
}

fn find_matching_pem_end(s: &[u8], partial: usize, end: usize, marker: &[u8]) -> Option<usize> {
    let mut j = partial;
    let mut saw_key_data = partial > end;
    let mut chunk_count = 0usize;
    let mut chunk_bytes = 0usize;
    let mut sym_chunks = 0usize;
    let mut tok = PemTok::default();
    let mut prev_byte = partial.checked_sub(1).map(|k| s[k]);

    let mut finish_tok = |tok: &mut PemTok, pad_len: usize, after: Option<u8>, after_next: usize| {
        if tok.len >= 8 && tok.non_hex && !saw_key_data {
            let starts_slash = tok.prefix[0] == b'/';
            let looks_path = starts_slash
                || (tok.slash_count > 0 && !tok.has_upper && !tok.has_plus)
                || (tok.slash_count >= 2 && !tok.has_upper2 && !tok.has_plus);
            let after_word = after.is_some_and(|c| base64_byte(c) || c == b'_' || c == b'-');
            let quote_pad_ok = !matches!(after, Some(b'"' | b'\''))
                || s.get(after_next).is_none_or(|&c| {
                    c.is_ascii_whitespace()
                        || matches!(
                            c,
                            b',' | b')' | b']' | b'}' | b';' | b'+' | b'|' | b'>' | b'&' | b'.'
                                | b':' | b'\\'
                        )
                });
            let looks_call = after == Some(b'(') || tok.prev_tok_byte == Some(b'.');
            let looks_kwarg = pad_len > 0 && (after_word || !quote_pad_ok);
            let has_sym = tok.has_digit || tok.has_plus || tok.slash_count > 0;
            if !looks_path && !looks_call && !looks_kwarg && pad_len <= 2 {
                let known_prefix = tok.prefix.starts_with(b"MII")
                    || tok.prefix.starts_with(b"MC4")
                    || tok.prefix.starts_with(b"MHc")
                    || tok.prefix.starts_with(b"MHQ")
                    || tok.prefix.starts_with(b"MIG")
                    || tok.prefix.starts_with(b"MIH")
                    || tok.prefix.starts_with(b"b3Bl")
                    || (tok.prefix.starts_with(b"lQ") && tok.has_upper2);
                let strong_padded = pad_len > 0
                    && tok.len >= 12
                    && has_sym
                    && (pad_len == 2
                        || tok.has_upper2
                        || tok.has_plus
                        || tok.slash_count > 0
                        || tok.len >= 16);
                let strong_single = (known_prefix && tok.len >= 16 && tok.has_upper && tok.has_lower)
                    || (tok.len >= 32
                        && has_sym
                        && ((tok.has_upper && tok.has_lower)
                            || tok.has_plus
                            || tok.slash_count > 0))
                    || strong_padded;
                if strong_single {
                    saw_key_data = true;
                } else if (has_sym && (tok.has_upper || tok.has_lower))
                    || (tok.has_upper2 && tok.has_lower)
                {
                    chunk_count += 1;
                    chunk_bytes += tok.len;
                    if has_sym {
                        sym_chunks += 1;
                    }
                    if (chunk_count >= 3 && chunk_bytes >= 24 && sym_chunks >= 1)
                        || (chunk_count >= 2 && chunk_bytes >= 32 && sym_chunks >= 2)
                        || (known_prefix && chunk_count >= 2 && chunk_bytes >= 24)
                    {
                        saw_key_data = true;
                    }
                }
            }
        }
        *tok = PemTok::default();
    };

    while j < s.len() {
        if s[j] == b'-' {
            if s[j..].starts_with(PEM_BEGIN) {
                return None;
            }
            if s[j..].starts_with(PEM_END) {
                finish_tok(&mut tok, 0, Some(b'-'), j + 1);
                if s[j + PEM_END.len()..].starts_with(marker) && saw_key_data {
                    return Some(j + PEM_END.len() + marker.len());
                }
                return None;
            }
        }
        let Some((c, next)) = next_unescaped_byte(s, j) else {
            let skip = s[j..].iter().take_while(|&&x| x == b'\\').count().max(1);
            finish_tok(&mut tok, 0, Some(b'\\'), j + skip);
            prev_byte = Some(b'\\');
            j += skip;
            continue;
        };
        if base64_byte(c) {
            if tok.len == 0 {
                tok.prev_tok_byte = prev_byte;
            }
            if tok.len < 4 {
                tok.prefix[tok.len] = c;
            }
            tok.len += 1;
            let upper = c.is_ascii_uppercase();
            tok.has_upper |= upper;
            tok.has_lower |= c.is_ascii_lowercase();
            tok.has_upper2 |= tok.prev_upper && upper;
            tok.prev_upper = upper;
            tok.has_digit |= c.is_ascii_digit();
            tok.has_plus |= c == b'+';
            if c == b'/' {
                tok.slash_count += 1;
            }
            tok.non_hex |= !c.is_ascii_hexdigit();
            prev_byte = Some(c);
            j = next;
        } else if c == b'=' && tok.len > 0 {
            let mut pad_len = 1usize;
            let mut p = next;
            while let Some((b'=', np)) = next_unescaped_byte(s, p) {
                pad_len += 1;
                p = np;
            }
            let (after, after_next) = match next_unescaped_byte(s, p) {
                Some((ab, an)) => (Some(ab), an),
                None => (None, p),
            };
            finish_tok(&mut tok, pad_len, after, after_next);
            prev_byte = Some(b'=');
            j = p;
        } else {
            finish_tok(&mut tok, 0, Some(c), next);
            prev_byte = Some(c);
            j = next;
        }
    }
    None
}

// Classify a single wrapped line (e.g. `K+="..."`, `echo "..." >> k`, `f.write("...\n")`)
// for truncated keys that lack `-----END`. Returns `(kind, tok_end, tok_len)`:
// kind 0 = non-key, 1 = pending header/empty quote, 2 = short quoted chunk, 3 = strong body line.
fn classify_wrapped_line(s: &[u8], line_start: usize, line_end: usize, saw_body: bool, prev_len: usize) -> (u8, usize, usize) {
    let line = &s[line_start..line_end];
    if line.windows(PEM_BEGIN.len()).any(|w| w == PEM_BEGIN) {
        return (0, line_start, 0);
    }
    let mut j = line_start;
    let mut best_kind = 0u8;
    let mut best_end = line_start;
    let mut best_len = 0usize;
    let mut tok = PemTok::default();
    let mut prev_byte = None::<u8>;
    let mut saw_header_or_empty = false;

    while j < line_end {
        if (s[j] == b'"' || s[j] == b'\'') && j + 1 < line_end {
            let q = s[j];
            // Never cross into a sibling JSON/YAML property (`"key": "..."` or `key: "..."`).
            if s[line_start..j].trim_ascii_end().ends_with(b":")
                || s.get(scan(s, j + 1, horizontal)) == Some(&b':')
            {
                return (0, line_start, 0);
            }
            if s[j + 1] == q || armor_header(&s[j + 1..line_end]) {
                saw_header_or_empty = true;
            }
        }
        let Some((c, next)) = next_unescaped_byte(s, j) else {
            let skip = s[j..line_end].iter().take_while(|&&x| x == b'\\').count().max(1);
            tok = PemTok::default();
            prev_byte = Some(b'\\');
            j += skip;
            continue;
        };
        if next > line_end {
            break;
        }
        if base64_byte(c) {
            if tok.len == 0 {
                tok.prev_tok_byte = prev_byte;
            }
            if tok.len < 4 {
                tok.prefix[tok.len] = c;
            }
            tok.len += 1;
            let upper = c.is_ascii_uppercase();
            tok.has_upper |= upper;
            tok.has_lower |= c.is_ascii_lowercase();
            tok.has_upper2 |= tok.prev_upper && upper;
            tok.prev_upper = upper;
            tok.has_digit |= c.is_ascii_digit();
            tok.has_plus |= c == b'+';
            if c == b'/' {
                tok.slash_count += 1;
            }
            tok.non_hex |= !c.is_ascii_hexdigit();
            prev_byte = Some(c);
            j = next;
            if j < line_end {
                continue;
            }
        }
        let (pad_len, tok_end, after, after_next, next_j) = if c == b'=' && tok.len > 0 {
            let mut pl = 1usize;
            let mut p = next;
            while p < line_end {
                if let Some((b'=', np)) = next_unescaped_byte(s, p) {
                    if np <= line_end {
                        pl += 1;
                        p = np;
                        continue;
                    }
                }
                break;
            }
            let (ab, an) = if p < line_end {
                next_unescaped_byte(s, p).map_or((None, p), |(b, n)| (Some(b), n))
            } else {
                (None, p)
            };
            (pl, p, ab, an, p)
        } else if base64_byte(c) {
            (0, j, None, j, j)
        } else {
            (0, j, Some(c), next, next)
        };
        if tok.len >= 4 && pad_len <= 2 {
            let starts_slash = tok.prefix[0] == b'/';
            let looks_path = starts_slash
                || (tok.slash_count > 0 && !tok.has_upper && !tok.has_plus)
                || (tok.slash_count >= 2 && !tok.has_upper2 && !tok.has_plus);
            let after_word = after.is_some_and(|b| base64_byte(b) || b == b'_' || b == b'-');
            let quote_pad_ok = !matches!(after, Some(b'"' | b'\''))
                || s.get(after_next).is_none_or(|&b| {
                    b.is_ascii_whitespace()
                        || matches!(b, b',' | b')' | b']' | b'}' | b';' | b'+' | b'|' | b'>' | b'&' | b'.' | b':' | b'\\')
                });
            let looks_call = after == Some(b'(') || tok.prev_tok_byte == Some(b'.');
            let looks_kwarg = pad_len > 0 && (after_word || !quote_pad_ok);
            let has_sym = tok.has_digit || tok.has_plus || tok.slash_count > 0;
            let in_quotes = matches!(tok.prev_tok_byte, Some(b'"' | b'\''))
                && matches!(after, Some(b'"' | b'\'' | b'\n' | b'\r'));
            if !looks_path && !looks_call && !looks_kwarg && in_quotes {
                let known_prefix = tok.len >= 16
                    && tok.has_upper
                    && tok.has_lower
                    && (tok.prefix.starts_with(b"MII")
                        || tok.prefix.starts_with(b"MC4")
                        || tok.prefix.starts_with(b"MHc")
                        || tok.prefix.starts_with(b"MHQ")
                        || tok.prefix.starts_with(b"MIG")
                        || tok.prefix.starts_with(b"MIH")
                        || tok.prefix.starts_with(b"b3Bl")
                        || (tok.prefix.starts_with(b"lQ") && tok.has_upper2));
                let strong = (tok.non_hex && known_prefix)
                    || (tok.non_hex
                        && tok.len >= 24
                        && has_sym
                        && ((tok.has_upper && tok.has_lower) || tok.has_plus || tok.slash_count > 0))
                    || (saw_body
                        && tok.non_hex
                        && tok.len >= 16
                        && (has_sym || (tok.has_upper2 && tok.has_lower)))
                    || (saw_body && pad_len > 0 && tok.len >= 4)
                    || (saw_body && prev_len >= 8 && tok.len == prev_len);
                let short_q = tok.non_hex
                    && tok.len >= 8
                    && ((has_sym && (tok.has_upper || tok.has_lower)) || (tok.has_upper2 && tok.has_lower));
                let kind = if strong { 3 } else if short_q { 2 } else { 0 };
                if kind > best_kind {
                    best_kind = kind;
                    best_end = tok_end;
                    best_len = tok.len;
                }
            }
        }
        tok = PemTok::default();
        prev_byte = if c == b'=' { Some(b'=') } else { Some(c) };
        j = next_j;
    }
    if best_kind > 0 {
        (best_kind, best_end, best_len)
    } else if saw_header_or_empty {
        (1, line_end, 0)
    } else {
        (0, line_start, 0)
    }
}

fn extend_wrapped_truncated_pem(s: &[u8], partial: usize) -> usize {
    let mut nl_rel = None;
    for (k, &b) in s[partial..].iter().enumerate().take(128) {
        if matches!(b, b'\n' | b'\r') {
            nl_rel = Some(k);
            break;
        }
        if matches!(b, b',' | b'}' | b']' | b';') || s[partial + k..].starts_with(PEM_BEGIN) {
            return partial;
        }
    }
    let Some(nl_rel) = nl_rel else {
        return partial;
    };
    let mut pos = partial + nl_rel;
    let mut saw_body = false;
    let mut best_end = partial;
    let mut prev_len = 0usize;
    let mut pending_headers = 0usize;
    let mut short_chunks = 0usize;
    let mut short_bytes = 0usize;
    let mut interrupted = false;

    while pos < s.len() {
        while pos < s.len() && matches!(s[pos], b'\n' | b'\r') {
            pos += 1;
        }
        if pos >= s.len() {
            break;
        }
        let line_end = s[pos..]
            .iter()
            .position(|&b| matches!(b, b'\n' | b'\r'))
            .map_or(s.len(), |n| pos + n);
        let (kind, tok_end, tok_len) = classify_wrapped_line(s, pos, line_end, saw_body, prev_len);
        match kind {
            3 => {
                saw_body = true;
                best_end = tok_end;
                prev_len = tok_len;
                interrupted = false;
            }
            2 => {
                short_chunks += 1;
                short_bytes += tok_len;
                prev_len = tok_len;
                if saw_body || (short_chunks >= 2 && short_bytes >= 24) {
                    saw_body = true;
                    best_end = tok_end;
                    interrupted = false;
                }
            }
            1 if !saw_body && pending_headers < 8 => {
                pending_headers += 1;
            }
            _ => {
                if saw_body && !interrupted {
                    interrupted = true;
                    pos = line_end;
                    continue;
                }
                break;
            }
        }
        pos = line_end;
    }
    if saw_body { best_end } else { partial }
}

fn pem_end(
    bytes: &[u8],
    base: usize,
    quote_state: &QuoteState,
    first_quote: &mut Option<std::ops::Range<usize>>,
    prefix: Option<&[u8]>,
) -> Option<usize> {
    let s = &bytes[base..];
    let after_begin = s.strip_prefix(PEM_BEGIN)?;
    let len = after_begin.windows(5).take(65).position(|w| w == b"-----")?;
    let label = &after_begin[..len];
    if !(label == b"PRIVATE KEY"
        || label.ends_with(b" PRIVATE KEY")
        || label.ends_with(b" PRIVATE KEY BLOCK"))
        || !label.iter().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || matches!(b, b' ' | b'-'))
    {
        return None;
    }
    let multiline_quote = quote_state
        .current()
        .is_none()
        .then(|| infer_multiline_quote(bytes, base))
        .flatten();
    let marker = &after_begin[..len + 5];
    let header = PEM_BEGIN.len() + marker.len();
    let start = scan(s, header, horizontal);
    let mut inline = !matches!(next_unescaped_byte(s, start), Some((b'\n' | b'\r', _)));
    let mut depth = (!inline).then(|| s[start..].iter().take_while(|&&b| b == b'\\').count());
    let mut end = header;
    let (mut pos, split, mut had_prefix) = advance_pem_line(s, start, prefix);
    if let Some(after_br) = skip_html_break(s, pos) {
        let (p, matched) = strip_line_prefix(s, after_br, prefix);
        pos = p;
        had_prefix |= matched;
        inline = false;
        depth = Some(0);
    } else if inline && !armor_header(&s[pos..]) && !pem_continuation(s, pos).0 {
        // Handle inline comments or line continuations right after `-----BEGIN ...-----`
        // (e.g. `# prod\nMIIE...`, `# don't commit\nMIIE...`, `\<LF>MIIE...`, `:\n`, NBSP before LF).
        let inline_starter = s.get(pos).is_some_and(|&c| {
            matches!(c, b'#' | b'\\' | b':' | b';')
                || !(0x20..0x80).contains(&c)
                || s[pos..].starts_with(b"//")
                || s[pos..].starts_with(b"/*")
                || (s[pos..].starts_with(b"--") && !s[pos..].starts_with(PEM_BEGIN))
        });
        if inline_starter {
            let open_q = quote_state
                .current()
                .map(|(oq, ow, _, _)| (oq, ow))
                .or(multiline_quote);
            let mut p = pos;
            let mut found_nl = None;
            while p < s.len() && !s[p..].starts_with(PEM_BEGIN) {
                let slashes = s[p..].iter().take_while(|&&c| c == b'\\').count();
                let Some((b, next)) = next_unescaped_byte(s, p) else {
                    p += slashes.max(1);
                    continue;
                };
                if matches!(b, b'\n' | b'\r') {
                    found_nl = Some((next, slashes));
                    break;
                }
                if open_q.is_some_and(|(oq, ow)| {
                    b == oq
                        && (next - p == ow || (oq == b'"' && next - p < ow && closes_literal(s, next)))
                }) {
                    break;
                }
                p = next;
            }
            if let Some((after_nl, slashes)) = found_nl {
                let (next_line, matched) = if slashes == 0 {
                    strip_line_prefix(s, after_nl, prefix)
                } else {
                    (skip_line_numbers(s, after_nl), false)
                };
                let next_d = scan(s, next_line, base64_byte);
                let next_p = scan(s, next_d, |c| c == b'=');
                let is_body = armor_header(&s[next_line..])
                    || (s.get(next_d) != Some(&b'(')
                        && (pem_continuation(s, next_line).1
                            || is_all_alpha_key(&s[next_line..next_d])
                            || (next_p > next_d
                                && next_p - next_d <= 2
                                && next_d - next_line >= 4
                                && is_pad_terminator(s, next_p, next_p - next_d, open_q))));
                if is_body {
                    pos = next_line;
                    had_prefix |= matched;
                    inline = false;
                    depth = Some(slashes);
                }
            }
        }
    }
    *first_quote = split;
    let mut split_state = *quote_state;
    split_state.pos = 0;
    let mut continued_cache = (0usize, false);
    while armor_header(&s[pos..]) {
        let open = if first_quote.is_some() {
            split_state.advance(s, pos);
            split_state.current()
        } else {
            quote_state.current()
        };
        end = armor_metadata_end(s, pos, depth, open, &mut continued_cache);
        if depth.is_none() && matches!(next_unescaped_byte(s, end), Some((b'\n' | b'\r', _))) {
            depth = Some(s[end..].iter().take_while(|&&b| b == b'\\').count());
        }
        let (mut line, split, matched) = advance_pem_line(s, end, prefix);
        had_prefix |= matched;
        if let Some(after_br) = skip_html_break(s, line) {
            let (p, m) = strip_line_prefix(s, after_br, prefix);
            line = p;
            had_prefix |= m;
        }
        if first_quote.is_none() {
            *first_quote = split;
        }
        if first_quote.is_some() {
            split_state.pos = end;
        }
        pos = line;
    }

    for i in pos..s.len() {
        match s[i] {
            b'"' | b'\'' => break,
            b'\r' | b'\n' if inline && end == header => break,
            b'-' if s[i..].starts_with(PEM_END) => {
                if s[i + PEM_END.len()..].starts_with(marker) {
                    return Some(i + PEM_END.len() + marker.len());
                }
                break;
            }
            b'-' if s[i..].starts_with(PEM_BEGIN) => break,
            _ => {}
        }
    }
    let open_quote = if first_quote.is_some() {
        split_state.advance(s, pos);
        split_state.current()
    } else {
        quote_state.current()
    }
    .map(|(oq, ow, _, _)| (oq, ow))
    .or(multiline_quote);
    let ctx = PemScanCtx { marker, prefix, open_quote };
    let partial = partial_pem_end(s, end, pos, &ctx, had_prefix, !inline || end > header);
    // Fail closed: if a matching `-----END <marker>` appears before the next `-----BEGIN ` AND
    // genuine key data was seen between them, redact through it even across line-by-line wrappers.
    if partial == header || !s[..partial].ends_with(marker) {
        if let Some(end_pos) = find_matching_pem_end(s, partial, end, marker) {
            return Some(end_pos);
        }
        let ext = extend_wrapped_truncated_pem(s, partial);
        if ext > partial {
            return Some(ext);
        }
    }
    Some(partial)
}

fn pem_trailer_end(s: &[u8], mut pos: usize, marker: &[u8], prefix: Option<&[u8]>) -> Option<usize> {
    let mut checksum = None;
    if let Some((b'=', mut i)) = next_unescaped_byte(s, pos) {
        if !marker.starts_with(b"PGP ") {
            return None;
        }
        for _ in 0..4 {
            i = next_unescaped_byte(s, i).filter(|&(b, _)| base64_byte(b))?.1;
        }
        if next_unescaped_byte(s, i).is_some_and(|(b, _)| base64_byte(b)) {
            return None;
        }
        checksum = Some(i);
        pos = advance_pem_line(s, i, prefix).0;
    }
    if s[pos..].strip_prefix(PEM_END).is_some_and(|rest| rest.starts_with(marker)) {
        return Some(pos + PEM_END.len() + marker.len());
    }
    checksum
}

fn is_short_b64_line(s: &[u8], pos: usize, saw_body: bool, prev_len: usize) -> bool {
    let d = scan(s, pos, base64_byte);
    let p = scan(s, d, |b| b == b'=');
    let len = d - pos;
    if len < 8 || p - d > 2 {
        return false;
    }
    let tail = scan(s, p, horizontal);
    if !matches!(
        next_unescaped_byte(s, tail).map(|(b, _)| b),
        None | Some(b'\n' | b'\r' | b'"' | b'\'')
    ) && skip_html_break(s, tail).is_none()
    {
        return false;
    }
    if saw_body && prev_len >= 8 && len == prev_len {
        return true;
    }
    let slice = &s[pos..d];
    let has_sym = slice.iter().any(|&b| b.is_ascii_digit() || matches!(b, b'+' | b'/'));
    let has_lower = slice.iter().any(u8::is_ascii_lowercase);
    let has_upper2 = slice
        .windows(2)
        .any(|w| w[0].is_ascii_uppercase() && w[1].is_ascii_uppercase());
    let non_hex = slice.iter().any(|b| !b.is_ascii_hexdigit());
    non_hex && (has_sym || (has_upper2 && has_lower) || p > d)
}

fn peek_interrupted_pem_line(
    s: &[u8],
    pos: usize,
    prefix: Option<&[u8]>,
    had_prefix: bool,
    open_quote: Option<(u8, usize)>,
) -> Option<(usize, bool)> {
    let mut p = pos;
    let mut after_nl = None;
    while p < s.len() && !s[p..].starts_with(PEM_BEGIN) {
        let slashes = s[p..].iter().take_while(|&&c| c == b'\\').count();
        let Some((b, next)) = next_unescaped_byte(s, p) else {
            p += slashes.max(1);
            continue;
        };
        if matches!(b, b'\n' | b'\r') {
            after_nl = Some(next);
            break;
        }
        if open_quote.is_some_and(|(oq, ow)| {
            b == oq
                && (next - p == ow || (oq == b'"' && next - p < ow && closes_literal(s, next)))
        }) {
            return None;
        }
        p = next;
    }
    let next_start = after_nl?;
    let (next_line, _, matched) = advance_pem_line(s, next_start, prefix);
    if had_prefix && !matched {
        return None;
    }
    let d = scan(s, next_line, base64_byte);
    let pad = scan(s, d, |b| b == b'=');
    if d - next_line < 16 || pad - d > 2 {
        return None;
    }
    let tail = scan(s, pad, horizontal);
    let complete = matches!(
        next_unescaped_byte(s, tail).map(|(b, _)| b),
        None | Some(b'\n' | b'\r' | b'"' | b'\'')
    ) || skip_html_break(s, tail).is_some();
    let non_hex = s[next_line..d].iter().any(|b| !b.is_ascii_hexdigit());
    (complete && non_hex && (pem_continuation(s, next_line).1 || is_all_alpha_key(&s[next_line..d])))
        .then_some((next_line, matched))
}

struct PemScanCtx<'a> {
    marker: &'a [u8],
    prefix: Option<&'a [u8]>,
    open_quote: Option<(u8, usize)>,
}

fn partial_pem_end(
    s: &[u8],
    mut end: usize,
    mut pos: usize,
    ctx: &PemScanCtx<'_>,
    mut had_prefix: bool,
    allow_interrupt: bool,
) -> usize {
    let (marker, prefix, open_quote) = (ctx.marker, ctx.prefix, ctx.open_quote);
    let start_end = end;
    let mut same_literal = false;
    let mut prev_len = 0usize;
    loop {
        let saw_body = end > start_end;
        let can_interrupt = saw_body || allow_interrupt;
        let data = scan(s, pos, base64_byte);
        if data == pos {
            if can_interrupt {
                if let Some((next_line, matched)) =
                    peek_interrupted_pem_line(s, pos, prefix, had_prefix, open_quote)
                {
                    had_prefix |= matched;
                    pos = next_line;
                    same_literal = true;
                    continue;
                }
            }
            break;
        }
        let padded = scan(s, data, |b| b == b'=');
        if (s[padded..].starts_with(b"...") || s[padded..].starts_with("…".as_bytes()))
            && (padded > data
                || data - pos >= 16
                || s[pos..].starts_with(b"MII")
                || s[pos..data].iter().any(|&b| b.is_ascii_digit() || matches!(b, b'+' | b'/')))
        {
            return padded + 3;
        }
        let len = padded - pos;
        let tail = scan(s, padded, horizontal);
        let html_br = skip_html_break(s, tail);
        let line_cont = s.get(tail) == Some(&b'\\') && matches!(s.get(tail + 1), Some(b'\n' | b'\r'));
        let after = next_unescaped_byte(s, tail).map(|(b, _)| b);
        let quoted = matches!(after, Some(b'"' | b'\''));
        let complete =
            quoted || html_br.is_some() || line_cont || matches!(after, None | Some(b'\n' | b'\r'));
        let strong_cur = pem_continuation(s, pos).1 || is_all_alpha_key(&s[pos..data]);
        let space_b64 = tail > padded && is_space_b64_chunk(s, tail, len >= 16 && strong_cur, open_quote);
        let key_prefix = s[pos..].starts_with(b"MII");
        let (next, split, matched_prefix) = if let Some(after_br) = html_br {
            let (p, m) = strip_line_prefix(s, after_br, prefix);
            (p, None, m)
        } else {
            let next_start = if line_cont { tail + 1 } else { tail };
            advance_pem_line(s, next_start, prefix)
        };
        let short_b64_chain = complete
            && padded == data
            && len < 16
            && is_short_b64_line(s, pos, saw_body, prev_len)
            && is_short_b64_line(s, next, true, len);
        let fragment = len >= 4
            && (key_prefix
                || short_b64_chain
                || (padded > data
                    && padded - data <= 2
                    && is_pad_terminator(s, padded, padded - data, open_quote)));
        let short_tail = same_literal && (complete || matches!(after, Some(b';' | b',' | b')' | b'}' | b']')));
        let prose = tail > padded && !space_b64 && !strong_cur && after.is_some_and(|b| b.is_ascii_alphabetic());
        if complete && len >= 4 {
            if let Some(end) = pem_trailer_end(s, next, marker, prefix) {
                return end;
            }
        }
        if !fragment && !short_tail && (len < 16 || prose) {
            if can_interrupt {
                if let Some((next_line, matched)) =
                    peek_interrupted_pem_line(s, pos, prefix, had_prefix, open_quote)
                {
                    had_prefix |= matched;
                    pos = next_line;
                    same_literal = true;
                    continue;
                }
            }
            break;
        }
        end = padded;
        if (!complete && !space_b64)
            || padded > data
            || (len < 16 && !key_prefix && !quoted && !short_b64_chain)
        {
            if padded == data && !quoted {
                if let Some((next_line, matched)) =
                    peek_interrupted_pem_line(s, pos, prefix, had_prefix, open_quote)
                {
                    had_prefix |= matched;
                    pos = next_line;
                    same_literal = true;
                    continue;
                }
            }
            break;
        }
        if !space_b64 && had_prefix && !matched_prefix {
            if let Some((next_line, matched)) =
                peek_interrupted_pem_line(s, next, prefix, true, open_quote)
            {
                had_prefix |= matched;
                pos = next_line;
                same_literal = true;
                continue;
            }
            break;
        }
        had_prefix |= matched_prefix;
        prev_len = data - pos;
        pos = if space_b64 { tail } else { next };
        same_literal = split.is_none() && html_br.is_none();
    }
    end
}

fn close_split_literal(text: &str, end: usize, first: std::ops::Range<usize>, out: &mut String) -> usize {
    let s = text.as_bytes();
    let tail = scan(s, end, |b| b.is_ascii_whitespace());
    let Some((quote @ (b'"' | b'\''), next)) = next_unescaped_byte(s, tail) else { return end };
    if next_unescaped_byte(s, first.start).is_some_and(|(fq, _)| quote == fq) || first.end >= end {
        return end;
    }
    let last = &text[tail..next];
    if text[first.end..end].rsplit_once(last).is_some_and(|(prefix, _)| !prefix.ends_with('\\')) {
        out.push_str(&text[end..tail]);
        out.push_str(&text[first]);
        return next;
    }
    end
}

pub(crate) fn redact_secrets(input: &str) -> Cow<'_, str> {
    let bytes = input.as_bytes();
    let mut out = String::new();
    let mut copied = 0;
    let mut first_quote = None;
    let mut quote_state = QuoteState::default();
    let mut i = 0;
    let mut line_start = 0;
    let mut boundary = true;
    while i < bytes.len() {
        let s = &bytes[i..];
        let (b, width) = if s[0] == b'\\' && s.get(1) != Some(&b'\\') {
            next_unescaped_byte(s, 0).unwrap_or((s[0], 1))
        } else {
            (s[0], 1)
        };
        let range = match b {
            b'-' if s.starts_with(PEM_BEGIN) => {
                quote_state.advance(bytes, i);
                let raw_prefix = bytes[line_start..i].trim_ascii_start();
                let prefix = (!raw_prefix.is_empty()
                    && raw_prefix.len() <= 128
                    && !raw_prefix.iter().any(|&c| matches!(c, b'"' | b'\'' | b'='))
                    && !raw_prefix.ends_with(b"\\u0022")
                    && !raw_prefix.ends_with(b"\\u0027"))
                .then(|| if raw_prefix.iter().all(|&c| c == b'-') { &b"-"[..] } else { raw_prefix });
                pem_end(bytes, i, &quote_state, &mut first_quote, prefix).map(|end| (0, end))
            }
            b'?' | b'&' => query_range(s, width),
            b'b' | b'B' if boundary => bearer_range(s),
            b's' | b'g' | b'x' | b'A' if boundary => token_range(s),
            _ => None,
        };
        let Some((start, mut end)) = range else {
            if width == 1 && matches!(b, b'\n' | b'\r') {
                line_start = i + 1;
            }
            boundary = !is_word_byte(b);
            i += width;
            continue;
        };
        if copied == 0 {
            out.reserve(input.len().min(MAX_EVENT_CHARS));
        }
        out.push_str(&input[copied..i + start]);
        out.push_str(if start == 0 { PEM_MARKER } else { "[REDACTED]" });
        let raw_end = end;
        if let Some(quote) = first_quote.take() {
            end = close_split_literal(&input[i..], end, quote, &mut out);
        }
        let start_i = i;
        i += end;
        if let Some(nl) = bytes[start_i..i].iter().rposition(|&c| matches!(c, b'\n' | b'\r')) {
            line_start = start_i + nl + 1;
        }
        if start == 0 {
            if end > raw_end {
                quote_state.top = quote_state.top.saturating_sub(1);
            } else if bytes[start_i..i].iter().any(|&c| matches!(c, b'\n' | b'\r')) {
                // Keep an enclosing quote if it closes right after the PEM (allowing trailing
                // horizontal spaces or escaped newlines before the closing quote).
                let closes_here = quote_state.current().is_some_and(|(oq, ow, _, _)| {
                    if ow != 1 {
                        return false;
                    }
                    let mut p = i;
                    while p < bytes.len() {
                        if horizontal(bytes[p]) {
                            p += 1;
                        } else if bytes[p] == b'\\' {
                            match next_unescaped_byte(bytes, p) {
                                Some((b, next)) if b.is_ascii_whitespace() => p = next,
                                _ => break,
                            }
                        } else {
                            break;
                        }
                    }
                    bytes.get(p) == Some(&oq) && bytes.get(p + 1).is_none_or(|&c| !is_word_byte(c))
                });
                if !closes_here {
                    quote_state.top = 0;
                }
            }
            quote_state.pos = i;
        }
        copied = i;
        boundary = true;
    }
    if copied == 0 {
        Cow::Borrowed(input)
    } else {
        out.push_str(&input[copied..]);
        Cow::Owned(out)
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
        let sanitized = sanitize(&big_pem, MAX_EVENT_CHARS);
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

    #[test]
    fn redacts_tokens_and_query_values() {
        for (input, expected) in [
            ("BeArEr \tAbCdEfGhIjKlMnOp+/~.", "BeArEr \t[REDACTED]."),
            ("Bearer abcdefghijklmnop", "Bearer [REDACTED]"),
            (r"Bearer\u0020abc\u002bdefghijklmnop\u003d", r"Bearer\u0020[REDACTED]"),
            (r"Authorization:\u0020B\u0065arer abcdefghijklmnop", r"Authorization:\u0020B\u0065arer [REDACTED]"),
            ("[link](?client_secret=ab'cd), next", "[link](?client_secret=[REDACTED]), next"),
            ("fetch('?client_secret=ab'cd').then(ok)", "fetch('?client_secret=[REDACTED]').then(ok)"),
            ("['?client_secret=abc','keep']", "['?client_secret=[REDACTED]','keep']"),
            ("'?client_secret=ab'cd'+ '&ok=1'", "'?client_secret=[REDACTED]'+ '&ok=1'"),
            (r"bearer\tabc\/defghijklmnop==", r"bearer\t[REDACTED]"),
            (r"ok\nglpat-1234567890abcdef", r"ok\nglpat-[REDACTED]"),
            (r"?sig=abcd%2Bef==\u0026X-Amz-Signature=abc#ok", r"?sig=[REDACTED]\u0026X-Amz-Signature=[REDACTED]#ok"),
            (r"?a=1&amp;x_goog_credential=a\/b", "?a=1&amp;x_goog_credential=[REDACTED]"),
            ("?private_key=-----BEGIN PRIVATE KEY-----\nMIIE123456789012...", "?private_key=[PRIVATE KEY REDACTED]"),
            ("ASIA1234567890ABCDEF.", "ASIA[REDACTED]."),
        ] {
            assert_eq!(redact_secrets(input), expected);
            assert!(matches!(redact_secrets(expected), Cow::Borrowed(_)));
        }
        for clean in [
            "forbearer abcdef1234567890 bearer short123",
            "ASIA1234567890ABCDEFG myASIA1234567890ABCDEF ASIA1234567890abcdef",
            "src/auth/token_manager.rs?key=ordinary_cache_key&sig=sha256&token=short12345",
            "Check (?client_secret=), next",
        ] {
            assert!(matches!(redact_secrets(clean), Cow::Borrowed(_)), "{clean}");
        }
    }

    #[test]
    fn bounds_private_key_redaction() {
        for body in [
            "\rMIICrCanary0123456789abcdef1234\r-----END PRIVATE KEY-----",
            "\r\n  MIIEpAIBAAKCAQEA1234567890\r\n  QkJC==",
            "\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,0123\n\nMIIEpAIBAAKCAQEA1234",
            "\n 2→MIIEpAIBAAKCAQEA1234\n 3→QkJC==",
            "\n 2 | MIIEpAIBAAKCAQEA1234\n 3 | QkJC==",
            "\nMIIE1234567890",
            "",
        ] {
            let text = format!("-----BEGIN PRIVATE KEY-----{body}\nNext step 🔑");
            assert_eq!(redact_secrets(&text), "[PRIVATE KEY REDACTED]\nNext step 🔑");
        }
        for body in [
            r"\nAAAA\n-----END PRIVATE KEY-----",
            r"\nMIIEpAIBAAKCAQEA\/1234567890\nQkJC==",
            r"\nMIIEpAIBAAKCAQEA1234\nQkJDRkVFRHhJ",
            " Comment: test",
        ] {
            let text = format!(
                r#"{{"cert":"-----BEGIN CERTIFICATE-----","key":"-----BEGIN PRIVATE KEY-----{body}","keep":1}}"#
            );
            assert_eq!(
                redact_secrets(&text),
                r#"{"cert":"-----BEGIN CERTIFICATE-----","key":"[PRIVATE KEY REDACTED]","keep":1}"#
            );
        }
        assert_eq!(
            redact_secrets("-----BEGIN PGP PRIVATE KEY BLOCK-----\nlQOYBG==\n=aB12\nkeep going"),
            "[PRIVATE KEY REDACTED]\nkeep going"
        );
        let begin = "-----BEGIN RSA PRIVATE KEY-----";
        let split = format!("(\"{begin}\\n\"\n \"MIIEpAIBAAKCAQEA1234\\n\"\n \"QkJC==\")");
        assert_eq!(redact_secrets(&split), "(\"[PRIVATE KEY REDACTED]\")");
        let quoted = r#"{"key":"-----BEGIN PGP PRIVATE KEY BLOCK-----\nComment: \"test\"\n\npgpdummykeyfixture\n-----END PGP PRIVATE KEY BLOCK-----","keep":1}"#;
        assert_eq!(redact_secrets(quoted), r#"{"key":"[PRIVATE KEY REDACTED]","keep":1}"#);
        let prose = format!("{begin}\nTroubleshootingGuide follows here");
        assert_eq!(redact_secrets(&prose), "[PRIVATE KEY REDACTED]\nTroubleshootingGuide follows here");
        let text = format!("{begin}\n{}\n-----END CERTIFICATE-----", "A".repeat(MAX_EVENT_CHARS + 1));
        assert_eq!(redact_secrets(&text), "[PRIVATE KEY REDACTED]\n-----END CERTIFICATE-----");
        let text = format!("{begin}\nkeep this\n{begin}\nAAAA\n-----END RSA PRIVATE KEY-----");
        assert_eq!(redact_secrets(&text), "[PRIVATE KEY REDACTED]\nkeep this\n[PRIVATE KEY REDACTED]");
    }

    #[test]
    fn pgp_comment_punctuation_stays_inside_the_key() {
        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----";
        let json = |key: &str| serde_json::json!({"before":"dir\\", "key":key, "next":"say \"keep\""}).to_string();
        for comment in [r#"Bob", key"#, r#"Bob" "key""#, r#"users' "prod" key"#, r"Bob\notes"] {
            for footer in ["", "\n-----END PGP PRIVATE KEY BLOCK-----"] {
                let key = format!("{pgp}\nComment: {comment}\n\nlQOYBFkeyfixture1234{footer}\nNext step");
                let expected = "[PRIVATE KEY REDACTED]\nNext step";
                assert_eq!(redact_secrets(&key), expected);
                for prefix in ["", "KEY=\"", "KEY='"] {
                    let input = json(&format!("{prefix}{key}"));
                    let output = json(&format!("{prefix}{expected}"));
                    assert_eq!(redact_secrets(&input), output);
                    assert_eq!(redact_secrets(&json(&input)), json(&output));
                }
            }
        }
        for comment in ["end\\", "Bob\", key"] {
            let clipped = format!("Bearer previousauth123456 arg: \"{pgp} Comment: {comment}");
            let expected = "Bearer [REDACTED] arg: \"[PRIVATE KEY REDACTED]";
            assert_eq!(redact_secrets(&json(&json(&clipped))), json(&json(expected)));
        }
        let repr = format!(r#"echo 'before {pgp}\nComment: Bob", key\n\nlQOYBFkeyfixture1234\nNext step'"#);
        assert_eq!(redact_secrets(&repr), r"echo 'before [PRIVATE KEY REDACTED]\nNext step'");
        let payload = format!(
            r#"values = '{{"key":"{pgp}\\nComment: users\', 2025\\n\\nlQOYBFkeyfixture1234","next":1}}'"#
        );
        assert_eq!(redact_secrets(&payload), r#"values = '{"key":"[PRIVATE KEY REDACTED]","next":1}'"#);
        for separator in [" ", "\n"] {
            let inner = serde_json::to_string(&format!("{pgp}{separator}Comment: end\\")).unwrap();
            let outer: Value = serde_json::from_str(&redact_secrets(&json(&inner))).unwrap();
            assert_eq!(serde_json::from_str::<String>(outer["key"].as_str().unwrap()).unwrap(), PEM_MARKER);
            // Inline/normal comment with backslash + single newline before body must redact body and keep siblings.
            let one_nl = format!("arg: \"{pgp}{separator}Comment: Bob\\notes extra\nlQOYBFkeyfixture1234\"");
            let expected = "arg: \"[PRIVATE KEY REDACTED]\"";
            assert_eq!(redact_secrets(&json(&one_nl)), json(expected));
            assert_eq!(redact_secrets(&json(&json(&one_nl))), json(&json(expected)));
            // Clipped comment at end of nested object preserves closing braces and outer siblings.
            let nested_obj = serde_json::json!({"a": {"k": format!("{pgp}{separator}Comment: test")}, "b": "hello"}).to_string();
            assert_eq!(
                redact_secrets(&nested_obj),
                r#"{"a":{"k":"[PRIVATE KEY REDACTED]"},"b":"hello"}"#
            );
            let nested_end = serde_json::json!({"a": {"k": format!("{pgp}{separator}Comment: test")}}).to_string();
            assert_eq!(redact_secrets(&nested_end), r#"{"a":{"k":"[PRIVATE KEY REDACTED]"}}"#);
        }
        // Shell-quoted JSON with an apostrophe in the following field keeps the sibling intact.
        let sh_apost = format!(r#"curl -d '{{"key":"{pgp}\nComment: x","z":"it'\''s"}}'"#);
        assert_eq!(redact_secrets(&sh_apost), r#"curl -d '{"key":"[PRIVATE KEY REDACTED]","z":"it'\''s"}'"#);
    }

    #[test]
    fn redacts_split_keys_without_consuming_neighboring_literals() {
        for join in [",\n ", "\n11\t ", ",\n11→ ", ", "] {
            let text = format!(r#"["-----BEGIN PRIVATE KEY-----\n"{join}"MIIEkeyfixture123456\n", " keep"]"#);
            assert_eq!(redact_secrets(&text), r#"["[PRIVATE KEY REDACTED]\n", " keep"]"#);
        }
        for tail in ["QkJC", "QkJDRkVF", "QkJDRkVFRHhJ"] {
            let text = format!(r#""-----BEGIN PRIVATE KEY-----\n" + "{tail}\n" + "-----END PRIVATE KEY-----" "keep""#);
            assert_eq!(redact_secrets(&text), r#""[PRIVATE KEY REDACTED]" "keep""#);
        }
        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----";
        for (input, expected) in [
            (
                format!(r#"['{pgp}\n', "Comment: users', 2025\n", '\n', "lQOYBFkeyfixture1234", 'keep']"#),
                r#"['[PRIVATE KEY REDACTED]', 'keep']"#,
            ),
            (
                format!(r#"["{pgp}\n", 'Comment: x\n', 'lQOYBFkeyfixture1234', 'keep']"#),
                r#"["[PRIVATE KEY REDACTED]", 'keep']"#,
            ),
            (
                format!(r#"["{pgp}\nComment: x", "sibling\nVerificationSuite"]"#),
                r#"["[PRIVATE KEY REDACTED]", "sibling\nVerificationSuite"]"#,
            ),
        ] {
            assert_eq!(redact_secrets(&input), expected);
        }
        let split = format!(r#""{pgp}\n" "Comment: x\n" "\n" "lQOYBFkeyfixture1234\n" "keep""#);
        assert_eq!(redact_secrets(&split), r#""[PRIVATE KEY REDACTED]\n" "keep""#);
        let checksum = format!(r#""{pgp}\n" "QkJDRkVF\n" "=aB\/2" "-----END PGP PRIVATE KEY BLOCK-----" "\nkeep""#);
        assert_eq!(redact_secrets(&checksum), r#""[PRIVATE KEY REDACTED]" "\nkeep""#);
        let numbered = format!("1→{pgp}\n2→Version: test\n3→\n4→lQOYBFkeyfixture1234\n5→Next step");
        assert_eq!(redact_secrets(&numbered), "1→[PRIVATE KEY REDACTED]\n5→Next step");
        let quoted = format!(r#"'{pgp}\nComment: "test", 2025\n\npgpdummykeyfixture\n-----END PGP PRIVATE KEY BLOCK-----';"#);
        assert_eq!(redact_secrets(&quoted), "'[PRIVATE KEY REDACTED]';");
        for suffix in [" + \"hello world\"", ",\n\"anotherSecretLookingFieldName\" : 1}", " \"keep\""] {
            let text = format!("\"{pgp}\\nComment: x\"{suffix}");
            assert_eq!(redact_secrets(&text), format!("\"[PRIVATE KEY REDACTED]\"{suffix}"));
        }
    }

    #[test]
    fn pgp_inline_metadata_is_opaque() {
        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----";
        let end = "-----END PGP PRIVATE KEY BLOCK-----";
        let body = "lQOYBFkeyfixture1234";
        let json = |k: &str| serde_json::json!({"k": k, "next": "keep"}).to_string();
        for comment in [
            r#"{"user":"bob"}, {"id":1}"#,
            r#"list ["a"], ["b"]"#,
            r#"Bob", 2025, prod"#,
            r"C:\newproductionkey2025 extra",
            r"C:\newproductionkey2025.txt",
            r#"path\n"foo""#,
        ] {
            for sep in ["\n", "\n\n"] {
                for footer in ["", &format!("\n{end}")] {
                    let raw = format!("{pgp} Comment: {comment}{sep}{body}{footer}");
                    assert_eq!(redact_secrets(&raw), PEM_MARKER, "raw {comment}");
                    let j1 = json(&raw);
                    assert_eq!(redact_secrets(&j1), json(PEM_MARKER), "json {comment}");
                    let j2 = json(&j1);
                    assert_eq!(redact_secrets(&j2), json(&json(PEM_MARKER)), "2json {comment}");
                }
            }
        }
    }

    #[test]
    fn pgp_clipped_metadata_preserves_containers() {
        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----";
        for sep in [r"\n", " "] {
            let cases = [
                (
                    format!("{{\n  \"a\": {{\n    \"k\": \"{pgp}{sep}Comment: test\"\n  }},\n  \"b\": \"hello\"\n}}"),
                    format!("{{\n  \"a\": {{\n    \"k\": \"{PEM_MARKER}\"\n  }},\n  \"b\": \"hello\"\n}}"),
                ),
                (
                    format!("{{\n  \"k\": \"{pgp}{sep}Comment: test\"\n}}"),
                    format!("{{\n  \"k\": \"{PEM_MARKER}\"\n}}"),
                ),
                (
                    serde_json::json!({"payload": format!("{{\n  \"k\": \"{pgp}{sep}Comment: test\"\n}}"), "b": "hello"}).to_string(),
                    serde_json::json!({"payload": format!("{{\n  \"k\": \"{PEM_MARKER}\"\n}}"), "b": "hello"}).to_string(),
                ),
                (
                    format!("{{\"a\":{{\"k\":\"{pgp}{sep}Comment: test\"}}}}\n{{\"other\":\"keep\"}}"),
                    format!("{{\"a\":{{\"k\":\"{PEM_MARKER}\"}}}}\n{{\"other\":\"keep\"}}"),
                ),
                (
                    format!("curl -d '{{\"key\":\"{pgp}{sep}Comment: x\"}}' https://example.com\necho done"),
                    format!("curl -d '{{\"key\":\"{PEM_MARKER}\"}}' https://example.com\necho done"),
                ),
                (
                    format!("\"{pgp}{sep}Comment: test\"\n"),
                    format!("\"{PEM_MARKER}\"\n"),
                ),
                (
                    serde_json::json!({"payload": format!("[\"{pgp}{sep}Comment: test\", \"keep\"]")}).to_string(),
                    serde_json::json!({"payload": format!("[\"{PEM_MARKER}\", \"keep\"]")}).to_string(),
                ),
                (
                    format!("[\"{pgp}{sep}Comment: test\", \"line1\\nline2\"]"),
                    format!("[\"{PEM_MARKER}\", \"line1\\nline2\"]"),
                ),
                (
                    serde_json::json!({"cmd": format!("echo \"{pgp}{sep}Comment: test\"; echo done"), "next": "keep"}).to_string(),
                    serde_json::json!({"cmd": format!("echo \"{PEM_MARKER}\"; echo done"), "next": "keep"}).to_string(),
                ),
                (
                    format!("curl -d '{{\"k\": \"{pgp}{sep}Comment: end\\\\\", \"next\": \"keep\"}}'"),
                    format!("curl -d '{{\"k\": \"{PEM_MARKER}\", \"next\": \"keep\"}}'"),
                ),
                (
                    format!("curl -d '{{\"k\": \"{pgp}{sep}Comment: end\\\\\", \"next\": 1}}'\necho done"),
                    format!("curl -d '{{\"k\": \"{PEM_MARKER}\", \"next\": 1}}'\necho done"),
                ),
                (
                    format!("curl -d '{{\"k\": \"{pgp}{sep}Comment: end\\\\\"}}' https://example.com\necho done"),
                    format!("curl -d '{{\"k\": \"{PEM_MARKER}\"}}' https://example.com\necho done"),
                ),
                (
                    format!("curl -d '{{\"k\": \"{pgp}{sep}Comment: end\\\\\", \"next\": \"line1\\nline2\"}}'"),
                    format!("curl -d '{{\"k\": \"{PEM_MARKER}\", \"next\": \"line1\\nline2\"}}'"),
                ),
            ];
            for (input, expected) in cases {
                assert_eq!(redact_secrets(&input), expected, "sep={sep:?} input={input}");
            }
        }
        // Python repr dict with 1-slash `\n` and 2-slash `\\"` inside Comment must never leak body.
        for comment in [r#"a\\", b"#, r#"Use \\"gpg\\", ok"#, r#"a\\", 2025, prod"#, r#"a\\", "b""#, r#"a\\"}"#] {
            let repr_dict = format!(
                "'{{ \"k\": \"{pgp}\\nComment: {comment}\\n\\nlQOYBFkeyfixture1234567890ABCDEFGH\\n-----END PGP PRIVATE KEY BLOCK-----\"}}'"
            );
            assert_eq!(redact_secrets(&repr_dict), "'{ \"k\": \"[PRIVATE KEY REDACTED]\"}'", "repr {comment}");
        }
        // Quote state stays synced after multiline PEMs (both unclosed prose and properly closed) and split joins.
        assert_eq!(
            redact_secrets(&format!(
                "Say \"hi: -----BEGIN PRIVATE KEY-----\nMIIE123456789012\n-----END PRIVATE KEY----- {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"
            )),
            "Say \"hi: [PRIVATE KEY REDACTED] {\"k\": \"[PRIVATE KEY REDACTED]\", \"next\": \"keep\"}"
        );
        assert_eq!(
            redact_secrets(&format!(
                "KEY=\"-----BEGIN PRIVATE KEY-----\nMIIE123456789012\n-----END PRIVATE KEY-----\"; {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"
            )),
            "KEY=\"[PRIVATE KEY REDACTED]\"; {\"k\": \"[PRIVATE KEY REDACTED]\", \"next\": \"keep\"}"
        );
        assert_eq!(
            redact_secrets(&format!(
                "KEY=\"-----BEGIN PRIVATE KEY-----\nMIIE123456789012\n-----END PRIVATE KEY----- \"; {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"
            )),
            "KEY=\"[PRIVATE KEY REDACTED] \"; {\"k\": \"[PRIVATE KEY REDACTED]\", \"next\": \"keep\"}"
        );
        assert_eq!(
            redact_secrets(&format!(
                "(\"-----BEGIN RSA PRIVATE KEY-----\\n\"\n \"MIIEpAIBAAKCAQEA1234\\n\"\n \"QkJC==\"); {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"
            )),
            "(\"[PRIVATE KEY REDACTED]\"); {\"k\": \"[PRIVATE KEY REDACTED]\", \"next\": \"keep\"}"
        );
        assert_eq!(
            redact_secrets(&format!(
                "(\"-----BEGIN RSA PRIVATE KEY-----\\n\"\n \"MIIEpAIBAAKCAQEA1234\\n\"\n \"QkJC==\\n\"); {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"
            )),
            "(\"[PRIVATE KEY REDACTED]\\n\"); {\"k\": \"[PRIVATE KEY REDACTED]\", \"next\": \"keep\"}"
        );
        assert_eq!(
            redact_secrets(&format!(
                "(\"-----BEGIN PRIVATE KEY-----\\n\"\n \"MIIE123456789012\\n\"\n \"-----END PRIVATE KEY-----\\n\"); {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"
            )),
            "(\"[PRIVATE KEY REDACTED]\\n\"); {\"k\": \"[PRIVATE KEY REDACTED]\", \"next\": \"keep\"}"
        );
        // Unescaped inner quotes in split literals (both soft-clipped `:` and clipped `;`) must not leak body.
        for sep in [":", ";"] {
            assert_eq!(
                redact_secrets(&format!(
                    "k = (\n    \"{pgp}\\n\"\n    \"Comment: say \"hi\"{sep} ok\\n\"\n    \"\\n\"\n    \"lQOYBFkeyfixture1234567890ABCDEFGH\\n\"\n    \"-----END PGP PRIVATE KEY BLOCK-----\"\n); KEEP1"
                )),
                "k = (\n    \"[PRIVATE KEY REDACTED]\"\n); KEEP1",
                "split inner quote sep={sep}"
            );
        }
        // Sibling strings ending in `\n"` must stay preserved after soft-clipped headers.
        for (input, expected) in [
            (
                format!("curl -d '{{\"k\": \"{pgp}\\nComment: end\\\\\", \"next\": \"line1\\n\"}}'"),
                format!("curl -d '{{\"k\": \"{PEM_MARKER}\", \"next\": \"line1\\n\"}}'"),
            ),
            (
                format!("foo(\"{pgp}\\nComment: x\"); bar(\"hello\\n\")"),
                format!("foo(\"{PEM_MARKER}\"); bar(\"hello\\n\")"),
            ),
            (
                format!("\"{pgp}\\nComment: x\" + \"hello\\n\""),
                format!("\"{PEM_MARKER}\" + \"hello\\n\""),
            ),
            (
                format!("{{\"{pgp}\\nComment: x\": \"hello\\n\"}}"),
                format!("{{\"{PEM_MARKER}\": \"hello\\n\"}}"),
            ),
        ] {
            assert_eq!(redact_secrets(&input), expected, "sibling trailing nl: {input}");
        }
        // Quote-phase watermark must not suppress in-phase split continuations.
        assert_eq!(
            redact_secrets(&format!(
                "{{\"code\": \"k = (\\\"{pgp} Comment: x\\\", # note\\n    \\\"\\\\n\\\" + \\\"lQOYBFkeyfixture1234567890ABCDEFGH\\\")\"}}"
            )),
            "{\"code\": \"k = (\\\"[PRIVATE KEY REDACTED]\\\")\"}"
        );
        assert_eq!(
            redact_secrets(&format!(
                "k = (\"{pgp} Comment: say \"hi\", ok\\n\"\\n\" + \"lQOYBFkeyfixture1234567890ABCDEFGH\"\")"
            )),
            "k = (\"[PRIVATE KEY REDACTED]\"\")"
        );
        // Raw newline after an inline key with an earlier continuing escaped `\n` must not drop `newline`,
        // while a continuing `\n` before the closing quote must not leak space-separated/short tails before `c`.
        for input in [
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: say \"hi\"; ok\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: \"x\"}\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes \"x\"}\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes \"x\"}\\\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            "K1=\"-----BEGIN PRIVATE KEY-----\nMIIE123456789012\n-----END PRIVATE KEY----- \"; KEY=\"-----BEGIN PRIVATE KEY----- Comment: \"x\"}\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            "k = \"-----BEGIN PRIVATE KEY-----\\n\" +\n \"MIIE123456789012\\n\" +\n \"-----END PRIVATE KEY-----\\n\"; KEY=\"-----BEGIN PRIVATE KEY----- Comment: \"x\"}\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            // Unclipped speculative `\notes` / `\new_key` in both depth=None and depth=Some(1) must not block body.
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes\\nMIIECANARY0123456789abcdefABCDEF\"",
            "-----BEGIN PRIVATE KEY----- Comment: Bob\\notes\\nMIIECANARY0123456789abcdefABCDEF",
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: C:\\new_key\\nMIIECANARY0123456789abcdefABCDEF\"",
            "echo '-----BEGIN PGP PRIVATE KEY BLOCK----- Comment: \"hi\", ok\\n'\\''\\n' + 'lQOYBFCANARY0123456789abcdefABCDEF'",
            "\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: Bob\\notes\\nMIIECANARY0123456789abcdefABCDEF\"",
            "-----BEGIN PRIVATE KEY-----\\nComment: Bob\\notes\\nMIIECANARY0123456789abcdefABCDEF",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: C:\\new_key\\nMIIECANARY0123456789abcdefABCDEF\"",
            // Clipped single-newline continuations in depth=Some(1)/Some(2) and mixed raw LF must redact body.
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: say \"hi\"; ok\\nMIIECANARY0123456789abcdefABCDEF\"",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}\\nMIIECANARY0123456789abcdefABCDEF\"",
            "KEY=\"-----BEGIN RSA PRIVATE KEY-----\\nComment: \"x\"; ok\\nProc-Type: 4,ENCRYPTED\\nMIIECANARY0123456789abcdefABCDEF\"",
            "{\"k\": \"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"; ok\\\\nMIIECANARY0123456789abcdefABCDEF\\\"\"}",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: Bob\\notes \"x\"}\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY0123456789abcdefABCDEF\"",
            // JSON-encoded mixed-newline clipped header (`w < d`) must redact body (with or without END).
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY0123456789abcdefABCDEF\\\"\"}",
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY0123456789abcdefABCDEF\\n-----END PRIVATE KEY-----\\\"\"}",
            // Multi-header inline PEM + inner quote (raw LF and EOF) must not ignore post-clip body newline.
            "KEY=\"-----BEGIN RSA PRIVATE KEY----- Proc-Type: 4,ENCRYPTED\\nComment: say \"hi\"; ok\\nMIIECANARY0123456789abcdefABCDEF\"\n",
            "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK----- Version: GnuPG v2\\nComment: say \"hi\"; ok\\n\\nlQOYBFCANARY0123456789abcdefABCDEF\"\n",
            "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK----- Version: GnuPG v2\\nComment: \"x\"}\\n\\nlQOYBFCANARY0123456789abcdefABCDEF\"; echo ok",
            "foo(\"-----BEGIN PGP PRIVATE KEY BLOCK----- Version: GnuPG v2\\nComment: say \"hi\": ok\\n\\nlQOYBFCANARY0123456789abcdefABCDEF\")\n",
            "KEY=\"-----BEGIN RSA PRIVATE KEY----- Comment: a\\nMIIE1234567890123456 \"x\"}\\nMIIECANARY0123456789abcdefABCDEF\"",
            // Speculative `\notes` before `c` at EOF and padded all-alpha bodies must redact fully.
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes MIIECANARY0123456789abcdefABCDEF\"; echo ok",
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes MIIECANARY0123456789abcdefABCDEF\"",
            "{\"k\": \"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes MIIECANARY0123456789abcdefABCDEF\", \"next\": \"keep\"}",
            "{\"k\": \"-----BEGIN PRIVATE KEY-----\\nComment: Bob\\notes MIIECANARY0123456789abcdefABCDEF\", \"next\": \"keep\"}",
            "{\"k\": \"KEY=\\\"-----BEGIN PRIVATE KEY----- Comment: Bob\\\\notes MIIECANARY0123456789abcdefABCDEF\\\"\", \"next\": \"keep\"}",
            "{\"k\":\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: Bob\\notes\\nCANARYpgpdummykeyfixture==\",\"next\":\"keep\"}",
            // Mixed-width `\\n` after clipped inline comment at bare EOF must redact body.
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: \"x\"}\\\\nMIIECANARY0123456789abcdefABCDEF\"",
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes \"x\"}\\\\nMIIECANARY0123456789abcdefABCDEF\"",
            // Multi-line mixed-newline PEMs, PGP checksums, extra armor headers, and JSON `w < d` bodies.
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARY22222222222222222222222222\n-----END PRIVATE KEY-----\"; echo KEEP",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARY22222222222222222222222222\"",
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY1111111111111111111111\\nCANARY22222222222222222222222222\\n-----END PRIVATE KEY-----\\\"\"}",
            "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: \"x\"}; ok\nlQOYBFCANARY0123456789abcdefABCDEF\n=aB12\n-----END PGP PRIVATE KEY BLOCK-----\"",
            "KEY=\"-----BEGIN RSA PRIVATE KEY-----\\nComment: \"x\"}; ok\nProc-Type: 4,ENCRYPTED\nMIIECANARY0123456789abcdefABCDEF\n-----END RSA PRIVATE KEY-----\"",
            // Non-split `"x", "1234..."` inside multi-header inline comment must not block post-clip upgrade.
            "KEY=\"-----BEGIN RSA PRIVATE KEY----- Comment: a\\nMIIE1234567890123456 \"x\", \"1234567890123456\"\\nMIIECANARY0123456789abcdefABCDEF\"",
            // Continued PEMs with non-escape backslash headers, space-separated/trailing-note lines, unclosed EOF/`...`, outer JSON close.
            "KEY=\"-----BEGIN RSA PRIVATE KEY-----\\nComment: \"x\"}; ok\nComment: C:\\users\\bob\nMIIECANARY0123456789abcdefABCDEF\n-----END RSA PRIVATE KEY-----\"",
            "KEY=\"-----BEGIN RSA PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111 CANARY22222222222222222222222222\"; echo KEEP",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY0123456789abcdefABCDEF note\"; echo KEEP",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARY22222222222222222222222222",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARY22222222222222222222222222...",
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY1111111111111111111111\\nCANARY22222222222222222222222222\",\"next\":\"keep\"}",
            // Punctuation-prefixed, short padded, and all-alpha key tokens after `\notes`.
            "{\"k\": \"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes:MIIECANARY0123456789abcdefABCDEF\", \"next\": \"keep\"}",
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes(MIIECANARY0123456789abcdefABCDEF)\"",
            "{\"k\": \"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes CANARYshortkey==\", \"next\": \"keep\"}",
            "{\"k\": \"-----BEGIN OPENSSH PRIVATE KEY----- Comment: Bob\\notes AAAJCANARYabcdef\", \"next\": \"keep\"}",
        ] {
            let redacted = redact_secrets(input);
            assert!(!redacted.contains("CANARY"), "leaked body for {input:?} -> {redacted:?}");
        }
        // JSON-encoded mixed-newline clipped header with sibling preserves sibling while redacting body.
        assert_eq!(
            redact_secrets("{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY0123456789abcdefABCDEF\\\"\",\"next\":\"keep\"}"),
            "{\"k\":\"KEY=\\\"[PRIVATE KEY REDACTED]\\\"\",\"next\":\"keep\"}"
        );
        // Closed depth>0 and inline PEMs followed by raw LF + git SHA / sha256 / Version / identifier preserve siblings.
        for (input, expected) in [
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b\nKEEP2 line two",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b\nKEEP2 line two",
            ),
            (
                "x = [\"-----BEGIN PRIVATE KEY-----\\nComment: x\", \"KEEP1\"]\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nKEEP2",
                "x = [\"[PRIVATE KEY REDACTED]\", \"KEEP1\"]\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nKEEP2",
            ),
            (
                "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: x\"; echo done\nVersion: 1.2.3",
                "KEY=\"[PRIVATE KEY REDACTED]\"; echo done\nVersion: 1.2.3",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b commit: \"(fix)\"\nKEEP2",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b commit: \"(fix)\"\nKEEP2",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\n7E174854876E9CC6BC4F5623D4D82CB30E42F23B\ncommit: \"(fix)\"\nKEEP2",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\n7E174854876E9CC6BC4F5623D4D82CB30E42F23B\ncommit: \"(fix)\"\nKEEP2",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\nabc123def456ghi789jkl\nKEEP2 = \"\"\nKEEP3",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\nabc123def456ghi789jkl\nKEEP2 = \"\"\nKEEP3",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\nabc123def456ghi789jkl\nprint(\"\")\nKEEP3",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\nabc123def456ghi789jkl\nprint(\"\")\nKEEP3",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\nTroubleshootingGuide2024\nKEEP2\"",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\nTroubleshootingGuide2024\nKEEP2\"",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nDone \"",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nDone \"",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY----- Comment: x\"; y = \"KEEP1\"\nabc123def456ghi789jkl\nKEEP2 = \"\"\nKEEP3",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\nabc123def456ghi789jkl\nKEEP2 = \"\"\nKEEP3",
            ),
            (
                "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: x\"; echo done\nVersion: \"\"",
                "KEY=\"[PRIVATE KEY REDACTED]\"; echo done\nVersion: \"\"",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY----- Comment: x\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b\nKEEP2 line two",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b\nKEEP2 line two",
            ),
            (
                "x = [\"-----BEGIN PRIVATE KEY----- Comment: x\", \"KEEP1\"]\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nKEEP2",
                "x = [\"[PRIVATE KEY REDACTED]\", \"KEEP1\"]\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\nKEEP2",
            ),
            (
                "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK----- Comment: x\"; echo done\nVersion: 1.2.3",
                "KEY=\"[PRIVATE KEY REDACTED]\"; echo done\nVersion: 1.2.3",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY----- Comment: x\"; y = \"KEEP1\"\nTroubleshootingGuide\nKEEP2",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\nTroubleshootingGuide\nKEEP2",
            ),
            (
                "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes\"; echo ok",
                "KEY=\"[PRIVATE KEY REDACTED]\"; echo ok",
            ),
        ] {
            assert_eq!(redact_secrets(input), expected, "preserve after closed pem: {input}");
        }
        // Space-flattened keys without END markers (OpenSSH, RSA, EC, JSON-embedded) must redact all chunks
        // while preserving trailing prose and key=value assignments.
        for (input, expected) in [
            (
                "KEY=\"-----BEGIN OPENSSH PRIVATE KEY----- b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW CANARYQyNTUxOQAAACDj4b5n2b7z0aZqgW3uYx9Kf8n2r1l0pXo5yZ1T2e3r4Q AAAJCANARYabc123\"; echo KEEP",
                "KEY=\"[PRIVATE KEY REDACTED]\"; echo KEEP",
            ),
            (
                "KEY=\"-----BEGIN OPENSSH PRIVATE KEY----- b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW CANARYQyNTUxOQAAACDj4b5n2b7z0aZqgW3uYx9Kf8n2r1l0pXo5yZ1T2e3r4Q AAAJCANARYabcdef\"; echo KEEP",
                "KEY=\"[PRIVATE KEY REDACTED]\"; echo KEEP",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYMjPm7U1Sb5c2xF0KuzeQx9IpqN3dYmQHkFoTgL2lZr8bKfUo4WnZcEjA0y CANARY9a",
                "[PRIVATE KEY REDACTED]",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYMjPm7U1Sb5c2xF0KuzeQx9IpqN3dYmQHkFoTgL2lZr8bKfUo4WnZcEjA0y ab==",
                "[PRIVATE KEY REDACTED]",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYMjPm7U1Sb5c2xF0KuzeQx9IpqN3dYmQHkFoTgL2lZr8bKfUo4WnZcEjA0y please rotate",
                "[PRIVATE KEY REDACTED] please rotate",
            ),
            (
                "-----BEGIN EC PRIVATE KEY----- MHcCAQEEICANARY0123456789abcdefABCDEF0123456789abcdefABCDEF please rotate",
                "[PRIVATE KEY REDACTED] please rotate",
            ),
            (
                "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW\nCANARYQyNTUxOQAAACDj4b5n2b7z0aZqgW3uYx9Kf8n2r1l0pXo5yZ1T2e3r4Q please rotate",
                "[PRIVATE KEY REDACTED] please rotate",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 PATH=/usr/bin",
                "KEY=[PRIVATE KEY REDACTED] PATH=/usr/bin",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==,",
                "[PRIVATE KEY REDACTED],",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab== please",
                "[PRIVATE KEY REDACTED] please",
            ),
            (
                "KEY=-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYtail1234==; echo KEEP",
                "KEY=[PRIVATE KEY REDACTED]; echo KEEP",
            ),
            (
                "KEY=-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARY9a; echo KEEP",
                "KEY=[PRIVATE KEY REDACTED]; echo KEEP",
            ),
            (
                "(-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARY9a)",
                "([PRIVATE KEY REDACTED])",
            ),
            (
                "{\"k\":\"-----BEGIN RSA PRIVATE KEY----- Comment: work\\n\\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYMjPm7U1Sb5c2xF0KuzeQx9IpqN3dYmQHkFoTgL2lZr8bKfUo4WnZcEjA0y CANARYtail1234==\",\"next\":\"keep\"}",
                "{\"k\":\"[PRIVATE KEY REDACTED]\",\"next\":\"keep\"}",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 OTHER=\"keep\"",
                "KEY=[PRIVATE KEY REDACTED] OTHER=\"keep\"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 OTHER='keep'",
                "KEY=[PRIVATE KEY REDACTED] OTHER='keep'",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 VAR=$HOME",
                "KEY=[PRIVATE KEY REDACTED] VAR=$HOME",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 FLAG=--verbose",
                "KEY=[PRIVATE KEY REDACTED] FLAG=--verbose",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj byJVSEDONUsSDDFRFIFIuZIxNfaaOEEL... KEEP",
                "[PRIVATE KEY REDACTED] KEEP",
            ),
            (
                "PRIVATE_KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nVersion: GnuPG v2\"\nKEEP=1",
                "PRIVATE_KEY=\"[PRIVATE KEY REDACTED]\"\nKEEP=1",
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\nTroubleshootingGuide2024",
                "x = \"[PRIVATE KEY REDACTED]\"; y = \"KEEP1\"\nTroubleshootingGuide2024",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 OTHER=\"\"",
                "KEY=[PRIVATE KEY REDACTED] OTHER=\"\"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 PATH=\"/usr/local/bin\"",
                "KEY=[PRIVATE KEY REDACTED] PATH=\"/usr/local/bin\"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 MSG=\"(ok)\"",
                "KEY=[PRIVATE KEY REDACTED] MSG=\"(ok)\"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 DATA='{\"a\":1}'",
                "KEY=[PRIVATE KEY REDACTED] DATA='{\"a\":1}'",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 FILE=.env",
                "KEY=[PRIVATE KEY REDACTED] FILE=.env",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 SEP=\",\"",
                "KEY=[PRIVATE KEY REDACTED] SEP=\",\"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 DELIM=\":\"",
                "KEY=[PRIVATE KEY REDACTED] DELIM=\":\"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 INDENT=\"  \"",
                "KEY=[PRIVATE KEY REDACTED] INDENT=\"  \"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 NL=\"\\n\"",
                "KEY=[PRIVATE KEY REDACTED] NL=\"\\n\"",
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 DIR=..",
                "KEY=[PRIVATE KEY REDACTED] DIR=..",
            ),
            (
                "curl -H \"X-Key: -----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==\" https://example.com",
                "curl -H \"X-Key: [PRIVATE KEY REDACTED]\" https://example.com",
            ),
            (
                "echo \"-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==\" | base64",
                "echo \"[PRIVATE KEY REDACTED]\" | base64",
            ),
            (
                "export KEY=\"-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==\" && deploy",
                "export KEY=\"[PRIVATE KEY REDACTED]\" && deploy",
            ),
            (
                "curl -H \"X-Key: -----BEGIN RSA PRIVATE KEY-----\\nCANARYab==\" https://example.com",
                "curl -H \"X-Key: [PRIVATE KEY REDACTED]\" https://example.com",
            ),
            (
                "echo '-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==' | base64",
                "echo '[PRIVATE KEY REDACTED]' | base64",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj Canaryabcdefghij... KEEP",
                "[PRIVATE KEY REDACTED] KEEP",
            ),
            // PEM parser code / JSON / prose mentioning BEGIN and END without key data must be preserved.
            (
                "{\"begin\":\"-----BEGIN PRIVATE KEY-----\",\"note\":\"important decision KEEP\",\"end\":\"-----END PRIVATE KEY-----\"}",
                "{\"begin\":\"[PRIVATE KEY REDACTED]\",\"note\":\"important decision KEEP\",\"end\":\"-----END PRIVATE KEY-----\"}",
            ),
            (
                "if line == \"-----BEGIN PRIVATE KEY-----\":\n    handle_begin()\nelif line == \"-----END PRIVATE KEY-----\":\n    handle_end()\n",
                "if line == \"[PRIVATE KEY REDACTED]\":\n    handle_begin()\nelif line == \"-----END PRIVATE KEY-----\":\n    handle_end()\n",
            ),
            (
                "let start = pem.find(\"-----BEGIN PRIVATE KEY-----\")?;\nlet important_logic = ParsePKCS1PrivateKey(start);\nlet end = pem.find(\"-----END PRIVATE KEY-----\")?;\nKEEP",
                "let start = pem.find(\"[PRIVATE KEY REDACTED]\")?;\nlet important_logic = ParsePKCS1PrivateKey(start);\nlet end = pem.find(\"-----END PRIVATE KEY-----\")?;\nKEEP",
            ),
            (
                "-----BEGIN PRIVATE KEY-----\nPATH=\"/usr/local/bin\"",
                "[PRIVATE KEY REDACTED]\nPATH=\"/usr/local/bin\"",
            ),
            (
                "-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj byJVSEDONUsSDDFRFIFIuZIxNfaaOEEL CANARY33333333333333333333333333",
                "[PRIVATE KEY REDACTED]",
            ),
        ] {
            assert_eq!(redact_secrets(input), expected, "space-flattened key: {input}");
        }
        // Complete PEMs with trailing inline comments/continuations/line-by-line wrappers and truncated prefixed/HTML PEMs.
        for input in [
            "-----BEGIN RSA PRIVATE KEY----- # prod\nMIIEpAIBAAKCAQEA7canary123456789+/abc\nZm9vYmFyYmF6cXV4\n-----END RSA PRIVATE KEY-----\nKEEP",
            "-----BEGIN RSA PRIVATE KEY----- # don't commit\nMIIEpAIBAAKCAQEA7canary123456789+/abc\nZm9vYmFyYmF6cXV4\n-----END RSA PRIVATE KEY-----\nKEEP",
            "-----BEGIN RSA PRIVATE KEY----- # \"prod\"\nMIIEpAIBAAKCAQEA7canary123456789+/abc\n-----END RSA PRIVATE KEY-----\nKEEP",
            "-----BEGIN RSA PRIVATE KEY----- productionsecret key\nMIIEpAIBAAKCAQEA7canary123456789+/abc\n-----END RSA PRIVATE KEY-----\nKEEP",
            "-----BEGIN RSA PRIVATE KEY----- # prod\n# rotated 2024\nMIIEpAIBAAKCAQEA7canary123456789+/abc\n-----END RSA PRIVATE KEY-----\nKEEP",
            "echo \"-----BEGIN RSA PRIVATE KEY-----\" > k\necho \"MIIEpAIBAAKCAQEA7canary123456789+/abc\" >> k\necho \"-----END RSA PRIVATE KEY-----\" >> k\nKEEP",
            "f.write(\"-----BEGIN RSA PRIVATE KEY-----\\n\")\nf.write(\"MIIEpAIBAAKCAQEA7canary123456789+/abc\\n\")\nf.write(\"-----END RSA PRIVATE KEY-----\\n\")\nKEEP",
            "ENV KEY=\"-----BEGIN RSA PRIVATE KEY-----\\\nMIIEpAIBAAKCAQEA7canary123456789+/abc\\\nZm9vYmFyYmF6cXV41234\\\n\"\nRUN echo KEEP",
            "  > -----BEGIN RSA PRIVATE KEY-----\n  > MIIEpAIBAAKCAQEA7canary123456789+/abc\n  > Zm9vYmFyYmF6cXV41234\nKEEP",
            "    # -----BEGIN RSA PRIVATE KEY-----\n    # MIIEpAIBAAKCAQEA7canary123456789+/abc\n    # Zm9vYmFyYmF6cXV41234\n    KEEP",
            " * -----BEGIN RSA PRIVATE KEY-----\n * MIIEpAIBAAKCAQEA7canary123456789+/abc\n * Zm9vYmFyYmF6cXV41234\n */\nKEEP",
            "  +-----BEGIN RSA PRIVATE KEY-----\n  +MIIEpAIBAAKCAQEA7canary123456789+/abc\n  +Zm9vYmFyYmF6cXV41234\nKEEP",
            "  L12: -----BEGIN RSA PRIVATE KEY-----\n  L13: MIIEpAIBAAKCAQEA7canary123456789+/abc\nKEEP",
            "  ------BEGIN RSA PRIVATE KEY-----\n  -MIIEpAIBAAKCAQEA7canary123456789+/abc\n  -Zm9vYmFyYmF6cXV41234\nKEEP",
            "> -----BEGIN PGP PRIVATE KEY BLOCK-----\n> Version: GnuPG v2\n>\n> lQOYBFCANARY1234567890abcdef\nKEEP",
            "+-----BEGIN PGP PRIVATE KEY BLOCK-----\n+Version: GnuPG v2\n+\n+lQOYBFCANARY1234567890abcdef\n KEEP",
            "------BEGIN PGP PRIVATE KEY BLOCK-----\n-Version: GnuPG v2\n-\n-lQOYBFCANARY1234567890abcdef\n KEEP",
            "# -----BEGIN PGP PRIVATE KEY BLOCK-----\n#\n# lQOYBFCANARY1234567890abcdef\nKEEP",
            "-----BEGIN RSA PRIVATE KEY-----<br><br>MIIEpAIBAAKCAQEA7canary123456789+/abc<br>KEEP",
            "-----BEGIN RSA PRIVATE KEY-----<br>Proc-Type: 4,ENCRYPTED<br>MIIEpAIBAAKCAQEA7canary123456789+/abc<br>KEEP",
            "-----BEGIN RSA PRIVATE KEY-----&#13;&#10;MIIEpAIBAAKCAQEA7canary123456789+/abc&#xa;KEEP",
            "-----BEGIN RSA PRIVATE KEY-----<br>\n<br>MIIEpAIBAAKCAQEA7canary123456789+/abc<br>KEEP",
            "-----BEGIN RSA PRIVATE KEY-----<br> <br>MIIEpAIBAAKCAQEA7canary123456789+/abc<br>KEEP",
            "-----BEGIN PGP PRIVATE KEY BLOCK-----<br>Version: GnuPG v2<br>\n<br>lQOYBFCANARY1234567890abcdef<br>KEEP",
            "-----BEGIN RSA PRIVATE KEY-----<br>MIIEpAIBAAKCAQEA7canary123456789+/abc<br>\n<br>Zm9vYmFyYmF6cXV4canary<br>KEEP",
            "L12: -----BEGIN PGP PRIVATE KEY BLOCK-----\nL13: Version: GnuPG v2\nL14:\nL15: lQOYBFCANARY1234567890abcdef\nKEEP",
            "[worker-1] -----BEGIN PGP PRIVATE KEY BLOCK-----\n[worker-1]\n[worker-1] lQOYBFCANARY1234567890abcdef\nKEEP",
            "s1> -----BEGIN RSA PRIVATE KEY-----\ns1>MIIEpAIBAAKCAQEA7canary123456789+/abc\nKEEP",
            "+-----BEGIN PGP PRIVATE KEY BLOCK-----\n+Version: GnuPG v2\n+ \n+lQOYBFCANARY1234567890abcdef\n KEEP",
            "> -----BEGIN PGP PRIVATE KEY BLOCK-----\n> Version: GnuPG v2\n>  \n> lQOYBFCANARY1234567890abcdef\nKEEP",
            "+-----BEGIN RSA PRIVATE KEY-----\n+ MIIEpAIBAAKCAQEA7canary123456789+/abc\n KEEP",
            "ENV KEY=\"-----BEGIN RSA PRIVATE KEY-----\\n\\\nMIIEpAIBAAKCAQEA7canary123456789+/abc\\n\\\nZm9vYmFyYmF6cXV4canary\\n\\\n\"\nRUN echo KEEP",
            "ENV KEY=\"-----BEGIN RSA PRIVATE KEY-----\\nMIIEpAIBAAKCAQEA7canary123456789+/abc\\n\\\nZm9vYmFyYmF6cXV4canary\\n\\\n\"\nRUN echo KEEP",
            "-----BEGIN RSA PRIVATE KEY----- # don't commit\nMIIEpAIBAAKCAQEA7canary123456789+/abc\nNext step",
            "KEY=\"-----BEGIN RSA PRIVATE KEY----- # don't commit\nMIIEpAIBAAKCAQEA7canary123456789+/abc\"\nKEEP",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111 byJVSEDONUsSDDFRFIFIuZIxNfaaOEEL...",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111 byJVSEDONUsSDDFRFIFIuZIxNfaaOEEL\n-----END PRIVATE KEY-----\"",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111 (prod)\"",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111 [truncated]\"",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nNext step (done)\"",
            "> -----BEGIN RSA PRIVATE KEY-----\n> MIIEpAIBAAKCAQEA7canary123456789+/abc\n> Zm9vYmFyYmF6cXV41234\nKEEP",
            "-------BEGIN RSA PRIVATE KEY-----\n-MIIEpAIBAAKCAQEA7canary123456789+/abc\n-Zm9vYmFyYmF6cXV41234\n KEEP",
            "+-----BEGIN RSA PRIVATE KEY-----\n+Proc-Type: 4,ENCRYPTED\n+MIIEpAIBAAKCAQEA7canary123456789+/abc\n KEEP",
            "keys/id_rsa:-----BEGIN RSA PRIVATE KEY-----\nkeys/id_rsa:MIIEpAIBAAKCAQEA7canary123456789+/abc\nKEEP",
            "L12: -----BEGIN RSA PRIVATE KEY-----\nL13: MIIEpAIBAAKCAQEA7canary123456789+/abc\nKEEP",
            "file-1------BEGIN RSA PRIVATE KEY-----\nfile-2-MIIEpAIBAAKCAQEA7canary123456789+/abc\nKEEP",
            "-----BEGIN RSA PRIVATE KEY-----<br>MIIEpAIBAAKCAQEA7canary123456789+/abc<br>Zm9vYmFyYmF6cXV41234<br>KEEP",
            "-----BEGIN RSA PRIVATE KEY-----&#10;MIIEpAIBAAKCAQEA7canary123456789+/abc&#10;KEEP",
            // Space-separated, unpadded short final lines, multi-header PGP blank lines, and nested JSON closes.
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY1111111111111111111111 CANARY22222222222222222222222222\\\"\",\"next\":\"keep\"}",
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY1111111111111111111111 CANARY22222222222222222222222222\\\"\"}",
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY1111111111111111111111 CANARY22222222222222222222222222\",\"next\":1}",
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY1111111111111111111111 note\\\"\",\"next\":\"keep\"}",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111 CANARY22222222222222222222222222",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111 CANARY22222222222222222222222222...",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARY22222222222222222222222222 CANARY33333333333333333333333333\n-----END PRIVATE KEY-----\"",
            "KEY='-----BEGIN PRIVATE KEY-----\\nComment: 'x'}; ok\nMIIECANARY1111111111111111111111 CANARY22222222222222222222222222'; echo don't",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARYab\"",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARYab",
            "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY1111111111111111111111\\nCANARYabcdef\",\"next\":\"keep\"}",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARY22222222222222222222222222\nNext step\"",
            "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: \"x\"}; ok\nVersion: GnuPG\n\nlQOYBFCANARY0123456789abcdef\nNext step\"",
            "{\"k\":\"KEY=\\\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\\\nComment: \\\"x\\\"}; ok\\n \\nlQOYBFCANARY0123456789abcdef\\nNext step\\\"\",\"next\":\"keep\"}",
        ] {
            let redacted = redact_secrets(input);
            assert!(
                !redacted.to_ascii_lowercase().contains("canary") && !redacted.contains("Zm9vYmFy"),
                "leaked body for {input:?} -> {redacted:?}"
            );
            if input.contains("KEEP") {
                assert!(redacted.contains("KEEP"), "lost KEEP for {input:?} -> {redacted:?}");
            }
            if input.contains("\"next\"") {
                assert!(redacted.contains("\"next\""), "lost next for {input:?} -> {redacted:?}");
            }
        }
        // Continuing newline before closing quote must redact full value up to closing quote (both LF and EOF).
        for tail in ["\n", ""] {
            let space_body = format!(
                "KEY=\"-----BEGIN RSA PRIVATE KEY----- Comment: work\\n\\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYMjPm7U1Sb5c2xF0KuzeQx9IpqN3dYmQHkFoTgL2lZr8bKfUo4WnZcEjA0y CANARYtail1234==\"; echo ok{tail}"
            );
            assert_eq!(redact_secrets(&space_body), format!("KEY=\"{PEM_MARKER}\"; echo ok{tail}"));
            let short_tail = format!(
                "KEY=\"-----BEGIN RSA PRIVATE KEY----- Proc-Type: 4,ENCRYPTED\\nDEK-Info: AES-128-CBC,ABCDEF0123456789\\n\\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj\\nCANARYshort more\"; echo ok{tail}"
            );
            assert_eq!(redact_secrets(&short_tail), format!("KEY=\"{PEM_MARKER}\"; echo ok{tail}"));
        }
        // Escaped-newline floods after clipped/soft-clipped headers stay linear and preserve tail.
        let nl_flood = "\\n".repeat(4000);
        assert_eq!(
            redact_secrets(&format!("echo \"{pgp} Comment: test\", \"{nl_flood}!\"")),
            format!("echo \"{PEM_MARKER}\", \"{nl_flood}!\"")
        );
        assert_eq!(
            redact_secrets(&format!("curl -d '{{\"k\": \"{pgp} Comment: end\\\\\", \"x\": \"{nl_flood}!\"}}'")),
            format!("curl -d '{{\"k\": \"{PEM_MARKER}\", \"x\": \"{nl_flood}!\"}}'")
        );
        assert_eq!(
            redact_secrets(&format!(
                "[\"-----BEGIN PRIVATE KEY-----\\n\", 'MIIE123456789012\\n']; {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"
            )),
            "[\"[PRIVATE KEY REDACTED]\\n\"]; {\"k\": \"[PRIVATE KEY REDACTED]\", \"next\": \"keep\"}"
        );
    }

    #[test]
    fn pgp_shell_quote_splices_preserve_body_boundaries() {
        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----";
        let body = "lQOYBFkeyfixture1234";
        for splice in [r"'\''", r#"'"'"'"#] {
            let comment = format!(r#"echo '{pgp}\nComment: Bob", "foo"{splice}s key\n\n{body}'"#);
            assert_eq!(redact_secrets(&comment), "echo '[PRIVATE KEY REDACTED]'");
            let sibling = format!(r#"curl -d '{{"key":"{pgp}\nComment: x","z":"it{splice}s"}}'"#);
            assert_eq!(
                redact_secrets(&sibling),
                format!(r#"curl -d '{{"key":"{PEM_MARKER}","z":"it{splice}s"}}'"#)
            );
            for sep in [" ", r"\n"] {
                let prior = format!(r#"curl -d '{{"a":"it{splice}s","key":"{pgp}{sep}Comment: test","next":"keep"}}'"#);
                assert_eq!(
                    redact_secrets(&prior),
                    format!(r#"curl -d '{{"a":"it{splice}s","key":"{PEM_MARKER}","next":"keep"}}'"#)
                );
            }
        }
    }

    #[test]
    fn pem_short_chunks_code_boundaries_and_multiline_quotes() {
        // Opus B1 + Gemini B2: split/short-chunk wrapped keys and JSON-escaped `\/` must redact through END.
        for input in [
            "K=\"-----BEGIN EC PRIVATE KEY-----\"\nK+=\"MHcCAQEEIIrYSSNQ\"\nK+=\"FaA2Hwf1duRSxKtL\"\nK+=\"YX5CB04fSeQ6tF1a\"\nK+=\"-----END EC PRIVATE KEY-----\"\nKEEP",
            "key = (\"-----BEGIN OPENSSH PRIVATE KEY-----\\n\"\n  \"b3BlbnNzaC1r\\n\"\n  \"ZXktdjEAAAAA\\n\"\n  \"BG5vbmUAAAAE\\n\"\n  \"-----END OPENSSH PRIVATE KEY-----\")",
            "echo \"-----BEGIN OPENSSH PRIVATE KEY-----\" > k\necho \"b3BlbnNzaC1rZXktdjEAAAA\" >> k\necho \"ABG5vbmUAAAAEbm9uZQAAAA\" >> k\necho \"-----END OPENSSH PRIVATE KEY-----\" >> k",
            "echo \"-----BEGIN PRIVATE KEY-----\" > k\necho \"MC4CAQAwBQYDK2VwBCIEI1234567\" >> k\necho \"890abcdefghijk+/\" >> k\necho \"-----END PRIVATE KEY-----\" >> k",
            "echo \"-----BEGIN OPENSSH PRIVATE KEY-----\" > k\necho \"b3BlbnNzaC1rZXktdjE\\/ABG5vbmUAAAAEbm9uZQAAAA\\/secretKeyBytes12345\" >> k\necho \"-----END OPENSSH PRIVATE KEY-----\" >> k",
            "f.write(\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\n\")\nf.write(\"lQOYBFCANARY1234567890abcde\\n\")\nf.write(\"=abcd\\n\")\nf.write(\"-----END PGP PRIVATE KEY BLOCK-----\\n\")",
            "K=\"-----BEGIN RSA PRIVATE KEY-----\"\nK+=\"MIIEpAIB\"\nK+=\"AAKCAQEA\"\nK+=\"7VJTUt9U\"\nK+=\"s8cKj123\"\nK+=\"-----END RSA PRIVATE KEY-----\"\nKEEP",
            "echo \"-----BEGIN PRIVATE KEY-----\" > k\necho \"MIGHAgEAMBMGByqGSM49AgEG\" >> k\necho \"-----END PRIVATE KEY-----\" >> k\nKEEP",
        ] {
            let out = redact_secrets(input);
            assert!(
                !out.contains("MHcCAQEE")
                    && !out.contains("b3BlbnNza")
                    && !out.contains("MC4CAQAw")
                    && !out.contains("MIGHAgEA")
                    && !out.contains("lQOYBFCANARY")
                    && !out.contains("7VJTUt9U")
                    && !out.contains("-----END "),
                "leaked key body for {input:?} -> {out:?}"
            );
            if input.contains("KEEP") {
                assert!(out.contains("KEEP"), "lost KEEP for {input:?} -> {out:?}");
            }
        }

        // Gemini B2 false positives: parser code, git SHAs, paths, and kwargs between BEGIN and END stay intact.
        for (input, keep) in [
            (
                "const beginMarker = \"-----BEGIN PRIVATE KEY-----\"\nfunc parsePKCS8PrivateKeyBlockVersion2(data []byte) ([]byte, error) {\n    return nil, nil\n}\nconst endMarker = \"-----END PRIVATE KEY-----\"",
                "parsePKCS8PrivateKeyBlockVersion2",
            ),
            (
                "const PEM_BEGIN: &str = \"-----BEGIN PRIVATE KEY-----\";\n// Fixed in commit 9ec0e3fcb57a0c07a8c66e429109ae13956e6d9a\nconst PEM_END: &str = \"-----END PRIVATE KEY-----\";",
                "9ec0e3fcb57a0c07a8c66e429109ae13956e6d9a",
            ),
            (
                "{\"begin\":\"-----BEGIN PRIVATE KEY-----\",\"doc_path\":\"/internal/security/docs/certificates/rotation\",\"note\":\"KEEP\",\"end\":\"-----END PRIVATE KEY-----\"}",
                "\"note\":\"KEEP\"",
            ),
            (
                "BEGIN = \"-----BEGIN PRIVATE KEY-----\"\nx = parse(pkcs1PrivateKey=data)\nEND = \"-----END PRIVATE KEY-----\"",
                "pkcs1PrivateKey=data",
            ),
            (
                "BEGIN = \"-----BEGIN PRIVATE KEY-----\"\nx = parse(pkcs1PrivateKey=\"foo\")\nEND = \"-----END PRIVATE KEY-----\"",
                "pkcs1PrivateKey=\"foo\"",
            ),
            (
                "BEGIN = \"-----BEGIN PRIVATE KEY-----\"\nx = parse(pkcs1PrivateKey=\"/etc/key\", pkcs8PrivateKey=\"$KEY\")\nEND = \"-----END PRIVATE KEY-----\"",
                "pkcs1PrivateKey=\"/etc/key\"",
            ),
            (
                "BEGIN = \"-----BEGIN PRIVATE KEY-----\"\nurl = \"/golang/go/blob/master/src/crypto/x509/pkcs8\"\nEND = \"-----END PRIVATE KEY-----\"",
                "/golang/go/blob/master/src/crypto/x509/pkcs8",
            ),
        ] {
            let out = redact_secrets(input);
            assert!(out.contains(keep), "over-redacted code/data {keep:?} in {input:?} -> {out:?}");
        }

        // Opus B2 + N3: short padded chunks before `...`, `..`, `` ` ``, `</td>`; keep `DIR=..` & `` FOO=`cmd` ``.
        assert_eq!(
            redact_secrets("-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==... KEEP"),
            "[PRIVATE KEY REDACTED] KEEP"
        );
        assert_eq!(
            redact_secrets("-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==.. KEEP"),
            "[PRIVATE KEY REDACTED].. KEEP"
        );
        assert_eq!(
            redact_secrets("`-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==` KEEP"),
            "`[PRIVATE KEY REDACTED]` KEEP"
        );
        assert_eq!(
            redact_secrets("<td>-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==</td>"),
            "<td>[PRIVATE KEY REDACTED]</td>"
        );
        assert_eq!(
            redact_secrets("KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 DIR=.. FOO=`whoami`"),
            "KEY=[PRIVATE KEY REDACTED] DIR=.. FOO=`whoami`"
        );

        // Gemini B3: multiline quoted strings redact padded tail; JSON-wrapped shell preserves `SEP=\"` and `PATH=\"`.
        assert_eq!(
            redact_secrets("export KEY=\"\n-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==\" && deploy"),
            "export KEY=\"\n[PRIVATE KEY REDACTED]\" && deploy"
        );
        assert_eq!(
            redact_secrets("export KEY=\"\n-----BEGIN RSA PRIVATE KEY-----\nCANARYab==\" && deploy"),
            "export KEY=\"\n[PRIVATE KEY REDACTED]\" && deploy"
        );
        assert_eq!(
            redact_secrets("key = \"\"\"\n-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==\"\"\""),
            "key = \"\"\"\n[PRIVATE KEY REDACTED]\"\"\""
        );
        assert_eq!(
            redact_secrets("export KEY='\n-----BEGIN RSA PRIVATE KEY----- MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYab==' && deploy"),
            "export KEY='\n[PRIVATE KEY REDACTED]' && deploy"
        );
        assert_eq!(
            redact_secrets(r#"{"cmd": "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 SEP=\",\" PATH=\"/usr/bin\""}"#),
            r#"{"cmd": "KEY=[PRIVATE KEY REDACTED] SEP=\",\" PATH=\"/usr/bin\""}"#
        );
        assert_eq!(
            redact_secrets(r#"{"cmd": "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 PATH=\"/usr/bin\""}"#),
            r#"{"cmd": "KEY=[PRIVATE KEY REDACTED] PATH=\"/usr/bin\""}"#
        );

        // Gemini B4: space-only digit-prefix blank line + unprefixed KEEP after blank prefixed line.
        assert_eq!(
            redact_secrets("L12 -----BEGIN PGP PRIVATE KEY BLOCK-----\nL13 Version: GnuPG v2\nL14\nL15 lQOYBFCANARY1234567890abcdef\nKEEP"),
            "L12 [PRIVATE KEY REDACTED]\nKEEP"
        );
        for (input, expected) in [
            (
                "> -----BEGIN RSA PRIVATE KEY-----\n> MIIEpAIBAAKCAQEA7canary123456789+/abc\n>\nKEEP",
                "> [PRIVATE KEY REDACTED]\n>\nKEEP",
            ),
            (
                "+-----BEGIN RSA PRIVATE KEY-----\n+MIIEpAIBAAKCAQEA7canary123456789+/abc\n+\nKEEP",
                "+[PRIVATE KEY REDACTED]\n+\nKEEP",
            ),
            (
                "[worker-1] -----BEGIN RSA PRIVATE KEY-----\n[worker-1] MIIEpAIBAAKCAQEA7canary123456789+/abc\n[worker-1]\nKEEP",
                "[worker-1] [PRIVATE KEY REDACTED]\n[worker-1]\nKEEP",
            ),
        ] {
            assert_eq!(redact_secrets(input), expected);
        }

        // Gemini B5: JSON-escaped `\n` after inline comment redacts body; unquoted prose + next-line identifier stays intact.
        assert_eq!(
            redact_secrets(r#"{"k": "-----BEGIN RSA PRIVATE KEY----- # don't commit\nMIIEpAIBAAKCAQEA7canary123456789+/abc"}"#),
            r#"{"k": "[PRIVATE KEY REDACTED]"}"#
        );
        assert_eq!(
            redact_secrets("The header -----BEGIN PRIVATE KEY----- has label \"PRIVATE KEY\"\nAuthenticationService.verify(key)"),
            "The header [PRIVATE KEY REDACTED] has label \"PRIVATE KEY\"\nAuthenticationService.verify(key)"
        );
        assert_eq!(
            redact_secrets("We look for -----BEGIN PRIVATE KEY----- in the PEM file:\nParsePKCS8PrivateKey(buf)"),
            "We look for [PRIVATE KEY REDACTED] in the PEM file:\nParsePKCS8PrivateKey(buf)"
        );
        assert_eq!(
            redact_secrets("The header -----BEGIN PRIVATE KEY----- matches \"-----END PRIVATE KEY-----\" on the end:\n-----END PRIVATE KEY-----"),
            "The header [PRIVATE KEY REDACTED] matches \"-----END PRIVATE KEY-----\" on the end:\n-----END PRIVATE KEY-----"
        );

        // Gemini B1: repeated `" + "` / `' + '` joins after inline comment stay linear and preserve tail.
        let join_flood = format!(
            "echo \"-----BEGIN PGP PRIVATE KEY BLOCK----- Comment: \"{}end\"",
            "\" + \"".repeat(2000)
        );
        assert!(redact_secrets(&join_flood).ends_with("end\""));
    }

    #[test]
    fn pem_truncated_prefixes_interruptions_and_narrow_quotes() {
        // Gemini B2: narrower outer `"` closes inner `\"` in `is_pad_terminator` and inline-comment scan.
        assert_eq!(
            redact_secrets(r#"{"cmd": "KEY=\"-----BEGIN PRIVATE KEY----- MIIE1234567890123456 CANARYab=="}"#),
            r#"{"cmd": "KEY=\"[PRIVATE KEY REDACTED]"}"#
        );
        assert_eq!(
            redact_secrets(r#"{"a": "{\"begin\": \"-----BEGIN PRIVATE KEY----- # comment", "b": "x\nMIIEpAIBAAKCAQEA7canary123456789+/abc"}"#),
            r#"{"a": "{\"begin\": \"[PRIVATE KEY REDACTED] # comment", "b": "x\nMIIEpAIBAAKCAQEA7canary123456789+/abc"}"#
        );
        // Gemini N2 + N3: shell backtick/redirect edge cases and prose `Loading...` stay intact.
        assert_eq!(
            redact_secrets("KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 FOO=`/bin/ls` BAR=`$CMD` VAR=</dev/null"),
            "KEY=[PRIVATE KEY REDACTED] FOO=`/bin/ls` BAR=`$CMD` VAR=</dev/null"
        );
        assert_eq!(
            redact_secrets("-----BEGIN PRIVATE KEY-----\nMIIEpAIBAAKCAQEA7canary123456789+/abc\nLoading... done"),
            "[PRIVATE KEY REDACTED]\nLoading... done"
        );

        // Gemini B3: lowercase single-slash relative paths between BEGIN and END stay intact.
        for (input, keep) in [
            (
                "const pemBegin = \"-----BEGIN PRIVATE KEY-----\"\n// Uses encoding/pem, crypto/x509, and crypto/ecdsa\nconst pemEnd = \"-----END PRIVATE KEY-----\"",
                "encoding/pem",
            ),
            (
                "const pemBegin = \"-----BEGIN PRIVATE KEY-----\"\n// See documentation/privatekeymanagement\nconst pemEnd = \"-----END PRIVATE KEY-----\"",
                "documentation/privatekeymanagement",
            ),
            (
                "const pemBegin = \"-----BEGIN PRIVATE KEY-----\"\n// See security/certificates and internal/cryptography\nconst pemEnd = \"-----END PRIVATE KEY-----\"",
                "internal/cryptography",
            ),
        ] {
            let out = redact_secrets(input);
            assert!(out.contains(keep), "over-redacted relative path {keep:?} -> {out:?}");
        }

        // Opus B2 + N3: truncated keys behind digit-leading log prefixes (`12:00:01 INFO `, `12 INFO `, syslog, `cat -n`).
        let a = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7aBcDeFgHiJkL";
        let b = "1CcD9IAx2y/P/PwZtCjiN81ojDf2kBGNeOSDaMqF2fxYrd+YwkCxrWdFHeuekMBw";
        let c = "Zm9vYmFyYmF6cXV4MTIzNDU2Nzg5MGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6";
        for input in [
            format!("12:00:01 INFO -----BEGIN PRIVATE KEY-----\n12:00:01 INFO {a}\n12:00:02 INFO {c}\nKEEP"),
            format!("12 INFO -----BEGIN PRIVATE KEY-----\n13 INFO {a}\n14 INFO {c}\nKEEP"),
            format!("Dec 12 10:00:01 host app[123]: -----BEGIN PRIVATE KEY-----\nDec 12 10:00:02 host app[123]: {a}\nDec 12 10:00:03 host app[123]: {c}\nKEEP"),
            format!("     1\t-----BEGIN PRIVATE KEY-----\n     2\t{a}\n    12\t{b}\n    13\t{c}\nKEEP"),
        ] {
            let out = redact_secrets(&input);
            assert!(
                !out.contains("MIIEvQIB") && !out.contains("1CcD9IAx") && !out.contains("Zm9vYmFy"),
                "leaked prefixed truncated body for {input:?} -> {out:?}"
            );
            assert!(out.contains("KEEP"), "lost KEEP for {input:?} -> {out:?}");
        }

        // Opus B3: mid-body interruptions (short line, elision marker, comment, prefixed elision),
        // 10-char re-wrapped body, and wrapped truncated `K+=` / `echo >>` without END.
        for input in [
            format!("-----BEGIN PRIVATE KEY-----\n{a}\n{b}\nabc\n{c}\n{b}"),
            format!("-----BEGIN PRIVATE KEY-----\n{a}\n... [1200 characters truncated] ...\n{c}\n{b}"),
            format!("[12:00:01] -----BEGIN PRIVATE KEY-----\n[12:00:01] {a}\n[12:00:02] ... [1200 characters truncated] ...\n[12:00:03] {c}\nKEEP"),
            format!("web-1  | -----BEGIN PRIVATE KEY-----\nweb-1  | {a}\n... [1200 characters truncated] ...\nweb-1  | {c}\nKEEP"),
            format!("-----BEGIN PRIVATE KEY-----\n{a}\n# rotated\n{c}\n{b}\n"),
            "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC\n1rZXktdjEA\nAAAABG5vbm\nUAAAAEbm9u\nZQAAAAAAAA\nABAAAAMwAA\nAAtzc2gtZW\nKEEP".to_string(),
            format!("K=\"-----BEGIN PRIVATE KEY-----\"\nK+=\"{a}\"\nK+=\"{c}\"\nKEEP"),
            format!("echo \"-----BEGIN PRIVATE KEY-----\" > k\necho \"{a}\" >> k\necho \"{c}\" >> k\nKEEP"),
        ] {
            let out = redact_secrets(&input);
            assert!(
                !out.contains("MIIEvQIB") && !out.contains("Zm9vYmFy") && !out.contains("ZQAAAAAAAA") && !out.contains("AAtzc2gtZW"),
                "leaked interrupted/rewrapped/wrapped body for {input:?} -> {out:?}"
            );
            if input.contains("KEEP") {
                assert!(out.contains("KEEP"), "lost KEEP for {input:?} -> {out:?}");
            }
        }

        // Opus B1 + Gemini B1: same-line quotes before BEGIN stay O(N) and Cow::Borrowed on public certs.
        let cert_flood = "\"a\" -----BEGIN CERTIFICATE----- ".repeat(500);
        assert!(matches!(redact_secrets(&cert_flood), Cow::Borrowed(_)));
    }
}
