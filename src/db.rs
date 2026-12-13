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

fn is_contraction_apostrophe(slice: &[u8], qpos: usize) -> bool {
    if qpos == 0 || !slice[qpos - 1].is_ascii_alphabetic() {
        return false;
    }
    let prev2 = qpos.checked_sub(2).map(|k| slice[k]);
    let prev3 = qpos.checked_sub(3).map(|k| slice[k]);
    let a = slice[qpos - 1].to_ascii_lowercase();
    let is_lit_prefix = if prev2.is_none_or(|c| !is_word_byte(c)) {
        matches!(a, b'b' | b'r' | b'f' | b'u' | b'e' | b'n' | b'x')
    } else if prev3.is_none_or(|c| !is_word_byte(c)) {
        matches!(
            [prev2.unwrap().to_ascii_lowercase(), a],
            [b'r', b'b'] | [b'b', b'r'] | [b'r', b'f'] | [b'f', b'r']
        )
    } else {
        false
    };
    let after = &slice[qpos + 1..];
    let sfx_ok = matches!(
        after.first().map(u8::to_ascii_lowercase),
        Some(b's' | b't' | b'm' | b'd') if after.get(1).is_none_or(|&c| !is_word_byte(c))
    ) || matches!(
        after.get(..2).map(|p| [p[0].to_ascii_lowercase(), p[1].to_ascii_lowercase()]),
        Some([b'v', b'e'] | [b'r', b'e'] | [b'l', b'l'])
            if after.get(2).is_none_or(|&c| !is_word_byte(c))
    );
    !is_lit_prefix && sfx_ok
}

fn is_non_quote_apostrophe(line: &[u8], qpos: usize, opening: bool) -> bool {
    if is_contraction_apostrophe(line, qpos) {
        return true;
    }
    let after = &line[qpos + 1..];
    let id_len = after
        .iter()
        .take_while(|&&b| b.is_ascii_alphanumeric() || b == b'_')
        .count();
    if id_len > 0 && after.get(id_len) != Some(&b'\'') {
        let prev = qpos.checked_sub(1).map(|k| line[k]);
        if matches!(prev, Some(b'&' | b'<'))
            || (prev.is_some_and(horizontal) && line[..qpos].trim_ascii_end().ends_with(b"mut"))
        {
            return true;
        }
    }
    opening
        && qpos >= 2
        && line[qpos - 1].eq_ignore_ascii_case(&b's')
        && line[qpos - 2].is_ascii_alphabetic()
        && after.first().is_none_or(|&b| !is_word_byte(b))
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
                let apostrophe = q == b'\'' && slashes == 0 && is_contraction_apostrophe(slice, qpos);
                if apostrophe && (self.top == 0 || self.stack[self.top - 1].0 != b'\'') {
                    i = qpos + 1;
                    continue;
                }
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

    fn from_open(open: Option<(u8, usize, bool, bool)>) -> Self {
        let mut qs = Self::default();
        if let Some((q, w, json, _)) = open {
            qs.stack[0] = (q, w, json);
            qs.top = 1;
        }
        qs
    }

    fn closes_any(
        &self,
        s: &[u8],
        b: u8,
        width: usize,
        next: usize,
        multiline: Option<(u8, usize)>,
        allow_space: bool,
    ) -> bool {
        if !matches!(b, b'"' | b'\'') {
            return false;
        }
        if self.top == 0 {
            return multiline.is_some_and(|(oq, ow)| b == oq && width == ow);
        }
        let inner = self.stack[self.top - 1];
        if b == inner.0
            && (width == inner.1 || (inner.0 == b'"' && width < inner.1 && closes_literal(s, next)))
        {
            return true;
        }
        if !self.stack[..self.top - 1].iter().any(|&(sq, _, _)| sq == b) {
            return false;
        }
        let after_ws = scan(s, next, horizontal);
        let outer_close = closes_literal(s, next)
            || match next_unescaped_byte(s, next) {
                None | Some((b'\n' | b'\r', _)) => true,
                Some((c, _)) if allow_space && horizontal(c) => true,
                _ => matches!(
                    next_unescaped_byte(s, after_ws),
                    None | Some((b'\n' | b'\r' | b'|' | b'&' | b'>' | b'<', _))
                ),
            };
        self.stack[..self.top - 1].iter().any(|&(sq, sw, _)| {
            b == sq
                && ((width == sw && outer_close)
                    || (sq == b'"' && width < sw && closes_literal(s, next)))
        })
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

fn is_closing_delim(s: &[u8], pos: usize) -> bool {
    match next_unescaped_byte(s, pos) {
        Some((b';' | b',' | b')' | b'}' | b']', _)) => true,
        Some((b'`', np)) => s
            .get(np)
            .is_none_or(|&c| !is_word_byte(c) && !matches!(c, b'/' | b'$' | b'(')),
        Some((b'<', np)) => next_unescaped_byte(s, np).is_some_and(|(sl, after_sl)| {
            sl == b'/' && {
                let tag = scan(s, after_sl, |c| {
                    c.is_ascii_alphanumeric() || matches!(c, b':' | b'_' | b'.' | b'-')
                });
                let ws = scan(s, tag, |c| c.is_ascii_whitespace());
                let close = match next_unescaped_byte(s, ws) {
                    Some((b'/', after_s)) => after_s,
                    _ => ws,
                };
                next_unescaped_byte(s, close).is_some_and(|(gt, _)| gt == b'>')
            }
        }),
        _ => false,
    }
}

fn is_pad_terminator(
    s: &[u8],
    p: usize,
    pad_len: usize,
    quotes: &QuoteState,
    multiline: Option<(u8, usize)>,
) -> bool {
    if s[p..].starts_with(b"...")
        || s[p..].starts_with("…".as_bytes())
        || skip_html_break(s, p).is_some()
        || is_closing_delim(s, p)
    {
        return true;
    }
    match next_unescaped_byte(s, p) {
        None => true,
        Some((b, np)) => {
            horizontal(b)
                || matches!(b, b'\n' | b'\r')
                || (b == b'.'
                    && (next_unescaped_byte(s, np)
                        .is_none_or(|(c, _)| !is_word_byte(c) && c != b'/' && c != b'.')
                        || (pad_len == 2
                            && s.get(np) == Some(&b'.')
                            && s.get(np + 1)
                                .is_none_or(|&c| !is_word_byte(c) && c != b'/' && c != b'.'))))
                || (quotes.closes_any(s, b, np - p, np, multiline, true)
                    && s.get(np).is_none_or(|&c| !is_word_byte(c)))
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
    quotes: &QuoteState,
    multiline: Option<(u8, usize)>,
) -> bool {
    if pem_continuation(s, pos).1 {
        return true;
    }
    let d = scan(s, pos, base64_byte);
    let p = scan(s, d, |b| b == b'=');
    if d == pos || p - d > 2 {
        return false;
    }
    if p > d && d - pos >= 2 && is_pad_terminator(s, p, p - d, quotes, multiline) {
        return true;
    }
    if d - pos >= 16 && (s[p..].starts_with(b"...") || s[p..].starts_with("…".as_bytes())) {
        return true;
    }
    if p == d && is_all_alpha_key(&s[pos..d]) {
        return true;
    }
    if prev_strong && p == d {
        let after_p = scan(s, p, horizontal);
        let delim_after_p = is_closing_delim(s, after_p)
            || matches!(
                next_unescaped_byte(s, after_p).map(|(b, _)| b),
                None | Some(b'"' | b'\'' | b'\n' | b'\r')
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
            let open_quotes = QuoteState::from_open(open);
            if strong && non_hex {
                while end > pad && is_space_b64_chunk(s, end, true, &open_quotes, None) {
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
                    } else if !ambiguous_py && clipped.is_none() {
                        let after = scan(s, next, horizontal);
                        if s[after..].starts_with(b"&&")
                            || s[after..].starts_with(b"||")
                            || matches!(s.get(after), Some(b'|' | b'>'))
                            || (s.get(after) == Some(&b'<')
                                && next_unescaped_byte(s, after + 1)
                                    .is_some_and(|(ch, _)| matches!(ch, b' ' | b'\t' | b'/')))
                        {
                            clipped = Some(end);
                            no_cont_until = [0; 2];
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
            let p0 = pi;
            while pi < pfx.len() && pfx[pi].is_ascii_digit() {
                pi += 1;
            }
            let max_digits = (pi - p0 + 1).max(9);
            let d0 = ri;
            while ri < rest.len() && rest[ri].is_ascii_digit() {
                ri += 1;
            }
            if !(1..=max_digits).contains(&(ri - d0)) {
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
            let looks_path = (starts_slash
                && (tok.slash_count >= 2 || !tok.has_upper2 || !tok.has_digit))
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
// for truncated keys that lack `-----END`. Returns `(kind, tok_end, tok_len, stop_after)`:
// kind 0 = non-key, 1 = pending header/empty quote, 2 = short quoted chunk, 3 = strong body line,
// 4 = hard structural boundary (PEM_BEGIN, unmatched structural closer, or sibling `:` property).
fn classify_wrapped_line(
    s: &[u8],
    line_start: usize,
    line_end: usize,
    saw_body: bool,
    prev_len: usize,
    has_bracket_prefix: bool,
    short_state: &mut (usize, usize),
) -> (u8, usize, usize, bool) {
    let line = &s[line_start..line_end];
    let trimmed = line.trim_ascii();
    if line.windows(PEM_BEGIN.len()).any(|w| w == PEM_BEGIN)
        || trimmed.starts_with(b"}")
        || trimmed.starts_with(b"]")
    {
        return (4, line_start, 0, true);
    }
    let mut j = line_start;
    let mut best_kind = 0u8;
    let mut best_end = line_start;
    let mut best_len = 0usize;
    let mut tok = PemTok::default();
    let mut prev_byte = None::<u8>;
    let mut header_end: Option<usize> = None;
    let mut in_armor_quote: Option<(u8, usize)> = None;
    let mut plain_quote: Option<(u8, usize)> = None;
    let (mut brace, mut bracket) = (0usize, 0usize);
    let (mut q_brace, mut q_bracket) = (0usize, 0usize);
    let mut quoted_closer: Option<(u8, usize, usize, bool)> = None;

    while j < line_end {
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
        if matches!(c, b'"' | b'\'') && next <= line_end {
            let w = if s[next - 1] == c { escape_width(next - j) } else { next - j };
            if let Some((aq, aw)) = in_armor_quote {
                if c == aq && w == aw {
                    in_armor_quote = None;
                    header_end = Some(next);
                }
                tok = PemTok::default();
                prev_byte = Some(c);
                j = next;
                continue;
            }
            // Never cross into a sibling JSON/YAML property (`"key": "..."`, `\"key\":`, or `key: "..."`).
            let colon_after = next < line_end && {
                let after_ws = scan(s, next, horizontal);
                after_ws < line_end
                    && next_unescaped_byte(s, after_ws).is_some_and(|(ch, _)| ch == b':')
            };
            if s[line_start..j].trim_ascii_end().ends_with(b":") || colon_after {
                return if best_kind > 0 {
                    (best_kind, best_end, best_len, true)
                } else {
                    (4, line_start, 0, true)
                };
            }
            if next < line_end {
                if armor_header(&s[next..line_end]) {
                    in_armor_quote = Some((c, w));
                    tok = PemTok::default();
                    prev_byte = Some(c);
                    j = next;
                    continue;
                }
                let mut ws = next;
                let mut saw_nl = false;
                while ws < line_end {
                    match next_unescaped_byte(s, ws) {
                        Some((b, nb)) if nb <= line_end && b.is_ascii_whitespace() => {
                            saw_nl |= matches!(b, b'\n' | b'\r');
                            ws = nb;
                        }
                        _ => break,
                    }
                }
                if (ws == next || saw_nl) && ws < line_end {
                    if let Some((q2, q2_next)) = next_unescaped_byte(s, ws) {
                        let w2 = if s[q2_next - 1] == q2 {
                            escape_width(q2_next - ws)
                        } else {
                            q2_next - ws
                        };
                        if q2 == c && w2 == w && q2_next <= line_end {
                            header_end = Some(q2_next);
                        }
                    }
                }
            }
            let skip_apos = c == b'\''
                && w == 1
                && is_non_quote_apostrophe(line, j - line_start, plain_quote.is_none());
            if !skip_apos {
                match plain_quote {
                    Some((pq, pw)) if c == pq && w == pw => {
                        plain_quote = None;
                        quoted_closer = None;
                    }
                    None => {
                        plain_quote = Some((c, w));
                        if c == b'\'' {
                            q_brace = brace;
                            q_bracket = bracket;
                            quoted_closer = None;
                        }
                    }
                    _ => {}
                }
            }
        }
        if in_armor_quote.is_some() {
            tok = PemTok::default();
            prev_byte = Some(c);
            j = next;
            continue;
        }
        if plain_quote.is_none() {
            match c {
                b'{' => brace += 1,
                b'}' if brace > 0 => brace -= 1,
                b'[' => bracket += 1,
                b']' if bracket > 0 => bracket -= 1,
                b'}' | b']' => {
                    if best_kind > 0 {
                        return (best_kind, best_end, best_len, true);
                    }
                    if header_end.is_some() {
                        return (1, line_end, 0, true);
                    }
                    let is_prefix = c == b']'
                        && (prev_byte == Some(0x1b) || {
                            let pre = s[line_start..j].trim_ascii_start();
                            !pre.is_empty()
                                && ((pre.len() >= 2
                                    && pre.ends_with(b"%")
                                    && pre[..pre.len() - 1].iter().all(u8::is_ascii_digit))
                                    || (has_bracket_prefix
                                        && !pre.iter().any(|b| {
                                            b.is_ascii_whitespace()
                                                || matches!(b, b'"' | b'\'' | b'(' | b'[' | b'{' | b']')
                                        })))
                        });
                    if !is_prefix {
                        return (4, line_start, 0, true);
                    }
                }
                _ => {}
            }
        } else if plain_quote.is_some_and(|(pq, _)| pq == b'\'') {
            match c {
                b'{' => q_brace += 1,
                b'}' if q_brace > 0 => q_brace -= 1,
                b'[' => q_bracket += 1,
                b']' if q_bracket > 0 => q_bracket -= 1,
                b'}' | b']' => {
                    quoted_closer.get_or_insert((best_kind, best_end, best_len, header_end.is_some()));
                }
                _ => {}
            }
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
            let has_body = saw_body || best_kind == 3;
            let eff_prev_len = if best_len > 0 { best_len } else { prev_len };
            let starts_slash = tok.prefix[0] == b'/';
            let looks_path = !(has_body
                && (pad_len > 0
                    || (tok.has_plus && (tok.has_upper || tok.has_digit))
                    || (eff_prev_len >= 16 && tok.len == eff_prev_len)))
                && ((starts_slash && (tok.slash_count >= 2 || !tok.has_upper2 || !tok.has_digit))
                    || (tok.slash_count > 0 && !tok.has_upper && !tok.has_plus)
                    || (tok.slash_count >= 2 && !tok.has_upper2 && !tok.has_plus));
            let after_word = after.is_some_and(|b| base64_byte(b) || b == b'_' || b == b'-');
            let quote_pad_ok = !matches!(after, Some(b'"' | b'\''))
                || after_next >= line_end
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
                        && has_sym
                        && (tok.len >= 32
                            || (tok.len >= 24 && (tok.has_plus || tok.slash_count > 0 || tok.has_upper2)))
                        && ((tok.has_upper && tok.has_lower) || tok.has_plus || tok.slash_count > 0))
                    || (has_body
                        && tok.non_hex
                        && tok.len >= 16
                        && (has_sym || (tok.has_upper2 && tok.has_lower)))
                    || (has_body && pad_len > 0 && tok.len >= 4)
                    || (has_body && eff_prev_len >= 8 && tok.len == eff_prev_len);
                let short_q = tok.non_hex
                    && tok.len >= 8
                    && ((has_sym && (tok.has_upper || tok.has_lower)) || (tok.has_upper2 && tok.has_lower));
                let kind = if strong || (has_body && short_q) {
                    3
                } else if short_q {
                    short_state.0 += 1;
                    short_state.1 += tok.len;
                    if short_state.0 >= 2 && short_state.1 >= 24 {
                        3
                    } else {
                        2
                    }
                } else {
                    0
                };
                if kind > 0 && kind >= best_kind {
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
    if plain_quote.is_some_and(|(pq, _)| pq == b'\'') {
        if let Some((bk, be, bl, had_hdr)) = quoted_closer {
            return if bk > 0 {
                (bk, be, bl, true)
            } else if had_hdr {
                (1, line_end, 0, true)
            } else {
                (4, line_start, 0, true)
            };
        }
    }
    if best_kind > 0 {
        return (best_kind, best_end, best_len, false);
    }
    if header_end.is_some() || in_armor_quote.is_some() {
        return (1, line_end, 0, false);
    }
    let yaml_list_key = !armor_header(trimmed) && {
        let k = trimmed
            .iter()
            .take_while(|&&c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
            .count();
        k > 0
            && trimmed.get(k) == Some(&b':')
            && {
                let rest = trimmed[k + 1..].trim_ascii_start();
                rest.is_empty() || rest.starts_with(b"#")
            }
            && {
                let nxt = scan(s, line_end, |b| b.is_ascii_whitespace());
                s[nxt..].starts_with(b"- ")
            }
    };
    if yaml_list_key {
        (4, line_start, 0, true)
    } else {
        (0, line_start, 0, false)
    }
}

fn next_wrapped_line(
    s: &[u8],
    mut pos: usize,
    nl_depth: usize,
    outer: &[(u8, usize, bool)],
) -> Option<(usize, usize, usize, bool)> {
    if nl_depth == 0 {
        while pos < s.len() && matches!(s[pos], b'\n' | b'\r') {
            pos += 1;
        }
        if pos >= s.len() {
            return None;
        }
        let line_end = s[pos..]
            .iter()
            .position(|&b| matches!(b, b'\n' | b'\r'))
            .map_or(s.len(), |n| pos + n);
        return Some((pos, line_end, line_end, false));
    }
    if outer.is_empty() {
        return None;
    }
    while pos < s.len() {
        if matches!(s[pos], b'\n' | b'\r') {
            return None;
        }
        if s[pos] == b'\\' {
            let slashes = s[pos..].iter().take_while(|&&b| b == b'\\').count();
            if s.get(pos + slashes).is_some_and(|&c| matches!(c, b'n' | b'r'))
                && escape_width(slashes) == nl_depth
            {
                pos += slashes + 1;
                continue;
            }
        }
        break;
    }
    if pos >= s.len() {
        return None;
    }
    let line_start = pos;
    let mut p = pos;
    while p < s.len() {
        if matches!(s[p], b'\n' | b'\r') {
            return Some((line_start, p, s.len(), true));
        }
        if s[p] == b'\\' {
            let slashes = s[p..].iter().take_while(|&&b| b == b'\\').count();
            match s.get(p + slashes) {
                Some(&(b'n' | b'r')) if escape_width(slashes) == nl_depth => {
                    return Some((line_start, p + slashes - nl_depth, p + slashes + 1, false));
                }
                Some(&(b'n' | b'r')) if escape_width(slashes) < nl_depth => {
                    return Some((line_start, p + slashes - escape_width(slashes), s.len(), true));
                }
                Some(&q)
                    if outer
                        .iter()
                        .any(|&(oq, ow, _)| q == oq && escape_width(slashes + 1) <= ow) =>
                {
                    let q_start = p + slashes + 1 - escape_width(slashes + 1);
                    return Some((line_start, q_start, s.len(), true));
                }
                Some(_) => {
                    p += slashes + 1;
                    continue;
                }
                None => {
                    p += slashes;
                    break;
                }
            }
        }
        if outer.iter().any(|&(oq, ow, _)| s[p] == oq && ow == 1) {
            return Some((line_start, p, s.len(), true));
        }
        p += 1;
    }
    Some((line_start, p, p, true))
}

fn extend_wrapped_truncated_pem(
    bytes: &[u8],
    base: usize,
    partial: usize,
    quote_state: &QuoteState,
) -> usize {
    let s = &bytes[base..];
    let outer_idx = quote_state.stack[..quote_state.top]
        .iter()
        .enumerate()
        .rev()
        .find_map(|(idx, &(_, _, json))| (json || idx + 1 < quote_state.top).then_some(idx));
    let outer = outer_idx.map_or(&[][..], |idx| &quote_state.stack[..=idx]);
    let outer_w = outer.last().map(|&(_, w, _)| w);
    let mut nl_info = None::<(usize, usize)>;
    let (mut brace, mut bracket) = (0usize, 0usize);
    let mut k = 0usize;
    let limit = s.len().min(partial + 128);
    while partial + k < limit {
        let idx = partial + k;
        if s[idx..].starts_with(PEM_BEGIN) {
            return partial;
        }
        if matches!(s[idx], b'\n' | b'\r') {
            nl_info = Some((k, 0));
            break;
        }
        if let Some(ow) = outer_w {
            if s[idx] == b'\\' {
                let slashes = s[idx..].iter().take_while(|&&b| b == b'\\').count();
                match s.get(idx + slashes) {
                    Some(&(b'n' | b'r')) if escape_width(slashes) == ow => {
                        nl_info = Some((k + slashes - ow, ow));
                        break;
                    }
                    Some(&(b'n' | b'r')) if escape_width(slashes) < ow => return partial,
                    Some(&q)
                        if outer
                            .iter()
                            .any(|&(oq, fw, _)| q == oq && escape_width(slashes + 1) <= fw) =>
                    {
                        return partial;
                    }
                    Some(_) => {
                        k += slashes + 1;
                        continue;
                    }
                    None => break,
                }
            }
            if outer.iter().any(|&(oq, fw, _)| s[idx] == oq && fw == 1) {
                return partial;
            }
        }
        match s[idx] {
            b'{' => brace += 1,
            b'}' if brace > 0 => brace -= 1,
            b'[' => bracket += 1,
            b']' if bracket > 0 => bracket -= 1,
            b',' | b'}' | b']' => return partial,
            b';' => {
                let mut q = idx + 1;
                while q < limit && horizontal(s[q]) {
                    q += 1;
                }
                let ok_end = q < s.len()
                    && (matches!(s[q], b'\n' | b'\r')
                        || outer_w.is_some_and(|ow| {
                            outer.iter().any(|&(oq, fw, _)| s[q] == oq && fw == 1)
                                || (s[q] == b'\\' && {
                                    let sl = s[q..].iter().take_while(|&&b| b == b'\\').count();
                                    match s.get(q + sl) {
                                        Some(&(b'n' | b'r')) => escape_width(sl) <= ow,
                                        Some(&ch) => outer
                                            .iter()
                                            .any(|&(oq, fw, _)| ch == oq && escape_width(sl + 1) <= fw),
                                        None => false,
                                    }
                                })
                        }));
                if !ok_end {
                    return partial;
                }
            }
            _ => {}
        }
        k += 1;
    }
    let Some((nl_rel, nl_depth)) = nl_info else {
        return partial;
    };
    let win_start = base.saturating_sub(128);
    let win = &bytes[win_start..base];
    let mut line_off = win
        .iter()
        .rposition(|&b| matches!(b, b'\n' | b'\r'))
        .map_or(0, |n| n + 1);
    if nl_depth > 0 && !outer.is_empty() {
        let mut p = line_off;
        while p < win.len() {
            if win[p] == b'\\' {
                let sl = win[p..].iter().take_while(|&&b| b == b'\\').count();
                match win.get(p + sl) {
                    Some(&(b'n' | b'r')) if escape_width(sl) <= nl_depth => {
                        line_off = p + sl + 1;
                        p = line_off;
                        continue;
                    }
                    Some(&q)
                        if outer
                            .iter()
                            .any(|&(oq, fw, _)| q == oq && escape_width(sl + 1) <= fw) =>
                    {
                        line_off = p + sl + 1;
                        p = line_off;
                        continue;
                    }
                    Some(_) => {
                        p += sl + 1;
                        continue;
                    }
                    None => break,
                }
            }
            if outer.iter().any(|&(oq, fw, _)| win[p] == oq && fw == 1) {
                line_off = p + 1;
            }
            p += 1;
        }
    }
    let has_bracket_prefix = win[line_off..]
        .iter()
        .position(|&b| b == b']')
        .is_some_and(|rb| {
            let pre = win[line_off..line_off + rb].trim_ascii_start();
            !pre.is_empty()
                && !pre.iter().any(|b| {
                    b.is_ascii_whitespace()
                        || matches!(b, b'"' | b'\'' | b'(' | b'[' | b'{' | b']')
                })
        });
    let mut pos = partial + nl_rel;
    let mut saw_body = false;
    let mut best_end = partial;
    let mut prev_len = 0usize;
    let mut pending_headers = 0usize;
    let mut short_state = (0usize, 0usize);
    let mut interrupted = false;

    while let Some((line_start, line_end, next_pos, container_closed)) =
        next_wrapped_line(s, pos, nl_depth, outer)
    {
        if line_start == line_end && container_closed {
            break;
        }
        let (kind, tok_end, tok_len, stop_after) = classify_wrapped_line(
            s,
            line_start,
            line_end,
            saw_body,
            prev_len,
            has_bracket_prefix,
            &mut short_state,
        );
        match kind {
            4 => break,
            3 => {
                saw_body = true;
                best_end = tok_end;
                prev_len = tok_len;
                interrupted = false;
            }
            2 => prev_len = tok_len,
            1 if !saw_body && pending_headers < 8 => {
                pending_headers += 1;
            }
            _ => {
                if saw_body && !interrupted && !stop_after && !container_closed {
                    interrupted = true;
                    pos = next_pos;
                    continue;
                }
                break;
            }
        }
        if stop_after || container_closed {
            break;
        }
        pos = next_pos;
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
                if quote_state.closes_any(s, b, next - p, next, multiline_quote, false) {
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
                                && is_pad_terminator(
                                    s,
                                    next_p,
                                    next_p - next_d,
                                    quote_state,
                                    multiline_quote,
                                ))));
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
    let active_quotes = if first_quote.is_some() {
        split_state.advance(s, pos);
        split_state
    } else {
        *quote_state
    };
    let ctx = PemScanCtx {
        marker,
        prefix,
        quotes: active_quotes,
        multiline: multiline_quote,
    };
    let partial = partial_pem_end(s, end, pos, &ctx, had_prefix, !inline || end > header);
    // Fail closed: if a matching `-----END <marker>` appears before the next `-----BEGIN ` AND
    // genuine key data was seen between them, redact through it even across line-by-line wrappers.
    if partial == header || !s[..partial].ends_with(marker) {
        if let Some(end_pos) = find_matching_pem_end(s, partial, end, marker) {
            return Some(end_pos);
        }
        let ext = extend_wrapped_truncated_pem(bytes, base, partial, quote_state);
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

fn is_short_b64_line(
    s: &[u8],
    pos: usize,
    ctx: &PemScanCtx<'_>,
    saw_body: bool,
    prev_len: usize,
) -> bool {
    let d = scan(s, pos, base64_byte);
    let p = scan(s, d, |b| b == b'=');
    let len = d - pos;
    let tail = scan(s, p, horizontal);
    let short_delim = saw_body
        && len >= 4
        && (is_closing_delim(s, tail)
            || matches!(next_unescaped_byte(s, tail).map(|(b, _)| b), None | Some(b'"' | b'\'')));
    if p - d > 2 || (len < 8 && !(saw_body && p > d && len >= 2) && !short_delim) {
        return false;
    }
    let term_ok = (p > d && is_pad_terminator(s, p, p - d, &ctx.quotes, ctx.multiline))
        || (saw_body && is_closing_delim(s, tail))
        || matches!(
            next_unescaped_byte(s, tail).map(|(b, _)| b),
            None | Some(b'\n' | b'\r' | b'"' | b'\'')
        )
        || skip_html_break(s, tail).is_some();
    if !term_ok {
        return false;
    }
    if saw_body
        && ((p > d && len >= 2)
            || (prev_len >= 8
                && (len == prev_len
                    || (len >= 4
                        && tail == p
                        && matches!(next_unescaped_byte(s, tail), Some((b'<' | b'`', _)))
                        && is_closing_delim(s, tail)))))
    {
        return true;
    }
    let slice = &s[pos..d];
    let has_sym = slice.iter().any(|&b| b.is_ascii_digit() || matches!(b, b'+' | b'/'));
    let has_lower = slice.iter().any(u8::is_ascii_lowercase);
    let has_upper2 = slice
        .windows(2)
        .any(|w| w[0].is_ascii_uppercase() && w[1].is_ascii_uppercase());
    let multi_upper = slice.iter().filter(|b| b.is_ascii_uppercase()).count() >= 3;
    let non_hex = slice.iter().any(|b| !b.is_ascii_hexdigit());
    non_hex && (has_sym || ((has_upper2 || multi_upper) && has_lower) || p > d)
}

fn peek_interrupted_pem_line(
    s: &[u8],
    pos: usize,
    ctx: &PemScanCtx<'_>,
    had_prefix: bool,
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
        if ctx.quotes.closes_any(s, b, next - p, next, ctx.multiline, false) {
            return None;
        }
        p = next;
    }
    let next_start = after_nl?;
    let (next_line, _, matched) = advance_pem_line(s, next_start, ctx.prefix);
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
    quotes: QuoteState,
    multiline: Option<(u8, usize)>,
}

fn partial_pem_end(
    s: &[u8],
    mut end: usize,
    mut pos: usize,
    ctx: &PemScanCtx<'_>,
    mut had_prefix: bool,
    allow_interrupt: bool,
) -> usize {
    let (marker, prefix) = (ctx.marker, ctx.prefix);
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
                    peek_interrupted_pem_line(s, pos, ctx, had_prefix)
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
                || s[pos..data].iter().any(|&b| b.is_ascii_digit() || matches!(b, b'+' | b'/'))
                || (data - pos >= 8
                    && s[pos..data]
                        .windows(2)
                        .any(|w| w[0].is_ascii_uppercase() && w[1].is_ascii_uppercase())))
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
        let space_b64 = tail > padded
            && is_space_b64_chunk(s, tail, len >= 16 && strong_cur, &ctx.quotes, ctx.multiline);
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
            && is_short_b64_line(s, pos, ctx, saw_body, prev_len)
            && is_short_b64_line(s, next, ctx, true, len);
        let fragment = len >= 4
            && (key_prefix
                || short_b64_chain
                || (padded > data
                    && padded - data <= 2
                    && is_pad_terminator(s, padded, padded - data, &ctx.quotes, ctx.multiline)));
        let short_tail = same_literal && (complete || is_closing_delim(s, tail));
        let prose = tail > padded && !space_b64 && !strong_cur && after.is_some_and(|b| b.is_ascii_alphabetic());
        if complete && len >= 4 {
            if let Some(end) = pem_trailer_end(s, next, marker, prefix) {
                return end;
            }
        }
        if !fragment && !short_tail && (len < 16 || prose) {
            if can_interrupt {
                if let Some((next_line, matched)) =
                    peek_interrupted_pem_line(s, pos, ctx, had_prefix)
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
                    peek_interrupted_pem_line(s, pos, ctx, had_prefix)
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
            if let Some((next_line, matched)) = peek_interrupted_pem_line(s, next, ctx, true) {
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
                while line_start < i && bytes[line_start].is_ascii_whitespace() {
                    line_start += 1;
                }
                let raw_prefix = &bytes[line_start..i];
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
    fn pem_metadata_and_container_boundaries() {
        let pgp = "-----BEGIN PGP PRIVATE KEY BLOCK-----";
        for sep in [r"\n", " "] {
            for (input, expected) in [
                (
                    format!("{{\n  \"a\": {{\n    \"k\": \"{pgp}{sep}Comment: test\"\n  }},\n  \"b\": \"hello\"\n}}"),
                    format!("{{\n  \"a\": {{\n    \"k\": \"{PEM_MARKER}\"\n  }},\n  \"b\": \"hello\"\n}}"),
                ),
                (
                    serde_json::json!({"payload": format!("[\"{pgp}{sep}Comment: test\", \"keep\"]")}).to_string(),
                    serde_json::json!({"payload": format!("[\"{PEM_MARKER}\", \"keep\"]")}).to_string(),
                ),
                (
                    serde_json::json!({"cmd": format!("echo \"{pgp}{sep}Comment: test\"; echo done"), "next": "keep"}).to_string(),
                    serde_json::json!({"cmd": format!("echo \"{PEM_MARKER}\"; echo done"), "next": "keep"}).to_string(),
                ),
                (
                    format!("curl -d '{{\"k\": \"{pgp}{sep}Comment: end\\\\\", \"next\": \"line1\\nline2\"}}'"),
                    format!("curl -d '{{\"k\": \"{PEM_MARKER}\", \"next\": \"line1\\nline2\"}}'"),
                ),
                (
                    format!("curl -d '{{\"k\": \"{pgp}{sep}Comment: end\\\\\"}}' https://example.com\necho done"),
                    format!("curl -d '{{\"k\": \"{PEM_MARKER}\"}}' https://example.com\necho done"),
                ),
            ] {
                assert_eq!(redact_secrets(&input), expected, "sep={sep:?} input={input}");
            }
        }
        // Python repr `\\"` inside Comment, quote-state sync after multiline PEM, inner quotes in split literals,
        // quote-phase watermark, and post-clip / `\notes` continuations must never leak bodies.
        for (input, expected) in [
            (
                format!("'{{ \"k\": \"{pgp}\\nComment: a\\\\\", b\\n\\nlQOYBFkeyfixture1234567890ABCDEFGH\\n-----END PGP PRIVATE KEY BLOCK-----\"}}'"),
                "'{ \"k\": \"[PRIVATE KEY REDACTED]\"}'".to_string(),
            ),
            (
                format!("KEY=\"-----BEGIN PRIVATE KEY-----\nMIIE123456789012\n-----END PRIVATE KEY-----\"; {{\"k\": \"{pgp} Comment: test\", \"next\": \"keep\"}}"),
                format!("KEY=\"{PEM_MARKER}\"; {{\"k\": \"{PEM_MARKER}\", \"next\": \"keep\"}}"),
            ),
            (
                format!("k = (\n    \"{pgp}\\n\"\n    \"Comment: say \"hi\"; ok\\n\"\n    \"\\n\"\n    \"lQOYBFkeyfixture1234567890ABCDEFGH\\n\"\n    \"-----END PGP PRIVATE KEY BLOCK-----\"\n); KEEP1"),
                format!("k = (\n    \"{PEM_MARKER}\"\n); KEEP1"),
            ),
            (
                format!("{{\"code\": \"k = (\\\"{pgp} Comment: x\\\", # note\\n    \\\"\\\\n\\\" + \\\"lQOYBFkeyfixture1234567890ABCDEFGH\\\")\"}}"),
                format!("{{\"code\": \"k = (\\\"{PEM_MARKER}\\\")\"}}"),
            ),
            (
                format!("foo(\"{pgp}\\nComment: x\"); bar(\"hello\\n\")"),
                format!("foo(\"{PEM_MARKER}\"); bar(\"hello\\n\")"),
            ),
            (
                "{\"k\":\"KEY=\\\"-----BEGIN PRIVATE KEY-----\\\\nComment: \\\"x\\\"}; ok\\nMIIECANARY0123456789abcdefABCDEF\\\"\",\"next\":\"keep\"}".to_string(),
                format!("{{\"k\":\"KEY=\\\"{PEM_MARKER}\\\"\",\"next\":\"keep\"}}"),
            ),
            // Closed PEM followed by SHA, Version, or identifier must preserve trailing context.
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b\nKEEP2 = \"\"".to_string(),
                format!("x = \"{PEM_MARKER}\"; y = \"KEEP1\"\n7e174854876e9cc6bc4f5623d4d82cb30e42f23b\nKEEP2 = \"\""),
            ),
            (
                "x = \"-----BEGIN PRIVATE KEY-----\\nComment: x\"; y = \"KEEP1\"\nTroubleshootingGuide2024\nKEEP2\"".to_string(),
                format!("x = \"{PEM_MARKER}\"; y = \"KEEP1\"\nTroubleshootingGuide2024\nKEEP2\""),
            ),
            (
                "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: x\"; echo done\nVersion: 1.2.3".to_string(),
                format!("KEY=\"{PEM_MARKER}\"; echo done\nVersion: 1.2.3"),
            ),
        ] {
            assert_eq!(redact_secrets(&input), expected, "case: {input}");
        }
        for input in [
            "KEY=\"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes\\nMIIECANARY0123456789abcdefABCDEF\"",
            "KEY=\"-----BEGIN PGP PRIVATE KEY BLOCK----- Version: GnuPG v2\\nComment: say \"hi\"; ok\\n\\nlQOYBFCANARY0123456789abcdefABCDEF\"\n",
            "KEY=\"-----BEGIN PRIVATE KEY-----\\nComment: \"x\"}; ok\nMIIECANARY1111111111111111111111\nCANARY22222222222222222222222222\n-----END PRIVATE KEY-----\"; echo KEEP",
            "KEY=\"-----BEGIN RSA PRIVATE KEY----- Comment: work\\n\\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7VJTUt9Us8cKj CANARYtail1234==\"; echo KEEP\n",
            "{\"k\": \"-----BEGIN PRIVATE KEY----- Comment: Bob\\notes CANARYshortkey==\", \"next\": \"keep\"}",
        ] {
            let out = redact_secrets(input);
            assert!(!out.contains("CANARY"), "leaked body for {input:?} -> {out:?}");
            if input.contains("KEEP") {
                assert!(out.contains("KEEP"), "lost KEEP for {input:?} -> {out:?}");
            }
            if input.contains("\"next\"") {
                assert!(out.contains("\"next\""), "lost next for {input:?} -> {out:?}");
            }
        }
        // Quote splices preserve body boundaries and sibling fields.
        for splice in [r"'\''", r#"'"'"'"#] {
            let comment = format!(r#"echo '{pgp}\nComment: Bob", "foo"{splice}s key\n\nlQOYBFkeyfixture1234'"#);
            assert_eq!(redact_secrets(&comment), "echo '[PRIVATE KEY REDACTED]'");
            let prior = format!(r#"curl -d '{{"a":"it{splice}s","key":"{pgp} Comment: test","next":"keep"}}'"#);
            assert_eq!(
                redact_secrets(&prior),
                format!(r#"curl -d '{{"a":"it{splice}s","key":"{PEM_MARKER}","next":"keep"}}'"#)
            );
        }
    }

    #[test]
    fn pem_wrappers_prefixes_truncations_and_code_boundaries() {
        let a = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7aBcDeFgHiJkL";
        let b = "1CcD9IAx2y/P/PwZtCjiN81ojDf2kBGNeOSDaMqF2fxYrd+YwkCxrWdFHeuekMBw";
        let c = "Zm9vYmFyYmF6cXV4MTIzNDU2Nzg5MGFiY2RlZmdoaWprbG1ub3BxcnN0dXZ3eHl6";

        // Exact-output checks: padding terminators, XML/HTML tags, backticks, env assignments,
        // multiline & nested/opposite quotes, inline comments, and prose boundaries.
        for (input, expected) in [
            (
                format!("-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==... KEEP"),
                "[PRIVATE KEY REDACTED] KEEP".to_string(),
            ),
            (
                format!("-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==.. KEEP"),
                "[PRIVATE KEY REDACTED].. KEEP".to_string(),
            ),
            (
                format!("<private-key>-----BEGIN RSA PRIVATE KEY-----\n{a}\nCANARYab==</private-key>"),
                "<private-key>[PRIVATE KEY REDACTED]</private-key>".to_string(),
            ),
            (
                format!("<ds:PrivateKey>-----BEGIN RSA PRIVATE KEY-----\n{a}\nCANARYab==</ds:PrivateKey>"),
                "<ds:PrivateKey>[PRIVATE KEY REDACTED]</ds:PrivateKey>".to_string(),
            ),
            (
                format!("<td>-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==</td >"),
                "<td>[PRIVATE KEY REDACTED]</td >".to_string(),
            ),
            (
                format!("``-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==`` KEEP"),
                "``[PRIVATE KEY REDACTED]`` KEEP".to_string(),
            ),
            (
                format!("K=`echo -----BEGIN RSA PRIVATE KEY----- {a} CANARYab==`| tee"),
                "K=`echo [PRIVATE KEY REDACTED]`| tee".to_string(),
            ),
            (
                "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 SEP=\",\" DIR=.. FOO=`/bin/ls` BAR=`$CMD` SUB=`(whoami)` VAR=</dev/null".to_string(),
                "KEY=[PRIVATE KEY REDACTED] SEP=\",\" DIR=.. FOO=`/bin/ls` BAR=`$CMD` SUB=`(whoami)` VAR=</dev/null".to_string(),
            ),
            (
                format!(r#"{{"xml": "<key>-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==<\/key>"}}"#),
                r#"{"xml": "<key>[PRIVATE KEY REDACTED]<\/key>"}"#.to_string(),
            ),
            (
                format!(r#"{{"xml": "\u003ckey\u003e-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==\u003c/key\u003e"}}"#),
                r#"{"xml": "\u003ckey\u003e[PRIVATE KEY REDACTED]\u003c/key\u003e"}"#.to_string(),
            ),
            (
                "-----BEGIN PRIVATE KEY-----<br>QkJC==<br>KEEP".to_string(),
                "[PRIVATE KEY REDACTED]<br>KEEP".to_string(),
            ),
            (
                format!("echo \"don't: -----BEGIN PRIVATE KEY----- {a} CANARYab==\" && deploy"),
                "echo \"don't: [PRIVATE KEY REDACTED]\" && deploy".to_string(),
            ),
            (
                format!("echo 'say \"hi: -----BEGIN PRIVATE KEY----- {a} CANARYab==' | wc -c"),
                "echo 'say \"hi: [PRIVATE KEY REDACTED]' | wc -c".to_string(),
            ),
            (
                format!("echo \"don't: -----BEGIN PRIVATE KEY----- # comment\" && echo keep\n{a}"),
                format!("echo \"don't: [PRIVATE KEY REDACTED] # comment\" && echo keep\n{a}"),
            ),
            (
                format!(r#"{{"cmd": "echo \"don't: -----BEGIN PRIVATE KEY----- {a} CANARYab==\"\nnext"}}"#),
                r#"{"cmd": "echo \"don't: [PRIVATE KEY REDACTED]\"\nnext"}"#.to_string(),
            ),
            (
                format!(r#"{{"cmd": "echo \"don't: -----BEGIN PRIVATE KEY----- {a} CANARYab==\"\u0020&& deploy"}}"#),
                r#"{"cmd": "echo \"don't: [PRIVATE KEY REDACTED]\"\u0020&& deploy"}"#.to_string(),
            ),
            (
                format!(r#"{{"cmd": "echo \"don't: -----BEGIN PRIVATE KEY----- # comment\"\n{a}"}}"#),
                format!(r#"{{"cmd": "echo \"don't: [PRIVATE KEY REDACTED] # comment\"\n{a}"}}"#),
            ),
            (
                format!("Here's a key: \"-----BEGIN PRIVATE KEY----- # it's 'old' format\n{a}\n{c}\" thanks"),
                "Here's a key: \"[PRIVATE KEY REDACTED]\" thanks".to_string(),
            ),
            (
                format!("python -c 'print(\"-----BEGIN PRIVATE KEY----- # users' keys\n{a}\n{c}\n\")' && KEEP"),
                "python -c 'print(\"[PRIVATE KEY REDACTED]\n\")' && KEEP".to_string(),
            ),
            (
                "<key>-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC\n1rZXktdjEA\nZQAAAAAAAA\nAA==</key>".to_string(),
                "<key>[PRIVATE KEY REDACTED]</key>".to_string(),
            ),
            (
                "(-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC\n1rZXktdjEA\nZQAAAAAAAA\nc2gtZWQ1==)".to_string(),
                "([PRIVATE KEY REDACTED])".to_string(),
            ),
            (
                "<key>-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC\n1rZXktdjEA\nZQAAAAAAAA\nQWER</key>".to_string(),
                "<key>[PRIVATE KEY REDACTED]</key>".to_string(),
            ),
            (
                format!("<key>-----BEGIN OPENSSH PRIVATE KEY----- {a} c2gtZWQ1MT</key>"),
                "<key>[PRIVATE KEY REDACTED]</key>".to_string(),
            ),
            (
                format!("`-----BEGIN OPENSSH PRIVATE KEY----- {a} c2gtZWQ1MT`"),
                "`[PRIVATE KEY REDACTED]`".to_string(),
            ),
            (
                format!("`-----BEGIN OPENSSH PRIVATE KEY-----\n{a}\nc2gtZWQ1MT`"),
                "`[PRIVATE KEY REDACTED]`".to_string(),
            ),
            (
                format!("k = b's: -----BEGIN PRIVATE KEY----- {a} CANARYab==' && keep"),
                "k = b's: [PRIVATE KEY REDACTED]' && keep".to_string(),
            ),
            (
                "k = (b'key: -----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: Bob', 'KEEP_ME')".to_string(),
                "k = (b'key: [PRIVATE KEY REDACTED]', 'KEEP_ME')".to_string(),
            ),
            (
                r#"{"msg": "Users' guide: \"don't: -----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: foo\" | gpg --import", "next": "KEEP2"}"#.to_string(),
                r#"{"msg": "Users' guide: \"don't: [PRIVATE KEY REDACTED]\" | gpg --import", "next": "KEEP2"}"#.to_string(),
            ),
            (
                "Users' guide: \"don't: -----BEGIN PGP PRIVATE KEY BLOCK-----\\nComment: foo\" && echo KEEP_ME".to_string(),
                "Users' guide: \"don't: [PRIVATE KEY REDACTED]\" && echo KEEP_ME".to_string(),
            ),
            (
                format!("-----BEGIN PRIVATE KEY-----\n{a}\nLoading... done"),
                "[PRIVATE KEY REDACTED]\nLoading... done".to_string(),
            ),
            (
                "-----BEGIN RSA PRIVATE KEY-----<br>ZQAAAAAAAA...".to_string(),
                "[PRIVATE KEY REDACTED]".to_string(),
            ),
            // Multiline opening quotes, narrower outer `"`, and opposite outer quote closing unclosed inner quote.
            (
                format!("export KEY=\"\n-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==\" && deploy"),
                "export KEY=\"\n[PRIVATE KEY REDACTED]\" && deploy".to_string(),
            ),
            (
                format!("key = \"\"\"\n-----BEGIN RSA PRIVATE KEY----- {a} CANARYab==\"\"\""),
                "key = \"\"\"\n[PRIVATE KEY REDACTED]\"\"\"".to_string(),
            ),
            (
                r#"{"cmd": "KEY=-----BEGIN PRIVATE KEY----- MIIE1234567890123456 SEP=\",\" PATH=\"/usr/bin\""}"#.to_string(),
                r#"{"cmd": "KEY=[PRIVATE KEY REDACTED] SEP=\",\" PATH=\"/usr/bin\""}"#.to_string(),
            ),
            (
                r#"{"cmd": "KEY=\"-----BEGIN PRIVATE KEY----- MIIE1234567890123456 CANARYab=="}"#.to_string(),
                r#"{"cmd": "KEY=\"[PRIVATE KEY REDACTED]"}"#.to_string(),
            ),
            (
                r#"{"cmd": "KEY='-----BEGIN PRIVATE KEY----- MIIE1234567890123456 CANARYab=="}"#.to_string(),
                r#"{"cmd": "KEY='[PRIVATE KEY REDACTED]"}"#.to_string(),
            ),
            (
                "sh -c 'KEY=\"-----BEGIN PRIVATE KEY----- MIIE1234567890123456 CANARYab=='".to_string(),
                "sh -c 'KEY=\"[PRIVATE KEY REDACTED]'".to_string(),
            ),
            (
                format!(r#"{{"a": "KEY='-----BEGIN PRIVATE KEY----- # comment", "b": "x\n{a}"}}"#),
                format!(r#"{{"a": "KEY='[PRIVATE KEY REDACTED] # comment", "b": "x\n{a}"}}"#),
            ),
            (
                format!(r#"{{"a": "KEY='-----BEGIN PRIVATE KEY-----\n{a}\nabc!", "b": "x\n{c}"}}"#),
                format!(r#"{{"a": "KEY='[PRIVATE KEY REDACTED]\nabc!", "b": "x\n{c}"}}"#),
            ),
            (
                format!(r#"{{"k": "-----BEGIN RSA PRIVATE KEY----- # don't commit\n{a}"}}"#),
                r#"{"k": "[PRIVATE KEY REDACTED]"}"#.to_string(),
            ),
            (
                "The header -----BEGIN PRIVATE KEY----- has label \"PRIVATE KEY\"\nAuthenticationService.verify(key)".to_string(),
                "The header [PRIVATE KEY REDACTED] has label \"PRIVATE KEY\"\nAuthenticationService.verify(key)".to_string(),
            ),
            (
                format!("> -----BEGIN RSA PRIVATE KEY-----\n> {a}\n>\nKEEP"),
                "> [PRIVATE KEY REDACTED]\n>\nKEEP".to_string(),
            ),
        ] {
            assert_eq!(redact_secrets(&input), expected, "exact case: {input}");
        }

        // Wrapped keys (with/without END), split short chunks, digit/epoch prefixes, `cat -n`, HTML breaks,
        // Dockerfile continuations, mid-body interruptions, and 10-char re-wraps must redact with zero body leaks.
        for input in [
            "K=\"-----BEGIN EC PRIVATE KEY-----\"\nK+=\"MHcCAQEEIIrYSSNQ\"\nK+=\"FaA2Hwf1duRSxKtL\"\nK+=\"YX5CB04fSeQ6tF1a\"\nK+=\"-----END EC PRIVATE KEY-----\"\nKEEP".to_string(),
            "key = (\"-----BEGIN OPENSSH PRIVATE KEY-----\\n\"\n  \"b3BlbnNzaC1r\\n\"\n  \"ZXktdjEAAAAA\\n\"\n  \"BG5vbmUAAAAE\\n\"\n  \"-----END OPENSSH PRIVATE KEY-----\")".to_string(),
            "echo \"-----BEGIN OPENSSH PRIVATE KEY-----\" > k\necho \"b3BlbnNzaC1rZXktdjE\\/ABG5vbmUAAAAEbm9uZQAAAA\\/secretKeyBytes12345\" >> k\necho \"-----END OPENSSH PRIVATE KEY-----\" >> k".to_string(),
            "f.write(\"-----BEGIN PGP PRIVATE KEY BLOCK-----\\n\")\nf.write(\"lQOYBFCANARY1234567890abcde\\n\")\nf.write(\"=abcd\\n\")\nf.write(\"-----END PGP PRIVATE KEY BLOCK-----\\n\")".to_string(),
            "echo \"-----BEGIN PRIVATE KEY-----\" > k\necho \"MIGHAgEAMBMGByqGSM49AgEG\" >> k\necho \"-----END PRIVATE KEY-----\" >> k\nKEEP".to_string(),
            format!("12:00:01 INFO -----BEGIN PRIVATE KEY-----\n12:00:02 INFO {a}\n12:00:03 INFO {c}\nKEEP"),
            format!("1734000000 INFO -----BEGIN PRIVATE KEY-----\n1734000000 INFO {a}\n1734000001 INFO {c}\nKEEP"),
            format!("Dec 12 10:00:01 host app[123]: -----BEGIN PRIVATE KEY-----\nDec 12 10:00:02 host app[123]: {a}\nKEEP"),
            format!("     1\t-----BEGIN PRIVATE KEY-----\n     2\t{a}\n    12\t{b}\n    13\t{c}\nKEEP"),
            "L12 -----BEGIN PGP PRIVATE KEY BLOCK-----\nL13 Version: GnuPG v2\nL14\nL15 lQOYBFCANARY1234567890abcdef\nKEEP".to_string(),
            format!("-----BEGIN RSA PRIVATE KEY-----<br>\n<br>{a}<br>KEEP"),
            format!("ENV KEY=\"-----BEGIN RSA PRIVATE KEY-----\\n\\\n{a}\\n\\\n\"\nRUN echo KEEP"),
            format!("-----BEGIN PRIVATE KEY-----\n{a}\n{b}\nabc\n{c}\n{b}"),
            format!("-----BEGIN PRIVATE KEY-----\n{a}\n... [1200 characters truncated] ...\n{c}\n{b}"),
            format!("[12:00:01] -----BEGIN PRIVATE KEY-----\n[12:00:01] {a}\n[12:00:02] ... [1200 characters truncated] ...\n[12:00:03] {c}\nKEEP"),
            format!("-----BEGIN PRIVATE KEY-----\n{a}\n# rotated\n{c}\n{b}\n"),
            "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC\n1rZXktdjEA\nAAAABG5vbm\nUAAAAEbm9u\nZQAAAAAAAA\nAA==\nKEEP".to_string(),
            format!("K=\"-----BEGIN PRIVATE KEY-----\"\nK+=\"{a}\"\nK+=\"/F6pXJfPX27NQGCHi1S8zmOi0FviRdRwTHtwfLbfgcviecCfdT990frsl3hD3IqD\"\nK+=\"/3oq3IrW==\"\nKEEP"),
            format!("echo \"-----BEGIN PRIVATE KEY-----\" > ${{KEY_FILE}}\necho \"{a}\" >> ${{KEY_FILE}}\necho \"QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJC==\" >> ${{KEY_FILE}}\nKEEP"),
            format!("10: k = \"-----BEGIN PRIVATE KEY-----\"\n11: k += \"{a}\"\n12: k += \"{c}\"\n13: KEEP"),
            format!("worker: echo \"-----BEGIN PRIVATE KEY-----\" > k\nworker: echo \"{a}\" >> k\nWarning: disk almost full\nworker: echo \"{c}\" >> k\nKEEP"),
            format!("echo \"-----BEGIN PRIVATE KEY-----\" > k\necho \"{a}\" >> k\n75%] [ok]\necho \"{c}\" >> k; }}\nKEEP"),
            "1] k = \"-----BEGIN PGP PRIVATE KEY BLOCK-----\"\n2] k += \"Version: GnuPG\", \"Comment: \\\"prod\\\" 50%] key\"\n3] k += \"\\n\"\n4] k += \"lQOYBFCANARY1234567890abcdef1234567890\"\n5] KEEP".to_string(),
            format!("chunks.append(\"-----BEGIN PGP PRIVATE KEY BLOCK-----\")\nchunks.extend([\"Comment: 50%] prod\"])\nchunks.extend([\"\\n\"])\nchunks.extend([\"{a}\", \"/Ab+9xQk1\"])\nKEEP"),
            "chunks.append(\"-----BEGIN PRIVATE KEY-----\")\nchunks.extend([\"AbZg1234Ef\", \"GhIj5678Kl\"])\nchunks.extend([\"MnOp9012Qr\", \"StUv3456Wx\"])\nKEEP".to_string(),
            format!("12:00:01] $ echo \"-----BEGIN PRIVATE KEY-----\" > k\n12:00:02] $ echo \"{a}\" >> k\n12:00:03] # rotated\n12:00:04] $ echo \"{c}\" >> k\nKEEP"),
            format!("1] echo \"-----BEGIN PRIVATE KEY-----\" > k\n2] echo \"{a}\" >> k\n3] # rotated\n4] echo \"{c}\" >> k\n5] KEEP"),
            format!("\x1b]133;D;0\x07\x1b]133;A\x07$ k=\"-----BEGIN PRIVATE KEY-----\"\n\x1b]133;D;0\x07\x1b]133;A\x07$ k+=\"{a}\"\n\x1b]133;D;0\x07\x1b]133;A\x07$ k+=\"{c}\"\nKEEP"),
            format!("let mut k = String::from(\"-----BEGIN PRIVATE KEY-----\");\nk += \"{a}\";\nlet _tag: &'static str = \"done }}\";\nk += \"{c}\";\nKEEP"),
            format!("k = \"-----BEGIN PRIVATE KEY-----\"\nk += \"{a}\"\nlog(\"step \" + 'static }}')\nk += \"{c}\"\nKEEP"),
            format!(r#"Bash: {{"command":"k=\"-----BEGIN PRIVATE KEY-----\"\nk+=\"{a}\"\nk+=\"/Ab+9xQk1\"\nKEEP","next":"ok"}}"#),
            format!(r#"fetch: {{"args":"{{\"command\":\"k=\\\"-----BEGIN PRIVATE KEY-----\\\"\\nk+=\\\"{a}\\\"\\nk+=\\\"{c}\\\"\\nKEEP\"}}","next":"ok"}}"#),
            r#"Write: {"content":"let k = \"-----BEGIN PGP PRIVATE KEY BLOCK-----\\n\";\nk += \"Comment: prod\\n\";\nk += \"\\n\";\nk += \"lQOYBFCANARY1234567890abcdef1234567890\\n\";\nKEEP"}"#.to_string(),
            "chunks.append(\"-----BEGIN PRIVATE KEY-----\")\nchunks.extend([\"MIIE1234567890abcdef1234567890ab\", \"0123456789abcdef0123456789abcdef\"])\nKEEP".to_string(),
            format!("echo \"-----BEGIN PRIVATE KEY-----\" > k\n{{ echo \"${{P1:-\"{a}\"}}\" >> k; }}\necho \"{c}\" >> k\nKEEP"),
            format!("let k = \"-----BEGIN PRIVATE KEY-----\\n\";\nk += \"{a}\\n\";\nk += \"/Ab+9xQk1\\n\";\nKEEP"),
            format!("k = \"-----BEGIN PRIVATE KEY-----\"\nk += \"{a}\" + \"{c}\", \"next\": 1\nKEEP"),
        ] {
            let out = redact_secrets(&input);
            assert!(
                !out.contains("MIIEvQIB")
                    && !out.contains("MIIE1234")
                    && !out.contains("1CcD9IAx")
                    && !out.contains("Zm9vYmFy")
                    && !out.contains("MHcCAQEE")
                    && !out.contains("b3BlbnNza")
                    && !out.contains("MIGHAgEA")
                    && !out.contains("lQOYBFCANARY")
                    && !out.contains("ZQAAAAAAAA")
                    && !out.contains("AA==")
                    && !out.contains("F6pXJfPX")
                    && !out.contains("3oq3IrW==")
                    && !out.contains("QkJCQkJC")
                    && !out.contains("Ab+9xQk1")
                    && !out.contains("StUv3456Wx")
                    && !out.contains("0123456789abcdef0123456789abcdef")
                    && !out.contains("-----END "),
                "leaked key body for {input:?} -> {out:?}"
            );
            if input.contains("KEEP") {
                assert!(out.contains("KEEP"), "lost KEEP for {input:?} -> {out:?}");
            }
        }

        // Parser code, git SHAs, paths, kwargs, adjacent constants, and structural boundaries after wrapped keys stay intact.
        for (input, keep) in [
            (
                "const beginMarker = \"-----BEGIN PRIVATE KEY-----\"\nfunc parsePKCS8PrivateKeyBlockVersion2(data []byte) ([]byte, error) { return nil, nil }\nconst endMarker = \"-----END PRIVATE KEY-----\"".to_string(),
                "parsePKCS8PrivateKeyBlockVersion2",
            ),
            (
                "const PEM_BEGIN: &str = \"-----BEGIN PRIVATE KEY-----\";\n// commit 9ec0e3fcb57a0c07a8c66e429109ae13956e6d9a\nconst PEM_END: &str = \"-----END PRIVATE KEY-----\";".to_string(),
                "9ec0e3fcb57a0c07a8c66e429109ae13956e6d9a",
            ),
            (
                "{\"begin\":\"-----BEGIN PRIVATE KEY-----\",\"doc_path\":\"/internal/security/docs/certificates/rotation\",\"note\":\"KEEP\",\"end\":\"-----END PRIVATE KEY-----\"}".to_string(),
                "\"note\":\"KEEP\"",
            ),
            (
                "const pemBegin = \"-----BEGIN PRIVATE KEY-----\"\n// Uses encoding/pem and documentation/privatekeymanagement\nconst pemEnd = \"-----END PRIVATE KEY-----\"".to_string(),
                "documentation/privatekeymanagement",
            ),
            (
                "BEGIN = \"-----BEGIN PRIVATE KEY-----\"\nx = parse(pkcs1PrivateKey=data, pkcs8PrivateKey=\"/etc/key\")\nEND = \"-----END PRIVATE KEY-----\"".to_string(),
                "pkcs8PrivateKey=\"/etc/key\"",
            ),
            (
                "PEM_BEGIN = \"-----BEGIN PRIVATE KEY-----\"\nBUILD_TAG = \"ReleaseCandidate20261212\"\n".to_string(),
                "ReleaseCandidate20261212",
            ),
            (
                format!("K=\"-----BEGIN PRIVATE KEY-----\"\nK+=\"{a}\"\nCERT=\"-----BEGIN CERTIFICATE-----\"\nCERT+=\"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\""),
                "-----BEGIN CERTIFICATE-----",
            ),
            (
                format!("function f() {{\n  k = \"-----BEGIN PRIVATE KEY-----\"\n  k += \"{a}\"\n}}\nconst cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\""),
                "const cert = \"MIIDXTCC",
            ),
            (
                format!("k = \"-----BEGIN PRIVATE KEY-----\"\nk += \"{a}\"\nnext: \"hello\"\nother = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\""),
                "next: \"hello\"",
            ),
            (
                format!("key:\n  - \"-----BEGIN PRIVATE KEY-----\"\n  - \"{a}\"\ncert: # public certificate\n  - \"MIIEunrelated1234567890abcdefghij\""),
                "cert: # public certificate\n  - \"MIIEunrelated",
            ),
            (
                format!("app.use(() => {{\n  k = \"-----BEGIN PRIVATE KEY-----\"\n  k += \"{a}\"\n  return k; }});\nconst cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\""),
                "const cert = \"MIIDXTCC",
            ),
            (
                "let k = \"-----BEGIN PGP PRIVATE KEY BLOCK-----\";\nlet a = \"Comment: path\\\\\", b = { \"token\": \"A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6\" };".to_string(),
                "\"token\": \"A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6\"",
            ),
            (
                "let k = \"-----BEGIN PGP PRIVATE KEY BLOCK-----\";\nlet a = \"Comment: {v1\\\\\"; } let empty = \"\";\nconst cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\";".to_string(),
                "const cert = \"MIIDXTCC",
            ),
            (
                format!("{{\n  k = \"-----BEGIN PRIVATE KEY-----\"\n  k += \"{a}\" }} log(\"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\")\n}} const cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\""),
                "log(\"MIIDXTCC",
            ),
            (
                format!("{{\n  let k = \"-----BEGIN PRIVATE KEY-----\";\n  k += \"{a}\";\n  k += \"\\n\"; }}\nconst cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\";"),
                "const cert = \"MIIDXTCC",
            ),
            (
                format!("{{\n  let k = \"-----BEGIN PRIVATE KEY-----\";\n  k += \"{a}\";\n  return k; }} const cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\";"),
                "return k; } const cert = \"MIIDXTCC",
            ),
            (
                format!("fn key() -> &'static str {{\n  let mut k = String::from(\"-----BEGIN PRIVATE KEY-----\");\n  k += \"{a}\";\n  k.leak() as &'static str }} // it's done\nconst CERT: &'static str = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\";"),
                "const CERT: &'static str = \"MIIDXTCC",
            ),
            (
                format!("xs = [\n  wrap(\"-----BEGIN PRIVATE KEY-----\")\n  + wrap(\"{a}\"),\n  0] or [\"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\"]"),
                "or [\"MIIDXTCC",
            ),
            (
                r#"{"key":"-----BEGIN PRIVATE KEY-----\n","next":"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV"}"#.to_string(),
                r#""next":"MIIDXTCC"#,
            ),
            (
                format!("{{\n  let k = \"-----BEGIN PRIVATE KEY-----\";\n  k += \"{a}\";\n  let msg = p + 'foo bar'; }} log('ok');\nconst cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\";"),
                "const cert = \"MIIDXTCC",
            ),
            (
                format!("{{\n  let k = \"-----BEGIN PRIVATE KEY-----\";\n  k += \"{a}\";\n}} const cert = \"MIIDXTCCAkWgAwIBAgIJAJC1HiIAZAiUMA0GCSqGSIb3DQEBCwUAMEUxCzAJBgNV\";"),
                "} const cert = \"MIIDXTCC",
            ),
            (
                format!("K=\"-----BEGIN PRIVATE KEY-----\"\nK+=\"{a}\"\nOUT=\"/tmp/g++/output\"\nKEEP"),
                "/tmp/g++/output",
            ),
        ] {
            let out = redact_secrets(&input);
            assert!(out.contains(keep), "over-redacted {keep:?} in {input:?} -> {out:?}");
        }

        // Fast path and linear adversarial sanity checks.
        let ws_cert = format!("{}{}", " ".repeat(2000), "-----BEGIN CERTIFICATE----- ".repeat(200));
        assert!(matches!(redact_secrets(&ws_cert), Cow::Borrowed(_)));
        let join_flood = format!(
            "echo \"-----BEGIN PGP PRIVATE KEY BLOCK----- Comment: \"{}end\"",
            "\" + \"".repeat(1000)
        );
        assert!(redact_secrets(&join_flood).ends_with("end\""));
    }
}
