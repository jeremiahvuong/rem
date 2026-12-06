use rusqlite::{params, types::ValueRef, Connection, OpenFlags};
use serde::Serialize;
use serde_json::{Map, Value};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const MAX_EVENT_CHARS: usize = 32_768;
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub struct Store {
    conn: Connection,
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
}

#[derive(Debug, Serialize)]
pub struct SearchHit {
    pub session_id: String,
    pub thread_id: Option<String>,
    pub seq: i64,
    pub ts: i64,
    pub agent: String,
    pub branch: Option<String>,
    pub role: String,
    pub tool_name: Option<String>,
    pub files_touched: Option<String>,
    pub snippet: String,
    pub score: f64,
}

#[derive(Debug, Serialize)]
pub struct EventRecord {
    pub id: i64,
    pub session_id: String,
    pub seq: i64,
    pub ts: i64,
    pub role: String,
    pub tool_name: Option<String>,
    pub content: String,
    pub files_touched: Option<String>,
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
             PRAGMA foreign_keys = ON;",
        )
        .map_err(|e| format!("failed to configure pragmas: {e}"))?;

        let store = Self { conn };
        store.init_schema()?;
        Ok(store)
    }

    pub fn conn(&self) -> &Connection {
        &self.conn
    }

    fn init_schema(&self) -> Result<(), String> {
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
        Ok(())
    }

    pub fn record_and_load_roots(&self, current: &[PathBuf]) -> Vec<PathBuf> {
        for r in current {
            let _ = self.conn.execute(
                "INSERT OR IGNORE INTO known_roots (root) VALUES (?1)",
                params![r.to_string_lossy().as_ref()],
            );
        }
        let mut all = current.to_vec();
        if let Ok(mut stmt) = self.conn.prepare("SELECT root FROM known_roots") {
            if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                for s in rows.flatten() {
                    let p = PathBuf::from(s);
                    if !all.contains(&p) {
                        all.push(p);
                    }
                }
            }
        }
        all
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
        self.conn
            .execute(
                "INSERT INTO sessions (session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7)
                 ON CONFLICT(session_id) DO UPDATE SET
                    thread_id = COALESCE(excluded.thread_id, sessions.thread_id),
                    branch = COALESCE(excluded.branch, sessions.branch),
                    git_sha = COALESCE(excluded.git_sha, sessions.git_sha),
                    updated_at = MAX(sessions.updated_at, excluded.updated_at),
                    title = CASE WHEN ?8 THEN COALESCE(excluded.title, sessions.title)
                                 ELSE COALESCE(sessions.title, excluded.title) END",
                params![session_id, thread_id, agent, branch, git_sha, ts, title, overwrite_title],
            )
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
        let content = sanitize_content(raw_content);

        if let Some(explicit_seq) = seq {
            self.conn
                .execute(
                    "INSERT OR IGNORE INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![session_id, explicit_seq, ts, role, tool_name, content, files_touched],
                )
                .map_err(|e| format!("append_event failed: {e}"))?;
            return Ok(explicit_seq);
        }

        // Single-statement INSERT ... SELECT MAX(seq)+1 is atomic under SQLite's writer serialization.
        self.conn
            .query_row(
                "INSERT INTO events (session_id, seq, ts, role, tool_name, content, files_touched)
                 VALUES (
                     ?1,
                     (SELECT COALESCE(MAX(seq) + 1, 0) FROM events WHERE session_id = ?1),
                     ?2, ?3, ?4, ?5, ?6
                 )
                 RETURNING seq",
                params![session_id, ts, role, tool_name, content, files_touched],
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
            .prepare(
                "SELECT s.session_id, s.thread_id, s.agent, s.branch, s.git_sha, s.started_at, s.updated_at, s.title,
                        (SELECT COUNT(*) FROM events e WHERE e.session_id = s.session_id) AS event_count
                 FROM sessions s
                 WHERE (?1 IS NULL OR s.branch = ?1)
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
                })
            })
            .map_err(|e| format!("list_sessions query failed: {e}"))?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("row error: {e}"))?);
        }
        Ok(out)
    }

    pub fn search(
        &self,
        query: &str,
        branch: Option<&str>,
        role: Option<&str>,
        file: Option<&str>,
        since_ms: Option<i64>,
        limit: i64,
    ) -> Result<Vec<SearchHit>, String> {
        let limit = limit.clamp(1, 100);
        let file_like = file.map(|f| format!("%{f}%"));

        match self.run_fts_query(query, branch, role, file_like.as_deref(), since_ms, limit) {
            Ok(hits) => Ok(hits),
            Err(_) => {
                let escaped = escape_fts_query(query);
                self.run_fts_query(
                    &escaped,
                    branch,
                    role,
                    file_like.as_deref(),
                    since_ms,
                    limit,
                )
            }
        }
    }

    fn run_fts_query(
        &self,
        fts_query: &str,
        branch: Option<&str>,
        role: Option<&str>,
        file_like: Option<&str>,
        since_ms: Option<i64>,
        limit: i64,
    ) -> Result<Vec<SearchHit>, String> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT e.session_id, s.thread_id, e.seq, e.ts, s.agent, s.branch, e.role, e.tool_name, e.files_touched,
                        snippet(events_fts, 0, '[', ']', '...', 28) AS snip,
                        bm25(events_fts) AS score
                 FROM events_fts
                 JOIN events e ON e.id = events_fts.rowid
                 JOIN sessions s ON s.session_id = e.session_id
                 WHERE events_fts MATCH ?1
                   AND (?2 IS NULL OR s.branch = ?2)
                   AND (?3 IS NULL OR e.role = ?3)
                   AND (?4 IS NULL OR COALESCE(e.files_touched, '') LIKE ?4)
                   AND (?5 IS NULL OR e.ts >= ?5)
                 ORDER BY score ASC, e.ts DESC
                 LIMIT ?6",
            )
            .map_err(|e| format!("search prepare failed: {e}"))?;

        let rows = stmt
            .query_map(
                params![fts_query, branch, role, file_like, since_ms, limit],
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

    pub fn read_session(
        &self,
        session_id: &str,
        start_seq: i64,
        end_seq: i64,
        max_chars_per_event: usize,
    ) -> Result<Vec<EventRecord>, String> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT id, session_id, seq, ts, role, tool_name, content, files_touched
                 FROM events
                 WHERE session_id = ?1 AND seq BETWEEN ?2 AND ?3
                 ORDER BY seq ASC
                 LIMIT 200",
            )
            .map_err(|e| format!("read_session prepare failed: {e}"))?;

        let rows = stmt
            .query_map(params![session_id, start_seq, end_seq], |r| {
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
            .map_err(|e| format!("read_session query failed: {e}"))?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("read_session row error: {e}"))?);
        }
        Ok(out)
    }

    pub fn read_thread(
        &self,
        thread_id: &str,
        offset: i64,
        limit: i64,
        max_chars_per_event: usize,
    ) -> Result<Vec<EventRecord>, String> {
        let limit = limit.clamp(1, 200);
        let offset = offset.max(0);
        let mut stmt = self
            .conn
            .prepare(
                "SELECT e.id, e.session_id, e.seq, e.ts, e.role, e.tool_name, e.content, e.files_touched
                 FROM events e
                 JOIN sessions s ON s.session_id = e.session_id
                 WHERE s.thread_id = ?1
                 ORDER BY e.ts ASC, e.session_id ASC, e.seq ASC
                 LIMIT ?2 OFFSET ?3",
            )
            .map_err(|e| format!("read_thread prepare failed: {e}"))?;

        let rows = stmt
            .query_map(params![thread_id, limit, offset], |r| {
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
            .map_err(|e| format!("read_thread query failed: {e}"))?;

        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("read_thread row error: {e}"))?);
        }
        Ok(out)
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

pub fn read_only_query(db_path: &Path, sql: &str, max_rows: usize) -> Result<Vec<Value>, String> {
    let trimmed = sql.trim();
    let upper = trimmed.to_ascii_uppercase();
    if !(upper.starts_with("SELECT") || upper.starts_with("WITH") || upper.starts_with("EXPLAIN")) {
        return Err("only read-only SELECT / WITH / EXPLAIN queries are permitted".to_string());
    }

    let conn = Connection::open_with_flags(
        db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("failed to open read-only connection: {e}"))?;

    conn.execute_batch("PRAGMA query_only = ON; PRAGMA busy_timeout = 5000;")
        .map_err(|e| format!("failed to set read-only pragma: {e}"))?;

    // Guard against runaway user SQL freezing the single-threaded MCP server.
    let deadline = Instant::now() + QUERY_TIMEOUT;
    conn.progress_handler(1000, Some(move || Instant::now() >= deadline));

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
}

pub fn escape_fts_query(raw: &str) -> String {
    let tokens: Vec<String> = raw
        .split_whitespace()
        .filter(|t| !t.is_empty())
        .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
        .collect();
    if tokens.is_empty() {
        "\"\"".to_string()
    } else {
        tokens.join(" ")
    }
}

pub fn sanitize_content(input: &str) -> String {
    let redacted = redact_secrets(input);
    if redacted.len() > MAX_EVENT_CHARS {
        truncate_utf8(&redacted, MAX_EVENT_CHARS)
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

pub fn redact_secrets(input: &str) -> String {
    let mut out = redact_pem_blocks(input);
    for prefix in [
        "sk-ant-",
        "sk-proj-",
        "sk-",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "AKIA",
        "AIza",
        "Bearer ",
    ] {
        out = redact_token_prefix(&out, prefix, 16);
    }
    out
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'-'
}

fn redact_token_prefix(input: &str, prefix: &str, min_suffix_len: usize) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    let mut prev_byte: Option<u8> = None;

    while let Some(idx) = rest.find(prefix) {
        let before = &rest[..idx];
        let boundary_byte = before.as_bytes().last().copied().or(prev_byte);
        result.push_str(before);

        let at_word_boundary = boundary_byte.map(|b| !is_word_byte(b)).unwrap_or(true);
        let after_prefix = &rest[idx + prefix.len()..];
        let token_len = after_prefix
            .bytes()
            .take_while(|b| b.is_ascii_alphanumeric() || *b == b'_' || *b == b'-' || *b == b'.')
            .count();

        if at_word_boundary && token_len >= min_suffix_len {
            result.push_str(prefix);
            result.push_str("[REDACTED]");
            prev_byte = Some(b']');
            rest = &after_prefix[token_len..];
        } else {
            result.push_str(prefix);
            prev_byte = prefix.as_bytes().last().copied();
            rest = after_prefix;
        }
    }
    result.push_str(rest);
    result
}

fn redact_pem_blocks(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("-----BEGIN ") {
        let after_begin = &rest[start..];
        let line_end = after_begin.find('\n').unwrap_or(after_begin.len());
        let header_line = &after_begin[..line_end];
        let Some(header_pos) = header_line.find("PRIVATE KEY-----") else {
            result.push_str(&rest[..start + 11]);
            rest = &rest[start + 11..];
            continue;
        };
        result.push_str(&rest[..start]);
        let after_header = &after_begin[header_pos + 16..];
        if let Some(end_idx) = after_header.find("-----END ") {
            let tail = &after_header[end_idx..];
            let end_line_len = tail.find('\n').unwrap_or(tail.len());
            result.push_str("[PRIVATE KEY REDACTED]");
            rest = &tail[end_line_len..];
        } else {
            result.push_str("[PRIVATE KEY REDACTED]");
            rest = "";
        }
    }
    result.push_str(rest);
    result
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
            .search("refreshToken", None, None, Some("auth.rs"), None, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].session_id, "sess-1");
        assert_eq!(hits[0].thread_id.as_deref(), Some("thread-1"));

        let events = store.read_session("sess-1", 0, 10, 4096).unwrap();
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
}
