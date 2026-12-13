use crate::db::{
    escape_manual_component, exec_read_only_query, now_ms, open_existing_verified,
    open_read_only_verified, serialized_json_len, truncate_utf8, unescape_manual_component,
    EventRecord, QueryResult, ReadOptions, Store, RESPONSE_BUDGET, RESPONSE_RESERVE,
};
use crate::project::ProjectContext;
use crate::remote;
use crate::sync::sync_project_transcripts;
use rusqlite::Connection;
use serde::Serialize;
use serde_json::{json, Value};
use std::env;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

/// Fields stay alphabetically ordered so `db_path` is always first (used by search self-echo suppression).
#[derive(Serialize)]
struct ReadResponse<'a> {
    db_path: &'a Path,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_seq: Option<i64>,
    events: &'a [EventRecord],
    #[serde(skip_serializing_if = "Option::is_none")]
    next_start: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
    start_seq: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    thread_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    truncated: Option<bool>,
}

const SYNC_DEBOUNCE: Duration = Duration::from_millis(1500);
const BG_TICK: Duration = Duration::from_secs(45);
const BG_PULL_INTERVAL: Duration = Duration::from_secs(180);
const BG_NET_TIMEOUT: Duration = Duration::from_secs(15);
const BG_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);
/// Newest first; an unsupported request gets the newest.
const PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const SCHEMA_SUMMARY: &str = "Tables: sessions(session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title, machine_id), events(id, session_id, seq, ts, role, tool_name, content, files_touched), events_fts(content, files_touched), adopted_threads(thread_id, origin_root).";

const SERVER_INSTRUCTIONS: &str = "\
Full-text recall over this project's past sessions: Claude Code, Codex, Antigravity, git worktrees, and T3 threads it launched in other folders. \
Use it when context from another session isn't in the current code: many past sessions, content buried mid-conversation, another agent's work, or a cross-project thread. Skip otherwise to avoid bloating context. \
Start with `memory_search`; hits carry session_id, thread_id, seq, and title, and when known your current session is left out (`excluded_session`). \
Then `memory_read(thread_id, roles: [\"user\", \"assistant\"])` reads a thread from the start, or `memory_read(session_id, start_seq: <hit seq>)` reads from a hit; pass `next_start` back as `start_seq` for more. \
`memory_query` runs read-only SQL for structured lookups, e.g. every user turn in a thread or sessions that touched a file. \
Omit `branch` unless narrowing to local Claude/Codex sessions (`branch` is NULL for Antigravity and excludes adopted cross-project threads).";

struct McpServer {
    ctx: ProjectContext,
    store: Option<Store>,
    ro_conn: Option<Connection>,
    last_sync: Option<Instant>,
    worker: Option<RemoteWorker>,
}

impl McpServer {
    fn new(ctx: ProjectContext) -> Self {
        Self {
            ctx,
            store: None,
            ro_conn: None,
            last_sync: None,
            worker: None,
        }
    }

    fn wake(&mut self, msg: WorkerMsg) {
        if self.ctx.is_git() && (self.worker.is_some() || remote::target().is_some()) {
            let worker = self
                .worker
                .get_or_insert_with(|| RemoteWorker::start(self.ctx.clone()));
            let _ = worker.tx.send(msg);
        }
    }

    fn validate_project_dir(&mut self, args: &Value) -> Result<(), String> {
        let ctx = &mut self.ctx;
        let Some(val) = args.get("project_dir") else {
            return Ok(());
        };
        let Some(raw) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
            return Err(
                "invalid project_dir: expected a non-empty path within this project".to_string(),
            );
        };
        ctx.refresh_worktrees();
        if ctx.accepts_mcp_dir(Path::new(raw)) {
            Ok(())
        } else {
            Err(format!(
                "project_dir {} is outside the server project ({})",
                raw,
                ctx.canonical_root.display()
            ))
        }
    }

    fn open_store(
        &mut self,
        sync_mode: SyncMode,
    ) -> Result<(&mut Store, &mut ProjectContext), String> {
        let ctx = &mut self.ctx;
        if self.store.is_none() {
            self.store = Some(open_existing_verified(ctx)?);
        }
        let store = self.store.as_mut().unwrap();
        let should_sync = match sync_mode {
            SyncMode::Skip => false,
            SyncMode::Force => true,
            SyncMode::Debounced => self
                .last_sync
                .map(|t| t.elapsed() >= SYNC_DEBOUNCE)
                .unwrap_or(true),
        };
        if should_sync {
            sync_project_transcripts(store, ctx)?;
            self.last_sync = Some(Instant::now());
        }
        Ok((store, ctx))
    }

    fn run_read_only_query(&mut self, sql: &str, max_rows: usize) -> Result<QueryResult, String> {
        let conn = match &self.ro_conn {
            Some(conn) => conn,
            None => self.ro_conn.insert(open_read_only_verified(&self.ctx)?),
        };
        exec_read_only_query(conn, sql, max_rows)
    }
}

#[derive(Copy, Clone)]
enum SyncMode {
    Skip,
    Debounced,
    Force,
}

enum WorkerMsg {
    Pull,
    Push,
    Shutdown,
}

#[cfg(unix)]
type DbIdentity = (u64, u64);
#[cfg(not(unix))]
type DbIdentity = std::time::SystemTime;

#[derive(Default)]
struct TrackedRemote {
    store: Option<(Option<DbIdentity>, Store)>,
    last_pull: Option<Instant>,
    retry_at: Option<Instant>,
    failures: u32,
    pull: bool,
    push: bool,
}

impl TrackedRemote {
    fn run(&mut self, ctx: &mut ProjectContext, tick: bool, closing: bool) {
        if self.retry_at.is_some_and(|until| until > Instant::now()) {
            return;
        }
        let periodic = self.retry_at.take().is_some() || tick;
        let pull = (std::mem::take(&mut self.pull) || periodic)
            && self
                .last_pull
                .is_none_or(|t| t.elapsed() >= BG_PULL_INTERVAL);
        let push = std::mem::take(&mut self.push) || periodic || closing;
        if !pull && !push {
            return;
        }
        let Some(url) = remote::target() else {
            self.store = None;
            self.last_pull = Some(Instant::now());
            return;
        };
        let Ok(meta) = ctx.db_path.metadata() else {
            self.store = None;
            return;
        };
        // Reuse the T3 scan cache, but reopen a database replaced at the same path.
        #[cfg(unix)]
        let identity = {
            use std::os::unix::fs::MetadataExt;
            Some((meta.dev(), meta.ino()))
        };
        #[cfg(not(unix))]
        let identity = meta.created().ok();
        let reuse = identity.is_some()
            && self
                .store
                .as_ref()
                .is_some_and(|(stamp, _)| *stamp == identity);
        let scanned = reuse && !pull;
        if scanned {
            let store = &mut self.store.as_mut().unwrap().1;
            match sync_project_transcripts(store, ctx)
                .and_then(|_| remote::has_pending_push(store, &ctx.db_path, &url))
            {
                Ok(false) => {
                    self.failures = 0;
                    return;
                }
                Err(_) => return self.backoff(),
                Ok(true) => {}
            }
        }
        let Some(remote) = remote::Remote::configured(ctx, BG_NET_TIMEOUT) else {
            self.store = None;
            self.last_pull = Some(Instant::now());
            return;
        };
        if !reuse {
            self.store = open_existing_verified(ctx).ok().map(|s| (identity, s));
        }
        let Some((_, store)) = &mut self.store else {
            return;
        };
        if !scanned && sync_project_transcripts(store, ctx).is_err() {
            return self.backoff();
        }
        match remote.sync(store, pull) {
            Ok(stats) if stats.busy => {
                self.retry_at = Some(Instant::now() + Duration::from_millis(500));
            }
            Ok(_) => {
                self.failures = 0;
                if pull {
                    self.last_pull = Some(Instant::now());
                }
            }
            Err(_) => self.backoff(),
        }
    }

    fn backoff(&mut self) {
        let secs = (30u64 << self.failures.min(4)).min(300);
        self.failures = self.failures.saturating_add(1);
        self.retry_at = Some(Instant::now() + Duration::from_secs(secs));
    }
}

struct RemoteWorker {
    tx: mpsc::Sender<WorkerMsg>,
    done: mpsc::Receiver<()>,
}

impl RemoteWorker {
    fn start(ctx: ProjectContext) -> Self {
        let (tx, rx) = mpsc::channel();
        let (finished, done) = mpsc::channel();
        thread::spawn(move || {
            run_remote_worker(ctx, rx);
            let _ = finished.send(());
        });
        Self { tx, done }
    }
}

impl Drop for RemoteWorker {
    fn drop(&mut self) {
        // One budget for queued work, any in-flight Git command and the final flush.
        let _ = remote::SHUTDOWN_DEADLINE.set(Instant::now() + BG_SHUTDOWN_TIMEOUT);
        let _ = self.tx.send(WorkerMsg::Shutdown);
        let _ = self.done.recv_timeout(BG_SHUTDOWN_TIMEOUT);
    }
}

// Each server is pinned to one project. Never derive the worker's scope from tool arguments.
fn run_remote_worker(mut ctx: ProjectContext, rx: mpsc::Receiver<WorkerMsg>) {
    let mut task = TrackedRemote::default();
    let mut next_tick = Instant::now() + BG_TICK;
    let mut closing = false;
    loop {
        let next = task.retry_at.unwrap_or(next_tick).min(next_tick);
        let msg = rx.recv_timeout(next.saturating_duration_since(Instant::now()));
        if matches!(msg, Err(RecvTimeoutError::Disconnected)) {
            return;
        }
        for msg in msg.into_iter().chain(rx.try_iter()) {
            match msg {
                WorkerMsg::Pull => task.pull = true,
                WorkerMsg::Push => task.push = true,
                WorkerMsg::Shutdown => closing = true,
            }
        }
        if remote::shutdown_due() {
            return;
        }
        let tick = Instant::now() >= next_tick;
        if tick {
            next_tick = Instant::now() + BG_TICK;
        }
        task.run(&mut ctx, tick, closing);
        // A busy peer may have taken its snapshot just before our last append.
        if closing
            && task
                .retry_at
                .zip(remote::SHUTDOWN_DEADLINE.get())
                .is_none_or(|(retry, end)| retry >= *end)
        {
            return;
        }
    }
}

pub fn run_mcp_server() -> Result<(), String> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    let mut server = ProjectContext::resolve(None).map(McpServer::new);

    for line_res in stdin.lock().lines() {
        let line = match line_res {
            Ok(l) => l,
            Err(_) => break,
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                let err = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                });
                write_json(&mut out, &err)?;
                continue;
            }
        };

        let id = req.get("id").cloned();
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(Value::Null);

        if id.is_none() {
            continue;
        }
        let id = id.unwrap();

        let response = match method {
            "initialize" => {
                let requested = params.get("protocolVersion").and_then(Value::as_str);
                let version = PROTOCOL_VERSIONS
                    .iter()
                    .find(|v| Some(**v) == requested)
                    .unwrap_or(&PROTOCOL_VERSIONS[0]);
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": version,
                        "capabilities": {
                            "tools": {}
                        },
                        "serverInfo": {
                            "name": "rem",
                            "version": env!("CARGO_PKG_VERSION")
                        },
                        "instructions": SERVER_INSTRUCTIONS
                    }
                })
            }
            "ping" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {}
            }),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "tools": tool_definitions() }
            }),
            "tools/call" => {
                let name = params.get("name").and_then(Value::as_str).unwrap_or("");
                let args = params
                    .get("arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                let caller = matches!(name, "memory_search" | "memory_append")
                    .then(|| resolve_caller(&params))
                    .unwrap_or_default();
                let result = server.as_mut().map_err(|e| e.clone()).and_then(|s| {
                    let payload = dispatch_tool(s, name, &args, &caller)?;
                    // A read-only SQL request must never open a writer or run a migration.
                    match name {
                        "memory_query" => {}
                        "memory_append" => s.wake(WorkerMsg::Push),
                        _ if args.get("sync") != Some(&Value::Bool(false)) => {
                            s.wake(WorkerMsg::Pull)
                        }
                        _ => {}
                    }
                    Ok(payload)
                });
                match result {
                    Ok(payload) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": payload }]
                        }
                    }),
                    Err(msg) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "isError": true,
                            // Setup errors can echo a caller-supplied project path.
                            "content": [{ "type": "text", "text": truncate_utf8(&msg, 8192) }]
                        }
                    }),
                }
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {
                    "code": -32601,
                    "message": format!("method not found: {method}")
                }
            }),
        };

        write_json(&mut out, &response)?;
    }

    Ok(())
}

fn write_json<W: Write>(out: &mut W, val: &Value) -> Result<(), String> {
    serde_json::to_writer(&mut *out, val).map_err(|e| e.to_string())?;
    out.write_all(b"\n").map_err(|e| e.to_string())?;
    out.flush().map_err(|e| e.to_string())?;
    Ok(())
}

fn tool_definitions() -> Value {
    let role_enum = json!([
        "user",
        "assistant",
        "tool_call",
        "tool_result",
        "handoff",
        "decision",
        "note"
    ]);
    let project_dir_prop = json!({
        "type": "string",
        "description": "Optional directory within this server's project or one of its live worktrees; foreign paths are rejected."
    });
    json!([
        {
            "name": "memory_list_sessions",
            "description": "List recent sessions across all worktrees and agents (Claude Code, Codex, Antigravity).",
            "annotations": { "readOnlyHint": true },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "branch": { "type": "string", "description": "Local git branch filter (NULL for antigravity; excludes adopted threads)." },
                    "agent": { "type": "string" },
                    "thread_id": { "type": "string" },
                    "since_hours": { "type": "number", "minimum": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200, "default": 20 },
                    "project_dir": project_dir_prop,
                    "sync": { "type": "boolean" }
                }
            }
        },
        {
            "name": "memory_search",
            "description": "FTS5 BM25 search over past turns, tool logs, decisions, and handoffs (decisions/handoffs rank first). Returns snippets with session_id, thread_id, seq, and session title (leaving out the caller's own session as excluded_session when known); follow up with memory_read.",
            "annotations": { "readOnlyHint": true },
            "inputSchema": {
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": { "type": "string", "description": "Keywords, \"phrases\", AND/OR/NOT, or symbol/file/error strings." },
                    "branch": { "type": "string", "description": "Local git branch filter (NULL for antigravity; excludes adopted threads)." },
                    "role": { "type": "string", "enum": role_enum },
                    "file": { "type": "string", "description": "Substring filter on files_touched." },
                    "since_hours": { "type": "number", "minimum": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 15 },
                    "project_dir": project_dir_prop,
                    "sync": { "type": "boolean" }
                }
            }
        },
        {
            "name": "memory_read",
            "description": "Read verbatim turns by session seq or by offset in a role-filtered thread in time order. Omit end_seq for up to 21 events. Pass next_start as start_seq to continue, even within a range. truncated: true means the 256 KiB limit shortened the page.",
            "annotations": { "readOnlyHint": true },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "thread_id": { "type": "string" },
                    "start_seq": { "type": "integer", "minimum": 0, "default": 0 },
                    "end_seq": { "type": "integer", "minimum": 0, "description": "Inclusive end seq/offset (max 200 events). Omit to page with next_start." },
                    "roles": {
                        "type": "array",
                        "items": { "type": "string", "enum": role_enum },
                        "description": "Only return events with these roles."
                    },
                    "max_chars_per_event": { "type": "integer", "minimum": 0, "description": "Per-event cap for every role; 0 = full text. Default: full text, except tool_call/tool_result capped at 4000." },
                    "project_dir": project_dir_prop,
                    "sync": { "type": "boolean" }
                }
            }
        },
        {
            "name": "memory_query",
            "description": format!("Read-only SQLite (~2s, 256 KiB, no writes or sync). If truncated: true, select fewer columns or paginate with SQL. {SCHEMA_SUMMARY}"),
            "annotations": { "readOnlyHint": true },
            "inputSchema": {
                "type": "object",
                "required": ["sql"],
                "properties": {
                    "sql": { "type": "string" },
                    "max_rows": { "type": "integer", "minimum": 1, "maximum": 500, "default": 100 },
                    "project_dir": project_dir_prop
                }
            }
        },
        {
            "name": "memory_append",
            "description": "Append a handoff, decision, or note in a dedicated manual session. Read the returned session_id for notes alone or thread_id to include the transcript.",
            "annotations": { "destructiveHint": false },
            "inputSchema": {
                "type": "object",
                "required": ["content"],
                "properties": {
                    "content": { "type": "string" },
                    "role": { "type": "string", "enum": ["handoff", "decision", "note"], "default": "handoff" },
                    "session_id": { "type": "string", "description": "Provider or custom session to associate with the note, or a returned manual session ID to reuse." },
                    "thread_id": { "type": "string" },
                    "agent": { "type": "string", "default": "agent" },
                    "title": { "type": "string" },
                    "files_touched": { "type": "array", "items": { "type": "string" } },
                    "project_dir": project_dir_prop
                }
            }
        }
    ])
}

#[derive(Default)]
struct CallerIdentity {
    session_id: Option<String>,
    thread_id: Option<String>,
}

/// Resolve per call: a long-lived server can span a /clear or provider handoff.
fn resolve_caller(params: &Value) -> CallerIdentity {
    // Codex's native thread ID is the session ID in its rollout (shared server: per-call only).
    if let Some(id) = params["_meta"]["threadId"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return CallerIdentity {
            session_id: Some(id.to_owned()),
            thread_id: None,
        };
    }
    let env_id = |key| {
        env::var(key)
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    };
    let thread_id = env_id("T3CODE_THREAD_ID");
    if let Some(id) = env_id("CLAUDE_CODE_SESSION_ID") {
        return CallerIdentity {
            session_id: claude_live_session().or(Some(id)),
            thread_id,
        };
    }
    let session_id = thread_id.as_deref().and_then(|thread| {
        let home = PathBuf::from(env::var_os("HOME")?);
        crate::t3::active_session(&crate::t3::state_db_path(&home), thread)
    });
    CallerIdentity {
        session_id,
        thread_id,
    }
}

fn opt_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

enum CanonicalManualId {
    Session(String),
    Thread(String),
    Daily,
}

fn parse_canonical_manual_id(s: &str) -> Option<CanonicalManualId> {
    // A writable copy of a peer's manual session uses the same canonical base.
    let s = crate::db::native_session_id(s);
    if let Some(rest) = s.strip_prefix("rem~s~") {
        return unescape_manual_component(rest).map(CanonicalManualId::Session);
    }
    if let Some(rest) = s.strip_prefix("rem~t~") {
        return unescape_manual_component(rest).map(CanonicalManualId::Thread);
    }
    if let Some(rest) = s.strip_prefix("rem~d~") {
        let (day, branch) = rest.split_once('~')?;
        let parsed: i64 = day.parse().ok()?;
        if parsed.to_string() != day {
            return None;
        }
        unescape_manual_component(branch)?;
        return Some(CanonicalManualId::Daily);
    }
    None
}

struct ManualTarget {
    session_id: String,
    parent: Option<String>,
    fallback: Option<String>,
}

fn resolve_manual_target(
    arg_sid: Option<&str>,
    thread: Option<&str>,
    caller: &CallerIdentity,
    branch: Option<&str>,
    day: i64,
) -> Result<ManualTarget, String> {
    // An explicit thread without a session targets the thread's notes directly.
    let caller_sid = caller.session_id.as_deref().filter(|_| thread.is_none());
    if let Some(id) = arg_sid.or(caller_sid) {
        let (session_id, parent) = match arg_sid.and_then(parse_canonical_manual_id) {
            Some(CanonicalManualId::Thread(owner)) => {
                if let Some(other) = thread.filter(|t| *t != owner) {
                    return Err(format!(
                        "manual session '{id}' belongs to thread '{owner}', refusing to reassign to '{other}'"
                    ));
                }
                return Ok(ManualTarget {
                    session_id: id.into(),
                    parent: None,
                    fallback: Some(owner),
                });
            }
            Some(CanonicalManualId::Daily) => {
                return Ok(ManualTarget {
                    session_id: id.into(),
                    parent: None,
                    fallback: None,
                });
            }
            Some(CanonicalManualId::Session(parent)) => (id.to_owned(), parent),
            None => (
                format!("rem~s~{}", escape_manual_component(id)),
                id.to_owned(),
            ),
        };
        let fallback = caller
            .thread_id
            .clone()
            .filter(|_| caller_sid == Some(parent.as_str()));
        return Ok(ManualTarget {
            session_id,
            parent: Some(parent),
            fallback,
        });
    }
    if let Some(owner) = thread.or(caller.thread_id.as_deref()) {
        return Ok(ManualTarget {
            session_id: format!("rem~t~{}", escape_manual_component(owner)),
            parent: None,
            fallback: Some(owner.to_owned()),
        });
    }
    let branch = branch.filter(|s| !s.trim().is_empty()).unwrap_or("local");
    Ok(ManualTarget {
        session_id: format!("rem~d~{day}~{}", escape_manual_component(branch)),
        parent: None,
        fallback: None,
    })
}

#[cfg(unix)]
fn claude_live_session() -> Option<String> {
    let home = env::var("HOME").ok()?;
    let pid = std::os::unix::process::parent_id();
    let path = PathBuf::from(home).join(format!(".claude/sessions/{pid}.json"));
    let json: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    json["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(String::from)
}

#[cfg(not(unix))]
fn claude_live_session() -> Option<String> {
    None
}

fn dispatch_tool(
    server: &mut McpServer,
    name: &str,
    args: &Value,
    caller: &CallerIdentity,
) -> Result<String, String> {
    server.validate_project_dir(args)?;
    let sync_mode = match args.get("sync").and_then(Value::as_bool) {
        Some(false) => SyncMode::Skip,
        Some(true) => SyncMode::Force,
        None => SyncMode::Debounced,
    };

    match name {
        "memory_list_sessions" => {
            let (store, ctx) = server.open_store(sync_mode)?;
            let branch = args.get("branch").and_then(Value::as_str);
            let agent = args.get("agent").and_then(Value::as_str);
            let thread_id = args.get("thread_id").and_then(Value::as_str);
            let since_ms = args
                .get("since_hours")
                .and_then(Value::as_f64)
                .map(|h| now_ms() - (h * 3_600_000.0) as i64);
            let limit = args.get("limit").and_then(Value::as_i64).unwrap_or(20);
            let sessions = store.list_sessions(branch, agent, thread_id, since_ms, limit)?;
            let out = json!({
                "db_path": ctx.db_path,
                "canonical_root": ctx.canonical_root,
                "sessions": sessions
            });
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_search" => {
            let caller = caller.session_id.as_deref();
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .ok_or("missing required argument: query")?;
            let (store, ctx) = server.open_store(sync_mode)?;
            let branch = args.get("branch").and_then(Value::as_str);
            let role = args.get("role").and_then(Value::as_str);
            let file = args.get("file").and_then(Value::as_str);
            let since_ms = args
                .get("since_hours")
                .and_then(Value::as_f64)
                .map(|h| now_ms() - (h * 3_600_000.0) as i64);
            let limit = args.get("limit").and_then(Value::as_i64).unwrap_or(15);
            let hits = store.search(query, branch, role, file, since_ms, caller, limit)?;
            // Antigravity and adopted sessions have no local branch, so `branch` silently hides them.
            let branch_hid_matches = hits.is_empty()
                && branch.is_some()
                && !store
                    .search(query, None, role, file, since_ms, caller, 1)?
                    .is_empty();
            let mut out = json!({
                "db_path": ctx.db_path,
                "query": query,
                "hits": hits
            });
            if let Some(sid) = caller {
                out["excluded_session"] = json!(sid);
            }
            if branch_hid_matches {
                out["hint"] = json!("0 hits with `branch`, but matches exist without it (Antigravity and adopted sessions have no branch). Retry omitting `branch`.");
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_read" => {
            let session_id = args.get("session_id").and_then(Value::as_str);
            let thread_id = args.get("thread_id").and_then(Value::as_str);
            if session_id.is_none() && thread_id.is_none() {
                return Err("missing required argument: session_id or thread_id".to_string());
            }
            let (store, ctx) = server.open_store(sync_mode)?;
            let start_seq = args
                .get("start_seq")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                .max(0);
            let end_seq = args.get("end_seq").and_then(Value::as_i64);
            let roles: Vec<&str> = args
                .get("roles")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            // An explicit cap applies to every event; the default caps only tool dumps.
            let explicit_cap = args
                .get("max_chars_per_event")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let mut resp = ReadResponse {
                db_path: &ctx.db_path,
                end_seq,
                events: &[],
                next_start: None,
                session_id: if thread_id.is_some() {
                    None
                } else {
                    session_id
                },
                start_seq,
                thread_id,
                truncated: None,
            };
            // Even an empty page echoes the ID. Only nonempty pages need pagination fields.
            let remaining = RESPONSE_BUDGET
                .checked_sub(serialized_json_len(&resp)?)
                .ok_or("memory_read metadata exceeds the 256 KiB response budget")?;
            let opts = ReadOptions {
                max_chars_per_event: explicit_cap,
                max_bytes: Some(remaining.saturating_sub(RESPONSE_RESERVE)),
            };
            let page = if let Some(tid) = thread_id {
                store.read_thread(tid, start_seq, end_seq, opts, &roles)?
            } else {
                store.read_session(session_id.unwrap(), start_seq, end_seq, opts, &roles)?
            };
            resp.events = &page.events;
            resp.next_start = page.next_start;
            resp.truncated = page.truncated.then_some(true);
            serde_json::to_string(&resp).map_err(|e| e.to_string())
        }
        "memory_query" => {
            let sql = args
                .get("sql")
                .and_then(Value::as_str)
                .ok_or("missing required argument: sql")?;
            let max_rows = args.get("max_rows").and_then(Value::as_u64).unwrap_or(100) as usize;
            let res = server
                .run_read_only_query(sql, max_rows)
                .map_err(|e| format!("{e}. {SCHEMA_SUMMARY}"))?;
            let mut out = json!({"row_count": res.rows.len()});
            out["rows"] = Value::Array(res.rows);
            if res.truncated {
                out["truncated"] = json!(true);
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_append" => {
            let content = args
                .get("content")
                .and_then(Value::as_str)
                .ok_or("missing required argument: content")?;
            let (store, ctx) = server.open_store(SyncMode::Skip)?;
            ctx.refresh_git_head();
            let role = opt_str(args, "role").unwrap_or("handoff");
            let agent = opt_str(args, "agent").unwrap_or("agent");
            let title = opt_str(args, "title");
            let arg_sid = opt_str(args, "session_id");
            let arg_thread = opt_str(args, "thread_id");
            let ts = now_ms();
            let day_bucket = ts / 86_400_000;
            let target = resolve_manual_target(
                arg_sid,
                arg_thread,
                caller,
                ctx.branch.as_deref(),
                day_bucket,
            )?;

            let files_joined = args
                .get("files_touched")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .filter(|s| !s.is_empty());

            let (session_id, seq, resolved_thread_id) = store.append_manual_event(
                &target.session_id,
                target.parent.as_deref(),
                arg_thread,
                target.fallback.as_deref(),
                agent,
                ctx.branch.as_deref(),
                ctx.git_sha.as_deref(),
                ts,
                title,
                role,
                content,
                files_joined.as_deref(),
            )?;

            let mut out = json!({
                "ok": true,
                "db_path": ctx.db_path,
                "session_id": session_id,
                "seq": seq,
                "role": role
            });
            if let Some(tid) = resolved_thread_id {
                out["thread_id"] = json!(tid);
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        other => Err(format!("unknown tool: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_tick_and_shutdown_skip_git_and_lock() {
        use crate::project::tests::{git, temp_dir};
        use std::{env, fs, process::Command};
        let Some(root) = env::var_os("REM_TEST_WORKER") else {
            let root = temp_dir("idle-worker");
            let status = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "mcp::tests::idle_tick_and_shutdown_skip_git_and_lock",
                ])
                .env("REM_TEST_WORKER", &root)
                .env("HOME", &root)
                .env("T3CODE_HOME", root.join("t3"))
                .env("REM_REMOTE", root.join("memory.git"))
                .env("REM_DATA_DIR", root.join("data"))
                .env_remove("REM_DB_PATH")
                .env("GIT_TRACE2_EVENT", root.join("trace"))
                .status()
                .unwrap();
            fs::remove_dir_all(root).unwrap();
            assert!(status.success());
            return;
        };
        let root = PathBuf::from(root);
        let repo = root.join("project");
        git(&root.join("memory.git"), &["init", "--bare", "-q"]);
        git(&repo, &["init", "-q"]);
        git(&repo, &["remote", "add", "origin", "git@host:org/app"]);
        let mut ctx = ProjectContext::resolve(Some(&repo)).unwrap();
        drop(Store::open(&ctx.db_path).unwrap());
        let mut worker = TrackedRemote::default();
        worker.run(&mut ctx, true, false);
        assert!(worker.store.is_some() && worker.failures == 0);
        let trace = root.join("trace");
        assert!(trace.metadata().unwrap().len() > 0);
        fs::write(&trace, "").unwrap();
        let lock = fs::File::open(ctx.db_path.with_extension("sync.lock")).unwrap();
        lock.lock().unwrap();
        worker.run(&mut ctx, true, false);
        worker.run(&mut ctx, false, true);
        assert!(worker.retry_at.is_none());
        assert_eq!(trace.metadata().unwrap().len(), 0);
    }

    #[test]
    fn codex_metadata_identifies_each_caller_on_a_shared_server() {
        for id in ["first", "second"] {
            let params = json!({"_meta": {"threadId": id}, "arguments": {"thread_id": "other"}});
            assert_eq!(resolve_caller(&params).session_id.as_deref(), Some(id));
        }
    }

    struct TestProject {
        dir: PathBuf,
        server: McpServer,
    }

    impl TestProject {
        fn new(name: &str) -> Self {
            let dir = crate::project::tests::temp_dir(name);
            let mut ctx = ProjectContext::resolve(Some(&dir)).unwrap();
            ctx.db_path = dir.join("rem.db");
            ctx.db_is_override = true;
            let store = crate::db::open_or_init_verified(&ctx).unwrap();
            let mut server = McpServer::new(ctx);
            server.store = Some(store);
            Self { dir, server }
        }

        fn store(&self) -> &Store {
            self.server.store.as_ref().unwrap()
        }

        fn raw(
            &mut self,
            name: &str,
            mut args: Value,
            caller: Option<&str>,
        ) -> Result<String, String> {
            args["project_dir"] = json!(self.dir);
            args["sync"] = json!(false);
            let caller = CallerIdentity {
                session_id: caller.map(String::from),
                thread_id: None,
            };
            let text = dispatch_tool(&mut self.server, name, &args, &caller)?;
            // Check the actual serialized payload and the prefixes used to suppress self-echoes.
            let prefix = match name {
                "memory_read" => "{\"db_path\":",
                "memory_query" => "{\"row_count\":",
                _ => return Ok(text),
            };
            assert!(text.len() <= RESPONSE_BUDGET);
            assert!(text.starts_with(prefix));
            Ok(text)
        }

        fn call(&mut self, name: &str, args: Value) -> Value {
            serde_json::from_str(&self.raw(name, args, None).unwrap()).unwrap()
        }
    }

    impl Drop for TestProject {
        fn drop(&mut self) {
            self.server.ro_conn = None;
            self.server.store = None;
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[test]
    fn search_branch_hint_and_read_roles() {
        let mut project = TestProject::new("mcp");
        let store = project.store();
        store.seed_session("ag-1", Some("t-1"), "antigravity", 1000);
        store
            .append_event(
                "ag-1",
                Some(0),
                1001,
                "tool_result",
                None,
                "raw tool output",
                None,
            )
            .unwrap();
        store
            .append_event(
                "ag-1",
                Some(1),
                1002,
                "decision",
                None,
                "OOM fix uses streaming.",
                None,
            )
            .unwrap();

        // A branch filter hides Antigravity (branch=NULL) sessions; the hint says so.
        let args = json!({"query": "OOM", "branch": "main"});
        let search = project.call("memory_search", args.clone());
        assert!(search["hits"].as_array().unwrap().is_empty());
        assert!(search.get("excluded_session").is_none());
        assert!(search["hint"]
            .as_str()
            .unwrap()
            .contains("omitting `branch`"));

        // If the only match is the caller, the branch hint stays quiet.
        let raw = project.raw("memory_search", args, Some("ag-1")).unwrap();
        let self_only: Value = serde_json::from_str(&raw).unwrap();
        assert!(self_only["hits"].as_array().unwrap().is_empty());
        assert_eq!(self_only["excluded_session"], "ag-1");
        assert!(self_only.get("hint").is_none());

        // Thread offsets apply after filtering, so 0..=0 finds the decision.
        let read = project.call(
            "memory_read",
            json!({"session_id": "ag-1", "roles": ["decision"]}),
        );
        assert_eq!(read["events"].as_array().unwrap().len(), 1);
        let args = json!({"thread_id": "t-1", "start_seq": 0, "end_seq": 0, "roles": ["decision"]});
        let thread = project.call("memory_read", args);
        assert_eq!(thread["events"], read["events"]);
        assert_eq!(thread["events"][0]["role"], "decision");
    }

    #[test]
    fn read_pages_after_role_filter_returns_full_prose_and_titles_hits() {
        let mut project = TestProject::new("mcp-read");
        let store = project.store();
        store
            .upsert_session(
                "s1",
                Some("t-1"),
                "antigravity",
                None,
                None,
                1000,
                Some("Bio roadmap"),
                false,
            )
            .unwrap();
        store.seed_session("s1:subagent:a", None, "claude-code", 1000);
        // 33 tool results, then a long roadmap answer at seq 33.
        for seq in 0..33 {
            store
                .append_event(
                    "s1",
                    Some(seq),
                    1000 + seq,
                    "tool_result",
                    Some("read"),
                    &"x".repeat(5000),
                    Some("src/db.rs"),
                )
                .unwrap();
        }
        let roadmap = format!("roadmap {}", "y".repeat(6000));
        store
            .append_event("s1", Some(33), 2000, "assistant", None, &roadmap, None)
            .unwrap();
        store
            .append_event(
                "s1:subagent:a",
                Some(0),
                2001,
                "assistant",
                None,
                "subagent roadmap notes",
                None,
            )
            .unwrap();

        // Roles filter before the page limit, so prose past raw seq 20 is reached, uncapped.
        let prose = project.call(
            "memory_read",
            json!({"session_id": "s1", "roles": ["user", "assistant"]}),
        );
        assert_eq!(prose["events"].as_array().unwrap().len(), 1);
        assert_eq!(prose["events"][0]["seq"], 33);
        assert_eq!(prose["events"][0]["content"], roadmap);
        assert!(prose.get("next_start").is_none() && prose.get("end_seq").is_none());

        // Unfiltered reads page at 21 with next_start, keep the 4000 cap, and lead with db_path.
        let raw_text = project
            .raw("memory_read", json!({"session_id": "s1"}), None)
            .unwrap();
        let raw: Value = serde_json::from_str(&raw_text).unwrap();
        assert_eq!(raw["events"].as_array().unwrap().len(), 21);
        assert_eq!(raw["next_start"], 21);
        assert!(raw["events"][0]["content"].as_str().unwrap().len() < 4100);
        let last = project.call("memory_read", json!({"session_id": "s1", "start_seq": 21}));
        assert_eq!(last["events"].as_array().unwrap().len(), 13);
        assert!(last.get("next_start").is_none());

        // Reading from a hit without roles still returns prose in full.
        let from_hit = project.call("memory_read", json!({"session_id": "s1", "start_seq": 33}));
        assert_eq!(from_hit["events"][0]["content"], roadmap);

        // A single-event read returns full text; an explicit cap still wins.
        let one = project.call(
            "memory_read",
            json!({"session_id": "s1", "start_seq": 33, "end_seq": 33}),
        );
        assert_eq!(one["events"][0]["content"], roadmap);
        let capped = project.call(
            "memory_read",
            json!({"session_id": "s1", "start_seq": 33, "end_seq": 33, "max_chars_per_event": 100}),
        );
        assert!(capped["events"][0]["content"].as_str().unwrap().len() < 200);

        // Thread pages report the next offset, including at an exact page boundary.
        let page = project.call(
            "memory_read",
            json!({"thread_id": "t-1", "start_seq": 0, "end_seq": 32}),
        );
        assert_eq!(page["events"].as_array().unwrap().len(), 33);
        assert_eq!(page["events"][0], raw["events"][0]);
        assert_eq!(page["next_start"], 33);
        assert!(page.get("truncated").is_none());
        let tail = project.call(
            "memory_read",
            json!({"thread_id": "t-1", "start_seq": 33, "end_seq": 33}),
        );
        assert_eq!(tail["events"], one["events"]);
        assert!(tail.get("next_start").is_none());

        // Hits carry the session title; subagents inherit their parent's.
        let hits = project.call("memory_search", json!({"query": "roadmap"}));
        let titles: Vec<_> = hits["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| (h["session_id"].as_str().unwrap(), h["title"].as_str()))
            .collect();
        assert!(titles.contains(&("s1", Some("Bio roadmap"))));
        assert!(titles.contains(&("s1:subagent:a", Some("Bio roadmap"))));
        assert!(hits.get("excluded_session").is_none());

        // Caller exclusion reports excluded_session and keeps subagents searchable.
        let raw = project
            .raw("memory_search", json!({"query": "roadmap"}), Some("s1"))
            .unwrap();
        let excluded: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(excluded["excluded_session"], "s1");
        let excluded_sids: Vec<_> = excluded["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["session_id"].as_str().unwrap())
            .collect();
        assert_eq!(excluded_sids, vec!["s1:subagent:a"]);

        // A memory_read result ingested as a tool_result is hidden from default search.
        let store = project.store();
        store.seed_session("echo", None, "claude-code", 3000);
        store
            .append_event("echo", Some(0), 3000, "tool_result", None, &raw_text, None)
            .unwrap();
        let echo_hits = store
            .search("db_path", None, None, None, None, None, 10)
            .unwrap();
        assert!(echo_hits.is_empty());
    }

    #[test]
    fn read_metadata_must_fit_even_on_empty_pages() {
        let mut project = TestProject::new("metadata");
        for key in ["session_id", "thread_id"] {
            let overhead = project
                .raw("memory_read", json!({(key): ""}), None)
                .unwrap()
                .len();
            let mut id = "x".repeat(RESPONSE_BUDGET - overhead);
            let exact = project
                .raw("memory_read", json!({(key): id}), None)
                .unwrap();
            assert_eq!(exact.len(), RESPONSE_BUDGET);
            if key == "thread_id" {
                let args = json!({"session_id": "short", "thread_id": id, "content": "test"});
                project.call("memory_append", args);
                let err = project
                    .raw("memory_read", json!({"thread_id": id}), None)
                    .unwrap_err();
                assert!(err.contains(" 0 bytes available"));
            }
            id.pop();
            id.push('"'); // One extra byte after JSON escaping.
            let result = project.raw("memory_read", json!({(key): id}), None);
            assert!(matches!(result, Err(e) if e.contains("budget") && e.len() <= RESPONSE_BUDGET));
        }
    }

    #[test]
    fn read_resumes_at_the_first_omitted_event() {
        let mut project = TestProject::new("pages");
        let store = project.store();
        let text = "p".repeat(30_000);
        let mut expected = Vec::new();
        for (sid, count, ts) in [("s1", 12, 1000), ("s2", 4, 2000)] {
            store.seed_session(sid, Some("t"), "codex", ts);
            for i in 0..count {
                let seq = 2 * i;
                store
                    .append_event(sid, Some(seq), ts + seq, "tool_result", None, &text, None)
                    .unwrap();
                store
                    .append_event(
                        sid,
                        Some(seq + 1),
                        ts + seq + 1,
                        "assistant",
                        None,
                        &text,
                        None,
                    )
                    .unwrap();
                expected.push(json!([sid, seq + 1]));
            }
        }

        // Sparse session seqs and thread offsets must both resume without gaps or duplicates.
        for (key, id, end, count) in [("session_id", "s1", 23, 12), ("thread_id", "t", 15, 16)] {
            let mut seen = Vec::new();
            let mut start = 0;
            loop {
                let args =
                    json!({(key): id, "roles": ["assistant"], "start_seq": start, "end_seq": end});
                let page = project.call("memory_read", args);
                for event in page["events"].as_array().unwrap() {
                    seen.push(json!([event["session_id"], event["seq"]]));
                }
                let Some(next) = page["next_start"].as_i64() else {
                    assert!(page.get("truncated").is_none());
                    break;
                };
                assert_eq!(page["truncated"], true);
                assert!(next > start);
                start = next;
            }
            assert!(start > 0);
            assert_eq!(seen, expected[..count]);
        }

        let mut tools = json!({"session_id": "s1", "end_seq": 23, "roles": ["tool_result"]});
        let page = project.call("memory_read", tools.clone());
        assert_eq!(page["events"].as_array().unwrap().len(), 12);
        assert!(page.get("next_start").is_none() && page.get("truncated").is_none());
        tools["max_chars_per_event"] = json!(0);
        let full = project.call("memory_read", tools);
        assert_eq!(full["truncated"], true);
        assert_eq!(
            full["events"][0]["content"].as_str().unwrap().len(),
            text.len()
        );
        assert!(full["next_start"].as_i64().unwrap() < 24);

        // A single event can exceed the budget through metadata alone.
        let files = "f".repeat(300_000);
        project
            .store()
            .append_event("s1", Some(24), 3000, "user", None, "x", Some(&files))
            .unwrap();
        let args = json!({"session_id": "s1", "start_seq": 24});
        assert!(project
            .raw("memory_read", args, None)
            .unwrap_err()
            .contains("first event"));
    }

    #[test]
    fn query_bounds_rows_escaped_json_and_diagnostics() {
        let mut project = TestProject::new("query");
        for (sql, truncated) in [("VALUES (1),(2)", false), ("VALUES (1),(2),(3)", true)] {
            let result = project.call("memory_query", json!({"sql": sql, "max_rows": 2}));
            assert_eq!(result["row_count"], 2);
            assert_eq!(result["rows"].as_array().unwrap().len(), 2);
            assert_eq!(
                result.get("truncated"),
                truncated.then_some(&Value::Bool(true))
            );
        }

        // Quotes double in JSON. One 9-column row fits, two rows or 18 columns do not.
        let columns = |n| {
            (0..n)
                .map(|i| format!("printf('%.*c',8000,char(34)) AS c{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let sql = format!("SELECT {} FROM (VALUES(1),(2))", columns(9));
        let raw = project
            .raw("memory_query", json!({"sql": sql}), None)
            .unwrap();
        let result: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(result["row_count"], 1);
        assert_eq!(result["truncated"], true);
        let sql = format!("SELECT {}", columns(18));
        let err = project
            .raw("memory_query", json!({"sql": sql}), None)
            .unwrap_err();
        assert!(err.contains("first query row"));

        let store = project.store();
        store.seed_session("echo", None, "codex", 0);
        store
            .append_event("echo", None, 1, "tool_result", None, &raw, None)
            .unwrap();
        assert!(store
            .search("row_count", None, None, None, None, None, 10)
            .unwrap()
            .is_empty());

        // SQLite echoes the entire computed invalid path. Keep the schema hint after clipping it.
        let sql = "SELECT json_extract('{}', replace(printf('%.*c', 100000, 'x'), 'x', '🦀'))";
        let err = project
            .raw("memory_query", json!({"sql": sql}), None)
            .unwrap_err();
        assert!(err.len() <= RESPONSE_BUDGET && err.contains("[truncated"));
        assert!(err.starts_with("SQL row error:") && err.ends_with(SCHEMA_SUMMARY));
        let args = json!({"sql": "SELECT nope FROM sessions"});
        assert!(project
            .raw("memory_query", args, None)
            .unwrap_err()
            .ends_with(SCHEMA_SUMMARY));
    }

    #[test]
    fn scope_is_checked_before_open_and_tracks_live_worktrees() {
        use crate::project::tests::{git, temp_dir};
        let base = temp_dir("mcp-scope");
        let repo = base.join("repo");
        let wt = base.join("linked");
        git(&repo, &["init", "-q"]);
        let ctx = ProjectContext::resolve(Some(&repo)).unwrap();
        let mut server = McpServer::new(ctx);
        for tool in tool_definitions().as_array().unwrap() {
            let name = tool["name"].as_str().unwrap();
            let err = dispatch_tool(
                &mut server,
                name,
                &json!({"project_dir":base}),
                &CallerIdentity::default(),
            )
            .unwrap_err();
            assert!(err.contains("outside the server project"), "{name}: {err}");
        }
        for bad in [
            json!(""),
            json!("   "),
            json!("."),
            json!(repo.join("missing")),
            json!(123),
        ] {
            assert!(server
                .validate_project_dir(&json!({"project_dir":bad}))
                .is_err());
        }
        assert!(server.store.is_none() && server.ro_conn.is_none());

        let args = json!({"project_dir":wt});
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                "--orphan",
                "-b",
                "linked",
                wt.to_str().unwrap(),
            ],
        );
        server.validate_project_dir(&args).unwrap();
        git(
            &repo,
            &["worktree", "remove", "--force", wt.to_str().unwrap()],
        );
        git(&wt, &["init", "-q"]);
        assert!(server.validate_project_dir(&args).is_err());
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn memory_query_never_opens_a_writer_or_migrates() {
        use rusqlite::hooks::{AuthContext, Authorization};

        let dir = crate::project::tests::temp_dir("mcp-readonly");
        let mut ctx = ProjectContext::resolve(Some(&dir)).unwrap();
        ctx.db_path = dir.join("legacy.db");
        ctx.db_is_override = false;
        let db = Connection::open(&ctx.db_path).unwrap();
        db.execute_batch("PRAGMA user_version = 3").unwrap();
        let mut server = McpServer::new(ctx);
        let args = json!({"sql":"SELECT 1 AS n","sync":true});
        let out = dispatch_tool(
            &mut server,
            "memory_query",
            &args,
            &CallerIdentity::default(),
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&out).unwrap()["rows"][0]["n"],
            1
        );
        assert!(server.store.is_none() && server.last_sync.is_none());
        let ro = server.ro_conn.take().unwrap();
        assert!(ro.is_readonly(rusqlite::DatabaseName::Main).unwrap());
        assert!(ro.execute_batch("PRAGMA query_only = OFF").is_err());
        // Inspect the setting only after detaching this test connection from the server.
        ro.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
        assert!(ro
            .query_row("PRAGMA query_only", [], |r| r.get::<_, bool>(0))
            .unwrap());
        assert_eq!(
            db.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            3
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn memory_append_uses_writable_manual_ids_and_pins_confirmed_owners() {
        let mut p = TestProject::new("append");
        p.store().conn().execute_batch(
            "INSERT INTO sessions (session_id, thread_id, agent, started_at, updated_at, machine_id)
             VALUES ('remote-sess', 'shared-thread', 'claude-code', 1000, 1000, 'peer'),
                    ('rem~s~remote-sess', 'peer-thread', 'agent', 1000, 1000, 'peer');
             INSERT INTO events (session_id, seq, ts, role, content, is_remote)
             VALUES ('remote-sess', 0, 1001, 'assistant', 'from peer', 1);"
        ).unwrap();
        let note = p.call(
            "memory_append",
            json!({"session_id":"remote-sess", "content":"follow-up"}),
        );
        let sid = note["session_id"].as_str().unwrap();
        assert!(sid.starts_with("rem~s~remote-sess:local:"));
        assert_eq!(note["thread_id"], "shared-thread");
        let page = p.call("memory_read", json!({"thread_id":"shared-thread"}));
        assert_eq!(page["events"].as_array().unwrap().len(), 2);
        let confirm = p.call(
            "memory_append",
            json!({"session_id":sid, "thread_id":"shared-thread","content":"pin"}),
        );
        assert_eq!(confirm["session_id"], sid);
        assert_eq!(confirm["seq"], 1);
        p.store()
            .upsert_session(
                "remote-sess",
                Some("corrected"),
                "codex",
                None,
                None,
                2,
                None,
                false,
            )
            .unwrap();
        let err = p
            .raw(
                "memory_append",
                json!({"session_id":sid,"thread_id":"corrected","content":"conflict"}),
                None,
            )
            .unwrap_err();
        assert!(err.contains("refusing to reassign"));
        let page = p.call("memory_read", json!({"session_id":sid}));
        assert_eq!(page["events"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn manual_ids_round_trip_and_reject_conflicting_threads() {
        let mut p = TestProject::new("note-ids");
        for (args, prefix) in [
            (
                json!({"content":"a","session_id":"id:%~"}),
                "rem~s~id%3A%25%7E",
            ),
            (
                json!({"content":"b","thread_id":"mcp:launch:abc%1~2"}),
                "rem~t~mcp%3Alaunch%3Aabc%251%7E2",
            ),
            (json!({"content":"c"}), "rem~d~"),
        ] {
            let note = p.call("memory_append", args);
            let sid = note["session_id"].as_str().unwrap();
            assert!(sid.starts_with(prefix));
            let next = p.call("memory_append", json!({"content":"again","session_id":sid}));
            assert_eq!(next["session_id"], sid);
            assert_eq!(next["seq"], 1);
        }
        let bad = json!({"session_id":"rem~t~fresh", "thread_id":"other", "content":"bad"});
        assert!(p
            .raw("memory_append", bad, None)
            .unwrap_err()
            .contains("refusing to reassign"));
    }
}
