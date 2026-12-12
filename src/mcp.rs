use crate::db::{now_ms, truncate_utf8, Store};
use crate::project::ProjectContext;
use crate::remote;
use crate::sync::sync_project_transcripts;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::env;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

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

struct CachedProject {
    ctx: ProjectContext,
    store: Store,
    last_sync: Option<Instant>,
}

type ProjectCache = HashMap<PathBuf, CachedProject>;

#[derive(Copy, Clone)]
enum SyncMode {
    Skip,
    Debounced,
    Force,
}

enum WorkerMsg {
    Wake { db: PathBuf, root: PathBuf, push: bool },
    Shutdown,
}

#[derive(Default)]
struct TrackedRemote {
    root: PathBuf,
    store: Option<(Option<SystemTime>, Store)>,
    last_pull: Option<Instant>,
    retry_at: Option<Instant>,
    failures: u32,
    wake: bool,
    push: bool,
}

impl TrackedRemote {
    fn run(&mut self, db: &Path, tick: bool, closing: bool) {
        if self.retry_at.is_some_and(|until| until > Instant::now()) {
            return;
        }
        let retry = self.retry_at.take().is_some();
        let pull = (self.wake || tick || retry)
            && self.last_pull.is_none_or(|t| t.elapsed() >= BG_PULL_INTERVAL);
        self.wake = false;
        if !std::mem::take(&mut self.push) && !pull && !tick && !retry && !closing {
            return;
        }
        let Some(url) = remote::target() else {
            self.store = None;
            return;
        };
        let Ok(mut ctx) = ProjectContext::resolve(Some(&self.root)) else { return };
        if ctx.db_path != db {
            return;
        }
        let Some(remotes) = ctx.remotes() else {
            self.last_pull = Some(Instant::now());
            return;
        };
        let Ok(meta) = db.metadata() else {
            self.store = None;
            return;
        };
        // Reuse the T3 scan cache, but reopen a database replaced at the same path.
        let created = meta.created().ok();
        if created.is_none() || self.store.as_ref().is_none_or(|(stamp, _)| *stamp != created) {
            self.store = Store::open(db).ok().map(|s| (created, s));
        }
        let Some((_, store)) = &mut self.store else { return };
        let _ = sync_project_transcripts(store, &mut ctx);
        match remote::sync_target(store, db, &remotes, &url, pull, BG_NET_TIMEOUT) {
            Ok(stats) if stats.busy => {
                self.retry_at = Some(Instant::now() + Duration::from_millis(500));
            }
            Ok(_) => {
                self.failures = 0;
                if pull {
                    self.last_pull = Some(Instant::now());
                }
            }
            Err(_) => {
                let secs = (30u64 << self.failures.min(4)).min(300);
                self.failures = self.failures.saturating_add(1);
                self.retry_at = Some(Instant::now() + Duration::from_secs(secs));
            }
        }
    }
}

struct RemoteWorker {
    tx: mpsc::Sender<WorkerMsg>,
    done: mpsc::Receiver<()>,
}

impl RemoteWorker {
    fn start() -> Self {
        let (tx, rx) = mpsc::channel();
        let (finished, done) = mpsc::channel();
        thread::spawn(move || {
            run_remote_worker(rx);
            let _ = finished.send(());
        });
        Self { tx, done }
    }

    fn wake(&self, ctx: &ProjectContext, push: bool) {
        let _ = self.tx.send(WorkerMsg::Wake {
            db: ctx.db_path.clone(), root: ctx.canonical_root.clone(), push,
        });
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

fn run_remote_worker(rx: mpsc::Receiver<WorkerMsg>) {
    let mut tracked: HashMap<PathBuf, TrackedRemote> = HashMap::new();
    let mut next_tick = Instant::now() + BG_TICK;
    let mut closing = false;
    loop {
        let next = tracked.values().filter_map(|tr| tr.retry_at).fold(next_tick, Instant::min);
        let msg = rx.recv_timeout(next.saturating_duration_since(Instant::now()));
        closing |= matches!(msg, Err(RecvTimeoutError::Disconnected));
        // A burst of tool calls needs one sync per database, including across worktrees.
        for msg in msg.into_iter().chain(rx.try_iter()) {
            let WorkerMsg::Wake { db, root, push } = msg else {
                closing = true;
                break;
            };
            let tr = tracked.entry(db).or_default();
            tr.root = root;
            tr.push |= push;
            tr.wake |= !push;
        }
        let tick = Instant::now() >= next_tick;
        if tick {
            next_tick = Instant::now() + BG_TICK;
        }
        for (db, tr) in &mut tracked {
            if remote::shutdown_due() {
                return;
            }
            tr.run(db, tick, closing);
        }
        if closing {
            // A concurrent sync might have taken its snapshot just before our last
            // append. Retry busy databases while the single shutdown budget allows.
            tracked.retain(|_, tr| {
                tr.retry_at.zip(remote::SHUTDOWN_DEADLINE.get()).is_some_and(|(retry, end)| retry < *end)
            });
            if tracked.is_empty() {
                return;
            }
        }
    }
}

pub fn run_mcp_server() -> Result<(), String> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    let mut cache: ProjectCache = HashMap::new();
    let worker = RemoteWorker::start();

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
                // Kick off a non-blocking remote pull for the active project while the agent starts up.
                if remote::target().is_some() {
                    let default_dir = cache_key(&Value::Null);
                    if let Ok(ctx) = ProjectContext::resolve(Some(&default_dir)) {
                        if ctx.db_path.exists() {
                            worker.wake(&ctx, false);
                        }
                    }
                }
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
                let caller = (name == "memory_search")
                    .then(|| caller_session(&params))
                    .flatten();
                let res = dispatch_tool(&mut cache, name, &args, caller.as_deref());
                if res.is_ok() {
                    if let Some(project) = cache.get(&cache_key(&args)) {
                        worker.wake(&project.ctx, name == "memory_append");
                    }
                }
                match res {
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
                            "content": [{ "type": "text", "text": msg }]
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
                    "project_dir": { "type": "string" },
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
                    "project_dir": { "type": "string" },
                    "sync": { "type": "boolean" }
                }
            }
        },
        {
            "name": "memory_read",
            "description": "Read verbatim turns of a session (start_seq/end_seq are seqs) or of a whole thread in time order (start_seq/end_seq are offsets into the role-filtered list). Without end_seq, returns up to 21 matching events plus next_start when more remain; pass it back as start_seq. Pass roles, e.g. [\"user\",\"assistant\",\"decision\",\"handoff\"], to skip verbose tool output.",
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
                    "project_dir": { "type": "string" },
                    "sync": { "type": "boolean" }
                }
            }
        },
        {
            "name": "memory_query",
            "description": format!("Read-only SQLite SELECT/WITH query (2s timeout). {SCHEMA_SUMMARY}"),
            "annotations": { "readOnlyHint": true },
            "inputSchema": {
                "type": "object",
                "required": ["sql"],
                "properties": {
                    "sql": { "type": "string" },
                    "max_rows": { "type": "integer", "minimum": 1, "maximum": 500, "default": 100 },
                    "project_dir": { "type": "string" },
                    "sync": { "type": "boolean" }
                }
            }
        },
        {
            "name": "memory_append",
            "description": "Append an explicit handoff, decision, or note to project memory (never overwrites).",
            "annotations": { "destructiveHint": false },
            "inputSchema": {
                "type": "object",
                "required": ["content"],
                "properties": {
                    "content": { "type": "string" },
                    "role": { "type": "string", "enum": ["handoff", "decision", "note"], "default": "handoff" },
                    "session_id": { "type": "string" },
                    "thread_id": { "type": "string" },
                    "agent": { "type": "string", "default": "agent" },
                    "title": { "type": "string" },
                    "files_touched": { "type": "array", "items": { "type": "string" } },
                    "project_dir": { "type": "string" }
                }
            }
        }
    ])
}

fn cache_key(args: &Value) -> PathBuf {
    if let Some(p) = args.get("project_dir").and_then(Value::as_str) {
        return PathBuf::from(p);
    }
    env::var("REM_PROJECT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| env::current_dir().unwrap_or_else(|_| PathBuf::from(".")))
}

fn get_or_open<'a>(
    cache: &'a mut ProjectCache,
    args: &Value,
    sync_mode: SyncMode,
) -> Result<&'a mut CachedProject, String> {
    let key = cache_key(args);
    if !cache.contains_key(&key) {
        let ctx = ProjectContext::resolve(Some(&key))?;
        if !ctx.db_path.exists() {
            return Err(format!(
                "rem is not initialized for {} (no db at {}). Run `rem init` in this project to enable shared memory.",
                ctx.canonical_root.display(),
                ctx.db_path.display()
            ));
        }
        let store = Store::open(&ctx.db_path)?;
        cache.insert(
            key.clone(),
            CachedProject {
                ctx,
                store,
                last_sync: None,
            },
        );
    }
    let entry = cache.get_mut(&key).unwrap();
    let should_sync = match sync_mode {
        SyncMode::Skip => false,
        SyncMode::Force => true,
        SyncMode::Debounced => entry
            .last_sync
            .map(|t| t.elapsed() >= SYNC_DEBOUNCE)
            .unwrap_or(true),
    };
    if should_sync {
        let _ = sync_project_transcripts(&mut entry.store, &mut entry.ctx);
        entry.last_sync = Some(Instant::now());
    }
    Ok(entry)
}

/// Resolve per call: a long-lived server can span a /clear or provider handoff.
fn caller_session(params: &Value) -> Option<String> {
    // Codex's native thread ID is the session ID in its rollout.
    if let Some(id) = params["_meta"]["threadId"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
    {
        return Some(id.to_owned());
    }
    let env_id = |key| env::var(key).ok().filter(|s| !s.trim().is_empty());
    if let Some(id) = env_id("CLAUDE_CODE_SESSION_ID") {
        return claude_live_session().or(Some(id));
    }
    let thread = env_id("T3CODE_THREAD_ID")?;
    let home = PathBuf::from(env::var_os("HOME")?);
    crate::t3::active_session(&crate::t3::state_db_path(&home), &thread)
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
    cache: &mut ProjectCache,
    name: &str,
    args: &Value,
    caller: Option<&str>,
) -> Result<String, String> {
    let sync_mode = match args.get("sync").and_then(Value::as_bool) {
        Some(false) => SyncMode::Skip,
        Some(true) => SyncMode::Force,
        None => SyncMode::Debounced,
    };

    match name {
        "memory_list_sessions" => {
            let entry = get_or_open(cache, args, sync_mode)?;
            let branch = args.get("branch").and_then(Value::as_str);
            let agent = args.get("agent").and_then(Value::as_str);
            let thread_id = args.get("thread_id").and_then(Value::as_str);
            let since_ms = args
                .get("since_hours")
                .and_then(Value::as_f64)
                .map(|h| now_ms() - (h * 3_600_000.0) as i64);
            let limit = args.get("limit").and_then(Value::as_i64).unwrap_or(20);
            let sessions = entry
                .store
                .list_sessions(branch, agent, thread_id, since_ms, limit)?;
            let out = json!({
                "db_path": entry.ctx.db_path,
                "canonical_root": entry.ctx.canonical_root,
                "sessions": sessions
            });
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_search" => {
            let query = args
                .get("query")
                .and_then(Value::as_str)
                .ok_or("missing required argument: query")?;
            let entry = get_or_open(cache, args, sync_mode)?;
            let branch = args.get("branch").and_then(Value::as_str);
            let role = args.get("role").and_then(Value::as_str);
            let file = args.get("file").and_then(Value::as_str);
            let since_ms = args
                .get("since_hours")
                .and_then(Value::as_f64)
                .map(|h| now_ms() - (h * 3_600_000.0) as i64);
            let limit = args.get("limit").and_then(Value::as_i64).unwrap_or(15);
            let hits = entry
                .store
                .search(query, branch, role, file, since_ms, caller, limit)?;
            // Antigravity and adopted sessions have no local branch, so `branch` silently hides them.
            let branch_hid_matches = hits.is_empty()
                && branch.is_some()
                && !entry
                    .store
                    .search(query, None, role, file, since_ms, caller, 1)?
                    .is_empty();
            let mut out = json!({
                "db_path": entry.ctx.db_path,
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
            let entry = get_or_open(cache, args, sync_mode)?;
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
            let explicit_cap = args.get("max_chars_per_event").and_then(Value::as_u64);
            let max_chars = explicit_cap.unwrap_or(0) as usize;
            let page = if let Some(tid) = thread_id {
                entry
                    .store
                    .read_thread(tid, start_seq, end_seq, max_chars, &roles)?
            } else {
                entry.store.read_session(
                    session_id.unwrap(),
                    start_seq,
                    end_seq,
                    max_chars,
                    &roles,
                )?
            };
            let mut events = page.events;
            if explicit_cap.is_none() {
                for e in events.iter_mut().filter(|e| e.role.starts_with("tool_")) {
                    if e.content.len() > 4000 {
                        e.content = truncate_utf8(&e.content, 4000);
                    }
                }
            }
            // `db_path` is the first (sorted) key, which search uses to hide echoes of this result.
            let mut out = json!({
                "db_path": entry.ctx.db_path,
                "start_seq": start_seq,
                "events": events
            });
            if let Some(tid) = thread_id {
                out["thread_id"] = json!(tid);
            } else if let Some(sid) = session_id {
                out["session_id"] = json!(sid);
            }
            if let Some(end) = end_seq {
                out["end_seq"] = json!(end);
            }
            if let Some(next) = page.next_start {
                out["next_start"] = json!(next);
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_query" => {
            let sql = args
                .get("sql")
                .and_then(Value::as_str)
                .ok_or("missing required argument: sql")?;
            let entry = get_or_open(cache, args, sync_mode)?;
            let max_rows = args.get("max_rows").and_then(Value::as_u64).unwrap_or(100) as usize;
            let rows = entry
                .store
                .query_read_only(sql, max_rows)
                .map_err(|e| format!("{e}. {SCHEMA_SUMMARY}"))?;
            let out = json!({
                "row_count": rows.len(),
                "rows": rows
            });
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_append" => {
            let content = args
                .get("content")
                .and_then(Value::as_str)
                .ok_or("missing required argument: content")?;
            let entry = get_or_open(cache, args, SyncMode::Skip)?;
            entry.ctx.refresh_git_head();
            let role = args
                .get("role")
                .and_then(Value::as_str)
                .unwrap_or("handoff");
            let agent = args.get("agent").and_then(Value::as_str).unwrap_or("agent");
            let title = args.get("title").and_then(Value::as_str);
            let ts = now_ms();
            let day_bucket = ts / 86_400_000;
            // Serialize the ownership check and append with incoming peer imports.
            let tx = rusqlite::Transaction::new_unchecked(
                entry.store.conn(), rusqlite::TransactionBehavior::Immediate,
            ).map_err(|e| format!("failed to begin append: {e}"))?;
            let replica = remote::replica_id(&entry.store)?;
            let short = replica.get(..8).ok_or("invalid replica ID")?;
            let default_sid = format!(
                "manual-{}-{}@{}",
                entry.ctx.branch.as_deref().unwrap_or("local"),
                day_bucket,
                short
            );
            let requested_sid = args
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or(&default_sid);

            // Never append into a peer's session: both replicas would claim the same seqs.
            let mut effective_tid = args
                .get("thread_id")
                .and_then(Value::as_str)
                .map(str::to_string);
            let session_id = match entry.store.session_machine_and_thread(requested_sid)? {
                Some((_peer, parent_tid)) => {
                    if effective_tid.is_none() {
                        effective_tid = parent_tid;
                    }
                    format!("{requested_sid}:append:{short}")
                }
                _ => requested_sid.to_string(),
            };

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

            entry.store.upsert_session(
                &session_id,
                effective_tid.as_deref(),
                agent,
                entry.ctx.branch.as_deref(),
                entry.ctx.git_sha.as_deref(),
                ts,
                title,
                title.is_some(),
            )?;
            let seq = entry.store.append_event(
                &session_id,
                None,
                ts,
                role,
                None,
                content,
                files_joined.as_deref(),
            )?;
            tx.commit().map_err(|e| format!("failed to commit append: {e}"))?;

            let out = json!({
                "ok": true,
                "db_path": entry.ctx.db_path,
                "session_id": session_id,
                "seq": seq,
                "role": role
            });
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        other => Err(format!("unknown tool: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_metadata_identifies_each_caller_on_a_shared_server() {
        for id in ["first", "second"] {
            let params = json!({"_meta": {"threadId": id}, "arguments": {"thread_id": "other"}});
            assert_eq!(caller_session(&params).as_deref(), Some(id));
        }
    }

    #[test]
    fn search_branch_hint_read_roles_and_sql_error_schema() {
        let dir = env::temp_dir().join(format!("rem-mcp-{}", now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("rem.db")).unwrap();
        store
            .upsert_session("ag-1", Some("t-1"), "antigravity", None, None, 1000, None, false)
            .unwrap();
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
        let mut cache = ProjectCache::new();
        cache.insert(
            dir.clone(),
            CachedProject {
                ctx: ProjectContext::resolve(Some(&dir)).unwrap(),
                store,
                last_sync: Some(Instant::now()),
            },
        );
        let dir_s = dir.to_string_lossy().to_string();
        let mut call = |name: &str, extra: Value| {
            let mut args = json!({"project_dir": dir_s, "sync": false});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            dispatch_tool(&mut cache, name, &args, None)
        };

        // A branch filter hides Antigravity (branch=NULL) sessions; the hint says so.
        let search: Value = serde_json::from_str(
            &call("memory_search", json!({"query": "OOM", "branch": "main"})).unwrap(),
        )
        .unwrap();
        assert!(search["hits"].as_array().unwrap().is_empty());
        assert!(search.get("excluded_session").is_none());
        assert!(search["hint"]
            .as_str()
            .unwrap()
            .contains("omitting `branch`"));

        let read: Value = serde_json::from_str(
            &call(
                "memory_read",
                json!({"session_id": "ag-1", "roles": ["decision"]}),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(read["events"].as_array().unwrap().len(), 1);

        // Thread paging applies `roles` before LIMIT/OFFSET, so 0..=0 finds the decision even after tool_result.
        let thread_read: Value = serde_json::from_str(
            &call(
                "memory_read",
                json!({"thread_id": "t-1", "start_seq": 0, "end_seq": 0, "roles": ["decision"]}),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(thread_read["events"].as_array().unwrap().len(), 1);
        assert_eq!(thread_read["events"][0]["role"], "decision");

        let sql_err =
            call("memory_query", json!({"sql": "SELECT nope FROM sessions"})).unwrap_err();
        assert!(sql_err.contains("sessions("));

        // If the only matching session is the caller itself, branch_hid_matches stays quiet.
        let self_only: Value = serde_json::from_str(
            &dispatch_tool(
                &mut cache,
                "memory_search",
                &json!({"project_dir": dir_s, "sync": false, "query": "OOM", "branch": "main"}),
                Some("ag-1"),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(self_only["hits"].as_array().unwrap().is_empty());
        assert_eq!(self_only["excluded_session"], "ag-1");
        assert!(self_only.get("hint").is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_pages_after_role_filter_returns_full_prose_and_titles_hits() {
        let dir = env::temp_dir().join(format!("rem-mcp-read-{}", now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("rem.db")).unwrap();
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
        store
            .upsert_session(
                "s1:subagent:a",
                None,
                "claude-code",
                None,
                None,
                1000,
                None,
                false,
            )
            .unwrap();
        // 33 tool results, then a long roadmap answer at seq 33.
        for seq in 0..33 {
            store
                .append_event(
                    "s1",
                    Some(seq),
                    1000 + seq,
                    "tool_result",
                    None,
                    &"x".repeat(5000),
                    None,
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
        let mut cache = ProjectCache::new();
        cache.insert(
            dir.clone(),
            CachedProject {
                ctx: ProjectContext::resolve(Some(&dir)).unwrap(),
                store,
                last_sync: Some(Instant::now()),
            },
        );
        let dir_s = dir.to_string_lossy().to_string();
        let mut call = |name: &str, extra: Value| -> Value {
            let mut args = json!({"project_dir": dir_s, "sync": false});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            serde_json::from_str(&dispatch_tool(&mut cache, name, &args, None).unwrap()).unwrap()
        };

        // Roles filter before the page limit, so prose past raw seq 20 is reached, uncapped.
        let prose = call(
            "memory_read",
            json!({"session_id": "s1", "roles": ["user", "assistant"]}),
        );
        assert_eq!(prose["events"].as_array().unwrap().len(), 1);
        assert_eq!(prose["events"][0]["seq"], 33);
        assert_eq!(
            prose["events"][0]["content"].as_str().unwrap().len(),
            roadmap.len()
        );
        assert!(prose.get("next_start").is_none() && prose.get("end_seq").is_none());

        // Unfiltered reads page at 21 with next_start, keep the 4000 cap, and lead with db_path.
        let raw = call("memory_read", json!({"session_id": "s1"}));
        assert_eq!(raw["events"].as_array().unwrap().len(), 21);
        assert_eq!(raw["next_start"], 21);
        assert!(raw["events"][0]["content"].as_str().unwrap().len() < 4100);
        let raw_text = serde_json::to_string(&raw).unwrap();
        assert!(raw_text.starts_with("{\"db_path\":"));
        let last = call("memory_read", json!({"session_id": "s1", "start_seq": 21}));
        assert_eq!(last["events"].as_array().unwrap().len(), 13);
        assert!(last.get("next_start").is_none());

        // Reading from a hit without roles still returns prose in full.
        let from_hit = call("memory_read", json!({"session_id": "s1", "start_seq": 33}));
        assert_eq!(from_hit["events"][0]["content"].as_str().unwrap().len(), roadmap.len());

        // A single-event read returns full text; an explicit cap still wins.
        let one = call(
            "memory_read",
            json!({"session_id": "s1", "start_seq": 33, "end_seq": 33}),
        );
        assert_eq!(
            one["events"][0]["content"].as_str().unwrap().len(),
            roadmap.len()
        );
        let capped = call(
            "memory_read",
            json!({"session_id": "s1", "start_seq": 33, "end_seq": 33, "max_chars_per_event": 100}),
        );
        assert!(capped["events"][0]["content"].as_str().unwrap().len() < 200);

        // Thread pages report the next offset, including at an exact page boundary.
        let page = call(
            "memory_read",
            json!({"thread_id": "t-1", "start_seq": 0, "end_seq": 32}),
        );
        assert_eq!(page["events"].as_array().unwrap().len(), 33);
        assert_eq!(page["next_start"], 33);
        let tail = call(
            "memory_read",
            json!({"thread_id": "t-1", "start_seq": 33, "end_seq": 33}),
        );
        assert_eq!(tail["events"].as_array().unwrap().len(), 1);
        assert!(tail.get("next_start").is_none());

        // Hits carry the session title; subagents inherit their parent's.
        let hits = call("memory_search", json!({"query": "roadmap"}));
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
        let excluded: Value = serde_json::from_str(
            &dispatch_tool(
                &mut cache,
                "memory_search",
                &json!({"project_dir": dir_s, "sync": false, "query": "roadmap"}),
                Some("s1"),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(excluded["excluded_session"], "s1");
        let excluded_sids: Vec<_> = excluded["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["session_id"].as_str().unwrap())
            .collect();
        assert_eq!(excluded_sids, vec!["s1:subagent:a"]);

        // A memory_read result ingested as a tool_result is hidden from default search.
        let store = &cache.get_mut(&dir).unwrap().store;
        store
            .upsert_session("echo", None, "claude-code", None, None, 3000, None, false)
            .unwrap();
        store
            .append_event("echo", Some(0), 3000, "tool_result", None, &raw_text, None)
            .unwrap();
        let echo_hits = store.search("db_path", None, None, None, None, None, 10).unwrap();
        assert!(echo_hits.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn memory_append_avoids_remote_session_seq_collision() {
        let dir = env::temp_dir().join(format!("rem-mcp-append-{}", now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("rem.db")).unwrap();
        store
            .merge_remote_session(
                "remote-sess",
                Some("shared-thread"),
                "claude-code",
                Some("main"),
                None,
                1000,
                1000,
                Some("Remote work"),
                false,
                Some("other-machine-xyz"),
            )
            .unwrap();
        store
            .append_imported_event("remote-sess", 0, 1001, "assistant", None, "from peer", None)
            .unwrap();

        let mut cache = ProjectCache::new();
        cache.insert(
            dir.clone(),
            CachedProject {
                ctx: ProjectContext::resolve(Some(&dir)).unwrap(),
                store,
                last_sync: Some(Instant::now()),
            },
        );
        let dir_s = dir.to_string_lossy().to_string();

        // Targeting a remote-owned session redirects to `<sid>:append:<short_id>` and inherits thread_id.
        let res: Value = serde_json::from_str(
            &dispatch_tool(
                &mut cache,
                "memory_append",
                &json!({
                    "project_dir": dir_s,
                    "session_id": "remote-sess",
                    "role": "decision",
                    "content": "local follow-up decision"
                }),
                None,
            )
            .unwrap(),
        )
        .unwrap();
        let written_sid = res["session_id"].as_str().unwrap();
        assert!(written_sid.starts_with("remote-sess:append:"), "got {written_sid}");

        // Thread read chronologically stitches both the peer's turn and our appended decision.
        let page: Value = serde_json::from_str(
            &dispatch_tool(
                &mut cache,
                "memory_read",
                &json!({"project_dir": dir_s, "sync": false, "thread_id": "shared-thread"}),
                None,
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(page["events"].as_array().unwrap().len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
