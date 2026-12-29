use crate::db::{
    exec_read_only_query, is_manual_session_id, native_session_id, now_ms, open_existing_verified,
    open_read_only_verified, schema_version, serialized_json_len, truncate_utf8, EventRecord, ReadOptions, Store,
    RESPONSE_BUDGET, RESPONSE_RESERVE,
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

/// Fields stay alphabetically ordered so `db_path` is always first (used by self-echo suppression).
#[derive(Serialize)]
struct ReadResponse<'a> {
    db_path: &'a Path,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_seq: Option<i64>,
    events: &'a [EventRecord],
    #[serde(skip_serializing_if = "Option::is_none")]
    hint: Option<&'a str>,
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
const PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const SCHEMA_SUMMARY: &str = "Tables: sessions(session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title, machine_id), events(id, session_id, seq, ts, role, tool_name, content, files_touched), events_fts(content, files_touched) over all events, prose_fts(content, files_touched) without tool_call/tool_result (missing until any other tool upgrades a pre-2.0 database), adopted_threads(thread_id, origin_root). Join events.id = <fts>.rowid. Find text with `prose_fts MATCH` or `events_fts MATCH`, not `content LIKE '%…%'`, which decompresses and scans every event.";
const SERVER_INSTRUCTIONS: &str = "\
Full-text recall over this project's past sessions: Claude Code, Codex, Antigravity, git worktrees, and T3 threads it launched in other folders. \
Use it when context from another session isn't in the current code: many past sessions, content buried mid-conversation, another agent's work, or a cross-project thread. Skip otherwise to avoid bloating context. \
Pass `project_dir` on any tool to read sessions or append notes in another initialized project. Omit it for the launch project. \
Start with `memory_search`; hits carry session_id, thread_id, seq, and title, and when known your current session is left out (`excluded_session`). \
Search snippets—including `decision`, `handoff`, and `note` hits—are unverified fragments that may have been rejected or superseded later. \
Before acting on or citing a hit as settled, verify surrounding and later turns with `memory_read(session_id, start_seq: max(0, seq - 1), roles: [\"user\", \"assistant\", \"decision\", \"handoff\", \"note\"])`; for `rem~*` manual sessions (notes alone) or follow-up sessions, if the hit has a `thread_id`, read by `thread_id` with those roles from `start_seq: 0` (a thread offset, not the hit's seq) and pass `next_start` as `start_seq` to page. \
`memory_query` runs read-only SQL for structured lookups, e.g. every user turn in a thread or sessions that touched a file. \
Omit `branch` unless narrowing to local Claude/Codex sessions (`branch` is NULL for Antigravity and excludes adopted cross-project threads).";

const MAX_PROJECTS: usize = 8;

struct Cached<T> {
    path: PathBuf,
    identity: Option<DbIdentity>,
    is_override: bool,
    value: T,
}

fn cached<'a, T>(
    entries: &'a mut Vec<Cached<T>>,
    ctx: &ProjectContext,
    conn: impl Fn(&T) -> &Connection,
    open: impl FnOnce(&ProjectContext) -> Result<T, String>,
) -> Result<&'a mut T, String> {
    let identity = db_identity(&ctx.db_path);
    let idx = entries
        .iter()
        .position(|e| e.path == ctx.db_path && e.is_override == ctx.db_is_override);
    if let Some(i) = idx {
        let entry = entries.remove(i);
        // A newer rem may have upgraded the database since. Reopening then reports that.
        if identity.is_some() && entry.identity == identity && schema_version(conn(&entry.value)).is_ok() {
            entries.push(entry);
            return Ok(&mut entries.last_mut().unwrap().value);
        }
    }
    let value = open(ctx)?;
    if entries.len() == MAX_PROJECTS {
        entries.remove(0);
    }
    entries.push(Cached {
        path: ctx.db_path.clone(),
        identity,
        is_override: ctx.db_is_override,
        value,
    });
    Ok(&mut entries.last_mut().unwrap().value)
}

struct McpServer {
    launch: ProjectContext,
    writers: Vec<Cached<(Store, Option<Instant>)>>,
    readers: Vec<Cached<Connection>>,
    worker: Option<RemoteWorker>,
}

impl McpServer {
    fn new(launch: ProjectContext) -> Self {
        Self { launch, writers: Vec::new(), readers: Vec::new(), worker: None }
    }

    fn target(&mut self, args: &Value) -> Result<ProjectContext, String> {
        let Some(val) = args.get("project_dir") else { return Ok(self.launch.clone()) };
        let raw = val
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or("invalid project_dir: expected a non-empty path")?;
        self.launch.mcp_target(Path::new(raw))
    }

    fn wake(&mut self, ctx: ProjectContext, action: Action) {
        if ctx.is_git() && (self.worker.is_some() || remote::target().is_some()) {
            let _ = self.worker.get_or_insert_with(RemoteWorker::start).tx.send(Some((ctx, action)));
        }
    }

    fn open_store(&mut self, ctx: &mut ProjectContext, sync_mode: SyncMode) -> Result<&mut Store, String> {
        let (store, last_sync) = cached(&mut self.writers, ctx, |(s, _)| s.conn(), |c| Ok((open_existing_verified(c)?, None)))?;
        let should_sync = match sync_mode {
            SyncMode::Skip => false,
            SyncMode::Force => true,
            SyncMode::Debounced => last_sync.is_none_or(|t| t.elapsed() >= SYNC_DEBOUNCE),
        };
        if should_sync {
            sync_project_transcripts(store, ctx)?;
            *last_sync = Some(Instant::now());
        }
        Ok(store)
    }
}

#[derive(Copy, Clone)]
enum SyncMode { Skip, Debounced, Force }
enum Action { Pull, Push }
type WorkerMsg = Option<(ProjectContext, Action)>;

#[cfg(unix)]
type DbIdentity = (u64, u64);
#[cfg(not(unix))]
type DbIdentity = std::time::SystemTime;

fn db_identity(path: &Path) -> Option<DbIdentity> {
    let meta = path.metadata().ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    meta.created().ok()
}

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
        if !(self.pull || self.push || tick || closing || self.retry_at.is_some()) {
            return;
        }
        let identity = db_identity(&ctx.db_path);
        if self.store.as_ref().is_some_and(|(id, s)| identity.is_none() || *id != identity || schema_version(s.conn()).is_err()) {
            *self = Self { pull: self.pull, push: self.push, ..Self::default() };
        }
        if identity.is_none() && !ctx.db_path.is_file() {
            self.retry_at = None;
            return;
        }
        if self.retry_at.is_some_and(|u| u > Instant::now()) {
            return;
        }
        let periodic = self.retry_at.take().is_some() || tick;
        let pull = (std::mem::take(&mut self.pull) || periodic)
            && self.last_pull.is_none_or(|t| t.elapsed() >= BG_PULL_INTERVAL);
        let push = std::mem::take(&mut self.push) || periodic || closing;
        if !pull && !push {
            return;
        }
        let Some(url) = remote::target() else {
            self.store = None;
            self.last_pull = Some(Instant::now());
            return;
        };
        let scanned = self.store.is_some() && !pull;
        if scanned {
            let store = &mut self.store.as_mut().unwrap().1;
            match sync_project_transcripts(store, ctx)
                .and_then(|_| remote::has_pending_push(store, &ctx.db_path, &url))
            {
                Ok(false) => { self.failures = 0; return; }
                Err(_) => return self.backoff(),
                Ok(true) => {}
            }
        }
        let Some(remote) = remote::Remote::configured(ctx, BG_NET_TIMEOUT) else {
            self.store = None;
            self.last_pull = Some(Instant::now());
            return;
        };
        if self.store.is_none() {
            let Ok(store) = open_existing_verified(ctx) else { return };
            self.store = Some((identity, store));
        }
        let store = &mut self.store.as_mut().unwrap().1;
        if !scanned && sync_project_transcripts(store, ctx).is_err() {
            return self.backoff();
        }
        match remote.sync(store, pull, remote::BG_PUSH_BATCHES) {
            Ok(s) => {
                if s.busy || s.more {
                    self.retry_at = Some(Instant::now() + Duration::from_millis(500));
                }
                if !s.busy {
                    self.failures = 0;
                    if pull {
                        self.last_pull = Some(Instant::now());
                    }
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
    fn start() -> Self {
        let ((tx, rx), (finished, done)) = (mpsc::channel(), mpsc::channel());
        thread::spawn(move || {
            run_remote_worker(rx);
            let _ = finished.send(());
        });
        Self { tx, done }
    }
}

impl Drop for RemoteWorker {
    fn drop(&mut self) {
        let _ = remote::SHUTDOWN_DEADLINE.set(Instant::now() + BG_SHUTDOWN_TIMEOUT);
        let _ = self.tx.send(None);
        let _ = self.done.recv_timeout(BG_SHUTDOWN_TIMEOUT);
    }
}

fn run_remote_worker(rx: mpsc::Receiver<WorkerMsg>) {
    let (mut tasks, mut next_tick, mut closing) = (Vec::<(ProjectContext, TrackedRemote)>::new(), Instant::now() + BG_TICK, false);
    loop {
        let retry = tasks.iter().filter_map(|(_, t)| t.retry_at).min();
        if closing && retry.zip(remote::SHUTDOWN_DEADLINE.get()).is_none_or(|(at, end)| at >= *end) {
            return;
        }
        let msg = rx.recv_timeout(retry.unwrap_or(next_tick).min(next_tick).saturating_duration_since(Instant::now()));
        if matches!(msg, Err(RecvTimeoutError::Disconnected)) {
            return;
        }
        for msg in msg.into_iter().chain(rx.try_iter()) {
            let Some((ctx, action)) = msg else { closing = true; break };
            let mut task = tasks
                .iter()
                .position(|(old, _)| old.db_path == ctx.db_path)
                .map(|i| tasks.remove(i).1)
                .unwrap_or_default();
            match action {
                Action::Pull => task.pull = true,
                Action::Push => task.push = true,
            }
            tasks.push((ctx, task));
        }
        let tick = Instant::now() >= next_tick;
        if tick {
            next_tick = Instant::now() + BG_TICK;
        }
        for (ctx, task) in &mut tasks {
            if remote::shutdown_due() {
                return;
            }
            task.run(ctx, tick, closing);
        }
        while tasks.len() > MAX_PROJECTS {
            let victim = tasks
                .iter()
                .position(|(_, t)| !t.push && !t.pull && t.retry_at.is_none())
                .or_else(|| tasks.iter().position(|(_, t)| !t.push))
                .unwrap_or(0);
            tasks.remove(victim);
        }
    }
}

pub fn run_mcp_server() -> Result<(), String> {
    let (stdin, stdout) = (io::stdin(), io::stdout());
    let mut out = io::BufWriter::new(stdout.lock());
    let mut server = ProjectContext::resolve(None).map(McpServer::new);

    for line_res in stdin.lock().lines() {
        let Ok(line) = line_res else { break };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                write_json(&mut out, &json!({"jsonrpc":"2.0","id":Value::Null,"error":{"code":-32700,"message":format!("parse error: {e}")}}))?;
                continue;
            }
        };
        let Some(id) = req.get("id").cloned() else { continue };
        let method = req["method"].as_str().unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(Value::Null);

        let response = match method {
            "initialize" => {
                let req_ver = params["protocolVersion"].as_str();
                let ver = PROTOCOL_VERSIONS.iter().find(|v| Some(**v) == req_ver).unwrap_or(&PROTOCOL_VERSIONS[0]);
                json!({
                    "jsonrpc": "2.0", "id": id,
                    "result": {
                        "protocolVersion": ver,
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "rem", "version": env!("CARGO_PKG_VERSION") },
                        "instructions": SERVER_INSTRUCTIONS
                    }
                })
            }
            "ping" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
            "tools/list" => json!({ "jsonrpc": "2.0", "id": id, "result": { "tools": tool_definitions() } }),
            "tools/call" => {
                let name = params["name"].as_str().unwrap_or("");
                let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
                let res = server.as_mut().map_err(|e| e.clone()).and_then(|s| {
                    let mut ctx = s.target(&args)?;
                    let caller = matches!(name, "memory_search" | "memory_append")
                        .then(|| resolve_caller(&params))
                        .unwrap_or_default();
                    let payload = dispatch_tool(s, &mut ctx, name, &args, &caller)?;
                    match name {
                        "memory_query" => {}
                        "memory_append" => s.wake(ctx, Action::Push),
                        _ if args.get("sync") != Some(&Value::Bool(false)) => s.wake(ctx, Action::Pull),
                        _ => {}
                    }
                    Ok(payload)
                });
                match res {
                    Ok(text) => json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":text}]}}),
                    Err(msg) => json!({"jsonrpc":"2.0","id":id,"result":{"isError":true,"content":[{"type":"text","text":truncate_utf8(&msg, 8192)}]}}),
                }
            }
            _ => json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":format!("method not found: {method}")}}),
        };
        write_json(&mut out, &response)?;
    }
    Ok(())
}

fn write_json<W: Write>(out: &mut W, val: &Value) -> Result<(), String> {
    serde_json::to_writer(&mut *out, val).map_err(|e| e.to_string())?;
    out.write_all(b"\n").and_then(|_| out.flush()).map_err(|e| e.to_string())
}

fn tool_definitions() -> Value {
    let roles = json!(["user", "assistant", "tool_call", "tool_result", "handoff", "decision", "note"]);
    let pdir = json!({
        "type": "string",
        "description": "Directory in any initialized project (absolute or relative to the server working directory). Defaults to the launch project."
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
                    "project_dir": pdir,
                    "sync": { "type": "boolean" }
                }
            }
        },
        {
            "name": "memory_search",
            "description": "FTS5 BM25 search over past turns, tool logs, decisions, and handoffs. Prose ranks above tool logs, with a boost for decisions, handoffs, and notes; near-misses follow when few turns match every term. Within each of these tiers, a session's third and later hits rank below other sessions' first two. Returns snippets with session_id, thread_id, seq, and session title (leaving out the caller's own session as excluded_session when known). Snippets—including decisions—are unverified fragments that may have been rejected or superseded; verify with memory_read before relying on them.",
            "annotations": { "readOnlyHint": true },
            "inputSchema": {
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": { "type": "string", "description": "Keywords, \"phrases\", AND/OR/NOT, or symbol/file/error strings." },
                    "branch": { "type": "string", "description": "Local git branch filter (NULL for antigravity; excludes adopted threads)." },
                    "role": { "type": "string", "enum": roles },
                    "file": { "type": "string", "description": "Substring filter on files_touched. When few turns match, also covers results directly following a lone call that touched the file." },
                    "since_hours": { "type": "number", "minimum": 0 },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100, "default": 15 },
                    "project_dir": pdir,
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
                    "roles": { "type": "array", "items": { "type": "string", "enum": roles }, "description": "Only return events with these roles." },
                    "max_chars_per_event": { "type": "integer", "minimum": 0, "description": "Per-event cap for every role; 0 = full text. Default: full text, except tool_call/tool_result capped at 4000." },
                    "project_dir": pdir,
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
                    "project_dir": pdir
                }
            }
        },
        {
            "name": "memory_append",
            "description": "Append a handoff, decision, or note in a dedicated manual session. Read the returned session_id for notes alone or thread_id to include the transcript. When recording a rejection or reversal, explicitly name the rejected design/file and any replacement.",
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
                    "project_dir": pdir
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

fn resolve_caller(params: &Value) -> CallerIdentity {
    if let Some(id) = opt_str(&params["_meta"], "threadId") {
        return CallerIdentity { session_id: Some(id.into()), thread_id: None };
    }
    let env_id = |k| env::var(k).ok().map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());
    let thread_id = env_id("T3CODE_THREAD_ID");
    if let Some(id) = env_id("CLAUDE_CODE_SESSION_ID") {
        return CallerIdentity { session_id: claude_live_session().or(Some(id)), thread_id };
    }
    let session_id = thread_id.as_deref().and_then(|t| {
        let home = crate::project::home_dir()?;
        crate::t3::active_session(&crate::t3::state_db_path(&home), t)
    });
    CallerIdentity { session_id, thread_id }
}

fn opt_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
}

fn escape_manual_component(s: &str) -> String {
    s.replace('%', "%25").replace(':', "%3A").replace('~', "%7E")
}

fn unescape_manual_component(s: &str) -> Option<String> {
    let (mut out, mut chars) = (String::with_capacity(s.len()), s.chars());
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

fn resolve_manual_target(
    arg_sid: Option<&str>,
    thread: Option<&str>,
    caller: &CallerIdentity,
    branch: Option<&str>,
    day: i64,
) -> Result<(String, Option<String>, Option<String>), String> {
    let caller_sid = caller.session_id.as_deref().filter(|_| thread.is_none());
    if let Some(id) = arg_sid.or(caller_sid) {
        let base = arg_sid.map(native_session_id);
        if let Some(owner) = base.and_then(|s| s.strip_prefix("rem~t~")).and_then(unescape_manual_component) {
            if let Some(other) = thread.filter(|t| *t != owner) {
                return Err(format!("manual session '{id}' belongs to thread '{owner}', refusing to reassign to '{other}'"));
            }
            return Ok((id.into(), None, Some(owner)));
        }
        if base.and_then(|s| s.strip_prefix("rem~d~")).and_then(|r| r.split_once('~')).is_some_and(|(d, b)| {
            d.parse::<i64>().is_ok_and(|n| n.to_string() == d) && unescape_manual_component(b).is_some()
        }) {
            return Ok((id.into(), None, None));
        }
        let (sid, parent) = match base.and_then(|s| s.strip_prefix("rem~s~")).and_then(unescape_manual_component) {
            Some(p) => (id.into(), p),
            None => (format!("rem~s~{}", escape_manual_component(id)), id.into()),
        };
        let fallback = caller.thread_id.clone().filter(|_| caller_sid == Some(parent.as_str()));
        return Ok((sid, Some(parent), fallback));
    }
    if let Some(owner) = thread.or(caller.thread_id.as_deref()) {
        return Ok((format!("rem~t~{}", escape_manual_component(owner)), None, Some(owner.into())));
    }
    let branch = branch.filter(|s| !s.trim().is_empty()).unwrap_or("local");
    Ok((format!("rem~d~{day}~{}", escape_manual_component(branch)), None, None))
}

#[cfg(unix)]
fn claude_live_session() -> Option<String> {
    let path = crate::project::home_dir()?
        .join(format!(".claude/sessions/{}.json", std::os::unix::process::parent_id()));
    let json: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    json["sessionId"].as_str().filter(|s| !s.is_empty()).map(String::from)
}

#[cfg(not(unix))]
fn claude_live_session() -> Option<String> {
    None
}

fn dispatch_tool(
    server: &mut McpServer,
    ctx: &mut ProjectContext,
    name: &str,
    args: &Value,
    caller: &CallerIdentity,
) -> Result<String, String> {
    let sync_mode = match args.get("sync").and_then(Value::as_bool) {
        Some(false) => SyncMode::Skip,
        Some(true) => SyncMode::Force,
        None => SyncMode::Debounced,
    };
    let since_ms = || {
        args.get("since_hours")
            .and_then(Value::as_f64)
            .map(|h| now_ms() - (h * 3_600_000.0) as i64)
    };

    match name {
        "memory_list_sessions" => {
            let store = server.open_store(ctx, sync_mode)?;
            let sessions = store.list_sessions(
                args["branch"].as_str(),
                args["agent"].as_str(),
                args["thread_id"].as_str(),
                since_ms(),
                args["limit"].as_i64().unwrap_or(20),
            )?;
            serde_json::to_string(&json!({"db_path": ctx.db_path, "canonical_root": ctx.canonical_root, "sessions": sessions}))
                .map_err(|e| e.to_string())
        }
        "memory_search" => {
            let caller = caller.session_id.as_deref();
            let query = args["query"].as_str().ok_or("missing required argument: query")?;
            let store = server.open_store(ctx, sync_mode)?;
            let (branch, role, file, since) = (args["branch"].as_str(), args["role"].as_str(), args["file"].as_str(), since_ms());
            let hits = store.search(query, branch, role, file, since, caller, args["limit"].as_i64().unwrap_or(15))?;
            let mut out = json!({"db_path": ctx.db_path, "query": query, "hits": hits});
            if let Some(sid) = caller {
                out["excluded_session"] = json!(sid);
            }
            if hits.is_empty() && branch.is_some() && !store.search(query, None, role, file, since, caller, 1)?.is_empty() {
                out["hint"] = json!("0 hits with `branch`, but matches exist without it (Antigravity and adopted sessions have no branch). Retry omitting `branch`.");
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_read" => {
            let (session_id, thread_id) = (opt_str(args, "session_id"), opt_str(args, "thread_id"));
            if session_id.is_none() && thread_id.is_none() {
                return Err("missing required argument: session_id or thread_id".into());
            }
            let store = server.open_store(ctx, sync_mode)?;
            let start_seq = args["start_seq"].as_i64().unwrap_or(0).max(0);
            let end_seq = args["end_seq"].as_i64();
            let roles: Vec<&str> = args["roles"].as_array().map(|a| a.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
            let linked_thread = if thread_id.is_none() {
                store.session_thread_id(session_id.unwrap())?.filter(|t| !t.trim().is_empty())
            } else {
                None
            };
            let hint = linked_thread
                .as_ref()
                .filter(|_| session_id.is_some_and(is_manual_session_id))
                .map(|_| "Manual note session only; read by thread_id for the full thread.");
            let mut resp = ReadResponse {
                db_path: &ctx.db_path,
                end_seq,
                events: &[],
                hint,
                next_start: None,
                session_id: session_id.filter(|_| thread_id.is_none()),
                start_seq,
                thread_id: thread_id.or(linked_thread.as_deref()),
                truncated: None,
            };
            let remaining = RESPONSE_BUDGET
                .checked_sub(serialized_json_len(&resp)?)
                .ok_or("memory_read metadata exceeds the 256 KiB response budget")?;
            let opts = ReadOptions {
                max_chars_per_event: args["max_chars_per_event"].as_u64().map(|n| n as usize),
                max_bytes: Some(remaining.saturating_sub(RESPONSE_RESERVE)),
            };
            let page = match thread_id {
                Some(tid) => store.read_thread(tid, start_seq, end_seq, opts, &roles)?,
                None => store.read_session(session_id.unwrap(), start_seq, end_seq, opts, &roles)?,
            };
            resp.events = &page.events;
            resp.next_start = page.next_start;
            resp.truncated = page.truncated.then_some(true);
            serde_json::to_string(&resp).map_err(|e| e.to_string())
        }
        "memory_query" => {
            let sql = args["sql"].as_str().ok_or("missing required argument: sql")?;
            let conn = cached(&mut server.readers, ctx, |c| c, open_read_only_verified)?;
            let res = exec_read_only_query(conn, sql, args["max_rows"].as_u64().unwrap_or(100) as usize)
                .map_err(|e| format!("{e}. {SCHEMA_SUMMARY}"))?;
            let mut out = json!({"row_count": res.rows.len(), "rows": res.rows});
            if res.truncated {
                out["truncated"] = json!(true);
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_append" => {
            let content = args["content"].as_str().ok_or("missing required argument: content")?;
            let store = server.open_store(ctx, SyncMode::Skip)?;
            ctx.refresh_git_head();
            let (role, agent, title) = (opt_str(args, "role").unwrap_or("handoff"), opt_str(args, "agent").unwrap_or("agent"), opt_str(args, "title"));
            let (arg_sid, arg_thread, ts) = (opt_str(args, "session_id"), opt_str(args, "thread_id"), now_ms());
            let (target_sid, parent, fallback) = resolve_manual_target(arg_sid, arg_thread, caller, ctx.branch.as_deref(), ts / 86_400_000)?;
            let files = args["files_touched"]
                .as_array()
                .map(|a| a.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(" "))
                .filter(|s| !s.is_empty());
            let (sid, seq, tid) = store.append_manual_event(
                &target_sid, parent.as_deref(), arg_thread, fallback.as_deref(), agent,
                ctx.branch.as_deref(), ctx.git_sha.as_deref(), ts, title, role, content, files.as_deref(),
            )?;
            let mut out = json!({"ok": true, "db_path": ctx.db_path, "session_id": sid, "seq": seq, "role": role});
            if let Some(tid) = tid {
                out["thread_id"] = json!(tid);
            }
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        other => Err(format!("unknown tool: {other}")),
    }
}
