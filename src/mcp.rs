use crate::db::{now_ms, truncate_utf8, Store};
use crate::project::ProjectContext;
use crate::sync::sync_project_transcripts;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::env;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const SYNC_DEBOUNCE: Duration = Duration::from_millis(1500);
/// Newest first; an unsupported request gets the newest.
const PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const SCHEMA_SUMMARY: &str = "Tables: sessions(session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title), events(id, session_id, seq, ts, role, tool_name, content, files_touched), events_fts(content, files_touched), adopted_threads(thread_id, origin_root).";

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

pub fn run_mcp_server() -> Result<(), String> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    let mut cache: ProjectCache = HashMap::new();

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
                match dispatch_tool(&mut cache, name, &args, &caller) {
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
            "description": "Append an explicit handoff, decision, or note to project memory (never overwrites). Notes are stored in a dedicated manual session (`rem~...`) whose actual `session_id` is returned; `memory_read(session_id=S)` continues to read the provider transcript, while `memory_read(thread_id)` includes associated notes.",
            "annotations": { "destructiveHint": false },
            "inputSchema": {
                "type": "object",
                "required": ["content"],
                "properties": {
                    "content": { "type": "string" },
                    "role": { "type": "string", "enum": ["handoff", "decision", "note"], "default": "handoff" },
                    "session_id": { "type": "string", "description": "Optional target session ID; provider/custom IDs map to a dedicated `rem~s~...` session, while returned `rem~...` IDs are reused unchanged." },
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

#[derive(Debug, Default, PartialEq, Eq)]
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

fn escape_manual_component(s: &str) -> String {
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

fn unescape_manual_component(s: &str) -> Option<String> {
    let mut out = String::with_capacity(s.len());
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b':' | b'~' => return None,
            b'%' => {
                match s.get(i + 1..i + 3)? {
                    "25" => out.push('%'),
                    "3A" => out.push(':'),
                    "7E" => out.push('~'),
                    _ => return None,
                }
                i += 3;
            }
            _ => {
                let ch = s[i..].chars().next()?;
                out.push(ch);
                i += ch.len_utf8();
            }
        }
    }
    (!out.is_empty()).then_some(out)
}

enum CanonicalManualId {
    Session(String),
    Thread(String),
    Daily,
}

fn parse_canonical_manual_id(s: &str) -> Option<CanonicalManualId> {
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
    parent_session_id: Option<String>,
    explicit_thread_id: Option<String>,
    fallback_thread_id: Option<String>,
}

fn resolve_manual_target(
    arg_sid: Option<&str>,
    arg_thread: Option<&str>,
    caller: &CallerIdentity,
    branch: Option<&str>,
    day_bucket: i64,
) -> Result<ManualTarget, String> {
    let caller_thread_for = |target_sid: &str| {
        (caller.session_id.as_deref() == Some(target_sid))
            .then(|| caller.thread_id.clone())
            .flatten()
    };

    if let Some(s) = arg_sid {
        if let Some(kind) = parse_canonical_manual_id(s) {
            return match kind {
                CanonicalManualId::Session(parent) => Ok(ManualTarget {
                    session_id: s.to_owned(),
                    fallback_thread_id: caller_thread_for(&parent),
                    parent_session_id: Some(parent),
                    explicit_thread_id: arg_thread.map(str::to_owned),
                }),
                CanonicalManualId::Thread(embedded) => {
                    if let Some(t) = arg_thread {
                        if t != embedded {
                            return Err(format!(
                                "manual session '{s}' belongs to thread '{embedded}'; refusing to reassign to '{t}'"
                            ));
                        }
                    }
                    Ok(ManualTarget {
                        session_id: s.to_owned(),
                        parent_session_id: None,
                        explicit_thread_id: arg_thread.map(str::to_owned),
                        fallback_thread_id: Some(embedded),
                    })
                }
                CanonicalManualId::Daily => Ok(ManualTarget {
                    session_id: s.to_owned(),
                    parent_session_id: None,
                    explicit_thread_id: arg_thread.map(str::to_owned),
                    fallback_thread_id: None,
                }),
            };
        }
        return Ok(ManualTarget {
            session_id: format!("rem~s~{}", escape_manual_component(s)),
            fallback_thread_id: caller_thread_for(s),
            parent_session_id: Some(s.to_owned()),
            explicit_thread_id: arg_thread.map(str::to_owned),
        });
    }

    if let Some(t) = arg_thread {
        return Ok(ManualTarget {
            session_id: format!("rem~t~{}", escape_manual_component(t)),
            parent_session_id: None,
            explicit_thread_id: Some(t.to_owned()),
            fallback_thread_id: None,
        });
    }

    if let Some(csid) = caller.session_id.as_deref() {
        return Ok(ManualTarget {
            session_id: format!("rem~s~{}", escape_manual_component(csid)),
            parent_session_id: Some(csid.to_owned()),
            explicit_thread_id: None,
            fallback_thread_id: caller.thread_id.clone(),
        });
    }

    if let Some(tid) = caller.thread_id.as_deref() {
        return Ok(ManualTarget {
            session_id: format!("rem~t~{}", escape_manual_component(tid)),
            parent_session_id: None,
            explicit_thread_id: None,
            fallback_thread_id: Some(tid.to_owned()),
        });
    }

    let branch_name = branch
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("local");
    Ok(ManualTarget {
        session_id: format!(
            "rem~d~{day_bucket}~{}",
            escape_manual_component(branch_name)
        ),
        parent_session_id: None,
        explicit_thread_id: None,
        fallback_thread_id: None,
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
    cache: &mut ProjectCache,
    name: &str,
    args: &Value,
    caller: &CallerIdentity,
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
            let exclude_session = caller.session_id.as_deref();
            let hits = entry
                .store
                .search(query, branch, role, file, since_ms, exclude_session, limit)?;
            // Antigravity and adopted sessions have no local branch, so `branch` silently hides them.
            let branch_hid_matches = hits.is_empty()
                && branch.is_some()
                && !entry
                    .store
                    .search(query, None, role, file, since_ms, exclude_session, 1)?
                    .is_empty();
            let mut out = json!({
                "db_path": entry.ctx.db_path,
                "query": query,
                "hits": hits
            });
            if let Some(sid) = exclude_session {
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
                entry.ctx.branch.as_deref(),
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

            let (seq, resolved_thread_id) = entry.store.append_manual_event(
                &target.session_id,
                target.parent_session_id.as_deref(),
                target.explicit_thread_id.as_deref(),
                target.fallback_thread_id.as_deref(),
                agent,
                entry.ctx.branch.as_deref(),
                entry.ctx.git_sha.as_deref(),
                ts,
                title,
                role,
                content,
                files_joined.as_deref(),
            )?;

            let mut out = json!({
                "ok": true,
                "db_path": entry.ctx.db_path,
                "session_id": target.session_id,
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
    fn codex_metadata_identifies_each_caller_on_a_shared_server() {
        for id in ["first", "second"] {
            let params = json!({"_meta": {"threadId": id}, "arguments": {"thread_id": "other"}});
            let caller = resolve_caller(&params);
            assert_eq!(caller.session_id.as_deref(), Some(id));
            assert_eq!(caller.thread_id, None);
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
            .insert_event(
                "ag-1",
                0,
                1001,
                "tool_result",
                None,
                "raw tool output",
                None,
            )
            .unwrap();
        store
            .insert_event(
                "ag-1",
                1,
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
        let no_caller = CallerIdentity::default();
        let mut call = |name: &str, extra: Value| {
            let mut args = json!({"project_dir": dir_s, "sync": false});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            dispatch_tool(&mut cache, name, &args, &no_caller)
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
        let self_caller = CallerIdentity {
            session_id: Some("ag-1".into()),
            thread_id: None,
        };
        let self_only: Value = serde_json::from_str(
            &dispatch_tool(
                &mut cache,
                "memory_search",
                &json!({"project_dir": dir_s, "sync": false, "query": "OOM", "branch": "main"}),
                &self_caller,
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
                .insert_event(
                    "s1",
                    seq,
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
            .insert_event("s1", 33, 2000, "assistant", None, &roadmap, None)
            .unwrap();
        store
            .insert_event(
                "s1:subagent:a",
                0,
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
        let no_caller = CallerIdentity::default();
        let mut call = |name: &str, extra: Value| -> Value {
            let mut args = json!({"project_dir": dir_s, "sync": false});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            serde_json::from_str(&dispatch_tool(&mut cache, name, &args, &no_caller).unwrap())
                .unwrap()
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
        let s1_caller = CallerIdentity {
            session_id: Some("s1".into()),
            thread_id: None,
        };
        let excluded: Value = serde_json::from_str(
            &dispatch_tool(
                &mut cache,
                "memory_search",
                &json!({"project_dir": dir_s, "sync": false, "query": "roadmap"}),
                &s1_caller,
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
            .insert_event("echo", 0, 3000, "tool_result", None, &raw_text, None)
            .unwrap();
        let echo_hits = store.search("db_path", None, None, None, None, None, 10).unwrap();
        assert!(echo_hits.is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn memory_append_isolates_threads_callers_round_trips_and_protects_ownership() {
        let dir = env::temp_dir().join(format!("rem-mcp-append-{}", now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("rem.db")).unwrap();
        store
            .upsert_session("codex-a", Some("t-codex-a"), "codex", Some("main"), None, 1000, None, false)
            .unwrap();
        store
            .insert_event("codex-a", 0, 1001, "user", None, "codex turn 0", None)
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
        let call_with = |cache: &mut ProjectCache,
                         name: &str,
                         extra: Value,
                         caller: &CallerIdentity|
         -> Result<Value, String> {
            let mut args = json!({"project_dir": dir_s, "sync": false});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            dispatch_tool(cache, name, &args, caller)
                .map(|raw| serde_json::from_str(&raw).unwrap())
        };
        let no_caller = CallerIdentity::default();

        // Two explicit threads on the same branch/day stay isolated.
        let r1 = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "thread one decision", "role": "decision", "thread_id": "t-1"}),
            &no_caller,
        )
        .unwrap();
        let r2 = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "thread two decision", "role": "decision", "thread_id": "t-2"}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(r1["session_id"], "rem~t~t-1");
        assert_eq!(r2["session_id"], "rem~t~t-2");
        assert_eq!(r1["seq"], 0);
        assert_eq!(r2["seq"], 0);

        let t1_read =
            call_with(&mut cache, "memory_read", json!({"thread_id": "t-1"}), &no_caller).unwrap();
        let t2_read =
            call_with(&mut cache, "memory_read", json!({"thread_id": "t-2"}), &no_caller).unwrap();
        assert_eq!(t1_read["events"].as_array().unwrap().len(), 1);
        assert_eq!(t1_read["events"][0]["content"], "thread one decision");
        assert_eq!(t2_read["events"].as_array().unwrap().len(), 1);
        assert_eq!(t2_read["events"][0]["content"], "thread two decision");

        // Two Codex callers on a shared server get separate manual sessions; codex-a inherits its thread,
        // while unsynced codex-b starts unthreaded and fills thread_id on a later append after sync.
        let caller_a = CallerIdentity { session_id: Some("codex-a".into()), thread_id: None };
        let caller_b = CallerIdentity { session_id: Some("codex-b".into()), thread_id: None };
        let ra = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "note from codex-a"}),
            &caller_a,
        )
        .unwrap();
        let rb0 = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "early note from codex-b"}),
            &caller_b,
        )
        .unwrap();
        assert_eq!(ra["session_id"], "rem~s~codex-a");
        assert_eq!(ra["thread_id"], "t-codex-a");
        assert_eq!(rb0["session_id"], "rem~s~codex-b");
        assert!(rb0.get("thread_id").is_none());

        // Provider codex-a transcript stays untouched under its original ID; thread read includes both.
        let codex_a_transcript = call_with(
            &mut cache,
            "memory_read",
            json!({"session_id": "codex-a"}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(codex_a_transcript["events"].as_array().unwrap().len(), 1);
        assert_eq!(codex_a_transcript["events"][0]["content"], "codex turn 0");
        let codex_a_thread = call_with(
            &mut cache,
            "memory_read",
            json!({"thread_id": "t-codex-a"}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(codex_a_thread["events"].as_array().unwrap().len(), 2);

        // Once codex-b is synced with a thread_id, a subsequent append fills the NULL thread_id.
        cache
            .get_mut(&dir)
            .unwrap()
            .store
            .upsert_session("codex-b", Some("t-codex-b"), "codex", Some("main"), None, 1002, None, false)
            .unwrap();
        let rb1 = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "later note from codex-b"}),
            &caller_b,
        )
        .unwrap();
        assert_eq!(rb1["session_id"], "rem~s~codex-b");
        assert_eq!(rb1["seq"], 1);
        assert_eq!(rb1["thread_id"], "t-codex-b");

        // Round-tripping returned manual IDs reuses them unchanged; conflicting thread reassignment fails atomically.
        let rt = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "second note for codex-a", "session_id": "rem~s~codex-a"}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(rt["session_id"], "rem~s~codex-a");
        assert_eq!(rt["seq"], 1);
        assert_eq!(rt["thread_id"], "t-codex-a");

        let conflict_err = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "hijack attempt", "session_id": "rem~s~codex-a", "thread_id": "t-hijack"}),
            &no_caller,
        )
        .unwrap_err();
        assert!(conflict_err.contains("refusing to reassign"));
        let check_a = call_with(
            &mut cache,
            "memory_read",
            json!({"session_id": "rem~s~codex-a"}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(check_a["events"].as_array().unwrap().len(), 2);
        let hijack_read = call_with(
            &mut cache,
            "memory_read",
            json!({"thread_id": "t-hijack"}),
            &no_caller,
        )
        .unwrap();
        assert!(hijack_read["events"].as_array().unwrap().is_empty());

        // Passing a canonical rem~t~... ID with a mismatched thread_id is rejected even before creation.
        let mismatch_err = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "bad", "session_id": "rem~t~fresh-1", "thread_id": "fresh-2"}),
            &no_caller,
        )
        .unwrap_err();
        assert!(mismatch_err.contains("refusing to reassign"));

        // Colon-containing T3 thread IDs (with % and ~) encode reversibly without ':' and preserve adopted origin.
        let weird_tid = "mcp:launch:abc%1~2";
        let t3_only = CallerIdentity { session_id: None, thread_id: Some(weird_tid.into()) };
        let rc = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "adopted colon thread handoff", "session_id": "   ", "thread_id": "  "}),
            &t3_only,
        )
        .unwrap();
        let colon_sid = rc["session_id"].as_str().unwrap().to_owned();
        assert_eq!(colon_sid, "rem~t~mcp%3Alaunch%3Aabc%251%7E2");
        assert!(!colon_sid.contains(':'));
        assert_eq!(rc["thread_id"], weird_tid);
        let rc2 = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "roundtrip colon thread", "session_id": colon_sid}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(rc2["session_id"], colon_sid);
        assert_eq!(rc2["seq"], 1);
        assert_eq!(rc2["thread_id"], weird_tid);

        cache
            .get_mut(&dir)
            .unwrap()
            .store
            .conn()
            .execute(
                "INSERT INTO adopted_threads (thread_id, origin_root) VALUES (?1, '/work/other')",
                [weird_tid],
            )
            .unwrap();
        let listed = call_with(
            &mut cache,
            "memory_list_sessions",
            json!({"thread_id": weird_tid}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(listed["sessions"][0]["origin"], "/work/other");
        let searched = call_with(
            &mut cache,
            "memory_search",
            json!({"query": "adopted colon thread"}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(searched["hits"][0]["origin"], "/work/other");

        // Threadless fallback uses rem~d~{day}~{branch} with no thread_id and round-trips cleanly.
        let rd = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "anonymous daily note"}),
            &no_caller,
        )
        .unwrap();
        let daily_sid = rd["session_id"].as_str().unwrap().to_owned();
        assert!(daily_sid.starts_with("rem~d~"));
        assert!(!daily_sid.contains(':'));
        assert!(rd.get("thread_id").is_none());
        let rd2 = call_with(
            &mut cache,
            "memory_append",
            json!({"content": "second daily note", "session_id": daily_sid}),
            &no_caller,
        )
        .unwrap();
        assert_eq!(rd2["session_id"], daily_sid);
        assert_eq!(rd2["seq"], 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
