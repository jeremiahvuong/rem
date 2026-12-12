use crate::db::{
    now_ms, serialized_json_len, truncate_utf8, EventRecord, ReadOptions, Store, RESPONSE_BUDGET,
};
use crate::project::ProjectContext;
use crate::sync::sync_project_transcripts;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::env;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const READ_TAIL_RESERVE: usize = 64;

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
                let caller = (name == "memory_search")
                    .then(|| caller_session(&params))
                    .flatten();
                match dispatch_tool(&mut cache, name, &args, caller.as_deref()) {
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
                            // Setup errors can echo the caller's project path more than once.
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
            "description": "Read verbatim turns of a session (start_seq/end_seq are seqs) or of a whole thread in time order (start_seq/end_seq are offsets into the role-filtered list). Without end_seq, returns up to 21 matching events plus next_start when more remain; pass it back as start_seq. Pass roles, e.g. [\"user\",\"assistant\",\"decision\",\"handoff\"], to skip verbose tool output. Pages are limited to 256 KiB. Pass `next_start` back as `start_seq` to continue, including within an explicit range. `truncated: true` indicates the byte budget shortened the page.",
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
            "description": format!("Run read-only SQLite queries with an approximately 2-second timeout and a 256 KiB result budget. `truncated: true` means additional rows were omitted. Narrow the projection or paginate with SQL. {SCHEMA_SUMMARY}"),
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
            let explicit_cap = args
                .get("max_chars_per_event")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let mut resp = ReadResponse {
                db_path: &entry.ctx.db_path,
                end_seq,
                events: &[],
                next_start: None,
                session_id: if thread_id.is_some() { None } else { session_id },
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
                max_bytes: Some(remaining.saturating_sub(READ_TAIL_RESERVE)),
            };
            let page = if let Some(tid) = thread_id {
                entry.store.read_thread(tid, start_seq, end_seq, opts, &roles)?
            } else {
                entry
                    .store
                    .read_session(session_id.unwrap(), start_seq, end_seq, opts, &roles)?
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
            let entry = get_or_open(cache, args, sync_mode)?;
            let max_rows = args.get("max_rows").and_then(Value::as_u64).unwrap_or(100) as usize;
            let res = entry
                .store
                .query_read_only(sql, max_rows)
                .map_err(|e| format!("{e}. {SCHEMA_SUMMARY}"))?;
            let mut out = json!({
                "row_count": res.rows.len(),
                "rows": res.rows
            });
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
            let default_sid = format!(
                "manual-{}-{}",
                entry.ctx.branch.as_deref().unwrap_or("local"),
                day_bucket
            );
            let session_id = args
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or(&default_sid);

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
                session_id,
                args.get("thread_id").and_then(Value::as_str),
                agent,
                entry.ctx.branch.as_deref(),
                entry.ctx.git_sha.as_deref(),
                ts,
                title,
                title.is_some(),
            )?;
            let seq = entry.store.append_event(
                session_id,
                None,
                ts,
                role,
                None,
                content,
                files_joined.as_deref(),
            )?;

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

        // SQLite includes the entire invalid path in the error, even for short SQL.
        let sql = "SELECT json_extract('{}', replace(printf('%.*c', 100000, 'x'), 'x', '🦀'))";
        let err = call("memory_query", json!({"sql": sql})).unwrap_err();
        assert!(err.len() <= RESPONSE_BUDGET);
        assert!(err.starts_with("SQL row error:"));
        assert!(err.contains("[truncated"));
        assert!(err.ends_with(SCHEMA_SUMMARY));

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
        assert!(page.get("truncated").is_none());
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
    fn read_and_query_enforce_response_budget_pagination_and_echo_suppression() {
        let dir = env::temp_dir().join(format!("rem-mcp-budget-{}", now_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir.join("rem.db")).unwrap();
        store
            .upsert_session("s1", Some("t1"), "claude-code", None, None, 1000, None, false)
            .unwrap();
        store
            .upsert_session("s2", Some("t1"), "codex", None, None, 2000, None, false)
            .unwrap();
        // s1: 12 interleaved assistant (30 KiB prose) and tool_result (30 KiB) events.
        for i in 0..12 {
            store
                .append_event(
                    "s1",
                    Some(i * 2),
                    1000 + i * 2,
                    "tool_result",
                    None,
                    &format!("tool-{i:02} {}", "t".repeat(30_000)),
                    None,
                )
                .unwrap();
            store
                .append_event(
                    "s1",
                    Some(i * 2 + 1),
                    1000 + i * 2 + 1,
                    "assistant",
                    None,
                    &format!("prose-s1-{i:02} {}", "p".repeat(30_000)),
                    None,
                )
                .unwrap();
        }
        // s2: 4 more 30 KiB assistant events in the same thread t1.
        for i in 0..4 {
            store
                .append_event(
                    "s2",
                    Some(i),
                    2000 + i,
                    "assistant",
                    None,
                    &format!("prose-s2-{i:02} {}", "q".repeat(30_000)),
                    None,
                )
                .unwrap();
        }

        // Oversized event (300 KiB files_touched) in its own session to test single-event budget error.
        store
            .upsert_session("s-huge", None, "codex", None, None, 2500, None, false)
            .unwrap();
        store
            .conn()
            .execute(
                "INSERT INTO events (session_id, seq, ts, role, content, files_touched)
                 VALUES ('s-huge', 0, 2501, 'user', 'huge files', ?1)",
                rusqlite::params!["f".repeat(300_000)],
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
        let mut call_raw = |name: &str, extra: Value| -> Result<String, String> {
            let mut args = json!({"project_dir": dir_s, "sync": false});
            args.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            dispatch_tool(&mut cache, name, &args, None)
        };

        // Empty pages still echo the ID. Count JSON escaping and allow an exact fit.
        for key in ["session_id", "thread_id"] {
            let overhead = call_raw("memory_read", json!({(key): ""})).unwrap().len();
            let mut id = "x".repeat(RESPONSE_BUDGET - overhead);
            let exact = call_raw("memory_read", json!({(key): id})).unwrap();
            assert_eq!(exact.len(), RESPONSE_BUDGET);
            if key == "thread_id" {
                // The same metadata leaves no room for even a small matching event.
                call_raw(
                    "memory_append",
                    json!({"session_id": "short", "thread_id": id, "content": "test"}),
                )
                .unwrap();
                let err = call_raw("memory_read", json!({"thread_id": id})).unwrap_err();
                assert!(err.contains(" 0 bytes available"));
            }
            id.pop();
            id.push('"'); // One extra byte after escaping.
            let result = call_raw("memory_read", json!({(key): id}));
            assert!(matches!(result, Err(e) if e.contains("budget") && e.len() <= RESPONSE_BUDGET));
        }

        // 1. Session read with sparse role filter + explicit end_seq hits 256 KiB budget and pages cleanly.
        let mut seen_seqs = Vec::new();
        let mut cursor = 0i64;
        let mut first_read_raw = String::new();
        let mut saw_truncated = false;
        loop {
            let raw = call_raw(
                "memory_read",
                json!({"session_id": "s1", "start_seq": cursor, "end_seq": 23, "roles": ["assistant"]}),
            )
            .unwrap();
            assert!(raw.len() <= RESPONSE_BUDGET, "read payload exceeded budget: {}", raw.len());
            assert!(raw.starts_with("{\"db_path\":"));
            if first_read_raw.is_empty() {
                first_read_raw = raw.clone();
            }
            let val: Value = serde_json::from_str(&raw).unwrap();
            for ev in val["events"].as_array().unwrap() {
                seen_seqs.push(ev["seq"].as_i64().unwrap());
            }
            if val.get("truncated") == Some(&json!(true)) {
                saw_truncated = true;
                assert!(val.get("next_start").is_some());
            }
            match val.get("next_start").and_then(Value::as_i64) {
                Some(next) => {
                    assert!(next > cursor);
                    cursor = next;
                }
                None => break,
            }
        }
        assert!(saw_truncated);
        let expected_seqs: Vec<i64> = (0..12).map(|i| i * 2 + 1).collect();
        assert_eq!(seen_seqs, expected_seqs);

        // 2. Multi-session thread read with explicit end_seq visits all 16 assistant events exactly once.
        let mut thread_ids = Vec::new();
        let mut offset = 0i64;
        let mut saw_thread_truncated = false;
        loop {
            let raw = call_raw(
                "memory_read",
                json!({"thread_id": "t1", "start_seq": offset, "end_seq": 15, "roles": ["assistant"]}),
            )
            .unwrap();
            assert!(raw.len() <= RESPONSE_BUDGET);
            assert!(raw.starts_with("{\"db_path\":"));
            let val: Value = serde_json::from_str(&raw).unwrap();
            for ev in val["events"].as_array().unwrap() {
                thread_ids.push((
                    ev["session_id"].as_str().unwrap().to_string(),
                    ev["seq"].as_i64().unwrap(),
                ));
            }
            if val.get("truncated") == Some(&json!(true)) {
                saw_thread_truncated = true;
            }
            match val.get("next_start").and_then(Value::as_i64) {
                Some(next) => {
                    assert!(next > offset);
                    offset = next;
                }
                None => break,
            }
        }
        assert!(saw_thread_truncated);
        assert_eq!(thread_ids.len(), 16);
        assert_eq!(thread_ids[0], ("s1".to_string(), 1));
        assert_eq!(thread_ids[11], ("s1".to_string(), 23));
        assert_eq!(thread_ids[12], ("s2".to_string(), 0));
        assert_eq!(thread_ids[15], ("s2".to_string(), 3));

        // 3. Default tool cap (4000 bytes) fits all 12 tool events in one page; explicit 0 triggers budget.
        let tools_default: Value = serde_json::from_str(
            &call_raw(
                "memory_read",
                json!({"session_id": "s1", "end_seq": 23, "roles": ["tool_result"]}),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(tools_default["events"].as_array().unwrap().len(), 12);
        assert!(tools_default.get("truncated").is_none());
        assert!(tools_default.get("next_start").is_none());

        let tools_uncapped_raw = call_raw(
            "memory_read",
            json!({"session_id": "s1", "end_seq": 23, "roles": ["tool_result"], "max_chars_per_event": 0}),
        )
        .unwrap();
        assert!(tools_uncapped_raw.len() <= RESPONSE_BUDGET);
        let tools_uncapped: Value = serde_json::from_str(&tools_uncapped_raw).unwrap();
        assert_eq!(tools_uncapped["truncated"], true);
        assert!(tools_uncapped["events"].as_array().unwrap().len() < 12);
        assert!(tools_uncapped.get("next_start").is_some());

        // 4. Oversized single event (300 KiB files_touched) errors cleanly instead of exceeding budget.
        assert!(call_raw("memory_read", json!({"session_id": "s-huge", "start_seq": 0})).is_err());

        // 5. Truncated memory_query payload stays <= 256 KiB, starts with `{"row_count":`, and both
        //    truncated read/query results remain hidden from default search self-echo suppression.
        let query_raw = call_raw(
            "memory_query",
            json!({"sql": "SELECT session_id, seq, content AS c1, content AS c2, content AS c3 FROM events WHERE content LIKE 'prose-%' ORDER BY id", "max_rows": 100}),
        )
        .unwrap();
        assert!(query_raw.len() <= RESPONSE_BUDGET);
        assert!(query_raw.starts_with("{\"row_count\":"));
        let query_val: Value = serde_json::from_str(&query_raw).unwrap();
        assert_eq!(query_val["truncated"], true);

        let store = &cache.get_mut(&dir).unwrap().store;
        store
            .upsert_session("echo", None, "claude-code", None, None, 3000, None, false)
            .unwrap();
        store
            .append_event("echo", Some(0), 3001, "tool_result", None, &first_read_raw, None)
            .unwrap();
        store
            .append_event("echo", Some(1), 3002, "tool_result", None, &query_raw, None)
            .unwrap();
        assert!(store
            .search("db_path", None, None, None, None, None, 10)
            .unwrap()
            .is_empty());
        assert!(store
            .search("row_count", None, None, None, None, None, 10)
            .unwrap()
            .is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
