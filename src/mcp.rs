use crate::db::{now_ms, Store};
use crate::project::ProjectContext;
use crate::sync::sync_project_transcripts;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::env;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

const SYNC_DEBOUNCE: Duration = Duration::from_millis(1500);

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
            "initialize" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {
                        "tools": {}
                    },
                    "serverInfo": {
                        "name": "rem",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            }),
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
                match dispatch_tool(&mut cache, name, &args) {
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
    json!([
        {
            "name": "memory_list_sessions",
            "description": "List recent agent sessions for this project (shared across all git worktrees). Use first to orient on recent work, branches, and handoffs.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "project_dir": { "type": "string", "description": "Optional project directory (defaults to current working directory)." },
                    "branch": { "type": "string", "description": "Filter by git branch name (populated for claude-code, codex, and memory_append; null for antigravity). Excludes sessions adopted from other folders." },
                    "agent": { "type": "string", "description": "Filter by agent name (claude-code, codex, antigravity, or a memory_append agent name)." },
                    "thread_id": { "type": "string", "description": "Filter by shared T3 thread_id across handed-off provider sessions." },
                    "since_hours": { "type": "number", "description": "Only return sessions updated within the last N hours." },
                    "limit": { "type": "integer", "description": "Max sessions to return (default 20, max 200)." },
                    "sync": { "type": "boolean", "description": "Run incremental transcript sync before reading. When omitted, syncs if >1.5s since last sync; set true to force an immediate sync or false to skip." }
                }
            }
        },
        {
            "name": "memory_search",
            "description": "Full-text BM25 search (SQLite FTS5) over all raw agent turns, tool calls, errors, and handoffs for this project. Returns short snippets with session_id and seq; follow up with memory_read to inspect surrounding turns.",
            "inputSchema": {
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": { "type": "string", "description": "FTS5 query (keywords, \"exact phrases\", AND/OR/NOT, or raw symbols/error strings)." },
                    "project_dir": { "type": "string" },
                    "branch": { "type": "string", "description": "Filter by git branch (populated for claude-code, codex, and memory_append; null for antigravity). Excludes sessions adopted from other folders." },
                    "role": { "type": "string", "description": "Filter by role: user, assistant, tool_call, tool_result, handoff, decision, note." },
                    "file": { "type": "string", "description": "Filter to events touching a file path substring." },
                    "since_hours": { "type": "number" },
                    "limit": { "type": "integer", "description": "Max hits to return (default 15, max 100)." },
                    "sync": { "type": "boolean", "description": "Run incremental transcript sync before searching. When omitted, syncs if >1.5s since last sync; set true to force an immediate sync or false to skip." }
                }
            }
        },
        {
            "name": "memory_read",
            "description": "Read verbatim turns from a specific session (by session_id and start_seq..=end_seq) OR across all handed-off provider sessions in a shared thread (by thread_id, ordered chronologically by ts).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string", "description": "Read one provider session by sequence range." },
                    "thread_id": { "type": "string", "description": "Read all provider sessions sharing this T3 thread_id in chronological order." },
                    "start_seq": { "type": "integer", "description": "First sequence number for session_id, or row offset for thread_id (default 0)." },
                    "end_seq": { "type": "integer", "description": "Last sequence number inclusive for session_id, or end index for thread_id (default start_seq + 20)." },
                    "max_chars_per_event": { "type": "integer", "description": "Truncate individual events above this byte count (default 4000)." },
                    "project_dir": { "type": "string" },
                    "sync": { "type": "boolean", "description": "Run incremental transcript sync before reading (debounced 1.5s when omitted; true forces sync, false skips)." }
                }
            }
        },
        {
            "name": "memory_query",
            "description": "Execute a read-only SQLite SELECT/WITH query (2s timeout) against this project's memory database. Tables: sessions(session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title), events(id, session_id, seq, ts, role, tool_name, content, files_touched), events_fts(content, files_touched), adopted_threads(thread_id, origin_root).",
            "inputSchema": {
                "type": "object",
                "required": ["sql"],
                "properties": {
                    "sql": { "type": "string", "description": "Read-only SQL SELECT or WITH statement." },
                    "max_rows": { "type": "integer", "description": "Max rows to return (default 100, max 500)." },
                    "project_dir": { "type": "string" },
                    "sync": { "type": "boolean", "description": "Run incremental transcript sync before reading (debounced 1.5s when omitted; true forces sync, false skips)." }
                }
            }
        },
        {
            "name": "memory_append",
            "description": "Append an explicit handoff, decision, or note event to this project's shared append-only memory log. Never overwrites existing history.",
            "inputSchema": {
                "type": "object",
                "required": ["content"],
                "properties": {
                    "content": { "type": "string", "description": "Text to append (e.g. handoff summary, architectural decision, dead-end tried)." },
                    "role": { "type": "string", "description": "Event role: handoff (default), decision, or note." },
                    "session_id": { "type": "string", "description": "Optional session ID (defaults to auto-generated per-branch/day session)." },
                    "thread_id": { "type": "string", "description": "Optional T3 thread_id to associate this session with." },
                    "agent": { "type": "string", "description": "Agent name (default 'agent')." },
                    "title": { "type": "string", "description": "Optional short title for the session." },
                    "files_touched": { "type": "array", "items": { "type": "string" }, "description": "Relevant file paths." },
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

fn dispatch_tool(cache: &mut ProjectCache, name: &str, args: &Value) -> Result<String, String> {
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
                .search(query, branch, role, file, since_ms, limit)?;
            let out = json!({
                "db_path": entry.ctx.db_path,
                "query": query,
                "hits": hits
            });
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_read" => {
            let session_id = args.get("session_id").and_then(Value::as_str);
            let thread_id = args.get("thread_id").and_then(Value::as_str);
            if session_id.is_none() && thread_id.is_none() {
                return Err("missing required argument: session_id or thread_id".to_string());
            }
            let entry = get_or_open(cache, args, sync_mode)?;
            let start_seq = args.get("start_seq").and_then(Value::as_i64).unwrap_or(0);
            let end_seq = args
                .get("end_seq")
                .and_then(Value::as_i64)
                .unwrap_or(start_seq + 20);
            let max_chars = args
                .get("max_chars_per_event")
                .and_then(Value::as_u64)
                .unwrap_or(4000) as usize;
            let events = if let Some(tid) = thread_id {
                let limit = (end_seq - start_seq + 1).max(1);
                entry.store.read_thread(tid, start_seq, limit, max_chars)?
            } else {
                entry
                    .store
                    .read_session(session_id.unwrap(), start_seq, end_seq, max_chars)?
            };
            let out = json!({
                "session_id": session_id,
                "thread_id": thread_id,
                "start_seq": start_seq,
                "end_seq": end_seq,
                "events": events
            });
            serde_json::to_string(&out).map_err(|e| e.to_string())
        }
        "memory_query" => {
            let sql = args
                .get("sql")
                .and_then(Value::as_str)
                .ok_or("missing required argument: sql")?;
            let entry = get_or_open(cache, args, sync_mode)?;
            let max_rows = args.get("max_rows").and_then(Value::as_u64).unwrap_or(100) as usize;
            let rows = entry.store.query_read_only(sql, max_rows)?;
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
