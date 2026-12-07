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
/// Newest first; an unsupported request gets the newest.
const PROTOCOL_VERSIONS: &[&str] = &["2025-06-18", "2025-03-26", "2024-11-05"];
const SCHEMA_SUMMARY: &str = "Tables: sessions(session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title), events(id, session_id, seq, ts, role, tool_name, content, files_touched), events_fts(content, files_touched), adopted_threads(thread_id, origin_root).";

const SERVER_INSTRUCTIONS: &str = "\
Shared append-only project memory across Claude Code, Codex, Antigravity, and git worktrees. \
Only query when you think (or the request suggests) prior sessions or another thread hold context not in current code — e.g. past decisions/tradeoffs, what happened earlier, a handed-off/cross-project thread, or a recurring bug. Skip otherwise to avoid bloating context. \
Start with `memory_search`; use `memory_read(..., roles?)` for verbatim turns. \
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
            "description": "FTS5 BM25 search over past turns, tool logs, decisions, and handoffs (decisions/handoffs rank first). Returns snippets with session_id and seq; follow up with memory_read.",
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
            "description": "Read verbatim turns by session_id (start_seq..=end_seq) or chronologically by thread_id (start_seq/end_seq are offsets). Pass roles, e.g. [\"user\",\"assistant\",\"decision\",\"handoff\"], to skip verbose tool output.",
            "annotations": { "readOnlyHint": true },
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "thread_id": { "type": "string" },
                    "start_seq": { "type": "integer", "minimum": 0, "default": 0 },
                    "end_seq": { "type": "integer", "minimum": 0, "description": "Inclusive end seq/offset (default start_seq + 20)." },
                    "roles": {
                        "type": "array",
                        "items": { "type": "string", "enum": role_enum },
                        "description": "Only return events with these roles."
                    },
                    "max_chars_per_event": { "type": "integer", "minimum": 0, "default": 4000 },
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
            // Antigravity and adopted sessions have no local branch, so `branch` silently hides them.
            let branch_hid_matches = hits.is_empty()
                && branch.is_some()
                && !entry
                    .store
                    .search(query, None, role, file, since_ms, 1)?
                    .is_empty();
            let mut out = json!({
                "db_path": entry.ctx.db_path,
                "query": query,
                "hits": hits
            });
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
            let start_seq = args.get("start_seq").and_then(Value::as_i64).unwrap_or(0);
            let end_seq = args
                .get("end_seq")
                .and_then(Value::as_i64)
                .unwrap_or(start_seq + 20);
            let max_chars = args
                .get("max_chars_per_event")
                .and_then(Value::as_u64)
                .unwrap_or(4000) as usize;
            let roles: Vec<&str> = args
                .get("roles")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let events = if let Some(tid) = thread_id {
                let limit = (end_seq - start_seq + 1).max(1);
                entry
                    .store
                    .read_thread(tid, start_seq, limit, max_chars, &roles)?
            } else {
                entry.store.read_session(
                    session_id.unwrap(),
                    start_seq,
                    end_seq,
                    max_chars,
                    &roles,
                )?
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
            dispatch_tool(&mut cache, name, &args)
        };

        // A branch filter hides Antigravity (branch=NULL) sessions; the hint says so.
        let search: Value = serde_json::from_str(
            &call("memory_search", json!({"query": "OOM", "branch": "main"})).unwrap(),
        )
        .unwrap();
        assert!(search["hits"].as_array().unwrap().is_empty());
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

        let _ = std::fs::remove_dir_all(&dir);
    }
}
