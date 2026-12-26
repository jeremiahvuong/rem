use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_ID: AtomicUsize = AtomicUsize::new(0);

struct Env(PathBuf);

fn strip_verbatim(path: PathBuf) -> PathBuf {
    #[cfg(windows)]
    if let Some(s) = path.to_str() {
        if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
            return PathBuf::from(format!(r"\\{rest}"));
        }
        if let Some(rest) = s.strip_prefix(r"\\?\") {
            if rest.as_bytes().get(1) == Some(&b':') {
                return PathBuf::from(rest);
            }
        }
    }
    path
}

fn file_uri(path: &Path) -> String {
    let s = path.to_string_lossy().replace('\\', "/");
    if s.starts_with('/') { format!("file://{s}") } else { format!("file:///{s}") }
}

impl Env {
    fn new(name: &str) -> Self {
        let n = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("rem-{name}-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(strip_verbatim(dir.canonicalize().unwrap()))
    }

    fn git(&self, dir: &Path, args: &[&str]) {
        fs::create_dir_all(dir).unwrap();
        let out = Command::new("git")
            .current_dir(dir)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    }

    fn init_repo(&self, rel: &str, origin: Option<&str>) -> PathBuf {
        let dir = self.0.join(rel);
        self.git(&dir, &["init", "-q"]);
        fs::write(dir.join("README"), "hi\n").unwrap();
        self.git(&dir, &["add", "."]);
        self.git(&dir, &["commit", "-q", "-m", "init"]);
        if let Some(url) = origin {
            self.git(&dir, &["remote", "add", "origin", url]);
        }
        dir
    }

    fn rem(&self, cwd: &Path) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rem"));
        cmd.current_dir(cwd)
            .env("HOME", &self.0)
            .env("T3CODE_HOME", self.0.join(".t3"))
            .env("REM_DATA_DIR", self.0.join("data"))
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_ALLOW_PROTOCOL", "file");
        for k in [
            "REM_PROJECT_DIR", "REM_DB_PATH", "REM_REMOTE", "T3CODE_THREAD_ID",
            "CLAUDE_CODE_SESSION_ID", "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR",
            "GIT_CEILING_DIRECTORIES", "GIT_DISCOVERY_ACROSS_FILESYSTEM",
        ] {
            cmd.env_remove(k);
        }
        cmd
    }

    fn run_ok(&self, cwd: &Path, args: &[&str]) -> String {
        let out = self.rem(cwd).args(args).output().unwrap();
        assert!(out.status.success(), "rem {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).into_owned()
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct McpClient {
    child: Child,
    id: u64,
}

impl McpClient {
    fn spawn(cmd: &mut Command) -> Self {
        let child = cmd.arg("mcp").stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().unwrap();
        Self { child, id: 0 }
    }

    fn req(&mut self, method: &str, params: Value) -> Value {
        self.id += 1;
        let msg = json!({"jsonrpc": "2.0", "id": self.id, "method": method, "params": params});
        writeln!(self.child.stdin.as_mut().unwrap(), "{msg}").unwrap();
        let mut line = String::new();
        BufReader::new(self.child.stdout.as_mut().unwrap()).read_line(&mut line).unwrap();
        serde_json::from_str(&line).expect("jsonrpc response")
    }

    fn call_raw(&mut self, name: &str, args: Value, caller: Option<&str>) -> Value {
        let mut params = json!({"name": name, "arguments": args});
        if let Some(tid) = caller {
            params["_meta"] = json!({"threadId": tid});
        }
        self.req("tools/call", params)["result"].clone()
    }

    fn call(&mut self, name: &str, args: Value, caller: Option<&str>) -> Value {
        let res = self.call_raw(name, args, caller);
        assert_ne!(res["isError"], true, "tool error: {res}");
        serde_json::from_str(res["content"][0]["text"].as_str().unwrap()).unwrap()
    }

    fn finish(mut self) {
        drop(self.child.stdin.take());
        assert!(self.child.wait().unwrap().success());
    }
}

fn claude_dir(home: &Path, project: &Path) -> PathBuf {
    let enc: String = project
        .to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '-' })
        .collect();
    let dir = home.join(".claude/projects").join(enc);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_codex(home: &Path, file: &str, id: &str, cwd: &Path, items: &[Value]) -> PathBuf {
    let dir = home.join(".codex/sessions/2026/01/01");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("rollout-{file}.jsonl"));
    let mut f = OpenOptions::new().create(true).append(true).open(&path).unwrap();
    if f.metadata().unwrap().len() == 0 {
        writeln!(f, "{}", json!({"type":"session_meta","payload":{"id":id,"cwd":cwd,"git":{"branch":"main"}}})).unwrap();
    }
    for item in items {
        writeln!(f, "{item}").unwrap();
    }
    path
}

fn pb_varint(mut v: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        out.push(if v == 0 { b } else { b | 0x80 });
        if v == 0 { return out; }
    }
}

fn pb_ld(field: u64, data: &[u8]) -> Vec<u8> {
    let mut out = pb_varint(field << 3 | 2);
    out.extend(pb_varint(data.len() as u64));
    out.extend_from_slice(data);
    out
}

fn pb_ts(secs: u64) -> Vec<u8> {
    let mut inner = pb_varint(1 << 3);
    inner.extend(pb_varint(secs));
    pb_ld(5, &pb_ld(1, &inner))
}

#[test]
fn init_sync_and_multi_agent_ingestion() {
    let env = Env::new("multi-agent");
    let repo = env.init_repo("repo", None);
    let wt = env.0.join("wt");
    env.git(&repo, &["worktree", "add", "-q", "-b", "feat", wt.to_str().unwrap()]);

    // 1. Claude Code (in linked worktree) + subagent + attachment + T3 wrapper + secret
    let cdir = claude_dir(&env.0, &wt);
    let claude_secret = "sk-ant-1234567890abcdefghij";
    fs::write(
        cdir.join("c1.jsonl"),
        [
            json!({"type":"user","sessionId":"c1","cwd":wt,"gitBranch":"feat","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":format!("<t3_code_instructions>sys</t3_code_instructions><user_request>Claude worktree task {claude_secret}</user_request>")},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AAAA"}}]}}),
            json!({"type":"assistant","sessionId":"c1","cwd":wt,"timestamp":"2026-01-01T00:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"Claude reply done"}]}}),
            json!({"type":"custom-title","sessionId":"c1","customTitle":"Custom Claude Title"}),
        ].map(|v| v.to_string()).join("\n") + "\n",
    ).unwrap();
    fs::create_dir_all(cdir.join("c1/subagents")).unwrap();
    fs::write(
        cdir.join("c1/subagents/agent-a1.jsonl"),
        format!("{}\n", json!({"type":"assistant","sessionId":"c1","agentId":"a1","timestamp":"2026-01-01T00:00:03Z","message":{"role":"assistant","content":"Subagent insight"}})),
    ).unwrap();

    // 2. Codex (in main checkout) + tool call + secret + T3 replay skip + guardian skip + archived rollout
    let codex_secret = "ghp_1234567890abcdefghijklmnop";
    let codex_path = write_codex(&env.0, "2026-01-01T00-01-00-x1", "x1", &repo, &[
        json!({"type":"response_item","timestamp":"2026-01-01T00:01:00Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"[Historical user; thread=t1; item=1]\nSkipped replay"}]}}),
        json!({"type":"response_item","timestamp":"2026-01-01T00:01:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":format!("Codex prompt {codex_secret}")}]}}),
        json!({"type":"response_item","timestamp":"2026-01-01T00:01:02Z","payload":{"type":"function_call","name":"read_file","arguments":"{\"path\":\"src/lib.rs\"}"}}),
        json!({"type":"response_item","timestamp":"2026-01-01T00:01:03Z","payload":{"type":"function_call_output","output":"file contents"}}),
    ]);
    fs::write(
        env.0.join(".codex/sessions/2026/01/01/rollout-2026-01-01T00-02-00-g1.jsonl"),
        [
            json!({"type":"session_meta","payload":{"id":"g1","cwd":repo,"source":{"subagent":{"other":"guardian"}}}}),
            json!({"type":"response_item","timestamp":"2026-01-01T00:02:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Guardian policy check"}]}}),
        ].map(|v| v.to_string()).join("\n") + "\n",
    ).unwrap();
    let archived_dir = env.0.join(".codex/archived_sessions");
    fs::create_dir_all(&archived_dir).unwrap();
    fs::write(
        archived_dir.join("rollout-2026-01-01T00-03-00-arch1.jsonl"),
        [
            json!({"type":"session_meta","payload":{"id":"arch1","cwd":repo,"git":{"branch":"main"}}}),
            json!({"type":"response_item","timestamp":"2026-01-01T00:03:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Archived codex prompt"}]}}),
        ].map(|v| v.to_string()).join("\n") + "\n",
    ).unwrap();

    // 3. Antigravity (under T3CODE_HOME provider dir)
    let ag = env.0.join(".t3/userdata/providers/antigravity/inst1/antigravity-acp");
    fs::create_dir_all(ag.join("conversations")).unwrap();
    let summaries = Connection::open(ag.join("conversation_summaries.db")).unwrap();
    summaries.execute_batch(&format!(
        "CREATE TABLE conversation_summaries(conversation_id TEXT, title TEXT, workspace_uris TEXT);
         INSERT INTO conversation_summaries VALUES ('ag1', 'AG Title', '[{}]');",
        serde_json::to_string(&file_uri(&repo)).unwrap()
    )).unwrap();
    let conv = Connection::open(ag.join("conversations/ag1.db")).unwrap();
    conv.execute_batch("CREATE TABLE steps(idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB);").unwrap();
    let mut u = pb_ts(1_767_225_700);
    u.extend(pb_ld(19, &pb_ld(2, b"Antigravity nebula question")));
    let mut m = pb_ts(1_767_225_701);
    m.extend(pb_ld(20, &pb_ld(1, b"Antigravity nebula answer")));
    conv.execute("INSERT INTO steps VALUES (0, 14, 3, ?1), (1, 15, 3, ?2)", rusqlite::params![u, m]).unwrap();

    // Init & verify CLI + shared DB across worktrees + no .hints sidecar
    env.run_ok(&repo, &["init"]);
    let db_path = repo.join(".git/rem.db");
    assert!(db_path.is_file());
    assert!(!PathBuf::from(format!("{}.hints", db_path.display())).exists());
    assert!(env.run_ok(&wt, &["status"]).contains("initialized  : true"));

    let db = Connection::open(&db_path).unwrap();
    let agents: Vec<String> = db.prepare("SELECT DISTINCT agent FROM sessions ORDER BY agent").unwrap()
        .query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    assert_eq!(agents, vec!["antigravity", "claude-code", "codex"]);

    let all_text: String = db.prepare("SELECT content FROM events").unwrap()
        .query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect::<Vec<_>>().join("\n");
    assert!(!all_text.contains(claude_secret) && !all_text.contains(codex_secret));
    assert!(all_text.contains("sk-ant-[REDACTED]") && all_text.contains("ghp_[REDACTED]"));
    assert!(all_text.contains("[image: image/png, 3 B]"));
    assert!(all_text.contains("Subagent insight") && all_text.contains("Antigravity nebula answer"));
    assert!(all_text.contains("Archived codex prompt"));
    assert!(!all_text.contains("Guardian policy check"));
    assert_eq!(db.query_row("SELECT COUNT(*) FROM sessions WHERE session_id = 'g1'", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    assert_eq!(db.query_row("SELECT COUNT(*) FROM sessions WHERE session_id = 'arch1'", [], |r| r.get::<_, i64>(0)).unwrap(), 1);
    assert!(!all_text.contains("Skipped replay") && !all_text.contains("<t3_code_instructions>"));

    conv.execute("INSERT INTO steps VALUES (2, 14, 1, ?1)", [&u]).unwrap();
    env.run_ok(&repo, &["sync"]);
    let version = || db.query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0)).unwrap();
    let before = version();
    env.run_ok(&repo, &["sync"]);
    assert_eq!(version(), before);
    conv.execute("UPDATE steps SET status = 3 WHERE idx = 2", []).unwrap();
    env.run_ok(&repo, &["sync"]);
    assert_eq!(db.query_row("SELECT count(*) FROM events WHERE session_id = 'ag1'", [], |r| r.get::<_, i64>(0)).unwrap(), 3);

    // Rewrite Codex file (prefix edit + new turn) and verify replay deduplicates existing turns
    let mut raw = fs::read_to_string(&codex_path).unwrap();
    raw = raw.replacen("\"main\"", "\"main-renamed\"", 1);
    raw.push_str(&format!("{}\n", json!({"type":"response_item","timestamp":"2026-01-01T00:01:09Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Codex follow-up after rewrite"}]}})));
    fs::write(&codex_path, raw).unwrap();
    env.run_ok(&repo, &["sync"]);

    let codex_count: i64 = db.query_row("SELECT COUNT(*) FROM events WHERE session_id = 'x1'", [], |r| r.get(0)).unwrap();
    assert_eq!(codex_count, 4); // 3 original + 1 new, zero duplicates

    // Archiving a live Codex rollout reuses its live-path cursor key with zero writes or duplicates
    fs::rename(&codex_path, archived_dir.join(codex_path.file_name().unwrap())).unwrap();
    let before_archive = version();
    env.run_ok(&repo, &["sync"]);
    assert_eq!(version(), before_archive);
    let codex_count_after: i64 = db.query_row("SELECT COUNT(*) FROM events WHERE session_id = 'x1'", [], |r| r.get(0)).unwrap();
    assert_eq!(codex_count_after, 4);
    assert!(env.run_ok(&repo, &["search", "nebula"]).contains("Antigravity [nebula]"));
}

#[test]
fn mcp_tools_search_read_append_and_caller_exclusion() {
    let env = Env::new("mcp-tools");
    let repo = env.init_repo("repo", None);
    write_codex(&env.0, "other", "other", &repo, &[
        json!({"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Context handoff (summary):\nProvider context handoff. Thread: thr-1.\nUser message:\nDiscuss caching architecture"}]}}),
        json!({"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"We evaluated redis versus sqlite"}]}}),
        json!({"type":"response_item","timestamp":"2026-01-01T00:00:03Z","payload":{"type":"function_call","name":"mcp_rem_memory_search","arguments":"{\"query\":\"caching\"}"}}),
        json!({"type":"response_item","timestamp":"2026-01-01T00:00:04Z","payload":{"type":"function_call_output","output":"{\"db_path\":\"/tmp/rem.db\",\"hits\":[\"caching echo\"]}"}}),
    ]);
    write_codex(&env.0, "caller", "caller", &repo, &[
        json!({"type":"response_item","timestamp":"2026-01-01T00:00:05Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Current session mentions caching too"}]}}),
    ]);
    env.run_ok(&repo, &["init"]);

    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    let init = mcp.req("initialize", json!({"protocolVersion":"2025-06-18"}))["result"].clone();
    assert_eq!(init["serverInfo"]["name"], "rem");
    let instructions = init["instructions"].as_str().unwrap();
    assert!(instructions.len() < 2048);
    assert!(instructions.contains("unverified fragments") && instructions.contains("\"note\"") && instructions.contains("thread offset"));
    let tools = mcp.req("tools/list", json!({}))["result"]["tools"].as_array().unwrap().clone();
    assert_eq!(tools.len(), 5);
    assert!(tools.iter().find(|t| t["name"] == "memory_search").unwrap()["description"]
        .as_str()
        .unwrap()
        .contains("unverified fragments"));
    assert!(tools.iter().find(|t| t["name"] == "memory_append").unwrap()["description"]
        .as_str()
        .unwrap()
        .contains("rejected"));

    // Append a decision linked to thr-1
    let app = mcp.call("memory_append", json!({"role":"decision","thread_id":"thr-1","content":"Chose sqlite for caching simplicity"}), None);
    assert_eq!(app["ok"], true);
    assert_eq!(app["thread_id"], "thr-1");
    let manual_sid = app["session_id"].as_str().unwrap().to_owned();

    // Search excludes caller session, suppresses rem self-echoes, boosts decision first, supports OR fallback
    let search = mcp.call("memory_search", json!({"query":"caching nonexistent_token"}), Some("caller"));
    assert_eq!(search["excluded_session"], "caller");
    let hits = search["hits"].as_array().unwrap();
    assert!(!hits.is_empty());
    assert_eq!(hits[0]["role"], "decision");
    assert!(hits.iter().all(|h| h["session_id"] != "caller" && h["role"] != "tool_call" && h["role"] != "tool_result"));

    let phrase = mcp.call("memory_search", json!({"query":"\"caching nonexistent_token\""}), Some("caller"));
    assert!(phrase["hits"].as_array().unwrap().is_empty());

    let text = "-----BEGIN α -----BEGIN sk-1234567890abcdef\n-----BEGIN PRIVATE KEY-----\nsecret\n-----END PRIVATE KEY-----";
    let unlinked_manual = mcp.call("memory_append", json!({"content":text}), None);
    let db = Connection::open(repo.join(".git/rem.db")).unwrap();
    let stored: String = db.query_row("SELECT content FROM events ORDER BY id DESC LIMIT 1", [], |r| r.get(0)).unwrap();
    assert_eq!(stored, "-----BEGIN α -----BEGIN sk-[REDACTED]\n[PRIVATE KEY REDACTED]");

    // Session reads surface linked thread_id (and a hint only for linked manual sessions), keeping db_path first
    let manual_raw = mcp.call_raw("memory_read", json!({"session_id": manual_sid, "thread_id": "  "}), None);
    let manual_text = manual_raw["content"][0]["text"].as_str().unwrap();
    assert!(manual_text.starts_with("{\"db_path\":"));
    let manual_page: Value = serde_json::from_str(manual_text).unwrap();
    assert_eq!(manual_page["session_id"], manual_sid);
    assert_eq!(manual_page["thread_id"], "thr-1");
    assert!(manual_page["hint"].as_str().unwrap().contains("thread_id"));

    let linked_provider = mcp.call("memory_read", json!({"session_id":"other","end_seq":0}), None);
    assert_eq!(linked_provider["thread_id"], "thr-1");
    assert_eq!(linked_provider["events"].as_array().unwrap().len(), 1);
    assert_eq!(linked_provider["events"][0]["seq"], 0);
    assert!(linked_provider.get("hint").is_none());

    let unlinked_read = mcp.call("memory_read", json!({"session_id": unlinked_manual["session_id"]}), None);
    assert!(unlinked_read.get("thread_id").is_none() && unlinked_read.get("hint").is_none());

    // Read chronologically across thread (provider transcript + manual decision) with role filter & pagination
    let page = mcp.call("memory_read", json!({"thread_id":"thr-1","roles":["user","decision"],"start_seq":0,"end_seq":0}), None);
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert_eq!(page["next_start"], 1);
    let page2 = mcp.call("memory_read", json!({"thread_id":"thr-1","roles":["user","decision"],"start_seq":1}), None);
    assert_eq!(page2["events"][0]["role"], "decision");

    let sessions = mcp.call("memory_list_sessions", json!({"sync":false}), None);
    assert!(sessions["sessions"].as_array().unwrap().len() >= 3);
    mcp.finish();
}

#[test]
fn read_only_sql_sandbox() {
    let env = Env::new("sql-sandbox");
    let repo = env.init_repo("repo", None);
    write_codex(&env.0, "s1", "s1", &repo, &[
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"alpha queryable turn"}]}}),
        json!({"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"beta queryable turn"}]}}),
    ]);
    env.run_ok(&repo, &["init"]);

    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    let ok = mcp.call("memory_query", json!({"sql":"SELECT role FROM events ORDER BY seq","max_rows":1}), None);
    assert_eq!(ok["row_count"], 1);
    assert_eq!(ok["truncated"], true);

    let fts = mcp.call("memory_query", json!({"sql":"SELECT rowid FROM events_fts WHERE events_fts MATCH 'alpha'"}), None);
    assert_eq!(fts["row_count"], 1);
    assert!(mcp.call("memory_query", json!({"sql":"PRAGMA table_info(events)"}), None)["row_count"].as_u64().unwrap() > 0);

    let ver = mcp.call("memory_query", json!({"sql":"SELECT sqlite_version() AS v"}), None);
    let parts: Vec<u32> = ver["rows"][0]["v"].as_str().unwrap().split('.').map(|s| s.parse().unwrap()).collect();
    assert!(parts >= vec![3, 51, 3], "expected SQLite >= 3.51.3, got {parts:?}");

    for bad_sql in [
        "DELETE FROM events",
        "DROP TABLE events",
        "INSERT INTO db_meta VALUES ('x','y')",
        "PRAGMA user_version = 1",
        "ATTACH DATABASE ':memory:' AS x",
        "SELECT load_extension('evil')",
        "SELECT zeroblob(5000000)",
        "SELECT 1; SELECT 2",
    ] {
        let res = mcp.call_raw("memory_query", json!({"sql": bad_sql}), None);
        assert_eq!(res["isError"], true, "should block: {bad_sql}");
    }
    mcp.finish();
}

#[test]
fn t3_thread_linking_and_cross_project_adoption() {
    let env = Env::new("t3-adoption");
    let proj = env.init_repo("proj", None);
    let other = env.init_repo("other", None);

    write_codex(&env.0, "main-s", "main-s", &proj, &[
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Kickoff task"}]}}),
    ]);
    write_codex(&env.0, "fork-s", "fork-s", &proj, &[
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Context handoff (summary):\nProvider context handoff. Thread: parent-t.\nUser message:\nForked question"}]}}),
    ]);
    write_codex(&env.0, "child-s", "child-s", &other, &[
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Cross-project side chat answer"}]}}),
    ]);
    write_codex(&env.0, "stranger-s", "stranger-s", &other, &[
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Unrelated secret in other project"}]}}),
    ]);

    let dir = claude_dir(&env.0, &other);
    for sid in ["child-s", "stranger-s"] {
        let sub = dir.join(sid).join("subagents");
        fs::create_dir_all(&sub).unwrap();
        let msg = json!({"type":"assistant","sessionId":sid,"agentId":"a","message":{"content":"Subagent reply"}});
        fs::write(sub.join("agent-a.jsonl"), format!("{msg}\n")).unwrap();
    }
    let t3_dir = env.0.join(".t3/userdata");
    fs::create_dir_all(&t3_dir).unwrap();
    let t3 = Connection::open(t3_dir.join("statev2.sqlite")).unwrap();
    t3.execute_batch(&format!(r#"
        CREATE TABLE projection_projects(project_id TEXT, workspace_root TEXT);
        CREATE TABLE orchestration_v2_projection_threads(thread_id TEXT, project_id TEXT, active_provider_thread_id TEXT, payload_json TEXT);
        CREATE TABLE orchestration_v2_projection_messages(thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
        CREATE TABLE orchestration_v2_projection_provider_threads(provider_thread_id TEXT, thread_id TEXT, status TEXT, payload_json TEXT);
        INSERT INTO projection_projects VALUES ('p1', '{}'), ('p2', '{}');
        INSERT INTO orchestration_v2_projection_threads VALUES
            ('parent-t', 'p1', 'pt1', '{{}}'),
            ('fork-t',   'p1', 'pt2', '{{}}'),
            ('child-t',  'p2', 'pt3', '{{}}'),
            ('other-t',  'p2', 'pt4', '{{}}');
        INSERT INTO orchestration_v2_projection_messages VALUES
            ('child-t', 'user', '1', '{{"senderThreadId":"parent-t"}}'),
            ('other-t', 'user', '1', '{{}}');
        INSERT INTO orchestration_v2_projection_provider_threads VALUES
            ('pt1', 'parent-t', 'active', '{{"nativeThreadRef":{{"nativeId":"main-s","strength":"strong"}}}}'),
            ('pt2', 'fork-t',   'active', '{{"nativeThreadRef":{{"nativeId":"fork-s","strength":"strong"}}}}'),
            ('pt3', 'child-t',  'active', '{{"nativeThreadRef":{{"nativeId":"child-s","strength":"strong"}}}}'),
            ('pt4', 'other-t',  'active', '{{"nativeThreadRef":{{"nativeId":"stranger-s","strength":"strong"}}}}');
    "#, proj.display(), other.display())).unwrap();

    env.run_ok(&proj, &["init"]);
    let mut mcp = McpClient::spawn(&mut env.rem(&proj));
    // Write a manual note attached to fork-s; it inherits fork-t from T3 override
    let note = mcp.call("memory_append", json!({"session_id":"fork-s","content":"Note on fork"}), None);
    assert_eq!(note["thread_id"], "fork-t");

    let sessions = mcp.call("memory_list_sessions", json!({"sync":false}), None)["sessions"].as_array().unwrap().clone();
    let find = |sid: &str| sessions.iter().find(|s| s["session_id"] == sid);
    assert_eq!(find("main-s").unwrap()["thread_id"], "parent-t");
    assert_eq!(find("fork-s").unwrap()["thread_id"], "fork-t");
    assert_eq!(find("child-s").unwrap()["origin"], json!(other));
    assert_eq!(find("child-s:subagent:a").unwrap()["origin"], json!(other));
    assert!(find("stranger-s:subagent:a").is_none());
    assert!(find("stranger-s").is_none());
    mcp.finish();
}

#[test]
fn project_isolation_and_routing() {
    let env = Env::new("isolation");
    let a = env.init_repo("a", None);
    let b = env.init_repo("b", None);
    let nested = env.init_repo("a/nested", None);
    let plain = env.0.join("plain");
    fs::create_dir_all(&plain).unwrap();

    write_codex(&env.0, "sa", "sa", &a, &[json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"project_a_marker"}]}})]);
    write_codex(&env.0, "sb", "sb", &b, &[json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"project_b_marker"}]}})]);
    write_codex(&env.0, "sn", "sn", &nested, &[json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"nested_marker"}]}})]);
    write_codex(&env.0, "sp", "sp", &plain, &[json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"plain_marker"}]}})]);

    for dir in [&a, &b, &plain] {
        env.run_ok(dir, &["init"]);
    }

    let mut mcp = McpClient::spawn(&mut env.rem(&a));
    // Project A contains only A (not B or nested)
    let a_hits = mcp.call("memory_search", json!({"query":"project_a_marker OR project_b_marker OR nested_marker"}), None);
    let a_sids: Vec<_> = a_hits["hits"].as_array().unwrap().iter().map(|h| h["session_id"].as_str().unwrap()).collect();
    assert_eq!(a_sids, vec!["sa"]);

    // Route from A's MCP server to B and non-git plain folder via project_dir
    let b_hits = mcp.call("memory_search", json!({"query":"project_b_marker","project_dir":"../b"}), None);
    assert_eq!(b_hits["hits"][0]["session_id"], "sb");
    let p_hits = mcp.call("memory_search", json!({"query":"plain_marker","project_dir":plain}), None);
    assert_eq!(p_hits["hits"][0]["session_id"], "sp");
    mcp.finish();

    // REM_DB_PATH owner isolation: DB bound to A is rejected by B
    let custom_db = env.0.join("custom.db");
    assert!(env.rem(&a).env("REM_DB_PATH", &custom_db).arg("init").output().unwrap().status.success());
    let wrong = env.rem(&b).env("REM_DB_PATH", &custom_db).arg("sync").output().unwrap();
    assert!(!wrong.status.success());
}

#[test]
fn cross_machine_remote_sync() {
    let env = Env::new("remote-sync");
    let origin = env.0.join("origin.git");
    let memory = env.0.join("memory.git");
    env.git(&origin, &["init", "--bare", "-q"]);
    env.git(&memory, &["init", "--bare", "-q"]);

    let m1 = env.init_repo("m1", Some(origin.to_str().unwrap()));
    let m2 = env.init_repo("m2", Some(origin.to_str().unwrap()));
    let h1 = env.0.join("home1");
    let h2 = env.0.join("home2");
    fs::create_dir_all(&h1).unwrap();
    fs::create_dir_all(&h2).unwrap();

    let cmd_for = |home: &Path, cwd: &Path| {
        let mut c = env.rem(cwd);
        c.env("HOME", home).env("REM_DATA_DIR", home.join("data"));
        c
    };
    let run_as = |home: &Path, cwd: &Path, args: &[&str]| {
        let out = cmd_for(home, cwd).args(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
        out
    };

    // Configure separate memory remote on both machines
    run_as(&h1, &m1, &["remote", memory.to_str().unwrap()]);
    run_as(&h2, &m2, &["remote", memory.to_str().unwrap()]);

    // Shared transcript + divergent next turn on m1 vs m2
    let shared = json!({"type":"response_item","timestamp":"2026-01-01T00:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Shared first turn"}]}});
    write_codex(&h1, "s1", "s1", &m1, &[
        shared.clone(),
        json!({"type":"response_item","timestamp":"2026-01-01T00:00:02Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Machine 1 divergent reply"}]}}),
    ]);
    write_codex(&h2, "s1", "s1", &m2, &[
        shared,
        json!({"type":"response_item","timestamp":"2026-01-01T00:00:03Z","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Machine 2 divergent reply"}]}}),
    ]);

    run_as(&h1, &m1, &["init"]);
    run_as(&h2, &m2, &["init"]);
    run_as(&h1, &m1, &["sync"]);

    // Background MCP append on m1 flushes to remote on EOF
    let mut mcp = McpClient::spawn(&mut cmd_for(&h1, &m1));
    mcp.call("memory_append", json!({"content":"Background pushed handoff"}), None);
    mcp.finish();

    run_as(&h2, &m2, &["sync"]);
    for repo in [&m1, &m2] {
        let db = Connection::open(repo.join(".git/rem.db")).unwrap();
        let all: String = db.prepare("SELECT content FROM events").unwrap()
            .query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect::<Vec<_>>().join("\n");
        assert!(all.contains("Shared first turn") && all.contains("Machine 1 divergent reply") && all.contains("Machine 2 divergent reply"));
    }
    let m2_db = Connection::open(m2.join(".git/rem.db")).unwrap();
    let pushed_count: i64 = m2_db.query_row("SELECT COUNT(*) FROM events WHERE content = 'Background pushed handoff'", [], |r| r.get(0)).unwrap();
    assert_eq!(pushed_count, 1);

    // Safety: refuse to sync into the project's own origin (even behind insteadOf / file:// aliases) and scrub credentials
    let same = cmd_for(&h1, &m1).env("REM_REMOTE", &origin).arg("sync").output().unwrap();
    assert!(!same.status.success());
    let origin_uri = file_uri(&origin);
    assert!(!cmd_for(&h1, &m1).env("REM_REMOTE", &origin_uri).arg("sync").output().unwrap().status.success());
    #[cfg(not(windows))]
    {
        let host_uri = format!("file://myhost{}", origin.display());
        assert!(!cmd_for(&h1, &m1).env("REM_REMOTE", &host_uri).arg("sync").output().unwrap().status.success());
    }
    #[cfg(windows)]
    {
        let msys = |p: &Path| {
            let s = p.to_string_lossy().replace('\\', "/");
            format!("/{}{}", s.as_bytes()[0].to_ascii_lowercase() as char, &s[2..])
        };
        for alias in [
            format!("file://{}", msys(&origin)),
            msys(&origin),
            format!("file://{}", msys(&m1)),
            format!("file://{}", origin_uri.strip_prefix("file://").unwrap().replacen(':', "%3A", 1)),
        ] {
            let out = cmd_for(&h1, &m1).env("REM_REMOTE", &alias).arg("sync").output().unwrap();
            assert!(!out.status.success(), "expected destination guard to reject {alias}");
            assert!(
                String::from_utf8_lossy(&out.stderr).contains("separate private Git repository"),
                "expected same-repo guard error for {alias}, got: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        // Fail closed on unresolvable MSYS mounts and ~user aliases
        for ambiguous in [
            "/tmp/origin.git",
            "file:///tmp/origin.git",
            "/proc/cygdrive/c/origin.git",
            "~otheruser/origin.git",
        ] {
            let out = cmd_for(&h1, &m1).env("REM_REMOTE", ambiguous).arg("sync").output().unwrap();
            assert!(!out.status.success(), "expected destination guard to reject {ambiguous}");
            assert!(
                String::from_utf8_lossy(&out.stderr).contains("Could not verify Git sync destination"),
                "expected unverifiable-destination error for {ambiguous}, got: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        // Tilde home expansion catches ~/... and ~//... pointing at the project's own origin
        for tilde in ["~/origin.git", "~//origin.git"] {
            let tilde_out = cmd_for(&env.0, &m1).env("REM_REMOTE", tilde).arg("sync").output().unwrap();
            assert!(!tilde_out.status.success(), "expected tilde guard to reject {tilde}");
            assert!(
                String::from_utf8_lossy(&tilde_out.stderr).contains("separate private Git repository"),
                "expected tilde same-repo error for {tilde}, got: {}",
                String::from_utf8_lossy(&tilde_out.stderr)
            );
        }
    }
    let cred = cmd_for(&h1, &m1).env("REM_REMOTE", "https://bot:top-secret-pw@example.invalid/rem?t=leak").arg("sync").output().unwrap();
    assert!(!cred.status.success());
    assert!(!String::from_utf8_lossy(&cred.stderr).contains("top-secret-pw"));
    let last_err: String = Connection::open(m1.join(".git/rem.db")).unwrap()
        .query_row("SELECT last_error FROM remote_state", [], |r| r.get(0)).unwrap();
    assert!(!last_err.contains("top-secret-pw") && !last_err.contains("leak"));
}

#[test]
fn v9_schema_upgrade_compatibility() {
    let env = Env::new("v9-upgrade");
    let repo = env.init_repo("repo", None);
    let db_path = repo.join(".git/rem.db");

    // Create a fresh DB, downgrade ingest_cursors to exact v9 4-column layout & user_version=9
    env.run_ok(&repo, &["init"]);
    {
        let db = Connection::open(&db_path).unwrap();
        db.execute_batch(r#"
            INSERT INTO sessions (session_id, agent, started_at, updated_at, title)
            VALUES ('legacy-v9', 'codex', 1000, 1000, 'V9 Session');
            INSERT INTO events (session_id, seq, ts, role, content)
            VALUES ('legacy-v9', 0, 1000, 'user', 'preserved v9 memory');
            DROP TABLE ingest_cursors;
            CREATE TABLE ingest_cursors (
                file_path   TEXT PRIMARY KEY,
                byte_offset INTEGER NOT NULL,
                mtime_ms    INTEGER NOT NULL,
                next_seq    INTEGER NOT NULL DEFAULT 0
            );
            PRAGMA user_version = 9;
        "#).unwrap();
    }

    write_codex(&env.0, "post", "post", &repo, &[
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"new v10 memory"}]}}),
    ]);
    env.run_ok(&repo, &["sync"]);

    let db = Connection::open(&db_path).unwrap();
    let ver: i64 = db.pragma_query_value(None, "user_version", |r| r.get(0)).unwrap();
    assert_eq!(ver, 10);
    assert!(env.run_ok(&repo, &["search", "preserved"]).contains("[preserved] v9 memory"));
    assert!(env.run_ok(&repo, &["search", "v10"]).contains("new [v10] memory"));
    let has_fp: bool = db.query_row("SELECT fingerprint IS NOT NULL FROM ingest_cursors LIMIT 1", [], |r| r.get(0)).unwrap();
    assert!(has_fp);
}

#[cfg(windows)]
#[test]
fn windows_userprofile_fallback_without_home() {
    let env = Env::new("win-userprofile");
    let repo = env.init_repo("my repo", None);
    let cdir = claude_dir(&env.0, &repo);
    fs::write(
        cdir.join("w1.jsonl"),
        format!(
            "{}\n",
            json!({"type":"user","sessionId":"w1","cwd":repo,"timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"Windows userprofile marker"}})
        ),
    ).unwrap();
    let ag = env.0.join(".t3/userdata/providers/antigravity/inst1/antigravity-acp");
    fs::create_dir_all(ag.join("conversations")).unwrap();
    let summaries = Connection::open(ag.join("conversation_summaries.db")).unwrap();
    let uri = file_uri(&repo).replace(' ', "%20");
    summaries.execute_batch(&format!(
        "CREATE TABLE conversation_summaries(conversation_id TEXT, title TEXT, workspace_uris TEXT);
         INSERT INTO conversation_summaries VALUES ('wag1', 'Win AG', '[{}]');",
        serde_json::to_string(&uri).unwrap()
    )).unwrap();
    let conv = Connection::open(ag.join("conversations/wag1.db")).unwrap();
    conv.execute_batch("CREATE TABLE steps(idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB);").unwrap();
    let mut u = pb_ts(1_767_225_700);
    u.extend(pb_ld(19, &pb_ld(2, b"Windows antigravity marker")));
    conv.execute("INSERT INTO steps VALUES (0, 14, 3, ?1)", [&u]).unwrap();

    let out = env
        .rem(&repo)
        .env_remove("HOME")
        .env_remove("T3CODE_HOME")
        .env_remove("REM_DATA_DIR")
        .env("USERPROFILE", &env.0)
        .arg("init")
        .output()
        .unwrap();
    assert!(out.status.success(), "rem init: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(!stdout.contains(r"\\?\"), "unexpected verbatim prefix in output: {stdout}");
    assert!(stdout.contains("2 sessions"), "expected claude + antigravity ingested via USERPROFILE: {stdout}");

    // Deep subdir (>=248 chars) inside a short repo still matches owns() and preserves clean project_root
    let deep = repo.join("a".repeat(80)).join("b".repeat(80)).join("c".repeat(80));
    let deep_v = PathBuf::from(format!(r"\\?\{}", deep.display()));
    fs::create_dir_all(&deep_v).unwrap();
    write_codex(&env.0, "deep1", "deep1", &deep_v, &[
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Deep subdir marker"}]}}),
    ]);
    let deep_out = env.rem(&repo).env_remove("HOME").env("USERPROFILE", &env.0).arg("sync").output().unwrap();
    assert!(deep_out.status.success(), "deep sync: {}", String::from_utf8_lossy(&deep_out.stderr));
    let deep_status = env.run_ok(&repo, &["status", deep_v.to_str().unwrap()]);
    assert!(!deep_status.contains(r"\\?\"), "expected clean project_root from deep subdir: {deep_status}");
    assert!(env.run_ok(&repo, &["search", "Deep"]).contains("[Deep] subdir marker"));

    // Legacy \\?\ owner compatibility for REM_DB_PATH overrides
    let other = env.init_repo("other", None);
    let legacy_db = env.0.join("legacy-override.db");
    assert!(env.rem(&repo).env("REM_DB_PATH", &legacy_db).arg("init").output().unwrap().status.success());
    let raw_git = fs::canonicalize(repo.join(".git")).unwrap();
    Connection::open(&legacy_db)
        .unwrap()
        .execute("UPDATE db_meta SET value = ?1 WHERE key = 'owner'", [format!("git:{}", raw_git.display())])
        .unwrap();
    assert!(env.rem(&repo).env("REM_DB_PATH", &legacy_db).arg("sync").output().unwrap().status.success());
    assert!(!env.rem(&other).env("REM_DB_PATH", &legacy_db).arg("sync").output().unwrap().status.success());

    // Legacy \\?\ hash continuity for non-git fallback DBs
    let plain = env.0.join("legacy-plain");
    fs::create_dir_all(&plain).unwrap();
    let raw_plain = fs::canonicalize(&plain).unwrap();
    let legacy_hash = raw_plain
        .to_string_lossy()
        .as_bytes()
        .iter()
        .fold(0xcbf29ce484222325u64, |h, &b| (h ^ b as u64).wrapping_mul(0x100000001b3));
    let legacy_plain_db = env.0.join(format!(".local/share/rem/legacy-plain-{legacy_hash:016x}.db"));
    fs::create_dir_all(legacy_plain_db.parent().unwrap()).unwrap();
    fs::copy(&legacy_db, &legacy_plain_db).unwrap();
    assert!(env.run_ok(&plain, &["status"]).contains("initialized  : true"));
}
