use rusqlite::functions::FunctionFlags;
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

#[path = "../src/lz4.rs"]
mod lz4;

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

/// Opens a rem.db the way rem does: `events` is unreadable without the decoder.
fn open_db(path: &Path) -> Connection {
    let db = Connection::open(path).unwrap();
    db.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC | FunctionFlags::SQLITE_INNOCUOUS;
    db.create_scalar_function("rem_lz4_decode", 1, flags, |ctx| {
        Ok(String::from_utf8(lz4::decompress(&ctx.get::<Vec<u8>>(0)?).unwrap()).unwrap())
    })
    .unwrap();
    db
}

fn count(db: &Connection, sql: &str) -> i64 {
    db.query_row(sql, [], |r| r.get(0)).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn strings(db: &Connection, sql: &str) -> Vec<String> {
    db.prepare(sql).unwrap().query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect()
}

fn add_session(db: &Connection, sid: &str) {
    db.execute("INSERT INTO sessions (session_id, agent, started_at, updated_at) VALUES (?1, 'codex', 1, 1)", [sid]).unwrap();
}

fn add_event(db: &Connection, sid: &str, seq: i64, ts: i64, role: &str, content: &str, file: Option<&str>) -> i64 {
    db.execute(
        "INSERT INTO events (session_id, seq, ts, role, payload, files_touched) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![sid, seq, ts, role, content, file],
    )
    .unwrap();
    db.last_insert_rowid()
}

fn check_fts(db: &Connection) {
    for fts in ["events_fts", "prose_fts"] {
        db.execute(&format!("INSERT INTO {fts}({fts}, rank) VALUES ('integrity-check', 1)"), [])
            .unwrap_or_else(|e| panic!("{fts}: {e}"));
    }
}

/// `[session_id#seq]` of each hit, in rank order.
fn found(res: &Value) -> Vec<String> {
    let hits = res["hits"].as_array().unwrap();
    hits.iter().map(|h| format!("{}#{}", h["session_id"].as_str().unwrap(), h["seq"])).collect()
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

struct Explorer {
    child: Child,
    addr: String,
}

impl Explorer {
    fn spawn(cmd: &mut Command) -> Self {
        let mut child = cmd.args(["explorer", "--no-open"]).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap()).read_line(&mut line).unwrap();
        let addr = line.trim().rsplit_once("http://").unwrap().1.to_owned();
        Self { child, addr }
    }

    fn get_raw(&self, path: &str) -> String {
        let mut conn = std::net::TcpStream::connect(&self.addr).unwrap();
        write!(conn, "GET {path} HTTP/1.1\r\n\r\n").unwrap();
        let mut res = String::new();
        conn.read_to_string(&mut res).unwrap();
        res.split_once("\r\n\r\n").unwrap().1.to_owned()
    }

    fn get(&self, path: &str) -> Value {
        serde_json::from_str(&self.get_raw(path)).unwrap()
    }
}

impl Drop for Explorer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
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

    let db = open_db(&db_path);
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
    let db = open_db(&repo.join(".git/rem.db"));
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
        let db = open_db(&repo.join(".git/rem.db"));
        let all: String = db.prepare("SELECT content FROM events").unwrap()
            .query_map([], |r| r.get::<_, String>(0)).unwrap().map(Result::unwrap).collect::<Vec<_>>().join("\n");
        assert!(all.contains("Shared first turn") && all.contains("Machine 1 divergent reply") && all.contains("Machine 2 divergent reply"));
    }
    let m2_db = open_db(&m2.join(".git/rem.db"));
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
    let last_err: String = open_db(&m1.join(".git/rem.db"))
        .query_row("SELECT last_error FROM remote_state", [], |r| r.get(0)).unwrap();
    assert!(!last_err.contains("top-secret-pw") && !last_err.contains("leak"));
}

#[test]
fn lz4_codec_roundtrips_and_rejects_corruption() {
    let mut noise = 0x9e37_79b9_u32;
    let mut random = |n: usize| -> Vec<u8> {
        (0..n).map(|_| { noise ^= noise << 13; noise ^= noise >> 17; noise ^= noise << 5; noise as u8 }).collect()
    };
    let mut cases = vec![vec![], b"a".to_vec(), vec![b'x'; 65_536], "naïve ✓ cache\n".repeat(900).into_bytes(), random(65_536)];
    cases.extend((1..40).map(|n| vec![7; n]));
    for period in [1, 2, 3, 5, 270, 40_000] {
        cases.push(random(period).iter().copied().cycle().take(60_000).collect());
    }
    for case in &cases {
        let blob = lz4::compress(case).unwrap();
        assert_eq!(&lz4::decompress(&blob).unwrap(), case);
        // Truncation, trailing bytes and a wrong declared length never pass as valid.
        for cut in [0, 1, 4, 5, blob.len() / 2, blob.len() - 1] {
            assert!(lz4::decompress(&blob[..cut]).is_err());
        }
        for tail in [&[0][..], &[0, 0, 0], &[0x10, b'a']] {
            assert!(lz4::decompress(&[&blob, tail].concat()).is_err());
        }
        for wrong in [case.len().wrapping_sub(1) as u32, case.len() as u32 + 1, u32::MAX] {
            let mut bad = blob.clone();
            bad[1..5].copy_from_slice(&wrong.to_le_bytes());
            assert!(lz4::decompress(&bad).is_err());
        }
    }
    assert!(lz4::compress(&vec![0; lz4::MAX_DECOMPRESSED_BYTES + 1]).is_none());
    // A length run past the output bound stops there instead of scanning (or overflowing on) the whole blob.
    assert_eq!(lz4::decompress(&[&[1, 0, 0, 1, 0, 0xf0][..], &[0xff; 4 << 20]].concat()), Err("LZ4 payload exceeds 64 KiB"));
    // Arbitrary corruption may decode to other bytes, but must never panic or exceed the bound.
    let blob = lz4::compress(&cases[3]).unwrap();
    for i in 0..blob.len() {
        for flip in [1, 0x80, 0xff] {
            let mut bad = blob.clone();
            bad[i] ^= flip;
            assert!(lz4::decompress(&bad).map_or(0, |v| v.len()) <= lz4::MAX_DECOMPRESSED_BYTES);
        }
    }
}

#[test]
fn compressed_payloads_read_as_plain_text() {
    let env = Env::new("payloads");
    let repo = env.init_repo("repo", None);
    let long = "Compressible zanzibar paragraph about cache invalidation.\n".repeat(60);
    let text = |role: &str, t: &str| json!({"type":"response_item","payload":{"type":"message","role":role,"content":[{"type":"input_text","text":t}]}});
    write_codex(&env.0, "s1", "s1", &repo, &[text("user", "short turn"), text("assistant", long.trim())]);
    env.run_ok(&repo, &["init"]);
    let db = open_db(&repo.join(".git/rem.db"));
    assert_eq!(strings(&db, "SELECT typeof(payload) FROM events ORDER BY seq"), ["text", "blob"]);
    assert!(count(&db, "SELECT length(payload) FROM events WHERE seq = 1") < long.len() as i64 / 4);
    check_fts(&db);

    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    let read = mcp.call("memory_read", json!({"session_id":"s1"}), None);
    assert_eq!(read["events"][1]["content"], long.trim());
    let hits = mcp.call("memory_search", json!({"query":"zanzibar"}), None);
    assert!(hits["hits"][0]["snippet"].as_str().unwrap().contains("[zanzibar]"));
    let sql = |mcp: &mut McpClient, q: &str| mcp.call_raw("memory_query", json!({"sql": q}), None);
    let ok = sql(&mut mcp, "SELECT length(e.content) AS n FROM prose_fts f JOIN events e ON e.id = f.rowid WHERE prose_fts MATCH 'zanzibar'");
    assert!(ok["content"][0]["text"].as_str().unwrap().contains(&format!("{{\"n\":{}}}", long.trim().len())));

    // The decoder is reachable from memory_query, so crafted blobs must fail cleanly and leave it usable.
    let bomb = |declared: u32| {
        let mut b = vec![1];
        b.extend(declared.to_le_bytes());
        b.extend([0x1f, b'a', 1, 0]);
        b.extend([255; 4096]);
        b.extend([0, 0x50, b'a', b'a', b'a', b'a', b'a']);
        b.iter().map(|x| format!("{x:02x}")).collect::<String>()
    };
    for bad in ["".into(), "00".into(), "0200000000".into(), "0104000000".into(), "01080000001061ffff0000".into(), bomb(65_536), bomb(1 << 20), bomb(u32::MAX)] {
        let res = sql(&mut mcp, &format!("SELECT length(rem_lz4_decode(X'{bad}'))"));
        assert_eq!(res["isError"], true, "accepted {bad:.40}");
    }
    assert_eq!(sql(&mut mcp, "SELECT rem_lz4_decode('text')")["isError"], true);
    assert_ne!(sql(&mut mcp, "SELECT content FROM events")["isError"], true);
    mcp.finish();
}

/// Builds a rem 1.4 database at `path` and returns the content it holds, by id.
fn legacy_db(path: &Path, v9: bool) -> Vec<(i64, String)> {
    let db = Connection::open(path).unwrap();
    db.execute_batch(include_str!("schema_v10.sql")).unwrap();
    if v9 {
        db.execute_batch(
            "DROP TABLE ingest_cursors;
             CREATE TABLE ingest_cursors (file_path TEXT PRIMARY KEY, byte_offset INTEGER NOT NULL,
                mtime_ms INTEGER NOT NULL, next_seq INTEGER NOT NULL DEFAULT 0);
             PRAGMA user_version = 9;",
        ).unwrap();
    }
    db.execute_batch(
        "INSERT INTO sessions (session_id, agent, started_at, updated_at, title) VALUES ('old', 'codex', 1, 1, 'Old');
         INSERT INTO ingest_cursors (file_path, byte_offset, mtime_ms, next_seq) VALUES ('/gone', 5, 6, 7);
         INSERT INTO transcript_files VALUES (1, '/gone');",
    ).unwrap();
    let mut rows = Vec::new();
    for i in 0..60i64 {
        let role = ["user", "assistant", "tool_call", "tool_result", "decision"][i as usize % 5];
        let content = match i {
            7 => "e\u{301}moji ✓ ".repeat(400),
            8 => format!("nul \0 inside {}", "z".repeat(600)),
            // Longer than the decoder accepts, so it has to stay uncompressed.
            9 => "oversized ".repeat(8_000),
            _ => format!("legacy turn {i} ").repeat(1 + i as usize * 3),
        };
        let id = 10 + i * 3;
        db.execute(
            "INSERT INTO events (id, session_id, seq, ts, role, tool_name, content, files_touched, is_remote) VALUES (?1, 'old', ?2, ?3, ?4, 'mcp_rem_memory_search', ?5, ?6, ?7)",
            params![id, i, 1000 + i, role, content, (i % 4 == 0).then_some("src/a.rs"), i % 7 == 0],
        ).unwrap();
        db.execute("INSERT INTO transcript_events VALUES (?1, 1, ?2, ?2, 0)", [id, i]).unwrap();
        rows.push((id, content));
    }
    db.execute_batch(
        "INSERT INTO remote_duplicates VALUES (13);
         UPDATE remote_state SET published_oid = 'abc', last_exported_id = 100, export_seq = 30;
         UPDATE sqlite_sequence SET seq = 5000 WHERE name = 'events';",
    ).unwrap();
    rows
}

#[test]
fn legacy_schema_migration_is_lossless() {
    let env = Env::new("migrate");
    let fresh = env.init_repo("fresh", None);
    env.run_ok(&fresh, &["init"]);
    let schema = "SELECT type || ' ' || name || ' ' || tbl_name FROM sqlite_schema ORDER BY 1";
    let expected = strings(&open_db(&fresh.join(".git/rem.db")), schema);
    assert!(expected.iter().any(|s| s.contains("idx_events_local")));
    let body = "SELECT replace(replace(sql, '\"events\"', 'events'), 'IF NOT EXISTS ', '') FROM sqlite_schema WHERE name = 'events'";

    for v9 in [false, true] {
        let repo = env.init_repo(if v9 { "v9" } else { "v10" }, None);
        let path = repo.join(".git/rem.db");
        let rows = legacy_db(&path, v9);
        let meta = "SELECT group_concat(concat_ws('|', id, seq, ts, role, tool_name, files_touched, is_remote, is_echo), char(10)) FROM events";
        let before = strings(&Connection::open(&path).unwrap(), meta);
        assert!(env.run_ok(&repo, &["search", "legacy"]).contains("[legacy] turn"));

        let db = open_db(&path);
        assert_eq!(count(&db, "PRAGMA user_version"), 11);
        assert_eq!(strings(&db, schema), expected);
        assert_eq!(strings(&db, body), strings(&open_db(&fresh.join(".git/rem.db")), body));
        assert_eq!(strings(&db, meta), before);
        let after: Vec<(i64, String)> = db.prepare("SELECT id, content FROM events ORDER BY id").unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?))).unwrap().map(Result::unwrap).collect();
        assert_eq!(after, rows);
        assert_eq!(strings(&db, "SELECT typeof(payload) FROM events WHERE seq IN (0, 7, 8, 9) ORDER BY seq"), ["text", "blob", "blob", "text"]);
        check_fts(&db);
        assert_eq!(strings(&db, "PRAGMA integrity_check"), ["ok"]);
        assert!(!db.prepare("PRAGMA foreign_key_check").unwrap().exists([]).unwrap());
        assert_eq!(count(&db, "PRAGMA freelist_count"), 0);
        assert_eq!(count(&db, "SELECT COUNT(*) FROM transcript_events t JOIN events e ON e.id = t.event_id"), 60);
        assert_eq!(count(&db, "SELECT last_exported_id + export_seq FROM remote_state WHERE published_oid = 'abc' AND pending_oid IS NULL"), 130);
        assert_eq!(count(&db, "SELECT next_seq FROM ingest_cursors WHERE file_path = '/gone' AND fingerprint IS NULL"), 7);

        // AUTOINCREMENT, foreign keys and every events trigger still work on the rebuilt table.
        db.execute("PRAGMA foreign_keys = ON", []).unwrap();
        assert_eq!(add_event(&db, "old", 60, 1, "user", "postmigration", None), 5001);
        assert_eq!(count(&db, "SELECT rowid FROM prose_fts WHERE prose_fts MATCH 'postmigration'"), 5001);
        assert!(db.execute("DELETE FROM events WHERE id = 10", []).is_err());
        assert!(db.execute("INSERT INTO events (session_id, seq, ts, role, payload) VALUES ('nope', 0, 1, 'user', 'x')", []).is_err());
        let gen = "SELECT meta_gen FROM remote_state";
        add_session(&db, "old:local:aaaaaaaa");
        let start = count(&db, gen);
        add_event(&db, "old:local:aaaaaaaa", 0, 1, "user", "fork", None);
        assert_eq!(count(&db, gen), start + 1);
    }
}

#[test]
fn newer_schema_is_refused_untouched() {
    let env = Env::new("downgrade");
    let repo = env.init_repo("repo", None);
    env.run_ok(&repo, &["init"]);
    let path = repo.join(".git/rem.db");
    Connection::open(&path).unwrap().execute_batch("PRAGMA user_version = 12").unwrap();
    for cmd in ["init", "sync", "status"] {
        let out = env.rem(&repo).arg(cmd).output().unwrap();
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        assert!(!out.status.success() && err.contains("schema v12 is newer than this rem binary (supports up to v11); upgrade rem"), "{cmd}: {err}");
    }
    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    for (tool, args) in [("memory_search", json!({"query":"x"})), ("memory_query", json!({"sql":"SELECT 1"})), ("memory_append", json!({"content":"x"}))] {
        assert!(mcp.call_raw(tool, args, None)["content"][0]["text"].as_str().unwrap().contains("upgrade rem"), "{tool}");
    }
    mcp.finish();
    let db = Connection::open(&path).unwrap();
    assert_eq!(count(&db, "PRAGMA user_version"), 12);
    // Refusing must not even switch the journal mode, which is stored in the file.
    assert_eq!(strings(&db, "PRAGMA journal_mode = DELETE"), ["delete"]);
    drop(db);
    let before = fs::read(&path).unwrap();
    assert!(!env.rem(&repo).arg("sync").output().unwrap().status.success());
    assert!(before == fs::read(&path).unwrap());
}

#[test]
fn empty_legacy_database_migrates() {
    let env = Env::new("migrate-empty");
    let repo = env.init_repo("repo", None);
    let path = repo.join(".git/rem.db");
    let old = Connection::open(&path).unwrap();
    old.execute_batch(include_str!("schema_v10.sql")).unwrap();
    assert_eq!((count(&old, "PRAGMA user_version"), count(&old, "SELECT COUNT(*) FROM events")), (10, 0));
    drop(old);
    // `memory_query` is read-only, so it neither migrates nor fails.
    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    let version = |mcp: &mut McpClient| mcp.call("memory_query", json!({"sql":"SELECT * FROM pragma_user_version"}), None)["rows"][0]["user_version"].clone();
    assert_eq!(version(&mut mcp), 10);
    assert_eq!(mcp.call("memory_append", json!({"content":"first note"}), None)["seq"], 0);
    assert_eq!(version(&mut mcp), 11);
    mcp.finish();
    let db = open_db(&path);
    assert_eq!(strings(&db, "SELECT content FROM events WHERE id = 1"), ["first note"]);
    check_fts(&db);
}

#[test]
fn warm_connections_notice_a_newer_schema() {
    let env = Env::new("warm-upgrade");
    let repo = env.init_repo("repo", None);
    env.run_ok(&repo, &["init"]);
    let path = repo.join(".git/rem.db");
    let db = open_db(&path);
    let ui = Explorer::spawn(&mut env.rem(&repo));
    assert!(ui.get("/api/info")["error"].is_null());

    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    let calls = [("memory_append", json!({"content":"x"})), ("memory_query", json!({"sql":"SELECT 1"})), ("memory_search", json!({"query":"x"}))];
    for (tool, args) in &calls {
        mcp.call(tool, args.clone(), None);
    }
    db.execute_batch("PRAGMA user_version = 12").unwrap();
    for (tool, args) in &calls {
        let res = mcp.call_raw(tool, args.clone(), None);
        assert!(res["isError"] == true && res["content"][0]["text"].as_str().unwrap().contains("schema v12 is newer"), "{tool}: {res}");
    }
    for path in ["/api/info", "/api/sessions", "/api/search?q=x"] {
        assert!(ui.get(path)["error"].as_str().unwrap().contains("schema v12 is newer"), "{path}");
    }
    assert_eq!(count(&db, "SELECT COUNT(*) FROM events"), 1);
    // The refusal is not sticky.
    db.execute_batch("PRAGMA user_version = 11").unwrap();
    for (tool, args) in &calls {
        mcp.call(tool, args.clone(), None);
    }
    assert!(ui.get("/api/info")["error"].is_null());
    mcp.finish();
}

#[test]
fn prose_index_tracks_every_event_change() {
    let env = Env::new("prose-fts");
    let repo = env.init_repo("repo", None);
    env.run_ok(&repo, &["init"]);
    let db = open_db(&repo.join(".git/rem.db"));
    add_session(&db, "s");
    for (i, role) in ["user", "assistant", "tool_call", "tool_result", "decision", "handoff", "note"].iter().enumerate() {
        add_event(&db, "s", i as i64, 1, role, &format!("marker {role}"), Some("src/a.rs"));
    }
    let hits = |fts: &str, q: &str| count(&db, &format!("SELECT COUNT(*) FROM {fts} WHERE {fts} MATCH '{q}'"));
    assert_eq!((hits("prose_fts", "marker"), hits("events_fts", "marker")), (5, 7));
    check_fts(&db);
    db.execute("INSERT INTO prose_fts(prose_fts) VALUES ('rebuild')", []).unwrap();
    assert_eq!(hits("prose_fts", "marker"), 5);
    check_fts(&db);
    // Edits, deletions and role changes in both directions keep the index consistent with its view.
    db.execute_batch(
        "UPDATE events SET payload = 'edited' WHERE role = 'user';
         UPDATE events SET role = 'note' WHERE role = 'tool_call';
         UPDATE events SET role = 'tool_result' WHERE role = 'assistant';
         DELETE FROM events WHERE role IN ('decision', 'tool_result');",
    ).unwrap();
    assert_eq!((hits("prose_fts", "marker"), hits("prose_fts", "edited"), hits("events_fts", "marker")), (3, 1, 3));
    check_fts(&db);
}

#[test]
fn search_tiers_and_session_diversity() {
    let env = Env::new("ranking");
    let repo = env.init_repo("repo", None);
    env.run_ok(&repo, &["init"]);
    let db = open_db(&repo.join(".git/rem.db"));
    for sid in ["chatty", "quiet", "tools", "misc"] {
        add_session(&db, sid);
    }
    for i in 0..6 {
        add_event(&db, "chatty", i, 100 - i, "user", "walrus", None);
        add_event(&db, "tools", i, 1, "tool_result", "walrus walrus walrus", None);
    }
    add_event(&db, "quiet", 0, 1, "user", "walrus mentioned once in a much longer and so lower ranked turn", None);
    // One tool row holds both terms. Prose rows hold only one each, however well they score.
    add_event(&db, "misc", 0, 1, "tool_result", "error E0499 in borrowck", None);
    for i in 1..5 {
        add_event(&db, "misc", i, 1, "decision", "borrowck borrowck", None);
    }
    add_event(&db, "misc", 5, 1, "user", "what did we have about the", None);
    let long = |w: &str| format!("{w} for {}", "padding ".repeat(30));
    add_event(&db, "misc", 6, 1, "assistant", &long("narwhal"), None);

    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    let mut search = |args: Value| found(&mcp.call("memory_search", args, None));

    // Two hits per session come first, then the rest. Enough prose hits leave tool logs out entirely.
    assert_eq!(search(json!({"query":"walrus","limit":5})), ["chatty#0", "chatty#1", "quiet#0", "chatty#2", "chatty#3"]);
    // Tool hits follow all prose hits, even though their raw scores are better.
    let all = search(json!({"query":"walrus","limit":9}));
    assert_eq!(all.len(), 9);
    assert!(all[..7].iter().all(|h| !h.starts_with("tools")) && all[7..].iter().all(|h| h.starts_with("tools")));
    assert_eq!(search(json!({"query":"walrus","role":"tool_result","limit":2})), ["tools#0", "tools#1"]);
    assert_eq!(search(json!({"query":"walrus","role":"user"})).len(), 7);

    // An exact tool match beats partial prose matches, which then only top the page up to five.
    let mixed = search(json!({"query":"E0499 borrowck"}));
    assert_eq!(mixed[0], "misc#0");
    assert_eq!(mixed.len(), 5);
    assert_eq!(search(json!({"query":"E0499 borrowck","limit":1})), ["misc#0"]);
    // Three exact hits are enough, so nothing partial is added.
    assert_eq!(search(json!({"query":"borrowck borrowck","limit":3})).len(), 3);

    // Filler words are dropped from partial matching, unless the query has nothing else.
    assert_eq!(search(json!({"query":"What did we have about the narwhal?"})), ["misc#6"]);
    assert_eq!(search(json!({"query":"why what"})), ["misc#5"]);
    // Code keywords are not filler.
    assert_eq!(search(json!({"query":"for unseenterm"})), ["misc#6"]);
    for (i, word) in ["Some", "into", "where", "this"].iter().enumerate() {
        add_event(&db, "misc", 7 + i as i64, 1, "user", &format!("{word}(kakapo{i})"), None);
        assert_eq!(search(json!({"query": format!("{word} unseenterm")})), [format!("misc#{}", 7 + i)], "{word}");
    }
    // Punctuation holds no terms, so it neither counts as a match nor hides that the rest is filler.
    assert_eq!(search(json!({"query":"the - unseenterm"})), Vec::<String>::new());
    assert_eq!(search(json!({"query":"the - why"})), ["misc#5"]);
    assert_eq!(search(json!({"query":"narwhal - unseenterm"})), ["misc#6"]);
    // Prefix queries rank and highlight like any other.
    assert_eq!(search(json!({"query":"narw*"})), ["misc#6"]);
    assert_eq!(search(json!({"query":"walr*","limit":5})), ["chatty#0", "chatty#1", "quiet#0", "chatty#2", "chatty#3"]);
    let hit = mcp.call("memory_search", json!({"query":"kakap* unseen*"}), None);
    assert!(hit["hits"].as_array().unwrap().is_empty());
    let hit = mcp.call("memory_search", json!({"query":"kakapo0*"}), None);
    assert!(hit["hits"][0]["snippet"].as_str().unwrap().contains("[kakapo0]"), "{hit}");
    mcp.finish();
}

#[test]
fn search_time_and_file_filters() {
    let env = Env::new("filters");
    let repo = env.init_repo("repo", None);
    env.run_ok(&repo, &["init"]);
    let db = open_db(&repo.join(".git/rem.db"));
    let hour = 3_600_000;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
    for sid in ["a", "b", "peer"] {
        add_session(&db, sid);
    }
    // Ids and timestamps disagree: a recent row sits below old ones, as after a late peer import.
    add_event(&db, "a", 0, now - 90 * hour, "user", "ibex old", None);
    add_event(&db, "a", 1, now - hour, "user", "ibex recent", None);
    add_event(&db, "peer", 0, now - 80 * hour, "user", "ibex imported late", None);
    add_event(&db, "peer", 1, now - 2 * hour, "tool_result", "ibex recent log", None);
    add_event(&db, "peer", 2, now - 70 * hour, "user", "ibex imported last", None);

    // A call that touched the file, its result, and two decoys: the next row by id, and a later turn.
    add_event(&db, "b", 0, 1, "tool_call", "edit", Some("src/okapi.rs"));
    add_event(&db, "a", 2, 1, "tool_result", "gazelle from another session", None);
    add_event(&db, "b", 1, 1, "tool_result", "gazelle result", None);
    add_event(&db, "b", 2, 1, "tool_result", "gazelle later turn", None);
    add_event(&db, "b", 3, 1, "tool_call", "gazelle in okapi", Some("lib/src/okapi.rs"));
    add_event(&db, "b", 4, 1, "tool_result", "gazelle output", Some("src/okapi.rs"));

    let mut mcp = McpClient::spawn(&mut env.rem(&repo));
    let mut search = |args: Value| found(&mcp.call("memory_search", args, None));
    assert_eq!(search(json!({"query":"ibex","since_hours":24})), ["a#1", "peer#1"]);
    assert_eq!(search(json!({"query":"ibex","since_hours":24,"role":"user"})), ["a#1"]);
    assert_eq!(search(json!({"query":"ibex"})).len(), 5);
    assert!(search(json!({"query":"ibex","since_hours":0})).is_empty());

    // Direct hits first (b#4 also qualifies as a follower, but appears once), then the inferred result.
    let mut hits = search(json!({"query":"gazelle","file":"okapi"}));
    assert_eq!(hits.pop().unwrap(), "b#1");
    hits.sort();
    assert_eq!(hits, ["b#3", "b#4"]);
    assert_eq!(search(json!({"query":"gazelle","file":"okapi","role":"tool_call"})), ["b#3"]);
    assert_eq!(search(json!({"query":"gazelle","file":"okapi","role":"tool_result"})), ["b#4", "b#1"]);
    assert!(search(json!({"query":"gazelle","file":"nomatch"})).is_empty());

    // Parallel calls: neither result may be credited to the call that happens to precede it.
    add_session(&db, "par");
    add_event(&db, "par", 0, 1, "tool_call", "edit", Some("src/quokka.rs"));
    add_event(&db, "par", 1, 1, "tool_call", "edit", Some("src/numbat.rs"));
    add_event(&db, "par", 2, 1, "tool_result", "bilby one", None);
    add_event(&db, "par", 3, 1, "tool_result", "bilby two", None);
    for file in ["quokka", "numbat"] {
        assert!(search(json!({"query":"bilby","file":file})).is_empty(), "{file}");
    }
    // The next lone call is unambiguous again.
    add_event(&db, "par", 4, 1, "tool_call", "edit", Some("src/numbat.rs"));
    add_event(&db, "par", 5, 1, "tool_result", "bilby three", None);
    assert_eq!(search(json!({"query":"bilby","file":"numbat"})), ["par#5"]);
    // An empty filter is no filter, and an unknown file matches nothing whatever the other filters are.
    assert_eq!(search(json!({"query":"bilby","file":""})).len(), 3);
    for args in [json!({}), json!({"role":"tool_result"}), json!({"role":"user"}), json!({"since_hours":24})] {
        let mut args = args;
        args["query"] = json!("ibex OR bilby");
        args["file"] = json!("absent.rs");
        assert!(search(args.clone()).is_empty(), "{args}");
    }
    let absent = mcp.call("memory_search", json!({"query":"bilby","file":"absent.rs","branch":"nope"}), None);
    assert!(absent["hits"].as_array().unwrap().is_empty() && absent.get("hint").is_none());
    // The branch hint counts inferred matches too.
    let hint = mcp.call("memory_search", json!({"query":"result","file":"src/okapi","branch":"nope"}), None);
    assert!(hint["hits"].as_array().unwrap().is_empty() && hint["hint"].is_string());
    mcp.finish();
}

/// Machines that share one project and one memory repository.
struct Fleet<'a> {
    env: &'a Env,
    origin: PathBuf,
    memory: PathBuf,
}

impl<'a> Fleet<'a> {
    fn new(env: &'a Env) -> Self {
        let (origin, memory) = (env.0.join("origin.git"), env.0.join("memory.git"));
        env.git(&origin, &["init", "--bare", "-q"]);
        env.git(&memory, &["init", "--bare", "-q"]);
        Self { env, origin, memory }
    }

    fn machine(&self, name: &str) -> PathBuf {
        let repo = self.env.init_repo(name, Some(self.origin.to_str().unwrap()));
        assert!(self.rem(&repo, &["init"]).env("REM_REMOTE", "").output().unwrap().status.success());
        repo
    }

    fn rem(&self, repo: &Path, args: &[&str]) -> Command {
        let mut cmd = self.env.rem(repo);
        cmd.env("REM_DATA_DIR", repo.join("data")).env("REM_REMOTE", &self.memory).args(args);
        cmd
    }

    fn sync(&self, repo: &Path) -> Result<String, String> {
        let out = self.rem(repo, &["sync"]).output().unwrap();
        let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        if out.status.success() { Ok(text(&out.stdout)) } else { Err(text(&out.stderr)) }
    }

    fn git(&self, args: &[&str]) -> String {
        let out = Command::new("git").current_dir(&self.memory).args(args).output().unwrap();
        assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().into()
    }

    fn refs(&self) -> Vec<String> {
        self.git(&["for-each-ref", "--format=%(refname)", "refs/rem"]).lines().map(String::from).collect()
    }
}

#[test]
fn batched_push_and_bounded_explorer() {
    let env = Env::new("batches");
    let fleet = Fleet::new(&env);
    let m1 = fleet.machine("m1");
    let db = open_db(&m1.join(".git/rem.db"));
    add_session(&db, "big");
    // About 70 MB on the wire: three batches of eight 4 MiB chunks.
    db.execute(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 2199)
         INSERT INTO events (session_id, seq, ts, role, payload) SELECT 'big', i, i, 'tool_result', printf('turn%d %.*c', i, 32000, 'x') FROM n",
        [],
    ).unwrap();

    // Background-style callers stop after two batches and leave a valid, resumable prefix.
    let ui = Explorer::spawn(&mut fleet.rem(&m1, &[]));
    let name = fleet.refs().pop().unwrap();
    let commits = || fleet.git(&["rev-list", "--count", &name]);
    assert_eq!(commits(), "2");
    let sent = count(&db, "SELECT export_seq FROM remote_state WHERE pending_oid IS NULL AND export_seq = last_exported_id");
    assert!(sent > 1500 && sent < 2200, "{sent}");

    // Explorer pages stay within the response budget and chain through next_start without gaps.
    let (mut start, mut seen, mut pages) = (0, 0, 0);
    while pages < 5 {
        let raw = ui.get_raw(&format!("/api/read?session_id=big&start={start}"));
        let page: Value = serde_json::from_str(&raw).unwrap();
        assert!(raw.len() <= 256 * 1024 && page["truncated"] == true, "{}", raw.len());
        for ev in page["events"].as_array().unwrap() {
            assert_eq!(ev["seq"], seen);
            seen += 1;
        }
        start = page["next_start"].as_i64().unwrap();
        assert_eq!(start, seen);
        pages += 1;
    }
    let last = ui.get("/api/read?session_id=big&start=2195");
    assert_eq!(last["events"].as_array().unwrap().len(), 5);
    assert!(last["next_start"].is_null() && last["truncated"] == false);
    drop(ui);

    // The CLI drains the rest, and the wire format is still plain JSONL.
    assert!(fleet.sync(&m1).unwrap().contains(&format!("exported {} events [pushed]", 2200 - sent)));
    assert_eq!(commits(), "3");
    assert!(!fleet.sync(&m1).unwrap().contains("[pushed]"));
    let files = fleet.git(&["ls-tree", "-r", "--name-only", &name]);
    let tail = files.lines().rfind(|f| f.starts_with("chunks/")).unwrap();
    assert!(tail.ends_with("-000000002200.jsonl"));
    let chunk = fleet.git(&["show", &format!("{name}:{tail}")]);
    let ev: Value = serde_json::from_str(chunk.lines().last().unwrap()).unwrap();
    assert!(ev["wire_seq"] == 2200 && ev["content"].as_str().unwrap().starts_with("turn2199 xxx") && ev.get("payload").is_none());

    let m2 = fleet.machine("m2");
    assert!(fleet.sync(&m2).unwrap().contains("imported 2200 events (1 peers)"));
    let peer = open_db(&m2.join(".git/rem.db"));
    assert_eq!(count(&peer, "SELECT COUNT(*) FROM events WHERE typeof(payload) = 'blob' AND length(content) > 32000"), 2200);
    check_fts(&peer);
}

#[test]
fn explorer_pages_through_threads() {
    let env = Env::new("thread-pages");
    let repo = env.init_repo("repo", None);
    env.run_ok(&repo, &["init"]);
    let db = open_db(&repo.join(".git/rem.db"));
    // Two sessions of one thread interleave in time, so offsets and per-session seqs differ.
    for sid in ["x", "y", "other"] {
        add_session(&db, sid);
    }
    db.execute("UPDATE sessions SET thread_id = 't 1' WHERE session_id != 'other'", []).unwrap();
    add_event(&db, "other", 0, 5, "user", "unrelated", None);
    for i in 0..60 {
        let sid = if i % 2 == 0 { "x" } else { "y" };
        add_event(&db, sid, i / 2, i, "user", &format!("turn {i} {}", "\u{1}".repeat(15_000)), None);
    }
    let ui = Explorer::spawn(&mut env.rem(&repo));
    let (mut start, mut turn, mut pages) = (0, 0, 0);
    loop {
        let raw = ui.get_raw(&format!("/api/read?thread_id=t+1&start={start}"));
        assert!(raw.len() <= 256 * 1024, "{}", raw.len());
        let page: Value = serde_json::from_str(&raw).unwrap();
        for ev in page["events"].as_array().unwrap() {
            assert!(ev["content"].as_str().unwrap().starts_with(&format!("turn {turn} ")));
            turn += 1;
        }
        pages += 1;
        // Even fully escaped events leave room for two per page, which search focus relies on.
        let Some(next) = page["next_start"].as_i64() else { break };
        assert!(next == turn && next >= start + 2, "{next}");
        start = next;
    }
    assert!(turn == 60 && pages > 2, "{turn} {pages}");
    assert!(ui.get("/api/read?thread_id=missing")["events"].as_array().unwrap().is_empty());
}

#[cfg(unix)]
fn write_hook(memory: &Path, name: &str, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = memory.join("hooks").join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// Kills `rem sync` after the remote accepted its push but before rem heard back.
#[cfg(unix)]
fn interrupt_push(fleet: &Fleet, cmd: &mut Command) {
    let head = || fleet.refs().first().map(|r| fleet.git(&["rev-parse", r]));
    let old = head();
    let slow = write_hook(&fleet.memory, "post-receive", "sleep 3");
    let mut child = cmd.stdout(Stdio::null()).spawn().unwrap();
    let start = std::time::Instant::now();
    while head() == old {
        assert!(start.elapsed().as_secs() < 20, "push never landed");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    fs::remove_file(slow).unwrap();
}

#[cfg(unix)]
#[test]
fn pending_push_survives_cache_loss_and_label_changes() {
    let env = Env::new("pending-edge");
    let fleet = Fleet::new(&env);
    let m1 = fleet.machine("m1");
    let db = open_db(&m1.join(".git/rem.db"));
    let state = |col: &str| -> Option<String> {
        db.query_row(&format!("SELECT CAST({col} AS TEXT) FROM remote_state"), [], |r| r.get(0)).unwrap()
    };
    let named = |host: &str| {
        let mut cmd = fleet.rem(&m1, &["sync"]);
        cmd.env("HOSTNAME", host);
        cmd
    };
    let sync = |host: &str| {
        let out = named(host).output().unwrap();
        (out.status.success(), String::from_utf8_lossy(&out.stdout).into_owned())
    };
    let label = || -> Value {
        let meta = fleet.git(&["show", &format!("{}:meta.json", fleet.refs()[0])]);
        serde_json::from_str::<Value>(&meta).unwrap()["label"].clone()
    };
    let drop_cache = || fs::remove_dir_all(m1.join("data/sync")).unwrap();
    add_session(&db, "s");
    add_event(&db, "s", 0, 1, "user", "first", None);
    assert!(sync("alpha").0 && label() == "alpha");
    let replica = state("replica_id");

    // Only the label changed, and it changes back while that push is unconfirmed.
    interrupt_push(&fleet, &mut named("beta"));
    assert_eq!((label(), state("pending_oid").is_some()), (json!("beta"), true));
    assert!(sync("alpha").0);
    assert_eq!((label(), state("pending_oid")), (json!("alpha"), None));

    // The remote has the commit but the local cache is gone: it is fetched back, not exported twice.
    add_event(&db, "s", 1, 1, "user", "second", None);
    interrupt_push(&fleet, &mut named("alpha"));
    drop_cache();
    assert!(sync("alpha").0);
    assert_eq!((state("export_seq"), state("pending_oid")), (Some("2".into()), None));

    // The remote never took it and the only copy is gone: the events are exported again.
    let deny = write_hook(&fleet.memory, "pre-receive", "exit 1");
    add_event(&db, "s", 2, 1, "user", "third", None);
    assert!(!sync("alpha").0 && state("pending_oid").is_some());
    drop_cache();
    fs::remove_file(deny).unwrap();
    let (ok, out) = sync("alpha");
    assert!(ok && out.contains("exported 1 events [pushed]"), "{out}");
    assert_eq!((state("export_seq"), state("pending_oid"), state("replica_id")), (Some("3".into()), None, replica));
    assert_eq!(fleet.refs().len(), 1);
}

/// Turns recorded while a sync runs wait for the next one, so steady writes cannot hold the sync lock.
#[cfg(unix)]
#[test]
fn sync_stops_at_the_events_it_started_with() {
    let env = Env::new("bounded-sync");
    let fleet = Fleet::new(&env);
    let m1 = fleet.machine("m1");
    let db = open_db(&m1.join(".git/rem.db"));
    add_session(&db, "s");
    add_event(&db, "s", 0, 1, "user", "before", None);
    // Every push the remote accepts makes one more local turn and metadata change appear.
    let path = m1.join(".git/rem.db");
    write_hook(&fleet.memory, "post-receive", &format!("touch '{0}/pushed'; while [ -e '{0}/pushed' ]; do sleep 0.02; done", env.0.display()));
    let mut child = fleet.rem(&m1, &["sync"]).stdout(Stdio::piped()).spawn().unwrap();
    let (mut pushes, start) = (0, std::time::Instant::now());
    while child.try_wait().unwrap().is_none() {
        if env.0.join("pushed").exists() {
            pushes += 1;
            let db = open_db(&path);
            add_event(&db, "s", pushes, 1, "user", &format!("during push {pushes}"), None);
            db.execute("UPDATE sessions SET updated_at = updated_at + 1", []).unwrap();
            if pushes < 5 {
                fs::remove_file(env.0.join("pushed")).unwrap();
            } else {
                child.kill().unwrap();
            }
        }
        assert!(start.elapsed().as_secs() < 30);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let mut out = String::new();
    child.stdout.take().unwrap().read_to_string(&mut out).unwrap();
    assert_eq!(pushes, 1, "{out}");
    assert!(out.contains("exported 1 events [pushed]"), "{out}");
    fs::remove_file(fleet.memory.join("hooks/post-receive")).unwrap();
    assert!(fleet.sync(&m1).unwrap().contains("exported 1 events [pushed]"));
    assert_eq!(count(&db, "SELECT export_seq FROM remote_state"), 2);
}

#[cfg(unix)]
#[test]
fn interrupted_push_recovers_without_forking() {
    let env = Env::new("pending");
    let fleet = Fleet::new(&env);
    let m1 = fleet.machine("m1");
    let db = open_db(&m1.join(".git/rem.db"));
    let state = |col: &str| -> Option<String> {
        db.query_row(&format!("SELECT CAST({col} AS TEXT) FROM remote_state"), [], |r| r.get(0)).unwrap()
    };
    add_session(&db, "s");

    // The remote accepts each push, but rem dies before hearing back: once on the first push ever, once later.
    for round in 0..2 {
        add_event(&db, "s", round * 2, 1, "user", &format!("in flight {round}"), None);
        let published = state("published_oid");
        assert_eq!(published.is_some(), round > 0);
        interrupt_push(&fleet, &mut fleet.rem(&m1, &["sync"]));
        let accepted = Some(fleet.git(&["rev-parse", &fleet.refs()[0]]));
        assert_eq!((state("published_oid"), state("pending_oid")), (published, accepted));
        let replica = state("replica_id");

        // A turn recorded in between must be exported exactly once, after recovery.
        add_event(&db, "s", round * 2 + 1, 1, "user", &format!("while down {round}"), None);
        assert!(fleet.sync(&m1).unwrap().contains("exported 1 events [pushed]"));
        assert_eq!((state("replica_id"), state("pending_oid")), (replica, None));
        assert_eq!(fleet.refs().len(), 1);
        assert_eq!(state("export_seq"), Some((round * 2 + 2).to_string()));
        assert_eq!(state("export_seq"), state("last_exported_id"));
    }

    // A rejected push is resent as the very same commit, so a late arrival cannot conflict with it.
    let deny = write_hook(&fleet.memory, "pre-receive", "exit 1");
    add_event(&db, "s", 20, 1, "user", "rejected once", None);
    assert!(fleet.sync(&m1).is_err());
    let pending = state("pending_oid").unwrap();
    add_event(&db, "s", 21, 1, "user", "queued behind it", None);
    assert!(fleet.sync(&m1).is_err());
    assert_eq!(state("pending_oid").unwrap(), pending);
    fs::remove_file(deny).unwrap();
    assert!(fleet.sync(&m1).unwrap().contains("exported 2 events [pushed]"));
    let refs = fleet.refs();
    assert_eq!(refs.len(), 1);
    assert_eq!(fleet.git(&["rev-parse", &format!("{}~1", refs[0])]), pending);

    // A commit rem did not write still forks, so copied databases never share a ref.
    let tree = fleet.git(&["rev-parse", &format!("{}^{{tree}}", refs[0])]);
    let foreign = fleet.git(&["-c", "user.name=x", "-c", "user.email=x@x", "commit-tree", &tree, "-p", &refs[0], "-m", "copy"]);
    fleet.git(&["update-ref", &refs[0], &foreign]);
    fleet.sync(&m1).unwrap();
    assert_eq!(fleet.refs().len(), 2);
}

#[test]
fn one_broken_peer_does_not_block_the_rest() {
    let env = Env::new("peers");
    let fleet = Fleet::new(&env);
    let machines = ["m1", "m2", "m3"].map(|m| fleet.machine(m));
    for (m, name) in machines.iter().zip(["m1", "m2", "m3"]) {
        let db = open_db(&m.join(".git/rem.db"));
        add_session(&db, name);
        add_event(&db, name, 0, 1, "user", &format!("from {name}"), None);
    }
    fleet.sync(&machines[0]).unwrap();
    fleet.sync(&machines[1]).unwrap();

    // Publish a ref that sorts first and whose blob is gone, so fetching it fails on the remote.
    fs::write(env.0.join("lost"), "lost").unwrap();
    let blob = fleet.git(&["hash-object", "-w", env.0.join("lost").to_str().unwrap()]);
    let index = env.0.join("index");
    let with_index = |args: &[&str]| {
        let out = Command::new("git").current_dir(&fleet.memory).env("GIT_INDEX_FILE", &index).args(args).output().unwrap();
        assert!(out.status.success(), "{args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    };
    with_index(&["update-index", "--add", "--cacheinfo", &format!("100644,{blob},meta.json")]);
    let tree = with_index(&["write-tree"]);
    let commit = fleet.git(&["-c", "user.name=x", "-c", "user.email=x@x", "commit-tree", &tree, "-m", "broken"]);
    let first = fleet.refs()[0].clone();
    let broken = format!("{}/0000000000000000", first.rsplit_once('/').unwrap().0);
    fleet.git(&["update-ref", &broken, &commit]);
    let object = fleet.memory.join("objects").join(&blob[..2]).join(&blob[2..]);
    fs::remove_file(object).unwrap();

    let err = fleet.sync(&machines[2]).unwrap_err();
    assert!(err.contains("peer 0000000000000000"), "{err}");
    let db = open_db(&machines[2].join(".git/rem.db"));
    assert_eq!(strings(&db, "SELECT content FROM events ORDER BY content"), ["from m1", "from m2", "from m3"]);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM remote_peers WHERE ref_oid IS NOT NULL"), 2);
    assert!(db.query_row("SELECT published_oid IS NOT NULL FROM remote_state", [], |r| r.get::<_, bool>(0)).unwrap());

    fleet.git(&["update-ref", "-d", &broken]);
    assert!(fleet.sync(&machines[2]).unwrap().contains("imported 0 events (0 peers)"));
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
