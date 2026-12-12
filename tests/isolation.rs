use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_rem")
}

fn git_init_commit(dir: &Path) {
    fs::create_dir_all(dir).unwrap();
    for args in [
        &["init", "-q"][..],
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "init",
        ],
    ] {
        let status = Command::new("git")
            .args(args)
            .current_dir(dir)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?} failed");
    }
}

fn mcp_call(
    cwd: &Path,
    envs: &[(&str, &str)],
    name: &str,
    args: Value,
) -> Value {
    let mut cmd = Command::new(bin());
    cmd.arg("mcp")
        .current_dir(cwd)
        .env_remove("REM_PROJECT_DIR")
        .env_remove("REM_DB_PATH")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for &(k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = cmd.spawn().unwrap();
    let req = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": name, "arguments": args }
    });
    writeln!(child.stdin.as_mut().unwrap(), "{req}").unwrap();
    drop(child.stdin.take());
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "mcp failed: {output:?}");
    let line = String::from_utf8(output.stdout).unwrap();
    serde_json::from_str(line.trim()).unwrap()
}

#[test]
fn mcp_and_cli_enforce_scope_with_and_without_env_overrides() {
    let base = std::env::temp_dir().join(format!("rem-iso-cli-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    let repo_a = base.join("repo-a");
    let repo_b = base.join("repo-b");
    let home = base.join("home");
    git_init_commit(&repo_a);
    git_init_commit(&repo_b);
    fs::create_dir_all(&home).unwrap();

    // Initialize both repos normally (no REM_DB_PATH).
    for r in [&repo_a, &repo_b] {
        let out = Command::new(bin())
            .env("HOME", &home)
            .env_remove("REM_DB_PATH")
            .env_remove("REM_PROJECT_DIR")
            .args(["init", r.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    }

    // 1. Without overrides: MCP launched in repo_a rejects repo_b and `/` across all 5 tools.
    let home_s = home.to_string_lossy().to_string();
    let repo_b_s = repo_b.to_string_lossy().to_string();
    let repo_a_s = repo_a.to_string_lossy().to_string();
    for (tool, extra) in [
        ("memory_list_sessions", json!({})),
        ("memory_search", json!({"query": "x"})),
        ("memory_read", json!({"session_id": "s1"})),
        ("memory_query", json!({"sql": "SELECT 1"})),
        ("memory_append", json!({"content": "hi"})),
    ] {
        for bad in ["/", repo_b_s.as_str()] {
            let mut args = extra.clone();
            args.as_object_mut()
                .unwrap()
                .insert("project_dir".into(), json!(bad));
            let resp = mcp_call(&repo_a, &[("HOME", &home_s)], tool, args);
            assert_eq!(
                resp["result"]["isError"],
                json!(true),
                "expected {tool} to reject foreign project_dir={bad}: {resp}"
            );
        }
    }

    // 2. With REM_PROJECT_DIR=repo_a (launched from repo_b): accepts repo_a, rejects repo_b.
    let ok_resp = mcp_call(
        &repo_b,
        &[("HOME", &home_s), ("REM_PROJECT_DIR", &repo_a_s)],
        "memory_list_sessions",
        json!({"project_dir": repo_a_s}),
    );
    assert!(ok_resp["result"].get("isError").is_none(), "{ok_resp}");
    let bad_resp = mcp_call(
        &repo_b,
        &[("HOME", &home_s), ("REM_PROJECT_DIR", &repo_a_s)],
        "memory_list_sessions",
        json!({"project_dir": repo_b_s}),
    );
    assert_eq!(bad_resp["result"]["isError"], json!(true));

    // 3. With REM_DB_PATH: init binds owner to repo_a; repo_b fails across CLI & MCP.
    let shared_db = base.join("override.db");
    let shared_db_s = shared_db.to_string_lossy().to_string();
    let init_a = Command::new(bin())
        .env("HOME", &home)
        .env("REM_DB_PATH", &shared_db)
        .env_remove("REM_PROJECT_DIR")
        .args(["init", repo_a.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(init_a.status.success(), "{init_a:?}");

    // Foreign MCP call with REM_DB_PATH rejects `/` and leaves known_roots empty.
    let slash_resp = mcp_call(
        &repo_a,
        &[("HOME", &home_s), ("REM_DB_PATH", &shared_db_s)],
        "memory_list_sessions",
        json!({"project_dir": "/"}),
    );
    assert_eq!(slash_resp["result"]["isError"], json!(true));
    let known_count: i64 = Connection::open(&shared_db)
        .unwrap()
        .query_row("SELECT COUNT(*) FROM known_roots", [], |r| r.get(0))
        .unwrap();
    assert_eq!(known_count, 0);

    // Cross-process owner mismatch on CLI (`init`, `sync`, `search`, `status`) and MCP.
    for args in [
        vec!["init", repo_b.to_str().unwrap()],
        vec!["sync", repo_b.to_str().unwrap()],
        vec!["search", "hello", repo_b.to_str().unwrap()],
        vec!["status", repo_b.to_str().unwrap()],
    ] {
        let out = Command::new(bin())
            .env("HOME", &home)
            .env("REM_DB_PATH", &shared_db)
            .env_remove("REM_PROJECT_DIR")
            .args(&args)
            .output()
            .unwrap();
        assert!(!out.status.success(), "expected {args:?} to fail on foreign REM_DB_PATH");
    }
    let mcp_b = mcp_call(
        &repo_b,
        &[("HOME", &home_s), ("REM_DB_PATH", &shared_db_s)],
        "memory_query",
        json!({"sql": "SELECT 1"}),
    );
    assert_eq!(mcp_b["result"]["isError"], json!(true));

    // 4. Legacy unbound v3 REM_DB_PATH requires explicit `rem init` before `rem sync` or MCP.
    let legacy_db = base.join("legacy.db");
    {
        let c = Connection::open(&legacy_db).unwrap();
        c.execute_batch(
            "CREATE TABLE sessions (session_id TEXT PRIMARY KEY, thread_id TEXT, agent TEXT NOT NULL, branch TEXT, git_sha TEXT, started_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, title TEXT);
             PRAGMA user_version = 3;",
        )
        .unwrap();
    }
    let sync_legacy = Command::new(bin())
        .env("HOME", &home)
        .env("REM_DB_PATH", &legacy_db)
        .args(["sync", repo_a.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!sync_legacy.status.success());

    let init_legacy = Command::new(bin())
        .env("HOME", &home)
        .env("REM_DB_PATH", &legacy_db)
        .args(["init", repo_a.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(init_legacy.status.success(), "{init_legacy:?}");

    let sync_bound = Command::new(bin())
        .env("HOME", &home)
        .env("REM_DB_PATH", &legacy_db)
        .args(["sync", repo_a.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(sync_bound.status.success(), "{sync_bound:?}");

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn git_dir_without_work_tree_does_not_authorize_cwd_but_explicit_git_work_tree_does() {
    let base = std::env::temp_dir().join(format!("rem-iso-gitenv-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    let home = base.join("home");
    let repo = base.join("repo");
    let unrelated_cwd = base.join("unrelated-cwd");
    let markerless_wt = base.join("markerless-wt");
    git_init_commit(&repo);
    fs::create_dir_all(&home).unwrap();
    fs::create_dir_all(&unrelated_cwd).unwrap();
    fs::create_dir_all(&markerless_wt).unwrap();

    // Seed Codex rollouts for unrelated_cwd and markerless_wt.
    let codex_dir = home.join(".codex/sessions/2026/12/12");
    fs::create_dir_all(&codex_dir).unwrap();
    for (name, cwd, msg) in [
        ("rollout-unrel.jsonl", fs::canonicalize(&unrelated_cwd).unwrap(), "UNRELATED_CWD_SECRET"),
        ("rollout-wt.jsonl", fs::canonicalize(&markerless_wt).unwrap(), "EXPLICIT_WT_OK"),
    ] {
        let cwd_s = cwd.to_string_lossy();
        fs::write(
            codex_dir.join(name),
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{name}\",\"cwd\":\"{cwd_s}\"}}}}\n\
                 {{\"type\":\"response_item\",\"timestamp\":\"2026-12-12T10:00:00Z\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"{msg}\"}}]}}}}\n"
            ),
        )
        .unwrap();
    }

    // 1. Detached GIT_DIR pointing to repo/.git invoked from unrelated_cwd: must NOT ingest unrelated_cwd.
    let db1 = base.join("detached.db");
    let out1 = Command::new(bin())
        .current_dir(&unrelated_cwd)
        .env("HOME", &home)
        .env("GIT_DIR", repo.join(".git"))
        .env_remove("GIT_WORK_TREE")
        .env("REM_DB_PATH", &db1)
        .env_remove("REM_PROJECT_DIR")
        .arg("init")
        .output()
        .unwrap();
    assert!(out1.status.success(), "{out1:?}");
    let c1 = Connection::open(&db1).unwrap();
    let count1: i64 = c1
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count1, 0, "detached GIT_DIR must not authorize unrelated invocation CWD");

    // 2. GIT_DIR + explicit GIT_WORK_TREE (markerless): MUST authorize markerless_wt.
    let db2 = base.join("explicit.db");
    let out2 = Command::new(bin())
        .current_dir(&unrelated_cwd)
        .env("HOME", &home)
        .env("GIT_DIR", repo.join(".git"))
        .env("GIT_WORK_TREE", &markerless_wt)
        .env("REM_DB_PATH", &db2)
        .env_remove("REM_PROJECT_DIR")
        .arg("init")
        .output()
        .unwrap();
    assert!(out2.status.success(), "{out2:?}");
    let c2 = Connection::open(&db2).unwrap();
    let contents: Vec<String> = c2
        .prepare("SELECT content FROM events")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(contents, vec!["EXPLICIT_WT_OK"]);

    let _ = fs::remove_dir_all(&base);
}
