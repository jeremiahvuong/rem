use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn home(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rem-{name}-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    dir.canonicalize().unwrap()
}

fn rem(home: &Path, cwd: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rem"));
    cmd.current_dir(cwd)
        .env("HOME", home)
        .env("T3CODE_HOME", home.join(".t3"));
    for key in [
        "REM_PROJECT_DIR",
        "REM_DB_PATH",
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_CEILING_DIRECTORIES",
        "GIT_DISCOVERY_ACROSS_FILESYSTEM",
    ] {
        cmd.env_remove(key);
    }
    cmd
}

fn run(cmd: &mut Command) {
    let output = cmd.output().unwrap();
    assert!(output.status.success(), "{cmd:?}: {output:?}");
}

fn mcp(cmd: &mut Command, name: &str, args: Value) -> Value {
    let mut child = cmd
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let req = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                     "params":{"name":name,"arguments":args}});
    writeln!(child.stdin.take().unwrap(), "{req}").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let response: Value = serde_json::from_slice(&output.stdout).unwrap();
    response.get("result").expect("MCP result").clone()
}

#[test]
fn mcp_routes_by_project_and_keeps_overrides_bound() {
    let home = home("scope");
    let a = home.join("a");
    let b = home.join("b");
    for repo in [&a, &b] {
        run(Command::new("git").args(["init", "-q"]).arg(repo));
        run(rem(&home, repo).arg("init"));
    }

    let list = |cmd: &mut Command, dir: &Path| {
        mcp(
            cmd,
            "memory_list_sessions",
            json!({"project_dir":dir,"sync":false}),
        )
    };
    let payload = |result: Value| -> Value {
        assert_ne!(result["isError"], true, "{result}");
        serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    let b_db = b.join(".git/rem.db");
    assert_eq!(
        payload(list(&mut rem(&home, &home), Path::new("b")))["db_path"],
        json!(b_db)
    );
    let pinned = || {
        let mut cmd = rem(&home, &b);
        cmd.env("REM_PROJECT_DIR", &a);
        cmd
    };
    assert_eq!(
        payload(mcp(
            &mut pinned(),
            "memory_list_sessions",
            json!({"sync":false})
        ))["canonical_root"],
        json!(a)
    );
    assert_eq!(payload(list(&mut pinned(), &b))["canonical_root"], json!(b));

    let db = home.join("shared.db");
    let shared = |cwd: &Path| {
        let mut cmd = rem(&home, cwd);
        cmd.env("REM_DB_PATH", &db);
        cmd
    };
    // An initialized default DB keeps its owner when copied to a custom path.
    let default = a.join(".git/rem.db");
    fs::copy(&default, &db).unwrap();
    run(shared(&a).arg("sync"));
    assert_eq!(payload(list(&mut shared(&a), &a))["db_path"], json!(db));

    rollout(&home, &a, "froma");
    rollout(&home, &b, "fromb");
    let routed = |name, mut args: Value| {
        args["project_dir"] = json!("../b");
        payload(mcp(
            shared(&a)
                .env("GIT_DIR", a.join(".git"))
                .env("GIT_WORK_TREE", &a),
            name,
            args,
        ))
    };
    let hits = routed("memory_search", json!({"query":"fromb"}));
    assert_eq!(hits["hits"][0]["session_id"], "fromb");
    let note = routed("memory_append", json!({"content":"note for b"}));
    assert_eq!(note["db_path"], json!(b_db));
    let read = routed(
        "memory_read",
        json!({"session_id":note["session_id"],"sync":false}),
    );
    assert_eq!(read["events"][0]["content"], "note for b");
    let query = routed(
        "memory_query",
        json!({"sql":"SELECT count(*) AS n FROM events"}),
    );
    assert_eq!(query["rows"][0]["n"], 2);
    run(shared(&a).arg("sync"));
    assert_eq!(events(&db), ["froma"]);
    assert_eq!(events(&default), Vec::<String>::new());
    assert_eq!(events(&b_db), ["fromb", "note for b"]);

    let empty = home.join("empty");
    run(Command::new("git").args(["init", "-q"]).arg(&empty));
    let err = mcp(
        &mut shared(&a),
        "memory_append",
        json!({"project_dir":empty,"content":"no"}),
    );
    assert!(err["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("rem is not initialized"));
    assert!(!empty.join(".git/rem.db").exists());

    // Even a legacy DB with no owner row belongs to the Git directory containing it.
    Connection::open(&default)
        .unwrap()
        .execute_batch("DROP TABLE db_meta; PRAGMA user_version = 3")
        .unwrap();
    let reject = |path: &Path, args: &[&str]| {
        let out = rem(&home, &b)
            .env("REM_DB_PATH", path)
            .args(args)
            .output()
            .unwrap();
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr).contains("different project"),
            "{out:?}"
        );
    };
    reject(&default, &["init"]);
    assert_eq!(list(&mut shared(&a), Path::new("/"))["isError"], true);
    for args in [&["init"][..], &["sync"], &["search", "hello"], &["status"]] {
        reject(&db, args);
    }
    let query = mcp(&mut shared(&b), "memory_query", json!({"sql":"SELECT 1"}));
    assert_eq!(query["isError"], true);
    run(shared(&a).arg("sync"));

    // Markerless GIT_WORK_TREE inside another repo stays on the launch override.
    let markerless = b.join("markerless");
    fs::create_dir(&markerless).unwrap();
    assert_eq!(
        payload(list(
            shared(&a)
                .env("GIT_DIR", a.join(".git"))
                .env("GIT_WORK_TREE", &markerless),
            &markerless
        ))["db_path"],
        json!(db)
    );

    // Non-git parents route initialized children (and their subdirs) to the child DB.
    let plain = home.join("plain");
    let plain_sub = plain.join("sub");
    let plain_child = plain.join("child");
    let plain_child_sub = plain_child.join("nested");
    fs::create_dir_all(&plain_sub).unwrap();
    fs::create_dir_all(&plain_child_sub).unwrap();
    run(rem(&home, &plain).arg("init"));
    run(rem(&home, &plain_child).arg("init"));
    let plain_db = payload(list(&mut rem(&home, &plain), &plain_sub))["db_path"].clone();
    let child_db = payload(list(&mut rem(&home, &plain), &plain_child))["db_path"].clone();
    assert_ne!(plain_db, child_db);
    assert_eq!(
        payload(list(&mut rem(&home, &plain), &plain_child_sub))["db_path"],
        child_db
    );

    // Caching a routed default DB must not bypass REM_DB_PATH owner checks in the same process.
    let mut child_proc = rem(&home, &a)
        .env("REM_DB_PATH", child_db.as_str().unwrap())
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child_proc.stdin.take().unwrap();
    for (id, args) in [
        (1, json!({"project_dir":plain_child,"content":"child note"})),
        (2, json!({"content":"foreign override leak"})),
    ] {
        let req = json!({"jsonrpc":"2.0","id":id,"method":"tools/call",
                         "params":{"name":"memory_append","arguments":args}});
        writeln!(stdin, "{req}").unwrap();
    }
    drop(stdin);
    let out = child_proc.wait_with_output().unwrap();
    assert!(out.status.success(), "{out:?}");
    let lines: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_ne!(lines[0]["result"]["isError"], true, "{lines:?}");
    assert_eq!(lines[1]["result"]["isError"], true, "{lines:?}");

    fs::remove_dir_all(home).unwrap();
}

fn rollout(home: &Path, cwd: &Path, id: &str) {
    let dir = home.join(".codex/sessions");
    fs::create_dir_all(&dir).unwrap();
    let meta = json!({"type":"session_meta","payload":{"id":id,"cwd":cwd}});
    let turn = json!({"type":"response_item","payload":{"type":"message","role":"user",
                    "content":[{"type":"input_text","text":id}]}});
    fs::write(
        dir.join(format!("rollout-{id}.jsonl")),
        format!("{meta}\n{turn}\n"),
    )
    .unwrap();
}

fn events(db: &Path) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare("SELECT content FROM events ORDER BY id")
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn sync_ignores_legacy_roots_after_a_worktree_is_reused() {
    let home = home("reuse");
    let repo = home.join("repo");
    let slot = home.join("slot");
    run(Command::new("git").args(["init", "-q"]).arg(&repo));
    run(Command::new("git")
        .current_dir(&repo)
        .args(["worktree", "add", "-q", "--orphan", "-b", "linked"])
        .arg(&slot));
    rollout(&home, &slot, "before");
    run(rem(&home, &repo).arg("init"));
    let db = repo.join(".git/rem.db");
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch("CREATE TABLE IF NOT EXISTS known_roots(root TEXT PRIMARY KEY)")
        .unwrap();
    conn.execute(
        "INSERT OR IGNORE INTO known_roots VALUES ('/'), (?1)",
        [slot.to_str().unwrap()],
    )
    .unwrap();
    drop(conn);

    // Once the checkout disappears, a path alone cannot authorize unsynced turns.
    rollout(&home, &slot, "unsynced");
    run(Command::new("git")
        .current_dir(&repo)
        .args(["worktree", "remove", "--force"])
        .arg(&slot));
    run(rem(&home, &repo).arg("sync"));
    assert_eq!(events(&db), ["before"]);

    run(Command::new("git").args(["init", "-q"]).arg(&slot));
    rollout(&home, &slot, "foreign");
    rollout(&home, &home, "unrelated");
    rollout(&home, &repo, "local");
    run(rem(&home, &repo).arg("sync"));
    assert_eq!(events(&db), ["before", "local"]);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn detached_git_dir_requires_an_explicit_work_tree_for_markerless_paths() {
    let home = home("gitenv");
    let repo = home.join("repo");
    let wt = home.join("markerless");
    run(Command::new("git").args(["init", "-q"]).arg(&repo));
    fs::create_dir(&wt).unwrap();
    rollout(&home, &home, "unrelated");
    rollout(&home, &wt, "explicit");
    for explicit in [false, true] {
        let db = home.join(format!("override-{explicit}.db"));
        let mut cmd = rem(&home, &home);
        cmd.env("GIT_DIR", repo.join(".git"))
            .env("REM_DB_PATH", &db);
        if explicit {
            cmd.env("GIT_WORK_TREE", &wt);
        }
        run(cmd.arg("init"));
        assert_eq!(
            events(&db),
            if explicit { vec!["explicit"] } else { vec![] }
        );
    }
    fs::remove_dir_all(home).unwrap();
}
