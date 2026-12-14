use rusqlite::Connection;
use serde_json::json;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

struct Project(PathBuf);

impl Project {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("rem-{name}-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        for args in [
            &["init", "-q"][..],
            &[
                "remote",
                "add",
                "origin",
                "https://example.invalid/team/app",
            ],
        ] {
            assert!(Command::new("git")
                .args(args)
                .current_dir(&dir)
                .status()
                .unwrap()
                .success());
        }
        let project = Self(dir);
        assert!(project.rem("init").output().unwrap().status.success());
        project
    }

    fn rem(&self, cmd: &str) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_rem"));
        c.current_dir(&self.0)
            .env("HOME", &self.0)
            .env("T3CODE_HOME", self.0.join(".t3"))
            .env("REM_DATA_DIR", self.0.join("data"))
            .env("REM_DB_PATH", self.0.join("rem.db"))
            .env("REM_PROJECT_DIR", &self.0)
            .env_remove("REM_REMOTE")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_ALLOW_PROTOCOL", "file")
            .arg(cmd);
        c
    }

    fn enable_sync(&self) {
        let target = self.0.join("memory.git");
        assert!(Command::new("git")
            .args(["init", "--bare", "-q"])
            .arg(&target)
            .status()
            .unwrap()
            .success());
        assert!(self
            .rem("remote")
            .arg(target)
            .output()
            .unwrap()
            .status
            .success());
    }

    fn mcp(&self) -> Child {
        self.rem("mcp")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn credentials_stay_out_of_cli_and_persisted_git_errors() {
    let p = Project::new("credentials");
    let url = "https://bot:private-credential@example.invalid/memory?token=private-query";
    let config = p.rem("remote").arg(url).output().unwrap();
    assert!(config.status.success());
    let failed = p.rem("sync").output().unwrap();
    assert!(!failed.status.success());
    for output in [
        config,
        failed,
        p.rem("remote").output().unwrap(),
        p.rem("status").output().unwrap(),
    ] {
        assert!(!String::from_utf8_lossy(&output.stdout).contains("private-"));
        assert!(!String::from_utf8_lossy(&output.stderr).contains("private-"));
    }
    let db = Connection::open(p.0.join("rem.db")).unwrap();
    let err: String = db
        .query_row("SELECT last_error FROM remote_state", [], |r| r.get(0))
        .unwrap();
    assert!(err.contains("git") && !err.contains("private-"));
}

fn append(child: &mut Child, content: &str) {
    let append = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "memory_append", "arguments": {"content": content}}});
    writeln!(child.stdin.as_mut().unwrap(), "{append}").unwrap();
    let mut reply = String::new();
    BufReader::new(child.stdout.as_mut().unwrap())
        .read_line(&mut reply)
        .unwrap();
    let response: serde_json::Value = serde_json::from_str(&reply).unwrap();
    let payload: serde_json::Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["ok"], true);
}

#[test]
fn shared_transcript_keeps_each_writers_next_turn_in_both_arrival_orders() {
    for peer_first in [false, true] {
        let a = Project::new("transcript-a");
        let b = Project::new("transcript-b");
        a.enable_sync();
        let sync = |p: &Project| {
            let out = p
                .rem("sync")
                .env("REM_REMOTE", a.0.join("memory.git"))
                .output()
                .unwrap();
            assert!(out.status.success(), "{out:?}");
        };
        let write_turn = |p: &Project, text: &str| {
            let dir = p.0.join(".codex/sessions");
            fs::create_dir_all(&dir).unwrap();
            let mut f = fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("rollout-shared.jsonl"))
                .unwrap();
            if f.metadata().unwrap().len() == 0 {
                writeln!(
                    f,
                    "{}",
                    json!({"type":"session_meta","payload":{"id":"shared","cwd":p.0}})
                )
                .unwrap();
            }
            writeln!(
                f,
                "{}",
                json!({"type":"response_item","payload":{"type":"message","role":"user",
                "content":[{"type":"input_text","text":text}]}})
            )
            .unwrap();
        };
        if !peer_first {
            write_turn(&a, "opening");
            sync(&a);
        }
        write_turn(&b, "opening");
        write_turn(&b, "from b");
        sync(&b);
        sync(&a);
        if peer_first {
            write_turn(&a, "opening");
        }
        write_turn(&a, "from a");
        sync(&a);
        sync(&b);
        for p in [&a, &b] {
            let db = Connection::open(p.0.join("rem.db")).unwrap();
            // A restart without a usable hint must find both shared and forked source links.
            db.execute("UPDATE ingest_cursors SET mtime_ms = 0", [])
                .unwrap();
            sync(p);
            let links: i64 = db
                .query_row("SELECT count(*) FROM transcript_events", [], |r| r.get(0))
                .unwrap();
            assert_eq!(links, 2);
            let turns: String = db.query_row(
                "SELECT group_concat(content, '|') FROM (SELECT content FROM events ORDER BY content)",
                [], |r| r.get(0),
            ).unwrap();
            assert_eq!(turns, "from a|from b|opening");
        }
    }
}

#[test]
fn rewritten_fork_does_not_block_other_files_providers_or_publication() {
    let p = Project::new("rewritten");
    p.enable_sync();
    let db = Connection::open(p.0.join("rem.db")).unwrap();
    db.execute_batch(
        "INSERT INTO sessions(session_id, machine_id, agent, started_at, updated_at)
         VALUES ('s', 'peer', 'claude-code', 1, 1);
         INSERT INTO events(session_id, seq, ts, role, content, is_remote)
         VALUES ('s', 0, 1, 'user', 'peer', 1);",
    )
    .unwrap();
    let root = p.0.canonicalize().unwrap();
    let encoded = root
        .to_string_lossy()
        .replace(|c: char| !c.is_ascii_alphanumeric(), "-");
    let dir = p.0.join(".claude/projects").join(encoded);
    fs::create_dir_all(&dir).unwrap();
    let turn = |text: &str| {
        format!(
            "{}\n",
            json!({"type":"user", "cwd":root,
        "message":{"role":"user","content":text}})
        )
    };
    let log = dir.join("s.jsonl");
    let first = format!(
        "{}\n",
        json!({"type":"user","sessionId":"other","cwd":root,
        "message":{"role":"user","content":"previous"}})
    );
    let original = first.clone() + &turn("local history before a rewrite");
    fs::write(&log, &original).unwrap();
    assert!(p.rem("sync").output().unwrap().status.success());
    let cursor = || {
        db.query_row(
            "SELECT byte_offset, next_seq FROM ingest_cursors WHERE file_path LIKE '%/s.jsonl'",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    let before = cursor();
    fs::write(dir.join("z.jsonl"), turn("other Claude turn")).unwrap();
    let codex = p.0.join(".codex/sessions");
    fs::create_dir_all(&codex).unwrap();
    let meta = json!({"type":"session_meta","payload":{"id":"cx","cwd":root}});
    let item = json!({"type":"response_item","payload":{"type":"message","role":"user",
        "content":[{"type":"input_text","text":"Codex turn"}]}});
    fs::write(codex.join("rollout-cx.jsonl"), format!("{meta}\n{item}\n")).unwrap();
    // First insert a changed turn, then move the original turn. Both the
    // insert and the link update must roll back when the local fork conflicts.
    for prefix in [
        first.replace("previous", "transient"),
        format!("{{}}\n{first}"),
    ] {
        fs::write(&log, prefix + &turn("shorter")).unwrap();
        let output = p.rem("sync").output().unwrap();
        assert!(output.status.success(), "{output:?}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("unresolved local turn conflict"));
        assert_eq!(cursor(), before);
        let position: i64 = db.query_row(
            "SELECT position FROM transcript_events JOIN events ON id=event_id WHERE content='previous'",
            [], |r| r.get(0),
        ).unwrap();
        assert_eq!(position, 0);
        let published: i64 = db
            .query_row("SELECT export_seq FROM remote_state", [], |r| r.get(0))
            .unwrap();
        assert_eq!(published, 4);
        let links: i64 = db
            .query_row("SELECT count(*) FROM transcript_events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(links, 4);
        let hits: i64 = db
            .query_row(
                "SELECT count(*) FROM events_fts WHERE events_fts MATCH 'transient'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(hits, 0);
    }
    let event_texts = |db: &Connection| -> String {
        db.query_row(
            "SELECT group_concat(content, '|') FROM (SELECT content FROM events ORDER BY content)",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(
        event_texts(&db),
        "Codex turn|local history before a rewrite|other Claude turn|peer|previous"
    );
    let peer = Project::new("rewrite-peer");
    for _ in 0..2 {
        assert!(peer
            .rem("sync")
            .env("REM_REMOTE", p.0.join("memory.git"))
            .output()
            .unwrap()
            .status
            .success());
    }
    let reader = Connection::open(peer.0.join("rem.db")).unwrap();
    assert_eq!(
        event_texts(&reader),
        "Codex turn|local history before a rewrite|other Claude turn|previous"
    );
    fs::write(&log, original + &turn("resumed")).unwrap();
    assert!(p.rem("sync").output().unwrap().status.success());
    assert_eq!(cursor().1, 3);

    // A storage failure writing a link after the event must still fail the sync.
    db.execute_batch(
        "CREATE TRIGGER fail_insert BEFORE INSERT ON transcript_events
                      BEGIN SELECT RAISE(ABORT, 'write failure'); END;",
    )
    .unwrap();
    fs::write(dir.join("next.jsonl"), turn("storage check")).unwrap();
    let output = p.rem("sync").output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("write failure"));
    let retry = || {
        db.query_row(
            "SELECT (SELECT count(*) FROM events WHERE content = 'storage check'),
        (SELECT count(*) FROM ingest_cursors WHERE file_path LIKE '%/next.jsonl')",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    assert_eq!(retry(), (0, 0));
    db.execute_batch("DROP TRIGGER fail_insert").unwrap();
    assert!(p.rem("sync").output().unwrap().status.success());
    assert_eq!(retry(), (1, 1));
}

#[test]
fn git_rewrites_cannot_publish_to_a_project_remote() {
    let p = Project::new("rewrite-destination");
    let dir = p.0.canonicalize().unwrap();
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .current_dir(&dir)
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "{args:?}: {out:?}");
        out.stdout
    };
    let code = dir.join("code.git");
    let memory = dir.join("memory.git");
    for repo in [&code, &memory] {
        git(&["init", "-q", "--bare", repo.to_str().unwrap()]);
    }
    let config = dir.join("rewrites");
    fs::write(
        &config,
        format!(
            // publish:code.git fetches from memory but pushes to the project.
            "[url \"{}/\"]\n    insteadOf = short:\n    pushInsteadOf = publish:\n\
             [url \"{}\"]\n    insteadOf = publish:code.git\n",
            dir.display(),
            memory.display()
        ),
    )
    .unwrap();
    let sync = |target: &str| {
        p.rem("sync")
            .env("GIT_CONFIG_GLOBAL", &config)
            .env("REM_REMOTE", target)
            .output()
            .unwrap()
    };
    // The remote's worktrees and their Git directories share one set of refs.
    git(&[
        "-C", "code.git", "worktree", "add", "-q", "--orphan", "-b", "topic", "../topic",
    ]);
    let topic = dir.join("topic");
    let gitfile = topic.join(".git");
    let admin = format!("file://{}/worktrees/topic", code.display());
    let code_url = code.to_str().unwrap();
    for (origin, target) in [
        ("short:code.git", code_url),
        ("publish:code.git", code_url),
        (code_url, "short:code.git"),
        (code_url, "publish:code.git"),
        (code_url, "short:code"),
        (code_url, topic.to_str().unwrap()),
        (topic.to_str().unwrap(), code_url),
        (code_url, admin.as_str()),
        (admin.as_str(), code_url),
        (gitfile.to_str().unwrap(), code_url),
        (code_url, gitfile.to_str().unwrap()),
    ] {
        git(&["remote", "set-url", "origin", origin]);
        let out = sync(target);
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr).contains("project's own remote"),
            "{origin} -> {target}: {out:?}"
        );
    }
    // Even a sync started in the primary checkout must guard linked worktrees.
    git(&["remote", "set-url", "origin", "team:code.git"]);
    git(&["config", "extensions.worktreeConfig", "true"]);
    git(&[
        "worktree", "add", "-q", "--orphan", "-b", "linked", "linked",
    ]);
    for checkout in [&dir, &dir.join("linked")] {
        let out = sync(checkout.to_str().unwrap());
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr).contains("project's own remote"),
            "{checkout:?}: {out:?}"
        );
    }
    let rewrite = format!("url.{}/.pushInsteadOf", dir.display());
    for (key, value) in [("remote.publish.url", code_url), (&rewrite, "team:")] {
        git(&["-C", "linked", "config", "--worktree", key, value]);
        let out = sync(code_url);
        assert!(
            !out.status.success()
                && String::from_utf8_lossy(&out.stderr).contains("project's own remote"),
            "{key}: {out:?}"
        );
        git(&["-C", "linked", "config", "--worktree", "--unset", key]);
    }
    // Git lists inherited remotes but rejects individual get-url queries for them.
    // A separate push URL also hides additional fetch URLs in the listing.
    let mut global = fs::OpenOptions::new().append(true).open(&config).unwrap();
    writeln!(global, "[remote \"inherited\"]\n url = short:other.git\n url = short:code.git\n pushurl = short:mirror.git").unwrap();
    let out = sync(code_url);
    assert!(
        !out.status.success()
            && String::from_utf8_lossy(&out.stderr).contains("project's own remote"),
        "{out:?}"
    );
    let out = sync("short:memory.git");
    assert!(out.status.success(), "{out:?}");
    for (repo, empty) in [(&code, true), (&memory, false)] {
        let refs = git(&["-C", repo.to_str().unwrap(), "for-each-ref", "refs/rem"]);
        assert_eq!(refs.is_empty(), empty);
    }
}

#[test]
fn relative_git_environment_cannot_redirect_a_pinned_projects_remote() {
    let project = Project::new("pinned");
    let caller = Project::new("caller");
    assert!(Command::new("git")
        .current_dir(&caller.0)
        .args([
            "remote",
            "set-url",
            "origin",
            "https://example.invalid/team/other"
        ])
        .status()
        .unwrap()
        .success());
    project.enable_sync();
    let out = project
        .rem("sync")
        .current_dir(&caller.0)
        .env("GIT_COMMON_DIR", ".git")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    let db = Connection::open(project.0.join("rem.db")).unwrap();
    let key: String = db
        .query_row("SELECT project_key FROM remote_state", [], |r| r.get(0))
        .unwrap();
    assert!(key.starts_with("app-"), "{key}");
}

#[test]
fn sync_never_uses_the_projects_git_directory_as_its_cache() {
    for (name, worktree) in [("common-dir", false), ("work-tree", true)] {
        let p = Project::new(name);
        p.enable_sync();
        let git = p.0.join(".git");
        let config = fs::read(git.join("config")).unwrap();
        let mut cmd = p.rem("sync");
        cmd.env("GIT_DIR", &git)
            .env("GIT_COMMON_DIR", &git)
            .env("GIT_OBJECT_DIRECTORY", git.join("objects"));
        if worktree {
            cmd.env("GIT_WORK_TREE", &p.0);
        }
        let out = cmd.output().unwrap();
        assert!(out.status.success(), "{out:?}");
        assert_eq!(fs::read(git.join("config")).unwrap(), config);
        let objects = Command::new("git")
            .current_dir(&p.0)
            .args(["cat-file", "--batch-check", "--batch-all-objects"])
            .output()
            .unwrap();
        assert!(objects.status.success());
        assert!(objects.stdout.is_empty());
        let refs = Command::new("git")
            .current_dir(p.0.join("memory.git"))
            .args(["for-each-ref", "refs/rem"])
            .output()
            .unwrap();
        assert!(refs.status.success() && !refs.stdout.is_empty());
    }
}

#[test]
fn sql_only_mcp_session_does_not_migrate_or_publish_with_sync_enabled() {
    let p = Project::new("sql-only");
    p.enable_sync();
    let db = Connection::open(p.0.join("rem.db")).unwrap();
    db.execute_batch("PRAGMA user_version = 4").unwrap();
    let mut child = p.mcp();
    let mut input = child.stdin.take().unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","id":1,"method":"initialize"})
    )
    .unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","id":2,"method":"tools/call",
        "params":{"name":"memory_query","arguments":{"sql":"SELECT 1 AS n","sync":true}}})
    )
    .unwrap();
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("row_count"));
    let version: i64 = db
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap();
    assert_eq!(version, 4);
    assert!(!p.0.join("data/sync").exists());
}

#[test]
fn one_mcp_worker_publishes_and_pulls_for_routed_clones() {
    let launch = Project::new("route-launch");
    let a = Project::new("route-a");
    let b = Project::new("route-b");
    for clone in [&a, &b] {
        let out = clone
            .rem("init")
            .env_remove("REM_DB_PATH")
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
    }
    launch.enable_sync();
    let mut child = launch.mcp();
    for (name, args) in [
        (
            "memory_append",
            json!({"project_dir":a.0,"content":"routed"}),
        ),
        ("memory_list_sessions", json!({"project_dir":b.0})),
        ("memory_list_sessions", json!({"sync":false})),
    ] {
        let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":name,"arguments":args}});
        writeln!(child.stdin.as_mut().unwrap(), "{request}").unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(!launch.0.join("rem.sync.lock").exists());
    let db = Connection::open(b.0.join(".git/rem.db")).unwrap();
    let received: String = db
        .query_row("SELECT content FROM events WHERE is_remote = 1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(received, "routed");
}

#[test]
fn running_mcp_defers_sync_until_configured_then_publishes_earlier_turns() {
    let p = Project::new("opt-in");
    let mut child = p.mcp();
    let db = Connection::open(p.0.join("rem.db")).unwrap();
    let indexed = || {
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='idx_events_local')",
            [],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    };
    append(&mut child, "before");
    assert!(!indexed());
    assert!(!p.0.join("data/sync").exists());
    p.enable_sync();
    append(&mut child, "after");
    assert!(child.wait().unwrap().success());
    assert!(indexed());
    let published: i64 = db
        .query_row("SELECT export_seq FROM remote_state", [], |r| r.get(0))
        .unwrap();
    assert_eq!(published, 2);
}

#[test]
fn busy_cli_reports_contention_and_mcp_retries_after_eof() {
    let p = Project::new("busy");
    p.enable_sync();
    let lock = fs::File::create(p.0.join("rem.sync.lock")).unwrap();
    lock.try_lock().unwrap();
    let busy = p.rem("sync").output().unwrap();
    assert!(!busy.status.success());
    assert!(String::from_utf8_lossy(&busy.stderr).contains("in progress"));

    let mut child = p.mcp();
    append(&mut child, "last decision");
    drop(child.stdin.take());
    std::thread::sleep(Duration::from_millis(150));
    drop(lock);
    assert!(child.wait().unwrap().success());
    let db = Connection::open(p.0.join("rem.db")).unwrap();
    let published: i64 = db
        .query_row("SELECT export_seq FROM remote_state", [], |r| r.get(0))
        .unwrap();
    assert_eq!(published, 1);
}
