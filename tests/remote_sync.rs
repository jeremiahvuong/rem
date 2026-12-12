use rusqlite::Connection;
use serde_json::json;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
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

#[test]
fn busy_cli_reports_contention_and_mcp_retries_after_eof() {
    let p = Project::new("busy");
    let target = p.0.join("memory.git");
    assert!(Command::new("git")
        .args(["init", "--bare", "-q"])
        .arg(&target)
        .status()
        .unwrap()
        .success());
    let lock = fs::File::create(p.0.join("rem.sync.lock")).unwrap();
    lock.try_lock().unwrap();
    let busy = p.rem("sync").env("REM_REMOTE", &target).output().unwrap();
    assert!(!busy.status.success());
    assert!(String::from_utf8_lossy(&busy.stderr).contains("in progress"));

    let mut child = p
        .rem("mcp")
        .env("REM_REMOTE", &target)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let append = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": {"name": "memory_append", "arguments": {"content": "last decision"}}});
    writeln!(child.stdin.take().unwrap(), "{append}").unwrap();
    let mut reply = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut reply)
        .unwrap();
    let response: serde_json::Value = serde_json::from_str(&reply).unwrap();
    let payload: serde_json::Value =
        serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(payload["ok"], true);
    std::thread::sleep(Duration::from_millis(150));
    drop(lock);
    assert!(child.wait().unwrap().success());
    let db = Connection::open(p.0.join("rem.db")).unwrap();
    let published: i64 = db
        .query_row("SELECT export_seq FROM remote_state", [], |r| r.get(0))
        .unwrap();
    assert_eq!(published, 1);
}
