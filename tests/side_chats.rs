use rusqlite::Connection;
use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::Command;

fn sync(home: &Path, cmd: &str) -> Connection {
    let db = home.join("rem.db");
    let output = Command::new(env!("CARGO_BIN_EXE_rem"))
        .env("HOME", home)
        .env("T3CODE_HOME", home.join(".t3"))
        .env("REM_DB_PATH", &db)
        .arg(cmd)
        .arg(home.join("project"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    Connection::open(db).unwrap()
}

fn rollout(home: &Path, id: &str, folder: &str, turns: &[(&str, &str)]) {
    let dir = home.join(".codex/sessions");
    fs::create_dir_all(&dir).unwrap();
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(format!("rollout-{id}.jsonl")))
        .unwrap();
    if log.metadata().unwrap().len() == 0 {
        let meta = json!({"type":"session_meta","payload":{"id":id,"cwd":home.join(folder)}});
        writeln!(log, "{meta}").unwrap();
    }
    for &(role, text) in turns {
        let kind = if role == "user" {
            "input_text"
        } else {
            "output_text"
        };
        let item = json!({"type":"response_item","payload":{"type":"message","role":role,
            "content":[{"type":kind,"text":text}]}});
        writeln!(log, "{item}").unwrap();
    }
}

const HEADER: &str = "Context handoff (full_thread_summary):\nProvider context handoff. Thread: parent. Covered app runs: 1-2.";

#[test]
fn codex_keeps_handoff_id_across_syncs_and_skips_only_replay_items() {
    let home = std::env::temp_dir().join(format!("rem-handoff-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    rollout(&home, "one", "project", &[("user", HEADER)]);
    drop(sync(&home, "init"));

    let prompt = "[Historical data] Compare 2023 and 2024";
    let reply = "[Historical context] Here is a summary";
    rollout(&home, "one", "project", &[
        ("user", "[Historical user; user_message; thread=parent; run=r; item=1; provider-thread=p; status=completed]\nOld question"),
        ("assistant", "[Historical assistant; assistant_message; thread=parent; run=r; item=2; provider-thread=p; status=completed]\nOld answer"),
        ("user", prompt),
        ("assistant", reply),
    ]);
    let db = sync(&home, "sync");
    let events = db
        .prepare("SELECT content FROM events ORDER BY seq")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(events, [prompt, reply]);
    let (thread, title): (String, String) = db
        .query_row("SELECT thread_id, title FROM sessions", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(thread, "parent");
    assert_eq!(title, prompt);
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn adopts_a_new_side_chat_while_the_parent_is_idle() {
    let home = std::env::temp_dir().join(format!("rem-idle-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    rollout(&home, "one", "project", &[("user", "Main question")]);
    drop(sync(&home, "init"));

    let t3 = home.join(".t3/userdata");
    fs::create_dir_all(&t3).unwrap();
    let id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
    Connection::open(t3.join("statev2.sqlite")).unwrap().execute_batch(&format!(r#"
        CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
        CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
        CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
        CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
        INSERT INTO projection_projects VALUES ('other', '/elsewhere');
        INSERT INTO orchestration_v2_projection_threads VALUES
            ('side', 'other', '{{"lineage":{{"parentThreadId":"parent","sideChat":true}}}}');
        INSERT INTO orchestration_v2_projection_messages VALUES ('side', 'user', '1', '{{}}');
        INSERT INTO orchestration_v2_projection_provider_threads VALUES
            ('parent', '{{"nativeThreadRef":{{"nativeId":"one"}}}}'),
            ('side', '{{"nativeThreadRef":{{"nativeId":"{id}"}}}}');
    "#)).unwrap();
    rollout(
        &home,
        id,
        "elsewhere",
        &[
            ("user", HEADER),
            (
                "user",
                "You are in a side chat beside the main thread.\n\nUser message:\nSide question",
            ),
        ],
    );
    let db = sync(&home, "sync");
    let (thread, title): (String, String) = db
        .query_row(
            "SELECT thread_id, title FROM sessions WHERE session_id = ?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(thread, "side");
    assert_eq!(title, "Side question");
    drop(db);
    fs::remove_dir_all(home).unwrap();
}
