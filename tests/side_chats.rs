use rusqlite::Connection;
use serde_json::json;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;

fn sync(home: &Path, cmd: &str) -> Connection {
    sync_with_t3(home, Some(&home.join(".t3")), cmd)
}

fn sync_with_t3(home: &Path, t3: Option<&Path>, cmd: &str) -> Connection {
    let db = home.join("rem.db");
    let mut command = Command::new(env!("CARGO_BIN_EXE_rem"));
    command.env_remove("T3CODE_HOME");
    if let Some(dir) = t3 {
        command.env("T3CODE_HOME", dir);
    }
    let output = command
        .env("HOME", home)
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

    let id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
    setup_side_chat(&home, id);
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

fn setup_side_chat(home: &Path, id: &str) -> PathBuf {
    let t3 = home.join(".t3/userdata");
    fs::create_dir_all(&t3).unwrap();
    let project_str = fs::canonicalize(home.join("project"))
        .unwrap()
        .to_string_lossy()
        .to_string();
    let state = t3.join("statev2.sqlite");
    Connection::open(&state).unwrap().execute_batch(&format!(r#"
        CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
        CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
        CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
        CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
        INSERT INTO projection_projects VALUES ('proj', '{project_str}'), ('other', '/elsewhere');
        INSERT INTO orchestration_v2_projection_threads VALUES
            ('parent', 'proj', '{{}}'),
            ('side', 'other', '{{"lineage":{{"parentThreadId":"parent","sideChat":true}}}}');
        INSERT INTO orchestration_v2_projection_messages VALUES ('side', 'user', '1', '{{}}');
        INSERT INTO orchestration_v2_projection_provider_threads VALUES
            ('parent', '{{"nativeThreadRef":{{"nativeId":"one"}}}}'),
            ('side', '{{"nativeThreadRef":{{"nativeId":"{id}"}}}}');
    "#)).unwrap();
    state
}

fn read_session_contents(db: &Connection, sid: &str) -> Vec<String> {
    db.prepare("SELECT content FROM events WHERE session_id = ?1 ORDER BY seq")
        .unwrap()
        .query_map([sid], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[test]
fn adopted_codex_catches_up_after_missing_or_empty_t3() {
    for outage in ["missing", "empty"] {
        let home = std::env::temp_dir().join(format!("rem-{outage}-{}", std::process::id()));
        fs::create_dir_all(home.join("project")).unwrap();
        let state = setup_side_chat(&home, "two");
        rollout(&home, "one", "project", &[("user", "Parent")]);
        rollout(&home, "two", "elsewhere", &[("user", "Before")]);
        assert_eq!(read_session_contents(&sync(&home, "init"), "two"), ["Before"]);

        let backup = state.with_extension("bak");
        fs::rename(&state, &backup).unwrap();
        if outage == "empty" {
            fs::copy(&backup, &state).unwrap();
            Connection::open(&state).unwrap()
                .execute("DELETE FROM orchestration_v2_projection_provider_threads", []).unwrap();
        }
        rollout(&home, "two", "elsewhere", &[("assistant", "During"), ("user", "Still offline")]);
        rollout(&home, "three", "elsewhere", &[("user", "New session")]);
        let logs = home.join(".codex/sessions");
        fs::rename(logs.join("rollout-three.jsonl"), logs.join("custom.jsonl")).unwrap();
        let db = sync(&home, "sync");
        assert_eq!(read_session_contents(&db, "two"), ["Before"]);
        assert!(read_session_contents(&db, "three").is_empty());
        drop(db);

        fs::rename(backup, &state).unwrap();
        Connection::open(&state).unwrap().execute(
            r#"INSERT INTO orchestration_v2_projection_provider_threads VALUES
               ('side', '{"nativeThreadRef":{"nativeId":"three","strength":"strong"}}')"#, []
        ).unwrap();
        rollout(&home, "two", "elsewhere", &[("assistant", "After")]);
        let db = sync(&home, "sync");
        assert_eq!(read_session_contents(&db, "two"), ["Before", "During", "Still offline", "After"]);
        assert_eq!(read_session_contents(&db, "three"), ["New session"]);
        drop(db);
        fs::remove_dir_all(home).unwrap();
    }
}

#[test]
fn antigravity_honors_t3code_home() {
    let home = std::env::temp_dir().join(format!("rem-ag-t3home-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    let project = fs::canonicalize(home.join("project")).unwrap();
    let custom = home.join("custom-t3");
    let provider = "userdata/providers/antigravity/hash/antigravity-acp";
    for (id, dir) in [
        ("cli", home.join(".gemini/antigravity-cli")),
        ("default", home.join(".t3").join(provider)),
        ("custom", custom.join(provider)),
    ] {
        fs::create_dir_all(dir.join("conversations")).unwrap();
        let summaries = Connection::open(dir.join("conversation_summaries.db")).unwrap();
        summaries.execute_batch("CREATE TABLE conversation_summaries (conversation_id, title, workspace_uris)").unwrap();
        let uris = json!([format!("file://{}", project.display())]).to_string();
        summaries.execute("INSERT INTO conversation_summaries VALUES (?1, '', ?2)", [id, &uris]).unwrap();
        let conv = Connection::open(dir.join("conversations").join(format!("{id}.db"))).unwrap();
        // User step, protobuf field 19.2 contains "ok".
        conv.execute_batch("CREATE TABLE steps (idx, step_type, status, step_payload);
                            INSERT INTO steps VALUES (0, 14, 3, X'9A010412026F6B');").unwrap();
    }
    for t3 in [Some(custom.as_path()), Some(Path::new("   ")), None] {
        let db = sync_with_t3(&home, t3, "init");
        let custom_selected = t3 == Some(custom.as_path());
        assert_eq!(read_session_contents(&db, "cli"), ["ok"]);
        assert_eq!(read_session_contents(&db, "default").is_empty(), custom_selected);
        assert_eq!(read_session_contents(&db, "custom").is_empty(), !custom_selected);
        drop(db);
        fs::remove_file(home.join("rem.db")).unwrap();
    }
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn replacement_aligned_at_the_old_newline_starts_at_zero() {
    let home = std::env::temp_dir().join(format!("rem-replace-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    rollout(&home, "old", "project", &[("user", "alpha")]);
    drop(sync(&home, "init"));
    let logs = home.join(".codex/sessions");
    let path = logs.join("rollout-old.jsonl");
    let off = fs::metadata(&path).unwrap().len() as usize;
    rollout(&home, "new", "project", &[("user", "bravo"), ("user", "charlie")]);
    fs::rename(logs.join("rollout-new.jsonl"), &path).unwrap();
    assert_eq!(fs::read(&path).unwrap()[off - 1], b'\n');
    let db = sync(&home, "sync");
    assert_eq!(read_session_contents(&db, "new"), ["bravo", "charlie"]);
    assert_eq!(read_session_contents(&db, "old"), ["alpha"]);
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn cold_append_preserves_v3_schema_and_events() {
    let home = std::env::temp_dir().join(format!("rem-v3-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    rollout(&home, "old", "project", &[("user", "Before")]);
    let db = sync(&home, "init");
    let snapshot = |db: &Connection| {
        let number = |sql: &str| db.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
        assert_eq!(number("PRAGMA user_version"), 3);
        assert_eq!(number("SELECT count(*) FROM pragma_table_info('ingest_cursors')"), 4);
        (number("PRAGMA schema_version"), number("SELECT id FROM events WHERE seq = 0"))
    };
    let original = snapshot(&db);
    drop(db);
    rollout(&home, "old", "project", &[("assistant", "After")]);
    let db = sync(&home, "sync");
    assert_eq!(snapshot(&db), original);
    assert_eq!(read_session_contents(&db, "old"), ["Before", "After"]);
    // INSERT OR IGNORE consumes an autoincrement ID on replay. A cache hit skips the old turn.
    assert_eq!(db.query_row("SELECT max(id) FROM events", [], |r| r.get::<_, i64>(0)).unwrap(), original.1 + 1);
    drop(db);

    let cache = home.join("rem.db.hints");
    fs::remove_file(&cache).unwrap();
    rollout(&home, "old", "project", &[("user", "Missing")]);
    drop(sync(&home, "sync"));
    fs::write(&cache, "unrelated file").unwrap();
    rollout(&home, "old", "project", &[("user", "Unavailable")]);
    let db = sync(&home, "sync");
    assert_eq!(fs::read_to_string(cache).unwrap(), "unrelated file");
    assert_eq!(snapshot(&db), original);
    assert_eq!(read_session_contents(&db, "old"), ["Before", "After", "Missing", "Unavailable"]);
    drop(db);
    fs::remove_dir_all(home).unwrap();
}
