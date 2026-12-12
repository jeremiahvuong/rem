use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};

fn rem(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rem"));
    cmd.env("HOME", home)
        .env("T3CODE_HOME", home.join(".t3"))
        .env("REM_DB_PATH", home.join("rem.db"))
        .env("REM_PROJECT_DIR", home.join("project"));
    cmd
}

fn sync(home: &Path, cmd: &str) -> Connection {
    let output = rem(home)
        .arg(cmd)
        .arg(home.join("project"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    Connection::open(home.join("rem.db")).unwrap()
}

fn call(home: &Path, caller: &str, name: &str, args: Value) -> Value {
    let mut child = rem(home)
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let req = json!({"jsonrpc":"2.0", "id":1, "method":"tools/call",
        "params":{"name":name, "_meta":{"threadId":caller}, "arguments":args}});
    writeln!(child.stdin.take().unwrap(), "{req}").unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let response: Value = serde_json::from_slice(&output.stdout).unwrap();
    serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

fn rollout(home: &Path, id: &str, folder: &str, turns: &[(&str, &str)]) {
    rollout_file(home, id, id, folder, turns)
}

fn rollout_file(home: &Path, file: &str, id: &str, folder: &str, turns: &[(&str, &str)]) {
    let dir = home.join(".codex/sessions");
    fs::create_dir_all(&dir).unwrap();
    let mut log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(format!("rollout-{file}.jsonl")))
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

fn contents(db: &Connection) -> Vec<String> {
    db.prepare("SELECT content FROM events WHERE session_id = 'one' ORDER BY seq")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn replay_recovers_a_previously_skipped_turn_without_duplicating_the_next_one() {
    let home = std::env::temp_dir().join(format!("rem-gap-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    let db = sync(&home, "init");
    // Version 3 skipped B at seq 1 and wrote C at its original position.
    db.execute_batch(
        "INSERT INTO sessions(session_id, agent, started_at, updated_at) VALUES ('one', 'codex', 1, 3);
         INSERT INTO events(session_id, seq, ts, role, content) VALUES
            ('one', 0, 1, 'user', 'A'), ('one', 1, 2, 'note', 'note'), ('one', 2, 3, 'user', 'C');
         DROP TABLE legacy_cursors;",
    ).unwrap();
    rollout(
        &home,
        "one",
        "project",
        &[("user", "A"), ("user", "B"), ("user", "C")],
    );
    for _ in 0..2 {
        db.execute("DELETE FROM ingest_cursors", []).unwrap();
        drop(sync(&home, "sync"));
        assert_eq!(contents(&db), ["A", "note", "C", "B"]);
    }
    rollout(&home, "one", "project", &[("user", "D")]);
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["A", "note", "C", "B", "D"]);
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn higher_schema_version_without_transcript_tables_upgrades_once() {
    let home = std::env::temp_dir().join(format!("rem-schema-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    let db = Connection::open(home.join("rem.db")).unwrap();
    db.execute_batch(
        "PRAGMA user_version = 6;
         CREATE TABLE db_meta(key TEXT PRIMARY KEY, value TEXT);
         INSERT INTO db_meta VALUES ('owner', 'project');
         CREATE TABLE ingest_cursors(file_path TEXT PRIMARY KEY, byte_offset INTEGER,
                                    mtime_ms INTEGER, next_seq INTEGER);
         INSERT INTO ingest_cursors VALUES ('empty', 10, 1, -1), ('skipped', 10, 1, 0);",
    )
    .unwrap();
    drop(sync(&home, "init"));
    let note = call(&home, "one", "memory_append", json!({"content":"early"}));
    assert_eq!(note["session_id"], "rem~s~one");
    db.execute("DELETE FROM ingest_cursors", []).unwrap();
    rollout(&home, "one", "project", &[("user", "first")]);
    drop(sync(&home, "sync"));
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["first"]);
    let scalar = |sql| db.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
    assert_eq!(scalar("PRAGMA user_version"), 6);
    assert_eq!(
        scalar("SELECT count(*) FROM legacy_cursors WHERE next_seq = 0"),
        2
    );
    assert_eq!(scalar("SELECT count(*) FROM legacy_cursors"), 2);
    assert_eq!(
        scalar("SELECT value = 'project' FROM db_meta WHERE key = 'owner'"),
        1
    );
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn upgrade_does_not_claim_another_files_turn_for_a_new_message() {
    let home = std::env::temp_dir().join(format!("rem-overlap-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    rollout_file(
        &home,
        "a",
        "one",
        "project",
        &[("user", "x"), ("user", "ok")],
    );
    let db = sync(&home, "init");
    // V3 advanced b's cursor past z despite the collision with a's first turn.
    rollout_file(&home, "b", "one", "project", &[("user", "z")]);
    let b = home.join(".codex/sessions/rollout-b.jsonl");
    db.execute(
        "INSERT INTO ingest_cursors VALUES (?1, ?2, 0, 1)",
        rusqlite::params![b.to_str().unwrap(), b.metadata().unwrap().len()],
    )
    .unwrap();
    db.execute_batch(
        "DROP TABLE transcript_events;
         DROP TABLE transcript_files;
         DROP TABLE legacy_cursors;",
    )
    .unwrap();
    rollout_file(&home, "b", "one", "project", &[("user", "ok")]);
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["x", "ok", "ok"]);

    // A brand new file cannot claim a's unbound first turn either.
    rollout_file(&home, "c", "one", "project", &[("user", "x")]);
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["x", "ok", "ok", "x"]);
    for _ in 0..2 {
        db.execute("DELETE FROM ingest_cursors", []).unwrap();
        drop(sync(&home, "sync"));
        assert_eq!(contents(&db), ["x", "ok", "ok", "x", "z"]);
    }
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn interleaved_files_share_a_session_without_sharing_event_positions() {
    let home = std::env::temp_dir().join(format!("rem-shared-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    let db = sync(&home, "init");
    for (file, text) in [("a", "first"), ("b", "resumed"), ("a", "yes"), ("b", "yes")] {
        rollout_file(&home, file, "one", "project", &[("user", text)]);
        drop(sync(&home, "sync"));
    }
    assert_eq!(contents(&db), ["first", "resumed", "yes", "yes"]);
    db.execute("DELETE FROM ingest_cursors", []).unwrap();
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["first", "resumed", "yes", "yes"]);
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn late_t3_correction_moves_inherited_notes_and_preserves_explicit_owners() {
    let home = std::env::temp_dir().join(format!("rem-late-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    drop(sync(&home, "init"));
    call(&home, "one", "memory_append", json!({"content":"early"}));
    for id in ["one", "two", "pinned"] {
        rollout(&home, id, "project", &[("user", HEADER)]);
    }
    drop(sync(&home, "sync"));
    let inferred = call(&home, "two", "memory_append", json!({"content":"inferred"}));
    assert_eq!(inferred["thread_id"], "parent");
    call(
        &home,
        "pinned",
        "memory_append",
        json!({
            "session_id":"pinned","thread_id":"parent","content":"pinned"
        }),
    );

    let t3 = home.join(".t3/userdata");
    fs::create_dir_all(&t3).unwrap();
    let state = Connection::open(t3.join("statev2.sqlite")).unwrap();
    state.execute_batch(r#"
        CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
        INSERT INTO orchestration_v2_projection_provider_threads VALUES
            ('side', '{"nativeThreadRef":{"nativeId":"one"}}'),
            ('side', '{"nativeThreadRef":{"nativeId":"two"}}'),
            ('side', '{"nativeThreadRef":{"nativeId":"pinned"}}');
    "#).unwrap();
    drop(state);
    drop(sync(&home, "sync"));
    let later = call(&home, "one", "memory_append", json!({"content":"later"}));
    assert_eq!(later["thread_id"], "side");
    let read = |thread: &str| {
        let page = call(
            &home,
            "one",
            "memory_read",
            json!({"thread_id":thread, "roles":["handoff"]}),
        );
        let mut notes: Vec<_> = page["events"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["content"].as_str().unwrap().to_owned())
            .collect();
        notes.sort();
        notes
    };
    assert_eq!(read("side"), ["early", "inferred", "later"]);
    assert_eq!(read("parent"), ["pinned"]);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn first_thread_read_includes_notes_written_before_sync() {
    let home = std::env::temp_dir().join(format!("rem-early-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    drop(sync(&home, "init"));
    let sid = "early:%3A~";
    let note = call(
        &home,
        sid,
        "memory_append",
        json!({"content":"before sync"}),
    );
    assert!(note.get("thread_id").is_none());
    rollout(
        &home,
        sid,
        "project",
        &[("user", HEADER), ("user", "prompt")],
    );
    let page = call(
        &home,
        sid,
        "memory_read",
        json!({"thread_id":"parent","roles":["handoff"]}),
    );
    assert_eq!(page["events"][0]["content"], "before sync");
    assert_eq!(page["events"][0]["session_id"], note["session_id"]);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn upgrade_keeps_legacy_notes_and_the_next_provider_turns_on_replay() {
    let home = std::env::temp_dir().join(format!("rem-upgrade-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    rollout(&home, "one", "project", &[("user", "first")]);
    let db = sync(&home, "init");
    // Old memory_append used the provider's next slots without moving its file cursor.
    db.execute_batch(
        "INSERT INTO events (session_id, seq, ts, role, content) VALUES
            ('one', 1, 1, 'note', 'old note'),
            ('one', 2, 2, 'handoff', 'old handoff'),
            ('one', 3, 3, 'decision', 'old decision');",
    )
    .unwrap();
    rollout(&home, "one", "project", &[("assistant", "second")]);
    drop(sync(&home, "sync"));
    let next_seq = || {
        db.query_row("SELECT next_seq FROM ingest_cursors", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    // The cursor counts file events, independently of session-wide sequence numbers.
    assert_eq!(next_seq(), 2);
    rollout(&home, "one", "project", &[("user", "third")]);
    drop(sync(&home, "sync"));
    assert_eq!(next_seq(), 3);

    db.execute("DELETE FROM ingest_cursors", []).unwrap();
    drop(sync(&home, "sync"));
    assert_eq!(next_seq(), 3);
    assert_eq!(
        contents(&db),
        [
            "first",
            "old note",
            "old handoff",
            "old decision",
            "second",
            "third"
        ]
    );
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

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
    let note = call(
        &home,
        id,
        "memory_append",
        json!({"content":"early side note"}),
    );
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
    // Use T3's final thread, even when the handoff named the parent.
    let owner: String = db
        .query_row(
            "SELECT thread_id FROM sessions WHERE session_id = ?1",
            [note["session_id"].as_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(owner, "side");
    drop(db);
    fs::remove_dir_all(home).unwrap();
}
