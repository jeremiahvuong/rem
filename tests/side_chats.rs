use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn rem(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rem"));
    cmd.env("HOME", home)
        .env("T3CODE_HOME", home.join(".t3"))
        .env("REM_DB_PATH", home.join("rem.db"))
        .env_remove("REM_REMOTE")
        .env_remove("T3CODE_THREAD_ID")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env("REM_PROJECT_DIR", home.join("project"));
    cmd
}

fn sync(home: &Path, cmd: &str) -> Connection {
    sync_with_t3(home, Some(&home.join(".t3")), cmd)
}

fn sync_with_t3(home: &Path, t3: Option<&Path>, cmd: &str) -> Connection {
    let mut command = rem(home);
    command.env_remove("T3CODE_HOME");
    if let Some(dir) = t3 {
        command.env("T3CODE_HOME", dir);
    }
    let output = command.arg(cmd).arg(home.join("project")).output().unwrap();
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
    read_session_contents(db, "one")
}

#[test]
fn first_and_second_replay_match_raw_legacy_tool_fields_without_hints() {
    let home = std::env::temp_dir().join(format!("rem-raw-tools-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    let db = sync(&home, "init");
    rollout(&home, "one", "project", &[]);
    let log = home.join(".codex/sessions/rollout-one.jsonl");
    let mut file = OpenOptions::new().append(true).open(&log).unwrap();
    let raw = "sk-proj-1234567890abcdef1234567890";
    let clean = "sk-proj-[REDACTED]";
    let write_call = |f: &mut fs::File, name: &str, path: &str| {
        let args = json!({"path":path}).to_string();
        writeln!(
            f,
            "{}",
            json!({"type":"response_item","payload":{
            "type":"function_call","name":name,"arguments":args}})
        )
        .unwrap();
        format!("{name}: {args}").replace(raw, clean)
    };
    // Before v7 the content was sanitized, but tool names and paths could be raw.
    db.execute_batch(
        "DROP TABLE legacy_cursors;
         PRAGMA user_version = 3;
         INSERT INTO sessions(session_id, agent, started_at, updated_at) VALUES ('one', 'codex', 1, 3);",
    ).unwrap();
    let mut starts = Vec::new();
    for (seq, (name, path)) in [("read", "src"), ("read", raw), (raw, "src")]
        .into_iter()
        .enumerate()
    {
        starts.push(file.metadata().unwrap().len());
        let text = write_call(&mut file, name, path);
        db.execute(
            "INSERT INTO events(session_id,seq,ts,role,tool_name,content,files_touched)
             VALUES ('one',?1,?1+10,'tool_call',?2,?3,?4)",
            rusqlite::params![seq, name, text, path],
        )
        .unwrap();
    }
    db.execute(
        "INSERT INTO ingest_cursors VALUES (?1, ?2, 0, 3)",
        rusqlite::params![log.to_str().unwrap(), file.metadata().unwrap().len()],
    )
    .unwrap();
    let hints = home.join("rem.db.hints");
    let history =
        || {
            db.query_row(
        "SELECT group_concat(id || ':' || ts || ':' || tool_name || ':' || files_touched, '|')
         FROM (SELECT * FROM events WHERE seq < 3 ORDER BY seq)", [], |r| r.get::<_, String>(0),
    ).unwrap()
        };
    let before = history();
    for _ in 0..2 {
        // Changing mtime must not turn a fallback timestamp into a distinct call.
        writeln!(file, "{{}}").unwrap();
        assert!(!hints.exists());
        drop(sync(&home, "sync"));
        assert_eq!(contents(&db).len(), 3);
        assert_eq!(history(), before);
        let actual = db
            .prepare("SELECT position FROM transcript_events ORDER BY ordinal")
            .unwrap()
            .query_map([], |r| r.get::<_, u64>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(actual, starts);
        fs::remove_file(&hints).unwrap();
    }
    write_call(&mut file, raw, raw);
    drop(sync(&home, "sync"));
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db).len(), 4);
    assert_eq!(history(), before);
    assert!(db
        .prepare("SELECT 1 FROM events WHERE seq=3 AND tool_name=?1 AND files_touched=?1")
        .unwrap()
        .exists([clean])
        .unwrap());
    drop(db);
    fs::remove_dir_all(home).unwrap();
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
         DROP TABLE legacy_cursors; PRAGMA user_version=3;",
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
fn v6_cursors_are_snapshotted_once() {
    let home = std::env::temp_dir().join(format!("rem-schema-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    let db = sync(&home, "init");
    db.execute_batch(
        "PRAGMA user_version = 6;
         DROP TABLE legacy_cursors;
         DROP TABLE transcript_events;
         DROP TABLE transcript_files;
         DROP TABLE manual_links;
         UPDATE remote_state SET replica_id='0123456789abcdef', legacy_suffix='aaaaaaaa',
            export_seq=42, last_exported_id=17, published_oid='oid', last_error='transient';
         INSERT INTO adopted_threads VALUES ('local','/here',0),('peer','/there',1);
         INSERT INTO ingest_cursors VALUES ('empty', 10, 1, -1), ('skipped', 10, 1, 0);",
    )
    .unwrap();
    let scalar = |sql| db.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
    let query = call(
        &home,
        "one",
        "memory_query",
        json!({"sql":"SELECT count(*) FROM events", "sync":true}),
    );
    assert_eq!(query["row_count"], 1);
    assert_eq!(scalar("PRAGMA user_version"), 6);
    assert_eq!(
        scalar("SELECT count(*) FROM sqlite_master WHERE name='transcript_files'"),
        0
    );
    let note = call(&home, "one", "memory_append", json!({"content":"early"}));
    assert_eq!(note["session_id"], "rem~s~one");
    db.execute("DELETE FROM ingest_cursors", []).unwrap();
    rollout(&home, "one", "project", &[("user", "first")]);
    drop(sync(&home, "sync"));
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["first"]);
    assert_eq!(scalar("PRAGMA user_version"), 7);
    assert_eq!(
        scalar(
            "SELECT count(*) FROM remote_state WHERE replica_id='0123456789abcdef'
        AND legacy_suffix='aaaaaaaa' AND export_seq=42 AND last_exported_id=17
        AND published_oid='oid' AND last_error='transient'"
        ),
        1
    );
    assert_eq!(
        scalar("SELECT count(*) FROM adopted_threads WHERE is_remote=(thread_id='peer')"),
        2
    );
    assert_eq!(
        scalar("SELECT count(*) FROM legacy_cursors WHERE next_seq = 0"),
        2
    );
    assert_eq!(scalar("SELECT count(*) FROM legacy_cursors"), 2);
    assert_eq!(
        scalar("SELECT value LIKE 'dir:%/project' FROM db_meta WHERE key = 'owner'"),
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
         DROP TABLE legacy_cursors; PRAGMA user_version=3;",
    )
    .unwrap();
    rollout_file(&home, "b", "one", "project", &[("user", "ok")]);
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["x", "ok", "z", "ok"]);

    // A brand new file cannot claim a's unbound first turn either.
    rollout_file(&home, "c", "one", "project", &[("user", "x")]);
    drop(sync(&home, "sync"));
    assert_eq!(contents(&db), ["x", "ok", "z", "ok", "x"]);
    for _ in 0..2 {
        db.execute("DELETE FROM ingest_cursors", []).unwrap();
        drop(sync(&home, "sync"));
        assert_eq!(contents(&db), ["x", "ok", "z", "ok", "x"]);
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

    let id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
    let note = call(
        &home,
        id,
        "memory_append",
        json!({"content":"early side note"}),
    );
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
        assert_eq!(
            read_session_contents(&sync(&home, "init"), "two"),
            ["Before"]
        );

        let backup = state.with_extension("bak");
        fs::rename(&state, &backup).unwrap();
        if outage == "empty" {
            fs::copy(&backup, &state).unwrap();
            Connection::open(&state)
                .unwrap()
                .execute(
                    "DELETE FROM orchestration_v2_projection_provider_threads",
                    [],
                )
                .unwrap();
        }
        rollout(
            &home,
            "two",
            "elsewhere",
            &[("assistant", "During"), ("user", "Still offline")],
        );
        rollout(&home, "three", "elsewhere", &[("user", "New session")]);
        let logs = home.join(".codex/sessions");
        fs::rename(logs.join("rollout-three.jsonl"), logs.join("custom.jsonl")).unwrap();
        let db = sync(&home, "sync");
        assert_eq!(read_session_contents(&db, "two"), ["Before"]);
        assert!(read_session_contents(&db, "three").is_empty());
        drop(db);

        fs::rename(backup, &state).unwrap();
        Connection::open(&state)
            .unwrap()
            .execute(
                r#"INSERT INTO orchestration_v2_projection_provider_threads VALUES
               ('side', '{"nativeThreadRef":{"nativeId":"three","strength":"strong"}}')"#,
                [],
            )
            .unwrap();
        rollout(&home, "two", "elsewhere", &[("assistant", "After")]);
        let db = sync(&home, "sync");
        assert_eq!(
            read_session_contents(&db, "two"),
            ["Before", "During", "Still offline", "After"]
        );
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
        summaries
            .execute_batch(
                "CREATE TABLE conversation_summaries (conversation_id, title, workspace_uris)",
            )
            .unwrap();
        let uris = json!([format!("file://{}", project.display())]).to_string();
        summaries
            .execute(
                "INSERT INTO conversation_summaries VALUES (?1, '', ?2)",
                [id, &uris],
            )
            .unwrap();
        let conv = Connection::open(dir.join("conversations").join(format!("{id}.db"))).unwrap();
        // User step, protobuf field 19.2 contains "ok".
        conv.execute_batch(
            "CREATE TABLE steps (idx, step_type, status, step_payload);
                            INSERT INTO steps VALUES (0, 14, 3, X'9A010412026F6B');",
        )
        .unwrap();
    }
    for t3 in [Some(custom.as_path()), Some(Path::new("   ")), None] {
        let db = sync_with_t3(&home, t3, "init");
        let custom_selected = t3 == Some(custom.as_path());
        assert_eq!(read_session_contents(&db, "cli"), ["ok"]);
        assert_eq!(
            read_session_contents(&db, "default").is_empty(),
            custom_selected
        );
        assert_eq!(
            read_session_contents(&db, "custom").is_empty(),
            !custom_selected
        );
        drop(db);
        fs::remove_file(home.join("rem.db")).unwrap();
    }
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn replay_survives_shifted_ordinals_and_byte_offsets() {
    let turn = |text, sec| {
        format!(
            "{}\n",
            json!({
                "type":"response_item","timestamp":format!("2026-12-05T10:00:0{sec}Z"),
                "payload":{"type":"message","role":"user","content":[{"type":"input_text","text":text}]}
            })
        )
    };
    let a = turn("A", 1);
    let ignored = json!({"type":"event_msg","payload":{"type":"task_started"}}).to_string();
    let skip = format!("{ignored:width$}\n", width = a.len() - 1);
    assert_eq!(a.len(), skip.len());
    let tail = turn("B", 2) + &turn("C", 3);
    let cases = [
        ("skip", a.as_str(), skip.as_str(), "ABCD"),
        ("restore", &skip, &a, "BCAD"),
        ("drop", &a, "", "ABCD"),
    ];
    for (id, before, after, expected) in cases {
        for version in [6, 7] {
            let home = std::env::temp_dir()
                .join(format!("rem-shift-{id}-{version}-{}", std::process::id()));
            fs::create_dir_all(home.join("project")).unwrap();
            let logs = home.join(".codex/sessions");
            fs::create_dir_all(&logs).unwrap();
            let path = logs.join("rollout.jsonl");
            let meta =
                json!({"type":"session_meta","payload":{"id":id,"cwd":home.join("project")}});
            fs::write(&path, format!("{meta}\n{before}{tail}")).unwrap();
            let linked = logs.join("rollout-linked.jsonl");
            if version == 6 {
                let turns = [("user", "X"), ("user", "Y"), ("user", "Z")];
                rollout(&home, "two", "project", &turns);
                rollout(&home, "linked", "project", &turns);
                let root = home.join("project").canonicalize().unwrap();
                let encoded = root
                    .to_string_lossy()
                    .replace(|c: char| !c.is_ascii_alphanumeric(), "-");
                let dir = home.join(".claude/projects").join(encoded);
                fs::create_dir_all(&dir).unwrap();
                let mut file = fs::File::create(dir.join("claude.jsonl")).unwrap();
                for (_, text) in turns {
                    writeln!(
                        file,
                        "{}",
                        json!({"type":"user","cwd":root,
                        "message":{"role":"user","content":text}})
                    )
                    .unwrap();
                }
            }
            // Dropping A and adding D leaves the length unchanged.
            fs::File::open(&path)
                .unwrap()
                .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1))
                .unwrap();
            let db = sync(&home, "init");
            let hints = home.join("rem.db.hints");
            if version == 6 {
                assert_eq!(read_session_contents(&db, "claude"), ["X", "Y", "Z"]);
                db.execute_batch(
                    "DROP TABLE transcript_events; DROP TABLE transcript_files;
                    DROP TABLE legacy_cursors; PRAGMA user_version=6;",
                )
                .unwrap();
                fs::remove_file(&hints).unwrap();
                // Neither the migration nor an unchanged sync creates source links.
                for _ in 0..2 {
                    drop(sync(&home, "sync"));
                    assert!(!db
                        .prepare("SELECT 1 FROM transcript_events")
                        .unwrap()
                        .exists([])
                        .unwrap());
                }
                // Attributed slots stay resolved even when this file disappears.
                writeln!(
                    OpenOptions::new().append(true).open(&linked).unwrap(),
                    "{{}}"
                )
                .unwrap();
                drop(sync(&home, "sync"));
                fs::remove_file(linked).unwrap();
            }
            let tmp = logs.join("replacement");
            fs::write(&tmp, format!("{meta}\n{after}{tail}{}", turn("D", 4))).unwrap();
            fs::rename(tmp, &path).unwrap();
            for pass in 0..2 {
                if pass == 1 {
                    db.execute(
                        "UPDATE ingest_cursors SET mtime_ms=0 WHERE file_path=?1",
                        [path.to_str().unwrap()],
                    )
                    .unwrap();
                    fs::remove_file(&hints).unwrap();
                }
                drop(sync(&home, "sync"));
                assert_eq!(
                    read_session_contents(&db, id).concat(),
                    expected,
                    "{id} v{version}"
                );
            }
            drop(db);
            fs::remove_dir_all(home).unwrap();
        }
    }
}

#[test]
fn shifted_legacy_turn_cannot_borrow_from_another_file_in_the_same_session() {
    let home = std::env::temp_dir().join(format!("rem-shared-shift-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    let logs = home.join(".codex/sessions");
    let item = json!({"type":"response_item","timestamp":"2026-12-05T10:00:02Z",
        "payload":{"type":"message","role":"user","content":"B"}});
    rollout_file(&home, "a", "one", "project", &[("user", "A")]);
    writeln!(
        OpenOptions::new()
            .append(true)
            .open(logs.join("rollout-a.jsonl"))
            .unwrap(),
        "{item}"
    )
    .unwrap();
    let db = sync(&home, "init");
    // The old writer advanced b's cursor despite collisions at both ordinals.
    rollout_file(&home, "b", "one", "project", &[]);
    let b = logs.join("rollout-b.jsonl");
    db.execute(
        "INSERT INTO ingest_cursors VALUES (?1, 1, 0, 2)",
        [b.to_str().unwrap()],
    )
    .unwrap();
    db.execute_batch(
        "DROP TABLE transcript_events; DROP TABLE transcript_files;
        DROP TABLE legacy_cursors; PRAGMA user_version=6;",
    )
    .unwrap();
    writeln!(OpenOptions::new().append(true).open(&b).unwrap(), "{item}").unwrap();
    for _ in 0..2 {
        drop(sync(&home, "sync"));
        assert_eq!(contents(&db), ["A", "B", "B"]);
        db.execute("UPDATE ingest_cursors SET mtime_ms=0", [])
            .unwrap();
    }
    drop(db);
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
    rollout(
        &home,
        "new",
        "project",
        &[("user", "bravo"), ("user", "charlie")],
    );
    fs::rename(logs.join("rollout-new.jsonl"), &path).unwrap();
    assert_eq!(fs::read(&path).unwrap()[off - 1], b'\n');
    let db = sync(&home, "sync");
    assert_eq!(read_session_contents(&db, "new"), ["bravo", "charlie"]);
    assert_eq!(read_session_contents(&db, "old"), ["alpha"]);
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn cold_append_preserves_cursor_layout_and_events() {
    let home = std::env::temp_dir().join(format!("rem-v3-{}", std::process::id()));
    fs::create_dir_all(home.join("project")).unwrap();
    rollout(&home, "old", "project", &[("user", "Before")]);
    let db = sync(&home, "init");
    let snapshot = |db: &Connection| {
        let number = |sql: &str| db.query_row(sql, [], |r| r.get::<_, i64>(0)).unwrap();
        assert_eq!(number("PRAGMA user_version"), 7);
        assert_eq!(
            number("SELECT count(*) FROM pragma_table_info('ingest_cursors')"),
            4
        );
        (
            number("PRAGMA schema_version"),
            number("SELECT id FROM events WHERE seq = 0"),
        )
    };
    let original = snapshot(&db);
    drop(db);
    rollout(&home, "old", "project", &[("assistant", "After")]);
    let db = sync(&home, "sync");
    assert_eq!(snapshot(&db), original);
    assert_eq!(read_session_contents(&db, "old"), ["Before", "After"]);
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
    assert_eq!(
        read_session_contents(&db, "old"),
        ["Before", "After", "Missing", "Unavailable"]
    );
    drop(db);
    fs::remove_dir_all(home).unwrap();
}
