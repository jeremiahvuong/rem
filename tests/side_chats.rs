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
    let project_str = fs::canonicalize(home.join("project"))
        .unwrap()
        .to_string_lossy()
        .to_string();
    let id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
    Connection::open(t3.join("statev2.sqlite")).unwrap().execute_batch(&format!(r#"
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

fn sync_with_t3(home: &Path, t3_home: Option<&str>, cmd: &str) -> Connection {
    let db = home.join("rem.db");
    let mut command = Command::new(env!("CARGO_BIN_EXE_rem"));
    command
        .env("HOME", home)
        .env("REM_DB_PATH", &db)
        .arg(cmd)
        .arg(home.join("project"));
    match t3_home {
        Some(v) => {
            command.env("T3CODE_HOME", v);
        }
        None => {
            command.env_remove("T3CODE_HOME");
        }
    }
    let output = command.output().unwrap();
    assert!(output.status.success(), "{output:?}");
    Connection::open(db).unwrap()
}

fn setup_adopted_codex_fixture(tag: &str, side_id: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    let home = std::env::temp_dir().join(format!("rem-{tag}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&home);
    fs::create_dir_all(home.join("project")).unwrap();
    fs::create_dir_all(home.join("elsewhere")).unwrap();
    let project_str = fs::canonicalize(home.join("project"))
        .unwrap()
        .to_string_lossy()
        .to_string();
    let elsewhere_str = fs::canonicalize(home.join("elsewhere"))
        .unwrap()
        .to_string_lossy()
        .to_string();

    rollout(&home, "parent-s", "project", &[("user", "Main start")]);
    rollout(
        &home,
        side_id,
        "elsewhere",
        &[("user", "Turn 1"), ("assistant", "Turn 2")],
    );

    let t3_dir = home.join(".t3/userdata");
    fs::create_dir_all(&t3_dir).unwrap();
    let state = t3_dir.join("statev2.sqlite");
    Connection::open(&state)
        .unwrap()
        .execute_batch(&format!(
            r#"
            CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
            CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
            CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
            CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
            INSERT INTO projection_projects VALUES ('proj', '{project_str}'), ('other', '{elsewhere_str}');
            INSERT INTO orchestration_v2_projection_threads VALUES
                ('parent', 'proj', '{{}}'),
                ('side', 'other', '{{}}');
            INSERT INTO orchestration_v2_projection_messages VALUES
                ('side', 'user', '1', '{{"senderThreadId":"parent"}}');
            INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('parent', '{{"nativeThreadRef":{{"nativeId":"parent-s","strength":"strong"}}}}'),
                ('side', '{{"nativeThreadRef":{{"nativeId":"{side_id}","strength":"strong"}}}}');
            "#
        ))
        .unwrap();
    (home, state)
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
fn adopted_codex_survives_missing_t3() {
    let side_id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
    let (home, state) = setup_adopted_codex_fixture("outage-missing", side_id);
    let db = sync(&home, "init");
    assert_eq!(read_session_contents(&db, side_id), ["Turn 1", "Turn 2"]);
    drop(db);

    // Outage: statev2.sqlite disappears while 2 turns are appended.
    let backup = state.with_extension("sqlite.bak");
    fs::rename(&state, &backup).unwrap();
    rollout(
        &home,
        side_id,
        "elsewhere",
        &[("user", "Outage 3"), ("assistant", "Outage 4")],
    );
    drop(sync(&home, "sync"));

    // Recovery: restore statev2.sqlite, append 1 more turn, sync -> all 5 turns ordered.
    fs::rename(&backup, &state).unwrap();
    rollout(&home, side_id, "elsewhere", &[("user", "Recovery 5")]);
    let db = sync(&home, "sync");
    assert_eq!(
        read_session_contents(&db, side_id),
        ["Turn 1", "Turn 2", "Outage 3", "Outage 4", "Recovery 5"]
    );
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn adopted_codex_survives_empty_provider_projection() {
    let side_id = "02b2bf3d-fc51-8891-b4be-4f6e2dcb4c5d";
    let (home, state) = setup_adopted_codex_fixture("outage-empty-prov", side_id);
    let db = sync(&home, "init");
    assert_eq!(read_session_contents(&db, side_id), ["Turn 1", "Turn 2"]);
    drop(db);

    // Outage: provider projection temporarily emptied during rebuild.
    Connection::open(&state)
        .unwrap()
        .execute("DELETE FROM orchestration_v2_projection_provider_threads", [])
        .unwrap();
    rollout(
        &home,
        side_id,
        "elsewhere",
        &[("user", "Outage 3"), ("assistant", "Outage 4")],
    );
    drop(sync(&home, "sync"));

    // Recovery: provider projection repopulated, append turn 5 -> all 5 turns preserved.
    Connection::open(&state)
        .unwrap()
        .execute_batch(&format!(
            r#"INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('parent', '{{"nativeThreadRef":{{"nativeId":"parent-s","strength":"strong"}}}}'),
                ('side', '{{"nativeThreadRef":{{"nativeId":"{side_id}","strength":"strong"}}}}');"#
        ))
        .unwrap();
    rollout(&home, side_id, "elsewhere", &[("user", "Recovery 5")]);
    let db = sync(&home, "sync");
    assert_eq!(
        read_session_contents(&db, side_id),
        ["Turn 1", "Turn 2", "Outage 3", "Outage 4", "Recovery 5"]
    );
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

#[test]
fn new_foreign_rollout_during_outage() {
    let side_id = "03c3c04e-0d62-99a2-c5cf-507f3edc5d6e";
    let (home, state) = setup_adopted_codex_fixture("outage-new-foreign", side_id);
    drop(sync(&home, "init"));

    // Outage: statev2.sqlite disappears; a brand-new adopted rollout is created with a nonstandard filename.
    let backup = state.with_extension("sqlite.bak");
    fs::rename(&state, &backup).unwrap();
    let new_id = "04d4d15f-1e73-aab3-d6d0-61804fed6e7f";
    let codex_dir = home.join(".codex/sessions");
    let custom_file = codex_dir.join("custom-outage-session.jsonl");
    let meta = json!({"type":"session_meta","payload":{"id":new_id,"cwd":home.join("elsewhere")}});
    let t1 = json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Created in outage 1"}]}});
    let t2 = json!({"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Created in outage 2"}]}});
    fs::write(&custom_file, format!("{meta}\n{t1}\n{t2}\n")).unwrap();

    let db = sync(&home, "sync");
    assert!(read_session_contents(&db, new_id).is_empty());
    drop(db);

    // Recovery: T3 comes back with provider mapping for the new rollout (still unchanged on disk).
    fs::rename(&backup, &state).unwrap();
    Connection::open(&state)
        .unwrap()
        .execute(
            "INSERT INTO orchestration_v2_projection_provider_threads VALUES ('side', ?1)",
            [format!(r#"{{"nativeThreadRef":{{"nativeId":"{new_id}","strength":"strong"}}}}"#)],
        )
        .unwrap();
    let db = sync(&home, "sync");
    assert_eq!(
        read_session_contents(&db, new_id),
        ["Created in outage 1", "Created in outage 2"]
    );
    drop(db);
    fs::remove_dir_all(home).unwrap();
}

fn pb_ld(field: u64, bytes: &[u8]) -> Vec<u8> {
    fn enc(mut v: u64) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let b = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                out.push(b);
                return out;
            }
            out.push(b | 0x80);
        }
    }
    let mut out = enc(field << 3 | 2);
    out.extend(enc(bytes.len() as u64));
    out.extend_from_slice(bytes);
    out
}

fn write_ag_conv(dir: &Path, project: &Path, id: &str, text: &str) {
    fs::create_dir_all(dir.join("conversations")).unwrap();
    let summaries = Connection::open(dir.join("conversation_summaries.db")).unwrap();
    summaries
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS conversation_summaries (conversation_id TEXT, title TEXT, workspace_uris TEXT)",
        )
        .unwrap();
    summaries
        .execute(
            "INSERT INTO conversation_summaries VALUES (?1, ?2, ?3)",
            rusqlite::params![id, text, format!(r#"["file://{}"]"#, project.display())],
        )
        .unwrap();
    let conv = Connection::open(dir.join("conversations").join(format!("{id}.db"))).unwrap();
    conv.execute_batch(
        "CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB)",
    )
    .unwrap();
    conv.execute(
        "INSERT INTO steps VALUES (0, 14, 3, ?1)",
        rusqlite::params![pb_ld(19, &pb_ld(2, text.as_bytes()))],
    )
    .unwrap();
}

#[test]
fn antigravity_honors_t3code_home() {
    let home = std::env::temp_dir().join(format!("rem-ag-t3home-{}", std::process::id()));
    let _ = fs::remove_dir_all(&home);
    fs::create_dir_all(home.join("project")).unwrap();
    let project = fs::canonicalize(home.join("project")).unwrap();

    // Standalone CLI dir under ~/.gemini/antigravity-cli.
    write_ag_conv(&home.join(".gemini/antigravity-cli"), &project, "cli-conv", "Standalone CLI");
    // Default ~/.t3 dir.
    write_ag_conv(
        &home.join(".t3/userdata/providers/antigravity/default/antigravity-acp"),
        &project,
        "default-t3-conv",
        "Default T3",
    );
    // Custom T3CODE_HOME dir.
    let custom_t3 = home.join("custom-t3");
    write_ag_conv(
        &custom_t3.join("userdata/providers/antigravity/hash1/antigravity-acp"),
        &project,
        "custom-t3-conv",
        "Custom T3",
    );

    // 1) Custom T3CODE_HOME discovers custom + standalone CLI, not default ~/.t3.
    let db = sync_with_t3(&home, Some(custom_t3.to_str().unwrap()), "init");
    assert_eq!(read_session_contents(&db, "custom-t3-conv"), ["Custom T3"]);
    assert_eq!(read_session_contents(&db, "cli-conv"), ["Standalone CLI"]);
    assert!(read_session_contents(&db, "default-t3-conv").is_empty());
    drop(db);

    // 2) Blank T3CODE_HOME falls back to ~/.t3 (and keeps standalone CLI).
    fs::remove_file(home.join("rem.db")).unwrap();
    let db = sync_with_t3(&home, Some("   "), "init");
    assert_eq!(read_session_contents(&db, "default-t3-conv"), ["Default T3"]);
    assert_eq!(read_session_contents(&db, "cli-conv"), ["Standalone CLI"]);
    assert!(read_session_contents(&db, "custom-t3-conv").is_empty());
    drop(db);

    // 3) Absent T3CODE_HOME falls back to ~/.t3 (and keeps standalone CLI).
    fs::remove_file(home.join("rem.db")).unwrap();
    let db = sync_with_t3(&home, None, "init");
    assert_eq!(read_session_contents(&db, "default-t3-conv"), ["Default T3"]);
    assert_eq!(read_session_contents(&db, "cli-conv"), ["Standalone CLI"]);
    assert!(read_session_contents(&db, "custom-t3-conv").is_empty());
    drop(db);

    fs::remove_dir_all(home).unwrap();
}
