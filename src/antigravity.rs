//! Antigravity transcripts (T3 Code's Antigravity provider and the standalone CLI).
//!
//! Each conversation is its own SQLite db whose `steps` rows hold protobuf payloads. There is no
//! published schema, so we decode only the handful of fields we need:
//!   user step (14):   19.2 prompt text
//!   model step (15):  20.1 reply text, 20.7 tool calls {2 name, 3 JSON args}
//!   tool step (132):  140.2.1 result text, 140.2.6.1 result type URL
//!   every step:       5.1.1 created-at (unix seconds)
//! `conversation_summaries.db` maps each conversation to its title and workspace folders.

use crate::db::{
    is_manual_session_id, now_ms, open_foreign, AppendError, Cursor, Store, Transcript,
};
use crate::sync::{
    clean_user_prompt, extract_file_paths_from_json, file_mtime_and_len, first_line_title,
    CursorMap, ExtractedEvent as Event, ProjectMatcher, SyncStats,
};
use rusqlite::Connection;
use serde_json::Value;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

const STEP_USER: i64 = 14;
const STEP_MODEL: i64 = 15;
const STEP_TOOL: i64 = 132;
/// Steps below this status are still running; 3 is done and higher values are errors/cancels.
const STATUS_DONE: i64 = 3;

#[cfg(test)]
pub fn sync_antigravity(
    store: &mut Store,
    ctx: &crate::project::ProjectContext,
    home: &Path,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let mut cursors = store.load_all_cursors().unwrap();
    let mut matcher = ProjectMatcher::new(ctx);
    sync_antigravity_with_cache(
        store,
        &mut matcher,
        &HashSet::new(),
        home,
        &mut cursors,
        stats,
    )
}

pub(crate) fn sync_antigravity_with_cache(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    adopted: &HashSet<String>,
    home: &Path,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    for dir in data_dirs(home) {
        let Some(summaries) = open_foreign(&dir.join("conversation_summaries.db")) else {
            continue;
        };
        let Ok(convs) = list_conversations(&summaries) else {
            continue;
        };
        for (id, title, uris) in convs {
            let include = adopted.contains(&id)
                || serde_json::from_str::<Vec<String>>(&uris)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|u| u.strip_prefix("file://"))
                    .any(|p| matcher.matches(&p.replace("%20", " ")));
            if !include || is_manual_session_id(&id) {
                continue;
            }
            stats.files_scanned += 1;
            let db = dir.join("conversations").join(format!("{id}.db"));
            let result = ingest_conversation(store, &db, &id, &title, cursors, stats);
            stats.finish_file(result)?;
        }
    }
    Ok(())
}

/// T3 Code keeps one Antigravity data dir per install; the standalone CLI uses ~/.gemini.
fn data_dirs(home: &Path) -> Vec<PathBuf> {
    let mut dirs = vec![home.join(".gemini/antigravity-cli")];
    if let Ok(entries) = fs::read_dir(crate::t3::userdata(home).join("providers/antigravity")) {
        dirs.extend(entries.flatten().map(|e| e.path().join("antigravity-acp")));
    }
    dirs.retain(|d| d.join("conversation_summaries.db").is_file());
    dirs
}

fn list_conversations(summaries: &Connection) -> rusqlite::Result<Vec<(String, String, String)>> {
    let mut stmt = summaries
        .prepare("SELECT conversation_id, title, workspace_uris FROM conversation_summaries")?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let Ok(id) = row.get::<_, String>(0) else {
            continue;
        };
        if id.trim().is_empty() {
            continue;
        }
        let title = row
            .get::<_, Option<String>>(1)
            .ok()
            .flatten()
            .unwrap_or_default();
        let uris = row
            .get::<_, Option<String>>(2)
            .ok()
            .flatten()
            .unwrap_or_default();
        out.push((id, title, uris));
    }
    Ok(out)
}

fn ingest_conversation(
    store: &mut Store,
    db: &Path,
    id: &str,
    title: &str,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), AppendError> {
    // Writes land in `-wal` first, so the newest of the two mtimes tells us if anything changed.
    let wal = PathBuf::from(format!("{}-wal", db.display()));
    let Some(mtime) = [db, wal.as_path()]
        .iter()
        .filter_map(|p| file_mtime_and_len(p))
        .map(|(m, _)| m)
        .max()
    else {
        return Ok(());
    };
    let key = db.to_string_lossy().to_string();
    // For Antigravity the cursor's byte_offset column holds the next step idx to read.
    // Re-check files modified within the last 2s to avoid missing same-ms status flips.
    let (start_idx, prev_mtime, next_seq) = cursors
        .get(&key)
        .map(|c| (c.offset, c.mtime, c.seq))
        .unwrap_or_default();
    let is_recent = now_ms().saturating_sub(mtime) < 2_000;
    if prev_mtime != 0 && prev_mtime == mtime && !is_recent {
        return Ok(());
    }
    let Some(conn) = open_foreign(db) else {
        return Ok(());
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT idx, step_type, status, step_payload FROM steps WHERE idx >= ?1 ORDER BY idx",
    ) else {
        return Ok(());
    };
    let Ok(mut rows) = stmt.query([start_idx as i64]) else {
        return Ok(());
    };
    let title = (!title.is_empty()).then_some(title);

    let tx = store.conn().unchecked_transaction()?;
    let mut source = Transcript::new(store, &key, next_seq);
    let mut next_idx = start_idx as i64;
    let mut added = 0usize;
    let mut session_ensured = false;
    let mut session_max_ts = 0i64;
    let mut session_thread_id: Option<String> = None;
    let mut session_auto_title: Option<String> = None;
    let mut session_dirty = false;

    // Only a clean EOF settles the mtime. Zero forces a retry, even without a timestamp change.
    let cursor_mtime = loop {
        let row = match rows.next() {
            Ok(Some(row)) => row,
            Ok(None) => break mtime,
            Err(_) => break 0,
        };
        let Ok(idx) = row.get::<_, i64>(0) else {
            break 0;
        };
        next_idx = idx.saturating_add(1);
        let (Ok(step_type), Ok(status)) = (row.get::<_, i64>(1), row.get::<_, i64>(2)) else {
            continue; // malformed row with a known index
        };
        if status < STATUS_DONE {
            next_idx = idx;
            break 0;
        }
        if !matches!(step_type, STEP_USER | STEP_MODEL | STEP_TOOL) {
            continue;
        }
        let decoded = match row.get_ref(3) {
            Ok(rusqlite::types::ValueRef::Blob(bytes)) => step_events_and_ts(step_type, bytes),
            Ok(rusqlite::types::ValueRef::Null) => continue,
            Ok(_) => Err(()),
            Err(_) => {
                next_idx = idx;
                break 0;
            }
        };
        let Ok((events, thread_id, created_ms)) = decoded else {
            // A recent row may still be changing. Older corrupt payloads must not block later turns.
            if !is_recent {
                continue;
            }
            next_idx = idx;
            break 0;
        };
        if events.is_empty() && thread_id.is_none() {
            continue;
        }
        let ts = created_ms.unwrap_or(mtime);
        let auto_title = if title.is_none() && session_auto_title.is_none() {
            events
                .iter()
                .find(|(r, _, _, _)| r == "user")
                .map(|(_, _, text, _)| first_line_title(text))
                .filter(|t| !t.is_empty())
        } else {
            None
        };
        if !session_ensured {
            let (sess_title, overwrite) = match title {
                Some(t) => (Some(t), true),
                None => (auto_title.as_deref(), false),
            };
            store.upsert_session(
                id,
                thread_id.as_deref(),
                "antigravity",
                None,
                None,
                ts,
                sess_title,
                overwrite,
            )?;
            session_ensured = true;
            session_max_ts = ts;
            session_thread_id = thread_id;
            session_auto_title = auto_title;
        } else {
            if ts > session_max_ts {
                session_max_ts = ts;
                session_dirty = true;
            }
            if let Some(tid) = thread_id {
                if session_thread_id.as_deref() != Some(tid.as_str()) {
                    session_thread_id = Some(tid);
                    session_dirty = true;
                }
            }
            if session_auto_title.is_none() && auto_title.is_some() {
                session_auto_title = auto_title;
                session_dirty = true;
            }
        }
        added += source.ingest(id, idx as u64, created_ms, mtime, events)?;
    };
    if session_dirty {
        let (sess_title, overwrite) = match title {
            Some(t) => (Some(t), true),
            None => (session_auto_title.as_deref(), false),
        };
        store.upsert_session(
            id,
            session_thread_id.as_deref(),
            "antigravity",
            None,
            None,
            session_max_ts,
            sess_title,
            overwrite,
        )?;
    }
    let cursor = Cursor {
        offset: next_idx as u64,
        mtime: cursor_mtime,
        seq: source.next_seq,
        ..Cursor::default()
    };
    Ok(cursor.commit(tx, key, cursors, stats, added)?)
}

type Step = (Vec<Event>, Option<String>, Option<i64>);

/// Decode the whole step before emitting anything, including nested messages.
fn step_events_and_ts(step_type: i64, p: &[u8]) -> Result<Step, ()> {
    let mut out = Vec::new();
    let mut thread_id = None;
    let mut created_ms = None;
    let mut reply_seen = false;
    let mut tool_text = None;
    let mut tool_url = None;
    let mut step = Pb(p);
    while let Some((field, data)) = step.bytes()? {
        let mut msg = Pb(data);
        match (step_type, field) {
            (_, 5) if created_ms.is_none() => {
                while let Some((f, d)) = msg.bytes()? {
                    if f != 1 {
                        continue;
                    }
                    let mut timestamp = Pb(d);
                    while let Some((n, value)) = timestamp.field()? {
                        if let (1, Wire::Int(seconds), None) = (n, value, created_ms) {
                            let secs = i64::try_from(seconds).map_err(|_| ())?;
                            created_ms = Some(secs.checked_mul(1000).ok_or(())?);
                        }
                    }
                }
            }
            (STEP_USER, 19) if out.is_empty() => {
                if let Some(t) = msg.first_str(2)? {
                    let (cleaned, tid) = clean_user_prompt(t);
                    thread_id = tid;
                    out.push(("user".into(), None, cleaned, None));
                }
            }
            (STEP_MODEL, 20) => {
                while let Some((f, d)) = msg.bytes()? {
                    if f == 1 && !reply_seen {
                        if let Some(s) = nonempty_str(d) {
                            out.push(("assistant".into(), None, s.into(), None));
                            reply_seen = true;
                        }
                    } else if f == 7 {
                        let mut call = Pb(d);
                        let (mut name, mut args) = (None, None);
                        while let Some((n, bytes)) = call.bytes()? {
                            match n {
                                2 if name.is_none() => name = nonempty_str(bytes),
                                3 if args.is_none() => args = nonempty_str(bytes),
                                _ => {}
                            }
                        }
                        let name = name.unwrap_or("tool");
                        let args = args.unwrap_or("");
                        let files = serde_json::from_str::<Value>(args)
                            .ok()
                            .and_then(|v| extract_file_paths_from_json(&v));
                        out.push((
                            "tool_call".into(),
                            Some(name.into()),
                            format!("{name}: {args}"),
                            files,
                        ));
                    }
                }
            }
            (STEP_TOOL, 140) => {
                while let Some((f, d)) = msg.bytes()? {
                    if f != 2 {
                        continue;
                    }
                    let mut result = Pb(d);
                    while let Some((n, bytes)) = result.bytes()? {
                        match n {
                            1 if tool_text.is_none() => tool_text = nonempty_str(bytes),
                            6 if tool_url.is_none() => tool_url = Pb(bytes).first_str(1)?,
                            _ => {}
                        }
                    }
                }
            }
            _ => {}
        }
    }
    if let Some(t) = tool_text {
        let tool = tool_url.and_then(|u| u.rsplit('.').next().map(str::to_string));
        out.push(("tool_result".into(), tool, t.into(), None));
    }
    out.retain(|e| !e.2.trim().is_empty());
    Ok((out, thread_id, created_ms))
}

fn nonempty_str(b: &[u8]) -> Option<&str> {
    std::str::from_utf8(b).ok().filter(|s| !s.is_empty())
}

// Zero-copy protobuf reader. Only an empty input at a field boundary is a clean EOF.
struct Pb<'a>(&'a [u8]);
enum Wire<'a> {
    Int(u64),
    Bytes(&'a [u8]),
}

impl<'a> Pb<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], ()> {
        let (value, rest) = self.0.split_at_checked(n).ok_or(())?;
        self.0 = rest;
        Ok(value)
    }

    fn varint(&mut self) -> Result<u64, ()> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.take(1)?[0];
            if shift == 63 && byte > 1 {
                return Err(());
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
        }
        Err(())
    }

    fn field(&mut self) -> Result<Option<(u64, Wire<'a>)>, ()> {
        while !self.0.is_empty() {
            let key = self.varint()?;
            let field = key >> 3;
            if field == 0 {
                return Err(());
            }
            match key & 7 {
                0 => return Ok(Some((field, Wire::Int(self.varint()?)))),
                2 => {
                    let n = usize::try_from(self.varint()?).map_err(|_| ())?;
                    return Ok(Some((field, Wire::Bytes(self.take(n)?))));
                }
                1 => {
                    self.take(8)?;
                }
                5 => {
                    self.take(4)?;
                }
                _ => return Err(()),
            }
        }
        Ok(None)
    }

    fn bytes(&mut self) -> Result<Option<(u64, &'a [u8])>, ()> {
        while let Some((field, value)) = self.field()? {
            if let Wire::Bytes(data) = value {
                return Ok(Some((field, data)));
            }
        }
        Ok(None)
    }

    fn first_str(&mut self, target: u64) -> Result<Option<&'a str>, ()> {
        let mut found = None;
        while let Some((field, bytes)) = self.bytes()? {
            if field == target && found.is_none() {
                found = nonempty_str(bytes);
            }
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::now_ms;
    use rusqlite::params;
    use std::env;

    fn ld(field: u64, bytes: &[u8]) -> Vec<u8> {
        let mut out = enc_varint(field << 3 | 2);
        out.extend(enc_varint(bytes.len() as u64));
        out.extend_from_slice(bytes);
        out
    }

    fn vi(field: u64, v: u64) -> Vec<u8> {
        let mut out = enc_varint(field << 3);
        out.extend(enc_varint(v));
        out
    }

    fn enc_varint(mut v: u64) -> Vec<u8> {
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

    fn created(secs: u64) -> Vec<u8> {
        ld(5, &ld(1, &vi(1, secs)))
    }

    fn step_events(step_type: i64, p: &[u8]) -> Step {
        step_events_and_ts(step_type, p).unwrap()
    }

    #[test]
    fn decodes_user_model_and_tool_steps() {
        let user = [
            created(1_796_510_102),
            ld(19, &ld(2, b"<t3_code_instructions>boilerplate<user_request>\nFix the parser\n</user_request>")),
        ]
        .concat();
        let call = [
            ld(1, b"call_1"),
            ld(2, b"view_file"),
            ld(3, br#"{"Path":"/repo/src/parser.rs"}"#),
        ]
        .concat();
        let model = [ld(
            20,
            &[ld(1, b"Looking at the parser."), ld(7, &call)].concat(),
        )]
        .concat();
        let tool = ld(
            140,
            &ld(
                2,
                &[
                    ld(1, b"fn parse() {}"),
                    ld(6, &ld(1, b"type.googleapis.com/x.tools.ViewFile")),
                ]
                .concat(),
            ),
        );

        assert_eq!(step_events(STEP_USER, &user).2, Some(1_796_510_102_000));
        assert_eq!(step_events(STEP_USER, &user).0[0].2, "Fix the parser");
        // Prompt mentioning </user_request> uses rsplit_once and is not truncated early.
        let nested = ld(
            19,
            &ld(
                2,
                b"<user_request>Handle </user_request> tags</user_request>",
            ),
        );
        assert_eq!(
            step_events(STEP_USER, &nested).0[0].2,
            "Handle </user_request> tags"
        );

        let (m, _, _) = step_events(STEP_MODEL, &model);
        assert_eq!(m.len(), 2);
        assert_eq!(
            m[0],
            (
                "assistant".into(),
                None,
                "Looking at the parser.".into(),
                None
            )
        );
        assert_eq!(m[1].1.as_deref(), Some("view_file"));
        assert_eq!(m[1].3.as_deref(), Some("/repo/src/parser.rs"));

        let (t, _, _) = step_events(STEP_TOOL, &tool);
        assert_eq!(t[0].0, "tool_result");
        assert_eq!(t[0].1.as_deref(), Some("ViewFile"));
        assert_eq!(t[0].2, "fn parse() {}");

        // Garbage never panics.
        assert!(step_events_and_ts(STEP_MODEL, &[0xff, 0xff, 0x07, 0x12, 0x80]).is_err());

        // Repeated top-level fields must not produce duplicate user/assistant/tool_result events.
        let dup_user = [ld(19, &ld(2, b"first")), ld(19, &ld(2, b"second"))].concat();
        assert_eq!(step_events(STEP_USER, &dup_user).0.len(), 1);
        let dup_model = [ld(20, &ld(1, b"r1")), ld(20, &ld(1, b"r2"))].concat();
        assert_eq!(step_events(STEP_MODEL, &dup_model).0.len(), 1);
        let dup_tool = [
            ld(140, &ld(2, &ld(1, b"out1"))),
            ld(140, &ld(2, &ld(1, b"out2"))),
        ]
        .concat();
        assert_eq!(step_events(STEP_TOOL, &dup_tool).0.len(), 1);
    }

    #[test]
    fn syncs_project_conversations_and_waits_for_running_steps() {
        let home = env::temp_dir().join(format!("rem-ag-{}", now_ms()));
        let dir = home.join(".gemini/antigravity-cli");
        let project = home.join("repo");
        fs::create_dir_all(dir.join("conversations")).unwrap();
        fs::create_dir_all(&project).unwrap();
        let project = fs::canonicalize(&project).unwrap();

        let summaries = Connection::open(dir.join("conversation_summaries.db")).unwrap();
        summaries
            .execute_batch("CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, workspace_uris TEXT)")
            .unwrap();
        for (id, ws) in [
            ("conv-in", project.display().to_string()),
            ("conv-out", "/elsewhere".into()),
        ] {
            summaries
                .execute(
                    "INSERT INTO conversation_summaries VALUES (?1, 'Parser fix', ?2)",
                    params![id, format!(r#"["file://{ws}"]"#)],
                )
                .unwrap();
        }

        let conv = Connection::open(dir.join("conversations/conv-in.db")).unwrap();
        conv.execute_batch("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB)")
            .unwrap();
        let insert = |idx: i64, ty: i64, status: i64, payload: Vec<u8>| {
            conv.execute(
                "INSERT OR REPLACE INTO steps VALUES (?1, ?2, ?3, ?4)",
                params![idx, ty, status, payload],
            )
            .unwrap();
        };
        insert(0, STEP_USER, 3, ld(19, &ld(2, b"Fix the parser")));
        insert(1, STEP_MODEL, 2, ld(20, &ld(1, b"streaming...")));

        let store_path = home.join("rem.db");
        let mut store = Store::open(&store_path).unwrap();
        let ctx = crate::project::ProjectContext::resolve(Some(&project)).unwrap();
        let mut stats = SyncStats::default();
        sync_antigravity(&mut store, &ctx, &home, &mut stats).unwrap();
        assert_eq!((stats.files_scanned, stats.events_added), (1, 1));

        // Replay after a lost cursor. The completed step must keep its identity.
        store
            .conn()
            .execute("DELETE FROM ingest_cursors", [])
            .unwrap();
        // The running step finishes immediately (even within the same ms, without bumping mtime).
        insert(1, STEP_MODEL, 3, ld(20, &ld(1, b"Done: parser fixed")));
        let mut stats = SyncStats::default();
        sync_antigravity(&mut store, &ctx, &home, &mut stats).unwrap();
        assert_eq!(stats.events_added, 1);

        let evs = store
            .read_session(
                "conv-in",
                0,
                Some(10),
                crate::db::ReadOptions::capped(4096),
                &[],
            )
            .unwrap()
            .events;
        let texts: Vec<_> = evs
            .iter()
            .map(|e| (e.role.as_str(), e.content.as_str()))
            .collect();
        assert_eq!(
            texts,
            [
                ("user", "Fix the parser"),
                ("assistant", "Done: parser fixed")
            ]
        );
        let sessions = store
            .list_sessions(None, Some("antigravity"), None, None, 10)
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].title.as_deref(), Some("Parser fix"));
        store
            .conn()
            .execute("DELETE FROM ingest_cursors", [])
            .unwrap();
        let mut replay = SyncStats::default();
        sync_antigravity(&mut store, &ctx, &home, &mut replay).unwrap();
        assert_eq!((replay.files_ingested, replay.events_added), (0, 0));

        let _ = fs::remove_dir_all(&home);
    }

    fn conversation(tag: &str) -> (PathBuf, Connection) {
        let path = env::temp_dir().join(format!(
            "rem-ag-{tag}-{}-{}.db",
            std::process::id(),
            now_ms()
        ));
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type, status, step_payload)",
        )
        .unwrap();
        db.execute(
            "INSERT INTO steps VALUES (0, ?1, 3, ?2)",
            params![STEP_USER, ld(19, &ld(2, b"First"))],
        )
        .unwrap();
        (path, db)
    }

    fn read_steps(
        store: &mut Store,
        path: &Path,
        mtime: std::time::SystemTime,
        expected: &[&str],
    ) -> Cursor {
        fs::File::open(path).unwrap().set_modified(mtime).unwrap();
        let mut cursors = store.load_all_cursors().unwrap();
        ingest_conversation(
            store,
            path,
            "conv",
            "",
            &mut cursors,
            &mut SyncStats::default(),
        )
        .unwrap();
        let events = store
            .read_session("conv", 0, None, crate::db::ReadOptions::capped(4096), &[])
            .unwrap()
            .events;
        assert_eq!(
            events
                .iter()
                .map(|e| e.content.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        cursors.remove(path.to_str().unwrap()).unwrap()
    }

    #[test]
    fn antigravity_bad_rows_do_not_stall() {
        let (path, db) = conversation("bad-rows");
        db.execute_batch(
            "INSERT INTO steps VALUES
            (1, 15, NULL, NULL), (2, 'bad', 3, NULL), (3, 999, 3, 'unsupported'),
            (4, 15, 3, X'0A1041'), (5, 15, 3, 'wrong type');",
        )
        .unwrap();
        db.execute(
            "INSERT INTO steps VALUES (6, ?1, 3, ?2)",
            params![STEP_MODEL, ld(20, &ld(1, b"Last"))],
        )
        .unwrap();
        drop(db);
        let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(100);
        let c = read_steps(&mut Store::in_memory(), &path, old, &["First", "Last"]);
        assert_eq!((c.offset, c.mtime), (7, 100_000));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn antigravity_iteration_failure_retries() {
        let (path, db) = conversation("row-retry");
        let mut store = Store::in_memory();
        db.execute(
            "INSERT INTO steps VALUES (1, ?1, 3, ?2)",
            params![STEP_MODEL, ld(20, &ld(1, b"Second"))],
        )
        .unwrap();
        db.execute_batch("ALTER TABLE steps RENAME TO raw_steps")
            .unwrap();
        let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(100);
        // Fail SQLite iteration, then return an unreadable index, then repair without changing mtime.
        for projection in [
            "idx, step_type, CASE WHEN idx = 1 THEN abs(-9223372036854775808) ELSE status END AS status",
            "CASE WHEN idx = 1 THEN 'bad' ELSE idx END AS idx, step_type, status",
        ] {
            db.execute_batch(&format!("CREATE VIEW steps AS SELECT {projection}, step_payload FROM raw_steps")).unwrap();
            let c = read_steps(&mut store, &path, old, &["First"]);
            assert_eq!((c.offset, c.mtime, c.seq), (1, 0, 1));
            db.execute_batch("DROP VIEW steps").unwrap();
        }
        db.execute_batch("ALTER TABLE raw_steps RENAME TO steps")
            .unwrap();
        drop(db);
        let c = read_steps(&mut store, &path, old, &["First", "Second"]);
        assert_eq!((c.offset, c.mtime), (2, 100_000));
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn antigravity_running_and_recent_malformed_steps() {
        let (path, db) = conversation("recent");
        let mut store = Store::in_memory();
        let now = std::time::SystemTime::now();
        let mut truncated = ld(20, &ld(1, b"partial-must-not-commit"));
        truncated.extend_from_slice(&[0x09, 0x01, 0x02]);
        for (status, payload) in [(3, truncated), (2, ld(20, &ld(1, b"streaming")))] {
            db.execute(
                "INSERT OR REPLACE INTO steps VALUES (1, ?1, ?2, ?3)",
                params![STEP_MODEL, status, payload],
            )
            .unwrap();
            let c = read_steps(&mut store, &path, now, &["First"]);
            assert_eq!((c.offset, c.mtime, c.seq), (1, 0, 1));
        }
        db.execute(
            "UPDATE steps SET status = 3, step_payload = ?1 WHERE idx = 1",
            [ld(20, &ld(1, b"Complete"))],
        )
        .unwrap();
        drop(db);
        let c = read_steps(&mut store, &path, now, &["First", "Complete"]);
        assert_eq!(c.offset, 2);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn protobuf_truncation_and_overflow() {
        for bytes in [
            &[0x09, 1, 2, 3][..],                                 // truncated fixed64
            &[0x0d, 1, 2],                                        // truncated fixed32
            &[0x0a, 10, 1, 2], // truncated length-delimited field
            &[8, 128, 128, 128, 128, 128, 128, 128, 128, 128, 2], // overflowing varint
        ] {
            assert!(Pb(bytes).field().is_err());
        }
        let nested = ld(20, &[ld(1, b"ok"), vec![(7 << 3) | 2, 20, b'x']].concat());
        let timestamp = [created(u64::MAX), ld(19, &ld(2, b"Hello"))].concat();
        assert!(step_events_and_ts(STEP_MODEL, &nested).is_err());
        assert!(step_events_and_ts(STEP_USER, &timestamp).is_err());
    }

    #[test]
    fn antigravity_bad_summary_is_isolated() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE conversation_summaries (conversation_id, title, workspace_uris);
             INSERT INTO conversation_summaries VALUES
                (NULL, 'missing-id', '[]'),
                ('   ', 'blank-id', '[]'),
                (123, 'int-id', '[]'),
                ('ok-null-fields', NULL, NULL),
                ('ok-full', 'Good Title', '[\"file:///repo\"]');",
        )
        .unwrap();

        let convs = list_conversations(&db).unwrap();
        assert_eq!(
            convs,
            vec![
                ("ok-null-fields".to_string(), String::new(), String::new()),
                (
                    "ok-full".to_string(),
                    "Good Title".to_string(),
                    r#"["file:///repo"]"#.to_string()
                ),
            ]
        );
    }
    #[test]
    fn excludes_nested_repo_workspace_and_allows_adopted_session() {
        let home = env::temp_dir().join(format!("rem-ag-iso-{}", now_ms()));
        let dir = home.join(".gemini/antigravity-cli");
        let project = home.join("repo");
        let nested = project.join("nested");
        let foreign = home.join("other");
        fs::create_dir_all(dir.join("conversations")).unwrap();
        fs::create_dir_all(project.join(".git")).unwrap();
        fs::write(project.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(nested.join(".git")).unwrap();
        fs::write(nested.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(&foreign).unwrap();

        let canon_proj = fs::canonicalize(&project).unwrap();
        let canon_nested = fs::canonicalize(&nested).unwrap();
        let canon_foreign = fs::canonicalize(&foreign).unwrap();

        let summaries = Connection::open(dir.join("conversation_summaries.db")).unwrap();
        summaries
            .execute_batch("CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, workspace_uris TEXT)")
            .unwrap();
        for (id, ws) in [
            ("conv-local", canon_proj.display().to_string()),
            ("rem~s~spoof", canon_proj.display().to_string()),
            ("conv-nested", canon_nested.display().to_string()),
            ("conv-adopted", canon_foreign.display().to_string()),
            ("conv-foreign", canon_foreign.display().to_string()),
        ] {
            summaries
                .execute(
                    "INSERT INTO conversation_summaries VALUES (?1, ?1, ?2)",
                    params![id, format!(r#"["file://{ws}"]"#)],
                )
                .unwrap();
            let conv = Connection::open(dir.join(format!("conversations/{id}.db"))).unwrap();
            conv.execute_batch("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB)")
                .unwrap();
            conv.execute(
                "INSERT INTO steps VALUES (0, ?1, 3, ?2)",
                params![STEP_USER, ld(19, &ld(2, id.as_bytes()))],
            )
            .unwrap();
        }

        let mut store = Store::open(&home.join("rem.db")).unwrap();
        let ctx = crate::project::ProjectContext::resolve(Some(&project)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        let adopted = HashSet::from(["conv-adopted".to_string()]);
        sync_antigravity_with_cache(
            &mut store,
            &mut matcher,
            &adopted,
            &home,
            &mut cursors,
            &mut stats,
        )
        .unwrap();

        let mut ids: Vec<String> = store
            .list_sessions(None, Some("antigravity"), None, None, 10)
            .unwrap()
            .into_iter()
            .map(|s| s.session_id)
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["conv-adopted", "conv-local"]);

        let _ = fs::remove_dir_all(&home);
    }
}
