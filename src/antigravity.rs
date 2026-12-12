//! Antigravity transcripts (T3 Code's Antigravity provider and the standalone CLI).
//!
//! Each conversation is its own SQLite db whose `steps` rows hold protobuf payloads. There is no
//! published schema, so we decode only the handful of fields we need:
//!   user step (14):   19.2 prompt text
//!   model step (15):  20.1 reply text, 20.7 tool calls {2 name, 3 JSON args}
//!   tool step (132):  140.2.1 result text, 140.2.6.1 result type URL
//!   every step:       5.1.1 created-at (unix seconds)
//! `conversation_summaries.db` maps each conversation to its title and workspace folders.

use crate::db::{is_manual_session_id, now_ms, open_foreign, Store};
use crate::sync::{
    clean_user_prompt, extract_file_paths_from_json, file_mtime_and_len, first_line_title,
    path_matches_project_cached, save_cursor, CursorMap, SyncStats,
};
use rusqlite::Connection;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

const STEP_USER: i64 = 14;
const STEP_MODEL: i64 = 15;
const STEP_TOOL: i64 = 132;
/// Steps below this status are still running; 3 is done and higher values are errors/cancels.
const STATUS_DONE: i64 = 3;

type Event = (String, Option<String>, String, Option<String>); // (role, tool_name, text, files)

#[cfg(test)]
pub fn sync_antigravity(
    store: &mut Store,
    known_roots: &[PathBuf],
    home: &Path,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let mut cursors = store.load_all_cursors();
    let mut match_cache = HashMap::new();
    sync_antigravity_with_cache(
        store,
        known_roots,
        &HashSet::new(),
        home,
        &mut cursors,
        &mut match_cache,
        stats,
    )
}

pub(crate) fn sync_antigravity_with_cache(
    store: &mut Store,
    known_roots: &[PathBuf],
    adopted: &HashSet<String>,
    home: &Path,
    cursors: &mut CursorMap,
    path_match_cache: &mut HashMap<String, bool>,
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
                    .any(|p| path_matches_project_cached(&p.replace("%20", " "), known_roots, path_match_cache));
            if !include {
                continue;
            }
            stats.files_scanned += 1;
            let db = dir.join("conversations").join(format!("{id}.db"));
            ingest_conversation(store, &db, &id, &title, cursors, stats)?;
        }
    }
    Ok(())
}

/// T3 Code keeps one Antigravity data dir per install; the standalone CLI uses ~/.gemini.
fn data_dirs(home: &Path) -> Vec<PathBuf> {
    let mut dirs = vec![home.join(".gemini/antigravity-cli")];
    if let Ok(entries) = fs::read_dir(home.join(".t3/userdata/providers/antigravity")) {
        dirs.extend(entries.flatten().map(|e| e.path().join("antigravity-acp")));
    }
    dirs.retain(|d| d.join("conversation_summaries.db").is_file());
    dirs
}

fn list_conversations(summaries: &Connection) -> rusqlite::Result<Vec<(String, String, String)>> {
    let mut stmt =
        summaries.prepare("SELECT conversation_id, title, workspace_uris FROM conversation_summaries")?;
    let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    rows.collect()
}

fn ingest_conversation(
    store: &mut Store,
    db: &Path,
    id: &str,
    title: &str,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    if is_manual_session_id(id) {
        return Ok(());
    }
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
    let (start_idx, prev_mtime, mut next_seq) = cursors.get(&key).copied().unwrap_or((0, 0, 0));
    if prev_mtime == mtime && now_ms().saturating_sub(mtime) >= 2_000 {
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

    store
        .conn()
        .execute_batch("BEGIN")
        .map_err(|e| format!("begin tx failed: {e}"))?;

    let result: Result<usize, String> = (|| {
        let mut next_idx = start_idx as i64;
        let mut added = 0usize;
        let mut stopped_on_running = false;
        let mut session_ensured = false;
        let mut session_max_ts = 0i64;
        let mut session_thread_id: Option<String> = None;
        let mut session_auto_title: Option<String> = None;
        let mut session_dirty = false;

        while let Ok(Some(row)) = rows.next() {
            let (Ok(idx), Ok(step_type), Ok(status)) =
                (row.get::<_, i64>(0), row.get::<_, i64>(1), row.get::<_, i64>(2))
            else {
                break;
            };
            // Like a half-written JSONL line: stop at a running step and resume here next sync.
            if status < STATUS_DONE {
                stopped_on_running = true;
                break;
            }
            next_idx = idx + 1;
            let payload: Vec<u8> = row.get::<_, Option<Vec<u8>>>(3).ok().flatten().unwrap_or_default();
            let (events, thread_id, created_secs) = step_events_and_ts(step_type, &payload);
            if events.is_empty() && thread_id.is_none() {
                continue;
            }
            let ts = created_secs.map_or(mtime, |s| s as i64 * 1000);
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
                store.upsert_session(id, thread_id.as_deref(), "antigravity", None, None, ts, sess_title, overwrite)?;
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
            for (role, tool_name, text, files) in events {
                if store.insert_event(
                    id,
                    next_seq,
                    ts,
                    &role,
                    tool_name.as_deref(),
                    &text,
                    files.as_deref(),
                )? {
                    added += 1;
                }
                next_seq += 1;
            }
        }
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
        // When stopped on a running step, save mtime=0 so the next sync re-checks even within the same ms.
        let cursor_mtime = if stopped_on_running { 0 } else { mtime };
        save_cursor(store, &key, next_idx as u64, cursor_mtime, next_seq)?;
        cursors.insert(key, (next_idx as u64, cursor_mtime, next_seq));
        Ok(added)
    })();

    match result {
        Ok(added) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit tx failed: {e}"));
            }
            if added > 0 {
                stats.files_ingested += 1;
                stats.events_added += added;
            }
            Ok(())
        }
        Err(e) => {
            let _ = store.conn().execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

#[cfg(test)]
fn step_events(step_type: i64, p: &[u8]) -> (Vec<Event>, Option<String>) {
    let (ev, tid, _) = step_events_and_ts(step_type, p);
    (ev, tid)
}

/// Single-pass extraction of both timestamp (5.1.1) and step-type payload without intermediate Vecs.
fn step_events_and_ts(step_type: i64, p: &[u8]) -> (Vec<Event>, Option<String>, Option<u64>) {
    let mut out: Vec<Event> = Vec::new();
    let mut thread_id: Option<String> = None;
    let mut created_secs: Option<u64> = None;
    let mut user_seen = false;
    let mut reply_seen = false;
    let mut tool_res_text: Option<&str> = None;
    let mut tool_url: Option<&str> = None;

    for (field, wire, _, data) in PbIter::new(p) {
        if wire != 2 {
            continue;
        }
        if field == 5 && created_secs.is_none() {
            for (f1, w1, _, d1) in PbIter::new(data) {
                if f1 == 1 && w1 == 2 {
                    for (f2, w2, v2, _) in PbIter::new(d1) {
                        if f2 == 1 && w2 == 0 {
                            created_secs = Some(v2);
                            break;
                        }
                    }
                    if created_secs.is_some() {
                        break;
                    }
                }
            }
            continue;
        }
        match (step_type, field) {
            (STEP_USER, 19) if !user_seen => {
                if let Some(t) = pb_first_str(data, 2) {
                    let (cleaned, tid) = clean_user_prompt(t);
                    thread_id = tid;
                    out.push(("user".into(), None, cleaned, None));
                    user_seen = true;
                }
            }
            (STEP_MODEL, 20) => {
                for (f, w, _, d) in PbIter::new(data) {
                    if w != 2 {
                        continue;
                    }
                    if f == 1 && !reply_seen {
                        if let Ok(s) = std::str::from_utf8(d) {
                            if !s.is_empty() {
                                out.push(("assistant".into(), None, s.to_string(), None));
                                reply_seen = true;
                            }
                        }
                    } else if f == 7 {
                        let mut name: Option<&str> = None;
                        let mut args: Option<&str> = None;
                        for (cf, cw, _, cd) in PbIter::new(d) {
                            if cw != 2 {
                                continue;
                            }
                            if cf == 2 && name.is_none() {
                                name = std::str::from_utf8(cd).ok().filter(|s| !s.is_empty());
                            } else if cf == 3 && args.is_none() {
                                args = std::str::from_utf8(cd).ok().filter(|s| !s.is_empty());
                            }
                        }
                        let name_s = name.unwrap_or("tool");
                        let args_s = args.unwrap_or("");
                        let files = serde_json::from_str::<Value>(args_s)
                            .ok()
                            .and_then(|v| extract_file_paths_from_json(&v));
                        out.push((
                            "tool_call".into(),
                            Some(name_s.to_string()),
                            format!("{name_s}: {args_s}"),
                            files,
                        ));
                    }
                }
            }
            (STEP_TOOL, 140) => {
                for (f, w, _, d) in PbIter::new(data) {
                    if f == 2 && w == 2 {
                        for (tf, tw, _, td) in PbIter::new(d) {
                            if tw != 2 {
                                continue;
                            }
                            if tf == 1 && tool_res_text.is_none() {
                                tool_res_text = std::str::from_utf8(td).ok().filter(|s| !s.is_empty());
                            } else if tf == 6 && tool_url.is_none() {
                                tool_url = pb_first_str(td, 1);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
    if let Some(t) = tool_res_text {
        let tool = tool_url.and_then(|u| u.rsplit('.').next().map(str::to_string));
        out.push(("tool_result".into(), tool, t.to_string(), None));
    }
    out.retain(|e| !e.2.trim().is_empty());
    (out, thread_id, created_secs)
}

// --- Zero-allocation schema-less protobuf iterator ---------------------------------------------

struct PbIter<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> PbIter<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, i: 0 }
    }
}

impl<'a> Iterator for PbIter<'a> {
    type Item = (u64, u64, u64, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        while self.i < self.b.len() {
            let key = varint(self.b, &mut self.i)?;
            let (field, wire) = (key >> 3, key & 7);
            match wire {
                0 => {
                    let v = varint(self.b, &mut self.i)?;
                    return Some((field, wire, v, &self.b[..0]));
                }
                1 => {
                    self.i = self.i.checked_add(8)?;
                }
                5 => {
                    self.i = self.i.checked_add(4)?;
                }
                2 => {
                    let n = varint(self.b, &mut self.i)?;
                    let end = self.i.checked_add(n as usize).filter(|&e| e <= self.b.len())?;
                    let slice = &self.b[self.i..end];
                    self.i = end;
                    return Some((field, wire, 0, slice));
                }
                _ => return None,
            }
        }
        None
    }
}

fn pb_first_str(b: &[u8], target_field: u64) -> Option<&str> {
    for (field, wire, _, data) in PbIter::new(b) {
        if field == target_field && wire == 2 {
            if let Ok(s) = std::str::from_utf8(data) {
                if !s.is_empty() {
                    return Some(s);
                }
            }
        }
    }
    None
}

fn varint(b: &[u8], i: &mut usize) -> Option<u64> {
    let mut r = 0u64;
    for shift in (0..64).step_by(7) {
        let x = *b.get(*i)?;
        *i += 1;
        r |= u64::from(x & 0x7f) << shift;
        if x < 0x80 {
            return Some(r);
        }
    }
    None
}

#[cfg(test)]
fn pb_varint(b: &[u8], path: &[u64]) -> Option<u64> {
    let (&last, parent) = path.split_last()?;
    let mut cur = vec![b];
    for &seg in parent {
        let mut next = Vec::new();
        for slice in cur {
            for (f, w, _, d) in PbIter::new(slice) {
                if f == seg && w == 2 {
                    next.push(d);
                }
            }
        }
        cur = next;
    }
    for slice in cur {
        for (f, w, v, _) in PbIter::new(slice) {
            if f == last && w == 0 {
                return Some(v);
            }
        }
    }
    None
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

    #[test]
    fn decodes_user_model_and_tool_steps() {
        let user = [
            created(1_796_510_102),
            ld(19, &ld(2, b"<t3_code_instructions>boilerplate<user_request>\nFix the parser\n</user_request>")),
        ]
        .concat();
        let call = [ld(1, b"call_1"), ld(2, b"view_file"), ld(3, br#"{"Path":"/repo/src/parser.rs"}"#)].concat();
        let model = [ld(20, &[ld(1, b"Looking at the parser."), ld(7, &call)].concat())].concat();
        let tool = ld(140, &ld(2, &[ld(1, b"fn parse() {}"), ld(6, &ld(1, b"type.googleapis.com/x.tools.ViewFile"))].concat()));

        assert_eq!(pb_varint(&user, &[5, 1, 1]), Some(1_796_510_102));
        assert_eq!(step_events(STEP_USER, &user).0[0].2, "Fix the parser");
        // Prompt mentioning </user_request> uses rsplit_once and is not truncated early.
        let nested = ld(19, &ld(2, b"<user_request>Handle </user_request> tags</user_request>"));
        assert_eq!(step_events(STEP_USER, &nested).0[0].2, "Handle </user_request> tags");

        let (m, _) = step_events(STEP_MODEL, &model);
        assert_eq!(m.len(), 2);
        assert_eq!(m[0], ("assistant".into(), None, "Looking at the parser.".into(), None));
        assert_eq!(m[1].1.as_deref(), Some("view_file"));
        assert_eq!(m[1].3.as_deref(), Some("/repo/src/parser.rs"));

        let (t, _) = step_events(STEP_TOOL, &tool);
        assert_eq!(t[0].0, "tool_result");
        assert_eq!(t[0].1.as_deref(), Some("ViewFile"));
        assert_eq!(t[0].2, "fn parse() {}");

        // Garbage never panics.
        assert!(step_events(STEP_MODEL, &[0xff, 0xff, 0x07, 0x12, 0x80]).0.is_empty());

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
        for (id, ws) in [("conv-in", project.display().to_string()), ("conv-out", "/elsewhere".into())] {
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
            conv.execute("INSERT OR REPLACE INTO steps VALUES (?1, ?2, ?3, ?4)", params![idx, ty, status, payload])
                .unwrap();
        };
        insert(0, STEP_USER, 3, ld(19, &ld(2, b"Fix the parser")));
        insert(1, STEP_MODEL, 2, ld(20, &ld(1, b"streaming...")));

        let store_path = home.join("rem.db");
        let mut store = Store::open(&store_path).unwrap();
        let roots = vec![project.clone()];
        let mut stats = SyncStats::default();
        sync_antigravity(&mut store, &roots, &home, &mut stats).unwrap();
        assert_eq!((stats.files_scanned, stats.events_added), (1, 1));

        // The running step finishes immediately (even within the same ms, without bumping mtime).
        insert(1, STEP_MODEL, 3, ld(20, &ld(1, b"Done: parser fixed")));
        let mut stats = SyncStats::default();
        sync_antigravity(&mut store, &roots, &home, &mut stats).unwrap();
        assert_eq!(stats.events_added, 1);

        let evs = store.read_session("conv-in", 0, Some(10), 4096, &[]).unwrap().events;
        let texts: Vec<_> = evs.iter().map(|e| (e.role.as_str(), e.content.as_str())).collect();
        assert_eq!(texts, [("user", "Fix the parser"), ("assistant", "Done: parser fixed")]);
        let sessions = store.list_sessions(None, Some("antigravity"), None, None, 10).unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].title.as_deref(), Some("Parser fix"));

        let _ = fs::remove_dir_all(&home);
    }

    #[test]
    fn antigravity_counts_actual_inserts_and_skips_reserved_manual_ids() {
        let home = env::temp_dir().join(format!("rem-ag-replay-{}", now_ms()));
        let dir = home.join(".gemini/antigravity-cli");
        let project = home.join("repo");
        fs::create_dir_all(dir.join("conversations")).unwrap();
        fs::create_dir_all(&project).unwrap();
        let project = fs::canonicalize(&project).unwrap();

        let summaries = Connection::open(dir.join("conversation_summaries.db")).unwrap();
        summaries
            .execute_batch("CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, workspace_uris TEXT)")
            .unwrap();
        for id in ["conv-live", "rem~s~spoof"] {
            summaries
                .execute(
                    "INSERT INTO conversation_summaries VALUES (?1, 'Title', ?2)",
                    params![id, format!(r#"["file://{}"]"#, project.display())],
                )
                .unwrap();
        }

        let make_conv = |name: &str| {
            let c = Connection::open(dir.join("conversations").join(format!("{name}.db"))).unwrap();
            c.execute_batch("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB)")
                .unwrap();
            c
        };
        let conv = make_conv("conv-live");
        conv.execute(
            "INSERT INTO steps VALUES (0, ?1, 3, ?2)",
            params![STEP_USER, ld(19, &ld(2, b"turn zero"))],
        )
        .unwrap();
        let spoof = make_conv("rem~s~spoof");
        spoof
            .execute(
                "INSERT INTO steps VALUES (0, ?1, 3, ?2)",
                params![STEP_USER, ld(19, &ld(2, b"spoofed"))],
            )
            .unwrap();

        let mut store = Store::open(&home.join("rem.db")).unwrap();
        // Pre-sync manual note for conv-live stays isolated in rem~s~conv-live.
        store
            .append_manual_event(
                "rem~s~conv-live",
                Some("conv-live"),
                Some("t-ag"),
                None,
                "agent",
                None,
                None,
                1000,
                None,
                "handoff",
                "pre-sync antigravity note",
                None,
            )
            .unwrap();

        let roots = vec![project.clone()];
        let mut stats = SyncStats::default();
        sync_antigravity(&mut store, &roots, &home, &mut stats).unwrap();
        assert_eq!((stats.files_ingested, stats.events_added), (1, 1));

        // Reset cursor and add step 1: step 0 is deduped, only step 1 counts as added.
        store.conn().execute("DELETE FROM ingest_cursors", []).unwrap();
        conv.execute(
            "INSERT INTO steps VALUES (1, ?1, 3, ?2)",
            params![STEP_MODEL, ld(20, &ld(1, b"turn one"))],
        )
        .unwrap();
        let mut stats2 = SyncStats::default();
        sync_antigravity(&mut store, &roots, &home, &mut stats2).unwrap();
        assert_eq!((stats2.files_ingested, stats2.events_added), (1, 1));

        // Reset cursor again with no new steps: 0 added, 0 files ingested.
        store.conn().execute("DELETE FROM ingest_cursors", []).unwrap();
        let mut stats3 = SyncStats::default();
        sync_antigravity(&mut store, &roots, &home, &mut stats3).unwrap();
        assert_eq!((stats3.files_ingested, stats3.events_added), (0, 0));

        let evs = store.read_session("conv-live", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.len(), 2);
        let ag_sessions = store.list_sessions(None, Some("antigravity"), None, None, 10).unwrap();
        assert_eq!(ag_sessions.len(), 1);
        assert_eq!(ag_sessions[0].session_id, "conv-live");

        let _ = fs::remove_dir_all(&home);
    }
}
