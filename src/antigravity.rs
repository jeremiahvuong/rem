//! Antigravity transcripts (T3 Code's Antigravity provider and the standalone CLI).
//!
//! Each conversation is its own SQLite db whose `steps` rows hold protobuf payloads. There is no
//! published schema, so we decode only the handful of fields we need:
//!   user step (14):   19.2 prompt text
//!   model step (15):  20.1 reply text, 20.7 tool calls {2 name, 3 JSON args}
//!   tool step (132):  140.2.1 result text, 140.2.6.1 result type URL
//!   every step:       5.1.1 created-at (unix seconds)
//! `conversation_summaries.db` maps each conversation to its title and workspace folders.

use crate::db::{now_ms, open_foreign, Store};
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
    if let Ok(entries) = fs::read_dir(crate::t3::userdata(home).join("providers/antigravity")) {
        dirs.extend(entries.flatten().map(|e| e.path().join("antigravity-acp")));
    }
    dirs.retain(|d| d.join("conversation_summaries.db").is_file());
    dirs
}

fn list_conversations(summaries: &Connection) -> rusqlite::Result<Vec<(String, String, String)>> {
    let mut stmt =
        summaries.prepare("SELECT conversation_id, title, workspace_uris FROM conversation_summaries")?;
    let mut rows = stmt.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let Ok(id) = row.get::<_, String>(0) else {
            continue;
        };
        if id.trim().is_empty() {
            continue;
        }
        let title = row.get::<_, Option<String>>(1).ok().flatten().unwrap_or_default();
        let uris = row.get::<_, Option<String>>(2).ok().flatten().unwrap_or_default();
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
) -> Result<(), String> {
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

    store
        .conn()
        .execute_batch("BEGIN")
        .map_err(|e| format!("begin tx failed: {e}"))?;

    let result: Result<(u64, i64, i64, usize), String> = (|| {
        let mut next_idx = start_idx as i64;
        let mut added = 0usize;
        let mut retry = false;
        let mut session_ensured = false;
        let mut session_max_ts = 0i64;
        let mut session_thread_id: Option<String> = None;
        let mut session_auto_title: Option<String> = None;
        let mut session_dirty = false;

        loop {
            let row = match rows.next() {
                Ok(Some(row)) => row,
                Ok(None) => break,
                Err(_) => {
                    retry = true;
                    break;
                }
            };
            let Ok(idx) = row.get::<_, i64>(0) else {
                retry = true;
                break;
            };
            let (Ok(step_type), Ok(status)) = (row.get::<_, i64>(1), row.get::<_, i64>(2)) else {
                // Invalid type or status with a valid index: skip malformed row without stalling.
                next_idx = idx.saturating_add(1);
                continue;
            };
            // Like a half-written JSONL line: stop at a running step and resume here next sync.
            if status < STATUS_DONE {
                next_idx = idx;
                retry = true;
                break;
            }
            if !matches!(step_type, STEP_USER | STEP_MODEL | STEP_TOOL) {
                next_idx = idx.saturating_add(1);
                continue;
            }
            let payload = match row.get::<_, Option<Vec<u8>>>(3) {
                Ok(Some(bytes)) => bytes,
                Ok(None) => {
                    next_idx = idx.saturating_add(1);
                    continue;
                }
                Err(rusqlite::Error::InvalidColumnType(..)) => {
                    if is_recent {
                        next_idx = idx;
                        retry = true;
                        break;
                    }
                    next_idx = idx.saturating_add(1);
                    continue;
                }
                Err(_) => {
                    next_idx = idx;
                    retry = true;
                    break;
                }
            };
            let (events, thread_id, created_ms, pb_err) = step_events_and_ts(step_type, &payload);
            if pb_err {
                if is_recent {
                    next_idx = idx;
                    retry = true;
                    break;
                }
                next_idx = idx.saturating_add(1);
                continue;
            }
            next_idx = idx.saturating_add(1);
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
                store.append_event(
                    id,
                    Some(next_seq),
                    ts,
                    &role,
                    tool_name.as_deref(),
                    &text,
                    files.as_deref(),
                )?;
                next_seq += 1;
                added += 1;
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
        // When retryable (running step, transient error, or recent malformed payload), save mtime=0
        // so the next sync re-checks even within the same ms or without an mtime bump.
        let cursor_mtime = if retry { 0 } else { mtime };
        save_cursor(store, &key, next_idx as u64, cursor_mtime, next_seq)?;
        Ok((next_idx as u64, cursor_mtime, next_seq, added))
    })();

    match result {
        Ok((next_idx, cursor_mtime, next_seq, added)) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit tx failed: {e}"));
            }
            cursors.insert(key, (next_idx, cursor_mtime, next_seq));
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
    let (ev, tid, _, _) = step_events_and_ts(step_type, p);
    (ev, tid)
}

/// Single-pass extraction of both timestamp (5.1.1) and step-type payload without intermediate Vecs.
/// Returns `(events, thread_id, created_ms, had_error)`; never returns partial events on decode error.
fn step_events_and_ts(step_type: i64, p: &[u8]) -> (Vec<Event>, Option<String>, Option<i64>, bool) {
    let mut out: Vec<Event> = Vec::new();
    let mut thread_id: Option<String> = None;
    let mut created_ms: Option<i64> = None;
    let mut user_seen = false;
    let mut reply_seen = false;
    let mut tool_res_text: Option<&str> = None;
    let mut tool_url: Option<&str> = None;
    let mut pb_err = false;

    let mut top = PbIter::new(p);
    for (field, wire, _, data) in top.by_ref() {
        if wire != 2 {
            continue;
        }
        if field == 5 && created_ms.is_none() {
            let mut m1 = PbIter::new(data);
            for (f1, w1, _, d1) in m1.by_ref() {
                if f1 == 1 && w1 == 2 && created_ms.is_none() {
                    let mut m2 = PbIter::new(d1);
                    for (f2, w2, v2, _) in m2.by_ref() {
                        if f2 == 1 && w2 == 0 && created_ms.is_none() {
                            match i64::try_from(v2).ok().and_then(|s| s.checked_mul(1000)) {
                                Some(ms) => created_ms = Some(ms),
                                None => pb_err = true,
                            }
                        }
                    }
                    pb_err |= m2.had_error;
                }
            }
            pb_err |= m1.had_error;
            continue;
        }
        match (step_type, field) {
            (STEP_USER, 19) if !user_seen => {
                let (found, err) = pb_first_str(data, 2);
                pb_err |= err;
                if let Some(t) = found {
                    let (cleaned, tid) = clean_user_prompt(t);
                    thread_id = tid;
                    out.push(("user".into(), None, cleaned, None));
                    user_seen = true;
                }
            }
            (STEP_MODEL, 20) => {
                let mut m = PbIter::new(data);
                for (f, w, _, d) in m.by_ref() {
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
                        let mut c = PbIter::new(d);
                        for (cf, cw, _, cd) in c.by_ref() {
                            if cw != 2 {
                                continue;
                            }
                            if cf == 2 && name.is_none() {
                                name = std::str::from_utf8(cd).ok().filter(|s| !s.is_empty());
                            } else if cf == 3 && args.is_none() {
                                args = std::str::from_utf8(cd).ok().filter(|s| !s.is_empty());
                            }
                        }
                        pb_err |= c.had_error;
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
                pb_err |= m.had_error;
            }
            (STEP_TOOL, 140) => {
                let mut t1 = PbIter::new(data);
                for (f, w, _, d) in t1.by_ref() {
                    if f == 2 && w == 2 {
                        let mut t2 = PbIter::new(d);
                        for (tf, tw, _, td) in t2.by_ref() {
                            if tw != 2 {
                                continue;
                            }
                            if tf == 1 && tool_res_text.is_none() {
                                tool_res_text = std::str::from_utf8(td).ok().filter(|s| !s.is_empty());
                            } else if tf == 6 && tool_url.is_none() {
                                let (found, err) = pb_first_str(td, 1);
                                pb_err |= err;
                                tool_url = found;
                            }
                        }
                        pb_err |= t2.had_error;
                    }
                }
                pb_err |= t1.had_error;
            }
            _ => {}
        }
    }
    pb_err |= top.had_error;
    if pb_err {
        return (Vec::new(), None, None, true);
    }
    if let Some(t) = tool_res_text {
        let tool = tool_url.and_then(|u| u.rsplit('.').next().map(str::to_string));
        out.push(("tool_result".into(), tool, t.to_string(), None));
    }
    out.retain(|e| !e.2.trim().is_empty());
    (out, thread_id, created_ms, false)
}

// --- Zero-allocation schema-less protobuf iterator ---------------------------------------------

struct PbIter<'a> {
    b: &'a [u8],
    i: usize,
    had_error: bool,
}

impl<'a> PbIter<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, i: 0, had_error: false }
    }
}

impl<'a> Iterator for PbIter<'a> {
    type Item = (u64, u64, u64, &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        while self.i < self.b.len() {
            let Some(key) = varint(self.b, &mut self.i) else {
                self.had_error = true;
                return None;
            };
            let (field, wire) = (key >> 3, key & 7);
            if field == 0 {
                self.had_error = true;
                return None;
            }
            match wire {
                0 => {
                    let Some(v) = varint(self.b, &mut self.i) else {
                        self.had_error = true;
                        return None;
                    };
                    return Some((field, wire, v, &self.b[..0]));
                }
                1 => {
                    let Some(end) = self.i.checked_add(8).filter(|&e| e <= self.b.len()) else {
                        self.had_error = true;
                        return None;
                    };
                    self.i = end;
                }
                5 => {
                    let Some(end) = self.i.checked_add(4).filter(|&e| e <= self.b.len()) else {
                        self.had_error = true;
                        return None;
                    };
                    self.i = end;
                }
                2 => {
                    let Some(n) = varint(self.b, &mut self.i) else {
                        self.had_error = true;
                        return None;
                    };
                    let Some(end) = usize::try_from(n)
                        .ok()
                        .and_then(|n| self.i.checked_add(n))
                        .filter(|&e| e <= self.b.len())
                    else {
                        self.had_error = true;
                        return None;
                    };
                    let slice = &self.b[self.i..end];
                    self.i = end;
                    return Some((field, wire, 0, slice));
                }
                _ => {
                    self.had_error = true;
                    return None;
                }
            }
        }
        None
    }
}

fn pb_first_str(b: &[u8], target_field: u64) -> (Option<&str>, bool) {
    let mut found = None;
    let mut it = PbIter::new(b);
    for (field, wire, _, data) in it.by_ref() {
        if found.is_none() && field == target_field && wire == 2 {
            if let Ok(s) = std::str::from_utf8(data) {
                if !s.is_empty() {
                    found = Some(s);
                }
            }
        }
    }
    (found, it.had_error)
}

fn varint(b: &[u8], i: &mut usize) -> Option<u64> {
    let mut r = 0u64;
    for shift in (0..64).step_by(7) {
        let x = *b.get(*i)?;
        *i += 1;
        if shift == 63 && x > 1 {
            return None;
        }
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

    fn settle_file(path: &Path) {
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(10);
        fs::File::open(path).unwrap().set_modified(old).unwrap();
    }

    #[test]
    fn antigravity_bad_rows_do_not_stall() {
        let base = env::temp_dir().join(format!("rem-ag-badrow-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let conv_path = base.join("conv.db");
        let conv = Connection::open(&conv_path).unwrap();
        conv.execute_batch(
            "CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type, status, step_payload)",
        )
        .unwrap();
        conv.execute(
            "INSERT INTO steps VALUES (0, ?1, 3, ?2)",
            params![STEP_USER, ld(19, &ld(2, b"Step 0"))],
        )
        .unwrap();
        // Invalid status (NULL), invalid step_type (TEXT), unsupported step_type (999),
        // and settled permanently malformed payload between valid steps.
        conv.execute("INSERT INTO steps VALUES (1, ?1, NULL, ?2)", params![STEP_MODEL, ld(20, &ld(1, b"skip"))])
            .unwrap();
        conv.execute("INSERT INTO steps VALUES (2, 'bad', 3, ?1)", params![ld(20, &ld(1, b"skip"))])
            .unwrap();
        conv.execute("INSERT INTO steps VALUES (3, 999, 3, 'not-a-blob')", []).unwrap();
        conv.execute(
            "INSERT INTO steps VALUES (4, ?1, 3, ?2)",
            params![STEP_MODEL, vec![0x0au8, 0x10, 0x41]], // truncated length-delimited field
        )
        .unwrap();
        conv.execute(
            "INSERT INTO steps VALUES (5, ?1, 3, ?2)",
            params![STEP_MODEL, ld(20, &ld(1, b"Step 5"))],
        )
        .unwrap();
        drop(conv);
        settle_file(&conv_path);

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_conversation(&mut store, &conv_path, "conv", "Bad rows", &mut cursors, &mut stats)
            .unwrap();

        let evs = store.read_session("conv", 0, Some(10), 4096, &[]).unwrap().events;
        let texts: Vec<&str> = evs.iter().map(|e| e.content.as_str()).collect();
        assert_eq!(texts, ["Step 0", "Step 5"]);
        let key = conv_path.to_string_lossy().to_string();
        assert_eq!(cursors[&key].0, 6);
        assert_ne!(cursors[&key].1, 0);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn antigravity_iteration_failure_retries() {
        let base = env::temp_dir().join(format!("rem-ag-itererr-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let conv_path = base.join("conv.db");
        let conv = Connection::open(&conv_path).unwrap();
        conv.execute_batch(
            "CREATE TABLE fail_flag (mode INTEGER);
             INSERT INTO fail_flag VALUES (1);
             CREATE TABLE raw_steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB);
             CREATE VIEW steps AS
                 SELECT idx,
                        step_type,
                        CASE WHEN idx = 1 AND (SELECT mode FROM fail_flag) = 1 THEN abs(-9223372036854775808) ELSE status END AS status,
                        step_payload
                 FROM raw_steps;",
        )
        .unwrap();
        conv.execute(
            "INSERT INTO raw_steps VALUES (0, ?1, 3, ?2)",
            params![STEP_USER, ld(19, &ld(2, b"First"))],
        )
        .unwrap();
        conv.execute(
            "INSERT INTO raw_steps VALUES (1, ?1, 3, ?2)",
            params![STEP_MODEL, ld(20, &ld(1, b"Second"))],
        )
        .unwrap();
        settle_file(&conv_path);
        let settled_mtime = fs::metadata(&conv_path).unwrap().modified().unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        let key = conv_path.to_string_lossy().to_string();

        // Mode 1: SQLite iteration error on step 1 -> ingests step 0, saves cursor at idx=1 with mtime=0.
        ingest_conversation(&mut store, &conv_path, "conv", "Retry", &mut cursors, &mut stats).unwrap();
        assert_eq!(store.read_session("conv", 0, Some(10), 4096, &[]).unwrap().events.len(), 1);
        assert_eq!(cursors[&key], (1, 0, 1));

        // Mode 2: unreadable idx on step 1 -> preserves idx=1 and keeps mtime=0.
        conv.execute_batch(
            "DROP VIEW steps;
             CREATE VIEW steps AS
                 SELECT CASE WHEN idx = 1 THEN 'bad-idx' ELSE idx END AS idx,
                        step_type, status, step_payload
                 FROM raw_steps;",
        )
        .unwrap();
        fs::File::open(&conv_path).unwrap().set_modified(settled_mtime).unwrap();
        ingest_conversation(&mut store, &conv_path, "conv", "Retry", &mut cursors, &mut stats).unwrap();
        assert_eq!(store.read_session("conv", 0, Some(10), 4096, &[]).unwrap().events.len(), 1);
        assert_eq!(cursors[&key], (1, 0, 1));

        // Clear fault WITHOUT bumping mtime -> retries and ingests step 1.
        conv.execute_batch(
            "DROP VIEW steps;
             CREATE VIEW steps AS SELECT idx, step_type, status, step_payload FROM raw_steps;",
        )
        .unwrap();
        fs::File::open(&conv_path).unwrap().set_modified(settled_mtime).unwrap();
        ingest_conversation(&mut store, &conv_path, "conv", "Retry", &mut cursors, &mut stats).unwrap();
        let evs = store.read_session("conv", 0, Some(10), 4096, &[]).unwrap().events;
        let texts: Vec<&str> = evs.iter().map(|e| e.content.as_str()).collect();
        assert_eq!(texts, ["First", "Second"]);
        assert_eq!(cursors[&key].0, 2);
        assert_ne!(cursors[&key].1, 0);

        drop(conv);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn antigravity_running_and_recent_malformed_steps() {
        let base = env::temp_dir().join(format!("rem-ag-recent-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let conv_path = base.join("conv.db");
        let conv = Connection::open(&conv_path).unwrap();
        conv.execute_batch(
            "CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB)",
        )
        .unwrap();
        // Step 0 valid, step 1 recent truncated payload (status DONE, mtime = now).
        conv.execute(
            "INSERT INTO steps VALUES (0, ?1, 3, ?2)",
            params![STEP_USER, ld(19, &ld(2, b"Ask"))],
        )
        .unwrap();
        let mut partial_then_corrupt = ld(20, &ld(1, b"partial-must-not-commit"));
        partial_then_corrupt.extend_from_slice(&[0x09, 0x01, 0x02]); // truncated wire-type 1 (64-bit)
        conv.execute(
            "INSERT INTO steps VALUES (1, ?1, 3, ?2)",
            params![STEP_MODEL, partial_then_corrupt],
        )
        .unwrap();
        let same_mtime = fs::metadata(&conv_path).unwrap().modified().unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        let key = conv_path.to_string_lossy().to_string();

        // Recent malformed step retries at idx=1 with mtime=0 and commits NO partial event.
        ingest_conversation(&mut store, &conv_path, "conv", "Recent", &mut cursors, &mut stats).unwrap();
        assert_eq!(store.read_session("conv", 0, Some(10), 4096, &[]).unwrap().events.len(), 1);
        assert_eq!(cursors[&key], (1, 0, 1));

        // Now step 1 becomes a running step at idx=1 (still same mtime) -> stays retryable at idx=1.
        conv.execute(
            "INSERT OR REPLACE INTO steps VALUES (1, ?1, 2, ?2)",
            params![STEP_MODEL, ld(20, &ld(1, b"streaming"))],
        )
        .unwrap();
        fs::File::open(&conv_path).unwrap().set_modified(same_mtime).unwrap();
        ingest_conversation(&mut store, &conv_path, "conv", "Recent", &mut cursors, &mut stats).unwrap();
        assert_eq!(cursors[&key], (1, 0, 1));

        // Step 1 finishes with valid payload at the exact same timestamp -> ingested cleanly.
        conv.execute(
            "INSERT OR REPLACE INTO steps VALUES (1, ?1, 3, ?2)",
            params![STEP_MODEL, ld(20, &ld(1, b"Complete"))],
        )
        .unwrap();
        fs::File::open(&conv_path).unwrap().set_modified(same_mtime).unwrap();
        ingest_conversation(&mut store, &conv_path, "conv", "Recent", &mut cursors, &mut stats).unwrap();
        let evs = store.read_session("conv", 0, Some(10), 4096, &[]).unwrap().events;
        let texts: Vec<&str> = evs.iter().map(|e| e.content.as_str()).collect();
        assert_eq!(texts, ["Ask", "Complete"]);
        assert_eq!(cursors[&key].0, 2);

        drop(conv);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn protobuf_truncation_and_overflow() {
        // Truncated wire-type 1 (needs 8 bytes, only 3).
        let mut it = PbIter::new(&[(1 << 3) | 1, 1, 2, 3]);
        assert!(it.next().is_none());
        assert!(it.had_error);

        // Truncated wire-type 5 (needs 4 bytes, only 2).
        let mut it = PbIter::new(&[(1 << 3) | 5, 1, 2]);
        assert!(it.next().is_none());
        assert!(it.had_error);

        // Truncated length-delimited field.
        let mut it = PbIter::new(&[(1 << 3) | 2, 10, b'a', b'b']);
        assert!(it.next().is_none());
        assert!(it.had_error);

        // Overflowing 64-bit varint (10th byte has high bits > 1).
        let over_varint = [0x08, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];
        let mut it = PbIter::new(&over_varint);
        assert!(it.next().is_none());
        assert!(it.had_error);

        // Nested truncated payload inside STEP_MODEL (valid reply followed by truncated tool call)
        // must report error and return zero partial events.
        let bad_nested = ld(20, &[ld(1, b"ok"), vec![(7 << 3) | 2, 20, b'x']].concat());
        let (evs, _, _, err) = step_events_and_ts(STEP_MODEL, &bad_nested);
        assert!(err);
        assert!(evs.is_empty());

        // Overflowing timestamp (u64::MAX seconds * 1000) must not panic and must reject partial events.
        let bad_ts = [created(u64::MAX), ld(19, &ld(2, b"Hello"))].concat();
        let (evs, _, ts, err) = step_events_and_ts(STEP_USER, &bad_ts);
        assert!(err);
        assert!(evs.is_empty());
        assert_eq!(ts, None);
    }

    #[test]
    fn antigravity_bad_summary_is_isolated() {
        let base = env::temp_dir().join(format!("rem-ag-sum-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let path = base.join("conversation_summaries.db");
        let db = Connection::open(&path).unwrap();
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
                ("ok-full".to_string(), "Good Title".to_string(), r#"["file:///repo"]"#.to_string()),
            ]
        );
        drop(db);
        let _ = fs::remove_dir_all(&base);
    }
}
