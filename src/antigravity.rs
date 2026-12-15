//! Antigravity transcripts (T3 Code provider and standalone CLI).
//! Steps hold protobuf payloads:
//!   user (14):  19.2 prompt text
//!   model (15): 20.1 reply text, 20.7 tool calls {2 name, 3 JSON args}
//!   tool (132): 140.2.1 result text, 140.2.6.1 result type URL
//!   all steps:  5.1.1 created-at (unix seconds)

use crate::db::{is_manual_session_id, now_ms, open_foreign, AppendError, Cursor, Store, Transcript};
use crate::sync::{
    clean_user_prompt, file_mtime_and_len, tool_call, CursorMap, ExtractedEvent as Event,
    PendingSession, ProjectMatcher, SyncStats,
};
use rusqlite::types::ValueRef;
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

const STEP_USER: i64 = 14;
const STEP_MODEL: i64 = 15;
const STEP_TOOL: i64 = 132;
const STATUS_DONE: i64 = 3;

pub(crate) fn sync_antigravity_with_cache(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    adopted: &HashSet<String>,
    home: &Path,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let mut dirs = vec![home.join(".gemini/antigravity-cli")];
    if let Ok(entries) = fs::read_dir(crate::t3::userdata(home).join("providers/antigravity")) {
        dirs.extend(entries.flatten().map(|e| e.path().join("antigravity-acp")));
    }
    for dir in dirs.into_iter().filter(|d| d.join("conversation_summaries.db").is_file()) {
        let Some(convs) = open_foreign(&dir.join("conversation_summaries.db")).and_then(|s| {
            let mut stmt = s.prepare("SELECT conversation_id, title, workspace_uris FROM conversation_summaries").ok()?;
            let mut rows = stmt.query([]).ok()?;
            let mut out: Vec<(String, String, String)> = Vec::new();
            while let Some(r) = rows.next().ok()? {
                let Ok(id) = r.get::<_, String>(0) else { continue };
                if !id.trim().is_empty() {
                    out.push((id, r.get(1).unwrap_or_default(), r.get(2).unwrap_or_default()));
                }
            }
            Some(out)
        }) else {
            continue;
        };
        for (id, title, uris) in convs {
            if is_manual_session_id(&id) {
                continue;
            }
            let include = adopted.contains(&id)
                || serde_json::from_str::<Vec<String>>(&uris)
                    .unwrap_or_default()
                    .iter()
                    .filter_map(|u| u.strip_prefix("file://"))
                    .any(|p| matcher.matches(&p.replace("%20", " ")));
            if !include {
                continue;
            }
            stats.files_scanned += 1;
            let db = dir.join("conversations").join(format!("{id}.db"));
            let res = ingest_conversation(store, &db, &id, &title, cursors, stats);
            stats.finish_file(res)?;
        }
    }
    Ok(())
}

fn ingest_conversation(
    store: &mut Store,
    db: &Path,
    id: &str,
    title: &str,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), AppendError> {
    let wal = PathBuf::from(format!("{}-wal", db.display()));
    let Some(mtime) = [db, wal.as_path()]
        .iter()
        .filter_map(|p| file_mtime_and_len(p).map(|(m, _)| m))
        .max()
    else {
        return Ok(());
    };
    let key = db.to_string_lossy().into_owned();
    let (start_idx, prev_mtime, next_seq) = cursors
        .get(&key)
        .map(|c| (c.offset, c.mtime, c.seq))
        .unwrap_or_default();
    let is_recent = now_ms().saturating_sub(mtime) < 2_000;
    if prev_mtime != 0 && prev_mtime == mtime && !is_recent {
        return Ok(());
    }
    let Some(conn) = open_foreign(db) else { return Ok(()) };
    let Ok(mut stmt) = conn.prepare("SELECT idx, step_type, status, step_payload FROM steps WHERE idx >= ?1 ORDER BY idx") else {
        return Ok(());
    };
    let Ok(mut rows) = stmt.query([start_idx as i64]) else { return Ok(()) };
    let mut session = PendingSession::new("antigravity");
    if !title.is_empty() {
        session.custom_title(title);
    }

    let tx = store.conn().unchecked_transaction()?;
    let mut source = Transcript::new(store, &key, next_seq);
    let (mut next_idx, mut added) = (start_idx as i64, 0usize);

    let cursor_mtime = loop {
        let row = match rows.next() {
            Ok(Some(r)) => r,
            // Recent files are always reprobed. Defer mtime-only writes until they settle.
            Ok(None) if is_recent && prev_mtime != 0 && next_idx == start_idx as i64 => return Ok(()),
            Ok(None) => break mtime,
            Err(_) => break 0,
        };
        let Ok(idx) = row.get::<_, i64>(0) else { break 0 };
        next_idx = idx.saturating_add(1);
        let (Ok(step_type), Ok(status)) = (row.get::<_, i64>(1), row.get::<_, i64>(2)) else {
            continue;
        };
        if status < STATUS_DONE {
            next_idx = idx;
            break 0;
        }
        if !matches!(step_type, STEP_USER | STEP_MODEL | STEP_TOOL) {
            continue;
        }
        let decoded = match row.get_ref(3) {
            Ok(ValueRef::Blob(b)) => decode_step(step_type, b),
            Ok(ValueRef::Null) => continue,
            Ok(_) => Err(()),
            Err(_) => {
                next_idx = idx;
                break 0;
            }
        };
        let Ok((events, thread_id, created_ms)) = decoded else {
            if !is_recent {
                continue;
            }
            next_idx = idx;
            break 0;
        };
        if events.is_empty() && thread_id.is_none() {
            continue;
        }
        session.record(store, id, created_ms.unwrap_or(mtime), thread_id, &events)?;
        added += source.ingest(id, idx as u64, created_ms, mtime, events)?;
    };
    session.flush(store, id)?;
    let cursor = Cursor {
        offset: next_idx as u64,
        mtime: cursor_mtime,
        seq: source.next_seq,
        ..Cursor::default()
    };
    if added == 0 && cursors.get(&key) == Some(&cursor) {
        return Ok(());
    }
    Ok(cursor.commit(tx, key, cursors, stats, added)?)
}

type Step = (Vec<Event>, Option<String>, Option<i64>);

fn decode_step(step_type: i64, p: &[u8]) -> Result<Step, ()> {
    let (mut out, mut thread_id, mut created_ms) = (Vec::new(), None, None);
    let (mut reply_seen, mut tool_text, mut tool_url) = (false, None, None);
    let mut step = Pb(p);
    while let Some((field, data)) = step.bytes()? {
        let mut msg = Pb(data);
        match (step_type, field) {
            (_, 5) if created_ms.is_none() => {
                while let Some((f, d)) = msg.bytes()? {
                    if f == 1 {
                        let mut ts = Pb(d);
                        while let Some((n, val)) = ts.field()? {
                            if let (1, Wire::Int(secs), None) = (n, val, created_ms) {
                                created_ms = Some(i64::try_from(secs).map_err(|_| ())?.checked_mul(1000).ok_or(())?);
                            }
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
                        let (mut call, mut name, mut args) = (Pb(d), None, None);
                        while let Some((n, b)) = call.bytes()? {
                            match n {
                                2 if name.is_none() => name = nonempty_str(b),
                                3 if args.is_none() => args = nonempty_str(b),
                                _ => {}
                            }
                        }
                        out.push(tool_call(Some(name.unwrap_or("tool")), args.unwrap_or_default()));
                    }
                }
            }
            (STEP_TOOL, 140) => {
                while let Some((f, d)) = msg.bytes()? {
                    if f == 2 {
                        let mut res = Pb(d);
                        while let Some((n, b)) = res.bytes()? {
                            match n {
                                1 if tool_text.is_none() => tool_text = nonempty_str(b),
                                6 if tool_url.is_none() => tool_url = Pb(b).first_str(1)?,
                                _ => {}
                            }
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

struct Pb<'a>(&'a [u8]);
enum Wire<'a> {
    Int(u64),
    Bytes(&'a [u8]),
}

impl<'a> Pb<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], ()> {
        let (v, rest) = self.0.split_at_checked(n).ok_or(())?;
        self.0 = rest;
        Ok(v)
    }

    fn varint(&mut self) -> Result<u64, ()> {
        let mut v = 0;
        for shift in (0..64).step_by(7) {
            let b = self.take(1)?[0];
            if shift == 63 && b > 1 {
                return Err(());
            }
            v |= u64::from(b & 0x7f) << shift;
            if b < 0x80 {
                return Ok(v);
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
                1 => { self.take(8)?; }
                5 => { self.take(4)?; }
                _ => return Err(()),
            }
        }
        Ok(None)
    }

    fn bytes(&mut self) -> Result<Option<(u64, &'a [u8])>, ()> {
        while let Some((f, v)) = self.field()? {
            if let Wire::Bytes(d) = v {
                return Ok(Some((f, d)));
            }
        }
        Ok(None)
    }

    fn first_str(&mut self, target: u64) -> Result<Option<&'a str>, ()> {
        let mut found = None;
        while let Some((f, b)) = self.bytes()? {
            if f == target && found.is_none() {
                found = nonempty_str(b);
            }
        }
        Ok(found)
    }
}
