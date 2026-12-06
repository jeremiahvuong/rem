//! Antigravity transcripts (T3 Code's Antigravity provider and the standalone CLI).
//!
//! Each conversation is its own SQLite db whose `steps` rows hold protobuf payloads. There is no
//! published schema, so we decode only the handful of fields we need:
//!   user step (14):   19.2 prompt text
//!   model step (15):  20.1 reply text, 20.7 tool calls {2 name, 3 JSON args}
//!   tool step (132):  140.2.1 result text, 140.2.6.1 result type URL
//!   every step:       5.1.1 created-at (unix seconds)
//! `conversation_summaries.db` maps each conversation to its title and workspace folders.

use crate::db::{now_ms, Store};
use crate::sync::{
    clean_user_prompt, extract_file_paths_from_json, file_mtime_and_len, first_line_title,
    get_cursor, path_matches_project, save_cursor, SyncStats,
};
use rusqlite::{Connection, OpenFlags};
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

const STEP_USER: i64 = 14;
const STEP_MODEL: i64 = 15;
const STEP_TOOL: i64 = 132;
/// Steps below this status are still running; 3 is done and higher values are errors/cancels.
const STATUS_DONE: i64 = 3;

type Event = (String, Option<String>, String, Option<String>); // (role, tool_name, text, files)

pub fn sync_antigravity(
    store: &mut Store,
    known_roots: &[PathBuf],
    home: &Path,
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
            let uris: Vec<String> = serde_json::from_str(&uris).unwrap_or_default();
            let in_project = uris
                .iter()
                .filter_map(|u| u.strip_prefix("file://"))
                .any(|p| path_matches_project(&p.replace("%20", " "), known_roots));
            if !in_project {
                continue;
            }
            stats.files_scanned += 1;
            let db = dir.join("conversations").join(format!("{id}.db"));
            ingest_conversation(store, &db, &id, &title, stats)?;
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

/// Open another app's SQLite db without creating or changing any file next to it.
/// With no `-wal` file every page is in the main file, so `immutable` reads it with no locks or
/// sidecars (a plain read-only open would create `-wal`/`-shm` in Antigravity's folder). While
/// Antigravity has the db open, its `-wal`/`-shm` exist and a normal read-only open shares them.
fn open_foreign(path: &Path) -> Option<Connection> {
    let wal_exists = Path::new(&format!("{}-wal", path.display())).exists();
    let p = path
        .to_string_lossy()
        .replace('%', "%25")
        .replace('?', "%3f")
        .replace('#', "%23");
    let mode = if wal_exists { "mode=ro" } else { "immutable=1" };
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
        | OpenFlags::SQLITE_OPEN_URI
        | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let c = Connection::open_with_flags(format!("file:{p}?{mode}"), flags).ok()?;
    c.busy_timeout(Duration::from_millis(500)).ok()?;
    c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(())).ok()?;
    Some(c)
}

fn ingest_conversation(
    store: &mut Store,
    db: &Path,
    id: &str,
    title: &str,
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
    let (start_idx, prev_mtime, mut next_seq) = get_cursor(store, &key).unwrap_or((0, 0, 0));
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
            let (events, thread_id) = step_events(step_type, &payload);
            if events.is_empty() && thread_id.is_none() {
                continue;
            }
            let ts = pb_varint(&payload, &[5, 1, 1]).map_or(mtime, |s| s as i64 * 1000);
            let auto_title = if title.is_none() {
                events
                    .iter()
                    .find(|(r, _, _, _)| r == "user")
                    .map(|(_, _, text, _)| first_line_title(text))
                    .filter(|t| !t.is_empty())
            } else {
                None
            };
            let (sess_title, overwrite) = match title {
                Some(t) => (Some(t), true),
                None => (auto_title.as_deref(), false),
            };
            store.upsert_session(id, thread_id.as_deref(), "antigravity", None, None, ts, sess_title, overwrite)?;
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
        // When stopped on a running step, save mtime=0 so the next sync re-checks even within the same ms.
        let cursor_mtime = if stopped_on_running { 0 } else { mtime };
        save_cursor(store, &key, next_idx as u64, cursor_mtime, next_seq)?;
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

fn step_events(step_type: i64, p: &[u8]) -> (Vec<Event>, Option<String>) {
    let mut out: Vec<Event> = Vec::new();
    let mut thread_id: Option<String> = None;
    match step_type {
        STEP_USER => {
            if let Some(t) = pb_str(p, &[19, 2]) {
                let (cleaned, tid) = clean_user_prompt(&t);
                thread_id = tid;
                out.push(("user".into(), None, cleaned, None));
            }
        }
        STEP_MODEL => {
            if let Some(t) = pb_str(p, &[20, 1]) {
                out.push(("assistant".into(), None, t, None));
            }
            for call in pb_bytes(p, &[20, 7]) {
                let name = pb_str(call, &[2]).unwrap_or_else(|| "tool".into());
                let args = pb_str(call, &[3]).unwrap_or_default();
                let files = serde_json::from_str::<Value>(&args)
                    .ok()
                    .and_then(|v| extract_file_paths_from_json(&v));
                out.push(("tool_call".into(), Some(name.clone()), format!("{name}: {args}"), files));
            }
        }
        STEP_TOOL => {
            if let Some(t) = pb_str(p, &[140, 2, 1]) {
                // e.g. "type.googleapis.com/exa.cortex.core.tools.RunCommand" -> "RunCommand"
                let tool = pb_str(p, &[140, 2, 6, 1])
                    .and_then(|u| u.rsplit('.').next().map(str::to_string));
                out.push(("tool_result".into(), tool, t, None));
            }
        }
        _ => {}
    }
    out.retain(|e| !e.2.trim().is_empty());
    (out, thread_id)
}

// --- Minimal schema-less protobuf reader -------------------------------------------------------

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

/// Top-level fields of a message as (field number, wire type, varint value, bytes value).
/// Stops quietly at malformed input and returns what it parsed so far.
fn pb_fields(b: &[u8]) -> Vec<(u64, u64, u64, &[u8])> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let Some(key) = varint(b, &mut i) else { break };
        let (field, wire) = (key >> 3, key & 7);
        match wire {
            0 => match varint(b, &mut i) {
                Some(v) => out.push((field, wire, v, &b[..0])),
                None => break,
            },
            1 => i += 8,
            5 => i += 4,
            2 => {
                let Some(n) = varint(b, &mut i) else { break };
                let Some(end) = i.checked_add(n as usize).filter(|&e| e <= b.len()) else {
                    break;
                };
                out.push((field, wire, 0, &b[i..end]));
                i = end;
            }
            _ => break,
        }
    }
    out
}

/// Every length-delimited value at `path`, following repeated fields at each level.
fn pb_bytes<'a>(b: &'a [u8], path: &[u64]) -> Vec<&'a [u8]> {
    let Some((&first, rest)) = path.split_first() else {
        return vec![b];
    };
    pb_fields(b)
        .into_iter()
        .filter(|f| f.0 == first && f.1 == 2)
        .flat_map(|f| pb_bytes(f.3, rest))
        .collect()
}

fn pb_str(b: &[u8], path: &[u64]) -> Option<String> {
    pb_bytes(b, path)
        .into_iter()
        .find_map(|v| std::str::from_utf8(v).ok().filter(|s| !s.is_empty()))
        .map(str::to_string)
}

fn pb_varint(b: &[u8], path: &[u64]) -> Option<u64> {
    let (&last, parent) = path.split_last()?;
    pb_bytes(b, parent)
        .into_iter()
        .flat_map(pb_fields)
        .find(|f| f.0 == last && f.1 == 0)
        .map(|f| f.2)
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

        let evs = store.read_session("conv-in", 0, 10, 4096).unwrap();
        let texts: Vec<_> = evs.iter().map(|e| (e.role.as_str(), e.content.as_str())).collect();
        assert_eq!(texts, [("user", "Fix the parser"), ("assistant", "Done: parser fixed")]);
        let sessions = store.list_sessions(None, Some("antigravity"), None, None, 10).unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].title.as_deref(), Some("Parser fix"));

        let _ = fs::remove_dir_all(&home);
    }
}
