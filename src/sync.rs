use crate::db::Store;
use crate::project::ProjectContext;
use rusqlite::params;
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

pub(crate) type CursorMap = HashMap<String, (u64, i64, i64)>;

#[derive(Debug, Default, Serialize)]
pub struct SyncStats {
    pub files_scanned: usize,
    pub files_ingested: usize,
    pub events_added: usize,
}

pub fn sync_project_transcripts(
    store: &mut Store,
    ctx: &mut ProjectContext,
) -> Result<SyncStats, String> {
    let Ok(home) = env::var("HOME") else {
        return Ok(SyncStats::default());
    };
    let home = PathBuf::from(home);
    let state_db = crate::t3::state_db_path(&home);
    ctx.refresh_worktrees();
    let known_roots = store.record_and_load_roots(&ctx.worktree_roots);
    let mut cursors = store.load_all_cursors();
    let mut path_match_cache: HashMap<String, bool> = HashMap::new();
    let mut stats = SyncStats::default();

    for _ in 0..4 {
        let (adopted, mut owners, newly_visible_adopted) =
            crate::t3::adopted_sessions_for_sync(store, &state_db, &known_roots);
        if newly_visible_adopted {
            invalidate_skipped_in_memory(&mut cursors);
        }
        sync_claude_code(store, &known_roots, &adopted, &home, &mut cursors, &mut stats)?;
        sync_codex(
            store,
            &known_roots,
            &adopted.ids,
            &home,
            &mut cursors,
            &mut path_match_cache,
            &mut stats,
        )?;
        crate::antigravity::sync_antigravity_with_cache(
            store,
            &known_roots,
            &adopted.ids,
            &home,
            &mut cursors,
            &mut path_match_cache,
            &mut stats,
        )?;

        // A side chat in another project can start without appending to the parent transcript.
        if !crate::t3::fill_and_adopt_with_owners(store, &state_db, &known_roots, owners.take()) {
            break;
        }
        invalidate_skipped_in_memory(&mut cursors);
    }

    Ok(stats)
}

fn invalidate_skipped_in_memory(cursors: &mut CursorMap) {
    for (_, mtime, seq) in cursors.values_mut() {
        if *seq == 0 {
            *mtime = 0;
        }
    }
}

pub(crate) fn file_mtime_and_len(path: &Path) -> Option<(i64, u64)> {
    let meta = fs::metadata(path).ok()?;
    let mtime_ms = meta
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_millis() as i64;
    Some((mtime_ms, meta.len()))
}

pub(crate) fn save_cursor(
    store: &Store,
    file_path: &str,
    byte_offset: u64,
    mtime_ms: i64,
    next_seq: i64,
) -> Result<(), String> {
    let mut stmt = store
        .conn()
        .prepare_cached(
            "INSERT INTO ingest_cursors (file_path, byte_offset, mtime_ms, next_seq)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(file_path) DO UPDATE SET
               byte_offset = excluded.byte_offset,
               mtime_ms = excluded.mtime_ms,
               next_seq = excluded.next_seq",
        )
        .map_err(|e| format!("save_cursor prepare failed: {e}"))?;
    stmt.execute(params![file_path, byte_offset as i64, mtime_ms, next_seq])
        .map_err(|e| format!("save_cursor failed: {e}"))?;
    Ok(())
}

/// Persist a skipped-foreign cursor (`next_seq = 0`) without clobbering a concurrent ingestion
/// (`next_seq != 0`). Returns whether the row was inserted or updated.
fn save_skipped_cursor(
    store: &Store,
    file_path: &str,
    byte_offset: u64,
    mtime_ms: i64,
) -> Result<bool, String> {
    let mut stmt = store
        .conn()
        .prepare_cached(
            "INSERT INTO ingest_cursors (file_path, byte_offset, mtime_ms, next_seq)
             VALUES (?1, ?2, ?3, 0)
             ON CONFLICT(file_path) DO UPDATE SET
               byte_offset = excluded.byte_offset,
               mtime_ms = excluded.mtime_ms,
               next_seq = 0
             WHERE ingest_cursors.next_seq = 0",
        )
        .map_err(|e| format!("save_skipped_cursor prepare failed: {e}"))?;
    let changed = stmt
        .execute(params![file_path, byte_offset as i64, mtime_ms])
        .map_err(|e| format!("save_skipped_cursor failed: {e}"))?;
    Ok(changed > 0)
}

enum Resume {
    At(u64, i64),
    ProbeError,
}

/// Verify JSONL line-boundary continuity before resuming a saved cursor.
/// Leaves `reader` positioned at the returned offset (filling the 64 KB buffer on probe).
fn prepare_resume<R: Read + Seek>(
    reader: &mut BufReader<R>,
    min_offset: u64,
    len: u64,
    mtime_ms: i64,
    start_offset: u64,
    prev_mtime: i64,
    prev_seq: i64,
) -> Resume {
    if start_offset == 0
        || len < start_offset
        || start_offset < min_offset
        || (len == start_offset && prev_mtime != mtime_ms)
    {
        return Resume::At(min_offset, 0);
    }
    if reader.seek(SeekFrom::Start(start_offset - 1)).is_err() {
        return Resume::ProbeError;
    }
    let mut prev_byte = [0u8; 1];
    match reader.read_exact(&mut prev_byte) {
        Ok(()) if prev_byte[0] == b'\n' => Resume::At(start_offset, prev_seq),
        Ok(()) => {
            if reader.seek(SeekFrom::Start(min_offset)).is_err() {
                return Resume::ProbeError;
            }
            Resume::At(min_offset, 0)
        }
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
            if reader.seek(SeekFrom::Start(min_offset)).is_err() {
                return Resume::ProbeError;
            }
            Resume::At(min_offset, 0)
        }
        Err(_) => Resume::ProbeError,
    }
}

/// Claude Code encodes project paths by replacing any non-alphanumeric char (other than `-`) with `-`.
fn encode_claude_project_dir(path: &Path) -> String {
    path.to_string_lossy()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' {
                c
            } else {
                '-'
            }
        })
        .collect()
}

fn sync_claude_code(
    store: &mut Store,
    known_roots: &[PathBuf],
    adopted: &crate::t3::Adopted,
    home: &Path,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let projects_root = home.join(".claude/projects");
    if !projects_root.is_dir() {
        return Ok(());
    }

    let mut dirs_to_check = BTreeSet::new();
    for root in known_roots {
        let candidate = projects_root.join(encode_claude_project_dir(root));
        if candidate.is_dir() {
            dirs_to_check.insert(candidate);
        }
    }

    let mut files = Vec::new();
    for dir in &dirs_to_check {
        collect_jsonl_recursive(dir, &mut files);
    }
    // Adopted threads ran in other folders: take only their `<id>.jsonl` and `<id>/subagents/`.
    for root in &adopted.roots {
        let dir = projects_root.join(encode_claude_project_dir(root));
        if dirs_to_check.contains(&dir) {
            continue;
        }
        for id in &adopted.ids {
            let log = dir.join(format!("{id}.jsonl"));
            if log.is_file() {
                files.push(log);
            }
            collect_jsonl_recursive(&dir.join(id), &mut files);
        }
    }

    for path in files {
        stats.files_scanned += 1;
        ingest_claude_file(store, &path, cursors, stats)?;
    }
    Ok(())
}

struct PendingSession {
    thread_id: Option<String>,
    branch: Option<String>,
    max_ts: i64,
    title: Option<String>,
    overwrite_title: bool,
    dirty: bool,
}

fn ingest_claude_file(
    store: &mut Store,
    path: &Path,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let Some((mtime_ms, len)) = file_mtime_and_len(path) else {
        return Ok(());
    };
    let key = path.to_string_lossy().to_string();
    let (start_offset, prev_mtime, prev_seq) = cursors.get(&key).copied().unwrap_or((0, 0, 0));
    if start_offset == len && prev_mtime == mtime_ms && prev_mtime != 0 {
        return Ok(());
    }
    let Ok(file) = File::open(path) else {
        return Ok(());
    };
    let fallback_sid = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("claude-session")
        .to_string();
    ingest_claude_reader(
        store,
        &key,
        &fallback_sid,
        BufReader::with_capacity(64 * 1024, file),
        len,
        mtime_ms,
        start_offset,
        prev_mtime,
        prev_seq,
        cursors,
        stats,
    )
}

#[allow(clippy::too_many_arguments)]
fn ingest_claude_reader<R: Read + Seek>(
    store: &mut Store,
    key: &str,
    fallback_sid: &str,
    mut reader: BufReader<R>,
    len: u64,
    mtime_ms: i64,
    start_offset: u64,
    prev_mtime: i64,
    prev_seq: i64,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let Resume::At(seek_to, mut next_seq) =
        prepare_resume(&mut reader, 0, len, mtime_ms, start_offset, prev_mtime, prev_seq)
    else {
        return Ok(());
    };

    store
        .conn()
        .execute_batch("BEGIN")
        .map_err(|e| format!("begin tx failed: {e}"))?;

    let result: Result<(u64, i64, i64, usize), String> = (|| {
        let mut buf = Vec::new();
        let mut offset = seek_to;
        let mut added_here = 0usize;
        let mut read_error = false;
        let mut sessions: HashMap<String, PendingSession> = HashMap::new();

        loop {
            buf.clear();
            let n = match reader.read_until(b'\n', &mut buf) {
                Ok(n) => n,
                Err(_) => {
                    read_error = true;
                    break;
                }
            };
            if n == 0 {
                break;
            }
            // Don't consume a half-written trailing line; wait until the writer flushes '\n'.
            if buf.last() != Some(&b'\n') {
                break;
            }
            offset += n as u64;
            let Ok(line) = std::str::from_utf8(&buf) else {
                continue;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            // Fast pre-filter: skip progress/system/snapshot lines without full JSON DOM parsing.
            if !trimmed.contains("\"user\"")
                && !trimmed.contains("\"assistant\"")
                && !trimmed.contains("\"custom-title\"")
            {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };

            let kind = val.get("type").and_then(Value::as_str).unwrap_or("");
            if kind != "user" && kind != "assistant" && kind != "custom-title" {
                continue;
            }

            let base_sid = val
                .get("sessionId")
                .and_then(Value::as_str)
                .unwrap_or(fallback_sid);
            // Subagent files share their parent's sessionId; namespace with agentId to avoid seq collisions.
            let sid = match val.get("agentId").and_then(Value::as_str) {
                Some(aid) if !aid.is_empty() => format!("{base_sid}:subagent:{aid}"),
                _ => base_sid.to_string(),
            };

            let branch = val.get("gitBranch").and_then(Value::as_str);
            let ts = val
                .get("sentAtMs")
                .and_then(Value::as_i64)
                .or_else(|| parse_iso_ms(val.get("timestamp").and_then(Value::as_str)))
                .unwrap_or(mtime_ms);

            if kind == "custom-title" {
                if let Some(title) = val.get("customTitle").and_then(Value::as_str) {
                    if let Some(ps) = sessions.get_mut(&sid) {
                        ps.title = Some(title.to_string());
                        ps.overwrite_title = true;
                        ps.max_ts = ps.max_ts.max(ts);
                        if let Some(b) = branch {
                            ps.branch = Some(b.to_string());
                        }
                        ps.dirty = true;
                    } else {
                        store.upsert_session(
                            &sid,
                            None,
                            "claude-code",
                            branch,
                            None,
                            ts,
                            Some(title),
                            true,
                        )?;
                        sessions.insert(
                            sid,
                            PendingSession {
                                thread_id: None,
                                branch: branch.map(str::to_string),
                                max_ts: ts,
                                title: Some(title.to_string()),
                                overwrite_title: true,
                                dirty: false,
                            },
                        );
                    }
                }
                continue;
            }

            let Some(msg) = val.get("message") else {
                continue;
            };
            let msg_role = msg.get("role").and_then(Value::as_str).unwrap_or(kind);
            let content_val = msg.get("content");

            let (cleaned, thread_id) = extract_claude_content(msg_role, content_val);
            if cleaned.is_empty() && thread_id.is_none() {
                continue;
            }

            // Only derive an automatic title from actual user text, never from tool_result blocks.
            let auto_title = cleaned
                .iter()
                .find(|(r, _, _, _)| r == "user")
                .map(|(_, _, text, _)| first_line_title(text))
                .filter(|t| !t.is_empty());

            if let Some(ps) = sessions.get_mut(&sid) {
                if ts > ps.max_ts {
                    ps.max_ts = ts;
                    ps.dirty = true;
                }
                if let Some(tid) = thread_id {
                    if ps.thread_id.as_deref() != Some(tid.as_str()) {
                        ps.thread_id = Some(tid);
                        ps.dirty = true;
                    }
                }
                if let Some(b) = branch {
                    if ps.branch.as_deref() != Some(b) {
                        ps.branch = Some(b.to_string());
                        ps.dirty = true;
                    }
                }
                if ps.title.is_none() && auto_title.is_some() {
                    ps.title = auto_title;
                    ps.dirty = true;
                }
            } else {
                store.upsert_session(
                    &sid,
                    thread_id.as_deref(),
                    "claude-code",
                    branch,
                    None,
                    ts,
                    auto_title.as_deref(),
                    false,
                )?;
                sessions.insert(
                    sid.clone(),
                    PendingSession {
                        thread_id,
                        branch: branch.map(str::to_string),
                        max_ts: ts,
                        title: auto_title,
                        overwrite_title: false,
                        dirty: false,
                    },
                );
            }

            for (ev_role, tool_name, text, files) in cleaned {
                store.append_event(
                    &sid,
                    Some(next_seq),
                    ts,
                    &ev_role,
                    tool_name.as_deref(),
                    &text,
                    files.as_deref(),
                )?;
                next_seq += 1;
                added_here += 1;
            }
        }

        for (sid, ps) in sessions {
            if ps.dirty {
                store.upsert_session(
                    &sid,
                    ps.thread_id.as_deref(),
                    "claude-code",
                    ps.branch.as_deref(),
                    None,
                    ps.max_ts,
                    ps.title.as_deref(),
                    ps.overwrite_title,
                )?;
            }
        }

        let cursor_mtime = if read_error { 0 } else { mtime_ms };
        save_cursor(store, key, offset, cursor_mtime, next_seq)?;
        Ok((offset, cursor_mtime, next_seq, added_here))
    })();

    match result {
        Ok((offset, cursor_mtime, next_seq, added_here)) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit tx failed: {e}"));
            }
            cursors.insert(key.to_string(), (offset, cursor_mtime, next_seq));
            if added_here > 0 {
                stats.files_ingested += 1;
                stats.events_added += added_here;
            }
            Ok(())
        }
        Err(e) => {
            let _ = store.conn().execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

type ExtractedEvent = (String, Option<String>, String, Option<String>);

/// Splits a Claude message into events. User text is cleaned (T3 wrappers, handoff replay) *before*
/// attachment markers are added, so markers are never stripped and never lead a title. Markers trail
/// the next non-empty text block, else the last one, else become a standalone event.
fn extract_claude_content(
    msg_role: &str,
    content: Option<&Value>,
) -> (Vec<ExtractedEvent>, Option<String>) {
    let mut thread_id = None;
    let mut clean = |t: &str| -> String {
        if msg_role != "user" {
            return t.to_string();
        }
        let (c, tid) = clean_user_prompt(t);
        if thread_id.is_none() {
            thread_id = tid;
        }
        c
    };
    let mut out: Vec<ExtractedEvent> = Vec::new();
    let mut pending: Vec<String> = Vec::new();
    let mut last_text: Option<usize> = None;

    match content {
        Some(Value::String(s)) => {
            let t = clean(s);
            if !t.trim().is_empty() {
                out.push((msg_role.to_string(), None, t, None));
            }
        }
        Some(Value::Array(arr)) => {
            for block in arr {
                match block.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text" => {
                        let Some(t) = block.get("text").and_then(Value::as_str) else {
                            continue;
                        };
                        let t = clean(t);
                        if t.trim().is_empty() {
                            continue;
                        }
                        last_text = Some(out.len());
                        out.push((msg_role.to_string(), None, append_markers(t, pending.drain(..)), None));
                    }
                    "tool_use" => {
                        let name = block
                            .get("name")
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        let input = block.get("input");
                        let files = input.and_then(extract_file_paths_from_json);
                        let input_str = input
                            .and_then(|v| serde_json::to_string(v).ok())
                            .unwrap_or_else(|| "null".to_string());
                        let body = format!("{}: {}", name.as_deref().unwrap_or("tool"), input_str);
                        out.push(("tool_call".to_string(), name, body, files));
                    }
                    "tool_result" => {
                        let text = match block.get("content") {
                            Some(Value::String(s)) => s.clone(),
                            Some(Value::Array(items)) => text_with_markers(items),
                            Some(other) => other.to_string(),
                            None => String::new(),
                        };
                        if !text.trim().is_empty() {
                            out.push(("tool_result".to_string(), None, text, None));
                        }
                    }
                    _ => pending.extend(attachment_marker(block)),
                }
            }
        }
        _ => {}
    }
    if !pending.is_empty() {
        match last_text {
            Some(i) => out[i].2 = append_markers(std::mem::take(&mut out[i].2), pending.drain(..)),
            None => out.push((msg_role.to_string(), None, pending.join("\n"), None)),
        }
    }
    (out, thread_id)
}

/// Codex stores transcripts under ~/.codex/sessions/YYYY/MM/DD/rollout-*.jsonl
/// Line 0 is `{"type":"session_meta","payload":{"id":...,"cwd":...}}`.
fn sync_codex(
    store: &mut Store,
    known_roots: &[PathBuf],
    adopted: &HashSet<String>,
    home: &Path,
    cursors: &mut CursorMap,
    path_match_cache: &mut HashMap<String, bool>,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let sessions_root = home.join(".codex/sessions");
    if !sessions_root.is_dir() {
        return Ok(());
    }

    let mut files = Vec::new();
    collect_jsonl_recursive(&sessions_root, &mut files);

    // Batch non-matching cursor updates into a single transaction (flushing even if a later file fails).
    let mut skipped_cursors: Vec<(String, u64, i64)> = Vec::new();
    let mut first_err: Option<String> = None;

    for path in files {
        stats.files_scanned += 1;
        if let Err(e) = ingest_codex_file(
            store,
            known_roots,
            adopted,
            &path,
            cursors,
            path_match_cache,
            &mut skipped_cursors,
            stats,
        ) {
            first_err = Some(e);
            break;
        }
    }

    if !skipped_cursors.is_empty() {
        store
            .conn()
            .execute_batch("BEGIN")
            .map_err(|e| format!("begin tx failed: {e}"))?;
        let res = (|| -> Result<Vec<(String, u64, i64)>, String> {
            let mut written = Vec::with_capacity(skipped_cursors.len());
            for (key, offset, mtime_ms) in skipped_cursors {
                if save_skipped_cursor(store, &key, offset, mtime_ms)? {
                    written.push((key, offset, mtime_ms));
                }
            }
            Ok(written)
        })();
        match res {
            Ok(written) => {
                if let Err(e) = store.conn().execute_batch("COMMIT") {
                    let _ = store.conn().execute_batch("ROLLBACK");
                    return Err(format!("commit tx failed: {e}"));
                }
                for (key, offset, mtime_ms) in written {
                    cursors.insert(key, (offset, mtime_ms, 0));
                }
            }
            Err(e) => {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(e);
            }
        }
    }
    if let Some(e) = first_err {
        return Err(e);
    }
    Ok(())
}

fn collect_jsonl_recursive(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if let Ok(ft) = entry.file_type() {
            if ft.is_dir() {
                collect_jsonl_recursive(&p, out);
            } else if p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
                out.push(p);
            }
        }
    }
}

pub(crate) fn path_matches_project_cached(
    cwd: &str,
    known_roots: &[PathBuf],
    cache: &mut HashMap<String, bool>,
) -> bool {
    if let Some(&hit) = cache.get(cwd) {
        return hit;
    }
    let p = Path::new(cwd);
    let canon = fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let matched = known_roots
        .iter()
        .any(|r| canon == *r || canon.starts_with(r));
    cache.insert(cwd.to_string(), matched);
    matched
}

const EMPTY_INGESTED: i64 = -1;

#[allow(clippy::too_many_arguments)]
fn ingest_codex_file(
    store: &mut Store,
    known_roots: &[PathBuf],
    adopted: &HashSet<String>,
    path: &Path,
    cursors: &mut CursorMap,
    path_match_cache: &mut HashMap<String, bool>,
    skipped_cursors: &mut Vec<(String, u64, i64)>,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let Some((mtime_ms, len)) = file_mtime_and_len(path) else {
        return Ok(());
    };
    let key = path.to_string_lossy().to_string();
    let stem = path.file_stem().and_then(|s| s.to_str());
    // Filename suffix is a discovery optimization; `session_meta` ID determines eligibility when present.
    let filename_adopted = stem.is_some_and(|s| {
        adopted.contains(s)
            || s.strip_prefix("rollout-").is_some_and(|id| adopted.contains(id))
            || s.get(s.len().saturating_sub(36)..).is_some_and(|id| adopted.contains(id))
    });
    let orig_cursor = cursors.get(&key).copied();
    if let Some((off, prev_mtime, orig_seq)) = orig_cursor {
        if off == len
            && prev_mtime == mtime_ms
            && prev_mtime != 0
            && !(orig_seq == 0 && filename_adopted)
        {
            return Ok(());
        }
    }

    let Ok(file) = File::open(path) else {
        return Ok(());
    };
    let fallback_sid = stem.unwrap_or("codex-session").to_string();
    ingest_codex_reader(
        store,
        known_roots,
        adopted,
        &key,
        &fallback_sid,
        filename_adopted,
        BufReader::with_capacity(64 * 1024, file),
        len,
        mtime_ms,
        orig_cursor,
        cursors,
        path_match_cache,
        skipped_cursors,
        stats,
    )
}

#[allow(clippy::too_many_arguments)]
fn ingest_codex_reader<R: Read + Seek>(
    store: &mut Store,
    known_roots: &[PathBuf],
    adopted: &HashSet<String>,
    key: &str,
    fallback_sid: &str,
    filename_adopted: bool,
    mut reader: BufReader<R>,
    len: u64,
    mtime_ms: i64,
    orig_cursor: Option<(u64, i64, i64)>,
    cursors: &mut CursorMap,
    path_match_cache: &mut HashMap<String, bool>,
    skipped_cursors: &mut Vec<(String, u64, i64)>,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let was_ingested = orig_cursor.is_some_and(|c| c.2 != 0);

    // Always peek line 0 for session_meta to verify this file belongs to our project.
    let mut first_buf = Vec::new();
    let Ok(first_n) = reader.read_until(b'\n', &mut first_buf) else {
        return Ok(());
    };
    if first_n == 0 || first_buf.last() != Some(&b'\n') {
        return Ok(());
    }
    let meta = std::str::from_utf8(&first_buf)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(s.trim()).ok());
    let payload = meta.as_ref().and_then(|m| {
        (m.get("type").and_then(Value::as_str) == Some("session_meta"))
            .then(|| m.get("payload").filter(|p| p.is_object()))
            .flatten()
    });
    let Some(payload) = payload else {
        if !was_ingested && orig_cursor != Some((len, mtime_ms, 0)) {
            skipped_cursors.push((key.to_string(), len, mtime_ms));
        }
        return Ok(());
    };

    let meta_id = payload
        .get("id")
        .or_else(|| payload.get("session_id"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let sid = meta_id.unwrap_or(fallback_sid).to_string();
    let is_adopted = match meta_id {
        Some(id) => adopted.contains(id),
        None => filename_adopted,
    };
    let cwd = payload.get("cwd").and_then(Value::as_str);
    let matches = is_adopted
        || cwd.is_some_and(|c| path_matches_project_cached(c, known_roots, path_match_cache));
    if !matches {
        // Never advance or overwrite a previously ingested cursor when ownership cannot be established.
        if !was_ingested && orig_cursor != Some((len, mtime_ms, 0)) {
            skipped_cursors.push((key.to_string(), len, mtime_ms));
        }
        return Ok(());
    }

    let git_meta = payload.get("git");
    let branch = git_meta
        .and_then(|g| g.get("branch"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let git_sha = git_meta
        .and_then(|g| g.get("commit_hash"))
        .and_then(Value::as_str)
        .map(str::to_string);

    let (start_offset, prev_mtime, prev_seq) = match orig_cursor {
        Some((off, mtime, EMPTY_INGESTED)) => (off, mtime, 0),
        Some((off, mtime, seq)) if seq > 0 => (off, mtime, seq),
        _ => (0, 0, 0),
    };
    let Resume::At(seek_to, mut next_seq) = prepare_resume(
        &mut reader,
        first_n as u64,
        len,
        mtime_ms,
        start_offset,
        prev_mtime,
        prev_seq,
    ) else {
        return Ok(());
    };

    store
        .conn()
        .execute_batch("BEGIN")
        .map_err(|e| format!("begin tx failed: {e}"))?;

    let result: Result<(u64, i64, i64, usize), String> = (|| {
        let mut offset = seek_to;
        let mut buf = Vec::new();
        let mut added_here = 0usize;
        let mut read_error = false;
        let mut session_ensured = false;
        let mut session_max_ts = 0i64;
        let mut session_thread_id: Option<String> = None;
        let mut session_title: Option<String> = None;
        let mut session_dirty = false;

        loop {
            buf.clear();
            let n = match reader.read_until(b'\n', &mut buf) {
                Ok(n) => n,
                Err(_) => {
                    read_error = true;
                    break;
                }
            };
            if n == 0 {
                break;
            }
            // Don't consume a half-written trailing line; wait until '\n' arrives.
            if buf.last() != Some(&b'\n') {
                break;
            }
            offset += n as u64;
            let Ok(line) = std::str::from_utf8(&buf) else {
                continue;
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            // Fast pre-filter: only response_item lines produce events.
            if !trimmed.contains("\"response_item\"") {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                continue;
            };

            let kind = val.get("type").and_then(Value::as_str).unwrap_or("");
            if kind != "response_item" {
                continue;
            }
            let ts = parse_iso_ms(val.get("timestamp").and_then(Value::as_str)).unwrap_or(mtime_ms);
            let Some(p) = val.get("payload") else {
                continue;
            };

            let mut thread_id: Option<String> = None;
            let ptype = p.get("type").and_then(Value::as_str).unwrap_or("");
            let parsed: Option<(String, Option<String>, String, Option<String>)> = match ptype {
                "message" => {
                    let role = p.get("role").and_then(Value::as_str).unwrap_or("");
                    if role == "user" || role == "assistant" {
                        let (raw, markers) = split_codex_content(p.get("content"));
                        if is_codex_replay(&raw, role) {
                            continue;
                        }
                        let text = if role == "user" {
                            let (t, tid) = clean_user_prompt(&raw);
                            thread_id = tid;
                            t
                        } else {
                            raw
                        };
                        let text = append_markers(text, markers);
                        if text.trim().is_empty() {
                            None
                        } else {
                            Some((role.to_string(), None, text, None))
                        }
                    } else {
                        None
                    }
                }
                "function_call" => {
                    let name = p.get("name").and_then(Value::as_str).map(str::to_string);
                    let args = p.get("arguments").and_then(Value::as_str).unwrap_or("");
                    let files = serde_json::from_str::<Value>(args)
                        .ok()
                        .and_then(|v| extract_file_paths_from_json(&v));
                    Some((
                        "tool_call".to_string(),
                        name.clone(),
                        format!("{}: {}", name.as_deref().unwrap_or("tool"), args),
                        files,
                    ))
                }
                "custom_tool_call" => {
                    let name = p.get("name").and_then(Value::as_str).map(str::to_string);
                    let input_val = p.get("input");
                    let input_str = match input_val {
                        Some(Value::String(s)) => s.clone(),
                        Some(other) => other.to_string(),
                        None => String::new(),
                    };
                    let files = input_val
                        .and_then(|v| match v {
                            Value::String(s) => serde_json::from_str::<Value>(s).ok(),
                            other => Some(other.clone()),
                        })
                        .and_then(|v| extract_file_paths_from_json(&v));
                    Some((
                        "tool_call".to_string(),
                        name.clone(),
                        format!("{}: {}", name.as_deref().unwrap_or("tool"), input_str),
                        files,
                    ))
                }
                "function_call_output" | "custom_tool_call_output" => {
                    let out = extract_codex_text(p.get("output"));
                    if out.is_empty() {
                        None
                    } else {
                        Some(("tool_result".to_string(), None, out, None))
                    }
                }
                _ => None,
            };

            // A bare handoff carries session metadata even if the next turn arrives in a later sync.
            if parsed.is_some() || thread_id.is_some() {
                let auto_title = parsed
                    .as_ref()
                    .filter(|(role, ..)| role == "user" && session_title.is_none())
                    .map(|(_, _, text, _)| first_line_title(text))
                    .filter(|t| !t.is_empty());
                if !session_ensured {
                    store.upsert_session(
                        &sid,
                        thread_id.as_deref(),
                        "codex",
                        branch.as_deref(),
                        git_sha.as_deref(),
                        ts,
                        auto_title.as_deref(),
                        false,
                    )?;
                    session_ensured = true;
                    session_max_ts = ts;
                    session_thread_id = thread_id;
                    session_title = auto_title;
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
                    if session_title.is_none() && auto_title.is_some() {
                        session_title = auto_title;
                        session_dirty = true;
                    }
                }
            }
            if let Some((ev_role, tool_name, text, files)) = parsed {
                store.append_event(
                    &sid,
                    Some(next_seq),
                    ts,
                    &ev_role,
                    tool_name.as_deref(),
                    &text,
                    files.as_deref(),
                )?;
                next_seq += 1;
                added_here += 1;
            }
        }

        if session_dirty {
            store.upsert_session(
                &sid,
                session_thread_id.as_deref(),
                "codex",
                branch.as_deref(),
                git_sha.as_deref(),
                session_max_ts,
                session_title.as_deref(),
                false,
            )?;
        }

        let seq = if next_seq == 0 { EMPTY_INGESTED } else { next_seq };
        let cursor_mtime = if read_error { 0 } else { mtime_ms };
        save_cursor(store, key, offset, cursor_mtime, seq)?;
        Ok((offset, cursor_mtime, seq, added_here))
    })();

    match result {
        Ok((offset, cursor_mtime, seq, added_here)) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit tx failed: {e}"));
            }
            cursors.insert(key.to_string(), (offset, cursor_mtime, seq));
            if added_here > 0 {
                stats.files_ingested += 1;
                stats.events_added += added_here;
            }
            Ok(())
        }
        Err(e) => {
            let _ = store.conn().execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// T3 prefixes replayed turns with a metadata line. Ordinary bracketed prose is user content.
fn is_codex_replay(text: &str, role: &str) -> bool {
    let Some(rest) = text.strip_prefix("[Historical ").and_then(|s| s.strip_prefix(role)) else {
        return false;
    };
    rest.lines().next().is_some_and(|header| {
        header.starts_with("; ")
            && header.ends_with(']')
            && header.contains("; thread=")
            && header.contains("; item=")
    })
}

fn extract_codex_text(val: Option<&Value>) -> String {
    let (text, markers) = split_codex_content(val);
    append_markers(text, markers)
}

/// Returns the joined text parts and attachment markers of a Codex content/output value.
fn split_codex_content(val: Option<&Value>) -> (String, Vec<String>) {
    match val {
        Some(Value::String(s)) => (s.clone(), Vec::new()),
        Some(Value::Array(items)) => split_text_and_markers(items),
        _ => (String::new(), Vec::new()),
    }
}

fn split_text_and_markers(items: &[Value]) -> (String, Vec<String>) {
    let mut text = String::new();
    let mut markers = Vec::new();
    for item in items {
        let t = item
            .get("text")
            .or_else(|| item.get("input_text"))
            .or_else(|| item.get("output_text"))
            .and_then(Value::as_str);
        match t {
            Some(t) => {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(t);
            }
            None => markers.extend(attachment_marker(item)),
        }
    }
    (text, markers)
}

fn text_with_markers(items: &[Value]) -> String {
    let (text, markers) = split_text_and_markers(items);
    append_markers(text, markers)
}

/// Appends markers after text (one per line), so titles and prompt cleaning only ever see the text.
fn append_markers(mut text: String, markers: impl IntoIterator<Item = String>) -> String {
    for m in markers {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&m);
    }
    text
}

/// Builds a placeholder for an attachment block without decoding or storing its bytes.
/// Handles Claude `image`/`document` blocks (`source.{type,media_type,data,url,file_id}`) and
/// Codex `input_image`/`image`/`input_file` items (data URLs, raw base64, `filename`).
fn attachment_marker(block: &Value) -> Option<String> {
    let kind = match str_at(block, "type")? {
        "image" | "input_image" | "local_image" => "image",
        "document" => "document",
        "file" | "input_file" => "file",
        _ => return None,
    };
    let src = block.get("source").unwrap_or(&Value::Null);
    let mut media = str_at(src, "media_type")
        .or_else(|| str_at(block, "media_type"))
        .or_else(|| str_at(block, "mimeType"))
        .or_else(|| str_at(block, "mime_type"));
    let mut size = match (str_at(src, "data"), str_at(src, "type")) {
        (Some(d), Some("text")) => Some(d.len() as u64),
        (Some(d), _) => Some(base64_decoded_len(d)),
        _ => str_at(block, "data").map(base64_decoded_len),
    };
    let mut location = str_at(src, "url")
        .or_else(|| str_at(src, "file_id"))
        .or_else(|| str_at(block, "path"))
        .or_else(|| str_at(block, "file_id"))
        .or_else(|| str_at(block, "file_url"));

    let image_url = str_at(block, "image_url").or_else(|| block.get("image_url").and_then(|u| str_at(u, "url")));
    // Inline payloads (data URLs, raw base64 `file_data`) only ever contribute media + size.
    for inline in [image_url, str_at(block, "file_data")].into_iter().flatten() {
        match inline.strip_prefix("data:").and_then(|r| r.split_once(',')) {
            Some((meta, payload)) => {
                media = media.or(meta.split(';').next().filter(|m| !m.is_empty()));
                let n = if meta.ends_with(";base64") { base64_decoded_len(payload) } else { payload.len() as u64 };
                size = size.or(Some(n));
            }
            None if inline.starts_with("data:") => {}
            None if Some(inline) == image_url => location = location.or(Some(inline)),
            None => size = size.or(Some(base64_decoded_len(inline))),
        }
    }

    let mut parts: Vec<String> = Vec::with_capacity(4);
    parts.extend(media.map(str::to_string));
    parts.extend(size.map(human_bytes));
    parts.extend(str_at(block, "title").or_else(|| str_at(block, "filename")).map(|n| format!("\"{n}\"")));
    parts.extend(location.map(str::to_string));
    Some(if parts.is_empty() {
        format!("[{kind}]")
    } else {
        format!("[{kind}: {}]", parts.join(", "))
    })
}

fn str_at<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn base64_decoded_len(s: &str) -> u64 {
    let b = s.trim_end().as_bytes();
    let pad = b.iter().rev().take(2).take_while(|&&c| c == b'=').count();
    ((b.len() as u64) * 3 / 4).saturating_sub(pad as u64)
}

fn human_bytes(n: u64) -> String {
    if n < 1024 {
        format!("{n} B")
    } else if n < 1024 * 1024 - 512 {
        format!("{} KB", (n + 512) / 1024)
    } else {
        format!("{:.1} MB", n as f64 / (1024.0 * 1024.0))
    }
}

pub(crate) fn extract_file_paths_from_json(val: &Value) -> Option<String> {
    let obj = val.as_object()?;
    let mut paths = Vec::new();
    for key in [
        "file_path",
        "path",
        "Path",
        "TargetFile",
        "filePath",
        "filename",
    ] {
        if let Some(s) = obj.get(key).and_then(Value::as_str) {
            if !s.is_empty() {
                paths.push(s.to_string());
            }
        }
    }
    if paths.is_empty() {
        None
    } else {
        Some(paths.join(" "))
    }
}

/// Strip T3 harness wrappers (<t3_code_instructions> ... <user_request>...</user_request>),
/// strip duplicated T3 provider context-handoff replay blocks (returning the T3 thread_id if present),
/// and skip injected system-context user messages (# AGENTS.md instructions, <environment_context>).
pub(crate) fn clean_user_prompt(text: &str) -> (String, Option<String>) {
    let trimmed = text.trim();
    // Only unwrap <user_request> when T3 actually wrapped the prompt (never mid-replay quotes).
    let mut inner =
        if trimmed.starts_with("<t3_code_instructions>") || trimmed.starts_with("<user_request>") {
            trimmed
                .split_once("<user_request>")
                .and_then(|(_, rest)| rest.rsplit_once("</user_request>"))
                .map(|(req, _)| req.trim())
                .unwrap_or(trimmed)
        } else {
            trimmed
        };

    // Only the coverage line names the source. Replayed prose can quote other thread IDs.
    let mut thread_id = None;
    let mut handoff = false;
    if inner.starts_with("Context handoff (") {
        let mut lines = inner.lines();
        let header = lines.next().unwrap_or_default();
        let coverage = lines.next().unwrap_or_default();
        if header.ends_with("):") {
            thread_id = coverage
                .strip_prefix("Provider context handoff. Thread: ")
                .or_else(|| coverage.strip_prefix("From thread "))
                .and_then(|s| s.split(['.', ',', ' ', '\t']).next())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }
        handoff = thread_id.is_some() || header.contains(" handoff records; detailed coverage references omitted.");
    }
    // Handoffs and side chats put the typed prompt after `User message:`; a bare handoff header
    // (Codex gets the replay as separate items) has none and is dropped.
    if handoff || inner.starts_with("You are in a side chat beside the main thread.") {
        if inner.ends_with("\nUser message:") {
            inner = "";
        } else if let Some((_, msg)) = inner.rsplit_once("\nUser message:\n")
            .or_else(|| inner.rsplit_once("\nUser message:\r\n"))
        {
            inner = msg.trim();
        } else if handoff {
            inner = "";
        }
    }

    if inner.starts_with("# AGENTS.md instructions") || inner.starts_with("<environment_context>") {
        return (String::new(), thread_id);
    }
    (inner.to_string(), thread_id)
}

pub(crate) fn first_line_title(s: &str) -> String {
    let line = s
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty() && !l.starts_with('<'))
        .unwrap_or("");
    let mut chars = line.chars();
    let mut short: String = chars.by_ref().take(100).collect();
    if chars.next().is_some() {
        short.push_str("...");
    }
    short
}

/// Lightweight RFC3339 parser (YYYY-MM-DDTHH:MM:SS[.fff]Z) -> unix ms.
fn parse_iso_ms(s: Option<&str>) -> Option<i64> {
    let s = s?;
    if s.len() < 19 {
        return None;
    }
    let b = s.as_bytes();
    if b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b'T' && b[10] != b' ')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: i64 = s[5..7].parse().ok()?;
    let day: i64 = s[8..10].parse().ok()?;
    let hour: i64 = s[11..13].parse().ok()?;
    let min: i64 = s[14..16].parse().ok()?;
    let sec: i64 = s[17..19].parse().ok()?;

    let days = days_from_civil(year, month, day);
    let secs = days * 86_400 + hour * 3600 + min * 60 + sec;
    Some(secs * 1000)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::now_ms;
    use std::io::Write;

    #[test]
    fn half_written_line_is_preserved_until_newline() {
        let base = env::temp_dir().join(format!("rem-sync-partial-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db_path = base.join("rem.db");
        let log_path = base.join("sess.jsonl");

        // Write one complete line and one partial line without trailing '\n'.
        let part1 = r#"{"type":"user","sessionId":"s1","sentAtMs":1000,"message":{"role":"user","content":"Hello world"}}"#;
        let part2_a = r#"{"type":"assistant","sessionId":"s1","sentAtMs":1001,"message":{"role":"assistant","content":"Partial "#;
        let part2_b = "finished\"}}\n";

        fs::write(&log_path, format!("{part1}\n{part2_a}")).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(&mut store, &log_path, &mut cursors, &mut stats).unwrap();
        assert_eq!(stats.events_added, 1);

        // Now flush the rest of line 2.
        let mut f = fs::OpenOptions::new().append(true).open(&log_path).unwrap();
        f.write_all(part2_b.as_bytes()).unwrap();
        drop(f);

        let mut stats2 = SyncStats::default();
        ingest_claude_file(&mut store, &log_path, &mut cursors, &mut stats2).unwrap();
        assert_eq!(stats2.events_added, 1);

        let evs = store.read_session("s1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.len(), 2);
        assert_eq!(evs[1].content, "Partial finished");

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn codex_ingests_custom_tool_call_and_array_output() {
        let base = env::temp_dir().join(format!("rem-sync-codex-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db_path = base.join("rem.db");
        let log_path = base.join("rollout.jsonl");

        let proj_str = base.to_string_lossy().to_string();
        let lines = [
            format!(r#"{{"type":"session_meta","payload":{{"id":"codex-1","cwd":"{proj_str}","git":{{"branch":"feat/parser","commit_hash":"deadbeef1234"}}}}}}"#),
            r##"{"type":"response_item","timestamp":"2026-12-05T10:00:00Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"# AGENTS.md instructions for /repo"}]}}"##.to_string(),
            r#"{"type":"response_item","timestamp":"2026-12-05T10:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Fix the parser bug"}]}}"#.to_string(),
            r#"{"type":"response_item","timestamp":"2026-12-05T10:00:02Z","payload":{"type":"custom_tool_call","name":"exec","input":"cargo test"}}"#.to_string(),
            r#"{"type":"response_item","timestamp":"2026-12-05T10:00:03Z","payload":{"type":"custom_tool_call_output","output":[{"type":"input_text","text":"test result: ok"}]}}"#.to_string(),
        ];
        fs::write(&log_path, format!("{}\n", lines.join("\n"))).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let mut cursors = CursorMap::new();
        let mut match_cache = HashMap::new();
        let mut skipped = Vec::new();
        let mut stats = SyncStats::default();
        let roots = vec![fs::canonicalize(&base).unwrap_or(base.clone())];
        ingest_codex_file(
            &mut store,
            &roots,
            &HashSet::new(),
            &log_path,
            &mut cursors,
            &mut match_cache,
            &mut skipped,
            &mut stats,
        )
        .unwrap();

        // Injected `# AGENTS.md instructions` user message is stripped; 3 real events remain.
        assert_eq!(stats.events_added, 3);
        let sessions = store
            .list_sessions(Some("feat/parser"), Some("codex"), None, None, 10)
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].title.as_deref(), Some("Fix the parser bug"));
        assert_eq!(sessions[0].git_sha.as_deref(), Some("deadbeef1234"));

        let hits = store
            .search("cargo test", None, Some("tool_call"), None, None, None, 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        let out_hits = store
            .search("test result", None, Some("tool_result"), None, None, None, 10)
            .unwrap();
        assert_eq!(out_hits.len(), 1);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn adopted_codex_file_ignores_earlier_skip_cursor() {
        let base = env::temp_dir().join(format!("rem-sync-adopt-{}", now_ms()));
        let (proj, other) = (base.join("proj"), base.join("blog"));
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&other).unwrap();
        let id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
        let log = base.join(format!("rollout-2026-12-07T10-00-00-{id}.jsonl"));
        let other_str = other.to_string_lossy();
        fs::write(
            &log,
            format!(
                r#"{{"type":"session_meta","payload":{{"id":"{id}","cwd":"{other_str}"}}}}
{{"type":"response_item","payload":{{"type":"message","role":"user","content":[{{"type":"input_text","text":"Write the post"}}]}}}}
"#
            ),
        )
        .unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let roots = vec![fs::canonicalize(&proj).unwrap()];
        let (mut cursors, mut cache, mut stats) = (CursorMap::new(), HashMap::new(), SyncStats::default());
        let mut ingest = |store: &mut Store, adopted: &HashSet<String>, cursors: &mut CursorMap| {
            let mut skipped = Vec::new();
            ingest_codex_file(store, &roots, adopted, &log, cursors, &mut cache, &mut skipped, &mut stats).unwrap();
            for (k, off, mtime) in skipped {
                cursors.insert(k, (off, mtime, 0));
            }
        };

        // Outside the project: skipped, leaving a cursor at the end of the file.
        ingest(&mut store, &HashSet::new(), &mut cursors);
        assert!(store.read_session(id, 0, Some(5), 4096, &[]).unwrap().events.is_empty());

        // Once adopted, the whole file is ingested despite that cursor.
        ingest(&mut store, &HashSet::from([id.to_string()]), &mut cursors);
        assert_eq!(store.read_session(id, 0, Some(5), 4096, &[]).unwrap().events.len(), 1);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn adopted_header_only_cursor_does_not_replay_the_parent() {
        let base = env::temp_dir().join(format!("rem-sync-header-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
        let log = base.join(format!("rollout-{id}.jsonl"));
        let meta = serde_json::json!({"type":"session_meta","payload":{"id":id,"cwd":"/elsewhere"}});
        let header = serde_json::json!({"type":"response_item","payload":{"type":"message","role":"user",
            "content":"Context handoff (full_thread_summary):\nProvider context handoff. Thread: parent."}});
        fs::write(&log, format!("{meta}\n{header}\n")).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let ingest = |store: &mut Store| {
            let mut cursors = store.load_all_cursors();
            ingest_codex_file(store, &[], &HashSet::from([id.to_string()]), &log,
                &mut cursors, &mut HashMap::new(), &mut Vec::new(), &mut SyncStats::default()).unwrap();
        };
        ingest(&mut store);
        store
            .conn()
            .execute("UPDATE sessions SET thread_id = 'side' WHERE session_id = ?1", [id])
            .unwrap();
        let writes = store.conn().total_changes();
        ingest(&mut store);
        assert_eq!(store.conn().total_changes(), writes);
        let mut file = fs::OpenOptions::new().append(true).open(&log).unwrap();
        writeln!(file, "{}", serde_json::json!({"type":"response_item","payload":{
            "type":"message","role":"user","content":"First turn"}})).unwrap();
        ingest(&mut store);
        let page = store.read_thread("side", 0, Some(5), 4096, &[]).unwrap();
        assert_eq!(page.events[0].seq, 0);
        assert_eq!(page.events[0].content, "First turn");
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn claude_subagent_namespaces_session_id() {
        let base = env::temp_dir().join(format!("rem-sync-subagent-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db_path = base.join("rem.db");
        let parent_log = base.join("parent.jsonl");
        let sub_log = base.join("agent-abc.jsonl");

        fs::write(
            &parent_log,
            "{\"type\":\"user\",\"sessionId\":\"p1\",\"sentAtMs\":1000,\"message\":{\"role\":\"user\",\"content\":\"Parent turn\"}}\n",
        )
        .unwrap();
        fs::write(
            &sub_log,
            "{\"type\":\"user\",\"sessionId\":\"p1\",\"agentId\":\"abc\",\"sentAtMs\":1001,\"message\":{\"role\":\"user\",\"content\":\"Subagent turn\"}}\n",
        )
        .unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(&mut store, &parent_log, &mut cursors, &mut stats).unwrap();
        ingest_claude_file(&mut store, &sub_log, &mut cursors, &mut stats).unwrap();

        assert_eq!(stats.events_added, 2);
        let parent_evs = store.read_session("p1", 0, Some(5), 4096, &[]).unwrap().events;
        let sub_evs = store.read_session("p1:subagent:abc", 0, Some(5), 4096, &[]).unwrap().events;
        assert_eq!(parent_evs.len(), 1);
        assert_eq!(sub_evs.len(), 1);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn encodes_claude_project_dir_for_spaces_and_underscores() {
        assert_eq!(
            encode_claude_project_dir(Path::new("/Users/jv/my_repo.v2/foo bar")),
            "-Users-jv-my-repo-v2-foo-bar"
        );
    }

    #[test]
    fn first_line_title_skips_markup_and_truncates() {
        assert_eq!(first_line_title("\n<system>\n  Hello"), "Hello");
        assert_eq!(first_line_title(&"b".repeat(100)), "b".repeat(100));
        assert_eq!(
            first_line_title(&"a".repeat(101)),
            format!("{}...", "a".repeat(100))
        );
        assert_eq!(first_line_title(""), "");
    }

    #[test]
    fn replay_headers_and_empty_prompts() {
        let header = "[Historical user; user_message; thread=p; run=r; item=1; provider-thread=a; status=completed]";
        assert!(is_codex_replay(header, "user"));
        assert!(is_codex_replay(&format!("{header}\r\nold question"), "user"));
        assert!(!is_codex_replay(header, "assistant"));
        assert!(!is_codex_replay("[Historical user; notes]\nreal question", "user"));

        let from = "Context handoff (manual_context):\r\nFrom thread t-2, runs 1-2.\r\nThread: quoted.";
        assert_eq!(clean_user_prompt(from), (String::new(), Some("t-2".into())));
        let side = "You are in a side chat beside the main thread.\n\nUser message:\n";
        let blocks = serde_json::json!([{"type":"text","text":side}, {"type":"image"}]);
        let (events, _) = extract_claude_content("user", Some(&blocks));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].2, "[image]");
    }

    #[test]
    fn strips_t3_context_handoff_and_extracts_thread_id() {
        let raw = "<t3_code_instructions>stuff</t3_code_instructions>\n<user_request>\nContext handoff (delta_since_target_last_seen):\nProvider context handoff. Thread: 46471924-ea15-444b-9ffe-9a8be44dc53b. Covered app runs: 1-2.\n[Historical assistant] huge replay\n\nUser message:\nFix the bug\n</user_request>";
        let (cleaned, tid) = clean_user_prompt(raw);
        assert_eq!(cleaned, "Fix the bug");
        assert_eq!(tid.as_deref(), Some("46471924-ea15-444b-9ffe-9a8be44dc53b"));

        // Claude handoff (no outer <t3_code_instructions>) whose replay quotes <user_request> tags.
        let claude_handoff = "Context handoff (delta_since_target_last_seen):\nProvider context handoff. Thread: 46471924-ea15-444b-9ffe-9a8be44dc53b.\n[Historical assistant] strips <user_request>foo</user_request> tags\n\nUser message:\nReview code";
        let (cleaned2, tid2) = clean_user_prompt(claude_handoff);
        assert_eq!(cleaned2, "Review code");
        assert_eq!(
            tid2.as_deref(),
            Some("46471924-ea15-444b-9ffe-9a8be44dc53b")
        );

        // Same-provider side chat: no handoff, only the side-chat preamble.
        let side = "You are in a side chat beside the main thread.\nMain thread activity: ...\n\nUser message:\ncan we train on a mac";
        assert_eq!(clean_user_prompt(side), ("can we train on a mac".to_string(), None));

        // Codex gets the handoff header alone (replay follows as separate items): keep only the id.
        let header = "Context handoff (full_thread_summary):\nProvider context handoff. Thread: t-1. Covered app runs: 1-2.";
        assert_eq!(clean_user_prompt(header), (String::new(), Some("t-1".to_string())));

        for ordinary in ["You are in a side chat. Summarize the logs.", "Context handoff (draft)"] {
            assert_eq!(clean_user_prompt(ordinary), (ordinary.to_string(), None));
        }
    }

    #[test]
    fn session_branch_updates_to_latest_mid_session() {
        let base = env::temp_dir().join(format!("rem-sync-branch-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db_path = base.join("rem.db");
        let log_path = base.join("sess.jsonl");

        let lines = [
            r#"{"type":"user","sessionId":"s-br","gitBranch":"main","sentAtMs":1000,"message":{"role":"user","content":"Start on main"}}"#,
            r#"{"type":"assistant","sessionId":"s-br","gitBranch":"feat/new","sentAtMs":2000,"message":{"role":"assistant","content":"Switched branch"}}"#,
        ];
        fs::write(&log_path, format!("{}\n", lines.join("\n"))).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(&mut store, &log_path, &mut cursors, &mut stats).unwrap();

        let sessions = store
            .list_sessions(Some("feat/new"), None, None, None, 10)
            .unwrap();
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].branch.as_deref(), Some("feat/new"));

        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_codex_file_does_not_abort_remaining_sync() {
        use std::os::unix::fs::PermissionsExt;
        let base = env::temp_dir().join(format!("rem-sync-unreadable-{}", now_ms()));
        let proj = base.join("proj");
        let codex_dir = base.join(".codex/sessions/2026/12/05");
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&codex_dir).unwrap();
        let db_path = base.join("rem.db");

        let bad_file = codex_dir.join("01-unreadable.jsonl");
        let good_file = codex_dir.join("02-good.jsonl");
        let proj_str = fs::canonicalize(&proj).unwrap().to_string_lossy().to_string();
        fs::write(&bad_file, "secret\n").unwrap();
        fs::set_permissions(&bad_file, fs::Permissions::from_mode(0o000)).unwrap();
        fs::write(
            &good_file,
            format!(
                "{}\n{}\n",
                format!(r#"{{"type":"session_meta","payload":{{"id":"c-good","cwd":"{proj_str}"}}}}"#),
                r#"{"type":"response_item","timestamp":"2026-12-05T10:00:00Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Still synced"}]}}"#
            ),
        )
        .unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let mut cursors = CursorMap::new();
        let mut match_cache = HashMap::new();
        let mut stats = SyncStats::default();
        let roots = vec![fs::canonicalize(&proj).unwrap()];
        sync_codex(&mut store, &roots, &HashSet::new(), &base, &mut cursors, &mut match_cache, &mut stats).unwrap();
        assert_eq!(stats.events_added, 1);

        let _ = fs::set_permissions(&bad_file, fs::Permissions::from_mode(0o644));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn attachment_marker_formats_claude_and_codex_shapes() {
        let claude_img = serde_json::json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw=="}});
        assert_eq!(attachment_marker(&claude_img).as_deref(), Some("[image: image/png, 4 B]"));

        let big = "A".repeat(4 * 16_384); // 49_152 decoded bytes
        let claude_jpeg = serde_json::json!({"type":"image","source":{"type":"base64","media_type":"image/jpeg","data":big}});
        assert_eq!(attachment_marker(&claude_jpeg).as_deref(), Some("[image: image/jpeg, 48 KB]"));

        let claude_url = serde_json::json!({"type":"image","source":{"type":"url","url":"https://x.test/a.png"}});
        assert_eq!(attachment_marker(&claude_url).as_deref(), Some("[image: https://x.test/a.png]"));

        let pdf = serde_json::json!({"type":"document","title":"spec.pdf","source":{"type":"base64","media_type":"application/pdf","data":"AAAA"}});
        assert_eq!(attachment_marker(&pdf).as_deref(), Some("[document: application/pdf, 3 B, \"spec.pdf\"]"));

        let codex_data = serde_json::json!({"type":"input_image","image_url":"data:image/png;base64,AAAAAAAA"});
        assert_eq!(attachment_marker(&codex_data).as_deref(), Some("[image: image/png, 6 B]"));

        let codex_remote = serde_json::json!({"type":"input_image","image_url":"https://x.test/b.jpg"});
        assert_eq!(attachment_marker(&codex_remote).as_deref(), Some("[image: https://x.test/b.jpg]"));

        let codex_file = serde_json::json!({"type":"input_file","filename":"notes.pdf","file_data":"data:application/pdf;base64,AAAA"});
        assert_eq!(attachment_marker(&codex_file).as_deref(), Some("[file: application/pdf, 3 B, \"notes.pdf\"]"));

        let mcp_img = serde_json::json!({"type":"image","data":"AAAA","mimeType":"image/webp"});
        assert_eq!(attachment_marker(&mcp_img).as_deref(), Some("[image: image/webp, 3 B]"));

        assert_eq!(attachment_marker(&serde_json::json!({"type":"text","text":"hi"})), None);
        assert_eq!(attachment_marker(&serde_json::json!({"type":"image"})).as_deref(), Some("[image]"));
    }

    #[test]
    fn claude_attachments_become_markers_without_storing_bytes() {
        let base = env::temp_dir().join(format!("rem-sync-attach-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db_path = base.join("rem.db");
        let log = base.join("s.jsonl");
        let payload = "QUJD".repeat(1000); // 3000 decoded bytes, never stored
        let lines = [
            // Image + prompt: marker trails the prompt so the session title stays the prompt.
            format!(r#"{{"type":"user","sessionId":"img","sentAtMs":1000,"message":{{"role":"user","content":[{{"type":"image","source":{{"type":"base64","media_type":"image/png","data":"{payload}"}}}},{{"type":"text","text":"why is this orange?"}}]}}}}"#),
            // Image-only message still yields an event.
            format!(r#"{{"type":"user","sessionId":"img","sentAtMs":1001,"message":{{"role":"user","content":[{{"type":"image","source":{{"type":"base64","media_type":"image/jpeg","data":"{payload}"}}}}]}}}}"#),
            // Tool result with screenshot keeps text + marker in order.
            format!(r#"{{"type":"user","sessionId":"img","sentAtMs":1002,"message":{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t1","content":[{{"type":"text","text":"captured"}},{{"type":"image","source":{{"type":"base64","media_type":"image/png","data":"{payload}"}}}}]}}]}}}}"#),
        ];
        fs::write(&log, format!("{}\n", lines.join("\n"))).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(&mut store, &log, &mut cursors, &mut stats).unwrap();
        assert_eq!(stats.events_added, 3);

        let evs = store.read_session("img", 0, Some(10), 4096, &[]).unwrap().events;
        let contents: Vec<&str> = evs.iter().map(|e| e.content.as_str()).collect();
        assert_eq!(
            contents,
            vec![
                "why is this orange?\n[image: image/png, 3 KB]",
                "[image: image/jpeg, 3 KB]",
                "captured\n[image: image/png, 3 KB]",
            ]
        );
        assert_eq!(evs[2].role, "tool_result");
        assert!(contents.iter().all(|c| !c.contains("QUJD")));

        let sessions = store.list_sessions(None, Some("claude-code"), None, None, 10).unwrap();
        assert_eq!(sessions[0].title.as_deref(), Some("why is this orange?"));

        let hits = store.search("png", None, None, None, None, None, 10).unwrap();
        assert_eq!(hits.len(), 2);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn codex_attachments_become_markers() {
        let base = env::temp_dir().join(format!("rem-sync-codex-attach-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db_path = base.join("rem.db");
        let log_path = base.join("rollout.jsonl");
        let proj_str = base.to_string_lossy().to_string();
        let lines = [
            format!(r#"{{"type":"session_meta","payload":{{"id":"codex-img","cwd":"{proj_str}"}}}}"#),
            r#"{"type":"response_item","timestamp":"2026-12-05T10:00:01Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Remove export button"},{"type":"input_image","image_url":"data:image/png;base64,AAAA"}]}}"#.to_string(),
            r#"{"type":"response_item","timestamp":"2026-12-05T10:00:02Z","payload":{"type":"message","role":"user","content":[{"type":"input_image","image_url":"data:image/jpeg;base64,AAAA"}]}}"#.to_string(),
            r#"{"type":"response_item","timestamp":"2026-12-05T10:00:03Z","payload":{"type":"function_call_output","output":[{"type":"input_image","image_url":"data:image/png;base64,AAAAAAAA"}]}}"#.to_string(),
        ];
        fs::write(&log_path, format!("{}\n", lines.join("\n"))).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let mut cursors = CursorMap::new();
        let mut match_cache = HashMap::new();
        let mut skipped = Vec::new();
        let mut stats = SyncStats::default();
        let roots = vec![fs::canonicalize(&base).unwrap_or(base.clone())];
        ingest_codex_file(&mut store, &roots, &HashSet::new(), &log_path, &mut cursors, &mut match_cache, &mut skipped, &mut stats).unwrap();

        // Previously the image-only message and image-only tool output were dropped (1 event).
        assert_eq!(stats.events_added, 3);
        let evs = store.read_session("codex-img", 0, Some(10), 4096, &[]).unwrap().events;
        let contents: Vec<&str> = evs.iter().map(|e| e.content.as_str()).collect();
        assert_eq!(
            contents,
            vec![
                "Remove export button\n[image: image/png, 3 B]",
                "[image: image/jpeg, 3 B]",
                "[image: image/png, 6 B]",
            ]
        );
        let sessions = store.list_sessions(None, Some("codex"), None, None, 10).unwrap();
        assert_eq!(sessions[0].title.as_deref(), Some("Remove export button"));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn attachment_marker_edge_cases() {
        // Raw base64 file_data (no data: prefix) is sized, never stored as a location.
        let raw = serde_json::json!({"type":"input_file","filename":"a.pdf","file_data":"QUJD".repeat(1000)});
        assert_eq!(attachment_marker(&raw).as_deref(), Some("[file: 3 KB, \"a.pdf\"]"));
        // Malformed data: URI never leaks.
        let bad = serde_json::json!({"type":"input_image","image_url":"data:image/png;base64AAAA"});
        assert_eq!(attachment_marker(&bad).as_deref(), Some("[image]"));
        // Non-base64 data URI uses raw length.
        let svg = serde_json::json!({"type":"input_image","image_url":"data:image/svg+xml,<svg/>"});
        assert_eq!(attachment_marker(&svg).as_deref(), Some("[image: image/svg+xml, 6 B]"));
        // Empty fields are ignored instead of producing "[image: , ...]".
        let empty = serde_json::json!({"type":"image","source":{"type":"base64","media_type":"","data":"AAAA"}});
        assert_eq!(attachment_marker(&empty).as_deref(), Some("[image: 3 B]"));
        // Plain-text document source is sized by raw length.
        let txt = serde_json::json!({"type":"document","source":{"type":"text","media_type":"text/plain","data":"hello"}});
        assert_eq!(attachment_marker(&txt).as_deref(), Some("[document: text/plain, 5 B]"));
        assert_eq!(human_bytes(1024 * 1024 - 100), "1.0 MB");
    }

    #[test]
    fn markers_survive_prompt_cleaning_and_block_order() {
        let img = serde_json::json!({"type":"image","source":{"type":"base64","media_type":"image/png","data":"AAAA"}});
        let m = "[image: image/png, 3 B]";
        let text = |t: &str| serde_json::json!({"type":"text","text":t});
        let run = |blocks: Vec<Value>| extract_claude_content("user", Some(&Value::Array(blocks)));

        // T3-wrapped prompt: wrapper stripped, marker kept.
        let (evs, _) = run(vec![img.clone(), text("<t3_code_instructions>x</t3_code_instructions>\n<user_request>fix it</user_request>")]);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].2, format!("fix it\n{m}"));

        // Text before image: still one event.
        let (evs, _) = run(vec![text("fix this"), img.clone()]);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].2, format!("fix this\n{m}"));

        // Empty/system-only text doesn't swallow the marker.
        let (evs, _) = run(vec![img.clone(), text("  "), text("# AGENTS.md instructions for /x"), text("real")]);
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].2, format!("real\n{m}"));

        // Codex: leading input_image no longer defeats unwrapping or becomes the title.
        let content = serde_json::json!([
            {"type":"input_image","image_url":"data:image/png;base64,AAAA"},
            {"type":"input_text","text":"<user_request>ship it</user_request>"}
        ]);
        let (raw, markers) = split_codex_content(Some(&content));
        let (cleaned, _) = clean_user_prompt(&raw);
        let joined = append_markers(cleaned, markers);
        assert_eq!(joined, format!("ship it\n{m}"));
        assert_eq!(first_line_title(&joined), "ship it");
    }

    fn bump_mtime(path: &Path, delta_secs: u64) {
        let cur = fs::metadata(path).unwrap().modified().unwrap();
        fs::File::open(path)
            .unwrap()
            .set_modified(cur + std::time::Duration::from_secs(delta_secs))
            .unwrap();
    }

    fn codex_meta(id: &str, cwd: &Path) -> String {
        serde_json::json!({"type":"session_meta","payload":{"id":id,"cwd":cwd}}).to_string()
    }

    fn codex_msg(role: &str, text: &str) -> String {
        let kind = if role == "user" { "input_text" } else { "output_text" };
        serde_json::json!({
            "type": "response_item",
            "payload": {"type": "message", "role": role, "content": [{"type": kind, "text": text}]}
        })
        .to_string()
    }

    #[test]
    fn empty_adopted_cursor_survives_outage() {
        let base = env::temp_dir().join(format!("rem-empty-outage-{}-{}", std::process::id(), now_ms()));
        let (proj, other) = (base.join("proj"), base.join("other"));
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&other).unwrap();
        let id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
        let log = base.join(format!("rollout-{id}.jsonl"));
        let header = codex_msg(
            "user",
            "Context handoff (full_thread_summary):\nProvider context handoff. Thread: parent.",
        );
        fs::write(&log, format!("{}\n{header}\n", codex_meta(id, &other))).unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let roots = vec![fs::canonicalize(&proj).unwrap()];
        let adopted = HashSet::from([id.to_string()]);
        let mut cursors = store.load_all_cursors();
        let mut cache = HashMap::new();
        let mut skipped = Vec::new();
        ingest_codex_file(&mut store, &roots, &adopted, &log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        store
            .conn()
            .execute("UPDATE sessions SET thread_id = 'side' WHERE session_id = ?1", [id])
            .unwrap();
        let key = log.to_string_lossy().to_string();
        let cursor_before = cursors[&key];
        assert_eq!(cursor_before.2, EMPTY_INGESTED);

        // Append a real turn while T3 is unavailable (`adopted` empty).
        let mut f = fs::OpenOptions::new().append(true).open(&log).unwrap();
        writeln!(f, "{}", codex_msg("user", "Outage turn")).unwrap();
        drop(f);
        bump_mtime(&log, 2);

        skipped.clear();
        ingest_codex_file(&mut store, &roots, &HashSet::new(), &log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        assert!(skipped.is_empty());
        assert_eq!(store.load_all_cursors()[&key], cursor_before);

        // On recovery, the real turn lands at seq 0 and keeps the side thread mapping.
        ingest_codex_file(&mut store, &roots, &adopted, &log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        let page = store.read_thread("side", 0, Some(5), 4096, &[]).unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].seq, 0);
        assert_eq!(page.events[0].content, "Outage turn");
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn unmatched_changed_rollout_preserves_ingested_cursor() {
        let base = env::temp_dir().join(format!("rem-unmatched-keep-{}-{}", std::process::id(), now_ms()));
        let (proj, other) = (base.join("proj"), base.join("other"));
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&other).unwrap();
        let log = base.join("rollout-local.jsonl");
        fs::write(&log, format!("{}\n{}\n", codex_meta("local-1", &proj), codex_msg("user", "Local turn"))).unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let roots = vec![fs::canonicalize(&proj).unwrap()];
        let mut cursors = CursorMap::new();
        let mut cache = HashMap::new();
        let mut skipped = Vec::new();
        ingest_codex_file(&mut store, &roots, &HashSet::new(), &log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        let key = log.to_string_lossy().to_string();
        let saved = cursors[&key];
        assert_eq!(saved.2, 1);

        // Replace with a foreign rollout at the same path.
        fs::write(&log, format!("{}\n{}\n{}\n", codex_meta("foreign-1", &other), codex_msg("user", "Foreign 1"), codex_msg("user", "Foreign 2"))).unwrap();
        bump_mtime(&log, 2);
        skipped.clear();
        ingest_codex_file(&mut store, &roots, &HashSet::new(), &log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        assert!(skipped.is_empty());
        assert_eq!(store.load_all_cursors()[&key], saved);
        assert!(store.read_session("foreign-1", 0, Some(5), 4096, &[]).unwrap().events.is_empty());

        // Replace with malformed metadata.
        fs::write(&log, "not-json\nmore-bytes-here\n").unwrap();
        bump_mtime(&log, 4);
        skipped.clear();
        ingest_codex_file(&mut store, &roots, &HashSet::new(), &log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        assert!(skipped.is_empty());
        assert_eq!(store.load_all_cursors()[&key], saved);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn stale_skip_cannot_overwrite_ingested_cursor() {
        let base = env::temp_dir().join(format!("rem-stale-skip-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db = base.join("rem.db");
        let s1 = Store::open(&db).unwrap();
        let s2 = Store::open(&db).unwrap();

        save_cursor(&s1, "/pos.jsonl", 100, 1000, 3).unwrap();
        save_cursor(&s1, "/empty.jsonl", 50, 1000, EMPTY_INGESTED).unwrap();
        save_cursor(&s1, "/skip.jsonl", 40, 1000, 0).unwrap();

        assert!(!save_skipped_cursor(&s2, "/pos.jsonl", 200, 2000).unwrap());
        assert!(!save_skipped_cursor(&s2, "/empty.jsonl", 200, 2000).unwrap());
        assert!(save_skipped_cursor(&s2, "/skip.jsonl", 200, 2000).unwrap());
        assert!(save_skipped_cursor(&s2, "/fresh.jsonl", 80, 2000).unwrap());

        let cur = s1.load_all_cursors();
        assert_eq!(cur["/pos.jsonl"], (100, 1000, 3));
        assert_eq!(cur["/empty.jsonl"], (50, 1000, EMPTY_INGESTED));
        assert_eq!(cur["/skip.jsonl"], (200, 2000, 0));
        assert_eq!(cur["/fresh.jsonl"], (80, 2000, 0));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn codex_metadata_controls_adoption() {
        let base = env::temp_dir().join(format!("rem-meta-adopt-{}-{}", std::process::id(), now_ms()));
        let (proj, other) = (base.join("proj"), base.join("other"));
        let codex_dir = base.join(".codex/sessions");
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&other).unwrap();
        fs::create_dir_all(&codex_dir).unwrap();

        let adopted_id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
        let fallback_id = "02b2bf3d-fc51-8891-b4be-4f6e2dcb4c5d";
        // 1) Nonstandard filename with payload.id = adopted_id.
        let nonstd = codex_dir.join("arbitrary.jsonl");
        fs::write(&nonstd, format!("{}\n{}\n", codex_meta(adopted_id, &other), codex_msg("user", "Nonstandard file"))).unwrap();
        // 2) Conflicting filename suffix matching adopted_id, but payload.id is unrelated.
        let conflict = codex_dir.join(format!("rollout-2026-12-07T10-00-00-{adopted_id}.jsonl"));
        fs::write(&conflict, format!("{}\n{}\n", codex_meta("different-id", &other), codex_msg("user", "Wrong owner"))).unwrap();
        // 3) payload.session_id fallback (no payload.id).
        let sess_id_file = codex_dir.join("legacy-name.jsonl");
        let legacy_meta = serde_json::json!({"type":"session_meta","payload":{"session_id":fallback_id,"cwd":other}}).to_string();
        fs::write(&sess_id_file, format!("{legacy_meta}\n{}\n", codex_msg("user", "Session ID fallback"))).unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let roots = vec![fs::canonicalize(&proj).unwrap()];
        let mut cursors = CursorMap::new();
        let mut cache = HashMap::new();
        let mut stats = SyncStats::default();

        // First sync with no adoptions skips all three unchanged files.
        sync_codex(&mut store, &roots, &HashSet::new(), &base, &mut cursors, &mut cache, &mut stats).unwrap();
        assert_eq!(stats.events_added, 0);

        // Adopt both IDs and invalidate skipped cursors (as sync_project_transcripts does).
        invalidate_skipped_in_memory(&mut cursors);
        let adopted = HashSet::from([adopted_id.to_string(), fallback_id.to_string()]);
        sync_codex(&mut store, &roots, &adopted, &base, &mut cursors, &mut cache, &mut stats).unwrap();

        assert_eq!(store.read_session(adopted_id, 0, Some(5), 4096, &[]).unwrap().events.len(), 1);
        assert_eq!(store.read_session(fallback_id, 0, Some(5), 4096, &[]).unwrap().events.len(), 1);
        assert!(store.read_session("different-id", 0, Some(5), 4096, &[]).unwrap().events.is_empty());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn new_known_root_rechecks_skipped_rollout() {
        let base = env::temp_dir().join(format!("rem-new-root-{}-{}", std::process::id(), now_ms()));
        let (proj, wt2) = (base.join("proj"), base.join("wt2"));
        let codex_dir = base.join(".codex/sessions");
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&wt2).unwrap();
        fs::create_dir_all(&codex_dir).unwrap();
        let proj_c = fs::canonicalize(&proj).unwrap();
        let wt2_c = fs::canonicalize(&wt2).unwrap();

        let log = codex_dir.join("rollout-wt2.jsonl");
        fs::write(&log, format!("{}\n{}\n", codex_meta("wt2-sess", &wt2_c), codex_msg("user", "From new worktree"))).unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let roots1 = store.record_and_load_roots(std::slice::from_ref(&proj_c));
        let mut cursors = store.load_all_cursors();
        let mut cache = HashMap::new();
        sync_codex(&mut store, &roots1, &HashSet::new(), &base, &mut cursors, &mut cache, &mut SyncStats::default()).unwrap();
        assert!(store.read_session("wt2-sess", 0, Some(5), 4096, &[]).unwrap().events.is_empty());

        // Register wt2 without touching the rollout file; skipped cursor is invalidated and rechecked.
        let roots2 = store.record_and_load_roots(&[proj_c, wt2_c]);
        let mut cursors2 = store.load_all_cursors();
        sync_codex(&mut store, &roots2, &HashSet::new(), &base, &mut cursors2, &mut HashMap::new(), &mut SyncStats::default()).unwrap();
        let evs = store.read_session("wt2-sess", 0, Some(5), 4096, &[]).unwrap().events;
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].content, "From new worktree");
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn jsonl_resume_boundary() {
        let base = env::temp_dir().join(format!("rem-boundary-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let proj = fs::canonicalize(&base).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let mut cursors = CursorMap::new();

        // --- Claude: truncation, shifted boundary, changed same-size ---
        let claude_log = base.join("claude.jsonl");
        let c_line = |txt: &str| {
            serde_json::json!({"type":"user","sessionId":"c1","sentAtMs":1000,"message":{"role":"user","content":txt}}).to_string()
        };
        let initial = format!("{}\n{}\n", c_line("alpha"), c_line("bravo"));
        fs::write(&claude_log, &initial).unwrap();
        ingest_claude_file(&mut store, &claude_log, &mut cursors, &mut SyncStats::default()).unwrap();
        assert_eq!(store.read_session("c1", 0, Some(10), 4096, &[]).unwrap().events.len(), 2);

        // Changed same-size file (existing seqs stay immutable; restarts from 0 cleanly).
        let same_size = format!("{}\n{}\n", c_line("ALPHA"), c_line("BRAVO"));
        assert_eq!(same_size.len(), initial.len());
        fs::write(&claude_log, &same_size).unwrap();
        bump_mtime(&claude_log, 2);
        ingest_claude_file(&mut store, &claude_log, &mut cursors, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("c1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs[0].content, "alpha"); // append-only preserved

        // Shifted boundary (longer file where saved offset lands mid-line): restarts and adds seq 2.
        let shifted = format!("{}\n{}\n{}\n", c_line("alpha-shifted-longer"), c_line("bravo"), c_line("charlie"));
        assert_ne!(shifted.as_bytes()[initial.len() - 1], b'\n');
        fs::write(&claude_log, &shifted).unwrap();
        bump_mtime(&claude_log, 4);
        ingest_claude_file(&mut store, &claude_log, &mut cursors, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("c1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.len(), 3);
        assert_eq!(evs[2].content, "charlie");

        // Truncation (shorter file): restarts at 0 without breaking existing events.
        fs::write(&claude_log, format!("{}\n", c_line("short"))).unwrap();
        bump_mtime(&claude_log, 6);
        ingest_claude_file(&mut store, &claude_log, &mut cursors, &mut SyncStats::default()).unwrap();
        assert_eq!(cursors[&claude_log.to_string_lossy().to_string()].2, 1);

        // --- Codex: shifted boundary + longer metadata line ---
        let codex_log = base.join("rollout-c.jsonl");
        let m_short = codex_meta("x1", &proj);
        let init_codex = format!("{m_short}\n{}\n", codex_msg("user", "t0"));
        fs::write(&codex_log, &init_codex).unwrap();
        let mut cache = HashMap::new();
        let mut skipped = Vec::new();
        ingest_codex_file(&mut store, std::slice::from_ref(&proj), &HashSet::new(), &codex_log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        assert_eq!(store.read_session("x1", 0, Some(10), 4096, &[]).unwrap().events.len(), 1);

        // Longer metadata line so saved offset falls INSIDE line 0.
        let m_long = serde_json::json!({
            "type": "session_meta",
            "payload": {"id": "x1", "cwd": proj, "extra": "x".repeat(init_codex.len() + 32)}
        })
        .to_string();
        fs::write(&codex_log, format!("{m_long}\n{}\n{}\n", codex_msg("user", "t0"), codex_msg("user", "t1"))).unwrap();
        bump_mtime(&codex_log, 2);
        ingest_codex_file(&mut store, std::slice::from_ref(&proj), &HashSet::new(), &codex_log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("x1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.len(), 2);
        assert_eq!(evs[0].content, "t0");
        assert_eq!(evs[1].content, "t1");

        // Shifted Codex boundary on larger replacement.
        let prev_off = cursors[&codex_log.to_string_lossy().to_string()].0 as usize;
        let shifted_codex = format!(
            "{m_long}\n{}\n{}\n{}\n",
            codex_msg("user", "t0-shifted"),
            codex_msg("user", "t1-also-shifted"),
            codex_msg("user", "t2-new")
        );
        assert!(shifted_codex.len() > prev_off);
        assert_ne!(shifted_codex.as_bytes()[prev_off - 1], b'\n');
        fs::write(&codex_log, &shifted_codex).unwrap();
        bump_mtime(&codex_log, 4);
        ingest_codex_file(&mut store, &[proj], &HashSet::new(), &codex_log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("x1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.len(), 3);
        assert_eq!(evs[2].content, "t2-new");
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn jsonl_invalid_utf8_and_partial_tail() {
        let base = env::temp_dir().join(format!("rem-utf8-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let proj = fs::canonicalize(&base).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let mut cursors = CursorMap::new();

        // Claude file: valid line 1, invalid UTF-8 line, malformed JSON line, valid line 2, partial tail.
        let c_log = base.join("c.jsonl");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(br#"{"type":"user","sessionId":"u1","sentAtMs":1000,"message":{"role":"user","content":"one"}}"#);
        bytes.push(b'\n');
        bytes.extend_from_slice(&[0xff, 0xfe, b'b', b'a', b'd', b'\n']);
        bytes.extend_from_slice(b"{not-json}\n");
        bytes.extend_from_slice(br#"{"type":"user","sessionId":"u1","sentAtMs":1001,"message":{"role":"user","content":"two"}}"#);
        bytes.push(b'\n');
        bytes.extend_from_slice(br#"{"type":"user","sessionId":"u1","sentAtMs":1002,"message":{"role":"user","content":"thr"#);
        fs::write(&c_log, &bytes).unwrap();

        ingest_claude_file(&mut store, &c_log, &mut cursors, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("u1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.iter().map(|e| e.content.as_str()).collect::<Vec<_>>(), ["one", "two"]);

        let mut f = fs::OpenOptions::new().append(true).open(&c_log).unwrap();
        f.write_all(b"ee\"}}\n").unwrap();
        drop(f);
        ingest_claude_file(&mut store, &c_log, &mut cursors, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("u1", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.iter().map(|e| e.content.as_str()).collect::<Vec<_>>(), ["one", "two", "three"]);

        // Codex file: same invalid UTF-8 + partial tail.
        let x_log = base.join("rollout-u2.jsonl");
        let mut xbytes = Vec::new();
        xbytes.extend_from_slice(codex_meta("u2", &proj).as_bytes());
        xbytes.push(b'\n');
        xbytes.extend_from_slice(codex_msg("user", "c1").as_bytes());
        xbytes.push(b'\n');
        xbytes.extend_from_slice(&[0xff, 0x80, b'\n']);
        xbytes.extend_from_slice(codex_msg("user", "c2").as_bytes());
        xbytes.push(b'\n');
        let full_c3 = codex_msg("user", "c3");
        let split = full_c3.len() - 5;
        xbytes.extend_from_slice(&full_c3.as_bytes()[..split]);
        fs::write(&x_log, &xbytes).unwrap();

        let mut cache = HashMap::new();
        let mut skipped = Vec::new();
        ingest_codex_file(&mut store, std::slice::from_ref(&proj), &HashSet::new(), &x_log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("u2", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.iter().map(|e| e.content.as_str()).collect::<Vec<_>>(), ["c1", "c2"]);

        let mut f = fs::OpenOptions::new().append(true).open(&x_log).unwrap();
        f.write_all(&full_c3.as_bytes()[split..]).unwrap();
        f.write_all(b"\n").unwrap();
        drop(f);
        ingest_codex_file(&mut store, &[proj], &HashSet::new(), &x_log, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("u2", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.iter().map(|e| e.content.as_str()).collect::<Vec<_>>(), ["c1", "c2", "c3"]);
        let _ = fs::remove_dir_all(&base);
    }

    struct FailAtReader {
        data: Vec<u8>,
        pos: usize,
        fail_at: Option<usize>,
    }

    impl Read for FailAtReader {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if let Some(limit) = self.fail_at {
                if self.pos >= limit {
                    return Err(std::io::Error::other("injected io error"));
                }
                let avail = (limit - self.pos).min(out.len());
                out[..avail].copy_from_slice(&self.data[self.pos..self.pos + avail]);
                self.pos += avail;
                return Ok(avail);
            }
            let avail = (self.data.len() - self.pos).min(out.len());
            out[..avail].copy_from_slice(&self.data[self.pos..self.pos + avail]);
            self.pos += avail;
            Ok(avail)
        }
    }

    impl Seek for FailAtReader {
        fn seek(&mut self, style: SeekFrom) -> std::io::Result<u64> {
            let next = match style {
                SeekFrom::Start(n) => n as i64,
                SeekFrom::End(d) => self.data.len() as i64 + d,
                SeekFrom::Current(d) => self.pos as i64 + d,
            };
            if next < 0 {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "negative seek"));
            }
            self.pos = next as usize;
            Ok(self.pos as u64)
        }
    }

    #[test]
    fn jsonl_io_error_retries() {
        let base = env::temp_dir().join(format!("rem-ioerr-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let proj = fs::canonicalize(&base).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let mut cursors = CursorMap::new();

        // Claude injected I/O error mid-stream.
        let l1 = "{\"type\":\"user\",\"sessionId\":\"io-c\",\"sentAtMs\":1000,\"message\":{\"role\":\"user\",\"content\":\"first\"}}\n";
        let l2 = "{\"type\":\"user\",\"sessionId\":\"io-c\",\"sentAtMs\":1001,\"message\":{\"role\":\"user\",\"content\":\"second\"}}\n";
        let data = format!("{l1}{l2}").into_bytes();
        let r_fail = BufReader::with_capacity(8, FailAtReader { data: data.clone(), pos: 0, fail_at: Some(l1.len() + 4) });
        ingest_claude_reader(&mut store, "/io-c.jsonl", "io-c", r_fail, data.len() as u64, 5000, 0, 0, 0, &mut cursors, &mut SyncStats::default()).unwrap();
        assert_eq!(cursors["/io-c.jsonl"], (l1.len() as u64, 0, 1));
        assert_eq!(store.read_session("io-c", 0, Some(10), 4096, &[]).unwrap().events.len(), 1);

        let (off, pm, ps) = cursors["/io-c.jsonl"];
        let r_ok = BufReader::with_capacity(8, FailAtReader { data: data.clone(), pos: 0, fail_at: None });
        ingest_claude_reader(&mut store, "/io-c.jsonl", "io-c", r_ok, data.len() as u64, 5000, off, pm, ps, &mut cursors, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("io-c", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.iter().map(|e| e.content.as_str()).collect::<Vec<_>>(), ["first", "second"]);
        assert_eq!(cursors["/io-c.jsonl"], (data.len() as u64, 5000, 2));

        // Codex injected I/O error mid-stream.
        let x0 = format!("{}\n", codex_meta("io-x", &proj));
        let x1 = format!("{}\n", codex_msg("user", "x-first"));
        let x2 = format!("{}\n", codex_msg("user", "x-second"));
        let xdata = format!("{x0}{x1}{x2}").into_bytes();
        let mut cache = HashMap::new();
        let mut skipped = Vec::new();
        let xr_fail = BufReader::with_capacity(8, FailAtReader { data: xdata.clone(), pos: 0, fail_at: Some(x0.len() + x1.len() + 4) });
        ingest_codex_reader(&mut store, std::slice::from_ref(&proj), &HashSet::new(), "/io-x.jsonl", "io-x", false, xr_fail, xdata.len() as u64, 5000, None, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        assert_eq!(cursors["/io-x.jsonl"], ((x0.len() + x1.len()) as u64, 0, 1));

        let orig = cursors.get("/io-x.jsonl").copied();
        let xr_ok = BufReader::with_capacity(8, FailAtReader { data: xdata.clone(), pos: 0, fail_at: None });
        ingest_codex_reader(&mut store, &[proj], &HashSet::new(), "/io-x.jsonl", "io-x", false, xr_ok, xdata.len() as u64, 5000, orig, &mut cursors, &mut cache, &mut skipped, &mut SyncStats::default()).unwrap();
        let evs = store.read_session("io-x", 0, Some(10), 4096, &[]).unwrap().events;
        assert_eq!(evs.iter().map(|e| e.content.as_str()).collect::<Vec<_>>(), ["x-first", "x-second"]);
        assert_eq!(cursors["/io-x.jsonl"], (xdata.len() as u64, 5000, 2));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn warm_sync_is_idempotent() {
        let base = env::temp_dir().join(format!("rem-warm-{}-{}", std::process::id(), now_ms()));
        let proj = base.join("proj");
        let codex_dir = base.join(".codex/sessions");
        let t3_dir = base.join("t3");
        fs::create_dir_all(&proj).unwrap();
        fs::create_dir_all(&codex_dir).unwrap();
        fs::create_dir_all(&t3_dir).unwrap();
        let proj_c = fs::canonicalize(&proj).unwrap();
        let proj_str = proj_c.to_string_lossy().to_string();

        let local_log = codex_dir.join("rollout-local-1.jsonl");
        let foreign_log = codex_dir.join("rollout-foreign-1.jsonl");
        let adopted_id = "01a1ae2c-eb40-7780-a3ad-3e5d1cba3b4c";
        let adopted_log = codex_dir.join(format!("rollout-2026-12-07T10-00-00-{adopted_id}.jsonl"));
        fs::write(&local_log, format!("{}\n{}\n", codex_meta("local-1", &proj_c), codex_msg("user", "Local"))).unwrap();
        fs::write(&foreign_log, format!("{}\n{}\n", codex_meta("foreign-1", Path::new("/elsewhere/f")), codex_msg("user", "Foreign"))).unwrap();
        fs::write(&adopted_log, format!("{}\n{}\n", codex_meta(adopted_id, Path::new("/elsewhere/a")), codex_msg("user", "Adopted"))).unwrap();

        let state = t3_dir.join("statev2.sqlite");
        let db = rusqlite::Connection::open(&state).unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
             CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
             CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
             CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
             INSERT INTO projection_projects VALUES ('p', '{proj_str}'), ('a', '/elsewhere/a');
             INSERT INTO orchestration_v2_projection_threads VALUES ('t-local', 'p', '{{}}'), ('t-adopt', 'a', '{{}}');
             INSERT INTO orchestration_v2_projection_messages VALUES ('t-adopt', 'user', '1', '{{\"senderThreadId\":\"t-local\"}}');
             INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('t-local', '{{\"nativeThreadRef\":{{\"nativeId\":\"local-1\",\"strength\":\"strong\"}}}}'),
                ('t-adopt', '{{\"nativeThreadRef\":{{\"nativeId\":\"{adopted_id}\",\"strength\":\"strong\"}}}}');"
        ))
        .unwrap();
        drop(db);
        let settled = std::time::SystemTime::now() - std::time::Duration::from_secs(10);
        fs::File::open(&state).unwrap().set_modified(settled).unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let known_roots = store.record_and_load_roots(&[proj_c]);
        let mut cursors = store.load_all_cursors();
        let mut cache = HashMap::new();

        // Run the full sync loop helper directly using `state` (no global HOME/T3CODE_HOME mutation).
        let run_once = |store: &mut Store, cursors: &mut CursorMap, cache: &mut HashMap<String, bool>| -> SyncStats {
            let mut stats = SyncStats::default();
            for _ in 0..4 {
                let (adopted, mut owners, newly_visible) =
                    crate::t3::adopted_sessions_for_sync(store, &state, &known_roots);
                if newly_visible {
                    invalidate_skipped_in_memory(cursors);
                }
                sync_codex(store, &known_roots, &adopted.ids, &base, cursors, cache, &mut stats).unwrap();
                if !crate::t3::fill_and_adopt_with_owners(store, &state, &known_roots, owners.take()) {
                    break;
                }
                invalidate_skipped_in_memory(cursors);
            }
            stats
        };

        let s1 = run_once(&mut store, &mut cursors, &mut cache);
        assert_eq!(s1.events_added, 2);
        assert!(store.last_t3_sync.is_some());

        // Lock out T3 and transcripts on Unix to prove warm sync does zero opens, zero rereads, and zero T3 scans.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for p in [&state, &local_log, &foreign_log, &adopted_log] {
                fs::set_permissions(p, fs::Permissions::from_mode(0o000)).unwrap();
            }
        }
        let writes_before = store.conn().total_changes();
        let s2 = run_once(&mut store, &mut cursors, &mut cache);
        assert_eq!(s2.files_ingested, 0);
        assert_eq!(s2.events_added, 0);
        assert_eq!(store.conn().total_changes(), writes_before);
        assert!(store.last_t3_sync.is_some());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for p in [&state, &local_log, &foreign_log, &adopted_log] {
                let _ = fs::set_permissions(p, fs::Permissions::from_mode(0o644));
            }
        }
        let _ = fs::remove_dir_all(&base);
    }
}
