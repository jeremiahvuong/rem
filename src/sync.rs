use crate::db::Store;
use crate::project::ProjectContext;
use rusqlite::params;
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

pub(crate) type CursorMap = HashMap<String, (u64, i64, i64)>;

/// Marker stored in `ingest_cursors.next_seq` for an adopted transcript that parsed 0 events,
/// distinguishing it from an un-adopted skip cursor (`next_seq == 0`).
const EMPTY_ADOPTED: i64 = -1;

pub(crate) struct ProjectMatcher<'a> {
    ctx: &'a ProjectContext,
    cache: HashMap<String, bool>,
}

impl<'a> ProjectMatcher<'a> {
    pub(crate) fn new(ctx: &'a ProjectContext) -> Self {
        Self {
            ctx,
            cache: HashMap::new(),
        }
    }

    pub(crate) fn ctx(&self) -> &'a ProjectContext {
        self.ctx
    }

    pub(crate) fn matches(&mut self, raw: &str) -> bool {
        if let Some(&hit) = self.cache.get(raw) {
            return hit;
        }
        let matched = self.ctx.owns(Path::new(raw));
        self.cache.insert(raw.to_string(), matched);
        matched
    }
}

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
    let mut cursors = store.load_all_cursors();
    let mut matcher = ProjectMatcher::new(ctx);
    let mut stats = SyncStats::default();

    for _ in 0..4 {
        let adopted = crate::t3::adopted_sessions(store, &state_db);
        sync_claude_code(store, &mut matcher, &adopted, &home, &mut cursors, &mut stats)?;
        sync_codex(
            store,
            &mut matcher,
            &adopted.ids,
            &home,
            &mut cursors,
            &mut stats,
        )?;
        crate::antigravity::sync_antigravity_with_cache(
            store,
            &mut matcher,
            &adopted.ids,
            &home,
            &mut cursors,
            &mut stats,
        )?;

        // A side chat in another project can start without appending to the parent transcript.
        if !crate::t3::fill_and_adopt(store, &state_db, &mut matcher) {
            break;
        }
    }

    Ok(stats)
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

struct ClaudeCandidate {
    path: PathBuf,
    is_adopted: bool,
    parent_log: Option<PathBuf>,
}

enum ClaudeOwnership {
    Owned,
    Foreign,
    Deferred,
}

fn claude_top_session_id<'a>(dir: &Path, path: &'a Path) -> Option<(&'a str, Option<PathBuf>)> {
    let rel = path.strip_prefix(dir).ok()?;
    let mut comps = rel.components();
    let first = comps.next()?.as_os_str().to_str()?;
    if comps.next().is_none() {
        Some((first.strip_suffix(".jsonl")?, None))
    } else {
        Some((first, Some(dir.join(format!("{first}.jsonl")))))
    }
}

fn read_initial_claude_cwd(path: &Path) -> Option<String> {
    let file = File::open(path).ok()?;
    let mut reader = BufReader::with_capacity(16 * 1024, file);
    read_initial_claude_cwd_from_reader(&mut reader)
}

fn read_initial_claude_cwd_from_reader<R: BufRead>(reader: &mut R) -> Option<String> {
    let mut line = String::new();
    for _ in 0..1024 {
        line.clear();
        let Ok(n) = reader.read_line(&mut line) else {
            return None;
        };
        if n == 0 || !line.ends_with('\n') {
            return None;
        }
        if !line.contains("\"cwd\"") {
            continue;
        }
        if let Ok(val) = serde_json::from_str::<Value>(line.trim()) {
            if let Some(cwd) = val.get("cwd").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                return Some(cwd.to_string());
            }
        }
    }
    None
}

fn verify_claude_ownership<R: BufRead>(
    reader: &mut R,
    parent_log: Option<&Path>,
    matcher: &mut ProjectMatcher<'_>,
    parent_cwd_cache: &mut HashMap<PathBuf, Option<String>>,
) -> ClaudeOwnership {
    if let Some(cwd) = read_initial_claude_cwd_from_reader(reader) {
        return if matcher.matches(&cwd) {
            ClaudeOwnership::Owned
        } else {
            ClaudeOwnership::Foreign
        };
    }
    let Some(parent) = parent_log else {
        return ClaudeOwnership::Deferred;
    };
    let parent_cwd = parent_cwd_cache
        .entry(parent.to_path_buf())
        .or_insert_with(|| read_initial_claude_cwd(parent))
        .clone();
    match parent_cwd {
        Some(cwd) if matcher.matches(&cwd) => ClaudeOwnership::Owned,
        Some(_) => ClaudeOwnership::Foreign,
        None => ClaudeOwnership::Deferred,
    }
}

fn flush_skipped_cursors(
    store: &Store,
    cursors: &mut CursorMap,
    skipped_cursors: Vec<(String, u64, i64, i64)>,
) -> Result<(), String> {
    if skipped_cursors.is_empty() {
        return Ok(());
    }
    store
        .conn()
        .execute_batch("BEGIN")
        .map_err(|e| format!("begin tx failed: {e}"))?;
    let res = (|| -> Result<(), String> {
        for (key, offset, mtime_ms, seq) in skipped_cursors {
            save_cursor(store, &key, offset, mtime_ms, seq)?;
            cursors.insert(key, (offset, mtime_ms, seq));
        }
        Ok(())
    })();
    match res {
        Ok(()) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit tx failed: {e}"));
            }
            Ok(())
        }
        Err(e) => {
            let _ = store.conn().execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

fn sync_claude_code(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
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
    for root in &matcher.ctx().worktree_roots {
        let candidate = projects_root.join(encode_claude_project_dir(root));
        if candidate.is_dir() {
            dirs_to_check.insert(candidate);
        }
    }
    // Preserve a verified invocation subdirectory as a discovery hint without granting root authority.
    if let Some(hint) = matcher.ctx().claude_hint_dir() {
        if matcher.ctx().owns(hint) {
            let candidate = projects_root.join(encode_claude_project_dir(hint));
            if candidate.is_dir() {
                dirs_to_check.insert(candidate);
            }
        }
    }

    let mut seen: HashSet<PathBuf> = HashSet::new();
    let mut candidates: Vec<ClaudeCandidate> = Vec::new();
    for dir in &dirs_to_check {
        let mut dir_files = Vec::new();
        collect_jsonl_recursive(dir, &mut dir_files);
        for path in dir_files {
            if !seen.insert(path.clone()) {
                continue;
            }
            let (is_adopted, parent_log) = match claude_top_session_id(dir, &path) {
                Some((id, parent)) => (adopted.ids.contains(id), parent),
                None => (false, None),
            };
            candidates.push(ClaudeCandidate {
                path,
                is_adopted,
                parent_log,
            });
        }
    }
    // Adopted threads ran in other folders: take only their `<id>.jsonl` and `<id>/subagents/`.
    for root in &adopted.roots {
        let dir = projects_root.join(encode_claude_project_dir(root));
        if dirs_to_check.contains(&dir) {
            continue;
        }
        for id in &adopted.ids {
            let log = dir.join(format!("{id}.jsonl"));
            if log.is_file() && seen.insert(log.clone()) {
                candidates.push(ClaudeCandidate {
                    path: log.clone(),
                    is_adopted: true,
                    parent_log: None,
                });
            }
            let mut sub_files = Vec::new();
            collect_jsonl_recursive(&dir.join(id), &mut sub_files);
            for path in sub_files {
                if seen.insert(path.clone()) {
                    candidates.push(ClaudeCandidate {
                        path,
                        is_adopted: true,
                        parent_log: Some(log.clone()),
                    });
                }
            }
        }
    }

    let mut parent_cwd_cache: HashMap<PathBuf, Option<String>> = HashMap::new();
    let mut skipped_cursors: Vec<(String, u64, i64, i64)> = Vec::new();
    let mut first_err: Option<String> = None;

    for cand in candidates {
        stats.files_scanned += 1;
        if let Err(e) = ingest_claude_file(
            store,
            matcher,
            &cand.path,
            cand.is_adopted,
            cand.parent_log.as_deref(),
            &mut parent_cwd_cache,
            cursors,
            &mut skipped_cursors,
            stats,
        ) {
            first_err = Some(e);
            break;
        }
    }

    flush_skipped_cursors(store, cursors, skipped_cursors)?;
    if let Some(e) = first_err {
        return Err(e);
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

#[allow(clippy::too_many_arguments)]
fn ingest_claude_file(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    path: &Path,
    is_adopted: bool,
    parent_log: Option<&Path>,
    parent_cwd_cache: &mut HashMap<PathBuf, Option<String>>,
    cursors: &mut CursorMap,
    skipped_cursors: &mut Vec<(String, u64, i64, i64)>,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let Some((mtime_ms, len)) = file_mtime_and_len(path) else {
        return Ok(());
    };
    let key = path.to_string_lossy().to_string();
    let (start_offset, prev_mtime, prev_seq) = match cursors.get(&key) {
        Some(&(off, mtime, EMPTY_ADOPTED)) => (off, mtime, 0),
        Some(&c) if !is_adopted || c.2 > 0 => c,
        _ => (0, 0, 0),
    };
    if start_offset == len && prev_mtime == mtime_ms {
        return Ok(());
    }
    let (seek_to, mut next_seq) = if len < start_offset {
        (0, 0)
    } else {
        (start_offset, prev_seq)
    };

    let Ok(file) = File::open(path) else {
        return Ok(());
    };
    let mut reader = BufReader::with_capacity(64 * 1024, file);

    // Every changed, non-adopted Claude file must prove ownership via its initial top-level `cwd`
    // (or its parent's initial `cwd` for subagent files without one).
    if !is_adopted {
        match verify_claude_ownership(&mut reader, parent_log, matcher, parent_cwd_cache) {
            ClaudeOwnership::Owned => {}
            ClaudeOwnership::Foreign => {
                skipped_cursors.push((key, len, mtime_ms, prev_seq));
                return Ok(());
            }
            ClaudeOwnership::Deferred => {
                return Ok(());
            }
        }
        if reader.seek(SeekFrom::Start(seek_to)).is_err() {
            return Ok(());
        }
    } else if seek_to > 0 && reader.seek(SeekFrom::Start(seek_to)).is_err() {
        return Ok(());
    }

    let fallback_sid = path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("claude-session")
        .to_string();

    store
        .conn()
        .execute_batch("BEGIN")
        .map_err(|e| format!("begin tx failed: {e}"))?;

    let result: Result<(u64, usize), String> = (|| {
        let mut line = String::new();
        let mut offset = seek_to;
        let mut added_here = 0usize;
        let mut sessions: HashMap<String, PendingSession> = HashMap::new();

        loop {
            line.clear();
            let Ok(n) = reader.read_line(&mut line) else {
                break;
            };
            if n == 0 {
                break;
            }
            // Don't consume a half-written trailing line; wait until the writer flushes '\n'.
            if !line.ends_with('\n') {
                break;
            }
            offset += n as u64;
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
                .unwrap_or(&fallback_sid);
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

        let seq = if is_adopted && next_seq == 0 {
            EMPTY_ADOPTED
        } else {
            next_seq
        };
        save_cursor(store, &key, offset, mtime_ms, seq)?;
        cursors.insert(key, (offset, mtime_ms, seq));
        Ok((offset, added_here))
    })();

    match result {
        Ok((_, added_here)) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit tx failed: {e}"));
            }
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
    matcher: &mut ProjectMatcher<'_>,
    adopted: &HashSet<String>,
    home: &Path,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let sessions_root = home.join(".codex/sessions");
    if !sessions_root.is_dir() {
        return Ok(());
    }

    let mut files = Vec::new();
    collect_jsonl_recursive(&sessions_root, &mut files);

    // Batch non-matching cursor updates into a single transaction (flushing even if a later file fails).
    let mut skipped_cursors: Vec<(String, u64, i64, i64)> = Vec::new();
    let mut first_err: Option<String> = None;

    for path in files {
        stats.files_scanned += 1;
        if let Err(e) = ingest_codex_file(
            store,
            matcher,
            adopted,
            &path,
            cursors,
            &mut skipped_cursors,
            stats,
        ) {
            first_err = Some(e);
            break;
        }
    }

    flush_skipped_cursors(store, cursors, skipped_cursors)?;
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

#[allow(clippy::too_many_arguments)]
fn ingest_codex_file(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    adopted: &HashSet<String>,
    path: &Path,
    cursors: &mut CursorMap,
    skipped_cursors: &mut Vec<(String, u64, i64, i64)>,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let Some((mtime_ms, len)) = file_mtime_and_len(path) else {
        return Ok(());
    };
    let key = path.to_string_lossy().to_string();
    // `rollout-<timestamp>-<session id>.jsonl`; the id is what T3 records for adopted threads.
    let adopted_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .and_then(|s| s.get(s.len().saturating_sub(36)..))
        .filter(|id| adopted.contains(*id));
    // Older skipped rollouts have seq 0 at EOF. Mark an adopted, parsed but empty rollout
    // separately so we don't replay its handoff on every sync. Its first event is still seq 0.
    let (start_offset, prev_mtime, prev_seq) = match cursors.get(&key) {
        Some(&(off, mtime, EMPTY_ADOPTED)) => (off, mtime, 0),
        Some(&c) if adopted_id.is_none() || c.2 > 0 => c,
        _ => (0, 0, 0),
    };
    if start_offset == len && prev_mtime == mtime_ms {
        return Ok(());
    }

    let Ok(file) = File::open(path) else {
        return Ok(());
    };
    let mut reader = BufReader::with_capacity(64 * 1024, file);

    // Always peek line 0 for session_meta to verify this file belongs to our project.
    let mut first_line = String::new();
    let Ok(first_n) = reader.read_line(&mut first_line) else {
        return Ok(());
    };
    if first_n == 0 || !first_line.ends_with('\n') {
        return Ok(());
    }
    let Ok(meta) = serde_json::from_str::<Value>(first_line.trim()) else {
        skipped_cursors.push((key, len, mtime_ms, prev_seq));
        return Ok(());
    };
    let payload = meta.get("payload");
    let cwd = payload.and_then(|p| p.get("cwd")).and_then(Value::as_str);
    let matches = adopted_id.is_some() || cwd.is_some_and(|c| matcher.matches(c));
    if !matches {
        skipped_cursors.push((key, len, mtime_ms, prev_seq));
        return Ok(());
    }

    let git_meta = payload.and_then(|p| p.get("git"));
    let branch = git_meta
        .and_then(|g| g.get("branch"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let git_sha = git_meta
        .and_then(|g| g.get("commit_hash"))
        .and_then(Value::as_str)
        .map(str::to_string);

    let sid = payload
        .and_then(|p| p.get("id").or_else(|| p.get("session_id")))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| {
            path.file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("codex-session")
                .to_string()
        });

    let (seek_to, mut next_seq) = if len < start_offset {
        (first_n as u64, 0)
    } else if start_offset < first_n as u64 {
        (first_n as u64, prev_seq)
    } else {
        (start_offset, prev_seq)
    };
    if seek_to > first_n as u64 && reader.seek(SeekFrom::Start(seek_to)).is_err() {
        return Ok(());
    }

    store
        .conn()
        .execute_batch("BEGIN")
        .map_err(|e| format!("begin tx failed: {e}"))?;

    let result: Result<usize, String> = (|| {
        let mut offset = seek_to;
        let mut line = String::new();
        let mut added_here = 0usize;
        let mut session_ensured = false;
        let mut session_max_ts = 0i64;
        let mut session_thread_id: Option<String> = None;
        let mut session_title: Option<String> = None;
        let mut session_dirty = false;

        loop {
            line.clear();
            let Ok(n) = reader.read_line(&mut line) else {
                break;
            };
            if n == 0 {
                break;
            }
            // Don't consume a half-written trailing line; wait until '\n' arrives.
            if !line.ends_with('\n') {
                break;
            }
            offset += n as u64;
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

        let seq = if adopted_id.is_some() && next_seq == 0 { EMPTY_ADOPTED } else { next_seq };
        save_cursor(store, &key, offset, mtime_ms, seq)?;
        cursors.insert(key, (offset, mtime_ms, seq));
        Ok(added_here)
    })();

    match result {
        Ok(added_here) => {
            if let Err(e) = store.conn().execute_batch("COMMIT") {
                let _ = store.conn().execute_batch("ROLLBACK");
                return Err(format!("commit tx failed: {e}"));
            }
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
        let base_str = fs::canonicalize(&base).unwrap().to_string_lossy().to_string();

        // Write one complete line and one partial line without trailing '\n'.
        let part1 = format!(
            r#"{{"type":"user","cwd":"{base_str}","sessionId":"s1","sentAtMs":1000,"message":{{"role":"user","content":"Hello world"}}}}"#
        );
        let part2_a = r#"{"type":"assistant","sessionId":"s1","sentAtMs":1001,"message":{"role":"assistant","content":"Partial "#;
        let part2_b = "finished\"}}\n";

        fs::write(&log_path, format!("{part1}\n{part2_a}")).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        let mut parent_cache = HashMap::new();
        let mut skipped = Vec::new();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(
            &mut store,
            &mut matcher,
            &log_path,
            false,
            None,
            &mut parent_cache,
            &mut cursors,
            &mut skipped,
            &mut stats,
        )
        .unwrap();
        assert_eq!(stats.events_added, 1);

        // Now flush the rest of line 2.
        let mut f = fs::OpenOptions::new().append(true).open(&log_path).unwrap();
        f.write_all(part2_b.as_bytes()).unwrap();
        drop(f);

        let mut stats2 = SyncStats::default();
        ingest_claude_file(
            &mut store,
            &mut matcher,
            &log_path,
            false,
            None,
            &mut parent_cache,
            &mut cursors,
            &mut skipped,
            &mut stats2,
        )
        .unwrap();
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
        let mut skipped = Vec::new();
        let mut stats = SyncStats::default();
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        ingest_codex_file(
            &mut store,
            &mut matcher,
            &HashSet::new(),
            &log_path,
            &mut cursors,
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
        let ctx = ProjectContext::resolve(Some(&proj)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        let (mut cursors, mut stats) = (CursorMap::new(), SyncStats::default());
        let mut ingest = |store: &mut Store, adopted: &HashSet<String>, cursors: &mut CursorMap| {
            let mut skipped = Vec::new();
            ingest_codex_file(store, &mut matcher, adopted, &log, cursors, &mut skipped, &mut stats).unwrap();
            for (k, off, mtime, seq) in skipped {
                cursors.insert(k, (off, mtime, seq));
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
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let ingest = |store: &mut Store| {
            let mut cursors = store.load_all_cursors();
            let mut matcher = ProjectMatcher::new(&ctx);
            ingest_codex_file(store, &mut matcher, &HashSet::from([id.to_string()]), &log,
                &mut cursors, &mut Vec::new(), &mut SyncStats::default()).unwrap();
        };
        ingest(&mut store);
        store.upsert_session(id, Some("side"), "codex", None, None, 1, None, false).unwrap();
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
        let base_str = fs::canonicalize(&base).unwrap().to_string_lossy().to_string();

        fs::write(
            &parent_log,
            format!(r#"{{"type":"user","cwd":"{base_str}","sessionId":"p1","sentAtMs":1000,"message":{{"role":"user","content":"Parent turn"}}}}"#) + "\n",
        )
        .unwrap();
        fs::write(
            &sub_log,
            format!(r#"{{"type":"user","cwd":"{base_str}","sessionId":"p1","agentId":"abc","sentAtMs":1001,"message":{{"role":"user","content":"Subagent turn"}}}}"#) + "\n",
        )
        .unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        let mut parent_cache = HashMap::new();
        let mut skipped = Vec::new();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(
            &mut store,
            &mut matcher,
            &parent_log,
            false,
            None,
            &mut parent_cache,
            &mut cursors,
            &mut skipped,
            &mut stats,
        )
        .unwrap();
        ingest_claude_file(
            &mut store,
            &mut matcher,
            &sub_log,
            false,
            Some(&parent_log),
            &mut parent_cache,
            &mut cursors,
            &mut skipped,
            &mut stats,
        )
        .unwrap();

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
        let base_str = fs::canonicalize(&base).unwrap().to_string_lossy().to_string();

        let lines = [
            format!(r#"{{"type":"user","cwd":"{base_str}","sessionId":"s-br","gitBranch":"main","sentAtMs":1000,"message":{{"role":"user","content":"Start on main"}}}}"#),
            r#"{"type":"assistant","sessionId":"s-br","gitBranch":"feat/new","sentAtMs":2000,"message":{"role":"assistant","content":"Switched branch"}}"#.to_string(),
        ];
        fs::write(&log_path, format!("{}\n", lines.join("\n"))).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        let mut parent_cache = HashMap::new();
        let mut skipped = Vec::new();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(
            &mut store,
            &mut matcher,
            &log_path,
            false,
            None,
            &mut parent_cache,
            &mut cursors,
            &mut skipped,
            &mut stats,
        )
        .unwrap();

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
        let mut stats = SyncStats::default();
        let ctx = ProjectContext::resolve(Some(&proj)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        sync_codex(&mut store, &mut matcher, &HashSet::new(), &base, &mut cursors, &mut stats).unwrap();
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
        let base_str = fs::canonicalize(&base).unwrap().to_string_lossy().to_string();
        let payload = "QUJD".repeat(1000); // 3000 decoded bytes, never stored
        let lines = [
            // Image + prompt: marker trails the prompt so the session title stays the prompt.
            format!(r#"{{"type":"user","cwd":"{base_str}","sessionId":"img","sentAtMs":1000,"message":{{"role":"user","content":[{{"type":"image","source":{{"type":"base64","media_type":"image/png","data":"{payload}"}}}},{{"type":"text","text":"why is this orange?"}}]}}}}"#),
            // Image-only message still yields an event.
            format!(r#"{{"type":"user","sessionId":"img","sentAtMs":1001,"message":{{"role":"user","content":[{{"type":"image","source":{{"type":"base64","media_type":"image/jpeg","data":"{payload}"}}}}]}}}}"#),
            // Tool result with screenshot keeps text + marker in order.
            format!(r#"{{"type":"user","sessionId":"img","sentAtMs":1002,"message":{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t1","content":[{{"type":"text","text":"captured"}},{{"type":"image","source":{{"type":"base64","media_type":"image/png","data":"{payload}"}}}}]}}]}}}}"#),
        ];
        fs::write(&log, format!("{}\n", lines.join("\n"))).unwrap();

        let mut store = Store::open(&db_path).unwrap();
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        let mut parent_cache = HashMap::new();
        let mut skipped = Vec::new();
        let mut cursors = CursorMap::new();
        let mut stats = SyncStats::default();
        ingest_claude_file(
            &mut store,
            &mut matcher,
            &log,
            false,
            None,
            &mut parent_cache,
            &mut cursors,
            &mut skipped,
            &mut stats,
        )
        .unwrap();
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
        let mut skipped = Vec::new();
        let mut stats = SyncStats::default();
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        ingest_codex_file(&mut store, &mut matcher, &HashSet::new(), &log_path, &mut cursors, &mut skipped, &mut stats).unwrap();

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

    fn git_init_with_commit(dir: &Path) {
        fs::create_dir_all(dir).unwrap();
        let run = |args: &[&str]| {
            let ok = std::process::Command::new("git")
                .args(args)
                .current_dir(dir)
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            assert!(ok, "git {args:?} failed");
        };
        run(&["init", "-q"]);
        run(&[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "init",
        ]);
    }

    #[test]
    fn reused_worktree_path_and_legacy_known_roots_do_not_authorize_foreign_transcripts() {
        let base = env::temp_dir().join(format!("rem-sync-reuse-{}", now_ms()));
        let repo_a = base.join("repo-a");
        let wt = base.join("wt-slot");
        let unrelated = base.join("unrelated");
        git_init_with_commit(&repo_a);
        fs::create_dir_all(&unrelated).unwrap();
        assert!(std::process::Command::new("git")
            .args(["worktree", "add", "-q", "-b", "br1", wt.to_str().unwrap()])
            .current_dir(&repo_a)
            .status()
            .unwrap()
            .success());

        let mut ctx = ProjectContext::resolve(Some(&repo_a)).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        // Poison legacy `known_roots` table with `/` and the worktree path.
        store
            .conn()
            .execute("INSERT OR IGNORE INTO known_roots (root) VALUES ('/')", [])
            .unwrap();
        store
            .conn()
            .execute(
                "INSERT OR IGNORE INTO known_roots (root) VALUES (?1)",
                [fs::canonicalize(&wt).unwrap().to_string_lossy().as_ref()],
            )
            .unwrap();

        // Remove worktree and reuse its exact path for unrelated repo B.
        assert!(std::process::Command::new("git")
            .args(["worktree", "remove", "--force", wt.to_str().unwrap()])
            .current_dir(&repo_a)
            .status()
            .unwrap()
            .success());
        git_init_with_commit(&wt);

        // Write Codex rollouts for repo B (reused path) and unrelated dir.
        let codex_dir = base.join(".codex/sessions/2026/12/12");
        fs::create_dir_all(&codex_dir).unwrap();
        for (name, cwd, msg) in [
            ("rollout-b.jsonl", fs::canonicalize(&wt).unwrap(), "REPO_B_SECRET"),
            ("rollout-u.jsonl", fs::canonicalize(&unrelated).unwrap(), "UNRELATED_SECRET"),
            ("rollout-a.jsonl", fs::canonicalize(&repo_a).unwrap(), "REPO_A_ALLOWED"),
        ] {
            let cwd_s = cwd.to_string_lossy();
            fs::write(
                codex_dir.join(name),
                format!(
                    "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{name}\",\"cwd\":\"{cwd_s}\"}}}}\n\
                     {{\"type\":\"response_item\",\"timestamp\":\"2026-12-12T10:00:00Z\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"{msg}\"}}]}}}}\n"
                ),
            )
            .unwrap();
        }

        ctx.refresh_worktrees();
        let mut cursors = store.load_all_cursors();
        let mut matcher = ProjectMatcher::new(&ctx);
        let mut stats = SyncStats::default();
        sync_codex(&mut store, &mut matcher, &HashSet::new(), &base, &mut cursors, &mut stats).unwrap();

        assert!(store.search("REPO_A_ALLOWED", None, None, None, None, None, 10).unwrap().len() == 1);
        assert!(store.search("REPO_B_SECRET", None, None, None, None, None, 10).unwrap().is_empty());
        assert!(store.search("UNRELATED_SECRET", None, None, None, None, None, 10).unwrap().is_empty());

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn claude_collision_metadata_delayed_cd_legacy_cursor_subagents_and_adoption() {
        let base = env::temp_dir().join(format!("rem-sync-claude-iso-{}", now_ms()));
        let my_repo = base.join("my_repo");
        let my_dash = base.join("my-repo");
        fs::create_dir_all(&my_repo).unwrap();
        fs::create_dir_all(&my_dash).unwrap();
        let canon_repo = fs::canonicalize(&my_repo).unwrap();
        let canon_dash = fs::canonicalize(&my_dash).unwrap();
        assert_eq!(
            encode_claude_project_dir(&canon_repo),
            encode_claude_project_dir(&canon_dash)
        );

        let claude_dir = base
            .join(".claude/projects")
            .join(encode_claude_project_dir(&canon_repo));
        fs::create_dir_all(&claude_dir).unwrap();
        let repo_s = canon_repo.to_string_lossy();
        let dash_s = canon_dash.to_string_lossy();

        // 1. Valid file: leading metadata (no cwd), valid initial cwd, later `cd` to foreign dir.
        let valid_log = claude_dir.join("valid-1.jsonl");
        fs::write(
            &valid_log,
            format!(
                "{{\"type\":\"file-history-snapshot\",\"snapshot\":{{}}}}\n\
                 {{\"type\":\"user\",\"cwd\":\"{repo_s}\",\"sessionId\":\"valid-1\",\"sentAtMs\":1000,\"message\":{{\"role\":\"user\",\"content\":\"OURS_TURN_1\"}}}}\n\
                 {{\"type\":\"user\",\"cwd\":\"{dash_s}\",\"sessionId\":\"valid-1\",\"sentAtMs\":1001,\"message\":{{\"role\":\"user\",\"content\":\"OURS_AFTER_CD\"}}}}\n"
            ),
        )
        .unwrap();

        // 2. Delayed cwd: starts with metadata only, no cwd yet -> must defer without skip cursor.
        let delayed_log = claude_dir.join("delayed-1.jsonl");
        fs::write(
            &delayed_log,
            "{\"type\":\"file-history-snapshot\",\"snapshot\":{}}\n",
        )
        .unwrap();

        // 3. Foreign colliding file (`my-repo`) -> skipped; later appends must still be skipped.
        let foreign_log = claude_dir.join("foreign-1.jsonl");
        fs::write(
            &foreign_log,
            format!(
                "{{\"type\":\"user\",\"cwd\":\"{dash_s}\",\"sessionId\":\"foreign-1\",\"sentAtMs\":1000,\"message\":{{\"role\":\"user\",\"content\":\"FOREIGN_SECRET_1\"}}}}\n"
            ),
        )
        .unwrap();

        // 4. Legacy positive cursor on a foreign file: appended bytes must be rejected.
        let legacy_foreign = claude_dir.join("legacy-foreign.jsonl");
        let legacy_initial = format!(
            "{{\"type\":\"user\",\"cwd\":\"{dash_s}\",\"sessionId\":\"legacy-foreign\",\"sentAtMs\":1000,\"message\":{{\"role\":\"user\",\"content\":\"OLD_LEAK\"}}}}\n"
        );
        fs::write(&legacy_foreign, &legacy_initial).unwrap();

        // 5. Subagent without cwd whose parent does not exist yet -> defer (no skip cursor).
        let sub_dir = claude_dir.join("parent-later/subagents");
        fs::create_dir_all(&sub_dir).unwrap();
        let sub_waiting = sub_dir.join("agent-wait.jsonl");
        fs::write(
            &sub_waiting,
            "{\"type\":\"user\",\"sessionId\":\"parent-later\",\"agentId\":\"wait\",\"sentAtMs\":1000,\"message\":{\"role\":\"user\",\"content\":\"SUB_WAIT_OK\"}}\n",
        )
        .unwrap();

        // 6. Subagent with explicit foreign cwd under valid parent -> must fail.
        let valid_sub_dir = claude_dir.join("valid-1/subagents");
        fs::create_dir_all(&valid_sub_dir).unwrap();
        fs::write(
            valid_sub_dir.join("agent-bad.jsonl"),
            format!(
                "{{\"type\":\"user\",\"cwd\":\"{dash_s}\",\"sessionId\":\"valid-1\",\"agentId\":\"bad\",\"sentAtMs\":1002,\"message\":{{\"role\":\"user\",\"content\":\"SUB_FOREIGN_SECRET\"}}}}\n"
            ),
        )
        .unwrap();

        // 7. Colliding file that will be newly adopted on pass 2 (with a subagent), while unchanged.
        let adopt_id = "adopt-collide";
        let adopt_log = claude_dir.join(format!("{adopt_id}.jsonl"));
        let adopt_sub_dir = claude_dir.join(format!("{adopt_id}/subagents"));
        fs::create_dir_all(&adopt_sub_dir).unwrap();
        fs::write(
            &adopt_log,
            format!(
                "{{\"type\":\"user\",\"cwd\":\"{dash_s}\",\"sessionId\":\"{adopt_id}\",\"sentAtMs\":1000,\"message\":{{\"role\":\"user\",\"content\":\"ADOPTED_PARENT_TURN\"}}}}\n"
            ),
        )
        .unwrap();
        fs::write(
            adopt_sub_dir.join("agent-sub.jsonl"),
            format!(
                "{{\"type\":\"user\",\"cwd\":\"{dash_s}\",\"sessionId\":\"{adopt_id}\",\"agentId\":\"sub\",\"sentAtMs\":1001,\"message\":{{\"role\":\"user\",\"content\":\"ADOPTED_SUB_TURN\"}}}}\n"
            ),
        )
        .unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let (legacy_mtime, legacy_len) = file_mtime_and_len(&legacy_foreign).unwrap();
        save_cursor(
            &store,
            &legacy_foreign.to_string_lossy(),
            legacy_len,
            legacy_mtime,
            5,
        )
        .unwrap();

        let ctx = ProjectContext::resolve(Some(&my_repo)).unwrap();
        let run_sync = |store: &mut Store, adopted_ids: HashSet<String>| {
            let mut cursors = store.load_all_cursors();
            let mut matcher = ProjectMatcher::new(&ctx);
            let mut stats = SyncStats::default();
            let adopted = crate::t3::Adopted {
                ids: adopted_ids,
                roots: BTreeSet::new(),
            };
            sync_claude_code(store, &mut matcher, &adopted, &base, &mut cursors, &mut stats).unwrap();
            (cursors, stats)
        };

        // Pass 1: nothing adopted yet.
        let (cursors1, _) = run_sync(&mut store, HashSet::new());
        assert_eq!(store.search("OURS_TURN_1", None, None, None, None, None, 10).unwrap().len(), 1);
        assert_eq!(store.search("OURS_AFTER_CD", None, None, None, None, None, 10).unwrap().len(), 1);
        assert!(store.search("FOREIGN_SECRET_1", None, None, None, None, None, 10).unwrap().is_empty());
        assert!(store.search("SUB_FOREIGN_SECRET", None, None, None, None, None, 10).unwrap().is_empty());
        assert!(store.search("SUB_WAIT_OK", None, None, None, None, None, 10).unwrap().is_empty());
        assert!(store.search("ADOPTED_PARENT_TURN", None, None, None, None, None, 10).unwrap().is_empty());
        // Deferred files must NOT have skip cursors; confirmed foreign files DO have skip cursors.
        assert!(!cursors1.contains_key(&delayed_log.to_string_lossy().to_string()));
        assert!(!cursors1.contains_key(&sub_waiting.to_string_lossy().to_string()));
        assert!(cursors1.contains_key(&foreign_log.to_string_lossy().to_string()));
        assert!(cursors1.contains_key(&adopt_log.to_string_lossy().to_string()));

        // Append to delayed (valid cwd), foreign (even spoofing valid cwd in later line), and legacy-foreign.
        {
            let mut f = fs::OpenOptions::new().append(true).open(&delayed_log).unwrap();
            writeln!(f, "{{\"type\":\"user\",\"cwd\":\"{repo_s}\",\"sessionId\":\"delayed-1\",\"sentAtMs\":2000,\"message\":{{\"role\":\"user\",\"content\":\"DELAYED_NOW_VALID\"}}}}").unwrap();
            let mut ff = fs::OpenOptions::new().append(true).open(&foreign_log).unwrap();
            writeln!(ff, "{{\"type\":\"user\",\"cwd\":\"{repo_s}\",\"sessionId\":\"foreign-1\",\"sentAtMs\":2000,\"message\":{{\"role\":\"user\",\"content\":\"FOREIGN_APPEND_SECRET\"}}}}").unwrap();
            let mut lf = fs::OpenOptions::new().append(true).open(&legacy_foreign).unwrap();
            writeln!(lf, "{{\"type\":\"user\",\"sessionId\":\"legacy-foreign\",\"sentAtMs\":2000,\"message\":{{\"role\":\"user\",\"content\":\"LEGACY_APPEND_SECRET\"}}}}").unwrap();
        }
        // Create parent transcript for waiting subagent (leaving subagent file untouched!).
        fs::write(
            claude_dir.join("parent-later.jsonl"),
            format!(
                "{{\"type\":\"user\",\"cwd\":\"{repo_s}\",\"sessionId\":\"parent-later\",\"sentAtMs\":2000,\"message\":{{\"role\":\"user\",\"content\":\"PARENT_ARRIVED\"}}}}\n"
            ),
        )
        .unwrap();

        // Pass 2: adopt `adopt_id` while its files are unchanged.
        run_sync(&mut store, HashSet::from([adopt_id.to_string()]));
        assert_eq!(store.search("DELAYED_NOW_VALID", None, None, None, None, None, 10).unwrap().len(), 1);
        assert_eq!(store.search("SUB_WAIT_OK", None, None, None, None, None, 10).unwrap().len(), 1);
        assert_eq!(store.search("ADOPTED_PARENT_TURN", None, None, None, None, None, 10).unwrap().len(), 1);
        assert_eq!(store.search("ADOPTED_SUB_TURN", None, None, None, None, None, 10).unwrap().len(), 1);
        assert!(store.search("FOREIGN_APPEND_SECRET", None, None, None, None, None, 10).unwrap().is_empty());
        assert!(store.search("LEGACY_APPEND_SECRET", None, None, None, None, None, 10).unwrap().is_empty());

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn codex_rejects_submodule_and_nested_repo_while_keeping_adopted_and_fast_path() {
        let base = env::temp_dir().join(format!("rem-sync-codex-iso-{}", now_ms()));
        let repo = base.join("repo");
        let nested = repo.join("nested");
        let sub = repo.join("deps/sub");
        let local_sub = repo.join("src");
        git_init_with_commit(&repo);
        git_init_with_commit(&nested);
        fs::create_dir_all(&local_sub).unwrap();
        fs::create_dir_all(repo.join(".git/modules/sub")).unwrap();
        fs::write(repo.join(".git/modules/sub/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(&sub).unwrap();
        fs::write(sub.join(".git"), "gitdir: ../../.git/modules/sub\n").unwrap();

        let codex_dir = base.join(".codex/sessions/2026/12/12");
        fs::create_dir_all(&codex_dir).unwrap();
        let adopt_id = "11111111-2222-3333-4444-555555555555";
        for (name, id, cwd, msg) in [
            ("rollout-local.jsonl", "c-local", fs::canonicalize(&local_sub).unwrap(), "LOCAL_CODEX_OK"),
            ("rollout-sub.jsonl", "c-sub", fs::canonicalize(&sub).unwrap(), "SUBMODULE_SECRET"),
            ("rollout-nested.jsonl", "c-nested", fs::canonicalize(&nested).unwrap(), "NESTED_SECRET"),
            (&format!("rollout-2026-12-12-{adopt_id}.jsonl"), adopt_id, fs::canonicalize(&nested).unwrap(), "ADOPTED_NESTED_OK"),
        ] {
            let cwd_s = cwd.to_string_lossy();
            fs::write(
                codex_dir.join(name),
                format!(
                    "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"{id}\",\"cwd\":\"{cwd_s}\"}}}}\n\
                     {{\"type\":\"response_item\",\"timestamp\":\"2026-12-12T10:00:00Z\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"{msg}\"}}]}}}}\n"
                ),
            )
            .unwrap();
        }

        let ctx = ProjectContext::resolve(Some(&repo)).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        let mut cursors = CursorMap::new();
        let mut matcher = ProjectMatcher::new(&ctx);
        let mut stats = SyncStats::default();
        sync_codex(
            &mut store,
            &mut matcher,
            &HashSet::from([adopt_id.to_string()]),
            &base,
            &mut cursors,
            &mut stats,
        )
        .unwrap();

        assert_eq!(store.search("LOCAL_CODEX_OK", None, None, None, None, None, 10).unwrap().len(), 1);
        assert_eq!(store.search("ADOPTED_NESTED_OK", None, None, None, None, None, 10).unwrap().len(), 1);
        assert!(store.search("SUBMODULE_SECRET", None, None, None, None, None, 10).unwrap().is_empty());
        assert!(store.search("NESTED_SECRET", None, None, None, None, None, 10).unwrap().is_empty());

        // Second pass hits unchanged-file fast path with zero writes.
        let writes_before = store.conn().total_changes();
        let mut stats2 = SyncStats::default();
        sync_codex(
            &mut store,
            &mut matcher,
            &HashSet::from([adopt_id.to_string()]),
            &base,
            &mut cursors,
            &mut stats2,
        )
        .unwrap();
        assert_eq!(stats2.events_added, 0);
        assert_eq!(store.conn().total_changes(), writes_before);

        let _ = fs::remove_dir_all(&base);
    }
}
