mod hints;

use crate::db::{Cursor, Store};
use crate::project::ProjectContext;
use rusqlite::{params, Connection, Transaction};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::fs::{self, File};
use std::hash::{DefaultHasher, Hasher};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

pub(crate) type CursorMap = HashMap<String, Cursor>;

#[derive(Debug, Default, Serialize)]
pub struct SyncStats {
    pub files_scanned: usize,
    pub files_ingested: usize,
    pub events_added: usize,
    #[serde(skip)]
    hints_changed: bool,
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
    sync_at(store, &ctx.worktree_roots, &home, &state_db)
}

fn sync_at(
    store: &mut Store,
    worktree_roots: &[PathBuf],
    home: &Path,
    state_db: &Path,
) -> Result<SyncStats, String> {
    // Read before roots and cursors so a concurrent commit invalidates both on the next sync.
    let version = store.conn().query_row("PRAGMA data_version", [], |r| r.get::<_, i64>(0))
        .map_err(|e| e.to_string())?;
    let known_roots = &store.record_and_load_roots(worktree_roots);
    // Another process can add a root between the version read and the roots query.
    // Never publish skipped IDs learned under an older set of roots with the new scope.
    let scope = hints::hash(known_roots);
    let stamp = (version, scope);
    let mut cursors = match store.cursor_cache.take() {
        Some((cached, cursors)) if cached == stamp => cursors,
        _ => {
            let mut rows = store.load_all_cursors().map_err(|e| format!("load cursors failed: {e}"))?;
            hints::restore(store.conn(), scope, &mut rows);
            rows
        }
    };
    let mut path_match_cache: HashMap<String, bool> = HashMap::new();
    let mut stats = SyncStats::default();

    crate::t3::sync(store, state_db, known_roots, |store, adopted| {
        sync_claude_code(store, known_roots, adopted, home, &mut cursors, &mut stats)?;
        sync_codex(
            store,
            known_roots,
            &adopted.ids,
            home,
            &mut cursors,
            &mut path_match_cache,
            &mut stats,
        )?;
        crate::antigravity::sync_antigravity_with_cache(
            store,
            known_roots,
            &adopted.ids,
            home,
            &mut cursors,
            &mut path_match_cache,
            &mut stats,
        )
    })?;
    if stats.hints_changed {
        // Only publish after the SQLite transactions succeed. A failed cache write is harmless.
        let _ = hints::save(store.conn(), scope, &cursors);
    }
    store.cursor_cache = Some((stamp, cursors));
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

impl Cursor {
    fn unchanged(&self, mtime: i64, len: u64) -> bool {
        self.mtime == mtime && self.offset == len && mtime != 0
    }

    /// A stale skipped rollout must never replace progress committed by another writer.
    fn save(&self, conn: &Connection, key: &str) -> Result<bool, String> {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO ingest_cursors (file_path, byte_offset, mtime_ms, next_seq)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(file_path) DO UPDATE SET
               byte_offset = excluded.byte_offset, mtime_ms = excluded.mtime_ms,
               next_seq = excluded.next_seq
             WHERE NOT ?5 OR ingest_cursors.next_seq = 0"
        ).map_err(|e| format!("prepare cursor failed: {e}"))?;
        let skipped = self.codex_id_hash.is_some() && self.seq == 0;
        stmt.execute(params![key, self.offset, self.mtime, self.seq, skipped])
            .map(|n| n > 0)
            .map_err(|e| format!("save cursor failed: {e}"))
    }

    pub(crate) fn commit(
        self,
        tx: Transaction<'_>,
        key: String,
        cursors: &mut CursorMap,
        stats: &mut SyncStats,
        added: usize,
    ) -> Result<(), String> {
        self.save(&tx, &key)?;
        tx.commit().map_err(|e| format!("commit failed: {e}"))?;
        cursors.insert(key, self);
        stats.files_ingested += usize::from(added > 0);
        stats.events_added += added;
        Ok(())
    }
}

struct Jsonl {
    key: String,
    reader: BufReader<File>,
    len: u64,
    cursor: Cursor,
}

impl Jsonl {
    fn open(path: &Path, cursors: &CursorMap, adopted: Option<&HashSet<u64>>) -> Option<Self> {
        let (mtime, len) = file_mtime_and_len(path)?;
        let key = path.to_string_lossy();
        if let Some(old) = cursors.get(key.as_ref()) {
            // Learn skipped rollout IDs on a cold cache, then recheck only adopted IDs.
            let recheck = old.seq == 0 && adopted.is_some_and(|ids| {
                old.codex_id_hash.as_ref().is_none_or(|id| ids.contains(id))
            });
            if !recheck && old.unchanged(mtime, len) {
                return None;
            }
        }
        Some(Self {
            key: key.into_owned(),
            reader: BufReader::with_capacity(64 * 1024, File::open(path).ok()?),
            len,
            cursor: Cursor { mtime, ..Cursor::default() },
        })
    }

    // Sample both ends of the consumed prefix. Appends cost a bounded read even for huge logs.
    fn fingerprint(&mut self, offset: u64) -> std::io::Result<u64> {
        let mut hash = DefaultHasher::new();
        let mut buf = [0; 4096];
        let n = offset.min(buf.len() as u64) as usize;
        // Rewind discards any buffered header. Read directly to avoid two 64 KiB fills.
        self.reader.rewind()?;
        let file = self.reader.get_mut();
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            hash.write_u64(file.metadata()?.ino());
        }
        file.read_exact(&mut buf[..n])?;
        hash.write(&buf[..n]);
        if offset > n as u64 {
            file.seek(SeekFrom::Start(offset - n as u64))?;
            file.read_exact(&mut buf[..n])?;
            hash.write(&buf[..n]);
        }
        Ok(hash.finish())
    }

    fn resume(&mut self, old: &Cursor) -> std::io::Result<()> {
        let start = self.cursor.offset; // after session_meta for Codex
        // Replay from the start when no matching hint survived. Event sequences are unique.
        let Some(saved) = old.fingerprint else { return Ok(()) };
        if old.offset < start || old.offset >= self.len || old.codex_id_hash != self.cursor.codex_id_hash {
            return Ok(());
        }
        if self.fingerprint(old.offset)? == saved {
            self.cursor.offset = old.offset;
            self.cursor.seq = old.seq.max(0);
        } else {
            self.reader.seek(SeekFrom::Start(start))?;
        }
        Ok(())
    }

    fn ingest(
        mut self,
        store: &Store,
        cursors: &mut CursorMap,
        stats: &mut SyncStats,
        read: impl FnOnce(&mut BufReader<File>, &mut Cursor) -> Result<usize, String>,
    ) -> Result<(), String> {
        if let Some(old) = cursors.get(&self.key) {
            if self.resume(old).is_err() {
                return Ok(()); // don't replace a good cursor on a failed probe
            }
        }
        let tx = store.conn().unchecked_transaction().map_err(|e| e.to_string())?;
        let added = read(&mut self.reader, &mut self.cursor)?;
        if self.cursor.codex_id_hash.is_some() && self.cursor.seq == 0 {
            self.cursor.seq = EMPTY_INGESTED;
        }
        self.cursor.fingerprint = self.fingerprint(self.cursor.offset).ok();
        if self.cursor.fingerprint.is_none() {
            self.cursor.mtime = 0;
        }
        self.cursor.commit(tx, self.key, cursors, stats, added)?;
        stats.hints_changed = true;
        Ok(())
    }
}

/// Consume only complete lines. Bad UTF-8 is skippable, a read failure is retryable.
fn next_line<'a>(reader: &mut impl BufRead, buf: &'a mut Vec<u8>, cursor: &mut Cursor) -> Option<&'a str> {
    buf.clear();
    if reader.read_until(b'\n', buf).is_err() {
        cursor.mtime = 0;
        return None;
    }
    if buf.last() != Some(&b'\n') {
        return None;
    }
    cursor.offset += buf.len() as u64;
    Some(std::str::from_utf8(buf).unwrap_or_default().trim())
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
    let Some(log) = Jsonl::open(path, cursors, None) else { return Ok(()) };
    let fallback_sid = path.file_stem().and_then(|s| s.to_str()).unwrap_or("claude-session");
    log.ingest(store, cursors, stats, |reader, cursor| {
        let mut buf = Vec::new();
        let mut added_here = 0usize;
        let mut sessions: HashMap<String, PendingSession> = HashMap::new();

        while let Some(trimmed) = next_line(reader, &mut buf, cursor) {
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
                .unwrap_or(cursor.mtime);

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
                    Some(cursor.seq),
                    ts,
                    &ev_role,
                    tool_name.as_deref(),
                    &text,
                    files.as_deref(),
                )?;
                cursor.seq += 1;
                added_here += store.conn().changes() as usize;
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

        Ok(added_here)
    })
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

    // A digest match only reopens a file. Eligibility still requires the exact header ID or cwd.
    let adopted = CodexIds::new(adopted);
    // Batch non-matching cursor updates into a single transaction (flushing even if a later file fails).
    let mut skipped_cursors = Vec::new();
    let mut first_err: Option<String> = None;

    for path in files {
        stats.files_scanned += 1;
        if let Err(e) = ingest_codex_file(
            store,
            known_roots,
            &adopted,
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
        let tx = store.conn().unchecked_transaction().map_err(|e| e.to_string())?;
        for (key, cursor) in skipped_cursors {
            if cursor.save(&tx, &key)? {
                cursors.insert(key, cursor);
                stats.hints_changed = true;
            }
        }
        tx.commit().map_err(|e| format!("commit failed: {e}"))?;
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

/// Legacy files may omit the session ID. Common names are rollout-<id> and rollout-<timestamp>-<UUID>.
fn rollout_id(stem: &str) -> &str {
    let Some(name) = stem.strip_prefix("rollout-") else { return stem };
    match name.split_at_checked(name.len().saturating_sub(36)) {
        Some((prefix, id)) if prefix.ends_with('-') => id,
        _ => name,
    }
}

const EMPTY_INGESTED: i64 = -1;

struct CodexIds<'a> {
    exact: &'a HashSet<String>,
    hashes: HashSet<u64>,
}

impl<'a> CodexIds<'a> {
    fn new(exact: &'a HashSet<String>) -> Self {
        Self { exact, hashes: exact.iter().map(hints::hash).collect() }
    }
}

#[allow(clippy::too_many_arguments)]
fn ingest_codex_file(
    store: &mut Store,
    known_roots: &[PathBuf],
    adopted: &CodexIds<'_>,
    path: &Path,
    cursors: &mut CursorMap,
    path_match_cache: &mut HashMap<String, bool>,
    skipped_cursors: &mut Vec<(String, Cursor)>,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let Some(mut log) = Jsonl::open(path, cursors, Some(&adopted.hashes)) else { return Ok(()) };
    let mut buf = Vec::new();
    let Some(first) = next_line(&mut log.reader, &mut buf, &mut log.cursor) else {
        return Ok(());
    };
    let meta = serde_json::from_str::<Value>(first).unwrap_or_default();
    let payload = &meta["payload"];
    let valid = meta["type"] == "session_meta" && payload.is_object();
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("codex-session");
    let meta_id = ["id", "session_id"].into_iter()
        .filter_map(|k| payload[k].as_str().map(str::trim))
        .find(|s| !s.is_empty());
    // Preserve the historical session key for ID-less logs. Only discovery uses the suffix.
    let sid = meta_id.unwrap_or(stem);
    let provider_id = meta_id.unwrap_or_else(|| rollout_id(stem));
    log.cursor.codex_id_hash = Some(hints::hash(if valid { provider_id } else { "" }));
    let eligible = valid && (adopted.exact.contains(provider_id) || payload["cwd"].as_str()
        .is_some_and(|cwd| path_matches_project_cached(cwd, known_roots, path_match_cache)));
    if !eligible {
        // An outage or malformed replacement can't advance a previously ingested file.
        if let Some(old) = cursors.get_mut(&log.key) {
            if old.seq != 0 {
                return Ok(());
            }
            if old.unchanged(log.cursor.mtime, log.len) {
                stats.hints_changed |= old.codex_id_hash != log.cursor.codex_id_hash;
                old.codex_id_hash = log.cursor.codex_id_hash;
                return Ok(());
            }
        }
        log.cursor.offset = log.len;
        skipped_cursors.push((log.key, log.cursor));
        return Ok(());
    }

    let branch = payload["git"]["branch"].as_str();
    let git_sha = payload["git"]["commit_hash"].as_str();
    log.ingest(store, cursors, stats, |reader, cursor| {
        let mut added_here = 0usize;
        let mut session_ensured = false;
        let mut session_max_ts = 0i64;
        let mut session_thread_id: Option<String> = None;
        let mut session_title: Option<String> = None;
        let mut session_dirty = false;

        while let Some(trimmed) = next_line(reader, &mut buf, cursor) {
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
            let ts = parse_iso_ms(val.get("timestamp").and_then(Value::as_str)).unwrap_or(cursor.mtime);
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
                        sid,
                        thread_id.as_deref(),
                        "codex",
                        branch,
                        git_sha,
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
                    sid,
                    Some(cursor.seq),
                    ts,
                    &ev_role,
                    tool_name.as_deref(),
                    &text,
                    files.as_deref(),
                )?;
                cursor.seq += 1;
                added_here += store.conn().changes() as usize;
            }
        }

        if session_dirty {
            store.upsert_session(
                sid,
                session_thread_id.as_deref(),
                "codex",
                branch,
                git_sha,
                session_max_ts,
                session_title.as_deref(),
                false,
            )?;
        }

        Ok(added_here)
    })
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
            &CodexIds::new(&HashSet::new()),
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
            ingest_codex_file(store, &roots, &CodexIds::new(adopted), &log,
                cursors, &mut cache, &mut skipped, &mut stats).unwrap();
            cursors.extend(skipped);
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
        let adopted = HashSet::from([id.to_string()]);
        let ingest = |store: &mut Store, adopted: &HashSet<String>| {
            let mut cursors = store.load_all_cursors().unwrap();
            ingest_codex_file(store, &[], &CodexIds::new(adopted), &log,
                &mut cursors, &mut HashMap::new(), &mut Vec::new(), &mut SyncStats::default()).unwrap();
        };
        ingest(&mut store, &adopted);
        store
            .conn()
            .execute("UPDATE sessions SET thread_id = 'side' WHERE session_id = ?1", [id])
            .unwrap();
        let writes = store.conn().total_changes();
        ingest(&mut store, &adopted);
        assert_eq!(store.conn().total_changes(), writes);
        let mut file = fs::OpenOptions::new().append(true).open(&log).unwrap();
        writeln!(file, "{}", serde_json::json!({"type":"response_item","payload":{
            "type":"message","role":"user","content":"First turn"}})).unwrap();
        let before = store.load_all_cursors().unwrap();
        assert_eq!(before[log.to_str().unwrap()].seq, EMPTY_INGESTED);
        ingest(&mut store, &HashSet::new());
        assert_eq!(store.load_all_cursors().unwrap(), before);
        ingest(&mut store, &adopted);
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
        ingest_codex_file(&mut store, &roots, &CodexIds::new(&HashSet::new()), &log_path,
            &mut cursors, &mut match_cache, &mut skipped, &mut stats).unwrap();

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

    fn test_home(tag: &str) -> PathBuf {
        let path = env::temp_dir().join(format!("rem-{tag}-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(path.join(".codex/sessions")).unwrap();
        path.canonicalize().unwrap()
    }

    fn contents(store: &Store, sid: &str) -> Vec<String> {
        store.read_session(sid, 0, None, 4096, &[]).unwrap().events
            .into_iter().map(|e| e.content).collect()
    }

    fn sync_rollouts(store: &mut Store, home: &Path, roots: &[PathBuf], ids: &[&str]) -> usize {
        let mut cursors = store.load_all_cursors().unwrap();
        let mut stats = SyncStats::default();
        let adopted = ids.iter().map(|id| id.to_string()).collect();
        sync_codex(store, roots, &adopted, home, &mut cursors, &mut HashMap::new(), &mut stats).unwrap();
        stats.events_added
    }

    #[test]
    fn unmatched_changed_rollout_preserves_ingested_cursor() {
        let home = test_home("unmatched");
        let log = home.join(".codex/sessions/rollout.jsonl");
        let mut store = Store::in_memory();
        let roots = std::slice::from_ref(&home);
        let msg = codex_msg("user", "Local turn");
        fs::write(&log, format!("{}\n{msg}\n", codex_meta("local", &home))).unwrap();
        assert_eq!(sync_rollouts(&mut store, &home, roots, &[]), 1);
        let saved = store.load_all_cursors().unwrap();
        for header in [codex_meta("foreign", Path::new("/elsewhere")), "not-json".into()] {
            fs::write(&log, format!("{header}\n{msg}\n{msg}\n")).unwrap();
            assert_eq!(sync_rollouts(&mut store, &home, roots, &[]), 0);
            assert_eq!(store.load_all_cursors().unwrap(), saved);
        }
        assert!(contents(&store, "foreign").is_empty());
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn stale_skip_cannot_overwrite_ingested_cursor() {
        let base = env::temp_dir().join(format!("rem-stale-skip-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let db = base.join("rem.db");
        let s1 = Store::open(&db).unwrap();
        let s2 = Store::open(&db).unwrap();

        let cursor = |offset, seq| Cursor {
            offset, seq, codex_id_hash: Some(hints::hash("codex")), ..Cursor::default()
        };
        for (key, seq) in [("pos", 3), ("empty", EMPTY_INGESTED), ("skip", 0)] {
            cursor(100, seq).save(s1.conn(), key).unwrap();
            assert_eq!(cursor(200, 0).save(s2.conn(), key).unwrap(), seq == 0);
            let saved = &s1.load_all_cursors().unwrap()[key];
            assert_eq!((saved.offset, saved.seq), (if seq == 0 { 200 } else { 100 }, seq));
        }
        assert!(cursor(80, 0).save(s2.conn(), "fresh").unwrap());
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn codex_metadata_controls_adoption() {
        let home = test_home("metadata");
        let mut store = Store::in_memory();
        let other = Path::new("/elsewhere");
        for (name, meta) in [
            ("arbitrary", codex_meta("adopted", other)),
            ("rollout-adopted", codex_meta("different-id", other)),
            ("legacy-name", r#"{"type":"session_meta","payload":{"session_id":"legacy"}}"#.into()),
            ("rollout-idless", r#"{"type":"session_meta","payload":{}}"#.into()),
        ] {
            let path = home.join(format!(".codex/sessions/{name}.jsonl"));
            fs::write(path, format!("{meta}\n{}\n", codex_msg("user", name))).unwrap();
        }
        assert_eq!(sync_rollouts(&mut store, &home, &[], &[]), 0);
        assert_eq!(sync_rollouts(&mut store, &home, &[], &["adopted", "legacy", "idless"]), 3);
        assert_eq!(contents(&store, "rollout-idless"), ["rollout-idless"]);
        assert_eq!(contents(&store, "adopted"), ["arbitrary"]);
        assert_eq!(contents(&store, "legacy"), ["legacy-name"]);
        assert!(contents(&store, "different-id").is_empty());
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn restart_hints_require_matching_cursors_and_intact_bytes() {
        let home = test_home("hints");
        let db = home.join("rem.db");
        let mut store = Store::open(&db).unwrap();
        let log = home.join(".codex/sessions/log.jsonl");
        let key = log.to_str().unwrap();
        let meta = codex_meta("private-session", &home);
        fs::write(&log, format!("{meta}\n{}\n", codex_msg("user", "first"))).unwrap();
        sync_at(&mut store, std::slice::from_ref(&home), &home, &home.join("absent")).unwrap();
        drop(store);

        let store = Store::open(&db).unwrap();
        let restored = || {
            let mut saved = store.load_all_cursors().unwrap();
            // A new worktree changes skip eligibility, not an ingested log's fingerprint.
            hints::restore(store.conn(), 1, &mut saved);
            saved
        };
        let rows = restored();
        let next = codex_msg("user", "next");
        writeln!(fs::OpenOptions::new().append(true).open(&log).unwrap(), "{next}").unwrap();
        let mut input = Jsonl::open(&log, &rows, None).unwrap();
        input.cursor.codex_id_hash = Some(hints::hash("private-session"));
        input.resume(&rows[key]).unwrap();
        assert_eq!(input.cursor.seq, 1);
        assert_eq!(input.reader.lines().next().unwrap().unwrap(), next);
        let path = home.join("rem.db.hints");
        let mut bytes = fs::read(&path).unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("private-session"));
        // Corrupt a digit while leaving the JSON valid.
        let digit = bytes.iter_mut().rfind(|b| b.is_ascii_digit()).unwrap();
        *digit = if *digit == b'1' { b'2' } else { b'1' };
        fs::write(&path, bytes).unwrap();
        assert_eq!(restored(), store.load_all_cursors().unwrap());
        hints::save(store.conn(), 0, &rows).unwrap();
        store.conn().execute("UPDATE ingest_cursors SET next_seq = 2", []).unwrap();
        assert_eq!(restored(), store.load_all_cursors().unwrap());
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn new_known_root_rechecks_skipped_rollout() {
        let home = test_home("new-root");
        let log = home.join(".codex/sessions/rollout.jsonl");
        let meta = codex_meta("session", &home);
        fs::write(log, format!("{meta}\n{}\n", codex_msg("user", "Worktree"))).unwrap();
        for external in [false, true] {
            let db = home.join(format!("{external}.db"));
            let mut store = Store::open(&db).unwrap();
            let sync = |s: &mut Store| {
                sync_at(s, &[home.join("project")], &home, &home.join("absent")).unwrap().events_added
            };
            assert_eq!(sync(&mut store), 0);
            if external {
                Store::open(&db).unwrap().record_and_load_roots(std::slice::from_ref(&home));
            } else {
                // Same-connection writes leave data_version unchanged. This models a root
                // committed by another writer between the version read and the roots query.
                store.conn().execute("INSERT INTO known_roots VALUES (?1)", [home.to_str().unwrap()]).unwrap();
            }
            assert_eq!(sync(&mut store), 1);
            assert_eq!(contents(&store, "session"), ["Worktree"]);
        }
        fs::remove_dir_all(home).unwrap();
    }

    fn claude_msg(id: &str, text: &str) -> String {
        serde_json::json!({"type":"user","sessionId":id,"message":{"content":text}}).to_string()
    }

    #[test]
    fn jsonl_resume_boundary() {
        let home = test_home("boundary");
        let mut store = Store::in_memory();
        let path = home.join("claude.jsonl");
        let mut mtime = UNIX_EPOCH;
        let mut cursors = CursorMap::new();
        let mut write = |store: &mut Store, id: &str, turns: &[&str]| {
            let lines: String = turns.iter().map(|text| claude_msg(id, text) + "\n").collect();
            fs::write(&path, lines).unwrap();
            mtime += std::time::Duration::from_secs(1);
            File::open(&path).unwrap().set_modified(mtime).unwrap();
            ingest_claude_file(store, &path, &mut cursors, &mut SyncStats::default()).unwrap();
            cursors[path.to_str().unwrap()].seq
        };
        assert_eq!(write(&mut store, "c1", &["alpha", "bravo"]), 2);
        // Longer replacement with a newline at the old offset and no Codex ID to compare.
        assert_eq!(write(&mut store, "c2", &["ALPHA", "BRAVO", "third"]), 3);
        assert_eq!(contents(&store, "c2"), ["ALPHA", "BRAVO", "third"]);
        assert_eq!(write(&mut store, "c2", &["short"]), 1);
        assert_eq!(contents(&store, "c2"), ["ALPHA", "BRAVO", "third"]);
        assert_eq!(write(&mut store, "c3", &["equal"]), 1);
        assert_eq!(contents(&store, "c3"), ["equal"]);

        // First grow the Codex header past the old offset, then shift the saved boundary.
        let path = home.join(".codex/sessions/codex.jsonl");
        let short = codex_meta("x1", &home);
        let long = format!("{short}{}", " ".repeat(8192));
        for (header, turns) in [
            (&short, &["t0"][..]),
            (&long, &["t0", "t1"]),
            (&long, &["t0-shifted", "t1-shifted", "t2"]),
        ] {
            let mut data = format!("{header}\n");
            for text in turns {
                data.push_str(&codex_msg("user", text));
                data.push('\n');
            }
            fs::write(&path, data).unwrap();
            let stats = sync_at(&mut store, std::slice::from_ref(&home), &home, &home.join("absent")).unwrap();
            assert_eq!(stats.events_added, 1);
        }
        assert_eq!(contents(&store, "x1"), ["t0", "t1", "t2"]);
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn jsonl_invalid_utf8_and_partial_tail() {
        let home = test_home("utf8");
        let mut store = Store::in_memory();
        let dir = home.join(".claude/projects").join(encode_claude_project_dir(&home));
        fs::create_dir_all(&dir).unwrap();
        let claude = dir.join("claude.jsonl");
        let codex = home.join(".codex/sessions/codex.jsonl");
        for (id, path) in [("claude", &claude), ("codex", &codex)] {
            let msg = |text| if id == "codex" { codex_msg("user", text) } else { claude_msg(id, text) };
            let mut f = File::create(path).unwrap();
            if id == "codex" {
                writeln!(f, "{}", codex_meta(id, &home)).unwrap();
            }
            writeln!(f, "{}", msg("one")).unwrap();
            f.write_all(b"\xff\xfe\n{not-json}\n").unwrap();
            write!(f, "{}\n{}", msg("two"), msg("three")).unwrap();
        }
        let sync = |s: &mut Store| sync_at(s, std::slice::from_ref(&home), &home, &home.join("absent")).unwrap();
        assert_eq!(sync(&mut store).events_added, 4);
        for path in [&claude, &codex] {
            fs::OpenOptions::new().append(true).open(path).unwrap().write_all(b"\n").unwrap();
        }
        assert_eq!(sync(&mut store).events_added, 2);
        for id in ["claude", "codex"] {
            assert_eq!(contents(&store, id), ["one", "two", "three"]);
        }
        fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn jsonl_io_error_retries() {
        struct Failure;
        impl Read for Failure {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("injected read failure"))
            }
        }
        let mut reader = BufReader::new(b"first\npart".as_slice().chain(Failure));
        let mut cursor = Cursor { mtime: 123, ..Cursor::default() };
        let mut buf = Vec::new();
        assert_eq!(next_line(&mut reader, &mut buf, &mut cursor), Some("first"));
        assert_eq!(next_line(&mut reader, &mut buf, &mut cursor), None);
        assert_eq!((cursor.offset, cursor.mtime), (6, 0));
        let mut retry = &b"first\npartial\n"[cursor.offset as usize..];
        assert_eq!(next_line(&mut retry, &mut buf, &mut cursor), Some("partial"));
    }

    #[test]
    fn warm_sync_recovers_known_id_after_outage() {
        let base = test_home("warm");
        let codex_dir = base.join(".codex/sessions");
        let mut store = Store::in_memory();
        let state = base.join("statev2.sqlite");
        store.conn().execute("INSERT INTO adopted_threads VALUES ('side', '/elsewhere')", []).unwrap();
        rusqlite::Connection::open(&state).unwrap().execute_batch(r#"
            CREATE TABLE projection_projects (project_id, workspace_root);
            CREATE TABLE orchestration_v2_projection_threads (thread_id, project_id, payload_json);
            CREATE TABLE orchestration_v2_projection_messages (thread_id, role, created_at, payload_json);
            CREATE TABLE orchestration_v2_projection_provider_threads (thread_id, payload_json);
            INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('side', '{"nativeThreadRef":{"nativeId":"two"}}'),
                ('side', '{"nativeThreadRef":{"nativeId":"late"}}');
        "#).unwrap();
        fs::File::open(&state).unwrap().set_modified(UNIX_EPOCH).unwrap();
        for (id, root) in [("one", &*base), ("two", Path::new("/elsewhere")), ("other", Path::new("/other"))] {
            let text = format!("{}\n{}\n", codex_meta(id, root), codex_msg("user", id));
            fs::write(codex_dir.join(format!("rollout-{id}.jsonl")), text).unwrap();
        }
        let run = |s: &mut Store| sync_at(s, std::slice::from_ref(&base), &base, &state).unwrap();
        assert_eq!(run(&mut store).events_added, 2);
        let writes = store.conn().total_changes();
        assert_eq!(run(&mut store).events_added, 0);
        assert_eq!(store.conn().total_changes(), writes);
        assert!(store.last_t3_sync.is_some());

        // T3 already knew this ID before the file appeared. Keep the same store across the outage.
        let backup = state.with_extension("bak");
        fs::rename(&state, &backup).unwrap();
        let meta = codex_meta("late", Path::new("/elsewhere"));
        let msg = codex_msg("user", "Written during outage");
        fs::write(codex_dir.join("custom.jsonl"), format!("{meta}\n{msg}\n")).unwrap();
        assert_eq!(run(&mut store).events_added, 0);
        fs::rename(backup, &state).unwrap();
        assert_eq!(run(&mut store).events_added, 1);
        assert_eq!(contents(&store, "late"), ["Written during outage"]);
        assert_eq!(run(&mut store).events_added, 0);
        fs::remove_dir_all(base).unwrap();
    }
}
