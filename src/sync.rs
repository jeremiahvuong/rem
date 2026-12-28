use crate::db::{is_manual_session_id, AppendError, Cursor, Store, Transcript};
use crate::project::ProjectContext;
use rusqlite::{params, Connection, Transaction};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

pub(crate) type CursorMap = HashMap<String, Cursor>;
pub(crate) type ExtractedEvent = (String, Option<String>, String, Option<String>);

// Parsed an eligible file with no events. A skip has seq 0; a real ordinal starts at 0.
const EMPTY_INGESTED: i64 = -1;

fn hash_val(value: &(impl Hash + ?Sized)) -> u64 {
    let mut h = DefaultHasher::new();
    value.hash(&mut h);
    h.finish()
}

pub(crate) struct ProjectMatcher<'a> {
    ctx: &'a ProjectContext,
    cache: HashMap<String, bool>,
}

impl<'a> ProjectMatcher<'a> {
    pub(crate) fn new(ctx: &'a ProjectContext) -> Self {
        Self { ctx, cache: HashMap::new() }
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
    pub warning: Option<String>,
}

impl SyncStats {
    pub(crate) fn finish_file(&mut self, result: Result<(), AppendError>) -> Result<(), String> {
        match result {
            Err(AppendError::Conflict(msg)) => {
                self.warning.get_or_insert(msg);
                Ok(())
            }
            other => other.map_err(String::from),
        }
    }
}

pub fn sync_project_transcripts(
    store: &mut Store,
    ctx: &mut ProjectContext,
) -> Result<SyncStats, String> {
    let Some(home) = crate::project::home_dir() else {
        return Ok(SyncStats::default());
    };
    let state_db = crate::t3::state_db_path(&home);
    ctx.refresh_worktrees();

    let version: i64 = store
        .conn()
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .map_err(|e| e.to_string())?;
    let scope = hash_val(&(2u8, &ctx.worktree_roots));
    let stamp = (version, scope);
    let mut cursors = match store.cursor_cache.take() {
        Some((cached, cursors)) if cached == stamp => cursors,
        _ => store
            .load_all_cursors(scope)
            .map_err(|e| format!("load cursors failed: {e}"))?,
    };
    let mut matcher = ProjectMatcher::new(ctx);
    let mut stats = SyncStats::default();
    crate::t3::sync(store, &state_db, ctx, |store, adopted| {
        sync_claude_code(store, &mut matcher, adopted, &home, &mut cursors, &mut stats)?;
        sync_codex(store, &mut matcher, &adopted.ids, &home, scope, &mut cursors, &mut stats)?;
        crate::antigravity::sync_antigravity_with_cache(
            store, &mut matcher, &adopted.ids, &home, &mut cursors, &mut stats,
        )
    })?;
    if let Some(w) = &stats.warning {
        eprintln!("rem sync warning: {w}. The transcript will be retried.");
    }
    store.cursor_cache = Some((stamp, cursors));
    store.merge_fts(stats.events_added);
    Ok(stats)
}

pub(crate) fn file_mtime_and_len(path: &Path) -> Option<(i64, u64)> {
    let meta = fs::metadata(path).ok()?;
    let mtime = meta.modified().ok()?.duration_since(UNIX_EPOCH).ok()?.as_millis() as i64;
    Some((mtime, meta.len()))
}

impl Cursor {
    fn unchanged(&self, mtime: i64, len: u64) -> bool {
        self.mtime == mtime && self.offset == len && mtime != 0
    }

    fn save(&self, conn: &Connection, key: &str) -> Result<bool, String> {
        let skipped = self.seq == 0 && self.fingerprint.is_none();
        conn.prepare_cached(
            "INSERT INTO ingest_cursors
                (file_path, byte_offset, mtime_ms, next_seq, codex_id_hash, fingerprint, skip_scope)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(file_path) DO UPDATE SET
                byte_offset = excluded.byte_offset, mtime_ms = excluded.mtime_ms,
                next_seq = excluded.next_seq, codex_id_hash = excluded.codex_id_hash,
                fingerprint = excluded.fingerprint, skip_scope = excluded.skip_scope
             WHERE NOT ?8 OR ingest_cursors.next_seq = 0",
        )
        .and_then(|mut s| {
            s.execute(params![
                key,
                self.offset,
                self.mtime,
                self.seq,
                self.codex_id_hash.map(|v| v as i64),
                self.fingerprint.map(|v| v as i64),
                self.skip_scope.map(|v| v as i64),
                skipped
            ])
        })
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
    fn open(
        path: &Path,
        key_path: &Path,
        cursors: &CursorMap,
        recheck: impl FnOnce(&Cursor) -> bool,
    ) -> Option<Self> {
        let (mtime, len) = file_mtime_and_len(path)?;
        let key = key_path.to_string_lossy();
        if let Some(old) = cursors.get(key.as_ref()) {
            if old.unchanged(mtime, len) && !(old.seq == 0 && recheck(old)) {
                return None;
            }
        }
        if key_path != path && key_path.exists() {
            return None;
        }
        Some(Self {
            key: key.into_owned(),
            reader: BufReader::with_capacity(64 * 1024, File::open(path).ok()?),
            len,
            cursor: Cursor { mtime, ..Cursor::default() },
        })
    }

    fn fingerprint(&mut self, offset: u64) -> std::io::Result<u64> {
        let mut hash = DefaultHasher::new();
        let mut buf = [0; 4096];
        let n = offset.min(buf.len() as u64) as usize;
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
        let start = self.cursor.offset;
        let Some(saved) = old.fingerprint else {
            return Ok(());
        };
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
        read: impl FnOnce(&mut BufReader<File>, &mut Cursor, &mut Transcript) -> Result<usize, AppendError>,
    ) -> Result<(), AppendError> {
        if let Some(old) = cursors.get(&self.key) {
            if self.resume(old).is_err() {
                return Ok(());
            }
        }
        let tx = store.conn().unchecked_transaction()?;
        let mut source = Transcript::new(store, &self.key, self.cursor.seq);
        let added = read(&mut self.reader, &mut self.cursor, &mut source)?;
        self.cursor.seq = if source.next_seq == 0 { EMPTY_INGESTED } else { source.next_seq };
        self.cursor.skip_scope = None;
        self.cursor.fingerprint = self.fingerprint(self.cursor.offset).ok();
        if self.cursor.fingerprint.is_none() {
            self.cursor.mtime = 0;
        }
        self.cursor.commit(tx, self.key, cursors, stats, added)?;
        Ok(())
    }
}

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

#[derive(Default)]
pub(crate) struct PendingSession<'a> {
    agent: &'static str,
    git_sha: Option<&'a str>,
    branch: Option<String>,
    thread_id: Option<String>,
    title: Option<String>,
    custom: bool,
    max_ts: Option<i64>,
    dirty: bool,
}

impl PendingSession<'_> {
    pub(crate) fn new(agent: &'static str) -> Self {
        Self { agent, ..Self::default() }
    }

    pub(crate) fn custom_title(&mut self, title: &str) {
        self.title = Some(title.into());
        self.custom = true;
        self.dirty = true;
    }

    pub(crate) fn record(
        &mut self,
        store: &Store,
        sid: &str,
        ts: i64,
        thread: Option<String>,
        events: &[ExtractedEvent],
    ) -> Result<(), String> {
        let first = self.max_ts.is_none();
        if self.max_ts.is_none_or(|prev| ts > prev) {
            self.max_ts = Some(ts);
            self.dirty = true;
        }
        if thread.is_some() && thread != self.thread_id {
            self.thread_id = thread;
            self.dirty = true;
        }
        if self.title.is_none() {
            self.title = events
                .iter()
                .find(|(role, ..)| role == "user")
                .map(|(_, _, text, _)| first_line_title(text))
                .filter(|t| !t.is_empty());
            self.dirty |= self.title.is_some();
        }
        if first {
            self.flush(store, sid)?;
        }
        Ok(())
    }

    pub(crate) fn flush(&mut self, store: &Store, sid: &str) -> Result<(), String> {
        if let Some(ts) = self.max_ts.filter(|_| self.dirty) {
            store.upsert_session(
                sid,
                self.thread_id.as_deref(),
                self.agent,
                self.branch.as_deref(),
                self.git_sha,
                ts,
                self.title.as_deref(),
                self.custom,
            )?;
            self.dirty = false;
        }
        Ok(())
    }
}

fn encode_claude_project_dir(path: &Path) -> String {
    crate::project::comparable_path(path)
        .to_string_lossy()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '-' })
        .collect()
}

fn initial_claude_cwd(mut reader: impl BufRead) -> std::io::Result<Option<String>> {
    let mut line = String::new();
    for _ in 0..1024 {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        if !line.ends_with('\n') {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        if !line.contains("\"cwd\"") {
            continue;
        }
        if let Some(cwd) = serde_json::from_str::<Value>(&line)
            .ok()
            .and_then(|v| str_at(&v, "cwd").map(str::to_owned))
        {
            return Ok(Some(cwd));
        }
    }
    Err(std::io::ErrorKind::InvalidData.into())
}

fn flush_skipped_cursors(
    store: &Store,
    cursors: &mut CursorMap,
    skipped: Vec<(String, Cursor)>,
) -> Result<(), String> {
    if skipped.is_empty() {
        return Ok(());
    }
    let tx = store.conn().unchecked_transaction().map_err(|e| e.to_string())?;
    for (key, cursor) in skipped {
        if cursor.save(&tx, &key)? {
            cursors.insert(key, cursor);
        }
    }
    tx.commit().map_err(|e| e.to_string())
}

fn sync_claude_code(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    adopted: &crate::t3::Adopted,
    home: &Path,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let projects = home.join(".claude/projects");
    if !projects.is_dir() {
        return Ok(());
    }
    let ctx = matcher.ctx();
    let mut dirs: BTreeSet<_> = ctx
        .worktree_roots
        .iter()
        .chain(ctx.claude_hint_dir.iter().filter(|d| ctx.owns(d)))
        .map(|r| projects.join(encode_claude_project_dir(r)))
        .collect();
    let mut candidates = Vec::new();
    for dir in &dirs {
        let mut files = Vec::new();
        collect_jsonl_recursive(dir, &mut files);
        for path in files {
            let Ok(rel) = path.strip_prefix(dir) else { continue };
            let mut parts = rel.iter();
            let Some(first) = parts.next().and_then(|s| s.to_str()) else { continue };
            let (id, parent_log) = match parts.next().and_then(|s| s.to_str()) {
                None => (first.strip_suffix(".jsonl"), None),
                Some("subagents") => (Some(first), Some(dir.join(format!("{first}.jsonl")))),
                _ => (None, None),
            };
            let is_adopted = id.is_some_and(|i| adopted.ids.contains(i));
            candidates.push((path, is_adopted, parent_log));
        }
    }
    if !adopted.ids.is_empty() {
        for root in &adopted.roots {
            let dir = projects.join(encode_claude_project_dir(root));
            if !dirs.insert(dir.clone()) {
                continue;
            }
            let Ok(entries) = fs::read_dir(&dir) else { continue };
            for entry in entries.flatten() {
                let Ok(ft) = entry.file_type() else { continue };
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                let p = entry.path();
                if ft.is_file() || (ft.is_symlink() && p.is_file()) {
                    if name.strip_suffix(".jsonl").is_some_and(|id| !id.is_empty() && adopted.ids.contains(id)) {
                        candidates.push((p, true, None));
                    }
                } else if (ft.is_dir() || (ft.is_symlink() && p.is_dir())) && adopted.ids.contains(name) {
                    let mut files = Vec::new();
                    collect_jsonl_recursive(&p.join("subagents"), &mut files);
                    candidates.extend(files.into_iter().map(|f| (f, true, None)));
                }
            }
        }
    }

    let mut parents = HashMap::new();
    let mut skipped = Vec::new();
    let res = candidates.into_iter().try_for_each(|(path, is_adopted, parent_log)| {
        stats.files_scanned += 1;
        let r = ingest_claude_file(store, matcher, path, is_adopted, parent_log, &mut parents, cursors, &mut skipped, stats);
        stats.finish_file(r)
    });
    flush_skipped_cursors(store, cursors, skipped)?;
    res
}

#[allow(clippy::too_many_arguments)]
fn ingest_claude_file(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    path: PathBuf,
    is_adopted: bool,
    parent_log: Option<PathBuf>,
    parents: &mut HashMap<PathBuf, Option<String>>,
    cursors: &mut CursorMap,
    skipped_cursors: &mut Vec<(String, Cursor)>,
    stats: &mut SyncStats,
) -> Result<(), AppendError> {
    let Some(mut log) = Jsonl::open(&path, &path, cursors, |_| true) else {
        return Ok(());
    };
    if !is_adopted {
        let Ok(cwd) = initial_claude_cwd(&mut log.reader) else { return Ok(()) };
        let cwd = cwd.as_ref().or_else(|| {
            parents
                .entry(parent_log?)
                .or_insert_with_key(|p| initial_claude_cwd(BufReader::new(File::open(p).ok()?)).ok().flatten())
                .as_ref()
        });
        let Some(cwd) = cwd else { return Ok(()) };
        if !matcher.matches(cwd) {
            if cursors.get(&log.key).is_none_or(|o| o.seq == 0 && !o.unchanged(log.cursor.mtime, log.len)) {
                log.cursor.offset = log.len;
                skipped_cursors.push((log.key, log.cursor));
            }
            return Ok(());
        }
        if log.reader.rewind().is_err() {
            return Ok(());
        }
    }
    let fallback_sid = path.file_stem().and_then(|s| s.to_str()).unwrap_or("claude-session");
    log.ingest(store, cursors, stats, |reader, cursor, source| {
        let (mut buf, mut added, mut sessions) = (Vec::new(), 0usize, HashMap::<String, PendingSession>::new());
        while let (pos, Some(trimmed)) = (cursor.offset, next_line(reader, &mut buf, cursor)) {
            if !trimmed.contains("\"user\"") && !trimmed.contains("\"assistant\"") && !trimmed.contains("\"custom-title\"") {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else { continue };
            let kind = val["type"].as_str().unwrap_or_default();
            let (events, thread, title) = match kind {
                "custom-title" => match val["customTitle"].as_str() {
                    Some(t) => (Vec::new(), None, Some(t)),
                    None => continue,
                },
                "user" | "assistant" => {
                    let msg = &val["message"];
                    let (ev, tid) = extract_claude_content(msg["role"].as_str().unwrap_or(kind), msg.get("content"));
                    if ev.is_empty() && tid.is_none() {
                        continue;
                    }
                    (ev, tid, None)
                }
                _ => continue,
            };
            let base = val["sessionId"].as_str().unwrap_or(fallback_sid);
            if is_manual_session_id(base) {
                continue;
            }
            let subagent = str_at(&val, "agentId").map(|id| format!("{base}:subagent:{id}"));
            let sid = subagent.as_deref().unwrap_or(base);
            let ts = val["sentAtMs"].as_i64().or_else(|| parse_iso_ms(val["timestamp"].as_str()));
            let session = sessions.entry(sid.into()).or_insert_with(|| PendingSession::new("claude-code"));
            if let Some(branch) = val["gitBranch"].as_str().filter(|b| session.branch.as_deref() != Some(*b)) {
                session.branch = Some(branch.into());
                session.dirty = true;
            }
            if let Some(t) = title {
                session.custom_title(t);
            }
            session.record(store, sid, ts.unwrap_or(cursor.mtime), thread, &events)?;
            added += source.ingest(sid, pos, ts, cursor.mtime, events)?;
        }
        for (sid, mut s) in sessions {
            s.flush(store, &sid)?;
        }
        Ok(added)
    })
}

fn extract_claude_content(msg_role: &str, content: Option<&Value>) -> (Vec<ExtractedEvent>, Option<String>) {
    let mut thread_id = None;
    let mut clean = |t: &str| {
        if msg_role != "user" {
            return t.to_string();
        }
        let (c, tid) = clean_user_prompt(t);
        if thread_id.is_none() {
            thread_id = tid;
        }
        c
    };
    let (mut out, mut pending, mut last_text) = (Vec::new(), Vec::new(), None);
    match content {
        Some(Value::String(s)) => {
            let t = clean(s);
            if !t.trim().is_empty() {
                out.push((msg_role.into(), None, t, None));
            }
        }
        Some(Value::Array(arr)) => {
            for b in arr {
                match b.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text" => {
                        let Some(t) = b.get("text").and_then(Value::as_str) else { continue };
                        let t = clean(t);
                        if !t.trim().is_empty() {
                            last_text = Some(out.len());
                            out.push((msg_role.into(), None, append_markers(t, pending.drain(..)), None));
                        }
                    }
                    "tool_use" => out.push(tool_event(b["name"].as_str(), &b["input"], extract_file_paths(&b["input"]))),
                    "tool_result" => {
                        let text = match b.get("content") {
                            Some(Value::String(s)) => s.clone(),
                            Some(v @ Value::Array(_)) => text_with_markers(Some(v)),
                            Some(v) => v.to_string(),
                            None => String::new(),
                        };
                        if !text.trim().is_empty() {
                            out.push(("tool_result".into(), None, text, None));
                        }
                    }
                    _ => pending.extend(attachment_marker(b)),
                }
            }
        }
        _ => {}
    }
    if !pending.is_empty() {
        match last_text {
            Some(i) => out[i].2 = append_markers(std::mem::take(&mut out[i].2), pending.drain(..)),
            None => out.push((msg_role.into(), None, pending.join("\n"), None)),
        }
    }
    (out, thread_id)
}

fn sync_codex(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    adopted: &HashSet<String>,
    home: &Path,
    scope: u64,
    cursors: &mut CursorMap,
    stats: &mut SyncStats,
) -> Result<(), String> {
    let sessions_root = home.join(".codex/sessions");
    let archived_root = home.join(".codex/archived_sessions");
    let mut files = Vec::new();
    collect_jsonl_recursive(&sessions_root, &mut files);
    let live_count = files.len();
    collect_jsonl_recursive(&archived_root, &mut files);
    if files.is_empty() {
        return Ok(());
    }
    let hashes: HashSet<u64> = adopted.iter().map(hash_val).collect();
    let mut skipped = Vec::new();
    let res = files.iter().enumerate().try_for_each(|(i, path)| {
        stats.files_scanned += 1;
        let archived_key = (i >= live_count)
            .then(|| archived_codex_key(&sessions_root, path))
            .flatten();
        let key_path = archived_key.as_deref().unwrap_or(path);
        let r = ingest_codex_file(
            store, matcher, adopted, &hashes, path, key_path, scope, cursors, &mut skipped, stats,
        );
        stats.finish_file(r)
    });
    flush_skipped_cursors(store, cursors, skipped)?;
    res
}

fn archived_codex_key(sessions_root: &Path, path: &Path) -> Option<PathBuf> {
    let name = path.file_name()?.to_str()?;
    let rest = name.strip_prefix("rollout-")?;
    let b = rest.as_bytes();
    if b.len() < 10
        || b[4] != b'-'
        || b[7] != b'-'
        || !b[..4].iter().chain(&b[5..7]).chain(&b[8..10]).all(u8::is_ascii_digit)
    {
        return None;
    }
    Some(sessions_root.join(&rest[0..4]).join(&rest[5..7]).join(&rest[8..10]).join(name))
}

fn collect_jsonl_recursive(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else { return };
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

fn rollout_id(stem: &str) -> &str {
    let Some(name) = stem.strip_prefix("rollout-") else { return stem };
    match name.split_at_checked(name.len().saturating_sub(36)) {
        Some((prefix, id)) if prefix.ends_with('-') => id,
        _ => name,
    }
}

#[allow(clippy::too_many_arguments)]
fn ingest_codex_file(
    store: &mut Store,
    matcher: &mut ProjectMatcher<'_>,
    adopted: &HashSet<String>,
    adopted_hashes: &HashSet<u64>,
    path: &Path,
    key_path: &Path,
    scope: u64,
    cursors: &mut CursorMap,
    skipped_cursors: &mut Vec<(String, Cursor)>,
    stats: &mut SyncStats,
) -> Result<(), AppendError> {
    let Some(mut log) = Jsonl::open(path, key_path, cursors, |o| {
        o.codex_id_hash.is_none_or(|id| adopted_hashes.contains(&id))
    }) else {
        return Ok(());
    };
    let mut buf = Vec::new();
    let Some(first) = next_line(&mut log.reader, &mut buf, &mut log.cursor) else { return Ok(()) };
    let meta = serde_json::from_str::<Value>(first).unwrap_or_default();
    let payload = &meta["payload"];
    let valid = meta["type"] == "session_meta" && payload.is_object();
    let guardian = payload["source"]["subagent"]["other"] == "guardian";
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("codex-session");
    let meta_id = ["id", "session_id"]
        .into_iter()
        .filter_map(|k| payload[k].as_str().map(str::trim))
        .find(|s| !s.is_empty());
    let sid = meta_id.unwrap_or(stem);
    if is_manual_session_id(sid) {
        return Ok(());
    }
    let provider_id = meta_id.unwrap_or_else(|| rollout_id(stem));
    log.cursor.codex_id_hash = Some(hash_val(if valid && !guardian { provider_id } else { "" }));
    let cwd = payload["cwd"].as_str();
    let eligible = valid && !guardian && (adopted.contains(provider_id) || cwd.is_some_and(|c| matcher.matches(c)));
    if !eligible {
        if valid && !guardian && cwd.is_some_and(|c| matcher.ctx().missing_project_dir(Path::new(c))) {
            return Ok(());
        }
        if let Some(old) = cursors.get(&log.key) {
            if old.seq != 0
                || (old.unchanged(log.cursor.mtime, log.len)
                    && old.codex_id_hash == log.cursor.codex_id_hash
                    && old.skip_scope == Some(scope))
            {
                return Ok(());
            }
        }
        log.cursor.offset = log.len;
        log.cursor.skip_scope = Some(scope);
        skipped_cursors.push((log.key, log.cursor));
        return Ok(());
    }

    let mut session = PendingSession::new("codex");
    session.branch = payload["git"]["branch"].as_str().map(str::to_owned);
    session.git_sha = payload["git"]["commit_hash"].as_str();
    log.ingest(store, cursors, stats, |reader, cursor, source| {
        let mut added = 0usize;
        while let (pos, Some(trimmed)) = (cursor.offset, next_line(reader, &mut buf, cursor)) {
            if !trimmed.contains("\"response_item\"") {
                continue;
            }
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else { continue };
            if val["type"] != "response_item" {
                continue;
            }
            let (event, thread) = codex_item(&val["payload"]);
            if event.is_none() && thread.is_none() {
                continue;
            }
            let ts = parse_iso_ms(val["timestamp"].as_str());
            session.record(store, sid, ts.unwrap_or(cursor.mtime), thread, event.as_slice())?;
            added += source.ingest(sid, pos, ts, cursor.mtime, event)?;
        }
        session.flush(store, sid)?;
        Ok(added)
    })
}

fn codex_item(p: &Value) -> (Option<ExtractedEvent>, Option<String>) {
    let mut thread = None;
    let event = match p["type"].as_str() {
        Some("message") => {
            let Some(role @ ("user" | "assistant")) = p["role"].as_str() else {
                return (None, None);
            };
            let (raw, markers) = split_codex_content(p.get("content"));
            if is_codex_replay(&raw, role) {
                return (None, None);
            }
            let text = if role == "user" {
                let (t, tid) = clean_user_prompt(&raw);
                thread = tid;
                t
            } else {
                raw
            };
            let text = append_markers(text, markers);
            (!text.trim().is_empty()).then(|| (role.into(), None, text, None))
        }
        Some("function_call") => Some(tool_call(p["name"].as_str(), p["arguments"].as_str().unwrap_or_default())),
        Some("custom_tool_call") => {
            let name = p["name"].as_str();
            Some(match p.get("input") {
                Some(Value::String(s)) => tool_call(name, s),
                Some(input) => tool_event(name, input, extract_file_paths(input)),
                None => tool_call(name, ""),
            })
        }
        Some("function_call_output" | "custom_tool_call_output") => {
            let out = text_with_markers(p.get("output"));
            (!out.is_empty()).then(|| ("tool_result".into(), None, out, None))
        }
        _ => None,
    };
    (event, thread)
}

pub(crate) fn tool_call(name: Option<&str>, args: &str) -> ExtractedEvent {
    let files = serde_json::from_str::<Value>(args).ok().and_then(|v| extract_file_paths(&v));
    tool_event(name, args, files)
}

fn tool_event(name: Option<&str>, args: impl std::fmt::Display, files: Option<String>) -> ExtractedEvent {
    ("tool_call".into(), name.map(str::to_owned), format!("{}: {args}", name.unwrap_or("tool")), files)
}

fn is_codex_replay(text: &str, role: &str) -> bool {
    text.strip_prefix("[Historical ")
        .and_then(|s| s.strip_prefix(role))
        .and_then(|r| r.lines().next())
        .is_some_and(|h| h.starts_with("; ") && h.ends_with(']') && h.contains("; thread=") && h.contains("; item="))
}

fn text_with_markers(val: Option<&Value>) -> String {
    let (text, markers) = split_codex_content(val);
    append_markers(text, markers)
}

fn split_codex_content(val: Option<&Value>) -> (String, Vec<String>) {
    match val {
        Some(Value::String(s)) => (s.clone(), Vec::new()),
        Some(Value::Array(items)) => {
            let (mut text, mut markers) = (String::new(), Vec::new());
            for item in items {
                match item.get("text").or_else(|| item.get("input_text")).or_else(|| item.get("output_text")).and_then(Value::as_str) {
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
        _ => (String::new(), Vec::new()),
    }
}

fn append_markers(mut text: String, markers: impl IntoIterator<Item = String>) -> String {
    for m in markers {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&m);
    }
    text
}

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
        (Some(d), _) => Some(base64_len(d)),
        _ => str_at(block, "data").map(base64_len),
    };
    let mut loc = str_at(src, "url")
        .or_else(|| str_at(src, "file_id"))
        .or_else(|| str_at(block, "path"))
        .or_else(|| str_at(block, "file_id"))
        .or_else(|| str_at(block, "file_url"));
    let image_url = str_at(block, "image_url").or_else(|| block.get("image_url").and_then(|u| str_at(u, "url")));
    for inline in [image_url, str_at(block, "file_data")].into_iter().flatten() {
        match inline.strip_prefix("data:").and_then(|r| r.split_once(',')) {
            Some((meta, payload)) => {
                media = media.or(meta.split(';').next().filter(|m| !m.is_empty()));
                size = size.or(Some(if meta.ends_with(";base64") { base64_len(payload) } else { payload.len() as u64 }));
            }
            None if inline.starts_with("data:") => {}
            None if Some(inline) == image_url => loc = loc.or(Some(inline)),
            None => size = size.or(Some(base64_len(inline))),
        }
    }
    let mut parts = Vec::with_capacity(4);
    parts.extend(media.map(str::to_string));
    parts.extend(size.map(human_bytes));
    parts.extend(str_at(block, "title").or_else(|| str_at(block, "filename")).map(|n| format!("\"{n}\"")));
    parts.extend(loc.map(str::to_string));
    Some(if parts.is_empty() { format!("[{kind}]") } else { format!("[{kind}: {}]", parts.join(", ")) })
}

fn str_at<'a>(v: &'a Value, k: &str) -> Option<&'a str> {
    v.get(k).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn base64_len(s: &str) -> u64 {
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

fn extract_file_paths(val: &Value) -> Option<String> {
    let paths: Vec<_> = ["file_path", "path", "Path", "TargetFile", "filePath", "filename"]
        .iter()
        .filter_map(|k| str_at(val, k))
        .collect();
    (!paths.is_empty()).then(|| paths.join(" "))
}

pub(crate) fn clean_user_prompt(text: &str) -> (String, Option<String>) {
    let trimmed = text.trim();
    let mut inner = if trimmed.starts_with("<t3_code_instructions>") || trimmed.starts_with("<user_request>") {
        trimmed
            .split_once("<user_request>")
            .and_then(|(_, r)| r.rsplit_once("</user_request>"))
            .map_or(trimmed, |(req, _)| req.trim())
    } else {
        trimmed
    };
    let (mut thread_id, mut handoff) = (None, false);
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
        handoff = thread_id.is_some()
            || header.contains(" handoff records; detailed coverage references omitted.");
    }
    if handoff || inner.starts_with("You are in a side chat beside the main thread.") {
        if inner.ends_with("\nUser message:") {
            inner = "";
        } else if let Some((_, msg)) = inner
            .rsplit_once("\nUser message:\n")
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

fn first_line_title(s: &str) -> String {
    let line = s.lines().map(str::trim).find(|l| !l.is_empty() && !l.starts_with('<')).unwrap_or("");
    let mut chars = line.chars();
    let mut short: String = chars.by_ref().take(100).collect();
    if chars.next().is_some() {
        short.push_str("...");
    }
    short
}

fn parse_iso_ms(s: Option<&str>) -> Option<i64> {
    let s = s?;
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b' ') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, m, d): (i64, i64, i64) = (s[0..4].parse().ok()?, s[5..7].parse().ok()?, s[8..10].parse().ok()?);
    let (h, min, sec): (i64, i64, i64) = (s[11..13].parse().ok()?, s[14..16].parse().ok()?, s[17..19].parse().ok()?);
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let days = era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468;
    Some((days * 86_400 + h * 3600 + min * 60 + sec) * 1000)
}
