use super::{redact_secrets_cow, AppendError, EventText, Store};
use crate::sync::{ExtractedEvent, LegacyRollouts};
use rusqlite::params;
use std::collections::HashSet;
use std::path::Path;

/// A file ordinal counts emitted parts, independent of a session's append order.
/// Links, events and the cursor share the caller's per-file transaction.
pub(crate) struct Transcript<'a> {
    store: &'a Store,
    path: &'a str,
    file_id: Option<i64>,
    legacy_end: i64,
    pub rollouts: Option<&'a LegacyRollouts>,
    has_links: bool,
    // Only a replay from the beginning may search by provider timestamp.
    // Each old event can account for at most one occurrence in this pass.
    remaining: Option<HashSet<i64>>,
    // Under the file write lock, later ordinals cannot collide with existing slots.
    local_tail: Option<(String, i64)>,
    pub next_seq: i64,
}

/// A provider timestamp identifies a turn. The file mtime is only a fallback for storage.
struct Turn<'a> {
    sid: &'a str,
    target: &'a str,
    role: &'a str,
    provider_ts: Option<i64>,
    ts: i64,
    text: EventText<'a>,
}

impl Turn<'_> {
    fn is_fork(&self) -> bool {
        self.sid != self.target
    }

    fn conflict(&self, seq: i64) -> AppendError {
        AppendError::Conflict(format!(
            "unresolved local turn conflict in {} at {seq}",
            redact_secrets_cow(self.target)
        ))
    }
}

impl<'a> Transcript<'a> {
    pub fn new(store: &'a Store, path: &'a str, next_seq: i64) -> Self {
        Self {
            store,
            path,
            file_id: None,
            legacy_end: 0,
            rollouts: None,
            has_links: false,
            remaining: None,
            local_tail: None,
            next_seq,
        }
    }

    fn file_id(&mut self) -> rusqlite::Result<i64> {
        if let Some(id) = self.file_id {
            return Ok(id);
        }
        let conn = self.store.conn();
        self.has_links = conn
            .prepare_cached(
                "INSERT INTO transcript_files(path) VALUES (?1) ON CONFLICT(path) DO NOTHING",
            )?
            .execute([self.path])?
            == 0;
        // With no surviving cursors, only unlinked rows at the original ordinal
        // are candidates. Otherwise a missing file is new.
        let (id, end) = conn
            .prepare_cached(
                "SELECT id, COALESCE(
                (SELECT next_seq FROM legacy_cursors WHERE file_path = ?1),
                CASE WHEN EXISTS (SELECT 1 FROM legacy_cursors) THEN 0 END
             ) FROM transcript_files WHERE path = ?1",
            )?
            .query_row([self.path], |r| {
                Ok((r.get(0)?, r.get::<_, Option<i64>>(1)?))
            })?;
        self.legacy_end = end.unwrap_or(i64::MAX);
        // Only the first full replay of a known Codex file can claim a
        // shifted legacy ordinal. Never search the already consumed prefix.
        if self.has_links || self.next_seq != 0 || end.is_none_or(|n| n == 0) {
            self.rollouts = None;
        }
        if self.has_links && self.next_seq == 0 {
            let mut stmt =
                conn.prepare_cached("SELECT event_id FROM transcript_events WHERE file_id = ?1")?;
            let ids = stmt
                .query_map([id], |r| r.get(0))?
                .collect::<rusqlite::Result<HashSet<_>>>()?;
            self.has_links = !ids.is_empty();
            self.remaining = Some(ids);
        }
        self.file_id = Some(id);
        Ok(id)
    }

    pub fn ingest(
        &mut self,
        sid: &str,
        position: u64,
        timestamp: Option<i64>,
        mtime: i64,
        events: impl IntoIterator<Item = ExtractedEvent>,
    ) -> Result<usize, AppendError> {
        let mut added = 0;
        for (part, event) in events.into_iter().enumerate() {
            added += self.ingest_part(sid, position, part, timestamp, mtime, event)?;
            self.next_seq += 1;
        }
        Ok(added)
    }

    fn ingest_part(
        &mut self,
        sid: &str,
        position: u64,
        part: usize,
        timestamp: Option<i64>,
        mtime: i64,
        (role, tool, content, files): ExtractedEvent,
    ) -> Result<usize, AppendError> {
        let file = self.file_id()?;
        let db = self.store.conn();
        let seq = self.next_seq;
        if self.local_tail.as_ref().is_none_or(|(id, _)| id != sid) {
            self.local_tail = self
                .store
                .next_event_seq(sid)?
                .map(|next| (sid.to_owned(), next));
        }
        // A pre-v6 mixed session may have a peer turn even though we own its ID.
        let occupied = self.local_tail.as_ref().is_none_or(|(_, next)| seq < *next);
        let fork = self.local_tail.is_none()
            || (occupied
                && db
                    .prepare_cached(
                        "SELECT 1 FROM events WHERE session_id = ?1 AND seq = ?2 AND is_remote",
                    )?
                    .exists(params![sid, seq])?);
        let local = fork.then(|| self.store.local_fork(sid)).transpose()?;
        let turn = Turn {
            sid,
            target: local.as_deref().unwrap_or(sid),
            role: &role,
            provider_ts: timestamp,
            ts: timestamp.unwrap_or(mtime),
            text: EventText::new(tool.as_deref(), &content, files.as_deref()),
        };

        if self.has_links && self.replay_linked(file, position, part, &turn)? {
            return Ok(0);
        }
        let mut existing = if fork || (occupied && seq < self.legacy_end) {
            self.unlinked_at_ordinal(&turn)?
        } else {
            None
        };
        if existing.is_none() && !fork && part == 0 {
            existing = self.shifted_legacy_codex(&turn)?;
        }
        let id = match existing {
            Some(id) => id,
            None => self.append(&turn)?,
        };
        db.prepare_cached(
            "INSERT INTO transcript_events(event_id, file_id, position, part, ordinal)
             VALUES (?1, ?2, ?3, ?4, ?5)",
        )?
        .execute(params![id, file, position, part, seq])?;
        Ok(usize::from(existing.is_none()))
    }

    fn replay_linked(
        &mut self,
        file: i64,
        position: u64,
        part: usize,
        turn: &Turn<'_>,
    ) -> Result<bool, AppendError> {
        let db = self.store.conn();
        let seq = self.next_seq;
        // A header edit moves offsets. An ignored line can change ordinals.
        // Prefer the earlier of two identical candidates so the next
        // occurrence can still match the later one. Pin the ordinal index
        // to prevent SQLite scanning a range of positions for each turn.
        // If both move, require an explicit timestamp as well as the payload.
        let mut stmt = db.prepare_cached(
            "SELECT id, is_remote, ts, tool_name, files_touched, role = ?6 AND content = ?7,
                    x.anchored, x.aligned
             FROM (
                SELECT event_id, 1 AS anchored, position = ?4 AS aligned
                FROM transcript_events INDEXED BY idx_transcript_ordinal
                WHERE file_id = ?1 AND ordinal = ?3 AND part = ?2 AND position <= ?4
                UNION ALL
                SELECT event_id, 1, 0 FROM transcript_events
                WHERE file_id = ?1 AND position = ?4 AND part = ?2 AND ordinal IS NOT ?3
                UNION ALL
                SELECT event_id, 1, 0 FROM transcript_events INDEXED BY idx_transcript_ordinal
                WHERE file_id = ?1 AND ordinal = ?3 AND part = ?2 AND position > ?4
                UNION ALL
                SELECT t.event_id, 0, 0 FROM events e CROSS JOIN transcript_events t ON t.event_id = e.id
                WHERE e.ts = ?9 AND t.file_id = ?1 AND t.part = ?2 AND t.ordinal IS NOT ?3 AND t.position != ?4
             ) x CROSS JOIN events ON id = x.event_id
             WHERE session_id IN (?5, ?8)",
        )?;
        let replay_ts = self.remaining.as_ref().and(turn.provider_ts);
        let mut rows = stmt.query(params![
            file,
            part,
            seq,
            position,
            turn.sid,
            turn.role,
            turn.text.content,
            turn.target,
            replay_ts
        ])?;
        let mut conflict = false;
        while let Some(row) = rows.next()? {
            let id = row.get(0)?;
            if self
                .remaining
                .as_ref()
                .is_some_and(|ids| !ids.contains(&id))
            {
                continue;
            }
            let remote = row.get::<_, bool>(1)?;
            if row.get::<_, bool>(5)? && turn.text.matches(row, turn.provider_ts, remote)? {
                if let Some(ids) = &mut self.remaining {
                    ids.remove(&id);
                    self.has_links = !ids.is_empty();
                }
                if !row.get::<_, bool>(7)? {
                    // Keep the link in sync with the cursor so a later append
                    // cannot reuse this turn at its former ordinal.
                    drop(rows);
                    db.prepare_cached(
                        "UPDATE transcript_events SET position = ?2, ordinal = ?3 WHERE event_id = ?1",
                    )?.execute(params![id, position, seq])?;
                }
                return Ok(true);
            }
            conflict |= turn.is_fork() && !remote && row.get::<_, bool>(6)?;
        }
        if conflict {
            return Err(turn.conflict(seq));
        }
        Ok(false)
    }

    // A shared peer turn can still match even if the local fork's slot differs.
    fn unlinked_at_ordinal(&self, turn: &Turn<'_>) -> Result<Option<i64>, AppendError> {
        let db = self.store.conn();
        let seq = self.next_seq;
        let mut stmt = db.prepare_cached(
            "SELECT e.id, e.is_remote, e.ts, e.tool_name, e.files_touched, e.role = ?5 AND e.content = ?6
             FROM events e LEFT JOIN transcript_events x ON x.event_id = e.id
             WHERE e.session_id IN (?1, ?2) AND e.seq = ?3 AND x.event_id IS NULL
               AND (e.is_remote OR ?4)",
        )?;
        let mut rows = stmt.query(params![
            turn.sid,
            turn.target,
            seq,
            seq < self.legacy_end,
            turn.role,
            turn.text.content
        ])?;
        let mut existing = None;
        let mut conflict = false;
        while let Some(row) = rows.next()? {
            let remote = row.get::<_, bool>(1)?;
            let at = if remote {
                Some(turn.ts)
            } else {
                turn.provider_ts
            };
            if row.get::<_, bool>(5)? && turn.text.matches(row, at, remote)? {
                existing = Some(row.get(0)?);
            } else if turn.is_fork() && !remote {
                conflict = true;
            }
        }
        if conflict && existing.is_none() {
            return Err(turn.conflict(seq));
        }
        Ok(existing)
    }

    fn append(&mut self, turn: &Turn<'_>) -> rusqlite::Result<i64> {
        let target = turn.target;
        if turn.is_fork() {
            // Peer-owned sessions already have a writable fork from upsert_session.
            self.store.conn().prepare_cached(
                "INSERT INTO sessions (session_id, thread_id, agent, branch, git_sha,
                     started_at, updated_at, title, title_custom)
                 SELECT ?2, thread_id, agent, branch, git_sha, started_at, updated_at, title, title_custom
                 FROM sessions WHERE session_id = ?1 AND machine_id IS NULL
                 ON CONFLICT(session_id) DO NOTHING",
            )?.execute([turn.sid, target])?;
        }
        // The file transaction holds the writer lock. Reuse the next free
        // slot for consecutive parts of the same local session.
        let slot = match &mut self.local_tail {
            Some((_, next)) if !turn.is_fork() => {
                let slot = *next;
                *next += 1;
                slot
            }
            _ => self
                .store
                .next_event_seq(target)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?,
        };
        self.store
            .append_content(target, slot, turn.ts, turn.role, &turn.text)
    }

    // Unchanged logs can still lack links after upgrading. Only Codex emitted
    // a single part per record. Require one matching timestamp and payload,
    // and reject any ordinal another saved file could own. A note occupying
    // the expected slot can mean a repeated turn was previously skipped.
    fn shifted_legacy_codex(&self, turn: &Turn<'_>) -> rusqlite::Result<Option<i64>> {
        let (Some(rollouts), Some(ts)) = (self.rollouts, turn.provider_ts) else {
            return Ok(None);
        };
        let mut stmt = self.store.conn().prepare_cached(
            "SELECT e.id, e.is_remote, e.ts, e.tool_name, e.files_touched, e.seq
             FROM events e INDEXED BY idx_events_ts
             JOIN sessions s ON s.session_id = e.session_id AND s.agent = 'codex'
             LEFT JOIN transcript_events x ON x.event_id = e.id
             WHERE e.session_id = ?1 AND e.ts = ?2 AND e.role = ?3 AND e.content = ?4
               AND e.seq < ?5 AND e.seq != ?6 AND NOT e.is_remote AND x.event_id IS NULL
               AND NOT EXISTS (SELECT 1 FROM events WHERE session_id = ?1 AND seq = ?6
                               AND role IN ('handoff','decision','note'))",
        )?;
        let mut rows = stmt.query(params![
            turn.sid,
            ts,
            turn.role,
            turn.text.content,
            self.legacy_end,
            self.next_seq
        ])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let id = row.get(0)?;
        let seq = row.get::<_, i64>(5)?;
        if !turn.text.matches(row, Some(ts), false)? || rows.next()?.is_some() {
            return Ok(None);
        }
        let mut others = self.store.conn().prepare_cached(
            "SELECT l.file_path, c.mtime_ms, c.byte_offset FROM legacy_cursors l
             LEFT JOIN ingest_cursors c ON c.file_path = l.file_path AND c.next_seq = l.next_seq AND c.mtime_ms != 0
             LEFT JOIN transcript_files f ON f.path = l.file_path
             WHERE l.file_path != ?1 AND l.next_seq > ?2 AND NOT EXISTS (
                SELECT 1 FROM transcript_events WHERE file_id = f.id AND ordinal = ?2 AND part = 0
             )",
        )?;
        let mut cursors = others.query(params![self.path, seq])?;
        while let Some(row) = cursors.next()? {
            let path: String = row.get(0)?;
            let saved = row.get::<_, Option<i64>>(1)?.zip(row.get(2)?);
            if rollouts.could_own(Path::new(&path), turn.sid, saved) {
                return Ok(None);
            }
        }
        Ok(Some(id))
    }
}
