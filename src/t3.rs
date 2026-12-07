//! Read-only lookups in T3 Code's local state db (`<T3CODE_HOME or ~/.t3>/userdata/statev2.sqlite`).
//!
//! Maps provider session ids (`nativeThreadRef.nativeId`) to T3 `thread_id` for sessions without a
//! `Context handoff` block (first session of a thread, `freshContext` restarts). Private schema:
//! every failure is silent and leaves rem unchanged.

use crate::db::{open_foreign, Store};
use rusqlite::params;
use std::collections::HashSet;
use std::env;
use std::path::{Path, PathBuf};

/// Fill missing `sessions.thread_id` values from T3's state db. Never overwrites existing ids.
pub(crate) fn fill_thread_ids(store: &mut Store, home: &Path) {
    let _ = try_fill(store, &state_db_path(home));
}

fn state_db_path(home: &Path) -> PathBuf {
    let base = env::var("T3CODE_HOME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| PathBuf::from(s.trim()))
        .unwrap_or_else(|| home.join(".t3"));
    base.join("userdata").join("statev2.sqlite")
}

fn try_fill(store: &mut Store, state_db: &Path) -> Option<usize> {
    let missing: HashSet<String> = store
        .conn()
        .prepare_cached("SELECT session_id FROM sessions WHERE thread_id IS NULL")
        .ok()?
        .query_map([], |r| r.get(0))
        .ok()?
        .flatten()
        .collect();
    if missing.is_empty() {
        return Some(0);
    }

    let pairs: Vec<(String, String)> = open_foreign(state_db)?
        .prepare(
            "SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId'), thread_id
             FROM orchestration_v2_projection_provider_threads
             WHERE json_valid(payload_json)",
        )
        .ok()?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .ok()?
        .flatten()
        .filter(|(n, t)| !t.is_empty() && missing.contains(n))
        .collect();
    if pairs.is_empty() {
        return Some(0);
    }

    let tx = store.conn_mut().transaction().ok()?;
    let mut updated = 0;
    {
        let mut stmt = tx
            .prepare_cached(
                "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1 AND thread_id IS NULL",
            )
            .ok()?;
        for (sid, tid) in &pairs {
            updated += stmt.execute(params![sid, tid]).unwrap_or(0);
        }
    }
    tx.commit().ok()?;
    Some(updated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::now_ms;
    use rusqlite::Connection;
    use std::fs;

    #[test]
    fn fills_missing_thread_ids_and_fails_open() {
        let base = env::temp_dir().join(format!("rem-t3-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        for sid in ["s1", "s2", "cli-only"] {
            store.upsert_session(sid, None, "claude-code", None, None, 1, None, false).unwrap();
        }
        store
            .upsert_session("kept", Some("from-handoff"), "codex", None, None, 1, None, false)
            .unwrap();

        // Missing file and foreign schema both fail open.
        assert_eq!(try_fill(&mut store, &base.join("absent.sqlite")).unwrap_or(0), 0);
        let foreign = base.join("other.sqlite");
        Connection::open(&foreign)
            .unwrap()
            .execute_batch("CREATE TABLE unrelated (x INTEGER)")
            .unwrap();
        assert_eq!(try_fill(&mut store, &foreign).unwrap_or(0), 0);

        // Synthetic T3 state: two sessions on one thread, a conflict for `kept`, pending, and invalid JSON.
        let state = base.join("statev2.sqlite");
        Connection::open(&state)
            .unwrap()
            .execute_batch(
                "CREATE TABLE orchestration_v2_projection_provider_threads (
                    provider_thread_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, payload_json TEXT NOT NULL);
                 INSERT INTO orchestration_v2_projection_provider_threads VALUES
                    ('p1', 'thread-a', '{\"nativeThreadRef\":{\"nativeId\":\"s1\"}}'),
                    ('p2', 'thread-a', '{\"nativeThreadRef\":{\"nativeId\":\"s2\"}}'),
                    ('p3', 'thread-t3', '{\"nativeThreadRef\":{\"nativeId\":\"kept\"}}'),
                    ('p4', 'thread-p', '{}'),
                    ('p5', 'thread-bad', 'not-json');",
            )
            .unwrap();

        assert_eq!(try_fill(&mut store, &state), Some(2));
        let tid = |sid: &str| -> Option<String> {
            store
                .conn()
                .query_row("SELECT thread_id FROM sessions WHERE session_id = ?1", [sid], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(tid("s1").as_deref(), Some("thread-a"));
        assert_eq!(tid("s2").as_deref(), Some("thread-a"));
        assert_eq!(tid("kept").as_deref(), Some("from-handoff"));
        assert_eq!(tid("cli-only"), None);

        // Idempotent second pass.
        assert_eq!(try_fill(&mut store, &state), Some(0));
        let _ = fs::remove_dir_all(&base);
    }
}
