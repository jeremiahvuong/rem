//! Read-only lookups in T3 Code's local state db (`<T3CODE_HOME or ~/.t3>/userdata/statev2.sqlite`).
//!
//! T3 records, for every provider session it runs, which T3 thread it belongs to:
//! `orchestration_v2_projection_provider_threads.payload_json.nativeThreadRef.nativeId` is the
//! provider's own session id (Claude `sessionId`, Codex `session_meta.id`, Antigravity conversation
//! id), which is exactly the `session_id` rem stores for top-level sessions. This catches sessions
//! that carry no `Context handoff` block, such as the first session of a thread or a `freshContext`
//! restart. The schema is private to T3, so every failure here is silent and leaves rem unchanged.

use crate::db::{open_foreign, Store};
use std::collections::HashMap;
use std::env;
use std::path::{Path, PathBuf};

pub(crate) fn state_db_path(home: &Path) -> PathBuf {
    let base = env::var("T3CODE_HOME")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".t3"));
    base.join("userdata").join("statev2.sqlite")
}

/// Set `thread_id` on sessions that have none, using T3's provider-session map.
/// Returns how many sessions were updated.
pub(crate) fn fill_thread_ids(store: &mut Store, state_db: &Path) -> usize {
    let missing = store.session_ids_without_thread();
    if missing.is_empty() || !state_db.is_file() {
        return 0;
    }
    let Some(by_native) = native_thread_map(state_db) else {
        return 0;
    };
    let pairs: Vec<(String, String)> = missing
        .into_iter()
        .filter_map(|sid| by_native.get(&sid).map(|tid| (sid, tid.clone())))
        .collect();
    store.fill_thread_ids(&pairs).unwrap_or(0)
}

fn native_thread_map(state_db: &Path) -> Option<HashMap<String, String>> {
    let conn = open_foreign(state_db)?;
    let mut stmt = conn
        .prepare(
            "SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId'), thread_id
             FROM orchestration_v2_projection_provider_threads
             WHERE json_valid(payload_json)",
        )
        .ok()?;
    let rows = stmt
        .query_map([], |r| {
            Ok((r.get::<_, Option<String>>(0)?, r.get::<_, Option<String>>(1)?))
        })
        .ok()?;
    let mut map = HashMap::new();
    for (native, thread) in rows.flatten() {
        if let (Some(n), Some(t)) = (native, thread) {
            if !n.is_empty() && !t.is_empty() {
                map.insert(n, t);
            }
        }
    }
    Some(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::now_ms;
    use rusqlite::Connection;
    use std::fs;

    fn t3_state(path: &Path, rows: &[(&str, &str)]) {
        let c = Connection::open(path).unwrap();
        c.execute_batch(
            "CREATE TABLE orchestration_v2_projection_provider_threads (
                provider_thread_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, payload_json TEXT NOT NULL)",
        )
        .unwrap();
        for (i, (native, thread)) in rows.iter().enumerate() {
            let payload = format!(r#"{{"nativeThreadRef":{{"nativeId":"{native}","strength":"strong"}}}}"#);
            c.execute(
                "INSERT INTO orchestration_v2_projection_provider_threads VALUES (?1, ?2, ?3)",
                rusqlite::params![format!("pt{i}"), thread, payload],
            )
            .unwrap();
        }
        // A provider thread that has not started yet has no native id.
        c.execute(
            "INSERT INTO orchestration_v2_projection_provider_threads VALUES ('pending', 't-pending', '{}')",
            [],
        )
        .unwrap();
    }

    #[test]
    fn fills_missing_thread_ids_without_overwriting() {
        let base = env::temp_dir().join(format!("rem-t3-fill-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let state = base.join("statev2.sqlite");
        t3_state(
            &state,
            &[("claude-1", "thread-a"), ("fresh-2", "thread-a"), ("codex-3", "thread-b")],
        );

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        for sid in ["claude-1", "fresh-2", "codex-3", "cli-only"] {
            store.upsert_session(sid, None, "claude", None, None, 1, None, false).unwrap();
        }
        store
            .upsert_session("handoff-4", Some("thread-from-handoff"), "codex", None, None, 1, None, false)
            .unwrap();

        assert_eq!(fill_thread_ids(&mut store, &state), 3);
        let tid = |sid: &str| -> Option<String> {
            store
                .conn()
                .query_row("SELECT thread_id FROM sessions WHERE session_id = ?1", [sid], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(tid("claude-1").as_deref(), Some("thread-a"));
        assert_eq!(tid("fresh-2").as_deref(), Some("thread-a"));
        assert_eq!(tid("codex-3").as_deref(), Some("thread-b"));
        assert_eq!(tid("cli-only"), None);
        assert_eq!(tid("handoff-4").as_deref(), Some("thread-from-handoff"));

        // Nothing left to fill: a second pass is a no-op.
        assert_eq!(fill_thread_ids(&mut store, &state), 0);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn missing_or_foreign_schema_is_ignored() {
        let base = env::temp_dir().join(format!("rem-t3-schema-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store.upsert_session("s1", None, "claude", None, None, 1, None, false).unwrap();

        assert_eq!(fill_thread_ids(&mut store, &base.join("absent.sqlite")), 0);

        let other = base.join("other.sqlite");
        Connection::open(&other)
            .unwrap()
            .execute_batch("CREATE TABLE unrelated (x INTEGER)")
            .unwrap();
        assert_eq!(fill_thread_ids(&mut store, &other), 0);
        let _ = fs::remove_dir_all(&base);
    }
}
