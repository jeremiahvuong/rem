//! Read-only lookups in T3 Code's local state db (`<T3CODE_HOME or ~/.t3>/userdata/statev2.sqlite`).
//!
//! - Maps provider session ids (`nativeThreadRef.nativeId`, which equal rem `session_id`s) to T3
//!   `thread_id` for sessions without a `Context handoff` block (first session, `freshContext`).
//! - Adopts threads in other folders that this project launched or first messaged
//!   (`senderThreadId` on their first user message), so their sessions are ingested here too.
//!
//! Private schema: every failure is silent and leaves rem unchanged.

use crate::db::{open_foreign, Store};
use crate::sync::path_matches_project_cached;
use rusqlite::params;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::path::{Path, PathBuf};

/// Each thread's first user message, its sender, and the folder the thread runs in.
const FIRST_SENDERS: &str = "
    SELECT m.thread_id, json_extract(m.payload_json, '$.senderThreadId'),
           COALESCE(json_extract(t.payload_json, '$.worktreePath'), p.workspace_root),
           MIN(m.created_at)
    FROM orchestration_v2_projection_messages m
    JOIN orchestration_v2_projection_threads t ON t.thread_id = m.thread_id
    JOIN projection_projects p ON p.project_id = t.project_id
    WHERE m.role = 'user'
    GROUP BY m.thread_id";

/// Sessions of adopted threads: their rem `session_id`s and the folders they ran in.
#[derive(Default)]
pub(crate) struct Adopted {
    pub ids: HashSet<String>,
    pub roots: BTreeSet<PathBuf>,
}

/// Fill missing `sessions.thread_id` values from T3's state db. Never overwrites existing ids.
pub(crate) fn fill_thread_ids(store: &mut Store, home: &Path) {
    let _ = try_fill(store, &state_db_path(home));
}

/// Adopt threads outside `known_roots` whose first user message came from one of this project's
/// (or an already adopted) threads. Returns whether anything new was adopted.
pub(crate) fn adopt_threads(store: &mut Store, home: &Path, known_roots: &[PathBuf]) -> bool {
    try_adopt(store, &state_db_path(home), known_roots).unwrap_or(0) > 0
}

/// Resolve adopted threads to every provider session T3 has run for them.
pub(crate) fn adopted_sessions(store: &Store, home: &Path) -> Adopted {
    try_adopted_sessions(store, &state_db_path(home)).unwrap_or_default()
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
    write_pairs(
        store,
        "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1 AND thread_id IS NULL",
        &pairs,
    )
}

fn try_adopt(store: &mut Store, state_db: &Path, known_roots: &[PathBuf]) -> Option<usize> {
    let ours: HashSet<String> = store
        .conn()
        .prepare_cached(
            "SELECT thread_id FROM sessions WHERE thread_id IS NOT NULL
             UNION SELECT thread_id FROM adopted_threads",
        )
        .ok()?
        .query_map([], |r| r.get(0))
        .ok()?
        .flatten()
        .collect();
    if ours.is_empty() {
        return Some(0);
    }

    let mut cache = HashMap::new();
    let new: Vec<(String, String)> = open_foreign(state_db)?
        .prepare(FIRST_SENDERS)
        .ok()?
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
        })
        .ok()?
        .flatten()
        .filter(|(thread, sender, root)| {
            ours.contains(sender)
                && !ours.contains(thread)
                && !path_matches_project_cached(root, known_roots, &mut cache)
        })
        .map(|(thread, _, root)| (thread, root))
        .collect();
    write_pairs(
        store,
        "INSERT OR IGNORE INTO adopted_threads (thread_id, origin_root) VALUES (?1, ?2)",
        &new,
    )
}

fn try_adopted_sessions(store: &Store, state_db: &Path) -> Option<Adopted> {
    let threads: Vec<(String, String)> = store
        .conn()
        .prepare_cached("SELECT thread_id, origin_root FROM adopted_threads")
        .ok()?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .ok()?
        .flatten()
        .collect();
    if threads.is_empty() {
        return None;
    }

    let conn = open_foreign(state_db)?;
    let mut stmt = conn
        .prepare(
            "SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId')
             FROM orchestration_v2_projection_provider_threads
             WHERE thread_id = ?1 AND json_valid(payload_json)",
        )
        .ok()?;
    let mut adopted = Adopted::default();
    for (thread, root) in threads {
        if let Ok(ids) = stmt.query_map([&thread], |r| r.get::<_, String>(0)) {
            adopted.ids.extend(ids.flatten());
        }
        adopted.roots.insert(PathBuf::from(root));
    }
    Some(adopted)
}

/// Run a two-parameter write for each pair in one transaction; returns rows changed.
fn write_pairs(store: &mut Store, sql: &str, pairs: &[(String, String)]) -> Option<usize> {
    if pairs.is_empty() {
        return Some(0);
    }
    let tx = store.conn_mut().transaction().ok()?;
    let mut changed = 0;
    {
        let mut stmt = tx.prepare_cached(sql).ok()?;
        for (a, b) in pairs {
            changed += stmt.execute(params![a, b]).unwrap_or(0);
        }
    }
    tx.commit().ok()?;
    Some(changed)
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

    #[test]
    fn adopts_only_threads_this_project_started_elsewhere() {
        let base = env::temp_dir().join(format!("rem-t3-adopt-{}", now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj).unwrap().to_string_lossy().to_string();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store
            .upsert_session("s-parent", Some("parent"), "claude-code", None, None, 1, None, false)
            .unwrap();

        // Threads elsewhere: started by us (adopt), typed by the user then messaged by us, started
        // by someone else, and one of ours that runs inside this project.
        let state = base.join("statev2.sqlite");
        Connection::open(&state)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
                 CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
                 INSERT INTO projection_projects VALUES ('blog', '/elsewhere/blog'), ('proj', '{proj_str}');
                 INSERT INTO orchestration_v2_projection_threads VALUES
                    ('launched', 'blog', '{{}}'), ('typed', 'blog', '{{}}'),
                    ('foreign', 'blog', '{{}}'), ('local', 'proj', '{{}}');
                 INSERT INTO orchestration_v2_projection_messages VALUES
                    ('launched', 'user', '1', '{{\"senderThreadId\":\"parent\"}}'),
                    ('typed', 'user', '1', '{{}}'),
                    ('typed', 'user', '2', '{{\"senderThreadId\":\"parent\"}}'),
                    ('foreign', 'user', '1', '{{\"senderThreadId\":\"other\"}}'),
                    ('local', 'user', '1', '{{\"senderThreadId\":\"parent\"}}');
                 INSERT INTO orchestration_v2_projection_provider_threads VALUES
                    ('launched', '{{\"nativeThreadRef\":{{\"nativeId\":\"claude-1\"}}}}'),
                    ('launched', '{{\"nativeThreadRef\":{{\"nativeId\":\"fresh-2\"}}}}'),
                    ('typed', '{{\"nativeThreadRef\":{{\"nativeId\":\"typed-1\"}}}}');"
            ))
            .unwrap();

        let roots = vec![PathBuf::from(&proj_str)];
        assert_eq!(try_adopt(&mut store, &state, &roots), Some(1));
        assert_eq!(try_adopt(&mut store, &state, &roots), Some(0));

        let adopted = try_adopted_sessions(&store, &state).unwrap();
        assert_eq!(adopted.ids, HashSet::from(["claude-1".to_string(), "fresh-2".to_string()]));
        assert_eq!(adopted.roots, BTreeSet::from([PathBuf::from("/elsewhere/blog")]));
        let _ = fs::remove_dir_all(&base);
    }
}
