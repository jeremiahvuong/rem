//! Read-only lookups in T3 Code's local state db (`<T3CODE_HOME or ~/.t3>/userdata/statev2.sqlite`).
//!
//! - Maps provider session ids (`nativeThreadRef.nativeId`, which equal rem `session_id`s) to T3
//!   `thread_id`. This covers sessions with no `Context handoff` block (first session,
//!   `freshContext`) and overrides forks and side chats, whose replayed handoff names their parent.
//! - Adopts threads in other folders that this project launched, first messaged
//!   (`senderThreadId` on their first user message), or forked (side chats included), so their
//!   sessions are ingested here too.
//!
//! Private schema: every failure is silent and leaves rem unchanged.

use crate::db::{open_foreign, Store};
use crate::sync::path_matches_project_cached;
use rusqlite::{params, Connection};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::path::{Path, PathBuf};

/// Each thread's origin (its first user message's sender, else its fork/side-chat parent) and the
/// folder the thread runs in.
const FIRST_SENDERS: &str = "
    SELECT m.thread_id, COALESCE(json_extract(m.payload_json, '$.senderThreadId'),
                                 json_extract(t.payload_json, '$.lineage.parentThreadId')),
           COALESCE(NULLIF(json_extract(t.payload_json, '$.worktreePath'), ''), p.workspace_root),
           MIN(m.created_at)
    FROM orchestration_v2_projection_messages m
    JOIN orchestration_v2_projection_threads t ON t.thread_id = m.thread_id
    LEFT JOIN projection_projects p ON p.project_id = t.project_id
    WHERE m.role = 'user' AND json_valid(m.payload_json) AND json_valid(t.payload_json)
    GROUP BY m.thread_id";

/// Sessions of adopted threads: their rem `session_id`s and the folders they ran in.
#[derive(Default)]
pub(crate) struct Adopted {
    pub ids: HashSet<String>,
    pub roots: BTreeSet<PathBuf>,
}

/// Fill missing `sessions.thread_id` values and adopt threads outside `known_roots` whose first
/// user message came from this project (or an already adopted thread). Returns whether anything
/// new was adopted.
pub(crate) fn fill_and_adopt(store: &mut Store, home: &Path, known_roots: &[PathBuf]) -> bool {
    let Some(t3) = open_foreign(&state_db_path(home)) else {
        return false;
    };
    let _ = try_fill(store, &t3);
    try_adopt(store, &t3, known_roots).unwrap_or(0) > 0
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

/// Set each session's `thread_id` from T3's own session map. It beats the `Context handoff` block,
/// which forks and side chats replay from their parent.
fn try_fill(store: &mut Store, t3: &Connection) -> Option<usize> {
    let current: HashMap<String, Option<String>> = store
        .conn()
        .prepare_cached("SELECT session_id, thread_id FROM sessions")
        .ok()?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .ok()?
        .flatten()
        .collect();
    if current.is_empty() {
        return Some(0);
    }

    let pairs: Vec<(String, String)> = t3
        .prepare(
            "SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId'), thread_id
             FROM orchestration_v2_projection_provider_threads
             WHERE json_valid(payload_json)",
        )
        .ok()?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .ok()?
        .flatten()
        .filter(|(n, t)| {
            !t.is_empty() && current.get(n).is_some_and(|cur| cur.as_deref() != Some(t.as_str()))
        })
        .collect();
    write_pairs(store, "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1", &pairs)
}

fn try_adopt(store: &mut Store, t3: &Connection, known_roots: &[PathBuf]) -> Option<usize> {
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
    let new: Vec<(String, String)> = t3
        .prepare(FIRST_SENDERS)
        .ok()?
        .query_map([], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
        })
        .ok()?
        .flatten()
        .filter(|(thread, sender, root)| {
            !root.is_empty()
                && ours.contains(sender)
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
            adopted.ids.extend(ids.flatten().filter(|id| !id.is_empty()));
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
    use std::fs;

    #[test]
    fn fills_missing_thread_ids_and_fails_open() {
        let base = env::temp_dir().join(format!("rem-t3-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        for sid in ["s1", "s2", "cli-only"] {
            store.upsert_session(sid, None, "claude-code", None, None, 1, None, false).unwrap();
        }
        // A side chat ingested under its parent because it replays the parent's handoff.
        store
            .upsert_session("side", Some("from-handoff"), "codex", None, None, 1, None, false)
            .unwrap();

        // Missing file and foreign schema both fail open.
        assert!(open_foreign(&base.join("absent.sqlite")).is_none());
        let foreign = base.join("other.sqlite");
        Connection::open(&foreign)
            .unwrap()
            .execute_batch("CREATE TABLE unrelated (x INTEGER)")
            .unwrap();
        let foreign_conn = open_foreign(&foreign).unwrap();
        assert_eq!(try_fill(&mut store, &foreign_conn), None);

        // Synthetic T3 state: two sessions on one thread, T3 overriding `side`, pending, invalid JSON.
        let state = base.join("statev2.sqlite");
        Connection::open(&state)
            .unwrap()
            .execute_batch(
                "CREATE TABLE orchestration_v2_projection_provider_threads (
                    provider_thread_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, payload_json TEXT NOT NULL);
                 INSERT INTO orchestration_v2_projection_provider_threads VALUES
                    ('p1', 'thread-a', '{\"nativeThreadRef\":{\"nativeId\":\"s1\"}}'),
                    ('p2', 'thread-a', '{\"nativeThreadRef\":{\"nativeId\":\"s2\"}}'),
                    ('p3', 'thread-side', '{\"nativeThreadRef\":{\"nativeId\":\"side\"}}'),
                    ('p4', 'thread-p', '{}'),
                    ('p5', 'thread-bad', 'not-json');",
            )
            .unwrap();

        let t3 = open_foreign(&state).unwrap();
        assert_eq!(try_fill(&mut store, &t3), Some(3));
        let tid = |sid: &str| -> Option<String> {
            store
                .conn()
                .query_row("SELECT thread_id FROM sessions WHERE session_id = ?1", [sid], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(tid("s1").as_deref(), Some("thread-a"));
        assert_eq!(tid("s2").as_deref(), Some("thread-a"));
        assert_eq!(tid("side").as_deref(), Some("thread-side"));
        assert_eq!(tid("cli-only"), None);

        // Idempotent second pass.
        assert_eq!(try_fill(&mut store, &t3), Some(0));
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

        // Threads elsewhere: started by us (adopt), chained from `launched` (adopt on pass 2),
        // typed by the user then messaged by us, started by someone else, one inside our repo, and a
        // side chat forked from `parent` whose first message has no sender.
        let state = base.join("statev2.sqlite");
        Connection::open(&state)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
                 CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
                 INSERT INTO projection_projects VALUES
                    ('blog', '/elsewhere/blog'), ('proj', '{proj_str}'), ('scratch', '/elsewhere/scratch');
                 INSERT INTO orchestration_v2_projection_threads VALUES
                    ('launched', 'blog', '{{}}'), ('grandchild', 'blog', '{{\"worktreePath\":\"/elsewhere/blog-wt\"}}'),
                    ('typed', 'blog', '{{}}'), ('foreign', 'blog', '{{}}'), ('local', 'proj', '{{}}'),
                    ('side', 'scratch', '{{\"lineage\":{{\"parentThreadId\":\"parent\",\"sideChat\":true}}}}');
                 INSERT INTO orchestration_v2_projection_messages VALUES
                    ('launched', 'user', '1', '{{\"senderThreadId\":\"parent\"}}'),
                    ('grandchild', 'user', '1', '{{\"senderThreadId\":\"launched\"}}'),
                    ('typed', 'user', '1', '{{}}'),
                    ('typed', 'user', '2', '{{\"senderThreadId\":\"parent\"}}'),
                    ('foreign', 'user', '1', '{{\"senderThreadId\":\"other\"}}'),
                    ('local', 'user', '1', '{{\"senderThreadId\":\"parent\"}}'),
                    ('side', 'user', '1', '{{}}');
                 INSERT INTO orchestration_v2_projection_provider_threads VALUES
                    ('launched', '{{\"nativeThreadRef\":{{\"nativeId\":\"claude-1\"}}}}'),
                    ('launched', '{{\"nativeThreadRef\":{{\"nativeId\":\"fresh-2\"}}}}'),
                    ('grandchild', '{{\"nativeThreadRef\":{{\"nativeId\":\"chain-3\"}}}}'),
                    ('typed', '{{\"nativeThreadRef\":{{\"nativeId\":\"typed-1\"}}}}'),
                    ('side', '{{\"nativeThreadRef\":{{\"nativeId\":\"side-1\"}}}}');"
            ))
            .unwrap();

        let t3 = open_foreign(&state).unwrap();
        let roots = vec![PathBuf::from(&proj_str)];
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(2));
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(1));
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(0));

        let adopted = try_adopted_sessions(&store, &state).unwrap();
        assert_eq!(
            adopted.ids,
            HashSet::from(["claude-1", "fresh-2", "chain-3", "side-1"].map(String::from))
        );
        assert_eq!(
            adopted.roots,
            BTreeSet::from(["/elsewhere/blog", "/elsewhere/blog-wt", "/elsewhere/scratch"].map(PathBuf::from))
        );
        let _ = fs::remove_dir_all(&base);
    }
}
