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

use crate::db::{now_ms, open_foreign, Store};
use crate::sync::{file_mtime_and_len, ProjectMatcher};
use rusqlite::{params, Connection};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::path::{Path, PathBuf};

/// Use T3's (thread_id, created_at) index to read only the first valid user message per thread.
/// A user-initiated fork has no sender, so fall back to its parent.
const FIRST_SENDERS: &str = "
    SELECT t.thread_id,
           CASE WHEN m.rowid IS NOT NULL THEN
               COALESCE(NULLIF(json_extract(m.payload_json, '$.senderThreadId'), ''),
                        json_extract(t.payload_json, '$.lineage.parentThreadId'))
           END,
           COALESCE(NULLIF(json_extract(t.payload_json, '$.worktreePath'), ''), p.workspace_root)
    FROM orchestration_v2_projection_threads t
    LEFT JOIN orchestration_v2_projection_messages m ON m.rowid = (
        SELECT rowid FROM orchestration_v2_projection_messages
        WHERE thread_id = t.thread_id AND role = 'user' AND json_valid(payload_json)
        ORDER BY created_at LIMIT 1
    )
    LEFT JOIN projection_projects p ON p.project_id = t.project_id
    WHERE json_valid(t.payload_json)";

/// Sessions of adopted threads: their rem `session_id`s and the folders they ran in.
#[derive(Default)]
pub(crate) struct Adopted {
    pub ids: HashSet<String>,
    pub roots: BTreeSet<PathBuf>,
}

#[derive(PartialEq)]
pub(crate) struct SyncStamp {
    db: (i64, u64),
    wal: Option<(i64, u64)>,
    data_version: i64,
    writes: u64,
    roots: Vec<PathBuf>,
}

fn sync_stamp(conn: &Connection, path: &Path, roots: &[PathBuf]) -> Option<SyncStamp> {
    let db = file_mtime_and_len(path)?;
    let wal = file_mtime_and_len(Path::new(&format!("{}-wal", path.display())));
    // Same-tick writes can reuse the same WAL pages. Cache only settled snapshots.
    if now_ms() - db.0.max(wal.map_or(0, |w| w.0)) < 2_000 {
        return None;
    }
    // data_version covers other rem processes, total_changes covers this connection,
    // roots invalidates the stamp on filesystem-only worktree/ownership changes.
    let data_version = conn.query_row("PRAGMA data_version", [], |r| r.get(0)).ok()?;
    Some(SyncStamp {
        db,
        wal,
        data_version,
        writes: conn.total_changes(),
        roots: roots.to_vec(),
    })
}

/// Reconcile session IDs and return whether we adopted new threads outside this project.
pub(crate) fn fill_and_adopt(
    store: &mut Store,
    path: &Path,
    matcher: &mut ProjectMatcher<'_>,
) -> bool {
    let stamp = sync_stamp(store.conn(), path, &matcher.ctx().worktree_roots);
    if stamp.is_some() && stamp == store.last_t3_sync {
        return false;
    }
    store.last_t3_sync = None;
    let Some(t3) = open_foreign(path) else { return false };
    let filled = try_fill(store, &t3);
    let adopted = try_adopt(store, &t3, matcher);
    if filled.is_some() && adopted == Some(0) {
        // Keep the pre-scan external versions so a concurrent commit invalidates the next read.
        store.last_t3_sync = stamp.map(|s| SyncStamp { writes: store.conn().total_changes(), ..s });
    }
    adopted.unwrap_or(0) > 0
}

/// Resolve adopted threads to every provider session T3 has run for them.
pub(crate) fn adopted_sessions(store: &Store, path: &Path) -> Adopted {
    try_adopted_sessions(store, path).unwrap_or_default()
}

pub(crate) fn state_db_path(home: &Path) -> PathBuf {
    let base = env::var("T3CODE_HOME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| PathBuf::from(s.trim()))
        .unwrap_or_else(|| home.join(".t3"));
    base.join("userdata").join("statev2.sqlite")
}

/// A T3 thread can have several past sessions. Only its active provider identifies the caller.
pub(crate) fn active_session(path: &Path, thread: &str) -> Option<String> {
    open_foreign(path)?
        .query_row(
            "SELECT json_extract(p.payload_json, '$.nativeThreadRef.nativeId')
             FROM orchestration_v2_projection_threads t
             JOIN orchestration_v2_projection_provider_threads p
               ON p.provider_thread_id = t.active_provider_thread_id AND p.thread_id = t.thread_id
             WHERE t.thread_id = ?1 AND p.status = 'active'
               AND json_extract(p.payload_json, '$.nativeThreadRef.strength') = 'strong'",
            [thread],
            |r| r.get::<_, String>(0),
        )
        .ok()
        .filter(|id| !id.trim().is_empty())
}

/// Set each session's `thread_id` from T3's own session map. It beats the `Context handoff` block,
/// which forks and side chats replay from their parent.
fn try_fill(store: &mut Store, t3: &Connection) -> Option<usize> {
    let current: HashMap<String, Option<String>> = store
        .conn()
        .prepare_cached("SELECT session_id, thread_id FROM sessions WHERE machine_id IS NULL")
        .ok()?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .ok()?
        .flatten()
        .collect();
    if current.is_empty() {
        return Some(0);
    }

    // T3 knows only the native ID. Correct every local part of that transcript,
    // including a fork created to preserve a turn in a pre-v6 mixed session.
    let forks: HashMap<_, _> = current.keys().filter_map(|id| {
        let (native, suffix) = id.rsplit_once(":local:")?;
        (suffix.len() == 8 && suffix.bytes().all(|b| b.is_ascii_hexdigit()))
            .then_some((native, id))
    }).collect();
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
        .flat_map(|(n, t)| {
            let fork = forks.get(n.as_str()).map(|id| ((*id).clone(), t.clone()));
            std::iter::once((n, t)).chain(fork)
        })
        .filter(|(n, t)| {
            !t.is_empty() && current.get(n).is_some_and(|cur| cur.as_deref() != Some(t.as_str()))
        })
        .collect();
    write_pairs(store, "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1", &pairs)
}

fn try_adopt(
    store: &mut Store,
    t3: &Connection,
    matcher: &mut ProjectMatcher<'_>,
) -> Option<usize> {
    let ids = |sql| {
        store.conn().prepare_cached(sql).ok()?
            .query_map([], |r| r.get(0)).ok()?
            .collect::<rusqlite::Result<HashSet<String>>>().ok()
    };
    // Peer labels are searchable, but only local evidence authorizes reading another project.
    let mut ours = ids("SELECT DISTINCT thread_id FROM sessions WHERE machine_id IS NULL AND thread_id IS NOT NULL")?;
    let adopted = ids("SELECT thread_id FROM adopted_threads WHERE is_remote = 0")?;
    ours.extend(adopted.iter().cloned());
    if ours.is_empty() {
        return Some(0);
    }

    let mut candidates = Vec::new();
    let mut stmt = t3.prepare(FIRST_SENDERS).ok()?;
    let mut rows = stmt.query([]).ok()?;
    while let Some(row) = rows.next().ok()? {
        let text = |i: usize| row.get_ref(i).ok()?.as_str().ok();
        let thread = text(0)?;
        let sender = text(1).filter(|s| ours.contains(*s));
        if adopted.contains(thread) || (sender.is_none() && !ours.contains(thread)) {
            continue;
        }
        let Some(root) = text(2).filter(|s| !s.is_empty()) else { continue };
        if matcher.matches(root) {
            continue;
        }
        // A fork can name a foreign parent before T3 publishes its native ID. That fallback
        // cannot authorize importing the parent's other children. Check even message-less parents.
        ours.remove(thread);
        if let Some(sender) = sender {
            candidates.push((thread.to_string(), sender.to_string(), root.to_string()));
        }
    }
    // A parent can appear after its children in the projection.
    let new: Vec<_> = candidates.into_iter()
        .filter(|(_, sender, _)| ours.contains(sender))
        .map(|(thread, _, root)| (thread, root))
        .collect();
    write_pairs(
        store,
        "INSERT INTO adopted_threads (thread_id, origin_root) VALUES (?1, ?2)
         ON CONFLICT(thread_id) DO UPDATE SET origin_root = excluded.origin_root, is_remote = 0
         WHERE adopted_threads.is_remote = 1",
        &new,
    )
}

fn try_adopted_sessions(store: &Store, state_db: &Path) -> Option<Adopted> {
    let threads: Vec<(String, String)> = store
        .conn()
        .prepare_cached("SELECT thread_id, origin_root FROM adopted_threads WHERE is_remote = 0")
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
            changed += stmt.execute(params![a, b]).ok()?;
        }
    }
    tx.commit().ok()?;
    Some(changed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn active_session_follows_handoffs_and_ignores_uncertain_ids() {
        let path = env::temp_dir().join(format!("rem-t3-active-{}.db", now_ms()));
        assert_eq!(active_session(&path, "t"), None);
        let db = Connection::open(&path).unwrap();
        db.execute_batch(r#"
            PRAGMA journal_mode=WAL;
            CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, active_provider_thread_id TEXT);
            CREATE TABLE orchestration_v2_projection_provider_threads (
                provider_thread_id TEXT, thread_id TEXT, status TEXT, payload_json TEXT);
            INSERT INTO orchestration_v2_projection_threads VALUES ('t', 'a'), ('other', 'b');
            INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('a', 't', 'active', '{"nativeThreadRef":{"nativeId":"first","strength":"strong"}}'),
                ('b', 't', 'active', '{"nativeThreadRef":{"nativeId":"second","strength":"strong"}}');
        "#).unwrap();
        assert_eq!(active_session(&path, "t").as_deref(), Some("first"));
        assert_eq!(active_session(&path, "other"), None);
        db.execute_batch("UPDATE orchestration_v2_projection_threads SET active_provider_thread_id='b' WHERE thread_id='t'").unwrap();
        assert_eq!(active_session(&path, "t").as_deref(), Some("second"));
        db.execute_batch("UPDATE orchestration_v2_projection_provider_threads SET status='idle'")
            .unwrap();
        assert_eq!(active_session(&path, "t"), None);
        for payload in [
            "bad json",
            "{}",
            r#"{"nativeThreadRef":{"nativeId":"pending","strength":"weak"}}"#,
        ] {
            db.execute(
                "UPDATE orchestration_v2_projection_provider_threads SET status='active', payload_json=?1",
                [payload],
            ).unwrap();
            assert_eq!(active_session(&path, "t"), None);
        }
        drop(db);
        fs::remove_file(path).unwrap();
    }

    #[test]
    fn persistent_store_notices_wal_and_external_rem_commits() {
        let base = env::temp_dir().join(format!("rem-t3-wal-{}", now_ms()));
        fs::create_dir_all(&base).unwrap();
        let state = base.join("statev2.sqlite");
        let t3 = Connection::open(&state).unwrap();
        t3.execute_batch(r#"
            PRAGMA journal_mode=WAL;
            PRAGMA wal_autocheckpoint=0;
            CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
            CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
            CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
            CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
            INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('parent', '{"nativeThreadRef":{"nativeId":"s1"}}'), ('late', '{}');
        "#).unwrap();
        let db = base.join("rem.db");
        let mut store = Store::open(&db).unwrap();
        let other = Store::open(&db).unwrap();
        store.upsert_session("s1", None, "codex", None, None, 1, None, false).unwrap();

        // Simulate a coarse timestamp shared by both commits without sleeping in the test.
        let wal = state.with_extension("sqlite-wal");
        let settle = || {
            for path in [&state, &wal] {
                fs::File::open(path).unwrap().set_modified(std::time::UNIX_EPOCH).unwrap();
            }
        };
        settle();
        let ctx = crate::project::ProjectContext::resolve(Some(&base)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        assert!(!fill_and_adopt(&mut store, &state, &mut matcher));
        assert!(store.last_t3_sync.is_some());
        assert!(store.last_t3_sync == sync_stamp(store.conn(), &state, &ctx.worktree_roots));

        other.upsert_session("s1", Some("fallback"), "codex", None, None, 2, None, false).unwrap();
        other.upsert_session("s2", None, "codex", None, None, 2, None, false).unwrap();
        assert!(!fill_and_adopt(&mut store, &state, &mut matcher));
        let count = |store: &Store, id| store.list_sessions(None, None, Some(id), None, 10).unwrap().len();
        assert_eq!(count(&store, "parent"), 1);
        t3.execute_batch(r#"UPDATE orchestration_v2_projection_provider_threads
            SET payload_json = '{"nativeThreadRef":{"nativeId":"s2"}}' WHERE thread_id = 'late';"#).unwrap();
        settle();
        assert!(!fill_and_adopt(&mut store, &state, &mut matcher));
        assert_eq!(count(&store, "late"), 1);
        drop(t3);
        let _ = fs::remove_dir_all(&base);
    }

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
        // Imported first, then ingested locally under the same native ID.
        store.conn().execute("UPDATE sessions SET machine_id='peer', thread_id='peer-thread' WHERE session_id='s1'", []).unwrap();
        store.upsert_session("s1", None, "codex", None, None, 2, None, false).unwrap();
        assert_eq!(try_fill(&mut store, &t3), Some(1));
        let threads: (String, String) = store.conn().query_row(
            "SELECT p.thread_id, l.thread_id FROM sessions p, sessions l
             WHERE p.session_id = 's1' AND l.session_id GLOB 's1:local:*'",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        ).unwrap();
        assert_eq!(threads, ("peer-thread".into(), "thread-a".into()));
        // A pre-v6 mixed session can own both the native ID and a local fork.
        store.conn().execute_batch(
            "UPDATE sessions SET thread_id = 'inherited' WHERE session_id = 's2';
             INSERT INTO events(session_id, seq, ts, role, content, is_remote)
             VALUES ('s2', 0, 1, 'user', 'peer', 1);",
        ).unwrap();
        store.append_event("s2", Some(0), 2, "user", None, "local", None).unwrap();
        assert_eq!(try_fill(&mut store, &t3), Some(2));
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
        // A new local fork still carries its foreign parent's ID until T3 maps its native ID.
        store
            .upsert_session("pending", Some("other"), "codex", None, None, 1, None, false)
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
                    ('other', 'scratch', '{{}}'),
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
        let ctx = crate::project::ProjectContext::resolve(Some(&proj)).unwrap();
        let mut matcher = ProjectMatcher::new(&ctx);
        // Synced labels alone do not authorize local reads. A local sender can
        // independently establish the link to 'launched', but not 'typed'.
        store.conn().execute_batch(
            "INSERT INTO adopted_threads (thread_id, origin_root, is_remote)
             VALUES ('launched', '/peer/blog', 1), ('typed', '/peer/private', 1)"
        ).unwrap();
        assert!(try_adopted_sessions(&store, &state).is_none());
        assert_eq!(try_adopt(&mut store, &t3, &mut matcher), Some(2));
        assert_eq!(try_adopt(&mut store, &t3, &mut matcher), Some(1));
        assert_eq!(try_adopt(&mut store, &t3, &mut matcher), Some(0));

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

    #[test]
    fn nested_repo_adopts_only_with_lineage_and_root_change_invalidates_stamp() {
        let base = env::temp_dir().join(format!("rem-t3-nested-{}", now_ms()));
        let proj = base.join("proj");
        let nested = proj.join("sub");
        let wt2 = base.join("wt2");
        fs::create_dir_all(proj.join(".git")).unwrap();
        fs::write(proj.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(nested.join(".git")).unwrap();
        fs::write(nested.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(&wt2).unwrap();

        let nested_str = fs::canonicalize(&nested).unwrap().to_string_lossy().to_string();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store
            .upsert_session("s-parent", Some("parent"), "codex", None, None, 1, None, false)
            .unwrap();

        let state = base.join("statev2.sqlite");
        Connection::open(&state)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
                 CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
                 INSERT INTO projection_projects VALUES ('sub', '{nested_str}');
                 INSERT INTO orchestration_v2_projection_threads VALUES
                    ('from-us', 'sub', '{{}}'),
                    ('unrelated', 'sub', '{{}}');
                 INSERT INTO orchestration_v2_projection_messages VALUES
                    ('from-us', 'user', '1', '{{\"senderThreadId\":\"parent\"}}'),
                    ('unrelated', 'user', '1', '{{}}');
                 INSERT INTO orchestration_v2_projection_provider_threads VALUES
                    ('from-us', '{{\"nativeThreadRef\":{{\"nativeId\":\"sub-1\"}}}}'),
                    ('unrelated', '{{\"nativeThreadRef\":{{\"nativeId\":\"sub-2\"}}}}');"
            ))
            .unwrap();
        fs::File::open(&state)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH)
            .unwrap();

        let mut ctx = crate::project::ProjectContext::resolve(Some(&proj)).unwrap();
        // First pass adopts `from-us` (nested repo is foreign, not local!) and ignores `unrelated`.
        {
            let mut matcher = ProjectMatcher::new(&ctx);
            assert!(fill_and_adopt(&mut store, &state, &mut matcher));
        }
        let adopted = try_adopted_sessions(&store, &state).unwrap();
        assert_eq!(adopted.ids, HashSet::from(["sub-1".to_string()]));

        // Second pass settles stamp.
        {
            let mut matcher = ProjectMatcher::new(&ctx);
            assert!(!fill_and_adopt(&mut store, &state, &mut matcher));
        }
        assert!(store.last_t3_sync.is_some());
        let old_stamp = sync_stamp(store.conn(), &state, &ctx.worktree_roots);
        assert!(store.last_t3_sync == old_stamp);

        // Changing verified roots invalidates the cached stamp even when DB/WAL did not change.
        ctx.worktree_roots.push(fs::canonicalize(&wt2).unwrap());
        let new_stamp = sync_stamp(store.conn(), &state, &ctx.worktree_roots);
        assert!(store.last_t3_sync != new_stamp);

        let _ = fs::remove_dir_all(&base);
    }
}
