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
use crate::sync::{file_mtime_and_len, path_matches_project_cached};
use rusqlite::{params, Connection};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::path::{Path, PathBuf};

/// Use T3's (thread_id, created_at) index to read only the actual first user message per thread.
/// An invalid first message supplies no adoption edge; a valid user-initiated fork has no sender
/// and falls back to its parent.
const FIRST_SENDERS: &str = "
    SELECT t.thread_id,
           CASE WHEN m.rowid IS NOT NULL AND json_valid(m.payload_json) THEN
               COALESCE(
                   CASE WHEN json_type(m.payload_json, '$.senderThreadId') = 'text'
                        THEN NULLIF(trim(json_extract(m.payload_json, '$.senderThreadId')), '') END,
                   CASE WHEN json_type(t.payload_json, '$.lineage.parentThreadId') = 'text'
                        THEN NULLIF(trim(json_extract(t.payload_json, '$.lineage.parentThreadId')), '') END
               )
           END,
           COALESCE(
               CASE WHEN json_type(t.payload_json, '$.worktreePath') = 'text'
                    THEN NULLIF(trim(json_extract(t.payload_json, '$.worktreePath')), '') END,
               CASE WHEN typeof(p.workspace_root) = 'text'
                    THEN NULLIF(trim(p.workspace_root), '') END
           )
    FROM orchestration_v2_projection_threads t
    LEFT JOIN orchestration_v2_projection_messages m ON m.rowid = (
        SELECT rowid FROM orchestration_v2_projection_messages
        WHERE thread_id = t.thread_id AND role = 'user'
        ORDER BY created_at, rowid LIMIT 1
    )
    LEFT JOIN projection_projects p ON p.project_id = t.project_id
    WHERE json_valid(t.payload_json)";

/// Shared deterministic provider-ownership map (`nativeId -> unique thread_id`).
/// Accepts explicit strong refs and legacy refs with omitted strength; excludes weak, unknown,
/// malformed, null-strength, and multi-owner conflicts.
const PROVIDER_OWNERS: &str = "
    WITH refs AS (
        SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId') AS n,
               thread_id AS t
        FROM orchestration_v2_projection_provider_threads
        WHERE json_valid(payload_json)
          AND typeof(thread_id) = 'text'
          AND trim(thread_id) <> ''
          AND json_type(payload_json, '$.nativeThreadRef.nativeId') = 'text'
          AND (
              json_type(payload_json, '$.nativeThreadRef.strength') IS NULL
              OR json_extract(payload_json, '$.nativeThreadRef.strength') = 'strong'
          )
    )
    SELECT n, min(t)
    FROM refs
    WHERE trim(n) <> ''
    GROUP BY n
    HAVING count(DISTINCT t) = 1";

/// Sessions of adopted threads: their rem `session_id`s and the folders they ran in.
#[derive(Clone, Default)]
pub(crate) struct Adopted {
    pub ids: HashSet<String>,
    pub roots: BTreeSet<PathBuf>,
}

type T3FileSig = ((i64, u64), Option<(i64, u64)>);

pub(crate) struct ResolvedOwners {
    sig: T3FileSig,
    map: HashMap<String, String>,
}

#[derive(PartialEq)]
pub(crate) struct SyncStamp {
    db: (i64, u64),
    wal: Option<(i64, u64)>,
    data_version: i64,
    writes: u64,
    roots: Vec<PathBuf>,
}

pub(crate) struct T3Cache {
    pub(crate) stamp: SyncStamp,
    pub(crate) adopted: Adopted,
}

fn t3_file_sig(path: &Path) -> Option<T3FileSig> {
    let db = file_mtime_and_len(path)?;
    let wal = file_mtime_and_len(Path::new(&format!("{}-wal", path.display())));
    Some((db, wal))
}

fn sync_stamp(conn: &Connection, path: &Path, known_roots: &[PathBuf]) -> Option<SyncStamp> {
    let (db, wal) = t3_file_sig(path)?;
    // Same-tick writes can reuse the same WAL pages. Cache only settled snapshots.
    if now_ms() - db.0.max(wal.map_or(0, |w| w.0)) < 2_000 {
        return None;
    }
    // data_version covers other rem processes, total_changes covers this connection.
    let data_version = conn.query_row("PRAGMA data_version", [], |r| r.get(0)).ok()?;
    Some(SyncStamp {
        db,
        wal,
        data_version,
        writes: conn.total_changes(),
        roots: known_roots.to_vec(),
    })
}

/// Resolve adopted sessions once per sync pass, hitting the settled cache on warm no-op syncs
/// and returning resolved provider ownership for reuse in `fill_and_adopt_with_owners`.
pub(crate) fn adopted_sessions_for_sync(
    store: &mut Store,
    path: &Path,
    known_roots: &[PathBuf],
) -> (Adopted, Option<ResolvedOwners>, bool) {
    let stamp = sync_stamp(store.conn(), path, known_roots);
    if let (Some(stamp), Some(cache)) = (&stamp, &store.last_t3_sync) {
        if cache.stamp == *stamp {
            return (cache.adopted.clone(), None, false);
        }
    }
    let Some(threads) = load_adopted_threads(store) else {
        store.last_t3_sync = None;
        return (Adopted::default(), None, false);
    };
    if threads.is_empty() {
        return (Adopted::default(), None, false);
    }
    let Some(sig) = t3_file_sig(path) else {
        store.last_t3_sync = None;
        return (Adopted::default(), None, false);
    };
    let Some(t3) = open_foreign(path) else {
        store.last_t3_sync = None;
        return (Adopted::default(), None, false);
    };
    let Some(owners) = resolve_provider_owners(&t3) else {
        store.last_t3_sync = None;
        return (Adopted::default(), None, false);
    };
    let adopted = adopted_from_threads(&threads, &owners);
    let newly_visible = has_unseen_adopted_session(store, &adopted.ids);
    store.seen_adopted_ids.extend(adopted.ids.iter().cloned());
    (adopted, Some(ResolvedOwners { sig, map: owners }), newly_visible)
}

/// Reconcile session IDs and return whether we adopted new threads outside `known_roots`.
#[cfg(test)]
pub(crate) fn fill_and_adopt(store: &mut Store, path: &Path, known_roots: &[PathBuf]) -> bool {
    fill_and_adopt_with_owners(store, path, known_roots, None)
}

pub(crate) fn fill_and_adopt_with_owners(
    store: &mut Store,
    path: &Path,
    known_roots: &[PathBuf],
    cached_owners: Option<ResolvedOwners>,
) -> bool {
    let stamp = sync_stamp(store.conn(), path, known_roots);
    if let (Some(stamp), Some(cache)) = (&stamp, &store.last_t3_sync) {
        if cache.stamp == *stamp {
            return false;
        }
    }
    store.last_t3_sync = None;
    let Some(sig) = t3_file_sig(path) else { return false };
    let Some(t3) = open_foreign(path) else { return false };
    let owners = match cached_owners {
        Some(o) if o.sig == sig => o.map,
        _ => match resolve_provider_owners(&t3) {
            Some(map) => map,
            None => return false,
        },
    };
    let Some(_) = try_fill_with_owners(store, &owners) else { return false };
    let Some(adopted_count) = try_adopt(store, &t3, known_roots) else { return false };
    if adopted_count == 0 {
        if let Some(s) = stamp {
            if let Some(threads) = load_adopted_threads(store) {
                let adopted = adopted_from_threads(&threads, &owners);
                // Keep the pre-scan external versions so a concurrent commit invalidates the next read.
                store.last_t3_sync = Some(T3Cache {
                    stamp: SyncStamp { writes: store.conn().total_changes(), ..s },
                    adopted,
                });
            }
        }
        return false;
    }
    true
}

pub(crate) fn userdata(home: &Path) -> PathBuf {
    let base = env::var("T3CODE_HOME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| PathBuf::from(s.trim()))
        .unwrap_or_else(|| home.join(".t3"));
    base.join("userdata")
}

pub(crate) fn state_db_path(home: &Path) -> PathBuf {
    userdata(home).join("statev2.sqlite")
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

fn resolve_provider_owners(t3: &Connection) -> Option<HashMap<String, String>> {
    t3.prepare(PROVIDER_OWNERS)
        .ok()?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .ok()?
        .collect::<rusqlite::Result<HashMap<_, _>>>()
        .ok()
}

fn load_adopted_threads(store: &Store) -> Option<Vec<(String, String)>> {
    store
        .conn()
        .prepare_cached("SELECT thread_id, origin_root FROM adopted_threads")
        .ok()?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .ok()?
        .collect::<rusqlite::Result<Vec<_>>>()
        .ok()
}

fn adopted_from_threads(
    threads: &[(String, String)],
    owners: &HashMap<String, String>,
) -> Adopted {
    let mut adopted = Adopted::default();
    let mut thread_set = HashSet::with_capacity(threads.len());
    for (thread, root) in threads {
        thread_set.insert(thread.as_str());
        adopted.roots.insert(PathBuf::from(root));
    }
    for (native_id, thread_id) in owners {
        if thread_set.contains(thread_id.as_str()) {
            adopted.ids.insert(native_id.clone());
        }
    }
    adopted
}

fn has_unseen_adopted_session(store: &Store, ids: &HashSet<String>) -> bool {
    let Ok(mut stmt) = store
        .conn()
        .prepare_cached("SELECT 1 FROM sessions WHERE session_id = ?1 LIMIT 1")
    else {
        return false;
    };
    ids.iter().any(|id| {
        !store.seen_adopted_ids.contains(id)
            && matches!(stmt.query_row([id], |_| Ok(())), Err(rusqlite::Error::QueryReturnedNoRows))
    })
}

/// Set each session's `thread_id` from T3's own session map. It beats the `Context handoff` block,
/// which forks and side chats replay from their parent.
#[cfg(test)]
fn try_fill(store: &mut Store, t3: &Connection) -> Option<usize> {
    let owners = resolve_provider_owners(t3)?;
    try_fill_with_owners(store, &owners)
}

fn try_fill_with_owners(store: &mut Store, owners: &HashMap<String, String>) -> Option<usize> {
    let current: HashMap<String, Option<String>> = store
        .conn()
        .prepare_cached("SELECT session_id, thread_id FROM sessions")
        .ok()?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .ok()?
        .collect::<rusqlite::Result<HashMap<_, _>>>()
        .ok()?;
    if current.is_empty() {
        return Some(0);
    }

    let pairs: Vec<(String, String)> = owners
        .iter()
        .filter(|(n, t)| current.get(*n).is_some_and(|cur| cur.as_deref() != Some(t.as_str())))
        .map(|(n, t)| (n.clone(), t.clone()))
        .collect();
    write_pairs(store, "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1", &pairs)
}

fn try_adopt(store: &mut Store, t3: &Connection, known_roots: &[PathBuf]) -> Option<usize> {
    let ids = |sql| {
        store.conn().prepare_cached(sql).ok()?
            .query_map([], |r| r.get(0)).ok()?
            .collect::<rusqlite::Result<HashSet<String>>>().ok()
    };
    let claimed = ids(
        "SELECT DISTINCT thread_id FROM sessions WHERE thread_id IS NOT NULL AND trim(thread_id) <> ''",
    )?;
    let mut ours = ids("SELECT thread_id FROM adopted_threads WHERE trim(thread_id) <> ''")?;
    if claimed.is_empty() && ours.is_empty() {
        return Some(0);
    }

    let mut cache = HashMap::new();
    let mut pending = Vec::new();
    let mut stmt = t3.prepare(FIRST_SENDERS).ok()?;
    let mut rows = stmt.query([]).ok()?;
    while let Some(row) = rows.next().ok()? {
        let text = |i: usize| row.get_ref(i).ok()?.as_str().ok().filter(|s| !s.trim().is_empty());
        let Some(thread) = text(0) else { continue };
        if ours.contains(thread) {
            continue;
        }
        let Some(root) = text(2) else { continue };
        // Authorize a claimed thread only when T3 positively places it inside this project.
        if claimed.contains(thread) && path_matches_project_cached(root, known_roots, &mut cache) {
            ours.insert(thread.to_string());
        } else if let Some(sender) = text(1) {
            pending.push((thread.to_string(), sender.to_string(), root.to_string()));
        }
    }

    let mut new = Vec::new();
    while let Some(i) = pending.iter().position(|(_, sender, _)| ours.contains(sender)) {
        let (thread, _, root) = pending.swap_remove(i);
        if !ours.insert(thread.clone()) {
            continue;
        }
        if !path_matches_project_cached(&root, known_roots, &mut cache) {
            new.push((thread, root));
        }
    }

    let changed = write_pairs(
        store,
        "INSERT OR IGNORE INTO adopted_threads (thread_id, origin_root) VALUES (?1, ?2)",
        &new,
    )?;
    if changed > 0 {
        let _ = store
            .conn()
            .execute("UPDATE ingest_cursors SET mtime_ms = 0 WHERE next_seq = 0", []);
    }
    Some(changed)
}

#[cfg(test)]
fn try_adopted_sessions(store: &Store, state_db: &Path) -> Option<Adopted> {
    let threads = load_adopted_threads(store)?;
    if threads.is_empty() {
        return Some(Adopted::default());
    }
    let conn = open_foreign(state_db)?;
    let owners = resolve_provider_owners(&conn)?;
    Some(adopted_from_threads(&threads, &owners))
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
        assert!(!fill_and_adopt(&mut store, &state, &[]));
        assert!(store.last_t3_sync.is_some());
        assert!(store.last_t3_sync.as_ref().map(|c| &c.stamp) == sync_stamp(store.conn(), &state, &[]).as_ref());

        other.upsert_session("s1", Some("fallback"), "codex", None, None, 2, None, false).unwrap();
        other.upsert_session("s2", None, "codex", None, None, 2, None, false).unwrap();
        assert!(!fill_and_adopt(&mut store, &state, &[]));
        let count = |store: &Store, id| store.list_sessions(None, None, Some(id), None, 10).unwrap().len();
        assert_eq!(count(&store, "parent"), 1);
        t3.execute_batch(r#"UPDATE orchestration_v2_projection_provider_threads
            SET payload_json = '{"nativeThreadRef":{"nativeId":"s2"}}' WHERE thread_id = 'late';"#).unwrap();
        settle();
        assert!(!fill_and_adopt(&mut store, &state, &[]));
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
                    ('parent', 'proj', '{{}}'),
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
        let roots = vec![PathBuf::from(&proj_str)];
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(3));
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

    fn init_t3_schema(db: &Connection) {
        db.execute_batch(
            "CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
             CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
             CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
             CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);",
        )
        .unwrap();
    }

    #[test]
    fn provider_ownership_is_unique_and_stable() {
        let base = env::temp_dir().join(format!("rem-t3-uniq-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        for sid in ["dup-same", "conflict-strong", "conflict-omitted", "strong-vs-weak"] {
            store.upsert_session(sid, None, "codex", None, None, 1, None, false).unwrap();
        }
        store
            .conn()
            .execute_batch(
                "INSERT INTO adopted_threads VALUES ('t-dup', '/elsewhere'), ('t-a', '/elsewhere'), ('t-b', '/elsewhere');",
            )
            .unwrap();

        let state = base.join("statev2.sqlite");
        let db = Connection::open(&state).unwrap();
        init_t3_schema(&db);
        db.execute_batch(
            r#"INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('t-dup', '{"nativeThreadRef":{"nativeId":"dup-same","strength":"strong"}}'),
                ('t-dup', '{"nativeThreadRef":{"nativeId":"dup-same"}}'),
                ('t-a', '{"nativeThreadRef":{"nativeId":"conflict-strong","strength":"strong"}}'),
                ('t-b', '{"nativeThreadRef":{"nativeId":"conflict-strong","strength":"strong"}}'),
                ('t-a', '{"nativeThreadRef":{"nativeId":"conflict-omitted","strength":"strong"}}'),
                ('t-b', '{"nativeThreadRef":{"nativeId":"conflict-omitted"}}'),
                ('t-a', '{"nativeThreadRef":{"nativeId":"strong-vs-weak","strength":"strong"}}'),
                ('t-b', '{"nativeThreadRef":{"nativeId":"strong-vs-weak","strength":"weak"}}');"#,
        )
        .unwrap();
        drop(db);

        let t3 = open_foreign(&state).unwrap();
        assert_eq!(try_fill(&mut store, &t3), Some(2));
        let writes_after_first = store.conn().total_changes();
        // Repeated fill (even bypassing sync_stamp cache) performs zero writes and never oscillates.
        assert_eq!(try_fill(&mut store, &t3), Some(0));
        assert_eq!(store.conn().total_changes(), writes_after_first);

        let tid = |sid: &str| -> Option<String> {
            store
                .conn()
                .query_row("SELECT thread_id FROM sessions WHERE session_id = ?1", [sid], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(tid("dup-same").as_deref(), Some("t-dup"));
        assert_eq!(tid("strong-vs-weak").as_deref(), Some("t-a"));
        assert_eq!(tid("conflict-strong"), None);
        assert_eq!(tid("conflict-omitted"), None);

        let adopted = try_adopted_sessions(&store, &state).unwrap();
        assert_eq!(
            adopted.ids,
            HashSet::from(["dup-same", "strong-vs-weak"].map(String::from))
        );
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn provider_strength_and_invalid_rows() {
        let base = env::temp_dir().join(format!("rem-t3-str-{}-{}", std::process::id(), now_ms()));
        fs::create_dir_all(&base).unwrap();
        let state = base.join("statev2.sqlite");
        let db = Connection::open(&state).unwrap();
        init_t3_schema(&db);
        db.execute_batch(
            r#"INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('t-strong', '{"nativeThreadRef":{"nativeId":"ok-strong","strength":"strong"}}'),
                ('t-omitted', '{"nativeThreadRef":{"nativeId":"ok-omitted"}}'),
                ('t-weak', '{"nativeThreadRef":{"nativeId":"bad-weak","strength":"weak"}}'),
                ('t-unk', '{"nativeThreadRef":{"nativeId":"bad-unknown","strength":"pending"}}'),
                ('t-null', '{"nativeThreadRef":{"nativeId":"bad-null","strength":null}}'),
                ('t-num', '{"nativeThreadRef":{"nativeId":123,"strength":"strong"}}'),
                ('t-blank-n', '{"nativeThreadRef":{"nativeId":"   ","strength":"strong"}}'),
                ('   ', '{"nativeThreadRef":{"nativeId":"bad-blank-t","strength":"strong"}}'),
                (NULL, '{"nativeThreadRef":{"nativeId":"bad-null-t","strength":"strong"}}'),
                ('t-badjson', 'not-json');"#,
        )
        .unwrap();
        drop(db);

        let t3 = open_foreign(&state).unwrap();
        let owners = resolve_provider_owners(&t3).unwrap();
        assert_eq!(
            owners,
            HashMap::from([
                ("ok-strong".to_string(), "t-strong".to_string()),
                ("ok-omitted".to_string(), "t-omitted".to_string()),
            ])
        );
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn failed_t3_scan_is_not_cached() {
        let base = env::temp_dir().join(format!("rem-t3-fail-{}-{}", std::process::id(), now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj).unwrap().to_string_lossy().to_string();
        let state = base.join("statev2.sqlite");

        let db = Connection::open(&state).unwrap();
        db.execute_batch(&format!(
            "CREATE TABLE fail_flag (fail INTEGER);
             INSERT INTO fail_flag VALUES (1);
             CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
             CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
             CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
             CREATE TABLE raw_provider_threads (thread_id TEXT, payload_json TEXT);
             CREATE VIEW orchestration_v2_projection_provider_threads AS
                 SELECT thread_id,
                        CASE WHEN (SELECT fail FROM fail_flag) = 1 THEN abs(-9223372036854775808) ELSE payload_json END AS payload_json
                 FROM raw_provider_threads;
             INSERT INTO projection_projects VALUES ('proj', '{proj_str}'), ('other', '/elsewhere');
             INSERT INTO orchestration_v2_projection_threads VALUES ('parent', 'proj', '{{}}'), ('child', 'other', '{{}}');
             INSERT INTO orchestration_v2_projection_messages VALUES ('child', 'user', '1', '{{\"senderThreadId\":\"parent\"}}');
             INSERT INTO raw_provider_threads VALUES ('parent', '{{\"nativeThreadRef\":{{\"nativeId\":\"s1\"}}}}');"
        ))
        .unwrap();
        let settle = || {
            fs::File::open(&state).unwrap().set_modified(std::time::UNIX_EPOCH).unwrap();
        };
        settle();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store.upsert_session("s1", Some("parent"), "codex", None, None, 1, None, false).unwrap();
        let roots = vec![PathBuf::from(&proj_str)];

        // Injected query failure must neither adopt nor cache a sync stamp.
        assert!(!fill_and_adopt(&mut store, &state, &roots));
        assert!(store.last_t3_sync.is_none());
        let adopted_count: i64 = store
            .conn()
            .query_row("SELECT COUNT(*) FROM adopted_threads", [], |r| r.get(0))
            .unwrap();
        assert_eq!(adopted_count, 0);

        // Once the fault clears (even keeping the same settled mtime), recovery succeeds.
        db.execute("UPDATE fail_flag SET fail = 0", []).unwrap();
        settle();
        assert!(fill_and_adopt(&mut store, &state, &roots));
        assert!(!fill_and_adopt(&mut store, &state, &roots));
        assert!(store.last_t3_sync.is_some());
        drop(db);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn unverified_claims_cannot_seed_adoption() {
        let base = env::temp_dir().join(format!("rem-t3-unver-{}-{}", std::process::id(), now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj).unwrap().to_string_lossy().to_string();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        for (sid, tid) in [
            ("s-absent", "absent-parent"),
            ("s-unresolved", "null-root-parent"),
            ("s-invalid", "bad-json-parent"),
            ("s-foreign", "foreign-parent"),
            ("manual-1", "manual-absent"),
        ] {
            store.upsert_session(sid, Some(tid), "codex", None, None, 1, None, false).unwrap();
        }

        let state = base.join("statev2.sqlite");
        let db = Connection::open(&state).unwrap();
        init_t3_schema(&db);
        db.execute_batch(&format!(
            "INSERT INTO projection_projects VALUES ('proj', '{proj_str}'), ('other', '/elsewhere');
             INSERT INTO orchestration_v2_projection_threads VALUES
                ('null-root-parent', 'missing-proj', '{{}}'),
                ('bad-json-parent', 'proj', 'not-json'),
                ('foreign-parent', 'other', '{{}}'),
                ('c-absent', 'other', '{{}}'),
                ('c-unresolved', 'other', '{{}}'),
                ('c-invalid', 'other', '{{}}'),
                ('c-foreign', 'other', '{{}}'),
                ('c-manual', 'other', '{{}}');
             INSERT INTO orchestration_v2_projection_messages VALUES
                ('c-absent', 'user', '1', '{{\"senderThreadId\":\"absent-parent\"}}'),
                ('c-unresolved', 'user', '1', '{{\"senderThreadId\":\"null-root-parent\"}}'),
                ('c-invalid', 'user', '1', '{{\"senderThreadId\":\"bad-json-parent\"}}'),
                ('c-foreign', 'user', '1', '{{\"senderThreadId\":\"foreign-parent\"}}'),
                ('c-manual', 'user', '1', '{{\"senderThreadId\":\"manual-absent\"}}');"
        ))
        .unwrap();
        drop(db);

        let t3 = open_foreign(&state).unwrap();
        let roots = vec![PathBuf::from(&proj_str)];
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(0));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn local_claim_can_seed_adoption() {
        let base = env::temp_dir().join(format!("rem-t3-local-{}-{}", std::process::id(), now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj).unwrap().to_string_lossy().to_string();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store.upsert_session("s1", Some("local-p"), "codex", None, None, 1, None, false).unwrap();

        let state = base.join("statev2.sqlite");
        let db = Connection::open(&state).unwrap();
        init_t3_schema(&db);
        db.execute_batch(&format!(
            "INSERT INTO projection_projects VALUES ('proj', '{proj_str}'), ('other', '/elsewhere');
             INSERT INTO orchestration_v2_projection_threads VALUES
                ('local-p', 'proj', '{{}}'),
                ('child', 'other', '{{}}');
             INSERT INTO orchestration_v2_projection_messages VALUES
                ('child', 'user', '1', '{{\"senderThreadId\":\"local-p\"}}');"
        ))
        .unwrap();
        drop(db);

        let t3 = open_foreign(&state).unwrap();
        let roots = vec![PathBuf::from(&proj_str)];
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(1));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn adoption_closure_is_order_independent() {
        let base = env::temp_dir().join(format!("rem-t3-chain-{}-{}", std::process::id(), now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj).unwrap().to_string_lossy().to_string();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store.upsert_session("s1", Some("p0"), "codex", None, None, 1, None, false).unwrap();

        // 5-hop reverse-order chain (including a local hop p3 that propagates without being recorded as foreign)
        // plus an unreachable cycle cyc1 <-> cyc2 and a malformed NULL thread_id row.
        let state = base.join("statev2.sqlite");
        let db = Connection::open(&state).unwrap();
        init_t3_schema(&db);
        db.execute_batch(&format!(
            "INSERT INTO projection_projects VALUES ('proj', '{proj_str}'), ('other', '/elsewhere');
             INSERT INTO orchestration_v2_projection_threads VALUES
                (NULL, 'other', '{{}}'),
                ('c5', 'other', '{{}}'),
                ('c4', 'other', '{{}}'),
                ('local-mid', 'proj', '{{}}'),
                ('c2', 'other', '{{}}'),
                ('c1', 'other', '{{}}'),
                ('p0', 'proj', '{{}}'),
                ('cyc1', 'other', '{{}}'),
                ('cyc2', 'other', '{{}}');
             INSERT INTO orchestration_v2_projection_messages VALUES
                ('c5', 'user', '1', '{{\"senderThreadId\":\"c4\"}}'),
                ('c4', 'user', '1', '{{\"senderThreadId\":\"local-mid\"}}'),
                ('local-mid', 'user', '1', '{{\"senderThreadId\":\"c2\"}}'),
                ('c2', 'user', '1', '{{\"senderThreadId\":\"c1\"}}'),
                ('c1', 'user', '1', '{{\"senderThreadId\":\"p0\"}}'),
                ('cyc1', 'user', '1', '{{\"senderThreadId\":\"cyc2\"}}'),
                ('cyc2', 'user', '1', '{{\"senderThreadId\":\"cyc1\"}}');"
        ))
        .unwrap();
        drop(db);

        let t3 = open_foreign(&state).unwrap();
        let roots = vec![PathBuf::from(&proj_str)];
        // All 4 foreign hops settle in one pass; local-mid propagates without entering adopted_threads; cycles excluded.
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(4));
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(0));
        let adopted: HashSet<String> = store
            .conn()
            .prepare("SELECT thread_id FROM adopted_threads")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(adopted, HashSet::from(["c1", "c2", "c4", "c5"].map(String::from)));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn first_user_message_controls_adoption() {
        let base = env::temp_dir().join(format!("rem-t3-firstmsg-{}-{}", std::process::id(), now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj).unwrap().to_string_lossy().to_string();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store.upsert_session("s1", Some("parent"), "codex", None, None, 1, None, false).unwrap();

        let state = base.join("statev2.sqlite");
        let db = Connection::open(&state).unwrap();
        init_t3_schema(&db);
        db.execute_batch(&format!(
            "INSERT INTO projection_projects VALUES ('proj', '{proj_str}'), ('other', '/elsewhere');
             INSERT INTO orchestration_v2_projection_threads VALUES
                ('parent', 'proj', '{{}}'),
                ('bad-first', 'other', '{{\"lineage\":{{\"parentThreadId\":\"parent\"}}}}'),
                ('later-sender', 'other', '{{}}'),
                ('tied-bad-first', 'other', '{{}}'),
                ('tied-good-first', 'other', '{{}}'),
                ('no-msg-fork', 'other', '{{\"lineage\":{{\"parentThreadId\":\"parent\"}}}}'),
                ('valid-fork', 'other', '{{\"lineage\":{{\"parentThreadId\":\"parent\"}}}}');
             INSERT INTO orchestration_v2_projection_messages VALUES
                -- Invalid first user message followed by a valid project-sent message must NOT adopt.
                ('bad-first', 'user', '1', 'not-json'),
                ('bad-first', 'user', '2', '{{\"senderThreadId\":\"parent\"}}'),
                -- Valid first message without sender followed by later sender must NOT adopt.
                ('later-sender', 'user', '1', '{{}}'),
                ('later-sender', 'user', '2', '{{\"senderThreadId\":\"parent\"}}'),
                -- Tied created_at timestamps: earlier rowid wins.
                ('tied-bad-first', 'user', '1', '{{}}'),
                ('tied-bad-first', 'user', '1', '{{\"senderThreadId\":\"parent\"}}'),
                ('tied-good-first', 'user', '1', '{{\"senderThreadId\":\"parent\"}}'),
                ('tied-good-first', 'user', '1', '{{}}'),
                -- Valid fork with valid user message and empty sender falls back to lineage.parentThreadId.
                ('valid-fork', 'user', '1', '{{\"senderThreadId\":\"\"}}');"
        ))
        .unwrap();
        drop(db);

        let t3 = open_foreign(&state).unwrap();
        let roots = vec![PathBuf::from(&proj_str)];
        assert_eq!(try_adopt(&mut store, &t3, &roots), Some(2));
        let adopted: HashSet<String> = store
            .conn()
            .prepare("SELECT thread_id FROM adopted_threads")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            adopted,
            HashSet::from(["tied-good-first", "valid-fork"].map(String::from))
        );
        let _ = fs::remove_dir_all(&base);
    }
}
