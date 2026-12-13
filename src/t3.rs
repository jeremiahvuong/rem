//! Read-only lookups in T3 Code's local state db (`<T3CODE_HOME or ~/.t3>/userdata/statev2.sqlite`).
//!
//! - Maps provider session ids (`nativeThreadRef.nativeId`, which equal rem `session_id`s) to T3
//!   `thread_id`. This covers sessions with no `Context handoff` block (first session,
//!   `freshContext`) and overrides forks and side chats, whose replayed handoff names their parent.
//! - Adopts threads in other folders that this project launched, first messaged
//!   (`senderThreadId` on their first user message), or forked (side chats included), so their
//!   sessions are ingested here too.
//!
//! T3 schema and availability errors are optional. Local storage errors propagate.

use crate::db::{now_ms, open_foreign, Store};
use crate::project::ProjectContext;
use crate::sync::{file_mtime_and_len, ProjectMatcher};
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
#[derive(Default)]
pub(crate) struct Adopted {
    pub ids: HashSet<String>,
    pub roots: BTreeSet<PathBuf>,
}

#[derive(PartialEq)]
struct SyncStamp {
    db: (i64, u64),
    wal: Option<(i64, u64)>,
    data_version: i64,
    writes: u64,
    roots: Vec<PathBuf>,
}

pub(crate) struct T3Cache {
    stamp: SyncStamp,
    adopted: Adopted,
}

fn sync_stamp(conn: &Connection, path: &Path, roots: &[PathBuf]) -> Option<SyncStamp> {
    let db = file_mtime_and_len(path)?;
    let wal = file_mtime_and_len(Path::new(&format!("{}-wal", path.display())));
    // Same-tick writes can reuse the same WAL pages. Cache only settled snapshots.
    if now_ms() - db.0.max(wal.map_or(0, |w| w.0)) < 2_000 {
        return None;
    }
    // data_version covers other rem processes, total_changes covers this connection.
    let data_version = conn
        .query_row("PRAGMA data_version", [], |r| r.get(0))
        .ok()?;
    Some(SyncStamp {
        db,
        wal,
        data_version,
        writes: conn.total_changes(),
        roots: roots.to_vec(),
    })
}

/// Reuse settled ownership on a no-op sync. New local sessions or a changed T3 snapshot
/// require reconciliation, even when the parent transcript hasn't grown.
pub(crate) fn sync(
    store: &mut Store,
    path: &Path,
    ctx: &ProjectContext,
    mut ingest: impl FnMut(&mut Store, &Adopted) -> Result<(), String>,
) -> Result<(), String> {
    let stamp = sync_stamp(store.conn(), path, &ctx.worktree_roots);
    let cached = store
        .last_t3_sync
        .take()
        .filter(|c| Some(&c.stamp) == stamp.as_ref());
    if let Some(cache) = &cached {
        ingest(store, &cache.adopted)?;
        if store.conn().total_changes() == cache.stamp.writes {
            store.last_t3_sync = cached;
            return Ok(());
        }
    }

    let snapshot =
        open_foreign(path).and_then(|db| resolve_provider_owners(&db).map(|map| (db, map)));
    let Some((db, owners)) = snapshot else {
        if cached.is_none() {
            ingest(store, &Adopted::default())?;
        }
        return Ok(());
    };
    let storage = |e| format!("T3 reconciliation failed: {e}");
    let mut adopted = match cached {
        Some(cache) => cache.adopted,
        None => {
            let current = adopted_sessions(store, &owners).map_err(storage)?;
            ingest(store, &current)?;
            current
        }
    };
    // An additional pass is needed only when new threads became eligible.
    loop {
        try_fill(store, &owners).map_err(storage)?;
        let Some(changed) = try_adopt(store, &db, ctx).map_err(storage)? else {
            break;
        };
        if changed == 0 {
            // Keep pre-scan external versions so a concurrent commit invalidates the cache.
            store.last_t3_sync = stamp.map(|s| T3Cache {
                stamp: SyncStamp {
                    writes: store.conn().total_changes(),
                    ..s
                },
                adopted,
            });
            break;
        }
        adopted = adopted_sessions(store, &owners).map_err(storage)?;
        ingest(store, &adopted)?;
    }
    Ok(())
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

fn adopted_sessions(store: &Store, owners: &HashMap<String, String>) -> rusqlite::Result<Adopted> {
    let mut stmt = store
        .conn()
        .prepare_cached("SELECT thread_id, origin_root FROM adopted_threads WHERE is_remote = 0")?;
    let mut rows = stmt.query([])?;
    let mut threads = HashSet::<String>::new();
    let mut adopted = Adopted::default();
    while let Some(row) = rows.next()? {
        threads.insert(row.get(0)?);
        adopted
            .roots
            .insert(PathBuf::from(row.get::<_, String>(1)?));
    }
    if !threads.is_empty() {
        for (id, thread) in owners {
            if threads.contains(thread) {
                adopted.ids.insert(id.clone());
            }
        }
    }
    Ok(adopted)
}

/// Set each session's `thread_id` from T3's own session map. It beats the `Context handoff` block,
/// which forks and side chats replay from their parent.
fn try_fill(store: &mut Store, owners: &HashMap<String, String>) -> rusqlite::Result<usize> {
    let mut pairs = Vec::new();
    {
        let mut stmt = store.conn().prepare_cached("SELECT session_id, thread_id FROM sessions WHERE machine_id IS NULL AND session_id NOT GLOB 'rem~*'")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let Ok(id) = row.get_ref(0)?.as_str() else {
                continue;
            };
            // T3 knows the native ID, including when the writable copy has a local suffix.
            let native = crate::db::native_session_id(id);
            let Some(thread) = owners.get(native) else {
                continue;
            };
            if row.get_ref(1)?.as_str().ok() != Some(thread.as_str()) {
                pairs.push((id.to_owned(), thread.clone()));
            }
        }
    }
    write_pairs(
        store,
        "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1",
        &pairs,
    )
}

fn try_adopt(
    store: &mut Store,
    t3: &Connection,
    ctx: &ProjectContext,
) -> rusqlite::Result<Option<usize>> {
    let ids = |sql| {
        store
            .conn()
            .prepare_cached(sql)?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<HashSet<String>>>()
    };
    // Peer labels are searchable but cannot authorize a local file read.
    let claimed = ids(
        "SELECT DISTINCT thread_id FROM sessions WHERE machine_id IS NULL AND session_id NOT GLOB 'rem~*' AND trim(thread_id) <> ''",
    )?;
    let ours =
        ids("SELECT thread_id FROM adopted_threads WHERE is_remote = 0 AND trim(thread_id) <> ''")?;
    if claimed.is_empty() && ours.is_empty() {
        return Ok(Some(0));
    }

    let Some(new) = reachable_threads(t3, ctx, claimed, ours) else {
        return Ok(None);
    };
    write_pairs(
        store,
        "INSERT INTO adopted_threads (thread_id, origin_root) VALUES (?1, ?2)
         ON CONFLICT(thread_id) DO UPDATE SET origin_root = excluded.origin_root, is_remote = 0
         WHERE adopted_threads.is_remote = 1",
        &new,
    )
    .map(Some)
}

// Only errors reading T3's private schema are recoverable here.
fn reachable_threads(
    t3: &Connection,
    ctx: &ProjectContext,
    claimed: HashSet<String>,
    mut ours: HashSet<String>,
) -> Option<Vec<(String, String)>> {
    let mut matcher = ProjectMatcher::new(ctx);
    let mut children = HashMap::<String, Vec<(String, String)>>::new();
    let mut stmt = t3.prepare(FIRST_SENDERS).ok()?;
    let mut rows = stmt.query([]).ok()?;
    while let Some(row) = rows.next().ok()? {
        let text = |i: usize| {
            row.get_ref(i)
                .ok()?
                .as_str()
                .ok()
                .filter(|s| !s.trim().is_empty())
        };
        let Some(thread) = text(0) else { continue };
        if ours.contains(thread) {
            continue;
        }
        let Some(root) = text(2) else { continue };
        // Authorize a claimed thread only when T3 positively places it inside this project.
        if claimed.contains(thread) && matcher.matches(root) {
            ours.insert(thread.to_string());
        } else if let Some(sender) = text(1) {
            children
                .entry(sender.into())
                .or_default()
                .push((thread.into(), root.into()));
        }
    }

    // Visit each reachable edge once, including local hops between two foreign threads.
    let mut pending: Vec<_> = ours.iter().cloned().collect();
    let mut new = Vec::new();
    while let Some(parent) = pending.pop() {
        let Some(edges) = children.remove(&parent) else {
            continue;
        };
        for (thread, root) in edges {
            if ours.insert(thread.clone()) {
                pending.push(thread.clone());
                if !matcher.matches(&root) {
                    new.push((thread, root));
                }
            }
        }
    }
    Some(new)
}

/// Run a two-parameter write for each pair in one transaction; returns rows changed.
fn write_pairs(
    store: &mut Store,
    sql: &str,
    pairs: &[(String, String)],
) -> rusqlite::Result<usize> {
    if pairs.is_empty() {
        return Ok(0);
    }
    let tx = store.conn_mut().transaction()?;
    let mut changed = 0;
    {
        let mut stmt = tx.prepare_cached(sql)?;
        for (a, b) in pairs {
            changed += stmt.execute(params![a, b])?;
        }
    }
    tx.commit()?;
    Ok(changed)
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
        store
            .upsert_session("s1", None, "codex", None, None, 1, None, false)
            .unwrap();

        // Simulate a coarse timestamp shared by both commits without sleeping in the test.
        let ctx = ProjectContext::resolve(Some(&base)).unwrap();
        let wal = state.with_extension("sqlite-wal");
        let settle = || {
            for path in [&state, &wal] {
                fs::File::open(path)
                    .unwrap()
                    .set_modified(std::time::UNIX_EPOCH)
                    .unwrap();
            }
        };
        settle();
        sync(&mut store, &state, &ctx, |_, _| Ok(())).unwrap();
        assert!(store.last_t3_sync.is_some());
        assert!(
            store.last_t3_sync.as_ref().map(|c| &c.stamp)
                == sync_stamp(store.conn(), &state, &ctx.worktree_roots).as_ref()
        );

        other
            .upsert_session("s1", Some("fallback"), "codex", None, None, 2, None, false)
            .unwrap();
        other
            .upsert_session("s2", None, "codex", None, None, 2, None, false)
            .unwrap();
        sync(&mut store, &state, &ctx, |_, _| Ok(())).unwrap();
        let count = |store: &Store, id| {
            store
                .list_sessions(None, None, Some(id), None, 10)
                .unwrap()
                .len()
        };
        assert_eq!(count(&store, "parent"), 1);
        t3.execute_batch(
            r#"UPDATE orchestration_v2_projection_provider_threads
            SET payload_json = '{"nativeThreadRef":{"nativeId":"s2"}}' WHERE thread_id = 'late';"#,
        )
        .unwrap();
        settle();
        sync(&mut store, &state, &ctx, |_, _| Ok(())).unwrap();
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
            store
                .upsert_session(sid, None, "claude-code", None, None, 1, None, false)
                .unwrap();
        }
        // A side chat ingested under its parent because it replays the parent's handoff.
        store
            .upsert_session(
                "side",
                Some("from-handoff"),
                "codex",
                None,
                None,
                1,
                None,
                false,
            )
            .unwrap();

        // Missing file and foreign schema both fail open.
        assert!(open_foreign(&base.join("absent.sqlite")).is_none());
        let foreign = base.join("other.sqlite");
        Connection::open(&foreign)
            .unwrap()
            .execute_batch("CREATE TABLE unrelated (x INTEGER)")
            .unwrap();
        let foreign_conn = open_foreign(&foreign).unwrap();
        assert!(resolve_provider_owners(&foreign_conn).is_none());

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
        let owners = resolve_provider_owners(&t3).unwrap();
        assert_eq!(try_fill(&mut store, &owners).unwrap(), 3);
        let tid = |sid: &str| -> Option<String> {
            store
                .conn()
                .query_row(
                    "SELECT thread_id FROM sessions WHERE session_id = ?1",
                    [sid],
                    |r| r.get(0),
                )
                .unwrap()
        };
        assert_eq!(tid("s1").as_deref(), Some("thread-a"));
        assert_eq!(tid("s2").as_deref(), Some("thread-a"));
        assert_eq!(tid("side").as_deref(), Some("thread-side"));
        assert_eq!(tid("cli-only"), None);

        // Idempotent second pass.
        assert_eq!(try_fill(&mut store, &owners).unwrap(), 0);
        // Imported first, then ingested locally under the same native ID.
        store.conn().execute("UPDATE sessions SET machine_id='peer', thread_id='peer-thread' WHERE session_id='s1'", []).unwrap();
        store
            .upsert_session("s1", None, "codex", None, None, 2, None, false)
            .unwrap();
        assert_eq!(try_fill(&mut store, &owners).unwrap(), 1);
        let threads: (String, String) = store
            .conn()
            .query_row(
                "SELECT p.thread_id, l.thread_id FROM sessions p, sessions l
             WHERE p.session_id = 's1' AND l.session_id GLOB 's1:local:*'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(threads, ("peer-thread".into(), "thread-a".into()));
        // A pre-v6 mixed session can own both the native ID and a local fork.
        store
            .conn()
            .execute_batch(
                "UPDATE sessions SET thread_id = 'inherited' WHERE session_id = 's2';
             INSERT INTO events(session_id, seq, ts, role, content, is_remote)
             VALUES ('s2', 0, 1, 'user', 'peer', 1);",
            )
            .unwrap();
        store
            .append_event("s2", Some(0), 2, "user", None, "local", None)
            .unwrap();
        assert_eq!(try_fill(&mut store, &owners).unwrap(), 2);
        assert_eq!(try_fill(&mut store, &owners).unwrap(), 0);

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn adopts_only_threads_this_project_started_elsewhere() {
        let base = env::temp_dir().join(format!("rem-t3-adopt-{}", now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj)
            .unwrap()
            .to_string_lossy()
            .to_string();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store
            .upsert_session(
                "s-parent",
                Some("parent"),
                "claude-code",
                None,
                None,
                1,
                None,
                false,
            )
            .unwrap();
        // A new local fork still carries its foreign parent's ID until T3 maps its native ID.
        store
            .upsert_session(
                "pending",
                Some("other"),
                "codex",
                None,
                None,
                1,
                None,
                false,
            )
            .unwrap();

        // Threads elsewhere: started by us (adopt), chained from `launched`,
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
        let ctx = ProjectContext::resolve(Some(&proj)).unwrap();
        assert_eq!(try_adopt(&mut store, &t3, &ctx).unwrap(), Some(3));
        assert_eq!(try_adopt(&mut store, &t3, &ctx).unwrap(), Some(0));

        let adopted = adopted_sessions(&store, &resolve_provider_owners(&t3).unwrap()).unwrap();
        assert_eq!(
            adopted.ids,
            HashSet::from(["claude-1", "fresh-2", "chain-3", "side-1"].map(String::from))
        );
        assert_eq!(
            adopted.roots,
            BTreeSet::from(
                [
                    "/elsewhere/blog",
                    "/elsewhere/blog-wt",
                    "/elsewhere/scratch"
                ]
                .map(PathBuf::from)
            )
        );
        let _ = fs::remove_dir_all(&base);
    }

    fn test_db() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
             CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
             CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
             CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
             INSERT INTO projection_projects VALUES ('proj', '/project'), ('other', '/elsewhere');",
        ).unwrap();
        db.execute(
            "UPDATE projection_projects SET workspace_root = ?1 WHERE project_id = 'proj'",
            [ProjectContext::resolve(None)
                .unwrap()
                .canonical_root
                .to_str()
                .unwrap()],
        )
        .unwrap();
        db
    }

    fn adopted_ids(store: &Store) -> HashSet<String> {
        store
            .conn()
            .prepare("SELECT thread_id FROM adopted_threads")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }

    #[test]
    fn provider_ownership_is_unique_and_stable() {
        let mut store = Store::in_memory();
        for sid in [
            "dup-same",
            "conflict-strong",
            "conflict-omitted",
            "strong-vs-weak",
        ] {
            store
                .upsert_session(sid, None, "codex", None, None, 1, None, false)
                .unwrap();
        }
        store
            .conn()
            .execute_batch(
                "INSERT INTO adopted_threads(thread_id, origin_root) VALUES ('t-dup', '/elsewhere'), ('t-a', '/elsewhere'), ('t-b', '/elsewhere');",
            )
            .unwrap();

        let db = test_db();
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
        let owners = resolve_provider_owners(&db).unwrap();
        assert_eq!(try_fill(&mut store, &owners).unwrap(), 2);
        let writes_after_first = store.conn().total_changes();
        // Repeated fill (even bypassing sync_stamp cache) performs zero writes and never oscillates.
        assert_eq!(try_fill(&mut store, &owners).unwrap(), 0);
        assert_eq!(store.conn().total_changes(), writes_after_first);

        let tid = |sid: &str| -> Option<String> {
            store
                .conn()
                .query_row(
                    "SELECT thread_id FROM sessions WHERE session_id = ?1",
                    [sid],
                    |r| r.get(0),
                )
                .unwrap()
        };
        assert_eq!(tid("dup-same").as_deref(), Some("t-dup"));
        assert_eq!(tid("strong-vs-weak").as_deref(), Some("t-a"));
        assert_eq!(tid("conflict-strong"), None);
        assert_eq!(tid("conflict-omitted"), None);

        let adopted = adopted_sessions(&store, &owners).unwrap();
        assert_eq!(
            adopted.ids,
            HashSet::from(["dup-same", "strong-vs-weak"].map(String::from))
        );
    }

    #[test]
    fn provider_strength_and_invalid_rows() {
        let db = test_db();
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
        let owners = resolve_provider_owners(&db).unwrap();
        assert_eq!(
            owners,
            HashMap::from([
                ("ok-strong".to_string(), "t-strong".to_string()),
                ("ok-omitted".to_string(), "t-omitted".to_string()),
            ])
        );
    }

    #[test]
    fn failed_t3_scan_is_not_cached() {
        let base = env::temp_dir().join(format!("rem-t3-fail-{}-{}", std::process::id(), now_ms()));
        let proj = base.join("proj");
        fs::create_dir_all(&proj).unwrap();
        let proj_str = fs::canonicalize(&proj)
            .unwrap()
            .to_string_lossy()
            .to_string();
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
            fs::File::open(&state)
                .unwrap()
                .set_modified(std::time::UNIX_EPOCH)
                .unwrap();
        };
        settle();

        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store
            .upsert_session("s1", Some("parent"), "codex", None, None, 1, None, false)
            .unwrap();
        let ctx = ProjectContext::resolve(Some(&proj)).unwrap();

        // Injected query failure must neither adopt nor cache a sync stamp.
        sync(&mut store, &state, &ctx, |_, _| Ok(())).unwrap();
        assert!(store.last_t3_sync.is_none());
        assert!(adopted_ids(&store).is_empty());

        // Once T3 recovers, an actual rem write failure must propagate.
        db.execute("UPDATE fail_flag SET fail = 0", []).unwrap();
        settle();
        store
            .conn()
            .execute_batch(
                "CREATE TRIGGER reject_adoption BEFORE INSERT ON adopted_threads
            BEGIN SELECT RAISE(ABORT, 'cannot persist adoption'); END;",
            )
            .unwrap();
        let err = sync(&mut store, &state, &ctx, |_, _| Ok(())).unwrap_err();
        assert!(err.contains("cannot persist adoption"));
        assert!(store.last_t3_sync.is_none());
        store
            .conn()
            .execute_batch("DROP TRIGGER reject_adoption")
            .unwrap();
        sync(&mut store, &state, &ctx, |_, _| Ok(())).unwrap();
        assert!(store.last_t3_sync.is_some());
        assert_eq!(adopted_ids(&store), HashSet::from(["child".into()]));
        drop(db);
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn unverified_claims_cannot_seed_adoption() {
        let mut store = Store::in_memory();
        let ctx = ProjectContext::resolve(None).unwrap();
        for (sid, tid) in [
            ("s-absent", "absent-parent"),
            ("s-unresolved", "null-root-parent"),
            ("s-invalid", "bad-json-parent"),
            ("s-foreign", "foreign-parent"),
            ("manual-1", "manual-absent"),
        ] {
            store
                .upsert_session(sid, Some(tid), "codex", None, None, 1, None, false)
                .unwrap();
        }

        let t3 = test_db();
        t3.execute_batch(
            r#"
             INSERT INTO orchestration_v2_projection_threads VALUES
                ('null-root-parent', 'missing-proj', '{}'),
                ('bad-json-parent', 'proj', 'not-json'),
                ('foreign-parent', 'other', '{}'),
                ('c-absent', 'other', '{}'),
                ('c-unresolved', 'other', '{}'),
                ('c-invalid', 'other', '{}'),
                ('c-foreign', 'other', '{}'),
                ('c-manual', 'other', '{}');
             INSERT INTO orchestration_v2_projection_messages VALUES
                ('c-absent', 'user', '1', '{"senderThreadId":"absent-parent"}'),
                ('c-unresolved', 'user', '1', '{"senderThreadId":"null-root-parent"}'),
                ('c-invalid', 'user', '1', '{"senderThreadId":"bad-json-parent"}'),
                ('c-foreign', 'user', '1', '{"senderThreadId":"foreign-parent"}'),
                ('c-manual', 'user', '1', '{"senderThreadId":"manual-absent"}');
        "#,
        )
        .unwrap();
        assert_eq!(try_adopt(&mut store, &t3, &ctx).unwrap(), Some(0));
    }

    #[test]
    fn peer_labels_need_local_confirmation_before_authorizing_files() {
        let ctx = ProjectContext::resolve(None).unwrap();
        let mut store = Store::in_memory();
        store
            .conn()
            .execute_batch(
                "INSERT INTO sessions(session_id,thread_id,agent,started_at,updated_at,machine_id)
             VALUES ('remote','parent','codex',1,1,'peer');
             INSERT INTO adopted_threads VALUES ('child','/peer',1);",
            )
            .unwrap();
        let db = test_db();
        db.execute_batch(
            r#"
            INSERT INTO orchestration_v2_projection_threads VALUES
                ('parent','proj','{}'), ('child','other','{}'), ('descendant','other','{}');
            INSERT INTO orchestration_v2_projection_messages VALUES
                ('child','user',1,'{"senderThreadId":"parent"}'),
                ('descendant','user',1,'{"senderThreadId":"child"}');
            INSERT INTO orchestration_v2_projection_provider_threads VALUES
                ('child','{"nativeThreadRef":{"nativeId":"foreign"}}');
        "#,
        )
        .unwrap();
        let owners = resolve_provider_owners(&db).unwrap();
        assert_eq!(try_adopt(&mut store, &db, &ctx).unwrap(), Some(0));
        assert!(adopted_sessions(&store, &owners).unwrap().ids.is_empty());
        store
            .upsert_session("local", Some("parent"), "codex", None, None, 1, None, false)
            .unwrap();
        assert_eq!(try_adopt(&mut store, &db, &ctx).unwrap(), Some(2));
        let adopted = adopted_sessions(&store, &owners).unwrap();
        assert!(adopted.ids.contains("foreign"));
        assert_eq!(adopted.roots, BTreeSet::from([PathBuf::from("/elsewhere")]));
    }

    #[test]
    fn adoption_closure_is_order_independent() {
        let mut store = Store::in_memory();
        let ctx = ProjectContext::resolve(None).unwrap();
        store
            .upsert_session("s1", Some("p0"), "codex", None, None, 1, None, false)
            .unwrap();

        // 5-hop reverse-order chain (including a local hop p3 that propagates without being recorded as foreign)
        // plus an unreachable cycle cyc1 <-> cyc2 and a malformed NULL thread_id row.
        let t3 = test_db();
        t3.execute_batch(
            r#"
             INSERT INTO orchestration_v2_projection_threads VALUES
                (NULL, 'other', '{}'),
                ('c5', 'other', '{}'),
                ('c4', 'other', '{}'),
                ('local-mid', 'proj', '{}'),
                ('c2', 'other', '{}'),
                ('c1', 'other', '{}'),
                ('p0', 'proj', '{}'),
                ('cyc1', 'other', '{}'),
                ('cyc2', 'other', '{}');
             INSERT INTO orchestration_v2_projection_messages VALUES
                ('c5', 'user', '1', '{"senderThreadId":"c4"}'),
                ('c4', 'user', '1', '{"senderThreadId":"local-mid"}'),
                ('local-mid', 'user', '1', '{"senderThreadId":"c2"}'),
                ('c2', 'user', '1', '{"senderThreadId":"c1"}'),
                ('c1', 'user', '1', '{"senderThreadId":"p0"}'),
                ('cyc1', 'user', '1', '{"senderThreadId":"cyc2"}'),
                ('cyc2', 'user', '1', '{"senderThreadId":"cyc1"}');
        "#,
        )
        .unwrap();
        // All 4 foreign hops settle in one pass; local-mid propagates without entering adopted_threads; cycles excluded.
        assert_eq!(try_adopt(&mut store, &t3, &ctx).unwrap(), Some(4));
        assert_eq!(try_adopt(&mut store, &t3, &ctx).unwrap(), Some(0));
        assert_eq!(
            adopted_ids(&store),
            HashSet::from(["c1", "c2", "c4", "c5"].map(String::from))
        );
    }

    #[test]
    fn first_user_message_controls_adoption() {
        let mut store = Store::in_memory();
        let ctx = ProjectContext::resolve(None).unwrap();
        store
            .upsert_session("s1", Some("parent"), "codex", None, None, 1, None, false)
            .unwrap();

        let t3 = test_db();
        t3.execute_batch(r#"
             INSERT INTO orchestration_v2_projection_threads VALUES
                ('parent', 'proj', '{}'),
                ('bad-first', 'other', '{"lineage":{"parentThreadId":"parent"}}'),
                ('later-sender', 'other', '{}'),
                ('tied-bad-first', 'other', '{}'),
                ('tied-good-first', 'other', '{}'),
                ('no-msg-fork', 'other', '{"lineage":{"parentThreadId":"parent"}}'),
                ('valid-fork', 'other', '{"lineage":{"parentThreadId":"parent"}}');
             INSERT INTO orchestration_v2_projection_messages VALUES
                -- Invalid first user message followed by a valid project-sent message must NOT adopt.
                ('bad-first', 'user', '1', 'not-json'),
                ('bad-first', 'user', '2', '{"senderThreadId":"parent"}'),
                -- Valid first message without sender followed by later sender must NOT adopt.
                ('later-sender', 'user', '1', '{}'),
                ('later-sender', 'user', '2', '{"senderThreadId":"parent"}'),
                -- Tied created_at timestamps: earlier rowid wins.
                ('tied-bad-first', 'user', '1', '{}'),
                ('tied-bad-first', 'user', '1', '{"senderThreadId":"parent"}'),
                ('tied-good-first', 'user', '1', '{"senderThreadId":"parent"}'),
                ('tied-good-first', 'user', '1', '{}'),
                -- Valid fork with valid user message and empty sender falls back to lineage.parentThreadId.
                ('valid-fork', 'user', '1', '{"senderThreadId":""}');
        "#).unwrap();
        assert_eq!(try_adopt(&mut store, &t3, &ctx).unwrap(), Some(2));
        assert_eq!(
            adopted_ids(&store),
            HashSet::from(["tied-good-first", "valid-fork"].map(String::from))
        );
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

        let root = fs::canonicalize(&proj).unwrap().display().to_string();
        let nested_str = fs::canonicalize(&nested)
            .unwrap()
            .to_string_lossy()
            .to_string();
        let mut store = Store::open(&base.join("rem.db")).unwrap();
        store
            .upsert_session(
                "s-parent",
                Some("parent"),
                "codex",
                None,
                None,
                1,
                None,
                false,
            )
            .unwrap();

        let state = base.join("statev2.sqlite");
        Connection::open(&state)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE projection_projects (project_id TEXT, workspace_root TEXT);
                 CREATE TABLE orchestration_v2_projection_threads (thread_id TEXT, project_id TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_messages (thread_id TEXT, role TEXT, created_at TEXT, payload_json TEXT);
                 CREATE TABLE orchestration_v2_projection_provider_threads (thread_id TEXT, payload_json TEXT);
                 INSERT INTO projection_projects VALUES ('sub', '{nested_str}'), ('main', '{root}');
                 INSERT INTO orchestration_v2_projection_threads VALUES
                    ('parent', 'main', '{{}}'), ('from-us', 'sub', '{{}}'),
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
        sync(&mut store, &state, &ctx, |_, _| Ok(())).unwrap();
        let cache = store.last_t3_sync.as_ref().unwrap();
        assert_eq!(cache.adopted.ids, HashSet::from(["sub-1".to_string()]));
        assert!(
            Some(&cache.stamp) == sync_stamp(store.conn(), &state, &ctx.worktree_roots).as_ref()
        );
        ctx.worktree_roots.push(fs::canonicalize(&wt2).unwrap());
        assert!(
            Some(&cache.stamp) != sync_stamp(store.conn(), &state, &ctx.worktree_roots).as_ref()
        );
        let _ = fs::remove_dir_all(&base);
    }
}
