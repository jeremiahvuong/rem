//! Read-only lookups in T3 Code's local state db (`<T3CODE_HOME or ~/.t3>/userdata/statev2.sqlite`).

use crate::db::{native_session_id, now_ms, open_foreign, Store};
use crate::project::ProjectContext;
use crate::sync::{file_mtime_and_len, ProjectMatcher};
use rusqlite::{params, Connection};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::path::{Path, PathBuf};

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

const PROVIDER_OWNERS: &str = "
    WITH refs AS (
        SELECT json_extract(payload_json, '$.nativeThreadRef.nativeId') AS n, thread_id AS t
        FROM orchestration_v2_projection_provider_threads
        WHERE json_valid(payload_json)
          AND typeof(thread_id) = 'text' AND trim(thread_id) <> ''
          AND json_type(payload_json, '$.nativeThreadRef.nativeId') = 'text'
          AND (json_type(payload_json, '$.nativeThreadRef.strength') IS NULL
               OR json_extract(payload_json, '$.nativeThreadRef.strength') = 'strong')
    )
    SELECT n, min(t) FROM refs WHERE trim(n) <> '' GROUP BY n HAVING count(DISTINCT t) = 1";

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
    if now_ms() - db.0.max(wal.map_or(0, |w| w.0)) < 2_000 {
        return None;
    }
    let data_version = conn.query_row("PRAGMA data_version", [], |r| r.get(0)).ok()?;
    Some(SyncStamp {
        db,
        wal,
        data_version,
        writes: conn.total_changes(),
        roots: roots.to_vec(),
    })
}

pub(crate) fn sync(
    store: &mut Store,
    path: &Path,
    ctx: &ProjectContext,
    mut ingest: impl FnMut(&mut Store, &Adopted) -> Result<(), String>,
) -> Result<(), String> {
    let stamp = sync_stamp(store.conn(), path, &ctx.worktree_roots);
    let cached = store.last_t3_sync.take().filter(|c| Some(&c.stamp) == stamp.as_ref());
    if let Some(cache) = &cached {
        ingest(store, &cache.adopted)?;
        if store.conn().total_changes() == cache.stamp.writes {
            store.last_t3_sync = cached;
            return Ok(());
        }
    }
    let snapshot = open_foreign(path).and_then(|db| resolve_owners(&db).map(|m| (db, m)));
    let Some((db, owners)) = snapshot else {
        if cached.is_none() {
            ingest(store, &Adopted::default())?;
        }
        return Ok(());
    };
    let err = |e| format!("T3 reconciliation failed: {e}");
    let mut adopted = match cached {
        Some(cache) => cache.adopted,
        None => {
            let cur = adopted_sessions(store, &owners).map_err(err)?;
            ingest(store, &cur)?;
            cur
        }
    };
    loop {
        try_fill(store, &owners).map_err(err)?;
        let Some(changed) = try_adopt(store, &db, ctx).map_err(err)? else { break };
        if changed == 0 {
            store.last_t3_sync = stamp.map(|s| T3Cache {
                stamp: SyncStamp { writes: store.conn().total_changes(), ..s },
                adopted,
            });
            break;
        }
        adopted = adopted_sessions(store, &owners).map_err(err)?;
        ingest(store, &adopted)?;
    }
    Ok(())
}

pub(crate) fn userdata(home: &Path) -> PathBuf {
    env::var("T3CODE_HOME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(|s| PathBuf::from(s.trim()))
        .unwrap_or_else(|| home.join(".t3"))
        .join("userdata")
}

pub(crate) fn state_db_path(home: &Path) -> PathBuf {
    userdata(home).join("statev2.sqlite")
}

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

fn resolve_owners(t3: &Connection) -> Option<HashMap<String, String>> {
    t3.prepare(PROVIDER_OWNERS)
        .ok()?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .ok()?
        .collect::<rusqlite::Result<_>>()
        .ok()
}

fn adopted_sessions(store: &Store, owners: &HashMap<String, String>) -> rusqlite::Result<Adopted> {
    let mut stmt = store
        .conn()
        .prepare_cached("SELECT thread_id, origin_root FROM adopted_threads WHERE is_remote = 0")?;
    let mut rows = stmt.query([])?;
    let (mut threads, mut adopted) = (HashSet::<String>::new(), Adopted::default());
    while let Some(r) = rows.next()? {
        threads.insert(r.get(0)?);
        adopted.roots.insert(PathBuf::from(r.get::<_, String>(1)?));
    }
    if !threads.is_empty() {
        adopted.ids.extend(owners.iter().filter(|(_, t)| threads.contains(*t)).map(|(id, _)| id.clone()));
    }
    Ok(adopted)
}

fn try_fill(store: &Store, owners: &HashMap<String, String>) -> rusqlite::Result<usize> {
    let mut pairs = Vec::new();
    {
        let mut stmt = store.conn().prepare_cached(
            "SELECT session_id, thread_id FROM sessions WHERE machine_id IS NULL AND session_id NOT GLOB 'rem~*'",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let Ok(id) = r.get_ref(0)?.as_str() else { continue };
            let Some(thread) = owners.get(native_session_id(id)) else { continue };
            if r.get_ref(1)?.as_str().ok() != Some(thread.as_str()) {
                pairs.push((id.to_owned(), thread.clone()));
            }
        }
    }
    write_pairs(store, "UPDATE sessions SET thread_id = ?2 WHERE session_id = ?1", &pairs)
}

fn try_adopt(store: &Store, t3: &Connection, ctx: &ProjectContext) -> rusqlite::Result<Option<usize>> {
    let ids = |sql| {
        store
            .conn()
            .prepare_cached(sql)?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<HashSet<String>>>()
    };
    let claimed = ids("SELECT DISTINCT thread_id FROM sessions WHERE machine_id IS NULL AND session_id NOT GLOB 'rem~*' AND trim(thread_id) <> ''")?;
    let mut ours = ids("SELECT thread_id FROM adopted_threads WHERE is_remote = 0 AND trim(thread_id) <> ''")?;
    if claimed.is_empty() && ours.is_empty() {
        return Ok(Some(0));
    }
    let Some(new) = (|| -> Option<Vec<(String, String)>> {
        let mut matcher = ProjectMatcher::new(ctx);
        let mut children = HashMap::<String, Vec<(String, String)>>::new();
        let mut stmt = t3.prepare(FIRST_SENDERS).ok()?;
        let mut rows = stmt.query([]).ok()?;
        while let Some(r) = rows.next().ok()? {
            let text = |i| r.get_ref(i).ok()?.as_str().ok().filter(|s| !s.trim().is_empty());
            let (Some(thread), Some(root)) = (text(0), text(2)) else { continue };
            if ours.contains(thread) {
                continue;
            }
            if claimed.contains(thread) && matcher.matches(root) {
                ours.insert(thread.into());
            } else if let Some(sender) = text(1) {
                children.entry(sender.into()).or_default().push((thread.into(), root.into()));
            }
        }
        let (mut pending, mut new) = (ours.iter().cloned().collect::<Vec<_>>(), Vec::new());
        while let Some(parent) = pending.pop() {
            for (thread, root) in children.remove(&parent).into_iter().flatten() {
                if ours.insert(thread.clone()) {
                    pending.push(thread.clone());
                    if !matcher.matches(&root) {
                        new.push((thread, root));
                    }
                }
            }
        }
        Some(new)
    })() else {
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

fn write_pairs(store: &Store, sql: &str, pairs: &[(String, String)]) -> rusqlite::Result<usize> {
    if pairs.is_empty() {
        return Ok(0);
    }
    let tx = store.conn().unchecked_transaction()?;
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
