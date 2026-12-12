//! Disposable restart hints. A cache hit can only enrich an existing SQLite cursor.

use super::{Connection, Cursor, CursorMap};
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

type Hints = HashMap<u64, (Option<u64>, Option<u64>)>;
const MAGIC: &[u8; 8] = b"remhint1";

pub(super) fn hash(value: &(impl Hash + ?Sized)) -> u64 {
    let mut h = DefaultHasher::new();
    value.hash(&mut h);
    h.finish()
}

fn key(scope: u64, path: &str, c: &Cursor) -> u64 {
    // New worktrees affect skipped rollouts. Imported prefixes remain verifiable.
    let scope = if c.seq == 0 { scope } else { 0 };
    hash(&(scope, path, c.offset, c.mtime, c.seq))
}

fn path(conn: &Connection) -> Option<PathBuf> {
    let db = conn.path().filter(|p| !p.is_empty() && *p != ":memory:")?;
    Some(PathBuf::from(format!("{db}.hints")))
}

// A custom REM_DB_PATH may have an unrelated neighbor. Never replace it or follow a symlink.
fn open(path: &Path) -> io::Result<fs::File> {
    if !path.symlink_metadata()?.is_file() {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    let mut file = fs::File::open(path)?;
    let mut magic = [0; 8];
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(file)
}

fn read(path: &Path, count: usize) -> Option<Hints> {
    // At most three decimal u64s per entry plus JSON punctuation and a checksum.
    let limit = 10 + count * 80;
    let mut bytes = Vec::new();
    open(path)
        .ok()?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > limit {
        return None;
    }
    let (check, json) = bytes.split_at_checked(8)?;
    if check != hash(json).to_le_bytes() {
        return None;
    }
    serde_json::from_slice(json).ok()
}

pub(super) fn restore(conn: &Connection, scope: u64, rows: &mut CursorMap) {
    let Some(hints) = path(conn).and_then(|p| read(&p, rows.len())) else {
        return;
    };
    for (file, c) in rows {
        if let Some(&pair) = hints.get(&key(scope, file, c)) {
            (c.codex_id_hash, c.fingerprint) = pair;
        }
    }
}

pub(super) fn save(conn: &Connection, scope: u64, rows: &CursorMap) -> io::Result<()> {
    let Some(path) = path(conn) else {
        return Ok(());
    };
    let hints: Hints = rows
        .iter()
        .filter(|(_, c)| c.codex_id_hash.is_some() || c.fingerprint.is_some())
        .map(|(file, c)| (key(scope, file, c), (c.codex_id_hash, c.fingerprint)))
        .collect();
    if hints.is_empty() {
        return Ok(());
    }
    if let Err(e) = open(&path) {
        if e.kind() != io::ErrorKind::NotFound {
            return Err(e);
        }
    }
    let json = serde_json::to_vec(&hints)?;
    let tmp = path.with_extension(format!(
        "hints.{}.{}.tmp",
        std::process::id(),
        crate::db::now_ms()
    ));
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(&tmp)?;
    let write = f
        .write_all(MAGIC)
        .and_then(|_| f.write_all(&hash(&json[..]).to_le_bytes()))
        .and_then(|_| f.write_all(&json));
    drop(f);
    let result = write.and_then(|_| fs::rename(&tmp, path));
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}
