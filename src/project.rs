use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::SystemTime;

#[derive(Debug, Clone)]
pub struct ProjectContext {
    pub db_path: PathBuf,
    pub canonical_root: PathBuf,
    pub worktree_roots: Vec<PathBuf>,
    pub branch: Option<String>,
    pub git_sha: Option<String>,
    pub is_git: bool,
    git_dir: Option<PathBuf>,
    common_dir: Option<PathBuf>,
    worktrees_mtime: Option<SystemTime>,
}

impl ProjectContext {
    pub fn resolve(dir: Option<&Path>) -> Result<Self, String> {
        let base_dir = match dir {
            Some(p) => p.to_path_buf(),
            None => env::var("REM_PROJECT_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|_| env::current_dir().unwrap_or_else(|_| PathBuf::from("."))),
        };
        let base_dir = fs::canonicalize(&base_dir).unwrap_or(base_dir);

        let env_db_override = env::var("REM_DB_PATH")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let git_info = discover_git_fast(&base_dir).or_else(|| discover_git_subprocess(&base_dir));

        if let Some((toplevel, git_dir, common_dir)) = git_info {
            let canonical_root = fs::canonicalize(&toplevel).unwrap_or(toplevel);

            let db_path = match env_db_override {
                Some(p) => PathBuf::from(p),
                None => common_dir.join("rem.db"),
            };

            let (mut worktree_roots, worktrees_mtime) = read_worktree_roots_fast(&common_dir);
            if !worktree_roots.contains(&canonical_root) {
                worktree_roots.push(canonical_root.clone());
            }
            if !worktree_roots.contains(&base_dir) {
                worktree_roots.push(base_dir.clone());
            }

            let (branch, git_sha) = read_head_info_fast(&git_dir, &common_dir);

            Ok(Self {
                db_path,
                canonical_root,
                worktree_roots,
                branch,
                git_sha,
                is_git: true,
                git_dir: Some(git_dir),
                common_dir: Some(common_dir),
                worktrees_mtime,
            })
        } else {
            let db_path = match env_db_override {
                Some(p) => PathBuf::from(p),
                None => fallback_db_path(&base_dir)?,
            };
            Ok(Self {
                db_path,
                canonical_root: base_dir.clone(),
                worktree_roots: vec![base_dir],
                branch: None,
                git_sha: None,
                is_git: false,
                git_dir: None,
                common_dir: None,
                worktrees_mtime: None,
            })
        }
    }

    pub fn refresh_git_head(&mut self) {
        if let (Some(git_dir), Some(common_dir)) = (&self.git_dir, &self.common_dir) {
            let (branch, git_sha) = read_head_info_fast(git_dir, common_dir);
            self.branch = branch;
            self.git_sha = git_sha;
        }
    }

    pub fn refresh_worktrees(&mut self) {
        let Some(common_dir) = &self.common_dir else {
            return;
        };
        let cur_mtime = fs::metadata(common_dir.join("worktrees"))
            .and_then(|m| m.modified())
            .ok();
        if cur_mtime == self.worktrees_mtime {
            return;
        }
        let (roots, new_mtime) = read_worktree_roots_fast(common_dir);
        self.worktrees_mtime = new_mtime;
        for root in roots {
            if !self.worktree_roots.contains(&root) {
                self.worktree_roots.push(root);
            }
        }
    }
}

/// Fast zero-subprocess git discovery by walking upward for `.git` (dir or file).
/// Falls back to `git` subprocess if `GIT_DIR` / `GIT_WORK_TREE` env overrides are active.
fn discover_git_fast(base_dir: &Path) -> Option<(PathBuf, PathBuf, PathBuf)> {
    if env::var_os("GIT_DIR").is_some() || env::var_os("GIT_WORK_TREE").is_some() {
        return None;
    }
    let mut cur = Some(base_dir);
    while let Some(dir) = cur {
        let dot_git = dir.join(".git");
        let Ok(meta) = fs::symlink_metadata(&dot_git) else {
            cur = dir.parent();
            continue;
        };
        let git_dir = if meta.is_dir() {
            dot_git
        } else if meta.is_file() {
            let text = fs::read_to_string(&dot_git).ok()?;
            let raw = text.trim().strip_prefix("gitdir:")?.trim();
            let p = PathBuf::from(raw);
            if p.is_absolute() { p } else { dir.join(p) }
        } else {
            cur = dir.parent();
            continue;
        };
        let git_dir = fs::canonicalize(&git_dir).unwrap_or(git_dir);
        let common_dir = match fs::read_to_string(git_dir.join("commondir")) {
            Ok(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    git_dir.clone()
                } else {
                    let p = PathBuf::from(trimmed);
                    let abs = if p.is_absolute() { p } else { git_dir.join(p) };
                    fs::canonicalize(&abs).unwrap_or(abs)
                }
            }
            Err(_) => git_dir.clone(),
        };
        return Some((dir.to_path_buf(), git_dir, common_dir));
    }
    None
}

fn discover_git_subprocess(base_dir: &Path) -> Option<(PathBuf, PathBuf, PathBuf)> {
    let raw_common = git_cmd(base_dir, &["rev-parse", "--git-common-dir"])?;
    let p = PathBuf::from(&raw_common);
    let abs = if p.is_absolute() { p } else { base_dir.join(p) };
    let common_dir = fs::canonicalize(&abs).unwrap_or(abs);

    let raw_git = git_cmd(base_dir, &["rev-parse", "--git-dir"]).unwrap_or(raw_common);
    let gp = PathBuf::from(&raw_git);
    let gabs = if gp.is_absolute() { gp } else { base_dir.join(gp) };
    let git_dir = fs::canonicalize(&gabs).unwrap_or(gabs);

    let toplevel = git_cmd(base_dir, &["rev-parse", "--show-toplevel"])
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            common_dir
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| base_dir.to_path_buf())
        });
    Some((toplevel, git_dir, common_dir))
}

fn read_worktree_roots_fast(common_dir: &Path) -> (Vec<PathBuf>, Option<SystemTime>) {
    let mut roots = Vec::new();
    // Main worktree root is the parent of `.git` when non-bare.
    if common_dir.file_name().and_then(|n| n.to_str()) == Some(".git") {
        if let Some(parent) = common_dir.parent() {
            let canon = fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
            roots.push(canon);
        }
    }
    let worktrees_dir = common_dir.join("worktrees");
    let mtime = fs::metadata(&worktrees_dir)
        .and_then(|m| m.modified())
        .ok();
    if let Ok(entries) = fs::read_dir(&worktrees_dir) {
        for entry in entries.flatten() {
            let gitdir_file = entry.path().join("gitdir");
            let Ok(raw) = fs::read_to_string(&gitdir_file) else {
                continue;
            };
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let p = PathBuf::from(trimmed);
            let wt_root = if p.file_name().and_then(|n| n.to_str()) == Some(".git") {
                p.parent().map(Path::to_path_buf).unwrap_or(p)
            } else {
                p
            };
            let canon = fs::canonicalize(&wt_root).unwrap_or(wt_root);
            if !roots.contains(&canon) {
                roots.push(canon);
            }
        }
    }
    (roots, mtime)
}

fn read_head_info_fast(git_dir: &Path, common_dir: &Path) -> (Option<String>, Option<String>) {
    let Ok(head_raw) = fs::read_to_string(git_dir.join("HEAD")) else {
        return (None, None);
    };
    let head = head_raw.trim();
    if let Some(ref_name) = head.strip_prefix("ref:") {
        let ref_name = ref_name.trim();
        let branch = ref_name
            .strip_prefix("refs/heads/")
            .unwrap_or(ref_name)
            .to_string();
        let sha = resolve_ref_sha(git_dir, common_dir, ref_name);
        (Some(branch), sha)
    } else if head.len() >= 12 && head.bytes().all(|b| b.is_ascii_hexdigit()) {
        (None, Some(head[..12].to_string()))
    } else {
        (None, None)
    }
}

fn resolve_ref_sha(git_dir: &Path, common_dir: &Path, ref_name: &str) -> Option<String> {
    // 1. Loose ref in git_dir or common_dir.
    for base in [git_dir, common_dir] {
        if let Ok(raw) = fs::read_to_string(base.join(ref_name)) {
            let s = raw.trim();
            if s.len() >= 12 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Some(s[..12].to_string());
            }
        }
    }
    // 2. Fallback to packed-refs.
    let packed = fs::read_to_string(common_dir.join("packed-refs")).ok()?;
    for line in packed.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('^') {
            continue;
        }
        if let Some((sha, name)) = line.split_once(' ') {
            if name.trim() == ref_name && sha.len() >= 12 {
                return Some(sha[..12].to_string());
            }
        }
    }
    None
}

fn git_cmd(dir: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if s.is_empty() {
        None
    } else {
        Some(s)
    }
}

fn fallback_db_path(dir: &Path) -> Result<PathBuf, String> {
    let home = env::var("HOME").map_err(|_| "HOME env var not set".to_string())?;
    let base = PathBuf::from(home).join(".local/share/rem");
    let slug = dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("project")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect::<String>();
    let hash = fnv1a_64(dir.to_string_lossy().as_bytes());
    Ok(base.join(format!("{slug}-{hash:016x}.db")))
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fnv1a_is_deterministic() {
        assert_eq!(fnv1a_64(b"/tmp/demo"), fnv1a_64(b"/tmp/demo"));
        assert_ne!(fnv1a_64(b"/tmp/a"), fnv1a_64(b"/tmp/b"));
    }
}
