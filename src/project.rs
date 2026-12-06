use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone)]
pub struct ProjectContext {
    pub db_path: PathBuf,
    pub canonical_root: PathBuf,
    pub worktree_roots: Vec<PathBuf>,
    pub branch: Option<String>,
    pub git_sha: Option<String>,
    pub is_git: bool,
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

        if let Some(common_dir) = git_common_dir(&base_dir) {
            // Prefer --show-toplevel so submodules and separate git dirs don't resolve into .git/modules/.
            let toplevel = git_cmd(&base_dir, &["rev-parse", "--show-toplevel"])
                .map(PathBuf::from)
                .map(|p| fs::canonicalize(&p).unwrap_or(p));
            let canonical_root = toplevel.unwrap_or_else(|| {
                common_dir
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| base_dir.clone())
            });
            let canonical_root = fs::canonicalize(&canonical_root).unwrap_or(canonical_root);

            let db_path = match env_db_override {
                Some(p) => PathBuf::from(p),
                None => common_dir.join("rem.db"),
            };

            let mut worktree_roots = git_worktree_roots(&base_dir);
            if !worktree_roots.contains(&canonical_root) {
                worktree_roots.push(canonical_root.clone());
            }
            if !worktree_roots.contains(&base_dir) {
                worktree_roots.push(base_dir.clone());
            }

            let (branch, git_sha) = git_head_info(&base_dir);

            Ok(Self {
                db_path,
                canonical_root,
                worktree_roots,
                branch,
                git_sha,
                is_git: true,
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
            })
        }
    }

    pub fn refresh_git_head(&mut self) {
        if self.is_git {
            let (branch, git_sha) = git_head_info(&self.canonical_root);
            self.branch = branch;
            self.git_sha = git_sha;
        }
    }

    pub fn refresh_worktrees(&mut self) {
        if !self.is_git {
            return;
        }
        for root in git_worktree_roots(&self.canonical_root) {
            if !self.worktree_roots.contains(&root) {
                self.worktree_roots.push(root);
            }
        }
    }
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

fn git_common_dir(dir: &Path) -> Option<PathBuf> {
    let raw = git_cmd(dir, &["rev-parse", "--git-common-dir"])?;
    let p = PathBuf::from(&raw);
    let abs = if p.is_absolute() { p } else { dir.join(p) };
    Some(fs::canonicalize(&abs).unwrap_or(abs))
}

fn git_worktree_roots(dir: &Path) -> Vec<PathBuf> {
    let Some(out) = git_cmd(dir, &["worktree", "list", "--porcelain"]) else {
        return Vec::new();
    };
    let mut roots = Vec::new();
    for line in out.lines() {
        if let Some(rest) = line.strip_prefix("worktree ") {
            let p = PathBuf::from(rest.trim());
            let canon = fs::canonicalize(&p).unwrap_or(p);
            if !roots.contains(&canon) {
                roots.push(canon);
            }
        }
    }
    roots
}

fn git_head_info(dir: &Path) -> (Option<String>, Option<String>) {
    // symbolic-ref works even on a fresh repo with zero commits.
    let branch = git_cmd(dir, &["symbolic-ref", "--short", "HEAD"])
        .or_else(|| git_cmd(dir, &["rev-parse", "--abbrev-ref", "HEAD"]).filter(|b| b != "HEAD"));
    let sha = git_cmd(dir, &["rev-parse", "--short=12", "HEAD"]);
    (branch, sha)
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
