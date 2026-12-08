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
    git_dir: Option<PathBuf>,
    common_dir: Option<PathBuf>,
}

enum FastGitDiscovery {
    Found(PathBuf, PathBuf, PathBuf),
    /// A `.git` marker was found but is broken (e.g. dangling symlink or deleted gitdir);
    /// do not fall back to `git`, which on a broken symlink would walk up into a parent repo.
    NotARepo,
    /// Defer to `git` subprocess (e.g. git env vars set, or no `.git` found so bare repo is possible).
    Fallback,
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

        let git_info = match discover_git_fast(&base_dir) {
            FastGitDiscovery::Found(t, g, c) => Some((t, g, c)),
            FastGitDiscovery::NotARepo => None,
            FastGitDiscovery::Fallback => discover_git_subprocess(&base_dir),
        };

        if let Some((toplevel, git_dir, common_dir)) = git_info {
            let canonical_root = fs::canonicalize(&toplevel).unwrap_or(toplevel);

            let db_path = match env_db_override {
                Some(p) => PathBuf::from(p),
                None => common_dir.join("rem.db"),
            };

            let mut worktree_roots = read_worktree_roots(&canonical_root, &common_dir);
            if !worktree_roots.contains(&canonical_root) {
                worktree_roots.push(canonical_root.clone());
            }
            if !worktree_roots.contains(&base_dir) {
                worktree_roots.push(base_dir.clone());
            }

            let (branch, git_sha) = read_head_info_fast(&canonical_root, &git_dir, &common_dir);

            Ok(Self {
                db_path,
                canonical_root,
                worktree_roots,
                branch,
                git_sha,
                is_git: true,
                git_dir: Some(git_dir),
                common_dir: Some(common_dir),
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
            })
        }
    }

    pub fn refresh_git_head(&mut self) {
        if let (Some(git_dir), Some(common_dir)) = (&self.git_dir, &self.common_dir) {
            let (branch, git_sha) =
                read_head_info_fast(&self.canonical_root, git_dir, common_dir);
            self.branch = branch;
            self.git_sha = git_sha;
        }
    }

    pub fn refresh_worktrees(&mut self) {
        let Some(common_dir) = &self.common_dir else {
            return;
        };
        // Always re-read the small `worktrees/*/gitdir` entries so `git worktree move`
        // (which updates `gitdir` in place without changing `worktrees/` mtime) is detected.
        for root in read_worktree_roots(&self.canonical_root, common_dir) {
            if !self.worktree_roots.contains(&root) {
                self.worktree_roots.push(root);
            }
        }
    }

    /// Stable cross-machine identifier for this project (valid as a git ref path segment).
    /// Zero-subprocess when a git remote URL is configured; falls back to root commit SHA or folder slug.
    pub fn project_key(&self) -> String {
        if let Some(common_dir) = &self.common_dir {
            if let Some(url) = read_remote_url(common_dir) {
                let norm = normalize_git_url(&url);
                if !norm.is_empty() {
                    let tail = norm.rsplit('/').next().unwrap_or("repo");
                    let slug = sanitize_slug(tail, "repo");
                    return format!("{slug}-{:016x}", fnv1a_64(norm.as_bytes()));
                }
            }
            if let Some(sha) = git_root_commit(&self.canonical_root) {
                let name = self
                    .canonical_root
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or("repo");
                let slug = sanitize_slug(name, "repo");
                let short = &sha[..sha.len().min(16)];
                return format!("{slug}-{short}");
            }
        }
        let name = self
            .canonical_root
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("project");
        format!("dir-{}", sanitize_slug(name, "project"))
    }
}

/// Fast zero-subprocess git discovery by walking upward for `.git` (dir, file, or symlink).
/// Falls back to `git` subprocess if git discovery env vars are set.
fn discover_git_fast(base_dir: &Path) -> FastGitDiscovery {
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_CEILING_DIRECTORIES",
        "GIT_DISCOVERY_ACROSS_FILESYSTEM",
    ] {
        if env::var_os(var).is_some() {
            return FastGitDiscovery::Fallback;
        }
    }
    let mut cur = Some(base_dir);
    while let Some(dir) = cur {
        let dot_git = dir.join(".git");
        // Check symlink_metadata first so a broken `.git` symlink stops the upward walk
        // instead of falling back to `git` (which would walk past it into a parent repo).
        if fs::symlink_metadata(&dot_git).is_err() {
            cur = dir.parent();
            continue;
        }
        let Ok(meta) = fs::metadata(&dot_git) else {
            return FastGitDiscovery::NotARepo;
        };
        let git_dir = if meta.is_dir() {
            dot_git
        } else if meta.is_file() {
            let Ok(text) = fs::read_to_string(&dot_git) else {
                return FastGitDiscovery::NotARepo;
            };
            let Some(raw) = text.trim().strip_prefix("gitdir:").map(str::trim) else {
                return FastGitDiscovery::NotARepo;
            };
            let p = PathBuf::from(raw);
            if p.is_absolute() { p } else { dir.join(p) }
        } else {
            return FastGitDiscovery::NotARepo;
        };
        if !git_dir.is_dir() || !git_dir.join("HEAD").is_file() {
            return FastGitDiscovery::NotARepo;
        }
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
        if !common_dir.is_dir() {
            return FastGitDiscovery::NotARepo;
        }
        return FastGitDiscovery::Found(dir.to_path_buf(), git_dir, common_dir);
    }
    FastGitDiscovery::Fallback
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

fn read_worktree_roots(repo_root: &Path, common_dir: &Path) -> Vec<PathBuf> {
    // If `[core] worktree = ...` is configured (submodules, configured separate git dirs),
    // resolve it relative to `common_dir` so the main checkout is included even from a linked worktree.
    if let Some(wt) = read_core_worktree(common_dir) {
        let mut roots = vec![wt];
        for r in read_linked_worktrees(common_dir) {
            if !roots.contains(&r) {
                roots.push(r);
            }
        }
        return roots;
    }
    // Fast zero-subprocess path for standard repos whose common dir is literally `.git`.
    // For bare repos or unconfigured separate git dirs, defer to `git worktree list`.
    if common_dir.file_name().and_then(|n| n.to_str()) != Some(".git") {
        return git_worktree_roots_subprocess(repo_root);
    }
    read_worktree_roots_fast(common_dir)
}

fn read_core_worktree(common_dir: &Path) -> Option<PathBuf> {
    let raw = fs::read_to_string(common_dir.join("config")).ok()?;
    let mut in_core = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            let section = trimmed[1..trimmed.len() - 1].trim();
            in_core = section.eq_ignore_ascii_case("core");
            continue;
        }
        if in_core {
            if let Some((k, v)) = trimmed.split_once('=') {
                if k.trim().eq_ignore_ascii_case("worktree") {
                    let val = v.trim().trim_matches('"');
                    if !val.is_empty() {
                        let p = PathBuf::from(val);
                        let abs = if p.is_absolute() { p } else { common_dir.join(p) };
                        return Some(fs::canonicalize(&abs).unwrap_or(abs));
                    }
                }
            }
        }
    }
    None
}

fn read_worktree_roots_fast(common_dir: &Path) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if let Some(parent) = common_dir.parent() {
        let canon = fs::canonicalize(parent).unwrap_or_else(|_| parent.to_path_buf());
        roots.push(canon);
    }
    for r in read_linked_worktrees(common_dir) {
        if !roots.contains(&r) {
            roots.push(r);
        }
    }
    roots
}

fn read_linked_worktrees(common_dir: &Path) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    let worktrees_dir = common_dir.join("worktrees");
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
            let abs = if p.is_absolute() {
                p
            } else {
                entry.path().join(p)
            };
            let wt_root = if abs.file_name().and_then(|n| n.to_str()) == Some(".git") {
                abs.parent().map(Path::to_path_buf).unwrap_or(abs)
            } else {
                abs
            };
            let canon = fs::canonicalize(&wt_root).unwrap_or(wt_root);
            if !roots.contains(&canon) {
                roots.push(canon);
            }
        }
    }
    roots
}

fn git_worktree_roots_subprocess(dir: &Path) -> Vec<PathBuf> {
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

fn read_head_info_fast(
    repo_root: &Path,
    git_dir: &Path,
    common_dir: &Path,
) -> (Option<String>, Option<String>) {
    // Reftable repos store a placeholder `ref: refs/heads/.invalid` in HEAD; delegate to git.
    if git_dir.join("reftable").is_dir() || common_dir.join("reftable").is_dir() {
        return git_head_info_subprocess(repo_root);
    }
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
        if branch == ".invalid" {
            return git_head_info_subprocess(repo_root);
        }
        let sha = resolve_ref_sha(git_dir, common_dir, ref_name);
        (Some(branch), sha)
    } else if head.len() >= 12 && head.bytes().all(|b| b.is_ascii_hexdigit()) {
        (None, Some(head[..12].to_string()))
    } else {
        (None, None)
    }
}

fn git_head_info_subprocess(dir: &Path) -> (Option<String>, Option<String>) {
    let branch = git_cmd(dir, &["symbolic-ref", "--short", "HEAD"])
        .or_else(|| git_cmd(dir, &["rev-parse", "--abbrev-ref", "HEAD"]).filter(|b| b != "HEAD"));
    let sha = git_cmd(dir, &["rev-parse", "--short=12", "HEAD"]);
    (branch, sha)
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

fn read_remote_url(common_dir: &Path) -> Option<String> {
    let raw = fs::read_to_string(common_dir.join("config")).ok()?;
    let mut cur_remote: Option<String> = None;
    let mut first_url: Option<String> = None;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';') {
            continue;
        }
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            let section = trimmed[1..trimmed.len() - 1].trim();
            cur_remote = section
                .strip_prefix("remote ")
                .or_else(|| section.strip_prefix("REMOTE "))
                .map(|r| r.trim().trim_matches('"').to_string());
            continue;
        }
        if let Some(remote_name) = &cur_remote {
            if let Some((k, v)) = trimmed.split_once('=') {
                if k.trim().eq_ignore_ascii_case("url") {
                    let val = v.trim().trim_matches('"').to_string();
                    if !val.is_empty() {
                        if remote_name == "origin" {
                            return Some(val);
                        }
                        if first_url.is_none() {
                            first_url = Some(val);
                        }
                    }
                }
            }
        }
    }
    first_url
}

fn normalize_git_url(raw: &str) -> String {
    let mut s = raw.trim();
    for scheme in ["ssh://", "https://", "http://", "git://", "file://"] {
        if let Some(rest) = s.strip_prefix(scheme) {
            s = rest;
            break;
        }
    }
    // Strip userinfo (`git@`, `user:pass@`) before the first path separator.
    let first_sep = s.find('/').unwrap_or(s.len());
    if let Some(at) = s[..first_sep].rfind('@') {
        s = &s[at + 1..];
    }
    // Convert SCP syntax `host:org/repo` (no slash before colon) or strip `:port` before `/`.
    let owned = if let Some(colon) = s.find(':') {
        let slash = s.find('/').unwrap_or(s.len());
        if colon < slash {
            let after = &s[colon + 1..slash];
            if !after.is_empty() && after.bytes().all(|b| b.is_ascii_digit()) {
                format!("{}{}", &s[..colon], &s[slash..])
            } else {
                format!("{}/{}", &s[..colon], &s[colon + 1..])
            }
        } else {
            s.to_string()
        }
    } else {
        s.to_string()
    };
    let mut norm = owned.trim_end_matches('/').to_ascii_lowercase();
    if let Some(stripped) = norm.strip_suffix(".git") {
        norm = stripped.trim_end_matches('/').to_string();
    }
    norm
}

fn git_root_commit(dir: &Path) -> Option<String> {
    let out = git_cmd(dir, &["rev-list", "--max-parents=0", "HEAD"])?;
    out.lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .map(|l| l.trim().to_ascii_lowercase())
}

fn sanitize_slug(raw: &str, fallback: &str) -> String {
    let s: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = s.trim_matches('-');
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.chars().take(48).collect()
    }
}

pub(crate) fn fnv1a_64(bytes: &[u8]) -> u64 {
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

    #[test]
    fn broken_dot_git_file_does_not_resolve_as_repo() {
        let base = env::temp_dir().join(format!(
            "rem-broken-git-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&base).unwrap();
        fs::write(base.join(".git"), "gitdir: /nonexistent/deleted/worktree\n").unwrap();
        assert!(matches!(discover_git_fast(&base), FastGitDiscovery::NotARepo));
        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn broken_dot_git_symlink_does_not_pick_parent_repo() {
        let base = env::temp_dir().join(format!(
            "rem-broken-symlink-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let parent_repo = base.join("parent");
        let child = parent_repo.join("child");
        fs::create_dir_all(parent_repo.join(".git")).unwrap();
        fs::write(parent_repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(&child).unwrap();
        std::os::unix::fs::symlink("/nonexistent/deleted/gitdir", child.join(".git")).unwrap();

        let ctx = ProjectContext::resolve(Some(&child)).unwrap();
        assert!(!ctx.is_git, "broken .git symlink must not resolve to parent repo");
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn relative_worktree_gitdir_resolves_against_worktree_admin_dir() {
        let base = env::temp_dir().join(format!(
            "rem-rel-wt-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let common = base.join("main/.git");
        let wt_admin = common.join("worktrees/wt1");
        let wt_root = base.join("wt1");
        fs::create_dir_all(&wt_admin).unwrap();
        fs::create_dir_all(&wt_root).unwrap();
        fs::write(wt_admin.join("gitdir"), "../../../../wt1/.git\n").unwrap();

        let roots = read_worktree_roots_fast(&common);
        let canon_wt = fs::canonicalize(&wt_root).unwrap();
        assert!(roots.contains(&canon_wt));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn refresh_worktrees_detects_in_place_gitdir_move() {
        let base = env::temp_dir().join(format!(
            "rem-move-wt-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let main_dir = base.join("main");
        let wt_admin = main_dir.join(".git/worktrees/wt1");
        let wt_old = base.join("wt-old");
        let wt_new = base.join("wt-new");
        fs::create_dir_all(&wt_admin).unwrap();
        fs::write(main_dir.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(&wt_old).unwrap();
        fs::create_dir_all(&wt_new).unwrap();
        fs::write(
            wt_admin.join("gitdir"),
            format!("{}\n", wt_old.join(".git").display()),
        )
        .unwrap();

        let mut ctx = ProjectContext::resolve(Some(&main_dir)).unwrap();
        let canon_new = fs::canonicalize(&wt_new).unwrap();
        assert!(!ctx.worktree_roots.contains(&canon_new));

        // Simulate `git worktree move` rewriting `gitdir` in place without touching `worktrees/` dir mtime.
        fs::write(
            wt_admin.join("gitdir"),
            format!("{}\n", wt_new.join(".git").display()),
        )
        .unwrap();
        ctx.refresh_worktrees();
        assert!(ctx.worktree_roots.contains(&canon_new));
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn core_worktree_retains_main_checkout_from_linked_worktree() {
        let base = env::temp_dir().join(format!(
            "rem-core-wt-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let main_dir = base.join("main");
        let sep_git = base.join("repo.git");
        let wt_dir = base.join("wt1");
        fs::create_dir_all(&main_dir).unwrap();
        let ok = Command::new("git")
            .args([
                "init",
                "-q",
                "--separate-git-dir",
                sep_git.to_str().unwrap(),
            ])
            .current_dir(&main_dir)
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(ok, "git init --separate-git-dir failed");
        let _ = Command::new("git")
            .args(["config", "core.worktree", main_dir.to_str().unwrap()])
            .current_dir(&main_dir)
            .status();
        let _ = Command::new("git")
            .args([
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "init",
            ])
            .current_dir(&main_dir)
            .status();
        let ok_wt = Command::new("git")
            .args(["worktree", "add", "-q", "-b", "wt-br", wt_dir.to_str().unwrap()])
            .current_dir(&main_dir)
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(ok_wt, "git worktree add failed");

        let ctx = ProjectContext::resolve(Some(&wt_dir)).unwrap();
        let canon_main = fs::canonicalize(&main_dir).unwrap();
        assert!(
            ctx.worktree_roots.contains(&canon_main),
            "expected main checkout {} in {:?}",
            canon_main.display(),
            ctx.worktree_roots
        );
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn normalizes_git_urls_identically_across_protocols() {
        let urls = [
            "git@github.com:JeremiahVuong/rem.git",
            "https://github.com/jeremiahvuong/rem.git",
            "https://github.com/jeremiahvuong/rem/",
            "ssh://git@github.com:22/jeremiahvuong/rem.git",
            "https://token@github.com/jeremiahvuong/rem",
        ];
        for u in urls {
            assert_eq!(normalize_git_url(u), "github.com/jeremiahvuong/rem", "url={u}");
        }
    }
}
