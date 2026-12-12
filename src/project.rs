use std::env;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

#[derive(Debug, Clone)]
pub struct ProjectContext {
    pub db_path: PathBuf,
    pub canonical_root: PathBuf,
    pub worktree_roots: Vec<PathBuf>,
    pub branch: Option<String>,
    pub git_sha: Option<String>,
    pub is_git: bool,
    pub db_is_override: bool,
    git_dir: Option<PathBuf>,
    common_dir: Option<PathBuf>,
    checkout_root: Option<PathBuf>,
    explicit_worktree: Option<PathBuf>,
    claude_hint_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RepoAt {
    Absent,
    Broken,
    Worktree { git_dir: PathBuf, common_dir: PathBuf },
    GitDir { git_dir: PathBuf, common_dir: PathBuf },
}

enum FastGitDiscovery {
    Found {
        toplevel: Option<PathBuf>,
        git_dir: PathBuf,
        common_dir: PathBuf,
    },
    /// A `.git` marker was found but is broken (e.g. dangling symlink, deleted gitdir,
    /// or permission error); do not fall back to `git`, which would walk up into a parent repo.
    NotARepo,
    /// Defer to `git` subprocess (e.g. git env vars set, or no marker found).
    Fallback,
}

impl ProjectContext {
    pub fn resolve(dir: Option<&Path>) -> Result<Self, String> {
        let base_dir = match dir {
            Some(p) => p.to_path_buf(),
            None => env::var("REM_PROJECT_DIR")
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(| | env::current_dir().unwrap_or_else(|_| PathBuf::from("."))),
        };
        let base_dir = canonicalize_best_effort(&base_dir).unwrap_or(base_dir);

        let env_db_override = env::var("REM_DB_PATH")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
            .map(|p| canonicalize_best_effort(&p).unwrap_or(p));
        let db_is_override = env_db_override.is_some();

        let git_info = match discover_git_fast(&base_dir) {
            FastGitDiscovery::Found {
                toplevel,
                git_dir,
                common_dir,
            } => Some((toplevel, git_dir, common_dir, None)),
            FastGitDiscovery::NotARepo => None,
            FastGitDiscovery::Fallback => discover_git_subprocess(&base_dir),
        };

        if let Some((toplevel, git_dir, common_dir, explicit_worktree)) = git_info {
            let checkout_root = toplevel
                .map(|t| fs::canonicalize(&t).unwrap_or(t))
                .filter(|t| verify_checkout(t, &common_dir, explicit_worktree.as_deref()));
            let canonical_root = checkout_root.clone().unwrap_or_else(|| common_dir.clone());

            let db_path = match env_db_override {
                Some(p) => p,
                None => common_dir.join("rem.db"),
            };

            let worktree_roots =
                read_worktree_roots(&common_dir, checkout_root.as_deref(), explicit_worktree.as_deref());
            let (branch, git_sha) = read_head_info_fast(&git_dir, &common_dir);

            let mut ctx = Self {
                db_path,
                canonical_root,
                worktree_roots,
                branch,
                git_sha,
                is_git: true,
                db_is_override,
                git_dir: Some(git_dir),
                common_dir: Some(common_dir),
                checkout_root,
                explicit_worktree,
                claude_hint_dir: None,
            };
            if !ctx.worktree_roots.contains(&base_dir) && ctx.owns(&base_dir) {
                ctx.claude_hint_dir = Some(base_dir);
            }
            Ok(ctx)
        } else {
            let db_path = match env_db_override {
                Some(p) => p,
                None => fallback_db_path(&base_dir)?,
            };
            let worktree_roots = if base_dir.is_dir() {
                vec![base_dir.clone()]
            } else {
                Vec::new()
            };
            Ok(Self {
                db_path,
                canonical_root: base_dir,
                worktree_roots,
                branch: None,
                git_sha: None,
                is_git: false,
                db_is_override,
                git_dir: None,
                common_dir: None,
                checkout_root: None,
                explicit_worktree: None,
                claude_hint_dir: None,
            })
        }
    }

    pub fn owner_key(&self) -> String {
        match &self.common_dir {
            Some(common) => format!("git:{}", common.display()),
            None => format!("dir:{}", self.canonical_root.display()),
        }
    }

    pub(crate) fn claude_hint_dir(&self) -> Option<&Path> {
        self.claude_hint_dir.as_deref()
    }

    pub fn refresh_git_head(&mut self) {
        if let (Some(git_dir), Some(common_dir)) = (&self.git_dir, &self.common_dir) {
            let (branch, git_sha) = read_head_info_fast(git_dir, common_dir);
            self.branch = branch;
            self.git_sha = git_sha;
        }
    }

    pub fn refresh_worktrees(&mut self) {
        if let Some(common_dir) = &self.common_dir {
            // Always replace with freshly verified live roots so removed/moved/reused
            // worktrees are immediately revoked and in-place `git worktree move` is detected.
            self.worktree_roots = read_worktree_roots(
                common_dir,
                self.checkout_root.as_deref(),
                self.explicit_worktree.as_deref(),
            );
        } else {
            self.worktree_roots = if self.canonical_root.is_dir()
                && !matches!(
                    repo_at(&self.canonical_root),
                    RepoAt::Worktree { .. } | RepoAt::GitDir { .. }
                ) {
                vec![self.canonical_root.clone()]
            } else {
                Vec::new()
            };
        }
    }

    /// Strict ownership check for a transcript CWD or workspace path.
    /// Rejects empty, relative, missing, symlink-escaped, broken-marker, submodule,
    /// nested-repo, and bare-admin paths.
    pub fn owns(&self, path: &Path) -> bool {
        if path.as_os_str().is_empty() || !path.is_absolute() {
            return false;
        }
        let Ok(canon) = fs::canonicalize(path) else {
            return false;
        };
        if !canon.is_dir() {
            return false;
        }
        let Some(root) = self
            .worktree_roots
            .iter()
            .filter(|r| canon == **r || canon.starts_with(r))
            .max_by_key(|r| r.as_os_str().len())
        else {
            return false;
        };
        if canon == *root {
            return true;
        }
        // Walk ancestors strictly below `root` to reject submodules, nested repos,
        // nested bare repos, and broken `.git` markers.
        let mut cur = Some(canon.as_path());
        while let Some(dir) = cur {
            if dir == root.as_path() {
                break;
            }
            match repo_at(dir) {
                RepoAt::Absent => cur = dir.parent(),
                RepoAt::Broken => return false,
                RepoAt::Worktree { common_dir, .. } | RepoAt::GitDir { common_dir, .. } => {
                    return self.common_dir.as_deref() == Some(common_dir.as_path());
                }
            }
        }
        true
    }

    /// Whether an MCP caller-supplied `project_dir` belongs to this server's project.
    pub fn accepts_mcp_dir(&self, path: &Path) -> bool {
        if self.owns(path) {
            return true;
        }
        // Allow referencing the bare repo's own admin dir when the server itself is pinned to it.
        if self.common_dir.as_deref() == Some(self.canonical_root.as_path()) && path.is_absolute() {
            if let Ok(canon) = fs::canonicalize(path) {
                return canon == self.canonical_root;
            }
        }
        false
    }
}

/// Canonicalize `path` if it exists; otherwise canonicalize its nearest existing ancestor
/// and re-append the remaining normal components. Returns `None` on empty paths or ambiguous
/// `..` traversal in the unresolved suffix.
pub(crate) fn canonicalize_best_effort(path: &Path) -> Option<PathBuf> {
    if path.as_os_str().is_empty() {
        return None;
    }
    if let Ok(canon) = fs::canonicalize(path) {
        return Some(canon);
    }
    let mut missing = Vec::new();
    let mut cur = path;
    loop {
        if let Ok(canon) = fs::canonicalize(cur) {
            let mut out = canon;
            for seg in missing.into_iter().rev() {
                out.push(seg);
            }
            return Some(out);
        }
        let mut comps = cur.components();
        match comps.next_back()? {
            Component::Normal(seg) => missing.push(seg.to_os_string()),
            Component::CurDir => {}
            _ => return None,
        }
        cur = comps.as_path();
    }
}

/// Inspect `dir` for a `.git` worktree marker or bare/git-dir structure (zero subprocesses).
pub(crate) fn repo_at(dir: &Path) -> RepoAt {
    let dot_git = dir.join(".git");
    match fs::symlink_metadata(&dot_git) {
        Ok(_) => {
            let Ok(meta) = fs::metadata(&dot_git) else {
                return RepoAt::Broken;
            };
            let git_dir = if meta.is_dir() {
                dot_git
            } else if meta.is_file() {
                let Ok(text) = fs::read_to_string(&dot_git) else {
                    return RepoAt::Broken;
                };
                let Some(raw) = text.trim().strip_prefix("gitdir:").map(str::trim) else {
                    return RepoAt::Broken;
                };
                if raw.is_empty() {
                    return RepoAt::Broken;
                }
                let p = PathBuf::from(raw);
                if p.is_absolute() { p } else { dir.join(p) }
            } else {
                return RepoAt::Broken;
            };
            match resolve_git_and_common(&git_dir) {
                Some((git_dir, common_dir)) => RepoAt::Worktree { git_dir, common_dir },
                None => RepoAt::Broken,
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            if is_bare_or_git_dir(dir) {
                match resolve_git_and_common(dir) {
                    Some((git_dir, common_dir)) => RepoAt::GitDir { git_dir, common_dir },
                    None => RepoAt::Broken,
                }
            } else {
                RepoAt::Absent
            }
        }
        // Permission errors or non-directory traversal must stop upward discovery.
        Err(_) => RepoAt::Broken,
    }
}

fn is_bare_or_git_dir(dir: &Path) -> bool {
    if !dir.join("HEAD").is_file() {
        return false;
    }
    if dir.join("commondir").is_file() {
        return true;
    }
    dir.join("objects").is_dir() && (dir.join("refs").is_dir() || dir.join("reftable").is_dir())
}

fn resolve_git_and_common(git_dir: &Path) -> Option<(PathBuf, PathBuf)> {
    if !git_dir.is_dir() || !git_dir.join("HEAD").is_file() {
        return None;
    }
    let git_dir = fs::canonicalize(git_dir).ok()?;
    let common_dir = match fs::read_to_string(git_dir.join("commondir")) {
        Ok(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                git_dir.clone()
            } else {
                let p = PathBuf::from(trimmed);
                let abs = if p.is_absolute() { p } else { git_dir.join(p) };
                fs::canonicalize(&abs).ok()?
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => git_dir.clone(),
        Err(_) => return None,
    };
    if !common_dir.is_dir() {
        return None;
    }
    Some((git_dir, common_dir))
}

/// Fast zero-subprocess git discovery by walking upward for `.git` or bare git-dir markers.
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
        match repo_at(dir) {
            RepoAt::Absent => cur = dir.parent(),
            RepoAt::Broken => return FastGitDiscovery::NotARepo,
            RepoAt::Worktree { git_dir, common_dir } => {
                return FastGitDiscovery::Found {
                    toplevel: Some(dir.to_path_buf()),
                    git_dir,
                    common_dir,
                };
            }
            RepoAt::GitDir { git_dir, common_dir } => {
                return FastGitDiscovery::Found {
                    toplevel: None,
                    git_dir,
                    common_dir,
                };
            }
        }
    }
    FastGitDiscovery::Fallback
}

fn discover_git_subprocess(
    base_dir: &Path,
) -> Option<(Option<PathBuf>, PathBuf, PathBuf, Option<PathBuf>)> {
    let raw_common = git_cmd(base_dir, &["rev-parse", "--git-common-dir"])?;
    let p = PathBuf::from(&raw_common);
    let abs = if p.is_absolute() { p } else { base_dir.join(p) };
    let common_dir = fs::canonicalize(&abs).unwrap_or(abs);

    let raw_git = git_cmd(base_dir, &["rev-parse", "--git-dir"]).unwrap_or(raw_common);
    let gp = PathBuf::from(&raw_git);
    let gabs = if gp.is_absolute() { gp } else { base_dir.join(gp) };
    let git_dir = fs::canonicalize(&gabs).unwrap_or(gabs);

    let has_git_work_tree = env::var("GIT_WORK_TREE")
        .ok()
        .is_some_and(|s| !s.trim().is_empty());
    let (core_wt, _is_bare) = read_core_config(&common_dir);

    let raw_toplevel = git_cmd(base_dir, &["rev-parse", "--show-toplevel"])
        .map(PathBuf::from)
        .and_then(|p| fs::canonicalize(&p).ok());

    // Never trust an unverified `--show-toplevel`: detached `GIT_DIR` causes git to report
    // the invocation CWD as toplevel even when it is unrelated to the repository.
    let explicit_worktree = if has_git_work_tree {
        raw_toplevel.clone().filter(|t| is_non_foreign_dir(t, &common_dir))
    } else {
        core_wt.filter(|t| is_non_foreign_dir(t, &common_dir))
    };

    let toplevel = raw_toplevel.filter(|t| verify_checkout(t, &common_dir, explicit_worktree.as_deref()));

    Some((toplevel, git_dir, common_dir, explicit_worktree))
}

fn is_non_foreign_dir(dir: &Path, common_dir: &Path) -> bool {
    if !dir.is_dir() {
        return false;
    }
    match repo_at(dir) {
        RepoAt::Absent => true,
        RepoAt::Worktree { common_dir: c, .. } => c == common_dir,
        RepoAt::Broken | RepoAt::GitDir { .. } => false,
    }
}

fn verify_checkout(dir: &Path, common_dir: &Path, explicit_worktree: Option<&Path>) -> bool {
    if !dir.is_dir() {
        return false;
    }
    if explicit_worktree == Some(dir) {
        return is_non_foreign_dir(dir, common_dir);
    }
    matches!(repo_at(dir), RepoAt::Worktree { common_dir: c, .. } if c == common_dir)
}

fn push_unique(roots: &mut Vec<PathBuf>, p: PathBuf) {
    if !roots.contains(&p) {
        roots.push(p);
    }
}

fn read_worktree_roots(
    common_dir: &Path,
    checkout_root: Option<&Path>,
    explicit_worktree: Option<&Path>,
) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    let (core_wt, is_bare) = read_core_config(common_dir);

    // 1. Explicit GIT_WORK_TREE or configured `[core] worktree` (including markerless layouts).
    if let Some(wt) = explicit_worktree {
        if is_non_foreign_dir(wt, common_dir) {
            push_unique(&mut roots, wt.to_path_buf());
        }
    }
    if let Some(wt) = core_wt {
        if is_non_foreign_dir(&wt, common_dir) {
            push_unique(&mut roots, wt);
        }
    }

    // 2. Standard non-bare repo whose common dir is `.git`: verify its parent checkout.
    if !is_bare && common_dir.file_name().and_then(|n| n.to_str()) == Some(".git") {
        if let Some(parent) = common_dir.parent() {
            if let Ok(canon) = fs::canonicalize(parent) {
                if verify_checkout(&canon, common_dir, explicit_worktree) {
                    push_unique(&mut roots, canon);
                }
            }
        }
    }

    // 3. Verified checkout root (e.g. separate git dir without `core.worktree`).
    if let Some(tl) = checkout_root {
        if verify_checkout(tl, common_dir, explicit_worktree) {
            push_unique(&mut roots, tl.to_path_buf());
        }
    }

    // 4. Verified linked worktree registrations (`common_dir/worktrees/*/gitdir`).
    for r in read_linked_worktrees(common_dir) {
        push_unique(&mut roots, r);
    }

    // 5. Unconfigured non-bare separate git dirs: consult `git worktree list --porcelain`
    //    and validate every candidate (excluding `bare` and `prunable` entries).
    if !is_bare
        && roots.is_empty()
        && common_dir.file_name().and_then(|n| n.to_str()) != Some(".git")
    {
        for r in git_worktree_roots_subprocess(common_dir, explicit_worktree) {
            push_unique(&mut roots, r);
        }
    }

    roots
}

fn read_core_config(common_dir: &Path) -> (Option<PathBuf>, bool) {
    let Ok(raw) = fs::read_to_string(common_dir.join("config")) else {
        return (None, false);
    };
    let mut in_core = false;
    let mut worktree = None;
    let mut is_bare = false;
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
                let key = k.trim();
                let val = v.trim().trim_matches('"');
                if key.eq_ignore_ascii_case("worktree") && !val.is_empty() {
                    let p = PathBuf::from(val);
                    let abs = if p.is_absolute() { p } else { common_dir.join(p) };
                    worktree = fs::canonicalize(&abs).ok();
                } else if key.eq_ignore_ascii_case("bare") {
                    is_bare = matches!(
                        val.to_ascii_lowercase().as_str(),
                        "true" | "yes" | "on" | "1"
                    );
                }
            }
        }
    }
    (worktree, is_bare)
}

fn read_linked_worktrees(common_dir: &Path) -> Vec<PathBuf> {
    let mut roots = Vec::new();
    let worktrees_dir = common_dir.join("worktrees");
    if let Ok(entries) = fs::read_dir(&worktrees_dir) {
        for entry in entries.flatten() {
            let admin_dir = entry.path();
            let Ok(admin_canon) = fs::canonicalize(&admin_dir) else {
                continue;
            };
            let gitdir_file = admin_dir.join("gitdir");
            let Ok(raw) = fs::read_to_string(&gitdir_file) else {
                continue;
            };
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let p = PathBuf::from(trimmed);
            let abs = if p.is_absolute() { p } else { admin_dir.join(p) };
            let wt_root = if abs.file_name().and_then(|n| n.to_str()) == Some(".git") {
                abs.parent().map(Path::to_path_buf).unwrap_or(abs)
            } else {
                abs
            };
            let Ok(canon) = fs::canonicalize(&wt_root) else {
                continue;
            };
            if !canon.is_dir() {
                continue;
            }
            // Reciprocal check: the worktree's `.git` must resolve back to this admin dir
            // and this canonical common dir.
            if matches!(
                repo_at(&canon),
                RepoAt::Worktree { git_dir, common_dir: c }
                    if git_dir == admin_canon && c == common_dir
            ) && !roots.contains(&canon)
            {
                roots.push(canon);
            }
        }
    }
    roots
}

fn git_worktree_roots_subprocess(
    common_dir: &Path,
    explicit_worktree: Option<&Path>,
) -> Vec<PathBuf> {
    let Some(out) = git_cmd(common_dir, &["worktree", "list", "--porcelain"]) else {
        return Vec::new();
    };
    let mut roots = Vec::new();
    let mut cur_path: Option<PathBuf> = None;
    let mut is_bare = false;
    let mut is_prunable = false;
    let mut flush = |path: &mut Option<PathBuf>, bare: &mut bool, prunable: &mut bool| {
        if let Some(p) = path.take() {
            if !*bare && !*prunable {
                if let Ok(canon) = fs::canonicalize(&p) {
                    if verify_checkout(&canon, common_dir, explicit_worktree)
                        && !roots.contains(&canon)
                    {
                        roots.push(canon);
                    }
                }
            }
        }
        *bare = false;
        *prunable = false;
    };
    for line in out.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            flush(&mut cur_path, &mut is_bare, &mut is_prunable);
        } else if let Some(rest) = trimmed.strip_prefix("worktree ") {
            flush(&mut cur_path, &mut is_bare, &mut is_prunable);
            cur_path = Some(PathBuf::from(rest.trim()));
        } else if trimmed == "bare" {
            is_bare = true;
        } else if trimmed == "prunable" || trimmed.starts_with("prunable ") {
            is_prunable = true;
        }
    }
    flush(&mut cur_path, &mut is_bare, &mut is_prunable);
    roots
}

fn read_head_info_fast(git_dir: &Path, common_dir: &Path) -> (Option<String>, Option<String>) {
    // Reftable repos store a placeholder `ref: refs/heads/.invalid` in HEAD; delegate to git.
    if git_dir.join("reftable").is_dir() || common_dir.join("reftable").is_dir() {
        return git_head_info_subprocess(git_dir);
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
            return git_head_info_subprocess(git_dir);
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
        fs::write(common.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::write(wt_admin.join("HEAD"), "ref: refs/heads/wt1\n").unwrap();
        fs::write(wt_admin.join("commondir"), "../..\n").unwrap();
        fs::write(wt_admin.join("gitdir"), "../../../../wt1/.git\n").unwrap();
        fs::write(wt_root.join(".git"), "gitdir: ../main/.git/worktrees/wt1\n").unwrap();

        let canon_common = fs::canonicalize(&common).unwrap();
        let roots = read_linked_worktrees(&canon_common);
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
        fs::write(wt_admin.join("HEAD"), "ref: refs/heads/wt1\n").unwrap();
        fs::write(wt_admin.join("commondir"), "../..\n").unwrap();
        fs::create_dir_all(&wt_old).unwrap();
        fs::create_dir_all(&wt_new).unwrap();
        fs::write(
            wt_admin.join("gitdir"),
            format!("{}\n", wt_old.join(".git").display()),
        )
        .unwrap();
        fs::write(
            wt_old.join(".git"),
            format!("gitdir: {}\n", wt_admin.display()),
        )
        .unwrap();

        let mut ctx = ProjectContext::resolve(Some(&main_dir)).unwrap();
        let canon_old = fs::canonicalize(&wt_old).unwrap();
        let canon_new = fs::canonicalize(&wt_new).unwrap();
        assert!(ctx.worktree_roots.contains(&canon_old));
        assert!(!ctx.worktree_roots.contains(&canon_new));

        // Simulate `git worktree move` rewriting `gitdir` in place and moving `.git` to wt-new.
        let _ = fs::remove_file(wt_old.join(".git"));
        fs::write(
            wt_new.join(".git"),
            format!("gitdir: {}\n", wt_admin.display()),
        )
        .unwrap();
        fs::write(
            wt_admin.join("gitdir"),
            format!("{}\n", wt_new.join(".git").display()),
        )
        .unwrap();
        ctx.refresh_worktrees();
        assert!(ctx.worktree_roots.contains(&canon_new));
        assert!(!ctx.worktree_roots.contains(&canon_old));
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

    fn git_ok(dir: &Path, args: &[&str]) {
        let status = Command::new("git")
            .args(args)
            .current_dir(dir)
            .status()
            .expect("git command failed to spawn");
        assert!(status.success(), "git {args:?} failed in {}", dir.display());
    }

    fn git_init_commit(dir: &Path) {
        fs::create_dir_all(dir).unwrap();
        git_ok(dir, &["init", "-q"]);
        git_ok(
            dir,
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "init",
            ],
        );
    }

    #[test]
    fn bare_repo_excludes_parent_and_admin_dir_and_stops_walk_inside_outer_repo() {
        let base = env::temp_dir().join(format!(
            "rem-bare-iso-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let outer = base.join("outer");
        git_init_commit(&outer);

        let srv = outer.join("srv");
        let bare = srv.join("inner.git");
        let sibling = srv.join("sibling");
        let wt = base.join("inner-wt");
        fs::create_dir_all(&bare).unwrap();
        fs::create_dir_all(&sibling).unwrap();
        git_ok(&bare, &["init", "-q", "--bare"]);

        // Bare repo inside an outer repo resolves to itself, never the outer repo or parent dir.
        let mut bare_ctx = ProjectContext::resolve(Some(&bare)).unwrap();
        let canon_bare = fs::canonicalize(&bare).unwrap();
        let canon_srv = fs::canonicalize(&srv).unwrap();
        let canon_sibling = fs::canonicalize(&sibling).unwrap();
        assert!(bare_ctx.is_git);
        assert_eq!(bare_ctx.canonical_root, canon_bare);
        assert_eq!(bare_ctx.db_path, canon_bare.join("rem.db"));
        assert!(bare_ctx.worktree_roots.is_empty());
        assert!(!bare_ctx.owns(&canon_srv));
        assert!(!bare_ctx.owns(&canon_sibling));
        assert!(!bare_ctx.owns(&canon_bare));
        assert!(bare_ctx.accepts_mcp_dir(&canon_bare));
        assert!(!bare_ctx.accepts_mcp_dir(&canon_srv));

        // Outer repo does not own the nested bare repo.
        let outer_ctx = ProjectContext::resolve(Some(&outer)).unwrap();
        assert!(!outer_ctx.owns(&canon_bare));
        assert!(!outer_ctx.owns(&canon_bare.join("objects")));

        // Seed a commit via a linked worktree and verify bare repo discovers only linked checkouts.
        git_ok(
            &bare,
            &["worktree", "add", "-q", "--orphan", "-b", "main", wt.to_str().unwrap()],
        );
        bare_ctx.refresh_worktrees();
        let canon_wt = fs::canonicalize(&wt).unwrap();
        let wt_sub = canon_wt.join("src");
        fs::create_dir_all(&wt_sub).unwrap();
        assert_eq!(bare_ctx.worktree_roots, vec![canon_wt.clone()]);
        assert!(bare_ctx.owns(&canon_wt));
        assert!(bare_ctx.owns(&wt_sub));
        assert!(!bare_ctx.owns(&canon_bare));
        assert!(!bare_ctx.owns(&canon_sibling));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn worktree_deletion_stale_entry_and_reuse_revoke_ownership() {
        let base = env::temp_dir().join(format!(
            "rem-wt-reuse-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let repo_a = base.join("repo-a");
        let wt = base.join("wt-slot");
        git_init_commit(&repo_a);
        git_ok(&repo_a, &["worktree", "add", "-q", "-b", "br1", wt.to_str().unwrap()]);

        let mut ctx = ProjectContext::resolve(Some(&repo_a)).unwrap();
        let canon_wt = fs::canonicalize(&wt).unwrap();
        assert!(ctx.worktree_roots.contains(&canon_wt));
        assert!(ctx.owns(&canon_wt));

        // 1. Delete via rm -rf leaving a stale unpruned `.git/worktrees/wt-slot/gitdir`.
        fs::remove_dir_all(&wt).unwrap();
        ctx.refresh_worktrees();
        assert!(!ctx.worktree_roots.contains(&canon_wt));
        assert!(!ctx.owns(&canon_wt));

        // 2. Reuse path as an unrelated plain directory.
        fs::create_dir_all(&wt).unwrap();
        ctx.refresh_worktrees();
        assert!(!ctx.worktree_roots.contains(&canon_wt));
        assert!(!ctx.owns(&canon_wt));

        // 3. Reuse path as an unrelated git repo.
        git_init_commit(&wt);
        ctx.refresh_worktrees();
        assert!(!ctx.worktree_roots.contains(&canon_wt));
        assert!(!ctx.owns(&canon_wt));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn owns_enforces_submodules_nested_repos_symlinks_and_missing_paths() {
        let base = env::temp_dir().join(format!(
            "rem-owns-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let repo = base.join("repo");
        let outside = base.join("outside");
        git_init_commit(&repo);
        fs::create_dir_all(&outside).unwrap();

        let subdir = repo.join("src/deep");
        fs::create_dir_all(&subdir).unwrap();

        // Nested standalone git repo.
        let nested = repo.join("nested");
        git_init_commit(&nested);

        // Nested bare repo.
        let nested_bare = repo.join("nested.git");
        fs::create_dir_all(&nested_bare).unwrap();
        git_ok(&nested_bare, &["init", "-q", "--bare"]);

        // Synthetic submodule pointing to `.git/modules/sub`.
        let sub_mod_git = repo.join(".git/modules/sub");
        let sub_dir = repo.join("deps/sub");
        fs::create_dir_all(&sub_mod_git).unwrap();
        fs::write(sub_mod_git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(sub_dir.join("lib")).unwrap();
        fs::write(sub_dir.join(".git"), "gitdir: ../../.git/modules/sub\n").unwrap();

        // Nested linked worktree of the SAME repo.
        let nested_wt = repo.join(".worktrees/wt1");
        fs::create_dir_all(repo.join(".worktrees")).unwrap();
        git_ok(&repo, &["worktree", "add", "-q", "-b", "nested-br", nested_wt.to_str().unwrap()]);
        let nested_wt_sub = nested_wt.join("pkg");
        fs::create_dir_all(&nested_wt_sub).unwrap();

        // Broken `.git` file inside repo.
        let broken = repo.join("broken");
        fs::create_dir_all(broken.join("child")).unwrap();
        fs::write(broken.join(".git"), "gitdir: /nonexistent/broken\n").unwrap();

        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&outside, repo.join("escape")).unwrap();
            std::os::unix::fs::symlink(&repo, base.join("alias-repo")).unwrap();
        }

        let ctx = ProjectContext::resolve(Some(&repo)).unwrap();
        assert!(ctx.owns(&repo));
        assert!(ctx.owns(&subdir));
        assert!(ctx.owns(&nested_wt));
        assert!(ctx.owns(&nested_wt_sub));

        assert!(!ctx.owns(Path::new("")));
        assert!(!ctx.owns(Path::new("src/deep")));
        assert!(!ctx.owns(&repo.join("does-not-exist")));
        assert!(!ctx.owns(&nested));
        assert!(!ctx.owns(&nested_bare));
        assert!(!ctx.owns(&sub_dir));
        assert!(!ctx.owns(&sub_dir.join("lib")));
        assert!(!ctx.owns(&broken));
        assert!(!ctx.owns(&broken.join("child")));

        #[cfg(unix)]
        {
            assert!(!ctx.owns(&repo.join("escape")));
            assert!(ctx.owns(&base.join("alias-repo/src/deep")));
            assert!(!ctx.owns(&base.join("alias-repo/missing")));
            // canonicalize_best_effort normalizes alias + missing leaf, rejects `..` in missing tail.
            let norm = canonicalize_best_effort(&base.join("alias-repo/missing")).unwrap();
            assert_eq!(norm, fs::canonicalize(&repo).unwrap().join("missing"));
            assert!(canonicalize_best_effort(&base.join("alias-repo/missing/../outside")).is_none());
        }

        // Non-git parent rejects nested git repo, nested bare repo, and broken `.git`.
        let nongit = base.join("nongit");
        fs::create_dir_all(nongit.join("ok")).unwrap();
        git_init_commit(&nongit.join("inner-git"));
        let ng_bare = nongit.join("inner-bare.git");
        fs::create_dir_all(&ng_bare).unwrap();
        git_ok(&ng_bare, &["init", "-q", "--bare"]);
        let ng_broken = nongit.join("bad");
        fs::create_dir_all(&ng_broken).unwrap();
        fs::write(ng_broken.join(".git"), "gitdir: /nope\n").unwrap();

        let ng_ctx = ProjectContext::resolve(Some(&nongit)).unwrap();
        assert!(!ng_ctx.is_git);
        assert!(ng_ctx.owns(&nongit));
        assert!(ng_ctx.owns(&nongit.join("ok")));
        assert!(!ng_ctx.owns(&nongit.join("inner-git")));
        assert!(!ng_ctx.owns(&ng_bare));
        assert!(!ng_ctx.owns(&ng_broken));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn separate_git_dir_and_relative_markerless_core_worktree() {
        let base = env::temp_dir().join(format!(
            "rem-sep-rel-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        // Unconfigured separate git dir: resolving from checkout includes it.
        let main_dir = base.join("main");
        let sep_git = base.join("sep.git");
        fs::create_dir_all(&main_dir).unwrap();
        git_ok(
            &main_dir,
            &["init", "-q", "--separate-git-dir", sep_git.to_str().unwrap()],
        );
        let ctx = ProjectContext::resolve(Some(&main_dir)).unwrap();
        let canon_main = fs::canonicalize(&main_dir).unwrap();
        assert!(ctx.worktree_roots.contains(&canon_main));
        assert!(ctx.owns(&canon_main));

        // Relative markerless `core.worktree`: remove `.git` pointer from checkout and configure relative worktree.
        fs::remove_file(main_dir.join(".git")).unwrap();
        git_ok(&sep_git, &["config", "core.worktree", "../main"]);
        let ctx2 = ProjectContext::resolve(Some(&sep_git)).unwrap();
        assert!(ctx2.worktree_roots.contains(&canon_main));
        assert!(ctx2.owns(&canon_main));

        let _ = fs::remove_dir_all(&base);
    }
}
