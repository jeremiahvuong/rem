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
    pub db_is_override: bool,
    git: Option<GitRepo>,
    pub claude_hint_dir: Option<PathBuf>,
}

#[derive(Debug, Clone)]
struct GitRepo {
    git_dir: PathBuf,
    common_dir: PathBuf,
    checkout: Option<PathBuf>,
    explicit_worktree: bool,
}

fn env_path(name: &str) -> Option<PathBuf> {
    env::var(name)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
}

impl ProjectContext {
    pub fn resolve(dir: Option<&Path>) -> Result<Self, String> {
        let base = dir
            .map(Path::to_owned)
            .or_else(|| env_path("REM_PROJECT_DIR"))
            .unwrap_or_else(|| env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let base = canonicalize_best_effort(&base).unwrap_or(base);
        let git = discover_git(&base);
        let mut ctx = Self::from_parts(base, git, env_path("REM_DB_PATH"))?;
        ctx.refresh_git_head();
        Ok(ctx)
    }

    pub fn mcp_target(&mut self, path: &Path) -> Result<Self, String> {
        let base = fs::canonicalize(path)
            .ok()
            .filter(|dir| dir.is_dir())
            .ok_or_else(|| {
                format!(
                    "invalid project_dir: expected an existing directory: {}",
                    path.display()
                )
            })?;
        if self.git.is_none() && base == self.canonical_root {
            return Ok(self.clone());
        }
        // Git environment variables describe the launch checkout only.
        let git = discover_on_disk(&base);
        if let (Some(a), Some(b)) = (&self.git, &git) {
            if a.common_dir == b.common_dir {
                let mut target = self.clone();
                target.git = Some(GitRepo {
                    git_dir: b.git_dir.clone(),
                    ..a.clone()
                });
                return Ok(target);
            }
        }
        if self.git.is_some() {
            self.refresh_worktrees();
            if self.owns(&base) {
                return Ok(self.clone());
            }
        } else if git.is_none() && base.starts_with(&self.canonical_root) {
            if let Some(dir) = base
                .ancestors()
                .take_while(|dir| *dir != self.canonical_root)
                .find(|dir| fallback_db_path(dir).is_ok_and(|p| p.exists()))
            {
                return Self::from_parts(dir.to_path_buf(), None, None);
            }
            self.refresh_worktrees();
            if self.owns(&base) {
                return Ok(self.clone());
            }
        }
        Self::from_parts(base, git, None)
    }

    fn from_parts(
        base: PathBuf,
        git: Option<GitRepo>,
        db_override: Option<PathBuf>,
    ) -> Result<Self, String> {
        let db_is_override = db_override.is_some();
        let db_path = match db_override {
            Some(p) => {
                let path = canonicalize_best_effort(&p).unwrap_or(p);
                // A legacy Git database already has an owner even without db_meta.
                if path.ends_with("rem.db")
                    && path.parent().is_some_and(|dir| {
                        git.as_ref().map(|repo| repo.common_dir.as_path()) != Some(dir)
                            && is_bare_or_git_dir(dir)
                    })
                {
                    return Err(format!("{} belongs to a different project", path.display()));
                }
                path
            }
            None => match &git {
                Some(repo) => repo.common_dir.join("rem.db"),
                None => fallback_db_path(&base)?,
            },
        };
        let mut ctx = Self {
            db_path,
            db_is_override,
            canonical_root: base.clone(),
            worktree_roots: Vec::new(),
            branch: None,
            git_sha: None,
            git,
            claude_hint_dir: None,
        };
        ctx.refresh_worktrees();
        if let Some(repo) = &ctx.git {
            ctx.canonical_root = repo
                .checkout
                .as_ref()
                .filter(|dir| ctx.worktree_roots.contains(dir))
                .unwrap_or(&repo.common_dir)
                .clone();
            if !ctx.worktree_roots.contains(&base) && ctx.owns(&base) {
                ctx.claude_hint_dir = Some(base);
            }
        }
        Ok(ctx)
    }

    pub fn is_git(&self) -> bool {
        self.git.is_some()
    }

    pub fn owner_key(&self) -> String {
        match &self.git {
            Some(repo) => format!("git:{}", repo.common_dir.display()),
            None => format!("dir:{}", self.canonical_root.display()),
        }
    }

    pub fn refresh_git_head(&mut self) {
        if let Some(repo) = &self.git {
            (self.branch, self.git_sha) = read_head_info_fast(&repo.git_dir, &repo.common_dir);
        }
    }

    pub fn refresh_worktrees(&mut self) {
        // Replace, never extend. A move can rewrite gitdir in place.
        self.worktree_roots = match &self.git {
            Some(repo) => repo.live_roots().0,
            None if self.canonical_root.is_dir()
                && matches!(repo_at(&self.canonical_root), RepoAt::Absent) =>
            {
                vec![self.canonical_root.clone()]
            }
            None => Vec::new(),
        };
    }

    pub fn owns(&self, path: &Path) -> bool {
        if !path.is_absolute() {
            return false;
        }
        let Ok(canon) = fs::canonicalize(path) else {
            return false;
        };
        // Nested worktrees of this project already have their own verified root.
        // Any other Git boundary below the deepest root belongs outside it.
        let Some(root) = self
            .worktree_roots
            .iter()
            .filter(|r| canon.starts_with(r))
            .max_by_key(|r| r.as_os_str().len())
        else {
            return false;
        };
        canon.is_dir()
            && canon
                .ancestors()
                .take_while(|dir| *dir != root)
                .all(|dir| matches!(repo_at(dir), RepoAt::Absent))
    }

    pub(crate) fn missing_project_dir(&self, path: &Path) -> bool {
        path.is_absolute()
            && !path.is_dir()
            && canonicalize_best_effort(path)
                .is_some_and(|p| self.worktree_roots.iter().any(|root| p.starts_with(root)))
    }

    pub(crate) fn remotes(&self) -> Option<ProjectRemotes> {
        read_remotes(self.git.as_ref()?)
    }
}

/// Canonicalize `path` if it exists; otherwise canonicalize its nearest existing ancestor
/// and re-append the remaining normal components. Returns `None` on empty paths or ambiguous
/// `..` traversal in the unresolved suffix.
fn canonicalize_best_effort(path: &Path) -> Option<PathBuf> {
    if path.as_os_str().is_empty() {
        return None;
    }
    let mut missing = Vec::new();
    let mut cur = path;
    loop {
        if let Ok(mut out) = fs::canonicalize(cur) {
            out.extend(missing.into_iter().rev());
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

enum RepoAt {
    Absent,
    Broken,
    Checkout(PathBuf), // canonical Git admin directory
    Admin,
}

fn read_gitfile(marker: &Path) -> Option<PathBuf> {
    let raw = fs::read_to_string(marker).ok()?;
    let path = raw.trim().strip_prefix("gitdir:")?.trim();
    if path.is_empty() {
        return None;
    }
    let dir = fs::canonicalize(marker.parent()?.join(path)).ok()?;
    dir.join("HEAD").is_file().then_some(dir)
}

fn repo_at(dir: &Path) -> RepoAt {
    use RepoAt::*;
    let marker = dir.join(".git");
    let meta = match fs::symlink_metadata(&marker) {
        Ok(m) if m.is_symlink() => match fs::metadata(&marker) {
            Ok(target) => target,
            Err(_) => return Broken,
        },
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return if is_bare_or_git_dir(dir) {
                Admin
            } else {
                Absent
            };
        }
        Err(_) => return Broken,
    };
    let git_dir = if meta.is_dir() {
        marker
    } else if meta.is_file() {
        return read_gitfile(&marker).map_or(Broken, Checkout);
    } else {
        return Broken;
    };
    match fs::canonicalize(git_dir) {
        Ok(path) if path.join("HEAD").is_file() => Checkout(path),
        _ => Broken,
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

fn common_dir(git_dir: &Path) -> Option<PathBuf> {
    match fs::read_to_string(git_dir.join("commondir")) {
        Ok(raw) if !raw.trim().is_empty() => fs::canonicalize(git_dir.join(raw.trim()))
            .ok()
            .filter(|p| p.is_dir()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Some(git_dir.to_owned()),
        _ => None,
    }
}

fn discover_git(base: &Path) -> Option<GitRepo> {
    // Delegate Git environment semantics only when the caller uses them.
    if [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_CEILING_DIRECTORIES",
        "GIT_DISCOVERY_ACROSS_FILESYSTEM",
    ]
    .iter()
    .any(|v| env::var_os(v).is_some())
    {
        let resolve = |flag| {
            let mut git = Command::new("git");
            let path = git_cmd(git.current_dir(base), &["rev-parse", flag])?;
            fs::canonicalize(base.join(path)).ok()
        };
        return Some(GitRepo {
            git_dir: resolve("--git-dir")?,
            common_dir: resolve("--git-common-dir")?,
            checkout: resolve("--show-toplevel"),
            explicit_worktree: env_path("GIT_WORK_TREE").is_some(),
        });
    }
    discover_on_disk(base)
}

fn discover_on_disk(base: &Path) -> Option<GitRepo> {
    for dir in base.ancestors() {
        let (git_dir, checkout) = match repo_at(dir) {
            RepoAt::Absent => continue,
            RepoAt::Broken => return None,
            RepoAt::Checkout(git_dir) => (git_dir, Some(dir.to_owned())),
            RepoAt::Admin => (dir.to_owned(), None),
        };
        return Some(GitRepo {
            common_dir: common_dir(&git_dir)?,
            git_dir,
            checkout,
            explicit_worktree: false,
        });
    }
    None
}

impl GitRepo {
    fn live_roots(&self) -> (Vec<PathBuf>, bool) {
        let common = &self.common_dir;
        let (configured, bare) = read_core_config(common);
        let mut roots = read_linked_worktrees(common);
        // GIT_DIR alone can make Git report an unrelated invocation directory.
        // Only an explicit worktree setting can authorize a markerless checkout.
        let mut add = |dir: &Path, allow_markerless: bool| {
            if roots.iter().any(|root| root == dir) {
                return;
            }
            let valid = match repo_at(dir) {
                RepoAt::Checkout(git_dir) => git_dir == *common,
                RepoAt::Absent => allow_markerless && dir.is_dir(),
                _ => false,
            };
            if valid {
                roots.push(dir.to_owned());
            }
        };
        if self.explicit_worktree {
            if let Some(dir) = &self.checkout {
                add(dir, true);
            }
        }
        if !bare {
            if let Some(dir) = configured {
                add(&dir, true);
            } else {
                if let Some(dir) = common.parent().filter(|_| common.ends_with(".git")) {
                    add(dir, false);
                }
                // A separate Git directory may have no reference back to its checkout.
                if let Some(dir) = &self.checkout {
                    add(dir, false);
                }
            }
        }
        roots.sort_unstable();
        (roots, bare)
    }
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
                    worktree = fs::canonicalize(common_dir.join(val)).ok();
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

fn read_linked_worktrees(common: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(common.join("worktrees")) else {
        return Vec::new();
    };
    entries
        .flatten()
        .filter_map(|entry| {
            let admin = fs::canonicalize(entry.path()).ok()?;
            let raw = fs::read_to_string(admin.join("gitdir")).ok()?;
            let marker = admin.join(raw.trim());
            if !marker.ends_with(".git") {
                return None;
            }
            let root = fs::canonicalize(marker.parent()?).ok()?;
            // Require the reciprocal .git pointer and this repository's common directory.
            match repo_at(&root) {
                RepoAt::Checkout(git_dir) if git_dir == admin && common_dir(&admin)? == common => {
                    Some(root)
                }
                _ => None,
            }
        })
        .collect()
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
    let git = |args: &[&str]| git_cmd(&mut git_for_dir(dir), args);
    let branch = git(&["symbolic-ref", "--short", "HEAD"])
        .or_else(|| git(&["rev-parse", "--abbrev-ref", "HEAD"]).filter(|b| b != "HEAD"));
    let sha = git(&["rev-parse", "--short=12", "HEAD"]);
    (branch, sha)
}

fn resolve_ref_sha(git_dir: &Path, common_dir: &Path, ref_name: &str) -> Option<String> {
    for base in [git_dir, common_dir] {
        if let Ok(raw) = fs::read_to_string(base.join(ref_name)) {
            let s = raw.trim();
            if s.len() >= 12 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Some(s[..12].to_string());
            }
        }
    }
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

fn git_cmd(cmd: &mut Command, args: &[&str]) -> Option<String> {
    let output = cmd.args(args).output().ok()?;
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

// Git hooks and tools may pin paths independently of --git-dir. In particular,
// GIT_COMMON_DIR would let "init --bare" rewrite the project's own config.
pub(crate) fn git_for_dir(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.arg("--git-dir").arg(dir);
    for var in [
        "GIT_DIR",
        "GIT_COMMON_DIR",
        "GIT_WORK_TREE",
        "GIT_IMPLICIT_WORK_TREE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_INDEX_FILE",
        "GIT_SHALLOW_FILE",
        "GIT_GRAFT_FILE",
        "GIT_REPLACE_REF_BASE",
        "GIT_NAMESPACE",
        "GIT_QUARANTINE_PATH",
        "GIT_PREFIX",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

// A plus is literal in a Git path and represents a space in an Explorer query.
pub(crate) fn percent_decode(s: &str, plus_as_space: bool) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(if plus_as_space && bytes[i] == b'+' {
            b' '
        } else {
            bytes[i]
        });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[derive(Default)]
pub(crate) struct ProjectRemotes {
    /// The first fetch URL for origin (or the first fetch URL if there is no origin).
    key: Option<String>,
    urls: Vec<String>,
    needs_cache_probe: bool,
    has_include_if: bool,
    has_global_ssh_command: bool,
}

impl ProjectRemotes {
    pub fn key(&self) -> Result<&str, &'static str> {
        self.key.as_deref().ok_or("Cannot resolve a relative Git remote without the primary checkout. Use an absolute URL or configure core.worktree.")
    }

    pub(crate) fn batch_ssh(&self, cache: &Path) -> Option<&'static str> {
        const BATCH_SSH: &str = "ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2";
        if self.has_global_ssh_command
            || env::var_os("GIT_SSH_COMMAND").is_some()
            || env::var_os("GIT_SSH").is_some()
        {
            return None;
        }
        if !self.has_include_if && cache_config_lacks(cache, &["sshcommand", "include"]) {
            return Some(BATCH_SSH);
        }
        (!git_for_dir(cache)
            .args(["config", "--get", "core.sshCommand"])
            .output()
            .is_ok_and(|out| out.status.success()))
        .then_some(BATCH_SSH)
    }

    pub fn contains(&self, target: &str) -> bool {
        let norm = normalize_git_url(target, Path::new(""));
        self.urls.contains(&norm)
    }

    /// Resolve the destination in the bare cache's Git context. A temporary
    /// remote lets Git apply both insteadOf and pushInsteadOf without saving
    /// the URL or making a network request.
    pub fn check_destination(&self, cache: &Path, target: &str) -> Result<(), String> {
        const SAME: &str = "Choose a separate private Git repository for memory sync. This target is the project's own remote or checkout.";
        const UNKNOWN: &str = "Could not verify Git sync destination";
        self.key()?;
        if self.contains(target) {
            return Err(SAME.into());
        }
        if target.contains(['\r', '\n']) {
            return Err(UNKNOWN.into());
        }
        if !self.needs_cache_probe
            && !cache.join("remotes").exists()
            && !cache.join("branches").exists()
            && cache_config_lacks(cache, &["remote", "url", "include"])
        {
            return Ok(());
        }
        let probe = probe_name(0);
        let listing = list_remotes(&mut git_for_dir(cache), &[target]).ok_or(UNKNOWN)?;
        let mut fetch = false;
        let mut push = false;
        for (name, url, kind) in listed_urls(&listing) {
            if name != probe && name != target {
                continue;
            }
            if self.contains(url) {
                return Err(SAME.into());
            }
            if name == probe {
                fetch |= kind == "fetch)";
                push |= kind == "push)";
            }
        }
        if !fetch || !push {
            return Err(UNKNOWN.into());
        }
        Ok(())
    }
}

fn cache_config_lacks(cache: &Path, keys: &[&str]) -> bool {
    fs::read_to_string(cache.join("config")).is_ok_and(|config| {
        let config = config.to_ascii_lowercase();
        !keys.iter().any(|key| config.contains(key))
    })
}

fn project_key(norm: &str) -> Option<String> {
    let tail = norm.rsplit('/').next().filter(|t| !t.is_empty())?;
    Some(format!(
        "{}-{:016x}",
        sanitize_slug(tail, "repo"),
        fnv1a_64(norm.as_bytes())
    ))
}

fn probe_name(index: usize) -> String {
    format!("rem-check-{}-{index}", std::process::id())
}

// Git lists inherited remotes here even when `remote get-url` rejects them.
// Temporary remotes let Git expand additional URLs without storing them.
fn list_remotes(cmd: &mut Command, extra: &[&str]) -> Option<String> {
    for (i, url) in extra.iter().enumerate() {
        let var = format!("REM_CHECK_URL_{i}");
        cmd.env(&var, url)
            .arg(format!("--config-env=remote.{}.url={var}", probe_name(i)));
    }
    let out = cmd
        .env("LC_ALL", "C")
        .args(["remote", "-v"])
        .output()
        .ok()?;
    out.status
        .success()
        .then(|| String::from_utf8(out.stdout).ok())?
}

fn listed_urls(listing: &str) -> impl Iterator<Item = (&str, &str, &str)> {
    listing.lines().filter_map(|line| {
        let (name, entry) = line.split_once('\t')?;
        // A push-only remote has a blank fetch line.
        let (url, kind) = entry.rsplit_once(" (")?;
        Some((name, url, kind))
    })
}

fn read_remotes(repo: &GitRepo) -> Option<ProjectRemotes> {
    // All worktrees publish the same database. Use one identity from the
    // primary checkout, but protect destinations from every live checkout.
    let mut main = repo.common_dir.clone();
    let mut linked = Vec::new();
    let (roots, is_bare) = repo.live_roots();
    for root in roots {
        match repo_at(&root) {
            RepoAt::Checkout(dir) if dir != repo.common_dir => linked.push((dir, root)),
            _ => main = root,
        }
    }
    let mut project = ProjectRemotes::default();
    project
        .urls
        .push(format!("file://{}", repo.common_dir.display()));
    let mut worktree_config = false;
    // Checkouts without overrides share every URL except the base of relative paths.
    let mut shared: Option<Vec<String>> = None;
    for (dir, root) in std::iter::once((repo.common_dir.clone(), main)).chain(linked) {
        let primary = dir == repo.common_dir;
        let inherits = !(primary
            || project.has_include_if
            || worktree_config && dir.join("config.worktree").is_file());
        if inherits {
            if let Some(relative) = &shared {
                project
                    .urls
                    .extend(relative.iter().map(|url| normalize_git_url(url, &root)));
                continue;
            }
        }
        let out = git_for_dir(&dir).current_dir(&root).args([
            "config", "--includes", "--show-scope", "--null", "--get-regexp",
            r"^(remote\..*\.(url|pushurl)|url\..*\.(insteadof|pushinsteadof)|extensions\.worktreeconfig|includeif\..*\.path|core\.sshcommand)$",
        ]).output().ok()?;
        if !matches!(out.status.code(), Some(0 | 1)) {
            return None;
        }
        let config = String::from_utf8(out.stdout).ok()?;
        let mut entries = config.split_terminator('\0');
        let mut fetches = std::collections::BTreeMap::new();
        let mut extra = Vec::new();
        let (mut first, mut origin) = (None, None);
        let (mut rewrites, mut scoped) = (false, false);
        let mut raw = Vec::new();
        while let Some(scope) = entries.next() {
            let entry = entries.next()?;
            let (name, val) = entry
                .split_once('\n')
                .map_or((entry, None), |(k, v)| (k, Some(v)));
            let local = matches!(scope, "local" | "worktree");
            if name == "extensions.worktreeconfig" {
                if primary {
                    worktree_config = val.is_none_or(|v| {
                        matches!(v.to_ascii_lowercase().as_str(), "true" | "yes" | "on" | "1")
                    });
                }
                continue;
            }
            if name.starts_with("includeif.") {
                project.has_include_if |= primary;
                continue;
            }
            if name == "core.sshcommand" {
                project.has_global_ssh_command |= primary && !local;
                continue;
            }
            scoped |= scope == "worktree";
            project.needs_cache_probe |= primary && !local;
            if name.starts_with("url.") {
                rewrites = true;
                continue;
            }
            let Some(url) = val.filter(|v| !v.is_empty()) else {
                continue;
            };
            raw.push(url);
            let (remote, field) = name.strip_prefix("remote.")?.rsplit_once('.')?;
            if field == "url" {
                // Inherited URLs take precedence but cannot opt a project into sync.
                fetches
                    .entry(remote)
                    .and_modify(|_| extra.push(url))
                    .or_insert(url);
                if local {
                    first.get_or_insert(remote);
                    if remote == "origin" {
                        origin = Some(remote);
                    }
                }
            }
        }
        let listing = if rewrites {
            list_remotes(git_for_dir(&dir).current_dir(&root), &extra)?
        } else {
            String::new()
        };
        if primary {
            project.needs_cache_probe |= project.has_include_if;
            let chosen = origin.or(first)?;
            let fetch = if rewrites {
                listed_urls(&listing)
                    .find(|(name, _, kind)| *name == chosen && kind.starts_with("fetch)"))?
                    .1
            } else {
                fetches[chosen]
            };
            project.key = Some(project_key(&normalize_git_url(fetch, &root))?);
        }
        let missing_primary = root == repo.common_dir && !is_bare;
        let mut relative = Vec::new();
        let raw_count = raw.len();
        raw.extend(listed_urls(&listing).map(|(_, url, _)| url));
        for (i, url) in raw.into_iter().enumerate() {
            if Path::new(url).is_relative() && !url.split('/').next()?.contains(':') {
                // Git may rewrite a relative alias to an unambiguous absolute URL.
                if missing_primary && (!rewrites || i >= raw_count) {
                    project.key = None;
                    return Some(project);
                }
                relative.push(url.to_owned());
            }
            project.urls.push(normalize_git_url(url, &root));
        }
        if inherits || (primary && (!worktree_config || !scoped)) {
            shared = Some(relative);
        }
    }
    Some(project)
}

fn normalize_git_url(raw: &str, root: &Path) -> String {
    let raw = raw.trim();
    let (scheme, rest) = raw.split_once("://").unwrap_or(("", raw));
    let scheme = scheme.to_ascii_lowercase();
    // A colon in SCP syntax starts the path, even if its first component is numeric.
    // IPv6 literals may contain several colons before the closing bracket.
    let (authority, path) = if scheme.is_empty() {
        let host = rest.split('/').next().unwrap_or_default();
        let start = host.rfind(']').map_or(0, |i| i + 1);
        match host[start..].find(':') {
            Some(i) if !cfg!(windows) || start + i != 1 => {
                (&rest[..start + i], &rest[start + i + 1..])
            }
            _ => ("", rest),
        }
    } else {
        rest.split_once('/').unwrap_or((rest, ""))
    };
    let mut host = authority
        .rsplit('@')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let default_port = match scheme.as_str() {
        "ssh" => ":22",
        "https" => ":443",
        "http" => ":80",
        "git" => ":9418",
        _ => "",
    };
    if host.ends_with(default_port) {
        host.truncate(host.len() - default_port.len());
    }
    if host.is_empty() || scheme == "file" {
        let path = if scheme == "file" {
            Path::new("/").join(percent_decode(path, false))
        } else {
            root.join(path)
        };
        // Git tries a .git suffix when the exact path isn't a repository.
        // Two existing bare repositories named app and app.git are distinct.
        // Linked checkouts publish to the same refs as their common directory.
        let local = |p: &Path| match repo_at(p) {
            RepoAt::Checkout(dir) => common_dir(&dir),
            RepoAt::Admin => common_dir(&fs::canonicalize(p).ok()?),
            // Git also accepts a worktree's .git pointer as the URL itself.
            _ if p.is_file() => common_dir(&read_gitfile(p)?),
            _ => None,
        };
        let dir = local(&path)
            .or_else(|| {
                local(Path::new(&format!(
                    "{}.git",
                    path.to_string_lossy().trim_end_matches('/')
                )))
            })
            .unwrap_or_else(|| fs::canonicalize(&path).unwrap_or(path));
        return format!("file://{}", dir.display());
    }
    let path = path
        .trim_start_matches('/')
        .split(['?', '#'])
        .next()
        .unwrap_or_default();
    let mut norm = format!("{host}/{path}");
    if host == "github.com" {
        norm.make_ascii_lowercase();
    }
    norm.truncate(norm.trim_end_matches('/').len());
    norm.strip_suffix(".git")
        .unwrap_or(&norm)
        .trim_end_matches('/')
        .to_owned()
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
pub(crate) mod tests {
    use super::*;

    pub fn temp_dir(name: &str) -> PathBuf {
        let dir = env::temp_dir().join(format!("rem-{name}-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        dir.canonicalize().unwrap()
    }

    pub fn git(dir: &Path, args: &[&str]) {
        fs::create_dir_all(dir).unwrap();
        let output = Command::new("git")
            .current_dir(dir)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?} in {dir:?}: {output:?}"
        );
    }

    #[test]
    fn broken_dot_git_file_does_not_resolve_as_repo() {
        let base = temp_dir("broken-git");
        fs::write(base.join(".git"), "gitdir: /nonexistent/deleted/worktree\n").unwrap();
        assert!(discover_git(&base).is_none());
        let _ = fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn broken_dot_git_symlink_does_not_pick_parent_repo() {
        let base = temp_dir("broken-symlink");
        let parent_repo = base.join("parent");
        let child = parent_repo.join("child");
        fs::create_dir_all(parent_repo.join(".git")).unwrap();
        fs::write(parent_repo.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(&child).unwrap();
        std::os::unix::fs::symlink("/nonexistent/deleted/gitdir", child.join(".git")).unwrap();

        let ctx = ProjectContext::resolve(Some(&child)).unwrap();
        assert!(
            !ctx.is_git(),
            "broken .git symlink must not resolve to parent repo"
        );
        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn relative_worktree_gitdir_resolves_against_worktree_admin_dir() {
        let base = temp_dir("rel-wt");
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
        let base = temp_dir("move-wt");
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

        let mut ctx = ProjectContext::resolve(Some(&wt_old)).unwrap();
        let canon_old = fs::canonicalize(&wt_old).unwrap();
        let canon_new = fs::canonicalize(&wt_new).unwrap();
        assert!(ctx.worktree_roots.contains(&canon_old));
        assert!(!ctx.worktree_roots.contains(&canon_new));

        // Simulate `git worktree move` rewriting `gitdir` in place and moving `.git` to wt-new.
        // Leave the old pointer behind. Only the new checkout is registered.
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
        let base = temp_dir("core-wt");
        let main_dir = base.join("primary/main");
        let sep_git = base.join("repo.git");
        let wt_dir = base.join("wt1");
        git(
            &main_dir,
            &[
                "init",
                "-q",
                "--separate-git-dir",
                sep_git.to_str().unwrap(),
            ],
        );
        assert!(ProjectContext::resolve(Some(&main_dir))
            .unwrap()
            .owns(&main_dir));

        git(&main_dir, &["remote", "add", "origin", "../code.git"]);
        git(
            &main_dir,
            &[
                "worktree",
                "add",
                "-q",
                "--orphan",
                "-b",
                "wt-br",
                wt_dir.to_str().unwrap(),
            ],
        );
        let mut ctx = ProjectContext::resolve(Some(&wt_dir)).unwrap();
        let target = base.join("primary/code.git");
        git(&target, &["init", "-q", "--bare"]);
        let primary = ProjectContext::resolve(Some(&main_dir))
            .unwrap()
            .remotes()
            .unwrap();
        assert!(primary.contains(target.to_str().unwrap()));
        let cache = base.join("memory.git");
        git(&cache, &["init", "-q", "--bare"]);
        let err = ctx
            .remotes()
            .unwrap()
            .check_destination(&cache, target.to_str().unwrap())
            .unwrap_err();
        assert!(err.contains("relative"), "{err}");
        git(&main_dir, &["config", "core.worktree", "../primary/main"]);
        ctx.refresh_worktrees();
        let linked = ctx.remotes().unwrap();
        assert_eq!(linked.key, primary.key);
        assert!(linked.contains(target.to_str().unwrap()));
        assert!(ctx.owns(&main_dir) && ctx.owns(&wt_dir));
        fs::remove_file(main_dir.join(".git")).unwrap();
        assert!(ProjectContext::resolve(Some(&sep_git))
            .unwrap()
            .owns(&main_dir));
        git(&sep_git, &["config", "--unset", "core.worktree"]);
        ctx.refresh_worktrees();
        assert!(!ctx.owns(&main_dir));
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn bare_repo_excludes_parent_and_admin_dir_and_stops_walk_inside_outer_repo() {
        let base = temp_dir("bare-iso");
        let outer = base.join("outer");
        git(&outer, &["init", "-q"]);

        let srv = outer.join("srv");
        let bare = srv.join("inner.git");
        let sibling = srv.join("sibling");
        let wt = base.join("inner-wt");
        fs::create_dir_all(&sibling).unwrap();
        git(&bare, &["init", "-q", "--bare"]);

        let mut bare_ctx = ProjectContext::resolve(Some(&bare)).unwrap();
        let canon_bare = fs::canonicalize(&bare).unwrap();
        let canon_srv = fs::canonicalize(&srv).unwrap();
        let canon_sibling = fs::canonicalize(&sibling).unwrap();
        assert!(bare_ctx.is_git());
        assert_eq!(bare_ctx.canonical_root, canon_bare);
        assert_eq!(bare_ctx.db_path, canon_bare.join("rem.db"));
        assert!(bare_ctx.worktree_roots.is_empty());
        assert!(!bare_ctx.owns(&canon_srv));
        assert!(!bare_ctx.owns(&canon_sibling));
        assert!(!bare_ctx.owns(&canon_bare));
        assert_eq!(
            bare_ctx.mcp_target(&canon_bare).unwrap().db_path,
            bare_ctx.db_path
        );
        assert_ne!(
            bare_ctx.mcp_target(&canon_srv).unwrap().db_path,
            bare_ctx.db_path
        );

        let outer_ctx = ProjectContext::resolve(Some(&outer)).unwrap();
        assert!(!outer_ctx.owns(&canon_bare));
        assert!(!outer_ctx.owns(&canon_bare.join("objects")));

        git(
            &bare,
            &[
                "worktree",
                "add",
                "-q",
                "--orphan",
                "-b",
                "main",
                wt.to_str().unwrap(),
            ],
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
        let base = temp_dir("wt-reuse");
        let repo_a = base.join("repo-a");
        let wt = base.join("wt-slot");
        git(&repo_a, &["init", "-q"]);
        git(
            &repo_a,
            &[
                "worktree",
                "add",
                "-q",
                "--orphan",
                "-b",
                "br1",
                wt.to_str().unwrap(),
            ],
        );

        let mut ctx = ProjectContext::resolve(Some(&repo_a)).unwrap();
        let canon_wt = fs::canonicalize(&wt).unwrap();
        assert!(ctx.worktree_roots.contains(&canon_wt));
        assert!(ctx.owns(&canon_wt));

        // Delete via rm -rf leaving a stale unpruned `.git/worktrees/wt-slot/gitdir`.
        fs::remove_dir_all(&wt).unwrap();
        ctx.refresh_worktrees();
        assert!(!ctx.worktree_roots.contains(&canon_wt));
        assert!(!ctx.owns(&canon_wt));

        fs::create_dir_all(&wt).unwrap();
        ctx.refresh_worktrees();
        assert!(!ctx.worktree_roots.contains(&canon_wt));
        assert!(!ctx.owns(&canon_wt));

        git(&wt, &["init", "-q"]);
        ctx.refresh_worktrees();
        assert!(!ctx.worktree_roots.contains(&canon_wt));
        assert!(!ctx.owns(&canon_wt));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn owns_enforces_submodules_nested_repos_symlinks_and_missing_paths() {
        let base = temp_dir("owns");
        let repo = base.join("repo");
        let outside = base.join("outside");
        git(&repo, &["init", "-q"]);
        fs::create_dir_all(&outside).unwrap();

        let subdir = repo.join("src/deep");
        fs::create_dir_all(&subdir).unwrap();

        let nested = repo.join("nested");
        git(&nested, &["init", "-q"]);

        let nested_bare = repo.join("nested.git");
        git(&nested_bare, &["init", "-q", "--bare"]);

        // Synthetic submodule pointing to `.git/modules/sub`.
        let sub_mod_git = repo.join(".git/modules/sub");
        let sub_dir = repo.join("deps/sub");
        fs::create_dir_all(&sub_mod_git).unwrap();
        fs::write(sub_mod_git.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        fs::create_dir_all(sub_dir.join("lib")).unwrap();
        fs::write(sub_dir.join(".git"), "gitdir: ../../.git/modules/sub\n").unwrap();

        let nested_wt = repo.join(".worktrees/wt1");
        fs::create_dir_all(repo.join(".worktrees")).unwrap();
        git(
            &repo,
            &[
                "worktree",
                "add",
                "-q",
                "--orphan",
                "-b",
                "nested-br",
                nested_wt.to_str().unwrap(),
            ],
        );
        let nested_wt_sub = nested_wt.join("pkg");
        fs::create_dir_all(&nested_wt_sub).unwrap();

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
        assert!(!ctx.owns(&repo.join(".git/objects")));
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
            let norm = canonicalize_best_effort(&base.join("alias-repo/missing")).unwrap();
            assert_eq!(norm, fs::canonicalize(&repo).unwrap().join("missing"));
            assert!(
                canonicalize_best_effort(&base.join("alias-repo/missing/../outside")).is_none()
            );
        }

        let nongit = base.join("nongit");
        fs::create_dir_all(nongit.join("ok")).unwrap();
        git(&nongit.join("inner-git"), &["init", "-q"]);
        let ng_bare = nongit.join("inner-bare.git");
        git(&ng_bare, &["init", "-q", "--bare"]);
        let ng_broken = nongit.join("bad");
        fs::create_dir_all(&ng_broken).unwrap();
        fs::write(ng_broken.join(".git"), "gitdir: /nope\n").unwrap();

        let ng_ctx = ProjectContext::resolve(Some(&nongit)).unwrap();
        assert!(!ng_ctx.is_git());
        assert!(ng_ctx.owns(&nongit));
        assert!(ng_ctx.owns(&nongit.join("ok")));
        assert!(!ng_ctx.owns(&nongit.join("inner-git")));
        assert!(!ng_ctx.owns(&ng_bare));
        assert!(!ng_ctx.owns(&ng_broken));

        let _ = fs::remove_dir_all(&base);
    }

    #[test]
    fn project_identity_handles_scp_names_and_distinct_servers() {
        let norm = |s| normalize_git_url(s, Path::new(""));
        assert_eq!(norm("git@host:/123/app.git"), norm("https://host/123/app"));
        assert_eq!(
            norm("git@host:@team/app.git"),
            norm("ssh://git@host:22/@team/app")
        );
        assert_eq!(norm("git@[::1]:org/app"), norm("https://[::1]/org/app.git"));
        assert_eq!(
            norm("file://localhost/a%20b+c/repo.git"),
            norm("/a b+c/repo.git")
        );
        assert_ne!(norm("git@host:123/app"), norm("git@host:456/app"));
        assert_ne!(norm("https://host:8000/app"), norm("https://host:9000/app"));
        assert_ne!(norm("https://host/Repo"), norm("https://host/repo"));
    }

    #[test]
    fn project_remotes_prefer_origin_and_check_push_urls() {
        let root = env::temp_dir().join(format!("rem-urls-{}", std::process::id()));
        fs::create_dir_all(root.join("mirror")).unwrap();
        git(&root, &["init", "-q"]);
        let mut config = fs::OpenOptions::new()
            .append(true)
            .open(root.join(".git/config"))
            .unwrap();
        use std::io::Write;
        writeln!(
            config,
            r#"
[remote "other"]
    url = https://host/org/other
[Remote "origin"] # the primary repo
    URL = "git@host:org/app.git" # trailing comment
    pushurl = ./mirror
"#
        )
        .unwrap();
        let remotes = ProjectContext::resolve(Some(&root))
            .unwrap()
            .remotes()
            .unwrap();
        // Changing the key would strand existing replicas in a different namespace.
        assert_eq!(remotes.key().unwrap(), "app-8841da6385913f66");
        assert!(remotes.contains("https://host/org/app"));
        assert!(remotes.contains("git@host:org/other.git"));
        assert!(remotes.contains(root.join("mirror").to_str().unwrap()));
        assert!(!remotes.contains("git@host:org/memory.git"));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn linked_remotes_follow_shared_and_checkout_specific_config() {
        let base = temp_dir("linked-remotes");
        let main = base.join("main");
        git(&main, &["init", "-q"]);
        git(&main, &["remote", "add", "origin", "./relative"]);
        for name in ["a", "b", "c"] {
            git(
                &main,
                &[
                    "worktree",
                    "add",
                    "-q",
                    "--orphan",
                    "-b",
                    name,
                    &format!("../{name}"),
                ],
            );
        }
        for path in [
            "main/only-main",
            "a/only-a",
            "b/relative",
            "c/relative",
            "c/only-main",
        ] {
            fs::create_dir(base.join(path)).unwrap();
        }
        let ctx = ProjectContext::resolve(Some(&main)).unwrap();
        let cache = base.join("cache");
        git(&cache, &["init", "--bare", "-q"]);
        let remotes = ctx.remotes().unwrap();
        assert!(remotes.contains(base.join("c/relative").to_str().unwrap()));
        let marker = base.join("a/.git");
        assert!(remotes
            .check_destination(&cache, marker.to_str().unwrap())
            .is_err());
        let admin = read_gitfile(&marker).unwrap();
        let config = main.join(".git/config");
        let mut text = fs::read_to_string(&config).unwrap();
        text.push_str("[extensions]\n worktreeConfig\n");
        fs::write(&config, &text).unwrap();
        fs::write(
            main.join(".git/config.worktree"),
            "[remote \"primary\"]\n url = ./only-main\n",
        )
        .unwrap();
        fs::write(
            admin.join("config.worktree"),
            "[remote \"linked\"]\n url = ./only-a\n",
        )
        .unwrap();
        let remotes = ctx.remotes().unwrap();
        for path in ["main/only-main", "a/only-a", "b/relative", "c/relative"] {
            assert!(
                remotes.contains(base.join(path).to_str().unwrap()),
                "{path}"
            );
        }
        assert!(!remotes.contains(base.join("c/only-main").to_str().unwrap()));
        let b = read_gitfile(&base.join("b/.git")).unwrap();
        let include = base.join("included");
        fs::write(
            &include,
            "[remote \"conditional\"]\n pushurl = git@host:org/conditional\n",
        )
        .unwrap();
        text.push_str(&format!(
            "[includeIf \"gitdir:{}\"]\n path = {}\n",
            b.display(),
            include.display()
        ));
        fs::write(config, text).unwrap();
        assert!(ctx
            .remotes()
            .unwrap()
            .contains("https://host/org/conditional"));
        git(&cache, &["config", "url.git@host:org/.insteadOf", "alias:"]);
        assert!(remotes.check_destination(&cache, "alias:safe").is_ok());
        git(
            &cache,
            &["config", "remote.override.url", main.to_str().unwrap()],
        );
        assert!(remotes.check_destination(&cache, "override").is_err());
        git(
            &cache,
            &["config", "url.git@host:org/.pushInsteadOf", "publish:"],
        );
        assert!(ctx
            .remotes()
            .unwrap()
            .check_destination(&cache, "publish:conditional")
            .is_err());
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn inherited_fetch_precedence_and_command_overrides() {
        if env::var_os("REM_TEST_CONFIG").is_none() {
            let base = temp_dir("global-remotes");
            let status = Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "project::tests::inherited_fetch_precedence_and_command_overrides",
                ])
                .env("REM_TEST_CONFIG", &base)
                .env("GIT_CONFIG_GLOBAL", base.join("global"))
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_COUNT", "2")
                .env("GIT_CONFIG_KEY_0", "remote.publish.url")
                .env("GIT_CONFIG_VALUE_0", "git@host:org/local")
                .env("GIT_CONFIG_KEY_1", "core.sshCommand")
                .env("GIT_CONFIG_VALUE_1", "custom")
                .status()
                .unwrap();
            fs::remove_dir_all(base).unwrap();
            assert!(status.success());
            return;
        }
        let base = PathBuf::from(env::var_os("REM_TEST_CONFIG").unwrap());
        let main = base.join("main");
        let cache = base.join("cache");
        git(&main, &["init", "-q"]);
        git(&cache, &["init", "-q", "--bare"]);
        let ctx = ProjectContext::resolve(Some(&main)).unwrap();
        let global = base.join("global");
        let origin = "[remote \"origin\"]\n url = git@host:org/global\n";
        fs::write(&global, origin).unwrap();
        assert!(ctx.remotes().is_none());
        git(
            &main,
            &["config", "remote.origin.url", "git@host:org/local"],
        );
        let remotes = ctx.remotes().unwrap();
        assert_eq!(remotes.key, project_key("host/org/global"));
        assert!(remotes.check_destination(&cache, "publish").is_err());
        assert!(remotes.batch_ssh(&cache).is_none());
        fs::write(
            global,
            format!("{origin}[url \"git@other:\"]\n insteadOf = git@host:\n"),
        )
        .unwrap();
        let remotes = ctx.remotes().unwrap();
        assert_eq!(remotes.key, project_key("other/org/global"));
        assert!(remotes.contains("git@other:org/local"));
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
            assert_eq!(
                normalize_git_url(u, Path::new("")),
                "github.com/jeremiahvuong/rem",
                "url={u}"
            );
        }
        let dir = env::temp_dir().join(format!("rem-nokey-{}", std::process::id()));
        git(&dir, &["init", "-q"]);
        let ctx = ProjectContext::resolve(Some(&dir)).unwrap();
        assert!(ctx.remotes().is_none());

        // A linked checkout can share a database without any remotes of its own.
        git(&dir, &["config", "extensions.worktreeConfig", "true"]);
        git(
            &dir,
            &["config", "--worktree", "remote.origin.url", urls[0]],
        );
        git(
            &dir,
            &[
                "worktree", "add", "-q", "--orphan", "-b", "linked", "linked",
            ],
        );
        let linked = ProjectContext::resolve(Some(&dir.join("linked"))).unwrap();
        let key = project_key("github.com/jeremiahvuong/rem").unwrap();
        assert_eq!(ctx.remotes().unwrap().key().unwrap(), key);
        assert_eq!(linked.remotes().unwrap().key().unwrap(), key);
        let _ = fs::remove_dir_all(&dir);
    }
}
