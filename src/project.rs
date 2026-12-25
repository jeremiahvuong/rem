use std::collections::BTreeMap;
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
    env::var(name).ok().filter(|s| !s.trim().is_empty()).map(PathBuf::from)
}

pub(crate) fn home_dir() -> Option<PathBuf> {
    env_path("HOME").or_else(|| {
        #[cfg(windows)]
        {
            env_path("USERPROFILE").or_else(|| {
                Some(PathBuf::from(format!("{}{}", env::var("HOMEDRIVE").ok()?, env::var("HOMEPATH").ok()?)))
            })
        }
        #[cfg(not(windows))]
        {
            None
        }
    })
}

#[cfg(windows)]
fn strip_verbatim_prefix(path: &Path) -> Option<PathBuf> {
    let s = path.to_str()?;
    if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
        return Some(PathBuf::from(format!(r"\\{rest}")));
    }
    if let Some(rest) = s.strip_prefix(r"\\?\") {
        if rest.as_bytes().get(1) == Some(&b':') {
            return Some(PathBuf::from(rest));
        }
    }
    None
}

#[cfg(windows)]
pub(crate) fn strip_verbatim(path: PathBuf) -> PathBuf {
    let Some(candidate) = strip_verbatim_prefix(&path) else { return path };
    let Some(s) = candidate.to_str() else { return path };
    if s.len() >= 248 || s.split('\\').any(|seg| seg.ends_with([' ', '.'])) {
        return path;
    }
    candidate
}

#[cfg(not(windows))]
pub(crate) fn strip_verbatim(path: PathBuf) -> PathBuf {
    path
}

pub(crate) fn comparable_path(path: &Path) -> PathBuf {
    #[cfg(windows)]
    if let Some(stripped) = strip_verbatim_prefix(path) {
        return stripped;
    }
    path.to_path_buf()
}

pub(crate) fn canonicalize(path: &Path) -> io::Result<PathBuf> {
    fs::canonicalize(path).map(strip_verbatim)
}

fn file_uri_rest_to_path(rest: &str) -> Option<String> {
    #[cfg(not(windows))]
    {
        let (_, path) = rest.split_once('/')?;
        Some(format!("/{}", percent_decode(path, false)))
    }
    #[cfg(windows)]
    {
        let decoded = percent_decode(rest, false);
        let b = decoded.as_bytes();
        if b.len() >= 3 && b[0] == b'/' && b[1].is_ascii_alphabetic() && b[2] == b':' {
            return Some(decoded[1..].to_owned());
        }
        if decoded.get(..10).is_some_and(|p| p.eq_ignore_ascii_case("localhost/")) {
            let tail = &decoded[10..];
            let tb = tail.as_bytes();
            if tb.len() >= 2 && tb[0].is_ascii_alphabetic() && tb[1] == b':' {
                return Some(tail.to_owned());
            }
        }
        if !decoded.starts_with(['/', '\\']) && !(b.len() >= 2 && b[0].is_ascii_alphabetic() && b[1] == b':') {
            return Some(format!("//{decoded}"));
        }
        Some(decoded)
    }
}

pub(crate) fn file_uri_to_path(uri: &str) -> Option<String> {
    file_uri_rest_to_path(uri.strip_prefix("file://")?)
}

#[cfg(windows)]
fn msys_drive_path(s: &str) -> Option<PathBuf> {
    let b = s.as_bytes();
    if b.len() >= 3 && b[0] == b'/' && b[1].is_ascii_alphabetic() && b[2] == b'/' {
        return Some(PathBuf::from(format!("{}:{}", b[1] as char, &s[2..])));
    }
    None
}

#[cfg(windows)]
fn is_unqualified_rooted(s: &str) -> bool {
    (s.starts_with('/') && !s.starts_with("//")) || (s.starts_with('\\') && !s.starts_with("\\\\"))
}

fn expand_tilde(path: &str) -> Option<Option<PathBuf>> {
    if !path.starts_with('~') {
        return Some(None);
    }
    let home = env_path("HOME").or_else(|| {
        #[cfg(windows)]
        {
            let up = env_path("USERPROFILE");
            let hd = env::var("HOMEDRIVE").ok().zip(env::var("HOMEPATH").ok()).map(|(d, p)| PathBuf::from(format!("{d}{p}")));
            match (up, hd) {
                (Some(a), Some(b))
                    if !comparable_path(&a)
                        .to_string_lossy()
                        .eq_ignore_ascii_case(&comparable_path(&b).to_string_lossy()) =>
                {
                    None
                }
                (a, b) => a.or(b),
            }
        }
        #[cfg(not(windows))]
        {
            None
        }
    })?;
    if path == "~" {
        return Some(Some(home));
    }
    let rest = path
        .strip_prefix("~/")
        .or_else(|| cfg!(windows).then(|| path.strip_prefix("~\\")).flatten())?;
    let rest = if cfg!(windows) {
        rest.trim_start_matches(['/', '\\'])
    } else {
        rest.trim_start_matches('/')
    };
    Some(Some(if rest.is_empty() { home } else { home.join(rest) }))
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
        let base = canonicalize(path)
            .ok()
            .filter(|d| d.is_dir())
            .ok_or_else(|| format!("invalid project_dir: expected an existing directory: {}", path.display()))?;
        let base_cmp = comparable_path(&base);
        let root_cmp = comparable_path(&self.canonical_root);
        if self.git.is_none() && base_cmp == root_cmp {
            return Ok(self.clone());
        }
        let git = discover_on_disk(&base);
        if let (Some(a), Some(b)) = (&self.git, &git) {
            if comparable_path(&a.common_dir) == comparable_path(&b.common_dir) {
                let mut target = self.clone();
                target.git = Some(GitRepo { git_dir: b.git_dir.clone(), ..a.clone() });
                return Ok(target);
            }
        }
        if self.git.is_some() {
            self.refresh_worktrees();
            if self.owns(&base) {
                return Ok(self.clone());
            }
        } else if git.is_none() && base_cmp.starts_with(&root_cmp) {
            if let Some(dir) = base
                .ancestors()
                .take_while(|d| comparable_path(d) != root_cmp)
                .find(|d| fallback_db_path(d).is_ok_and(|p| p.exists()))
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

    fn from_parts(base: PathBuf, git: Option<GitRepo>, db_override: Option<PathBuf>) -> Result<Self, String> {
        let db_is_override = db_override.is_some();
        let db_path = match db_override {
            Some(p) => {
                let path = canonicalize_best_effort(&p).unwrap_or(p);
                if path.ends_with("rem.db")
                    && path.parent().is_some_and(|dir| {
                        git.as_ref().map(|r| comparable_path(&r.common_dir)) != Some(comparable_path(dir))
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
                .and_then(|d| {
                    let dc = comparable_path(d);
                    ctx.worktree_roots.iter().find(|r| comparable_path(r) == dc)
                })
                .unwrap_or(&repo.common_dir)
                .clone();
            let base_cmp = comparable_path(&base);
            if !ctx.worktree_roots.iter().any(|r| comparable_path(r) == base_cmp) && ctx.owns(&base) {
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
        self.worktree_roots = match &self.git {
            Some(repo) => repo.live_roots().0,
            None if self.canonical_root.is_dir() && matches!(repo_at(&self.canonical_root), RepoAt::Absent) => {
                vec![self.canonical_root.clone()]
            }
            None => Vec::new(),
        };
    }

    pub fn owns(&self, path: &Path) -> bool {
        if !path.is_absolute() {
            return false;
        }
        let Ok(canon) = canonicalize(path) else {
            return false;
        };
        let canon_cmp = comparable_path(&canon);
        let Some(root_cmp) = self
            .worktree_roots
            .iter()
            .map(|r| comparable_path(r))
            .filter(|r| canon_cmp.starts_with(r))
            .max_by_key(|r| r.as_os_str().len())
        else {
            return false;
        };
        canon.is_dir()
            && canon
                .ancestors()
                .take_while(|dir| comparable_path(dir) != root_cmp)
                .all(|dir| matches!(repo_at(dir), RepoAt::Absent))
    }

    pub(crate) fn missing_project_dir(&self, path: &Path) -> bool {
        path.is_absolute()
            && !path.is_dir()
            && canonicalize_best_effort(path).is_some_and(|p| {
                let p = comparable_path(&p);
                self.worktree_roots.iter().any(|r| p.starts_with(comparable_path(r)))
            })
    }

    pub(crate) fn remotes(&self) -> Option<ProjectRemotes> {
        read_remotes(self.git.as_ref()?)
    }
}

fn canonicalize_best_effort(path: &Path) -> Option<PathBuf> {
    if path.as_os_str().is_empty() {
        return None;
    }
    let (mut missing, mut cur) = (Vec::new(), path);
    loop {
        if let Ok(mut out) = canonicalize(cur) {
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
    Checkout(PathBuf),
    Admin,
}

fn read_gitfile(marker: &Path) -> Option<PathBuf> {
    let raw = fs::read_to_string(marker).ok()?;
    let path = raw.trim().strip_prefix("gitdir:")?.trim();
    let dir = (!path.is_empty()).then(|| canonicalize(&marker.parent()?.join(path)).ok())??;
    dir.join("HEAD").is_file().then_some(dir)
}

fn repo_at(dir: &Path) -> RepoAt {
    let marker = dir.join(".git");
    let meta = match fs::symlink_metadata(&marker) {
        Ok(m) if m.is_symlink() => match fs::metadata(&marker) {
            Ok(t) => t,
            Err(_) => return RepoAt::Broken,
        },
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            return if is_bare_or_git_dir(dir) { RepoAt::Admin } else { RepoAt::Absent };
        }
        Err(_) => return RepoAt::Broken,
    };
    if meta.is_file() {
        return read_gitfile(&marker).map_or(RepoAt::Broken, RepoAt::Checkout);
    }
    if meta.is_dir() {
        if let Some(p) = canonicalize(&marker).ok().filter(|p| p.join("HEAD").is_file()) {
            return RepoAt::Checkout(p);
        }
    }
    RepoAt::Broken
}

fn is_bare_or_git_dir(dir: &Path) -> bool {
    dir.join("HEAD").is_file()
        && (dir.join("commondir").is_file()
            || (dir.join("objects").is_dir() && (dir.join("refs").is_dir() || dir.join("reftable").is_dir())))
}

fn common_dir(git_dir: &Path) -> Option<PathBuf> {
    match fs::read_to_string(git_dir.join("commondir")) {
        Ok(raw) if !raw.trim().is_empty() => canonicalize(&git_dir.join(raw.trim())).ok().filter(|p| p.is_dir()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Some(git_dir.to_owned()),
        _ => None,
    }
}

fn discover_git(base: &Path) -> Option<GitRepo> {
    const GIT_ENVS: &[&str] = &[
        "GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_CEILING_DIRECTORIES", "GIT_DISCOVERY_ACROSS_FILESYSTEM",
    ];
    if GIT_ENVS.iter().any(|v| env::var_os(v).is_some()) {
        let resolve = |flag| {
            let p = git_cmd(Command::new("git").current_dir(base), &["rev-parse", flag])?;
            canonicalize(&base.join(p)).ok()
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
            RepoAt::Checkout(g) => (g, Some(strip_verbatim(dir.to_owned()))),
            RepoAt::Admin => (strip_verbatim(dir.to_owned()), None),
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
        let mut add = |dir: &Path, allow_markerless: bool| {
            if roots.iter().any(|r| r == dir) {
                return;
            }
            let valid = match repo_at(dir) {
                RepoAt::Checkout(g) => g == *common,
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
    let Ok(raw) = fs::read_to_string(common_dir.join("config")) else { return (None, false) };
    let (mut in_core, mut worktree, mut bare) = (false, None, false);
    for line in raw.lines().map(str::trim).filter(|l| !l.is_empty() && !l.starts_with(['#', ';'])) {
        if let Some(sec) = line.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            in_core = sec.trim().eq_ignore_ascii_case("core");
        } else if in_core {
            if let Some((k, v)) = line.split_once('=') {
                let (k, v) = (k.trim(), v.trim().trim_matches('"'));
                if k.eq_ignore_ascii_case("worktree") && !v.is_empty() {
                    worktree = canonicalize(&common_dir.join(v)).ok();
                } else if k.eq_ignore_ascii_case("bare") {
                    bare = is_git_true(v);
                }
            }
        }
    }
    (worktree, bare)
}

fn is_git_true(v: &str) -> bool {
    matches!(v.to_ascii_lowercase().as_str(), "true" | "yes" | "on" | "1")
}

fn read_linked_worktrees(common: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(common.join("worktrees")) else { return Vec::new() };
    entries
        .flatten()
        .filter_map(|e| {
            let admin = canonicalize(&e.path()).ok()?;
            let marker = admin.join(fs::read_to_string(admin.join("gitdir")).ok()?.trim());
            let root = marker.ends_with(".git").then(|| canonicalize(marker.parent()?).ok())??;
            match repo_at(&root) {
                RepoAt::Checkout(g) if g == admin && common_dir(&admin)? == common => Some(root),
                _ => None,
            }
        })
        .collect()
}

fn read_head_info_fast(git_dir: &Path, common_dir: &Path) -> (Option<String>, Option<String>) {
    if git_dir.join("reftable").is_dir() || common_dir.join("reftable").is_dir() {
        return git_head_subprocess(git_dir);
    }
    let Ok(raw) = fs::read_to_string(git_dir.join("HEAD")) else { return (None, None) };
    let head = raw.trim();
    if let Some(r) = head.strip_prefix("ref:").map(str::trim) {
        let branch = r.strip_prefix("refs/heads/").unwrap_or(r);
        if branch == ".invalid" {
            return git_head_subprocess(git_dir);
        }
        (Some(branch.into()), resolve_ref_sha(git_dir, common_dir, r))
    } else if head.len() >= 12 && head.bytes().all(|b| b.is_ascii_hexdigit()) {
        (None, Some(head[..12].into()))
    } else {
        (None, None)
    }
}

fn git_head_subprocess(dir: &Path) -> (Option<String>, Option<String>) {
    let git = |args: &[&str]| git_cmd(&mut git_for_dir(dir), args);
    let branch = git(&["symbolic-ref", "--short", "HEAD"])
        .or_else(|| git(&["rev-parse", "--abbrev-ref", "HEAD"]).filter(|b| b != "HEAD"));
    (branch, git(&["rev-parse", "--short=12", "HEAD"]))
}

fn resolve_ref_sha(git_dir: &Path, common_dir: &Path, ref_name: &str) -> Option<String> {
    for base in [git_dir, common_dir] {
        if let Ok(raw) = fs::read_to_string(base.join(ref_name)) {
            let s = raw.trim();
            if s.len() >= 12 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Some(s[..12].into());
            }
        }
    }
    fs::read_to_string(common_dir.join("packed-refs")).ok()?.lines().find_map(|line| {
        let line = line.trim();
        let (sha, name) = (!line.starts_with(['#', '^'])).then(|| line.split_once(' '))??;
        (name.trim() == ref_name && sha.len() >= 12).then(|| sha[..12].into())
    })
}

fn git_cmd(cmd: &mut Command, args: &[&str]) -> Option<String> {
    let out = cmd.args(args).output().ok()?;
    let s = out.status.success().then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned())?;
    (!s.is_empty()).then_some(s)
}

fn fallback_db_path(dir: &Path) -> Result<PathBuf, String> {
    let home = home_dir().ok_or_else(|| "HOME/USERPROFILE env var not set".to_string())?;
    let clean = strip_verbatim(dir.to_path_buf());
    let slug: String = clean
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("project")
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
        .collect();
    let base = home.join(".local/share/rem");
    let db = |p: &Path| base.join(format!("{slug}-{:016x}.db", fnv1a_64(p.to_string_lossy().as_bytes())));
    let target = db(&clean);
    #[cfg(windows)]
    if !target.exists() {
        if let Ok(raw) = fs::canonicalize(&clean) {
            let legacy = db(&raw);
            if legacy != target && legacy.exists() {
                return Ok(legacy);
            }
        }
    }
    Ok(target)
}

pub(crate) fn git_for_dir(dir: &Path) -> Command {
    let mut cmd = Command::new("git");
    cmd.arg("--git-dir").arg(dir);
    for var in [
        "GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_IMPLICIT_WORK_TREE",
        "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_INDEX_FILE",
        "GIT_SHALLOW_FILE", "GIT_GRAFT_FILE", "GIT_REPLACE_REF_BASE", "GIT_NAMESPACE",
        "GIT_QUARANTINE_PATH", "GIT_PREFIX",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

pub(crate) fn percent_decode(s: &str, plus_as_space: bool) -> String {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Some(v) = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(if plus_as_space && b[i] == b'+' { b' ' } else { b[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[derive(Default)]
pub(crate) struct ProjectRemotes {
    key: Option<String>,
    urls: Vec<String>,
    needs_cache_probe: bool,
    has_include_if: bool,
    has_global_ssh_command: bool,
    unverifiable_remote: bool,
}

impl ProjectRemotes {
    pub fn key(&self) -> Result<&str, &'static str> {
        if self.unverifiable_remote {
            return Err("Could not verify Git sync destination");
        }
        self.key.as_deref().ok_or("Cannot resolve a relative Git remote without the primary checkout. Use an absolute URL or configure core.worktree.")
    }

    pub(crate) fn batch_ssh(&self, cache: &Path) -> Option<&'static str> {
        const BATCH_SSH: &str = "ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=2";
        if self.has_global_ssh_command || env::var_os("GIT_SSH_COMMAND").is_some() || env::var_os("GIT_SSH").is_some() {
            return None;
        }
        if !self.has_include_if && cache_config_lacks(cache, &["sshcommand", "include"]) {
            return Some(BATCH_SSH);
        }
        (!git_for_dir(cache).args(["config", "--get", "core.sshCommand"]).output().is_ok_and(|o| o.status.success()))
            .then_some(BATCH_SSH)
    }

    pub fn contains(&self, target: &str) -> bool {
        normalize_git_url(target, Path::new("")).is_some_and(|u| self.urls.contains(&u))
    }

    pub fn check_destination(&self, cache: &Path, target: &str) -> Result<(), String> {
        const SAME: &str = "Choose a separate private Git repository for memory sync. This target is the project's own remote or checkout.";
        const UNKNOWN: &str = "Could not verify Git sync destination";
        if self.unverifiable_remote {
            return Err(UNKNOWN.into());
        }
        self.key()?;
        if target.contains(['\r', '\n']) {
            return Err(UNKNOWN.into());
        }
        let norm = normalize_git_url(target, Path::new("")).ok_or(UNKNOWN)?;
        if self.urls.contains(&norm) {
            return Err(SAME.into());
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
        let (mut fetch, mut push) = (false, false);
        for (name, url, kind) in listed_urls(&listing) {
            if name != probe && name != target {
                continue;
            }
            let probed = normalize_git_url(url, Path::new("")).ok_or(UNKNOWN)?;
            if self.urls.contains(&probed) {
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
    fs::read_to_string(cache.join("config"))
        .is_ok_and(|cfg| { let lc = cfg.to_ascii_lowercase(); !keys.iter().any(|k| lc.contains(k)) })
}

fn probe_name(i: usize) -> String {
    format!("rem-check-{}-{i}", std::process::id())
}

fn list_remotes(cmd: &mut Command, extra: &[&str]) -> Option<String> {
    for (i, url) in extra.iter().enumerate() {
        let var = format!("REM_CHECK_URL_{i}");
        cmd.env(&var, url).arg(format!("--config-env=remote.{}.url={var}", probe_name(i)));
    }
    let out = cmd.env("LC_ALL", "C").args(["remote", "-v"]).output().ok()?;
    out.status.success().then(|| String::from_utf8(out.stdout).ok())?
}

fn listed_urls(listing: &str) -> impl Iterator<Item = (&str, &str, &str)> {
    listing.lines().filter_map(|l| {
        let (name, entry) = l.split_once('\t')?;
        let (url, kind) = entry.rsplit_once(" (")?;
        Some((name, url, kind))
    })
}

fn read_remotes(repo: &GitRepo) -> Option<ProjectRemotes> {
    let (mut main, mut linked) = (repo.common_dir.clone(), Vec::new());
    let (roots, is_bare) = repo.live_roots();
    for root in roots {
        match repo_at(&root) {
            RepoAt::Checkout(dir) if dir != repo.common_dir => linked.push((dir, root)),
            _ => main = root,
        }
    }
    let mut project = ProjectRemotes::default();
    project.urls.push(format!("file://{}", comparable_path(&repo.common_dir).display()));
    let (mut worktree_config, mut shared): (bool, Option<Vec<String>>) = (false, None);

    for (dir, root) in std::iter::once((repo.common_dir.clone(), main)).chain(linked) {
        let primary = dir == repo.common_dir;
        let inherits = !(primary || project.has_include_if || worktree_config && dir.join("config.worktree").is_file());
        if inherits {
            if let Some(rel) = &shared {
                for u in rel {
                    let Some(norm) = normalize_git_url(u, &root) else {
                        project.unverifiable_remote = true;
                        return Some(project);
                    };
                    project.urls.push(norm);
                }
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
        let (mut fetches, mut extra, mut raw) = (BTreeMap::new(), Vec::new(), Vec::new());
        let (mut first, mut origin, mut rewrites, mut scoped) = (None, None, false, false);
        while let Some(scope) = entries.next() {
            let entry = entries.next()?;
            let (name, val) = entry.split_once('\n').map_or((entry, None), |(k, v)| (k, Some(v)));
            let local = matches!(scope, "local" | "worktree");
            if name == "extensions.worktreeconfig" {
                if primary {
                    worktree_config = val.is_none_or(is_git_true);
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
            let Some(url) = val.filter(|v| !v.is_empty()) else { continue };
            raw.push(url);
            let (remote, field) = name.strip_prefix("remote.")?.rsplit_once('.')?;
            if field == "url" {
                fetches.entry(remote).and_modify(|_| extra.push(url)).or_insert(url);
                if local {
                    first.get_or_insert(remote);
                    if remote == "origin" {
                        origin = Some(remote);
                    }
                }
            }
        }
        let listing = if rewrites { list_remotes(git_for_dir(&dir).current_dir(&root), &extra)? } else { String::new() };
        if primary {
            project.needs_cache_probe |= project.has_include_if;
            let chosen = origin.or(first)?;
            let fetch = if rewrites {
                listed_urls(&listing).find(|(n, _, k)| *n == chosen && k.starts_with("fetch)"))?.1
            } else {
                fetches[chosen]
            };
            let Some(norm) = normalize_git_url(fetch, &root) else {
                project.unverifiable_remote = true;
                return Some(project);
            };
            let tail = norm.rsplit(['/', '\\']).next().filter(|t| !t.is_empty())?;
            project.key = Some(format!("{}-{:016x}", sanitize_slug(tail, "repo"), fnv1a_64(norm.as_bytes())));
        }
        let missing_primary = root == repo.common_dir && !is_bare;
        let (mut relative, raw_count) = (Vec::new(), raw.len());
        raw.extend(listed_urls(&listing).map(|(_, u, _)| u));
        for (i, url) in raw.into_iter().enumerate() {
            if Path::new(url).is_relative() && !url.starts_with('~') && !url.split('/').next()?.contains(':') {
                if missing_primary && (!rewrites || i >= raw_count) {
                    project.key = None;
                    return Some(project);
                }
                relative.push(url.to_owned());
            }
            let Some(norm) = normalize_git_url(url, &root) else {
                project.unverifiable_remote = true;
                return Some(project);
            };
            project.urls.push(norm);
        }
        if inherits || (primary && (!worktree_config || !scoped)) {
            shared = Some(relative);
        }
    }
    Some(project)
}

fn normalize_git_url(raw: &str, root: &Path) -> Option<String> {
    let raw = raw.trim();
    let (scheme, rest) = raw.split_once("://").unwrap_or(("", raw));
    let scheme = scheme.to_ascii_lowercase();
    let (authority, path) = if scheme.is_empty() {
        let host = rest.split('/').next().unwrap_or_default();
        let start = host.rfind(']').map_or(0, |i| i + 1);
        match host[start..].find(':') {
            Some(i) if !cfg!(windows) || start + i != 1 => (&rest[..start + i], &rest[start + i + 1..]),
            _ => ("", rest),
        }
    } else {
        rest.split_once('/').unwrap_or((rest, ""))
    };
    let mut host = authority.rsplit('@').next().unwrap_or_default().to_ascii_lowercase();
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
            let p = file_uri_rest_to_path(rest)?;
            #[cfg(windows)]
            {
                if let Some(drive) = msys_drive_path(&p) {
                    drive
                } else if is_unqualified_rooted(&p) {
                    return None;
                } else {
                    PathBuf::from(p)
                }
            }
            #[cfg(not(windows))]
            {
                PathBuf::from(p)
            }
        } else if let Some(expanded) = expand_tilde(path)? {
            expanded
        } else {
            #[cfg(windows)]
            {
                if let Some(drive) = msys_drive_path(path) {
                    drive
                } else if is_unqualified_rooted(path) {
                    return None;
                } else {
                    root.join(path)
                }
            }
            #[cfg(not(windows))]
            {
                root.join(path)
            }
        };
        let local = |p: &Path| match repo_at(p) {
            RepoAt::Checkout(d) => common_dir(&d),
            RepoAt::Admin => common_dir(&canonicalize(p).ok()?),
            _ if p.is_file() => common_dir(&read_gitfile(p)?),
            _ => None,
        };
        let dir = local(&path)
            .or_else(|| local(Path::new(&format!("{}.git", path.to_string_lossy().trim_end_matches(['/', '\\'])))))
            .unwrap_or_else(|| canonicalize(&path).unwrap_or(path));
        return Some(format!("file://{}", comparable_path(&dir).display()));
    }
    let path = path.trim_start_matches('/').split(['?', '#']).next().unwrap_or_default();
    let mut norm = format!("{host}/{path}");
    if host == "github.com" {
        norm.make_ascii_lowercase();
    }
    norm.truncate(norm.trim_end_matches('/').len());
    Some(norm.strip_suffix(".git").unwrap_or(&norm).trim_end_matches('/').to_owned())
}

fn sanitize_slug(raw: &str, fallback: &str) -> String {
    let s: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c.to_ascii_lowercase() } else { '-' })
        .collect();
    let trimmed = s.trim_matches('-');
    if trimmed.is_empty() { fallback.into() } else { trimmed.chars().take(48).collect() }
}

pub(crate) fn fnv1a_64(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325u64, |h, &b| (h ^ b as u64).wrapping_mul(0x100000001b3))
}
