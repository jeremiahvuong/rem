mod antigravity;
mod db;
mod explorer;
mod mcp;
mod project;
mod sync;
mod t3;

use db::Store;
use project::ProjectContext;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process;
use sync::sync_project_transcripts;

const AGENTS_MD_MARKER: &str = "## Project Memory (rem)";
const AGENTS_MD_SNIPPET: &str = include_str!("../templates/AGENTS.md");
const SKILL_MD_TEMPLATE: &str = include_str!("../templates/SKILL.md");

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("mcp");

    let res = match cmd {
        "mcp" | "serve" => mcp::run_mcp_server(),
        "init" => cmd_init(&args[1..]),
        "sync" => cmd_sync(&args[1..]),
        "search" => cmd_search(&args[1..]),
        "status" => cmd_status(&args[1..]),
        "explorer" | "ui" => explorer::cmd_explorer(&args[1..]),
        "-h" | "--help" | "help" => {
            print_help();
            Ok(())
        }
        "-v" | "--version" => {
            println!("rem {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        other => Err(format!(
            "unknown command: {other}\nRun `rem --help` for usage."
        )),
    };

    if let Err(e) = res {
        eprintln!("rem error: {e}");
        process::exit(1);
    }
}

fn print_help() {
    println!(
        "rem {} — thin SQLite WAL + FTS5 pooled project memory MCP server

USAGE:
  rem [mcp]                                  Run MCP stdio server (default)
  rem init [dir] [--no-agents] [--no-skill]  Initialize project rem.db, sync transcripts, install skill & AGENTS.md
  rem sync [dir]                             Incrementally ingest local agent transcripts for this project
  rem search <query> [dir]                   Search project memory via FTS5 BM25
  rem status [dir]                           Show resolved DB path, size, and row counts
  rem explorer [dir] [--port N] [--no-open]  Open lightweight local web UI for sessions, commands & SQL

ENV:
  REM_PROJECT_DIR             Override default project directory
  REM_DB_PATH                 Override SQLite database path",
        env!("CARGO_PKG_VERSION")
    );
}

fn cmd_init(args: &[String]) -> Result<(), String> {
    let mut dir: Option<PathBuf> = None;
    let mut write_agents_md = true;
    let mut write_skill = true;

    for arg in args {
        if arg == "--no-agents" || arg == "--no-agents-md" {
            write_agents_md = false;
        } else if arg == "--no-skill" {
            write_skill = false;
        } else if !arg.starts_with('-') && dir.is_none() {
            dir = Some(PathBuf::from(arg));
        }
    }

    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    let mut store = Store::open(&ctx.db_path)?;
    let sync_stats = sync_project_transcripts(&mut store, &mut ctx)?;
    let db_stats = store.stats()?;

    println!("Initialized rem memory pool:");
    println!("  project_root : {}", ctx.canonical_root.display());
    println!("  db_path      : {}", ctx.db_path.display());
    println!("  worktrees    : {}", ctx.worktree_roots.len());
    println!(
        "  synced       : {} files ingested, {} new events (total: {} sessions, {} events)",
        sync_stats.files_ingested, sync_stats.events_added, db_stats.sessions, db_stats.events
    );

    if write_skill {
        let (canonical_skill, claude_link) = ensure_project_skill(&ctx.canonical_root)?;
        println!("  skill        : {}", canonical_skill.display());
        println!("  claude_skill : {}", claude_link.display());
    }

    if write_agents_md {
        let agents_path = ctx.canonical_root.join("AGENTS.md");
        ensure_agents_md(&agents_path)?;
        println!("  agents_md    : {}", agents_path.display());
    }

    Ok(())
}

/// Write canonical `.agents/skills/rem/SKILL.md` (Antigravity + Codex) and symlink
/// `.claude/skills/rem -> ../../.agents/skills/rem` (Claude Code), falling back to a copy.
fn ensure_project_skill(project_root: &Path) -> Result<(PathBuf, PathBuf), String> {
    let agents_skill_dir = project_root.join(".agents/skills/rem");
    fs::create_dir_all(&agents_skill_dir)
        .map_err(|e| format!("failed to create {}: {e}", agents_skill_dir.display()))?;
    let canonical_skill = agents_skill_dir.join("SKILL.md");
    fs::write(&canonical_skill, SKILL_MD_TEMPLATE)
        .map_err(|e| format!("failed to write {}: {e}", canonical_skill.display()))?;

    let claude_skills_dir = project_root.join(".claude/skills");
    fs::create_dir_all(&claude_skills_dir)
        .map_err(|e| format!("failed to create {}: {e}", claude_skills_dir.display()))?;
    let claude_rem_path = claude_skills_dir.join("rem");

    if !claude_rem_path.exists() && fs::symlink_metadata(&claude_rem_path).is_err() {
        #[cfg(unix)]
        let linked =
            std::os::unix::fs::symlink("../../.agents/skills/rem", &claude_rem_path).is_ok();
        #[cfg(not(unix))]
        let linked = false;

        if !linked {
            fs::create_dir_all(&claude_rem_path)
                .map_err(|e| format!("failed to create {}: {e}", claude_rem_path.display()))?;
            fs::write(claude_rem_path.join("SKILL.md"), SKILL_MD_TEMPLATE)
                .map_err(|e| format!("failed to write Claude SKILL.md: {e}"))?;
        }
    }

    Ok((canonical_skill, claude_rem_path))
}

fn ensure_agents_md(path: &Path) -> Result<(), String> {
    if path.exists() {
        let existing = fs::read_to_string(path).map_err(|e| e.to_string())?;
        if existing.contains(AGENTS_MD_MARKER) {
            return Ok(());
        }
        let sep = if existing.ends_with('\n') {
            "\n"
        } else {
            "\n\n"
        };
        let updated = format!("{existing}{sep}{AGENTS_MD_SNIPPET}");
        fs::write(path, updated).map_err(|e| e.to_string())?;
    } else {
        let content = format!("# Agent Instructions\n\n{AGENTS_MD_SNIPPET}");
        fs::write(path, content).map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn require_initialized(ctx: &ProjectContext) -> Result<(), String> {
    if !ctx.db_path.exists() {
        return Err(format!(
            "rem is not initialized for {} (no db at {}). Run `rem init` first.",
            ctx.canonical_root.display(),
            ctx.db_path.display()
        ));
    }
    Ok(())
}

fn cmd_sync(args: &[String]) -> Result<(), String> {
    let dir = args.first().map(PathBuf::from);
    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    require_initialized(&ctx)?;
    let mut store = Store::open(&ctx.db_path)?;
    let stats = sync_project_transcripts(&mut store, &mut ctx)?;
    println!(
        "Synced {}: scanned {} files, ingested {} files, added {} events",
        ctx.db_path.display(),
        stats.files_scanned,
        stats.files_ingested,
        stats.events_added
    );
    Ok(())
}

fn cmd_search(args: &[String]) -> Result<(), String> {
    let query = args.first().ok_or("usage: rem search <query> [dir]")?;
    let dir = args.get(1).map(PathBuf::from);
    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    require_initialized(&ctx)?;
    let mut store = Store::open(&ctx.db_path)?;
    let _ = sync_project_transcripts(&mut store, &mut ctx);
    let hits = store.search(query, None, None, None, None, 15)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&hits).map_err(|e| e.to_string())?
    );
    Ok(())
}

fn cmd_status(args: &[String]) -> Result<(), String> {
    let dir = args.first().map(PathBuf::from);
    let ctx = ProjectContext::resolve(dir.as_deref())?;
    if !ctx.db_path.exists() {
        println!("initialized  : false");
        println!("project_root : {}", ctx.canonical_root.display());
        println!(
            "db_path      : {} (run `rem init` to create)",
            ctx.db_path.display()
        );
        return Ok(());
    }
    let store = Store::open(&ctx.db_path)?;
    let stats = store.stats()?;
    let size_bytes = fs::metadata(&ctx.db_path).map(|m| m.len()).unwrap_or(0);
    println!("initialized  : true");
    println!("db_path      : {}", ctx.db_path.display());
    println!("project_root : {}", ctx.canonical_root.display());
    println!("is_git       : {}", ctx.is_git);
    println!("branch       : {}", ctx.branch.as_deref().unwrap_or("-"));
    println!("size_bytes   : {size_bytes}");
    println!("sessions     : {}", stats.sessions);
    println!("events       : {}", stats.events);
    println!("cursors      : {}", stats.cursors);
    Ok(())
}
