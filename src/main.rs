mod antigravity;
mod db;
mod explorer;
mod mcp;
mod project;
mod remote;
mod sync;
mod t3;

use db::Store;
use project::ProjectContext;
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process;
use std::time::Duration;
use sync::sync_project_transcripts;

const CLI_REMOTE_TIMEOUT: Duration = Duration::from_secs(15);

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    let cmd = args.first().map(String::as_str).unwrap_or("mcp");

    let res = match cmd {
        "mcp" | "serve" => mcp::run_mcp_server(),
        "init" => cmd_init(&args[1..]),
        "sync" => cmd_sync(&args[1..]),
        "remote" => cmd_remote(&args[1..]),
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
  rem init [dir]                             Initialize project rem.db and sync transcripts
  rem sync [dir]                             Ingest local transcripts, then sync the remote (if set)
  rem remote [<git-url>|--off]               Show or set the private git repo for cross-machine sync
  rem search <query> [dir]                   Search project memory via FTS5 BM25
  rem status [dir]                           Show resolved DB path, size, row counts, and remote status
  rem explorer [dir] [--port N] [--no-open]  Open lightweight local web UI for sessions, commands & SQL

ENV:
  REM_PROJECT_DIR             Override default project directory
  REM_DB_PATH                 Override SQLite database path
  REM_REMOTE                  Override the cross-machine sync repo URL (empty disables)",
        env!("CARGO_PKG_VERSION")
    );
}

fn cmd_init(args: &[String]) -> Result<(), String> {
    let dir = args.iter().find(|a| !a.starts_with('-')).map(PathBuf::from);

    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    let mut store = Store::open(&ctx.db_path)?;
    let sync_stats = sync_project_transcripts(&mut store, &mut ctx)?;
    let remote_res = remote::target().map(|_| remote::sync_remote(&store, &ctx, CLI_REMOTE_TIMEOUT));
    let db_stats = store.stats()?;

    println!("Initialized rem memory pool:");
    println!("  project_root : {}", ctx.canonical_root.display());
    println!("  db_path      : {}", ctx.db_path.display());
    println!("  worktrees    : {}", ctx.worktree_roots.len());
    println!(
        "  synced       : {} files ingested, {} new events (total: {} sessions, {} events)",
        sync_stats.files_ingested, sync_stats.events_added, db_stats.sessions, db_stats.events
    );
    match remote_res {
        Some(Ok(rs)) if rs.busy => println!("  remote       : another sync is in progress"),
        Some(Ok(rs)) => println!(
            "  remote       : imported {} events ({} peers), exported {} events",
            rs.imported_events, rs.peers_synced, rs.exported_events
        ),
        Some(Err(e)) => eprintln!("rem remote warning: {e}"),
        None => {}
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
    if remote::target().is_some() {
        let rs = remote::sync_remote(&store, &ctx, CLI_REMOTE_TIMEOUT)?;
        if rs.busy {
            return Err("another remote sync is in progress, retry when it finishes".into());
        }
        println!(
            "Remote synced: imported {} events ({} peers), exported {} events{}",
            rs.imported_events,
            rs.peers_synced,
            rs.exported_events,
            if rs.pushed { " [pushed]" } else { "" }
        );
    }
    Ok(())
}

fn cmd_remote(args: &[String]) -> Result<(), String> {
    match args.first().map(String::as_str) {
        None => println!("remote: {}", remote::target().as_deref().map(remote::display_target)
            .as_deref().unwrap_or("(not configured)")),
        Some("--off") => {
            remote::set_target(None)?;
            println!("Disabled cross-machine sync.");
        }
        Some(url) if !url.starts_with('-') => {
            if ProjectContext::resolve(None).ok().and_then(|ctx| ctx.remotes()).is_some_and(|r| r.contains(url)) {
                eprintln!("Warning: this matches a Git remote of the current project. Rem will refuse to sync this project there.");
            }
            remote::set_target(Some(url))?;
            println!("Cross-machine sync repo: {}", remote::display_target(url));
        }
        Some(other) => return Err(format!("unknown remote argument: {other}\nUsage: rem remote [<git-url>|--off]")),
    }
    Ok(())
}

fn cmd_search(args: &[String]) -> Result<(), String> {
    let query = args.first().ok_or("usage: rem search <query> [dir]")?;
    let dir = args.get(1).map(PathBuf::from);
    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    require_initialized(&ctx)?;
    let mut store = Store::open(&ctx.db_path)?;
    let _ = sync_project_transcripts(&mut store, &mut ctx);
    let hits = store.search(query, None, None, None, None, None, 15)?;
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
    let rstatus = remote::status(&store, &ctx)?;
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
    if let Some(target) = rstatus.target {
        println!("remote       : {target}");
        println!("project_key  : {}", rstatus.project_key.as_deref().unwrap_or("- (no git remote; not synced)"));
        println!("replica_id   : {} (exported {} events)", rstatus.replica_id, rstatus.export_seq);
        for p in &rstatus.peers {
            let label = p.label.as_deref().map(|l| format!(" ({l})")).unwrap_or_default();
            println!("  peer       : {}{label}, {} events", p.replica_id, p.last_event_id);
        }
        if let Some(err) = rstatus.last_error {
            println!("last_error   : {err}");
        }
    }
    Ok(())
}
