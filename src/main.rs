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
use std::path::PathBuf;
use std::process;
use sync::sync_project_transcripts;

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
  rem init [dir]                             Initialize project rem.db and sync transcripts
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
    let dir = args.iter().find(|a| !a.starts_with('-')).map(PathBuf::from);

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
