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
  rem sync [dir] [--local|--pull|--push]     Incrementally ingest local transcripts and sync remote
  rem remote [<git-url|dir>|--off]           Configure global cross-machine sync target
  rem search <query> [dir]                   Search project memory via FTS5 BM25
  rem status [dir]                           Show resolved DB path, size, row counts, and remote status
  rem explorer [dir] [--port N] [--no-open]  Open lightweight local web UI for sessions, commands & SQL

ENV:
  REM_PROJECT_DIR             Override default project directory
  REM_DB_PATH                 Override SQLite database path
  REM_REMOTE                  Override global remote sync target (git URL or synced dir)",
        env!("CARGO_PKG_VERSION")
    );
}

fn cmd_init(args: &[String]) -> Result<(), String> {
    let dir = args.iter().find(|a| !a.starts_with('-')).map(PathBuf::from);

    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    let mut store = Store::open(&ctx.db_path)?;
    let sync_stats = sync_project_transcripts(&mut store, &mut ctx)?;
    let remote_res = remote::configured_target()
        .map(|_| remote::sync_remote(&mut store, &ctx, true, true, CLI_REMOTE_TIMEOUT));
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
    let mut dir: Option<PathBuf> = None;
    let mut do_pull = true;
    let mut do_push = true;
    for arg in args {
        match arg.as_str() {
            "--local" => {
                do_pull = false;
                do_push = false;
            }
            "--pull" => {
                do_pull = true;
                do_push = false;
            }
            "--push" => {
                do_pull = false;
                do_push = true;
            }
            s if !s.starts_with('-') && dir.is_none() => dir = Some(PathBuf::from(s)),
            other => return Err(format!("unknown sync flag: {other}")),
        }
    }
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
    if (do_pull || do_push) && remote::configured_target().is_some() {
        let rs = remote::sync_remote(&mut store, &ctx, do_pull, do_push, CLI_REMOTE_TIMEOUT)?;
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
        None => {
            let label = remote::machine_label().unwrap_or_else(|| "-".to_string());
            println!("machine_id   : {}", remote::machine_id());
            println!("machine      : {label}");
            match remote::configured_target() {
                Some(remote::RemoteTarget::Git(u)) => {
                    println!("remote       : {u} (git)");
                }
                Some(remote::RemoteTarget::Dir(p)) => {
                    println!("remote       : {} (dir)", p.display());
                }
                None => println!("remote       : (not configured)"),
            }
            Ok(())
        }
        Some("--off" | "off" | "none") => {
            remote::set_configured_target(None)?;
            println!("Disabled global remote sync.");
            Ok(())
        }
        Some(target) if !target.starts_with('-') => {
            let saved = remote::set_configured_target(Some(target))?;
            match saved {
                Some(remote::RemoteTarget::Git(u)) => {
                    println!("Configured global git remote: {u}");
                }
                Some(remote::RemoteTarget::Dir(p)) => {
                    println!("Configured global sync dir: {}", p.display());
                }
                None => println!("Disabled global remote sync."),
            }
            Ok(())
        }
        Some(other) => Err(format!(
            "unknown remote argument: {other}\nUsage: rem remote [<git-url|dir>|--off]"
        )),
    }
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
    let rstatus = remote::status(&store, &ctx);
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
        println!(
            "project_key  : {}",
            rstatus.project_key.as_deref().unwrap_or("-")
        );
        println!(
            "machine_id   : {}{}",
            rstatus.machine_id,
            rstatus
                .machine_label
                .as_deref()
                .map(|l| format!(" ({l})"))
                .unwrap_or_default()
        );
        println!(
            "remote_sync  : exported {}, {} peer(s)",
            rstatus.export_seq,
            rstatus.peers.len()
        );
        for p in &rstatus.peers {
            println!(
                "  peer       : {}{} (events: {})",
                p.machine_id,
                p.label
                    .as_deref()
                    .map(|l| format!(" ({l})"))
                    .unwrap_or_default(),
                p.last_event_id
            );
        }
        if let Some(err) = rstatus.last_error {
            println!("last_error   : {err}");
        }
    }
    Ok(())
}
