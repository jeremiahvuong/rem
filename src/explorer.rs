use crate::db::{open_existing_verified, schema_version, ReadOptions, Store, RESPONSE_BUDGET, RESPONSE_RESERVE};
use crate::project::{percent_decode, ProjectContext};
use crate::remote;
use crate::sync::sync_project_transcripts;
use serde_json::json;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

const EXPLORER_HTML: &str = include_str!("../templates/explorer.html");

pub fn cmd_explorer(args: &[String]) -> Result<(), String> {
    let (mut dir, mut port, mut open_browser, mut i) = (None, 0u16, true, 0);
    while i < args.len() {
        match args[i].as_str() {
            "--no-open" => open_browser = false,
            "--port" => {
                i += 1;
                port = args.get(i).ok_or("missing value for --port")?.parse().map_err(|_| "invalid port number")?;
            }
            s if !s.starts_with('-') && dir.is_none() => dir = Some(PathBuf::from(s)),
            other => return Err(format!("unknown explorer flag: {other}")),
        }
        i += 1;
    }

    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    let mut store = open_existing_verified(&ctx)?;
    let _ = sync_project_transcripts(&mut store, &mut ctx);
    if let Err(err) = remote::sync_remote(&store, &ctx, Duration::from_secs(10), remote::BG_PUSH_BATCHES) {
        eprintln!("rem remote warning: {err}");
    }

    let listener = TcpListener::bind(("127.0.0.1", port)).map_err(|e| format!("failed to bind 127.0.0.1:{port}: {e}"))?;
    let url = format!("http://{}", listener.local_addr().map_err(|e| e.to_string())?);
    println!("rem explorer : {url}\ndb_path      : {}\nPress Ctrl+C to stop.", ctx.db_path.display());
    if open_browser {
        let _ = launch_browser(&url);
    }
    for stream in listener.incoming().flatten() {
        let _ = handle_connection(stream, &mut ctx, &mut store);
    }
    Ok(())
}

fn launch_browser(url: &str) -> std::io::Result<std::process::Child> {
    #[cfg(target_os = "macos")]
    let mut cmd = Command::new("open");
    #[cfg(target_os = "linux")]
    let mut cmd = Command::new("xdg-open");
    #[cfg(target_os = "windows")]
    let mut cmd = {
        let mut c = Command::new("cmd");
        c.args(["/C", "start", ""]);
        c
    };
    cmd.arg(url).spawn()
}

fn handle_connection(mut stream: TcpStream, ctx: &mut ProjectContext, store: &mut Store) -> Result<(), String> {
    let mut reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).map_err(|e| e.to_string())? == 0 {
        return Ok(());
    }
    let mut parts = req_line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return write_resp(&mut stream, "400 Bad Request", "text/plain", b"bad request");
    };
    let mut content_len = 0usize;
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).map_err(|e| e.to_string())? == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_len = v.trim().parse().unwrap_or(0).min(65_536);
            }
        }
    }
    let mut body = vec![0u8; content_len];
    reader.read_exact(&mut body).map_err(|e| e.to_string())?;
    let body = String::from_utf8_lossy(&body);
    let (path, qs) = target.split_once('?').unwrap_or((target, ""));
    let params: HashMap<_, _> = qs
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|p| {
            let (k, v) = p.split_once('=').unwrap_or((p, ""));
            (percent_decode(k, true), percent_decode(v, true))
        })
        .collect();

    if path.starts_with("/api/") {
        if let Err(e) = schema_version(store.conn()) {
            return write_json(&mut stream, "409 Conflict", &json!({"error": e}));
        }
    }
    match (method, path) {
        ("GET", "/") => write_resp(&mut stream, "200 OK", "text/html; charset=utf-8", EXPLORER_HTML.as_bytes()),
        ("GET", "/api/info") => write_json(
            &mut stream,
            "200 OK",
            &json!({"project_root": ctx.canonical_root, "db_path": ctx.db_path, "branch": ctx.branch, "stats": store.stats()?}),
        ),
        ("GET", "/api/sessions") => write_json(&mut stream, "200 OK", &store.list_sessions(None, None, None, None, 200)?),
        ("GET", "/api/search") => {
            let q = params.get("q").map(String::as_str).unwrap_or("");
            let role = params.get("role").map(String::as_str).filter(|s| !s.is_empty());
            match store.search(q, None, role, None, None, None, 50) {
                Ok(hits) => write_json(&mut stream, "200 OK", &hits),
                Err(e) => write_json(&mut stream, "400 Bad Request", &json!({"error": e})),
            }
        }
        ("GET", "/api/read") => {
            let start = params.get("start").and_then(|s| s.parse().ok()).unwrap_or(0);
            let end = params.get("end").and_then(|s| s.parse().ok()).unwrap_or(i64::MAX);
            let opts = ReadOptions { max_chars_per_event: Some(16_384), max_bytes: Some(RESPONSE_BUDGET - RESPONSE_RESERVE) };
            let res = if let Some(tid) = params.get("thread_id") {
                store.read_thread(tid, start, Some(end), opts, &[])
            } else if let Some(sid) = params.get("session_id") {
                store.read_session(sid, start, Some(end), opts, &[])
            } else {
                Err("missing session_id or thread_id".into())
            };
            match res {
                Ok(p) => write_json(&mut stream, "200 OK", &json!({"events": p.events, "next_start": p.next_start, "truncated": p.truncated})),
                Err(e) => write_json(&mut stream, "400 Bad Request", &json!({"error": e})),
            }
        }
        ("POST", "/api/sync") => match sync_project_transcripts(store, ctx) {
            Ok(stats) => match remote::sync_remote(store, ctx, Duration::from_secs(15), remote::BG_PUSH_BATCHES) {
                Ok(rem) => write_json(
                    &mut stream,
                    "200 OK",
                    &json!({
                        "files_scanned": stats.files_scanned,
                        "files_ingested": stats.files_ingested,
                        "events_added": stats.events_added,
                        "warning": stats.warning,
                        "remote": rem.unwrap_or_default()
                    }),
                ),
                Err(e) => write_json(&mut stream, "502 Bad Gateway", &json!({"error": e})),
            },
            Err(e) => write_json(&mut stream, "500 Internal Server Error", &json!({"error": e})),
        },
        ("POST", "/api/sql") => match store.query_read_only(&body, 200) {
            Ok(res) if params.get("meta").is_some_and(|v| v == "1") => write_json(&mut stream, "200 OK", &res),
            Ok(res) => write_json(&mut stream, "200 OK", &res.rows),
            Err(e) => write_json(&mut stream, "400 Bad Request", &json!({"error": e})),
        },
        _ => write_json(&mut stream, "404 Not Found", &json!({"error": "not found"})),
    }
}

fn write_json(stream: &mut TcpStream, status: &str, val: &impl serde::Serialize) -> Result<(), String> {
    let bytes = serde_json::to_vec(val).map_err(|e| e.to_string())?;
    write_resp(stream, status, "application/json; charset=utf-8", &bytes)
}

fn write_resp(stream: &mut TcpStream, status: &str, ctype: &str, body: &[u8]) -> Result<(), String> {
    let hdr = format!("HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
    stream.write_all(hdr.as_bytes()).and_then(|_| stream.write_all(body)).and_then(|_| stream.flush()).map_err(|e| e.to_string())
}
