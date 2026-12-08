use crate::db::Store;
use crate::project::ProjectContext;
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
    let mut dir: Option<PathBuf> = None;
    let mut port: u16 = 0;
    let mut open_browser = true;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--no-open" => open_browser = false,
            "--port" => {
                i += 1;
                port = args
                    .get(i)
                    .ok_or("missing value for --port")?
                    .parse::<u16>()
                    .map_err(|_| "invalid port number")?;
            }
            s if !s.starts_with('-') && dir.is_none() => dir = Some(PathBuf::from(s)),
            other => return Err(format!("unknown explorer flag: {other}")),
        }
        i += 1;
    }

    let mut ctx = ProjectContext::resolve(dir.as_deref())?;
    if !ctx.db_path.exists() {
        return Err(format!(
            "rem is not initialized for {} (no db at {}). Run `rem init` first.",
            ctx.canonical_root.display(),
            ctx.db_path.display()
        ));
    }

    let mut store = Store::open(&ctx.db_path)?;
    let _ = sync_project_transcripts(&mut store, &mut ctx);
    let _ = remote::sync_remote(&mut store, &ctx, true, true, Duration::from_secs(10));

    let listener = TcpListener::bind(("127.0.0.1", port))
        .map_err(|e| format!("failed to bind 127.0.0.1:{port}: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    let url = format!("http://{addr}");

    println!("rem explorer : {url}");
    println!("db_path      : {}", ctx.db_path.display());
    println!("Press Ctrl+C to stop.");

    if open_browser {
        let _ = launch_browser(&url);
    }

    for stream in listener.incoming().flatten() {
        let _ = handle_connection(stream, &mut ctx, &mut store);
    }
    Ok(())
}

fn launch_browser(url: &str) -> Result<(), String> {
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
    cmd.arg(url).spawn().map_err(|e| e.to_string())?;
    Ok(())
}

fn handle_connection(
    mut stream: TcpStream,
    ctx: &mut ProjectContext,
    store: &mut Store,
) -> Result<(), String> {
    let mut reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).map_err(|e| e.to_string())? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return write_response(&mut stream, "400 Bad Request", "text/plain", b"bad request");
    }
    let method = parts[0];
    let target = parts[1];

    let mut content_length: usize = 0;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).map_err(|e| e.to_string())?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().unwrap_or(0).min(65_536);
            }
        }
    }

    let mut body_bytes = vec![0u8; content_length];
    if content_length > 0 {
        reader
            .read_exact(&mut body_bytes)
            .map_err(|e| e.to_string())?;
    }
    let body = String::from_utf8_lossy(&body_bytes);

    let (path, query_str) = target.split_once('?').unwrap_or((target, ""));
    let params = parse_query(query_str);

    match (method, path) {
        ("GET", "/") => write_response(
            &mut stream,
            "200 OK",
            "text/html; charset=utf-8",
            EXPLORER_HTML.as_bytes(),
        ),
        ("GET", "/api/info") => {
            let stats = store.stats()?;
            let payload = json!({
                "project_root": ctx.canonical_root,
                "db_path": ctx.db_path,
                "branch": ctx.branch,
                "stats": stats
            });
            write_json(&mut stream, "200 OK", &payload)
        }
        ("GET", "/api/sessions") => {
            let sessions = store.list_sessions(None, None, None, None, 200)?;
            write_json(&mut stream, "200 OK", &json!(sessions))
        }
        ("GET", "/api/search") => {
            let q = params.get("q").map(String::as_str).unwrap_or("");
            let role = params.get("role").map(String::as_str).filter(|s| !s.is_empty());
            match store.search(q, None, role, None, None, None, 50) {
                Ok(hits) => write_json(&mut stream, "200 OK", &json!(hits)),
                Err(e) => write_json(&mut stream, "400 Bad Request", &json!({ "error": e })),
            }
        }
        ("GET", "/api/read") => {
            let start = params.get("start").and_then(|s| s.parse().ok()).unwrap_or(0);
            let end = params.get("end").and_then(|s| s.parse().ok()).unwrap_or(start + 200);
            let res = if let Some(tid) = params.get("thread_id") {
                store.read_thread(tid, start, Some(end), 16_384, &[])
            } else if let Some(sid) = params.get("session_id") {
                store.read_session(sid, start, Some(end), 16_384, &[])
            } else {
                Err("missing session_id or thread_id".to_string())
            };
            match res {
                Ok(page) => write_json(&mut stream, "200 OK", &json!({ "events": page.events })),
                Err(e) => write_json(&mut stream, "400 Bad Request", &json!({ "error": e })),
            }
        }
        ("POST", "/api/sync") => match sync_project_transcripts(store, ctx) {
            Ok(stats) => {
                let remote_stats = remote::configured_target()
                    .and_then(|_| remote::sync_remote(store, ctx, true, true, Duration::from_secs(15)).ok());
                write_json(
                    &mut stream,
                    "200 OK",
                    &json!({
                        "files_scanned": stats.files_scanned,
                        "files_ingested": stats.files_ingested,
                        "events_added": stats.events_added,
                        "remote": remote_stats
                    }),
                )
            }
            Err(e) => write_json(&mut stream, "500 Internal Server Error", &json!({ "error": e })),
        },
        ("POST", "/api/sql") => match store.query_read_only(&body, 200) {
            Ok(rows) => write_json(&mut stream, "200 OK", &json!(rows)),
            Err(e) => write_json(&mut stream, "400 Bad Request", &json!({ "error": e })),
        },
        _ => write_json(&mut stream, "404 Not Found", &json!({ "error": "not found" })),
    }
}

fn write_json(stream: &mut TcpStream, status: &str, val: &serde_json::Value) -> Result<(), String> {
    let bytes = serde_json::to_vec(val).map_err(|e| e.to_string())?;
    write_response(stream, status, "application/json; charset=utf-8", &bytes)
}

fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> Result<(), String> {
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).map_err(|e| e.to_string())?;
    stream.write_all(body).map_err(|e| e.to_string())?;
    stream.flush().map_err(|e| e.to_string())
}

fn parse_query(q: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for pair in q.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(k), percent_decode(v));
    }
    map
}

fn percent_decode(s: &str) -> String {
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
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}
