# Rem

Rem is a thin, low-latency, single-binary Rust MCP server for shared project memory backed by **SQLite WAL + FTS5**.

Inspired by Hatchery's [_The bitter lesson for agent memory_](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory): instead of lossy write-time fact extraction or wikis, `rem` keeps an immutable append-only log of raw turns and lets agents query it with FTS5 and read-only SQL.

Specifically made in mind for [T3 Code](https://t3.codes/), however works with vanilla CLI Claude Code, Antigravity, and Codex.

## Architecture

<img src="figures/architecture.svg" alt="rem ingestion and shared SQLite WAL + FTS5 architecture" style="display:block;width:100%">

- **Opt-in per project across git worktrees:** only `rem init` creates `<git-common-dir>/rem.db` (shared by all worktrees, invisible to `git status`; falls back to `~/.local/share/rem/<slug>-<hash>.db` for non-git dirs).
- **Lazy incremental sync:** on read, ingests new turns from **Claude Code** (including subagents), **Codex**, and **Antigravity** (T3 provider + CLI), skipping unchanged files via `mtime + cursor`.
- **Cross-project threads:** rem follows T3 threads and side chats this project starts in another folder. Unrelated threads in that folder stay out of project memory.
- **Cross-machine sync (optional)** exchanges redacted turns through a separate private Git repository. Projects without a Git remote stay local. Rem refuses to sync to a URL that matches one of the project's fetch or push URLs after normalization.
- **Clean & redact:** strips T3 wrappers and duplicate handoff replays, redacts common secrets, and caps oversized blobs. A read-only lookup in T3 Code's state database identifies each fork's own thread. The handoff supplies a fallback `thread_id` when available.

### Storage and ranking in 2.0

- **Compressed payloads:** content from 512 bytes to 64 KiB is stored as LZ4 when that saves at least 32 bytes, and decompressed on read. Anything else stays plain text. Nothing is dropped or summarized, and `events.content` still reads as plain text through `memory_query` and the explorer. The `sqlite3` shell lacks the decoder and cannot read `events`.
- **Prose first:** `prose_fts` indexes conversation turns and notes without tool logs, and `events_fts` still covers everything. Search fills results tier by tier: turns matching every term before partial matches, and prose before tool hits within each. Inside a tier, a session's third and later hits rank below other sessions' first two. The count restarts in each tier, so one session can still lead several tiers. `score` is only comparable within a table.
- **Resumable sync:** history is pushed in batches of about 32 MiB and fetched one machine at a time, so an interrupted sync continues where it stopped.

**Upgrading:** the first command that can write to a project (any command or tool except `memory_query`) migrates its database (schema v11) in place, which needs free disk space for a temporary copy. `memory_query` is read-only: it still reads an older database, but `prose_fts` is missing until something else migrates it. Databases used by rem 2.0 require rem 2.0 or later, so restart every agent still running an older `rem mcp`. Machines on 1.4 and 2.0 can still sync with each other.

## MCP

<img src="figures/query_flow.svg" alt="Progressive disclosure query flow" style="display:block;width:100%">

### Agent Tools:

- `memory_list_sessions` — orient on recent sessions, branches, and `thread_id`s
- `memory_search` — FTS5 BM25 search returning ranked snippets (decisions, handoffs, and notes boosted; adds partial matches when fewer than three turns match every term)
- `memory_read` — read verbatim turns by `session_id` (`start_seq..=end_seq`) or chronologically across a handed-off `thread_id`, optionally filtered by `roles`
- `memory_query` — read-only SQLite `SELECT`/`WITH` escape hatch (~2s timeout, 256 KiB result budget); find text with `events_fts MATCH` or `prose_fts MATCH`, not `LIKE`
- `memory_append` — append an explicit `handoff`, `decision`, or `note`

All five tools accept `project_dir` to read sessions or append notes in any project where you have run `rem init`. For example, use `memory_search(query: "migration", project_dir: "../api")` and pass the same `project_dir` to `memory_read`. Paths can be absolute or relative to the server's working directory. The server can start in an uninitialized folder.

Omit `project_dir` to use the launch project (`REM_PROJECT_DIR` or the working directory). Its worktrees share the same database, including any `REM_DB_PATH` override. Other projects use their own default databases. Listing, searching and reading sync only the selected project's transcripts. Pass `sync: false` to skip sync or `sync: true` to force it. `memory_query` never syncs.

`memory_append` returns a dedicated manual session ID. Read that ID to see the notes alone, or use `memory_read(thread_id)` for notes alongside the transcript. Notes that inherit their provider's thread follow later T3 corrections. An explicit `thread_id` or a caller's `T3CODE_THREAD_ID` used to assign the owner pins the note session.

When a rewrite changes both a turn's position and its order in the file, rem checks the provider timestamp, session, part and contents against unused events from that file. Without a timestamp, the turn may appear again. A replacement identical to a removed turn in all those fields can look like the original.

`memory_search` skips the caller's session when it can identify it from request metadata, Claude Code, or T3's active provider. The response names it in `excluded_session`. Earlier sessions in the same thread remain searchable. Default search also skips rem's own tool calls and results. Set `role` to `tool_call` or `tool_result` to inspect them, or use `memory_read` to read any session directly.

## Explorer

```bash
rem explorer [dir] [--port N] [--no-open]   # alias: rem ui
```

Starts a zero-dependency local web UI (`127.0.0.1`) to browse project memory directly in your browser:
- Browse sessions across Claude Code, Codex, and Antigravity, or click **thread** to view a handed-off T3 thread chronologically.
- Instant FTS5 search with role filters (`user`, `assistant`, `commands`, `results`, `handoff`).
- Built-in read-only SQL box (~2s timeout) and on-demand **Sync**.

## Install & Setup

> **Installing with an agent?** Point it at [INSTALL.md](https://raw.githubusercontent.com/jeremiahvuong/rem/main/INSTALL.md); it covers T3 Code (including the agents it launches), Claude Code, and Codex.

### Prebuilt binary (recommended)

Prebuilt binaries and `SHA256SUMS` are published on [GitHub Releases](https://github.com/jeremiahvuong/rem/releases/latest) for macOS (`arm64`, `x86_64`), Linux (`x86_64`, `arm64`, static `musl`), and Windows (`x86_64`).

**macOS & Linux:**

```bash
(set -euo pipefail
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) target=aarch64-apple-darwin ;;
  Darwin-x86_64) target=x86_64-apple-darwin ;;
  Linux-x86_64) target=x86_64-unknown-linux-musl ;;
  Linux-aarch64|Linux-arm64) target=aarch64-unknown-linux-musl ;;
  *) echo "Unsupported platform; install from source with cargo" >&2; exit 1 ;;
esac
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mkdir -p ~/.local/bin
curl -fsSL "https://github.com/jeremiahvuong/rem/releases/latest/download/rem-$target.tar.gz" | tar -xz -C "$tmp"
mv -f "$tmp/rem" ~/.local/bin/rem)
```

**Windows (PowerShell):**

```powershell
$dir = "$env:LOCALAPPDATA\rem"
New-Item -ItemType Directory -Force $dir | Out-Null
$zip = Join-Path $env:TEMP "rem.zip"
Invoke-WebRequest "https://github.com/jeremiahvuong/rem/releases/latest/download/rem-x86_64-pc-windows-msvc.zip" -OutFile $zip
Expand-Archive $zip -DestinationPath $dir -Force
Remove-Item $zip
```

### From source

Building from source requires Rust 1.89 or later:

```bash
cargo install --git https://github.com/jeremiahvuong/rem --locked
```

### Register & opt in

Register once as a global MCP server in T3 Code (`command`: the absolute path to the binary, e.g. `/Users/<you>/.local/bin/rem`, `args`: `["mcp"]`). For standalone Claude Code or Codex, see [INSTALL.md](INSTALL.md). Then opt in per project:

```bash
cd /path/to/project
rem init
rem explorer   # optional local web UI for sessions, commands, search & read-only SQL
```

`rem init` creates `<git-common-dir>/rem.db` and syncs existing transcripts without adding any files to your working tree.

If a Claude or Codex log points to a missing project folder, rem checks again on later syncs. Once the folder returns, rem verifies that it still belongs to the project before importing the log.

rem treats a log with unchanged size and millisecond modification time as unchanged. Before resuming a growing log, it checks up to 4 KiB at each end of the previously read portion and the inode on Unix (stored alongside cursors in SQLite). An in-place edit confined to the unsampled middle can go undetected.

### Optional cross-machine sync

Create a separate, empty **private** Git repository for memory and configure it once per machine. Use Git 2.31 or later and SSH or a Git credential helper to keep tokens out of the URL.

```bash
rem remote git@github.com:<you>/rem-memory.git
```

This setting applies to **all initialized projects** on the machine. Anyone with access to the memory repository can read the synced history. Redaction catches common secret patterns and can miss sensitive content.

Before syncing, rem checks both fetch and push destinations after Git applies `insteadOf` and `pushInsteadOf` rules. It refuses to publish into the project itself or a project remote in any verified worktree.

If you use `--separate-git-dir` and a linked worktree cannot locate the primary checkout, use absolute Git remote URLs or configure `core.worktree`. Rem stops remote sync when it cannot resolve a relative destination.

Rem identifies a project by the primary checkout's resolved, normalized fetch URL for `origin`, falling back to the first repository fetch URL. Clones with the same resolved URL share memory. For local repositories, rem uses the common Git directory shared by all worktrees. If a Git alias or local path has a different project key than in an earlier 1.2.0 prerelease, upgrade and sync each machine to republish its local history. The old refs stay separate.

Each database publishes its own Git ref. Identical notes written offline at different times are kept separately. Copies at the same position and millisecond can look like one note. The MCP server syncs in the background and briefly tries to finish pending work on exit. If a push fails, the next sync retries from SQLite.

Use `rem sync` to sync now and `rem status` to check peers and the last error. `rem remote --off` clears the saved setting and leaves existing history intact. The `REM_REMOTE` environment variable overrides the saved setting. An empty value disables sync for that process.

### Updates

Re-run the prebuilt install command above (or `cargo install --git https://github.com/jeremiahvuong/rem --locked` if installed from source), then restart your agents so running `rem mcp` servers pick up the new binary.
