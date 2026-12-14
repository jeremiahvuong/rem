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

## MCP

<img src="figures/query_flow.svg" alt="Progressive disclosure query flow" style="display:block;width:100%">

### Agent Tools:

- `memory_list_sessions` — orient on recent sessions, branches, and `thread_id`s
- `memory_search` — FTS5 BM25 search returning ranked snippets (decisions/handoffs first; falls back to OR when nothing matches every term)
- `memory_read` — read verbatim turns by `session_id` (`start_seq..=end_seq`) or chronologically across a handed-off `thread_id`, optionally filtered by `roles`
- `memory_query` — read-only SQLite `SELECT`/`WITH` escape hatch (~2s timeout, 256 KiB result budget)
- `memory_append` — append an explicit `handoff`, `decision`, or `note`

All five tools accept `project_dir` to read sessions or append notes in any project where you have run `rem init`. For example, use `memory_search(query: "migration", project_dir: "../api")` and pass the same `project_dir` to `memory_read`. Paths can be absolute or relative to the server's working directory. The server can start in an uninitialized folder.

Omit `project_dir` to use the launch project (`REM_PROJECT_DIR` or the working directory). Its worktrees share the same database, including any `REM_DB_PATH` override. Other projects use their own default databases. Listing, searching and reading sync only the selected project's transcripts. Pass `sync: false` to skip sync or `sync: true` to force it. `memory_query` never syncs.

`memory_append` returns a dedicated manual session ID. Read that ID to see the notes alone, or use `memory_read(thread_id)` for notes alongside the transcript. Notes that inherit their provider's thread follow later T3 corrections. An explicit `thread_id` or a caller's `T3CODE_THREAD_ID` used to assign the owner pins the note session. Older databases did not record how an owner was chosen, so existing assignments stay in place.

On upgrade, rem keeps existing events and cursors. Replaying a transcript can recover a previously skipped turn by appending it at the end of the session. Existing sequence numbers stay valid. The upgrade does not force a full history scan.

When a rewrite changes both a turn's position and its order in the file, rem checks the provider timestamp, session, part and contents against unused events from that file. Without a timestamp, the turn may appear again. A replacement identical to a removed turn in all those fields can look like the original.

Unchanged files can still lack source links after an upgrade. On the first replay of a changed Codex log, rem can recover a shifted turn when its timestamp and contents identify one old event within the saved cursor. It rules out other providers, already linked slots and unchanged Codex headers with different session IDs. If another file could still own the turn, rem keeps both copies. This can happen when two logs share a session or an unlinked log is missing, changed or unreadable.

Keep the original cursors through the upgrade. They identify how far each file had been read. If only some were deleted, rem treats those files as new and may repeat earlier turns. If all were deleted, rem matches old turns by session, position and content. Identical turns in different files can then be ambiguous.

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

Building rem requires Rust 1.89 or later.

```bash
cargo install --git https://github.com/jeremiahvuong/rem --locked
```

Register once as a global MCP server in T3 Code (`command`: the absolute path to the binary, e.g. `/Users/<you>/.cargo/bin/rem`, `args`: `["mcp"]`). For standalone Claude Code or Codex, see [INSTALL.md](INSTALL.md). Then opt in per project:

```bash
cd /path/to/project
rem init
rem explorer   # optional local web UI for sessions, commands, search & read-only SQL
```

`rem init` creates `<git-common-dir>/rem.db` and syncs existing transcripts without adding any files to your working tree.

If a Claude or Codex log points to a missing project folder, rem checks again on later syncs. Once the folder returns, rem verifies that it still belongs to the project before importing the log.

To speed up restarts, rem keeps a disposable `rem.db.hints` file beside the database. It contains hashes of cursor metadata, session IDs and sampled log bytes. SQLite keeps the actual progress. You can delete the cache at any time. Without matching hints, rem checks skipped Codex headers again and replays changed JSONL files.

rem treats a log with unchanged size and millisecond modification time as unchanged. Before resuming a growing log, it checks up to 4 KiB at each end of the previously read portion and the inode on Unix. An in-place edit confined to the unsampled middle can go undetected.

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

To update, re-run the `cargo install` command (cargo rebuilds when `main` has new commits), then restart your agents so running `rem mcp` servers pick up the new binary.

**Upgrading from 1.1.0 with `REM_DB_PATH`?** Run `rem init` once in the original project with the same `REM_DB_PATH` before restarting agents. This binds the existing database to that project and preserves its events. Default databases upgrade automatically on the next write. `memory_query` never upgrades a database.
