# Rem

Rem is a thin, low-latency, single-binary Rust MCP server for shared project memory backed by **SQLite WAL + FTS5**.

Inspired by Hatchery's [_The bitter lesson for agent memory_](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory): instead of lossy write-time fact extraction or wikis, `rem` keeps an immutable append-only log of raw turns and lets agents query it with FTS5 and read-only SQL.

Specifically made in mind for [T3 Code](https://t3.codes/), however works with vanilla CLI Claude Code, Antigravity, and Codex.

## Architecture

<img src="figures/architecture.svg" alt="rem ingestion and shared SQLite WAL + FTS5 architecture" style="display:block;width:100%">

- **Opt-in per project across git worktrees:** only `rem init` creates `<git-common-dir>/rem.db` (shared by all worktrees, invisible to `git status`; falls back to `~/.local/share/rem/<slug>-<hash>.db` for non-git dirs).
- **Lazy incremental sync:** on read, ingests new turns from **Claude Code** (including subagents), **Codex**, and **Antigravity** (T3 provider + CLI), skipping unchanged files via `mtime + cursor`.
- **Cross-project threads:** rem follows T3 threads and side chats this project starts in another folder. Unrelated threads in that folder stay out of project memory.
- **Clean & redact:** strips T3 wrappers and duplicate handoff replays, redacts common secrets, and caps oversized blobs. A read-only lookup in T3 Code's state database identifies each fork's own thread. The handoff supplies a fallback `thread_id` when available.

## MCP

<img src="figures/query_flow.svg" alt="Progressive disclosure query flow" style="display:block;width:100%">

### Agent Tools:

- `memory_list_sessions` — orient on recent sessions, branches, and `thread_id`s
- `memory_search` — FTS5 BM25 search returning ranked snippets (decisions/handoffs first; falls back to OR when nothing matches every term)
- `memory_read` — read verbatim turns by `session_id` (`start_seq..=end_seq`) or chronologically across a handed-off `thread_id`, optionally filtered by `roles`
- `memory_query` — read-only SQLite `SELECT`/`WITH` escape hatch (2s timeout)
- `memory_append` — append an explicit `handoff`, `decision`, or `note`

`memory_append` returns a dedicated manual session ID. Read that ID to see the notes alone, or use `memory_read(thread_id)` for notes alongside the transcript. Notes that inherit their provider's thread follow later T3 corrections. An explicit `thread_id` or a caller's `T3CODE_THREAD_ID` used to assign the owner pins the note session. Older databases did not record how an owner was chosen, so existing assignments stay in place.

On upgrade, rem keeps existing events and cursors. Replaying a transcript can recover a previously skipped turn by appending it at the end of the session. Existing sequence numbers stay valid. The upgrade does not force a full history scan.

Keep the original cursors through the upgrade. They identify how far each file had been read. If only some were deleted, rem treats those files as new and may repeat earlier turns. If all were deleted, rem matches old turns by session, position and content. Identical turns in different files can then be ambiguous.

`memory_search` skips the caller's session when it can identify it from request metadata, Claude Code, or T3's active provider. The response names it in `excluded_session`. Earlier sessions in the same thread remain searchable. Default search also skips rem's own tool calls and results. Set `role` to `tool_call` or `tool_result` to inspect them, or use `memory_read` to read any session directly.

## Explorer

```bash
rem explorer [dir] [--port N] [--no-open]   # alias: rem ui
```

Starts a zero-dependency local web UI (`127.0.0.1`) to browse project memory directly in your browser:
- Browse sessions across Claude Code, Codex, and Antigravity, or click **thread** to view a handed-off T3 thread chronologically.
- Instant FTS5 search with role filters (`user`, `assistant`, `commands`, `results`, `handoff`).
- Built-in read-only SQL box (2s timeout) and on-demand **Sync**.

## Install & Setup

> **Installing with an agent?** Point it at [INSTALL.md](https://raw.githubusercontent.com/jeremiahvuong/rem/main/INSTALL.md); it covers T3 Code (including the agents it launches), Claude Code, and Codex.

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

To update, re-run the `cargo install` command (cargo rebuilds when `main` has new commits), then restart your agents so running `rem mcp` servers pick up the new binary.
