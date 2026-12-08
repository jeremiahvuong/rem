# Rem

Rem is a thin, low-latency, single-binary Rust MCP server for shared project memory backed by **SQLite WAL + FTS5**.

Inspired by Hatchery's [_The bitter lesson for agent memory_](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory): instead of lossy write-time fact extraction or wikis, `rem` keeps an immutable append-only log of raw turns and lets agents query it with FTS5 and read-only SQL.

Specifically made in mind for [T3 Code](https://t3.codes/), however works with vanilla CLI Claude Code, Antigravity, and Codex.

## Architecture

<img src="figures/architecture.svg" alt="rem ingestion and shared SQLite WAL + FTS5 architecture" style="display:block;width:100%">

- **Opt-in per project across git worktrees:** only `rem init` creates `<git-common-dir>/rem.db` (shared by all worktrees, invisible to `git status`; falls back to `~/.local/share/rem/<slug>-<hash>.db` for non-git dirs).
- **Lazy incremental sync:** on read, ingests new turns from **Claude Code** (including subagents), **Codex**, and **Antigravity** (T3 provider + CLI), skipping unchanged files via `mtime + cursor`.
- **Cross-project threads:** a T3 thread this project starts in another folder (e.g. a blog post launched from a research repo) is adopted and kept in sync here; threads in that folder that this project didn't start are never ingested.
- **Cross-machine sync (optional):** point every machine at one private git repo (`rem remote <git-url>`); each project's rem.db pushes its redacted turns there and pulls the other machines' in the background, adding nothing to MCP query latency and never touching the project's own `origin`. Projects without a git remote don't sync.
- **Clean & redact:** strips T3 harness wrappers and duplicate handoff replays (extracting `thread_id`, with read-only fallback to T3 Code's state db), redacts common secrets, and caps oversized blobs.

## MCP

<img src="figures/query_flow.svg" alt="Progressive disclosure query flow" style="display:block;width:100%">

### Agent Tools:

- `memory_list_sessions` — orient on recent sessions, branches, and `thread_id`s
- `memory_search` — FTS5 BM25 search returning ranked snippets (decisions/handoffs first; falls back to OR when nothing matches every term)
- `memory_read` — read verbatim turns by `session_id` (`start_seq..=end_seq`) or chronologically across a handed-off `thread_id`, optionally filtered by `roles`
- `memory_query` — read-only SQLite `SELECT`/`WITH` escape hatch (2s timeout)
- `memory_append` — append an explicit `handoff`, `decision`, or `note`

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

To share memory across machines (e.g. your laptop and remote T3 environments), create one empty **private** git repo and set it once per machine:

```bash
rem remote git@github.com:<you>/rem-memory.git
```

Every `rem init`'d project then syncs in the background with the same project on your other machines (matched by its git remote URL).

To update, re-run the `cargo install` command (cargo rebuilds when `main` has new commits), then restart your agents so running `rem mcp` servers pick up the new binary.
