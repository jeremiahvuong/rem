# AGENTS.md

`rem` is a thin, single-binary Rust MCP server providing shared project memory backed by SQLite WAL + FTS5.

## Repo Conventions
- Keep dependencies minimal (`rusqlite` bundled, `serde`, `serde_json` only — no async runtime).
- Preserve append-only semantics on `events`; never add destructive background summarization or overwrite existing turns.
- Keep `memory_query` strictly read-only (`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`).
- Run `cargo test` and `cargo build --release` after edits.

## Project Memory (rem)

This project shares an append-only SQLite WAL + FTS5 memory log across all agents and git worktrees via the `rem` MCP server (`<git-common-dir>/rem.db`).

### When to query memory
- **Starting non-trivial work:** call `memory_list_sessions` to orient on recent branches, sessions, and handoffs.
- **Before editing an unfamiliar module or debugging an error:** call `memory_search` with the filename, symbol name, or error string to check past decisions and dead ends.
- **Inspecting a hit:** call `memory_read(session_id, start_seq, end_seq)` to read verbatim surrounding turns.
- **Structured lookups:** use `memory_query` for read-only SQL over `sessions` and `events`.

### When to write memory
- Raw turns from local transcripts are synced automatically on read.
- At the end of a significant task, call `memory_append(role="handoff", content=..., files_touched=[...])` with a concise note of what changed, what failed, and any open threads.
