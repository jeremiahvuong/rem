---
name: rem
description: >-
  Query and update this project's shared append-only memory pool (SQLite WAL + FTS5)
  via the rem MCP server across Claude Code, Codex, Antigravity, and all git worktrees.
  Use when orienting on recent project activity, checking prior architectural decisions or
  dead ends before editing unfamiliar code, debugging recurring errors, tracing what
  another agent did in a prior session or handed-off thread, or recording a task handoff.
---

# Project Memory (`rem`)

This project is initialized with `rem` — a shared, append-only SQLite WAL + FTS5 log stored at `<git-common-dir>/rem.db` (shared across all git worktrees of this repo and invisible to `git status`). Raw turns from local **Claude Code** (including subagents), **Codex**, and **Antigravity** sessions are synced incrementally on every read.

## Standard Workflow

1. **Orient first (`memory_list_sessions`)**
   - Call `memory_list_sessions(limit=15)` at the start of non-trivial work to see recent sessions, branches, `thread_id`s, and titles across all agents.
   - Filter by `agent` (`claude-code`, `codex`, `antigravity`), `thread_id`, `since_hours`, or `branch`.

2. **Search before guessing (`memory_search`)**
   - Search with concrete anchors: filenames, symbol names, error messages, or feature keywords.
   - Supports SQLite FTS5 syntax (`"exact phrase"`, `AND`/`OR`/`NOT`, Porter stemming) and falls back to literal quoting if punctuation causes a syntax error.
   - Narrow noisy results with `file`, `role` (`user`, `assistant`, `tool_call`, `tool_result`, `handoff`, `decision`, `note`), `since_hours`, or `branch`.
   - Each hit returns `session_id`, `thread_id`, `seq`, and a short BM25 snippet.

3. **Zoom in verbatim (`memory_read`)**
   - Single provider session: `memory_read(session_id="...", start_seq=N-5, end_seq=N+10)`.
   - Full cross-provider T3 thread (chronological across handoffs): `memory_read(thread_id="...", start_seq=0, end_seq=30)`.
   - Keep `max_chars_per_event` bounded (default `4000`) so large logs don't bloat context.

4. **Structured lookups (`memory_query`)**
   - Read-only SQLite `SELECT` / `WITH` escape hatch (enforced read-only, 2-second timeout).
   - Tables:
     - `sessions(session_id, thread_id, agent, branch, git_sha, started_at, updated_at, title)`
     - `events(id, session_id, seq, ts, role, tool_name, content, files_touched)`
     - `events_fts(content, files_touched)`

5. **Record a handoff (`memory_append`)**
   - At the end of a substantial task or dead-end investigation, append a concise note:
     `memory_append(role="handoff", content="...", files_touched=["..."])`
   - Roles: `handoff` (default), `decision`, or `note`. Never overwrites prior events.

## Practical Caveats
- **`branch` filter:** populated for `claude-code`, `codex`, and `memory_append`, but `NULL` for `antigravity`. Omit `branch` when searching broadly across all providers.
- **Verify against `HEAD`:** past findings reflect the codebase at `ts` / `git_sha`; always check current code before acting on an older session's assumption.
- **Opt-in per project:** if a tool reports `rem is not initialized`, run `rem init` in that project root.
