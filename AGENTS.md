# AGENTS.md

`rem` is a thin, single-binary Rust MCP server providing shared project memory backed by SQLite WAL + FTS5.

## Repo Conventions
- Keep dependencies minimal (`rusqlite` bundled, `serde`, `serde_json` only — no async runtime).
- Preserve append-only semantics on `events`; never add destructive background summarization or overwrite existing turns.
- Keep `memory_query` strictly read-only (`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON`).
- Run `cargo test` and `cargo build --release` after edits.
