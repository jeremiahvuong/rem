# AGENTS.md

`rem` is a thin, single-binary Rust MCP server providing shared project memory backed by SQLite WAL + FTS5.

## Repo Conventions

- Preserve append-only semantics on `events`; never add destructive background summarization or overwrite existing turns.
- Keep `memory_query` strictly read-only (`SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only = ON` + a deny-by-default SQLite authorizer). Preserve query runtime limits and serialized response budgets.
- Run `cargo test` and `cargo build --release` after edits.
- Releases are built and published automatically by `.github/workflows/release.yml` when a `Cargo.toml` version bump lands on `main` (or when pushing a matching `v<version>` tag).

## Research

This is largely based off of agent memory performance [research by Hatchery](https://hatchery.build/blog/the-bitter-lesson-for-agent-memory).

## Lightweight

- Keep dependencies minimal (`rusqlite` bundled, `serde`, `serde_json` only — no async runtime).
- Don't introduce unnecessary complexity and actively work towards reducing complexity.
- Code should be idiomatic but at the same time as short as possible.

## Performance

- Don't neglect performance; the difference between 1 ms and 20 ms is 1 million fold.
- Work towards improving performance.
