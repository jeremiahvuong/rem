# Installing rem

Instructions for an agent installing `rem` for a user. Run each step, check its result, and report what was done.

## 1. Install the binary

Check `rustc --version` for Rust 1.89 or later. If Rust is missing or too old, ask the user to install or update it from https://rustup.rs (don't run the installer without their OK).

```bash
cargo install --git https://github.com/jeremiahvuong/rem --locked
```

Cargo prints where it installed the binary (usually `~/.cargo/bin/rem` or `C:\Users\<user>\.cargo\bin\rem.exe` on Windows). Use that absolute path, written out in full (e.g. `/Users/<user>/.cargo/bin/rem` or `C:\Users\<user>\.cargo\bin\rem.exe`), as `<rem>` below; MCP clients don't expand `~`, and `~/.cargo/bin` may not be on your `PATH`. Verify with `<rem> --version`.

## 2. Register the MCP server

Register `rem` once, globally, as a stdio server: command `<rem>`, args `["mcp"]`, no env. Register it only in the client(s) the user runs. T3 Code passes its servers to every agent it launches (Claude Code, Codex, Antigravity), so for T3 use don't also add it to Claude Code or Codex.

- **T3 Code:** call the `t3_mcp_server_update` tool (find it with tool search if it's deferred) with `name: "rem"` and `server: { "command": "<rem>", "args": ["mcp"], "enabled": true }`. If the call is denied, ask the user to switch the thread to full-access or add the server in T3 Code's MCP settings. Don't edit T3's `settings.json` while T3 is running.
- **Claude Code:** `claude mcp add --scope user rem -- <rem> mcp` (if `rem` is already registered, run `claude mcp remove --scope user rem` first)
- **Codex:** `codex mcp add rem -- <rem> mcp`

## 3. Opt in per project

`rem` only records projects that opt in. Ask the user which projects to opt in rather than guessing, then for each:

```bash
<rem> init /path/to/project
```

This creates `<git-common-dir>/rem.db` and syncs existing transcripts; it adds no files to the working tree. Run it once per repo; its worktrees share the database.

## 4. Optional: Cross-machine sync

If the user wants cross-machine sync, check for Git 2.31 or later and ask for a separate **private** Git repository they own. Explain that anyone with access to it can read synced history from every initialized project with a Git remote. Use SSH or a Git credential helper and set the URL once per machine.

```bash
<rem> remote git@github.com:<user>/rem-memory.git
```

## 5. Finish

Tell the user to restart their agents so new sessions load the `rem` MCP tools.

## Updating

Re-run the install command; cargo rebuilds when `main` has new commits, and `cargo install --list` shows the installed commit:

```bash
cargo install --git https://github.com/jeremiahvuong/rem --locked
```

When upgrading from 1.1.0 with `REM_DB_PATH`, run `<rem> init` once from the original project with the same override. This binds the database to the project and preserves existing events. Default databases upgrade automatically.

Then restart agents so running `rem mcp` servers load the new binary.
