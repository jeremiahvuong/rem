# Installing rem

Instructions for an agent installing `rem` for a user. Run each step, check its result, and report what was done.

## 1. Install the binary

Requires Rust. If `cargo --version` fails, install it from https://rustup.rs first.

```bash
cargo install --git https://github.com/jeremiahvuong/rem --locked
```

Verify with `~/.cargo/bin/rem --version`. Use the absolute path (e.g. `/Users/<user>/.cargo/bin/rem`) in every config below; MCP clients don't expand `~`.

## 2. Register the MCP server

Register `rem` once, globally, as a stdio server: command `<absolute path to rem>`, args `["mcp"]`, no env.

- **T3 Code:** call the `t3_mcp_server_update` tool with `name: "rem"` and `server: { "command": "<absolute path>", "args": ["mcp"], "enabled": true }`. It needs a full-access thread; if it is denied, ask the user to switch the thread to full-access, or to add the server in T3 Code's MCP settings. Don't edit T3's `settings.json` while T3 is running.
- **Claude Code:** `claude mcp add --scope user rem -- <absolute path> mcp`
- **Codex:** `codex mcp add rem -- <absolute path> mcp`

## 3. Opt in per project

`rem` only records projects that opt in. In each project the user wants remembered:

```bash
cd /path/to/project
rem init
```

This creates `<git-common-dir>/rem.db` and syncs existing transcripts; it adds no files to the working tree. Ask the user which projects to opt in rather than guessing.

## 4. Finish

Tell the user to restart their agents so new sessions load the `rem` MCP tools.

## Updating

```bash
cargo install --git https://github.com/jeremiahvuong/rem --locked --force
```

Then restart agents so running `rem mcp` servers load the new binary.
