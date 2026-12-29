# Installing rem

Instructions for an agent installing `rem` for a user. Run each step, check its result, and report what was done.

## 1. Install the binary

Prefer the prebuilt binary from GitHub Releases (no Rust toolchain required).

**macOS & Linux** — detect the target from `uname -s` and `uname -m` (`Darwin-arm64` → `aarch64-apple-darwin`, `Darwin-x86_64` → `x86_64-apple-darwin`, `Linux-x86_64` → `x86_64-unknown-linux-musl`, `Linux-aarch64`/`Linux-arm64` → `aarch64-unknown-linux-musl`), verify `SHA256SUMS`, and move into `~/.local/bin/rem` atomically:

```bash
(set -euo pipefail
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) target=aarch64-apple-darwin ;;
  Darwin-x86_64) target=x86_64-apple-darwin ;;
  Linux-x86_64) target=x86_64-unknown-linux-musl ;;
  Linux-aarch64|Linux-arm64) target=aarch64-unknown-linux-musl ;;
  *) echo "Unsupported platform" >&2; exit 1 ;;
esac
base="https://github.com/jeremiahvuong/rem/releases/latest/download"
asset="rem-$target.tar.gz"
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
curl -fsSL "$base/$asset" -o "$tmp/$asset"
curl -fsSL "$base/SHA256SUMS" -o "$tmp/SHA256SUMS"
(cd "$tmp" && grep -E "^[0-9a-f]{64}  $asset\$" SHA256SUMS | if command -v sha256sum >/dev/null; then sha256sum -c -; else shasum -a 256 -c -; fi)
tar -xzf "$tmp/$asset" -C "$tmp"
mkdir -p ~/.local/bin
mv -f "$tmp/rem" ~/.local/bin/rem)
```

**Windows (x86_64, PowerShell)** — download, verify against `SHA256SUMS`, and extract to `%LOCALAPPDATA%\rem\rem.exe`:

```powershell
$base = "https://github.com/jeremiahvuong/rem/releases/latest/download"
$asset = "rem-x86_64-pc-windows-msvc.zip"
$tmp = Join-Path $env:TEMP "rem-install"
New-Item -ItemType Directory -Force $tmp | Out-Null
try {
  Invoke-WebRequest "$base/$asset" -OutFile "$tmp\$asset"
  Invoke-WebRequest "$base/SHA256SUMS" -OutFile "$tmp\SHA256SUMS"
  $expected = ((Select-String -Path "$tmp\SHA256SUMS" -Pattern "  $([regex]::Escape($asset))$").Line -split '\s+')[0]
  $actual = (Get-FileHash "$tmp\$asset" -Algorithm SHA256).Hash.ToLower()
  if ($actual -ne $expected.ToLower()) { throw "Checksum mismatch" }
  $dir = "$env:LOCALAPPDATA\rem"
  New-Item -ItemType Directory -Force $dir | Out-Null
  Expand-Archive "$tmp\$asset" -DestinationPath $dir -Force
} finally {
  Remove-Item $tmp -Recurse -Force -ErrorAction SilentlyContinue
}
```

**Fallback (build from source)** — if the platform is not listed above (e.g. Windows ARM64) or the user prefers Cargo, check `rustc --version` for Rust 1.89 or later (ask before installing from https://rustup.rs) and run:

```bash
cargo install --git https://github.com/jeremiahvuong/rem --locked
```

Use the full absolute path to the installed binary (e.g. `/Users/<user>/.local/bin/rem`, `C:\Users\<user>\AppData\Local\rem\rem.exe`, or `~/.cargo/bin/rem` expanded if built with Cargo) as `<rem>` below; MCP clients don't expand `~`, and `~/.local/bin` or `%LOCALAPPDATA%\rem` may not be on `PATH`. Verify with `<rem> --version`.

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

Check which `<rem>` path is currently registered in the user's MCP client(s) so you update the binary they actually run:

- **Prebuilt binary:** re-run the release install command above, moving the new binary onto the existing `<rem>` path (using a temp file + `mv -f` on Unix; on Windows, stop any running `rem.exe` first if the file is locked). Verify with `<rem> --version`.
- **Cargo install:** re-run `cargo install --git https://github.com/jeremiahvuong/rem --locked` (cargo rebuilds when `main` has new commits; `cargo install --list` shows the installed commit), or switch to the prebuilt binary and update the MCP command path to match.

When upgrading from 1.1.0 with `REM_DB_PATH`, run `<rem> init` once from the original project with the same override. This binds the database to the project and preserves existing events. Default databases upgrade automatically.

Then restart agents so running `rem mcp` servers load the new binary. This is required when moving to 2.0: older servers cannot use an upgraded database. Each project's database upgrades on the first command that can write to it, such as `<rem> status /path/to/project`. `memory_query` alone never upgrades it.
