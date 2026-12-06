#import "flashprove.typ": *
#show: fp-page

#diagram(
  // Left column: local transcript sources
  node("claude", (0, -46), [Claude Code], kind: "io", min-width: 86),
  node("codex", (0, 0), [Codex], kind: "io", min-width: 86),
  node("ag", (0, 46), [Antigravity], kind: "io", min-width: 86),

  // Ingestion pipeline
  node("sync", right-of("codex", gap: 68), [lazy sync], kind: "op"),
  node("clean", right-of("sync", gap: 68), [clean & redact], kind: "norm"),
  node("db", right-of("clean", gap: 60), [#pictogram("lock") `rem.db`], kind: "committed"),
  node("mcp", right-of("db", gap: 60), [rem mcp], kind: "block"),

  // Explicit write path from MCP back into DB
  node("append", below("db", gap: 38), [memory\_append], kind: "op"),

  // Annotations
  note(("sync", 28), [mtime + cursor]),
  note(("db", -42), [SQLite WAL + FTS5]),
  note(("db", -26), [`<git-common-dir>/rem.db`]),

  // Edges: sources -> sync
  edge("claude", "sync"),
  edge("codex", "sync"),
  edge("ag", "sync"),

  // Main pipeline
  edge("sync", "clean", label: [new turns]),
  edge("clean", "db", label: [append]),
  edge("db", "mcp", label: [read-only]),

  // Explicit handoff path
  edge("mcp", "append", route: "vh", label: [handoff], label-side: "below"),
  edge("append", "db"),
)
