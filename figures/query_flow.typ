#import "flashprove.typ": *
#show: fp-page

#diagram(
  // Main progressive-disclosure query chain
  node("agent", (0, 0), [agent], kind: "io", min-width: 58),
  node("list", right-of("agent", gap: 46), [list sessions], kind: "norm"),
  node("search", right-of("list", gap: 58), [FTS5 search], kind: "linear"),
  node("read", right-of("search", gap: 68), [read turns], kind: "nonlinear"),

  // Escape hatch: read-only SQL
  node("sql", below("search", gap: 40), [read-only SQL], kind: "op"),

  // Annotations
  note(("list", -28), [orient]),
  note(("search", -28), [BM25 snippets]),
  note(("read", -28), [`session_id` / `thread_id`]),
  note(("sql", 92), [2s timeout]),

  // Edges
  edge("agent", "list", label: [start]),
  edge("list", "search", label: [anchors]),
  edge("search", "read", label: [hits (`seq`)]),
  edge("agent", "sql", route: "vh", label: [ad-hoc]),
)
