// flashprove.typ: a small Typst diagram kit for figures in the style of
// "How Fast Can FlashProve Go?" (2λ.com): pastel role-coded boxes, 1.3pt
// charcoal wires with solid triangular heads, S-curve branches, faded stubs,
// math labels above wires, and little Σ / lookup-table badges.
//
// Coordinates are plain numbers in pt. +x is right and +y is down. A node's
// position is its center. Pass everything to `diagram(...)`, which measures
// the text, routes edges, and crops the canvas to the content.
//
//   #import "flashprove.typ": *
//   #show: fp-page
//   #diagram(
//     node("x", (0, 0), $x$, kind: "io"),
//     node("n", right-of("x"), [norm], kind: "norm", badges: ("sum", "lookup")),
//     edge("x", "n", label: $hat(a)$),
//   )

// ───────────────────────────── palette ─────────────────────────────
#let ink = rgb("#222222")       // text inside boxes
#let wire = rgb("#444444")      // wires, arrowheads, dashed op boxes
#let rim = rgb("#666666")       // op circles (+, ⊙, ×), io pills
#let muted = rgb("#999999")     // secondary labels, annotations, intermediates
#let faint = rgb("#dddddd")     // section dividers, ghosted things
#let var-blue = rgb("#3d5a99")  // named variables / committed values
#let purple = rgb("#7b4fb8")    // proof machinery: sum-checks, claims, randomness
#let purple-fill = rgb("#f1ebf8")
#let green = rgb("#5f8a3e")     // commitment folding / data flowing into commitments
#let green-fill = rgb("#edf4e5")
#let lookup-green = rgb("#63754c")
#let check-green = rgb("#2e9e4f")
#let cell-blue = rgb("#eaf0fa")
#let cream = rgb("#f4f3ec")

// Node kinds. `fill`/`stroke` are colors, `t` the stroke thickness, `r` the
// corner radius ("pill" = fully rounded), `h` the default height, `px` the
// horizontal text padding, `dash` an optional dash pattern.
#let kinds = (
  plain: (fill: white, stroke: wire, t: 1.3, r: 7, h: 27, px: 8),
  block: (fill: white, stroke: wire, t: 1.5, r: 8, h: 31, px: 15),
  io: (fill: cream, stroke: rim, t: 1.3, r: "pill", h: 25, px: 9),
  norm: (fill: rgb("#fff4e0"), stroke: rgb("#e0a379"), t: 1.3, r: 7, h: 27, px: 8),
  linear: (fill: rgb("#e9f0f7"), stroke: rgb("#6f95c1"), t: 1.3, r: 7, h: 27, px: 8),
  nonlinear: (fill: rgb("#eaf0e3"), stroke: rgb("#92ad70"), t: 1.3, r: 7, h: 27, px: 8),
  attention: (fill: rgb("#fdeaee"), stroke: rgb("#ee6983"), t: 1.3, r: 7, h: 27, px: 10),
  router: (fill: purple-fill, stroke: rgb("#8f69c3"), t: 1.3, r: 7, h: 27, px: 8),
  op: (fill: white, stroke: wire, t: 1, r: 5, h: 23, px: 4, dash: (3, 2)),
  claim: (fill: purple-fill, stroke: purple, t: 1.3, r: "pill", h: 27, px: 12, text: purple),
  committed: (fill: rgb("#e9f0f7"), stroke: var-blue, t: 1.3, r: "pill", h: 27, px: 12),
  ghost: (fill: none, stroke: none, t: 0, r: 0, h: 20, px: 2),
)
// Color-name aliases for the same kinds.
#let _kind-alias = (
  white: "plain", box: "plain", cream: "io", pill: "io", value: "io",
  orange: "norm", blue: "linear", matmul: "linear", green: "nonlinear",
  activation: "nonlinear", pink: "attention", purple: "router",
  dashed: "op", rounding: "op", text: "ghost",
)

#let font = ("Libertinus Sans", "Gill Sans", "Helvetica Neue", "Arial")
#let _txt(body, size: 12, fill: ink, weight: "regular") = text(
  font: font, size: size * 1pt, fill: fill, weight: weight, body,
)

// Page setup for a standalone figure file: cropped to the drawing, transparent
// (white when compiled with `--input fp-bg=white`, which render.py does for PNG).
#let fp-page(body) = {
  set page(
    width: auto, height: auto, margin: 0pt,
    fill: if sys.inputs.at("fp-bg", default: "none") == "white" { white } else { none },
  )
  set text(font: font, size: 12pt, fill: ink)
  body
}

// ───────────────────────────── element constructors ─────────────────────────────
// Relative positions, resolved in order (the referenced node must come earlier).
#let right-of(ref, gap: 24, dy: 0) = (rel: "right", ref: ref, gap: gap, d: dy)
#let left-of(ref, gap: 24, dy: 0) = (rel: "left", ref: ref, gap: gap, d: dy)
#let below(ref, gap: 24, dx: 0) = (rel: "below", ref: ref, gap: gap, d: dx)
#let above(ref, gap: 24, dx: 0) = (rel: "above", ref: ref, gap: gap, d: dx)

// A box. `badges`: any of "sum", "lookup" (drawn at the bottom-right corner).
#let node(
  name, pos, body,
  kind: "plain", width: auto, height: auto, min-width: 0,
  fill: auto, stroke: auto, thickness: auto, radius: auto, dash: auto,
  text-fill: auto, size: 12, badges: (), anchor: "center",
) = (
  type: "node", shape: "rect", name: name, pos: pos, body: body, kind: kind,
  width: width, height: height, min-width: min-width, fill: fill, stroke: stroke,
  thickness: thickness, radius: radius, dash: dash, text-fill: text-fill,
  size: size, badges: badges, anchor: anchor,
)

// A circled operator: "+", "odot", "times", or any content.
#let op(name, pos, symbol, radius: 10.6, badges: (), fill: white, stroke: rim, thickness: 1.2) = (
  type: "node", shape: "circle", name: name, pos: pos, body: symbol, r: radius,
  badges: badges, fill: fill, stroke: stroke, thickness: thickness,
)

// A row/column/grid of cells. `values`: 1-D array (a row, or a column with
// `dir: "col"`), 2-D array (rows), or none with `rows`/`cols` for an empty grid.
// `fill` / `text-fill` may be a color or a function (row, col) => color.
// `highlight`: column indices to circle with a dashed rounded outline.
#let cells(
  name, pos, values: none, rows: 1, cols: 1, dir: "row", cell: (26, 26),
  fill: white, stroke: wire, thickness: 1.2, inner: 0.6, inner-stroke: auto,
  text-fill: ink, size: 12, math-values: true,
  highlight: (), highlight-color: green, highlight-pad: 3,
) = (
  type: "cells", name: name, pos: pos, values: values, rows: rows, cols: cols,
  dir: dir, cell: cell, fill: fill, stroke: stroke, thickness: thickness,
  inner: inner, inner-stroke: inner-stroke, text-fill: text-fill, size: size,
  math-values: math-values, highlight: highlight, highlight-color: highlight-color,
  highlight-pad: highlight-pad,
)

// A wire between two endpoints. Endpoints: "name", "name.east|west|north|south",
// or a point (x, y). Routes: auto, "straight", "s" (horizontal S-curve),
// "sv" (vertical S-curve), "hv", "vh", "hvh", "vhv" (rounded elbows; `at` sets
// the middle leg's x or y), or give `via: ((x, y), ...)` waypoints.
#let edge(
  from, to,
  label: none, route: auto, via: (), at: auto,
  tip: true, color: wire, thickness: 1.3, dash: none, fade: none,
  bend-at: "end", bend-width: auto, radius: 9,
  label-side: auto, label-pos: 0.5, label-at: none, label-fill: auto,
  label-dx: 0, label-dy: 0, label-size: 12,
  sublabel: none, sublabel-fill: muted, sublabel-size: 10,
) = (
  type: "edge", from: from, to: to, label: label, route: route, via: via, at: at,
  tip: tip, color: color, thickness: thickness, dash: dash, fade: fade,
  bend-at: bend-at, bend-width: bend-width, radius: radius,
  label-side: label-side, label-pos: label-pos, label-at: label-at,
  label-fill: label-fill, label-dx: label-dx, label-dy: label-dy, label-size: label-size,
  sublabel: sublabel, sublabel-fill: sublabel-fill, sublabel-size: sublabel-size,
)

// Free text. anchor: "center", "west" (text starts at x), "east" (ends at x),
// "north" (hangs below y), "south" (sits above y), or corners like "north-west".
#let note(pos, body, anchor: "center", fill: muted, size: 12, align: center, name: none) = (
  type: "note", pos: pos, body: body, anchor: anchor, fill: fill, size: size,
  align: align, name: name,
)

// Arbitrary content placed by anchor (same anchors as `note`), no styling applied.
#let put(pos, body, anchor: "center", name: none) = (
  type: "note", pos: pos, body: body, anchor: anchor, fill: none, size: none,
  align: center, name: name, raw: true,
)

// Small pictograms: "check", "lock", "unlock", "eye", "eye-off", "dice",
// "hash", "sum", "lookup", "dots". Positioned by center.
#let icon(pos, which, size: auto, color: auto, name: none) = (
  type: "icon", pos: pos, which: which, size: size, color: color, name: name,
)

// Dashed enclosure around nodes (e.g. a repeated block "× 24").
#let group(
  members, label: none, name: none, pad: 9, radius: 9,
  stroke: rgb("#8c8c8c"), thickness: 1, dash: (3, 3), fill: none,
  label-fill: muted, label-anchor: "north-east",
) = (
  type: "group", members: members, label: label, name: name, pad: pad, radius: radius,
  stroke: stroke, thickness: thickness, dash: dash, fill: fill,
  label-fill: label-fill, label-anchor: label-anchor,
)

// Horizontal section rule with an optional title hanging below its left end.
#let divider(y, from, to, label: none, color: faint, thickness: 1) = (
  type: "divider", y: y, from: from, to: to, label: label, color: color, thickness: thickness,
)

// Vertical rule (e.g. between two parties' lanes) with an optional title above its top.
#let vdivider(x, from, to, label: none, color: faint, thickness: 1) = (
  type: "vdivider", x: x, from: from, to: to, label: label, color: color, thickness: thickness,
)

// Raw polyline / curve in diagram coordinates (no node snapping). Same styling
// options as `edge`.
#let wire-path(..points, tip: false, color: wire, thickness: 1.3, dash: none, fade: none, radius: 9, label: none, label-side: auto, label-pos: 0.5, label-fill: auto) = edge(
  points.pos().first(), points.pos().last(), via: points.pos().slice(1, -1),
  tip: tip, color: color, thickness: thickness, dash: dash, fade: fade, radius: radius,
  label: label, label-side: label-side, label-pos: label-pos, label-fill: label-fill,
)

// ───────────────────────────── geometry helpers ─────────────────────────────
#let _num(v) = if type(v) == length { v / 1pt } else { v }
#let _sub(a, b) = (a.at(0) - b.at(0), a.at(1) - b.at(1))
#let _add(a, b) = (a.at(0) + b.at(0), a.at(1) + b.at(1))
#let _mul(a, k) = (a.at(0) * k, a.at(1) * k)
#let _len(v) = calc.sqrt(v.at(0) * v.at(0) + v.at(1) * v.at(1))
#let _unit(v) = { let l = _len(v); if l == 0 { (0, 0) } else { (v.at(0) / l, v.at(1) / l) } }
#let _P(p) = (p.at(0) * 1pt, p.at(1) * 1pt)

#let _dash(d) = {
  if d == none { none }
  else if d == "dashed" { (3pt, 2pt) }
  else if d == "dotted" { (1pt, 2pt) }
  else if d == "densely-dotted" { (1.3pt, 2pt) }
  else if d == "loosely-dashed" { (2.5pt, 1.5pt) }
  else if type(d) == array { d.map(x => x * 1pt) }
  else { d }
}
#let _stroke(color, t, dash: none) = if color == none or t == 0 { none } else {
  (paint: color, thickness: t * 1pt, dash: _dash(dash), cap: "butt", join: "miter")
}

// Ascent/descent of a single-line label so labels can share a baseline.
#let _metrics(body) = {
  let m = measure(body)
  let m2 = measure([#box(width: 0pt, height: 100pt)#body])
  let d = calc.max(0, m2.height / 1pt - 100)
  (w: m.width / 1pt, h: m.height / 1pt, a: m.height / 1pt - d, d: d)
}

// A kind is a name from `kinds` (or an alias), or a dictionary of overrides on `plain`,
// e.g. kind: (fill: rgb("#fef3e2"), stroke: rgb("#e0a379")).
#let _kind(k) = {
  if type(k) == dictionary { return kinds.plain + k }
  let k = _kind-alias.at(k, default: k)
  assert(k in kinds, message: "unknown node kind \"" + k + "\"; known: " + kinds.keys().join(", "))
  kinds.at(k)
}

// ───────────────────────────── icons ─────────────────────────────
#let _badge-sum(s: 10, color: purple) = box(width: s * 1pt, height: s * 1pt, {
  place(rect(width: s * 1pt, height: s * 1pt, radius: s * 0.15pt, fill: white,
    stroke: (s / 12.5 * 1pt) + color))
  place(center + horizon, dy: s * 0.02pt, text(size: s * 0.66pt, fill: color, $Sigma$))
})
#let _badge-lookup(s: 10, color: lookup-green) = box(width: s * 1pt, height: s * 1pt, {
  let t = s / 16.7 * 1pt
  place(rect(width: s * 1pt, height: s * 1pt, radius: s * 0.15pt, fill: white,
    stroke: (s / 12.5 * 1pt) + color))
  place(line(start: (0pt, s / 3 * 1pt), end: (s * 1pt, s / 3 * 1pt), stroke: t + color))
  place(line(start: (0pt, s * 2 / 3 * 1pt), end: (s * 1pt, s * 2 / 3 * 1pt), stroke: t + color))
  place(line(start: (s / 2 * 1pt, 0pt), end: (s / 2 * 1pt, s * 1pt), stroke: t + color))
})

#let _icon-body(which, size, color) = {
  if which == "sum" {
    let s = if size == auto { 10 } else { size }
    (w: s, h: s, body: _badge-sum(s: s, color: if color == auto { purple } else { color }))
  } else if which == "lookup" {
    let s = if size == auto { 10 } else { size }
    (w: s, h: s, body: _badge-lookup(s: s, color: if color == auto { lookup-green } else { color }))
  } else if which == "check" {
    let s = if size == auto { 13 } else { size }
    let c = if color == auto { check-green } else { color }
    let k = s / 13
    (w: s, h: s, body: box(width: s * 1pt, height: s * 1pt, {
      place(circle(radius: s / 2 * 1pt, fill: c, stroke: none))
      place(curve(
        stroke: (paint: white, thickness: 1.7pt * k, cap: "round", join: "round"),
        curve.move(_P((s / 2 - 3.2 * k, s / 2 + 0.2 * k))),
        curve.line(_P((s / 2 - 0.9 * k, s / 2 + 2.4 * k))),
        curve.line(_P((s / 2 + 3.3 * k, s / 2 - 2.3 * k))),
      ))
    }))
  } else if which == "lock" or which == "unlock" {
    let s = if size == auto { 11 } else { size }
    let c = if color == auto { var-blue } else { color }
    let k = s / 11
    let w = 9 * k
    let bh = 7 * k
    let r = 2.6 * k
    let open = which == "unlock"
    let lx = if open { w / 2 + 2.2 * k } else { w / 2 }
    (w: w + (if open { 4.4 * k } else { 0 }), h: s, body: box(width: (w + (if open { 4.4 * k } else { 0 })) * 1pt, height: s * 1pt, {
      place(dy: (s - bh) * 1pt, rect(width: w * 1pt, height: bh * 1pt, radius: 1.3pt * k, fill: c, stroke: none))
      place(curve(
        stroke: (paint: c, thickness: 1.5pt * k, cap: "butt"),
        curve.move(_P((lx - r, s - bh + 0.5))),
        curve.line(_P((lx - r, r + 0.8 * k))),
        curve.cubic(_P((lx - r, -0.6 * k)), _P((lx + r, -0.6 * k)), _P((lx + r, r + 0.8 * k))),
        curve.line(_P((lx + r, if open { r + 2.6 * k } else { s - bh + 0.5 }))),
      ))
    }))
  } else if which == "eye" or which == "eye-off" {
    let s = if size == auto { 17 } else { size }
    let c = if color == auto { if which == "eye" { wire } else { muted } } else { color }
    let k = s / 17
    let h = 10 * k
    (w: s, h: h, body: box(width: s * 1pt, height: h * 1pt, {
      place(curve(
        stroke: (paint: c, thickness: 1.3pt * k, join: "round"),
        fill: white,
        curve.move(_P((0.6 * k, h / 2))),
        curve.cubic(_P((4.5 * k, -0.9 * k)), _P((s - 4.5 * k, -0.9 * k)), _P((s - 0.6 * k, h / 2))),
        curve.cubic(_P((s - 4.5 * k, h + 0.9 * k)), _P((4.5 * k, h + 0.9 * k)), _P((0.6 * k, h / 2))),
        curve.close(mode: "straight"),
      ))
      place(dx: (s / 2 - 2.8 * k) * 1pt, dy: (h / 2 - 2.8 * k) * 1pt,
        circle(radius: 2.8pt * k, fill: c, stroke: none))
      if which == "eye-off" {
        place(line(start: _P((s * 0.22, h + 1.2 * k)), end: _P((s * 0.78, -1.2 * k)),
          stroke: (paint: c, thickness: 1.3pt * k, cap: "round")))
      }
    }))
  } else if which == "dice" {
    let s = if size == auto { 13 } else { size }
    let c = if color == auto { purple } else { color }
    let k = s / 13
    (w: s, h: s, body: box(width: s * 1pt, height: s * 1pt, {
      place(dx: 0.6pt * k, dy: 0.6pt * k, rect(width: (s - 1.2 * k) * 1pt, height: (s - 1.2 * k) * 1pt,
        radius: 2.5pt * k, fill: white, stroke: 1.2pt * k + c))
      for (dx, dy) in ((0.3, 0.3), (0.7, 0.3), (0.5, 0.5), (0.3, 0.7), (0.7, 0.7)) {
        place(dx: (s * dx - 1.1 * k) * 1pt, dy: (s * dy - 1.1 * k) * 1pt,
          circle(radius: 1.1pt * k, fill: c, stroke: none))
      }
    }))
  } else if which == "hash" {
    let s = if size == auto { 15 } else { size }
    let c = if color == auto { purple } else { color }
    (w: s, h: s, body: box(width: s * 1pt, height: s * 1pt, {
      place(dx: 0.5pt, dy: 0.5pt, circle(radius: (s / 2 - 0.5) * 1pt, fill: white, stroke: 1pt + c))
      place(center + horizon, text(size: s * 0.55pt, fill: c, font: font)[\#])
    }))
  } else if which == "dots" {
    let c = if color == auto { muted } else { color }
    let s = if size == auto { 12 } else { size }
    (w: s * 1.1, h: s * 0.4, body: box(width: s * 1.1pt, height: s * 0.4pt,
      align(center + horizon, text(size: s * 1pt, fill: c, $dots.c$))))
  } else {
    panic("unknown icon: " + which)
  }
}

// Public inline versions of the pictograms, usable inside node bodies or text,
// e.g. node("sc", (0, 0), [#sum-badge(size: 18) #h(6pt) #lookup-badge(size: 18)], kind: "block").
#let sum-badge(size: 10, color: purple) = box(baseline: 15%, _badge-sum(s: size, color: color))
#let lookup-badge(size: 10, color: lookup-green) = box(baseline: 15%, _badge-lookup(s: size, color: color))
#let pictogram(which, size: auto, color: auto) = box(baseline: 15%, _icon-body(which, size, color).body)

// ───────────────────────────── routing ─────────────────────────────
#let _anchor(g, side, along: none) = {
  if g.shape == "circle" {
    if side == "east" { (g.x + g.r, g.y) } else if side == "west" { (g.x - g.r, g.y) }
    else if side == "north" { (g.x, g.y - g.r) } else { (g.x, g.y + g.r) }
  } else {
    let ay = if along == none { g.y } else { along }
    let ax = if along == none { g.x } else { along }
    if side == "east" { (g.x + g.w / 2, ay) } else if side == "west" { (g.x - g.w / 2, ay) }
    else if side == "north" { (ax, g.y - g.h / 2) } else { (ax, g.y + g.h / 2) }
  }
}

// Point where the ray from g's center toward p leaves g's outline.
#let _clip(g, p) = {
  let u = _unit(_sub(p, (g.x, g.y)))
  if g.shape == "circle" { return (g.x + u.at(0) * g.r, g.y + u.at(1) * g.r) }
  if g.w == 0 and g.h == 0 { return (g.x, g.y) }
  let tx = if calc.abs(u.at(0)) < 1e-9 { 1e9 } else { g.w / 2 / calc.abs(u.at(0)) }
  let ty = if calc.abs(u.at(1)) < 1e-9 { 1e9 } else { g.h / 2 / calc.abs(u.at(1)) }
  let t = calc.min(tx, ty)
  (g.x + u.at(0) * t, g.y + u.at(1) * t)
}

#let _resolve-pos(pos, w, h, geo) = {
  if type(pos) == dictionary {
    let g = geo.at(pos.ref)
    if pos.rel == "right" { (g.x + g.w / 2 + pos.gap + w / 2, g.y + pos.d) }
    else if pos.rel == "left" { (g.x - g.w / 2 - pos.gap - w / 2, g.y + pos.d) }
    else if pos.rel == "below" { (g.x + pos.d, g.y + g.h / 2 + pos.gap + h / 2) }
    else { (g.x + pos.d, g.y - g.h / 2 - pos.gap - h / 2) }
  } else {
    // Each coordinate: a number, "name" (that node's center), "name.east|west|north|south"
    // (that side), or ("name.side", offset).
    let comp(spec, axis) = {
      let (v, off) = if type(spec) == array { (spec.at(0), _num(spec.at(1))) } else { (spec, 0) }
      if type(v) != str { return _num(v) + off }
      let parts = v.split(".")
      assert(parts.at(0) in geo, message: "position refers to unknown node \"" + parts.at(0) + "\"")
      let g = geo.at(parts.at(0))
      let side = if parts.len() > 1 { parts.at(1) } else { "center" }
      let val = if side == "east" { g.x + g.w / 2 } else if side == "west" { g.x - g.w / 2 }
        else if side == "north" { g.y - g.h / 2 } else if side == "south" { g.y + g.h / 2 }
        else if axis == 0 { g.x } else { g.y }
      val + off
    }
    (comp(pos.at(0), 0), comp(pos.at(1), 1))
  }
}

#let _point-geo(p) = (x: _num(p.at(0)), y: _num(p.at(1)), w: 0, h: 0, shape: "point", r: 0)

#let _resolve-end(spec, geo) = {
  if type(spec) == array { return (g: _point-geo(_resolve-pos(spec, 0, 0, geo)), side: auto) }
  let parts = spec.split(".")
  let name = parts.at(0)
  assert(name in geo, message: "edge refers to unknown node \"" + name + "\"")
  let side = if parts.len() > 1 { parts.at(1) } else { auto }
  (g: geo.at(name), side: side)
}

// Is v strictly inside [c - half + m, c + half - m]?
#let _inside(v, c, half, m) = v >= c - half + m - 0.01 and v <= c + half - m + 0.01

// Rounded orthogonal polyline. Returns segments ("L", p0, p1) / ("C", p0, c1, c2, p1).
#let _rounded(pts, r, lead: 0) = {
  let n = pts.len()
  if n == 2 { return (("L", pts.at(0), pts.at(1)),) }
  let segs = ()
  let cur = pts.at(0)
  for i in range(1, n - 1) {
    let a = pts.at(i - 1)
    let b = pts.at(i)
    let c = pts.at(i + 1)
    let lin = _len(_sub(b, a))
    let lout = _len(_sub(c, b))
    let din = if i == 1 { lin } else { lin / 2 }
    let dout = if i == n - 2 { calc.max(0, lout - lead) } else { lout / 2 }
    let d = calc.max(0, calc.min(r, din, dout))
    let uin = _unit(_sub(b, a))
    let uout = _unit(_sub(c, b))
    let p1 = _sub(b, _mul(uin, d))
    let p2 = _add(b, _mul(uout, d))
    if _len(_sub(p1, cur)) > 0.01 { segs.push(("L", cur, p1)) }
    if d > 0.01 {
      segs.push(("C", p1, _sub(b, _mul(uin, d / 3)), _add(b, _mul(uout, d / 3)), p2))
    }
    cur = p2
  }
  if _len(_sub(pts.at(n - 1), cur)) > 0.01 { segs.push(("L", cur, pts.at(n - 1))) }
  segs
}

#let _sigmoid(p0, p3, horizontal, lead, bend-at, bend-width) = {
  let i = if horizontal { 0 } else { 1 }  // main axis
  let j = 1 - i
  let sg = if p3.at(i) >= p0.at(i) { 1 } else { -1 }
  let avail = calc.max(0, calc.abs(p3.at(i) - p0.at(i)) - lead)
  let cross = calc.abs(p3.at(j) - p0.at(j))
  let bw = if bend-width == auto { calc.min(avail, calc.max(20, cross * 0.6)) } else { calc.min(avail, bend-width) }
  let s = if bend-at == "end" { p3.at(i) - sg * (lead + bw) }
    else if bend-at == "start" { p0.at(i) }
    else if bend-at == "middle" { p0.at(i) + sg * (avail - bw) / 2 }
    else { _num(bend-at) }
  let e = s + sg * bw
  let mk(main, crs) = if horizontal { (main, crs) } else { (crs, main) }
  let a = mk(s, p0.at(j))
  let b = mk(e, p3.at(j))
  let segs = ()
  if _len(_sub(a, p0)) > 0.01 { segs.push(("L", p0, a)) }
  segs.push(("C", a, mk(s + sg * bw / 2, p0.at(j)), mk(e - sg * bw / 2, p3.at(j)), b))
  if _len(_sub(p3, b)) > 0.01 { segs.push(("L", b, p3)) }
  segs
}

#let _route(e, geo) = {
  let S = _resolve-end(e.from, geo)
  let T = _resolve-end(e.to, geo)
  let s = S.g
  let t = T.g
  let lead = if e.tip == true { 10 } else { 0 }
  let r = e.radius
  let dx = t.x - s.x
  let dy = t.y - s.y
  let hs(g, toward-pos) = if toward-pos { "east" } else { "west" }   // horizontal exit side
  let vs(g, toward-pos) = if toward-pos { "south" } else { "north" }

  // Explicit waypoints.
  if e.via.len() > 0 {
    let via = e.via.map(p => _resolve-pos(p, 0, 0, geo))
    let f = via.first()
    let l = via.last()
    let p0 = if S.side != auto { _anchor(s, S.side) }
      else if s.shape == "point" { (s.x, s.y) }
      else if s.shape != "circle" and _inside(f.at(0), s.x, s.w, 0) and calc.abs(f.at(1) - s.y) > s.h / 2 { _anchor(s, vs(s, f.at(1) > s.y), along: f.at(0)) }
      else if s.shape != "circle" and _inside(f.at(1), s.y, s.h, 0) and calc.abs(f.at(0) - s.x) > s.w / 2 { _anchor(s, hs(s, f.at(0) > s.x), along: f.at(1)) }
      else if calc.abs(f.at(1) - s.y) > calc.abs(f.at(0) - s.x) { _anchor(s, vs(s, f.at(1) > s.y)) }
      else { _anchor(s, hs(s, f.at(0) > s.x)) }
    let p3 = if T.side != auto { _anchor(t, T.side) }
      else if t.shape == "point" { (t.x, t.y) }
      else if t.shape != "circle" and _inside(l.at(0), t.x, t.w, 0) and calc.abs(l.at(1) - t.y) > t.h / 2 { _anchor(t, if l.at(1) < t.y { "north" } else { "south" }, along: l.at(0)) }
      else if t.shape != "circle" and _inside(l.at(1), t.y, t.h, 0) and calc.abs(l.at(0) - t.x) > t.w / 2 { _anchor(t, if l.at(0) < t.x { "west" } else { "east" }, along: l.at(1)) }
      else if calc.abs(l.at(1) - t.y) > calc.abs(l.at(0) - t.x) { _anchor(t, if l.at(1) < t.y { "north" } else { "south" }) }
      else { _anchor(t, if l.at(0) < t.x { "west" } else { "east" }) }
    return _rounded((p0,) + via + (p3,), r, lead: lead)
  }

  // Forced sides on both ends: orthogonal route between the two anchors.
  let route = e.route
  if route == auto and (S.side != auto or T.side != auto) {
    let ss = if S.side != auto { S.side } else { none }
    let ts = if T.side != auto { T.side } else { none }
    let horiz(x) = x == "east" or x == "west"
    if ss != none and ts != none {
      if horiz(ss) and horiz(ts) { route = "hvh" }
      else if not horiz(ss) and not horiz(ts) { route = "vhv" }
      else if horiz(ss) { route = "hv" } else { route = "vh" }
    } else if ss != none { route = if horiz(ss) { "hv" } else { "vh" } }
    else { route = if horiz(ts) { "vh" } else { "hv" } }
    if (route == "hvh" or route == "vhv") {
      // aligned endpoints collapse to a straight line below
      let pa = _anchor(s, ss)
      let pb = _anchor(t, ts)
      if route == "hvh" and calc.abs(pa.at(1) - pb.at(1)) < 0.5 { return (("L", pa, pb),) }
      if route == "vhv" and calc.abs(pa.at(0) - pb.at(0)) < 0.5 { return (("L", pa, pb),) }
    }
  }

  // Automatic choice: straight when the boxes overlap on an axis, else an S-curve.
  if route == auto {
    let y-ov = if s.shape == "circle" or t.shape == "circle" { calc.abs(dy) < 0.5 }
      else { calc.abs(dy) < 0.5 or _inside(s.y, t.y, t.h, calc.min(6, t.h / 3)) or _inside(t.y, s.y, s.h, calc.min(6, s.h / 3)) }
    let x-ov = if s.shape == "circle" or t.shape == "circle" { calc.abs(dx) < 0.5 }
      else { calc.abs(dx) < 0.5 or _inside(s.x, t.x, t.w, calc.min(8, t.w / 3)) or _inside(t.x, s.x, s.w, calc.min(8, s.w / 3)) }
    let gap-x = calc.abs(dx) - s.w / 2 - t.w / 2 - (if s.shape == "circle" { 2 * s.r } else { 0 }) - (if t.shape == "circle" { 2 * t.r } else { 0 })
    let gap-y = calc.abs(dy) - s.h / 2 - t.h / 2 - (if s.shape == "circle" { 2 * s.r } else { 0 }) - (if t.shape == "circle" { 2 * t.r } else { 0 })
    if y-ov and gap-x > 0 {
      let yl = if calc.abs(dy) < 0.5 or s.shape == "point" { s.y } else if t.shape == "point" { t.y }
        else if _inside(s.y, t.y, t.h, calc.min(6, t.h / 3)) { s.y } else { t.y }
      let p0 = if s.shape == "point" { (s.x, yl) } else { _anchor(s, hs(s, dx > 0), along: yl) }
      let p3 = if t.shape == "point" { (t.x, yl) } else { _anchor(t, hs(t, dx < 0), along: yl) }
      return (("L", p0, p3),)
    }
    if x-ov and gap-y > 0 {
      let xl = if calc.abs(dx) < 0.5 or s.shape == "point" { s.x } else if t.shape == "point" { t.x }
        else if _inside(s.x, t.x, t.w, calc.min(8, t.w / 3)) { s.x } else { t.x }
      let p0 = if s.shape == "point" { (xl, s.y) } else { _anchor(s, vs(s, dy > 0), along: xl) }
      let p3 = if t.shape == "point" { (xl, t.y) } else { _anchor(t, vs(t, dy < 0), along: xl) }
      return (("L", p0, p3),)
    }
    route = if calc.abs(dx) >= calc.abs(dy) * 0.5 { "s" } else { "sv" }
  }

  if route == "straight" {
    let p0 = if S.side != auto { _anchor(s, S.side) } else { _clip(s, (t.x, t.y)) }
    let p3 = if T.side != auto { _anchor(t, T.side) } else { _clip(t, (s.x, s.y)) }
    return (("L", p0, p3),)
  }
  if route == "s" {
    let p0 = _anchor(s, if S.side != auto { S.side } else { hs(s, dx > 0) })
    let p3 = _anchor(t, if T.side != auto { T.side } else { hs(t, dx < 0) })
    return _sigmoid(p0, p3, true, lead, e.bend-at, e.bend-width)
  }
  if route == "sv" {
    let p0 = _anchor(s, if S.side != auto { S.side } else { vs(s, dy > 0) })
    let p3 = _anchor(t, if T.side != auto { T.side } else { vs(t, dy < 0) })
    return _sigmoid(p0, p3, false, lead, e.bend-at, e.bend-width)
  }
  if route == "hv" {
    let p0 = _anchor(s, if S.side != auto { S.side } else { hs(s, dx > 0) })
    let p3 = _anchor(t, if T.side != auto { T.side } else { vs(t, dy < 0) })
    return _rounded((p0, (p3.at(0), p0.at(1)), p3), r, lead: lead)
  }
  if route == "vh" {
    let p0 = _anchor(s, if S.side != auto { S.side } else { vs(s, dy > 0) })
    let p3 = _anchor(t, if T.side != auto { T.side } else { hs(t, dx < 0) })
    return _rounded((p0, (p0.at(0), p3.at(1)), p3), r, lead: lead)
  }
  if route == "hvh" {
    // With `at`, both ends face the middle leg (e.g. a detour to the right of both boxes).
    let xm = if e.at == auto { none } else { _resolve-pos((e.at, 0), 0, 0, geo).at(0) }
    let ss = if S.side != auto { S.side } else if xm == none { hs(s, dx > 0) } else { hs(s, xm > s.x) }
    let ts = if T.side != auto { T.side } else if xm == none { hs(t, dx < 0) } else { hs(t, xm > t.x) }
    let p0 = _anchor(s, ss)
    let p3 = _anchor(t, ts)
    let xm = if xm == none { (p0.at(0) + p3.at(0)) / 2 } else { xm }
    return _rounded((p0, (xm, p0.at(1)), (xm, p3.at(1)), p3), r, lead: lead)
  }
  if route == "vhv" {
    // With `at`, both ends face the middle leg (e.g. a detour below both boxes).
    let ym = if e.at == auto { none } else { _resolve-pos((0, e.at), 0, 0, geo).at(1) }
    let ss = if S.side != auto { S.side } else if ym == none { vs(s, dy > 0) } else { vs(s, ym > s.y) }
    let ts = if T.side != auto { T.side } else if ym == none { vs(t, dy < 0) } else { vs(t, ym > t.y) }
    let p0 = _anchor(s, ss)
    let p3 = _anchor(t, ts)
    let ym = if ym == none { (p0.at(1) + p3.at(1)) / 2 } else { ym }
    return _rounded((p0, (p0.at(0), ym), (p3.at(0), ym), p3), r, lead: lead)
  }
  panic("unknown route: " + repr(route))
}

// ───────────────────────────── drawing ─────────────────────────────
#let _bbox(pts) = {
  let xs = pts.map(p => p.at(0))
  let ys = pts.map(p => p.at(1))
  (calc.min(..xs), calc.min(..ys), calc.max(..xs), calc.max(..ys))
}
#let _item(z, x, y, w, h, body, tag: none) = (z: z, at: (x, y), bb: (x, y, x + w, y + h), body: body, tag: tag)

// Human-readable endpoint names for lint messages.
#let _end-name(spec) = if type(spec) == str { spec.split(".").at(0) } else { none }
#let _edge-desc(e) = {
  let f(spec) = if type(spec) == str { spec } else { "(" + spec.map(v => if type(v) in (int, float) { str(calc.round(v, digits: 1)) } else { repr(v) }).join(", ") + ")" }
  f(e.from) + " -> " + f(e.to)
}
// Points along segments, for wire-collision checks.
#let _samples(segs) = {
  let pts = ()
  for sg in segs {
    if sg.at(0) == "L" {
      let (a, b) = (sg.at(1), sg.at(2))
      let n = calc.max(1, calc.ceil(_len(_sub(b, a)) / 3))
      for i in range(n + 1) { pts.push(_add(a, _mul(_sub(b, a), i / n))) }
    } else {
      let (a, c1, c2, b) = (sg.at(1), sg.at(2), sg.at(3), sg.at(4))
      for i in range(17) {
        let t = i / 16
        let u = 1 - t
        pts.push((
          u * u * u * a.at(0) + 3 * u * u * t * c1.at(0) + 3 * u * t * t * c2.at(0) + t * t * t * b.at(0),
          u * u * u * a.at(1) + 3 * u * u * t * c1.at(1) + 3 * u * t * t * c2.at(1) + t * t * t * b.at(1),
        ))
      }
    }
  }
  pts
}

// Place `body` (with metrics m) so that `anchor` sits at (x, y).
#let _anchored(z, x, y, m, anchor, body, tag: none) = {
  let ax = if anchor.contains("west") { x } else if anchor.contains("east") { x - m.w } else { x - m.w / 2 }
  let ay = if anchor.starts-with("north") { y } else if anchor.starts-with("south") { y - m.h } else { y - m.h / 2 }
  _item(z, ax, ay, m.w, m.h, body, tag: tag)
}

#let _draw-edge(e, segs) = {
  let items = ()
  let col = e.color
  let t = e.thickness
  let segs = segs
  // Arrowhead: tip at the end of the last (straight) segment.
  if e.tip == true and segs.len() > 0 {
    let last = segs.last()
    let p1 = last.last()
    let p0 = if last.at(0) == "L" { last.at(1) } else { last.at(3) }
    let u = _unit(_sub(p1, p0))
    let n = (-u.at(1), u.at(0))
    let base = _sub(p1, _mul(u, 8))
    let a = _add(base, _mul(n, 4))
    let b = _sub(base, _mul(n, 4))
    items.push(_item(1, 0, 0, 0, 0, place(polygon(fill: col, stroke: none, _P(p1), _P(a), _P(b)))))
    let bb = _bbox((p1, a, b))
    items.last().bb = bb
    if last.at(0) == "L" {
      let l = _len(_sub(p1, p0))
      let cut = calc.min(7, l)
      segs.last() = ("L", p0, _sub(p1, _mul(u, cut)))
    }
  }
  // Faded stubs (12pt gradient) at the start and/or end.
  let fade-len = 12
  let fade-start = e.fade == "start" or e.fade == "both"
  let fade-end = (e.fade == "end" or e.fade == "both") and e.tip != true
  let stub(p-from, p-to, transparent-at-from) = {
    // axis-aligned rectangle from p-from to p-to, gradient transparent at p-from
    let horiz = calc.abs(p-to.at(1) - p-from.at(1)) < 0.01
    let x0 = calc.min(p-from.at(0), p-to.at(0))
    let y0 = calc.min(p-from.at(1), p-to.at(1))
    let len = _len(_sub(p-to, p-from))
    let angle = if horiz { if p-to.at(0) > p-from.at(0) { 0deg } else { 180deg } }
      else { if p-to.at(1) > p-from.at(1) { 90deg } else { 270deg } }
    let g = gradient.linear(col.transparentize(100%), col, angle: angle)
    if horiz {
      _item(1, x0, y0 - t / 2, len, t, rect(width: len * 1pt, height: t * 1pt, fill: g, stroke: none))
    } else {
      _item(1, x0 - t / 2, y0, t, len, rect(width: t * 1pt, height: len * 1pt, fill: g, stroke: none))
    }
  }
  if fade-start and segs.len() > 0 {
    let f = segs.first()
    if f.at(0) == "L" {
      let (p0, p1) = (f.at(1), f.at(2))
      let l = _len(_sub(p1, p0))
      let u = _unit(_sub(p1, p0))
      let fl = calc.min(fade-len, l)
      let mid = _add(p0, _mul(u, fl))
      items.push(stub(p0, mid, true))
      segs.first() = ("L", mid, p1)
    } else {
      // curve first: prepend a stub before it along its initial tangent
      let p0 = f.at(1)
      let u = _unit(_sub(f.at(2), p0))
      items.push(stub(_sub(p0, _mul(u, fade-len)), p0, true))
    }
  }
  if fade-end and segs.len() > 0 {
    let f = segs.last()
    if f.at(0) == "L" {
      let (p0, p1) = (f.at(1), f.at(2))
      let l = _len(_sub(p1, p0))
      let u = _unit(_sub(p1, p0))
      let fl = calc.min(fade-len, l)
      let mid = _sub(p1, _mul(u, fl))
      items.push(stub(p1, mid, true))
      segs.last() = ("L", p0, mid)
    } else {
      let p1 = f.last()
      let u = _unit(_sub(p1, f.at(3)))
      items.push(stub(_add(p1, _mul(u, fade-len)), p1, true))
    }
  }
  // The wire itself.
  let segs = segs.filter(sg => not (sg.at(0) == "L" and _len(_sub(sg.at(2), sg.at(1))) < 0.01))
  if segs.len() > 0 {
    let cmds = (curve.move(_P(segs.first().at(1))),)
    let pts = ()
    let prev = segs.first().at(1)
    for sg in segs {
      if _len(_sub(sg.at(1), prev)) > 0.01 { cmds.push(curve.move(_P(sg.at(1)))) }
      if sg.at(0) == "L" { cmds.push(curve.line(_P(sg.at(2)))) }
      else { cmds.push(curve.cubic(_P(sg.at(2)), _P(sg.at(3)), _P(sg.at(4)))) }
      pts += sg.slice(1)
      prev = sg.last()
    }
    let it = _item(1, 0, 0, 0, 0, place(curve(stroke: _stroke(col, t, dash: e.dash), ..cmds)),
      tag: (kind: "wire", name: _edge-desc(e), ends: (_end-name(e.from), _end-name(e.to)), pts: _samples(segs)))
    it.bb = _bbox(pts)
    items.push(it)
  }
  items
}

// The longest axis-aligned straight segment carries labels.
#let _label-seg(segs) = {
  let best = none
  let best-len = -1
  for sg in segs {
    if sg.at(0) == "L" {
      let (p0, p1) = (sg.at(1), sg.at(2))
      let aligned = calc.abs(p0.at(0) - p1.at(0)) < 0.01 or calc.abs(p0.at(1) - p1.at(1)) < 0.01
      let l = _len(_sub(p1, p0)) + (if aligned { 1000 } else { 0 })
      if l > best-len { best = sg; best-len = l }
    }
  }
  if best == none { let f = segs.first(); (f.at(1), f.last()) } else { (best.at(1), best.at(2)) }
}

// Small gray tag under a horizontal wire (left of a vertical one), e.g. a dtype "int8".
#let _sublabel-item(e, segs) = {
  if e.sublabel == none { return () }
  let body = _txt(e.sublabel, size: e.sublabel-size, fill: e.sublabel-fill)
  let m = _metrics(body)
  let (p0, p1) = _label-seg(segs)
  let horiz = calc.abs(p1.at(0) - p0.at(0)) >= calc.abs(p1.at(1) - p0.at(1))
  let c = _add(p0, _mul(_sub(p1, p0), e.label-pos))
  let tag = (kind: "label", name: "sublabel of " + _edge-desc(e))
  if horiz { (_item(4, c.at(0) - m.w / 2, c.at(1) + 5, m.w, m.h, body, tag: tag),) }
  else { (_item(4, c.at(0) - 6 - m.w, c.at(1) - m.h / 2, m.w, m.h, body, tag: tag),) }
}

#let _label-item(e, segs) = {
  if e.label == none { return () }
  let body0 = e.label
  let is-math = type(body0) == content and (body0.func() == math.equation or (
    body0.has("children") and body0.children.any(c => c.func() == math.equation)))
  let fill = if e.label-fill != auto { e.label-fill } else if is-math { var-blue } else { muted }
  let body = _txt(body0, size: e.label-size, fill: fill)
  let m = _metrics(body)
  let tag = (kind: "label", name: "label of " + _edge-desc(e))
  if e.label-at != none {
    let p = (_num(e.label-at.at(0)) + e.label-dx, _num(e.label-at.at(1)) + e.label-dy)
    return (_anchored(4, p.at(0), p.at(1), m, "center", body, tag: tag),)
  }
  // Elbows that turn from horizontal into vertical carry their label above the corner.
  if e.route == "hv" and e.via.len() == 0 and e.label-side == auto {
    let p0 = segs.first().at(1)
    let p3 = segs.last().last()
    if calc.abs(p3.at(0) - p0.at(0)) > 0.5 and calc.abs(p3.at(1) - p0.at(1)) > 0.5 {
      let cx = p3.at(0) + e.label-dx
      let cy = p0.at(1) + e.label-dy
      return (_item(4, cx - m.w / 2, cy - 8 - m.a, m.w, m.h, body, tag: tag),)
    }
  }
  let (p0, p1) = _label-seg(segs)
  let horiz = calc.abs(p0.at(1) - p1.at(1)) < 0.01 or calc.abs(p1.at(0) - p0.at(0)) > calc.abs(p1.at(1) - p0.at(1))
  let c = _add(p0, _mul(_sub(p1, p0), e.label-pos))
  let side = if e.label-side != auto { e.label-side } else if horiz { "above" } else { "right" }
  let cx = c.at(0) + e.label-dx
  let cy = c.at(1) + e.label-dy
  // A label longer than the wire it annotates reads as belonging to its neighbours.
  let seg-len = _len(_sub(p1, p0))
  let along = if side in ("above", "below") { m.w } else { m.h }
  let tag = if horiz == (side in ("above", "below")) and along > seg-len + 2 {
    tag + (cramped: "label of " + _edge-desc(e) + " (" + str(calc.round(along)) + "pt) is longer than its "
      + str(calc.round(seg-len)) + "pt wire; widen the gap or move the label")
  } else { tag }
  if side == "above" {
    // baseline 8pt above the wire, centered
    (_item(4, cx - m.w / 2, cy - 8 - m.a, m.w, m.h, body, tag: tag),)
  } else if side == "below" {
    // cap-height top 6pt below the wire
    (_item(4, cx - m.w / 2, cy + 6, m.w, m.h, body, tag: tag),)
  } else if side == "right" {
    (_item(4, cx + 6, cy - m.h / 2, m.w, m.h, body, tag: tag),)
  } else {
    (_item(4, cx - 6 - m.w, cy - m.h / 2, m.w, m.h, body, tag: tag),)
  }
}

#let _node-geo(n, geo) = {
  if n.shape == "circle" {
    return (w: 2 * n.r, h: 2 * n.r, r: n.r)
  }
  let k = _kind(n.kind)
  let tfill = if n.text-fill != auto { n.text-fill } else { k.at("text", default: ink) }
  let body = _txt(n.body, size: n.size, fill: tfill)
  let m = measure(body)
  let h = if n.height != auto { n.height } else { calc.max(k.h, m.height / 1pt + 12) }
  let w = if n.width != auto { n.width } else {
    // text + padding, rounded to an even number, plus the stroke (sizes are outer extents)
    let base = m.width / 1pt + 2 * k.px
    let base = if k.r == "pill" { calc.max(base, m.width / 1pt + h * 0.75) } else { base }
    calc.max(n.min-width, calc.round(base / 2) * 2 + k.t, if k.r == "pill" { h * 1.15 } else { k.h })
  }
  (w: w, h: h, r: 0)
}

#let _cells-geo(c) = {
  let (cw, ch) = c.cell
  let vals = c.values
  let (nr, nc) = if vals == none { (c.rows, c.cols) }
    else if vals.len() > 0 and type(vals.at(0)) == array { (vals.len(), vals.at(0).len()) }
    else if c.dir == "col" { (vals.len(), 1) } else { (1, vals.len()) }
  (w: nc * cw, h: nr * ch, nr: nr, nc: nc)
}

#let _cell-val(c, i, j) = {
  let v = c.values
  if v == none { return none }
  if v.len() > 0 and type(v.at(0)) == array { v.at(i).at(j) }
  else if c.dir == "col" { v.at(i) } else { v.at(j) }
}

#let _draw-cells(c, g) = {
  let items = ()
  let (cw, ch) = c.cell
  let x0 = g.x - g.w / 2
  let y0 = g.y - g.h / 2
  let pick(f, i, j) = if type(f) == function { f(i, j) } else { f }
  let istroke = if c.inner-stroke == auto { c.stroke } else { c.inner-stroke }
  let body = box(width: g.w * 1pt, height: g.h * 1pt, {
    for i in range(g.nr) {
      for j in range(g.nc) {
        let f = pick(c.fill, i, j)
        if f != none {
          place(dx: j * cw * 1pt, dy: i * ch * 1pt, rect(width: cw * 1pt, height: ch * 1pt, fill: f, stroke: none))
        }
        let v = _cell-val(c, i, j)
        if v != none {
          let v = if type(v) in (int, float) or type(v) == str {
            if c.math-values and type(v) != str { $#str(v)$ } else if c.math-values { $#v$ } else { [#v] }
          } else { v }
          place(dx: j * cw * 1pt, dy: i * ch * 1pt, box(width: cw * 1pt, height: ch * 1pt,
            align(center + horizon, _txt(v, size: c.size, fill: pick(c.text-fill, i, j)))))
        }
      }
    }
    for i in range(1, g.nr) {
      place(line(start: (0pt, i * ch * 1pt), end: (g.w * 1pt, i * ch * 1pt), stroke: _stroke(istroke, c.inner)))
    }
    for j in range(1, g.nc) {
      place(line(start: (j * cw * 1pt, 0pt), end: (j * cw * 1pt, g.h * 1pt), stroke: _stroke(istroke, c.inner)))
    }
    if c.stroke != none and c.thickness > 0 {
      place(dx: c.thickness / 2 * 1pt, dy: c.thickness / 2 * 1pt,
        rect(width: (g.w - c.thickness) * 1pt, height: (g.h - c.thickness) * 1pt, fill: none, stroke: _stroke(c.stroke, c.thickness)))
    }
  })
  items.push(_item(2, x0, y0, g.w, g.h, body, tag: (kind: "node", name: c.name)))
  for j in c.highlight {
    let p = c.highlight-pad
    let hx = x0 + j * cw - p
    let hy = y0 - p
    let hw = cw + 2 * p
    let hh = g.h + 2 * p
    items.push(_item(3, hx, hy, hw, hh, rect(width: hw * 1pt, height: hh * 1pt, radius: 4pt, fill: none,
      stroke: _stroke(c.highlight-color, 1.2, dash: "loosely-dashed"))))
  }
  items
}

#let _draw-node(n, g) = {
  let items = ()
  if n.shape == "circle" {
    let r = n.r
    items.push(_item(2, g.x - r, g.y - r, 2 * r, 2 * r, tag: (kind: "node", name: n.name, circle: (g.x, g.y, r)), box(width: 2 * r * 1pt, height: 2 * r * 1pt, {
      place(dx: n.thickness / 2 * 1pt, dy: n.thickness / 2 * 1pt,
        circle(radius: (r - n.thickness / 2) * 1pt, fill: n.fill, stroke: _stroke(n.stroke, n.thickness)))
      let sym = if n.body == "+" { $plus$ } else if n.body == "odot" { $dot.o$ }
        else if n.body == "times" or n.body == "x" { $times$ } else if n.body == "-" { $minus$ } else { n.body }
      place(center + horizon, text(size: 12pt, fill: wire, sym))
    })))
  } else {
    let k = _kind(n.kind)
    let fill = if n.fill != auto { n.fill } else { k.fill }
    let stroke = if n.stroke != auto { n.stroke } else { k.stroke }
    let t = if n.thickness != auto { n.thickness } else { k.t }
    let dash = if n.dash != auto { n.dash } else { k.at("dash", default: none) }
    let r = if n.radius != auto { n.radius } else { k.r }
    let r = if r == "pill" { g.h / 2 } else { r }
    let tfill = if n.text-fill != auto { n.text-fill } else { k.at("text", default: ink) }
    let (w, h) = (g.w, g.h)
    let ts = if stroke == none { 0 } else { t }
    items.push(_item(2, g.x - w / 2, g.y - h / 2, w, h, tag: (kind: if k.fill == none and stroke == none { "note" } else { "node" }, name: n.name), box(width: w * 1pt, height: h * 1pt, {
      place(dx: ts / 2 * 1pt, dy: ts / 2 * 1pt, rect(
        width: (w - ts) * 1pt, height: (h - ts) * 1pt, radius: calc.max(0, r - ts / 2) * 1pt,
        fill: fill, stroke: _stroke(stroke, t, dash: dash)))
      place(center + horizon, _txt(n.body, size: n.size, fill: tfill))
    })))
  }
  // Badges at the bottom-right corner, overlapping the outline.
  let bs = n.at("badges", default: ())
  if type(bs) == str { bs = (bs,) }
  let count = bs.len()
  for (i, b) in bs.enumerate() {
    let ib = _icon-body(b, 10, auto)
    let (bx, by) = if n.shape == "circle" { (g.x + 0.41 * n.r + 0.1, g.y + 0.41 * n.r + 0.1) }
      else { (g.x + g.w / 2 - 3.6, g.y + g.h / 2 - 3.6) }
    let bx = bx - (count - 1 - i) * 12
    items.push(_item(3, bx, by, 10, 10, ib.body, tag: (kind: "badge", name: n.name)))
  }
  items
}

// ───────────────────────────── the diagram ─────────────────────────────
#let diagram(..args, pad: 2, debug: auto) = context {
  let debug = if debug == auto { sys.inputs.at("fp-debug", default: "0") == "1" } else { debug }
  let elems = args.pos().flatten().filter(e => e != none)
  let geo = (:)
  let items = ()

  // Pass 1: nodes, cells and named notes/icons get geometry, in order.
  for e in elems {
    if e.type == "node" {
      let d = _node-geo(e, geo)
      let (x, y) = _resolve-pos(e.pos, d.w, d.h, geo)
      // `anchor` says which point of the box `pos` names (absolute positions only).
      let a = if type(e.pos) == dictionary { "center" } else { e.at("anchor", default: "center") }
      let x = if a.contains("west") { x + d.w / 2 } else if a.contains("east") { x - d.w / 2 } else { x }
      let y = if a.starts-with("north") { y + d.h / 2 } else if a.starts-with("south") { y - d.h / 2 } else { y }
      geo.insert(e.name, (x: x, y: y, w: d.w, h: d.h, r: d.r, shape: e.shape))
    } else if e.type == "cells" {
      let d = _cells-geo(e)
      let (x, y) = _resolve-pos(e.pos, d.w, d.h, geo)
      geo.insert(e.name, (x: x, y: y, w: d.w, h: d.h, r: 0, shape: "rect", nr: d.nr, nc: d.nc))
    } else if e.type == "icon" and e.name != none {
      let ib = _icon-body(e.which, e.size, e.color)
      let (x, y) = _resolve-pos(e.pos, ib.w, ib.h, geo)
      geo.insert(e.name, (x: x, y: y, w: ib.w, h: ib.h, r: 0, shape: "rect"))
    } else if e.type == "note" and e.name != none {
      let body = if e.at("raw", default: false) { e.body } else { _txt(e.body, size: e.size, fill: e.fill) }
      let m = _metrics(body)
      let (x, y) = _resolve-pos(e.pos, m.w, m.h, geo)
      let cx = if e.anchor.contains("west") { x + m.w / 2 } else if e.anchor.contains("east") { x - m.w / 2 } else { x }
      let cy = if e.anchor.starts-with("north") { y + m.h / 2 } else if e.anchor.starts-with("south") { y - m.h / 2 } else { y }
      geo.insert(e.name, (x: cx, y: cy, w: m.w, h: m.h, r: 0, shape: "rect"))
    }
  }
  // Groups (may reference nodes; may be named so edges can target them).
  for e in elems {
    if e.type == "group" {
      let ms = e.members.map(m => geo.at(m))
      let x0 = calc.min(..ms.map(g => g.x - g.w / 2)) - e.pad
      let x1 = calc.max(..ms.map(g => g.x + g.w / 2)) + e.pad
      let y0 = calc.min(..ms.map(g => g.y - g.h / 2)) - e.pad
      let y1 = calc.max(..ms.map(g => g.y + g.h / 2)) + e.pad
      if e.name != none {
        geo.insert(e.name, (x: (x0 + x1) / 2, y: (y0 + y1) / 2, w: x1 - x0, h: y1 - y0, r: 0, shape: "rect"))
      }
      let t = e.thickness
      items.push(_item(0, x0, y0, x1 - x0, y1 - y0, box(width: (x1 - x0) * 1pt, height: (y1 - y0) * 1pt,
        place(dx: t / 2 * 1pt, dy: t / 2 * 1pt, rect(width: (x1 - x0 - t) * 1pt, height: (y1 - y0 - t) * 1pt,
          radius: e.radius * 1pt, fill: e.fill, stroke: _stroke(e.stroke, t, dash: e.dash))))))
      if e.label != none {
        let body = _txt(e.label, fill: e.label-fill)
        let m = _metrics(body)
        let (lx, la) = if e.label-anchor == "north-east" { (x1 - m.w - 2, "south-west") }
          else if e.label-anchor == "north-west" { (x0 + 2, "south-west") }
          else if e.label-anchor == "south-east" { (x1 - m.w - 2, "north-west") }
          else { (x0 + 2, "north-west") }
        let ly = if e.label-anchor.starts-with("north") { y0 - 3 } else { y1 + 3 }
        items.push(_anchored(4, lx, ly, m, la, body))
      }
    }
  }
  // Pass 2: draw.
  for e in elems {
    if e.type == "node" {
      items += _draw-node(e, geo.at(e.name))
    } else if e.type == "cells" {
      items += _draw-cells(e, geo.at(e.name))
    } else if e.type == "edge" {
      let segs = _route(e, geo)
      items += _draw-edge(e, segs)
      items += _label-item(e, segs)
      items += _sublabel-item(e, segs)
    } else if e.type == "note" {
      let body = if e.at("raw", default: false) { e.body } else {
        _txt(block(align(e.align, e.body)), size: e.size, fill: e.fill)
      }
      let m = _metrics(body)
      let (x, y) = if e.name != none {
        let g = geo.at(e.name)
        (g.x, g.y)
      } else { _resolve-pos(e.pos, m.w, m.h, geo) }
      let anchor = if e.name != none { "center" } else { e.anchor }
      let desc = if e.name != none { e.name } else if type(e.body) == content and e.body.has("text") { e.body.text } else { "note at " + repr(e.pos) }
      items.push(_anchored(4, x, y, m, anchor, body, tag: (kind: "note", name: desc)))
    } else if e.type == "icon" {
      let ib = _icon-body(e.which, e.size, e.color)
      let (x, y) = if e.name != none { let g = geo.at(e.name); (g.x, g.y) } else { _resolve-pos(e.pos, ib.w, ib.h, geo) }
      items.push(_item(4, x - ib.w / 2, y - ib.h / 2, ib.w, ib.h, ib.body,
        tag: (kind: "icon", name: if e.name != none { e.name } else { e.which })))
    } else if e.type == "divider" {
      let t = e.thickness
      items.push(_item(0, _num(e.from), _num(e.y) - t / 2, _num(e.to) - _num(e.from), t,
        line(start: (0pt, t / 2 * 1pt), end: ((_num(e.to) - _num(e.from)) * 1pt, t / 2 * 1pt), stroke: _stroke(e.color, t)),
        tag: (kind: "rule", name: "divider at y=" + str(_num(e.y)))))
      if e.label != none {
        let body = _txt(e.label, fill: muted)
        let m = _metrics(body)
        items.push(_anchored(4, _num(e.from), _num(e.y) + 7, m, "north-west", body))
      }
    } else if e.type == "vdivider" {
      let t = e.thickness
      let (a, b) = (_num(e.from), _num(e.to))
      items.push(_item(0, _num(e.x) - t / 2, a, t, b - a,
        line(start: (t / 2 * 1pt, 0pt), end: (t / 2 * 1pt, (b - a) * 1pt), stroke: _stroke(e.color, t)),
        tag: (kind: "rule", name: "vdivider at x=" + str(_num(e.x)))))
      if e.label != none {
        let body = _txt(e.label, fill: muted)
        let m = _metrics(body)
        items.push(_anchored(4, _num(e.x), a - 5, m, "south", body))
      }
    }
  }

  if items.len() == 0 { return [] }

  // Lint: things that collide. Reported via metadata (render.py prints it) and,
  // in debug mode, outlined in red.
  let warnings = ()
  let flagged = ()
  let solid = items.filter(it => it.tag != none and it.tag.kind in ("node", "label", "note", "icon", "badge"))
  let hit(a, b, tol) = a.at(0) < b.at(2) - tol and b.at(0) < a.at(2) - tol and a.at(1) < b.at(3) - tol and b.at(1) < a.at(3) - tol
  let desc(t) = t.kind + " '" + t.name + "'"
  for i in range(solid.len()) {
    for j in range(i + 1, solid.len()) {
      let (a, b) = (solid.at(i), solid.at(j))
      let (ka, kb) = (a.tag.kind, b.tag.kind)
      if ka == "badge" and kb == "badge" { continue }
      if (ka == "badge" or kb == "badge") and a.tag.name == b.tag.name { continue }
      if ka == "note" and kb == "note" and a.tag.name == b.tag.name { continue }
      // Icons centered on a node's outline (locks under a row, checks on a corner) are deliberate.
      if (ka == "icon" and kb == "node") or (ka == "node" and kb == "icon") {
        let (ic, nd) = if ka == "icon" { (a.bb, b.bb) } else { (b.bb, a.bb) }
        let (cx, cy) = ((ic.at(0) + ic.at(2)) / 2, (ic.at(1) + ic.at(3)) / 2)
        let depth = calc.min(cx - nd.at(0), nd.at(2) - cx, cy - nd.at(1), nd.at(3) - cy)
        if calc.abs(depth) <= 6 { continue }
      }
      if hit(a.bb, b.bb, 0.5) {
        warnings.push(desc(a.tag) + " overlaps " + desc(b.tag))
        flagged.push(a.bb)
        flagged.push(b.bb)
      }
    }
  }
  for w in items.filter(it => it.tag != none and it.tag.kind == "wire") {
    for o in solid {
      let own = o.tag.name in w.tag.ends
      if o.tag.kind in ("badge", "icon") and own { continue }
      let shrink = if o.tag.kind in ("label", "note") { 1.5 } else if own { 3 } else { 2 }
      let inside = if o.tag.at("circle", default: none) != none {
        let (cx, cy, r) = o.tag.circle
        w.tag.pts.filter(p => _len(_sub(p, (cx, cy))) < r - shrink)
      } else {
        let bb = (o.bb.at(0) + shrink, o.bb.at(1) + shrink, o.bb.at(2) - shrink, o.bb.at(3) - shrink)
        w.tag.pts.filter(p => p.at(0) > bb.at(0) and p.at(0) < bb.at(2) and p.at(1) > bb.at(1) and p.at(1) < bb.at(3))
      }
      if inside.len() > 0 {
        warnings.push("wire " + w.tag.name + (if own { " runs through its own endpoint " } else { " crosses " }) + desc(o.tag))
        flagged.push(o.bb)
      }
    }
  }
  for it in items.filter(it => it.tag != none and it.tag.at("cramped", default: none) != none) {
    warnings.push(it.tag.cramped)
    flagged.push(it.bb)
  }
  for rl in items.filter(it => it.tag != none and it.tag.kind == "rule") {
    for o in solid.filter(o => o.tag.kind in ("label", "note", "node")) {
      if hit(rl.bb, o.bb, 0.3) {
        warnings.push(desc(o.tag) + " sits on the " + rl.tag.name)
        flagged.push(o.bb)
      }
    }
  }

  let x0 = calc.min(..items.map(it => it.bb.at(0))) - pad
  let y0 = calc.min(..items.map(it => it.bb.at(1))) - pad
  let x1 = calc.max(..items.map(it => it.bb.at(2))) + pad
  let y1 = calc.max(..items.map(it => it.bb.at(3))) + pad
  let W = x1 - x0
  let H = y1 - y0
  [#metadata(warnings) <fp-lint>]
  box(width: W * 1pt, height: H * 1pt, {
    if debug {
      let step = 10
      let gx = calc.ceil(x0 / step) * step
      while gx <= x1 {
        let major = calc.rem(calc.abs(gx), 50) == 0
        place(dx: (gx - x0) * 1pt, line(start: (0pt, 0pt), end: (0pt, H * 1pt),
          stroke: (paint: if major { rgb("#ff000040") } else { rgb("#0000ff14") }, thickness: 0.4pt)))
        if major { place(dx: (gx - x0 + 1) * 1pt, dy: 1pt, text(size: 5pt, fill: red, str(gx))) }
        gx += step
      }
      let gy = calc.ceil(y0 / step) * step
      while gy <= y1 {
        let major = calc.rem(calc.abs(gy), 50) == 0
        place(dy: (gy - y0) * 1pt, line(start: (0pt, 0pt), end: (W * 1pt, 0pt),
          stroke: (paint: if major { rgb("#ff000040") } else { rgb("#0000ff14") }, thickness: 0.4pt)))
        if major { place(dx: 1pt, dy: (gy - y0 + 1) * 1pt, text(size: 5pt, fill: red, str(gy))) }
        gy += step
      }
    }
    for it in items.sorted(key: it => it.z) {
      place(top + left, dx: (it.at.at(0) - x0) * 1pt, dy: (it.at.at(1) - y0) * 1pt, it.body)
    }
    if debug {
      for bb in flagged {
        place(top + left, dx: (bb.at(0) - x0 - 1) * 1pt, dy: (bb.at(1) - y0 - 1) * 1pt,
          rect(width: (bb.at(2) - bb.at(0) + 2) * 1pt, height: (bb.at(3) - bb.at(1) + 2) * 1pt,
            stroke: 0.8pt + red, fill: rgb("#ff000018")))
      }
      for (name, g) in geo {
        place(top + left, dx: (g.x - g.w / 2 - x0) * 1pt, dy: (g.y - g.h / 2 - y0 - 6) * 1pt,
          text(size: 5pt, fill: red, font: "DejaVu Sans Mono", name + " (" + str(calc.round(g.x, digits: 1)) + "," + str(calc.round(g.y, digits: 1)) + ")"))
      }
    }
  })
}
