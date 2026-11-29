// The charts and tables of each layer, built from bench/results the way bench/plot.ts builds the
// README's graphs: the same files, the same targets, the same series.
import { lineChart, panelChart, type Marker, type Series, type Tone } from "./charts.ts";
import { day, levels, mib, ms, n, point, runs, seconds, series, split, workgraph, type Point, type Run, type WorkGraphPoint } from "./results.ts";

type Def = readonly [target: string, operation: string, distribution: string | undefined, label: string, tone: Tone, marker: Marker, dash?: boolean | undefined];

function lines(run: Run, defs: readonly Def[], value: (p: Point) => number): Series[] {
  return defs
    .map(([target, operation, distribution, label, tone, marker, dash]) => ({
      label,
      tone,
      marker,
      ...(dash ? { dash } : {}),
      points: series(run, { target, operation, ...(distribution ? { distribution } : {}) }).map((p): [number, number] => [p.concurrency, value(p)]),
    }))
    .filter((s) => s.points.length > 0);
}

const ops = (p: Point) => p.operationsPerSecond;
const p99 = (p: Point) => p.latencyMs.p99;

// ---- ShardedObject ----

const load = runs.load;
const loadNote = `1 KiB values, uniform keys over 10,000, 10 s per point, ${day(load)}`;

export const shardedCharts = [
  lineChart({
    id: "chart-throughput",
    title: "Throughput against one Durable Object",
    caption: `Successful one-key calls per second. ${loadNote}.`,
    xLabel: "calls in flight",
    yLabel: "calls / s",
    unit: "calls/s",
    source: load.file,
    series: lines(load, [
      ["presplit", "write", "uniform", "sharded object, 16 shards · writes", "ink", "circle"],
      ["presplit", "read", "uniform", "sharded object, 16 shards · reads", "ink", "square", true],
      ["single", "write", "uniform", "one Durable Object · writes", "meta", "circle"],
      ["single", "read", "uniform", "one Durable Object · reads", "meta", "square", true],
    ], ops),
  }),
  lineChart({
    id: "chart-p99",
    title: "Write latency, p99",
    caption: `Client-side p99 of one-key writes. ${loadNote}.`,
    xLabel: "calls in flight",
    yLabel: "p99 (ms)",
    unit: "ms",
    source: load.file,
    series: lines(load, [
      ["presplit", "write", "uniform", "sharded object, 16 shards", "ink", "circle"],
      ["single", "write", "uniform", "one Durable Object", "meta", "circle"],
    ], p99),
  }),
  lineChart({
    id: "chart-control-plane",
    title: "A control plane: ten hot objects",
    caption: `${load.controlPlaneKeys ?? 10} configuration objects, Zipf popularity, 95% reads. 10 s per point, ${day(load)}.`,
    xLabel: "calls in flight",
    yLabel: "calls / s",
    unit: "calls/s",
    source: load.file,
    series: lines(load, [
      ["presplit", "read", "control-plane", "sharded object, 16 shards", "ink", "circle"],
      ["split", "read", "control-plane", "sharded object, splitting by load", "accent", "diamond"],
      ["single", "read", "control-plane", "one Durable Object", "meta", "square"],
    ], ops),
  }),
];

export function shardedTable(): string {
  const row = (label: string, op: "write" | "read", c: number, unit: string) => {
    const one = point(load, { target: "single", operation: op, distribution: "uniform", concurrency: c });
    const sh = point(load, { target: "presplit", operation: op, distribution: "uniform", concurrency: c });
    return `<tr><th scope="row">${label}, ${n(c)} in flight</th><td>${n(one.operationsPerSecond)} ${unit}, p50 ${ms(one.latencyMs.p50)}, p99 ${ms(one.latencyMs.p99)}${one.errors ? `, ${n(one.errors)} failed` : ""}</td><td><strong>${n(sh.operationsPerSecond)} ${unit}, p50 ${ms(sh.latencyMs.p50)}, p99 ${ms(sh.latencyMs.p99)}</strong>${sh.errors ? `, ${n(sh.errors)} failed` : ""}</td></tr>`;
  };
  return dataTable(["1 KiB values, uniform keys", "One Durable Object", "Sharded object, 16 shards"], [row("Writes", "write", 1024, "writes/s"), row("Writes", "write", 2048, "writes/s"), row("Reads", "read", 1024, "reads/s"), row("Reads", "read", 2048, "reads/s")], load.file);
}

// ---- Splits ----

const SPLIT_LABEL = { split: "sharded object: move one half (snapshot)", "two-copy": "freeze, snapshot into two new objects", legacy: "v0.1: copy rows to two new objects" } as const;
const SPLIT_TONE = { split: "ink", "two-copy": "accent", legacy: "meta" } as const;
const SIZES = [1, 16, 128, 1024];

export const splitCharts = [
  panelChart({
    id: "chart-split-time",
    title: "Time to split",
    caption: `Until the new owner serves with all of its data, with 8 writers writing to random keys. 1 KiB rows; each panel has its own scale. ${day(load)}.`,
    source: load.file,
    panels: SIZES.map((m) => ({
      title: mib(m * 1048576),
      bars: (["split", "two-copy", "legacy"] as const).map((t) => {
        const r = split(t, m);
        // The sharded object serves once its copy is claimed; the others when their copy is done.
        const v = r ? (t === "split" ? r.servingMs : r.doneMs) : null;
        return { label: SPLIT_LABEL[t], tone: SPLIT_TONE[t], value: v, text: v === null ? "not run" : seconds(v) };
      }),
    })),
    legend: (["split", "two-copy", "legacy"] as const).map((t) => ({ label: SPLIT_LABEL[t], tone: SPLIT_TONE[t] })),
  }),
  panelChart({
    id: "chart-split-slowest",
    title: "Slowest write during a split",
    caption: "From 1 s before the split until 1 s after it settles. Only writes to the half that moves wait.",
    source: load.file,
    panels: SIZES.map((m) => ({
      title: mib(m * 1048576),
      bars: (["split", "two-copy", "legacy"] as const).map((t) => {
        const r = split(t, m);
        const v = r ? r.writeLatencyMs.max : null;
        return { label: SPLIT_LABEL[t], tone: SPLIT_TONE[t], value: v, text: v === null ? "not run" : ms(v) };
      }),
    })),
    legend: (["split", "two-copy", "legacy"] as const).map((t) => ({ label: SPLIT_LABEL[t], tone: SPLIT_TONE[t] })),
  }),
];

export function splitTable(): string {
  const rows = SIZES.map((m) => {
    const ours = split("split", m);
    const cell = (t: "two-copy" | "legacy") => {
      const r = split(t, m);
      return r ? seconds(r.doneMs) : "not run at this size";
    };
    return `<tr><th scope="row">${mib(m * 1048576)}</th><td><strong>${ours ? `${seconds(ours.servingMs)}, write p99 ${ms(ours.writeLatencyMs.p99)}` : "—"}</strong></td><td>${cell("two-copy")}</td><td>${cell("legacy")}</td></tr>`;
  });
  return dataTable(["Data in the object", "Sharded object", "Freeze, snapshot into two", "v0.1: copy rows"], rows, load.file);
}

// ---- ShardedTable ----

const table = runs.table;
const tableNote = (what: string) => `10,000 rows of 1 KiB, two indexes. ${what}. 10 s per point, ${day(table)}.`;
const SHARDS: readonly Def[] = [
  ["table-64", "", undefined, "64 shards", "ink", "circle"],
  ["table-16", "", undefined, "16 shards", "accent", "diamond"],
  ["table-4", "", undefined, "4 shards", "soft", "triangle"],
  ["table-1", "", undefined, "1 shard: one Durable Object", "meta", "square"],
];
const withOp = (op: string) => SHARDS.map((d): Def => [d[0], op, d[2], d[3], d[4], d[5], d[6]]);

export const tableCharts = [
  lineChart({ id: "chart-table-write", title: "Table writes", caption: tableNote("One-row puts that update both indexes"), xLabel: "writes in flight", yLabel: "writes / s", unit: "writes/s", source: table.file, series: lines(table, withOp("write"), ops) }),
  lineChart({ id: "chart-table-walk", title: "Table listings, walking the shards", caption: tableNote("Pages of 50 rows newest first within each shard, one shard a page"), xLabel: "pages in flight", yLabel: "pages / s", unit: "pages/s", source: table.file, series: lines(table, withOp("walk"), ops) }),
  lineChart({
    id: "chart-apply-hot",
    title: "Updates of one hot row",
    caption: `Every caller updates the same row. apply runs the command in the row's shard; get + put(ifVersion) retries from a fresh read, up to 8 times. ${day(runs.apply)}.`,
    xLabel: "updates in flight",
    yLabel: "committed / s",
    unit: "committed/s",
    source: runs.apply.file,
    series: lines(runs.apply, [
      ["table-16", "apply", "hot", "apply, 16 shards", "ink", "circle"],
      ["table-1", "apply", "hot", "apply, 1 shard", "accent", "diamond"],
      ["table-16", "rmw", "hot", "get + put(ifVersion), 16 shards", "soft", "triangle", true],
      ["table-1", "rmw", "hot", "get + put(ifVersion), 1 shard", "meta", "square", true],
    ], ops),
  }),
];

export function tableTable(): string {
  const cell = (target: string, op: string, c: number, unit: string, strong = false) => {
    const p = point(table, { target, operation: op, concurrency: c });
    const t = `${n(p.operationsPerSecond)} ${unit}${p.errors ? `, ${n(p.errors)} failed` : `, p50 ${ms(p.latencyMs.p50)}`}`;
    return `<td>${strong ? `<strong>${t}</strong>` : t}</td>`;
  };
  const row = (label: string, op: string, c: number, unit: string) => `<tr><th scope="row">${label}, ${n(c)} in flight</th>${["table-1", "table-4", "table-16", "table-64"].map((t) => cell(t, op, c, unit, t !== "table-1")).join("")}</tr>`;
  return dataTable(["", "1 shard", "4 shards", "16 shards", "64 shards"], [row("Writes", "write", 1024, "/s"), row("Reads by key", "read", 1024, "/s"), row("List pages", "walk", 2048, "/s")], table.file);
}

// ---- IndexedTable ----

const indexed = runs.indexed;
const indexedNote = (what: string) => `10,000 rows of 1 KiB; IndexedTable adds a unique index on email and one on (team, createdAt). ${what}. ${day(indexed)}.`;
const IDX: readonly Def[] = [
  ["indexed-16", "", undefined, "IndexedTable, 16 + 16 shards", "ink", "circle"],
  ["table-16", "", undefined, "ShardedTable, 16 shards", "ink", "square", true],
  ["indexed-1", "", undefined, "IndexedTable, 1 + 1 shards", "meta", "circle"],
  ["table-1", "", undefined, "ShardedTable, 1 shard", "meta", "square", true],
];
const idxOp = (op: string) => IDX.map((d): Def => [d[0], op, d[2], d[3], d[4], d[5], d[6]]);

export const indexedCharts = [
  lineChart({ id: "chart-indexed-list", title: "Listings: pages per second", caption: indexedNote("Pages of 50 newest first. IndexedTable: one team's, from one index shard. ShardedTable: the whole table, from every shard"), xLabel: "pages in flight", yLabel: "pages / s", unit: "pages/s", source: indexed.file, series: lines(indexed, idxOp("list"), ops) }),
  lineChart({ id: "chart-indexed-read", title: "Reads: by email, or by key", caption: indexedNote("IndexedTable: lookup by email through the index. ShardedTable: get by key"), xLabel: "reads in flight", yLabel: "reads / s", unit: "reads/s", source: indexed.file, series: lines(indexed, idxOp("read"), ops) }),
  lineChart({ id: "chart-indexed-create", title: "Creates: rows per second", caption: indexedNote("New rows, only if absent; the indexed table reserves the email first"), xLabel: "creates in flight", yLabel: "creates / s", unit: "creates/s", source: indexed.file, series: lines(indexed, idxOp("create"), ops) }),
];

export function indexedListAt(c: number): { one: Point; ours: Point } {
  return { one: point(indexed, { target: "table-1", operation: "list", concurrency: c }), ours: point(indexed, { target: "indexed-16", operation: "list", concurrency: c }) };
}

// ---- Atomic calls ----

const atomic = runs.atomic;
const ATOMIC = (distribution: string): Def[] => [
  ["presplit", "atomic-2", distribution, "atomically, 2 keys", "ink", "circle"],
  ["presplit", "multi-2", distribution, "plain call, 2 keys (not all-or-nothing)", "ink", "circle", true],
  ["presplit", "atomic-4", distribution, "atomically, 4 keys", "accent", "diamond"],
  ["presplit", "multi-4", distribution, "plain call, 4 keys (not all-or-nothing)", "accent", "diamond", true],
];

export const atomicCharts = [
  lineChart({ id: "chart-atomic", title: "Atomic calls across shards", caption: `Puts of 1 KiB to distinct keys drawn from 10,000, on 16 shards. 10 s per point, ${day(atomic)}.`, xLabel: "calls in flight", yLabel: "calls / s", unit: "calls/s", source: atomic.file, series: lines(atomic, ATOMIC("uniform"), ops) }),
  lineChart({ id: "chart-atomic-hot", title: "Atomic calls on eight hot keys", caption: `Keys drawn from 8, so calls meet each other's holds. ${day(atomic)}.`, xLabel: "calls in flight", yLabel: "calls / s", unit: "calls/s", source: atomic.file, series: lines(atomic, ATOMIC("hot"), ops) }),
];

export function atomicTable(): string {
  const cell = (op: string, c: number) => {
    const p = point(atomic, { target: "presplit", operation: op, distribution: "uniform", concurrency: c });
    return `<td>${n(p.operationsPerSecond)}/s, p50 ${ms(p.latencyMs.p50)}</td>`;
  };
  const rows = levels(atomic).filter((c) => [1, 64, 1024].includes(c)).map((c) => `<tr><th scope="row">${n(c)} in flight</th>${["multi-2", "atomic-2", "multi-4", "atomic-4"].map((op) => cell(op, c)).join("")}</tr>`);
  return dataTable(["Keys drawn from 10,000", "Plain call, 2 keys", "atomically, 2 keys", "Plain call, 4 keys", "atomically, 4 keys"], rows, atomic.file);
}

// ---- Leased reads ----

const leased = runs.leased;
export const leasedCharts = [
  lineChart({ id: "chart-leased", title: "One hot key: reads per second", caption: `One key of 1 KiB, read by drivers in five regions, each an isolate that keeps its sub-lease in memory. ${day(leased)}.`, xLabel: "reads in flight", yLabel: "reads / s", unit: "reads/s", source: leased.file, series: lines(leased, [["reader-leased", "read", "hot", "leased reads: isolate sub-lease, relays, source", "ink", "circle"], ["reader-single", "read", "hot", "one Durable Object", "meta", "square"]], ops) }),
  lineChart({ id: "chart-leased-mixed", title: "The same key, written by 1% of calls", caption: `Each write is acknowledged once the leases on its key are over or given back. ${day(leased)}.`, xLabel: "calls in flight", yLabel: "calls / s", unit: "calls/s", source: leased.file, series: lines(leased, [["reader-leased", "mixed", "hot", "leased reads", "ink", "circle"], ["reader-single", "mixed", "hot", "one Durable Object", "meta", "square"]], ops) }),
];

export function leasedTable(): string {
  const rows = levels(leased).filter((c) => [1, 64, 256, 1024].includes(c)).map((c) => {
    const one = point(leased, { target: "reader-single", operation: "read", distribution: "hot", concurrency: c });
    const ours = point(leased, { target: "reader-leased", operation: "read", distribution: "hot", concurrency: c });
    const src = ours.leased ? `; the source served ${n(ours.leased.sourceDirectReadsPerSecond + ours.leased.sourceRelayReadsPerSecond)}/s through ${ours.leased.relays} relays` : "";
    return `<tr><th scope="row">${n(c)} in flight</th><td>${n(one.operationsPerSecond)} reads/s, p50 ${ms(one.latencyMs.p50)}</td><td><strong>${n(ours.operationsPerSecond)} reads/s, p50 ${ms(ours.latencyMs.p50)}</strong>${src}</td></tr>`;
  });
  return dataTable(["In flight", "One Durable Object", "Leased reads"], rows, leased.file);
}

// ---- Work graphs ----

function median(points: readonly WorkGraphPoint[]): number {
  const xs = points.map((p) => p.elapsedMs).sort((a, b) => a - b);
  return xs.length % 2 ? xs[(xs.length - 1) / 2]! : (xs[xs.length / 2 - 1]! + xs[xs.length / 2]!) / 2;
}

const scaling = workgraph.points.filter((p) => p.suite === "scaling");
const runnerCounts = [...new Set(scaling.map((p) => p.runners))].sort((a, b) => a - b);
const SHAPES = [
  ["forest", "40,000 units in trees of 5", "ink", "circle"],
  ["tree", "one random tree of 40,000 units", "accent", "diamond"],
  ["chain", "one chain of 2,000 units", "meta", "square"],
] as const;

export function workgraphRow(shape: string): { t1: number; t64: number } {
  const pts = scaling.filter((p) => p.shape === shape);
  return { t1: median(pts.filter((p) => p.runners === 1)), t64: median(pts.filter((p) => p.runners === 64)) };
}

export const workgraphCharts = [
  lineChart({
    id: "chart-workgraph-speedup",
    title: "Speedup over one runner",
    caption: `Units of 5 ms CPU, chunks of 1 s, every run computing from scratch. T₁ / T_N, medians. ${day(workgraph)}.`,
    xLabel: "runners",
    yLabel: "speedup (×)",
    unit: "×",
    source: workgraph.file,
    series: [
      ...SHAPES.map(([shape, label, tone, marker]): Series => {
        const pts = scaling.filter((p) => p.shape === shape);
        const t1 = median(pts.filter((p) => p.runners === 1));
        return { label, tone, marker, points: runnerCounts.map((r): [number, number] => [r, t1 / median(pts.filter((p) => p.runners === r))]) };
      }),
      { label: "N: every runner busy all the time", tone: "soft", marker: "triangle", dash: true, points: runnerCounts.map((r): [number, number] => [r, r]) },
    ],
  }),
];

export function workgraphTable(): string {
  const rows = SHAPES.map(([shape, label]) => {
    const { t1, t64 } = workgraphRow(shape);
    return `<tr><th scope="row">${label}</th><td>${seconds(t1)}</td><td><strong>${seconds(t64)}</strong></td><td>${(t1 / t64).toFixed(1)}×</td></tr>`;
  });
  return dataTable(["Graph", "One runner", "64 runners", "Speedup"], rows, workgraph.file);
}

// ---- Shared ----

export function dataTable(head: readonly string[], rows: readonly string[], source: string): string {
  return `<div class="data-table-wrap"><table class="data-table"><thead><tr>${head.map((h, i) => `<th scope="col"${i === 0 ? ' class="th-first"' : ""}>${h}</th>`).join("")}</tr></thead><tbody>${rows.join("")}</tbody></table><p class="chart-source">Data: <a href="https://github.com/leostera/do-kit/blob/main/bench/results/${source}">bench/results/${source}</a></p></div>`;
}
