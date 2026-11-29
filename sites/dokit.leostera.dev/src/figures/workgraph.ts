// FIG_007: a work graph. The plan cuts a graph of pure units into chunks that each fit one
// invocation; runners pull chunks from a coordinator, one per alarm, and store each unit's result
// under a hash of its inputs before the chunk counts as done.
import { defineFigure, settle, type Base, type Packet } from "./engine.ts";
import { callout, cells, defs, packets, pathOf, text, unit, wire } from "./svg.ts";

type UnitState = "pending" | "computed" | "reused";
type ChunkState = "unplanned" | "queued" | "leased" | "done";

interface Chunk {
  readonly state: ChunkState;
  readonly runner: number | null;
}

interface S extends Base {
  readonly units: readonly UnitState[];
  readonly chunks: readonly Chunk[];
  /** What each runner is doing: a chunk index, or null when idle; "lost" once evicted. */
  readonly runners: readonly (number | null | "lost")[];
  readonly run: number;
  readonly started: boolean;
}

// Four trees of five units, cut into five chunks (the drawing's plan; the real one is sized by cost).
const TREES = 4;
const PER = 5;
const CHUNK_OF = Array.from({ length: TREES * PER }, (_, u) => Math.min(4, Math.floor(u / 4)));
const CHUNKS = 5;
const RUNNERS = 4;

function nodePos(u: number): [number, number] {
  const tree = Math.floor(u / PER);
  const i = u % PER;
  const x0 = 50 + tree * 62;
  // A root, two children, two grandchildren under the first child.
  const pos: [number, number][] = [[x0 + 24, 110], [x0 + 8, 160], [x0 + 40, 160], [x0, 210], [x0 + 18, 210]];
  return pos[i]!;
}

const EDGES: [number, number][] = [[0, 1], [0, 2], [1, 3], [1, 4]];
const COORD = { x: 340, y: 70, w: 290, h: 170 };
const RUN = (i: number) => ({ x: 720, y: 50 + i * 92, w: 340, h: 76 });
const STORE = { x: 40, y: 330, w: 590, h: 110 };

function render(s: S): string {
  const planned = s.chunks.some((c) => c.state !== "unplanned");
  const edges = Array.from({ length: TREES }, (_, t) => EDGES.map(([a, b]) => wire([nodePos(t * PER + a), nodePos(t * PER + b)], { cls: "d-tree" })).join("")).join("");
  const nodes = s.units
    .map((st, u) => {
      const [x, y] = nodePos(u);
      const cls = st === "computed" ? "d-box-ok" : st === "reused" ? "d-box-accent" : planned ? "d-box" : "d-box-ghost";
      return `<g class="${s.fresh.includes(`u${u}`) ? "is-new" : ""}"><circle cx="${x}" cy="${y}" r="11" class="d-box ${cls}"/>${planned ? text(x, y + 3.5, "ABCDE"[CHUNK_OF[u]!]!, "d-junction-text", "middle") : ""}</g>`;
    })
    .join("");
  const graph = unit(30, 60, 270, 200, `${edges}${nodes}${text(40, 248, planned ? "letters: the chunk each unit is planned into" : "units: pure functions of their inputs", "d-meta")}`, { title: "GRAPH · 20 UNITS IN 4 TREES", tone: "ghost" });

  const queue = cells(
    COORD.x + 14,
    COORD.y + 64,
    46,
    32,
    s.chunks.map((c, i) => ({ text: c.state === "unplanned" ? "" : `${"ABCDE"[i]}${c.state === "leased" ? `·R${(c.runner ?? 0) + 1}` : ""}`, tone: c.state === "done" ? "ok" : c.state === "leased" ? "held" : c.state === "queued" ? "ink" : "ghost" })),
    8,
  );
  const done = s.chunks.filter((c) => c.state === "done").length;
  const coord = unit(COORD.x, COORD.y, COORD.w, COORD.h, `${text(COORD.x + 14, COORD.y + 40, planned ? `CHUNKS · ${done} of ${CHUNKS} done` : "no plan submitted", "d-meta")}${queue}${text(COORD.x + 14, COORD.y + 124, "hands out one chunk per lease", "d-meta")}${text(COORD.x + 14, COORD.y + 142, "a lease that runs out passes it on", "d-meta")}${text(COORD.x + 14, COORD.y + 160, `run ${s.run} · ${s.started ? "started" : "not started"}`, "d-value")}`, { title: "COORDINATOR", tone: "ink", bolts: true });

  const runners = s.runners
    .map((r, i) => {
      const b = RUN(i);
      const lost = r === "lost";
      const body = `${text(b.x + 12, b.y + 38, lost ? "evicted mid-chunk" : r === null ? (s.started ? "idle: asks for a chunk" : "not started") : `computing chunk ${"ABCDE"[r]}`, lost ? "d-warn-text" : r === null ? "d-meta" : "d-value")}${text(b.x + 12, b.y + 58, lost ? "its lease runs out; results it stored stay" : "one chunk per alarm · commits, then computes", "d-meta")}`;
      return unit(b.x, b.y, b.w, b.h, body, { title: `RUNNER ${i + 1}`, tone: lost ? "accent" : r === null ? "ghost" : "ok", dashed: !s.started, bolts: true });
    })
    .join("");

  const computed = s.units.filter((u) => u === "computed").length;
  const reused = s.units.filter((u) => u === "reused").length;
  const store = unit(
    STORE.x,
    STORE.y,
    STORE.w,
    STORE.h,
    `${cells(STORE.x + 12, STORE.y + 32, 22, 22, s.units.map((u, i) => ({ text: u === "pending" ? "" : u === "reused" ? "=" : "#", tone: u === "computed" ? "ok" : u === "reused" ? "accent" : "ghost", fresh: s.fresh.includes(`u${i}`) })), 6)}${text(STORE.x + 12, STORE.y + 78, "each result stored under a hash of its unit's inputs, before its chunk counts as done", "d-meta")}${text(STORE.x + 12, STORE.y + 96, `computed ${computed} · reused ${reused}`, "d-value")}`,
    { title: "RESULTS · KEYED BY INPUT HASH", tone: "ink", bolts: true },
  );

  const wires = [
    wire([[300, 160], [COORD.x, 160]], { cls: "d-tree", arrow: true }),
    ...[0, 1, 2, 3].map((i) => wire([[COORD.x + COORD.w, COORD.y + 80], [680, COORD.y + 80], [680, RUN(i).y + 38], [RUN(i).x, RUN(i).y + 38]], { cls: "d-tree", dashed: !s.started })),
    wire([[700, RUN(3).y + 76 - 20], [700, STORE.y + 55], [STORE.x + STORE.w, STORE.y + 55]], { cls: "d-tree", arrow: true }),
  ].join("");
  const labels = `${text(304, 152, "planWorkGraph", "d-meta")}${text(686, COORD.y + 72, "LEASES", "d-meta")}${text(706, STORE.y + 48, "WRITE RESULTS", "d-meta")}`;
  const bound = `${text(720, 445, "TIME ON N RUNNERS ≥ T₁/N + T∞", "d-stage")}${text(720, 462, "its work over N, plus its longest chain of chunks", "d-meta")}`;
  const note = s.runners.includes("lost") ? callout(1060, 30, "FAULTS COST WHAT THEY REDO", "only the missing units are computed again", [RUN(s.runners.indexOf("lost")).x + 200, RUN(s.runners.indexOf("lost")).y], { anchor: "end", accent: true }) : s.run > 1 && reused ? callout(1060, 30, "A LATER RUN REUSES", "same inputs, same hash: nothing to compute", [STORE.x + STORE.w - 40, STORE.y], { anchor: "end", accent: true }) : "";
  return `${defs()}${wires}${labels}${graph}${coord}${runners}${store}${bound}${note}${packets(s)}`;
}

const lease = (chunk: number, runner: number, delay = 0): Packet => ({ d: pathOf([[COORD.x + COORD.w, COORD.y + 80], [680, COORD.y + 80], [680, RUN(runner).y + 38], [RUN(runner).x, RUN(runner).y + 38]]), delay, label: "ABCDE"[chunk]! });
const results = (runner: number, delay = 0): Packet => ({ d: pathOf([[RUN(runner).x, RUN(runner).y + 60], [700, RUN(runner).y + 60], [700, STORE.y + 55], [STORE.x + STORE.w, STORE.y + 55]]), tone: "ok", delay });

const initial = (): S => ({ fresh: [], packets: [], units: Array<UnitState>(TREES * PER).fill("pending"), chunks: Array.from({ length: CHUNKS }, () => ({ state: "unplanned" as const, runner: null })), runners: Array(RUNNERS).fill(null), run: 1, started: false });

function plan(s: S): S {
  return { ...settle(s), chunks: s.chunks.map(() => ({ state: "queued" as const, runner: null })), packets: [{ d: pathOf([[300, 160], [COORD.x, 160]]), label: "plan" }] };
}

function leaseAll(s: S): S {
  const chunks = [...s.chunks];
  const runners = [...s.runners];
  const ps: Packet[] = [];
  runners.forEach((r, i) => {
    if (r !== null) return;
    const c = chunks.findIndex((ch) => ch.state === "queued");
    if (c < 0) return;
    chunks[c] = { state: "leased", runner: i };
    runners[i] = c;
    ps.push(lease(c, i, i * 0.15));
  });
  return { ...settle(s), started: true, chunks, runners, packets: ps };
}

function computeAll(s: S, mode: UnitState = "computed"): S {
  const units = [...s.units];
  const chunks = [...s.chunks];
  const fresh: string[] = [];
  const ps: Packet[] = [];
  const runners = s.runners.map((r, i) => {
    if (r === null || r === "lost") return r;
    CHUNK_OF.forEach((c, u) => {
      if (c === r && units[u] === "pending") {
        units[u] = mode;
        fresh.push(`u${u}`);
      }
    });
    chunks[r] = { state: "done", runner: null };
    ps.push(results(i, i * 0.15));
    return null;
  });
  return { ...settle(s), units, chunks, runners, fresh, packets: ps };
}

/** Lease and compute until every chunk is done. */
function drain(s: S, mode: UnitState): S {
  let x = s;
  for (let i = 0; i < CHUNKS && x.chunks.some((c) => c.state === "queued"); i++) x = computeAll(leaseAll(x), mode);
  return x;
}

function evict(s: S): S {
  // A runner computed part of its chunk, stored those results, and was evicted.
  const r = Math.max(0, s.runners.findIndex((x, i) => i >= 1 && typeof x === "number"));
  const chunk = s.runners[r];
  const units = [...s.units];
  if (typeof chunk === "number") {
    const mine = CHUNK_OF.map((c, u) => (c === chunk ? u : -1)).filter((u) => u >= 0);
    mine.slice(0, 2).forEach((u) => (units[u] = "computed"));
  }
  const runners = s.runners.map((x, i) => (i === r ? ("lost" as const) : x));
  return { ...settle(s), units, runners, packets: [results(r)] };
}

function passOn(s: S): S {
  const lost = s.runners.indexOf("lost");
  const lostChunk = s.chunks.findIndex((c) => c.state === "leased" && c.runner === lost);
  const chunks = s.chunks.map((c, i) => (i === lostChunk ? { state: "queued" as const, runner: null } : c));
  return leaseAll({ ...s, chunks, runners: s.runners.map((x) => (x === "lost" ? null : x)) });
}

export const workgraph = defineFigure<S>({
  id: "workgraph",
  label: "Work graphs",
  margin: "PLAN // LEASE // STORE",
  viewBox: [1100, 470],
  phases: ["Plan", "Lease", "Compute", "Faults", "Reuse"],
  initial,
  intro: "Work too big for one invocation's CPU: a graph of pure units your app defines. Here 20 units in four small trees; real runs have hundreds to tens of thousands.",
  guarantee: ["Every unit computed, through faults", "A retried chunk computes only what is missing", "Runs leave nothing behind"],
  script: [
    { phase: 0, note: "`planWorkGraph(g, { chunkMs })` cuts the graph into **chunks** that each fit one invocation, and `run.submit(plan)` hands them to the run's coordinator.", apply: plan },
    { phase: 1, note: "`run.start({ runners: 4 })`. Each runner, a Durable Object, leases one chunk per alarm from the coordinator.", apply: leaseAll },
    { phase: 3, note: "Runner 2 is evicted partway through chunk B. The results of the two units it finished were already stored.", apply: evict, hold: 3400 },
    { phase: 2, note: "The other runners store each unit's result under a hash of its inputs, and only then does their chunk count as done.", apply: (s) => computeAll(s) },
    { phase: 3, note: "Runner 2's lease runs out and the coordinator passes chunk B on. The runner that takes it computes only the units whose results are missing; another takes E.", apply: (s) => computeAll(passOn(s)), hold: 3400 },
    { phase: 4, note: "A later run of the same graph: every unit's inputs hash to a stored result, so it is reused and nothing is computed.", apply: (s) => ({ ...drain(plan({ ...initial(), run: s.run + 1 }), "reused"), packets: [lease(0, 0), lease(1, 1, 0.15), lease(2, 2, 0.3), lease(3, 3, 0.45)] }), hold: 3800 },
  ],
  actions: [
    { id: "start", label: "Lease and compute", steps: () => [{ phase: 1, note: "Every idle runner leases a chunk.", apply: (s) => leaseAll(s.chunks[0]!.state === "unplanned" ? plan(s) : s) }, { phase: 2, note: "Each stores its units' results, then its chunk is done.", apply: (s) => computeAll(s) }] },
    { id: "evict", label: "Evict a runner", warn: true, steps: () => [{ phase: 1, note: "Runners lease chunks.", apply: (s) => leaseAll(s.chunks.every((c) => c.state === "done") || s.chunks[0]!.state === "unplanned" ? plan(initial()) : s) }, { phase: 3, note: "Runner 2 is evicted mid-chunk; its stored results stay.", apply: evict }, { phase: 3, note: "The lease runs out; another runner computes only what is missing.", apply: (s) => computeAll(passOn(s)) }] },
    { id: "again", label: "Run it again", steps: (s) => [{ phase: 4, note: "Same graph, same inputs: every result is found by its hash and reused.", apply: () => ({ ...drain(plan({ ...initial(), run: s.run + 1 }), "reused"), packets: [lease(0, 0), lease(1, 1, 0.15)] }) }] },
  ],
  render,
});
