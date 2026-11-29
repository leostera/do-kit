// FIG_001: a ShardedObject splits itself by key as it gets busy, and Workers follow the splits.
import { defineFigure, settle, type Base, type Step } from "./engine.ts";
import { callout, defs, gauge, packets, pathOf, text, unit, wire } from "./svg.ts";

const NAME = "acct";
const THRESHOLD = 400; // DEFAULT_SPLIT_POLICY.callsPerSecond
const MAX = 600;
const DEPTH = 2; // this drawing stops at four shards

interface Shard {
  readonly bits: string;
  readonly load: number;
  readonly hot?: boolean;
}

interface Worker {
  readonly name: string;
  readonly known: readonly string[];
}

interface S extends Base {
  readonly shards: readonly Shard[];
  readonly workers: readonly Worker[];
  readonly callout: "half" | "hot" | "moved" | null;
  readonly splitting: readonly string[];
  /** The shards the last split made, which the callout points at. */
  readonly newest: readonly string[];
}

/** The object hosting a shard: its bits without trailing zeros (src/sharded hostBits). */
function objectName(bits: string): string {
  return `${NAME}#${bits.replace(/0+$/, "")}`;
}

const TREE_X = 300;
const TREE_W = 780;
const LEAF_W = 168;
const LEAF_H = 84;

function span(bits: string): [number, number] {
  const v = bits === "" ? 0 : parseInt(bits, 2);
  const size = 1 / 2 ** bits.length;
  return [v * size, (v + 1) * size];
}

function centerX(bits: string): number {
  const [lo, hi] = span(bits);
  return TREE_X + ((lo + hi) / 2) * TREE_W;
}

function levelY(depth: number): number {
  return 46 + depth * 128;
}

function leafBox(bits: string): { x: number; y: number } {
  return { x: centerX(bits) - LEAF_W / 2, y: levelY(bits.length) };
}

function ancestors(leaves: readonly string[]): string[] {
  const set = new Set<string>();
  for (const b of leaves) for (let i = 0; i < b.length; i++) set.add(b.slice(0, i));
  return [...set];
}

function render(s: S): string {
  const leaves = s.shards.map((sh) => sh.bits);
  const inner = ancestors(leaves);
  // The trie: each split is a junction with a wire to each child.
  const tree = inner
    .map((b) => {
      const cx = centerX(b);
      const y = levelY(b.length) + 26;
      const kids = [b + "0", b + "1"].map((k) => {
        const ky = levelY(k.length);
        return wire([[cx, y], [cx, y + 22], [centerX(k), y + 22], [centerX(k), ky]], { cls: "d-tree" });
      });
      return `${kids.join("")}<circle cx="${cx}" cy="${y}" r="9" class="d-junction"/>${text(cx, y + 3.5, b === "" ? "∅" : b, "d-junction-text", "middle")}${text(cx + 16, y + 4, `split · ${objectName(b)}`, "d-meta")}`;
    })
    .join("");

  const units = s.shards
    .map((sh) => {
      const { x, y } = leafBox(sh.bits);
      const isNew = s.newest.includes(sh.bits);
      const held = s.splitting.includes(sh.bits);
      const body = [
        text(x + 10, y + 34, "OBJECT", "d-meta"),
        text(x + 62, y + 34, objectName(sh.bits), "d-value"),
        text(x + 10, y + 52, "CALLS/S", "d-meta"),
        text(x + LEAF_W - 10, y + 52, String(sh.load), `d-value${sh.load > THRESHOLD ? " is-over" : ""}`, "end"),
        gauge(x + 10, y + 60, LEAF_W - 20, sh.load, MAX, THRESHOLD),
        sh.hot ? `<g class="d-hotkey">${text(x + 10, y + 79, "HOT KEY: 1/3 OF CALLS", "d-warn-text")}</g>` : text(x + 10, y + 79, `owns hashes ${sh.bits || "∅"}…`, "d-meta"),
      ].join("");
      return unit(x, y, LEAF_W, LEAF_H, body, { id: sh.bits, title: `SHARD ${sh.bits === "" ? '""' : sh.bits}`, tone: isNew || sh.hot ? "accent" : held ? "held" : "ink", fresh: s.fresh.includes(sh.bits), bolts: true });
    })
    .join("");

  // The hash space as a scale under the tree: each shard owns the hashes that start with its bits.
  const railY = 438;
  const rail = s.shards
    .map((sh) => {
      const [lo, hi] = span(sh.bits);
      const x0 = TREE_X + lo * TREE_W;
      const w = (hi - lo) * TREE_W;
      return `<rect x="${x0 + 1}" y="${railY}" width="${w - 2}" height="16" class="d-rail${s.newest.includes(sh.bits) ? " is-accent" : ""}"/>${text(x0 + w / 2, railY + 11.5, sh.bits === "" ? "all hashes" : `${sh.bits}…`, "d-rail-text", "middle")}`;
    })
    .join("");
  const ticks = Array.from({ length: 17 }, (_, i) => `<line x1="${TREE_X + (i * TREE_W) / 16}" x2="${TREE_X + (i * TREE_W) / 16}" y1="${railY + 18}" y2="${railY + (i % 4 ? 22 : 26)}" class="d-tick"/>`).join("");
  const scale = `${rail}${ticks}${text(TREE_X, railY + 38, "0x00…", "d-meta")}${text(TREE_X + TREE_W, railY + 38, "0xff…", "d-meta", "end")}${text(TREE_X + TREE_W / 2, railY + 38, "SHA-256(key): THE KEY'S HASH DECIDES ITS SHARD", "d-meta", "middle")}`;

  const workers = s.workers
    .map((w, i) => {
      const y = 120 + i * 170;
      const known = w.known.length ? w.known.map((b) => (b === "" ? "∅" : b)).join(" · ") : "nothing yet";
      const body = `${text(40, y + 36, "KNOWS SPLITS", "d-meta")}${text(40, y + 54, known, "d-value")}${text(40, y + 74, "isolate + colo cache", "d-meta")}`;
      return unit(30, y, 200, 90, body, { title: w.name, tone: "ghost" });
    })
    .join("");

  const notes = {
    half: halfCallout(s),
    hot: hotCallout(s),
    moved: callout(250, 470, "MOVED → ONE MORE HOP", "splits are final: never a wrong answer", undefined),
  };
  const bus = `${wire([[230, 165], [262, 165], [262, 335], [230, 335]], { cls: "d-tree" })}${wire([[262, 250], [TREE_X + 40, 250]], { cls: "d-tree", dashed: true, arrow: true })}${text(270, 242, "ROUTED CALLS", "d-meta")}`;
  return `${defs()}${tree}${scale}${bus}${workers}${units}${s.callout ? notes[s.callout] : ""}${packets(s)}`;
}

function halfCallout(s: S): string {
  const target = s.newest[s.newest.length - 1];
  if (target === undefined) return "";
  const { x, y } = leafBox(target);
  const stays = target.slice(0, -1) + "0";
  return callout(1080, 30, "ONLY HALF MOVES", `${objectName(stays)} keeps its object`, [x + LEAF_W - 24, y - 4], { anchor: "end", accent: true });
}

function hotCallout(s: S): string {
  const hot = s.shards.find((sh) => sh.hot);
  if (!hot) return "";
  const { x, y } = leafBox(hot.bits);
  return callout(1080, 30, "ONE HOT KEY", "caps a shard: lease it instead", [x + LEAF_W / 2, y - 4], { anchor: "end", accent: true });
}

function callPoints(worker: number, bits: string): [number, number][] {
  const { x, y } = leafBox(bits);
  const wy = 165 + worker * 170;
  const mid = 262 + worker * 10;
  return [[230, wy], [mid, wy], [mid, y + LEAF_H / 2], [x, y + LEAF_H / 2]];
}

function callPath(worker: number, bits: string): string {
  return pathOf(callPoints(worker, bits));
}

function burst(s: S): S {
  const ps = s.shards.flatMap((sh, i) => [0, 1].map((w) => ({ d: callPath(w, sh.bits), delay: (i * 2 + w) * 0.18 })));
  return { ...s, packets: ps };
}

function splitAll(s: S): S {
  const shards: Shard[] = [];
  const fresh: string[] = [];
  for (const sh of s.shards) {
    if (sh.load > THRESHOLD && sh.bits.length < DEPTH) {
      shards.push({ bits: sh.bits + "0", load: Math.round(sh.load / 2) }, { bits: sh.bits + "1", load: Math.round(sh.load / 2) });
      fresh.push(sh.bits + "1");
    } else shards.push(sh);
  }
  const known = shards.map((sh) => sh.bits);
  return { ...s, shards, fresh, newest: fresh, callout: fresh.length ? "half" : null, splitting: [], workers: [{ ...s.workers[0]!, known: ancestors(known) }, s.workers[1]!] };
}

function load(by: number) {
  return (s: S): S => burst({ ...s, shards: s.shards.map((sh) => ({ ...sh, load: Math.min(MAX - 20, sh.load + by) })), callout: null, newest: [] });
}

function staleCall(s: S): Step<S>[] {
  const target = s.shards[s.shards.length - 1]!.bits;
  const known = s.workers[1]!.known;
  const deepestKnown = [...known].filter((b) => target.startsWith(b)).sort((a, b) => b.length - a.length)[0] ?? "";
  const wrong = s.shards.find((sh) => sh.bits.startsWith(deepestKnown))?.bits ?? s.shards[0]!.bits;
  return [
    {
      phase: 2,
      note: `Worker B still thinks shard \`${deepestKnown || "∅"}\` is whole, and sends a key hashing to \`${target}…\` to ${"`"}${objectName(deepestKnown)}${"`"}. That object split since: it answers \`moved\`, naming the split.`,
      apply: (x) => ({ ...settle(x), newest: [], callout: "moved", packets: [{ d: callPath(1, wrong), tone: "ink" }, { d: pathOf(callPoints(1, wrong).reverse()), tone: "accent", delay: 1.1, label: "moved" }] }),
    },
    {
      phase: 2,
      note: `Worker B learns the split, keeps it in the isolate and the colo cache, and sends the key to \`${objectName(target)}\`. A stale map cost one extra hop.`,
      apply: (x) => ({ ...settle(x), newest: [], callout: "moved", workers: [x.workers[0]!, { ...x.workers[1]!, known: ancestors(x.shards.map((sh) => sh.bits)) }], packets: [{ d: callPath(1, target), tone: "ok" }] }),
    },
  ];
}

const initial = (): S => ({
  fresh: [],
  packets: [],
  shards: [{ bits: "", load: 140 }],
  workers: [
    { name: "WORKER A", known: [] },
    { name: "WORKER B", known: [] },
  ],
  callout: null,
  splitting: [],
  newest: [],
});

export const sharded = defineFigure<S>({
  id: "sharded",
  label: "ShardedObject",
  margin: "ROUTE // SPLIT // FOLLOW",
  viewBox: [1100, 490],
  phases: ["One object", "Split by load", "Route and learn", "Where it stops"],
  initial,
  intro: "One logical object, `acct`, on one Durable Object. Workers call it by key; the key's hash decides which shard owns it.",
  guarantee: ["One object serves a key", "No acknowledged write lost or applied twice", "Splits are final"],
  script: [
    { phase: 0, note: "Calls arrive. Below `callsPerSecond` (400 by default) the shard stays whole: a sharded object starts as one object.", apply: (s) => load(80)(settle(s)) },
    { phase: 0, note: "The load stays above 400 calls a second for `windowSeconds` (5). The shard decides to split.", apply: (s) => load(300)(settle(s)) },
    {
      phase: 1,
      note: "It splits by the next bit. `0` stays in the same object, `acct#`; only `1` goes to a new one, `acct#1`, restored from one storage snapshot.",
      apply: (s) => splitAll(settle(s)),
      hold: 3400,
    },
    ...staleCall({ ...initial(), newest: [], shards: [{ bits: "0", load: 260 }, { bits: "1", load: 260 }], workers: [{ name: "WORKER A", known: [""] }, { name: "WORKER B", known: [] }] }),
    { phase: 1, note: "Both halves get busy in turn, and each splits on its own. No shard counts were chosen up front.", apply: (s) => load(240)(settle(s)) },
    { phase: 1, note: "`0` keeps `acct#` as `00`; `1` keeps `acct#1` as `10`. The new halves, `01` and `11`, are new objects.", apply: (s) => splitAll(settle(s)), hold: 3400 },
    {
      phase: 3,
      note: "One key takes a third of the calls. A key lives on one shard, so splitting cannot spread it: a key read far more than written is what **leased reads** are for.",
      apply: (s) => ({ ...settle(s), callout: "hot", newest: [], shards: s.shards.map((sh) => (sh.bits === "01" ? { ...sh, load: 560, hot: true } : sh)) }),
      hold: 3800,
    },
  ],
  actions: [
    { id: "load", label: "Send load", steps: () => [{ phase: 1, note: "More calls reach every shard. A shard above 400 calls a second for 5 s splits.", apply: (s) => load(220)(settle(s)) }, { phase: 1, note: "Each busy shard splits by its next bit; the half that stays keeps its object. (This drawing stops at four shards; `maxDepth` 12 allows 4,096.)", apply: (s) => splitAll(settle(s)) }] },
    { id: "stale", label: "Call from a stale Worker", steps: (s) => (s.shards.length > 1 ? staleCall(s) : [{ phase: 2, note: "Nothing has split yet, so every Worker's map is right. Send load first.", apply: settle }]) },
    { id: "hot", label: "One hot key", warn: true, steps: () => [{ phase: 3, note: "One key takes a third of the calls. Its shard cannot split a single key: the most popular key caps what one shard serves.", apply: (s) => ({ ...settle(s), callout: "hot", newest: [], shards: s.shards.map((sh, i) => (i === s.shards.length - 1 || sh.bits === "01" ? { ...sh, load: 560, hot: true } : sh)) }) }] },
  ],
  render,
});
