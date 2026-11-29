// FIG_005: an atomic call across shards (RFD0008). The primary, the smallest key's shard, prepares
// on the others, which hold their keys until the outcome; then it commits and they apply.
import { defineFigure, settle, type Base, type Packet } from "./engine.ts";
import { callout, defs, packets, pathOf, text, unit, wire } from "./svg.ts";

type Stage = "idle" | "call" | "prepared" | "decided" | "committed" | "restart";

interface Key {
  readonly key: string;
  readonly value: number;
  readonly staged?: number;
  readonly holder?: number;
}

interface S extends Base {
  readonly stage: Stage;
  readonly keys: readonly Key[];
  readonly waiting: boolean;
  readonly answer: { readonly text: string; readonly tone: "ok" | "warn" } | null;
  readonly contender: boolean;
}

const SHARDS = [
  { bits: "00", key: "a", x: 330, y: 150, primary: true },
  { bits: "01", key: "m", x: 760, y: 70 },
  { bits: "11", key: "x", x: 760, y: 270 },
];
const SW = 300;
const SH = 150;
const WK = { x: 30, y: 165, w: 210, h: 110 };
const OTHER = { x: 30, y: 330, w: 210, h: 90 };

function shardUnit(i: number, s: S): string {
  const sh = SHARDS[i]!;
  const k = s.keys[i]!;
  const held = k.holder !== undefined;
  const body = [
    text(sh.x + 12, sh.y + 38, `KEY "${k.key}"`, "d-meta"),
    text(sh.x + 12, sh.y + 60, `value ${k.value}`, "d-value"),
    k.staged !== undefined ? text(sh.x + 120, sh.y + 60, `staged → ${k.staged}`, "d-warn-text") : "",
    held ? `<rect x="${sh.x + 12}" y="${sh.y + 74}" width="${SW - 24}" height="22" class="d-box d-box-held"/>${text(sh.x + 20, sh.y + 89, `HELD BY CALL #${k.holder} · until the outcome`, "d-value")}` : text(sh.x + 12, sh.y + 89, "no hold", "d-meta"),
    sh.primary ? text(sh.x + 12, sh.y + 120, `OUTCOME: ${s.stage === "decided" || s.stage === "committed" ? "COMMIT (stored)" : s.stage === "restart" ? "lost with the restart" : s.stage === "idle" ? "—" : "pending"}`, s.stage === "decided" || s.stage === "committed" ? "d-ok-text" : "d-meta") : text(sh.x + 12, sh.y + 120, held ? "writes wait · reads see before" : "writes and reads go through", held ? "d-warn-text" : "d-meta"),
    sh.primary ? text(sh.x + 12, sh.y + 136, "the smallest key's shard coordinates", "d-meta") : "",
  ].join("");
  return unit(sh.x, sh.y, SW, SH, body, { title: `${sh.primary ? "PRIMARY · " : ""}SHARD ${sh.bits}`, tone: held ? "held" : s.stage === "committed" ? "ok" : "ink", bolts: true });
}

const P = SHARDS[0]!;
const callPath = pathOf([[WK.x + WK.w, WK.y + 50], [P.x, WK.y + 50]]);
const backPath = pathOf([[P.x, WK.y + 50], [WK.x + WK.w, WK.y + 50]]);
const toOther = (i: number) => pathOf([[P.x + SW, P.y + 40 + (i - 1) * 60], [700, P.y + 40 + (i - 1) * 60], [700, SHARDS[i]!.y + 75], [SHARDS[i]!.x, SHARDS[i]!.y + 75]]);
const fromOther = (i: number) => pathOf([[SHARDS[i]!.x, SHARDS[i]!.y + 75], [700, SHARDS[i]!.y + 75], [700, P.y + 40 + (i - 1) * 60], [P.x + SW, P.y + 40 + (i - 1) * 60]]);
const otherToM = pathOf([[OTHER.x + OTHER.w, OTHER.y + 45], [720, OTHER.y + 45], [720, SHARDS[1]!.y + 120], [SHARDS[1]!.x, SHARDS[1]!.y + 120]]);

function render(s: S): string {
  const worker = unit(WK.x, WK.y, WK.w, WK.h, `${text(WK.x + 10, WK.y + 38, "client.atomically(", "d-value")}${text(WK.x + 10, WK.y + 54, '  ["a", "m", "x"],', "d-value")}${text(WK.x + 10, WK.y + 70, '  "put", [70, 50, 1])', "d-value")}${text(WK.x + 10, WK.y + 96, "call #41 · one call to the primary", "d-meta")}`, { title: "WORKER", tone: "ghost" });
  const other = unit(OTHER.x, OTHER.y, OTHER.w, OTHER.h, `${text(OTHER.x + 10, OTHER.y + 38, s.contender ? "call #42 on m: younger" : 'put("m", …)', "d-value")}${text(OTHER.x + 10, OTHER.y + 58, s.contender ? "gives way, is made again" : s.waiting ? "waiting on the hold" : "a plain write", s.waiting || s.contender ? "d-warn-text" : "d-meta")}${text(OTHER.x + 10, OTHER.y + 76, "never a ring of waits", "d-meta")}`, { title: "ANOTHER WORKER", tone: s.waiting || s.contender ? "accent" : "ghost" });
  const wires = [
    wire([[WK.x + WK.w, WK.y + 50], [P.x, WK.y + 50]], { cls: "d-tree", arrow: true }),
    wire([[P.x + SW, P.y + 40], [700, P.y + 40], [700, SHARDS[1]!.y + 75], [SHARDS[1]!.x, SHARDS[1]!.y + 75]], { cls: "d-tree", arrow: true }),
    wire([[P.x + SW, P.y + 100], [700, P.y + 100], [700, SHARDS[2]!.y + 75], [SHARDS[2]!.x, SHARDS[2]!.y + 75]], { cls: "d-tree", arrow: true }),
    wire([[OTHER.x + OTHER.w, OTHER.y + 45], [720, OTHER.y + 45], [720, SHARDS[1]!.y + 120], [SHARDS[1]!.x, SHARDS[1]!.y + 120]], { cls: "d-tree", arrow: true, dashed: true }),
  ].join("");
  const labels = `${text(P.x - 10, WK.y + 42, "CALL", "d-meta", "end")}${text(706, P.y + 30, "PREPARE · COMMIT", "d-meta")}`;
  const answer = s.answer ? `<g class="is-new">${unit(330, 340, 300, 52, text(342, 376, s.answer.text, s.answer.tone === "ok" ? "d-ok-text" : "d-warn-text"), { title: "ANSWER", tone: s.answer.tone === "ok" ? "ok" : "accent" })}</g>` : "";
  const note =
    s.stage === "prepared" && !s.contender ? callout(1070, 40, "HOLDS WRITTEN TO STORAGE", "a restarted shard still holds", [SHARDS[1]!.x + 200, SHARDS[1]!.y], { anchor: "end", accent: true })
    : s.stage === "restart" ? callout(1070, 40, "HOLDS END AT THEIR DEADLINE", "5 s, with the primary's outcome", [SHARDS[1]!.x + 200, SHARDS[1]!.y], { anchor: "end", accent: true })
    : "";
  return `${defs()}${wires}${labels}${worker}${other}${SHARDS.map((_, i) => shardUnit(i, s)).join("")}${answer}${note}${packets(s)}`;
}

const initial = (): S => ({
  fresh: [],
  packets: [],
  stage: "idle",
  keys: [{ key: "a", value: 100 }, { key: "m", value: 20 }, { key: "x", value: 0 }],
  waiting: false,
  answer: null,
  contender: false,
});

const prepare = (s: S): S => ({
  ...settle(s),
  stage: "prepared",
  keys: [{ ...s.keys[0]!, staged: s.keys[0]!.value === 70 ? 40 : 70, holder: 41 }, { ...s.keys[1]!, staged: s.keys[1]!.value === 50 ? 80 : 50, holder: 41 }, { ...s.keys[2]!, staged: s.keys[2]!.value + 1, holder: 41 }],
  packets: [{ d: toOther(1) }, { d: toOther(2), delay: 0.1 }, { d: fromOther(1), tone: "ok", delay: 1.2, label: "staged" }, { d: fromOther(2), tone: "ok", delay: 1.3 }],
});

const commit = (s: S): S => ({
  ...settle(s),
  stage: "committed",
  waiting: false,
  keys: s.keys.map((k) => ({ key: k.key, value: k.staged ?? k.value })),
  answer: { text: "{ committed: true, results }", tone: "ok" },
  packets: [{ d: toOther(1), tone: "ok" }, { d: toOther(2), tone: "ok", delay: 0.1 }, { d: backPath, tone: "ok", delay: 1 }, ...(s.waiting ? [{ d: otherToM, delay: 1.3 } as Packet] : [])],
});

export const atomic = defineFigure<S>({
  id: "atomic",
  label: "Atomic calls across shards",
  margin: "PREPARE // HOLD // COMMIT",
  viewBox: [1100, 440],
  phases: ["Call", "Prepare and hold", "Writes wait", "Decide", "Commit", "Contention"],
  initial,
  intro: "Three keys on three shards must change together: `put` 70 to `a`, 50 to `m` and 1 to `x`. A plain call would write each shard in its own transaction, with no promise across them.",
  guarantee: ["Every share applies, or none does", "Calls never wait on each other in a ring", "An unanswered caller learns the outcome if the primary still has it"],
  script: [
    { phase: 0, note: "`atomically` sends one call to the primary: the shard of the smallest key, `a`.", apply: (s) => ({ ...settle(s), stage: "call", packets: [{ d: callPath }] }) },
    { phase: 1, note: "The primary prepares on the others. Each runs the method's `check` in a transaction that holds its keys, stores the hold, and answers `staged`.", apply: prepare, hold: 3400 },
    { phase: 2, note: "A plain write to `m` arrives while it is held: it waits. A read of `m` would see 20, the value from before.", apply: (s) => ({ ...settle(s), waiting: true, packets: [{ d: otherToM, tone: "accent" }] }) },
    { phase: 3, note: "Every share staged: the primary decides to commit and stores the outcome.", apply: (s) => ({ ...settle(s), stage: "decided" }) },
    { phase: 4, note: "Each shard applies its share in the transaction that releases its hold. The caller gets `{ committed: true, results }`, and the waiting write goes ahead.", apply: commit, hold: 3400 },
    { phase: 5, note: "Two calls meet on the same keys. The younger one gives way and is made again, so calls never wait on each other in a ring. On a few hot keys this barely works: keep keys that change together in one shard with `routeOf`.", apply: (s) => ({ ...prepare({ ...s, keys: s.keys.map((k) => ({ key: k.key, value: k.value })) }), contender: true, answer: null, packets: [{ d: otherToM, tone: "accent" }, { d: pathOf([[SHARDS[1]!.x, SHARDS[1]!.y + 120], [720, SHARDS[1]!.y + 120], [720, OTHER.y + 45], [OTHER.x + OTHER.w, OTHER.y + 45]]), tone: "accent", delay: 1.1, label: "give way" }] }), hold: 3800 },
  ],
  actions: [
    { id: "call", label: "Atomic call", steps: () => [{ phase: 0, note: "One call to the primary.", apply: (s) => ({ ...initial(), keys: s.keys.map((k) => ({ key: k.key, value: k.value })), stage: "call", packets: [{ d: callPath }] }) }, { phase: 1, note: "Prepare: the others hold their keys and stage their share.", apply: prepare }, { phase: 3, note: "Decide: commit, stored.", apply: (s) => ({ ...settle(s), stage: "decided" }) }, { phase: 4, note: "Commit: every share applies; the holds are released.", apply: commit }] },
    { id: "write", label: "Write a held key", steps: (s) => (s.keys[1]!.holder !== undefined ? [{ phase: 2, note: "The write waits for the outcome; reads see the value from before.", apply: (x) => ({ ...settle(x), waiting: true, packets: [{ d: otherToM, tone: "accent" }] }) }] : [{ phase: 2, note: "Nothing holds `m` now: the write goes through at once.", apply: (x) => ({ ...settle(x), packets: [{ d: otherToM, tone: "ok" }] }) }]) },
    { id: "restart", label: "The primary restarts", warn: true, steps: () => [{ phase: 1, note: "Prepared, and then the primary restarts mid-call.", apply: prepare }, { phase: 3, note: "Its holds end at their deadline, 5 s, with its outcome. A caller whose answer is lost gets `committed` if the primary still has the outcome, else the error.", apply: (s) => ({ ...settle(s), stage: "restart", answer: { text: "holds end at the deadline (5 s)", tone: "warn" } }), hold: 3600 }, { phase: 3, note: "At the deadline each held shard asks the primary for the outcome. None was decided, so the primary records `abort`: no share applies, and the holds are gone.", apply: (s) => ({ ...settle(s), stage: "idle", keys: s.keys.map((k) => ({ key: k.key, value: k.value })), answer: { text: "{ committed: false } · no share applied", tone: "warn" } }) }] },
  ],
  render,
});
