// FIG_002: one split, step by step (RFD0001 "Splitting"): warm, hold, copy, claim, commit,
// activate, clean up. Only writes to the half that moves wait.
import { defineFigure, settle, type Base, type Packet, type Step } from "./engine.ts";
import { callout, cells, defs, pathOf, text, unit, wire } from "./svg.ts";

type Phase = "idle" | "warm" | "hold" | "copy" | "claim" | "commit" | "activate" | "cleanup" | "done" | "abandoned";

interface S extends Base {
  readonly phase: Phase;
  /** Writes to the moving half waiting in the original. */
  readonly held: number;
  readonly epoch: number;
}

const ORIG = { x: 40, y: 64, w: 440, h: 320 };
const NEW = { x: 620, y: 64, w: 440, h: 320 };
const RAIL_Y = 160;
const CELL = 22;
const GAP = 3;

const copied = (p: Phase) => ["copy", "claim", "commit", "activate", "cleanup", "done"].includes(p);
const committed = (p: Phase) => ["commit", "activate", "cleanup", "done"].includes(p);
const serving = (p: Phase) => ["activate", "cleanup", "done"].includes(p);
const holding = (p: Phase) => ["hold", "copy", "claim"].includes(p);

function rail(x: number, s: S, side: "orig" | "new"): string {
  const items = Array.from({ length: 16 }, (_, i) => {
    const moving = i >= 8;
    const key = `k${i.toString(16)}`;
    if (side === "orig") {
      if (moving && committed(s.phase)) return { text: s.phase === "done" || s.phase === "cleanup" ? (s.phase === "done" ? "" : "×") : key, tone: "ghost" as const };
      return { text: key, tone: moving && holding(s.phase) ? ("held" as const) : ("ink" as const) };
    }
    if (!copied(s.phase)) return { text: "", tone: "ghost" as const };
    if (!moving) return { text: s.phase === "done" ? "" : s.phase === "cleanup" ? "×" : key, tone: "ghost" as const };
    return { text: key, tone: serving(s.phase) ? ("accent" as const) : ("ink" as const) };
  });
  return cells(x + 15, RAIL_Y, CELL, 30, items, GAP);
}

function halves(x: number, left: string, right: string): string {
  const mid = x + 15 + 8 * (CELL + GAP) - GAP / 2;
  return `${wire([[x + 15, RAIL_Y + 40], [mid - 4, RAIL_Y + 40]], { cls: "d-tree" })}${wire([[mid + 4, RAIL_Y + 40], [x + 15 + 16 * (CELL + GAP) - GAP, RAIL_Y + 40]], { cls: "d-tree" })}${text(x + 15, RAIL_Y + 54, left, "d-meta")}${text(mid + 6, RAIL_Y + 54, right, "d-meta")}`;
}

function render(s: S): string {
  const origBits = committed(s.phase) ? "010" : "01";
  const orig = unit(
    ORIG.x,
    ORIG.y,
    ORIG.w,
    ORIG.h,
    [
      text(ORIG.x + 15, ORIG.y + 40, "OBJECT acct#01", "d-value"),
      text(ORIG.x + 15, ORIG.y + 58, committed(s.phase) ? `now shard 010 · owns hashes 010…` : `shard 01 · owns hashes 01…`, "d-meta"),
      text(ORIG.x + 15, RAIL_Y - 10, "ROWS, IN HASH ORDER", "d-meta"),
      rail(ORIG.x, s, "orig"),
      halves(ORIG.x, "010… STAYS HERE", committed(s.phase) ? (s.phase === "done" ? "011… DELETED" : "011… GIVEN AWAY") : "011… MOVES"),
      unit(ORIG.x + 15, 262, 200, 96, [text(ORIG.x + 25, 296, "WRITES TO 010…", "d-meta"), text(ORIG.x + 25, 314, "go on, always", "d-ok-text"), text(ORIG.x + 25, 336, "READS: go on", "d-meta")].join(""), { title: "STAYING HALF", tone: "ghost" }),
      unit(ORIG.x + 225, 262, 200, 96, [text(ORIG.x + 235, 296, `HELD WRITES: ${s.held}`, holding(s.phase) && s.held ? "d-warn-text" : "d-meta"), cells(ORIG.x + 235, 304, 18, 14, Array.from({ length: Math.min(s.held, 8) }, () => ({ text: "w", tone: "held" as const })), 3), text(ORIG.x + 235, 340, holding(s.phase) ? "wait up to holdWaitMs (2 s)" : committed(s.phase) ? "released: answer moved" : "none held", "d-meta")].join(""), { title: "MOVING HALF", tone: holding(s.phase) ? "held" : "ghost" }),
    ].join(""),
    { title: `ORIGINAL · SHARD ${origBits}`, tone: s.phase === "abandoned" ? "ink" : "ink", bolts: true },
  );

  const exists = s.phase !== "idle";
  const newBody = exists
    ? [
        text(NEW.x + 15, NEW.y + 40, "OBJECT acct#011", "d-value"),
        text(NEW.x + 15, NEW.y + 58, serving(s.phase) ? "serving · owns hashes 011…" : copied(s.phase) ? `copy of epoch ${s.epoch} · not serving yet` : s.phase === "abandoned" ? "copy deleted: never activated" : "warmed: one call, holds nothing", "d-meta"),
        text(NEW.x + 15, RAIL_Y - 10, copied(s.phase) ? "RESTORED FROM ONE SNAPSHOT" : "EMPTY", "d-meta"),
        rail(NEW.x, s, "new"),
        copied(s.phase) ? halves(NEW.x, s.phase === "done" ? "010… DELETED" : "010… NOT ITS OWN", "011… ITS HALF") : "",
        unit(NEW.x + 15, 262, 410, 96, [text(NEW.x + 25, 296, "STATE", "d-meta"), text(NEW.x + 25, 316, serving(s.phase) ? "ACTIVE: SERVES 011…" : committed(s.phase) ? "MARKED TO ACTIVATE" : copied(s.phase) ? (s.phase === "claim" ? `CLAIMED BY EPOCH ${s.epoch}` : "COPY, UNCLAIMED") : s.phase === "abandoned" ? "DELETED" : "WARM", serving(s.phase) ? "d-ok-text" : "d-value"), text(NEW.x + 25, 340, "refuses a copy whose epoch is not newer than its own", "d-meta")].join(""), { title: "ACTIVATION", tone: serving(s.phase) ? "ok" : "ghost" }),
      ].join("")
    : text(NEW.x + NEW.w / 2, NEW.y + NEW.h / 2, "not made yet", "d-meta", "middle");
  const fresh = s.fresh.includes("new");
  const neu = unit(NEW.x, NEW.y, NEW.w, NEW.h, newBody, { title: "NEW OBJECT · SHARD 011", tone: exists && s.phase !== "abandoned" ? (serving(s.phase) ? "accent" : "ink") : "ghost", dashed: !exists || s.phase === "abandoned", fresh, bolts: true });

  const channel = wire([[ORIG.x + ORIG.w, RAIL_Y + 15], [NEW.x, RAIL_Y + 15]], { arrow: true, dashed: !copied(s.phase), cls: "d-tree" });
  const stepLabel = {
    idle: "",
    warm: "1 · shardedWarm()",
    hold: "2 · hold writes to 011…",
    copy: "3 · ctx.storage.snapshot() → shardedRestore()",
    claim: `4 · shardedClaim(epoch ${s.epoch})`,
    commit: "5 · commit: become 010",
    activate: "6 · shardedActivate()",
    cleanup: "7 · delete what each gave away",
    done: "split done",
    abandoned: "given up after splitTimeoutMs (60 s)",
  }[s.phase];
  const notes = [
    stepLabel ? `${text(ORIG.x, 30, "STEP", "d-meta")}${text(ORIG.x, 48, stepLabel, s.phase === "abandoned" ? "d-stage is-warn" : "d-stage")}` : "",
    text((ORIG.x + ORIG.w + NEW.x) / 2, RAIL_Y + 8, copied(s.phase) ? "COPY" : "", "d-meta", "middle"),
    s.phase === "commit" ? callout(1060, 30, "ONE TRANSACTION", "own 010 · record 011 for cleanup · mark sibling", [ORIG.x + ORIG.w - 30, ORIG.y], { anchor: "end", accent: true }) : "",
    s.phase === "copy" ? callout(1060, 30, "ONE SNAPSHOT", "made by the storage layer, not a row stream", [NEW.x + 40, NEW.y], { anchor: "end", accent: true }) : "",
  ].join("");

  const inputs = `${text(ORIG.x + 15, 430, "WORKERS →", "d-meta")}${wire([[ORIG.x + 110, 426], [ORIG.x + 110, ORIG.y + ORIG.h]], { arrow: true, cls: "d-tree" })}${wire([[ORIG.x + 330, 426], [ORIG.x + 330, ORIG.y + ORIG.h]], { arrow: true, cls: "d-tree" })}${wire([[NEW.x + 220, 426], [NEW.x + 220, NEW.y + NEW.h]], { arrow: true, cls: "d-tree", dashed: !serving(s.phase) })}${text(ORIG.x + 120, 444, "to 010…", "d-meta")}${text(ORIG.x + 340, 444, "to 011…", "d-meta")}${text(NEW.x + 230, 444, "to 011… once it serves", "d-meta")}`;
  return `${defs()}${channel}${orig}${neu}${inputs}${notes}${packetsOf(s)}`;
}

function packetsOf(s: S): string {
  return s.packets.map((p) => `<g class="d-pkt d-pkt-${p.tone ?? "ink"}" style="offset-path:path('${p.d}');animation-delay:${p.delay ?? 0}s"><circle r="4.5"/>${p.label ? `<text class="d-pkt-label" y="-8" text-anchor="middle">${p.label}</text>` : ""}</g>`).join("");
}

const toStay = (delay = 0): Packet => ({ d: pathOf([[ORIG.x + 110, 440], [ORIG.x + 110, 300]]), delay, tone: "ok" });
const toMovingHeld = (delay = 0): Packet => ({ d: pathOf([[ORIG.x + 330, 440], [ORIG.x + 330, 318]]), delay, tone: "ink" });
const toNew = (delay = 0): Packet => ({ d: pathOf([[NEW.x + 220, 440], [NEW.x + 220, 330]]), delay, tone: "ok" });
const snapshot: Packet = { d: pathOf([[ORIG.x + ORIG.w, RAIL_Y + 15], [NEW.x, RAIL_Y + 15]]), tone: "accent", label: "snapshot" };

const go = (phase: Phase, extra: Partial<S> = {}) => (s: S): S => ({ ...settle(s), phase, ...extra });

const initial = (): S => ({ fresh: [], packets: [], phase: "idle", held: 0, epoch: 7 });

function writeMoving(s: S): Step<S>[] {
  if (holding(s.phase)) return [{ phase: 1, note: "A write to `011…` arrives while the half is held. It waits in the original, at most `holdWaitMs` (2 s), then answers `notReady` and the client retries until the split ends.", apply: (x) => ({ ...settle(x), held: x.held + 1, packets: [toMovingHeld()] }) }];
  if (serving(s.phase) || s.phase === "commit") return [{ phase: 5, note: "The original no longer owns `011…`. A Worker that learned the split sends the write straight to `acct#011`; one that didn't gets `moved` first.", apply: (x) => ({ ...settle(x), packets: [toNew()] }) }];
  return [{ phase: 0, note: "No split is holding anything: a write to `011…` is applied by the original in its own transaction.", apply: (x) => ({ ...settle(x), packets: [{ ...toMovingHeld(), tone: "ok" }] }) }];
}

export const split = defineFigure<S>({
  id: "split",
  label: "Split protocol",
  margin: "SNAPSHOT // HALF MOVES",
  viewBox: [1100, 460],
  phases: ["Warm", "Hold", "Copy", "Claim", "Commit", "Activate", "Clean up"],
  initial,
  intro: "Shard `01` stayed busy and is about to split by its next bit. Its rows lie in hash order: `010…` will stay, `011…` will move to a new object.",
  guarantee: ["One object serves a key", "Only writes to the moving half wait", "A given-up split leaves nothing behind"],
  script: [
    { phase: 0, note: "**Warm.** The original calls the new object once, `acct#011`, before holding anything: a first call to an object can take seconds.", apply: (s) => ({ ...go("warm")(s), fresh: ["new"], packets: [toStay()] }) },
    { phase: 1, note: "**Hold.** Writes to `011…` now wait. Reads go on, and so do writes to `010…`.", apply: (s) => ({ ...go("hold", { held: 2 })(s), packets: [toStay(), toMovingHeld(0.3), toStay(0.7), toMovingHeld(1)] }) },
    { phase: 2, note: "**Copy.** `ctx.storage.snapshot()` makes a point-in-time copy of the whole database, and the new object restores from it: one copy, not a row stream.", apply: (s) => ({ ...go("copy", { held: 3 })(s), packets: [snapshot, toStay(0.5)] }), hold: 3400 },
    { phase: 3, note: "**Claim.** The new object answers that the copy is this attempt's, epoch 7. A late message of an older attempt can't replace it.", apply: go("claim") },
    { phase: 4, note: "**Commit.** In one transaction the original becomes `010`, records `011…` for cleanup and marks the sibling to activate. The held writes answer `moved`.", apply: (s) => ({ ...go("commit", { held: 0 })(s), packets: [{ d: pathOf([[ORIG.x + 330, 318], [ORIG.x + 330, 440]]), tone: "accent", label: "moved" }] }), hold: 3400 },
    { phase: 5, note: "**Activate.** The new object starts serving `011…`. Workers send the released writes there. The alarm retries activation until it takes.", apply: (s) => ({ ...go("activate")(s), packets: [toNew(), toNew(0.4), toStay(0.2)] }) },
    { phase: 6, note: "**Clean up.** Each side deletes the half it gave away, 250 rows an alarm, in the background. Those rows were invisible from the commit on.", apply: go("cleanup") },
    { phase: 6, note: "Done. One copy, no router left behind, and only the writes to `011…` waited, for about as long as the split took.", apply: go("done") },
  ],
  actions: [
    { id: "write-move", label: "Write to the moving half", steps: (s) => writeMoving(s) },
    { id: "write-stay", label: "Write to the staying half", steps: () => [{ phase: 1, note: "Writes to `010…` never wait for the split: that half is not being copied away.", apply: (x) => ({ ...settle(x), packets: [toStay(), toStay(0.4)] }) }] },
    {
      id: "abandon",
      label: "The split gives up",
      warn: true,
      steps: (s) =>
        holding(s.phase) || s.phase === "warm"
          ? [{ phase: 2, note: "The copy did not finish within `splitTimeoutMs` (60 s). The held writes go ahead on the original, the copy is never activated, and the new object is told to delete it.", apply: (x) => ({ ...settle(x), phase: "abandoned", held: 0, packets: [{ ...toMovingHeld(), tone: "ok" }] }) }]
          : [{ phase: 4, note: "Past the commit there is nothing to give up: the claim made the copy all there is of `011…`. Reset and try during the hold.", apply: settle }],
    },
  ],
  render,
});
