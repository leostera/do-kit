// FIG_006: leased reads of one hot key. The source lends the key to relays for a second at a time;
// relays give isolates sub-leases inside theirs; a write commits at once and is acknowledged once
// the leases on its key are over or given back.
import { defineFigure, settle, type Base, type Packet } from "./engine.ts";
import { callout, defs, gauge, packets, pathOf, text, unit, wire } from "./svg.ts";

type Mode = "cold" | "hot" | "leased" | "held" | "returned" | "written";

interface S extends Base {
  readonly mode: Mode;
  readonly value: number;
  /** A committed write not acknowledged yet. */
  readonly pending: number | null;
  /** Lease time left per relay, 0..1 s; null for a relay that gave it back or was never given one. */
  readonly relays: readonly (number | null)[];
  readonly lost: boolean;
}

const SRC = { x: 230, y: 150, w: 230, h: 170 };
const WR = { x: 30, y: 60, w: 170, h: 70 };
const RELAY = (i: number) => ({ x: 560, y: 50 + i * 130, w: 200, h: 104 });
const ISO = (i: number) => ({ x: 860, y: 40 + i * 66, w: 200, h: 54 });

function render(s: S): string {
  const relaysOn = s.mode !== "cold" && s.mode !== "hot" && s.mode !== "written";
  const srcBody = [
    text(SRC.x + 12, SRC.y + 38, 'KEY "refs/heads/main"', "d-meta"),
    text(SRC.x + 12, SRC.y + 58, `value v${s.value}`, "d-value"),
    s.pending !== null ? text(SRC.x + 110, SRC.y + 58, `v${s.pending} committed`, "d-warn-text") : "",
    text(SRC.x + 12, SRC.y + 82, s.pending !== null ? "WRITE HELD: holdUntil(changes)" : "NO WRITE HELD", s.pending !== null ? "d-warn-text" : "d-meta"),
    text(SRC.x + 12, SRC.y + 100, s.pending !== null ? "reads see the value from before" : relaysOn ? "leases: 1 s, renewed early" : s.mode === "written" ? "written in the last 10 s: not relayed" : "direct reads counted by RelayPlan", "d-meta"),
    text(SRC.x + 12, SRC.y + 124, "SOURCE READS/S", "d-meta"),
    text(SRC.x + SRC.w - 12, SRC.y + 124, relaysOn ? "≈ 1 per relay" : "every read", relaysOn ? "d-ok-text" : "d-warn-text", "end"),
    gauge(SRC.x + 12, SRC.y + 134, SRC.w - 24, relaysOn ? 8 : 92, 100),
    text(SRC.x + 12, SRC.y + 160, "ReadLeases · RelayPlan", "d-meta"),
  ].join("");
  const source = unit(SRC.x, SRC.y, SRC.w, SRC.h, srcBody, { title: "SOURCE · HOLDS THE KEY", tone: s.pending !== null ? "held" : "ink", bolts: true });

  const writer = unit(WR.x, WR.y, WR.w, WR.h, `${text(WR.x + 10, WR.y + 36, s.pending !== null ? `write v${s.pending}: waiting` : "writes, rarely", s.pending !== null ? "d-warn-text" : "d-value")}${text(WR.x + 10, WR.y + 54, "acknowledged ≤ 1 s later", "d-meta")}`, { title: "WRITER", tone: "ghost" });

  const relays = [0, 1, 2]
    .map((i) => {
      const b = RELAY(i);
      const left = s.relays[i];
      const has = relaysOn && left !== null && left !== undefined;
      const lostOne = s.lost && i === 2;
      const body = [
        text(b.x + 12, b.y + 36, has ? `lease on v${s.value}` : lostOne ? "unreachable" : s.mode === "returned" || s.mode === "held" ? "lease given back" : "no lease", has ? "d-value" : lostOne ? "d-warn-text" : "d-meta"),
        has ? gauge(b.x + 12, b.y + 46, b.w - 24, (left ?? 0) * 1000, 1000) : "",
        text(b.x + 12, b.y + 70, has ? `${Math.round((left ?? 0) * 1000)} ms left of 1,000` : "asks share one source read", "d-meta"),
        text(b.x + 12, b.y + 90, "RelayReads", "d-meta"),
      ].join("");
      return unit(b.x, b.y, b.w, b.h, body, { title: `RELAY ${i + 1}`, tone: lostOne ? "accent" : has ? "ink" : "ghost", dashed: !relaysOn, fresh: s.fresh.includes(`relay${i}`), bolts: true });
    })
    .join("");

  const isolates = [0, 1, 2, 3, 4, 5]
    .map((i) => {
      const b = ISO(i);
      const parent = Math.floor(i / 2);
      const has = relaysOn && s.relays[parent] !== null;
      const direct = s.mode === "written" || s.mode === "cold" || s.mode === "hot";
      return unit(b.x, b.y, b.w, b.h, `${text(b.x + 10, b.y + 33, has || s.mode === "written" ? `v${s.value} from memory` : "asks for a read", has || s.mode === "written" ? "d-value" : "d-meta")}${text(b.x + b.w - 10, b.y + 33, has || s.mode === "written" ? "1 ms" : "", "d-ok-text", "end")}${text(b.x + 10, b.y + 47, has ? "sub-lease inside relay's" : direct ? (s.mode === "written" ? "own lease from the source" : "reads the source") : "sub-lease ended", "d-meta")}`, { title: `ISOLATE ${i + 1}`, tone: has ? "ok" : "ghost" });
    })
    .join("");

  const wires = [
    wire([[WR.x + WR.w / 2, WR.y + WR.h], [WR.x + WR.w / 2, SRC.y + 40], [SRC.x, SRC.y + 40]], { cls: "d-tree", arrow: true }),
    ...[0, 1, 2].map((i) => wire([[SRC.x + SRC.w, SRC.y + 60 + i * 20], [510, SRC.y + 60 + i * 20], [510, RELAY(i).y + 52], [RELAY(i).x, RELAY(i).y + 52]], { cls: "d-tree", dashed: !relaysOn })),
    ...[0, 1, 2, 3, 4, 5].map((i) => wire([[RELAY(Math.floor(i / 2)).x + 200, RELAY(Math.floor(i / 2)).y + 52], [810, RELAY(Math.floor(i / 2)).y + 52], [810, ISO(i).y + 27], [ISO(i).x, ISO(i).y + 27]], { cls: "d-tree", dashed: !relaysOn })),
    s.mode === "written" || s.mode === "cold" || s.mode === "hot" ? wire([[ISO(5).x, ISO(5).y + 40], [830, ISO(5).y + 40], [830, 440], [SRC.x + SRC.w / 2, 440], [SRC.x + SRC.w / 2, SRC.y + SRC.h]], { cls: "d-tree", arrow: true, dashed: true }) : "",
  ].join("");
  const labels = `${text(512, SRC.y + 46, "LEASES", "d-meta")}${text(812, 30, "SUB-LEASES", "d-meta")}${text(1080, 470, "readers in five regions →", "d-meta", "end")}`;
  const notes =
    s.mode === "held" ? callout(40, 400, "HELD UNTIL GIVEN BACK", "`toRevoke`: relays return their leases", [SRC.x + 60, SRC.y + SRC.h], { accent: true })
    : s.mode === "written" ? callout(40, 400, "RECENTLY WRITTEN", "WRITTEN_MS (10 s): not lent to relays", [SRC.x + 30, SRC.y + SRC.h], { accent: true })
    : s.lost ? callout(40, 400, "A RELAY IS GONE", "its lease runs out: ≤ 1 s, never stale", [RELAY(2).x, RELAY(2).y + 60], { accent: true })
    : "";
  return `${defs()}${wires}${labels}${writer}${source}${relays}${isolates}${notes}${packets(s)}`;
}

const toRelay = (i: number, back = false, delay = 0, tone: Packet["tone"] = "ink", label?: string): Packet => {
  const pts: [number, number][] = [[SRC.x + SRC.w, SRC.y + 60 + i * 20], [510, SRC.y + 60 + i * 20], [510, RELAY(i).y + 52], [RELAY(i).x, RELAY(i).y + 52]];
  return { d: pathOf(back ? pts.reverse() : pts), delay, ...(tone ? { tone } : {}), ...(label ? { label } : {}) };
};
const readerHits = (delay = 0): Packet[] => [0, 1, 2, 3, 4, 5].map((i) => ({ d: pathOf([[1095, ISO(i).y + 27], [ISO(i).x + ISO(i).w, ISO(i).y + 27]]), tone: "ok" as const, delay: delay + i * 0.12 }));
const direct = (): Packet[] => [0, 1, 2].map((i) => ({ d: pathOf([[ISO(5).x, ISO(5).y + 40], [830, ISO(5).y + 40], [830, 440], [SRC.x + SRC.w / 2, 440], [SRC.x + SRC.w / 2, SRC.y + SRC.h]]), tone: "accent" as const, delay: i * 0.25 }));

const initial = (): S => ({ fresh: [], packets: [], mode: "cold", value: 7, pending: null, relays: [null, null, null], lost: false });

const lease = (s: S): S => ({ ...settle(s), mode: "leased", lost: false, relays: [1, 1, 1], fresh: ["relay0", "relay1", "relay2"], packets: [0, 1, 2].map((i) => toRelay(i, false, i * 0.15, "ok", i === 0 ? "lease 1 s" : undefined)) });

const write = (s: S): S => ({ ...settle(s), mode: "held", pending: s.value + 1, relays: s.relays.map((r) => (r === null ? null : 0.62)), packets: [{ d: pathOf([[WR.x + WR.w / 2, WR.y + WR.h], [WR.x + WR.w / 2, SRC.y + 40], [SRC.x, SRC.y + 40]]) }, ...[0, 1, 2].map((i) => toRelay(i, false, 0.9 + i * 0.1, "accent", i === 0 ? "give back" : undefined))] });

const returned = (s: S): S => ({ ...settle(s), mode: "returned", relays: s.lost ? [null, null, 0.2] : [null, null, null], packets: [0, 1, 2].filter((i) => !(s.lost && i === 2)).map((i) => toRelay(i, true, i * 0.12, "ok", i === 0 ? "returned" : undefined)) });

const acknowledge = (s: S): S => ({ ...settle(s), mode: "written", value: s.pending ?? s.value, pending: null, lost: false, relays: [null, null, null], packets: [{ d: pathOf([[SRC.x, SRC.y + 40], [WR.x + WR.w / 2, SRC.y + 40], [WR.x + WR.w / 2, WR.y + WR.h]]), tone: "ok", label: "ack" }, ...direct()] });

export const leased = defineFigure<S>({
  id: "leased",
  label: "Leased reads",
  margin: "LEASE // SUB-LEASE // HOLD",
  viewBox: [1100, 480],
  phases: ["Hot", "Lease to relays", "Sub-leases", "A write", "Given back", "Recently written"],
  initial,
  intro: "One key everyone reads: a ref, a flag, a config. Splitting can't spread one key, so every read lands on the object that holds it, the **source**.",
  guarantee: ["Never stale: a read sees every write acknowledged before it", "Reads never go back", "The source sees about one read per holder a second"],
  script: [
    { phase: 0, note: "Readers read the source directly. `RelayPlan` counts them: past `HOT_READS` (100) direct reads a second, the key is hot.", apply: (s) => ({ ...settle(s), mode: "hot", packets: direct() }) },
    { phase: 1, note: "The source leases the key to relays for 1 s at a time, ending 150 ms late by its own clock while the holder ends 150 ms early by its own: only clock rates must agree.", apply: lease, hold: 3400 },
    { phase: 2, note: "Each relay gives isolates sub-leases inside its own. A read is a lookup in the isolate's memory, about 1 ms, for as long as the sub-lease lasts.", apply: (s) => ({ ...settle(s), relays: [0.8, 0.85, 0.9], packets: readerHits() }) },
    { phase: 2, note: "Relays renew 600 ms early. The source answers each relay about once a second, whatever the read rate.", apply: (s) => ({ ...settle(s), relays: [1, 1, 1], packets: [...[0, 1, 2].map((i) => toRelay(i, false, i * 0.1, "ok")), ...readerHits(0.3)] }) },
    { phase: 3, note: "A write commits at once, in a transaction that calls `holdUntil`. Until its leases are over, reads see the value from before, and the source asks the relays to give them back.", apply: write, hold: 3600 },
    { phase: 4, note: "The relays give their leases back; their isolates' sub-leases end inside them. Now the write is acknowledged, and reads see v8.", apply: returned },
    { phase: 5, note: "A key written in the last `WRITTEN_MS` (10 s) isn't lent to relays, so a lease never holds the next write. Isolates read the source directly and cache under leases of their own.", apply: acknowledge, hold: 3800 },
  ],
  actions: [
    { id: "lease", label: "Lend the key out", steps: () => [{ phase: 1, note: "The source leases the key to its relays, 1 s at a time.", apply: lease }, { phase: 2, note: "Isolates read from memory under their sub-leases.", apply: (s) => ({ ...settle(s), packets: readerHits() }) }] },
    { id: "write", label: "Write the key", steps: (s) => (s.mode === "leased" || s.mode === "returned" ? [{ phase: 3, note: "Committed, held: reads see the value from before until the leases are over or given back.", apply: write }, { phase: 4, note: "Given back: the write is acknowledged.", apply: returned }, { phase: 5, note: "Recently written: readers go to the source for 10 s.", apply: acknowledge }] : [{ phase: 5, note: "No relay holds a lease, so the write is acknowledged at once; isolates' own leases are given back first.", apply: (x) => acknowledge({ ...x, pending: x.value + 1 }) }]) },
    { id: "lost", label: "A relay is lost", warn: true, steps: () => [{ phase: 1, note: "Every relay holds a lease.", apply: lease }, { phase: 3, note: "A write arrives; relay 3 doesn't answer the request to give its lease back.", apply: (s) => ({ ...write(s), lost: true }) }, { phase: 4, note: "Two leases come back. Relay 3's runs out on its own, at most a second after it was granted, and only then is the write acknowledged. Slower, never stale.", apply: returned, hold: 3600 }, { phase: 5, note: "Acknowledged.", apply: acknowledge }] },
  ],
  render,
});
