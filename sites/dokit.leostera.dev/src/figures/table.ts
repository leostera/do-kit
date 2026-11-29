// FIG_003: a ShardedTable. Conditional writes on a version per row, indexes kept in every shard,
// listings that walk the shards one a page with a cursor that survives splits, and commands that
// decide inside the row's shard.
import { defineFigure, settle, type Base, type Step } from "./engine.ts";
import { callout, defs, packets, pathOf, text, unit, wire } from "./svg.ts";

interface Row {
  readonly id: string;
  readonly v: number;
  readonly at: string;
}

interface Shard {
  readonly bits: string;
  readonly rows: readonly Row[];
}

interface S extends Base {
  readonly shards: readonly Shard[];
  /** The walk's order of shards (by bits), where it is, and the pages read. */
  readonly walk: { readonly order: readonly string[]; readonly at: number } | null;
  readonly answer: { readonly text: string; readonly tone: "ok" | "warn" } | null;
  readonly focus: string | null;
  readonly note: "split" | "command" | null;
  readonly newest: string | null;
}

const Y = 150;
const X0 = 250;
const SPAN = 820;
const H = 230;

function layout(s: S): { bits: string; x: number; w: number }[] {
  const gap = 14;
  const w = (SPAN - gap * (s.shards.length - 1)) / s.shards.length;
  return s.shards.map((sh, i) => ({ bits: sh.bits, x: X0 + i * (w + gap), w }));
}

function boxOf(s: S, bits: string): { x: number; w: number } {
  return layout(s).find((l) => l.bits === bits)!;
}

function render(s: S): string {
  const boxes = layout(s);
  const units = s.shards
    .map((sh, i) => {
      const { x, w } = boxes[i]!;
      const onPage = s.walk && s.walk.order[s.walk.at] === sh.bits;
      const rows = sh.rows
        .slice(0, 5)
        .map((r, j) => {
          const y = Y + 62 + j * 20;
          const hot = s.focus === r.id;
          return `<g class="${s.fresh.includes(r.id) ? "is-new" : ""}"><rect x="${x + 8}" y="${y - 13}" width="${w - 16}" height="18" class="d-box ${hot ? "d-box-accent" : onPage ? "d-box-ok" : "d-box-ghost"}"/>${text(x + 14, y, r.id, "d-value")}${text(x + w - 14, y, `v${r.v}`, hot ? "d-warn-text" : "d-meta", "end")}${w > 170 ? text(x + w - 52, y, r.at, "d-meta", "end") : ""}</g>`;
        })
        .join("");
      const body = `${text(x + 10, Y + 34, "ID", "d-meta")}${text(x + w - 14, Y + 34, "VERSION", "d-meta", "end")}${wire([[x + 8, Y + 41], [x + w - 8, Y + 41]], { cls: "d-tree" })}${rows}${text(x + 10, Y + H - 34, "INDEX byCreated", "d-meta")}${text(x + 10, Y + H - 18, sh.rows.map((r) => r.at).sort().reverse().slice(0, w > 170 ? 3 : 2).join(" › ") || "empty", "d-value")}`;
      return unit(x, Y, w, H, body, { id: sh.bits, title: `SHARD ${sh.bits}`, tone: onPage ? "ok" : s.newest === sh.bits ? "accent" : "ink", fresh: s.fresh.includes(sh.bits), bolts: true });
    })
    .join("");

  const client = unit(30, Y + 20, 180, 150, `${text(40, Y + 56, 'table(env.ORDERS,', "d-value")}${text(40, Y + 72, '  "shop-42", orders)', "d-value")}${text(40, Y + 100, "ROUTES BY THE KEY'S HASH", "d-meta")}${text(40, Y + 116, "a call reaches the shards", "d-meta")}${text(40, Y + 130, "its keys are on, or one", "d-meta")}${text(40, Y + 144, "a page", "d-meta")}`, { title: "WORKER", tone: "ghost" });
  const bus = wire([[210, Y + 95], [X0 - 8, Y + 95]], { cls: "d-tree", arrow: true });

  // The walk: the order it visits shards, and where the cursor is.
  const walk = s.walk
    ? `${text(X0, Y + H + 34, "WALK", "d-meta")}${s.walk.order
        .map((b, i) => {
          const bx = boxOf(s, b);
          const cx = bx.x + bx.w / 2;
          const done = i < s.walk!.at;
          const here = i === s.walk!.at;
          return `<g><circle cx="${cx}" cy="${Y + H + 30}" r="9" class="d-junction${here ? " is-here" : ""}"/>${text(cx, Y + H + 33.5, String(i + 1), "d-junction-text", "middle")}${text(cx, Y + H + 54, here ? "this page" : done ? "read" : "next", here ? "d-ok-text" : "d-meta", "middle")}</g>`;
        })
        .join("")}${text(X0 + SPAN, Y + H + 74, `cursor → { shard: "${s.walk.order[s.walk.at]}", after: … }  ·  every row that existed when the walk began is listed once`, "d-meta", "end")}`
    : `${text(X0, Y + H + 34, "LISTINGS walk the shards one a page, starting from a random shard", "d-meta")}`;

  const answer = s.answer ? `<g class="is-new">${unit(X0, 62, 500, 46, text(X0 + 12, 96, s.answer.text, s.answer.tone === "ok" ? "d-ok-text" : "d-warn-text"), { title: "ANSWER", tone: s.answer.tone === "ok" ? "ok" : "accent" })}</g>` : "";
  const notes = {
    split: callout(1070, 40, "SPLIT MID-WALK", "the cursor names hashes, not objects", [boxOf(s, s.newest ?? s.shards[0]!.bits).x + 30, Y - 4], { anchor: "end", accent: true }),
    command: callout(1070, 40, "ONE CALL, ONE TRANSACTION", "read · decide · write · answer, in the shard", s.focus ? [boxOf(s, s.shards.find((sh) => sh.rows.some((r) => r.id === s.focus))!.bits).x + 60, Y - 4] : undefined, { anchor: "end", accent: true }),
  };
  return `${defs()}${bus}${client}${units}${walk}${answer}${s.note ? notes[s.note] : ""}${packets(s)}`;
}

function shardOf(s: S, id: string): string {
  // A stand-in for the key's hash: the drawing's ids are placed so the routes are stable.
  const h = [...id].reduce((a, c) => (a * 31 + c.charCodeAt(0)) >>> 0, 7);
  const bits = h.toString(2).padStart(32, "0");
  return s.shards.find((sh) => bits.startsWith(sh.bits))?.bits ?? s.shards[0]!.bits;
}

function callTo(s: S, bits: string, back = false): string {
  const { x, w } = boxOf(s, bits);
  const pts: [number, number][] = [[210, Y + 95], [X0 - 20, Y + 95], [X0 - 20, Y - 18], [x + w / 2, Y - 18], [x + w / 2, Y]];
  return pathOf(back ? pts.reverse() : pts);
}

function put(s: S, id: string, at: string): S {
  const bits = shardOf(s, id);
  const shards = s.shards.map((sh) => (sh.bits === bits ? { ...sh, rows: [{ id, v: 1, at }, ...sh.rows] } : sh));
  return { ...settle(s), newest: null, shards, fresh: [id], focus: null, note: null, answer: { text: `{ ok: true, version: 1 }  ·  ${id} → shard ${bits}`, tone: "ok" }, packets: [{ d: callTo(s, bits) }, { d: callTo(s, bits, true), tone: "ok", delay: 1 }] };
}

function stalePut(s: S, id: string): S {
  const bits = shardOf(s, id);
  const row = s.shards.flatMap((sh) => sh.rows).find((r) => r.id === id);
  return { ...settle(s), newest: null, focus: id, note: null, answer: { text: `{ ok: false, version: ${row?.v ?? 1} }  ·  ifVersion: 0, but ${id} exists: nothing written`, tone: "warn" }, packets: [{ d: callTo(s, bits) }, { d: callTo(s, bits, true), tone: "accent", delay: 1 }] };
}

function page(s: S): S {
  const order = s.walk?.order ?? rotate(s.shards.map((sh) => sh.bits), 2);
  const at = s.walk ? Math.min(s.walk.at + 1, order.length - 1) : 0;
  const bits = order[at]!;
  const rows = s.shards.find((sh) => sh.bits === bits)!.rows.length;
  return { ...settle(s), newest: null, walk: { order, at }, note: null, focus: null, answer: { text: `page ${at + 1}: ${rows} rows of shard ${bits}, newest first · one call`, tone: "ok" }, packets: [{ d: callTo(s, bits) }, { d: callTo(s, bits, true), tone: "ok", delay: 1 }] };
}

function rotate<T>(xs: readonly T[], by: number): T[] {
  return [...xs.slice(by), ...xs.slice(0, by)];
}

function splitShard(s: S, bits: string): S {
  const i = s.shards.findIndex((sh) => sh.bits === bits);
  const old = s.shards[i]!;
  const a: Shard = { bits: bits + "0", rows: old.rows.filter((_, j) => j % 2 === 0) };
  const b: Shard = { bits: bits + "1", rows: old.rows.filter((_, j) => j % 2 === 1) };
  const shards = [...s.shards.slice(0, i), a, b, ...s.shards.slice(i + 1)];
  // A cursor names a range of hashes: the walk visits both halves of a shard it has not read.
  const order = s.walk ? s.walk.order.flatMap((o) => (o === bits ? [a.bits, b.bits] : [o])) : null;
  return { ...settle(s), shards, fresh: [b.bits], newest: b.bits, note: "split", answer: null, walk: order && s.walk ? { order, at: s.walk.at } : s.walk };
}

function command(s: S, id: string): S {
  const bits = shardOf(s, id);
  const shards = s.shards.map((sh) => ({ ...sh, rows: sh.rows.map((r) => (r.id === id ? { ...r, v: r.v + 128 } : r)) }));
  const burst = Array.from({ length: 6 }, (_, i) => ({ d: callTo(s, bits), delay: i * 0.15 }));
  return { ...settle(s), newest: null, shards, focus: id, note: "command", answer: { text: `apply("${id}", "ensure", args) ×128 in flight: every one commits, no retries`, tone: "ok" }, packets: burst };
}

const initial = (): S => ({
  fresh: [],
  packets: [],
  shards: [
    { bits: "00", rows: [{ id: "o_0993", v: 3, at: "09:12" }, { id: "o_0871", v: 1, at: "08:40" }] },
    { bits: "01", rows: [{ id: "o_0998", v: 2, at: "09:20" }, { id: "o_0902", v: 1, at: "08:51" }, { id: "o_0855", v: 4, at: "08:31" }] },
    { bits: "10", rows: [{ id: "o_0990", v: 1, at: "09:09" }, { id: "o_0874", v: 2, at: "08:44" }] },
    { bits: "11", rows: [{ id: "o_0995", v: 1, at: "09:15" }, { id: "o_0910", v: 6, at: "08:55" }, { id: "o_0860", v: 1, at: "08:33" }] },
  ],
  walk: null,
  answer: null,
  focus: null,
  note: null,
  newest: null,
});

const NEW_ID = "o_1001";

export const table = defineFigure<S>({
  id: "table",
  label: "ShardedTable",
  margin: "ROWS // INDEXES // WALKS",
  viewBox: [1100, 470],
  phases: ["Write", "Conflict", "Walk", "Split mid-walk", "Command"],
  initial,
  intro: "The `orders` table of `shop-42`, on four shards. Each shard keeps its rows, a version per row, and the `byCreated` index for its own rows.",
  guarantee: ["One row: one transaction with its index entries", "Versions linearizable", "Every row listed once, through splits"],
  script: [
    { phase: 0, note: "`put(order, { ifVersion: 0 })`: only if absent. The row and its index entries are written in one transaction on the shard its key routes to.", apply: (s) => put(s, NEW_ID, "09:30") },
    { phase: 1, note: "A second writer sends the same `ifVersion: 0`. The row exists: the write is refused, `{ ok: false }`, and nothing is written.", apply: (s) => stalePut(s, NEW_ID) },
    { phase: 2, note: "`list({ index: \"byCreated\", direction: \"desc\", limit: 50 })`: a page is one shard's rows, newest first. The walk starts at a random shard.", apply: page },
    { phase: 2, note: "The next page passes the cursor and reads the next shard: one call a page, however many shards there are.", apply: page },
    { phase: 3, note: "A shard the walk has not reached splits. The cursor names ranges of hashes, so the walk reads both halves; nothing is skipped or listed twice.", apply: (s) => splitShard(s, "00"), hold: 3400 },
    { phase: 2, note: "The walk goes on into the new halves.", apply: page },
    { phase: 4, note: "A command runs inside the row's shard: `apply(key, \"ensure\", args)` reads the row, decides with your pure function, writes and answers, in one transaction. 128 callers on one row, no version retries.", apply: (s) => command(s, NEW_ID), hold: 3800 },
  ],
  actions: [
    { id: "put", label: "Put only if new", steps: () => [{ phase: 0, note: "`put(row, { ifVersion: 0 })` writes a new row with version 1, with its index entries, in one transaction.", apply: (x) => put(x, `o_${1002 + x.shards.flatMap((sh) => sh.rows).length}`, "09:3" + (x.shards.length % 10)) }] },
    { id: "stale", label: "Put with a stale version", warn: true, steps: () => [{ phase: 1, note: "The version you read is not the row's version any more: the write is refused and the answer carries the current version.", apply: (x) => stalePut(x, x.shards[1]!.rows[0]!.id) }] },
    { id: "page", label: "Next page", steps: () => [{ phase: 2, note: "One page, one shard, one call. The cursor survives splits.", apply: page }] },
    { id: "apply", label: "apply a command", steps: () => [{ phase: 4, note: "`apply` decides inside the shard, so concurrent updates of one row queue in its transaction instead of retrying on versions.", apply: (x) => command(x, x.shards[0]!.rows[0]!.id) }] },
  ],
  render,
});
