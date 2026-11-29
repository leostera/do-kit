// FIG_004: an IndexedTable. Global indexes on shards of their own: a write reserves its unique
// values, writes the row and an outbox in one transaction, and returns once the outbox delivered.
import { defineFigure, settle, type Base, type Packet } from "./engine.ts";
import { callout, defs, packets, pathOf, text, unit, wire } from "./svg.ts";

interface User {
  readonly id: string;
  readonly email: string;
  readonly team: string;
  readonly v: number;
}

interface Entry {
  readonly key: string;
  readonly id: string;
  readonly state: "reserved" | "set";
  readonly token?: number;
}

interface S extends Base {
  readonly rows: readonly (readonly User[])[];
  readonly outbox: readonly string[];
  readonly email: readonly Entry[];
  readonly team: readonly Entry[];
  readonly answer: { readonly text: string; readonly tone: "ok" | "warn" } | null;
  readonly focus: "reserve" | "write" | "deliver" | "lookup" | "conflict" | "list" | "pending" | null;
}

const W = { x: 30, y: 170, w: 180, h: 130 };
const ROW = [
  { x: 300, y: 70, w: 330, h: 170 },
  { x: 300, y: 262, w: 330, h: 170 },
];
const IDX = {
  email: { x: 740, y: 70, w: 330, h: 170 },
  team: { x: 740, y: 262, w: 330, h: 170 },
};

function rowShard(i: number, s: S): string {
  const b = ROW[i]!;
  const rows = s.rows[i]!.map((u, j) => {
    const y = b.y + 58 + j * 20;
    return `<g class="${s.fresh.includes(u.id) ? "is-new" : ""}"><rect x="${b.x + 8}" y="${y - 13}" width="${b.w - 16}" height="18" class="d-box d-box-ghost"/>${text(b.x + 14, y, u.id, "d-value")}${text(b.x + 70, y, u.email, "d-meta")}${text(b.x + 230, y, u.team, "d-meta")}${text(b.x + b.w - 14, y, `v${u.v}`, "d-meta", "end")}</g>`;
  }).join("");
  const outbox = i === 0 ? `${text(b.x + 10, b.y + b.h - 34, "OUTBOX · same transaction as the row", "d-meta")}${s.outbox.length ? s.outbox.map((o, j) => `<g class="${s.fresh.includes("outbox") ? "is-new" : ""}"><rect x="${b.x + 10 + j * 156}" y="${b.y + b.h - 26}" width="150" height="18" class="d-box ${s.focus === "pending" ? "d-box-accent" : "d-box-held"}"/>${text(b.x + 16 + j * 156, b.y + b.h - 13, o, "d-cell-text")}</g>`).join("") : text(b.x + 10, b.y + b.h - 14, "empty: every index has every write", "d-ok-text")}` : text(b.x + 10, b.y + b.h - 14, "rows stay the truth; entries carry a copy", "d-meta");
  return unit(b.x, b.y, b.w, b.h, `${text(b.x + 10, b.y + 34, "ID", "d-meta")}${text(b.x + 70, b.y + 34, "EMAIL", "d-meta")}${text(b.x + 230, b.y + 34, "TEAM", "d-meta")}${rows}${outbox}`, { title: `USERS · ROW SHARD ${i}`, tone: s.focus === "write" && i === 0 ? "accent" : "ink", bolts: true });
}

function indexShard(kind: "email" | "team", s: S): string {
  const b = IDX[kind];
  const entries = (kind === "email" ? s.email : s.team).map((e, j) => {
    const y = b.y + 58 + j * 20;
    const tone = e.state === "reserved" ? "d-box-held" : "d-box-ghost";
    return `<g class="${s.fresh.includes(`${kind}:${e.key}:${e.id}`) ? "is-new" : ""}"><rect x="${b.x + 8}" y="${y - 13}" width="${b.w - 16}" height="18" class="d-box ${tone}"/>${text(b.x + 14, y, e.key, "d-value")}${text(b.x + b.w - 14, y, e.state === "reserved" ? `reserved · token ${e.token}` : `→ ${e.id} + row copy`, e.state === "reserved" ? "d-warn-text" : "d-meta", "end")}</g>`;
  }).join("");
  const head = kind === "email" ? `${text(b.x + 10, b.y + 34, "byEmail · UNIQUE · routed by the email", "d-meta")}` : `${text(b.x + 10, b.y + 34, "byTeam · PARTITION \"core\" · by createdAt", "d-meta")}`;
  const hot = (kind === "email" && ["reserve", "lookup", "conflict"].includes(s.focus ?? "")) || (kind === "team" && s.focus === "list");
  return unit(b.x, b.y, b.w, b.h, `${head}${entries}${text(b.x + 10, b.y + b.h - 14, kind === "email" ? "at most one row has a value" : "a page reads one index shard", "d-meta")}`, { title: kind === "email" ? "GLOBAL INDEX SHARD · byEmail" : "GLOBAL INDEX SHARD · byTeam", tone: hot ? (s.focus === "conflict" ? "accent" : "ok") : "ink", bolts: true });
}

function render(s: S): string {
  const worker = unit(W.x, W.y, W.w, W.h, `${text(W.x + 10, W.y + 36, "indexedTable(", "d-value")}${text(W.x + 10, W.y + 52, "  env.USERS,", "d-value")}${text(W.x + 10, W.y + 68, "  env.USER_INDEXES,", "d-value")}${text(W.x + 10, W.y + 84, '  "workspace-42", users)', "d-value")}${text(W.x + 10, W.y + 112, "rows and indexes split apart", "d-meta")}`, { title: "WORKER", tone: "ghost" });
  const wires = [
    wire([[W.x + W.w, W.y + 40], [260, W.y + 40], [260, ROW[0]!.y + 85], [ROW[0]!.x, ROW[0]!.y + 85]], { cls: "d-tree", arrow: true }),
    wire([[260, W.y + 40], [260, ROW[1]!.y + 85], [ROW[1]!.x, ROW[1]!.y + 85]], { cls: "d-tree", arrow: true }),
    wire([[W.x + W.w, W.y + 90], [240, W.y + 90], [240, 40], [700, 40], [700, IDX.email.y + 60], [IDX.email.x, IDX.email.y + 60]], { cls: "d-tree", arrow: true, dashed: true }),
    wire([[ROW[0]!.x + ROW[0]!.w, ROW[0]!.y + 150], [690, ROW[0]!.y + 150], [690, IDX.team.y + 40], [IDX.team.x, IDX.team.y + 40]], { cls: "d-tree", arrow: true }),
    wire([[690, ROW[0]!.y + 150], [690, IDX.email.y + 120], [IDX.email.x, IDX.email.y + 120]], { cls: "d-tree", arrow: true }),
  ].join("");
  const labels = `${text(470, 34, "RESERVE · LOOKUP: one call to the index shard", "d-meta", "middle")}${text(686, ROW[0]!.y + 144, "DELIVER", "d-meta", "end")}`;
  const answer = s.answer ? `<g class="is-new">${unit(W.x, 330, 205, 110, wrap(s.answer.text, 30).map((l, i) => text(W.x + 10, 362 + i * 15, l, s.answer!.tone === "ok" ? "d-ok-text" : "d-warn-text")).join(""), { title: "ANSWER", tone: s.answer.tone === "ok" ? "ok" : "accent" })}</g>` : "";
  const note = s.focus === "pending" ? callout(1070, 462, "INDEXPENDING", "the row is written; the alarm keeps delivering", [ROW[0]!.x + 160, ROW[0]!.y + ROW[0]!.h], { anchor: "end", accent: true }) : "";
  return `${defs()}${wires}${labels}${worker}${rowShard(0, s)}${rowShard(1, s)}${indexShard("email", s)}${indexShard("team", s)}${answer}${note}${packets(s)}`;
}

function wrap(t: string, width: number): string[] {
  const out: string[] = [];
  let line = "";
  for (const word of t.split(" ")) {
    if ((line + " " + word).trim().length > width) {
      out.push(line.trim());
      line = word;
    } else line += " " + word;
  }
  return [...out, line.trim()].filter(Boolean).slice(0, 4);
}

const toEmail: Packet = { d: pathOf([[W.x + W.w, W.y + 90], [240, W.y + 90], [240, 40], [700, 40], [700, IDX.email.y + 60], [IDX.email.x, IDX.email.y + 60]]) };
const fromEmail = (tone: NonNullable<Packet["tone"]>, delay = 1.1, label?: string): Packet => ({ d: pathOf([[IDX.email.x, IDX.email.y + 60], [700, IDX.email.y + 60], [700, 40], [240, 40], [240, W.y + 90], [W.x + W.w, W.y + 90]]), tone, delay, ...(label ? { label } : {}) });
const toRow: Packet = { d: pathOf([[W.x + W.w, W.y + 40], [260, W.y + 40], [260, ROW[0]!.y + 85], [ROW[0]!.x, ROW[0]!.y + 85]]) };
const deliverTeam = (delay = 0): Packet => ({ d: pathOf([[ROW[0]!.x + ROW[0]!.w, ROW[0]!.y + 150], [690, ROW[0]!.y + 150], [690, IDX.team.y + 40], [IDX.team.x, IDX.team.y + 40]]), tone: "ok", delay });
const deliverEmail = (delay = 0): Packet => ({ d: pathOf([[ROW[0]!.x + ROW[0]!.w, ROW[0]!.y + 150], [690, ROW[0]!.y + 150], [690, IDX.email.y + 120], [IDX.email.x, IDX.email.y + 120]]), tone: "ok", delay });

const ADA = { id: "u_1", email: "ada@example.com", team: "core", v: 1 };

const initial = (): S => ({
  fresh: [],
  packets: [],
  rows: [[{ id: "u_7", email: "lin@example.com", team: "core", v: 2 }], [{ id: "u_4", email: "mo@example.com", team: "web", v: 1 }]],
  outbox: [],
  email: [{ key: "lin@example.com", id: "u_7", state: "set" }],
  team: [{ key: "core · 09:02", id: "u_7", state: "set" }],
  answer: null,
  focus: null,
});

/** The next user to create: Ada first, then new ones, so every create has a free email. */
function nextUser(s: S): User {
  const taken = s.rows.flat().length;
  return taken === 2 ? ADA : { id: `u_${taken + 8}`, email: `user${taken + 8}@example.com`, team: "core", v: 1 };
}

function pending(s: S): User {
  const entry = s.email.find((e) => e.state === "reserved");
  return s.rows.flat().find((u) => u.id === entry?.id) ?? nextUser(s);
}

function reserve(s: S): S {
  const u = nextUser(s);
  const token = 17 + s.email.length;
  return { ...settle(s), focus: "reserve", answer: null, email: [...s.email, { key: u.email, id: u.id, state: "reserved" as const, token }].slice(-5), fresh: [`email:${u.email}:${u.id}`], packets: [toEmail, fromEmail("ok", 1.1, `token ${token}`)] };
}

function write(s: S): S {
  const entry = s.email.find((e) => e.state === "reserved")!;
  const u = entry.id === ADA.id ? ADA : { id: entry.id, email: entry.key, team: "core", v: 1 };
  return { ...settle(s), focus: "write", rows: [[...s.rows[0]!, u].slice(-4), s.rows[1]!], outbox: [`byEmail ← ${u.id}`, `byTeam ← ${u.id}`], fresh: [u.id, "outbox"], packets: [toRow] };
}

function deliver(s: S): S {
  const u = pending(s);
  const at = `core · 09:${30 + s.team.length}`;
  return { ...settle(s), focus: "deliver", outbox: [], email: s.email.map((e) => (e.state === "reserved" ? { key: e.key, id: e.id, state: "set" as const } : e)), team: [{ key: at, id: u.id, state: "set" as const }, ...s.team].slice(0, 5), fresh: [`team:${at}:${u.id}`], answer: { text: "{ ok: true, version: 1 } · returned once every index has it", tone: "ok" }, packets: [deliverEmail(), deliverTeam(0.2)] };
}

export const indexed = defineFigure<S>({
  id: "indexed",
  label: "IndexedTable",
  margin: "RESERVE // WRITE // DELIVER",
  viewBox: [1100, 470],
  phases: ["Reserve", "Write", "Deliver", "Lookup", "Conflict", "List"],
  initial,
  intro: "The `users` table: rows on row shards, routed by `id`; global indexes on index shards of their own, routed by the indexed values.",
  guarantee: ["At most one row has a unique value", "A write that returned is found", "Indexes converge to the rows"],
  script: [
    { phase: 0, note: "`put(ada, { ifVersion: 0 })`. The write first reserves `ada@example.com` on the `byEmail` index shard, with a fencing token.", apply: reserve },
    { phase: 1, note: "The row shard writes the row and its index changes, an outbox, in one transaction.", apply: write },
    { phase: 2, note: "It delivers the outbox to every index before it returns: `byEmail` and the `core` partition of `byTeam` each get an entry with a copy of the row.", apply: deliver, hold: 3400 },
    { phase: 3, note: "`lookup(\"byEmail\", [\"ada@example.com\"])` is one call to one index shard. The entry carries the row, so there is no second call.", apply: (s) => ({ ...settle(s), focus: "lookup", answer: { text: "{ row: { id: \"u_1\", … }, version: 1 } · one call", tone: "ok" }, packets: [toEmail, fromEmail("ok")] }) },
    { phase: 4, note: "Another row tries the same email. The reservation is refused: `{ ok: false, conflict: \"byEmail\" }`, and nothing was written.", apply: (s) => ({ ...settle(s), focus: "conflict", answer: { text: "{ ok: false, version: 0, conflict: \"byEmail\" } · nothing written", tone: "warn" }, packets: [toEmail, fromEmail("accent", 1.1, "taken")] }), hold: 3400 },
    { phase: 5, note: "`list({ index: \"byTeam\", partition: [\"core\"], direction: \"desc\" })` reads one index shard per page, newest first.", apply: (s) => ({ ...settle(s), focus: "list", answer: { text: "page: u_1, u_7 · newest first · one index shard", tone: "ok" }, packets: [{ d: pathOf([[W.x + W.w, W.y + 90], [240, W.y + 90], [240, 40], [720, 40], [720, IDX.team.y + 60], [IDX.team.x, IDX.team.y + 60]]) }] }) },
  ],
  actions: [
    { id: "create", label: "Create a user", steps: () => [{ phase: 0, note: "Reserve the unique email, with a fencing token.", apply: reserve }, { phase: 1, note: "Row and outbox, one transaction.", apply: write }, { phase: 2, note: "Deliver, then return.", apply: deliver }] },
    { id: "dupe", label: "Reuse a taken email", warn: true, steps: () => [{ phase: 4, note: "The email is reserved or set for another row: the write is refused before anything is written.", apply: (s) => ({ ...settle(s), focus: "conflict", answer: { text: "{ ok: false, version: 0, conflict: \"byEmail\" }", tone: "warn" }, packets: [toEmail, fromEmail("accent", 1.1, "taken")] }) }] },
    {
      id: "slow",
      label: "Delivery is slow",
      warn: true,
      steps: () => [
        { phase: 1, note: "Row and outbox are written; delivery takes longer than `indexWaitMs` (5 s).", apply: (s) => write(reserve(s)) },
        { phase: 2, note: "The client throws `IndexPending`: the row is written, and the row shard's alarm goes on delivering. The indexes converge to the rows.", apply: (s) => ({ ...settle(s), focus: "pending", answer: { text: "throws IndexPending · the row is written", tone: "warn" } }), hold: 3600 },
        { phase: 2, note: "The alarm delivers the outbox. A lookup now finds the row.", apply: deliver },
      ],
    },
  ],
  render,
});
