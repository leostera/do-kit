import { indexed as figure } from "../../figures/indexed.ts";
import type { LayerPage } from "../layer-page.ts";
import { indexedCharts, indexedListAt } from "../measured.ts";
import { ms, n } from "../results.ts";

const list = indexedListAt(1024);

export const indexedPage: LayerPage = {
  slug: "indexed-table",
  fig: "FIG_004",
  name: "IndexedTable",
  short: "Indexed table",
  pkg: "@leostera/do-kit/indexed",
  lead: "Global indexes on shards of their own: lookups by another column in one call, unique values across the whole table, and listings within a partition that read one index shard a page.",
  card: "Global indexes on their own shards: one-call lookups by another column, unique values across the table, listings by partition.",
  figure,
  thumbStep: 3,
  thumbCaption: "reserve · row + outbox · deliver · return",
  why: {
    heading: "Why reach for global indexes",
    body: [
      "A sharded table answers \"the row with this key\" in one call. \"Which user has this email?\" would ask every shard, and nothing would stop two rows on different shards from having the same email.",
      "`IndexedTable` puts each global index on shards of its own, routed by the indexed values, so a lookup is one call and a unique index holds across the whole table. Rows and index shards split by load, independently.",
    ],
  },
  how: {
    heading: "What a write does",
    steps: [
      { title: "Reserve unique values.", body: "A write with a unique index first reserves its values on their index shards, each with a fencing token. A reservation left behind by a writer that never wrote is resolved by asking the row's shard, which fences the token." },
      { title: "Row and outbox, one transaction.", body: "The row shard writes the row and its index changes, an outbox, together." },
      { title: "Deliver, then return.", body: "The write returns once every index has it. If delivery takes longer than `indexWaitMs` (5 s), the client throws `IndexPending`: the row is written, and the shard's alarm goes on delivering." },
      { title: "Entries carry the row.", body: "A lookup or a page needs no second call. Each global index costs one more write per row write, and a unique index one more call before it." },
    ],
  },
  specs: [
    { label: "Lookup", value: "One call to one index shard" },
    { label: "Listing", value: "Within one partition value" },
    { label: "Model", value: "[specs/indexed-write.ts](https://github.com/leostera/do-kit/blob/main/specs/indexed-write.ts)" },
  ],
  code: {
    title: "Global indexes",
    snippet: `
import { defineTable, GlobalIndex, IndexedTable, indexedTable } from "@leostera/do-kit";

type User = { id: string; email: string; name: string; team: string; createdAt: number };
const users = defineTable<User>({
  primaryKey: "id",
  columns: { id: "text", email: "text", name: "text", team: "text", createdAt: "integer" },
  globalIndexes: {
    byEmail: { columns: ["email"], unique: true },
    byTeam: { columns: ["team", "createdAt"], partition: 1 }, // one team per index shard, sorted by createdAt
  },
});

export class Users extends IndexedTable<Env, User> {
  protected table = users;
  protected nodes() { return this.env.USERS; }
  protected indexNodes() { return this.env.USER_INDEXES; }
}

export class UserIndexes extends GlobalIndex<Env> {
  protected nodes() { return this.env.USER_INDEXES; }
  protected rowNodes() { return this.env.USERS; }
}

// In a Worker
const t = indexedTable(env.USERS, env.USER_INDEXES, "workspace-42", users);
await t.put({ id: "u_1", email: "ada@example.com", name: "Ada", team: "core", createdAt: Date.now() }, { ifVersion: 0 });
await t.lookup("byEmail", ["ada@example.com"]); // { row: { id: "u_1", ... }, version: 1 }
await t.list({ index: "byTeam", partition: ["core"], direction: "desc", limit: 50 }); // one index shard per page
`,
  },
  measured: {
    heading: "Listings by partition, measured",
    body: [
      `Listing one team's rows newest first at 1,024 in flight: one Durable Object served ${n(list.one.operationsPerSecond)} pages/s${list.one.errors ? ` and failed ${n(list.one.errors)}` : ""}; an IndexedTable on 16 row shards and 16 index shards served **${n(list.ours.operationsPerSecond)} pages/s, p50 ${ms(list.ours.latencyMs.p50)}**.`,
      "The comparison is a ShardedTable holding the same rows: it can list the whole table only by walking every shard, and finds a row by email only by asking all of them.",
    ],
    charts: indexedCharts,
  },
  links: [
    { label: "RFD0003", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0003-indexed-table.md" },
    { label: "Source", href: "https://github.com/leostera/do-kit/tree/main/src/indexed" },
    { label: "Example: accounts", href: "https://github.com/leostera/do-kit/tree/main/examples/indexed-table/accounts" },
  ],
};
