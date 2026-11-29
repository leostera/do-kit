import { table as figure } from "../../figures/table.ts";
import type { LayerPage } from "../layer-page.ts";
import { tableCharts, tableTable } from "../measured.ts";
import { n, point, runs } from "../results.ts";

const walk16 = point(runs.table, { target: "table-16", operation: "walk", concurrency: 2048 });
const hotApply = point(runs.apply, { target: "table-16", operation: "apply", distribution: "hot", concurrency: 128 });
const hotRmw = point(runs.apply, { target: "table-16", operation: "rmw", distribution: "hot", concurrency: 128 });

export const tablePage: LayerPage = {
  slug: "sharded-table",
  fig: "FIG_003",
  name: "ShardedTable",
  short: "Sharded table",
  pkg: "@leostera/do-kit/table",
  lead: "Typed rows on a sharded object: indexes in every shard, conditional writes on a version per row, commands that decide inside the row's shard, and listings that walk the shards with a cursor that survives splits.",
  card: "Typed rows with per-shard indexes, versioned writes, in-shard commands, and listings that walk one shard a page.",
  figure,
  thumbStep: 4,
  thumbCaption: "ifVersion · byCreated · one shard a page",
  why: {
    heading: "Why reach for a sharded table",
    body: [
      "Most things built on a sharded object end up as a table: a directory, a control plane, records listed newest first. `ShardedTable` is that table. Declare the columns and indexes, and every shard keeps them for its own rows. With no indexes, it is a key-value store.",
      "Every call reaches the shards its keys are on, or one a page. No call asks every shard but `verifyCounts()`, for operators, so nothing gets slower as the table grows.",
    ],
  },
  how: {
    heading: "What a table does",
    steps: [
      { title: "Writes are conditional.", body: "`put`, `patch`, `delete` and batches take a version per row; `ifVersion: 0` means only if absent. Each is one transaction with its index entries, fenced against splits. A key never has the same version twice, even after a delete." },
      { title: "Commands decide in the shard.", body: "Register pure, synchronous `(row, args) => { result, write? }` functions with `defineCommands`; `apply(key, \"ensure\", args)` reads, decides, writes and answers in one transaction, with no version retries." },
      { title: "Listings walk the shards.", body: "Rows in the query's order within each shard, one shard a page, each walk from a random shard. Every row that existed when the walk began is listed once, through splits." },
      { title: "Schema changes apply themselves.", body: "Add columns and indexes in the schema, and raise its `version`; each shard applies them the first time it runs the new code, a bounded step at a time." },
    ],
  },
  specs: [
    { label: "Batches", value: "One transaction per shard, up to 1,000 rows" },
    { label: "Filters", value: "`=` `!=` `<` `<=` `>` `>=` `isNull` `notNull` `prefix` `contains`" },
    { label: "Model", value: "[specs/shard-walk.ts](https://github.com/leostera/do-kit/blob/main/specs/shard-walk.ts)" },
  ],
  code: {
    title: "Declare the table",
    snippet: `
import { defineTable, ShardedTable, table } from "@leostera/do-kit";

type Order = { id: string; customer: string; total: number; createdAt: number; shippedAt: number | null; cancelled: boolean };
const orders = defineTable<Order>({
  primaryKey: "id", // also what routes a row to its shard
  columns: { id: "text", customer: "text", total: "integer", createdAt: "integer", shippedAt: "integer", cancelled: "boolean" },
  indexes: { byCreated: ["createdAt"], byShipped: ["shippedAt"] },
});

export class Orders extends ShardedTable<Env, Order> {
  protected table = orders;
  protected nodes() { return this.env.ORDERS; }
}

// In a Worker
const t = table(env.ORDERS, "shop-42", orders);
await t.put({ id: "o_1001", customer: "ada", total: 4200, createdAt: Date.now(), shippedAt: null, cancelled: false }, { ifVersion: 0 }); // only if new
const page = await t.list({ index: "byCreated", direction: "desc", where: [{ column: "cancelled", op: "=", value: false }], limit: 50 });
`,
  },
  measured: {
    heading: "What a table buys, measured",
    body: [
      `10,000 rows of 1 KiB with two indexes, on one shard (one Durable Object running the same SQL) and on 4, 16 and 64 shards from the start. **Listings scale with shards**: a page is one shard's, ${n(walk16.operationsPerSecond)} pages/s on 16 shards at 2,048 in flight${walk16.errors ? `, ${n(walk16.errors)} failed` : ", with no failures"}.`,
      `On one hot row at 128 in flight, \`apply\` committed **${n(hotApply.operationsPerSecond)} updates/s** with a p99 of ${n(hotApply.latencyMs.p99)} ms, where a \`get\` and a \`put(ifVersion)\` retried up to 8 times committed ${n(hotRmw.operationsPerSecond)}/s.`,
    ],
    table: tableTable(),
    charts: tableCharts,
  },
  links: [
    { label: "RFD0002", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0002-sharded-table.md" },
    { label: "RFD0010 · Commands", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0010-table-commands.md" },
    { label: "Example: kv", href: "https://github.com/leostera/do-kit/tree/main/examples/sharded-table/kv" },
  ],
};
