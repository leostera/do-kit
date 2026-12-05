// Ordered global indexes (partition: 0, RFD0012): range-split GlobalIndex shards, prefix-bounded
// listings and counts, sparse entries, nulls-last ordering, and transactional apply commands.
import { expect, test } from "bun:test";
import { post, settle, shards, useWorker } from "./harness.ts";

useWorker();

type OrderedItem = {
  key: string;
  id: string;
  tenant: string;
  listedTenant: string | null;
  name: string;
  createdAt: number;
  lastPushAt: number | null;
};

type Versioned = { row: OrderedItem; version: number };
type ListPage = { rows: Versioned[]; cursor: string | null; count?: number };
type Result<T> = { ok: T } | { error: string; message: string };
type ApplyOutcome<R> = { ok: true; result: R; version: number } | { ok: false; conflict: "unique"; constraint: string; version: number };

let seq = 0;
const fresh = (what: string) => `${what}-${Date.now()}-${seq++}`;
const op = <T>(name: string, operation: string, ...args: unknown[]) => post<T>("/indexed", { cls: "ordered", name, op: operation, args });
const ok = async <T>(r: Promise<Result<T>>): Promise<T> => {
  const v = await r;
  if (!("ok" in v)) throw new Error(`${v.error}: ${v.message}`);
  return v.ok;
};

const item = (tenant: string, name: string, createdAt: number, opts: { id?: string; listed?: boolean; lastPushAt?: number | null } = {}): OrderedItem => ({
  key: `${tenant}/${name.toLowerCase()}`,
  id: opts.id ?? `id-${tenant}-${name}`,
  tenant,
  listedTenant: opts.listed === false ? null : tenant,
  name,
  createdAt,
  lastPushAt: opts.lastPushAt ?? null,
});

async function pageAll(name: string, query: Record<string, unknown>): Promise<Versioned[]> {
  const out: Versioned[] = [];
  let cursor: string | null = null;
  do {
    const page: ListPage = await ok(op<Result<ListPage>>(name, "list", { ...query, cursor }));
    out.push(...page.rows);
    cursor = page.cursor;
  } while (cursor !== null);
  return out;
}

test("whole-table ordered global index pages asc and desc across range splits, and settles foreign entries", async () => {
  const t = fresh("ordered-all");
  const rows = Array.from({ length: 24 }, (_, i) => item(`t-${i % 3}`, `repo-${String(i).padStart(2, "0")}`, (i + 1) * 10));
  await ok(op(t, "putMany", rows.map((row) => ({ row, ifVersion: 0 }))));

  expect(await op<boolean>(t, "splitRange", "byCreatedAll", "")).toBe(true);
  expect(await op<boolean>(t, "splitRange", "byCreatedAll", "0")).toBe(true);
  expect(await op<boolean>(t, "splitRange", "byCreatedAll", "1")).toBe(true);

  const treeName = await op<string>(t, "rangeTreeName", "byCreatedAll");
  expect((await shards("orderedIndexes", treeName)).length).toBe(4);

  const asc = await pageAll(t, { index: "byCreatedAll", direction: "asc", limit: 5 });
  expect(asc.map((r) => r.row.createdAt)).toEqual(rows.map((r) => r.createdAt));

  const desc = await pageAll(t, { index: "byCreatedAll", direction: "desc", limit: 5 });
  expect(desc.map((r) => r.row.createdAt)).toEqual([...rows].reverse().map((r) => r.createdAt));

  expect(await ok(op<Result<number>>(t, "count", { index: "byCreatedAll" }))).toBe(24);
  await settle("orderedIndexes", treeName);
});

test("prefix-bounded ordered index isolates tiny tenants and splits through the middle of a large tenant", async () => {
  const t = fresh("ordered-tenant");
  const tinyA = [item("acct-a", "one", 10), item("acct-a", "two", 20)];
  const tinyZ = [item("acct-z", "alpha", 5)];
  const giant = Array.from({ length: 30 }, (_, i) => item("acct-m", `r-${String(i).padStart(3, "0")}`, (i + 1) * 100));
  await ok(op(t, "putMany", [...tinyA, ...giant, ...tinyZ].map((row) => ({ row, ifVersion: 0 }))));

  // Unsplit: single-shard prefix count is exact and piggybacked on the page.
  const firstPage = await ok(op<Result<ListPage>>(t, "list", { index: "byTenantCreated", prefix: ["acct-m"], direction: "desc", limit: 4 }));
  expect(firstPage.count).toBe(30);
  expect(firstPage.rows.map((r) => r.row.createdAt)).toEqual([3000, 2900, 2800, 2700]);

  // Split the range index three times, cutting right across acct-m's entries.
  expect(await op<boolean>(t, "splitRange", "byTenantCreated", "")).toBe(true);
  expect(await op<boolean>(t, "splitRange", "byTenantCreated", "0")).toBe(true);
  expect(await op<boolean>(t, "splitRange", "byTenantCreated", "1")).toBe(true);

  const mAsc = await pageAll(t, { index: "byTenantCreated", prefix: ["acct-m"], direction: "asc", limit: 7 });
  expect(mAsc.map((r) => r.row.createdAt)).toEqual(giant.map((r) => r.createdAt));

  const mDesc = await pageAll(t, { index: "byTenantCreated", prefix: ["acct-m"], direction: "desc", limit: 7 });
  expect(mDesc.map((r) => r.row.createdAt)).toEqual([...giant].reverse().map((r) => r.createdAt));

  expect((await pageAll(t, { index: "byTenantCreated", prefix: ["acct-a"], direction: "asc", limit: 10 })).map((r) => r.row.name)).toEqual(["one", "two"]);
  expect((await pageAll(t, { index: "byTenantCreated", prefix: ["acct-z"], direction: "asc", limit: 10 })).map((r) => r.row.name)).toEqual(["alpha"]);
  expect(await pageAll(t, { index: "byTenantCreated", prefix: ["acct-missing"], direction: "asc", limit: 10 })).toEqual([]);

  // Multi-shard prefix count remains exact across the split shards.
  expect(await ok(op<Result<number>>(t, "count", { index: "byTenantCreated", prefix: ["acct-m"] }))).toBe(30);
  expect(await ok(op<Result<number>>(t, "count", { index: "byTenantCreated", prefix: ["acct-a"] }))).toBe(2);
  expect(await ok(op<Result<number>>(t, "count", { index: "byTenantCreated", prefix: ["acct-missing"] }))).toBe(0);
});

test("sparse ordered index + apply commands: provisional and tombstoned rows reserve keys while staying out of listings", async () => {
  const t = fresh("ordered-sparse");
  const draft = item("ns1", "MyRepo", 100, { listed: false });

  // Register as creating (listedTenant = null): reserves primary key, invisible in listing and count.
  const reg1 = await ok(op<Result<ApplyOutcome<"created" | "exists">>>(t, "apply", draft.key, "register", { item: draft }));
  expect(reg1).toEqual({ ok: true, result: "created", version: 1 });

  const regDup = await ok(op<Result<ApplyOutcome<"created" | "exists">>>(t, "apply", draft.key, "register", { item: draft }));
  expect(regDup).toEqual({ ok: true, result: "exists", version: 1 });

  expect(await pageAll(t, { index: "byTenantCreated", prefix: ["ns1"] })).toEqual([]);
  expect(await ok(op<Result<number>>(t, "count", { index: "byTenantCreated", prefix: ["ns1"] }))).toBe(0);

  // Mark ready: immediately visible in listing and count (read-your-writes).
  const readied = await ok(op<Result<ApplyOutcome<OrderedItem | null>>>(t, "apply", draft.key, "markReady", { updatedAt: 250 }));
  expect(readied.ok && readied.result?.createdAt).toBe(250);
  expect((await pageAll(t, { index: "byTenantCreated", prefix: ["ns1"] })).map((r) => r.row.name)).toEqual(["MyRepo"]);
  expect(await ok(op<Result<number>>(t, "count", { index: "byTenantCreated", prefix: ["ns1"] }))).toBe(1);

  // Tombstone: removed from listing and count, but row still blocks re-registration until hard delete.
  const tombstoned = await ok(op<Result<ApplyOutcome<boolean>>>(t, "apply", draft.key, "tombstone", null));
  expect(tombstoned).toEqual({ ok: true, result: true, version: 3 });
  expect(await pageAll(t, { index: "byTenantCreated", prefix: ["ns1"] })).toEqual([]);
  expect(await ok(op<Result<number>>(t, "count", { index: "byTenantCreated", prefix: ["ns1"] }))).toBe(0);
  expect(await ok(op<Result<ApplyOutcome<"created" | "exists">>>(t, "apply", draft.key, "register", { item: draft }))).toEqual({
    ok: true,
    result: "exists",
    version: 3,
  });

  // Finalize delete: remove emits v4, so re-creating starts above it at v5 (RFD0003).
  await ok(op(t, "delete", draft.key));
  expect(await ok(op<Result<ApplyOutcome<"created" | "exists">>>(t, "apply", draft.key, "register", { item: draft }))).toEqual({
    ok: true,
    result: "created",
    version: 5,
  });
});

test("nulls: 'last' orders non-null values first and nulls last in both asc and desc, across splits", async () => {
  const t = fresh("ordered-nulls");
  const rows = [
    item("ns1", "never-a", 1, { id: "id-1", lastPushAt: null }),
    item("ns1", "pushed-200", 2, { id: "id-2", lastPushAt: 200 }),
    item("ns1", "never-b", 3, { id: "id-3", lastPushAt: null }),
    item("ns1", "pushed-100", 4, { id: "id-4", lastPushAt: 100 }),
    item("ns1", "pushed-300", 5, { id: "id-5", lastPushAt: 300 }),
    item("ns1", "never-c", 6, { id: "id-6", lastPushAt: null }),
  ];
  await ok(op(t, "putMany", rows.map((row) => ({ row, ifVersion: 0 }))));
  expect(await op<boolean>(t, "splitRange", "byTenantPush", "")).toBe(true);

  const desc = await pageAll(t, { index: "byTenantPush", prefix: ["ns1"], direction: "desc", nulls: "last", limit: 2 });
  expect(desc.map((r) => r.row.name)).toEqual(["pushed-300", "pushed-200", "pushed-100", "never-c", "never-b", "never-a"]);

  const asc = await pageAll(t, { index: "byTenantPush", prefix: ["ns1"], direction: "asc", nulls: "last", limit: 2 });
  expect(asc.map((r) => r.row.name)).toEqual(["pushed-100", "pushed-200", "pushed-300", "never-a", "never-b", "never-c"]);
});

test("moving a row across a range split while paging never misses a write or shows an older version", async () => {
  const t = fresh("ordered-move");
  const rows = Array.from({ length: 12 }, (_, i) => item("ns1", `r-${i}`, (i + 1) * 10));
  await ok(op(t, "putMany", rows.map((row) => ({ row, ifVersion: 0 }))));

  // Hold cleanup back so the lower shard still stores uncleaned copies of the upper range after splitting.
  await op(t, "pauseRangeCleanup", "byTenantCreated", "", true);
  const page1 = await ok(op<Result<ListPage>>(t, "list", { index: "byTenantCreated", prefix: ["ns1"], direction: "asc", limit: 3 }));
  expect(page1.rows.map((r) => r.row.createdAt)).toEqual([10, 20, 30]);

  // Split the index, then write a new upper-range row at 85 (inside [70, 90], so stale uncleaned
  // copies 70, 80, 90 on the lower shard would advance the cursor past 85 without listOwnedOnly!)
  // and move r-1 from 20 to 500 (above split).
  expect(await op<boolean>(t, "splitRange", "byTenantCreated", "")).toBe(true);
  await ok(op(t, "put", item("ns1", "r-new", 85), { ifVersion: 0 }));
  await ok(op(t, "put", { ...rows[1]!, createdAt: 500 }));

  const rest: Versioned[] = [];
  let cursor = page1.cursor;
  while (cursor !== null) {
    const next = await ok(op<Result<ListPage>>(t, "list", { index: "byTenantCreated", prefix: ["ns1"], direction: "asc", limit: 3, cursor }));
    rest.push(...next.rows);
    cursor = next.cursor;
  }
  expect(rest.map((r) => r.row.createdAt)).toEqual([40, 50, 60, 70, 80, 85, 90, 100, 110, 120, 500]);

  // A fresh listing after the acknowledged writes sees every row once, in exact order.
  const after = await pageAll(t, { index: "byTenantCreated", prefix: ["ns1"], direction: "asc", limit: 4 });
  expect(after.map((r) => r.row.createdAt)).toEqual([10, 30, 40, 50, 60, 70, 80, 85, 90, 100, 110, 120, 500]);
  await op(t, "pauseRangeCleanup", "byTenantCreated", "0", false);
  await op(t, "pauseRangeCleanup", "byTenantCreated", "1", false);
});

test("presplitHint on an IndexedTable applies to row shards only, never breaking range-split GlobalIndex clients", async () => {
  const t = fresh("ordered-presplit-hint");
  const hinted = <T>(operation: string, ...args: unknown[]) =>
    post<T>("/indexed", { cls: "ordered", name: t, presplitHint: 4, op: operation, args });

  await ok(hinted( "put", item("ns1", "alpha", 10), { ifVersion: 0 }));
  const page = await ok(hinted<Result<ListPage>>("list", { index: "byTenantCreated", prefix: ["ns1"], direction: "asc", limit: 10 }));
  expect(page.rows.map((r) => r.row.name)).toEqual(["alpha"]);
  expect(await ok(hinted<Result<number>>("count", { index: "byTenantCreated", prefix: ["ns1"] }))).toBe(1);
});
