// The client of an indexed table: a table client that reserves unique values before it writes,
// and looks up and lists through global indexes (RFD0003).
import { sharded, type ShardedClientOptions } from "../sharded/client.js";
import { TableClient, type TableClientOptions, type Untyped, type WriteOptions } from "../table/client.js";
import {
  assertRowFits,
  compareText,
  decodeCursor,
  encodeCursor,
  encodeIndexKey,
  encodeValue,
  pageRequest,
  prefixUpperBound,
  queryFingerprint,
  type ApplyOutcome,
  type ApplyRequest,
  type CommandArgs,
  type CommandResult,
  type Commands,
  type Condition,
  type ListPage,
  type ListQuery,
  type RowShape,
  type SqlValue,
  type TableSchema,
  type Versioned,
  type WriteResult,
} from "../table/schema.js";
import {
  entryOf,
  globalIndexes,
  rangeTreeName,
  routeOf,
  type EntryAddress,
  type GlobalIndexInfo,
  type IndexPage,
  type IndexStatus,
  type RangeCount,
  type RangePage,
  type ReserveAnswer,
} from "./entries.js";
import type { IndexedApplyShardResult, IndexedShardResult } from "./table.js";

/** Times a write is tried again when a reservation was given up before the row was written. */
const WRITE_ATTEMPTS = 3;
/** Times a reservation is asked for while another write holds the value. */
const RESERVE_ATTEMPTS = 6;
/** Rounds of index shard calls one page may take, when a sparse filter ran out of budget. */
const MAX_ROUNDS = 3;
/** Non-empty range shards one ordered page visits at most (one, or two across a range end). */
const RANGE_SHARDS_WITH_ROWS = 2;
/** Empty range shards one ordered page steps past before returning its cursor. */
const MAX_EMPTY_RANGE_HOPS = 8;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * The row is written, but not all of its index entries were within the row shard's wait: lookups
 * and listings may not show it yet. The row shard goes on delivering them. Treat the write as done,
 * or retry it.
 */
export class IndexPending extends Error {
  constructor(
    readonly key: string,
    readonly version: number,
  ) {
    super(`row ${key} is written at version ${version}, its index entries are still being delivered`);
    this.name = "IndexPending";
  }
}

/** Another write kept holding a unique value: try again later. Nothing was written. */
export class IndexContended extends Error {
  constructor(
    readonly key: string,
    readonly index: string,
  ) {
    super(`another write holds the ${index} value row ${key} wants`);
    this.name = "IndexContended";
  }
}

/** A write's result: `conflict` names the unique index another row has the value of (nothing was written; `version` is 0). */
export type IndexedWriteResult = WriteResult & { readonly conflict?: string };

/**
 * A listing: through a hash-partitioned global index with `partition`, or a range-ordered global
 * index (`partition: 0`) with an optional `prefix` of leading column values and `nulls` order.
 */
export type IndexedListQuery = ListQuery & {
  readonly partition?: readonly unknown[];
  readonly prefix?: readonly unknown[];
  readonly nulls?: "first" | "last";
};

export interface IndexedCountQuery {
  readonly index: string;
  readonly partition?: readonly unknown[];
  readonly prefix?: readonly unknown[];
}

type RangeCursorState =
  | { readonly dir: "asc"; readonly seg: number; readonly lo: string; readonly after: string | null }
  | { readonly dir: "desc"; readonly seg: number; readonly hi: string | null };

type Write<Row> = { readonly row: Row } & WriteOptions;

export class IndexedTableClient<Row extends RowShape, C extends Commands<Row> = {}> extends TableClient<Row, C> {
  private readonly indexNamespace: DurableObjectNamespace<Rpc.DurableObjectBranded>;
  private readonly shardingOptions: ShardedClientOptions;
  private readonly index: Untyped;
  private readonly rangeIndexes = new Map<string, Untyped>();
  private readonly globals: GlobalIndexInfo[];

  constructor(
    namespace: DurableObjectNamespace<Rpc.DurableObjectBranded>,
    indexNamespace: DurableObjectNamespace<Rpc.DurableObjectBranded>,
    name: string,
    schema: TableSchema<Row>,
    options: TableClientOptions<C> = {},
  ) {
    // Index shards reach row shards with a client of their own, which knows no routeOf.
    if (options.routeOf) throw new Error(`indexed table ${name}: routeOf is not supported on an indexed table`);
    super(namespace, name, schema, options);
    // `presplitHint` describes the row table's initialDepth; GlobalIndex trees have their own
    // depth (and range-split GlobalIndex trees start unsplit).
    const { commands: _commands, presplitHint: _presplitHint, ...sharding } = options;
    this.indexNamespace = indexNamespace;
    this.shardingOptions = sharding;
    this.globals = globalIndexes(schema);
    this.index = sharded(indexNamespace as never, name, sharding) as unknown as Untyped;
  }

  override async apply<K extends keyof C & string>(key: string, command: K, args: CommandArgs<C[K]>): Promise<ApplyOutcome<CommandResult<C[K]>>> {
    if (this.commands !== null && !Object.hasOwn(this.commands, command)) throw new Error(`no command ${JSON.stringify(command)} in this client's commands`);
    const request: ApplyRequest = { command, args };
    const [group] = await this.client.call([key], "tableApply", [request]);
    const raw = group!.result[0] as IndexedApplyShardResult<CommandResult<C[K]>>;
    if (raw.indexed === false) throw Object.assign(new IndexPending(key, raw.version), { outcome: raw });
    if (!raw.ok) return { ok: false, conflict: raw.conflict, constraint: raw.constraint, version: raw.version };
    return { ok: true, result: raw.result, version: raw.version };
  }

  override async put(row: Row, options: WriteOptions = {}): Promise<IndexedWriteResult> {
    return (await this.putMany([{ row, ...options }]))[0]!;
  }

  /**
   * Writes whole rows. A unique value another row has fails that write with `conflict`. Returns
   * once every index has the rows, or throws IndexPending.
   *
   * A create (`ifVersion: 0`) reserves its unique values first. Any other put is sent without
   * reservations: if it keeps the row's unique values, it needs none, and if the row shard refuses
   * it because one changes, it is reserved and sent again.
   */
  override async putMany(writes: readonly Write<Row>[]): Promise<IndexedWriteResult[]> {
    for (const w of writes) assertRowFits(this.schema, w.row);
    const out = new Array<IndexedWriteResult>(writes.length);
    const reserve = new Set(writes.flatMap((w, i) => (w.ifVersion === 0 ? [i] : [])));
    let todo = writes.map((_, i) => i);
    // One more attempt than WRITE_ATTEMPTS: an optimistic put's refusal is not a lost reservation.
    for (let attempt = 1; todo.length > 0; attempt++) {
      const reserving = todo.filter((i) => reserve.has(i));
      const reserved = await this.reserveAll(reserving.map((i) => ({ key: this.keyOf(writes[i]!.row), row: writes[i]!.row as RowShape })));
      const tokens = new Map<number, Record<string, number>>();
      reserving.forEach((i, j) => {
        const r = reserved[j]!;
        if ("conflict" in r) out[i] = { ok: false, version: 0, conflict: r.conflict };
        else tokens.set(i, r.tokens);
      });
      const go = todo.filter((i) => !reserve.has(i) || tokens.has(i));
      if (go.length === 0) break;
      const payloads = go.map((i) => ({ row: writes[i]!.row, ...(writes[i]!.ifVersion === undefined ? {} : { ifVersion: writes[i]!.ifVersion }), ...(writes[i]!.opId === undefined ? {} : { opId: writes[i]!.opId }), ...(tokens.has(i) ? { tokens: tokens.get(i)! } : {}) }));
      const results = await this.byPosition<IndexedShardResult>(go.map((i) => this.keyOf(writes[i]!.row)), "tablePut", payloads);
      const optimistic = new Set(go.filter((i) => !reserve.has(i)));
      todo = this.settle(go, results, out, attempt, (i) => this.keyOf(writes[i]!.row), optimistic);
      for (const i of todo) reserve.add(i);
    }
    return out;
  }

  /** Changes some columns of an existing row; reserves the unique values it changes first. */
  override async patch(key: string, changes: Partial<Row>, options: WriteOptions = {}): Promise<IndexedWriteResult> {
    const out = new Array<IndexedWriteResult>(1);
    for (let attempt = 1; ; attempt++) {
      const touched = this.globals.filter((ix) => ix.unique && ix.columns.some((c) => c in changes));
      let tokens: Record<string, number> = {};
      if (touched.length) {
        // A unique index whose columns the patch sets only some of: its other values are the row's.
        const partial = touched.some((ix) => ix.columns.some((c) => !(c in changes)));
        const current = partial ? await this.get(key) : null;
        if (partial && !current) return { ok: false, version: 0 };
        const row = { ...(current?.row ?? {}), ...changes, [this.primaryKey]: key } as RowShape;
        const [t] = await this.reserveAll([{ key, row }], touched);
        if ("conflict" in t!) return { ok: false, version: 0, conflict: t.conflict };
        tokens = t!.tokens;
      }
      const results = await this.byPosition<IndexedShardResult>([key], "tablePatch", [{ changes, ...options, tokens }]);
      if (this.settle([0], results, out, attempt, () => key).length === 0) return out[0]!;
    }
  }

  /** Deletes a row; returns once its index entries are removed, or throws IndexPending. */
  override async delete(key: string, options: WriteOptions = {}): Promise<IndexedWriteResult> {
    const out = new Array<IndexedWriteResult>(1);
    const results = await this.byPosition<IndexedShardResult>([key], "tableDelete", [options]);
    this.settle([0], results, out, WRITE_ATTEMPTS, () => key);
    return out[0]!;
  }

  /**
   * How far the global indexes are built. One added to a table that has rows is built in the
   * background, shard by shard: until it is no longer `building`, its lookups and pages may miss
   * rows. `duplicates` are rows that were there before a unique index and share a value with
   * another row: they are not in the index until they are written again with a free value.
   */
  async indexStatus(): Promise<IndexStatus> {
    const shards = (await this.client.scan("indexBuildStatus")) as IndexStatus[];
    return { building: [...new Set(shards.flatMap((s) => s.building))].sort(), duplicates: shards.flatMap((s) => s.duplicates) };
  }

  /** The row whose values of a unique global index are `values`, in one call to one index shard. */
  async lookup(index: string, values: readonly unknown[]): Promise<Versioned<Row> | null> {
    const ix = this.globalIndex(index);
    if (!ix.unique) throw new Error(`global index ${index} is not unique: list it with a partition`);
    if (values.length !== ix.columns.length) throw new Error(`global index ${index} has ${ix.columns.length} column(s)`);
    const row = Object.fromEntries(ix.columns.map((c, i) => [c, values[i]]));
    const e = entryOf(this.schema, ix, { ...row, [this.primaryKey]: "" });
    if (!e) return null;
    const [group] = await this.index.call([e.route], "indexLookup", [{ entry: e.entry }]);
    return (group!.result[0] as Versioned<Row> | null) ?? null;
  }

  /**
   * One page of a listing. Through a global index, of one partition (`partition`: the values of its
   * leading columns) or an ordered range (`partition: 0`, optional `prefix`), in the index's order;
   * otherwise as a sharded table lists, walking the row shards.
   */
  override async list(query: IndexedListQuery = {}): Promise<ListPage<Row>> {
    const ix = query.index === undefined ? undefined : this.globals.find((g) => g.name === query.index);
    if (!ix) {
      if (query.partition !== undefined || query.prefix !== undefined) throw new Error("partition and prefix are for global indexes");
      return super.list(query);
    }
    if (ix.partition === 0) return this.listRange(ix, query);
    if (query.prefix !== undefined) throw new Error(`global index ${ix.name} is hash-partitioned: pass partition, not prefix`);
    const partition = query.partition ?? [];
    if (partition.length !== ix.partition) throw new Error(`global index ${ix.name} is partitioned by ${ix.partition} column(s): pass partition with their values`);
    const values = ix.columns.slice(0, ix.partition).map((c, i) => encodeValue(this.schema, c, partition[i]));
    const route = routeOf(ix.id, values);
    const where = (query.where ?? []).map((c) => this.encodeCondition(c));
    const request0 = pageRequest({ ...query, where }, null);
    const fingerprint = queryFingerprint(request0, [...ix.columns, JSON.stringify(values)]);
    let after = query.cursor ? decodeCursor(query.cursor, fingerprint) : null;
    const rows: Versioned<Row>[] = [];
    for (let round = 0; round < MAX_ROUNDS; round++) {
      const [group] = await this.index.call([route], "indexPage", [{ direction: request0.direction, where, limit: request0.limit - rows.length, budget: request0.budget, after }]);
      const page = group!.result[0] as IndexPage;
      rows.push(...page.rows.map((r) => ({ row: r.row as Row, version: r.version })));
      after = page.frontier;
      if (after === null || rows.length === request0.limit) break;
    }
    return { rows, cursor: after === null ? null : encodeCursor(fingerprint, after) };
  }

  /**
   * Counts live entries of an ordered global index (`partition: 0`), optionally under `prefix`:
   * one call for a single-column prefix that fits in one range shard, else summed across the shards
   * overlapping the prefix's range.
   */
  async count(query: IndexedCountQuery): Promise<number> {
    const ix = this.globalIndex(query.index);
    if (ix.partition !== 0) throw new Error(`global index ${ix.name} is hash-partitioned: count requires an ordered global index (partition: 0)`);
    const prefixInput = query.prefix ?? query.partition ?? [];
    if (prefixInput.length > ix.columns.length) throw new Error(`global index ${ix.name} has ${ix.columns.length} column(s)`);
    const values: SqlValue[] = prefixInput.map((v, i) => encodeValue(this.schema, ix.columns[i]!, v));
    const lo = values.length === 0 ? "" : encodeIndexKey(values);
    const hi = values.length === 0 ? null : prefixUpperBound(lo);
    const prefixCol0 = values.length === 1 ? lo : null;
    const route = routeOf(ix.id, []);
    const client = this.rangeIndex(ix.id);
    let total = 0;
    let curLo = lo;
    for (;;) {
      const [group] = await client.read([curLo], "indexRangeCount", [{ route, lo: curLo, hi, prefixCol0 }]);
      const res = group!.result[0] as RangeCount;
      total += res.count;
      if (res.shardHi === null || (hi !== null && compareText(res.shardHi, hi) >= 0)) return total;
      curLo = res.shardHi;
    }
  }

  private async listRange(ix: GlobalIndexInfo, query: IndexedListQuery): Promise<ListPage<Row>> {
    const prefixInput = query.prefix ?? query.partition ?? [];
    if (prefixInput.length > ix.columns.length) throw new Error(`global index ${ix.name} has ${ix.columns.length} column(s)`);
    const values: SqlValue[] = prefixInput.map((v, i) => encodeValue(this.schema, ix.columns[i]!, v));
    const where = (query.where ?? []).map((c) => this.encodeCondition(c));
    const request0 = pageRequest({ ...query, where }, null);
    const dir = request0.direction;
    const baseLo = values.length === 0 ? "" : encodeIndexKey(values);
    const baseHi = values.length === 0 ? null : prefixUpperBound(baseLo);
    const prefixCol0 = values.length === 1 && where.length === 0 ? baseLo : null;

    const segments: { readonly lo: string; readonly hi: string | null }[] =
      query.nulls === "last" && dir === "asc" && values.length < ix.columns.length
        ? [
            { lo: `${baseLo}01`, hi: baseHi },
            { lo: `${baseLo}00`, hi: `${baseLo}0003` },
          ]
        : query.nulls === "first" && dir === "desc" && values.length < ix.columns.length
          ? [
              { lo: `${baseLo}00`, hi: `${baseLo}0003` },
              { lo: `${baseLo}01`, hi: baseHi },
            ]
          : [{ lo: baseLo, hi: baseHi }];

    const fingerprint = queryFingerprint(request0, [...ix.columns, JSON.stringify(values), query.nulls ?? "default"]);
    let state: RangeCursorState | null = query.cursor
      ? decodeRangeCursor(decodeCursor(query.cursor, fingerprint), dir, segments)
      : dir === "asc"
        ? { dir: "asc", seg: 0, lo: segments[0]!.lo, after: null }
        : { dir: "desc", seg: 0, hi: segments[0]!.hi };

    const client = this.rangeIndex(ix.id);
    const route = routeOf(ix.id, []);
    const collected: { owner: string; row: Row; version: number }[] = [];
    const byOwner = new Map<string, number>();
    let knownCount: number | undefined;
    let nonEmptyShards = 0;
    let emptyHops = 0;

    while (state !== null && collected.length < request0.limit) {
      const seg = segments[state.seg]!;
      const needed = request0.limit - collected.length;
      let page: RangePage;
      if (state.dir === "asc") {
        const probe = state.after !== null ? `${state.after}\x00` : state.lo;
        if (seg.hi !== null && compareText(probe, seg.hi) >= 0) {
          state = state.seg + 1 < segments.length ? { dir: "asc", seg: state.seg + 1, lo: segments[state.seg + 1]!.lo, after: null } : null;
          continue;
        }
        const [group] = await client.read([probe], "indexRangePage", [{ route, direction: "asc", lo: state.lo, hi: seg.hi, after: state.after, prefixCol0, where, limit: needed, budget: request0.budget }]);
        page = group!.result[0] as RangePage;
      } else {
        const upper = state.hi;
        if (upper !== null && compareText(upper, seg.lo) <= 0) {
          state = state.seg + 1 < segments.length ? { dir: "desc", seg: state.seg + 1, hi: segments[state.seg + 1]!.hi } : null;
          continue;
        }
        const probe = upper ?? "\uffff";
        if (probe === "") {
          state = state.seg + 1 < segments.length ? { dir: "desc", seg: state.seg + 1, hi: segments[state.seg + 1]!.hi } : null;
          continue;
        }
        const [group] = await client.readBelow([probe], "indexRangePage", [{ route, direction: "desc", lo: seg.lo, hi: upper, after: null, prefixCol0, where, limit: needed, budget: request0.budget }]);
        page = group!.result[0] as RangePage;
      }

      if (page.prefixCount !== null && knownCount === undefined) knownCount = page.prefixCount;

      for (const r of page.rows) {
        const prevIdx = byOwner.get(r.owner);
        if (prevIdx !== undefined) {
          // A row whose sort value moved during the listing: keep the newer version (RFD0012).
          if (r.version > collected[prevIdx]!.version) collected[prevIdx] = { owner: r.owner, row: r.row as Row, version: r.version };
        } else {
          byOwner.set(r.owner, collected.length);
          collected.push({ owner: r.owner, row: r.row as Row, version: r.version });
        }
      }

      if (state.dir === "asc") {
        if (page.frontier !== null) {
          state = { dir: "asc", seg: state.seg, lo: state.lo, after: page.frontier };
        } else if (page.shardHi === null || (seg.hi !== null && compareText(page.shardHi, seg.hi) >= 0)) {
          state = state.seg + 1 < segments.length ? { dir: "asc", seg: state.seg + 1, lo: segments[state.seg + 1]!.lo, after: null } : null;
        } else {
          state = { dir: "asc", seg: state.seg, lo: page.shardHi, after: null };
        }
      } else {
        if (page.frontier !== null) {
          state = { dir: "desc", seg: state.seg, hi: page.frontier };
        } else if (compareText(page.shardLo, seg.lo) <= 0) {
          state = state.seg + 1 < segments.length ? { dir: "desc", seg: state.seg + 1, hi: segments[state.seg + 1]!.hi } : null;
        } else {
          state = { dir: "desc", seg: state.seg, hi: page.shardLo };
        }
      }

      if (page.rows.length > 0) {
        nonEmptyShards++;
        if (nonEmptyShards >= RANGE_SHARDS_WITH_ROWS && collected.length < request0.limit) break;
      } else {
        emptyHops++;
        if (emptyHops >= MAX_EMPTY_RANGE_HOPS) break;
      }
    }

    const rows = collected.map(({ row, version }) => ({ row, version }));
    const cursor = state === null ? null : encodeCursor(fingerprint, JSON.stringify(state));
    return knownCount === undefined ? { rows, cursor } : { rows, cursor, count: knownCount };
  }

  private rangeIndex(indexId: string): Untyped {
    let client = this.rangeIndexes.get(indexId);
    if (!client) {
      client = sharded(this.indexNamespace as never, rangeTreeName(this.name, indexId), { ...this.shardingOptions, range: true }) as unknown as Untyped;
      this.rangeIndexes.set(indexId, client);
    }
    return client;
  }

  /** Results back in `out` at `positions`; returns the positions to write again (their reservation was given up). */
  private settle(positions: readonly number[], results: readonly IndexedShardResult[], out: IndexedWriteResult[], attempt: number, keyAt: (i: number) => string, optimistic: ReadonlySet<number> = new Set()): number[] {
    const again: number[] = [];
    let failure: (IndexPending | IndexContended) | null = null;
    // Every row's outcome first: a row whose index is late does not hide the versions of the others.
    positions.forEach((i, j) => {
      const r = results[j]!;
      if (r.refused !== undefined && (optimistic.has(i) || attempt < WRITE_ATTEMPTS)) return void again.push(i);
      if (r.refused !== undefined) return void (failure ??= new IndexContended(keyAt(i), r.refused));
      out[i] = { ok: r.ok, version: r.version };
      if (r.indexed === false) failure ??= new IndexPending(keyAt(i), r.version);
    });
    if (failure) throw Object.assign(failure, { results: [...out] });
    return again;
  }

  /** Reserves the unique values of these rows, each in one call per index shard. */
  private async reserveAll(rows: readonly { key: string, row: RowShape }[], indexes = this.globals.filter((ix) => ix.unique)): Promise<({ tokens: Record<string, number> } | { conflict: string })[]> {
    const wanted: { row: number; e: EntryAddress }[] = [];
    rows.forEach(({ row }, i) => {
      for (const ix of indexes) {
        const e = entryOf(this.schema, ix, row);
        if (e) wanted.push({ row: i, e });
      }
    });
    const out: ({ tokens: Record<string, number> } | { conflict: string })[] = rows.map(() => ({ tokens: {} }));
    let todo = wanted;
    for (let attempt = 1; todo.length > 0; attempt++) {
      const answers = new Array<ReserveAnswer>(todo.length);
      for (const group of await this.index.call(todo.map((w) => w.e.route), "indexReserve", todo.map((w) => ({ entry: w.e.entry, owner: rows[w.row]!.key })))) group.positions.forEach((p, k) => (answers[p] = group.result[k] as ReserveAnswer));
      const again: typeof todo = [];
      todo.forEach((w, k) => {
        const a = answers[k]!;
        const slot = out[w.row]!;
        if ("conflict" in slot) return;
        if ("reserved" in a) slot.tokens[w.e.index] = a.reserved;
        else if ("taken" in a) out[w.row] = { conflict: w.e.index };
        else if (attempt < RESERVE_ATTEMPTS) again.push(w);
        else throw new IndexContended(rows[w.row]!.key, w.e.index);
      });
      todo = again;
      if (todo.length) await sleep(20 * 2 ** attempt * (0.5 + Math.random()));
    }
    return out;
  }

  private globalIndex(name: string): GlobalIndexInfo {
    const ix = this.globals.find((g) => g.name === name);
    if (!ix) throw new Error(`no global index ${name}`);
    return ix;
  }

  /** A condition with its value encoded as rows store it, checked against the column's type. */
  private encodeCondition(c: Condition): Condition {
    const type = this.schema.columns[c.column as keyof Row & string];
    if (!type) throw new Error(`no column ${c.column}`);
    if (c.op === "isNull" || c.op === "notNull" || c.op === "prefix" || c.op === "contains") return c;
    if (type === "json") throw new Error(`json column ${c.column} cannot be compared`);
    return { column: c.column, op: c.op, value: encodeValue(this.schema, c.column, c.value) };
  }
}

function decodeRangeCursor(raw: string, expectedDir: "asc" | "desc", segments: readonly { readonly lo: string; readonly hi: string | null }[]): RangeCursorState {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error("not a cursor of this ordered index");
  }
  const obj = (parsed ?? {}) as { dir?: unknown; seg?: unknown; lo?: unknown; after?: unknown; hi?: unknown };
  if (obj.dir !== expectedDir || typeof obj.seg !== "number" || !Number.isInteger(obj.seg) || obj.seg < 0 || obj.seg >= segments.length) {
    throw new Error("not a cursor of this ordered index");
  }
  if (obj.dir === "asc") {
    if (typeof obj.lo !== "string" || (obj.after !== null && typeof obj.after !== "string")) throw new Error("not a cursor of this ordered index");
    return { dir: "asc", seg: obj.seg, lo: obj.lo, after: obj.after };
  }
  if (obj.hi !== null && typeof obj.hi !== "string") throw new Error("not a cursor of this ordered index");
  return { dir: "desc", seg: obj.seg, hi: obj.hi };
}

/**
 * The client of the indexed table `name`: `namespace` is the binding of an IndexedTable class,
 * `indexNamespace` the binding of its GlobalIndex class, `schema` the table both declare.
 */
export function indexedTable<T extends Rpc.DurableObjectBranded, I extends Rpc.DurableObjectBranded, Row extends RowShape, C extends Commands<Row> = {}>(
  namespace: DurableObjectNamespace<T>,
  indexNamespace: DurableObjectNamespace<I>,
  name: string,
  schema: TableSchema<Row>,
  options: TableClientOptions<C> = {},
): IndexedTableClient<Row, C> {
  return new IndexedTableClient<Row, C>(namespace as never, indexNamespace as never, name, schema, options);
}
