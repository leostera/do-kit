// The row side of an IndexedTable (RFD0003, specs/indexed-write.ts): a sharded table that writes the
// index changes of every row write to an outbox in the same transaction, delivers them to the index
// shards before the write returns, and fences the reservation tokens of unique values.
import { keyHash, sharded } from "../sharded/index.js";
import type { Untyped } from "../table/client.js";
import { ShardedTable } from "../table/index.js";
import type { ApplyOutcome, RowShape, Versioned, WriteResult } from "../table/schema.js";
import { addressKey, entriesOf, entryOf, globalIndexes, indexIdOfRoute, indexNameOfId, rangeTreeName, routeRangeOf, type GlobalIndexInfo, type ApplyAnswer, type IndexOp, type IndexStatus, type ResolveAnswer, type StoredOp } from "./entries.js";

const OUTBOX = "indexed_outbox";
/** The global indexes this shard has seen, and how far each is built over the rows it had before it. */
const GLOBALS = "indexed_globals";
/** Rows a backfill could not put in a unique index: another row has their value. */
const DUPLICATES = "indexed_duplicates";
/** Ids of global indexes the schema no longer has (dropped or redefined), until the index shards drop their entries. */
const DROPS = "indexed_drops";
/** Rows a backfill reads at a time, and pages per alarm. */
const BACKFILL_ROWS = 200;
const BACKFILL_PAGES = 10;
const FENCES = "indexed_fences";
/** How soon the alarm delivers what a write could not, after it started. */
const DELIVERY_RETRY_MS = 2_000;
/**
 * How far ahead a write asks for the alarm, in case it never gets to deliver what it wrote (a
 * crash right after its transaction). Far enough that a shard taking writes sets its alarm now
 * and then, not with every write; a delivery that fails asks for it DELIVERY_RETRY_MS ahead.
 */
const SAFETY_ALARM_MS = 30_000;
/** Outbox entries the alarm picks up at a time. */
const DELIVERY_BATCH = 200;
/**
 * Deliveries are coalesced: writes queue their outbox entries, and up to MAX_SENDS calls to the
 * index shards send what is queued, up to SEND_BATCH entries each. Under load, one call carries
 * the entries of many writes.
 */
const MAX_SENDS = 4;
/** Fences read a statement while a dropped index's are deleted, and windows a call. */
const FENCE_WINDOW = 250;
const FENCE_WINDOWS = 20;
/** A delivery call that has not answered in this long fails, and frees its slot. */
const SEND_TIMEOUT_MS = 10_000;
/** Outbox entries one alarm delivers at most: a backlog goes over several alarms. */
const ALARM_DELIVERIES = 1_000;
const SEND_BATCH = 500;

/** A delivery a write waits for. */
interface Waiter {
  readonly promise: Promise<void>;
  resolve(): void;
  reject(error: unknown): void;
}
function waiter(): Waiter {
  let resolve!: () => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<void>((res, rej) => ((resolve = res), (reject = rej)));
  // A write that stopped waiting (IndexPending) leaves nobody to see the failure: the alarm retries.
  promise.catch(() => {});
  return { promise, resolve, reject };
}
const CLEANUP_BATCH = 250;
/** Ids per `IN (…)`: SQLite in a Durable Object takes at most 100 bound parameters. */
const IDS_PER_QUERY = 90;

/** `ids` in slices that fit one query. */
function slices<T>(ids: readonly T[]): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < ids.length; i += IDS_PER_QUERY) out.push(ids.slice(i, i + IDS_PER_QUERY));
  return out;
}
const marks = (ids: readonly unknown[]) => ids.map(() => "?").join(", ");

/** What the client sends with a write: a reservation token per unique index it reserved. */
export interface WriteTokens {
  readonly tokens?: Readonly<Record<string, number>>;
}

/** A write's result on the row shard: `indexed` false when its entries were not all delivered in time. */
export type IndexedShardResult = WriteResult & { readonly indexed?: boolean };
export type IndexedApplyShardResult<R = unknown> = ApplyOutcome<R> & { readonly indexed?: boolean };

/** The write in progress on this shard (synchronous: one at a time). */
interface Batch {
  readonly tokens: ReadonlyMap<string, Readonly<Record<string, number>>>;
  /** Consistent outbox ids written, per key. */
  readonly ops: Map<string, number[]>;
  /** Eventual outbox ids written (sent in background without holding the caller). */
  readonly eventualOps: number[];
}

/**
 * Extend with `protected table = defineTable({ ..., globalIndexes })`, `nodes()` (this class's
 * binding) and `indexNodes()` (the binding of its GlobalIndex class). The client
 * (`indexedTable()`) reserves unique values, writes, looks up and lists.
 *
 * Custom transactional methods that write rows use `indexedTransact`, not `transact`: it delivers
 * the writes' index changes before returning. A custom write that changes a unique column's value
 * is refused (`refused: index`): those go through the client, which reserves first.
 *
 * Subclasses that override `afterClone` or `cleanupForeign` must call `super`. `onAlarm` is the
 * app's own: deliveries and builds run apart from it, whether it calls super or throws.
 */
export abstract class IndexedTable<Env, Row extends RowShape> extends ShardedTable<Env, Row> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    // Index shards reach row shards with a client of their own, which knows no routeOf.
    if (!this.routesByKey()) throw new Error("an IndexedTable routes rows by their keys: routeOf is not supported");
  }

  /** The binding of the GlobalIndex class holding this table's global indexes. */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  protected abstract indexNodes(): DurableObjectNamespace<any>;
  /** How long a write waits for its index entries before it returns `IndexPending`. */
  protected indexWaitMs = 5_000;

  private indexMigrated = false;
  private batch: Batch | null = null;
  private indexClient: Untyped | null = null;
  private readonly rangeClients = new Map<string, Untyped>();
  /** Outbox entries queued or being sent, and who waits for them. */
  private readonly waiting = new Map<number, Waiter>();
  /** Outbox entries queued, not sent yet, oldest first. */
  private readonly queued: number[] = [];
  /** Calls to the index shards in flight. */
  private sends = 0;
  private wakeAt: number | null = null;

  // ---- Called by GlobalIndex ----

  /**
   * Whether row `key` has an entry a reservation is pending for. If not, fences `token`, so no
   * write carrying it (or an older one) lands afterwards.
   */
  async indexResolve(keys: readonly string[], payloads: readonly { readonly route: string, readonly entry: string, readonly token: number }[]): Promise<ResolveAnswer[]> {
    this.migrate();
    return this.transact(keys, () =>
      keys.map((key, i) => {
        const { route, entry, token } = payloads[i]!;
        const current = this.getRow(key);
        if (current && entriesOf(this.table, current.row).has(addressKey({ route, entry }))) return { committed: true, version: current.version, row: current.row };
        this.raiseFence(key, route, entry, token);
        return { committed: false, version: current?.version ?? 0 };
      }),
    );
  }

  // ---- Writes ----

  /**
   * Like `transact`, for custom methods that write rows: delivers their index changes before it
   * returns, and throws `IndexPending` if that takes longer than `indexWaitMs` (the rows are
   * written; the alarm goes on delivering).
   */
  protected async indexedTransact<R>(keys: readonly string[], fn: () => R): Promise<R> {
    this.migrate();
    await this.wake(Date.now() + SAFETY_ALARM_MS);
    const { result, ops, eventualOps } = await this.transact(keys, () => this.inBatch(new Map(), fn));
    if (eventualOps.length) void this.deliver(eventualOps).catch((error) => console.error(JSON.stringify({ event: "index-delivery-failed", node: this.nodeLabel(), error: String(error) })));
    const ids = [...ops.values()].flat();
    if (ids.length && !(await this.deliverWithin(ids, this.indexWaitMs))) {
      await this.wake(Date.now() + DELIVERY_RETRY_MS);
      throw new Error("IndexPending: rows written, index entries still being delivered");
    }
    return result;
  }

  protected override async applyBatch(keys: readonly string[], run: () => ApplyOutcome<unknown>[]): Promise<IndexedApplyShardResult[]> {
    this.migrate();
    await this.wake(Date.now() + SAFETY_ALARM_MS);
    const { result, ops, eventualOps } = await this.transact(keys, () => this.inBatch(new Map(), run));
    if (eventualOps.length) void this.deliver(eventualOps).catch((error) => console.error(JSON.stringify({ event: "index-delivery-failed", node: this.nodeLabel(), error: String(error) })));
    const ids = [...ops.values()].flat();
    const delivered = ids.length === 0 || (await this.deliverWithin(ids, this.indexWaitMs));
    if (!delivered) await this.wake(Date.now() + DELIVERY_RETRY_MS);
    return result.map((r, i) => (r.ok && ops.has(keys[i]!) ? { ...r, indexed: delivered } : r));
  }

  protected override async writeBatch(keys: readonly string[], payloads: readonly unknown[] | null, write: () => WriteResult[]): Promise<IndexedShardResult[]> {
    this.migrate();
    // Before the transaction: an outbox left by a crash right after it is delivered by the alarm.
    await this.wake(Date.now() + SAFETY_ALARM_MS);
    const tokens = new Map<string, Readonly<Record<string, number>>>();
    keys.forEach((key, i) => tokens.set(key, (payloads?.[i] as WriteTokens | undefined)?.tokens ?? {}));
    const { result, ops, eventualOps } = await this.transact(keys, () => this.inBatch(tokens, write));
    if (eventualOps.length) void this.deliver(eventualOps).catch((error) => console.error(JSON.stringify({ event: "index-delivery-failed", node: this.nodeLabel(), error: String(error) })));
    const ids = [...ops.values()].flat();
    const delivered = ids.length === 0 || (await this.deliverWithin(ids, this.indexWaitMs));
    // Not delivered in time: the alarm takes over soon, not at the safety alarm's time.
    if (!delivered) await this.wake(Date.now() + DELIVERY_RETRY_MS);
    return result.map((r, i) => (r.ok && ops.has(keys[i]!) ? { ...r, indexed: delivered } : r));
  }

  private inBatch<R>(tokens: ReadonlyMap<string, Readonly<Record<string, number>>>, fn: () => R): { result: R; ops: Map<string, number[]>; eventualOps: number[] } {
    this.batch = { tokens, ops: new Map(), eventualOps: [] };
    try {
      return { result: fn(), ops: this.batch.ops, eventualOps: this.batch.eventualOps };
    } finally {
      this.batch = null;
    }
  }

  protected override watchesRows(): boolean {
    return true;
  }

  protected override keepsGlobalIndexes(): boolean {
    return true;
  }

  /** A unique value the row takes needs a reservation token above the fence. */
  protected override refuseRowWrite(key: string, before: Row | null, after: Row | null): string | null {
    if (!after) return null;
    for (const ix of this.uniqueIndexes()) {
      const next = entryOf(this.table, ix, after);
      if (!next) continue;
      const prev = before ? entryOf(this.table, ix, before) : null;
      if (prev && addressKey(prev) === addressKey(next)) continue;
      const token = this.batch?.tokens.get(key)?.[ix.name];
      if (token === undefined || token <= this.fence(key, next.route, next.entry)) return ix.name;
    }
    return null;
  }

  /** Appends the row's index changes to the outbox: a put for each entry it has, a remove for each it lost. */
  protected override rowWritten(key: string, before: Row | null, after: Row | null, version: number): void {
    // A write settles what a backfill found: its own reservations decide from here on.
    if (this.hasDuplicates) {
      this.store.exec(`DELETE FROM ${DUPLICATES} WHERE key = ?`, key);
      this.hasDuplicates = this.store.exec(`SELECT 1 FROM ${DUPLICATES} LIMIT 1`).toArray().length > 0;
    }
    const had = entriesOf(this.table, before);
    const has = entriesOf(this.table, after);
    const tokens = this.batch?.tokens.get(key) ?? {};
    const unique = new Set(this.uniqueIndexes().map((ix) => ix.name));
    const ops: StoredOp[] = [];
    for (const [id, e] of has) {
      let token: number | null = null;
      const given = tokens[e.index];
      if (unique.has(e.index) && given !== undefined && given > this.fence(key, e.route, e.entry)) {
        token = given;
        // Used: an older write carrying it, or an older token, cannot land after this one.
        this.raiseFence(key, e.route, e.entry, given);
      }
      // No copy of the row: it is read when the put is sent (see send).
      ops.push({ kind: "put", route: e.route, entry: e.entry, owner: key, version, token });
      had.delete(id);
    }
    for (const e of had.values()) ops.push({ kind: "remove", route: e.route, entry: e.entry, owner: key, version });
    const now = Date.now();
    const hash = keyHash(key);
    const eventual = this.eventualIndexIds();
    const consistentIds: number[] = [];
    for (const op of ops) {
      const id = this.store.exec<{ id: number }>(`INSERT INTO ${OUTBOX} (key, hash, op, at) VALUES (?, ?, ?, ?) RETURNING id`, key, hash, JSON.stringify(op), now).one().id;
      if (this.batch && eventual.has(indexIdOfRoute(op.route))) this.batch.eventualOps.push(id);
      else consistentIds.push(id);
    }
    if (this.batch && consistentIds.length) this.batch.ops.set(key, [...(this.batch.ops.get(key) ?? []), ...consistentIds]);
  }

  // ---- Delivery ----

  /** Delivers these outbox entries; true if they all were within `ms` (they go on being delivered either way). */
  private async deliverWithin(ids: readonly number[], ms: number): Promise<boolean> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const delivery = this.deliver(ids).then(
      () => true,
      (error) => {
        console.error(JSON.stringify({ event: "index-delivery-failed", node: this.nodeLabel(), error: String(error) }));
        return false;
      },
    );
    const timeout = new Promise<boolean>((resolve) => (timer = setTimeout(() => resolve(false), ms)));
    const done = await Promise.race([delivery, timeout]);
    clearTimeout(timer);
    return done;
  }

  /** Delivers these outbox entries: queues them (once), and resolves when every one is applied. */
  private deliver(ids: readonly number[]): Promise<void> {
    const waits = ids.map((id) => {
      let w = this.waiting.get(id);
      if (!w) {
        this.waiting.set(id, (w = waiter()));
        this.queued.push(id);
      }
      return w.promise;
    });
    this.pump();
    return Promise.all(waits).then(() => undefined);
  }

  /** Starts sends while there is something queued and room for another call. */
  private pump(): void {
    while (this.sends < MAX_SENDS && this.queued.length > 0) {
      const batch = this.queued.splice(0, SEND_BATCH);
      this.sends++;
      void this.send(batch).finally(() => {
        this.sends--;
        this.pump();
      });
    }
  }

  /**
   * One call: sends these entries to their index shards, and deletes them once applied. A call
   * that doesn't answer within SEND_TIMEOUT_MS fails, and frees its slot: the entries stay in the
   * outbox for the alarm (applying one twice changes nothing).
   */
  private async send(ids: readonly number[]): Promise<void> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_, reject) => (timer = setTimeout(() => reject(new Error(`index delivery did not answer in ${SEND_TIMEOUT_MS} ms`)), SEND_TIMEOUT_MS)));
    try {
      await Promise.race([this.sendOnce(ids), timeout]);
    } catch (error) {
      for (const id of ids) this.waiting.get(id)?.reject(error);
    } finally {
      clearTimeout(timer);
      for (const id of ids) this.waiting.delete(id);
    }
  }

  private async sendOnce(ids: readonly number[]): Promise<void> {
    try {
      const rows = slices(ids).flatMap((part) => this.store.exec<{ id: number; op: string }>(`SELECT id, op FROM ${OUTBOX} WHERE id IN (${marks(part)})`, ...part).toArray());
      if (rows.length) {
        const ops = this.onTheWire(rows.map((r) => JSON.parse(r.op) as StoredOp));
        if (ops.length) {
          const rangeIds = this.rangeIndexIds();
          const hashOps: IndexOp[] = [];
          const rangeOps = new Map<string, IndexOp[]>();
          for (const op of ops) {
            const id = indexIdOfRoute(op.route);
            if (!rangeIds.has(id)) hashOps.push(op);
            else {
              let list = rangeOps.get(id);
              if (!list) rangeOps.set(id, (list = []));
              list.push(op);
            }
          }
          const tasks: Promise<void>[] = [];
          if (hashOps.length) {
            tasks.push(
              (async () => {
                for (const group of await this.indexShards().call(hashOps.map((op) => op.route), "indexApply", hashOps)) {
                  (group.result as ApplyAnswer[]).forEach((answer, j) => {
                    const op = hashOps[group.positions[j]!]!;
                    if (answer && op.kind === "put" && op.backfill) this.hasDuplicates = true;
                    if (answer && op.kind === "put" && op.backfill) this.store.exec(`INSERT OR REPLACE INTO ${DUPLICATES} (ix, key, owner) VALUES (?, ?, ?)`, indexNameOfId(indexIdOfRoute(op.route)), op.owner, answer.taken);
                  });
                }
              })(),
            );
          }
          for (const [id, rOps] of rangeOps) {
            tasks.push(this.rangeIndexShards(id).call(rOps.map((op) => op.entry), "indexRangeApply", rOps).then(() => undefined));
          }
          await Promise.all(tasks);
        }
        // Not fenced by a split: a copy drops the outbox it gets (see afterClone), so a delete
        // the copy misses changes nothing.
        for (const part of slices(rows.map((r) => r.id))) this.store.exec(`DELETE FROM ${OUTBOX} WHERE id IN (${marks(part)})`, ...part);
      }
      // Entries not found were delivered already (by an earlier send).
      for (const id of ids) this.waiting.get(id)?.resolve();
    } catch (error) {
      for (const id of ids) this.waiting.get(id)?.reject(error);
    }
  }

  /**
   * The changes to send for these outbox entries. A put goes with the row as it is now, if it is
   * still at the put's version. If a later write superseded it (or deleted the row), that write's
   * changes cover the entries: the put goes as a confirm of its token, or not at all.
   */
  private onTheWire(stored: readonly StoredOp[]): IndexOp[] {
    const rows = new Map<string, { row: RowShape; version: number } | null>();
    const out: IndexOp[] = [];
    const live = this.liveIndexIds();
    for (const op of stored) {
      // Of an index the schema no longer has: its entries are being dropped, not changed.
      if (!live.has(indexIdOfRoute(op.route))) continue;
      if (op.kind !== "put") {
        out.push(op);
        continue;
      }
      if (!rows.has(op.owner)) rows.set(op.owner, this.getRow(op.owner));
      const current = rows.get(op.owner)!;
      if (current && current.version === op.version) out.push({ ...op, row: current.row });
      else if (op.token !== null) out.push({ kind: "confirm", route: op.route, entry: op.entry, owner: op.owner, version: op.version, token: op.token });
    }
    return out;
  }

  /**
   * Delivers what writes left in the outbox: entries older than DELIVERY_RETRY_MS that no delivery
   * is sending (a write that crashed, or gave up waiting and failed). Younger entries belong to
   * writes still delivering them. Runs apart from the app's onAlarm (see layerAlarm).
   */
  protected override async layerAlarm(): Promise<void> {
    await super.layerAlarm();
    this.migrate();
    this.wakeAt = null;
    // This shard's own keys only. Entries of keys a split gave away went with the copy, which
    // sends them from the rows as they are now; this shard's rows of those keys stopped changing
    // at the split, and a put sent from one much later could bring back an entry its row has let
    // go of since.
    const [lo, hi] = this.ownedHashRange();
    let more = false;
    // Paged by id, past what this alarm has seen: entries still being sent are skipped, a page at a
    // time, instead of read again by every page (a backlog to an index that fails is all in flight).
    for (let sent = 0, after = 0; ; ) {
      if (sent >= ALARM_DELIVERIES) {
        more = true;
        break;
      }
      const old = Date.now() - DELIVERY_RETRY_MS;
      // In id order (`+hash` keeps SQLite off the hash's index, which would sort the whole range).
      const page = this.store.exec<{ id: number }>(`SELECT id FROM ${OUTBOX} WHERE id > ? AND at <= ? AND +hash >= ? AND +hash <= ? ORDER BY id LIMIT ?`, after, old, lo, hi, DELIVERY_BATCH).toArray().map((r) => r.id);
      if (page.length === 0) break;
      after = page[page.length - 1]!;
      sent += page.length;
      const ids = page.filter((id) => !this.waiting.has(id));
      if (ids.length === 0) continue;
      try {
        await this.deliver(ids);
      } catch (error) {
        console.error(JSON.stringify({ event: "index-delivery-failed", node: this.nodeLabel(), error: String(error) }));
        break;
      }
    }
    if (more) await this.wake(Date.now());
    if (!(await this.sendDrops())) await this.wake(Date.now() + DELIVERY_RETRY_MS);
    if (await this.backfill()) return void (await this.wake(Date.now()));
    // Whatever is still there: due once it is old enough (and in flight now, most likely).
    // The first entry by id, not by time: ids grow with time, so the wake is late by at most a
    // retry's wait, and reading it reads one entry (min(at) would read every one of the range).
    const oldest = this.store.exec<{ at: number }>(`SELECT at FROM ${OUTBOX} WHERE +hash >= ? AND +hash <= ? ORDER BY id LIMIT 1`, lo, hi).toArray()[0]?.at ?? null;
    if (oldest !== null) await this.wake(Math.max(oldest + DELIVERY_RETRY_MS, Date.now() + DELIVERY_RETRY_MS));
  }

  // ---- Global indexes added to a table that has rows ----

  /** How far this shard's global indexes are built, and the rows a unique one could not take. */
  async indexBuildStatus(): Promise<IndexStatus> {
    this.migrate();
    this.assertOwns([]);
    // Built once every page is read and delivered: a page still in the outbox may yet bring back
    // a duplicate, and the last page is read before it is delivered.
    const building = new Set(this.store.exec<{ name: string }>(`SELECT name FROM ${GLOBALS} WHERE done = 0`).toArray().map((r) => r.name));
    // Rows a rollback's code wrote are refreshed (their entries sent) a step at a time.
    if (this.rowsToRefresh()) for (const ix of globalIndexes(this.table)) building.add(ix.name);
    const [lo, hi] = this.ownedHashRange();
    for (const { op } of this.store.exec<{ op: string }>(`SELECT op FROM ${OUTBOX} WHERE hash >= ? AND hash <= ? AND op LIKE '%"backfill":true%'`, lo, hi)) {
      const stored = JSON.parse(op) as StoredOp;
      if (stored.kind === "put" && stored.backfill) building.add(indexNameOfId(indexIdOfRoute(stored.route)));
    }
    const duplicates = this.store.exec<{ ix: string; key: string; owner: string }>(`SELECT ix, key, owner FROM ${DUPLICATES} ORDER BY ix, key LIMIT 100`).toArray().filter((d) => this.owns(d.key)).map((d) => ({ index: d.ix, key: d.key, owner: d.owner }));
    return { building: [...building].sort(), duplicates };
  }

  /**
   * Builds the indexes added since this shard last saw the schema, over the rows it owns: a few
   * pages of rows, each row's entry put in the outbox and delivered like a write's. True if more
   * is left. A split copies how far each index got, and each side goes on over its own rows.
   */
  private async backfill(): Promise<boolean> {
    const indexes = new Map(globalIndexes(this.table).map((ix) => [ix.name, ix]));
    for (let page = 0; page < BACKFILL_PAGES; page++) {
      // Only indexes this code knows: a rollback's code leaves the others for the newer code.
      const next = this.store.exec<{ name: string; after: string | null }>(`SELECT name, after FROM ${GLOBALS} WHERE done = 0 ORDER BY name`).toArray().find((r) => indexes.has(r.name));
      if (!next) return false;
      const ix = indexes.get(next.name)!;
      const rows = this.ownedRowsAfter(next.after, BACKFILL_ROWS);
      const now = Date.now();
      const ids: number[] = [];
      for (const { row, version } of rows) {
        const e = entryOf(this.table, ix, row);
        if (!e) continue;
        const key = row[this.table.primaryKey] as string;
        const op: StoredOp = { kind: "put", route: e.route, entry: e.entry, owner: key, version, token: null, backfill: true };
        ids.push(this.store.exec<{ id: number }>(`INSERT INTO ${OUTBOX} (key, hash, op, at) VALUES (?, ?, ?, ?) RETURNING id`, key, keyHash(key), JSON.stringify(op), now).one().id);
      }
      if (rows.length < BACKFILL_ROWS) this.store.exec(`UPDATE ${GLOBALS} SET done = 1, after = NULL WHERE name = ?`, next.name);
      else this.store.exec(`UPDATE ${GLOBALS} SET after = ? WHERE name = ?`, rows.at(-1)!.row[this.table.primaryKey] as string, next.name);
      // Delivered before the next page, so the outbox stays small. One that fails is left to the alarm.
      if (ids.length) await this.deliver(ids).catch((error) => console.error(JSON.stringify({ event: "index-backfill-delivery-failed", node: this.nodeLabel(), error: String(error) })));
    }
    return this.store.exec(`SELECT 1 FROM ${GLOBALS} WHERE done = 0 LIMIT 1`).toArray().length > 0;
  }

  /**
   * Records the schema's global indexes, by id. One this shard has not seen is built over its rows,
   * unless the shard has none yet. One it saw that the schema no longer has (dropped, or redefined:
   * another id) has its entries dropped from the index shards.
   */
  private migrateGlobals(fresh: boolean): void {
    const recorded = this.tableExists(GLOBALS);
    this.store.exec(`CREATE TABLE IF NOT EXISTS ${GLOBALS} (name TEXT PRIMARY KEY NOT NULL, def TEXT NOT NULL, after TEXT, done INTEGER NOT NULL, id TEXT) WITHOUT ROWID`);
    if (!this.store.exec<{ name: string }>(`PRAGMA table_info(${GLOBALS})`).toArray().some((c) => c.name === "id")) this.store.exec(`ALTER TABLE ${GLOBALS} ADD COLUMN id TEXT`);
    this.store.exec(`CREATE TABLE IF NOT EXISTS ${DUPLICATES} (ix TEXT NOT NULL, key TEXT NOT NULL, owner TEXT NOT NULL, PRIMARY KEY (ix, key)) WITHOUT ROWID`);
    this.store.exec(`CREATE TABLE IF NOT EXISTS ${DROPS} (id TEXT PRIMARY KEY NOT NULL) WITHOUT ROWID`);
    const wanted = new Map(globalIndexes(this.table).map((ix) => [ix.name, ix]));
    // What this shard's entries were made with: recorded, or (a shard from before indexes were
    // recorded) the schema's indexes under their names, which were their ids then.
    const seen = recorded
      ? this.store.exec<{ name: string; id: string | null }>(`SELECT name, id FROM ${GLOBALS}`).toArray().map((r) => ({ name: r.name, id: r.id ?? r.name }))
      : fresh ? [] : [...wanted.keys()].map((name) => ({ name, id: name }));
    this.unknownGlobals = false;
    for (const { name, id } of seen) {
      if (wanted.get(name)?.id === id) {
        wanted.delete(name);
        continue;
      }
      // Code older than the schema that recorded it (a rollback): left alone, and the rows this
      // code writes are marked, so the newer code sends their entries (see refreshRow).
      if (this.schemaRollback() && !wanted.has(name)) {
        this.unknownGlobals = true;
        continue;
      }
      // Dropped, or redefined (built again, as a new one, under another id): its entries are dropped.
      this.store.exec(`DELETE FROM ${GLOBALS} WHERE name = ?`, name);
      this.store.exec(`DELETE FROM ${DUPLICATES} WHERE ix = ?`, name);
      this.store.exec(`INSERT OR IGNORE INTO ${DROPS} (id) VALUES (?)`, id);
    }
    // A shard with no rows yet (its first call) takes the indexes as built: they are as old as its table.
    for (const ix of wanted.values()) this.store.exec(`INSERT INTO ${GLOBALS} (name, def, after, done, id) VALUES (?, ?, NULL, ?, ?)`, ix.name, JSON.stringify([ix.columns, ix.unique, ix.partition]), fresh ? 1 : 0, ix.id);
    // The alarm builds what is new and drops what is gone (the first call of a deploy reaches every shard that is used).
    if (this.store.exec(`SELECT 1 FROM ${GLOBALS} WHERE done = 0 UNION ALL SELECT 1 FROM ${DROPS} LIMIT 1`).toArray().length > 0) void this.wake(Date.now()).catch(() => {});
  }

  /**
   * Tells every index shard to drop the entries of the indexes this shard saw go, and drops their
   * fences here. True if none is left. Every row shard that saw one go asks, and asking again
   * changes nothing. Sends of the index (from the outbox) are left out from here on (see onTheWire).
   */
  private async sendDrops(): Promise<boolean> {
    const ids = this.store.exec<{ id: string }>(`SELECT id FROM ${DROPS} ORDER BY id`).toArray().map((r) => r.id);
    for (const id of ids) {
      try {
        // Once an instance: the fences may take several calls, and the index shards dropped it.
        if (!this.dropsSent.has(id)) {
          await Promise.all([this.indexShards().scan("indexDrop", id), this.rangeIndexShards(id).wipe()]);
        }
        this.dropsSent.add(id);
      } catch (error) {
        console.error(JSON.stringify({ event: "index-drop-failed", node: this.nodeLabel(), index: id, error: String(error) }));
        return false;
      }
      if (!this.dropFences(id)) return false;
      this.store.exec(`DELETE FROM ${DROPS} WHERE id = ?`, id);
    }
    return true;
  }

  /**
   * Deletes a dropped index's fences, a window of FENCE_WINDOW rows at a time in rowid order (the
   * fences have no index by route, and a statement over all of them could be long), at most
   * FENCE_WINDOWS windows a call. True once none is left; the cursor is in memory, so a restart
   * starts over, at worst reading again what it read.
   */
  private dropFences(id: string): boolean {
    const [from, to] = routeRangeOf(id);
    for (let w = 0; w < FENCE_WINDOWS; w++) {
      const after = this.fenceCursor.get(id) ?? 0;
      const window = this.store.exec<{ rowid: number; route: string }>(`SELECT rowid, route FROM ${FENCES} WHERE rowid > ? ORDER BY rowid LIMIT ?`, after, FENCE_WINDOW).toArray();
      if (window.length === 0) {
        this.fenceCursor.delete(id);
        return true;
      }
      const gone = window.filter((f) => f.route >= from && f.route < to).map((f) => f.rowid);
      for (const part of slices(gone)) this.store.exec(`DELETE FROM ${FENCES} WHERE rowid IN (${marks(part)})`, ...part);
      this.fenceCursor.set(id, window.at(-1)!.rowid);
    }
    return false;
  }
  private readonly fenceCursor = new Map<string, number>();
  private readonly dropsSent = new Set<string>();

  /** The ids of the schema's global indexes. */
  private liveIndexIds(): ReadonlySet<string> {
    const schema = this.table;
    if (this.live?.schema !== schema) {
      const globals = globalIndexes(schema);
      this.live = {
        schema,
        ids: new Set(globals.map((ix) => ix.id)),
        rangeIds: new Set(globals.filter((ix) => ix.partition === 0).map((ix) => ix.id)),
        eventualIds: new Set(globals.filter((ix) => ix.consistency === "eventual").map((ix) => ix.id)),
      };
    }
    return this.live.ids;
  }
  private rangeIndexIds(): ReadonlySet<string> {
    void this.liveIndexIds();
    return this.live!.rangeIds;
  }
  private eventualIndexIds(): ReadonlySet<string> {
    void this.liveIndexIds();
    return this.live!.eventualIds;
  }
  private live: { schema: unknown; ids: ReadonlySet<string>; rangeIds: ReadonlySet<string>; eventualIds: ReadonlySet<string> } | null = null;

  private tableExists(name: string): boolean {
    return this.store.exec(`SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?`, name).toArray().length > 0;
  }

  // ---- Splits ----

  /**
   * The copy keeps the outbox entries of its own keys, and delivers them: it has those rows from
   * here on, and a put is sent with its row. The rest are the original's. Call `super.afterClone`.
   */
  private unknownGlobals = false;

  protected override keepsUnknownSchema(): boolean {
    return this.unknownGlobals;
  }

  /** A row a rollback's code wrote: its entries of every global index go in the outbox, as a build's would. */
  protected override refreshRow(key: string, current: Versioned<Row> | null): void {
    // Deleted: its entries are left, as a write the index never saw (lookups read the row).
    if (!current) return;
    const now = Date.now();
    for (const ix of globalIndexes(this.table)) {
      const e = entryOf(this.table, ix, current.row);
      if (!e) continue;
      const op: StoredOp = { kind: "put", route: e.route, entry: e.entry, owner: key, version: current.version, token: null, backfill: true };
      this.refreshed.push(this.store.exec<{ id: number }>(`INSERT INTO ${OUTBOX} (key, hash, op, at) VALUES (?, ?, ?, ?) RETURNING id`, key, keyHash(key), JSON.stringify(op), now).one().id);
    }
  }
  private refreshed: number[] = [];

  protected override afterBuildStep(): void {
    const ids = this.refreshed.splice(0);
    if (ids.length > 0) void this.deliver(ids).catch((error) => console.error(JSON.stringify({ event: "index-refresh-delivery-failed", node: this.nodeLabel(), error: String(error) })));
  }

  protected override forgetStorage(): void {
    this.indexMigrated = false;
    this.batch = null;
    this.live = null;
    this.uniques = null;
    this.hasDuplicates = true;
    this.wakeAt = null;
    super.forgetStorage();
  }

  protected override afterClone(owns: (key: string) => boolean): void {
    // The outbox entries of keys the copy doesn't own are left to cleanupForeign, a batch at a
    // time: walking a backlog here would hold up the claim. Deliveries send only owned entries.
    super.afterClone(owns);
  }

  /**
   * Drops the outbox entries and fences of keys given away: the copy has them (see afterClone). An
   * entry a write here is still sending stays until it is sent, and so do the rows given away, since
   * a put is sent with its row. Call `super.cleanupForeign`.
   */
  protected override cleanupForeign(owns: (key: string) => boolean, limit: number): number {
    this.migrate();
    const [lo, hi] = this.ownedHashRange();
    const given = this.store.exec<{ id: number }>(`SELECT id FROM ${OUTBOX} WHERE hash < ? OR hash > ? ORDER BY id LIMIT ?`, lo, hi, Math.min(limit, CLEANUP_BATCH)).toArray().map((r) => r.id);
    const idle = given.filter((id) => !this.waiting.has(id));
    for (const part of slices(idle)) this.store.exec(`DELETE FROM ${OUTBOX} WHERE id IN (${marks(part)})`, ...part);
    if (given.length > 0) return given.length; // not done: more to drop, or some still being sent

    const deleted = this.store.exec(`DELETE FROM ${FENCES} WHERE rowid IN (SELECT rowid FROM ${FENCES} WHERE hash < ? OR hash > ? LIMIT ?)`, lo, hi, Math.min(limit, CLEANUP_BATCH)).rowsWritten;
    return deleted + super.cleanupForeign(owns, limit);
  }

  // ---- Storage ----

  protected override migrate(): void {
    super.migrate();
    if (this.indexMigrated) return;
    // No outbox yet: this shard has never written a row with global indexes.
    const fresh = !this.tableExists(OUTBOX);
    this.store.exec(`CREATE TABLE IF NOT EXISTS ${OUTBOX} (id INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT NOT NULL, hash TEXT NOT NULL DEFAULT '', op TEXT NOT NULL, at INTEGER NOT NULL)`);
    // An outbox from before entries had their key's hash: filled in once.
    if (!this.store.exec<{ name: string }>(`PRAGMA table_info(${OUTBOX})`).toArray().some((c) => c.name === "hash")) this.store.exec(`ALTER TABLE ${OUTBOX} ADD COLUMN hash TEXT NOT NULL DEFAULT ''`);
    for (const { key } of this.store.exec<{ key: string }>(`SELECT DISTINCT key FROM ${OUTBOX} WHERE hash = ''`).toArray()) this.store.exec(`UPDATE ${OUTBOX} SET hash = ? WHERE key = ? AND hash = ''`, keyHash(key), key);
    this.store.exec(`CREATE INDEX IF NOT EXISTS ${OUTBOX}_hash ON ${OUTBOX} (hash)`);
    this.store.exec(`CREATE TABLE IF NOT EXISTS ${FENCES} (key TEXT NOT NULL, route TEXT NOT NULL, entry TEXT NOT NULL, hash TEXT NOT NULL, token INTEGER NOT NULL, PRIMARY KEY (key, route, entry))`);
    this.store.exec(`CREATE INDEX IF NOT EXISTS ${FENCES}_hash ON ${FENCES} (hash)`);
    this.migrateGlobals(fresh);
    this.indexMigrated = true;
  }

  private fence(key: string, route: string, entry: string): number {
    return this.store.exec<{ token: number }>(`SELECT token FROM ${FENCES} WHERE key = ? AND route = ? AND entry = ?`, key, route, entry).toArray()[0]?.token ?? 0;
  }

  private raiseFence(key: string, route: string, entry: string, token: number): void {
    this.store.exec(`INSERT INTO ${FENCES} (key, route, entry, hash, token) VALUES (?, ?, ?, ?, ?) ON CONFLICT (key, route, entry) DO UPDATE SET token = max(token, excluded.token)`, key, route, entry, keyHash(key), token);
  }

  private uniqueIndexes(): GlobalIndexInfo[] {
    // Per schema object: every write asks.
    const schema = this.table;
    if (this.uniques?.schema !== schema) this.uniques = { schema, indexes: globalIndexes(schema).filter((ix) => ix.unique) };
    return this.uniques.indexes;
  }
  private uniques: { schema: unknown; indexes: GlobalIndexInfo[] } | null = null;
  /** Whether a backfill left duplicates on record here: a write clears its key's only if so. */
  private hasDuplicates = true;

  private async wake(time: number): Promise<void> {
    if (this.wakeAt !== null && this.wakeAt <= time && this.wakeAt > Date.now()) return;
    // Remembered only once it is asked for: a failed ask must not make later ones look done.
    await this.scheduleAlarm(time);
    if (this.wakeAt === null || time < this.wakeAt || this.wakeAt <= Date.now()) this.wakeAt = time;
  }

  private indexShards(): Untyped {
    if (!this.indexClient) {
      let ns = this.indexNodes() as DurableObjectNamespace<Rpc.DurableObjectBranded>;
      const jurisdiction = this.ctx.id.jurisdiction as DurableObjectJurisdiction | undefined;
      if (jurisdiction) ns = ns.jurisdiction(jurisdiction);
      const options = this.stubOptions();
      this.indexClient = sharded(ns, this.objectName(), options ? { stubOptions: options } : {}) as unknown as Untyped;
    }
    return this.indexClient;
  }

  private rangeIndexShards(indexId: string): Untyped {
    let client = this.rangeClients.get(indexId);
    if (!client) {
      let ns = this.indexNodes() as DurableObjectNamespace<Rpc.DurableObjectBranded>;
      const jurisdiction = this.ctx.id.jurisdiction as DurableObjectJurisdiction | undefined;
      if (jurisdiction) ns = ns.jurisdiction(jurisdiction);
      const options = this.stubOptions();
      client = sharded(ns, rangeTreeName(this.objectName(), indexId), { range: true, ...(options ? { stubOptions: options } : {}) }) as unknown as Untyped;
      this.rangeClients.set(indexId, client);
    }
    return client;
  }

  private get store(): SqlStorage {
    return this.ctx.storage.sql;
  }
}
