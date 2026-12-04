// The index side of an IndexedTable (RFD0003, specs/indexed-write.ts): the entries of every global
// index of one table, on a sharded object of their own, routed by index name and partition values.
// Entries are derived from the rows: a row shard delivers them, and settles any reservation the
// index cannot decide alone.
import { keyHash, sharded, ShardedObject, type SplitTrigger } from "../sharded/index.js";
import type { Untyped } from "../table/client.js";
import { compareText, firstEncodedColumn, prefixUpperBound, readToEnd, type Condition, type RowShape, type SqlValue, type Versioned } from "../table/schema.js";
import {
  baseTableNameOf,
  indexIdOfRoute,
  isRangeTreeName,
  routeRangeOf,
  type ApplyAnswer,
  type IndexOp,
  type IndexPage,
  type IndexPageRequest,
  type RangeCount,
  type RangeCountRequest,
  type RangePage,
  type RangePageRequest,
  type ReserveAnswer,
  type ResolveAnswer,
} from "./entries.js";

const ENTRIES = "global_index_entries";
const PREFIX_COUNTS = "global_index_prefix_counts";
/** Recent put keys kept in memory on a range shard to detect append-heavy tail splits (RFD0012). */
const RECENT_PUTS = 64;
/** Rowid probes sampled to pick a split key on a large range shard without scanning. */
const SPLIT_PROBES = 128;
/** Small range shards read their owned keys directly up to this limit for an exact median. */
const EXACT_SPLIT_LIMIT = 512;
/**
 * Ids of indexes a table dropped (or redefined): their entries are deleted by the alarm, and a
 * change to one that comes late (from a deploy still rolling out) is ignored. Kept for good: a few
 * rows, one per index ever dropped.
 */
const DROPPED = "global_index_dropped";

const META = "global_index_meta";
const COLUMN = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;
/** Rounds of resolving one reservation before a reserve answers "contended". */
const RESOLVE_ROUNDS = 2;
const CLEANUP_BATCH = 250;
/** Stale reservations resolved per alarm. */
const RESOLVE_BATCH = 50;

/**
 * One entry, as stored. `pending`: the newest reservation token not yet confirmed. `issued`: the
 * newest token issued to `owner` for it. `removed`: the owner's row let go of it at version
 * `floor` (older changes are ignored). `fenced`: every token issued to `owner` is fenced on its row
 * shard, so the entry may pass to another row.
 */
type Entry = {
  route: string;
  entry: string;
  owner: string;
  version: number;
  row: string | null;
  pending: number | null;
  issued: number;
  removed: number;
  floor: number;
  fenced: number;
  at: number;
};

/** What `indexStats` reports, for tests and operators. */
export interface GlobalIndexStats {
  readonly entries: number;
  readonly pending: number;
  readonly removed: number;
  readonly resolved: { readonly committed: number; readonly aborted: number };
  readonly applied: number;
  readonly ignored: number;
}

/**
 * Extend with `nodes()` (this class's binding) and `rowNodes()` (the IndexedTable's binding):
 *
 *     export class UserIndexes extends GlobalIndex<Env> {
 *       protected nodes() { return this.env.USER_INDEXES; }
 *       protected rowNodes() { return this.env.USERS; }
 *     }
 *
 * Subclasses that override `cleanupForeign` must call `super`. `onAlarm` is the app's own: the
 * index's work runs apart from it.
 */
export abstract class GlobalIndex<Env> extends ShardedObject<Env, never> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    // Entries are routed by their index route, by the table's clients: a routeOf here would misplace them.
    if (!this.routesByKey()) throw new Error("a GlobalIndex routes entries by their index route: routeOf is not supported");
  }

  /** The binding of the IndexedTable whose rows this indexes. */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  protected abstract rowNodes(): DurableObjectNamespace<any>;
  /** How long a reservation may stay pending before the alarm asks its row shard. */
  protected reservationTimeoutMs = 30_000;
  /** How long an entry a row let go of is kept, so a late older change cannot bring it back. */
  protected tombstoneMs = 60 * 60_000;
  /** Entries of dropped indexes one alarm deletes, at most; the next alarm goes on. */
  protected dropBatch = 2_000;

  private migrated = false;
  private rowClient: Untyped | null = null;
  private cachedRangeRoute: string | null = null;
  private readonly recentPuts: string[] = [];
  /** Reservations being resolved: one question per entry at a time. */
  private readonly resolving = new Map<string, Promise<void>>();
  private wakeAt: number | null = null;
  private stats = { committed: 0, aborted: 0, applied: 0, ignored: 0 };

  protected override rangeSplit(name: string): boolean {
    return isRangeTreeName(name);
  }

  // ---- Called by the client and by row shards ----

  /** Reserves unique values for their rows: a token, or the row that has the value, or "contended". */
  async indexReserve(routes: readonly string[], payloads: readonly { readonly entry: string; readonly owner: string }[]): Promise<ReserveAnswer[]> {
    this.migrate();
    return Promise.all(routes.map((route, i) => this.reserve(route, payloads[i]!.entry, payloads[i]!.owner)));
  }

  /** Applies changes delivered by row shards, idempotently and by version. */
  async indexApply(routes: readonly string[], ops: readonly IndexOp[]): Promise<ApplyAnswer[]> {
    this.migrate();
    const now = Date.now();
    const answers = await this.transact(routes, () => ops.map((op) => this.apply(op, now)));
    if (ops.some((op) => op.kind === "remove")) await this.wake(now + this.tombstoneMs);
    return answers;
  }

  /**
   * Drops every entry of the index with this id, which its table no longer has. Sent by the row
   * shards (each that saw it go) to every index shard; the alarm deletes the entries.
   */
  async indexDrop(id: string): Promise<void> {
    this.migrate();
    this.db.exec(`INSERT OR IGNORE INTO ${DROPPED} (id, at) VALUES (?, ?)`, id, Date.now());
    this.dropped = null;
    if (this.hasDroppedEntries()) await this.wake(Date.now());
  }

  /** The rows of unique entries (null: none, or only reserved). */
  async indexLookup(routes: readonly string[], payloads: readonly { readonly entry: string }[]): Promise<(Versioned<RowShape> | null)[]> {
    this.migrate();
    this.assertOwns(routes);
    return routes.map((route, i) => {
      const e = this.get(route, payloads[i]!.entry);
      return e && !e.removed && e.version > 0 ? { row: JSON.parse(e.row!) as RowShape, version: e.version } : null;
    });
  }

  /** One page of the entries of one partition, in entry order. */
  async indexPage(routes: readonly string[], payloads: readonly IndexPageRequest[]): Promise<IndexPage[]> {
    this.migrate();
    this.assertOwns(routes);
    return routes.map((route, i) => this.page(route, payloads[i]!));
  }

  /** Applies changes delivered by row shards to a range-split (`partition: 0`) global index. */
  async indexRangeApply(entries: readonly string[], ops: readonly IndexOp[]): Promise<ApplyAnswer[]> {
    this.migrate();
    const now = Date.now();
    const answers = await this.transact(entries, () => ops.map((op) => this.apply(op, now)));
    if (ops.some((op) => op.kind === "remove")) await this.wake(now + this.tombstoneMs);
    return answers;
  }

  /** One page of a range-split (`partition: 0`) global index, within `[lo, hi)`. */
  async indexRangePage(probes: readonly string[], payloads: readonly RangePageRequest[]): Promise<RangePage[]> {
    this.migrate();
    const below = payloads[0]?.direction === "desc";
    this.assertRangeOwns(probes, below);
    return payloads.map((req) => this.rangePage(req));
  }

  /** Counts live entries in `[lo, hi)` on this range-split index shard. */
  async indexRangeCount(probes: readonly string[], payloads: readonly RangeCountRequest[]): Promise<RangeCount[]> {
    this.migrate();
    this.assertRangeOwns(probes, false);
    const [shardLo, shardHi] = this.ownedKeyRange()!;
    return payloads.map((req) => ({ count: this.countOwnedRange(req.route, req.lo, req.hi, req.prefixCol0, shardLo, shardHi), shardLo, shardHi }));
  }

  /** Counts, for tests and operators. */
  async indexStats(): Promise<GlobalIndexStats> {
    this.migrate();
    this.assertOwns([]);
    const range = this.ownedKeyRange();
    if (range) {
      const [lo, hi] = range;
      const n = (where: string) =>
        (hi === null
          ? this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE entry >= ? AND ${where}`, lo)
          : this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE entry >= ? AND entry < ? AND ${where}`, lo, hi)
        ).one().n;
      const { committed, aborted, applied, ignored } = this.stats;
      return { entries: n("removed = 0 AND version > 0"), pending: n("pending IS NOT NULL"), removed: n("removed = 1"), resolved: { committed, aborted }, applied, ignored };
    }
    const [lo, hi] = this.ownedHashRange();
    const n = (where: string) => this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE hash >= ? AND hash <= ? AND ${where}`, lo, hi).one().n;
    const { committed, aborted, applied, ignored } = this.stats;
    return { entries: n("removed = 0 AND version > 0"), pending: n("pending IS NOT NULL"), removed: n("removed = 1"), resolved: { committed, aborted }, applied, ignored };
  }

  // ---- Reservations ----

  private async reserve(route: string, entry: string, owner: string): Promise<ReserveAnswer> {
    for (let round = 0; ; round++) {
      const now = Date.now();
      // Before the transaction, as a row shard's outbox does: a reservation is never stored without
      // the alarm that resolves it, if its writer never writes (asking may fail, or never come).
      await this.wake(now + this.reservationTimeoutMs);
      const decided = await this.transact([route], (): ReserveAnswer | { resolve: { owner: string; token: number } } => {
        const e = this.get(route, entry);
        const fresh = (): ReserveAnswer => {
          const token = this.nextToken();
          this.db.exec(
            `INSERT INTO ${ENTRIES} (route, entry, hash, owner, version, row, pending, issued, removed, floor, fenced, at) VALUES (?, ?, ?, ?, 0, NULL, ?, ?, 0, 0, 0, ?) ` +
              `ON CONFLICT (route, entry) DO UPDATE SET owner = excluded.owner, version = 0, row = NULL, pending = excluded.pending, issued = excluded.issued, removed = 0, floor = 0, fenced = 0, at = excluded.at`,
            route, entry, keyHash(route), owner, token, token, now,
          );
          return { reserved: token };
        };
        if (!e) return fresh();
        if (e.owner === owner) {
          const token = this.nextToken();
          this.db.exec(`UPDATE ${ENTRIES} SET pending = ?, issued = ?, fenced = 0, at = ? WHERE route = ? AND entry = ?`, token, token, now, route, entry);
          return { reserved: token };
        }
        // Another row's. It passes on only once that row let go of it and every token it was
        // issued is fenced: a write still in flight with one must not land after the hand-over.
        if (e.removed && e.pending === null && e.fenced) return fresh();
        if (!e.removed && e.pending === null && e.version > 0) return { taken: e.owner };
        return { resolve: { owner: e.owner, token: e.issued } };
      });
      if (!("resolve" in decided)) return decided;
      if (round >= RESOLVE_ROUNDS) return { contended: true };
      await this.resolve(route, entry, decided.resolve.owner, decided.resolve.token);
    }
  }

  /** Asks the row shard of `owner` whether its row has the entry, and applies the answer. */
  private resolve(route: string, entry: string, owner: string, token: number): Promise<void> {
    const id = `${route} ${entry}`;
    const running = this.resolving.get(id);
    if (running) return running;
    const done = (async () => {
      const [answer] = (await this.rows().call([owner], "indexResolve", [{ route, entry, token }]))[0]!.result as ResolveAnswer[];
      await this.transact([route], () => this.settle(route, entry, owner, token, answer!));
    })().finally(() => this.resolving.delete(id));
    this.resolving.set(id, done);
    return done;
  }

  private settle(route: string, entry: string, owner: string, token: number, answer: ResolveAnswer): void {
    const e = this.get(route, entry);
    if (!e || e.owner !== owner) return;
    if (answer.committed) {
      this.stats.committed++;
      const pending = e.pending !== null && e.pending <= token ? null : e.pending;
      if (answer.version > e.version && answer.version > e.floor) this.db.exec(`UPDATE ${ENTRIES} SET pending = ?, version = ?, row = ?, removed = 0, at = ? WHERE route = ? AND entry = ?`, pending, answer.version, JSON.stringify(answer.row), Date.now(), route, entry);
      else this.db.exec(`UPDATE ${ENTRIES} SET pending = ? WHERE route = ? AND entry = ?`, pending, route, entry);
      return;
    }
    // Every token up to `token` is fenced; one issued since is still to be resolved.
    if (token < e.issued) return;
    this.stats.aborted++;
    this.db.exec(`UPDATE ${ENTRIES} SET pending = NULL, removed = 1, row = NULL, fenced = 1, floor = max(floor, ?), at = ? WHERE route = ? AND entry = ?`, answer.version, Date.now(), route, entry);
  }

  // ---- Delivered changes ----

  private apply(op: IndexOp, now: number): ApplyAnswer {
    if (this.droppedIds().has(indexIdOfRoute(op.route))) {
      this.stats.ignored++;
      return null;
    }
    return this.applied(op, now) ?? null;
  }

  private applied(op: IndexOp, now: number): ApplyAnswer | void {
    const isRange = this.ownedKeyRange() !== null;
    if (isRange) this.cachedRangeRoute = op.route;
    const e = this.get(op.route, op.entry);
    const wasLive = Boolean(e && !e.removed && e.version > 0);
    if (op.kind === "put") {
      if (isRange) {
        this.recentPuts.push(op.entry);
        if (this.recentPuts.length > RECENT_PUTS) this.recentPuts.shift();
      }
      if (!e) {
        this.markGrowth();
        this.db.exec(
          `INSERT INTO ${ENTRIES} (route, entry, hash, owner, version, row, pending, issued, removed, floor, fenced, at) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, 0, 0, 0, ?)`,
          op.route, op.entry, keyHash(op.route), op.owner, op.version, JSON.stringify(op.row), op.token ?? 0, now,
        );
        if (isRange) this.adjustPrefixCount(op.entry, 1);
        this.stats.applied++;
        return;
      }
      if (e.owner !== op.owner && op.backfill) {
        // A row from before its unique index, whose value another row has: it is reported, not
        // indexed. Unless that row let go of the value: then this one has it.
        if (!(e.removed && e.pending === null)) return { taken: e.owner };
        this.db.exec(`UPDATE ${ENTRIES} SET owner = ?, version = ?, row = ?, pending = NULL, issued = 0, removed = 0, floor = 0, fenced = 0, at = ? WHERE route = ? AND entry = ?`, op.owner, op.version, JSON.stringify(op.row), now, op.route, op.entry);
        if (isRange && !wasLive) this.adjustPrefixCount(op.entry, 1);
        this.stats.applied++;
        return;
      }
      // Another row's entry: this change is older than the hand-over (its tokens are fenced).
      if (e.owner !== op.owner) return void this.stats.ignored++;
      const newer = op.version > e.version && op.version > e.floor;
      const pending = op.token !== null && e.pending !== null && op.token >= e.pending ? null : e.pending;
      if (newer) this.db.exec(`UPDATE ${ENTRIES} SET version = ?, row = ?, removed = 0, pending = ?, at = ? WHERE route = ? AND entry = ?`, op.version, JSON.stringify(op.row), pending, now, op.route, op.entry);
      else if (pending !== e.pending) this.db.exec(`UPDATE ${ENTRIES} SET pending = ? WHERE route = ? AND entry = ?`, pending, op.route, op.entry);
      if (isRange && newer && !wasLive) this.adjustPrefixCount(op.entry, 1);
      if (newer) this.stats.applied++;
      else this.stats.ignored++;
      return;
    }
    if (op.kind === "confirm") {
      // A put a later write superseded: only its reservation is confirmed.
      if (e && e.owner === op.owner && e.pending !== null && op.token >= e.pending) this.db.exec(`UPDATE ${ENTRIES} SET pending = NULL WHERE route = ? AND entry = ?`, op.route, op.entry);
      else this.stats.ignored++;
      return;
    }
    if (!e) {
      // A remove before its put: a tombstone, so the put is ignored when it comes.
      this.markGrowth();
      this.db.exec(
        `INSERT INTO ${ENTRIES} (route, entry, hash, owner, version, row, pending, issued, removed, floor, fenced, at) VALUES (?, ?, ?, ?, 0, NULL, NULL, 0, 1, ?, 0, ?)`,
        op.route, op.entry, keyHash(op.route), op.owner, op.version, now,
      );
      this.stats.applied++;
      return;
    }
    if (e.owner !== op.owner || op.version <= e.version) return void this.stats.ignored++;
    // A tombstone keeps no copy of the row.
    this.db.exec(`UPDATE ${ENTRIES} SET removed = 1, row = NULL, floor = max(floor, ?), at = ? WHERE route = ? AND entry = ?`, op.version, now, op.route, op.entry);
    if (isRange && wasLive) this.adjustPrefixCount(op.entry, -1);
    this.stats.applied++;
  }

  private adjustPrefixCount(entry: string, delta: 1 | -1): void {
    const prefix = firstEncodedColumn(entry);
    if (delta > 0) {
      this.db.exec(`INSERT INTO ${PREFIX_COUNTS} (prefix, n) VALUES (?, 1) ON CONFLICT (prefix) DO UPDATE SET n = n + 1`, prefix);
    } else {
      const next = (this.db.exec<{ n: number }>(`SELECT n FROM ${PREFIX_COUNTS} WHERE prefix = ?`, prefix).toArray()[0]?.n ?? 0) - 1;
      if (next <= 0) this.db.exec(`DELETE FROM ${PREFIX_COUNTS} WHERE prefix = ?`, prefix);
      else this.db.exec(`UPDATE ${PREFIX_COUNTS} SET n = ? WHERE prefix = ?`, next, prefix);
    }
  }

  // ---- Listings ----

  private page(route: string, request: IndexPageRequest): IndexPage {
    const params: SqlValue[] = [];
    const matches = request.where.length ? request.where.map((c) => condition(c, params)).join(" AND ") : "1";
    const sqlAfter = (after: string | null) =>
      `SELECT entry, row, version, (${matches}) AS _m FROM ${ENTRIES} WHERE route = ? AND removed = 0 AND version > 0 ${after === null ? "" : `AND entry ${request.direction === "asc" ? ">" : "<"} ? `}` +
      `ORDER BY entry ${request.direction === "asc" ? "ASC" : "DESC"} LIMIT ?`;
    const rows: IndexPage["rows"][number][] = [];
    let last: string | null = request.after;
    let scanned = 0;
    // In statements each read to its end: a page that stops early leaves none open (see readToEnd).
    for (const found of readToEnd(request.budget, (n) => this.db.exec<{ entry: string; row: string; version: number; _m: number }>(sqlAfter(last), ...params, route, ...(last === null ? [] : [last]), n), request.limit)) {
      scanned++;
      last = found.entry;
      if (found._m) {
        rows.push({ row: JSON.parse(found.row) as RowShape, version: found.version, entry: found.entry });
        if (rows.length === request.limit) return { rows, frontier: last };
      }
    }
    return { rows, frontier: scanned === request.budget ? last : null };
  }

  private rangePage(request: RangePageRequest): RangePage {
    const [shardLo, shardHi] = this.ownedKeyRange()!;
    const lo = compareText(request.lo, shardLo) > 0 ? request.lo : shardLo;
    const hi = shardHi === null ? request.hi : request.hi === null ? shardHi : compareText(request.hi, shardHi) < 0 ? request.hi : shardHi;
    const prefixCount =
      request.prefixCol0 !== null &&
      request.where.length === 0 &&
      compareText(shardLo, request.prefixCol0) <= 0 &&
      (shardHi === null || compareText(prefixUpperBound(request.prefixCol0), shardHi) <= 0)
        ? (this.db.exec<{ n: number }>(`SELECT n FROM ${PREFIX_COUNTS} WHERE prefix = ?`, request.prefixCol0).toArray()[0]?.n ?? 0)
        : null;
    if (hi !== null && compareText(lo, hi) >= 0) {
      return { rows: [], frontier: null, shardLo, shardHi, prefixCount };
    }
    const params: SqlValue[] = [];
    const matches = request.where.length ? request.where.map((c) => condition(c, params)).join(" AND ") : "1";
    const rows: RangePage["rows"][number][] = [];
    let last: string | null = request.after;
    let scanned = 0;
    const chunk = (n: number) => {
      const bind: SqlValue[] = [...params, request.route, lo];
      let bounds = "entry >= ?";
      if (hi !== null) {
        bounds += " AND entry < ?";
        bind.push(hi);
      }
      if (last !== null) {
        bounds += ` AND entry ${request.direction === "asc" ? ">" : "<"} ?`;
        bind.push(last);
      }
      bind.push(n);
      return this.db.exec<{ owner: string; entry: string; row: string; version: number; _m: number }>(
        `SELECT owner, entry, row, version, (${matches}) AS _m FROM ${ENTRIES} WHERE route = ? AND removed = 0 AND version > 0 AND ${bounds} ORDER BY entry ${request.direction === "asc" ? "ASC" : "DESC"} LIMIT ?`,
        ...bind,
      );
    };
    for (const found of readToEnd(request.budget, chunk, request.limit)) {
      scanned++;
      last = found.entry;
      if (found._m) {
        rows.push({ owner: found.owner, row: JSON.parse(found.row) as RowShape, version: found.version, entry: found.entry });
        if (rows.length === request.limit) return { rows, frontier: last, shardLo, shardHi, prefixCount };
      }
    }
    return { rows, frontier: scanned === request.budget ? last : null, shardLo, shardHi, prefixCount };
  }

  private countOwnedRange(route: string, reqLo: string, reqHi: string | null, prefixCol0: string | null, shardLo: string, shardHi: string | null): number {
    if (
      prefixCol0 !== null &&
      compareText(shardLo, prefixCol0) <= 0 &&
      (shardHi === null || compareText(prefixUpperBound(prefixCol0), shardHi) <= 0)
    ) {
      return this.db.exec<{ n: number }>(`SELECT n FROM ${PREFIX_COUNTS} WHERE prefix = ?`, prefixCol0).toArray()[0]?.n ?? 0;
    }
    const lo = compareText(reqLo, shardLo) > 0 ? reqLo : shardLo;
    const hi = shardHi === null ? reqHi : reqHi === null ? shardHi : compareText(reqHi, shardHi) < 0 ? reqHi : shardHi;
    if (hi !== null && compareText(lo, hi) >= 0) return 0;
    return hi === null
      ? this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE route = ? AND removed = 0 AND version > 0 AND entry >= ?`, route, lo).one().n
      : this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE route = ? AND removed = 0 AND version > 0 AND entry >= ? AND entry < ?`, route, lo, hi).one().n;
  }

  // ---- Range splits (RFD0012) ----

  private rangeRoute(): string | null {
    if (this.cachedRangeRoute === null) {
      this.cachedRangeRoute = this.db.exec<{ route: string }>(`SELECT route FROM ${ENTRIES} LIMIT 1`).toArray()[0]?.route ?? null;
    }
    return this.cachedRangeRoute;
  }

  protected override rowCounts(rightLo: string | null): { rows: number; storedRows: number; rightRows: number } {
    const range = this.ownedKeyRange();
    if (!range) return super.rowCounts(rightLo);
    this.migrate();
    const [lo, hi] = range;
    const route = this.rangeRoute();
    if (!route) return { rows: 0, storedRows: 0, rightRows: 0 };
    const storedRows = this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES}`).one().n;
    const rows =
      hi === null
        ? this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE route = ? AND entry >= ?`, route, lo).one().n
        : this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE route = ? AND entry >= ? AND entry < ?`, route, lo, hi).one().n;
    const rightRows =
      rightLo === null
        ? 0
        : hi === null
          ? this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE route = ? AND entry >= ?`, route, rightLo).one().n
          : this.db.exec<{ n: number }>(`SELECT COUNT(*) AS n FROM ${ENTRIES} WHERE route = ? AND entry >= ? AND entry < ?`, route, rightLo, hi).one().n;
    return { rows, storedRows, rightRows };
  }

  protected override rangeSplitHalves(lo: string, hi: string | null, splitKey: string): { rows: number | null; rightRows: number | null; left: boolean; right: boolean } {
    this.migrate();
    const route = this.rangeRoute();
    if (!route) return { rows: 0, rightRows: 0, left: false, right: false };
    const left = this.db.exec(`SELECT 1 FROM ${ENTRIES} WHERE route = ? AND entry >= ? AND entry < ? LIMIT 1`, route, lo, splitKey).toArray().length > 0;
    const right =
      (hi === null
        ? this.db.exec(`SELECT 1 FROM ${ENTRIES} WHERE route = ? AND entry >= ? LIMIT 1`, route, splitKey)
        : this.db.exec(`SELECT 1 FROM ${ENTRIES} WHERE route = ? AND entry >= ? AND entry < ? LIMIT 1`, route, splitKey, hi)
      ).toArray().length > 0;
    return { rows: null, rightRows: null, left, right };
  }

  protected override chooseSplitKey(lo: string, hi: string | null, _trigger: SplitTrigger): string | null {
    this.migrate();
    const route = this.rangeRoute();
    if (!route) return null;
    const head = (
      hi === null
        ? this.db.exec<{ entry: string }>(`SELECT entry FROM ${ENTRIES} WHERE route = ? AND removed = 0 AND version > 0 AND entry >= ? ORDER BY entry LIMIT ?`, route, lo, EXACT_SPLIT_LIMIT)
        : this.db.exec<{ entry: string }>(`SELECT entry FROM ${ENTRIES} WHERE route = ? AND removed = 0 AND version > 0 AND entry >= ? AND entry < ? ORDER BY entry LIMIT ?`, route, lo, hi, EXACT_SPLIT_LIMIT)
    ).toArray().map((r) => r.entry);
    if (head.length < 2) return null;
    if (head.length < EXACT_SPLIT_LIMIT) return this.pickPivot(head, lo, hi);
    const bounds = this.db.exec<{ loId: number | null; hiId: number | null }>(`SELECT min(rowid) AS loId, max(rowid) AS hiId FROM ${ENTRIES}`).one();
    if (bounds.loId !== null && bounds.hiId !== null && bounds.hiId > bounds.loId) {
      const sampled = new Set<string>();
      const span = bounds.hiId - bounds.loId;
      for (let i = 0; i < SPLIT_PROBES; i++) {
        const probeId = bounds.loId + Math.floor((span * i) / (SPLIT_PROBES - 1));
        const row = this.db.exec<{ entry: string; removed: number; version: number }>(`SELECT entry, removed, version FROM ${ENTRIES} WHERE rowid >= ? LIMIT 1`, probeId).toArray()[0];
        if (row && row.removed === 0 && row.version > 0 && compareText(lo, row.entry) <= 0 && (hi === null || compareText(row.entry, hi) < 0)) {
          sampled.add(row.entry);
        }
      }
      const sorted = [...sampled].sort(compareText);
      if (sorted.length >= 2) return this.pickPivot(sorted, lo, hi);
    }
    return this.pickPivot(head, lo, hi);
  }

  private pickPivot(sorted: readonly string[], lo: string, hi: string | null): string | null {
    const recent = this.recentPuts.filter((k) => compareText(lo, k) <= 0 && (hi === null || compareText(k, hi) < 0));
    const p75 = sorted[Math.floor(sorted.length * 0.75)]!;
    const tailHeavy = sorted.length >= 16 && recent.length >= 16 && recent.filter((k) => compareText(k, p75) >= 0).length >= recent.length * 0.8;
    const idx = tailHeavy ? Math.min(sorted.length - 1, Math.max(1, Math.floor(sorted.length * 0.9))) : Math.max(1, sorted.length >> 1);
    const chosen = sorted[idx]!;
    return compareText(lo, chosen) < 0 && (hi === null || compareText(chosen, hi) < 0) ? chosen : null;
  }

  // ---- Alarms and splits ----

  /** Resolves reservations left pending, and drops tombstones past their time. A layer above calls super. */
  protected override async layerAlarm(): Promise<void> {
    await super.layerAlarm();
    this.migrate();
    // Entries of dropped indexes first: a reservation of one is not worth resolving.
    if (this.deleteDroppedEntries()) return void (await this.wake(Date.now()));
    const now = Date.now();
    const range = this.ownedKeyRange();
    if (!range) {
      const [lo, hi] = this.ownedHashRange();
      const stale = this.db
        // By the partial index of pending entries: the few there are, not every entry of the range.
        .exec<Entry>(`SELECT * FROM ${ENTRIES} INDEXED BY ${ENTRIES}_pending WHERE pending IS NOT NULL AND at <= ? AND hash >= ? AND hash <= ? LIMIT ?`, now - this.reservationTimeoutMs, lo, hi, RESOLVE_BATCH)
        .toArray();
      const results = await Promise.allSettled(stale.map((e) => this.resolve(e.route, e.entry, e.owner, e.issued)));
      for (const r of results) if (r.status === "rejected") console.error(JSON.stringify({ event: "index-resolve-failed", node: this.nodeLabel(), error: String(r.reason) }));
    }
    this.db.exec(`DELETE FROM ${ENTRIES} WHERE rowid IN (SELECT rowid FROM ${ENTRIES} WHERE removed = 1 AND pending IS NULL AND at < ? LIMIT 1000)`, now - this.tombstoneMs);
    const next = this.db.exec<{ pending: number | null; removed: number | null }>(
      `SELECT (SELECT min(at) FROM ${ENTRIES} WHERE pending IS NOT NULL) AS pending, (SELECT min(at) FROM ${ENTRIES} WHERE removed = 1 AND pending IS NULL) AS removed`,
    ).one();
    this.wakeAt = null;
    const times = [next.pending === null ? null : Math.max(next.pending + this.reservationTimeoutMs, now + 1_000), next.removed === null ? null : next.removed + this.tombstoneMs].filter((t): t is number => t !== null);
    if (times.length) await this.wake(Math.min(...times));
  }

  /** Deletes up to `dropBatch` entries of dropped indexes. True if there may be more. */
  private deleteDroppedEntries(): boolean {
    let left = this.dropBatch;
    for (const id of this.droppedIds()) {
      const [from, to] = routeRangeOf(id);
      left -= this.db.exec(`DELETE FROM ${ENTRIES} WHERE rowid IN (SELECT rowid FROM ${ENTRIES} WHERE route >= ? AND route < ? LIMIT ?)`, from, to, left).rowsWritten;
      if (left <= 0) return true;
    }
    return false;
  }

  private hasDroppedEntries(): boolean {
    for (const id of this.droppedIds()) {
      const [from, to] = routeRangeOf(id);
      if (this.db.exec(`SELECT 1 FROM ${ENTRIES} WHERE route >= ? AND route < ? LIMIT 1`, from, to).toArray().length) return true;
    }
    return false;
  }

  private droppedIds(): ReadonlySet<string> {
    // Read again after a restore or a split's copy too: the instance may be new, or not.
    if (!this.dropped) this.dropped = new Set(this.db.exec<{ id: string }>(`SELECT id FROM ${DROPPED}`).toArray().map((r) => r.id));
    return this.dropped;
  }
  private dropped: ReadonlySet<string> | null = null;

  /** Deletes entries of routes this shard gave away. Call `super.cleanupForeign`. */
  protected override forgetStorage(): void {
    this.migrated = false;
    this.dropped = null;
    this.cachedRangeRoute = null;
    this.recentPuts.length = 0;
    this.wakeAt = null;
    super.forgetStorage();
  }

  protected override cleanupForeign(owns: (key: string) => boolean, limit: number): number {
    this.migrate();
    const range = this.ownedKeyRange();
    if (range) {
      const [lo, hi] = range;
      const batch = Math.min(limit, CLEANUP_BATCH);
      const deletedEntries =
        hi === null
          ? this.db.exec(`DELETE FROM ${ENTRIES} WHERE rowid IN (SELECT rowid FROM ${ENTRIES} WHERE entry < ? LIMIT ?)`, lo, batch).rowsWritten
          : this.db.exec(`DELETE FROM ${ENTRIES} WHERE rowid IN (SELECT rowid FROM ${ENTRIES} WHERE entry < ? OR entry >= ? LIMIT ?)`, lo, hi, batch).rowsWritten;
      this.countCleaned(deletedEntries);
      if (deletedEntries > 0) return deletedEntries + super.cleanupForeign(owns, limit);
      const droppedPrefixes =
        hi === null
          ? this.db.exec(`DELETE FROM ${PREFIX_COUNTS} WHERE prefix IN (SELECT prefix FROM ${PREFIX_COUNTS} WHERE prefix < ? LIMIT ?)`, lo, batch).rowsWritten
          : this.db.exec(`DELETE FROM ${PREFIX_COUNTS} WHERE prefix IN (SELECT prefix FROM ${PREFIX_COUNTS} WHERE prefix < ? OR (prefix || '03') > ? LIMIT ?)`, lo, hi, batch).rowsWritten;
      return droppedPrefixes + super.cleanupForeign(owns, limit);
    }
    const [lo, hi] = this.ownedHashRange();
    const deleted = this.db.exec(`DELETE FROM ${ENTRIES} WHERE rowid IN (SELECT rowid FROM ${ENTRIES} WHERE hash < ? OR hash > ? LIMIT ?)`, lo, hi, Math.min(limit, CLEANUP_BATCH)).rowsWritten;
    return deleted + super.cleanupForeign(owns, limit);
  }

  // ---- Storage ----

  private migrate(): void {
    if (this.migrated) return;
    // A rowid table: the cleanup and tombstone deletes page by rowid.
    this.db.exec(
      `CREATE TABLE IF NOT EXISTS ${ENTRIES} (route TEXT NOT NULL, entry TEXT NOT NULL, hash TEXT NOT NULL, owner TEXT NOT NULL, version INTEGER NOT NULL, row TEXT, ` +
        `pending INTEGER, issued INTEGER NOT NULL, removed INTEGER NOT NULL, floor INTEGER NOT NULL, fenced INTEGER NOT NULL, at INTEGER NOT NULL, PRIMARY KEY (route, entry))`,
    );
    this.db.exec(`CREATE INDEX IF NOT EXISTS ${ENTRIES}_hash ON ${ENTRIES} (hash)`);
    this.db.exec(`CREATE INDEX IF NOT EXISTS ${ENTRIES}_pending ON ${ENTRIES} (at) WHERE pending IS NOT NULL`);
    this.db.exec(`CREATE INDEX IF NOT EXISTS ${ENTRIES}_removed ON ${ENTRIES} (at) WHERE removed = 1`);
    this.db.exec(`CREATE TABLE IF NOT EXISTS ${META} (name TEXT PRIMARY KEY NOT NULL, value INTEGER NOT NULL) WITHOUT ROWID`);
    this.db.exec(`CREATE TABLE IF NOT EXISTS ${DROPPED} (id TEXT PRIMARY KEY NOT NULL, at INTEGER NOT NULL) WITHOUT ROWID`);
    this.db.exec(`CREATE TABLE IF NOT EXISTS ${PREFIX_COUNTS} (prefix TEXT PRIMARY KEY NOT NULL, n INTEGER NOT NULL) WITHOUT ROWID`);
    this.migrated = true;
  }

  private get(route: string, entry: string): Entry | null {
    return this.db.exec<Entry>(`SELECT * FROM ${ENTRIES} WHERE route = ? AND entry = ?`, route, entry).toArray()[0] ?? null;
  }

  /** Tokens only grow, on this shard and on any split from it (the counter is copied). */
  private nextToken(): number {
    return this.db.exec<{ value: number }>(`INSERT INTO ${META} (name, value) VALUES ('token', 1) ON CONFLICT (name) DO UPDATE SET value = value + 1 RETURNING value`).one().value;
  }

  /** Asks for the alarm at `time`, unless it is asked for earlier already. */
  private async wake(time: number): Promise<void> {
    if (this.wakeAt !== null && this.wakeAt <= time && this.wakeAt > Date.now()) return;
    // Remembered only once it is asked for: a failed ask must not make later ones look done.
    await this.scheduleAlarm(time);
    if (this.wakeAt === null || time < this.wakeAt || this.wakeAt <= Date.now()) this.wakeAt = time;
  }

  private rows(): Untyped {
    if (!this.rowClient) {
      let ns = this.rowNodes() as DurableObjectNamespace<Rpc.DurableObjectBranded>;
      const jurisdiction = this.ctx.id.jurisdiction as DurableObjectJurisdiction | undefined;
      if (jurisdiction) ns = ns.jurisdiction(jurisdiction);
      const options = this.stubOptions();
      this.rowClient = sharded(ns, baseTableNameOf(this.objectName()), options ? { stubOptions: options } : {}) as unknown as Untyped;
    }
    return this.rowClient;
  }

  private get db(): SqlStorage {
    return this.ctx.storage.sql;
  }
}

/** A condition on a row copy's column, its value encoded as the rows store it (booleans 0/1). */
function condition(c: Condition, params: SqlValue[]): string {
  if (!COLUMN.test(c.column)) throw new Error(`no column ${c.column}`);
  const col = `json_extract(row, '$.${c.column}')`;
  switch (c.op) {
    case "isNull":
      return `${col} IS NULL`;
    case "notNull":
      return `${col} IS NOT NULL`;
    case "prefix":
      params.push(String(c.value));
      return `instr(${col}, ?) = 1`;
    case "contains":
      params.push(String(c.value));
      return `instr(lower(${col}), lower(?)) > 0`;
    case "=":
    case "!=":
    case "<":
    case "<=":
    case ">":
    case ">=":
      params.push(c.value as SqlValue);
      return `${col} ${c.op} ?`;
    default:
      throw new Error(`unknown op ${String(c.op)}`);
  }
}
