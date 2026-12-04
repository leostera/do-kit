// The schema of a sharded table, the queries a listing takes, and the order-preserving encoding of
// index keys that the shards sort by.
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { compareText, isWellFormed, storedJson } from "../sharded/values.js";

/** How a column is stored: `boolean` as 0/1, `json` as text (not indexable). */
export type ColumnType = "text" | "integer" | "real" | "boolean" | "json";

/** A row: column names to values. */
export type RowShape = Record<string, unknown>;

export interface TableSchema<Row extends RowShape> {
  /** A `text` column: the row's key, which routes it to its shard. */
  readonly primaryKey: keyof Row & string;
  readonly columns: { readonly [K in keyof Row & string]: ColumnType };
  /** Index name to the columns it sorts by. The primary key is appended to every index. */
  readonly indexes?: Readonly<Record<string, readonly (keyof Row & string)[]>>;
  /**
   * The largest row a write may store, as do-kit counts it (text as UTF-8, numbers as 8 bytes),
   * up to SQLite's 2 MB, the default: a larger one throws `RowTooLarge` and writes nothing.
   */
  readonly maxRowBytes?: number;
  /**
   * The schema's version, a whole number: raise it with every change. A shard records the highest
   * it has run, and code with a lower one (a rollback, or a deploy halfway) leaves the indexes it
   * doesn't know alone instead of dropping them, and marks the rows it writes, so the newer code
   * brings their index entries up to date without rebuilding. Without versions every schema is 0,
   * and a deploy drops what its schema no longer declares.
   */
  readonly version?: number;
  /**
   * IndexedTable only: index name to a global index, kept apart from the rows on its own shards
   * (see RFD0003). A write returns once its entries are written.
   */
  readonly globalIndexes?: Readonly<Record<string, GlobalIndexDef<Row>>>;
}

/** A global index of an IndexedTable. */
export interface GlobalIndexDef<Row extends RowShape> {
  /** The columns it sorts by. The primary key is appended unless the index is unique. */
  readonly columns: readonly (keyof Row & string)[];
  /** At most one row per value of `columns`. Rows with a null in them are not indexed. */
  readonly unique?: boolean;
  /**
   * How many leading columns pick the index shard: entries with the same values of those live on
   * one shard, sorted by the rest. `0` splits the index by key range instead (RFD0012). A unique
   * index is partitioned by all its columns (the default).
   */
  readonly partition?: number;
  /** Skip rows whose first indexed column is null, keeping tombstones/drafts out of the index. */
  readonly sparse?: boolean;
  /**
   * Whether a write waits for this index's entries before returning (`"consistent"`, the default)
   * or returns once the row and its outbox entry commit (`"eventual"`, RFD0012).
   */
  readonly consistency?: "consistent" | "eventual";
}

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;

/**
 * Columns a table may have, with its hidden ones (`_hash`, `_version`, one per index): SQLite in a
 * Durable Object takes 100 (measured: ALTER TABLE adds the 100th, not the 101st). A put binds a
 * value per column, and a statement takes 100 values too.
 */
export const MAX_TABLE_COLUMNS = 100;
/** Conditions a listing takes: it sends them to every shard, each bound once, with 4 of its own. */
export const MAX_CONDITIONS = 32;
/** The largest row SQLite in a Durable Object stores: 2 MB. */
export const DEFAULT_MAX_ROW_BYTES = 2_000_000;

/** A row's size as `maxRowBytes` counts it: its stored values, text as UTF-8, numbers as 8 bytes. */
export function rowBytes<Row extends RowShape>(schema: TableSchema<Row>, row: Row): number {
  let bytes = 0;
  for (const column of Object.keys(schema.columns)) {
    const v = encodeValue(schema, column, row[column as keyof Row]);
    bytes += typeof v === "string" ? UTF8.encode(v).length : v === null ? 0 : 8;
  }
  return bytes;
}
const UTF8 = new TextEncoder();

/**
 * At least `rowBytes`: text counted as 3 bytes per UTF-16 unit, the most UTF-8 takes for one (a
 * pair of surrogates is 4 bytes), so it never copies the text to count it.
 */
function rowBytesAtMost<Row extends RowShape>(schema: TableSchema<Row>, row: Row): number {
  let bytes = 0;
  for (const column of Object.keys(schema.columns)) {
    const v = encodeValue(schema, column, row[column as keyof Row]);
    bytes += typeof v === "string" ? 3 * v.length : v === null ? 0 : 8;
  }
  return bytes;
}

/** Throws RowTooLarge unless `row` fits its table's `maxRowBytes`. */
export function assertRowFits<Row extends RowShape>(schema: TableSchema<Row>, row: Row): void {
  const max = schema.maxRowBytes ?? DEFAULT_MAX_ROW_BYTES;
  // Every put checks its row: a bound that fits answers without encoding the text, as most rows do.
  if (rowBytesAtMost(schema, row) <= max) return;
  const bytes = rowBytes(schema, row);
  if (bytes > max) throw new RowTooLarge(String(row[schema.primaryKey]), bytes, max);
}

/** A row larger than its table's `maxRowBytes`: nothing was written. */
export class RowTooLarge extends Error {
  constructor(
    readonly key: string,
    readonly bytes: number,
    readonly max: number,
  ) {
    super(`RowTooLarge: row ${JSON.stringify(key).slice(0, 80)} is ${bytes} bytes, more than maxRowBytes ${max}`);
    this.name = "RowTooLarge";
  }
}

/** Checks a schema and returns it: names are plain identifiers, the key is text, indexes name columns. */
export function defineTable<Row extends RowShape>(schema: TableSchema<Row>): TableSchema<Row> {
  const columns = Object.entries(schema.columns) as [string, ColumnType][];
  for (const [name, type] of columns) {
    if (!IDENTIFIER.test(name) || name.startsWith("_")) throw new Error(`column ${JSON.stringify(name)}: a plain identifier not starting with _`);
    if (!["text", "integer", "real", "boolean", "json"].includes(type)) throw new Error(`column ${name}: unknown type ${type}`);
  }
  if (schema.columns[schema.primaryKey] !== "text") throw new Error(`primary key ${schema.primaryKey} must be a text column`);
  if (schema.version !== undefined && !(Number.isSafeInteger(schema.version) && schema.version >= 0)) throw new Error("version must be a whole number, 0 or more");
  for (const [name, cols] of Object.entries(schema.indexes ?? {})) {
    if (!IDENTIFIER.test(name)) throw new Error(`index ${JSON.stringify(name)}: a plain identifier`);
    if (cols.length === 0) throw new Error(`index ${name}: no columns`);
    for (const col of cols) {
      const type = schema.columns[col];
      if (!type) throw new Error(`index ${name}: no column ${col}`);
      if (type === "json") throw new Error(`index ${name}: json column ${col} cannot be indexed`);
    }
  }
  for (const [name, def] of Object.entries(schema.globalIndexes ?? {})) {
    if (!IDENTIFIER.test(name)) throw new Error(`global index ${JSON.stringify(name)}: a plain identifier`);
    if (schema.indexes?.[name]) throw new Error(`global index ${name}: an index has that name`);
    if (def.columns.length === 0) throw new Error(`global index ${name}: no columns`);
    for (const col of def.columns) {
      const type = schema.columns[col];
      if (!type) throw new Error(`global index ${name}: no column ${col}`);
      if (type === "json") throw new Error(`global index ${name}: json column ${col} cannot be indexed`);
    }
    const partition = def.partition ?? def.columns.length;
    if (!Number.isInteger(partition) || partition < 0 || partition > def.columns.length) throw new Error(`global index ${name}: partition must be from 0 to ${def.columns.length}`);
    if (def.unique && partition !== def.columns.length) throw new Error(`global index ${name}: a unique index is partitioned by all its columns`);
    if (def.unique && def.consistency === "eventual") throw new Error(`global index ${name}: a unique index cannot have eventual consistency`);
    if (def.consistency !== undefined && def.consistency !== "consistent" && def.consistency !== "eventual") throw new Error(`global index ${name}: consistency must be "consistent" or "eventual"`);
  }
  // Indexes keep their keys in tables of their own: they add no column.
  const width = columns.length + 2;
  if (width > MAX_TABLE_COLUMNS) throw new Error(`a table of ${columns.length} columns has ${width} with its hidden ones (_hash, _version); SQLite in a Durable Object takes ${MAX_TABLE_COLUMNS}`);
  if (schema.maxRowBytes !== undefined && (!Number.isInteger(schema.maxRowBytes) || schema.maxRowBytes < 1 || schema.maxRowBytes > DEFAULT_MAX_ROW_BYTES)) throw new Error(`maxRowBytes must be an integer from 1 to ${DEFAULT_MAX_ROW_BYTES}`);
  return schema;
}

/**
 * A column's value as SQLite stores it, checked against the column's type: `boolean` as 0/1,
 * `json` as text. A value that would not come back as it went in is refused: NaN (SQLite stores
 * null), an integer past 2^53 (it lost precision already), text that is not well-formed UTF-16
 * (SQLite stores U+FFFD), and JSON that JSON.stringify would change (see storedJson).
 */
export function encodeValue<Row extends RowShape>(schema: TableSchema<Row>, column: string, value: unknown): SqlValue {
  const type = schema.columns[column as keyof Row & string];
  if (!type) throw new Error(`no column ${column}`);
  if (value === null || value === undefined) {
    if (column === schema.primaryKey) throw new Error("the primary key cannot be null");
    return null;
  }
  switch (type) {
    case "text":
      if (typeof value !== "string") throw new Error(`${column}: expected text`);
      if (!isWellFormed(value)) throw new Error(`${column}: text that is not well-formed UTF-16 (a lone surrogate): SQLite would store another string`);
      return value;
    case "integer":
      if (typeof value !== "number" || !Number.isSafeInteger(value)) throw new Error(`${column}: expected an integer from -(2^53 - 1) to 2^53 - 1`);
      return value;
    case "real":
      if (typeof value !== "number" || Number.isNaN(value)) throw new Error(`${column}: expected a number (not NaN)`);
      return value;
    case "boolean":
      if (typeof value !== "boolean") throw new Error(`${column}: expected a boolean`);
      return value ? 1 : 0;
    case "json":
      return storedJson(value, column);
  }
}

/**
 * A row and its version: one more on every write. A row written where none is starts above every
 * version a deleted row of its shard had (1 if none was deleted), so a key never has a version
 * twice: a write conditional on a version read before a delete fails on the row written since.
 */
export interface Versioned<Row> {
  readonly row: Row;
  readonly version: number;
}

/** What a conditional write did: `ok`, and the row's version now (0: absent). */
export interface WriteResult {
  readonly ok: boolean;
  readonly version: number;
  /** Refused by a layer above (IndexedTable: a unique index's name), and nothing was written. */
  readonly refused?: string;
}

/**
 * What a command decided for one row: its `result` for the caller, and what to write. No `write`
 * (or null) writes nothing; `"delete"` deletes the row; a row replaces it whole.
 */
export interface Decision<Row extends RowShape, R> {
  readonly result: R;
  readonly write?: Row | "delete" | null;
}

/**
 * A conditional update that runs inside the row's shard, in one transaction: given the row as it
 * is (null: absent) and the caller's `args`, it decides what to write and what to answer.
 *
 * A command is pure and synchronous. It reads nothing but the row and `args`: no clock (pass the
 * time in `args`), no storage, no network, no random values. It may run again for the same call
 * only if the call is made again; a throw writes nothing and fails the call.
 */
export type Command<Row extends RowShape, A, R> = (current: Versioned<Row> | null, args: A) => Decision<Row, R>;

/** A table's commands, by name: functions don't cross an RPC, so a call names one. */
export type Commands<Row extends RowShape> = Readonly<Record<string, Command<Row, any, any>>>;

/**
 * Types a table's commands by its row, keeping each command's own argument and result types:
 * `defineCommands<Doc>()({ rename: (current, args: { name: string }) => ... })`. The shard class
 * registers the same object as `commands`, and the client takes it as its `commands` option.
 */
export function defineCommands<Row extends RowShape>(): <C extends Commands<Row>>(commands: C) => C {
  return (commands) => commands;
}

export type CommandArgs<C> = C extends Command<any, infer A, any> ? A : never;
export type CommandResult<C> = C extends Command<any, any, infer R> ? R : never;

/**
 * What `apply` answers. `ok`: the command ran, its write (if any) committed, and the row is now at
 * `version` (0: absent). Not `ok`: the write would break a unique constraint, and nothing was
 * written; the command's result is dropped.
 */
export type ApplyOutcome<R> = { readonly ok: true; readonly result: R; readonly version: number } | { readonly ok: false; readonly conflict: "unique"; readonly constraint: string; readonly version: number };

/** What the client sends a shard for one `apply`. */
export interface ApplyRequest {
  readonly command: string;
  readonly args: unknown;
}

export type Op = "=" | "!=" | "<" | "<=" | ">" | ">=" | "isNull" | "notNull" | "prefix" | "contains";

/** A condition on one column; conditions are ANDed. `contains` ignores ASCII case (as SQLite's lower() does). */
export interface Condition {
  readonly column: string;
  readonly op: Op;
  readonly value?: unknown;
}

/**
 * A listing: rows in the query's order within each shard, shard after shard. A page asks one shard
 * (up to three, if one runs out partway), so walking a table of N shards costs one call a page
 * however large N is. Every row that existed when the walk began, and was not deleted, is listed
 * once, through splits. An order across the whole table comes from an IndexedTable's global index.
 */
export interface ListQuery {
  /** A declared index, or none for primary-key order. */
  readonly index?: string;
  readonly direction?: "asc" | "desc";
  readonly where?: readonly Condition[];
  /** Rows per page: 50 by default, at most 1,000. */
  readonly limit?: number;
  /** The cursor of the previous page. */
  readonly cursor?: string | null;
  /** Rows each shard may scan for one page: 1,000 or 10 × limit by default, at most 10,000. */
  readonly budget?: number;
}

export interface ListPage<Row> {
  readonly rows: readonly Versioned<Row>[];
  /** For the next page; null when the listing is done. */
  readonly cursor: string | null;
  /** Exact entry count of the queried prefix when answered from a single range shard. */
  readonly count?: number;
}

/**
 * A row's place in an index: its index key (the index's values and the row's key, in an
 * order-preserving encoding, as hex), or the row's key for primary-key order. Positions of one
 * listing compare as plain strings, by code point.
 */
export type Position = string;
export type SqlValue = string | number | null;

/** What a shard answers for one page. `frontier`: up to where it reported every match; null: the end. */
export interface ShardPage {
  readonly rows: readonly { readonly key: string; readonly row: RowShape; readonly version: number; readonly position: Position }[];
  readonly frontier: Position | null;
  /** The page holds as many bytes as a page takes: the client ends its page here too. */
  readonly full?: true;
}

/** What the client asks each shard for one page. */
export interface ShardPageRequest {
  readonly index: string | null;
  readonly direction: "asc" | "desc";
  readonly where: readonly Condition[];
  readonly limit: number;
  readonly budget: number;
  readonly after: Position | null;
}

export const MAX_LIMIT = 1_000;
export const MAX_BUDGET = 10_000;

/** The request for a query, with defaults and bounds applied. */
export function pageRequest(query: ListQuery, after: Position | null): ShardPageRequest {
  if ((query.where ?? []).length > MAX_CONDITIONS) throw new Error(`a listing takes at most ${MAX_CONDITIONS} conditions`);
  const limit = query.limit ?? 50;
  if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT) throw new Error(`limit must be an integer from 1 to ${MAX_LIMIT}`);
  const budget = query.budget ?? Math.max(1_000, limit * 10);
  if (!Number.isInteger(budget) || budget < limit || budget > MAX_BUDGET) throw new Error(`budget must be an integer from limit to ${MAX_BUDGET}`);
  const direction = query.direction ?? "asc";
  if (direction !== "asc" && direction !== "desc") throw new Error("direction must be asc or desc");
  return { index: query.index ?? null, direction, where: query.where ?? [], limit, budget, after };
}

export { compareText };

/**
 * The index key of these values, as hex: byte order is the values' order. Null (0x00) sorts
 * before numbers (0x01, then an order-preserving float64) and text (0x02, then its UTF-8 with
 * 0x00 escaped as 0x00 0xFF, then 0x00): nulls first ascending, last descending.
 */
export function encodeIndexKey(values: readonly SqlValue[]): string {
  let hex = "";
  for (const v of values) {
    if (v === null) hex += "00";
    else if (typeof v === "number") {
      if (Number.isNaN(v)) throw new Error("NaN cannot be indexed");
      FLOAT.setFloat64(0, v === 0 ? 0 : v);
      const negative = (FLOAT.getUint8(0) & 0x80) !== 0;
      hex += "01";
      for (let i = 0; i < 8; i++) {
        const b = FLOAT.getUint8(i);
        hex += HEX[negative ? ~b & 0xff : i === 0 ? b | 0x80 : b]!;
      }
    } else {
      hex += "02";
      const bytes = ENCODER.encode(v);
      for (let i = 0; i < bytes.length; i++) {
        const b = bytes[i]!;
        hex += HEX[b]!;
        if (b === 0x00) hex += "ff";
      }
      hex += "00";
    }
  }
  return hex;
}
/** Each byte as two hex digits: an index key is built for every row written, per index. */
const HEX = Array.from({ length: 256 }, (_, b) => b.toString(16).padStart(2, "0"));
const ENCODER = new TextEncoder();
const FLOAT = new DataView(new ArrayBuffer(8));

/**
 * Exclusive upper bound (`hi`) of all `encodeIndexKey` keys whose leading columns equal the
 * non-empty `prefixHex` (`encodeIndexKey(prefix)`): the next column starts with `00`, `01` or `02`,
 * while a longer string with a NUL continues with `ff` after `prefixHex`'s trailing `00`.
 */
export function prefixUpperBound(prefixHex: string): string {
  return `${prefixHex}03`;
}

/** Extracts the hex encoding of column 0 from an `encodeIndexKey` string. */
export function firstEncodedColumn(entryHex: string): string {
  const tag = entryHex.slice(0, 2);
  if (tag === "00") return "00";
  if (tag === "01") return entryHex.slice(0, 18);
  if (tag === "02") {
    for (let i = 2; i < entryHex.length; i += 2) {
      if (entryHex.slice(i, i + 2) === "00") {
        if (entryHex.slice(i + 2, i + 4) === "ff") i += 2;
        else return entryHex.slice(0, i + 2);
      }
    }
  }
  return entryHex;
}

/**
 * A short fingerprint of what a cursor belongs to: the index (its name and columns, so a cursor
 * from before an index was redefined is refused, not resumed at a meaningless position), the
 * direction and the conditions.
 */
export function queryFingerprint(request: Pick<ShardPageRequest, "index" | "direction" | "where">, columns: readonly string[]): string {
  return shortDigest(JSON.stringify([request.index, columns, request.direction, request.where]));
}

/** The first 8 hex digits of `text`'s SHA-256: a name or fingerprint, not a secret. */
export function shortDigest(text: string): string {
  return createHash("sha256").update(text).digest("hex").slice(0, 8);
}

export function encodeCursor(fingerprint: string, position: Position): string {
  return Buffer.from(JSON.stringify({ f: fingerprint, p: position })).toString("base64url");
}

/**
 * Where a listing in shard order is: in shard `leaf`, after `after`; every shard under a floor's
 * `bits` from after its `after` (the nearest floor's, when several are over it). A walk starts at the node `start`, goes to the last shard, wraps around
 * (`wrapped`) to the first, and ends when it is back under `start`: walks that start together
 * spread over the shards instead of all asking the first one.
 */
export interface ShardCursor {
  readonly leaf: string;
  readonly after: Position | null;
  /**
   * One per shard that split partway through the walk, outermost first: that shard's shards go on
   * from where the walk was in it. A shard that splits again under a floor gets a floor of its own,
   * further on: one floor alone would send its second half back to the first split's position.
   */
  readonly floors: readonly ShardFloor[];
  readonly start: string;
  readonly wrapped: boolean;
}

export interface ShardFloor {
  readonly bits: string;
  readonly after: Position;
}

export function encodeShardCursor(fingerprint: string, at: ShardCursor): string {
  return Buffer.from(JSON.stringify({ f: fingerprint, s: at })).toString("base64url");
}

export function decodeShardCursor(cursor: string, fingerprint: string): ShardCursor {
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(cursor, "base64url").toString());
  } catch {
    throw new Error("not a cursor of this table");
  }
  const { f, s } = (parsed ?? {}) as { f?: unknown; s?: Partial<ShardCursor> & { floor?: ShardFloor | null } };
  if (f !== fingerprint) throw new Error("the cursor belongs to another query (index, direction, conditions or order)");
  const bits = (b: unknown) => typeof b === "string" && /^[01]*$/.test(b);
  const position = (p: unknown) => p === null || typeof p === "string";
  const floor = (x: unknown) => typeof x === "object" && x !== null && bits((x as ShardFloor).bits) && typeof (x as ShardFloor).after === "string";
  // A cursor from before floors were kept per shard has one `floor`, or none.
  const floors = s?.floors ?? (s?.floor ? [s.floor] : []);
  if (!s || !bits(s.leaf) || !position(s.after) || !bits(s.start) || typeof s.wrapped !== "boolean" || !Array.isArray(floors) || !floors.every(floor)) throw new Error("not a cursor of this table");
  return { leaf: s.leaf!, after: s.after!, floors, start: s.start!, wrapped: s.wrapped };
}

/**
 * Where a walk in shard order goes once shard `at.leaf` is done: the node right after its subtree
 * (the sibling of its nearest ancestor-or-self that is a left half), which exists since splits make
 * both halves; after the last shard, the root (its first shard, once asked), unless the walk
 * already wrapped. From that node's start, or from the nearest floor's position if it is under a
 * shard that split. Null once the walk is back under its start: done. Found from the bits alone, not the
 * client's map of splits, which may know less than the cursor does.
 */
export function nextShard(at: ShardCursor): ShardCursor | null {
  const left = at.leaf.lastIndexOf("0");
  if (left < 0 && at.wrapped) return null;
  const next = left < 0 ? "" : `${at.leaf.slice(0, left)}1`;
  const wrapped = at.wrapped || left < 0;
  if (wrapped && next.startsWith(at.start)) return null;
  // The floors over `next`; the walk never comes back under the others. The nearest is the last.
  const floors = at.floors.filter((f) => next.startsWith(f.bits));
  return { ...at, leaf: next, after: floors.at(-1)?.after ?? null, floors, wrapped };
}

export function decodeCursor(cursor: string, fingerprint: string): Position {
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(cursor, "base64url").toString());
  } catch {
    throw new Error("not a cursor of this table");
  }
  const { f, p } = (parsed ?? {}) as { f?: unknown; p?: unknown };
  if (f !== fingerprint) throw new Error("the cursor belongs to another query (index, direction or conditions)");
  if (typeof p !== "string") throw new Error("not a cursor of this table");
  return p;
}

/** Longest error text `redact` returns. */
const REDACTED_LENGTH = 200;

/**
 * An error's text fit for logs and metrics: quoted values (row keys, column values) replaced by
 * `"…"`, and at most REDACTED_LENGTH characters. Errors of this library quote the keys they name.
 */
export function redact(error: unknown): string {
  const text = String((error as Error)?.message ?? error).replace(/"(?:[^"\\]|\\.)*"/g, '"…"');
  return text.length <= REDACTED_LENGTH ? text : `${text.slice(0, REDACTED_LENGTH - 1)}…`;
}

/** Rows a page reads a statement: each read to its end before the next (see readToEnd). */
const READ_CHUNK = 64;

/**
 * Up to `limit` rows, read in statements each read to its end: `chunk(n)` runs the next one (from
 * the last row its caller saw). SQLite refuses DROP and ALTER TABLE while any statement on the
 * connection is unfinished, and a cursor left part-read stays open until it is collected: a page
 * that stopped early would block every drop and rename of its shard.
 *
 * The first statement reads `first` rows, what the caller expects to need (a page's limit), and
 * each after it twice the one before, up to READ_CHUNK: a page of a few rows reads a few rows,
 * and one whose filter skips rows reads on in larger steps.
 */
export function* readToEnd<T>(limit: number, chunk: (n: number) => SqlStorageCursor<T & Record<string, SqlStorageValue>>, first = READ_CHUNK): Generator<T> {
  let size = Math.max(1, Math.min(first, READ_CHUNK));
  for (let read = 0; read < limit; size = Math.min(READ_CHUNK, size * 2)) {
    const n = Math.min(size, limit - read);
    const rows = chunk(n).toArray();
    read += rows.length;
    yield* rows;
    if (rows.length < n) return;
  }
}
