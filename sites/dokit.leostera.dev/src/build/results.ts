// The measured runs the site cites, read from bench/results at build time. Every number on the
// site that a run measured comes through here, and a lookup that finds no point fails the build,
// so a page can never cite a measurement the results do not have.
import { readFileSync } from "node:fs";
import { join, resolve } from "node:path";

export const REPO = resolve(import.meta.dirname, "../../../..");

export interface Latency {
  readonly p50: number;
  readonly p95: number;
  readonly p99: number;
  readonly max: number;
}

export interface Point {
  readonly target: string;
  readonly operation: string;
  readonly distribution: string;
  readonly concurrency: number;
  readonly operationsPerSecond: number;
  readonly mebibytesPerSecond: number;
  readonly errors: number;
  readonly latencyMs: Latency;
  readonly topology: { readonly leaves: number; readonly rows: number; readonly depth: number } | null;
  readonly leased?: { readonly sourceDirectReadsPerSecond: number; readonly sourceRelayReadsPerSecond: number; readonly writesPerSecond: number; readonly relays: number } | null;
}

export interface SplitRun {
  readonly target: "split" | "two-copy" | "legacy";
  readonly bytes: number;
  readonly servingMs: number;
  readonly doneMs: number;
  readonly errors: number;
  readonly writeLatencyMs: Latency;
}

export interface Run {
  readonly file: string;
  readonly generatedAt: string;
  readonly points: readonly Point[];
  readonly splits: readonly SplitRun[];
  readonly controlPlaneKeys?: number;
}

export interface WorkGraphPoint {
  readonly suite: string;
  readonly shape: string;
  readonly runners: number;
  readonly units: number;
  readonly chunks: number;
  readonly unitMs: number;
  readonly chunkMs: number;
  readonly span: number;
  readonly elapsedMs: number;
  readonly computed: number;
  readonly faults?: { readonly evict?: number; readonly lose?: number; readonly leaseMs?: number };
  readonly chunkSpan?: number;
}

export interface WorkGraphRun {
  readonly file: string;
  readonly generatedAt: string;
  readonly points: readonly WorkGraphPoint[];
}

function readJson(file: string): unknown {
  return JSON.parse(readFileSync(join(REPO, "bench/results", file), "utf8"));
}

function loadRun(file: string): Run {
  const raw = readJson(file) as Omit<Run, "file" | "splits"> & { splits?: SplitRun[] };
  return { file, generatedAt: raw.generatedAt, points: raw.points, splits: raw.splits ?? [], ...(raw.controlPlaneKeys === undefined ? {} : { controlPlaneKeys: raw.controlPlaneKeys }) };
}

/** The runs bench/plot.ts draws the README's graphs from, and the work graph run. */
export const runs = {
  load: loadRun("latest.json"),
  table: loadRun("table.json"),
  indexed: loadRun("indexed.json"),
  atomic: loadRun("atomic.json"),
  leased: loadRun("leased.json"),
  apply: loadRun("apply.json"),
};

export const workgraph: WorkGraphRun = (() => {
  const raw = readJson("workgraph.json") as { generatedAt: string; points: WorkGraphPoint[] };
  return { file: "workgraph.json", generatedAt: raw.generatedAt, points: raw.points };
})();

export interface Query {
  readonly target: string;
  readonly operation: string;
  readonly distribution?: string;
  readonly concurrency: number;
}

/** The one point of a run that matches; the build fails if there is none, or more than one. */
export function point(run: Run, q: Query): Point {
  const found = run.points.filter((p) => p.target === q.target && p.operation === q.operation && (q.distribution === undefined || p.distribution === q.distribution) && p.concurrency === q.concurrency);
  if (found.length !== 1) throw new Error(`${run.file}: ${found.length} points for ${JSON.stringify(q)}`);
  return found[0]!;
}

export function series(run: Run, q: Omit<Query, "concurrency">): Point[] {
  return run.points.filter((p) => p.target === q.target && p.operation === q.operation && (q.distribution === undefined || p.distribution === q.distribution)).sort((a, b) => a.concurrency - b.concurrency);
}

export function levels(run: Run, filter: (p: Point) => boolean = () => true): number[] {
  return [...new Set(run.points.filter(filter).map((p) => p.concurrency))].sort((a, b) => a - b);
}

export function split(target: SplitRun["target"], mib: number): SplitRun | undefined {
  return runs.load.splits.find((s) => s.target === target && s.bytes === mib * 1048576);
}

export function day(run: { readonly generatedAt: string }): string {
  return run.generatedAt.slice(0, 10);
}

// ---- Formatting: one way to write each kind of number, everywhere on the site ----

/** 9295.4 → "9,295"; 0.4 → "0.4". */
export function n(v: number): string {
  if (v !== 0 && Math.abs(v) < 10) return String(Number(v.toPrecision(2)));
  return Math.round(v).toLocaleString("en-US");
}

/** Milliseconds as "860 ms", or seconds past 10 s as "29.5 s". */
export function ms(v: number): string {
  return v >= 10_000 ? `${(v / 1000).toFixed(1)} s` : `${n(v)} ms`;
}

export function seconds(v: number): string {
  return `${(v / 1000).toFixed(1)} s`;
}

export function mib(bytes: number): string {
  return bytes >= 1024 ** 3 ? `${bytes / 1024 ** 3} GiB` : `${bytes / 1024 ** 2} MiB`;
}

/** A constant as the source defines it: `export const NAME = <number expression>;`. */
export function sourceConstant(file: string, name: string): number {
  const text = readFileSync(join(REPO, file), "utf8");
  const match = new RegExp(`export const ${name}\\s*(?::[^=]+)?=\\s*([0-9_.*\\s]+);`).exec(text);
  if (!match) throw new Error(`${file}: no numeric export const ${name}`);
  const expr = match[1]!.replace(/_/g, "").trim();
  if (!/^[0-9.\s*]+$/.test(expr)) throw new Error(`${file}: ${name} is not a number expression`);
  return expr.split("**").map((s) => s.split("*").reduce((a, b) => a * Number(b), 1)).reduceRight((exp, base) => base ** exp);
}

/** A field of an object literal constant, such as DEFAULT_SPLIT_POLICY's callsPerSecond. */
export function sourceField(file: string, name: string, field: string): number {
  const text = readFileSync(join(REPO, file), "utf8");
  const decl = new RegExp(`export const ${name}[^=]*=\\s*\\{([^}]*)\\}`).exec(text);
  if (!decl) throw new Error(`${file}: no object export const ${name}`);
  const value = new RegExp(`\\b${field}:\\s*([0-9_]+)`).exec(decl[1]!);
  if (!value) throw new Error(`${file}: ${name} has no numeric ${field}`);
  return Number(value[1]!.replace(/_/g, ""));
}
