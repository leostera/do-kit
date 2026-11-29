import { atomic as figure } from "../../figures/atomic.ts";
import type { LayerPage } from "../layer-page.ts";
import { atomicCharts, atomicTable } from "../measured.ts";
import { ms, n, point, runs, sourceConstant } from "../results.ts";

const hold = sourceConstant("src/sharded/atomic.ts", "ATOMIC_HOLD_MS");
const one = (op: string) => point(runs.atomic, { target: "presplit", operation: op, distribution: "uniform", concurrency: 1 });
const hot = (op: string, c: number) => point(runs.atomic, { target: "presplit", operation: op, distribution: "hot", concurrency: c });

export const atomicPage: LayerPage = {
  slug: "atomic-calls",
  fig: "FIG_005",
  name: "atomically",
  short: "Atomic calls",
  pkg: "@leostera/do-kit/sharded",
  lead: "Keys on different shards that must change together, all or nothing. One call to the primary shard, which prepares on the others, decides, and commits.",
  card: "All-or-nothing across shards: the primary prepares, the others hold their keys until the outcome, then every share applies.",
  figure,
  thumbStep: 3,
  thumbCaption: "call · prepare · hold · decide · commit",
  why: {
    heading: "Why reach for atomic calls",
    body: [
      "`update` is transactional within one shard. Keys that must be decided together can share a shard: declare `routeOf(key)` and they stay together through every split. That is the cheap answer, and the one to try first.",
      "Keys that can't share a shard can still change together with `client.atomically(keys, method, payloads, ...args)`. Use it for keys that rarely contend: an atomic call costs a few round trips and holds its keys meanwhile.",
    ],
  },
  how: {
    heading: "What an atomic call does",
    steps: [
      { title: "One call to the primary.", body: "The shard of the smallest key coordinates. Keys in one shard are one ordinary call." },
      { title: "Prepare and hold.", body: "Each other shard runs the method's `check` from the rows in the transaction that holds the keys, stores the hold, and returns `{ staged }` or `{ refused }`. Writes to held keys wait; reads see the rows from before." },
      { title: "Decide, then apply.", body: "With every share staged, the primary stores the outcome; each shard runs `apply` in the transaction that releases its hold. The caller gets `{ committed: true, results }` or `{ committed: false, refusals }`." },
      { title: "No rings of waits.", body: `A call that meets an older call's hold gives way and is made again. A primary that restarts mid-call leaves holds that end at their deadline, ${hold / 1000} s, with its outcome.` },
    ],
  },
  specs: [
    { label: "Hold deadline", value: `\`ATOMIC_HOLD_MS\`, ${hold / 1000} s` },
    { label: "Method", value: "`gather` · `check` · `apply` · `applied`" },
    { label: "Model", value: "[specs/atomic-across-shards.ts](https://github.com/leostera/do-kit/blob/main/specs/atomic-across-shards.ts)" },
  ],
  code: {
    title: "An atomic method, as benchmarked",
    snippet: `
import { ShardedObject, sharded, type AtomicMethod } from "@leostera/do-kit";

export class KV extends ShardedObject<Env, string> {
  // put, all or nothing across shards: the method the benchmark below measures.
  protected override atomic: Record<string, AtomicMethod<string, undefined, [string, string][], never, number>> = {
    put: {
      // check decides from the rows in the transaction that holds the keys: { staged } or { refused }.
      check: (_current, keys, payloads) => ({ staged: keys.map((key, i) => [key, payloads![i] as string] as [string, string]) }),
      // apply's writes land in the transaction that releases the hold.
      apply: (_current, staged) => ({ writes: new Map(staged), result: staged.length }),
    },
  };
  protected nodes() { return this.env.KV; }
}

// In a Worker:
const outcome = await sharded(env.KV, "kv").atomically(["a", "m", "x"], "put", ["1", "2", "3"]);
// { committed: true, results } | { committed: false, refusals }
`,
  },
  measured: {
    heading: "Keys that change together, measured",
    body: [
      `With one call in flight an atomic put to 2 keys took **p50 ${ms(one("atomic-2").latencyMs.p50)}**, against ${ms(one("multi-2").latencyMs.p50)} for the plain call: the caller sends it to the primary, which prepares on the others, decides, and commits, with the holds written to storage on the way.`,
      `Throughput scales with shards, at a third to a half of the plain call's. On eight hot keys a younger call meeting an older one's hold gives way and retries: with 2 keys, ${n(hot("atomic-2", 16).operationsPerSecond)} calls/s at 16 in flight. Keep hot keys that change together in one shard.`,
    ],
    table: atomicTable(),
    charts: atomicCharts,
  },
  links: [
    { label: "RFD0008", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0008-atomic-calls-across-shards.md" },
    { label: "RFD0006 · routeOf", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0006-co-location.md" },
    { label: "Source", href: "https://github.com/leostera/do-kit/blob/main/src/sharded/atomic.ts" },
  ],
};
