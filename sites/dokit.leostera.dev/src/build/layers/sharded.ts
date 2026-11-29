import { sharded } from "../../figures/sharded.ts";
import type { LayerPage } from "../layer-page.ts";
import { shardedCharts, shardedTable } from "../measured.ts";
import { n, point, runs, sourceConstant, sourceField } from "../results.ts";

const SRC = "src/sharded/index.ts";
const calls = sourceField(SRC, "DEFAULT_SPLIT_POLICY", "callsPerSecond");
const window = sourceField(SRC, "DEFAULT_SPLIT_POLICY", "windowSeconds");
const depth = sourceField(SRC, "DEFAULT_SPLIT_POLICY", "maxDepth");
const splitAt = sourceConstant(SRC, "DEFAULT_SPLIT_AT_BYTES");

const one = point(runs.load, { target: "single", operation: "write", distribution: "uniform", concurrency: 2048 });
const ours = point(runs.load, { target: "presplit", operation: "write", distribution: "uniform", concurrency: 2048 });
const cpOne = point(runs.load, { target: "single", operation: "read", distribution: "control-plane", concurrency: 2048 });
const cpOurs = point(runs.load, { target: "presplit", operation: "read", distribution: "control-plane", concurrency: 2048 });

export const shardedPage: LayerPage = {
  slug: "sharded-object",
  fig: "FIG_001",
  name: "ShardedObject",
  short: "Sharded object",
  pkg: "@leostera/do-kit/sharded",
  lead: "One Durable Object that splits itself into shards as it gets busy. You write it as one object; Workers follow the splits without a line changed.",
  card: "Write one object; it splits by key when a shard stays busy, and Workers learn the splits lazily, one extra hop at most.",
  figure: sharded,
  thumbStep: 6,
  thumbCaption: `split at ${calls} calls/s · 4 shards · one hop to learn`,
  why: {
    heading: "Why reach for a sharded object",
    body: [
      "A Durable Object is one thread with 10 GB of storage. When a hot account, document or room outgrows it, you are left sharding by hand.",
      "Reach for `ShardedObject` when one logical object holds many independent keys and needs more calls per second, or more data, than one object takes. Below that load, a plain Durable Object is simpler and as fast.",
    ],
  },
  how: {
    heading: "Inside the object",
    steps: [
      { title: "Keys route by hash.", body: "A shard is a bit string and owns the SHA-256 hashes that start with it. The shard `01` lives in the object named by its bits without trailing zeros, so when `01` splits, `010` stays put and only `011` moves." },
      { title: "Busy shards split.", body: `A shard splits when its call rate stays above \`callsPerSecond\` (${calls}) for \`windowSeconds\` (${window}), down to \`maxDepth\` (${depth}): up to ${n(2 ** depth)} shards. It also splits at \`splitAtBytes\`, ${splitAt / 1024 ** 3} GiB of database.` },
      { title: "Workers learn lazily.", body: "A Worker routes by the splits it knows, kept in the isolate and the colo cache. A shard that split since answers `moved`; the Worker learns and sends again. A stale map costs one hop, never a wrong answer." },
      { title: "Transactions stay local.", body: "`update` runs your decision synchronously inside one shard's transaction. `routeOf(key)` keeps keys that must be decided together in one shard through every split." },
    ],
  },
  specs: [
    { label: "Storage", value: "SQLite-backed Durable Objects" },
    { label: "Split trigger", value: `${calls} calls/s for ${window} s, or ${splitAt / 1024 ** 3} GiB` },
    { label: "Model", value: "[specs/snapshot-split.ts](https://github.com/leostera/do-kit/blob/main/specs/snapshot-split.ts)" },
  ],
  code: {
    title: "One object to write",
    snippet: `
import { ShardedObject, sharded, type UpdateResult } from "@leostera/do-kit";

export class Counter extends ShardedObject<Env, number> {
  protected nodes() {
    return this.env.COUNTERS;
  }

  async add(keys: readonly string[], amounts: readonly number[]) {
    return this.update(keys, (current): UpdateResult<number, number[]> => {
      const writes = new Map<string, number>();
      const result = keys.map((key, i) => {
        const value = (current.get(key) ?? 0) + amounts[i]!;
        writes.set(key, value);
        return value;
      });
      return { writes, result };
    });
  }
}

// In a Worker:
const counters = sharded(env.COUNTERS, "account-123");
const shards = await counters.call(["apples", "pears"], "add", [2, 1]);
`,
  },
  measured: {
    heading: "What it buys over one Durable Object",
    body: [
      `At 2,048 writes in flight one Durable Object completes ${n(one.operationsPerSecond)} writes/s with a p99 of ${n(one.latencyMs.p99)} ms. The same object split into 16 shards completes **${n(ours.operationsPerSecond)} writes/s with a p99 of ${n(ours.latencyMs.p99)} ms**.`,
      `Ten hot configuration objects, read 95% of the time: at 2,048 in flight one object served ${n(cpOne.operationsPerSecond)} calls/s and failed ${n(cpOne.errors)}; 16 shards served **${n(cpOurs.operationsPerSecond)} calls/s, ${cpOurs.errors ? `${n(cpOurs.errors)} failed` : "none failed"}**. A shard cannot split one key, so the most popular key caps it.`,
      "Measured on Cloudflare's network, drivers in several regions, 10 s per point. The 16-shard object was presplit: these numbers show the capacity splitting gives, not the cost of the splits along the way. That is the next figure.",
    ],
    table: shardedTable(),
    charts: shardedCharts,
  },
  links: [
    { label: "RFD0001", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0001-sharded-object.md" },
    { label: "Source", href: "https://github.com/leostera/do-kit/tree/main/src/sharded" },
    { label: "Example: counters", href: "https://github.com/leostera/do-kit/tree/main/examples/sharded-object/counters" },
  ],
};
