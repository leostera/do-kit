import { split as figure } from "../../figures/split.ts";
import type { LayerPage } from "../layer-page.ts";
import { splitCharts, splitTable } from "../measured.ts";
import { ms, seconds, split } from "../results.ts";

const at128 = split("split", 128)!;
const legacy128 = split("legacy", 128)!;
const at1g = split("split", 1024)!;

export const splitPage: LayerPage = {
  slug: "splits",
  fig: "FIG_002",
  name: "Splits",
  short: "Splits",
  pkg: "@leostera/do-kit/sharded",
  lead: "How a shard hands half of its keys to a new object: one storage snapshot, a claim, and a commit. Seconds, not minutes, and the object keeps serving.",
  card: "A split moves only the half that leaves, with one snapshot. Writes to that half wait; everything else goes on.",
  figure,
  thumbStep: 3,
  thumbCaption: "warm · hold · snapshot · claim · commit",
  why: {
    heading: "Why a split is cheap",
    body: [
      `A split pays once for the load or the data that caused it. At 128 MiB the snapshot split serves in ${seconds(at128.servingMs)}; copying rows to two new objects took ${seconds(legacy128.doneMs)}, with writes slow throughout.`,
      "You do not call it: a shard splits when its call rate stays high, or when its database reaches `splitAtBytes`. An operator can split one too, with `shardedSplit`.",
    ],
  },
  how: {
    heading: "What the split does",
    steps: [
      { title: "Only half moves.", body: "A shard lives in the object named by its bits without trailing zeros, so `010` stays where `01` was and only `011` goes to a new object. One copy, and no object left behind as a router." },
      { title: "One snapshot, not a row stream.", body: "The new object restores from `ctx.storage.snapshot()`, a point-in-time copy of the whole database made by the storage layer. Where snapshots are unavailable, as in local development, it copies rows instead." },
      { title: "Most traffic never notices.", body: "While the copy is made, reads go on, and so do writes to the half that stays. Only writes to the half that moves wait, and then they go to the new owner." },
      { title: "Cleanup stays out of the way.", body: "Each side deletes the half it gave away in batches of 250 rows from its alarm. Those rows are invisible from the commit onward." },
    ],
  },
  specs: [
    { label: "Compat flag", value: "`durable_object_snapshots`" },
    { label: "Gives up after", value: "`splitTimeoutMs`, 60 s" },
    { label: "Model", value: "[specs/snapshot-split.ts](https://github.com/leostera/do-kit/blob/main/specs/snapshot-split.ts)" },
  ],
  code: {
    title: "The split policy",
    snippet: `
protected override splitPolicy: SplitPolicy = {
  callsPerSecond: 400, // a shard splits above this, sustained over windowSeconds
  windowSeconds: 5,
  maxDepth: 12,        // at most 2^12 shards
  keysPerCall: 25,     // a call weighs 1 + keys / keysPerCall
  initialDepth: 0,     // start at 2^initialDepth shards, for uniformly distributed keys
  copy: "auto",        // "native" snapshots, "logical" row copy, or auto-detect
  splitTimeoutMs: 60_000,
  holdWaitMs: 2_000,   // a write to the half being copied waits this long, then the client retries
  splitAtBytes: 1024 ** 3,        // a shard splits at this much database, whatever its load
  refuseAtBytes: 1.1 * 1024 ** 3, // past this, a write that grows the database is refused (ShardFull)
};
`,
  },
  measured: {
    heading: "Splits take seconds",
    body: [
      `An object seeded with 1 MiB to 1 GiB of 1 KiB rows, split once while 8 writers kept writing to random keys. At 1 GiB the new object served in **${seconds(at1g.servingMs)}**, with a write p99 of ${ms(at1g.writeLatencyMs.p99)} throughout; the slowest write, ${seconds(at1g.writeLatencyMs.max)}, was one that waited for the copy.`,
      "The times are until the new object serves with all of its data. Deleting the half each side gave away continues afterwards, in the background. No write failed in any run.",
    ],
    table: splitTable(),
    charts: splitCharts,
  },
  links: [
    { label: "RFD0001 · Splitting", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0001-sharded-object.md#splitting" },
    { label: "RFD0011 · Size splits", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0011-size-splits.md" },
    { label: "Performance", href: "https://github.com/leostera/do-kit/blob/main/docs/performance.md#how-long-a-split-takes" },
  ],
};
