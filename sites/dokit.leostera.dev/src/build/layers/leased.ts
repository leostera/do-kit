import { leased as figure } from "../../figures/leased.ts";
import type { LayerPage } from "../layer-page.ts";
import { leasedCharts, leasedTable } from "../measured.ts";
import { ms, n, point, runs, sourceConstant } from "../results.ts";

const LEASE = sourceConstant("src/leased/read-leases.ts", "READ_LEASE_MS");
const RENEW = sourceConstant("src/leased/read-leases.ts", "RENEW_MS");
const WRITTEN = sourceConstant("src/leased/read-leases.ts", "WRITTEN_MS");
const HOT = sourceConstant("src/leased/relay-plan.ts", "HOT_READS");
const mixedOne = point(runs.leased, { target: "reader-single", operation: "mixed", distribution: "hot", concurrency: 1024 });
const mixedOurs = point(runs.leased, { target: "reader-leased", operation: "mixed", distribution: "hot", concurrency: 1024 });

export const leasedPage: LayerPage = {
  slug: "leased-reads",
  fig: "FIG_006",
  name: "Leased reads",
  short: "Leased reads",
  pkg: "@leostera/do-kit/leased",
  lead: "One hot key, read through relays and isolates, never stale. The object that holds the key lends it out for a second at a time, and a write waits only until those leases are over or given back.",
  card: "A hot key lent to relays a second at a time: isolates read it from memory, and a write is acknowledged once the leases are back.",
  figure,
  thumbStep: 3,
  thumbCaption: "source · relays · isolate sub-leases",
  why: {
    heading: "Why reach for leased reads",
    body: [
      "Splitting spreads keys over objects, so it can't help one key that everyone reads: a ref, a config document, a feature flag, a revocation entry. A TTL cache would serve the old value after a write returned.",
      "Leased reads spread the reads of that key over relays and isolates and keep the promise a cache can't: once a write is acknowledged, no read anywhere sees the value from before. It was built for git refs read thousands of times a second while they are pushed rarely.",
    ],
  },
  how: {
    heading: "The three parts",
    steps: [
      { title: "`ReadLeases`, in the source.", body: `Grants leases of ${LEASE / 1000} s, ending 150 ms late by its own clock while the holder ends 150 ms early by its own, so only clock rates must agree. Holds a write to a leased key until its leases are over or given back, and stores how far its leases reach, so a restarted source holds writes until then.` },
      { title: "`RelayReads`, in a relay.", body: `Answers from its lease and renews it ${RENEW} ms early; without one, asks share a source read that started after they arrived. Isolates take sub-leases inside the relay's.` },
      { title: "`RelayPlan`, in the source.", body: `A key is hot past \`HOT_READS\` (${HOT}) direct reads a second. The plan sizes its relays from their reports and arranges them in a tree, fanout 8, so the source answers at most 8.` },
      { title: "Writes stay correct.", body: `A key written in the last \`WRITTEN_MS\` (${WRITTEN / 1000} s) isn't lent to relays, so a lease never holds the next write; its readers read the source and cache under their own leases.` },
    ],
  },
  specs: [
    { label: "Lease", value: `${LEASE / 1000} s, renewed ${RENEW} ms early` },
    { label: "Wiring", value: "[bench/worker/src/leased.ts](https://github.com/leostera/do-kit/blob/main/bench/worker/src/leased.ts), about 150 lines" },
    { label: "Model", value: "[specs/leased-reads.ts](https://github.com/leostera/do-kit/blob/main/specs/leased-reads.ts)" },
  ],
  code: {
    title: "A write, in the source",
    snippet: `
/** Commits at once; acknowledged once every lease on the key is over or given back. */
async write(name: string, key: string, value: string): Promise<void> {
  const before = this.committed(key);
  this.ctx.storage.transactionSync(() => {
    this.sql.exec("INSERT INTO kv (key, value) VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value", key, value);
    this.leases.holdUntil([{ key, before }]);
  });
  await Promise.all(
    this.leases.toRevoke(key).map(async (revoked) => {
      const inMs = await relayStub(this.env, this.name, revoked.holder).revoke(key).catch(() => null);
      if (inMs !== null) this.leases.returned(key, revoked, inMs);
    }),
  );
  const wait = this.leases.shownAt(key) - Date.now();
  if (wait > 0) await sleep(wait);
}
`,
  },
  measured: {
    heading: "One hot key, measured",
    body: [
      "One key of 1 KiB, read by drivers in five regions. Each driver is an isolate that keeps its sub-lease in memory, as an app's Worker would. At these rates the load generator is the limit, not the system.",
      `A key that is written too is still helped: with 1% of calls writing it, leased reads did **${n(mixedOurs.operationsPerSecond)} calls/s at 1,024 in flight, p50 ${ms(mixedOurs.latencyMs.p50)}**, where one object did ${n(mixedOne.operationsPerSecond)}, p50 ${ms(mixedOne.latencyMs.p50)}. The cost is in the writes: each is acknowledged up to a second later.`,
    ],
    table: leasedTable(),
    charts: leasedCharts,
  },
  links: [
    { label: "README · Leased reads", href: "https://github.com/leostera/do-kit#leased-reads-one-hot-key-read-through-relays" },
    { label: "RFD0004", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0004-leased-reads.md" },
    { label: "Source", href: "https://github.com/leostera/do-kit/tree/main/src/leased" },
  ],
};
