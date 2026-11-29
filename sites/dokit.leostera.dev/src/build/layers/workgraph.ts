import { workgraph as figure } from "../../figures/workgraph.ts";
import type { LayerPage } from "../layer-page.ts";
import { workgraphCharts, workgraphRow, workgraphTable } from "../measured.ts";
import { seconds } from "../results.ts";

const forest = workgraphRow("forest");
const chain = workgraphRow("chain");

export const workgraphPage: LayerPage = {
  slug: "work-graphs",
  fig: "FIG_007",
  name: "Work graphs",
  short: "Work graphs",
  pkg: "@leostera/do-kit/workgraph",
  lead: "Work too big for one invocation's CPU, spread over many runners. You write a graph of pure units; do-kit cuts it into chunks that each fit one invocation, and runners pull them from a coordinator.",
  card: "A graph of pure units, cut into chunks that fit one invocation, pulled by N runners; results keyed by their inputs and reused.",
  figure,
  thumbStep: 4,
  thumbCaption: "plan · lease · compute · store by hash",
  why: {
    heading: "Why reach for work graphs",
    body: [
      "An invocation gets at most 5 minutes of CPU. Some work is a graph of pure pieces with far more than that in total: resolving the deltas of a large git pack, rebuilding a derived index, an import of many objects.",
      "Each unit's result is stored before its chunk counts as done, under a hash of its inputs (or of its key), so a retried chunk, a runner evicted partway, and a later run all do the same thing: compute what is missing.",
    ],
  },
  how: {
    heading: "What a run does",
    steps: [
      { title: "Plan.", body: "`planWorkGraph(g, { chunkMs })` cuts the graph into chunks sized to the CPU budget. A tree too big for one chunk is cut, and the piece below replays the path above it or loads its stored value." },
      { title: "Lease.", body: "`run.start({ runners })` starts N runners, Durable Objects that pull one chunk per alarm from the run's coordinator. A lease that runs out passes the chunk on." },
      { title: "Compute and store.", body: "Units are pure: `(input, parent's value, results it runs after) → { result, value }`. Keep bulk outputs in your storage under the unit's key and return a receipt; results are capped at 1 MiB." },
      { title: "Leave nothing behind.", body: "Once a run is done, failed, deleted or past its deadline, its runners, coordinator and results store delete their storage and alarms. The status is kept for an hour by default." },
    ],
  },
  specs: [
    { label: "Unit cost", value: "At least about 10 ms, for ~1% overhead" },
    { label: "Bound", value: "T₁/N + T∞" },
    { label: "Model", value: "[specs/work-graph-run.ts](https://github.com/leostera/do-kit/blob/main/specs/work-graph-run.ts)" },
  ],
  code: {
    title: "A graph, planned and run",
    snippet: `
import { defineTask, ownResultsName, planWorkGraph, workGraphOf, workGraphResults, workGraphRun } from "@leostera/do-kit";

// A task is a pure function: (input, parent's value, results it runs after) → { result, value }.
const slice = defineTask({
  name: "slice", version: "1",
  async compute(input: { pack: string; trees: Uint8Array }, _parent: null, _after: {}, { env }) {
    const rows = await resolveTrees(env, input.pack, input.trees); // the app's code
    await env.INDEX.put(\`\${input.pack}/\${sliceKey(input.trees)}\`, encodeRows(rows));
    return { result: { objects: rows.length, digest: await digestOf(rows) }, value: null };
  },
});

const g = workGraphOf({ slice });
const refs = slicesOf(pack).map((s, i) => g.add(slice, \`pack-1234/slice-\${i}\`, { pack: "pack-1234", trees: s.trees }, { cost: s.estimatedMs }));

const plan = planWorkGraph(g, { chunkMs: 30_000, identity: "key" });
const run = workGraphRun(env.GRAPH_COORDINATORS, "pack-1234");
await run.submit(plan);
await run.start({ runners: 32, deadlineMs: 15 * 60_000 });
await run.status(); // later: { state: "done", units: { computed, reused }, busyMs, ... }
await workGraphResults(env.GRAPH_RESULTS, ownResultsName("pack-1234")).get(plan, refs[0]);
`,
  },
  measured: {
    heading: "How close to the bound, measured",
    body: [
      `A graph's time on N runners is bounded by T₁/N + T∞: its work over N, plus its longest chain. Measured on Cloudflare's network with units that burn 5 ms of CPU each, chunks of 1 s, every run computing from scratch: 40,000 units in trees of 5 took ${seconds(forest.t1)} on one runner and **${seconds(forest.t64)} on 64**.`,
      `A chain is its own span: no runner count helps it (${seconds(chain.t1)} on one runner, ${seconds(chain.t64)} on 64). Speedups are against the same run's single runner, so they hold whatever machines the runners land on.`,
    ],
    table: workgraphTable(),
    charts: workgraphCharts,
  },
  links: [
    { label: "RFD0005", href: "https://github.com/leostera/do-kit/blob/main/docs/rfds/RFD0005-work-graphs.md" },
    { label: "Source", href: "https://github.com/leostera/do-kit/tree/main/src/workgraph" },
    { label: "Bench method", href: "https://github.com/leostera/do-kit/blob/main/bench/README.md#work-graphs" },
  ],
};
