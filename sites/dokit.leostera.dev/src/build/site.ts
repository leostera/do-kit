// Every page of the site, rendered to HTML. vite.config.ts writes them out and bundles their assets.
import type { AnyFigure } from "../figures/engine.ts";
import { escape, md } from "./html.ts";
import { href, renderLayer, type LayerPage } from "./layer-page.ts";
import { margins, page, SITE } from "./layout.ts";
import { shardedPage } from "./layers/sharded.ts";
import { splitPage } from "./layers/split.ts";
import { tablePage } from "./layers/table.ts";
import { workgraphPage } from "./layers/workgraph.ts";
import { leasedPage } from "./layers/leased.ts";
import { atomicPage } from "./layers/atomic.ts";
import { indexedPage } from "./layers/indexed.ts";
import { dataTable, shardedCharts } from "./measured.ts";
import { day, ms, n, point, runs } from "./results.ts";

export const layers: readonly LayerPage[] = [shardedPage, splitPage, tablePage, indexedPage, atomicPage, leasedPage, workgraphPage];

function byFig(fig: string): LayerPage | undefined {
  return layers.find((l) => l.fig === fig);
}

/** The figure's state after the first `steps` steps of its script, without packets in flight. */
function thumbnail(fig: AnyFigure, steps: number): string {
  let s = fig.initial();
  for (const step of fig.script.slice(0, steps)) s = step.apply(s);
  const [w, h] = fig.viewBox;
  return `<svg viewBox="0 0 ${w} ${h}" class="figure-svg thumb" aria-hidden="true">${fig.render({ ...s, packets: [], fresh: [] })}</svg>`;
}

function card(l: LayerPage): string {
  return `<a class="plate gallery-card" href="${href(l)}">
  ${margins(`${l.fig}S`, l.short.toUpperCase())}
  <div class="gallery-card-head"><span class="variant-pill">${escape(l.fig)}</span><span class="pkg-tag">${escape(l.pkg)}</span></div>
  <div class="gallery-card-svg">${thumbnail(l.figure, l.thumbStep)}<p class="gallery-card-caption">${escape(l.thumbCaption)}</p></div>
  <div class="gallery-card-meta">
    <h3 class="gallery-card-title"><span>${escape(l.name)}</span><span class="gallery-card-arrow">Inspect →</span></h3>
    <p class="gallery-card-desc">${md(l.card)}</p>
  </div>
</a>`;
}

interface Branch {
  readonly when: string;
  readonly fig?: string;
  readonly use: string;
  readonly kids?: readonly Branch[];
}

// The README's "Which layer do you need?", as a drawing.
const TREE: readonly Branch[] = [
  {
    when: "Calls to many keys: accounts, documents, rows",
    fig: "FIG_001",
    use: "ShardedObject: splits itself by key as it gets busy",
    kids: [
      {
        when: "The state is rows you get, write and walk",
        fig: "FIG_003",
        use: "ShardedTable",
        kids: [{ when: "Looked up by another column, unique across the table, or listed by partition", fig: "FIG_004", use: "IndexedTable" }],
      },
      {
        when: "Some keys must change together",
        use: "",
        kids: [
          { when: "They can live in one shard", use: "`routeOf`: one transaction, as before" },
          { when: "They can't", fig: "FIG_005", use: "`atomically`: all or nothing across shards" },
        ],
      },
    ],
  },
  { when: "Data: more than one object should hold", fig: "FIG_002", use: "ShardedObject: a shard splits at 1 GiB" },
  { when: "Reads of one key: a flag, a config, a ref", fig: "FIG_006", use: "Leased reads: readers cache it, never stale" },
  { when: "CPU: one job needs more than one invocation", fig: "FIG_007", use: "Work graphs" },
];

function branch(b: Branch): string {
  const target = b.fig && byFig(b.fig);
  const use = b.use ? (target ? `<a class="tree-use" href="${href(target)}"><span class="tree-fig">${b.fig}</span>${md(b.use)}</a>` : `<span class="tree-use">${b.fig ? `<span class="tree-fig">${b.fig}</span>` : ""}${md(b.use)}</span>`) : "";
  return `<li><div class="tree-row"><span class="tree-when">${md(b.when)}</span>${use}</div>${b.kids ? `<ul>${b.kids.map(branch).join("")}</ul>` : ""}</li>`;
}

function comparison(): string {
  const r = (label: string, layer: string, one: string, ours: string) => `<tr><th scope="row">${label}</th><td>${one}</td><td>${ours}</td><td><code>${layer}</code></td></tr>`;
  const at = (run: typeof runs.load, target: string, operation: string, concurrency: number, distribution?: string) => point(run, { target, operation, concurrency, ...(distribution ? { distribution } : {}) });
  const fmt = (p: ReturnType<typeof at>, unit: string, lat: "p50" | "p99" = "p99") => `${n(p.operationsPerSecond)} ${unit}, ${p.errors ? `${n(p.errors)} failed` : `${lat} ${ms(p.latencyMs[lat])}`}`;
  const rows = [
    r("Write 1 KiB values to many keys, 2,048 in flight", "ShardedObject", fmt(at(runs.load, "single", "write", 2048, "uniform"), "writes/s"), `<strong>${fmt(at(runs.load, "presplit", "write", 2048, "uniform"), "writes/s")}</strong> (16 shards)`),
    r("Read many keys, 2,048 in flight", "ShardedObject", fmt(at(runs.load, "single", "read", 2048, "uniform"), "reads/s"), `<strong>${fmt(at(runs.load, "presplit", "read", 2048, "uniform"), "reads/s")}</strong>`),
    r("Ten hot config objects, 95% reads, 2,048 in flight", "ShardedObject", fmt(at(runs.load, "single", "read", 2048, "control-plane"), "calls/s"), `<strong>${fmt(at(runs.load, "presplit", "read", 2048, "control-plane"), "calls/s")}</strong> (16 shards)`),
    r("Store more than one object holds", "ShardedObject", "not possible: one object stops at 10 GB", "a shard splits at 1 GiB of database, up to 2<sup>maxDepth</sup> shards"),
    r("Write a table row with two indexes, 1,024 in flight", "ShardedTable", fmt(at(runs.table, "table-1", "write", 1024), "writes/s"), `<strong>${fmt(at(runs.table, "table-64", "write", 1024), "writes/s")}</strong> (64 shards)`),
    r("Get a table row by key, 1,024 in flight", "ShardedTable", fmt(at(runs.table, "table-1", "read", 1024), "reads/s"), `<strong>${fmt(at(runs.table, "table-16", "read", 1024), "reads/s")}</strong> (16 shards)`),
    r("List one team's rows, newest first, 1,024 in flight", "IndexedTable", fmt(at(runs.indexed, "table-1", "list", 1024), "pages/s"), `<strong>${fmt(at(runs.indexed, "indexed-16", "list", 1024), "pages/s", "p50")}</strong> (16 + 16 shards)`),
    r("Read one hot key, 1,024 in flight", "RelayReads", fmt(at(runs.leased, "reader-single", "read", 1024, "hot"), "reads/s", "p50"), `<strong>${fmt(at(runs.leased, "reader-leased", "read", 1024, "hot"), "reads/s", "p50")}</strong>`),
    r("The same key, with 1% of calls writing it", "RelayReads", fmt(at(runs.leased, "reader-single", "mixed", 1024, "hot"), "calls/s", "p50"), `<strong>${fmt(at(runs.leased, "reader-leased", "mixed", 1024, "hot"), "calls/s", "p50")}</strong>`),
    r("Change 2 keys together, 1,024 in flight", "atomically", "one transaction, within one object's limit", `${fmt(at(runs.atomic, "presplit", "atomic-2", 1024, "uniform"), "calls/s", "p50")} across 16 shards`),
  ];
  return dataTable(["What you do", "One Durable Object", "With do-kit", "Layer"], rows, "*.json");
}

function index(): string {
  const throughput = shardedCharts[0]!;
  const body = `<section class="plate hero-plate">
  ${margins("INDEX // 00", "DO-KIT")}
  <div class="hero-grid">
    <div>
      <div class="hero-tags"><span class="variant-pill">Interactive technical manual</span><span class="pkg-tag">leostera/do-kit</span></div>
      <h1 class="hero-title">do-kit</h1>
      <p class="hero-subtitle">${escape(SITE.tagline)}.</p>
      <p class="hero-lead">Building blocks that make many Durable Objects act as one database. Split an object by key, keep a table across the pieces, index it globally, lend out a hot key, make a few keys change together, or spread a big job over many runners. Take only the layers your problem needs.</p>
    </div>
    <div class="hero-actions">
      <div class="install-box"><span class="install-cmd"><span class="prompt" aria-hidden="true">$</span><code id="install-cmd">bun add github:leostera/do-kit</code></span><button class="btn ghost btn-sm" type="button" data-copy="#install-cmd">Copy</button></div>
      <div class="hero-cta-row">
        <a class="btn primary" href="${SITE.repo}">GitHub <span aria-hidden="true">↗</span></a>
        <a class="btn" href="/sharded-object/">Start FIG_001 →</a>
      </div>
    </div>
  </div>
  <div class="spec-ribbon">
    <span><strong>Every layer</strong> measured against one plain Durable Object</span>
    <span><strong>Every protocol</strong> model-checked: splits, walks, atomic calls, leases, indexes</span>
  </div>
</section>

<div class="section-bar"><h2>Which layer do you need? <span class="section-count">START FROM WHAT IS GOING WRONG</span></h2><span class="hint">None of these? A plain Durable Object is simpler and as fast</span></div>
<section class="plate tree-plate" aria-label="Which layer do you need">
  ${margins("DECISION // 00", "ONE OBJECT CAN'T KEEP UP. WITH WHAT?")}
  <ul class="tree">${TREE.map(branch).join("")}</ul>
</section>

<div class="section-bar"><h2>Layers <span class="section-count">FIG_001 – FIG_00${layers.length}</span></h2><span class="hint">Select a plate to play its cutaway and read its interface</span></div>
<section class="gallery-grid" aria-label="Layers">${layers.map(card).join("")}</section>

<div class="section-bar" id="measured"><h2>Against one Durable Object <span class="section-count">MEASURED ${day(runs.load)} – ${day(runs.apply)}</span></h2><span class="hint">Drivers in five regions · 10 s per point · same code on one object</span></div>
<section class="plate measured-plate" aria-label="Compared with one Durable Object">
  ${margins("BENCH // 00", "MEASURED ON CLOUDFLARE")}
  <div class="measured-body"><p>Each row runs the same code on one plain Durable Object, with the same table schema or the same key and value. Sharding pays at high load, not low: below a few hundred calls in flight one object is as fast or faster, because a sharded call is routed and a new shard may be placed far from the caller.</p></div>
  ${comparison()}
  <div class="chart-grid chart-grid-1">${throughput}</div>
</section>`;
  return page({ path: "/", title: `do-kit — ${SITE.tagline}`, description: "Building blocks that make many Durable Objects act as one database: sharded objects, tables, global indexes, atomic calls, leased reads and work graphs, each measured against one plain object.", body });
}

/** Served by Workers static assets for any path the site doesn't have. */
function notFound(): string {
  const body = `<section class="plate hero-plate">
  ${margins("ERR // 404", "DO-KIT")}
  <h1 class="hero-title">Not on any drawing</h1>
  <p class="hero-lead">This page doesn't exist. The layers are all on the index.</p>
  <div class="hero-cta-row notfound-actions"><a class="btn primary" href="/">All layers</a><a class="btn" href="${SITE.repo}">GitHub <span aria-hidden="true">↗</span></a></div>
</section>`;
  return page({ path: "/404", title: "Not found · do-kit", description: "This page doesn't exist.", body });
}

export async function renderSite(): Promise<{ path: string; html: string }[]> {
  const pages = [{ path: "index.html", html: index() }, { path: "404.html", html: notFound() }];
  layers.forEach((l, i) => pages.push({ path: `${l.slug}/index.html`, html: renderLayer(l, layers[i - 1], layers[i + 1], layers.length) }));
  return pages;
}
