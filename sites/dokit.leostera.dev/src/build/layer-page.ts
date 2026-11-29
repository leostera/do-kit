// A layer's page: what it is, the drawing of it working, why and how, its interface, and what it
// measured against one Durable Object.
import type { AnyFigure } from "../figures/engine.ts";
import { escape, highlight, md } from "./html.ts";
import { figurePlate, margins, page, SITE } from "./layout.ts";

export interface LayerPage {
  readonly slug: string;
  readonly fig: string;
  readonly name: string;
  readonly short: string;
  readonly pkg: string;
  readonly lead: string;
  readonly card: string;
  readonly figure: AnyFigure;
  /** The state after this many script steps is the drawing on the index card. */
  readonly thumbStep: number;
  readonly thumbCaption: string;
  readonly why: { readonly heading: string; readonly body: readonly string[] };
  readonly how: { readonly heading: string; readonly steps: readonly { readonly title: string; readonly body: string }[] };
  readonly specs: readonly { readonly label: string; readonly value: string }[];
  readonly code: { readonly title: string; readonly snippet: string };
  readonly measured: { readonly heading: string; readonly body: readonly string[]; readonly charts: readonly string[]; readonly table?: string };
  readonly links: readonly { readonly label: string; readonly href: string }[];
}

export function href(p: LayerPage): string {
  return `/${p.slug}/`;
}

export function renderLayer(p: LayerPage, prev: LayerPage | undefined, next: LayerPage | undefined, total: number): string {
  const hero = `<section class="plate hero-plate detail-hero">
  ${margins(p.fig, p.short.toUpperCase())}
  <div class="hero-grid">
    <div>
      <div class="hero-tags"><span class="variant-pill">${escape(p.fig)} // Interactive cutaway</span><span class="pkg-tag">${escape(p.pkg)}</span></div>
      <h1 class="hero-title">${escape(p.name)}</h1>
      <p class="hero-lead">${md(p.lead)}</p>
    </div>
    <div class="hero-actions hero-actions-row">
      ${p.links.map((l, i) => `<a class="btn${i === 0 ? " primary" : ""}" href="${escape(l.href)}">${escape(l.label)} <span aria-hidden="true">↗</span></a>`).join("")}
    </div>
  </div>
</section>`;

  const spec = `<article class="plate spec-card">
  ${margins(`SPEC // ${p.fig.slice(4)}`, "WHY AND HOW")}
  <h2>${escape(p.why.heading)}</h2>
  ${p.why.body.map((b) => `<p>${md(b)}</p>`).join("")}
  <hr class="spec-divider">
  <h2>${escape(p.how.heading)}</h2>
  <ol class="spec-steps">${p.how.steps.map((s, i) => `<li><span class="step-num">${String(i + 1).padStart(2, "0")}</span><span><strong>${md(s.title)}</strong> ${md(s.body)}</span></li>`).join("")}</ol>
  <dl class="spec-table">${p.specs.map((s) => `<div class="spec-kv"><dt>${escape(s.label)}</dt><dd>${md(s.value)}</dd></div>`).join("")}</dl>
</article>`;

  const codeId = `code-${p.slug}`;
  const code = `<aside class="plate code-plate">
  ${margins(`API // ${p.fig.slice(4)}`, "TYPESCRIPT")}
  <div class="code-head">
    <h2>${escape(p.code.title)}</h2>
    <button class="btn ghost" type="button" data-copy="#${codeId}">Copy</button>
  </div>
  <div class="code-frame"><pre><code id="${codeId}">${highlight(p.code.snippet.trim())}</code></pre></div>
  <p class="code-foot">Import: <code>${escape(p.pkg)}</code> · <a href="${SITE.repo}#readme">Full reference in the README ↗</a></p>
</aside>`;

  const measured = `<section class="plate measured-plate" aria-labelledby="measured-${p.slug}">
  ${margins(`BENCH // ${p.fig.slice(4)}`, "MEASURED ON CLOUDFLARE")}
  <h2 id="measured-${p.slug}">${escape(p.measured.heading)}</h2>
  <div class="measured-body">${p.measured.body.map((b) => `<p>${md(b)}</p>`).join("")}</div>
  ${p.measured.table ?? ""}
  <div class="chart-grid">${p.measured.charts.join("")}</div>
</section>`;

  const pager = `<nav class="pager" aria-label="Layers">
  ${prev ? `<a class="btn pager-prev" href="${href(prev)}" data-prev rel="prev">← ${escape(prev.fig)}: ${escape(prev.short)}</a>` : `<a class="btn pager-prev" href="/" data-prev rel="prev">← Index</a>`}
  <a class="btn ghost" href="/">All ${total} layers</a>
  ${next ? `<a class="btn pager-next" href="${href(next)}" data-next rel="next">${escape(next.fig)}: ${escape(next.short)} →</a>` : `<a class="btn pager-next" href="/#measured" data-next rel="next">Measured →</a>`}
</nav>`;

  return page({
    path: href(p),
    title: `${p.name} — do-kit`,
    description: p.card,
    crumb: { fig: p.fig, name: p.short },
    body: `${hero}\n${figurePlate(p.figure, p.fig)}\n<section class="explainer-grid">${spec}${code}</section>\n${measured}\n${pager}`,
  });
}
