// The frame every page shares: head, navigation, footer, and the plate a figure plays in.
import type { AnyFigure } from "../figures/engine.ts";
import { escape, md } from "./html.ts";

export const SITE = {
  origin: "https://dokit.leostera.dev",
  repo: "https://github.com/leostera/do-kit",
  title: "do-kit",
  tagline: "A database à la carte for Durable Objects",
};

export interface Crumb {
  readonly fig: string;
  readonly name: string;
}

export interface Shell {
  readonly path: string;
  readonly title: string;
  readonly description: string;
  readonly crumb?: Crumb;
  readonly body: string;
}

const THEME_BOOT = `(function(){try{if(localStorage.getItem("dokit-theme")==="blueprint")document.documentElement.classList.add("blueprint")}catch(_){}})();`;

export function page(s: Shell): string {
  const url = `${SITE.origin}${s.path}`;
  const crumb = s.crumb
    ? `<span class="nav-crumb">/ ${escape(s.crumb.fig)} // ${escape(s.crumb.name)}</span><a class="btn ghost nav-all" href="/">All layers</a>`
    : "";
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escape(s.title)}</title>
<meta name="description" content="${escape(s.description)}">
<link rel="canonical" href="${url}">
<meta property="og:type" content="website">
<meta property="og:site_name" content="do-kit">
<meta property="og:url" content="${url}">
<meta property="og:title" content="${escape(s.title)}">
<meta property="og:description" content="${escape(s.description)}">
<meta name="theme-color" content="#f3f5fa">
<link rel="icon" type="image/svg+xml" href="/favicon.svg">
<script>${THEME_BOOT}</script>
<link rel="stylesheet" href="/src/styles/site.css">
<script type="module" src="/src/client/main.ts"></script>
</head>
<body>
<a class="skip" href="#main">Skip to content</a>
<nav class="site-nav" aria-label="Primary">
  <div class="site-nav-inner">
    <div class="nav-left">
      <a class="brand" href="/"><span class="brand-stamp">do-kit</span><span class="brand-title">Durable Objects, à la carte</span></a>
      ${crumb}
    </div>
    <div class="nav-right">
      <a class="btn ghost" href="/#measured">Measured</a>
      <a class="btn" href="${SITE.repo}" rel="noopener">GitHub <span aria-hidden="true">↗</span></a>
      <button class="theme-toggle" type="button" data-theme-toggle aria-label="Switch theme" title="Switch between Paper and Blueprint (I)">
        <span class="t-opt t-paper"><span class="t-swatch"></span>Paper</span>
        <span class="t-opt t-blueprint"><span class="t-swatch"></span>Blueprint</span>
      </button>
    </div>
  </div>
</nav>
<main id="main" class="page-wrap">
${s.body}
</main>
<footer class="site-footer">
  <span>do-kit — ${escape(SITE.tagline)} · Keys: <kbd>←</kbd>/<kbd>→</kbd> pages · <kbd>Space</kbd> play/pause · <kbd>I</kbd> invert</span>
  <span>Source: <a href="${SITE.repo}">leostera/do-kit ↗</a> · MIT · Inside one object: <a href="https://github.com/avenceslau/durability">durability ↗</a></span>
</footer>
</body>
</html>
`;
}

/** The corner annotations of a plate, as on a drawing's title block. */
export function margins(tl: string, tr: string, br?: string): string {
  return `<span class="margin-tl" aria-hidden="true">${escape(tl)}</span><span class="margin-tr" aria-hidden="true">[ ${escape(tr)} ]</span>${br ? `<span class="margin-br" aria-hidden="true">${escape(br)}</span>` : ""}`;
}

/** The interactive plate: phases, the drawing, the reader's controls and what the layer guarantees. */
export function figurePlate(fig: AnyFigure, figNo: string): string {
  const [w, h] = fig.viewBox;
  const pills = fig.phases.map((p, i) => `<span class="phase-pill" data-phase="${i}">${i + 1} ${escape(p)}</span>`).join("");
  const actions = fig.actions.map((a) => `<button class="btn${a.warn ? " warn" : ""}" type="button" data-action="${a.id}">${escape(a.label)}</button>`).join("");
  return `<section class="plate figure-plate" data-figure="${fig.id}" aria-label="${escape(fig.label)}: interactive drawing">
  ${margins(figNo, fig.id.toUpperCase(), fig.margin)}
  <div class="plate-head">
    <div class="phase-strip" role="list">${pills}</div>
    <div class="autoplay-bar">
      <span class="autoplay-step" data-step aria-live="off">1 / ${fig.script.length}</span>
      <button class="btn ghost" type="button" data-autoplay aria-pressed="true">Autoplay: on</button>
      <button class="btn ghost" type="button" data-reset>Reset</button>
    </div>
  </div>
  <p class="live-note" data-note aria-live="polite">${md(fig.intro)}</p>
  <div class="figure-canvas"><svg viewBox="0 0 ${w} ${h}" class="figure-svg" data-svg role="img" aria-label="${escape(fig.label)} drawing">${fig.render(fig.initial())}</svg></div>
  <div class="plate-controls">
    <div class="ctrl-group">${actions}</div>
    <p class="guarantee">Guarantee: ${fig.guarantee.map((g) => `<strong>${escape(g)}</strong>`).join(" · ")}</p>
  </div>
</section>`;
}
