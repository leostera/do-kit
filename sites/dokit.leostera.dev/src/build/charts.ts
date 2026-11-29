// Charts drawn at build time from the results, as inline SVG styled by the site's theme. They
// follow bench/plot.ts: the measured levels evenly spaced on x, a linear y axis from zero.
import { escape } from "./html.ts";
import { n } from "./results.ts";

export type Tone = "ink" | "accent" | "meta" | "soft";
export type Marker = "circle" | "square" | "diamond" | "triangle";

export interface Series {
  readonly label: string;
  readonly tone: Tone;
  readonly marker: Marker;
  readonly dash?: boolean;
  readonly points: readonly (readonly [number, number])[];
}

export interface LineChart {
  readonly id: string;
  readonly title: string;
  readonly caption: string;
  readonly xLabel: string;
  readonly yLabel: string;
  readonly unit: string;
  readonly series: readonly Series[];
  readonly source: string;
}

const W = 640;
const H = 330;
const L = 64;
const R = 18;
const T = 18;
const B = 54;

function niceMax(v: number): number {
  const p = 10 ** Math.floor(Math.log10(v));
  return [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].map((m) => m * p).find((x) => x >= v)!;
}

function tick(v: number): string {
  if (v >= 1000) return `${Number((v / 1000).toFixed(1))}k`;
  return v > 0 && v < 1 ? String(Number(v.toPrecision(2))) : String(Math.round(v * 10) / 10);
}

export function markerSvg(marker: Marker, x: number, y: number, r: number, cls: string): string {
  switch (marker) {
    case "circle":
      return `<circle cx="${x}" cy="${y}" r="${r}" class="${cls}"/>`;
    case "square":
      return `<rect x="${x - r}" y="${y - r}" width="${2 * r}" height="${2 * r}" class="${cls}"/>`;
    case "diamond":
      return `<polygon points="${x},${y - r * 1.3} ${x + r * 1.3},${y} ${x},${y + r * 1.3} ${x - r * 1.3},${y}" class="${cls}"/>`;
    case "triangle":
      return `<polygon points="${x},${y - r * 1.3} ${x + r * 1.2},${y + r} ${x - r * 1.2},${y + r}" class="${cls}"/>`;
  }
}

function legendItem(s: Series): string {
  const swatch = `<svg viewBox="0 0 34 12" width="34" height="12" aria-hidden="true"><line x1="1" x2="33" y1="6" y2="6" class="c-line c-${s.tone}${s.dash ? " c-dash" : ""}"/>${markerSvg(s.marker, 17, 6, 3.6, `c-mark c-${s.tone}`)}</svg>`;
  return `<li>${swatch}<span>${escape(s.label)}</span></li>`;
}

export function lineChart(c: LineChart): string {
  const xs = [...new Set(c.series.flatMap((s) => s.points.map(([x]) => x)))].sort((a, b) => a - b);
  const yMax = niceMax(Math.max(1, ...c.series.flatMap((s) => s.points.map(([, y]) => y))) * 1.06);
  const pw = W - L - R;
  const ph = H - T - B;
  const inset = 22;
  const sx = (x: number) => L + inset + (xs.length > 1 ? xs.indexOf(x) / (xs.length - 1) : 0.5) * (pw - 2 * inset);
  const sy = (y: number) => T + ph - (y / yMax) * ph;
  const grid = Array.from({ length: 6 }, (_, i) => (yMax * i) / 5)
    .map((v) => `<line x1="${L}" x2="${L + pw}" y1="${sy(v).toFixed(1)}" y2="${sy(v).toFixed(1)}" class="c-grid"/><text x="${L - 8}" y="${(sy(v) + 3.5).toFixed(1)}" text-anchor="end" class="c-tick">${tick(v)}</text>`)
    .join("");
  const xAxis = xs.map((x) => `<line x1="${sx(x).toFixed(1)}" x2="${sx(x).toFixed(1)}" y1="${T + ph}" y2="${T + ph + 5}" class="c-axis"/><text x="${sx(x).toFixed(1)}" y="${T + ph + 18}" text-anchor="middle" class="c-tick">${n(x)}</text>`).join("");
  const lines = c.series
    .map((s) => {
      const pts = [...s.points].sort((a, b) => a[0] - b[0]);
      const path = pts.map(([x, y]) => `${sx(x).toFixed(1)},${sy(y).toFixed(1)}`).join(" ");
      const marks = pts.map(([x, y]) => `<g class="c-pt">${markerSvg(s.marker, Number(sx(x).toFixed(1)), Number(sy(y).toFixed(1)), 3.6, `c-mark c-${s.tone}`)}<title>${escape(s.label)} · ${n(x)} in flight: ${n(y)} ${escape(c.unit)}</title></g>`).join("");
      return `<polyline points="${path}" class="c-line c-${s.tone}${s.dash ? " c-dash" : ""}"/>${marks}`;
    })
    .join("");
  const svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-labelledby="${c.id}-t" class="chart-svg">
<title id="${c.id}-t">${escape(c.title)}</title>
<rect x="${L}" y="${T}" width="${pw}" height="${ph}" class="c-field"/>
${grid}<line x1="${L}" x2="${L + pw}" y1="${T + ph}" y2="${T + ph}" class="c-axis"/>${xAxis}${lines}
<text x="${L + pw / 2}" y="${H - 10}" text-anchor="middle" class="c-label">${escape(c.xLabel)}</text>
<text transform="translate(13,${T + ph / 2}) rotate(-90)" text-anchor="middle" class="c-label">${escape(c.yLabel)}</text>
</svg>`;
  return `<figure class="chart" id="${c.id}">
<figcaption><span class="chart-title">${escape(c.title)}</span><span class="chart-cap">${escape(c.caption)}</span></figcaption>
${svg}
<ul class="chart-legend">${c.series.map(legendItem).join("")}</ul>
<p class="chart-source">Data: <a href="https://github.com/leostera/do-kit/blob/main/bench/results/${escape(c.source)}">bench/results/${escape(c.source)}</a></p>
</figure>`;
}

export interface Panel {
  readonly title: string;
  readonly bars: readonly { readonly label: string; readonly tone: Tone; readonly value: number | null; readonly text: string }[];
}

/** One panel per group, each on its own scale, every bar labelled with its value (bench/plot.ts's panels). */
export function panelChart(c: { id: string; title: string; caption: string; panels: readonly Panel[]; legend: readonly { label: string; tone: Tone }[]; source: string }): string {
  const gap = 18;
  const pw = (W - 16 - gap * (c.panels.length - 1)) / c.panels.length;
  const top = 26;
  const ph = 200;
  const body = c.panels
    .map((g, gi) => {
      const x0 = 8 + gi * (pw + gap);
      const max = Math.max(...g.bars.map((b) => b.value ?? 0)) * 1.2 || 1;
      const bw = (pw - 8) / g.bars.length;
      const bars = g.bars
        .map((b, bi) => {
          const x = x0 + 4 + bi * bw;
          if (b.value === null) return `<text x="${(x + bw / 2).toFixed(1)}" y="${top + ph - 8}" text-anchor="middle" class="c-na">${escape(b.text)}</text>`;
          const bh = (b.value / max) * ph;
          return `<rect x="${(x + 3).toFixed(1)}" y="${(top + ph - bh).toFixed(1)}" width="${(bw - 6).toFixed(1)}" height="${bh.toFixed(1)}" class="c-bar c-${b.tone}"><title>${escape(b.label)}, ${escape(g.title)}: ${escape(b.text)}</title></rect><text x="${(x + bw / 2).toFixed(1)}" y="${(top + ph - bh - 6).toFixed(1)}" text-anchor="middle" class="c-val">${escape(b.text)}</text>`;
        })
        .join("");
      return `<rect x="${x0}" y="${top - 18}" width="${pw}" height="${ph + 44}" class="c-field"/><line x1="${x0}" x2="${x0 + pw}" y1="${top + ph}" y2="${top + ph}" class="c-axis"/>${bars}<text x="${(x0 + pw / 2).toFixed(1)}" y="${top + ph + 18}" text-anchor="middle" class="c-label">${escape(g.title)}</text>`;
    })
    .join("");
  const h = top + ph + 30;
  const legend = c.legend.map((l) => `<li><svg viewBox="0 0 14 12" width="14" height="12" aria-hidden="true"><rect x="1" y="1" width="12" height="10" class="c-bar c-${l.tone}"/></svg><span>${escape(l.label)}</span></li>`).join("");
  return `<figure class="chart" id="${c.id}">
<figcaption><span class="chart-title">${escape(c.title)}</span><span class="chart-cap">${escape(c.caption)}</span></figcaption>
<svg viewBox="0 0 ${W} ${h}" role="img" aria-label="${escape(c.title)}" class="chart-svg">${body}</svg>
<ul class="chart-legend">${legend}</ul>
<p class="chart-source">Data: <a href="https://github.com/leostera/do-kit/blob/main/bench/results/${escape(c.source)}">bench/results/${escape(c.source)}</a></p>
</figure>`;
}
