// The drafting vocabulary every figure draws with: units (a framed part with a title band),
// wires, callouts, gauges and packets. Colours come from the theme through classes.
import type { Base, Packet } from "./engine.ts";

export function esc(s: string): string {
  return s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

export function defs(): string {
  return `<defs>
<marker id="arr" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto-start-reverse"><path d="M0 1 L8 4 L0 7z" class="d-arrowhead"/></marker>
<marker id="arr-accent" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5.5" markerHeight="5.5" orient="auto-start-reverse"><path d="M0 1 L8 4 L0 7z" class="d-arrowhead-accent"/></marker>
<pattern id="hatch" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="6" class="d-hatchline"/></pattern>
<pattern id="hatch-accent" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="6" class="d-hatchline-accent"/></pattern>
</defs>`;
}

export interface UnitOptions {
  readonly id?: string;
  readonly title?: string;
  readonly tone?: "ink" | "accent" | "ok" | "ghost" | "held";
  readonly fresh?: boolean;
  readonly dashed?: boolean;
  readonly bolts?: boolean;
}

/** A framed part: an outline, an optional title band, and screws at the corners. */
export function unit(x: number, y: number, w: number, h: number, body: string, o: UnitOptions = {}): string {
  const tone = o.tone ?? "ink";
  const band = o.title ? `<rect x="${x}" y="${y}" width="${w}" height="17" class="d-band d-band-${tone}"/><text x="${x + 8}" y="${y + 12}" class="d-band-text d-band-text-${tone}">${esc(o.title)}</text>` : "";
  const bolts = o.bolts ? [[x + 5, y + h - 5], [x + w - 5, y + h - 5]].map(([bx, by]) => `<circle cx="${bx}" cy="${by}" r="2.2" class="d-bolt"/>`).join("") : "";
  return `<g${o.id ? ` data-id="${o.id}"` : ""} class="d-unit${o.fresh ? " is-new" : ""}"><rect x="${x}" y="${y}" width="${w}" height="${h}" class="d-box d-box-${tone}${o.dashed ? " d-dashed" : ""}"/>${band}${bolts}${body}</g>`;
}

export function text(x: number, y: number, s: string, cls = "d-label", anchor: "start" | "middle" | "end" = "start"): string {
  return `<text x="${x}" y="${y}" class="${cls}"${anchor === "start" ? "" : ` text-anchor="${anchor}"`}>${esc(s)}</text>`;
}

/** A wire through points, optionally ending in an arrow. */
export function wire(points: readonly (readonly [number, number])[], o: { cls?: string; arrow?: boolean; accent?: boolean; dashed?: boolean } = {}): string {
  const d = points.map(([x, y], i) => `${i ? "L" : "M"}${x} ${y}`).join(" ");
  const cls = `d-wire${o.accent ? " d-wire-accent" : ""}${o.dashed ? " d-dashed" : ""}${o.cls ? ` ${o.cls}` : ""}`;
  return `<path d="${d}" class="${cls}"${o.arrow ? ` marker-end="url(#${o.accent ? "arr-accent" : "arr"})"` : ""}/>`;
}

export function pathOf(points: readonly (readonly [number, number])[]): string {
  return points.map(([x, y], i) => `${i ? "L" : "M"}${x} ${y}`).join(" ");
}

/** A large annotation with a leader line to what it names, as on a technical drawing. */
export function callout(x: number, y: number, title: string, sub: string, to?: readonly [number, number], o: { anchor?: "start" | "end"; accent?: boolean } = {}): string {
  const anchor = o.anchor ?? "start";
  // The leader leaves from the side of the title that faces what it names.
  const width = title.length * 10.2;
  const [left, right] = anchor === "start" ? [x, x + width] : [x - width, x];
  const from: [number, number] = to && to[0] > right ? [right + 8, y - 5] : to && to[0] < left ? [left - 8, y - 5] : [(left + right) / 2, to && to[1] > y ? y + 22 : y - 18];
  const leader = to ? wire([from, to], { arrow: true, accent: o.accent ?? false }) : "";
  return `<g class="d-callout${o.accent ? " is-accent" : ""}">${leader}<text x="${x}" y="${y}" class="d-callout-title"${anchor === "end" ? ' text-anchor="end"' : ""}>${esc(title)}</text><text x="${x}" y="${y + 15}" class="d-callout-sub"${anchor === "end" ? ' text-anchor="end"' : ""}>${codeSpans(sub)}</text></g>`;
}

/** Text with `backticked` identifiers kept in their own case: the line around them is set in capitals. */
function codeSpans(text: string): string {
  return text
    .split("`")
    .map((part, i) => (i % 2 === 1 ? `<tspan class="d-code">${esc(part)}</tspan>` : esc(part)))
    .join("");
}

/** A horizontal gauge: value against a maximum, with a threshold mark. */
export function gauge(x: number, y: number, w: number, value: number, max: number, threshold?: number): string {
  const fill = Math.max(0, Math.min(1, value / max)) * w;
  const over = threshold !== undefined && value > threshold;
  const mark = threshold === undefined ? "" : `<line x1="${x + (threshold / max) * w}" x2="${x + (threshold / max) * w}" y1="${y - 3}" y2="${y + 9}" class="d-threshold"/>`;
  return `<rect x="${x}" y="${y}" width="${w}" height="6" class="d-gauge"/><rect x="${x}" y="${y}" width="${fill.toFixed(1)}" height="6" class="d-gauge-fill${over ? " is-over" : ""}"/>${mark}`;
}

export function packets(s: Base): string {
  return s.packets.map(packet).join("");
}

function packet(p: Packet): string {
  const style = `offset-path:path('${p.d}');animation-delay:${p.delay ?? 0}s`;
  const label = p.label ? `<text class="d-pkt-label" y="-8" text-anchor="middle">${esc(p.label)}</text>` : "";
  return `<g class="d-pkt d-pkt-${p.tone ?? "ink"}" style="${style}"><circle r="4.5"/>${label}</g>`;
}

/** A row of cells, as a storage rail or a queue. */
export function cells(x: number, y: number, w: number, h: number, items: readonly { text: string; tone?: "ink" | "accent" | "ok" | "ghost" | "held"; id?: string; fresh?: boolean }[], gap = 4): string {
  return items
    .map((it, i) => {
      const cx = x + i * (w + gap);
      return `<g class="d-cell${it.fresh ? " is-new" : ""}"${it.id ? ` data-id="${it.id}"` : ""}><rect x="${cx}" y="${y}" width="${w}" height="${h}" class="d-box d-box-${it.tone ?? "ink"}"/><text x="${cx + w / 2}" y="${y + h / 2 + 3.5}" class="d-cell-text" text-anchor="middle">${esc(it.text)}</text></g>`;
    })
    .join("");
}
