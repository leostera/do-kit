// A figure is a small simulation of one mechanism: a state, a pure render of it to SVG, an
// autoplay script of steps, and actions the reader can take. The build renders the first state
// into the page; the client plays it. Render is pure so both sides draw the same picture.

export interface Packet {
  /** An SVG path the packet travels along. */
  readonly d: string;
  readonly tone?: "ink" | "accent" | "ok" | "soft";
  /** Seconds before it leaves, to stagger a burst. */
  readonly delay?: number;
  readonly label?: string;
}

export interface Base {
  /** Ids drawn for the first time in this step: they animate in. */
  readonly fresh: readonly string[];
  readonly packets: readonly Packet[];
}

export interface Step<S> {
  /** Which phase pill this step belongs to (0-based). */
  readonly phase: number;
  /** What the reader should notice, as inline markup (`code`, **strong**). */
  readonly note: string;
  readonly apply: (s: S) => S;
  /** How long to show it, in ms; defaults to the figure's pace. */
  readonly hold?: number;
}

export interface Action<S> {
  readonly id: string;
  readonly label: string;
  readonly warn?: boolean;
  readonly steps: (s: S) => readonly Step<S>[];
}

export interface Figure<S extends Base> {
  readonly id: string;
  readonly label: string;
  readonly viewBox: readonly [number, number];
  readonly phases: readonly string[];
  readonly initial: () => S;
  readonly intro: string;
  readonly script: readonly Step<S>[];
  readonly actions: readonly Action<S>[];
  readonly render: (s: S) => string;
  readonly guarantee: readonly string[];
  readonly margin: string;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type AnyFigure = Figure<any>;

export function defineFigure<S extends Base>(f: Figure<S>): Figure<S> {
  return f;
}

/** Clear the per-step decorations before a step applies its own. */
export function settle<S extends Base>(s: S): S {
  return { ...s, fresh: [], packets: [] };
}

export function isFresh(s: Base, id: string): string {
  return s.fresh.includes(id) ? " is-new" : "";
}
