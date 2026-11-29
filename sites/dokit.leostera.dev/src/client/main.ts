// The site's runtime: the theme, copy buttons, keyboard shortcuts, and the figure player.
import type { AnyFigure, Base, Step } from "../figures/engine.ts";
import { figures } from "../figures/index.ts";

const THEME_KEY = "dokit-theme";
const PACE_MS = 2900;
const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)").matches;

function toggleTheme(): void {
  const root = document.documentElement;
  root.classList.add("theme-switching");
  const blueprint = root.classList.toggle("blueprint");
  try {
    localStorage.setItem(THEME_KEY, blueprint ? "blueprint" : "paper");
  } catch {
    // Private mode: the choice lasts for this page.
  }
  requestAnimationFrame(() => requestAnimationFrame(() => root.classList.remove("theme-switching")));
}

function wireCopy(): void {
  for (const button of document.querySelectorAll<HTMLButtonElement>("[data-copy]")) {
    button.addEventListener("click", async () => {
      const target = document.querySelector(button.dataset.copy!);
      if (!target) return;
      const label = button.textContent;
      try {
        await navigator.clipboard.writeText(target.textContent ?? "");
        button.textContent = "Copied";
      } catch {
        button.textContent = "Select and copy";
      }
      setTimeout(() => (button.textContent = label), 1400);
    });
  }
}

/** Inline markup for notes, the same as the build's md(): `code` and **strong**. */
function md(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\*\*([^*]+)\*\*/g, "<strong>$1</strong>");
}

class Player {
  private state: Base;
  private queue: Step<Base>[] = [];
  private scriptAt = 0;
  private timer: number | undefined;
  private autoplay: boolean;
  private readonly svg: SVGSVGElement;
  private readonly note: HTMLElement;
  private readonly counter: HTMLElement;
  private readonly pills: HTMLElement[];
  private readonly autoButton: HTMLButtonElement;

  constructor(
    private readonly root: HTMLElement,
    private readonly fig: AnyFigure,
  ) {
    this.state = fig.initial();
    this.svg = root.querySelector("[data-svg]")!;
    this.note = root.querySelector("[data-note]")!;
    this.counter = root.querySelector("[data-step]")!;
    this.pills = [...root.querySelectorAll<HTMLElement>("[data-phase]")];
    this.autoButton = root.querySelector("[data-autoplay]")!;
    this.autoplay = !reducedMotion;
    // ?step=N opens the drawing paused at step N of its script, so a link shows what the sender saw.
    const at = Number(new URLSearchParams(location.search).get("step"));
    if (Number.isInteger(at) && at > 0) this.jump(Math.min(at, fig.script.length));
    this.syncAutoplay();
    this.autoButton.addEventListener("click", () => this.setAutoplay(!this.autoplay));
    root.querySelector("[data-reset]")!.addEventListener("click", () => this.reset());
    for (const button of root.querySelectorAll<HTMLButtonElement>("[data-action]")) {
      const action = fig.actions.find((a) => a.id === button.dataset.action);
      if (action) button.addEventListener("click", () => this.act(action.steps(this.state) as Step<Base>[]));
    }
    // Play only while the plate is on screen.
    new IntersectionObserver((entries) => {
      const visible = entries.some((e) => e.isIntersecting);
      if (visible && this.autoplay && this.timer === undefined) this.schedule(900);
      if (!visible) this.stop();
    }).observe(root);
  }

  private jump(to: number): void {
    this.autoplay = false;
    for (const step of this.fig.script.slice(0, to)) this.state = (step as Step<Base>).apply(this.state);
    this.scriptAt = to;
    const last = this.fig.script[to - 1]!;
    this.state = { ...this.state, fresh: [], packets: [] };
    this.draw(last.note, last.phase);
    this.counter.textContent = `${to} / ${this.fig.script.length}`;
  }

  toggle(): void {
    this.setAutoplay(!this.autoplay);
  }

  private setAutoplay(on: boolean): void {
    this.autoplay = on;
    this.syncAutoplay();
    if (on) this.schedule(200);
    else if (!this.queue.length) this.stop();
  }

  private syncAutoplay(): void {
    this.autoButton.textContent = `Autoplay: ${this.autoplay ? "on" : "off"}`;
    this.autoButton.setAttribute("aria-pressed", String(this.autoplay));
  }

  private reset(): void {
    this.stop();
    this.queue = [];
    this.scriptAt = 0;
    this.state = this.fig.initial();
    this.draw(this.fig.intro, -1);
    this.counter.textContent = `1 / ${this.fig.script.length}`;
    if (this.autoplay) this.schedule(PACE_MS);
  }

  /** A reader's action pauses the autoplay and plays the action's steps. */
  private act(steps: Step<Base>[]): void {
    this.setAutoplay(false);
    this.stop();
    this.queue = [...steps];
    this.next();
  }

  private stop(): void {
    if (this.timer !== undefined) clearTimeout(this.timer);
    this.timer = undefined;
  }

  private schedule(ms: number): void {
    this.stop();
    this.timer = window.setTimeout(() => {
      this.timer = undefined;
      this.next();
    }, ms);
  }

  private next(): void {
    let step = this.queue.shift();
    if (!step) {
      if (!this.autoplay) return;
      if (this.scriptAt >= this.fig.script.length) {
        this.scriptAt = 0;
        this.state = this.fig.initial();
      }
      step = this.fig.script[this.scriptAt++] as Step<Base>;
      this.counter.textContent = `${this.scriptAt} / ${this.fig.script.length}`;
    }
    this.state = step.apply(this.state);
    this.draw(step.note, step.phase);
    if (this.queue.length || this.autoplay) this.schedule(step.hold ?? PACE_MS);
  }

  private draw(note: string, phase: number): void {
    this.svg.innerHTML = this.fig.render(this.state);
    this.note.innerHTML = md(note);
    this.pills.forEach((p, i) => {
      p.classList.toggle("is-active", i === phase);
      p.classList.toggle("is-done", i < phase);
    });
  }
}

const players: Player[] = [];

function wireFigures(): void {
  for (const root of document.querySelectorAll<HTMLElement>("[data-figure]")) {
    const fig = figures[root.dataset.figure!];
    if (fig) players.push(new Player(root, fig));
  }
}

function wireKeys(): void {
  document.addEventListener("keydown", (e) => {
    if (e.metaKey || e.ctrlKey || e.altKey) return;
    const el = e.target as HTMLElement;
    if (el.closest("input, textarea, select, [contenteditable]")) return;
    if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
      const link = document.querySelector<HTMLAnchorElement>(e.key === "ArrowLeft" ? "[data-prev]" : "[data-next]");
      if (link) location.href = link.href;
    } else if (e.key === " " && players.length && !el.closest("button, a")) {
      e.preventDefault();
      players[0]!.toggle();
    } else if (e.key === "i" || e.key === "I") {
      toggleTheme();
    }
  });
}

document.querySelector("[data-theme-toggle]")?.addEventListener("click", toggleTheme);
wireCopy();
wireFigures();
wireKeys();
