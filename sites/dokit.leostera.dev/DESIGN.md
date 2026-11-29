# Design

The site is a technical manual drawn on drafting paper, after the pattern of
durability-blueprints.ankcorn.dev: every section is a plate, every layer a numbered figure with
an interactive cutaway. Tokens live in `src/styles/site.css`; the drawing vocabulary in
`src/figures/svg.ts`.

## Themes

Two themes of one drawing, switched with the nav toggle or `I`, kept in `localStorage`
(`dokit-theme`):

| Token | Paper | Blueprint | Use |
|---|---|---|---|
| `--bg-page` / `--paper` | `#eff2f8` / `#f8f9fc` | `#08275a` / `#0c3472` | page, plates |
| `--ink` / `--ink-strong` | `#2346d4` / `#102b8f` | `#eaf3ff` / `#ffffff` | lines, headings |
| `--meta` | `#4f5f80` | `#a3c3ea` | annotations |
| `--accent` | `#d2470c` | `#ffc35c` | what just changed, refusals, warnings |
| `--ok` | `#0a7556` | `#70f2c4` | served, committed, done |

Ink carries the drawing; accent marks the one thing that changed or went wrong; ok marks what
was served or committed. One-object baselines in charts are `--meta`.

## Type

- Archivo (variable width) for headings and prose: headings at 82–90% width, weight 700–800.
- JetBrains Mono for annotations, labels, data and code: uppercase with wide tracking for
  labels, as on a drawing; normal case for values and code.

## Components

- **Headings stand on their own**: no eyebrows, tags, kickers or counts above or beside a title.
- **Links are few**: the nav between pages, GitHub, durability, and the install line. Sources
  and dates are cited as plain text, never linked to files.
- **Plate**: paper with an 8 px dot grid, a 1 px faint ink border, no radius.
- **Figure plate**: the only plate with corner annotations (`margins()`: FIG_00N and its
  subject, as on a drawing's title block), phase pills, autoplay and reset, a live note, the SVG drawing, action
  buttons (warn-toned for faults), and a guarantee line.
- **Units** (`unit()`): a framed part with a title band and screw heads; tones ink, ghost
  (not in play), accent (new or refused), ok (serving), held (hatched, writes waiting).
- **Callouts**: condensed Archivo title with a mono subline and a leader to what they name.
- **Charts**: drawn at build time from bench/results, linear y from zero, measured levels evenly
  spaced on x, series told apart by tone, dash and marker shape, legend in HTML.
- **Buttons**: square, mono, uppercase; primary filled with ink, ghost on tint, warn in accent.

## Motion

Packets travel along wires (`offset-path`), new parts scale in once, gauges ease. Autoplay runs
only while the plate is on screen and is off under `prefers-reduced-motion`.
