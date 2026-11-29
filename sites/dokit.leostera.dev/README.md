# dokit.leostera.dev

The do-kit website: one page per layer, each with an interactive drawing of the layer working,
its interface, and what it measured against one Durable Object.

```sh
bun install
bun run dev      # http://localhost:5173, pages re-render when content, figures or bench/results change
bun run build    # type-check, then static files in dist/ for Workers static assets
bun run deploy   # build, then cf deploy ./dist: an assets-only Worker on dokit.leostera.dev
```

It deploys to Leo's personal account (cf profile `default`), which owns the leostera.dev zone.
Deploy only code that is on `origin/main`.

- `src/build/` renders every page at build time (`site.ts` lists them). Numbers come from
  `../../bench/results/*.json` through `results.ts`, and a lookup that finds no measured point
  fails the build. Policy defaults are read from `../../src/`.
- `src/figures/` are the drawings: a state, a pure `render(state)` to SVG, an autoplay script
  and the reader's actions. The build draws the first state; `src/client/main.ts` plays them.
- `?step=N` on a layer page opens its drawing paused at step N.
