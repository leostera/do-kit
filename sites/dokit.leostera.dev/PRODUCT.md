# Product

<!-- impeccable:product-schema 1 -->

Inferred from the brief and the repository; the interview was not run. Assumptions are marked.

## Platform

web

## Stack

Delegated: Vite multi-page static build, TypeScript, no framework, as the reference site
(durability-blueprints.ankcorn.dev) uses. Pages are rendered at build time; each figure's
simulation hydrates on the client. Output is static files for Workers static assets.

## Users

Developers building on Cloudflare Durable Objects whose object has reached its limit (calls,
storage, a hot key, CPU), deciding whether do-kit's layers fit their problem, and then how to
use one. (Assumption: they read on desktop first, often with the repository open beside it.)

## Product Purpose

do-kit is a database à la carte for Durable Objects: layers that make many objects act as one
database. The site lets a reader see how each layer works, what it guarantees, what it costs,
and what it buys over one plain object, measured on Cloudflare's network.

## Positioning

Each layer is measured against one plain Durable Object running the same code, and its
protocol is model-checked. The site shows mechanisms working, then the measured numbers.

## Capabilities and Constraints

- Layers on main: ShardedObject (splits), ShardedTable, IndexedTable, atomic calls across
  shards (`atomically`), leased reads (`ReadLeases`, `RelayReads`, `RelayPlan`), work graphs.
- Every claim and number comes from README.md, docs/, examples/, bench/results/*.json or src/.
  Charts are generated from bench/results at build time; no number is typed into prose by hand
  that the results files can give.
- Nothing from exp/* branches, internal projects or customers.

## Brand Commitments

- Visual reference made binding by the brief: the blueprint technical-manual pattern of
  durability-blueprints.ankcorn.dev (plates, figures, interactive cutaways, paper and cyanotype
  themes). Follow the pattern, not its content.
- Voice: the README's: plain, specific, measured, lead with what the reader gets.
- Sibling library: durability (André Venceslau) for primitives inside one object; do-kit is the
  data layer across many objects.

## Evidence on Hand

bench/results/*.json (measured runs), docs/performance.md, docs/rfds/RFD0001–RFD0013,
specs/*.ts (Feynman models), examples/. No testimonials, customers or pricing beyond the
README's estimates from published prices.

## Product Principles

1. Show the mechanism, then the measurement.
2. Every number traces to a results file.
3. Say when a layer does not help.
