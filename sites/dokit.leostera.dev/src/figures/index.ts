// Every figure, by id, for the client to play.
import type { AnyFigure } from "./engine.ts";
import { workgraph } from "./workgraph.ts";
import { leased } from "./leased.ts";
import { atomic } from "./atomic.ts";
import { indexed } from "./indexed.ts";
import { sharded } from "./sharded.ts";
import { split } from "./split.ts";
import { table } from "./table.ts";

export const figures: Record<string, AnyFigure> = Object.fromEntries([sharded, split, table, workgraph, leased, atomic, indexed].map((f) => [f.id, f]));
