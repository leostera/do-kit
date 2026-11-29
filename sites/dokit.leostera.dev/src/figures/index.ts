// Every figure, by id, for the client to play.
import type { AnyFigure } from "./engine.ts";
import { sharded } from "./sharded.ts";
import { split } from "./split.ts";
import { table } from "./table.ts";

export const figures: Record<string, AnyFigure> = Object.fromEntries([sharded, split, table].map((f) => [f.id, f]));
