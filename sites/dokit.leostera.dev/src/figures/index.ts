// Every figure, by id, for the client to play.
import type { AnyFigure } from "./engine.ts";
import { sharded } from "./sharded.ts";

export const figures: Record<string, AnyFigure> = Object.fromEntries([sharded].map((f) => [f.id, f]));
