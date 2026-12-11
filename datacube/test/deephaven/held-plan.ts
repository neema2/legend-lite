// A QUERY PLANNED AS THE PRODUCT PLANS IT, over a model the WebAssembly planner holds: the market and feed pages'
// planner (market-page.ts, feed-page.ts). The text parsed to its protocol tree (lite API v1's query/parse), then
// query/plan over the held model (queryPlanHeldOrError, the export DataCube's planner calls: src/lite-planner.ts), its
// one statement and columns read as a grid reads them (gridPlan). Until 2026-12-11 the pages called planHeldOrError,
// an export main's lite API v1 replaced; the by-hand lanes, run then on Deephaven 43.1, found it gone.

import { gridPlan } from '../../src/lite-planner.ts';
import type { Plan } from '../../../engine-client/src/relation-type.ts';

/** The planner's exports these pages read. */
export interface HeldPlanner {
  queryParseOrError(request: string): string;
  queryPlanHeldOrError(handle: number, request: string): string;
}

/** `query` (Pure text) planned over the model held as `handle`, for `runtime`: its statement and columns. */
export function plannedHeld(planner: HeldPlanner, handle: number, query: string, runtime: string): Plan {
  const parsed = planner.queryParseOrError(JSON.stringify({ text: query }));
  if (!parsed.startsWith('OK\n')) throw new Error(`the planner could not parse ${query}: ${parsed.replace(/\n/g, ' | ')}`);
  const tree = (JSON.parse(parsed.slice(3)) as { query: unknown }).query;
  const plan = planner.queryPlanHeldOrError(handle, JSON.stringify({ query: tree, runtime }));
  if (!plan.startsWith('OK\n')) throw new Error(`the planner refused ${query}: ${plan.replace(/\n/g, ' | ')}`);
  return gridPlan(plan.slice(3), query);
}
