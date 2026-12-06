# B1b: the edition confined to the type-checker -- the plan (2026-12-06)

**The brief (the orchestrator, 2026-12-06 ~21:32Z), and its time-box.** The edition's last reads after the
type-checker move into it -- `OutsideAStoreQuery`, `OfTheDatabase`, and legend-engine's flags (`platform.Feature`)
settled there -- and then the zero rule: a guard that nothing after the type-checker imports the edition package.
Done means:
- the ledger outside the compiler package goes 19 -> 14, the seams alone: the 10 door places plus the 4 rows-provider
  places;
- the one-seam guard reads 166 / 4 / 22 or lower;
- no pin moves up;
- the rosters are unchanged.

**Time-box: 4 days** (M, the spike's price). Past it, stop and report what it touches. B1a's audit findings come
first: they are fixed on B1a, and this branch is rebased on it.

Roadmap step B1, second part. Branch `claude/build-theme-e-b-f4703r`, on B1a (`claude/build-theme-e-a-f4703r`,
`dd6255a4`). Time-box 4 days; past it, stop and report. Measured state at the start: B1a's record,
`docs/records/build-theme-e-a-2026-12-06/BUILD.md`.

## The goal (the orchestrator's brief, 2026-12-06)

1. `OutsideAStoreQuery` and `OfTheDatabase` out of the resolver, the inliner and the planner. The type-checker writes
   Pure's form and the per-database twins on the typed call; the planner reads typed data, never the rows.
2. legend-engine's execution flags (`platform.Feature`, row 1.2) settled in the type-checker; the 4 carriers deleted:
   - `TypedQuery.executionPlan`'s feature parameter and `Execution.run`'s;
   - the planner's state (`PlanEnv`, `ProgramState`, `ProductStatements`, `PlanMaker`);
   - `ExecutionContext.features`;
   - the test runner's `PlanningOptions`/`ExecuteOptions` feature setting.
3. The zero rule: nothing after the type-checker reads the edition package but the 14 door and rows-provider sites.
   The ledger reads 14, the uncounted calls 0, held by a guard.
4. (Done in B1a, route (c): the test planner's effect scan on the admitted query's spec compiler; `SpecCompiler.unchecked`
   deleted.)

## The design

**One typed record per swapped call.** Beside `TypedNativeCall.written` (what the code wrote), the call carries
`EditionAnswers`, data the type-checker writes where it chooses the edition's function (`Typer.doorsOwn`):
- `outside`: how the call is answered outside any store query:
  - Pure's own function (today `EditionRules.puresOwn` and `OutsideAStoreQuery.inPlaceAsWritten`), or the CAST marker;
  - or, for a comparison across types, legend-pure's answer as data (today `acrossTypesAsPure`, which reads
    `EditionRules.crossTypes(Edition.PURE)` after the typer).
- `byDatabase`: inside a store query, which function on which databases, Pure's fallback, or the refusal's name. Today
  this is `OfTheDatabase.settle` over every installed row set's `databaseRows`.

**The flags, in G.** The type-checker reads a statement's flags where it types the statement:
- `withFeatureFlags` in the statement, legend-engine's second carrier;
- an execute's context argument, for the calls inside that execute.

It writes the flagged function as the call's callee inside a store query, and keeps the written call's own `outside`
answer. No `Feature` set travels past the typer.

**The planner.** `OutsideAStoreQuery` and `OfTheDatabase` become planner-side readers of the typed record. They move to
`resolver` and `planner` respectively, and import nothing of `compiler.spec.edition`:
- where code runs, and on which database, stay the planner's facts, as ruled (P10);
- what each place means is the type-checker's.

## The order of work (each a commit, measured by its narrow tests, one round at the end)

1. Item 1's record and the type-checker's writing of it, with the readers moved.
2. Item 2's flags, on the record.
3. Item 3's guard, and the ledgers to 14 and 0.
4. The round: both roster suites, the core, the guards, PCT channel B; the record with the same split as B1a's.
