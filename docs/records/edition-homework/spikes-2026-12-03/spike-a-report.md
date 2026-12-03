# Spike A: the H2 setup SQL at the step after inlining; then `PlanStyle` deleted (2026-12-03)

Throwaway code; the product is the answer. Base `6e8cd3b0d` (`claude/c07-wip-z7trsb`), branch
`claude/spike-a-setup-sql-f4703r`. Baseline: `claude/spike-baseline-f4703r`, `spike-baseline/`.

## Answers

- **A1: PASS.** legend-engine's H2 text is translated by the harness's step after inlining; `SqlDialect.raw`,
  `AnsiSqlRenderer.raw` and `HarnessText.DuckDb`/`Postgres` are deleted; the core and the test runner run every raw
  statement as written. Corpus identical on DuckDB and H2 (rosters and all 279 / 414 failure messages).
- **A2: PASS.** `planner.Edition` (with `LiteEdition`, the edge's `PureEdition`, `EngineEdition`, `PlanEnv.edition`,
  `refuseAnothersEdition`, `twoForm`) deleted; `PlanStyle` is no longer a type anything implements: a final record of
  connection data (H2's session settings, the object reference's connection), the dialect the product's for the
  connection's database. The edge's three styles are one value. Corpus identical on both lanes.

## What was built

A1 (commits `d9bb7ae`, `b677cac`):
- `compat.H2SetupText` (harness): the step = `EnginePlans.AFTER_INLINING` then a walk that rewrites, where the text is
  written for H2 and the session's database (`PlanEnv.database()`) is DuckDB or Postgres: an `executeInDb` text folded
  as the effect planner folds it (`Literals.joined`), each statement translated and rejoined; a `TypedRawSqlRelation`'s
  text; a `TypedFrom`'s setup SQL (through ONE new core entry, `ExecutionContext.withSqlSetups`).
- Installed for the corpus harness alone: `Harness.plans()` (data per row; `EnginePlanTexts.with(step)`), read by
  `HarnessDoor.Edge.plans` as `marks` and `sqlTextArm` are; the corpus plans in its door's body style.
- The referee's ledger keeps the authored text: `H2SetupText` keeps translated -> authored, and `CompatEdge` records
  the authored text (`effect`, `seeded`). Weak point: a reverse table keyed by text. Measured: 2 collisions on the
  DuckDB lane, both whitespace-only variants (`Create Table PersonSet1 (... VARCHAR(200),lastName_s1 ...)` vs
  `, lastName_s1`), the same table on H2.

A2 (commits on `spike-a2-wip`, pushed as `claude/spike-a-setup-sql-f4703r`'s head):
- `database.PlanStyle` a record `(h2Settings, objectReferenceConnection)`; `PRODUCT` and `PureText.UPSTREAM`
  (= `PURE_V1` = `ENGINE_TESTS`) its values; `HarnessText.UPSTREAM`/`ENGINE_TESTS` aliases.
- Test compile adaptations only (listed in the report); `//compatibility/test-runner:door_parity_canary_test` no
  longer compiles (its canary plants a dialect and an edition through the style).

## Not covered (the audit's finding 5)

- The runtime handed to `execute(...)` (`ExecuteChainAssembly.chain`) is read into a `TypedFrom` AFTER the step, so the
  step never sees its setup SQL; and a helper's body inlined into an `execute()` query later. No corpus test reaches
  either (no verdict moved). The clean fix: the core builds that `TypedFrom` before the step, or hands it to the step.
- A model connection's declared test data (`CsvSeed.declaredSteps`) is model data, never in a statement; it runs as
  written (the corpus declares its runtime's connection on the lane's own database).
