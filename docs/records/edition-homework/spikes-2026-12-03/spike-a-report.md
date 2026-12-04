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

## Follow-up A3 (2026-12-04): setup SQL carried by an execution context

The orchestrator's audit: A1's setup-SQL half changed no seed, because `TestKinds.seed` plans a statement's seeds from
the body's statement as written, never from the one the step returns. Confirmed in the code and reproduced.

**Reproduction** (`compatibility/test-runner` `exec.SetupSqlPathsDuckDbEdgeTest`: H2 setup SQL with an unquoted
keyword column, `default`, sent to DuckDB on the edge's road; Postgres not run):

| Path | Base `6e8cd3b0` | A1 | A3 |
|---|---|---|---|
| 1. a `from()`'s inline setup SQL, in the corpus's shape (`let func = {|...->from(m, $rt)}`, run by `execute`) | passes | fails: `Parser Error: syntax error at or near "default"` | passes |
| 2. a `from()` naming another runtime's declared test data | refused by name: `no class admits the body [last-query,runtime-seeds]` | same | same |
| 2b. the program's own runtime declaring H2 test data, on a DuckDB session | refused: `the query executes on H2 but the session is DuckDB` | same | same |
| 3. the runtime handed to `execute(...)` carrying setup SQL | its setup SQL never runs: `Table with name T does not exist` | same | same |

So only path 1 was a regression. Paths 2 and 2b are refused by name on the test road at every commit, and the corpus
moves every connection onto its lane's database. Path 3 is a gap that already exists: that setup SQL is dropped
silently on the base too (`ExecuteChainAssembly.chain` builds its `TypedFrom` at planning, after any seed planning).
It is a defect of its own: a refusal by name, or seeding it, is the user's call.

**The fix built (path 1):** `TestKinds.seed` plans the seeds from `StepAfterInlining.handed(statement, ...)` where a
`from()` in the statement carries setup SQL (`answeredForSeeds`). The cost: a sixth way into the step, from the test
runner, on the statement before inlining.

**The one-point version, designed:** the program road plans a statement's seeds before `ProductStatements.prepare`
inlines it and hands it to the step, so no single answered statement exists to feed both. The one point is
`ProductStatements.prepared` after `body.replaceAll(handed)`: the stepped body, before the resolver. Seeds planned
there, by the planner, through a `ProgramKinds` callback (`seeds(List<TypedSpec> steppedBody)`), would feed both. That
is spike B's restructuring (one way in), and it needs the seeds' keys (`Seeds.sources`, which the body class reads
before planning) to stay those of the written statement.

**The ledger's authored text, designed:** carry the pair as data. A literal the step rewrites keeps what the code wrote,
as `TypedNativeCall.written` keeps a call an edition swapped: provenance, excluded from equality, read only through
`Literals`' "as written" reader (`TypedCString.written`; `Literals.joined` folds what is sent, a twin folds what was
written). A setup text keeps both in `ExecutionContext` (`SetupSql(sent, written)` in place of `List<String>`), and
`CsvSeed.Step.Sql` carries both, `planned` sending one and `RefereeCopy` copying the other; `EffectPlanner.Statement`
already holds the pair. The precedent fits, with the same guard: no main class but the referee's copy and the effect's
ledger reads the written text. The static reverse table goes.

**The lane's database as data:** the harness knows its lane (`MinimalCorpus.BACKEND`); `Harness.plans` takes it and
builds the step with that one translation (`H2SetupText.on(DatabaseType)`), with no read of `PlanEnv.database()` or
`runtimeFqn()`. A statement carrying H2 text that a program routes to another target (the system catalog) is refused
by name, never translated for a database it does not run on.

**Measured:** corpus on DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7 at the new head: rosters and all failure messages
identical to the baseline (the same two whitespace-only reverse-table collisions).
