# Independent audit: spike A (A1 6e8cd3b0..b677cacd, A2 b677cacd..b915ee98)

A1 verdict: DOES NOT STAND as built. The executeInDb and raw-read halves are sound. The setup-SQL half (ii) is a dead branch, declared setup SQL lost its translation, and guards and tests go red without being moved.
A2 verdict: STANDS WITH CONDITIONS. No main path changes the edition code is typed in. But the only runtime check is deleted with no replacement guard, several guards are neutralised by fail() or vacuous plants, and some tests now pass vacuously.

## A1 findings, most severe first

1. HIGH. Setup SQL carried by an execution context is no longer translated, and the step's TypedFrom branch reaches nothing.
   - Seeds are planned from the RAW body statement: TestKinds.java:196 `seed(program, statement)`, then :437 `LoadPlanner.statementSeeds(statement, ...)`, fed by `PlanMaker.programmed`'s `kinds.plan(state, i, stmt, last)` with `stmt = query.body().get(i)`.
   - The statement the step returns lives only in `ProductStatements.prepared`'s local `body` (:176-180). Nothing that reads `sqlSetups` sees it.
   - So `H2SetupText.java:132-143` (the TypedFrom branch and its `withSqlSetups` rewrite) changes no seed.
   - `CsvSeed.java:92` now sends every `Step.Sql` as written, and the referee copy is built from the same untranslated steps.
   - Untranslated now (all were translated on the base by `HarnessText.DuckDb/Postgres.raw`), sent silently with no refusal:
     - a from()'s inline `sqlSetups` written for H2;
     - an element runtime's `testDataSetupSqls` (`CsvSeed.declaredSteps`, also the target's acquisition load, `LoadPlanner.declared`);
     - the runtime handed to `execute(...)`.
   - The corpus does not exercise these (the map's audit, finding 5), so "corpus identical" proves nothing here.
   - Consequences: `ExecutionContext.withSqlSetups` (:118) serves nothing, and `CompatEdge.seeded`'s `authored()` mapping is dead.
   - Smallest fix: drop the TypedFrom branch and `withSqlSetups`. Translate where the steps are made (one narrow entry: a step-text translator in the planning options that `LoadPlanner.statementSeeds` and `CsvSeed.planned` apply to `Step.Sql` with writtenFor H2). Or refuse H2 setup SQL on a non-H2 lane by name.

2. HIGH. Tests that relied on the harness's dialects go red, and the spike did not touch them.
   - `ExecuteInDbDuckDbEdgeTest`: its options are `ExecuteOptions.NONE.withStyle(EdgeProgram.harnessStyle())`, with no upstream plans, so the REFUSING step runs. `Create Table kTest(id INT, default VARCHAR(20))` reaches DuckDB unquoted and FLOAT is not mapped. Both cases fail.
   - The EDGE_TESTS harness was given `EnginePlanTexts.INSTANCE`, so the edge tests' runs translate nothing.
   - `EdgeSpellingHookTest`: `HARNESS_OVERRIDES` expects `{DuckDb: raw, Postgres: raw}`, and `theHarnessesDialectOfEachDatabaseIsTheDoorsOrItsSubclass` expects own = `{DuckDB, Postgres}`.
   - `HookRulingTest.onlyTheHarnessesDoorInstallsThePlanTexts` (:140-153): `assertSame(door.edge().plans(), plans)` now compares a `Function` with an `UpstreamPlans`. Its rule (NONE or `EnginePlanTexts.INSTANCE` only) is broken by a third instance, `H2SetupText.PLANS`. The rule needs a dated change, not just a fix.

3. MEDIUM. The ledger keeps the authored text in process-global mutable state, keyed by translated text.
   - The table: `H2SetupText.java:60` `AUTHORED = new ConcurrentHashMap`, filled by :175 `putIfAbsent` (first writer wins); a collision is only logged (:177 `System.err`).
   - The translation is many-to-one: Postgres lowercases bare names (ID and id), `CURRENT_TIMESTAMP()` loses its parens, `create schema X` gains "if not exists", and bare insert columns become quoted.
   - So an untranslated statement that equals another's translation, or a second author's text, is recorded as the first author's text. Which one wins depends on test order and threads (G10, determinism).
   - What the referee then does: for case-folding variants, the replay is harmless. For `"id"` versus `id` in H2, the replay reads a different column, so the replay or an appeal can move.
   - `authored()` is also applied to every effect text, DDL included, and the map is never cleared. At run time (`seeded`), the plan is no longer self-contained data (G11).
   - Smallest fix: carry the authored text in the plan beside the executed text. Rewrite the effect's statement list as pairs, the way `EffectPlanner.Statement(executed, recorded)` already does, so it needs no table.

4. MEDIUM. The step chooses the translation from planner state, not from data it is handed.
   - `H2SetupText.java:99` reads `env.runtimeFqn()` and `env.database()`, which calls `Compiler.executesOn` (only a `Target.Declared` answers).
   - The base chose by the session's dialect (`program.dialect()`).
   - They differ in two cases. A model-only runtime (`Target.Platform`) means no translation now, where the base translated. A system-routed program's catalog dialect also differs.
   - Fix: hand the lane's database to the step when the harness builds it (for example `H2SetupText.forLane(BACKEND.type())`), and drop the PlanEnv reads.

5. MEDIUM. Guards and censuses that a real build moves, none of them updated:
   - `OneSeamLedgerTest`: SqlDialect 110 and AnsiSqlRenderer 10 drop to gone, and 12 `WHAT_AM_I` rows go. The pins are exact, so it goes red. These are shrinks, to be pinned down.
   - `SystemRawSqlLedgerTest`: `"HarnessText.java", 2` drops to 0, and `H2SetupText`'s two `translated` calls are not ledgered.
   - `SystemDatabaseOwners` and `SystemDialectOwnerExclusivityTest`: HarnessText no longer owns DuckDB and Postgres, and H2SetupText names `DatabaseType.DuckDB` and `DatabaseType.Postgres` as a new owner.
   - `EditionReadsLedgerTest`: `CARRIER_MEMBERS` holds `SqlDialect.raw`, and the row `setup.CsvSeed -> SqlDialect.raw` is stale.
   - `SystemEditionReadsLedgerTest`: the row `testplan.EffectPlanner -> SqlDialect.raw` is stale.
   - `SystemJavaEvalLedgerTest`: its compat file list.
   - Growth that needs the user's word:
     - `CoreContractLedgerTest` (CONTRACT_MEMBERS = 1366, exact): compatibility now reaches `ExecutionContext.withSqlSetups` (new), `PlanEnv.database()`, and `ExecutionContext.declaredDatabase` and `reader()`. Compatibility's main code called none of these on the base.
     - `SystemLiteralJoinCensusTest`: `H2SetupText`'s `Literals.joined` is not pinned.

6. LOW. Vestigial carriers left in the core.
   - `CsvSeed.Step.Sql.writtenFor` and `SqlSource.RawSql.writtenFor` are no longer read by anything that decides. The MIR's RawSql now carries DuckDB text labelled `writtenFor = "H2"` (MirJson serialises it).
   - `HarnessText.dialect`, the harness style and `HarnessDoor.harnessStyle` remain as identity aliases.

Checked and fine:
- `executeInDb` folding matches the base. Text that cannot be folded is left by the step and refused by name in `TestKinds` (:518), as on the base.
- The "written for H2" check is kept (`declaredDatabase`, `raw.database()`).
- No text is translated twice: the translation is idempotent, and each prepare starts from the raw body.
- The seed-form and DDL-generator maps are translated after binding, as on the base. Fixture setups use the same options.

## A2 findings, most severe first

1. HIGH. The safety net is deleted with no replacement, and the "who mints a style" guard is neutralised.
   - `refuseAnothersEdition` was the only check that a query's edition matches its door. Nothing in the plan or after the type-checker reads an edition now, which is correct. But a door that forgets its admit step (`PureComparisons.asPures` or `EngineComparisons.*`) is now planned silently in lite's edition.
   - `PlanStyle` is a public record. Product code can mint legend-engine's values (`new PlanStyle(LEGACY settings, engine connection JSON)`) and nothing stops it.
   - `SystemArchitectureTest.theHookRuleBitesAPlantedStyle` is replaced by `Assertions.fail(...)`.
   - `onlyTheEdgeImplementsTheHooksUpstreamSide` is now planted with an unrelated class.
   - `PlantedEditionReader` is made vacuous (`edition == null`).
   - `ArchitectureTest`'s edition rule now matches a deleted class by name, so it always passes.
   - Fix: an ArchUnit rule that `new PlanStyle(` is called only in `database.PlanStyle` and `com.legend.edge`. And a rule (or a single admit entry) that every door's typed query passes its own admit before planning.

2. HIGH. Tests are now vacuous or type the wrong edition without failing loudly.
   - `PureText.UPSTREAM`, `PURE_V1` and `ENGINE_TESTS` are now one object.
   - `EngineTestsStyleTest.planned` (`style == PureText.UPSTREAM ? admittedForPure : admitted`) now admits legend-engine's door as legend-pure's. `theTestsOwnCodeIsPures` passes vacuously (both sides identical), and `theQueryIsLegendEngines` fails.
   - `EngineSubstitutesTest`: `PRODUCT_WITH_THE_TABLE = PRODUCT`, so `Lean.runInStyle` types LITE where the base typed ENGINE. The battery against the database's own SUBSTRING no longer tests legend-engine's edition. This is a real lost check, not a wiring fix.
   - `HostOnlyCompatibilityTest`: PLANTED (record) equals PRODUCT, so `thePlannerAsksNoStyleWhoItIs` can no longer bite.
   - `UpstreamTiesTest.withNoRow(base)` returns `base`. The with-and-without-the-row comparisons compare a plan with itself.
   - `DoorParity`'s `Observed.forms` is never filled.

3. MEDIUM. Loud breakage that must simply be handed the edition:
   - `Lean.editionOf` throws for every non-PRODUCT style.
   - That reaches `Program.asItsStylesDoorTypes`, `GeneratorFixtures.typed(style)`, `ProductStatementsTest:245`, `ProductStatementsEdgeTest:41`, `BodyRouterParityTest:1918` and :2283, `EdgeCasesGoldenTest:154`, and `UpstreamTiesTest:341` and :651.
   - The two DDL and toSQLString refusal tests now get UnsupportedOperationException where they assert NotImplementedException.
   - `DoorParityCanaryTest:141` (`typedIn()`) does not compile.
   - Right fix: these helpers take the door (`HarnessDoor`) and admit through it, never derive an edition from connection data.

4. LOW. What is left of PlanStyle is data and decides only by database type (`PlanStyle.java:39`, `type == DatabaseType.H2 ? new H2(h2Settings) : ...`).
   - It is never compared by door in main code; `equals(PRODUCT)` appears only in tests (`Lean.java:91`).
   - Its two fields still differ by door. `objectReferenceConnection` is legend-engine's printed connection JSON, written by the lowering. That is format more than connection data. It is ruled (C12d), but the one-seam guard can no longer see it once PlanStyle is not a hook.
   - Leftovers: `PureText.dialect` and `PlanStyle.dialect` duplicate the H2 settings; the `Edition.java` javadoc still describes `refuseAnothersEdition`; HarnessText's two aliases remain.

5. Lanes that must run to prove legend-pure's door unmoved (the corpus runs legend-engine's edition only):
   - PCT channel B (`//pct:pct_channel_b_*`, PCT_BODIES at PURE) and channel A (`//pct:pct_*`) on DuckDB, H2 and Postgres;
   - `//compatibility/test-runner:tests` and `:tests_as_legend_engine` (EDGE_TESTS at both doors), once the helpers are repaired;
   - the pure/v1 tests (`PureV1ApiTest`, `PureV1EdgeGoldenTest`);
   - the service test runner's tests;
   - the corpus with `-Dlegend.harness.door=pure`, and `DoorParityCorpusTest`.

## Both: one-seam accounting

- A1 removes 2 hooks and 120 call sites: SqlDialect (110) and AnsiSqlRenderer (10), plus 12 "what am I" rows.
- A2 removes PlanStyle (17) and planner.Edition (1), plus `Edition#typedIn`.
- AfterInlining (6) and UpstreamPlans (7) remain. AfterInlining now does two jobs, legend-engine's plan texts and H2 translation, through one installed step (`H2SetupText.answered` wraps `EnginePlans.AFTER_INLINING`).
- New, and invisible to OneSeamLedgerTest by its own stated limits:
  - `HarnessDoor.Edge.plans` becomes a `Function<Harness, UpstreamPlans>`, a choice by door and by harness;
  - `Harness` gains a per-harness `plans` column, with CORPUS the only one that differs;
  - `EnginePlanTexts` becomes a second `UpstreamPlans` instance through `with(step)`;
  - `CompatEdge` gains a coupling to the static `H2SetupText.authored`.
- Arguably these sit inside the harness seam's door table, but they need the user's ruling. The step's dependence on PlanEnv adds planner reads.

## What must run before either is built for real

- Fix A1 findings 1, 3 and 4 first.
- A test that sends H2 setup SQL through each of the three context paths (an inline from(), a declared runtime, execute(...)'s runtime) on DuckDB and on Postgres, against the base.
- The corpus on DuckDB, H2 and Postgres (the Postgres corpus lane exercises the lowercasing translation).
- `//compatibility/test-runner:guardrails`, `//core:guardrails` and `//core:census`, with every pin moved by a dated row and the growth taken to the user.
- `//compatibility/test-runner:tests` and `:tests_as_legend_engine`, `ExecuteInDbDuckDbEdgeTest` included.
- For A2: the lanes in A2 finding 5, plus the two new guards (who mints a PlanStyle; every door admits before planning).

## What was not checked

- Nothing was built or run, so the guard and test failures above are read from the code, not observed.
- The exact `CoreContractLedgerTest` delta.
- Whether any corpus or PCT body actually uses an inline from() or a declared runtime with H2 setup SQL on a non-H2 lane.
- The wasm edge (`wasm/src/edge`) and the datacube or warehouse uses of `PlanStyle`.
- How identical the ledger texts actually are under parallel runs.
