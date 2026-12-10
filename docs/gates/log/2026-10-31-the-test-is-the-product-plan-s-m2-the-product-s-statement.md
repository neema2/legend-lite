# 2026-10-31 — The test-is-the-product plan's M2: the product's statement road

The plan `docs/TEST_IS_THE_PRODUCT_PLAN_2026_10_31.md` §6 B11 and §7 (M2); the decisions log D101. Movement: product
SQL only, as designed (below); the test road's statements unchanged.

1. **Built:**
   - `planner/ProductStatements`, the product's statement road: a query's body (`PlanMaker.plan`,
     `TypedQuery.lower`) and each statement of a program that writes (`PlanMaker.program`) planned by the test road's
     front half. Inlined with the consumed lets kept (only those the body reads free, `FreeVars.ofBody`), natives
     staged (`planToString`/`toSQLString` the plan-time texts they print), resolved with the lets' bindings and the
     plan rows (`BodyPlanner.resolver`), the runtime decided and the cross-store guard, prepared (`BodyPlanner.prepare`:
     the outermost `from()`'s time zone, features and post-processors, the driver-PK and import-data-flow appends),
     lowered with the product's configuration plus the frame's facts and the seedable let prefix, post-processed. The
     road names no dialect (its caller renders), so the runtime is decided after the resolver as before.
   - Constants (D26, D17, MV12): a String or Boolean literal answer and a DDL text are `ExecutionPlan.Constant`
     (`PlanJson` 23); `PlanRunner` answers one with nothing sent (`stream`, `sequence`, and `program`: a program of
     constants alone opens no session); the TypeScript runner answers it too; `answerShape`, `answerSql`,
     `sendsTheAnswer` and `Execution.run` know it. Before a program's last statement a constant or an orchestration
     handle plans no step; a handle answered by a query is refused by name. The admitted literal kinds have one owner
     (`ProductStatements.ADMITTED`, read by the driver's `LiteralFold`).
   - D29: `PlanMaker.typed` keys a raw grid's report (`rowsOrGridKeyed`) and a dynamic pivot, for a query and a
     program's last statement alike (the product refused a grid's rows and column names until now); `Keyed` carries
     its answer's shape (a value read off a grid answers as a value).
   - `EnginePlans.toSqlString` applies the call's own runtime argument's table renames wherever it is planned (found by
     the census re-run: the product printed the text without them; the engine's golden names them).
   - `TypedQuery.resolve` deleted (no caller left).
   - D30 (a `toOne()` over a relation held to one row) NOT built: it turns a product answer into an error, posted to
     the user (the plan's §9).
2. **The audit** (independent, R15): one blocker and seven should-fix. Folded -- the keyed shape (the blocker: a
   `String[*]` read off a grid was written as a relation by the server's writer); `ConstantPlanParityTest`'s database
   leg restored (it had folded into a constant too) and each leg's route asserted; product tests for a staged
   `toSQLString`, a DDL text constant, a keyed shape, a constant-only program, a dynamic pivot as a program's last
   statement and a `from()` over an inline runtime taking its connection's time zone (D4). PARTLY folded, its finding 3:
   the let bindings, the features, the post-processors and the driver-PK and import-data-flow appends (D6, D9, D10, D13,
   D16) have no product test of their own; their evidence is the census (thousands of corpus statements planned both
   ways, no front-half difference), which is not a standing guard -- the parity guard of M10 is; the constant-only program in
   `PlanRunner.program`; a DDL text refused by name on the lowering; the error order of every runtime refusal (no
   dialect looked up early, so a runtime of a database with no dialect lowers again); `FreeVars.ofBody`; explicit arms;
   the frame's table renames documented and carried to M3's B10. Its judgments: refusing a handle is right; dropping
   a constant or a handle before the last statement is safe; D30 is not half built.
3. **Measured:**
   - Every core test package's sent statements against M1's baseline (17,373; 27 targets passing both times): 45
     product queries answering a String or Boolean literal send no statement now (and 26 session statements with
     them); 13 new statements are the new tests' (the grid reads, the parity test's database legs); every other
     statement byte-identical, the test road's included.
   - M0's parity census re-run on M2's code (`docs/test-is-product-homework/C_M2_CENSUS.md`): channel B has no
     front-half difference; each corpus pass has two, both inside an `execute(...)` frame -- the STREAM factor the
     census cannot attribute there (M3) and the `toSQLString` renames, fixed. The product road's refusals shrink
     (DuckDB host pass 4,720 -> 4,415; the execute call's mapping, `getAll`, `$plan` handles, staged natives); the rest
     is D15 (`execute(...)` read as a value, M3).
4. **Guards, dated:** `JavaEvalLedgerTest`'s planner register gains `ProductStatements.java`; `EnginePlans` 707 -> 717
   (the call's renames, read from the model); the parser-equivalence ratchet `own_corpus.matched` 3,013 -> 3,021 (the
   new tests' models joined the own corpus, their eight elements matching the reference parser).
5. **The chain** (on 4d7d7e19's code): `corpus_duckdb` and `corpus_h2` uncached pass, each pass's statement-origins
   census and pass/fail counts identical to M1's (DuckDB host 2,471/108, database 2,473/108; H2 host 2,289/295,
   database 2,233/353; `probe=0`); `pct_channel_b` 5 of 5; `//gates:local` 446 pass and 1 skipped, the 9 that start a
   Postgres refusing root here and passing 9 of 9 unprivileged, and ONE real failure, `//datacube:guardrails_test`: the
   TypeScript runner's constant decoder chose a cell's kind by comparing the type's name, which only the one type
   reader may do (`engine-client/src/types.ts`); fixed (925af7e2: by the type's family), and the guardrail, the
   TypeScript runner's test and `verify_app_test` (unprivileged) re-run green on the fix.
