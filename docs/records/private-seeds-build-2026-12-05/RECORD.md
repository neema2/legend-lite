# Private seeds, rule 3: the build (2026-12-05)

The branch is `claude/build-private-seeds-f4703r`. Its base is `claude/honest-verdicts-build-f4703r` with
`claude/product-fixes-f4703r` merged in (7cfbcb50). It rests on the user's rulings 9 ("Rule3 yes") and 11 ("Okay keep
Monday") in RULINGS.md on `claude/c07-wip-z7trsb`. The spike that chose the rule is
`docs/records/spike-private-seeds-2026-12-05/SPIKE.md` on `claude/spike-private-seeds-f4703r`.

## What was built

1. **The seed rows are the harness's data.** They live in `compatibility/test-harness/src/main/resources/com/legend/compat/seed-rows.tsv`:
   58 tests, 513 rows, one row a line (the test and its statement). `compat.SeedRows` reads the table into a constant.
2. **The door writes them, in its one input step.**
   - The corpus hands its audience the test's rows (`MinimalCorpus.audience`, `SeedRows.of(t.fqn())`), and
     `HarnessDoor.admittedBody(typed, harness, seeds)` writes them after the door's own admission.
   - The admission types the body in the door's edition as a new query, so the rows are typed in that query's own
     context.
   - Each row is `executeInDb(sql, testRuntime().connectionStores->toOne())`. It is built as the value specification
     the parser would make (no text parsed) and typed by the type-checker (`typed.specs().typeExpression`). The
     connection argument is never evaluated: there is one ambient session a run (`testplan.BodyDriver`'s executeInDb).
   - No new hook, no new call site: the audience's `admitted` is the same call, with its data.
   - **The rows are written only into a program that reaches a verdict** (`TestExecution.facts(typed).verdicts()`).
     The door admits each of the package's setups through the same step, and a setup asserts nothing. Without this the
     rows were written into every setup too, ahead of the setup's own CREATE TABLE (measured in the fast loop).
3. **The rule.** `PureTestRunner`: `shared = !facts.seedsInlineCsv() && !facts.firstStepEffect()`. A body that seeds
   inline CSV, or whose first statement reaches a database effect, runs on a private workspace: a fresh session with the package's
   setups, thrown away after.
   - `firstStepEffect` (named `firstStepWrites` until the audit's M1) is one new component of `BodyFacts`, beside `seedsInlineCsv`. The test planner states it in its
     one typing pass (`ProgramFacts.of`: the first statement reaches a database effect -- an executeInDb, a temp table, a CSV load, a table dropped and made, directly or through a function it calls; raw SQL is not read, so a read is not told from a write: "a test whose first step touches the database gets its own database", the orchestrator's reading of ruling 9). It is carried in the test plan's JSON.
4. **The guard** (`MinimalCorpusTest`, read from the bodies as the run typed them, `PureTestRunner.effectFirst`): the
   bodies whose first statement is a database effect must be exactly the seeded ones that ran. It asserts upstream first-step effects = {} (pinned at
   0) and seeded-but-not-first = {}. Measured: `first-effects=58 seeded=58 upstream-first-effects=0` on both lanes.
5. **The referee replays the same rows.** The rows are statements of the body, so the recorder logs them in the
   test's ledger and legend-engine's SQL on H2 reads them too, as in the spike.
6. **testFirstDayOfWeek** (rulings 10 as corrected, and 11):
   - It is an accepted divergence on both lanes, `engine-golden-defect:firstDayOfWeek-h2-week-start(S387)`, pinned
     by its whole message.
   - The test is added to S387's evidence.
   - There is no new row and no product change. legend-engine's H2 route (its dialect translation,
     `relationalMappingExecution.pure:440-443`, `toPostgresModel.pure:356`) writes `date_trunc('week')`, which under
     the corpus's pinned `en_US` starts the week on Sunday. Lite answers Pure's Monday.
7. **Still unwitnessed: 17** (both lanes, the rosters 75 to 17):
   - 7 relative to today (the user ruled no clock-relative seeds);
   - 5 that would test nothing new (`executionPlan::tests` simpleExpression and its two variants,
     testFilterWithOpenVariable, twoExpressionWithConstant);
   - 3 whose SQL can never return rows: testNonExecutableSQLString and
     testReplaceTablePostProcessorWithSubQueries (both `and 1 = 2`), and testRewriteWithTDSJoin;
   - 2 that cannot be seeded with inserts alone: testLimitFilterInSequence (an unordered `top 1`) and
     testValidateQueryWithMilestoningAndAggregationSingleAndNestedDynaFunction (its filter needs duplicate primary
     keys).

## The round

The round ran at ab99fbd1 (`round.sh`), one Bazel run with `--jobs=3 --local_test_jobs=2`, 869s. It covered:
- `//spec:corpus_duckdb`, `//spec:corpus_h2`;
- `//pct:pct_duckdb` (channel A), `//pct:pct_channel_b`;
- `//core:core_tests`;
- `//core:guardrails`, `//core:census`, `//compatibility/test-runner:guardrails`, `//test-runner:guardrails`.

Of 57 targets, 55 pass. The 2 that fail are the two guard targets, and only by their failures on the base.

**The corpus (both lanes) against the base (7cfbcb50):**

| Lane | Base: pass / unwitnessed / fail (time) | Build (time) |
|---|---|---|
| DuckDB | 2207 / 75 / 276 (110s) | 2264 / 17 / 276 (118s) |
| H2 | 2078 / 75 / 411 (65s) | 2135 / 17 / 411 (75s) |

**The moves, test by test, both lanes alike:**
- **57 move from unwitnessed to pass:** the seeded tests listed in `seed-rows.tsv` but one.
- **1 moves from unwitnessed to accepted:** `testFirstDayOfWeek`, S387.
- **0 other verdicts move.**

**The rosters:**
- the unwitnessed rosters go from 75 to 17;
- each accepted roster gains one row, `testFirstDayOfWeek`;
- each unordered register gains 9 seeded tests whose rows now come from a chain with no defined order, compared as a
  multiset under S131. None fails.

**Time.** The corpus took 8s longer on DuckDB and 10s longer on H2. That is about the 58 private sessions, each of
which runs its package's setups again. Run-to-run noise on these lanes is about 10s (the spike measured 91s/57s
against 98s/59s by hand).

**PCT** channel A on DuckDB: 5 of 5 suites pass. Channel B: 12 of 12 targets pass. **Core:** every `core_tests_*`
passes.

## Guards and pins, before (7cfbcb50) and after (ab99fbd1)

| Target | Before | After |
|---|---|---|
| `//core:guardrails` (81) | pass | pass |
| `//test-runner:guardrails` (14) | pass | pass |
| `//core:census` (37) | 2 fail: HarnessDisciplineTest (RefereeVerify 11 to 12 sort sites), JavaEvalLedgerTest (ValueBridge 425 > 417) | the same 2, the same messages |
| `//compatibility/test-runner:guardrails` (313) | 4 fail: OneEqualityLedgerTest (13871 > 13857), SystemHarnessDisciplineTest, SystemEditionReadsLedgerTest (CastChecker's edition read 1 to 2), OneSeamLedgerTest (EditionRows 27 > 26) | the same 4, the same messages |

- **The 6 that fail before and after are the merged base's, not this build's.** They come from the honest-verdicts
  build (`4754fc3d`, M1's part 2b, the PCT audit fixes).
- **Every guard this build could move holds:** FixtureWriteCensus, DataMechanismCensus, OneSeamLedgerTest's counts
  (unchanged), CoreContractLedgerTest (1368, unchanged), the broad-catch pins, the planner entries, the open-class
  members, static state, and the funnel registers.
- **One register entry was added,** with its dated reason and the user's ruling 9: `SeedRows.java` in compatibility's
  closed funnel register (`SystemJavaEvalLedgerTest`).
- **No pin moved up.**

## For the audit

1. **The door writes the rows only into a program that reaches a verdict.** This decides which of the programs the
   admit receives gets them: the body or a setup. It does so by a fact of the program, with no new hook (the
   orchestrator: "fine; the audit will look at it").
2. **The connection argument of each row is `testRuntime().connectionStores->toOne()`.** It is typed, never
   evaluated. The spike's `connectionByElement(db)->cast(@TestDatabaseConnection)` needed three protocol constructors
   the harness did not reach before (the core-contract count 1368 to 1372); this form needs none.
3. **The guard reads `PureTestRunner.effectFirst`,** a census set beside `bodyShape`. The corpus compares it with the
   harness's seeded tests.
