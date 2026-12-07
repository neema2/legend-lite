# Spike: goal 1's one road (2026-12-07)

*Goal 1 (the user, 2026-12-07): "I want the tests to actually test the product, that means comparisons, that means no
fallbacks, no duplication of logic etc". A SPIKE: built only as far as needed to measure. Nothing here is landed.*

Branch `claude/spike-g1-one-road-f4703r`, from `main` at `3b336f7c`.

| Commit | What |
|---|---|
| `4a9bb4ff` | Part 1: a branch's condition and its sides' asserts, and an `assertError`'s inner assert, WRITTEN (planned by `PlanMaker.answer`, as a statement-root assert's sides are) |
| `c36fb31c` | Part 2 (H3): no host step in a database-judged plan; the raise is the database judge's own wall |
| `4febe888` | Part 3 (7.8): one statement an assert under both judges (a switch) |
| `e41e8e7a` | Two defects the first round found in the spike, fixed |
| `1fe26ac0`, `9f038e53` | Part 3: the fused road deleted (main code) |
| `3ab04874`, `f548b7ba` | The tests that pinned the fused road, adapted or deleted, so the guards and the runner's tests build |

## 1. What moved, by lane

Measured as `main` (`3b336f7c`) against the spike (`e41e8e7a`; the deletion `9f038e53` as noted). Each run had the
same uncommitted probes: a count of the statements JDBC sent, and a print of the PCT ratchet measures.

- **Corpus, DuckDB and H2 (`//spec:corpus_duckdb`, `//spec:corpus_h2`, the `update_rcorpus_*` diff tests).** NOTHING
  MOVED. The rosters are equal, and the diff tests pass. The per-assert ledgers (`judge-host.tsv`, verdict and message
  of every assert: 5,629 and 5,351 rows) are byte-identical. DuckDB: pass 2206, unwitnessed 75, fail 277, skipped 5.
  H2: 2079, 75, 410, 5.
- **PCT channel B, lite's edition (`//pct:pct_channel_b_lite_*`, five suites, both judges).** NO VERDICT OR MESSAGE
  MOVED. Each suite's exact ledger gate passed. Every suite then fails ONE check: its judge-statement ratchet (section 3).
- **The test runner's own tests (`//test-runner:runner_tests`, both judges by default).** 13 of 14 targets pass as on
  `main`. `runner_tests_testplan` fails on two test methods, both expected:
  - `AssertBarTest#aSegmentsAssertsAreOneStatementUnderTheDatabaseJudge`. It pins the fusion: expected 1 statement,
    now 3, by design.
  - `AssertBarTest#theLastFamiliesAreTypedOrRefusedByName`. A FIX: on H2, `assertEquals(list([1, 2]), list([1, 2]))`
    and `assertEquals(list([1, 2]), list([2, 1]))` under HOST and BOTH.
    - `main` answered `DataError` and `JudgesDisagree`: the host's batched side statement was a syntax error on H2, as
      the test's own comment records.
    - The spike answers `pass` and `AssertFailed: expected: [1, 2], actual: [2, 1]`. That equals the DATABASE judge's
      answer on H2 and every judge's answer on DuckDB and SQLite.

**Found and fixed by the first round (`e41e8e7a`):**
- A written branch that is the body's last statement answered nothing. Five `AssertBarTest` bodies failed, under HOST
  and BOTH: `assert-in-an-if`, `if-side-not-taken-never-runs`, `if-over-a-let`, `if-over-a-query`,
  `branch-true-side-last`.
- Un-fused, a verdict whose own statement the database rejected was no verdict's failure, so the judges disagreed.
  Four PCT Essential tests were hit (`testAdjustBy{Months,Weeks,Days,Hours}BigNumber`), and
  `AssertBarTest#sidesTheDatabaseCannotHoldAreOneOutcomeUnderEveryJudge`. The rejection is now its own verdict's
  failure, as a fused statement's was its group's first.

**The deletion (`9f038e53`)** on the corpus (both databases) and PCT B lite: the same as the flip. The corpus ledgers
are byte-identical to `main`'s, every PCT ledger matches, and the statement counts are equal to the flip's to the
statement. The deletion moves nothing beyond what un-fusing moved.

**The runner's tests on the deletion (`f548b7ba`)**: 9 of 11 targets pass. `runner_tests_testplan` fails on the same two
`AssertBarTest` pins as above. `runner_tests_testexec` fails on one hand-built plan:
`TestRunTest#aConstantHostVerdictGetsItsSidesUnderTheDatabaseJudge` puts a host-judged verdict inside a database-judged
plan. Part 2 makes the planner never produce that plan, and the deletion removes the runner's path for it.

**Not run:** PCT channel B in legend-pure's edition (`//pct:pct_channel_b_<suite>`). Part 1 reaches the host judge
there too: the census's M1 counts 22 "not asked" bodies.

## 2. Lines

Main code, `3b336f7c` to `9f038e53`: 18 files, +206, −1,157.

| File | Before | After |
|---|---|---|
| `testplan/VerdictSql.java` | 1,167 | 1,001 (−166: the fused-statement builder, `Batch`, `Slot`, `RenameCtes`) |
| `testplan/DatabaseAsserts.java` | 694 | 707 (+13: H3; it held no fusion code) |
| `testplan/VerdictBatch.java` | 822 | 687 (`fusedOf`, `withinBudget`, `raisingRuns`, `MayRaise`, `Fusion`, the budgets) |
| `testplan/HostSideBatching.java` | 209 | deleted |
| `testplan/HostSideBatch.java` | 276 | deleted |
| `testplan/HostAsserts.java` | 658 | 761 (+103: part 1's written branch) |
| `testexec/TestRun.java`, `TestRunner.java`, `RootLoops.java` | | the host batch, the fused read, `fused` (−150) |
| `testexecutionplan/TestPlan.java`, `TestPlanJson.java` | | `Verdicts.fused`, `layout`, `Side.FusedCell` (−106) |
| core: `SqlDialect`, `SQLite`, `ClickHouse`, `BigQuery` | | `statementCharacterBudget`, `unionMemberBudget` (−43) |

**What un-fusing does NOT delete.** `VerdictSql`'s other 1,001 lines and `DatabaseAsserts` are the database judge's
per-assert road: a verdict row VerdictSql builds around a condition the product lowers (`SidePlanner.over`). One
statement an assert is still not the product's statement. Deleting that road means planning each assert's condition
(`AssertConditions`) as a product statement (`PlanMaker.answer`, one Boolean and the failure's values read back). That
is a further build, not measured here.

**Tests that pin the fused road** (`3ab04874`, `f548b7ba`: `VerdictBatchSplitRungTest` and 4 of `TestRunTest`'s tests deleted, the rest adapted to compile; `AssertBarTest`'s two pins and the guard ledgers' rows left as they are, for the user's word):
- `VerdictBatchSplitRungTest` (136 lines, whole);
- `TestRunTest`: 8 of its 13 tests build a fused group or a host batch, and a ninth, `noFusedStatementRunsEachWrapper`,
  pins the host step in a database-judged plan, which part 2 deletes;
- `RootLoopsRejectionTest` (one line);
- `UpstreamPrintsTest`, three lines;
- `TestPlanJsonRoundTripTest`, one constructor;
- `AssertBarTest#aSegmentsAssertsAreOneStatementUnderTheDatabaseJudge`;
- the guard ledgers' rows that name `HostSideBatching`/`HostSideBatch` (`TestMachineryLedgerTest`,
  `SystemJavaEvalLedgerTest`, `SystemHarnessDisciplineTest`), and `HostSideOrderTest`, `SqlFnSortedTest`.

## 3. Speed

| Measure | main | spike | |
|---|---|---|---|
| Corpus DuckDB, statements JDBC sent | 15,837 | 15,884 | +47 (+0.3%) |
| Corpus H2, statements JDBC sent | 15,137 | 15,149 | +12 (+0.1%) |
| Corpus DuckDB, the pass's own wall time (3 jobs beside it) | 205 s | 222 s, 211 s (two runs) | +3% to +8%, within the noise of a shared box |
| Corpus H2, the same | 157 s | 167 s, 162 s | +3% to +6%, the same |
| PCT B lite, judge statements (the suites' ratchet measure) | 1,427 | 2,636 | +85% |
| — Essential / Grammar / Relation / Standard / Unclassified | 475 / 172 / 469 / 218 / 93 | 859 / 488 / 479 / 688 / 122 | |
| PCT B lite, judge characters | 2,998,586 | 3,126,486 | +4.3% |
| PCT B lite, judge plan JSON | 55,623,575 | 54,938,408 | −1.2% |
| PCT B lite, statements JDBC sent (both judges, all statements) | 8,320 | 9,567 | +15% |
| PCT B lite, wall time, five suites run one at a time | 80.7 s | 79.3 s | flat |
| Runner tests, statements JDBC sent | 24,328 | 24,582 | +1% |

The corpus is judged by the host alone, and the host's batching seldom applied: since piece 2A most sides are written,
and a written side was never batched. So un-fusing costs the corpus almost nothing. On PCT the database judge's
statements nearly double, but on in-process DuckDB the wall time does not move. A server database's round trip is not
measured: un-fusing will cost more there, about one round trip per assert.

## 4. The guards

`//compatibility/test-runner:guardrails`, filtered to `OneSeamScoreboardTest|CoreContractLedgerTest|SystemJavaEvalLedgerTest|OneEqualityLedgerTest`.

| | main | spike (`e41e8e7a`) | deletion (`9f038e53`) |
|---|---|---|---|
| Calls from outside a hook's place (iv, the ruled seams, method level) | 166 | 166 | 166 |
| Raw / method level / counted under the proposal | 320 / 317 / 23 | 320 / 317 / 23 | 320 / 317 / 23 |
| The literal fixed point (reported, not pinned) | 4,239 | 4,244 | 4,236 |
| Flags | 4 | 4 | 4 |
| Hook types | 22 | 22 | 22 |
| Core contract: members (count 9) / test-only doors (count 5) | 1,400 / 255 | 1,400 / 255 | **1,371 / 252** (a shrink) |
| `OneEqualityLedgerTest`, the code that compares | 13,857 | 13,857 | **13,691** (a shrink: `VerdictSql`'s batch) |
| `SystemJavaEvalLedgerTest`, `VerdictSql`'s stripped lines | 858 | 858 | **734** (a shrink), and `HostSideBatching`'s register row names a file that is gone |

On the deletion the guard target fails ONLY on these shrinks: each ledger asks to be pinned down in the change. The
spike pins nothing.

No hook, flag or call site was added. `TestRun.Judges.fused` is replaced by `rejected`: a test runner's own interface
with one implementation, the same count.

## 5. Ruling 5, "is a verdict an answer row?"

**Evidence.** A probe at `TestRunner.java:116` counted every body whose verdict was written as its answer, and what it
wrote:
- **Corpus (both databases): 0.**
- **PCT B lite (five suites): 0.**
- **The test runner's own tests: 968, in 49 test methods.** These are mostly `AssertBarTest`, plus
  `LiteralChannelTest`, `TaggedListProgramTest`, `AssertVerdictsTest`, `RelationCountAssertsTest`,
  `QuantifiedRowsTest`, `RenderedTextTest` and three integration tests.
- **Every one wrote `Boolean true`** (`Verdicts.ok()`).

**Recommendation: yes, it answers. But as the product answers a value, not as host rows.** In Pure an assert returns
`Boolean[1]` `true`, so a body whose last statement is an assert means `true`. Answering nothing would be a meaning
difference. The answer should be planned as the program's last statement is: a constant the planner writes
(`ExecutionPlan.Constant`), placed after the verdict step. It should not be rebuilt in Java after the run from the
host's `TypedSide`. That deletes `SideShapes.host`'s verdict path, the map's 5 sites (verdict-as-answer), and
`TestRunner.lastVerdict`. No corpus or PCT answer can move: none reads it.

## 6. Overlaps with the other spikes

- **Instance sides (`HostSides`, `HostJudgments`).** Part 1 does not touch `HostSides`. A written branch's side goes
  through `HostSides.writable` unchanged, so an instance side inside a branch stays on the judge's road, as at a
  statement's root. That spike's change applies to it unchanged.
- **Fallbacks (`TestPlanner` 92-99).** Not touched. Census row F8 (the fused statement's split rung, `HostSideBatching`
  and `VerdictBatch`) is deleted whole by part 3's deletion, so the fallbacks build need not touch it.

## 7. What needs the user's word

Each with a recommendation:

1. **Un-fuse, and delete the fused road (7.8)?** Recommended: yes. No verdict moved, the wall time is flat in process,
   and about 1,150 lines go. It also fixes H2's List under the host.
   - The cost: the PCT judge-statement ratchets move UP: Essential 475→859, Grammar 172→488, Relation 469→479,
     Standard 218→688, Unclassified 93→122. That is a pin moving up, the user's word alone.
   - The characters pin and the plan-JSON pin do not grow.
   - On a server database each assert is a round trip of its own. If that is too slow, the product's answer is a
     product feature (a statement batch the runner sends), not a fused verdict statement.
2. **Ruling 5**: section 5. Recommended: the verdict answers `true` as a planned constant; `SideShapes.host`'s
   verdict path deleted.
3. **H3 is no host comparison.**
   - On `main`, the only `assertError`s that took the "host-step" inside a database-judged plan were ones raising
     before their arm (`beforeTheArm`), or ones whose planning raised an error no arm takes (`Raise`). The step only
     raised that failure; nothing was compared.
   - The spike plans the raise as the database judge's wall at the root's place. No verdict moved.
   - Recommended: take it, and correct census row H3 (and F4) to say a raise, not a verdict.
4. **A branch side that holds a `let`** stays on the judge's road in the spike, counted by name
   (`judgeDecline("host", "if", ...)`). How many there are was not measured. Recommended: write the side's lets as
   lets of the program's own (the product's `PlanMaker.answer` reads the program's lets at the branch's turn), so no
   branch is left out, in the build that lands part 1.
5. **The database judge's per-assert road.** The rest of `VerdictSql` and `DatabaseAsserts` is still a test-only road.
   Recommended next build: each assert's condition planned as the product's own statement. A spike of its own first.
