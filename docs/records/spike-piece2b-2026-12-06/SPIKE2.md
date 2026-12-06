# Piece 2(b), the second spike (2026-12-06): Q1's frame boundary, Q4 (c), and the guard

Scratch branch `claude/spike-piece2b-f4703r`; measure only; nothing on a shared branch. The brief was the
orchestrator's of 2026-12-06, after the audit (`AUDIT-SPIKE.md`) and the user's page (`FOR-THE-USER.md`, both on
`claude/c07-wip-z7trsb`).

Commits, as git printed them:

| Commit | What |
|---|---|
| `52dd91a8` | the rules, the re-pinned tests, `PlannerQuestionsLedgerTest` |
| `0b560a2a` | the guard counts `forVerdictSource`'s caller across a line break |
| `78affde3` | the fixture's last statement made a literal (a last `[]` is classed a query and refused) |
| `d11e3750` | the placement probe removed, its measurements recorded below |

The final pins are in the commit after this record's own.

## Results

| Ask | Built | Result |
|---|---|---|
| Q1, the frame boundary: one rule for every program, read from its shape | yes | EFFECTIVE **not 0**: 68 statements in 35 tests, the same on DuckDB and H2. **0** in the test runner's tests and PCT channel B. Every case left is a statement with **no frame** (section 1). |
| Q4 (c): a handle is refused by name wherever its answer is read, on every road; a setup's unread answer is planned as no answer | yes | Both corpora pass with the rosters unchanged (DuckDB pass 2207, H2 2079, identical to main), so every corpus setup plans again. The refusal is pinned on both doors, in one wording. |
| Q2 and Q3 at main's answers on the product road | yes | Probe on `52dd91a8`: the product door refuses a last `execute(...)` and answers `|print('x')` with `[{"value":null}]`, as on main. |
| A guard for what `OneSeamLedgerTest` cannot see | yes | `PlannerQuestionsLedgerTest`, pinned exactly: kinds reads in `PlanMaker` 9; `ProgramKinds` methods 5; its "what am I" methods 2; callers of `PlanMaker.program` 1 and of `PlanMaker.answer` 1; `verdictSource` reads 1 and `forVerdictSource` callers 1; the deleted test-body question's names in code 0. |

The suites on `d11e3750` (no probe):
- `//core:core_tests`, the test runner's 33 targets, `//core:guardrails` and `//test-runner:guardrails`: green.
- `//pct:pct_duckdb` and `//pct:pct_channel_b`: green.
- Both corpora: green, rosters unchanged.
- `//compatibility/test-runner:guardrails` went red on two drifts:
  - `CoreContractLedgerTest`: count 9 = 1368 and count 5's doors = 254. These are main's own numbers; the scratch pins of the first spike were reverted to main's.
  - Protocol-node construction in `PureTestRunner`: 2 -> 3. This is the fixture's literal `CBoolean`, pinned on the scratch branch only. A build would rather spell the fixture program in the parser.

Main code against main: +128/-174 over 11 files.

## 1. Q1, the frame boundary

**The rule** (`UserCallInliner.stampedIfStoreFree`):
- A FRAME is any one of:
  - an `execute(...)`'s rows spliced in by the hook (recorded by identity where the hook replaces a node);
  - a `TypedFrameRef`;
  - a call that hands legend-engine a query and still stands.
- A statement holding a frame is inside a store query only where it reads a fragment, or reads a store outside its
  frames (`readsAStoreOutsideFrames`).
- Otherwise every call around the frames is stamped outside any store query (`stampAroundFrames`), and each frame is
  left as the store's.
- A statement with no frame keeps the query rule exactly as it was.
- No question is asked of the program, and there is no `testBody` parameter.

**Measured** with the ABSTRACT/EFFECTIVE probe against the deleted test rule, on `78affde3`:

| Suite | Examined | ABSTRACT | EFFECTIVE |
|---|---|---|---|
| the test runner's tests (33 targets) | 302,766 | 4,074 | 0 |
| PCT channel B (DuckDB) | 47,124 | 5 | 0 |
| corpus DuckDB | -- | 459 | 68 (35 tests) |
| corpus H2 | -- | 447 | 68 (35 tests) |

The first spike, for comparison: 923 EFFECTIVE in 166 tests on DuckDB.

**The 68 EFFECTIVE cases left.** All are `framed=false` and inside under the query rule. Every one is a statement or
assert side that reads a store itself, not through a frame.

| Where the store read stands (grouped by the test's package) | Statements | Tests |
|---|---|---|
| a query lambda handed to lineage analysis: `scanRelations`, `scanProperties`, `scanColumns` | 42 | 14 (`meta::pure::lineage::scanRelations::test::*`, `scanColumns::test::testQualifier`) |
| a query handed to plan generation: `executionPlan`, `toSQLString` | 10 | 8 (`meta::pure::executionPlan::tests::*`, `functions::sqlstring::testToSQLStringWithAggregation`) |
| a test-data generator's view query: `TypedTableSwap` | 8 | 5 (`meta::relational::testDataGeneration::tests::*`) |
| a relation over a store accessor, standing in the statement (`TypedJoin`, `TypedFilter`, `distinct`) | 8 | 8 (`mapping::relation::testAutoInferPK*`, `groupBy::datePeriods::testGroupByWithFilterFunction_noDatePath`, `advanced::resultSourcing::relationalResultSourcingOfListExecutionPlan`) |

The meanings that change are equality (59), `toOne` (8) and `in` (1).

In the first three rows the query is handed to a function that analyses it or prints it, and never runs it in place.
The old test rule stamped the query's own code inside that lambda as outside, so the equality inside a query's filter
took Pure's meaning. The query rule keeps a query's code as the store's.

Getting these to 0 needs a rule for "a query handed as code to a function that does not run it". Two candidates:
- stamp inside it, as the old rule did;
- leave it as the store's, as now.

Neither is read off a frame. It is the user's to rule, since no outcome in either corpus moves either way (the rosters
are unchanged). In the fourth row the statement reads a store directly with no `execute`, which is the query rule's own
case.

**The ABSTRACT cases left, all with EFFECTIVE 0:**
- **No frame, now inside.** The test runner: 3,659 statements and 388 assert sides. The corpus: 206 statements and 24
  assert sides on DuckDB. These are statements that read a store themselves. Under lite's and legend-pure's editions
  the stamp means the same in both places.
- **Framed, outside under both rules, with a smaller set of calls stamped.** The corpus: 208 statements and 21 assert
  sides. The test runner: 27. The calls: `size` 166, `at` 26, `instanceOf` 17, `toOne` 16. The spliced node's root is
  above its `TypedFrom` (the splice hands back the reader's chain), and the new rule leaves the whole spliced node
  alone. None of these calls changes meaning there.

**Shape (iii) of the audit** (a computed function-valued let) is still refused by the query rule. No suite hits it: no
test failed by it on either corpus, the test runner's tests or PCT.

## 2. Q4 (c)

**The rule.** A handle is refused by name wherever its answer is read: `ProductStatements.planned` through `answerOf`
and the product's query road, and `PlanMaker.answer`. That is one refusal in one wording. A statement before the
program's last has no answer read, and a handle there plans no step (unchanged).

**The fixture.** `PureTestRunner.deriveSetup` writes the fixture's program as the setup's call followed by a literal
`true`. A literal plans no step (`BodyClass.plansNoStep`), so the setup's Runtime is never an answer.
- A last `[]` was tried first, on `52dd91a8`: it is classed a query (`last-query`) and refused beside an effect. That
  sent the corpus to 252 passes on DuckDB.
- This is the runner choosing its own program as data: the planner is asked nothing.

**Measured:**
- Both corpora: rosters unchanged, pass counts identical to main.
- `TestDoorTest.aProgramEndingOnAHandleIsRefusedOnEveryDoorWhereItsAnswerIsRead` pins the refusal on both doors,
  comparing the two messages for equality.
- `TestDoorTest.aHandleBeforeTheLastStatementPlansNoAnswer` pins that a handle before the last plans no step.
- `ProductStatementsTest.aHandleIsRefusedAsAnAnswerAndPlansNoStepBeforeTheLast` is main's own test, its message check
  strengthened.

**The cost.** One protocol node is built by hand below the parser (the guard's 2 -> 3).

## 3. Q2 and Q3, kept at main's answers on the product road

- **Q2.** The product's query road and its other callers (`copyInto`, `lowerTestDataSeed`) prepare with
  `frameAnswered=false` again. The program road keeps `last`.
  - On main, a test body's last `execute(...)` answers rows: unchanged.
  - A product WRITE program whose last statement is such an `execute` now answers rows where main refused it. That is a
    residue, not measured by any suite.
- **Q3.** The product's query road writes `print`'s no value as one null cell (main). The program road answers no row
  (`ProductStatements.noValueAsNoRow`, what `asATestAnswers` did, now read by road and never by who is asking).
  - A product write program ending on `print` now answers no row where main wrote a null cell. Also a residue, not
    measured.

## 4. What is left for a build

- Q1's 68: the user's rule for a query handed as code to a function that does not run it.
- Q4 (c)'s fixture spelled in the parser, not by hand.
- Q2 and Q3: the user's rulings. Until then the two residues on product write programs above.
- `ownsItsTarget`: as SPIKE.md section 3.
