# Spike: piece 2(b), test and product planned one way (2026-12-06)

Branch `claude/spike-piece2b-f4703r` (scratch; nothing pushed elsewhere, no PR), final code commit `c1d43789`. Base `origin/main` at `88ad08d1`
(PR #152). The goal is section 6 of `docs/records/edition-homework/one-edition-CLOSE-OUT-PLAN-2026-12-04.md`,
"Piece 2 (b), what it IS"; the inputs are section 4 of the census (`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`
on `claude/census-test-product-f4703r`) and items 3.1 and 3.2 of the comprehensive list.

**Verdict: PARTIAL PASS, stated exactly.** The question that changes answers, `ProgramKinds.answersAsATest`, is
DELETED with all five things it decided, each now one rule on every road, and the upstream suites move nothing. The
target question, `ownsItsTarget`, is NOT deleted: not built, because one rule there is a design decision about when
test data is loaded, and the spike did not make it (section 3). `catalogPreloaded` stays by the user's ruling. The
extension point (`plan`, `targetOf`, `plannedAhead`) is unchanged.

## The table

| # | Question (census §4.1 line on `main`) | What each road did | The one rule chosen | Deleted | Answers moved | Tests |
|---|---|---|---|---|---|---|
| Q1 | `answersAsATest` into `ProgramFrames.testBody` (455) and its 7 downstream sites | test: the body's own code around its frames placed outside any store query (`UserCallInliner.stampAroundFrames`); product: the query rule (`stampedIfStoreFree`) | the query rule on every road, test bodies and asserts' sides included | yes | none measured | core, test runner, PCT DuckDB and channel B, both corpora: no move |
| Q2 | `last && answersAsATest` (674): a last `execute(...)` of a relation-rooted query | test: answers its frame's rows; product: refused (no Result envelope as an answer) | answers its frame's rows on every road | yes | product: a refusal becomes rows (no product test pinned it) | no move in any suite |
| Q3 | `answerOf(..., answersAsATest)` (686, 791): a value with no value (`print`, `println`, an effect's no value) | test: no row (Pure's `[]`); product: one row, a null cell (register S128, R18) | no row on every road | yes | **product: `|print('x')` answers no row** (S128 to amend) | `TestDoorTest.printPlansNoStepOnEitherDoor` re-pinned |
| Q4 | `answerOf(..., answersAsATest)` (793-796): a program ending on an orchestration handle | test: no value; product: refused by name | candidate (a), refused everywhere: **FAILED** the corpus; candidate (b), no value everywhere: chosen | yes (b) | **product: a query ending on a connection or runtime answers no row instead of a refusal** | `TestDoorTest`, `ProductStatementsTest` re-pinned |
| Q5 | `unplannedOnTheTestDoor` (707, 799) | test: an unplanned effect refused in the test door's words; product: in the query road's words | the product road's refusal on every road | yes | wording only; no suite pinned the test door's words | no move |
| Q6 | `ownsItsTarget` (435, 438 by way of the catalog, 450, 468) | test: its own repeatable target, no declared loads, its runtime's data seeded per statement and again after a write, any statement may read the catalog, the catalog registered by a seed step; product: the runtime's target with its declared data loaded per acquisition, the catalog by a probe pass and an acquisition load | not chosen (section 3) | **no** | not measured | -- |
| Q7 | `catalogPreloaded` (438, 463) | connection data, set by the corpus's harness alone | stays as ruled (close-out plan §6, row 2); only a product caller is open | no, by ruling | -- | -- |
| Q8 | `plan`, `targetOf`, `plannedAhead` (470, 477, 554, 461) | the test library's extension point | unchanged (census: "by design"); `targetOf`'s per-statement routing could be the planner's own rule for every program (section 4) | no | -- | -- |

The numbers: `ProgramKinds` reads in `PlanMaker`, **13 -> 9** (the 9 left are Q6, Q7 and Q8). Code that asked "is this
a test body?" (`answersAsATest`, `asATest`, `testBody`, `ofATestBody`, `ofTestBody`) in `core/src/main`: **41 -> 0**
(5 matches left, all in comments saying what was deleted). Main code: **60 lines added, 178 deleted** over 10 files.
`OneSeamLedgerTest`: unchanged, passing before and after -- but **it does not see these questions** (its census is the
types the edge, compatibility or the harness implement; `ProgramKinds` is the test runner's, and its boolean "what am
I" methods never entered the number). `CoreContractLedgerTest`: count 9, **1368 -> 1367** (`asATestAnswers` gone), its
pin moved down on the scratch branch only.

## 1. The five things `answersAsATest` decided

### Q1, where a test body's own code runs (`ProgramFrames.testBody`)

*Each road, and why.* A test body's statements were inlined by `UserCallInliner.ofTestBody(..., true)`: every call in
the reduced statement was stamped "outside any store query" (`compiler.spec.edition.OutsideAStoreQuery`, which maps an
edition's "as the database" functions to Pure's own) except the subtrees under a `from`, a frame's CTE reference, or a
call that hands legend-engine a query (`stampAroundFrames`). The same mode reached the frame's let prefix
(`ExecuteChainAssembly.chain`, `inlineFrameQuery(qb, letPrefix.size(), ...)`) and an assert's side
(`BodyPlanner.inlinedSide`, always `true`). The reason (the edition program's step 3, 2026-11-26; the L3 audit's SF1,
2026-12-03): legend-engine's test bodies run in Pure's interpreter, so their code means Pure. A product program's and
query's statements were placed by the query rule: a statement that reads no store, itself or through a fragment, is
outside; one that reads a store is the store query's (`stampedIfStoreFree`).

*What Pure means.* Code outside a store query is Pure's; a store query's code is the database's. Both rules are
readings of that; they differ only where a statement holds a store query (a `from`, a frame's spliced chain) AND code
around it: the test rule placed the code around it outside, the query rule places the whole statement inside. For
lite's own edition the stamp changes nothing (lite's functions mean the same in both places); it matters for
legend-engine's edition.

*The rule.* The query rule everywhere: it is worked out from the statement's shape, holds for every program, and
needs nobody to say who wrote the program. `UserCallInliner` loses its test mode (`ofTestBody`, `stampAroundFrames`,
`stampedTestCode`, the `testLets` count); `ProgramFrames`, `FramePlanner.chain`, `ExecuteChainAssembly.chain` and
`ProgramState` lose the `testBody` parameter.

*Measured.* Nothing moved: core, the test runner's 33 test targets, PCT (DuckDB, channel B) and both corpora (rosters
unchanged). **Not measured:** how many statements the change actually re-placed. A zero move may mean the cases
where the rules differ (an engine-edition function written around a frame's rows in a test body) are rare in the
suites, not that they cannot differ. If the orchestrator wants the stronger claim, the next step is a count of
re-placed calls over the corpus (print the stamped calls on both commits and diff).

*A better rule, not built.* The test rule's insight is that an `execute(...)`'s rows are a VALUE: code that reads
them is the reader's, in Pure. That holds for a product query reading an inline `execute(...)` too (D15). A "frame
boundary" refinement of the query rule -- a spliced frame's chain is not a store read of the statement that reads it
-- would keep that insight on every road. Since nothing moved either way, the simpler rule is the one built.

### Q2, a last `execute(...)` of a relation-rooted query

*Each road.* The test road answered the frame's rows (M5, `ExecuteFrameTest.executeInResultPosition`); the product
door refused it ("plans no Result envelope as an answer", `ProductStatements.prepare`'s javadoc). *Pure:* `execute`
returns a `Result` whose `values` are the rows; the rows are the one typed answer lite can give. *Rule:* the rows on
every road -- `frameAnswered` is `last` in the program road and `true` for the product's query road
(`ProductStatements.prepare(..., frames, style)`). *Moved:* a product refusal becomes an answer; no product test
pinned the refusal, and no suite moved.

### Q3, a value with no value

*Each road.* `print` and `println` plan no statement on both doors (S128). The test road answered their value, and an
effect's no value, as no row (`asATestAnswers`); the product wrote one row holding a null cell (R18, kept by R21 on
2026-11-01, "If matches engine too do it" -- legend-engine has no `print`). *Pure:* `print` returns `Nil[0]`
(`Pure.java:2461-2463`, verified against legend-pure), i.e. `[]`; legend-engine answers `|[]` with `constant: []`
(`core/src/test/resources/upstream-api/m5-answers.json`, line 8). *Rule:* no row on every road, written once in
`ProductStatements.constant` (a one-valued constant with no value has no cell); `asATestAnswers` deleted.
*Moved:* **the product's `|print('x')` answers no row** (`TestDoorTest.printPlansNoStepOnEitherDoor`); S128's product
half is amended by this, for the user's ruling.

### Q4, a program ending on an orchestration handle (a connection, a runtime)

*Each road.* Test: no value ("a setup that returns its runtime"; the walk's M5 answer). Product: refused by name, "an
orchestration handle answered by a query: it has no value a plan can answer". *Pure:* the value is the runtime or
connection instance itself; lite has no typed row for one, so neither road gives Pure's answer.

*Candidate (a), refused on every road: FAILED.* Measured on both corpora: every package whose `setup()` ends on its
Runtime is refused, so its tests fail at setup -- DuckDB fail roster 276 -> 559 (283 new, every one "setup failed:
... a meta::core::runtime::Runtime (an orchestration handle) answered by a query"), H2 +261, and 250 (DuckDB) and 231
(H2) tests leaving the unordered register for the same reason. Every other failure was already on the committed
rosters (checked line by line).

*Candidate (b), no value on every road: chosen, passes.* Both corpora with the rosters unchanged; core and the test
runner green with two tests re-pinned. *Moved:* a product query ending on a connection (`{|let c = ...; $c;}`) answers
no row where it was refused (`ProductStatementsTest.aHandleIsRefusedAsAnAnswerAndPlansNoStepBeforeTheLast`).

*Why (b) is not clearly right, for the orchestrator.* (b) gives a product caller an empty answer where Pure's answer
is an object: that is close to the defaulting invariant 4 forbids. The honest rule is "a handle has no value a plan
can WRITE": refused where the answer is read, nothing where it is not (a fixture's answer is discarded:
`TestExecution.runFixture` passes no output). Built without a question, that needs either a plan node that raises
only when its answer is written (a run-time refusal in place of a planning one) or the caller saying "no answer
wanted" (data from the caller, not a question of the program -- but the user's note says a boolean passed as data is
not convergence). **This sub-question is the one for the user**: (b) as built, or the refusal moved to where the
answer is written.

### Q5, an effect no kind planned

The test door refused it in its own words (`unplannedOnTheTestDoor`); the product road refuses the same statement in
the query road's words. One wording: the product road's. `unplannedOnTheTestDoor` deleted. No suite pinned the
test door's wording.

## 2. The suites

| Suite | `main` (`88ad08d1`) | build A1 (Q4 = (a)) | build A2 (Q4 = (b), final) |
|---|---|---|---|
| `//core:core_tests` (18 targets) | (green on CI) | green | green |
| test runner (33 targets) | (green on CI) | 3 targets red: `TestDoorTest`'s two pins | green after re-pinning |
| `//core:guardrails`, `//test-runner:guardrails` | | green | green |
| `//compatibility/test-runner:guardrails` | | red: `CoreContractLedgerTest` count 9, 1368 -> 1367, a shrink | red again: count 5's doors 254 -> 253, a shrink (the re-pinned test reaches one test-only unit fewer); both pins moved down, scratch only; green on the final commit (`c1d43789`) |
| `//pct:pct_duckdb` (5), `//pct:pct_channel_b` (15) | | 20/20 | 20/20 (re-run on the final commit) |
| `//spec:corpus_duckdb` | pass=2207 fail=276 unwitnessed=75 of 2613 | 283 setups refused | rosters unchanged; pass=2207 fail=276 unwitnessed=75 of 2613 |
| `//spec:corpus_h2` | pass=2079 fail=410 unwitnessed=75 of 2613 | 261 setups refused | rosters unchanged; pass=2079 fail=410 unwitnessed=75 of 2613 |

Corpus timings, the host pass's own line (`[corpus2] ... in Ns`), one run each on a 4-core container (one sample each; the run-to-run spread was not measured, so H2's 4 seconds is not a finding). The pass counts on `main` and on the spike are identical test by test (the rosters are unchanged):

| | `main` | spike (A2) |
|---|---|---|
| DuckDB | 102s | 102s |
| H2 | 71s | 67s |

## 3. Why `ownsItsTarget` is not deleted, and what a build needs

It decides three things at once, and each needs its own rule:

1. **When the runtime's declared test data is loaded.** Test: before each statement that reads it, again after any
   write (`TestKinds.seed`, `established.clear()` at `TestKinds.java:323`, "the walk's markWriting"), as a
   `BEFORE_STEP` load. Product: once per acquisition, a load on the target (`PlanMaker.target`,
   `LoadPlanner.targetLoads`). legend-engine's test connection re-runs its setup each time a connection is acquired,
   i.e. per `execute`, which the test road's rule approximates. One rule means picking one cadence for every program;
   the test road's is the candidate, and it moves `TestKinds.seed` (with `Seeds`, `CsvSeed` and the referee's copy,
   `RefereeCopy`) into the planner -- the referee's copy is QA machinery and must not come with it (piece 3's ruling),
   so the build needs it split off first.
2. **Whether the session is repeatable** (`Targets.repeatable`: DuckDB's `SET threads TO 1` where the platform makes
   the database). Test: always; product: never. Since PR #152 (ruling 5) a read by place of unordered rows is refused
   in lite and order-free at the doors, so the test road may no longer need it for its answers; not measured.
3. **The catalog: which statements may read it and how it is registered.** Test: `CatalogReads.ANY`, a registration
   seed step, per-statement routing (`targetOf`); product: a probe pass deciding the program's target, a program
   reading both the catalog and another source refused, the registration an acquisition load. One rule (the probe and
   per-statement routing for every program) changes a product refusal into a plan.

None of the three needs a question of the program to decide; each needs a decision about which behaviour is right,
then a build that moves test-runner code into the planner. Not built, not measured.

## 4. The extension point

`plan` (the test library's kinds) is the piece-2 design's open item: "a test body planned as a product program" means
its kinds (asserts, seeds, effects, let-bound frames) are planned by the planner, not handed out per statement.
`targetOf` is the routing half of section 3, point 3. `plannedAhead` exists only so the catalog's registration is placed
before an assert's step that reads it; it goes with point 3.

## 5. What a build would need

1. Land Q1-Q5 as built here, with the user's rulings on Q3 (S128's product half: no row for `print`) and Q4 ((b), or
   the refusal moved to where the answer is written), and the register rows for both.
2. Before Q6: split the referee's seed copy out of `TestKinds.seed` (piece 3's item 4.2), then decide the seeding
   cadence for every program (point 1), measure `threads=1` off for tests (point 2), and the per-statement catalog
   routing for every program (point 3). Each a spike of its own with the corpus as its measure.
3. Teach `OneSeamLedgerTest` (or a guard beside it) to count the planner's questions of a program: today it cannot
   see `ProgramKinds`, so the program's own success number would read unchanged whatever is deleted here.
