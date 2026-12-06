# Independent audit: piece 2(b) spike (`claude/spike-piece2b-f4703r`)

Base `88ad08d1`. Final code `c1d43789`. Record `2b98e78f:docs/records/spike-piece2b-2026-12-06/SPIKE.md`.
Method: read both trees (`git archive` into the scratchpad), plus the legend-engine source checkout in the Bazel cache
(used as spec input only). No Bazel, no edits, no commits. Line numbers are at `c1d43789` unless marked "base".

## Headline

- The question `answersAsATest` is deleted from core main code, and so are `testBody`, `ofTestBody` and `asATestAnswers`.
  The planner still makes test-only decisions in three places:
  - `ProgramKinds.ownsItsTarget` and `catalogPreloaded`, which the spike declares.
  - A test-runner-only entry, `PlanMaker.answer`, that answers by rules different from the ones the spike calls "one
    rule on every road".
  - A test-verdict flag in the inliner (`verdictSource`).
- **Q1 changes meaning, and the suites cannot show it.** In this codebase a test-body statement that reads a frame
  always contains a `TypedFrom`. Under the query rule, such a statement is therefore always treated as inside a store
  query. So for legend-engine-edition test bodies, every edition-dependent call around a frame read has moved from
  Pure's meaning to the database's. That shape is common in the corpus. The corpus rosters list only test names, not
  answers or failure reasons, so "no answer moved" is unproven.
- **Q4 (b) breaks invariant 4 on the product door.** A value that exists is answered as "no value". The planner's own
  assert-side entry still refuses the same statement.

## 1. The claims, one by one

| Claim | Verdict | Evidence |
|---|---|---|
| `answersAsATest` deleted, with Q1-Q5 | HOLDS (the deletion itself) | `ProgramKinds.java` keeps only `plan`, `targetOf`, `ownsItsTarget`, `catalogPreloaded` and `plannedAhead`. `TestKinds.java` no longer overrides it. |
| "Each now one rule on every road" | DOES NOT HOLD for Q2 and Q4 | `PlanMaker.answer` (`PlanMaker.java:720-740`) is called only by the test runner (`TestKinds.java:234`, a written assert side that is read). It still passes `frameAnswered=false` (`:724-725`) and still refuses a handle (`:735-739`). Meanwhile `answerOf` (`:771-782`) answers a handle as no value and a last `execute` as rows. So the planner has two answer rules, and one of them only a test reaches. |
| `ProgramKinds` reads in `PlanMaker`: 13 -> 9 | HOLDS | Base lines 435, 438, 450, 455, 463, 468, 474, 483, 490, 567, 674, 686, 707. Spike lines 425, 428, 440, 450, 455, 461, 470, 477, 554. |
| "Is this a test body" matches in `core/src/main`: 41 -> 0 | HOLDS WITH CONDITIONS | My regex (`answersAsATest\|asATest\|testBody\|ofATestBody\|ofTestBody`) gives 54 matches at base and 9 at the spike, not 5. All 9 are comments, and several are now false: `ProductStatements.java:109-112` ("The product's query door plans no Result envelope as an answer, and keeps refusing it"), `PlanMaker.java:767-769` ("elsewhere a handle is refused as an answer"), `ExecuteChainAssembly.java:524-530` (documents the removed `testBody` parameter) and `ProgramState.java:31-32`. **Other names that still mean "test" (listed in section 2):** `ownsItsTarget`, `PlanMaker.answer`, the entry `PlanMaker.program`, and `UserCallInliner.verdictSource`. |
| +60/-178 lines | HOLDS | Main code: 60 added, 178 deleted, 10 files. With tests: +73/-190, 13 files. |
| `OneSeamLedgerTest` unchanged, and it does not see these questions | HOLDS | It is not in the diff. Its hooks are types implemented inside `EDGE_PACKAGES = com.legend.edge., com.legend.compat.` (`OneSeamLedgerTest.java:49`). `TestKinds` is in `com.legend.testplan`. By AGENTS.md's own definition, `ProgramKinds` is a hook (two implementations differ by who is asking) and `ownsItsTarget` is a flag, but neither is counted. |
| `CoreContractLedgerTest` shrinks by 1 and 1 | HOLDS (the pins); the attribution of count 5 is NOT CHECKABLE | 1368 -> 1367 and 254 -> 253, both with dated "SCRATCH ONLY" comments. The count-5 drop matches the deleted query-door assertion in `TestDoorTest` (section 5): the shrink partly measures a test that now checks less. |
| Q1 moved no answer | HOLDS only as "no corpus test changed pass/fail"; as a claim about answers it is DOES NOT HOLD / unproven | Section 3. |
| Q2: product refusal becomes rows | HOLDS, and the change is wider than stated | Section 4. |
| Q3: `\|print('x')` gives no row | HOLDS; it reverses a user ruling | Section 4. |
| Q4 (b): a handle answers no row | HOLDS as built; breaks invariant 4 on the product door | Section 4. |
| Q5: one refusal wording | HOLDS WITH CONDITIONS | An unplanned effect on the test road is now refused by `ProductStatements.planned` (`:356-360`). Its words are "in a query: ... the product's query door plans no effect", which is the misleading wording the M3 audit removed from the test door. A refusal is still raised; nothing is defaulted. |
| `ownsItsTarget` kept, with three behaviours | HOLDS WITH CONDITIONS | Section 6. |
| Suites green, rosters unchanged, PCT 20/20 | NOT CHECKABLE by reading | No roster file is in the diff, which is consistent with the claim. PCT cannot see Q1 at all (section 3), so PCT green is no evidence for Q1. |

## 2. What is left in core main code that still asks "test or product"

These are outside the spike's stated scope, but they matter for "is every test-body question gone":

- `ProgramKinds.ownsItsTarget` (`ProgramKinds.java:41`), read at `PlanMaker.java:425, 440, 455`. It is a "what am I" method, so a flag by AGENTS.md's definition. Declared by the spike.
- `ProgramKinds.catalogPreloaded` (`:61`), read at `PlanMaker.java:428, 450`. Kept by ruling, as connection data.
- `ProgramKinds` itself is a hook with two implementations: `PlanMaker.NO_TEST_KINDS` (`:73`) and `TestKinds`. It is called at 9 sites in `PlanMaker`, none of them at one of the four seams.
- `PlanMaker.program(...)` (`:367-372`) is the test door's own entry (`TestDoor.java:223`). It hard-codes `projectDatabase=false` and `probe=false`. The product entry `PlanMaker.plan` instead runs a probe pass and allows the project database. This is a second road chosen by the entry point.
- `PlanMaker.answer(...)` (`:720`): the test-runner-only answer rule described above (refuses a handle; no frame splice).
- `UserCallInliner.verdictSource` (`:167-190, 1353`). A boolean that only `testplan.AssertVerdicts` sets (`AssertVerdicts.java:1188`, `forVerdictSource`). It changes inlining: literal arms at the root. It is a test-verdict mode inside the core compiler.

## 3. Q1: where the two placement rules differ, read at base `88ad08d1`

**The test rule** (`UserCallInliner.stampAroundFrames` and `stampedTestCode`, base lines 191-221):
- It stamps every call "outside any store query" (`OutsideAStoreQuery.node`).
- It does not stamp inside a `TypedFrom`, a `TypedFrameRef`, a call that hands legend-engine a query, or a value an
  earlier let bound.
- A function value bound by a let is left alone.
- It applies whether or not the statement reads a store.

**The query rule** (`stampedIfStoreFree`, now `:227-258`):
- If the written statement reaches a store, reads a fragment, or `readsAStoreItself(reduced)`, nothing in the
  statement is stamped.
- Otherwise everything is stamped, except that a computed function value is either kept (if it is code alone or
  placed alike) or REFUSED (`:249`).

**Why every frame read now counts as "inside".** A read of a frame is spliced through `ResultEnvelopeSplice.View`:
- For a non-CTE frame, `chain()` is "the from-wrapped typed query chain".
- `spliced()` wraps a CTE reference back in the frame's `TypedFrom` (`ResultEnvelopeSplice.java:89-102`).
- `isAStoreRead` counts `TypedFrom` as a store read (`UserCallInliner.java:204-209`).
- The splice comes from the hook (`:1608`) and is not in `reducedTerms`.

So under the query rule, every test-body statement or assert side that reads an `execute(...)` result, whether
let-bound or inline, is "inside a store query", and none of its calls is stamped. Under the old rule the code around
the frame was stamped. I reached this by reading the code; a debug probe should confirm it.

**Which shapes differ:**
- **(i) An edition-dependent call around a frame read**, in a legend-engine-edition test body or assert side:
  - What used to apply: Pure's function.
  - What applies now: the database's function.
  - The functions involved, from `EngineEditionRows.java:107-112, 274-282` and `EditionRules.puresOwn`:
    - a cast, and `toOne` of a zero-or-one or empty value;
    - a Float's or a DateTime's text;
    - `max`/`min` of two;
    - the in-place comparisons;
    - `substring`, `substr`, `trim`, `indexOf`, `round`, `dateDiff`, `isNumeric`, `splitPart`, `toDecimal` and the parses.
  - Where the data are ordinary, the two meanings agree. They differ at the edges, for example a `toOne` over an
    empty side: Pure raises, the database does not. AGENTS.md lists "a NULL where Pure raises" as never accepted.
  - This also contradicts the engine edition's ruled meaning: outside a store query, legend-engine means Pure (item 14).
    Code a legend-engine test writes around `execute` runs in legend-engine's Pure, not in the store query.
- **(ii) Test lets before an `execute`** (`ExecuteChainAssembly.chain`, base `inlineFrameQuery(qb, letPrefix.size(), ...)`).
  A let that reads an earlier frame and feeds a later query now carries the database's meaning into that query.
- **(iii) A computed function value bound by a let in a test body** (for example `let f = <calls producing a lambda>`)
  that reads no store and holds edition-dependent code. The test rule accepted it. The query rule now refuses it with
  "a function value that is computed ...".

**Do the suites contain these shapes?**
- PCT (legend-pure edition) cannot see Q1: `PureEditionRows.outsideFunctions()` and `calledFunctions()` are empty.
  Lite-edition core and test-runner tests cannot see it either ("in the product it changes nothing").
- Only the relational corpus, which runs in the engine edition (`UpstreamTestBodies.admitted`), can see Q1.
- The corpus does contain shape (i). In the engine test sources, statements that read `$result.values` call
  `->toOne(` 445 times, `->toString(` 245, `->cast(` 126 and `->min(`/`->max(` 92.
- Named tests with shape (i): `meta::relational::tests::functions::pureToSqlQuery::calendarAggregations::test*DateRange`
  (for example `testAnnualizedDateRange`, `testCmeDateRange`, `testMtdDateRange`, `testP12WaDateRange`;
  `testCalendarFunctions.pure:244-260`). Each has
  `let dateRange = [$result.values.rows->map(x|$x.values->cast(@StrictDate))->min()->toOne()->toString(), ...]`,
  which combines a cast, `min`, `toOne` of a zero-or-one value, and a date's text.
  - They pass on DuckDB, where the two meanings agree on these data.
  - They are on the H2 fail roster (`h2-fail-roster.txt`). Rosters carry names only, so a change in why they fail is
    invisible.
- No core, test-runner or compatibility unit test pins the old test rule for code around a frame. The placement tests
  (`EngineTablePlacementTest`, `UpstreamTiesTest.theCorpussOwnCodeKeepsUpstreamsTies`) are queries, or bodies with no
  store read.

**Conclusion.** "No answer moved" means "no corpus test changed pass/fail on its data". The change does re-place real,
common statements. It also gives up Pure's meaning for legend-engine test code around frames, which is the edition's
ruled meaning.

## 4. Q2, Q3, Q4: product answers, reachable through `QueryDoor` and `Execution.run`

All three are reached by `Compiler.query(...).executionPlan(...)` -> `TypedQuery.executionPlan` -> `PlanMaker.plan`
(`TypedQuery.java:293`) and by `Execution.run` (`Execution.java:46-127`). `QueryDoor.refuseTestOnly` refuses only a
**let-bound** `execute` (`QueryDoor.java:48`); an inline one is admitted.

### Q2
`ProductStatements.prepare`'s 7-argument overload now hard-codes `frameAnswered=true` (`ProductStatements.java:95`),
and the 6-argument overload calls it (`:83`). That reaches more than "the product's query road":
- `PlanMaker.plan` (`:125`), as the spike says;
- the product's output and snapshot copy (`PlanMaker.copyInto` `:206`, through `OutputPlan.java:101` and `SnapCopy.java:74`);
- a staged let's rows (`:617`) and a raw-SQL let (`:581`);
- `lowerTestDataSeed` (`:470`), used by `PureV1Routes.java:390` and the test runner;
- `TestKinds`' effect statements (`:553, 576`).

These positions are not "the last statement's answer". Whether any input reaches the splice there is not measured.

Other points:
- No product test pins either the old refusal or the new rows.
- The plan now answers relation rows for an expression typed `Result[1]`.
- This should be a register row (lite answers `Result.values`, and the envelope is dropped). Pure's answer is the
  Result object itself.

### Q3
- What changes: `ProductStatements.constant` (`:328-341`) now writes no cell for any one-valued constant with no value.
- Product answer: `|print('x')` moves from one null cell (`[{"value":null}]`, per S128) to no row.
- Compared with Pure and legend-engine: Pure's `print` returns `Nil[0]` (`Pure.java:2461-2462`, verified). legend-engine
  refuses `print` (`m5-answers.json` line 4) and answers `|[]` as `constant: []` (line 8).
- The evidence file exists at `core/src/test/resources/upstream-api/m5-answers.json`, with that provenance. The spike's
  citation of line 8 is correct.
- **This reverses a ruling.** S128 records R18, kept by R21: the user said "If matches engine too do it", and the row
  notes "it does not". The user ruled against this exact change on the condition legend-engine does not match. It
  still does not, so this needs the user's word.

### Q4 (b)
- What changes: `PlanMaker.java:128-134` (query road) and `:777-782` (program road).
- Product answer: `{|let c = ^TestDatabaseConnection(...); $c;}` moves from a named refusal to a constant of the handle's
  type, multiplicity `[0..1]`, and no row.
- What Pure answers: the connection or runtime object, one value.
- Invariant 4 says not to guess or default where the answer is unknown. AGENTS.md lists "data lost" among the answers
  never accepted. **(b) violates invariant 4 on the product door.** It also declares `[0..1]` for an expression whose
  type says `[1]`.
- The planner's own assert-side entry already does the alternative: refuse where the answer is read
  (`PlanMaker.answer`, `:735-739`).
- On the test door, the answer of a setup is thrown away (`runFixture`), so it is never read. Built as (b), however,
  every product caller reads it.

## 5. Removed parameters, and what their callers now pass

- `testBody` was removed from `ProgramFrames`, `ProgramState`, `FramePlanner.chain` and `ExecuteChainAssembly.chain`.
  `ofTestBody`, `testLets` and `stampAroundFrames` were removed from `UserCallInliner`.
- Callers now get the query rule. In `BodyPlanner.java:212-214` that is chosen explicitly (`inlineBody(single, null, true)`).
- Base's 4-argument `FramePlanner.chain` defaulted `testBody` to **true**. Its callers were `TestKinds` (285, 373, 450)
  and `BodyDriver` (399). Its removal is the Q1 change for frame queries (shape ii).
- **Hidden default:** `frameAnswered` was flipped from false to true for every caller of the short `prepare` overloads
  (section 4, Q2), not only the product query.
- No removed parameter is replaced by a silent fallback, apart from Q4 (b), which is a defaulted answer.

## 6. Re-pinned tests

- `TestDoorTest.printPlansNoStepOnEitherDoor`: re-pinned to the new answer (`cells() == []`). The pin is exact; the
  answer needs the user's ruling (Q3).
- `TestDoorTest.aProgramEndingOnAHandleAnswersNoValueOnEveryDoor`: **loosened.** The query-door half
  (`assertThrows(... executionPlan(...))`) was deleted, not re-pinned to the new answer, so the test titled "on every
  door" now checks one door. Its javadoc still says "the query door refuses a handle".
- `ProductStatementsTest.aHandleIsRefusedAsAnAnswerAndPlansNoStepBeforeTheLast`: re-pinned on the product door to
  `cells() == []`. It does not check the column's type or multiplicity, and its name now says the opposite of what it
  asserts.
- No test pins the new Q2 product answer.

## 7. `ownsItsTarget`: what it decides

At `PlanMaker.java:425-457` it decides three things.

1. **The target.**
   - Test: `Targets.repeatable(database(decided, null), dialect)`. There are no declared test-data loads (TestKinds
     seeds them per statement), and the dialect's repeatable session statements are added where the process makes the
     database (DuckDB's `SET threads TO 1`, `Targets.java:62-73`).
   - Product: `target(...)`, which adds the runtime's declared loads per acquisition, and the project's database with
     a ONCE load of its Data rows when `projectDatabase` is set (`:1339-1372`).
2. **The catalog target and its registration.**
   - Test: `SystemCatalog.target(ctx, runsOn, catalogPreloaded)`, registered by seed steps or by the preload.
   - Product: `SystemCatalog.forQuery`, registered by an acquisition load (`:450-458`).
3. **Which catalog reads a pass admits.**
   - Test: `CatalogReads.ANY`.
   - Product: `PROBE`, `RUNTIME` or `CATALOG`, with "beside another source" refused (`:440-442`; `ProgramState.java:161-182`).

So the spike's three (test-data loading, threads, catalog routing) are the right three, with two notes:
- The repeatable target and its per-statement seeding are one decision.
- The project database is not decided by `ownsItsTarget`. It is hard-coded off by the test entry `PlanMaker.program`.

There is one more interplay: with `ownsItsTarget` false, the test door's per-statement routing (`targetOf`) would trip
the `RUNTIME` pass's `IllegalStateException` (`ProgramState.java:166-170`). The routing and the flag must go together.
Only `PlanMaker` reads `ownsItsTarget`, and only `TestKinds` overrides it.

## Product answers that move, worded for the user to rule

1. **A product query whose last statement is `execute(<query>, mapping, runtime, extensions)` over a relation-rooted
   query** was refused, and now answers that query's rows.
   - The rows stand in for the Result object Pure returns; its activities are dropped.
   - The same rule now also applies where an output or snapshot copy, a seed, a staged let or a raw-SQL let is prepared.
   - It does not apply to a test's written assert side, which still sees the Result envelope.
   - Keep this as a register row?
2. **`|print('x')` (and `println`) as a product query** answered one row with an empty cell (`[{"value":null}]`), and
   now answers no row (`[]`).
   - That is Pure's `Nil[0]`.
   - legend-engine refuses `print`, so this does not match legend-engine. You ruled on 2026-11-01 (R21) to make this
     change only if legend-engine matched.
   - Amend S128?
3. **A product query that ends on a connection or runtime** was refused by name ("an orchestration handle ... has no
   value a plan can answer"), and now answers an empty column of the handle's type.
   - Pure's answer is the object itself.
   - The empty answer substitutes "no value" for a value that exists, which is the defaulting invariant 4 forbids.
   - Choices:
     - (b) as built;
     - (c) refuse where the answer is read or written, as the planner already does for a test's assert side, with a
       setup's discarded answer planned as no answer;
     - (a) refuse everywhere, which the corpus showed breaks 283 setups.
4. **Not a product answer, but a meaning change to rule on:** legend-engine test bodies' code around an `execute(...)`
   result (`toOne`, a cast, `min`/`max` of two, a Float's or a date's text, `substring` and the rest) now takes the
   database's meaning instead of Pure's. Accept, or keep the "frame boundary" rule the spike names but did not build?

## What must be measured before a build

1. **Q1, re-placed calls.**
   - Over both corpora, print `OutsideAStoreQuery.node`'s rewrites per statement on base and spike, and diff them.
   - Run every `calendarAggregations::test*DateRange` test and any other re-placed statement with failure messages
     captured on both commits (the H2 fail roster hides reason changes).
   - Add engine-edition unit tests for shapes (i)-(iii): `toOne` over an empty frame read, `min`/`max` of two across
     types, a computed function-valued let.
2. **Q2.**
   - A product test pinning `|execute(...)` as rows, and its type against `TypedQuery.resultType`.
   - Whether `copyInto`/`OutputPlan`/`SnapCopy`, staged rows and `lowerTestDataSeed` can reach the splice.
   - A decision on making `PlanMaker.answer` follow the same rule.
3. **Q3.** The JSON, CSV and Arrow writers' and pure/v1's output for an empty one-valued constant, and the S128
   amendment row.
4. **Q4.** The user's ruling. If (c), a spike measuring the corpus's setups.
5. **The guard.** `OneSeamLedgerTest` cannot see `ProgramKinds`, `PlanMaker.program`/`answer` or `verdictSource`.
   A guard counting the planner's questions of a program (and these test-only entries) is needed, or the program's
   number reads unchanged whatever is deleted.
6. **Housekeeping:**
   - stale javadocs: `ProductStatements.java:109-112`, `PlanMaker.java:767-769`, `ExecuteChainAssembly.java:524-530`,
     `ProgramState.java:31-32`;
   - the misnamed `ProductStatementsTest` method;
   - restore the query-door half of the `TestDoorTest` handle test as a pin of whatever is ruled.
7. **Q6**, as the spike lists: split the referee's seed copy out, decide the seeding cadence, measure `threads=1` off,
   and do per-statement catalog routing for every program, each against the corpus.
