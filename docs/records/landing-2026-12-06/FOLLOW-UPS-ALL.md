# Every follow-up from step 1, 2A and 2B, in one ranked list (2026-12-06)

**S482 MUST be fixed: the next build after the product fixes PR (the user, 2026-12-06: "Okay but we do have to actually fix it later or backwards compatible projects will break").** Model code (qualified properties, constraints, milestoning filters, `tdsContains`) is typed when the resolver fetches it (`ClassSources.compiled`), after the type-checker, so it never gets the door's edition: at legend-engine's door its `toOne()` raises where legend-engine answers NULL. The fix, option 1: the model carries the edition it was admitted in, and its bodies are typed in it wherever they are fetched (the edition design's "a property of the code"). Done means: a test at legend-engine's door pins legend-engine's answer for a `toOne()` of nothing in a qualified property and in a constraint, S482 is deleted from the register, and no corpus verdict moves.

**The product fixes PR #154 is PARKED (the user, 2026-12-06: "should we park the whole thing? And focus on our 2 big structural goals?"; parked by the time-box the orchestrator set that hour: one last round, parked if anything else moved).** The branch `claude/product-fixes-f4703r` (head 09d5ae1c, a draft PR) is kept as it is, and so are its scratch branches: `claude/product-fixes-revert-c-f4703r` (4efa1a94's row-lane arm reverted, WIP) and `claude/product-fixes-delta-scratch-f4703r`. Why it was parked:
- 4efa1a94 (a user's `toOne()` over a `[0..1]` column raises) moved five corpus tests on DuckDB and H2 at legend-engine's door: `isolationTest`, the two `testConstraintUsageOfThisMilestoningContext2`, `testQualifierWithFilterWithDataTypeResult` and `testQualifierFunctionConsistencyWithDataTypeProperty`. Four of them hold their `toOne()` in model code, which is S482. The rounds ran the `_verdict` targets, never the roster suites, so the record's "no corpus verdict moved" was wrong.
- Reverting that arm brought out a difference from `main` that A2's one-form work (5abadf1d, 28563c2e) made: `filter(o|!($o.qty->toOne() > 0))` answers `[]`, where `main` answers `[[2]]` and Pure raises.

What it holds, for whoever picks it up after S482:
- A1, the dated embedded property: 6 wrong answers on `main`.
- A2, an ordering on an empty side under a NOT.
- The Postgres narrowed star.
- `toOne()`'s checks: path, written list, `[0..1]` column.
- The lean map, with F1 and F2 fixed and B1 in 4cc89e07.
- The timeseries library and DataCube reading an empty value with Pure's `map`.

Its records are in `docs/records/product-fixes-2026-12-05/`: `audit-FINAL.md`, `audit-DELTA.md` and `RULINGS-PR.md`.

**SQLite parked (the user, 2026-12-06: "Ignore SQLite completely in this work don't do any more work on SQLite for now at all").** No work on any SQLite row (5e's SQLite half, 5c3, the SQLite channel B lane, spike 7's SQLite part, the ISO CHECK follow-ups) until the user lifts it. Also the user, the same message: "a lot less audits please and a lot less checking in"; the focus is the macro themes' structure and mechanisms.

The user asked for this list on 2026-12-06: "Do we have a full consolidated list of all follow-ups from 1,2a,2b across everything ranked? Do we have a plan for every important follow up". The orchestrator keeps it. It gathers:
- `FOLLOW-UPS-STEP1.md`, `FOLLOW-UPS-2A.md` and `FOLLOW-UPS-2B.md` in this folder;
- 2A's BUILD.md follow-ups 1-19 (`docs/records/build-piece2a-2026-12-05/BUILD.md` on main);
- 2B's final audit (`docs/records/build-setup-sql-2026-12-05/audit-FINAL.md`).

Each item carries its source in brackets. Those files keep the detail. This page is the order of work.

An item leaves only by being done or by the user's word. Nothing here starts before the landing queue is through (the freeze of 2026-12-06), except what is marked "in the queue".

**The ranking:**
- **Tier 1:** can give a wrong answer or a wrong verdict silently.
- **Tier 2:** loud but real: an error or a refusal where an answer is owed, a red or unpinned lane, a gap in a written rule.
- **Tier 3:** over-refusals no test hits, SQL size, tidying, records.

**Plan:**
- **YES:** a written plan exists (where it is named).
- **NO:** named only, not yet planned. The orchestrator is drafting plans for every tier 1 and tier 2 item marked NO; they are written into this page as they come in.

## Part 1: the big themes, and where each stands (added 2026-12-06)

The user, the same day: "These are all weirdly micro follow ups, what happened to the larger thematic follow ups especially from step 1?"

The first version of this page was built only from the three per-PR follow-up files, which hold each PR's leftovers. The themes were not lost. Each lives in its own record, listed below. They were never gathered into one list, and some are in no queue.

### A. Step 1's themes (`SPIKE.md` "What it would take", rounds 2 and 3, `RULINGS.md` 1-18)

| Theme | State |
|---|---|
| T1: the referee compares types honestly (123 movers, all harness artifacts) | ON MAIN (step 1, part 1). Left: the metamodel identity (#1 below) and the graph type check (#35). |
| T2: order where the query defines one | ON MAIN: part 5 (the sorted chain is strict) and 2A (ruling 5, the order rule). Left: the spike's own ask, counting the door's `assertSameElements` rewrites on channel B. It was in no list until now. |
| T3: the 75 unwitnessed tests | Counted apart: ON MAIN (part 4). Witnessing them: rule 3 (ruling 9, "a test that writes before it reads gets a database of its own"), built, IN THE LANDING QUEUE. |
| T4: accepted failures pinned whole (50 corpus, 21 channel A, 4 channel B drifted) | ON MAIN on the lanes run. Left: 9 lanes on `NotPinnedYet` (#12). |
| T5: the answer bridge loses nothing | The trim (23, S118) is the date-precision branch (rulings 12-14, 18), IN THE LANDING QUEUE. The nulls (28, harness artifacts) and a PCT case with a Decimal column were in no list until now. |
| M1: a String property over a column of another kind | ON MAIN (part 2; S484; the join path closed by the fold). |
| M4: legend-engine's 7 departures | ON MAIN as register rows (ruling 2). |
| Ruling 6: a runtime error raised in its turn | The let-order branch, IN THE LANDING QUEUE (last). |
| Corpus theme N: 6 different answers | The product-fixes branch: all 6 found to be legend-engine's departures, plus 4 wrong answers of the same family fixed (already wrong on main). IN THE LANDING QUEUE, waiting on the user's decisions. |

### B. PCT on DuckDB, the user's finish line (`docs/records/pct-duckdb-2026-12-05/GOAL.md`, `BASELINE.md`)

- **Measured:** timings, every non-pass classified, the harness deviations, lean SQL. Lean SQL on DuckDB is ON MAIN (PR #150).
- **NOT STARTED and in no queue:** the goal's step 2, "fix OTHER and remove the deviations".
  - Channel A has 17 OTHER, all made by channel A's own route. 8 are instance identity; channel B passes all 17.
  - There are 49 harness deviation sites (45 active) against 9 seam sites.
  - The goal's step 3, every database by the same finish line, is not started either.

### C. The relational corpus on DuckDB (`docs/records/corpus-2026-12-05/` on `claude/corpus-duckdb-f4703r`)

- **THEMES.md:** 277 non-passes in 14 themes.
  - The product's own are 63 tests: H, functions lite lacks (15); I, mapping and store gaps (14); K, bodies the test runner does not plan (11); L, the type-checker refuses legend-engine's code (10); M, `match()` over extension arms (7); N, a different answer (6, in the queue as above).
  - **H, I, K, L and M (57 tests) are in no queue.**
  - The harness's themes B (37) and D (24) belong with piece 3 (b), the referee.
- **DEVIATIONS.md:** "the five most likely to hide a product defect". In no queue.
- **SEEDS.md:** seeding once would save about 22-27 seconds a run. In no queue.

### D. The one-edition program (`one-edition-CLOSE-OUT-PLAN-2026-12-04.md` section 6, `one-edition-COMPREHENSIVE-LIST-2026-12-04.md`)

- **Piece 2, a test body planned as a product program.** 2A is ON MAIN. Left:
  - the planner's "is this a test?" questions (items 3.1, 3.2);
  - the preload as a product feature;
  - branches, `assertError`, the database judge, `execute` and refereed rows as product features.
- **Piece 3.**
  - (a) H2 text through the product's dialects is 2B, landing now.
  - `PlanStyle` deleted whole is #21.
  - (b) the referee's leaks out of the product and the test runner (items 4.1-4.3) is not started.
- **Piece 4, the WebAssembly edge,** and **piece 5, the guard:** parked.
- **Piece 6, the list of record:** about sixty items in seven themes, to be walked with the user theme by theme.
  - E, the edition confined to the type-checker (37 core sites);
  - L, the library per edition;
  - F, flags and side channels;
  - Q, one equality;
  - X, the edge's own debt;
  - T, tests and documents;
  - D, database-specific.

### D2. Lets (added 2026-12-06, the user asked about "the let stuff")

- **The let-order fix:** `claude/fix-let-order-f4703r`, IN THE LANDING QUEUE (last). A let that reads the database, read after a database effect, answered with the effect in it (`let before = count(); insert; assertEquals(1, $before)` answered 2; Pure answers 1). Built and audited, the audit's text fixes done. It brings S129's amendment to the user with its PR, and carries 7 follow-ups of its own (`docs/records/let-order-2026-12-06/audit.md`).
- **A `${name}` in a JSON connection's URL** (FOR-THE-USER.md A5, 2026-12-04). Lite sent it as written, a silent wrong answer (`${who} Smith`). The fix was part of build 2, which was parked, so it is not built. Not re-measured on today's main.
- **A frame read more than once** (piece 2A's fourth audit). Counting pastes per side computes a frame two or three times inside the database judge's one statement. The right unit, the statement the database runs, was not measured.

### D3. Exec holding a whole answer in Java memory (added 2026-12-06, the user: "I hope that does not mean holding results in memory?")

- **The let-order fix does not hold anything in Java.** A held let's value is computed by the database into a temporary table at the let's turn (`CREATE TEMPORARY TABLE legend_stage_<let>_value<i> AS ...`) and read back as a scalar subquery.
- **But main does hold rows in Java in one place.** A plan of several steps holds its answer's rows in a list (`PlanRunner.Held`) until every step has run and committed, then streams them (`ProgramRunner.sequence` and `run`, the `streamHeld` calls; also `OpenProgram.read`).
  - A one-statement product query streams directly (`PlanRunner.stream`'s `TdsResult` arm).
  - A product plan with setup steps or writes before its answer (a `Sequence`) holds its whole answer first.
  - Not measured: which product queries plan as a `Sequence`, and how large their answers get.
  - The question: stream inside the transaction and commit after, or hold only when the plan writes durably. NO plan yet.

### D4. The test-vs-product census (added 2026-12-06; `docs/records/test-vs-product-census-2026-12-06/CENSUS.md` on `claude/census-test-product-f4703r`)

- The user asked for it on 2026-12-06: "all the test stuff that still doesn't match between test and product".
- It counts every place a test's answer is computed, compared or decided apart from the product's: 7 categories, about 450 sites, each with file:line.
- It proposes 8 steps in order:
  1. register rows and stale pins;
  2. both judges by default for lite's own tests (`ExecuteOptions.NONE` defaults to the host judge alone);
  3. refusals in place of the defaulting fallbacks;
  4. piece 2(b);
  5. the judge's road onto the product's;
  6. the referee;
  7. PCT channel A's route;
  8. one equality.
- New findings: `assertError`'s fall back to the host inside a database-judged plan (`DatabaseAsserts:350`); the host judge's `zip` in Java (`HostJudgments.pairedOf`); the referee's 2-ULP float tolerance with no register row.
- From its check of PR #153: on no product path does a connection's setup SQL reach a database other than the one the connection declares, so 2B's split is one of mechanism, not of answers. Two follow-ups:
  - `Execution.run` with a given session does not check that the session's database matches the target's. Refuse by name, as `plan-runner.ts:994` does. Size S.
  - A connection declared as one database with H2-written setup text is sent as written. This is consistent with D2; its reach in models is not measured.

### E. Older lists still open

- **Lean SQL on every database:** `docs/records/database-recheck-2026-11-26/START_HERE.md`, fourteen fixes ranked, including H2's lists (D7).
- **Step 8's burndown:** `docs/records/edition-homework/step8/BURNDOWN.md`.

## Part 2: the smaller follow-ups of step 1, 2A and 2B

## Tier 1: can give a wrong answer or verdict silently (5)

| # | What | Source | Plan |
|---|---|---|---|
| 1 | **Metamodel objects are compared without their owner** (pre-existing on main). Two set implementations with one id in unrelated mappings, or two tables of one name in two schemas, compare equal; Pure says they differ. | step 1 #3, #15 | YES: the graph plan's class fix together with the documents' owner, one PR, with its register row. The narrow fix is saved (`followups/system-documents-81b80ea3.md` in the orchestrator's scratchpad). |
| 2 | **legend-engine's edition on MariaDB and MySQL:** an assert's comparison moved into the store's filter uses the database's case-insensitive collation, so `'a'` against `'A'` passes. | 2A #17 | NO |
| 3 | **Order-dependent reads other than by place**, such as `joinStrings` or `makeString` over unsorted rows. They are neither refused nor made order-free, so the verdict follows the database's order. `ScanOrder` steadied it until 2A deleted it. No test moved. | 2A #7 | NO |
| 4 | **Holes in the order rule.** Each lets a read by place pass on whatever order the database gives; none is measured in the corpus. | 2A #8, #9, #10, #12, #14, #19, #4 | NO (one plan: one walk for the refusal and the rewrite) |
| | - the refusal and the door's rewrite share a predicate, not one walk; | | |
| | - a let inside a lambda is not followed; | | |
| | - a navigation from a picked object is left to the judge's road; | | |
| | - `assertedOne` misses a re-binding or an effect between the size assert and the read; | | |
| | - a helper with no arguments reads as ordered; | | |
| | - `readsActivities` matches the property by name. | | |
| 5 | **The product's temporary table on H2** is written `Create Temporary Table`, which H2 makes GLOBAL, so it is visible to other sessions. That can be a wrong answer under concurrency. Predates 2B. | 2B §3 | NO |

| 5b | **SQLite: a cast of a non-ISO text to a date is silently NULL.** `DATE '2015-8-15'` or `CAST('2015-8-15' AS DATE)` in raw setup text is read into a cast to DATE. SQLite's cast arm writes it `date('2015-8-15')`, which is NULL, and the GLOB CHECK admits NULL. The same holds for any product cast of a non-ISO text to DATE on SQLite. A bare string cell is refused loudly by the CHECK. Found by 2B's worker, 2026-12-06. No SQLite corpus lane. | 2B fix-batch audit | NO |
| 5c | **The database judge (the product's own answer) is wrong on 5 pinned bodies, and lite's H2 dialect writes invalid SQL on 2.** Found by both judges running in isolation (3,765 pairs on DuckDB, H2 and SQLite; the test-vs-product spike's round 2, commit f2508902 on `claude/spike-test-product-f4703r`). All pinned in `AssertBarTest`, by the class name only: SQLite, three date-time bodies (:665, :667, :669; a date-time against `[day, date-time]->max()` and `->at(1)`); SQLite and H2, `pair(1, 1.50D)` against `pair(1, 1.5D)` (:1028); H2, `list([1,2])` and its `[2,1]` twin (:1249, :1251), where the HOST judge fails: its batched statement (`HostSideBatch.java:218`) writes `CAST(NULL AS BIGINT[*][])`, which H2 refuses (where the `[*]` is spelled is not traced; audit of round 2). | test-vs-product round 2 | NO |
| 5c2 | **Lite's H2 dialect: the host batch's padding and DuckDB's map functions.** (1) The H2 list case at AssertBarTest :1249, :1251 is `HostSideBatch.java:217-218` padding with `Cast(NullLit, SqlType.Array(BIGINT))`, which H2's dialect writes `CAST(NULL AS BIGINT[])` (no `arrayTypeName` override; H2 2.x wants `BIGINT ARRAY`). The fix is NOT the override: H2's dialect carries a list as JSON (`H2.java:1356-1362`), and with `BIGINT ARRAY` the statement answers `[[1,2]]` for `[1,2]`, a wrong value. Pad with a bare NULL, as the product's own padding does (`SideEqualities.java:1289-1297`), checked against the H2 2.5.252 jar by the round-3 audit. (2) H2's dialect also writes DuckDB's map functions (`map_from_entries`, `H2.java:764-769`), which H2 lacks: refuse them by name until written. Whether a product query reaches an array cast on H2 is unmeasured (every path the audit traced is refused earlier by name). | test-vs-product round 3 and its audit | NO |
| 5c3 | **SQLite: an integer past 64 bits in a comparison overflows to REAL unguarded.** The guard covers only a delivered column (`SQLite.java:485-494`). PCT `testLargePlus`/`testLargeTimes`: Pure passes, the host judge refuses by name, the database judge passes by losing precision (a wrong expected value near 2^63 would likely pass too; inferred, not run). | test-vs-product round 4 and its audit | NO |
| 5c4 | **Postgres: lite writes SQL Postgres refuses in two comparisons.** `min(jsonb)` in the equality of two instances (4 PCT bodies), and `UNION` of `text` with `character varying[]` in `instanceOf` (2). Very likely reachable by a product query through the shared comparison code; no product-query reproduction yet. Also 13 named refusals on Postgres (`LIST_ZIP` over jsonb, a list transform of unknown result type, `LIST_LENGTH` over `Bottom[]`, NUL in text). | test-vs-product round 4 and its audit | NO |
| 5c5 | **The judges' agreement compares a database error's text exactly** (`IsolatedRun.java:159`), so Postgres's `Position:` offset makes 5 PCT bodies (`testAdjustBy*BigNumber`) disagree when both judges raise the same range error. The test runner's comparison, not a meaning; compare without the driver's position. | test-vs-product round 4 and its audit | NO |
| 5d | **WITHDRAWN as a defect (the audit, 2026-12-06, `docs/records/one-equality-2026-12-06/AUDIT-SPIKE1.md`):** `[1, 2]->filter(x | $x > 0) == [1.0, 2.0]` answers true because the ruled literal rule (2026-11-26) reads the written Float list as the Integers `[1, 2]`, each exact as an Integer (`LiteCrossTypeRule.inQuery`, `NumberLiterals.read`); not B18, which has no literal. One wording point left: AGENTS.md says "a number literal", the code applies it to a written collection of literals too. | one-equality spike 1 | the user's word on the wording |
| 5e | **The product's own `==` is wrong where only the test's bound path was right (K1, K2 of the equality closing batch).** Shown by the one-equality spike 2 (e3d57b34 on `claude/spike-one-equality-f4703r`), which plans an assert's condition by the product instead of over bound sides: K2, SQLite compares date-times as the text they were written in (`%2020-01-01T10:00` against `%2020-01-01T10:00:00.000` false; 9 bodies, AssertBarTest :239, :240, :244, :941, :943, :955, :633, engine testToDateTime, pure testAdjustByMicrosecondsBigNumber); K1, S399's `at(0)` gap, `%2020-01-02T00:00 == [%2020-01-02, %2020-01-01T00:00]->at(0)` true on DuckDB and H2. Until now the test's bound path (`SideEqualities.instants`, `EqForm.sameBoundDates`) answered these right and hid the product's answer. Pure's answers, read in legend-pure 5.99.0: K1 false (StrictDate and DateTime never equal; lite agrees, S399); K2 false in Pure (precision differs), TRUE in lite by S399's ruled departure (one instant, whatever its written precision), which the other databases' `==` already answer. Spike 5 (7634790f on `claude/spike-one-equality-f4703r`): **K2 is a product defect, fixed** on the spike by SQLite's `equalArm` writing an `=`/`<>` of two TIMESTAMP operands as `rtrim(x, '0.') = rtrim(y, '0.')` (one native function a value; exact because the product's text always carries two-digit seconds, and 2B's ISO CHECK holds it): its 7 bodies pass under both judges, and SQLite's two max() gaps close. Spike 6's audit (AUDIT-SPIKE6.md): that fix covers only `=`/`<>` of two REQUIRED date-times; null-safe pairs (`IS NOT DISTINCT FROM`), membership, lists, tables, JSON and ORDERING still compare raw text (so `a == b` and `a < b` can both be true on SQLite, breaking S399's tie rule), and it is a second normal form beside S399's nine-digit one (`SQLite.java:1349-1362`). NOT ready to land: the fix is one normal form (S399's) for every date-time comparison on SQLite, measured over all those shapes. Spike 7's audit (AUDIT-SPIKE7.md, on 64355378): its one normal form covers the listed operators only; membership (`json_each`), `EqForm.dateForm`, sort, `MIN`/`MAX`, `DISTINCT`/`GROUP BY`, window ordering and `indexOf` still read raw text, so `==` is by instant and grouping and ordering by text; the two max() gaps do NOT close; measured cost on 200,000 rows: a filter 0 to 0.37 s, a 5-row join 0 to 5.9 s. Separable, but not to land until every comparison is fixed or a register row: the user's choice of (a) normalize every comparison, (b) store and write one nine-digit form so text comparison is exact, (c) the operators only, gaps as rows. Side findings on main: SQLite sorts years past 9999 wrongly; H2's host-judged list assert writes `CAST(NULL AS BIGINT[*][])` (5c2). **K1 is NOT a product defect:** main's query `==` answers false on all three databases and the assert AssertFailed, as Pure; the true came from the test's bound path and from spike 2's condition plan. K1 is withdrawn from this row. | one-equality spike 2 | NO |

## Tier 2: loud but real (15)

| # | What | Source | Plan |
|---|---|---|---|
| 6 | **H2: an object keyed by a date-time inside a Pair raises a DataError** in the product's places. Since 2A it does so in the host judge's assert too. | 2A #15 | NO |
| 7 | **The door's exact forms:** a `first()` or `head()` of empty rows, under a condition true of an empty value, fails after the rewrite. None in the corpus. | 2A #16 | NO |
| 8 | **SQLite: exec binds a date-time parameter as `java.time`.** sqlite-jdbc stores it as `2024-01-02T10:00`, which the ISO check now refuses. | 2B §3 | partial: the binding writes the product's text |
| 9 | **legend-engine's edition refuses a date-time literal or parameter of 7 to 9 digits:** 5 Postgres corpus tests, the same on main, and raw setup text likewise. To be checked against the date-precision branch (S479, S480). | 2B §3 | NO |
| 10 | **Lite refuses a read by place of raw SQL rows; the upstream editions run it as upstream does** (RULINGS item 22). S131 (ii) is reworded, and the unquoted mixed-case column of the door's rewrite is fixed with it. | 2A landing #1, #2 | YES: about half a day (`FOLLOW-UPS-2A.md`) |
| 11 | **`TestDoor` chooses how to write a body by `instanceof` on the judge each door picks.** That is a decision by who is asking outside the four seams, and `OneSeamLedgerTest` does not count it. | 2A #5 | NO (belongs with piece 5's guard) |
| 12 | **Nine lanes match PCT failures by a fragment of the message** (`NotPinnedYet`). | step 1 #1 | YES: capture the whole messages from the kept logs when all databases run |
| 13 | **BigQuery, channel B:** 3 `coalesce*_AllEmpty` tests fail with no ledger rows. 2A fixed the other 16 of 19. | step 1 #10, 2A lanes | NO |
| 14 | **MariaDB, channel B:** the row order is unstable, so which tests fail changes from run to run. | step 1 #11 | NO |
| 15 | **`//spec:update_reference_lane_test`:** the committed golden is stale. | step 1 #12 | YES: regenerate it |
| 16 | **`//spec:corpus_warehouse_verdict`:** 41 LOST rows, the same on main. | step 1 #13 | NO |
| 17 | **Postgres: two `debugPrint` tests overflow,** on main too. | 2B §3 | NO |
| 18 | **Referee data for the 75 unwitnessed tests a lane.** | step 1 #2 | YES: rule 3, built, **in the queue** |
| 19 | **Outside a store query, `EditionRules.puresOwn` turns a generic `typeAsDeclared` into the String overload** while the node keeps its numeric type. Only a test and a comment hold it. | step 1 #7a | NO |
| 20 | **`WholeFailures`' stale-pin check works per suite,** so it misses a pin whose test moved to another suite. | step 1 #7c | NO |
| 20b | **The typer accepts a `filter` whose predicate is `Boolean[0..1]`** (a `map` in the predicate, say). Pure's `filter` takes `{T[1]->Boolean[1]}`; whether legend-pure's compiler refuses such a body is to be READ in the pinned sources, not assumed. In SQL an empty predicate drops the row. Found by the product-fixes worker, 2026-12-06, which does not rely on it. | product fixes | NO |
| 20c | **The equality measure lost the core's test bodies at step 9.** `tools/equality-measure/collect.py` walks only `core/src/test/java`; the test-door tests moved to `test-runner/src/test/java`, so it collects 0 core bodies, silently. Comparable run (fixed copy, DuckDB, H2, SQLite) on main 88ad08d1: 98 differing bodies (was 80 on 2026-11-27); 5 verdict-against-verdict judge disagreements, all pinned gaps in `AssertBarTest` (H2's Pair at :1028; SQLite :1028, :637, :638, :644). Found by the one-equality spike 0, 2026-12-06. | one-equality spike 0 | YES: commit the fixed walker |
| 20d | **Two tables whose same-named columns are Integer and Float compile and answer false at run time; two single values of those types are a compile error.** Not a wrong answer (legend-pure: two written TDS are never `==`, by identity; legend-engine refuses inside a store query; outside one not read). A strictness question for the user: refuse it when compiled, or not. | one-equality spike 4 | the user's ruling |
| 20e | **Postgres: a join on keys that may be empty never finishes at size.** Lite writes such an equality `IS NOT DISTINCT FROM` (Pure's "two empty sides are equal"), which Postgres can only run as a nested loop: at 1M by 1M rows (1% empty keys) it did not finish in 300 s, where `=` is a merge join in about 1.5 s; DuckDB hash-joins both (about 60-70 ms). True on main for any join on maybe-empty keys; the product-fixes PR's time-series library hit it when its join keys lost `toOne`. Measured by the product-fixes worker, 2026-12-06. A lean-SQL fix on Postgres (a form with Pure's answer that Postgres can hash or merge) is owed. | product fixes | NO |
| 20f | **The typer does not narrow a key after `filter(isNotEmpty)`.** `$x.K->isNotEmpty()` in a filter, then `$a.K == $b.K2` in a join, is still written `IS NOT DISTINCT FROM` (a nested loop on Postgres, 20e), because the key stays `[0..1]`. Flow typing (the key typed `[1]` behind the filter) would let a library write the plain program and get `=`. For 20e the product-fixes PR takes option (c) (filter, then the keys extended as `[1]` columns, then the join: main's rows exactly, a merge join on Postgres, 1.57-1.63 s vs main's 1.5 s at 1M x 1M). Measured by the product-fixes worker, 2026-12-06. | product fixes, join options | NO |
| 20g | **Postgres: an extend over a filter on a table with upper-case columns, read through a join, fails** (`column t1.v does not exist`: the inner SELECT projects `"t0".v AS "V"`, the outer reads `"t1".v`). Found by the product-fixes worker measuring 20e's option (c); fixed in the product-fixes PR with a pinned test. Whether main has it is to be probed and written in that PR's record. | product fixes, join options | being fixed |

## Tier 3: over-refusals no test hits, size, tidying, records (15)

| # | What | Source | Plan |
|---|---|---|---|
| 21 | Delete `PlanStyle` whole: settings to the connection, the object reference's connection to the presenter. | 2B §1 (the user asked) | YES: the shape is written; a spike first |
| 22 | Trim the setup text's explicit `NULL` column writes, bringing the re-pinned lean growth back under main. | 2B §4 (RULINGS 26) | YES: small |
| 23 | The marked-tables form: a refused statement marks only the tables it writes. Lite's and legend-pure's raw setup text only. | 2B §3 | NO |
| 24 | `ForeignSql`'s drop forgets `T2`'s declaration when `T` is dropped. Over-refusal. | 2B final audit | NO |
| 25 | `SetupTextReader.dateTimeAhead` refuses `TIMESTAMP(09)`. | 2B final audit | NO |
| 26 | Snowflake's fold upper-cases hostile names declared bare (`a"b`, `first name`) in a golden. | 2B §3 | NO |
| 27 | The fraction digits are counted in three places (`ForeignSql`, `SetupTextReader`, `RowLoad`). | 2B §3 | NO |
| 28 | Widen the documents canon to a user's keyless graph sides. Main declines these today; measure first. | step 1 #4 | NO |
| 29 | Door parity shows an edition's meaning difference as UNEXPLAINED (16 bodies). | step 1 #5 | NO |
| 30 | `TypedCast`'s equality includes its function, so a merge of `cast` with `to` may stop. That costs SQL size, not answers. | step 1 #7b | NO |
| 31 | `OrderView` does not see a sort inside `executionPlan(...)`. Weaker, not wrong. | 2A #18 | NO |
| 32 | The door's exact forms group written values by `valueKey`; to measure. | 2A #11 | NO |
| 33 | 2A's tidying: dead code, stale text, unit tests of the order rule's parts, one lean figure explained against an intermediate head. | 2A #1, #2, #3, #6 | NO |
| 34 | S484's and DIFFERENCES entry 40's wording. | step 1 #14 | NO |
| 35 | Parked until a defect appears: the object graph's type check, the transcript replay, a strength label per verdict, the tie order's fallback (0 cases). | step 1 #6, #8 | parked |

## Part 3: found on 2026-12-07 (the builds of goals 1 and 2, and landing train 1's audit)

The way of working from 2026-12-07: one audit per landing, blockers only; everything else lands here, and leaves only
by being done or by the user's word.

| # | Follow-up | Source | Can give a wrong answer? |
|---|---|---|---|
| 36 | `pivot == pivot` compares the group columns only, so two pivots that differ in their values answer true (`planner.RootComparison`). Pre-existing on main. | backfill build (112294a9) | YES |
| 37 | The user's ruling "Legend-pure we should only care about compiled" (2026-12-07 ~12:50Z): re-read every register row whose legend-pure answer came from the interpreter (`EqualityUtilities.eq`; S460 `eq(1, 1D)`; legend-pure's door's cross-type `==`) against compiled legend-pure (`CompiledSupport`), from the pinned sources. Includes train 1's audit's follow-up 1: compiled legend-pure answers `in` and `contains` of an Integer against a Decimal true, and lite answers false with no row. | the user's ruling; train 1 audit F1 | YES (a recorded difference may be wrong) |
| 38 | The H2 `LIST_POSITION` arm (lite's H2 dialect does not write it yet; AGENTS.md mistake 12). | placement build | NO (refused by name) |
| 39 | A mixed-kind list in a relation column is refused at the renderer (`AnsiSqlRenderer`, the tagged-list arm); a product fix, needed by the assert-as-a-product-statement design for tables. | spike 27 (d55698f1) | NO (refused) |
| 40 | S462 cites the deleted `acrossTypesAsPure`; S460 should also name `ExactTypes`. | train 1 audit F2 | NO |
| 41 | `OrderedAsserts`' javadoc links the deleted `#rewrite`. | train 1 audit F3 | NO |
| 42 | `ExactTypes.written` also treats a list of Decimal literals as written: probe whether `eq(1, [1D])` types and whether lite's own `eq` answer moves. | train 1 audit F4 | maybe |
| 43 | The `OpenClassMembersTest` floor went from >10 to >8 on the orchestrator's word, not the user's (dated; its rows stay exact). Tell the user. | train 1 audit F5 | NO |
| 44 | `OneEqualityLedgerTest` does not count the comparison decisions in `OutsideAStoreQuery`. | train 1 audit F6 | NO (a measure gap) |
| 45 | `NoDefaultPlacementTest` should name every road that lowers without going through `StoreResolver.resolve`. | train 1 audit F7 | NO (a guard gap) |
| 46 | The parser corpus floor `own_corpus.matched` rose 3,463 -> 3,468 in train 1 (new test models). A floor rising is good, but told to the user. | train 1 | NO |

| 47 | The placement pass reads an operand's multiplicity at the pass, after store resolution; main read it where the call was placed. No rewrite in between is known to change one; if one turns up, record the lower bounds with the types. | train 1 fix-2 audit F1 | maybe |
| 48 | On main (and train 1), an equality of never-equal types whose sides may both be empty is the database's null-safe `=` (`2 IS NOT DISTINCT FROM 2.0`, true) where legend-pure answers false; no register row records it. | train 1 fix-2 audit F2 | YES (unrecorded difference) |
| 49 | `eq(1->cast(@Number), 1D)` at legend-engine's door outside a store query: main true, train 1 false (S460's answer; the door's by-type question reads through the upcast). Listed as a moved answer of train 1; re-read with S460 under follow-up 37. | train 1 fix-1 probe | listed |
| 50 | `OutsideAStoreQuery.insideAContainer` duplicates `PureCrossTypes.container`. | train 1 fix audits | NO |

## Waiting on the user's word (4)

| # | Question | Source |
|---|---|---|
| D1 | Does lite create a store's `TIMESTAMP_NS` at microseconds on Postgres, MariaDB and MySQL, refusing only the values that need more? | 2B §3 |
| D2 | Raw SQL as a product feature. The orchestrator's recommendation is not now, and if ever, as one SQL front end. | 2B §2 |
| D3 | SQLite's ISO CHECK refuses date-only and no-seconds cells. That was the orchestrator's ruling, not the user's. | 2B final audit |
| D4 | 2A's option (c): a pick from a navigation of an object held to one row. | 2A #9 |

## Closed

- **Step 1 #9:** closed by the fold (S4).
- **2A #13:** a record correction, made.
