# The referee's leaks: the spikes' results (2026-12-06)

> **Round 2 (after the independent audit, `AUDIT-SPIKES.md` on `claude/c07-wip-z7trsb`) and the corrections after its
> own audit (`AUDIT-ROUND2.md`, 553a834c) are the last two sections; where they and round 1 differ, they stand.** Every
> count here now separates the corpus's fourth outcome, ACCEPTED (an accepted divergence: 50 tests on DuckDB, 44 on
> H2); until then the scripts counted those as passes (`spike-logs/round2/recount.py` is the corrected count). Round 2's logs are `spike-logs/round2/` (instrumentation 96908f2b, 4b704c57).
>
> Measured by a spike worker for piece 3(b), on main 88ad08d1. The instrumentation is temporary and is on this scratch
> branch only (`claude/spike-referee-leaks-f4703r`, commits 5a0b1c5d and 14dab239). Nothing here lands.
>
> The research these spikes check is `RESEARCH.md`, on `claude/c07-wip-z7trsb`. Every count below can be checked
> against the logs in `spike-logs/` (gzipped; `zcat` them). The scripts that read the logs are there too
> (`attr.py`, `sub.py`, `l4.py`, `lists.py`, `subsets.sh`).

| Spike | Verdict | The numbers |
|---|---|---|
| 4: which leniencies decide a verdict | done | L3 moves nothing on either lane. L9 moves nothing in 6 strict runs a lane, but 21 of its 36 tests page over undefined contents (round 2), so it is the user's ruling, not a deletion. L2, L4 (narrow: 54 a lane), L8 and L12 decide passes; L5, L6 and L7 are refusals when strict, their counts how far they reach |
| 5: is `ResultEnvelopeSplice`'s sql arm still reached | **FAIL** | `sqlProducerCall` fires 71 times in 22 tests on each lane, and decides 11 passes on DuckDB and 12 on H2. No product route reaches it. The other branch, `relationalSqlRead`'s inline execute, IS reached by a product query (round 2) |
| 2: query flags from text | **PASS, narrow** | 10 seeds and 116 statements ran per lane (12 seeds, 148 statements planned); 0 disagreements; 0 partial seeds. No seed statement is a query, so the classification is proven on DDL and DML alone (round 2) |
| 3: per-test reporting is enough | **PASS** | Ladder and UNWITNESSED identical from a per-test map, on both lanes |

## How it was measured

Each leniency site in `RefereeVerify` and `ReplayReferee` got two things:
- a log line for each firing, keyed by the test (`[spike4] fire Lx <test>`);
- a strict switch, read from the environment (`LEGEND_REFEREE_STRICT=L2,L3,...`).

What "strict" does depends on the leniency:
- **L2:** no 2-ULP pairing.
- **L3:** no floor; all nine sub-second digits are kept.
- **L4:** a number cell fails when its family (exact or Float) differs from the family the golden's JDBC column
  delivers. On the tabular path that is ours against `delivered(goldenJdbc)`. On the graph path it is the JSON value's
  class against the golden column's type.
- **L5:** a bookkeeping column refuses the compare (`Unverifiable`).
- **L6:** the milestoning coordinates stay in the frame's keys, which then refuse by the existing key-set rule.
- **L7:** a golden-only alias refuses the compare.
- **L8:** no golden-side collapse.
- **L9:** the page-membership branch is skipped, and the page falls through to the ordered or multiset compare.
- **L12:** the temp-table date-time is seeded as written, with no zone shift.

L5, L6 and L7 have no "compare without it": without them the graph compare cannot align. So their strict form is the
refusal the code already uses for a frame-side surprise. A refused SQL-text assert fails its test.

Every run was `bazel run //spec:corpus_one -- <lane>`, scoped to a list of tests where one was named.

The runs:
1. A full plain run on each lane (`base-*.log`, repeated as `base2-*.log`; identical rosters).
2. A full run on each lane with all nine leniencies off (`strict-*.log`).
3. A plain run over the union of the tests that fired anything (`sub-*-base.log`). It agreed with the full plain run
   on every test, 0 disagreements on both lanes, so the subsets are faithful.
4. One run per leniency, with only that one off, over the tests that fired it (`sub-<lane>-Lx.log`).

The full plain runs:
- DuckDB: pass 2207, unwitnessed 75, fail 276, skipped 5 of 2613.
- H2: pass 2079, unwitnessed 75, fail 410, skipped 5 of 2613.

With all nine off:
- DuckDB: 425 tests move (404 PASS->FAIL, 15 UNWITNESSED->FAIL, 6 ACCEPTED->FAIL).
- H2: 423 tests move (403, 15 and 5).

## Spike 4: which leniencies decide a verdict

Each cell is "tests firing (firings) -> verdicts moved".

| Leniency | DuckDB | H2 | Verdict |
|---|---|---|---|
| L2: 2-ULP pairing (RV:968-1056) | 17 (17) -> **3** | 5 (5) -> **4** | Decides passes |
| L3: micro-floor (RV:1503-1517) | 7 (20) -> **0** | 7 (20) -> **0** | **Deletable** |
| L4: the type dropped (`norm`, `ours`, graph cells) | 131 -> **117** (111 PASS, 6 ACCEPTED) | 131 -> **130** (125 PASS, 5 ACCEPTED) | An upper bound: the narrow form (round 2) moves 54 a lane (52/53 passes, 2/1 accepted), the non-numeric half 8 |
| L5: golden bookkeeping columns (RV:497) | 342 -> **342** | 327 -> **327** | A refusal when strict: the count is how far it reaches, not verdicts it decides |
| L6: milestoning coordinates out of the frame (RV:621) | 40 (52) -> **40** | 31 (39) -> **31** | A refusal when strict: how far it reaches |
| L7: stitch keys dropped (RV:641) | 8 (11) -> **8** | 8 (11) -> **8** | A refusal when strict: how far it reaches |
| L8: fan-out collapsed | 1 -> **1** | 1 -> **1** | Decides 1 pass. A collapse was available in 16 tests on DuckDB and 15 on H2 and decided only this one; on the page path (8 tests) it decides none (round 2) |
| L9: page membership (RV:1214-1229) | 36 tests, 45 verdicts -> **0** | 36, 45 -> **0** | 0 moves in 6 strict runs a lane, but **not deletable on this evidence**: see round 2 |
| L12: `inZone` (RR:709) | 1 (52) -> **1** | 1 (52) -> **1** | Decides 1 pass |

For L5, the moves include 15 UNWITNESSED->FAIL on each lane; for L4, 6 (DuckDB) and 5 (H2) ACCEPTED->FAIL. Every
other move in the table is PASS->FAIL.

### The tests each leniency decides

The full lists, both lanes, are in `decided-by-leniency.txt` (from `spike-logs/sub.py -v`). The short ones:

- **L2.**
  - DuckDB:
    - `groupBy::testGroupByWithWavgAggregation`
    - `tds::groupBy::testGroupByWithWavgAggregation`
    - `tds::groupBy::testGroupByWithMultipleWavgAggregation`
  - H2: the same three, plus `functions::pureToSqlQuery::calendarAggregations::testAnnualizedValue`.
  - The other 14 tests that fire it on DuckDB are `calendarAggregations::test*Value` tests, already on the fail roster.
- **L7** (the same 8 on both lanes):
  - `mapping::groupBy::testGroupByMappingWithFilterOnAggregate`
  - `mapping::groupBy::testGroupByMappingWithFilterOnAggregateWithJoin`
  - `mapping::union::optimized::testSimpleQueryFromAssociationMappingOptimized`
  - `mapping::union::optimized::testSimpleQueryFromAssociationMappingOptimizedHalf`
  - `mapping::union::optimized::testSimpleQueryUnionToUnionOptimized`
  - `milestoning::union::testPlanHybridMilestoningUnionOperationWithTemporalRootWithPropagation`
  - `query::paginate::testPaginatedByVendor`
  - `query::sort::testSortSimple`
- **L8** (both lanes): `advanced::structure::testQualifierQueryWithOr`.
- **L12** (both lanes): `query::filter::in::tempTable::testInExecutionWithTempTableForDateTimesWithTz`.
- **L4.** 117 tests on DuckDB and 130 on H2 (all of them in `decided-by-leniency.txt`).
  - By the pair of kinds (DuckDB / H2):
    - tabular, our Float against a golden DECIMAL, declared Float: 53 / 53;
    - the same pair, declared Number: 27 / 40;
    - graph, our JSON BigDecimal against a golden DOUBLE: 36 / 36;
    - mixed: 1 / 1.
  - The largest packages are `groupBy` (22), `calendarAggregations` (21 on DuckDB, 34 on H2), `tds::groupBy` (10) and
    `projection::aggregation` (6).
  - **Read it with care.** The tabular moves are H2 2.1 typing legend-engine's arithmetic goldens as DECIMAL. The
    graph moves are our JSON carrier handing a BigDecimal where the column is a Float. Neither is a type error of
    lite's. So L4 is load-bearing, but a typed compare would have to be designed around those two carriers: our
    declared types on the graph path, not the JSON classes.
- **L5 and L6.** All of their firing tests move. The lists are in `decided-by-leniency.txt` and in
  `spike-logs/list-<lane>-L5.txt` and `list-<lane>-L6.txt`.

Deletable outright, moving nothing on either lane: **L3**. L9 also moves nothing, but that is not shown to be more than
today's row orders agreeing: whether to delete it is the user's ruling on GATES batch 131's "fix" (round 2).

### L3: why it fires on the H2 lane, and the false code comment

The comment at `RefereeVerify.java:1503-1512` (88ad08d1) says:

> DuckDB TIMESTAMP is microsecond BY STORAGE while H2 holds nanos — digits 7-9 of an H2 golden cell cannot exist on
> our side of the referee

**That is false for every test that fires it.** On both lanes, our side carries the nine digits too. The value is
`2014-12-04T15:22:23.123456789`.
- In 6 tests it reaches `norm` from `graphCells`, our JSON frame.
- In `dates::adjust::testAdjustWithMicroseconds` it reaches `norm` from `ours`.
- In each of those tests the golden side carries the same nine digits. The `L3-side` lines of `base-*.log` record
  the side and the value each time.

So the floor rounds both sides the same way and decides nothing. That is the answer to the research's open question:
it fires on the H2 lane, as on DuckDB, because both sides hold nanoseconds, not because one side lacks them.

The 7 tests:
- `dates::adjust::testAdjustWithMicroseconds`
- `filter::lessThan::testLessThan`
- `filter::lessThanEqual::testLessThanEqual`
- `function::atan2::testFilterUsingArcTan2Function`
- `function::sign::testFilterUsingSignFunction`
- `function::sqrt::testFilterUsingSqrtFunction`
- `function::testFilterUsingQuarterNumberFunction`

## Spike 5: `ResultEnvelopeSplice`'s sql arms (FAIL: still reached, and it decides passes)

**The `sqlProducerCall` arm** (`sql($frame[, n])` and `sqlRemoveFormatting`, :527) fires 71 times in 22 tests on each
lane. The `activities` read arm (`relationalSqlRead`, :494-510 in the research's numbering) fires 0 times on both lanes.

With the producer arm turned off (`SPIKE5_OFF`, over those 22 tests):
- **11 DuckDB passes and 12 H2 passes fail.** Each fails with
  `NotImplementedException: class query under TypedMap is not resolvable yet (H2 vocabulary)`.
- The tests moved on both lanes:
  - `milestoning::contextpropagation::testMilestoneDatePropogationThruExistsIsIndenpendentOfDateManipulationWithinTheFilter`
  - `milestoning::contextpropagation::testMilestoneDatePropogationThruFilterIsIndenpendentOfDateManipulationWithinTheFilter`
  - `projection::qualifier::testQualifierFunctionConsistencyWithComplexTypeProperty`
  - `tds::slice::testSimpleSliceZeroSameAsTake`
  - `tds::tdsProject::testProjectWithColumnSubSetSQLTest`
  - `tds::tdsRestrict::testLowerProjectColsEliminated`
  - `tds::tdsRestrict::testLowerProjectColsNotEliminatedWithDistinct`
  - `tds::tdsRestrict::testLowerProjectColsNotEliminatedWithSort`
  - `tds::tdsRestrict::testRestrictOnGroupByColumn_DropAllAggColumns`
  - `tds::tdsRestrict::testRestrictOnGroupByColumn_SubSetOfGroupByColumns`
  - `tds::tdsRestrict::testRestrictOnGroupByEleminatesUnnecessaryAggsWithDistinct`
- H2 also moves `projection::qualifier::testQualifierFunctionConsistencyWithDataTypeProperty`, which fails on
  DuckDB's base.
- Of the other 11 (DuckDB) or 10 (H2) firing tests, 8 (DuckDB) or 7 (H2) fail on the base either way, and 3 pass
  with or without the arm:
  `testGroupByComplexAgg`, `testProjectAndFilterSamePropertySameJoinInUnion`, `testInWithDynaFunction` (round 1
  said they all failed; wrong, corrected by the audit).

Round 1 said these tests all compare two of our own SQL texts. Round 2 read each body in legend-engine's source
(below): 5 on DuckDB and 6 on H2 do, and 6 assert on one of our texts' contents.

**The product does not reach the arm.** `PureV1SqlTextTest`, the pure/v1 route's activity-text request, passes with
0 firings (`spike-logs/purev1.log.gz`). Its request is
`execute(...).activities->at(0)->cast(@RelationalActivity).sql`. That has no `instanceOf` filter, so
`relationalSqlRead` answers null and the read goes to the activity ROWS (`activitiesRowsRead`).

Result: deleting the arm would move 11 or 12 corpus passes. No product user is behind `sqlProducerCall`; but see round
2 for the other branch, which a product query does reach.

## Spike 2: query flags from text (PASS)

For every `LoadStep.Statement` that `CompatEdge.seeded` records, `answeredRows.get(i)` was compared with
`RawSql.isSingleQuery(text)`.

On each lane:
- 10 seeds reached `CompatEdge.seeded`, holding 116 statement steps;
- **0 disagreements**;
- **0 partial seeds**: no seed ran fewer steps than its referee's copy planned.

So no partial seed is read later. The `Statements` (row blobs) and `File` steps do not read the Boolean.

## Spike 3: per-test reporting is enough (PASS)

The ladder and UNWITNESSED were recomputed per test from the referee's own reports alone:
- the reports are recorded at `SqlTextRuns`' `refereed` and `declinedTo`, keyed by the running test;
- the literal and cardinality counts are the verdicts' names less the reported names, as a multiset;
- DIFFERENTIAL is any MATCH report;
- UNWITNESSED is refereed legs that are all empty matches, with no other verdict.

| Lane | DIFFERENTIAL | LITERAL | CARDINALITY | UNWITNESSED |
|---|---|---|---|---|
| DuckDB, base / map | 1388 / 1388 | 792 / 792 | 27 / 27 | 75 / 75 |
| H2, base / map | 1368 / 1368 | 684 / 684 | 27 / 27 | 75 / 75 |

There were 0 per-test differences (no `STRENGTH-DIFF`, `UNW-DIFF` or `ALIGN-DIFF` line in `base2-*.log`). The
per-verdict alignment of the listener events also matched the per-test report counts on every test.

## Corrections to the research (`RESEARCH.md`)

1. **L3.** "7 on each lane, all passing" is right as a count of tests that fire it. But **0** of them depend on it.
   The premise in the code comment (RV:1503-1512) is false, as shown above (lite's DuckDB dialect writes a nanosecond
   literal as `TIMESTAMP_NS` since S181, `DuckDb.java:79`). The open question is answered: both sides carry
   nanoseconds on both lanes. (Round 1 also said "3 not 10" of the census's passes resting on an unregistered
   leniency: WRONG, withdrawn. L4, L5, L6, L7, L8 and L12 also decide passes, or reach them, with no register row; all
   nine off move 425 on DuckDB and 423 on H2, of them 404 and 403 passes.)
2. **L2, H2.** The split was "not checked": it is 4 passes (the 3 WAVG tests and `testAnnualizedValue`), out of 5
   tests firing it.
3. **L4, L5, L6 and L12.** These were "not measured": 117/130, 342/327, 40/31 and 1/1 decided passes (DuckDB/H2).
   L4's strict counterfactual is an artifact of the carriers, so read the caveat above.
4. **L9.** The 45 firings hold, as 36 tests and 45 page-membership verdicts. None moves in 6 strict runs a lane. Round
   1 said that makes the ruling's "fix" a deletion: withdrawn (round 2).
5. **L7 and L8.** The ceilings 8 and 1 are the firing counts, and every firing decides.
6. **Spike 5 / C9.** "If only the old replay used them, they can be deleted" does not hold. The arm still plans the
   corpus bodies that compare two of our SQL texts: 11/12 passes. The research's arm reference ":494-510" is the
   `relationalSqlRead` branch, which fires 0 times; the one reached is `sqlProducerCall` (:527).
7. **C1 / slice D** (spike 2) and **T12 / T13 / slice C** (spike 3) hold as the research proposed.

## Round 2 (after the audit): the numbers first

All on main 88ad08d1, with the instrumentation at 96908f2b and 4b704c57. The plain runs' rosters are unchanged
(`round2/base*-*.log`):
- DuckDB: pass 2207, unwitnessed 75, fail 276.
- H2: pass 2079, unwitnessed 75, fail 410.

| Measure | DuckDB | H2 |
|---|---|---|
| L4a: the golden's number family against our DECLARED concrete type. Number and Any are skipped; the graph path uses the property's declared type | 54 fire, **54 move**: 52 PASS->FAIL, 2 ACCEPTED->FAIL | 54 fire, **54 move**: 53 PASS->FAIL, 1 ACCEPTED->FAIL |
| of which tabular, declared Float against a golden DECIMAL | 53 | 53 |
| of which graph, declared Float against a golden DECIMAL (`postProcessor::testSqlRealiasViews`) | 1 | 1 |
| L4n: non-numeric type dropping | 8 fire, **8 move** | 8 fire, **8 move** |
| of which our String against a golden INTEGER | 5 | 5 |
| of which our Boolean against a golden text column (2 tabular, 1 graph) | 3 | 3 |
| Graph cells with no declared type, which L4a and L4n do not check | 2 tests | 2 tests |
| L9 strict, 5 more full runs a lane | 0 moves each | 0 moves each |
| L8 strict over the 8 tests whose collapse feeds a page | 0 moves, which proves nothing (see 5) | 0 moves, the same |
| Seeds planned / seeded; statements planned / ran | 12 / 10; 148 / 116 | 12 / 10; 148 / 116 |

### 1. L4, narrowed: 54 a lane, not 117/130

- **Round 1's 36 graph moves are gone.** They were our JSON BigDecimal (`Json.parse` reads every decimal token so)
  against a golden DOUBLE. Under the declared type, the property is declared Float and the golden is DOUBLE: one family.
  So the JSON carrier caused them. One of the 36, `query::view::testAllWithJoinToView`, still moves, under L4n.
- **The declared-Number moves are left out by definition, not on evidence** (27 on DuckDB, 40 on H2, and the "mixed"
  `testPercentileWindowFunction`). They are tabular typed values, the same H2 2.1 DECFLOAT typing as the 53 below, not
  the carrier. Under lite's equality rule a Number column takes the type it holds, so whether they belong in is the
  user's ruling. Reconciliation: 117 - 36 - 27 - 1 + 1 (new) = 54 on DuckDB.
- **What remains is 54 tests a lane, the same 54 on both lanes,** and every one fails strict. 52 (DuckDB) and 53 (H2)
  pass today; 2 and 1 are ACCEPTED as `engine-store-arithmetic:h2-decfloat-avg` (`groupBy::testAggToManyWithAverage`,
  DuckDB only, and `map::testSubAggregationMultiLevel`). The full list is in `round2/l4-l9-moves.txt`.
  - 53 are tabular. We declare the column Float, and H2 2.1 types legend-engine's golden as DECIMAL (aggregates and
    arithmetic over legend-engine's SQL). They are in:
    - `groupBy`
    - `map::testSubAggregation*`
    - `projection::aggregation`, `projection::testGroupByWithWindowSubset`, and the two `projection::view::*GroupBy`
    - `tds::groupBy`
    - the embedded `testGroupBy*` tests
    - `divide::testDivideFunctionPrecision`
    - `round::testFilterUsingRoundFunctionWithScale`
  - 1 is a graph test: `postProcessor::testSqlRealiasViews`. It is NEW, not among round 1's 117: there the JSON carrier
    hid it (our BigDecimal against the golden's DECIMAL looked like one family).
- **The graph page path's population is now covered** (spike RV, path `gpop`). It fired for no test.
- **The value-only form (b) was not measured.** Under it the type half is empty by construction.

**L4n, the non-numeric half: 8 a lane, the same 8 on both.**
- Our String against a golden INTEGER column:
  - `advanced::contractmoneyscenario::test1`
  - `advanced::contractmoneyscenario::test2`
  - `mapping::tree::testJoinIsolationDeeperTwoIsolations_LeftOuterLeftOuterThenInner`
  - `mapping::tree::testJoinIsolationDeeper_LeftOuterLeftOuterThenInner`
  - `mapping::union::sqlQueryMerging::testSQLQueryMergingForInnerJoins2`
- A text Boolean:
  - `milestoning::businessdate::testMultiLevelIsolatedToSubSelectHasCorrectExtraColumns` (tabular)
  - `projection::filter::in::testInWithDynaFunction` (tabular)
  - `query::view::testAllWithJoinToView` (graph)
- The 5 String-against-INTEGER cells are the meaning register row S484 (provisional) gives legend-engine's edition: a
  String property mapped to an INT column is read bare, as the `ours` javadoc says. So strict L4n fails a ruled
  meaning there, not a leak. L4n checks four pairs only (Boolean against text, String against a number, a number
  against text, String against a Boolean); a Boolean against an integer column or a date against text is unchecked.
- All 8 were passes; none is accepted.

### 2. L9: what each of the 36 pages is over, and its runs

**Classification, corrected after the audit.** The first count took "sorted" from `facts.ordered()`, which says the
chain ENDS in a sort, not that the page's INPUT is sorted, and called "ties inside" what was any tie in the population.
Read against legend-engine's sources, 7 tests were in the wrong row. The pages by whether Pure defines their contents,
the same on both lanes (the raw per-page shapes: `round2/l9-table.txt`):

| Contents defined? | Tests | Notes |
|---|---|---|
| **No: 22** | 15 real pages over an unsorted input (the 18 first counted, less the 3 that are the whole population), plus 7: the 4 moved in and the 3 `AfterConcatenate` pages | including `projection::drop::testSimpleNested{Drop,Slice,Take}` (a page of an UNSORTED projection, the sort after), `tds::tdsProject::testFilterAfterLimit2` (`limit(3)` with no sort before it; its own comment says "undefined"), and the three `testSimpleNested*AfterConcatenate` (a page of an unsorted `concatenate`; round 1 had them "No" for the wrong reason, a tie) |
| **Yes: 13** | 10 pages of a sorted input (the 14 first counted, less the 4 moved out), and 3 pages that are the whole population | `tds::tdsRename::testChainedRenameColumns` (`limit(10)` over 7 rows), `tds::tdsRestrictDistinct::testRestrictDistinct_NoOptimization_NotAfterProject` (`take(1000)` over 7 rows), `postProcessor::cteExtraction::testSingleSubQueryFromOperations` (an empty population) |
| **Unknown: 1** | `query::paginate::testPaginatedByVendor` | sorted, its keys unmappable |

**The runs.** Strict L9 alone ran 6 times a lane: round 1's subset run and the 5 full runs here. It moved 0 tests every
time on both lanes. Round 1's all-strict run is no L9 witness: it moved 9 of the 36 through other leniencies. The 5
repeats used the same settings over tables of 7 to 12 rows; the thread variation the first audit asked for was not
tried.

**What membership checks.** `pageMembership` never compares our page's rows. It checks only that the two pages have the
same size and that every golden row is in our unpaged population (RV:1384-1400 at 45c699c2). So on the 13 pages whose
contents are defined, a wrong page of the right size would pass.

So for about 22 of the 36 tests, today's verdict without L9 holds only because today's arrival order happens to match
the golden's, on rows Pure leaves undefined. What batch 131's "fix" should be is the user's ruling.

### 3. Spike 5: the product's door, and the 22 assert shapes

**A product query DOES reach `relationalSqlRead`'s inline branch (RES:494-509).** The probe
(`QueryDoorTest.spike5ProductActivitySqlShapes` on this branch) sits beside
`QueryDoorTest.anInlineLazyExecuteReadIsPlanned` and plans through the product's query door,
`Compiler.query(...).executionPlan`. Its output, both plans in full: `round2/spike5-product-probe.log.gz`. The path:
`PlanMaker.java:125-129` -> `ProductStatements.inline` (:233) runs the splice -> RES:490-511 -> `ProgramFrames.java:384-388`
-> `ProductStatements.constant`.
- With the filter, `execute(...).activities->filter(a|$a->instanceOf(RelationalActivity))->at(0)->cast(@RelationalActivity).sql`:
  - it fires `activities-sql-read`;
  - it plans a **Constant**: lite's SQL text is written into the plan (`SELECT t0.NAME AS name ...`).
- Without the filter, `->at(0)->cast(...).sql`:
  - it fires no arm;
  - it plans the activity ROWS: a `TdsResult` that reads `activities_..._sql` from the frame's rows.
- So the product answers one question in two plan shapes: a constant planned in, or a database read. The ANSWERS agree
  by construction: both texts come from the same `PlanAllocations.activity(...).sql()` (`PlanAllocations.java:74-81`,
  and :215-230 for the rows). The two answers were not compared by running them.
- Deleting the branch would turn the filtered shape into either a refusal or a read of the rows. That choice is the
  user's or the slice's.

**The 22 tests' SQL asserts, as legend-engine writes them.** `shapes.py` read them from the pinned legend-engine
sources into `round2/spike5-shapes.txt`.

1. **Two of lite's own texts compared.** Moved: 5 on DuckDB, 6 on H2. The shape is
   `assertEquals($a->sqlRemoveFormatting(), $b->sqlRemoveFormatting())` (sometimes with a `replace`), or
   `assertFalse($a->sql... == $b->sql...)`. The tests:
   - `tds::slice::testSimpleSliceZeroSameAsTake`
   - both `testMilestoneDatePropogationThru*` tests
   - `testQualifierFunctionConsistencyWithComplexTypeProperty`
   - `testQualifierFunctionConsistencyWithDataTypeProperty` (H2 only; it fails on DuckDB's base)
   - `tds::tdsProject::testProjectWithColumnSubSetSQLTest`
2. **One of lite's texts, with its contents asserted.** Moved: 6 a lane. The shape is
   `assert($r->sqlRemoveFormatting()->toLower()->contains('hello'))` or `assertFalse(...contains('max'))`, next to a
   golden `assertEquals` that the door claims. The tests are the six `tds::tdsRestrict::testLowerProjectCols*` and
   `testRestrictOnGroupBy*` tests.
3. **Pass with or without the arm.** The shape is `println($r->sql())` next to golden asserts. The tests:
   - `testGroupByComplexAgg`
   - `testProjectAndFilterSamePropertySameJoinInUnion`
   - `testInWithDynaFunction`
4. **Fail on the base either way.** The shapes are `assert($r->sql()->contains('union_gen_source_pk_0'))` and
   `$sql->contains('"lake_thru_0"')`. The tests are the union and biTemporal tests, `testUnionOnViewsMapping`, and
   DuckDB's `...WithDataTypeProperty`.

So the arm decides 11 passes on DuckDB and 12 on H2, every one a verdict on lite's own SQL **text**: 5 or 6 compare two
texts, and 6 read one. "Decides" here means the body cannot be planned without the arm (it then fails with `class query
under TypedMap is not resolvable yet`); the arm itself changes no verdict. Whether they stand under CP-4 is the user's
ruling. The other firing tests: 11 (DuckDB) or 10 (H2), of which 8 or 7 fail on the base either way and 3 pass either
way.

### 4. Spike 2, widened

Every planned seed statement's shape was logged at planning (`CompatEdge.seed`), and every one that ran was logged at
`seeded`.
- **Planned, per lane:** 12 seeds, of which 10 were seeded (that the other 2 were memoized is inferred from 12 against 10,
  not logged). There were 148 statement steps (CREATE 36,
  DROP 23, INSERT 88, DELETE 1), plus 4 `Statements` (row blob) steps and 1 `File` step.
- **Ran, per lane:** 116 statements (CREATE 32, DROP 19, INSERT 64, DELETE 1). Each one answered no rows, and
  `isSingleQuery` read each as not a query. 0 disagreements.
- **No seed statement in the corpus is a query.** So `isSingleQuery` agrees with the run everywhere it is used today,
  but it has never had to classify a query seed: a function that always answered "no query" would pass the same
  measure. Slice D can rest on it only with that limit named, or with a planted
  query seed in a test.
- **0 partial seeds again,** so the "read later" half is still never exercised.

### 5. The audit's other points

- **L5, L6, L7:** they now use one word. All three are refusals when strict, and their counts are how far they reach,
  not verdicts they decide (see the table above).
- **L8:**
  - A collapse was available in 16 tests on DuckDB and 15 on H2, not 18.
  - On the page path, a collapse was handed to `pageMembership` in 8 tests (`query::{drop,limit,paginate,slice,take}::*`).
    L8 strict over those 8 moves 0 on both lanes, but **that proves nothing**: in none of the 8 did the collapse remove
    a row (none logs `L8-collapse-available`), so L8 was never exercised there.
- **Dead code:** four methods are dead at 88ad08d1, two with no caller at all and two called only from a dead method:
  - no caller: `tdgChainedReplay` (RR:382-401) and `transcriptRows` (RV:1343-1367);
  - called only from the dead `tdgChainedReplay` (RR:391-392): `multisetCompare` (RV) and `goldenWithTemps` (RR).

  `multisetCompare` is one of L2's four 2-ULP sites (RV:1357). They are for slice A to delete; nothing was measured on
  them.
- **C9's FQNs:** core names a corpus helper by FQN (`ResultEnvelopeSplice.SQL_FQN` and `SQL_REMOVE_FORMATTING_FQN`,
  RES:516-519), and the harness reads them back (`SqlTextReferee.java:44`, `SqlTextVerdicts.java:131-133`). This is a
  live referee leak into core.
