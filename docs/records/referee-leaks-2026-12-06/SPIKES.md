# The referee's leaks: the spikes' results (2026-12-06)

> Measured by a spike worker for piece 3(b), on main 88ad08d1. The instrumentation is temporary and is on this scratch
> branch only (`claude/spike-referee-leaks-f4703r`, commits 5a0b1c5d and 14dab239). Nothing here lands.
>
> The research these spikes check is `RESEARCH.md`, on `claude/c07-wip-z7trsb`. Every count below can be checked
> against the logs in `spike-logs/` (gzipped; `zcat` them). The scripts that read the logs are there too
> (`attr.py`, `sub.py`, `l4.py`, `lists.py`, `subsets.sh`).

| Spike | Verdict | The numbers |
|---|---|---|
| 4: which leniencies decide a verdict | done | L3 and L9 decide nothing on either lane. L2, L4, L5, L6, L7, L8 and L12 each decide passes (table below) |
| 5: is `ResultEnvelopeSplice`'s sql arm still reached | **FAIL** | `sqlProducerCall` fires 71 times in 22 tests on each lane, and decides 11 passes on DuckDB and 12 on H2. No product route reaches it |
| 2: query flags from text | **PASS** | 10 seeds and 116 statements per lane; 0 disagreements; 0 partial seeds |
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
- DuckDB: 425 tests move (410 PASS->FAIL, 15 UNWITNESSED->FAIL).
- H2: 423 tests move (408 and 15).

## Spike 4: which leniencies decide a verdict

Each cell is "tests firing (firings) -> verdicts moved".

| Leniency | DuckDB | H2 | Verdict |
|---|---|---|---|
| L2: 2-ULP pairing (RV:968-1056) | 17 (17) -> **3** | 5 (5) -> **4** | Decides passes |
| L3: micro-floor (RV:1503-1517) | 7 (20) -> **0** | 7 (20) -> **0** | **Deletable** |
| L4: the type dropped (`norm`, `ours`, graph cells) | 131 -> **117** | 131 -> **130** | Decides passes (see below) |
| L5: golden bookkeeping columns (RV:497) | 342 -> **342** | 327 -> **327** | Structural: every graph SQL-text pass |
| L6: milestoning coordinates out of the frame (RV:621) | 40 (52) -> **40** | 31 (39) -> **31** | Structural |
| L7: stitch keys dropped (RV:641) | 8 (11) -> **8** | 8 (11) -> **8** | Decides passes |
| L8: fan-out collapsed | 1 -> **1** | 1 -> **1** | Decides 1 pass. A collapse was available in 18 tests and decided only this one |
| L9: page membership (RV:1214-1229) | 36 tests, 45 verdicts -> **0** | 36, 45 -> **0** | **Deletable** |
| L12: `inZone` (RR:709) | 1 (52) -> **1** | 1 (52) -> **1** | Decides 1 pass |

For L5, the moves include 15 UNWITNESSED->FAIL on each lane. Every other move in the table is PASS->FAIL.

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

Deletable outright, moving nothing on either lane: **L3 and L9**. Deleting L9 would also discharge GATES batch 131's
"okay to land and then fix, but we have to fix".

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
- The other firing tests already fail on the base.

These tests compare **two of our own SQL texts**. For example, `testSimpleSliceZeroSameAsTake` compares the SQL of two
queries. The door declines them ("both sides read an execute's SQL", `SqlTextAtTheDoor.java:555`), so the arm is what
plans them.

**The product does not reach the arm.** `PureV1SqlTextTest`, the pure/v1 route's activity-text request, passes with
0 firings (`spike-logs/purev1.log.gz`). Its request is
`execute(...).activities->at(0)->cast(@RelationalActivity).sql`. That has no `instanceOf` filter, so
`relationalSqlRead` answers null and the read goes to the activity ROWS (`activitiesRowsRead`).

Result: deleting the arm would move 11 or 12 corpus passes. No product user is behind them.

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

1. **L3.** "7 on each lane, all passing" is right as a count of tests that fire it. But **0** of them depend on it:
   the census's "10 passing tests rest on a leniency with no register row" is 3 on DuckDB (L2 alone), not 10. The
   premise in the code comment (RV:1503-1512) is false, as shown above. The open question is answered: both sides
   carry nanoseconds on both lanes.
2. **L2, H2.** The split was "not checked": it is 4 passes (the 3 WAVG tests and `testAnnualizedValue`), out of 5
   tests firing it.
3. **L4, L5, L6 and L12.** These were "not measured": 117/130, 342/327, 40/31 and 1/1 decided passes (DuckDB/H2).
   L4's strict counterfactual is an artifact of the carriers, so read the caveat above.
4. **L9.** The 45 firings hold, as 36 tests and 45 page-membership verdicts. **None decides a verdict**, so the "fix
   the ruling owes" is a deletion.
5. **L7 and L8.** The ceilings 8 and 1 are the firing counts, and every firing decides.
6. **Spike 5 / C9.** "If only the old replay used them, they can be deleted" does not hold. The arm still plans the
   corpus bodies that compare two of our SQL texts: 11/12 passes. The research's arm reference ":494-510" is the
   `relationalSqlRead` branch, which fires 0 times; the one reached is `sqlProducerCall` (:527).
7. **C1 / slice D** (spike 2) and **T12 / T13 / slice C** (spike 3) hold as the research proposed.
