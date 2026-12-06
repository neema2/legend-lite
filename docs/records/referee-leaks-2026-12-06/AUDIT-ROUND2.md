# Audit: the referee leniencies, round 2 (SPIKES.md at 45c699c2)

I only read code, logs and the pinned legend-engine sources. I ran no Bazel, edited no tracked file and made no commit.

What I read:
- the record and its logs on `claude/spike-referee-leaks-f4703r` (45c699c2), unzipped and recounted with my own
  parser;
- the instrumentation (96908f2b, 4b704c57) and main at 88ad08d1;
- the committed corpus rosters at 88ad08d1;
- the 36 L9 tests and the 22 spike 5 tests, in legend-engine's pinned sources. These ARE reachable, in Bazel's
  external cache: `/root/.cache/bazel/_bazel_root/*/external/+http_archive+legend_engine_src`.

Abbreviations:
- RV is `RefereeVerify.java` and RR is `ReplayReferee.java`, both at 45c699c2.
- RES is `ResultEnvelopeSplice.java` at 88ad08d1.
- "accepted" means the corpus's accepted-divergence roster (`spec/src/test/resources/rcorpus/<lane>-accepted-roster.txt`).

## New finding: the scripts count "accepted" tests as passes

`an.py:3-8` (and round 1's `sub.py` and `l4.py`) treat any test that has no FAIL or UNWITNESSED line as PASS. The corpus
has a fourth outcome, ACCEPTED: 50 tests on DuckDB and 44 on H2, matched EXACT against the committed rosters. The run
summaries settle it:
- `strict-L4a` gives pass=2155 on DuckDB (base 2207) and pass=2026 on H2 (base 2079).
- So L4a moves 52 PASS->FAIL plus 2 ACCEPTED->FAIL on DuckDB (`testSubAggregationMultiLevel`,
  `testAggToManyWithAverage`), and 53 plus 1 on H2.
- Both tests are accepted as `engine-store-arithmetic:h2-decfloat-avg`.
- Round 1 inherits the same flaw. Its "410/408 PASS->FAIL" is 404/403 PASS->FAIL plus 6/5 ACCEPTED->FAIL. L4's 117/130
  includes 6/5 accepted tests.

## Claims

| # | Claim | Verdict | Why (evidence) |
|---|---|---|---|
| 1a | The narrow L4a form compares the golden's family with our DECLARED concrete type, skips Number and Any, and uses the property's declared type on the graph path | HOLDS | `declaredFamily` maps only Integer, Decimal, Decimal(p,s) and Float; anything else returns null and is skipped (RV:221-231, 250-258). The tabular path passes the plan's declared column type (RV:548). The graph path and its page population use `ctx.findProperty(root, key).type()` (MinimalCorpus:351-352, RV:795, RV:850). The root is set at the one entry point (RR:728). Conditions: the tabular check runs only when our value already holds the declared kind (RV:547-548), and never on a null cell. The golden's "type" is H2 2.1's JDBC type, not a Pure type. |
| 1b | 54 fire and 54 move a lane (53 tabular, 1 graph), the same 54 on both lanes; "every one passes today" | Counts HOLD; "every one passes" DOES NOT HOLD | Recounted: fired = moved = 54 on both lanes, with the same kinds. But 2/1 of the 54 are ACCEPTED, not passing (above). |
| 1c | L4n: 8 fire, 8 move (5 String against a golden INTEGER; 2 tabular and 1 graph Boolean against a golden text column) | HOLDS WITH CONDITIONS | Recounted; all 8 were PASS. It checks four pairs only (RV:260-268). It does not check, for example, Boolean against an integer column, or a date against text. The 5 String/INTEGER cells are the meaning register row S484 (provisional) gives legend-engine's edition (a String over an INT column is read bare), and the `ours` javadoc names the case (RV at 88ad08d1, :415-418). So strict L4n fails a ruled meaning, not a leak. |
| 1d | Round 1's 36 graph moves came from the JSON carrier | HOLDS WITH CONDITIONS | `Json.parse` reads every decimal token as a BigDecimal (`core/.../sql/Json.java:235-243` at 88ad08d1). Round 1's check compared that class with the golden (RV:784-790). All 36 logged `L4-graph-kind Decimal/golden-Float`. None fires L4a in round 2, and `base3` shows undeclared keys only in 2 other tests. The sampled declared types are Float (`Trade.quantity`, `OrderPnl.pnl`). Limit: a declared type that passes the check is not logged, so a Number property would be silent too. Two facts the record leaves out: (i) the 1 graph mover, `testSqlRealiasViews`, is NEW (not among round 1's 117), because the carrier hid it (BigDecimal against DECIMAL); (ii) `testAllWithJoinToView`, one of the 36, still moves, under L4n. |
| 1e | The 27/40 declared-Number moves are gone | HOLDS only as "excluded by definition" | They are tabular typed values (`L4-tab-kind Float/golden-Decimal/declared-Number`), not the JSON carrier: the same H2 DECFLOAT pattern as the 53. One more Number test went too, the "mixed" `testPercentileWindowFunction`. The reconciliation is 117 - 36 - 27 - 1 + 1 (new) = 54. Under lite's equality rule a Number column takes the type it holds (Float), so the narrow form leaves these out by choice, not on evidence. |
| 2a | L9: 6 strict runs a lane, 0 moves | HOLDS WITH CONDITIONS | The 6 runs that switch off L9 alone (round 1's subset run and the 5 full runs) move 0 on both lanes; recounted. The record lists 7 runs ("all-strict, subset, 5 full") and says all moved 0. In fact the all-strict run moved 9 of the 36 L9 tests, through other leniencies, so it is no L9 witness. The 5 repeats used the same settings over tables of 7 to 12 rows. The thread variation the round 1 audit asked for was not tried (`run.sh`). |
| 2b | 21 of the 36 rest on arrival order over contents Pure leaves undefined, by shape | DOES NOT HOLD as classified | `l9Shape` takes "sorted" from `facts.ordered()`, which means the chain ENDS in a sort (`SqlReplayReferee.java:74`), not that the page's input is sorted (RV:1361-1379). Read against the sources, 7 tests are in the wrong row (table below). Corrected count: 22 undefined, 13 defined, 1 unknown. "Ties only inside the page" is really "a tie anywhere in the population" (RV:1376-1378). |
| 3a | A product query reaches `relationalSqlRead`'s inline branch and plans a Constant of lite's SQL text; without the filter it plans a database read | HOLDS on code; output NOT CHECKABLE | The path is: `PlanMaker.java:125-129` -> `ProductStatements.inline` (:233) runs the splice -> RES:490-511 -> `ProgramFrames.java:384-388` -> `ProductStatements.constant` (TypedCString -> Constant). Without the filter, RES:490-494 returns null and `activitiesRowsRead` (RES:410-438) handles the read. The probe's output is not committed, and the record's pointer "`round2/purev1`" names no file (`purev1.log.gz` is round 1's). |
| 3b | "The product answers one question two ways" | HOLDS WITH CONDITIONS | The two plans differ in shape only. Both texts come from `PlanAllocations.activity(...).sql()` (`PlanAllocations.java:74-81`, and :215-230 for the rows), so the answers agree by construction. Comparing the two answers, which the round 1 audit asked for, was not done. |
| 3c | Of the 22 tests, the 11 (DuckDB) or 12 (H2) decided passes are all verdicts on lite's own SQL text | HOLDS WITH CONDITIONS | From the sources, 5 on DuckDB and 6 on H2 compare two lite texts (`assertEquals($a->sqlRemoveFormatting(), $b->...)`, `assertFalse(... == ...)`), and 6 read one lite text (`contains('hello'/'max'/'count'/'place')`). The moved sets were recounted. "Decided" means the body cannot be planned without the arm: it fails with `class query under TypedMap is not resolvable yet`. The arm does not change any verdict. |
| 3d | "Of the other 10 (DuckDB) or 9 (H2) firing tests, 7 fail on the base either way" (edited in round 2's commit) | DOES NOT HOLD | The others are 11 and 10: 8 and 7 fail on the base either way, and 3 pass either way. Round 2's own §3 list gives 8 on DuckDB. |
| 4 | Spike 2: 0 disagreements, but no seed statement is a query | HOLDS | 148 statements planned (CREATE 36, DROP 23, INSERT 88, DELETE 1), all `query=false`. 116 ran, all `answered=false query=false`. No DISAGREE or partial key. `isSingleQuery` never answered true in the corpus, so a function that always answered false would pass the same test. "2 memoized" is inferred from 12 seeds against 10; it is not logged. |
| 5a | L8 strict over the 8 page tests moves 0 | HOLDS, but proves nothing | None of the 8 has `L8-collapse-available`: the collapse removed no row on the page path. So the run says nothing about L8 there. |
| 5b | Four methods have no caller at 88ad08d1 | HOLDS WITH CONDITIONS | `tdgChainedReplay` and `transcriptRows` have no caller. `multisetCompare` and `goldenWithTemps` are called only from the dead `tdgChainedReplay` (RR:391-392). So all four are dead, but only two literally have no caller. |
| 5c | C9: core names the corpus helper's FQNs and the harness reads them back | HOLDS | RES:517-519; `SqlTextReferee.java:44`; `SqlTextVerdicts.java:131`. |
| 5d | The plain rosters are unchanged; graph-population (`gpop`) firings 0; 2 tests have undeclared graph cells; seeds 12/10; statements 148/116 | HOLDS | `base`, `base3` and round 1's `base2` are equal test by test. `gpop` never fires. The undeclared lines appear only in `base3`. |
| 5e | The 53 are in groupBy, map, projection::aggregation, tds::groupBy, embedded testGroupBy*, divide and round | Incomplete | The list leaves out `projection::testGroupByWithWindowSubset` and the two `projection::view::*GroupBy` tests. |

### L9: the misclassified tests (read in legend-engine's sources)

| Test | Record's row | The source | Contents defined? |
|---|---|---|---|
| `tds::tdsRename::testChainedRenameColumns` | unsorted chain, "No" | `limit(10)` over 7 rows: the page is the whole population | Yes |
| `tds::tdsRestrictDistinct::testRestrictDistinct_NoOptimization_NotAfterProject` | unsorted chain, "No" | `take(1000)` over 7 rows | Yes |
| `postProcessor::cteExtraction::testSingleSubQueryFromOperations` | unsorted chain, "No" | the population is empty (page 0, population 0) | Yes |
| `projection::drop::testSimpleNested{Drop,Slice,Take}` | sorted, ties inside, "Yes" | `drop(5)` / `slice(1,5)` / `take(5)` of an UNSORTED projection, with the sort after | No |
| `tds::tdsProject::testFilterAfterLimit2` | sorted, empty page, "Yes" | `limit(3)` with no sort before it. The test's own comment: "undefined (because there is no sort before the limit)" | No |
| `projection::drop::testSimpleNested*AfterConcatenate` (3) | sorted, tie at the boundary, "No" | a page of an unsorted `concatenate`, with the sort after | No (right answer, wrong reason) |

One more fact for the L9 ruling: `pageMembership` never compares our page's rows. It checks only that the two pages are
the same size and that every golden row is in our population (RV:1384-1400). On the 13 defined pages, a wrong page of
the right size would pass.

## What the user must rule on

1. **L4 (number type).** The golden's DECIMAL comes from H2 2.1 typing SUM and AVG (DECFLOAT). The repository already
   accepts that as `h2-decfloat-avg`. A strict L4a would fail lite on 52/53 passing tests for the referee database's
   typing, not for a lite error. The choice is one of three:
   - keep the leniency as a registered row;
   - compare values in our declared type, form (b);
   - accept the failures.

   Also rule whether a column declared Number is judged by the type it holds, as lite's equality rule says. The narrow
   form leaves out 28 tests on DuckDB and 41 on H2 by definition.
2. **L4n.** Do the 5 String-over-INTEGER cells stand under register row S484 (provisional)? Do the 3 text-Boolean
   cells need a register row?
3. **L9 (batch 131's "fix").** About 22 of the 36 pages have contents Pure leaves undefined; 13 are defined.
   Membership as written never checks our own page. One candidate rule:
   - the strict compare where the contents are defined;
   - membership, plus "our page is in our population", where they are not.
4. **`sqlProducerCall`.** Do the 11/12 passes that check lite's own SQL text (two lite texts equal, or a lite text
   containing a word) stand under CP-4, which says upstream's SQL text is never promised? Keep the arm as a lite-text
   check, or delete it and let those tests refuse.
5. **`relationalSqlRead`.** The product's query door answers the filtered `activities` read as a planned constant, and
   the unfiltered one as a database read of the same text. Keep the branch, or delete it so that both read the rows?
   Separately: should core keep naming the corpus helper's FQNs (C9)?
6. **Slice D.** Accept `isSingleQuery` with its limit named (it has never seen a query seed), or require a planted
   query seed first.

Corrections the record needs, none of which is a ruling:
- 54 = 52/53 passes plus 2/1 accepted tests;
- round 1's 410/408 = 404/403 passes plus 6/5 accepted tests;
- L9's "6 runs" names 7, and the all-strict run moved 9 of the 36;
- spike 5's "other 10/9, 7 fail" is 11/10 others, 8/7 failing;
- the L9 shape table (above);
- the missing `round2/purev1` file and the uncommitted probe output.
