# The honest-verdicts spike (2026-12-05)

A measurement only: nothing here lands. The question (the orchestrator, on the user's "make verdicts honest, converge
structure - do we need to do some spikes first on verdict so we know what we're doing?"): if each place where a verdict
is looser than the product's own equality is tightened, which passes move, and is each move a product defect, a harness
artifact, a ruling, or unknown?

Branch `claude/honest-verdicts-spike-f4703r` (from 4e74d59d, PR #150's landing commit). Every switch is a system
property, off by default; the diff is the branch's three commits (497a2e96, 44c1e9ec, 37e8ba36): 10 files, +138/-8.

## The answer, one table

Movers by tightening and lane, with how many fall in each class. Every switch at baseline (all off): corpus 2282 pass /
276 fail; PCT channel A (`//pct:pct_duckdb`) green; channel B green.

| Tightening | PCT channel A | PCT channel B (pure edition) | Corpus, DuckDB |
|---|---|---|---|
| **T1** the referee's `norm` keeps the type | not applicable (no referee) | not measured (see T1) | **123**: 113 harness artifact, 7 ruled, 3 switch artifact, **0 product defect** |
| **T2** in order where the query defines one | not applicable | **0** `[ord]` leniencies in `TdsCompare` | **1**, ruled (S131; the switch over-reached). 8 ordered chains with unmappable keys all agree in sequence. Counted only: 106 unordered chains differ in sequence (free under S131) |
| **T3** empty matched against empty is unwitnessed | not applicable | not measured | **75**, all unwitnessed and none wrong: 27 not seeded, 38 a filter that selects nothing, 7 relative to today, 3 other. **0 product defect** |
| **T4** an expected failure matched exactly | **21** text drift (of 22 pins; 1 is already exact) | **4** text drift | **50** text drift |
| **T5** the answer bridge loses nothing | null **28** harness artifact; trim **23** ruled (S118); decimal **0** (vacuous) | not applicable | not applicable |

**No tightening found a product defect.** Every mover is the harness's own looseness or a ruled difference. The places
where the looseness hid real ground are listed under each tightening, and "What it would take" at the end says what an
honest verdict needs in each place. Every mover is a row of `movers.tsv`.

## T1: the referee's `norm` drops the type

**(a) The claim, verified.** `RefereeVerify.norm` (`spec/src/test/java/com/legend/harness/RefereeVerify.java`, the
switch's `normLoose` is the old body) spells every number by its decimal digits (`new BigDecimal(v.toString())`), every
Boolean by its text, so `1`, `1.0D` and `1.0` (a Float) are one spelling, and a Boolean `true` equals the String
`'true'`. Both sides go through it: the golden's JDBC cells and our typed cells (~588-599, 750-760, 795, 817, 1129, 1289,
1341). The switch (`-Dhonest.t1=true`) prefixes a family: `bool`, `exact` (Integer, Long, BigInteger, BigDecimal),
`float` (Double, Float), `date`, `datetime`, `string`.

**(b) The movers: 123.**
- **77 harness artifacts on the tabular path:** H2's JDBC class is not the Pure type, and ours matches our own declared type.
  - 50 have a column declared `Float`. Ours is a Double; H2 gives a DECIMAL or DECFLOAT. Example: `calendarAggregations::testCwValue`, a `sum` of `fteFactor : Float[1]` over a `DOUBLE` column: H2 2.1's arithmetic returns DECFLOAT (the referee's comment at ~1411 already names it).
  - 24 have a column declared `Number`. By the equality rule's "a type only a column gives", it takes its column's type; the column is DOUBLE, so ours (Double) is right.
  - 2 have a column declared `Boolean`. legend-engine's SQL writes `'true'` as text and H2 returns a String; ours is a Boolean.
  - 1 is a page population: H2 `SUM` gives exact 345 where ours is declared Float.
- **36 harness artifacts on the object-graph path.** Our side is read back from the graph's JSON
  (`flatObjects`, `com.legend.sql.Json.parse`: integers become Long, decimals BigDecimal), so on this path ours can never
  be `float`. Example: `query::filter::lessThan::testLessThan`, where `simple::Trade.quantity : Float[1]` reads as
  exact 25. The probe run (37e8ba36) shows the same Float columns on the tabular path carry a Double
  (`cols=[TradeID:Integer, Quantity:Float, ...] row0=[Long, Double, ...]`). So the type is lost in the referee's JSON
  carrier, not in the product.
- **7 ruled:** rows of `duckdb-accepted-roster.txt` (engine-store-arithmetic h2-decfloat-divide and avg, and two
  engine-golden-defect rows). The accepted divergence is the same; its stored witness is the untyped spelling, so the
  prefix misses it.
- **3 switch artifacts:** an enum or discriminator decode keyed on the spelled cell, which the prefix still breaks
  (`testNestedCaseFlattensToSingleCase`, `testNestedIfFlattensToSingleCase`,
  `testConsistencyWithNullsInColumnToColumnComparison`). They pass at baseline, and the decoded names match. The first
  decode path is fixed in 44c1e9ec; this second one is not.

**(c) Rulings.** Tightening contradicts no ruling, but done this way it is wrong. The golden's family is H2's choice
(DECFLOAT arithmetic, text Booleans), not Pure's, so a typed compare against H2's JDBC classes fails 113 right answers.
An honest T1 compares ours against the type the PURE expression declares: on the tabular path the frame already carries
it (`Column.pureType`), and on the graph path the declared property types must reach the referee.

## T2: order

**(a) The claims, verified.**
- The corpus referee compares an ordered query in order with ties grouped (`orderedVerdict`; S131).
- An ordered query whose sort keys cannot be mapped is compared in sequence (`ORDERED_IN_SEQUENCE`), falling back to a
  multiset on a difference (`ordFallback`, both branches).
- A page is checked by membership alone: the golden page must be a subset of our unpaged population (`pageMembership`,
  ~1110-1131).
- An unordered chain is a multiset (~683/836).
- Channel B: `test-runner/.../testexec/TdsCompare.java:72-82` is ordered when `j.sortedOrder()` and a row multiset
  otherwise, with `ordLeniency` counted under `LL_ORD_COUNT`. `compatibility/test-runner/.../compat/UpstreamTestBodies.java:96-130`
  rewrites to `assertSameElements` only for `OrderView.INCIDENTAL` sides.

**(b) The movers.**
- **Corpus (`-Dhonest.t2=true -Dhonest.t2count=true`):**
  - The `ordFallback` multiset is never used: the 8 ordered chains with unmappable keys all agree in sequence.
  - 1 page moves, `tdsRestrictDistinct::testRestrictDistinct_NoOptimization_NotAfterProject`: a `take(1000)` with no sort
    under `restrictDistinct`. Which rows a cut with no sort keeps is the database's choice, so comparing it in sequence
    was the switch over-reaching. RULED (S131).
  - Counted only: 106 unordered chains equal as a multiset differ in sequence. Their order is free under S131. None is a
    defect, and tightening them would contradict S131.
- **Channel B (`LL_ORD_COUNT`):** 0 `[ord]` leniencies in `TdsCompare.grids`. Not counted: the sides the door rewrites to
  `assertSameElements` (`rowsOrderFree`). A count of those is the open piece of T2 on channel B.

**(c) Rulings.** Only the `ordFallback` branch can be tightened, and it is already honest in practice: 0 uses.
`pageMembership` with a sort could compare the kept rows in order, but no page of this corpus shows it. Tightening
unordered chains or pages with no sort contradicts S131.

## T3: empty matched against empty

**(a) The claim, verified.** `MinimalCorpus.run()` prints `empty-match-only` and still reports PASS when every
refereed rows leg matched empty against empty. The switch (`-Dhonest.t3=true`) fails such a pass as UNWITNESSED.

**(b) The movers: 75.** All 75 are listed with the deciding file and line in `movers.tsv` (a subagent read each test
in the pinned legend-engine sources; its script is `scripts/t3reasons.py`). None asserts rows: every one checks only SQL
or plan text.

| Why the answer is empty | Count |
|---|---|
| The tables the golden reads hold no rows (e.g. the executionPlan tests have no setup; aggregationAware's setup fills one Calendar row; `differentPersonTable`, `otherFirmTable` and `orderPNL` are created and never filled) | 27 |
| Seeded, but the filter selects nothing (dates outside 2014-12-01..05, values not in the data, a `thru_z > '9999-12-31'`) | 38 |
| Relative to today (`today()`, `now()`, `firstDayOfThis*`, `mostRecentDayOfWeek`) over 2014 data | 7 |
| Other: the non-executable post-processor's `and 1 = 2` (2); a plan with free `${firstName}`/`${lastName}` parameters (1) | 3 |

No golden should have returned rows, so no referee seeding problem is shown. One order-dependent case surfaced:
`query::take::testLimitFilterInSequence` (a `top 1` with no sort, then `age > 25`) is empty only because H2 returns
Peter, 23, first.

**(c) Rulings.** None is contradicted, and none is a product defect: these passes are true but witness nothing. The
honest form is a third verdict, WITNESSED/UNWITNESSED, not a FAIL.

## T4: expected failures matched by a fragment

**(a) The claim, verified.**
- PCT channel A: the 22 expected failures in `LegendLitePCTReportProvider` match by substring (the switch,
  `-Dhonest.t4=true`, empties the list).
- Channel B: `ChannelBLedger.java:92` matches by `contains` on the full text.
- Corpus: the accepted roster's third field is a witness fragment (`MinimalCorpusTest`, ~245; the switch prints witness
  and full message).

**(b) The movers.**
- **Channel A, 21 of 22.** Only `testMatchWithMixedReturnType`'s pin is its full message. All 21 fail the same way they
  are pinned; the full message adds the assert's location and the interpreter's per-run ids (`@_0030heh`), so an exact
  pin of the identity tests cannot be written. One pin is weak: `testComplexClassToString` pins 16 characters
  (`actual:   '@_o1'`).
- **Channel B, 4.** The duckdb ledger rows pin `out of range`; the full messages are the same date-conversion errors.
- **Corpus, 50.**
  - Every full message is the failure its roster category names: test-data-generator text (19), the alloy body class
    (7), h2-decfloat arithmetic (9), golden defects (12), read-only reload (2), and unordered joinStrings (1).
  - 0 is a different failure.

**(c) Rulings.** None is contradicted, but an exact match is not possible as stated: run ids and locations change. The
honest form is the full message with those parts normalized away (the location and `@_` ids), not a fragment.

## T5: PCT channel A's answer bridge

**(a) The claim, verified.** `pct/.../extension/ValueBridge.java` does three things:
- it trims a DateTime's trailing zeros (`trimmedDates`, S118);
- it makes a to-one NULL empty and drops a NULL element;
- in `engineTDS`, it re-reads a Decimal column's numbers through JSON, where a fraction becomes a Float.

The switch (`-Dhonest.t5=trim|null|decimal`) throws where each loss changes the cells.

**(b) The movers.**
- **trim, 23, RULED (S118):** adjustBy*, parseDate*, dateFrom*, and max/min/greatest/least of DateTimes. The trim is
  S118's "closest text to legend-pure's" ("the user may rule otherwise").
- **null, 28, harness artifact:** every one is a to-one `[0..1]` answer whose empty the database returns as SQL NULL:
  head, first, last, max, min, greatest, least, corr, covar and coalesce of an empty input; testGet;
  testRepeatStringNoString; testSplitPartEmptyString; testSortEmptySet; testReverseEmpty. NULL is the product's carrier
  for an empty `[0..1]`. No NULL element of a collection is dropped.
- **decimal, 0, vacuous:** no PCT relation test has a Decimal column, so the loss is unmeasured, not absent.

**(c) Rulings.** Tightening the trim contradicts S118. The null mapping is right as it stands. The decimal re-read
cannot be judged by this corpus: it needs a test with a Decimal column.

## What it would take

1. **T1:** compare ours against the declared Pure type, not H2's JDBC class. Carry the graph path's property types to
   the referee. Decode before prefixing (the second decode path). Re-spell the accepted roster's witnesses.
2. **T2:** count the door's `assertSameElements` rewrites on channel B. The corpus side is already in order wherever the
   query defines an order (0 fallbacks used).
3. **T3:** report UNWITNESSED beside PASS (75 corpus tests today). 34 of them could be witnessed by seeding data the test
   never inserts; that would be a harness change, not a product one.
4. **T4:** pin the full message with locations and run ids normalized, in all three places.
5. **T5:** a PCT case with a Decimal column, to make the decimal check mean something.

## How to re-run

- **Corpus:** the host pass is a build action, so the switches are run by re-running its params file by hand
  (`scripts/corpus-switch-runs.sh`, the params in `scripts/corpus-host-pass.params`). Run them from the execroot with
  the remote JDK 25, after `bazel build //spec:spec_tests_lib //spec:claims //spec:source_tree //spec:generators
  //spec:imports_generator //test-runner:body_probe //compatibility/test-harness:referee_backend
  //core:lean_sql_baseline_lib`, and with every `external/` path in the params made absolute. Each switch is one
  `-Dhonest.*` flag added to the params. One run takes about 2 minutes.
- **PCT channel A:**
  `bazel test //pct:pct_duckdb --cache_test_results=no --keep_going --local_test_jobs=2 --test_env=JAVA_TOOL_OPTIONS=-Dhonest.<t4=true|t5=trim|t5=null|t5=decimal>`
  (each run's `COMMAND` and JUnit XML are in `logs/pcta_*`).
- **Channel B:** `bazel test //pct:pct_channel_b --test_env=LL_ORD_COUNT=1 --cache_test_results=no`.
- **Classification:** `scripts/pctmovers.py`, `scripts/t1class.py` then `scripts/t1final.py`, and `scripts/t3reasons.py`.
- **Logs:** `logs/corpus_*.fails-and-honest.log.gz` holds each run's FAIL and `[honest]` lines and its tally; the corpus
  T1 log is the final run's (37e8ba36).
