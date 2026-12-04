# How strong is a referee MATCH? (measure only, base `6e8cd3b0`, both corpus lanes)

The SQL-text replay referee (`spec/src/test/java/com/legend/harness/ReplayReferee.java`, comparison in `RefereeVerify`)
answers MATCH when the golden SQL's rows on the reference H2 equal ours. These counts give the size of each side for
every verdict.

## How it was measured (a temporary print, reverted)

At `6e8cd3b0` in the build tree only, I applied 9 lines (the script `refprobe_apply.py.txt`, kept beside this record in `referee-match-strength/`) and reverted them with `git checkout --` after the run.
Nothing was committed:
- `RefereeVerify`: a `static final int[] PROBE` beside `verdict(String)`. `PROBE[0..1]` takes the golden's and our row
  counts at the two comparison points: in `goldenGraphCompare` just before `if (populationObjs != null)`, and in
  `goldenRowsCompare` just before `if (facts.population() != null)`. `PROBE[2..3]` takes the population size and a
  page-membership flag at the top of `pageMembership`.
- `ReplayReferee`: `PROBE` reset before `verify1` (in the 8-argument `verify`, the "verify8" outcome) and before
  `verifyPlan0` (`verifyPlan`). One `[refprobe]` stdout line after each, with the test, the outcome, the counts and the
  detail.

The run with the probe gave the same lane results as the baseline (DuckDB pass 2277 / fail 279 / skipped 7; H2
2148 / 414 / 7) and the same referee outcome counts (DuckDB verify8 MATCH 1594, DIVERGED 13, DECLINED 28, verifyPlan
MATCH 4; H2 1556 / 11 / 28 / 4).

**27 MATCHes on each lane never reach the comparison points.** They are `goldenGraphCompare`'s early return
(`if (objs.isEmpty())`: our side has 0 instances and the golden has 0 data rows, so `return null`, a MATCH). They count
below as 0-row matches.

## 1. MATCH by row count (the larger of golden and ours)

| Lane | MATCH verdicts | 0 rows (both empty) | exactly 1 | 2 to 5 | more than 5 |
|---|---|---|---|---|---|
| DuckDB | 1598 | **120** | 335 | 777 | 366 |
| H2 | 1560 | **120** | 335 | 746 | 359 |

By distinct test, each test counted once at its LARGEST matched row count:

| Lane | tests with a MATCH | 0 | 1 | 2 to 5 | more than 5 |
|---|---|---|---|---|---|
| DuckDB | 1475 | **110** | 311 | 707 | 347 |
| H2 | 1441 | **110** | 312 | 680 | 339 |

One MATCH on each lane has golden rows different from ours (a collapsed golden fan-out or a page). Every other
MATCH has equal counts.

## 2. Tests whose every referee verdict is a MATCH on zero rows

**110 on each lane, the same 110** (`referee-match-strength/referee-zero-row-tests-<lane>.txt`).
`referee-zero-row-tests-<lane>-detail.tsv` gives, for each one, the number of referee verdicts, the number of asserts
in the lane's per-assert ledger, the assert kinds, and the lane outcome. In **68** of them the ledger has no more
asserts than referee verdicts, so nothing besides an empty-vs-empty replay is likely to have judged them. In the other
42 at least one more assert stands beside the referee's. 3 of the 110 fail in the lane anyway, on another assert.

The ledger does not record what decided each assert (a literal compare, text, or the referee), so "68" is a count
match and not a proof. Telling them apart exactly would need a new instrument, which the brief did not ask for.

## 3. Page-membership verdicts

45 on each lane, all MATCH. 8 have an EMPTY page (golden 0 rows and ours 0 rows), and those are among the 120 above.
1 has an EMPTY population. Details per verdict are in `referee-verdicts-<lane>.tsv` (column `page_membership`).

## 4. DIVERGED and DECLINED, one line each

`referee-diverged-declined-<lane>.tsv`: outcome, kind, test, row counts and the detail (cut at 500 characters).
DuckDB has 13 DIVERGED and 28 DECLINED; H2 has 11 DIVERGED and 28 DECLINED. H2 lacks two of DuckDB's DIVERGED tests,
`testToSQLStringSplitPart` and `testAggToManyWithAverage`. The 28 DECLINED are identical on both lanes: 8
datediff-to-now (two instants) and 20 golden executions that fail on the reference H2 (missing schemas or tables, and
legend-engine's unspaced `select"root"` text).

## 5. Passing on text alone

The run counts tests, not asserts, and no assert-level count exists. Its summary (`[corpus2] text-decided-tests`)
gives the same on both lanes: **rows-underivable 17, oracle-declined 28**, which is 45 tests decided by the text
where the referee could not replay. The strength census (`[corpus2] strength`), per passing test: DuckDB LITERAL 803,
DIFFERENTIAL+literal 1208, DIFFERENTIAL-only 246, CARDINALITY 20; H2 694, 1187, 247, 20. DIFFERENTIAL is "a referee
row verdict matched". No new instrument was built for this item.

## Files (`referee-match-strength/`)

- `referee-verdicts-<lane>.tsv`: every referee verdict, with the test, the kind, the outcome, the golden and our row
  counts, the population and the page flag (-1 marks the graph early return, both sides empty).
- `referee-zero-row-tests-<lane>.txt` and `-detail.tsv`: item 2.
- `referee-diverged-declined-<lane>.tsv`: item 4.
- `summary-<lane>.txt`: the analysis output.
