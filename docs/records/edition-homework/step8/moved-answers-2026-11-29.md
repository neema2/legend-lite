# Step 8: every answer that moved on 2026-11-29

*The standing rule of this work: a recorded answer that moves is read, explained and brought to the user. This file
is the table for the batch of 2026-11-29 (the burn-down list's A3, A5 to A9, B5 and the plain sort of a printed
list). The five recordings were run on `2fb80f62`; the fixes below are in `6199463a`.*

## What moved, as first recorded (`2fb80f62`)

PCT's channel B (DuckDB, SQLite, H2), PCT's legend-engine lane, pure/v1 and the edge cases: **no file moved**.
The relational corpus: two files.

| Test | Lane | Before | After | Why |
|---|---|---|---|---|
| `groupBy::testGroupByPercentile` | H2 | FAIL | PASS | the golden holds `Firm X\|290.5\|320.0\|246.25`; H2's cast wrote `290.50` and `246.250`. The row's text is now printed in Java from the typed value |
| `tds::groupBy::testTDSGroupByPercentile` | H2 | FAIL | PASS | the same, `292.5` against H2's `292.50` |
| `projection::view::testViewWithGroupBy` | H2 | FAIL | PASS | the golden holds `Account 1,100.0`; H2's cast wrote `1E+2` |
| `projection::view::testAssnToViewWithGroupBy` | H2 | FAIL | PASS | the same |
| `tds::tdsWindow::testPercentileWindowFunction` | H2 | FAIL at its third assert | PASS, and its six later asserts are reached and pass | the golden holds `22.0`; the same |
| `mapping::subType::testProjectSubtype` | both | PASS | refused by name | a defect of the batch: `rows->map(r \| $r.getNullableString(c))` is a list of values, whose empty cells drop; it was read as a row's text |
| `projection::enumeration::testProjectionWithEnumQualifierParameter` | both | PASS | refused by name | a defect of the batch: `$tds->columnValues('gsn')->makeString(',')` prints an empty cell as `TDSNull`; it was read as a typed getter's cell, where an empty one is refused |
| `postProcessor::cteExtraction::testCorrelatedSubQueryIsolationStrategy` | DuckDB | PASS | FAIL | `assertEquals($a.values->toCSV(), $b.values->toCSV())` over one query run two ways: each printed table arrived in its own statement's order |
| `tds::tdsConcatenate::testConcatenateWithJoin` | DuckDB | PASS | FAIL | the rows' texts joined, over a table sorted by one column: the ties (`Hill\|John`, `Hill\|Oliver`) arrived in the database's order |

## What was done (`6199463a`)

| Test | Fix | Now (run alone on both lanes) |
|---|---|---|
| `testProjectSubtype` | a cell with no print of its own is a value: a row's text only where the test prints it (in a `+` run, or joined) | PASS |
| `testProjectionWithEnumQualifierParameter` | a joined cell prints `TDSNull` where empty, as the join's SQL did | PASS |
| `testCorrelatedSubQueryIsolationStrategy` | two printed tables, one at least in no defined order, compare their lines as a multiset: register S131's rule for a rendered text's lines, which the door applied only against a literal golden | PASS |
| `testConcatenateWithJoin` | left as written: a row's text over a table the program sorts, under an assert that reads the order, keeps the list's statement (the burn-down list's A12) | PASS |

So the batch's net effect on recorded answers is the five H2 tests that now pass. That is to be confirmed by the next
full re-recording, which also carries the plain sort of a printed list, the deletion of the product's rendered-text
judgment (A4) and the database's own cast at legend-engine's door (B1, B7).

## One thing learned

The side's own table statement and the list statement the test wrote do not order rows the same way where a sort
leaves ties: the list orders by the sort's keys and then by each row's place; the table by the keys alone. Nothing in
the print rule says which a printed side should read. It is recorded as A12, with the question for the user.
