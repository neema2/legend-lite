# Step 8: where upstream's test bodies print (a census, 2026-11-29)

*Measured for three items of the burn-down list (`BURNDOWN.md`): A6 (unordered printed tables the door left as
written), B5 (a row's values printed in test code) and D1 (the texts only legend-pure writes). The user, 2026-11-29:
"B5 measure it, seems better in java what do you think"; of D1: "pure functions that print well specified things that
are cheap in SQL are fine, it's the whole 'try to print a float like java in SQL' that I'm really trying to get rid
of".*

## How it was measured

A temporary probe, never committed (its source: `print-census-probe-source.diff.txt` beside this file), on
`claude/edition-step8` at `1c2053fd`:

- in the test-body door (`edge/UpstreamPrints.marked`), over each body as the door reads it: every assert's sides,
  each read as the door reads a print; and inside a side that is no print, every print, every row-values join
  (`$r.values->makeString(...)`) and every cell text (`$r.get('c')->toString()`), with the functions it stands under;
- in `edge/EdgePureOnlyTexts`, one line each time one of its five texts is composed.

Each line carried the running test's name and went to a file. Runs: the whole relational corpus on DuckDB
(`bazel run //spec:corpus_one -- duckdb host`, 2,613 tests), PCT's channel B on DuckDB (five suites, 431 tests with a
print) and PCT's channel A on DuckDB (five suites). The corpus admits each body twice, so its lines were halved (every
line had an even count).

## The relational corpus (2,613 tests)

| What | Sides | Tests |
|---|---|---|
| A print that is an assert's own side (the print rule's item 1) | 439 | |
| ... of a table whose row order the program does not define | 165 | |
| ... ... made an order-free compare of its lines (register S131: `assertEquals` against a literal golden) | 133 | |
| ... ... **left as written until now** (A6) | **32** | 20 |
| A row's values joined in test code, `rows->map(r \| $r.values->makeString(sep))` (B5) | 308 | 296 |
| A row's text written from single cells and literals, `$r.get('a')->toString() + ' ' + $r.getString('b')` | 42 (and 4 more whose cell is a Float's `toString`) | 24 |
| A print outside any assert (`println`) | 19 | |

No assert in the corpus carries a message beside a print, and none is an `assertNotEquals`: every one of the 794
sides counted stands in a two-argument `assertEquals` (516), `assertSameElements` (275) or `assert` (3).

**A6's 32.** 22 are a `toCSV` and 7 a `toString` under an `assertEquals` whose other side is not a literal text, 3 a
`toCSV` under `assertSameElements`. None is the shape the user ruled on ("an `assertEquals` that carries a message");
that shape and `assertNotEquals` do not occur. They were left as written because the read before the body could arrive
in another order than the body's own statement; with one statement a side there is one order, so they are printed
like any side (built with this census, `UpstreamPrints.markedStatement`).

**B5's 308.** Where the join stands:

| Where | Sides |
|---|---|
| the side itself (246), or through a `let` (7) | 253 |
| joined once more into one text (`->makeString(sep)` 33, `->joinStrings(sep)` 2) | 35 |
| under `sort()` (11 the side, 5 then joined, 1 after `removeDuplicates`) | 17 |
| under `forAll(... contains ...)` | 3 |

What the rows hold (314 sides, counting the 6 under `println`):

| A column of type | Sides that hold one |
|---|---|
| String | 280 |
| Integer | 153 |
| Float | 17 |
| Number | 5 |
| Boolean | 12 |
| Date (the abstract type) | 6 |
| StrictDate | 4 |
| an enumeration | 5 |
| DateTime | 0 |

154 of the 314 hold a column that may be empty, which upstream prints as `TDSNull`. So the user's worry ("the .values
can have floats or dates so java is only sane way to be sure") is 22 sides for a Float or a Number and 10 for a date;
the `TDSNull` word is the larger share. Upstream's goldens show both: `'TDSNull|7.0|7.0|7.0'`,
`'2014-12-05,2,33.49999999999999'` (testGroupBy.pure).

Separators: `','` 173, none 92, `', '` 19, `' '` 17, `'~'` 12, one three-argument `makeString('[', ', ', ']')`.

**The 42 cell texts** are almost all a `+` run inside the row's lambda (39), over String (20), Integer (12) and
enumeration (9) cells, 10 of them over a cell that may be empty.

## PCT

Channel B on DuckDB (the bodies as legend-pure's own tests): 445 prints are an assert's own side (425 an ordered
relation's `toString` against a literal golden, 6 an unordered one, 14 a literal Float's `toString` under
`assertEq`). No row-values join, no cell text, no print left inside a side.

## D1: the texts only legend-pure writes

| Text (`edge/EdgePureOnlyTexts`) | Corpus | PCT channel B | PCT channel A |
|---|---|---|---|
| `format`'s zero padding (`formatPadded`) | 0 | 1 test: `format::testFormatIntegerWithZeroPadding` | reached (2 statements) |
| `format`'s `%r` (`formatR`) | 0 | 1 test: `format::testFormatRepr` (a String and a DateTime) | reached (a String and a DateTime) |
| an instance's `toString` (`instanceText`) | 0 | 1 test: `toString::testPersonToString` | reached (1 statement) |
| `toRepresentation` of a value (`representationOf`) | 0 | 0 | 0 |
| a user's `toRepresentation` (`representation`) | 0 | 0 | 0 |

Three tests in all of channel B reach them, and channel A reaches the same three texts (its lines carry no test's
name). Two of the five, a value's and a user's `toRepresentation`, were composed by no corpus or PCT test on DuckDB. By the text rule the user proposed and this record's answer to it (the
burn-down list's D1), all five are formats the function itself defines and stay in SQL; none prints a Float as Java
does (a Float inside `%r` or `toRepresentation` has been lite's own text since 2026-11-26).
