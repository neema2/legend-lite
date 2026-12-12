# Snowflake's #TS compile time: real or accidental complexity? (2026-12-11)

**The user, 2026-12-11:** "First thing we need to do is understand the sql and why it is so complex - is it real
complexity or accidental complexity? ... Usually we try to write the same sql by hand as lean as possible and then see
how close we can get lite to that hand written version."

## The answer for macd C: accidental, about 300 times

macd C is `macd(close[symbol = 'SPX'], m => 12, n => 26, s => 1) - macd(close[symbol = 'SPX'], m => 12, n => 26, s => 9)`
(show-ts.txt), the slowest gallery statement. It was measured on the account, 2026-12-11, in a scratch schema holding
the replay samples' `GALLERY_PRICES`, with the result cache off. `EXPLAIN` compiles and runs nothing.

| | SQL | levels | written out (nodes) | Snowflake compile | its run | answer |
|---|---|---|---|---|---|---|
| lite at main 5f08619 | 27,396 chars | 21 | 2,100,000 | **501.2 s** (EXPLAIN; 496.7 s again to run it) | under 1 s | 1,304 rows |
| written by hand, lean | 1,732 chars | 10 | 1,760 | **1.7 s** | 0.7 s | the same 1,304 rows, within 2.1e-14 of the series' scale |

The two answers were compared row for row on Snowflake, and on DuckDB against lite's own DuckDB SQL (3.2e-14 and
2.1e-14; the lanes allow 1e-9). "Written out" is `levels.py`'s measure: every column replaced by its definition through
every level below, which is what Snowflake's compiler does (the design of #240 measured this). Levels are the SELECT
scopes `levels.py` prints, counted the same way on both sides.

The lean SQL (`macd-C.lean.snowflake.sql`, made by `lean_macd.py`) uses lite's own closed form of the exponential
average, blocks of W rows and all. It is not a different algorithm.

## What is real

- An exponential average has no native function, and SQL here has no recursion. The closed form needs a row index, a
  running sum within each block, and the block before carried in: about four window levels an average. The hand version
  keeps all of them.
- macd's signal line is an average of a difference of two averages, so two averages stack: about eight levels. Real.

Depth alone is cheap: the hand version has 10 levels and compiles in 1.7 s.

## What is accidental, largest first

Snowflake's compile cost grows with the number of read paths from the top to each column, multiplied level by level.
Each extra read of a column inside an expression multiplies everything below it. Lite's macd C reads the signal line's
input (`df`, 10,200 nodes written out) about 100 times over, where the hand version reads it twice.

1. **The row index reads the value** (the library's `ewmaFrom`: `n` is `count(v)`, and `k` is
   `if(v isEmpty || n - 1 - at < 0, [], n - 1 - at)`). Every column built from `k` (`blk`, `pos`, `u`, `has`, `c`, the
   output) carries `v`'s whole definition along. In `t31`, `u` reads `v` 4 times and `n` 6 times. The hand version's
   index is `ROW_NUMBER()`, which reads no value. That is the same index only on a line with no missing value, as
   here: the hand version drops the NULL closes at the source (`WHERE ... close IS NOT NULL`), while the library's `k`
   counts the values seen so far, so that a row with no value gets no index and stays (the NULL-skipping the recursion
   section lists as needed). Taking the value read out of the library's index needs another way to skip them.
2. **Duplicated reads inside one expression.** These are written so in the library:
   - `pos` is `k - blk * W`, and `blk` is `floor(k / W)`, so `k` is read twice;
   - `u` reads `v` and `sv`, the same column when the seed is the value;
   - the output is `if(c isEmpty, A, A + B·c)`, so `A` (which reads `s` and `pos`) is written twice;
   - its `if(k isEmpty, [], ...)` reads `k` again.

   The output reads `pos` 3 times, `s` twice and `c` twice.
3. **Redundant NULL guards from Pure's multiplicities.** `a - b` over two optional values is written
   `if(a isEmpty || b isEmpty, [], a->toOne() - b->toOne())` (`SqlToPure.strict`), lowered to
   `CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE a - b END`. SQL's `a - b` is already NULL there, so the guard doubles
   the reads for nothing. Measured: dropping just the 2 such guards in macd C halves its written-out size
   (2.1e6 to 1.05e6). The library's own `isEmpty` guards are the same pattern.
4. **The same work twice.** The two `macd` words compute the same two averages of the same line (`em`, `en`), each in
   its own subtree (`t4`..`t16` and `t19`..`t37`), and then join them on the date with an as-of `CASE`. The hand version
   computes them once, side by side. This doubles the width, not the exponent.
5. **Constants not folded.** `CAST(11 AS DOUBLE) / CAST(13 AS DOUBLE)`, `CEIL(-60.0 * LN(2.0) / LN(...))` and
   `1.0 - d` are each written 4 to 8 times an average (72 copies of the two decays). This is text size, not the exponent.

## Beyond macd C

`gallery-written-out-sizes.tsv` lists every gallery statement's written-out size, levels, characters and `IS NULL`
count on Snowflake. The exponential-average family leads: macd C 2.1e6, exponential-volatility C 1.4e6, macd B 8.4e5,
exponential-volatility A 6.4e5.

ramp C (`sharpe_ratio(close, w => 63, r => 10)`) and volatility B compile slowly with small written-out sizes (16,500
and 14,600): ramp C in 111.1 s by #240's A/B and 213 s in the replay of TS_DECISIONS row 18b (109.2 s below),
volatility B in 20.4 s by #240's design. There, #240's design measured another cause: the periods-a-year value (a CASE
reading the dates' gap 13 times, one value per line) recomputed for every row inside window arguments. Taking the window
argument down to one column took volatility B's level from 5.6 s to 0.2 s. Ramp C's lean hand version is in its own
section below; volatility B has none yet.

## How it was measured

- **Lite's SQL:** a temporary probe test, never committed, compiled every show-ts.txt statement against the replay's
  model with a Snowflake and a DuckDB connection and wrote each plan's SQL. The gallery's 215 statements come to
  845,276 characters on Snowflake, as #240 recorded.
- **The written-out size:** `levels.py` (sqlglot 30.40). The lean files read columns without naming their table, so
  they are measured with `--qualify` (`python3 levels.py <file> --qualify`); lite's SQL names every table and needs
  none. `macd-C.lite.levels.txt` is its output for lite's macd C, with trailing spaces trimmed.
- **The pretty files:** `macd-C.lite.snowflake.pretty.sql` and `ramp-C.lite.snowflake.pretty.sql` are lite's SQL
  laid out for reading; they parse to the same tree as the raw files beside them.
- **The answers:** `compare.py` (DuckDB over `//datacube:ts_replay_samples`), and the Snowflake answers compared to each
  other.
- **The compile:** `EXPLAIN` on the account through the lane's credentials (`tools/cloud-lane-credentials.sh`), the
  compile read from `QUERY_HISTORY_BY_SESSION`; the scratch schema was dropped after.

## Would a recursive CTE help? (the user, 2026-12-11)

An exponential average is a recursion (`y = d·y_prev + (1 - d)·x`), so macd C was also written as one `WITH RECURSIVE`,
one row a step (`macd-C.recursive.snowflake.sql`, made by `rec_macd.py`). Measured the same day, with the result cache
off:

| macd C | Snowflake compile | Snowflake run | DuckDB run | answer |
|---|---|---|---|---|
| lite | 501.2 s | (compiles again: 496.7 s) | 32 ms | 1,304 rows |
| lean closed form | 1.7 s | 0.7 s | 8 ms | within 2.1e-14 of lite's |
| recursive CTE | 0.2 s | 0.8 s | 16 ms | within 3.3e-14 of lite's, and 2.7e-14 of the lean form's on Snowflake |

One synthetic line of N rows (one recursion step per row; whole statement, wall):

| N | Snowflake, lean | Snowflake, recursive | DuckDB, lean | DuckDB, recursive |
|---|---|---|---|---|
| 10,000 | 0.98 s | 0.74 s | 0.02 s | 0.1 s |
| 50,000 | 1.17 s | 1.93 s | | |
| 100,000 | | | 0.07 s | 1.0 s |

**What a recursive CTE gives:**
- Its compile is the smallest of the three (0.2 s): the recursion is a fence Snowflake does not write out.
- The average is exact, with no blocks.
- The SQL is a few lines.

**What it does not give:**
- It covers only the recursive family (`ewma`, `macd`, `ewmStd`, `smoothedMean` and with it RSI and ATR, the
  exponential volatilities), not ramp C's or volatility B's cause, nor the NULL guards every statement carries.
- On one long line its run grows by a step a row (DuckDB 1.0 s against 0.07 s at 100,000 rows). That is a single line's
  per-step cost. At the scale lanes' shapes, many lines at once, it is close (next section).
- ClickHouse caps a recursion at 1,000 steps by default (measured below); BigQuery, from its documentation, at 500.

## Recursion at scale, and composed as the library would compose it (2026-12-11)

`scale_lines.py`: one exponential average (span 26) over every line, at TS_SCALE's two shapes. The two forms' sums
agree (one total per form):

| shape | DuckDB, closed form | DuckDB, recursive | Snowflake (Small), closed form | Snowflake, recursive |
|---|---|---|---|---|
| daily: 2,000 lines × 5,040 rows (10,080,000) | 1.53 s | 1.52 s | 1.65 s | 2.02 s |
| minute bars: 100 lines × 98,280 rows (9,828,000) | 1.30 s | 1.75 s | 1.83 s | 5.85 s |

**Composed:** macd C as the library would compose it, three recursions chained (`em`, `en`, then the signal over their
difference) and joined on the row index (`macd-C.recursive-chained.snowflake.sql`). Snowflake compiled it in 0.4 s and
ran it in 0.6 s, the same 1,304 rows within 2.7e-14 of the lean form's.

**ClickHouse** (chdb 26.11, the embedded ClickHouse; the lanes pin 26.3): `max_recursive_cte_evaluation_depth` is 1,000.
5,040 steps fail with `TOO_DEEP_RECURSION`; the same statement with
`SETTINGS max_recursive_cte_evaluation_depth = 200000` answers.

**Since settled:** design #246 (`docs/designs/2026-12-11-ts-exponential-averages-recursive.md`, signed off
2026-12-11, merged 2026-12-12) keeps the closed form, written lean, in every word, and adds `ewmaRecursive` as an explicit function; it
measured BigQuery refusing a recursion inside a query. The paragraph below is the question as it stood.

**In lite:** `meta::legend::lite::recurse(base, r | step(r))` already lowers to `WITH RECURSIVE`, which
`AnsiSqlRenderer` writes for every dialect (`Lowerer.recurse`). Today only the Cypher translator emits it. Using it in
the #TS library's averages is a new use of a lite-only function, which is a design for the user. That design would
need:
- ClickHouse's depth setting written by its dialect;
- the averages' NULL-skipping and seeds (`ewmaFrom`'s `at` and `seed`) carried through the step;
- BigQuery's cap, which no #TS v1 database has, ruled.

## ramp C: also accidental, about 200 times (2026-12-11)

ramp C is `sharpe_ratio(close[symbol = 'NVDA'], w => 63, r => 10)`: gs-quant's ramp, "to date" up to the 63rd point,
then a rolling 63, from the 11th point on. It was measured as macd C was.

| | SQL | levels | written out | Snowflake compile | its run | answer |
|---|---|---|---|---|---|---|
| lite at main 5f08619 | 14,977 chars | 23 | 16,500 | **109.2 s** (and 109.1 s again to run it) | under 1 s | 1,293 rows |
| written by hand, lean (`ramp-C.lean.sql`) | 1,665 chars | 5 | 1,350 | **0.39 to 0.60 s** | 0.61 to 1.38 s | the same 1,293 rows, its Snowflake answer within 5.2e-16 of its DuckDB answer, and its DuckDB answer within 5.15e-16 of lite's SQL's there (lite's own Snowflake answer: 3.4e-16) |

The hand version runs unchanged on DuckDB and Snowflake. Its first draft differed by 3.3e-9 on Snowflake alone:
`365.25 / <days>` was a DECIMAL division there. Casting the days to DOUBLE, as lite does, made it exact. The row is the
committed file, re-measured 2026-12-12 (three `EXPLAIN`s and three runs); the first draft measured 1,633 characters and
0.35 to 0.53 s.

Written-out size does not explain this one (16,500 nodes against macd C's 2.1 million). What is accidental:

1. **The same line three times.** The raw line, the "to date" ratio and the rolling ratio are three branches of a
   `UNION ALL`, then picked by counting each branch's rows. The two ratio branches each rebuild everything from
   `__let0`: the returns, the periods a year, the volatility, the annualized return, and a join of the return and the
   volatility on the date. The hand version is one pass, picking with `CASE WHEN i <= 63`.
2. **Per-line constants computed on every row.** The periods a year (a 13-way CASE over the line's average date gap) is
   computed from three whole-line windows (`MAX`, `MIN` and `COUNT` of each date's epoch milliseconds) on every row.
   It is read twice inside the `STDDEV` and `COUNT` window arguments (a sign guard, then `SQRT`). The hand version
   computes it once, in a one-row aggregate joined to the line.
3. **Constants computed at run time.** A day's milliseconds is written as
   `epoch_ms('1970-01-02') - epoch_ms('1970-01-01')`, behind a zero guard, twice in each branch. A date's day number is
   `DATE_PART(EPOCH_MICROSECOND, CAST(date AS TIMESTAMPNTZ)) / 1000` and so on, where `date - DATE '1970-01-01'`
   does. The negative-ramp check is `CASE WHEN FALSE THEN <raise>`.
4. **Guards** for several rows on a date, and for two lines meeting, in each branch.

## The island's Sharpe: also accidental, about 500 times (2026-12-11)

`TsIslandTest.theSharpeRatioIsGsQuants`'s first query: seven words over each of two lines (AAA and BBB),
`SELECT CLOSE AS c, sharpe_ratio(CLOSE, 3) AS s, volatility(CLOSE, w => 3, type => 'simple') AS v, sharpe_ratio(CLOSE, all) AS sa, volatility(CLOSE, w => all, type => 'simple') AS va, sharpe_ratio(CLOSE, w => 4, r => 1) AS sr, volatility(CLOSE, w => 4, type => 'simple', r => 0) AS vr FROM PRICES ON DAY BY SYMBOL`
(`TsIslandTest.java:1273-1276`).
It runs over the island's 24 rows (`island_db.py` rebuilds them) and was measured as macd C was.

| | SQL | SELECTs | Snowflake compile | its run | answer |
|---|---|---|---|---|---|
| lite at main 5f08619 | 61,838 chars | 95 | **316.2 s** (384.7 s again to run it) | under 1 s | 24 rows, 9 columns |
| written by hand, lean (`island-sharpe.lean.sql`) | 2,576 chars | 5 | **0.6 s** | 0.5 s | the same, every column within 6e-15 of lite's on Snowflake, 2e-16 on DuckDB |

What is accidental here:
- **Each word is a pipeline of its own over the same line, the seven joined on the date and symbol.** Each rebuilds the
  returns, the periods a year and the window statistics. The hand version computes the returns once and the three
  window deviations side by side, and the seven columns in one SELECT.
- **The per-line constants and guards are written seven times over,** as in ramp C.

## The recursion's cost on Postgres and ClickHouse (2026-12-11, design #246's audit)

The table above ("Recursion at scale") was DuckDB and Snowflake. On Postgres 16 and ClickHouse 26.11 a recursion
re-reads the whole numbered line at every step, so it is quadratic per line. One average, closed form against
recursive:
- **Postgres:** 10 × 5,040 in 0.11 s against 8.9 s, and 100 × 5,040 in 1.16 s against 71.7 s.
- **ClickHouse:** 10 × 5,040 in 0.05 s against 30.1 s, reproduced here.

So the closed form, written lean, stays the words' form (#246).
