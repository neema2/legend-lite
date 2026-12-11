# The #TS exponential average as two explicit functions: a recursion and the closed form (2026-12-11)

**Signed off:** Not yet signed off.

## The problem
Snowflake spends almost all of the #TS lanes' time compiling (TS_DECISIONS row 18b). The exponential-average family
leads (`docs/records/ts-snowflake-lean-sql-2026-12-11/`, #245). macd C, measured on the account on 2026-12-11:

| macd C | Snowflake compile | its run |
|---|---|---|
| lite at 5f08619 | 501.2 s | under 1 s |
| the same closed form, written lean by hand | 1.7 s | 0.7 s |
| a recursive CTE, one row a step (three chained, as the library composes them) | 0.2 s (0.4 s) | 0.8 s (0.6 s) |

All three return the same 1,304 rows, within 3.3e-14 of the series' scale.

The cost is the closed form as the library writes it, `timeseries::ewmaFrom`: blocks of W rows, each value scaled by
`decay^-pos`, the block before carried in.
- Its row index reads the value.
- Several of its columns are read two or three times in one expression.
- Stacked averages (macd's signal over the two averages' difference) multiply those reads level by level.

A recursion is not written out through its steps, and it is exact: `y = decay·y_prev + (1 - decay)·x` is pandas'
`ewm(adjust=False)`, gs-quant's definition, with no block approximation.

At TS_SCALE's shapes the two forms run alike, so the choice is the caller's, not the database's. Measured, one average
over every line:

| shape | DuckDB, closed / recursive | Snowflake Small, closed / recursive |
|---|---|---|
| daily, 2,000 × 5,040 rows | 1.53 / 1.52 s | 1.65 / 2.02 s |
| minute bars, 100 × 98,280 rows | 1.30 / 1.75 s | 1.83 / 5.85 s |

## The rulings it rests on
- **The user, 2026-12-11:** "Not by database - explicit recursive and non recursive functions I think".
- **G1, one road; tenet 6 of the six, no modes.** No database decides which form runs; each is its own function, named
  by its caller.
- **The world-map tenet.** The library is a program. It calls a native lite already has,
  `meta::legend::lite::recurse(base, r | step(r))`, lowered to `WITH RECURSIVE` (`Lowerer.recurse`, written by
  `AnsiSqlRenderer` for every dialect). No new native and no new MIR.
- **The upstream-fidelity tenet.** gs-quant is the spec of the answer. The recursion is its definition exactly; the
  closed form agrees within 2^-60 of a block's weight.

## The approach
1. **Two functions, one signature (today's `ewmaFrom`'s):** `timeseries::ewmaFromRecursive` and
   `timeseries::ewmaFromClosedForm`. `ewmaFrom` is removed. Its six callers name one:
   - `ewma`, and through it `ewmaSpan`, `macd`, `ewmStd`, the exponential volatilities and the beta-smoothed line:
     the recursive one;
   - `smoothedMean`, and through it `rsi`, `atr` and `keltnerChannels`: the recursive one.

   The closed form stays for a caller that names it, such as a very long line on Snowflake (above). A word's closed
   twin is added only when a measured need asks for one.
2. **The recursive form** (the same semantics as today's):
   - each line's non-NULL values are numbered `k` (today's `count(v)` over the line to date);
   - the base is the row `k = at`, with `y` = its seed;
   - the step joins the previous round to the row `k + 1` of the same line, `y = decay·y_prev + (1 - decay)·v`;
   - the result is joined back to the line, so a row before `at`, or with no value, has no `y`.
   - `recurse`'s javadoc ("Emitted by the Cypher translator only") names the timeseries library as its second caller.
3. **The closed form rewritten lean.** Same blocks, same answers:
   - the index read once;
   - `pos` as the remainder of `k` by W, not `k - floor(k / W)·W`;
   - the output `(1 - d)·d^pos·(s + d^W·coalesce(c, 0))`, not the CASE that writes `s` and `pos` twice;
   - no `isEmpty` guard where the expression is NULL anyway.
4. **ClickHouse** stops a recursion at 1,000 steps by default (measured, chdb 26.11: `TOO_DEEP_RECURSION` at 5,040).
   Its dialect writes `SETTINGS max_recursive_cte_evaluation_depth = <its ceiling>` on a statement that holds a
   recursion: a dialect fact, a new render arm. Postgres, DuckDB and Snowflake need none.

## What it will not do
- Choose a form by database, or add a door switch.
- Add a #TS word or an argument that picks the form: the words use the recursive one.
- Touch the other accidental complexity #245 found: the NULL guards `SqlToPure.strict` writes, ramp C's three branches
  and per-line constants, unfolded constants. That is the lean-SQL program's, separately.
- Open BigQuery's recursion. Its documentation caps it at 500 steps, unmeasured; BigQuery is not a #TS v1 database.
  A longer line fails there with BigQuery's own error, and the closed form is the explicit way there. Recorded, for
  the user to rule (below).

## For the user to rule
- **The names,** `ewmaFromRecursive` and `ewmaFromClosedForm`.
- **BigQuery** as above: accept its cap and record it (recommended), or refuse the recursive form there by name.

## The proof
- **Before code:** the recursive form's Pure planned through `recurse` on DuckDB, Postgres, ClickHouse and Snowflake,
  printed once. This checks that `recurse`'s step may join the line and keep the base's columns.
- **To land:**
  - every #TS answer as before: the gallery's frozen answers (nine significant digits), the replay, the island and the
    documents on DuckDB, Postgres, ClickHouse, and Snowflake by `run-cloud`, each within its tolerance;
  - a test holding the two forms to each other on the samples, within 1e-12 of the series' scale;
  - a planner test that a word's SQL holds one `WITH RECURSIVE` a stacked average, and ClickHouse's setting;
  - the Snowflake lanes' per-test times from results.json against #239's.

  Any answer that moves at the ninth digit is brought to the user before it lands.

## Tier and landing
Tier 2, xhigh (`projects/timeseries/model.pure`, which the #TS lanes read; a dialect). One PR after the sign-off:
`run-cloud` and `run-heavy` on its final commit.

Expected: macd C, macd B and the exponential volatilities on Snowflake from 150-500 s of compile to a few seconds. ramp
C, volatility B and the Sharpe ratios are not changed by it; they belong to the lean-SQL program.
