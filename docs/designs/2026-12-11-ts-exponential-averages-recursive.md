# The #TS exponential average as two explicit functions: the closed form, written lean, and a recursion (2026-12-11)

**Signed off:** the user, 2026-12-11: "Design yes" (with: "Yes the lean one forces us to clean up our sql to be tight and helps with candle bar"; "ewmaRecursive, ewmaClosed ?"; "Big query okay")

## The problem
Snowflake spends almost all of the #TS lanes' time compiling (TS_DECISIONS row 18b). The exponential-average family
leads. The evidence is draft #245's record, `docs/records/ts-snowflake-lean-sql-2026-12-11/` (on its branch until it
lands). macd C, measured on the account on 2026-12-11:

| macd C | Snowflake compile | its run |
|---|---|---|
| lite at 5f08619 | 501.2 s | under 1 s |
| the same closed form, written lean by hand | 1.7 s | 0.7 s |
| a recursive CTE, one row a step (three chained, as the library composes them) | 0.2 s (0.4 s) | 0.8 s (0.6 s) |

All three return the same 1,304 rows, within 3.3e-14 of the series' scale.

The cost is not the closed form itself but how the library writes it (`timeseries::ewmaFrom`, model.pure:535):
- its row index reads the value;
- `pos` is `k - floor(k / W)·W`, so `k` is read twice;
- the output's CASE writes `s` and `pos` twice;
- `isEmpty` guards sit where the expression is NULL anyway.

Stacked averages (macd's signal over the two averages' difference) multiply those reads level by level.

**A recursion's run depends on the database** (one average over every line; the Postgres and ClickHouse rows are from
this design's audit, and the ClickHouse 10 × 5,040 row was reproduced):

| shape | DuckDB | Snowflake Small | Postgres 16 | ClickHouse 26.11 |
|---|---|---|---|---|
| 10 lines × 1,305 rows (a gallery line) | | | 0.05 / 0.63 s | 0.01 / 3.8 s |
| 10 lines × 5,040 | | | 0.11 / 8.9 s | 0.05 / 30.1 s |
| 100 lines × 5,040 | | | 1.16 / 71.7 s | |
| daily, 2,000 × 5,040 | 1.53 / 1.52 s | 1.65 / 2.02 s | | |
| minute bars, 100 × 98,280 | 1.30 / 1.75 s | 1.83 / 5.85 s | | |

Each cell is closed form / recursive. On Postgres and ClickHouse every step re-reads the whole numbered line:
Postgres's step is a merge join over it, and ClickHouse recomputes the CTE and rebuilds its hash table. So a
recursion is quadratic per line there. BigQuery refuses it: lite writes the recursion inside a derived table
(`Lowerer.recurse`), and BigQuery takes `WITH RECURSIVE` only at a statement's top (`BigQuery.java:56`, measured).

## The rulings it rests on
- **The user, 2026-12-11:** "Not by database - explicit recursive and non recursive functions I think".
- **G1, one road; tenet 6 of the six, no modes.** No database decides which form runs; each is its own function, named
  by its caller.
- **The world-map tenet.** The library is a program. The recursion calls a native lite already has,
  `meta::legend::lite::recurse(base, r | step(r))`, lowered to `WITH RECURSIVE` (`Lowerer.recurse`). No new native
  and no new MIR.
- **gs-quant is the spec of the answer** (`docs/TS_GSQUANT_ORACLE_2026_11_01.md`). The recursion is its definition
  exactly (pandas' `ewm(adjust=False)`); the closed form agrees within 2^-60 of a block's weight.

## The approach
1. **Two functions in place of `ewmaFrom`, each with its parameters (its `at` and `seed` included):**
   - `timeseries::ewmaClosed`, today's blocks, rewritten lean;
   - `timeseries::ewmaRecursive`.

   `ewmaFrom` is removed. Its two callers, `ewma` (model.pure:557) and `smoothedMean` (:591), name **the closed form**,
   and with them every word: `ewmaSpan`, `macd`, `ewmStd`, the exponential volatilities, the beta-smoothed line,
   `rsi`, `atr` and `keltnerChannels` (through both `ewmaSpan` and `atr`). The closed form is the one form that runs in
   linear time on all four v1 databases. `ewma` stays the words' average from the line's first value.
2. **The closed form, written lean.** The same blocks and answers, each column read once where it can be:
   - the index is still the line's count of values, so it still reads the value (a NULL is skipped, not numbered);
     one flag, `ok` (1 or 0), says once where it is valid: 0 where the value is none or the row comes before `at`;
   - `pos` is the remainder of `k` by W;
   - the output is `(1 - d)·d^pos·(s + d^W·coalesce(c, 0))`, none where `ok` is 0;
   - no second guard where `ok` already says it.

   Measured on the account, lite's own SQL after it: macd C's compile 501.2 s to 27.5 s, macd B's about 150 s to
   14.2 s. The hand version's 1.7 s stays ahead: its index reads no value (`ROW_NUMBER()` over the line, its NULLs
   filtered out), and it has none of the costs left to the lean-SQL program (below). An index that reads no value
   (number the values that are not NULL, then join back) is that program's to bring, with them.
3. **The recursion, for a Pure author who names it** (no #TS word calls it, and #TS has no argument that picks it).
   It is exact and compiles fastest. Its run is the table's above: for DuckDB and Snowflake, not for long lines on
   Postgres or ClickHouse.
   - Each line's non-NULL values are numbered, the `at`-th being 0 (`count(v) - (1 + at)`, as today's
     `n - (1 + at)`).
   - The base is the row numbered 0, with `y` = its seed **as a Float** (a cast). Without the cast an Integer or
     Decimal value rounds at every step on DuckDB, and Postgres and ClickHouse refuse the type (the audit, measured).
   - The step joins the previous round to the next-numbered row of the same line: `y = decay·y_prev + (1 - decay)·v`.
   - The result is joined back to the line, so a row before `at`, or with no value, has no `y`.
   - `recurse`'s javadoc and `NativeCatalogGovernanceTest`'s comment ("Emitted by the Cypher translator only") name
     the timeseries library as its second caller.
4. **ClickHouse's depth, for the recursion alone.** ClickHouse stops a recursion at 1,000 steps by default
   (`TOO_DEEP_RECURSION`). Its dialect's statement settings, the `SETTINGS` clause `ClickHouse.SETTINGS` already
   writes on every statement (ClickHouse.java:81, :527), gain `max_recursive_cte_evaluation_depth` on a statement that
   holds a recursion. The value is a dialect ceiling, measured on the lanes' 26.3 in the PR's first step; past it,
   ClickHouse's own error.
5. **BigQuery:** the recursion is refused there by name until a recursion can be hoisted, as folds are
   (`FoldsAsRecursiveCtes`). BigQuery is not a #TS v1 database.
6. **Found by the build, and part of it** (#247):
   - **The recursion's name is upper case on every dialect** (`Lowerer.recurse`: `__WALK<n>`, was `__walk<n>`).
     Snowflake refuses a recursive CTE whose quoted name has a lower-case letter ("'__walk0' is an invalid Recursive
     CTE"; `"W"`, `"WALK"` and `"__WALK0"` are taken: measured on the account). A name is still kept as written (the
     user's ruling 3); the lowering writes it so.
   - **A window's partition or order key that may raise is read as its column of the level below**
     (`Lowerer.keyOfWindow`). The lean closed form's block, a division guarded against 0, was small enough to fold
     into the window, and DuckDB refuses a volatile `PARTITION BY`. A bug fix: every value is kept, and no gallery
     answer moves.
   - **A limit, and lite's bug, not this design's:** on Postgres and Snowflake, a store column declared bare and read
     across a join of a windowed relation is written folded at one level and labelled as declared at the next (an
     upper-case name on Postgres, a lower-case one on Snowflake). It is on `main` with no recursion at all (a windowed
     `extend` joined to a `select`, measured 2026-12-12). `ewmaRecursive` joins its answer back, so it meets the bug
     over such a store, while the closed form and every word do not. The fix is its own PR; until then the two-forms
     test's store declares its columns quoted.

## What it will not do
- Choose a form by database, or add a door switch or a #TS argument.
- Make any word recursive: the closed form is the words' form until a measurement on all four databases says
  otherwise.
- Touch the other accidental complexity #245 found: the NULL guards `SqlToPure.strict` writes, ramp C's three branches
  and per-line constants, several words of one line computed apart and joined (the island's Sharpe), unfolded
  constants. That is the lean-SQL program's, separately.

## Ruled by the user (2026-12-11)
- **The words' form: the closed form, written lean.** "Yes the lean one forces us to clean up our sql to be tight and
  helps with candle bar".
- **The recursion built now, beside it,** as asked: "explicit recursive and non recursive functions".
- **The names,** `ewmaClosed` and `ewmaRecursive` (the user's).
- **BigQuery:** the recursion refused there by name. "Big query okay".

## The proof
- **Before code:**
  - the recursion's Pure planned through `recurse` on DuckDB, Postgres, ClickHouse and Snowflake, printed once;
  - ClickHouse's depth setting measured on 26.3.
- **To land:**
  - every #TS answer as before: the gallery's frozen answers (nine significant digits), the replay, the island and the
    documents on DuckDB, Postgres and ClickHouse, and on Snowflake by `run-cloud`;
  - a test holding the two forms to each other within 1e-12 of the series' scale, on DuckDB, Postgres, ClickHouse and
    Snowflake (its own target, on the cloud #TS job):
    - a Float, an Integer and a Decimal value column;
    - a NULL value in the middle of a line;
    - `at` past 0, seeded by the value and by a column of its own;
    - a line shorter than `at`;
    - lines past ClickHouse's 1,000-step default;
  - planner tests: the recursion's SQL holds one `WITH RECURSIVE` per average it computes, ClickHouse's setting is
    written, and BigQuery refuses the recursion;
  - the closed form's Snowflake compile for macd C, macd B and the exponential volatilities against today's, and its
    run on Postgres and ClickHouse at the gallery's and TS_SCALE's daily shapes against today's;
  - the Snowflake lanes' per-test times from results.json against #232's measured run (gates 48802902006);
  - the timeseries chunk's budget held (`datacube/test/bundle-budget.test.ts`, 148,500 bytes gzipped): the library's
    text ships with the page, so its comments are shortened to fit, as before, never a higher figure.

  Any answer that moves at the ninth digit is brought to the user before it lands.
- `docs/DATACUBE_TIMESERIES_DESIGN_2026_10_25.md:416`, which names `ewmaFrom`, is updated.

## Tier and landing
Tier 2, xhigh (`projects/timeseries/model.pure`, which the #TS lanes read; a dialect). One PR after the sign-off, with
`run-cloud` and `run-heavy` on its final commit. *Amended 2026-12-12:* `run-cloud` alone; `run-heavy` is no condition
of landing (the dev loop's ruling, amended that day).

Expected: macd C, macd B and the exponential volatilities on Snowflake from 150-500 s of compile to tens of seconds
(measured above for macd C and macd B), every gallery answer the same, and the gallery's replay on DuckDB, Postgres
and ClickHouse no slower.
