# Lean SQL for the #TS words: measure what Snowflake pays for, write no SQL that changes nothing (2026-12-12)

**Signed off:** the user, 2026-12-12: "Yes sign off the design".

**Amended:** the user, 2026-12-12: "Yes to all amendments" (PR #250's audit: items 2, 5 and 6 below say what the
build does; the literal's sign it reads is the folds ruling's amendment of the same day).

Revised 2026-12-12 after the build (#250): this page now states what #250 does, what the build found, and what is
left. The first draft's plan is kept where it still holds; each change to it is listed under "Changed from the first
draft", and the sign-off covers them.

## The problem

Snowflake's #TS jobs spend their time compiling the SQL, not running it. #245's record
(`docs/records/ts-snowflake-lean-sql-2026-12-11/`) wrote the worst statements by hand as lean as possible and measured
both versions on the account:

| statement | lite at 5f08619 | written lean by hand | the answers |
|---|---|---|---|
| macd C | 501.2 s compile; 27,396 chars; 2.1 million written out | 1.7 s; 1,732 chars; 1,760 | 1,304 rows, within 2.1e-14 |
| ramp C | 109.2 s; 14,977 chars; 16,500 | 0.35 to 0.53 s; 1,633 chars; 1,340 | 1,293 rows, within 3.4e-16 |
| the island's Sharpe (seven words over one line) | 316.2 s; 61,838 chars; 95 SELECTs | 0.6 s; 2,576 chars; 4 SELECTs | 24 rows of 9 columns, within 6e-15 |

The complexity is accidental. On `main` (the nightly of 2026-12-12, at 3df813cdb9) the island's job took 16.6 minutes
and the replay's 12.3.

## What the build found

1. **Snowflake writes each column a query reads as its whole definition, through every level below**, and its compile
   grows faster than that written-out size. Another level does not stop it (regression B with its correlation computed
   in a level of its own: 7.6 s against 5.8 s). A table read twice and written once, as a common table expression, does:
   that is the let sharing below.
2. **A second read of a large column multiplies its cost, and a filter on the answer is a second read.** Every #TS
   answer is filtered to its points (`WHERE answer IS NOT NULL`). Without that filter regression B compiled in 1.4 s
   against 5.8 s, and four other slow statements 3 to 5 times faster. The filter is the answer's meaning and stays; what
   it reads must be small. How the filter is spelled changes nothing (five spellings measured, an opaque one included).
3. **Where the time goes is measured first, per job, then per statement.** The island test was 20 of the job's 25
   minutes, and its statements had not been measured. They are now: the island's 442 statements compile in 234 s in
   all, the documents' 29 in 98 s (one query, the pairs trade, is 80 s of it), the gallery's 215 in about 108 s.
4. **Every answer stays.** One value moved, by rounding: the adversarial fixture's stale_price_5d, 2 units in the last
   place, re-pinned on the user's word (2026-12-12, "Yes do all of those").

## The rulings it rests on

- **The user, 2026-11-12:** "we really want the most expert lean and fast SQL on the product path". The lean design of
  that day built a character guard and a root binding of constants (P1a) under it. This page extends that design and
  changes no ruling.
- **The user, 2026-12-12:** "Let's get all the SQL lean then we can audit".
- **G3, G6, tenet 1 of the six and the execution tenet:** nothing here computes a value in Java.
- **The folds ruling:** the compiler folds constants and facts fixed by the types, never row data, and never a Float.
- **Invariants 2 and 3:** the lowering decides by the MIR's structure and types, and the dialect renders.
- **The dev loop's step 6:** no answer moves without the user's word.

## What #250 (open) does

Each piece keeps every answer: the gallery's 215 statements answer as before on DuckDB (ClickHouse and Postgres
replayed too), and the suites below stay green.

1. **No NULL guard where SQL already gives NULL** (`lowering/NullGuards`, the first draft's step 2).
   `CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE a - b END` is written `a - b` where the value is NULL wherever a
   tested operand is, through a closed set of NULL-strict operators (`+`, `-`, `*`, negation, `ABS`) and casts, and
   nothing else it reads can raise. A divisor's zero test (`... OR d = 0`) becomes `NULLIF(d, 0)`. A division by
   `NULLIF(d, 0)`, a literal other than zero, or a `GREATEST` of a literal above zero raises nothing and is NULL for a
   NULL operand. The Pure keeps its guard.
2. **No square-root check of an operand non-negative by construction** (`lowering/NonNegative`): a non-negative
   literal, a square, an absolute value, a root, an exponential, a clamp `CASE WHEN x < 0 THEN <one> ELSE x END`, a
   CASE every arm of which is one (NULL and a raise counted as none negative), and sums, products and quotients of
   them. The check reads its operand a second time. A literal's sign is read as the folds ruling's amendment of
   2026-12-12 allows.
3. **A constant CASE arm folded** (`lowering/ConstantArms`): `CASE WHEN FALSE THEN 2 ELSE 126 END` is `126`. A Boolean
   CASE folds to what is left; a number's only to a literal, cast to the CASE's type (a bare literal takes its other
   operand's width on DuckDB: IQ parity's SMALLINT overflow); a text's never (an enum's equality reads its other side's
   shape: the corpus's testTdsProjectWithEnumVarEquality).
4. **A difference of two dates in hours, minutes or seconds** is their difference in days times the unit's count in a
   day, exactly: a #TS line's number in time was 35 nodes on Snowflake, read by every word.
5. **A generic function's table read twice is written once** (`compiler/spec/Overloads`, `SourceSubst`): a let whose
   value is a call every candidate of whose arity declares a table, and which the body reads twice, stays a statement
   through the function's expansion, is typed once, and the lowering writes it once as a common table expression
   (a `filter` or a `limit` let is still spliced). macd C: 70 to 26 SELECTs. A shared relation then goes where every
   shared relation goes on its database (`PlanMaker.stagedShared`, #81): on ClickHouse it is staged in a temporary
   table of the session ahead of the statement, now for every exponential average; on Trino, BigQuery and MongoDB one
   that picks its rows by no order (a limit with no sort) is refused by name, where the splice ran (no test reaches
   it).
6. **The library, word by word** (the first draft's step 4):
   - volatility takes its standard deviation of the plain returns and annualizes the answer, not every return inside
     the window (volatility A: 16.6 s to 0.63 s);
   - the exponential deviation's root split, a band's width from its parts, a ratio's guard as `NULLIF`;
   - correlation and covariance over the raw columns, not the masked pairs: the databases' own skip a pair with a
     value missing;
   - the closed exponential average's block before as a grouped total joined on;
   - the correlation's clamp as `c / max(1, |c|)`, exact for every finite c (at c = ±∞ it is NaN, where the old
     clamp gave ±1; no caller gives an infinite c), reading c twice, not four times.

**The measured result**, Snowflake's compile: macd C 501 s to 1.3 s (by hand 1.7 s); the island's Sharpe 316 s to
11 s; the gallery's written-out size 2.35 million to 0.51 million nodes.

## Changed from the first draft

1. **Step 1, the written-out-size guard, did not land first.** #250 is held by the character pins (every one moved down)
   and by the measurements above. The guard follows as its own PR (below).
2. **Step 2's NULL-strict fact is a closed list in `NullGuards`**, not a fact on each SQL function. Its proof is the
   answers on every in-process database, the corpus, and `run-cloud`, not a per-dialect test of each function.
3. **Pieces the first draft did not name:** the root check (2), the constant arms (3), the date difference (4), and the
   let sharing (5), a change to how the type checker expands a generic function.

## What comes next, in the order measured

1. **The written-out-size guard** (the first draft's step 1): the measure on the MIR after each dialect's passes, the
   #TS gallery and the island's statements as a set, shrink-only pins, a planted violator.
2. **A value a filter proves present, not tested again.** A rows form tests its value's points (`present`), and for a
   line's own rows that test reads the line's number in time, though the line's filter already proved it non-null. The
   lowering learns a column a SELECT's WHERE null-rejects is non-null there, and `IS NULL` of a non-null value folds
   (a fact fixed by the query, never row data). By hand: vol_corr D 3.2 s to 1.8 s.
3. **The documents' pairs trade** (80 s): each step of its chain reads the one before several times.
4. **A line's words in one pass** (the first draft's step 3, unchanged): the island's queries of several words.
5. **The gallery's long tail** (regression B, reversion B, ramp C, lead_lag): each by the hand-written comparison.
6. **The island's harness**, only if `run-cloud` shows it: each of its queries makes a workspace of its own on Snowflake.

Each is one PR, its answers unchanged, measured on the account before and after.

## What it will not do

- Change any answer without the user's word, or add a register row.
- Compute a value in Java. Float constants such as `LN(2.0)` and `1.0 - d` stay the database's.
- Stage levels in temporary tables (#240, parked), or make the recursion a word's default. (ClickHouse's staging of a
  shared relation, item 5, is the planner's own since #81, not a level staged for speed.)
- Branch the lowering by database. The rules are the same on every one; only the guard's measure runs per dialect.

## The proof

- **The answers:** `//core:ts_documents_test`, `ts_island_test`, `ts_adversarial_test`, `ts_gsquant_parity_test`,
  `timeseries_library_test`, the replay's targets, the corpus and IQ parity stay green; Snowflake by `run-cloud` on each
  PR's final commit.
- **The sizes:** the lean SQL pins move down only.
- **The target:** the #TS cloud jobs' wall time down from `main`'s 16.6 minutes (the island) towards 8, measured on the
  account by `run-cloud`.

## Tier and landing

Tier 2 (`core/` and the guards): an xhigh audit, plus `run-cloud` on each final commit (no `run-heavy`: the heavy
correctness tests run on every PR, #254). #250 lands after
#249 (the join fix it builds on) and #247 (the exponential averages), and after this page.
