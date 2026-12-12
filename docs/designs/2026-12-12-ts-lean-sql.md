# Lean SQL for the #TS words: measure what Snowflake pays for, write no NULL guard SQL already gives, one pass a line (2026-12-12)

**Signed off:** Not yet signed off.

## The problem

Snowflake's #TS lanes spend their time compiling the SQL, not running it. Draft #245's record
(`docs/records/ts-snowflake-lean-sql-2026-12-11/`) wrote the three worst statements by hand as lean as possible and
measured both versions on the account:

| statement | lite at 5f08619 | written lean by hand | the answers |
|---|---|---|---|
| macd C | 501.2 s compile; 27,396 chars; 2.1 million written out | 1.7 s; 1,732 chars; 1,760 | 1,304 rows, within 2.1e-14 |
| ramp C | 109.2 s; 14,977 chars; 16,500 | 0.35 to 0.53 s; 1,633 chars; 1,340 | 1,293 rows, within 3.4e-16 |
| the island's Sharpe (seven words over one line) | 316.2 s; 61,838 chars; 95 SELECTs | 0.6 s; 2,576 chars; 4 SELECTs | 24 rows of 9 columns, within 6e-15 |

The complexity is accidental. #247 removed the largest cause from one function, the exponential average (design
`2026-12-11-ts-exponential-averages-recursive.md`), and macd C's compile fell to 27.5 s. The rest has four causes:

1. **The guard measures the wrong thing.** Snowflake writes each column a query reads as its whole definition, through
   every level below. Its compile grows with that written-out size, not with the text's length. macd C was 27,396
   characters but 2.1 million nodes written out. The lean-SQL guard (`//core:lean_sql_baseline_test`,
   `LEAN_PRODUCT_SQL_DESIGN_2026_11_12.md` §6) pins characters and holds no #TS statement. So it could not see this,
   and binding a value once through one more level (that design's P1) can shrink the characters while Snowflake's
   cost grows.
2. **NULL guards SQL already gives.** `SqlToPure.strict` writes `a - b` over two optional values as
   `if(a->isEmpty() || b->isEmpty(), [], a->toOne() - b->toOne())`. This is lowered to
   `CASE WHEN a IS NULL OR b IS NULL THEN NULL ELSE a - b END`. SQL's `a - b` is NULL there anyway, and the guard reads
   each operand twice more. Dropping macd C's two such guards halves its written-out size (2.1 million to 1.05
   million). The gallery's Snowflake SQL holds 1,228 `IS NULL` tests across 102 of its 215 statements.
3. **One pipeline a word.** The island's seven words over one line become seven pipelines, joined on the date and the
   symbol. Each rebuilds the returns, the periods a year and the window statistics. macd's two words compute the same
   two averages twice. The hand versions compute a line's words side by side in one SELECT.
4. **How the library writes some words.** ramp's three `UNION ALL` branches each rebuild the line. A per-line constant
   (the periods a year) is recomputed on every row inside window arguments. Constants are computed at run time
   (`epoch_ms('1970-01-02') - epoch_ms('1970-01-01')`), and a check reads `CASE WHEN FALSE THEN <raise>`.

## The rulings it rests on

- **The user, 2026-11-12:** "we really want the most expert lean and fast SQL on the product path". The lean design of
  that day built a character guard and a root binding of constants (P1a) under it. This page extends that design and
  changes no ruling.
- **G3, G6, tenet 1 of the six and the execution tenet:** nothing here computes a value in Java.
- **The folds ruling:** the compiler folds a String, a Boolean, an enumeration's value or a whole number, never a
  Float. `CASE WHEN FALSE` folds; `LN(2.0)` stays the database's.
- **Invariants 2 and 3:** the lowering decides by the MIR's structure and types, and the dialect renders.
- **The dev loop's step 6:** no answer moves. A change that would move one is a defect.

## The approach

**Step 1: the guard measures the written-out size and holds the #TS gallery.**
- **The measure:** a statement's written-out size is the sum, over its output columns, of each column's expression
  size, where every read of a lower level's column is replaced by that column's definition, recursively. That is what
  Snowflake compiles.
- **Where it is computed:** on the typed SQL tree (the MIR) after each dialect's passes (`SelectMerge`,
  `SelectLayers`), in the test tree beside `LeanSqlBaseline`. No SQL is parsed and no library is added.
  - #245's `levels.py` stays a record: it parses SQL text, in Python, with sqlglot.
- **The pins:** a new column in `baseline.tsv`, shrink-only like the characters.
- **The #TS set:** a new set, `lean-sql/ts.jsonl`, of the gallery's statements (`show-ts.txt`, as the replay plans
  them). It is captured as core's set is (`QueryCaptureListener`).
- **The planted violator:** a statement whose characters shrink while its written-out size grows fails the guard.

**Step 2: no NULL guard where SQL already gives NULL.**
- **The fact:** each of the MIR's scalar functions states whether it is NULL-strict: a NULL operand gives NULL and
  raises nothing, in every dialect's spelling. It is a fact on the variant, like `SqlExpr.raisesNothing`.
  - A variant that some dialect spells non-strictly (a concatenation that skips a NULL, for one) is not marked.
- **The rule:** where the lowering would write `CASE WHEN x IS NULL OR y IS NULL THEN NULL ELSE f(x, y) END`, and `f`
  is strict in every operand the guard tests, it writes `f(x, y)`.
  - The test is structural, over the MIR. The lowering infers no type and names no SQL.
- **The Pure keeps its guard.** The guard says what the program means; only its SQL is left out, where SQL gives the
  same answer.
  - The library's own `isEmpty` guards of the same shape go by the same rule. Any the rule misses are rewritten in
    step 4.
- **The proof:** a test per dialect shows each strict variant gives NULL from a NULL operand. It runs on the in-process
  databases and checks the rendered SQL for the rest.

**Step 3: a line's words in one pass.**
- **What exists:** the translator already adds columns to a line one at a time (`TsToPure`'s `Lines.extended`), but the
  island's seven words each still leave the line for a pipeline of their own.
- **The rule:** a word that keeps its line's rows (one answer for each row) adds its column to that line beside the
  others. A word whose rows are not its line's keeps today's join.
  - The same word with the same arguments over the same line is computed once, the way the translator already reads
    a source column once (`Lines.reads`).
- **What the work finds first:** why each word leaves its line today, written into the PR. If that finding needs the
  library to state which words keep their rows, it is a list in the library, never a guess from a name, and it goes
  to the user first.

**Step 4: the library, word by word.** These are ordinary PRs with every answer unchanged:
- ramp in one pass;
- the periods a year computed once a line;
- constants such as a day's milliseconds written as constants;
- the `FALSE` check folded;
- any guard step 2 misses.

## What it will not do

- Change any answer or add a register row.
- Compute a value in Java. Float constants such as `LN(2.0)` and `1.0 - d` stay the database's. Their copies are text
  size, not the multiplication (macd C writes its two decays 72 times).
- Stage levels in temporary tables (#240, parked), or make the recursion a word's default (#246's design keeps the
  closed form).
- Branch the lowering by database. The rule is the same on every one; only the guard's measure runs per dialect.
- Build the lean design's per-row binding (P1b). Where it would add a level, step 1's measure decides whether it pays.

## The proof

- **The answers:** each step keeps the #TS suites green: `//core:ts_documents_test`, `ts_island_test`,
  `timeseries_library_test`, `ts_gsquant_parity`, and the replay's DuckDB, Postgres and ClickHouse targets. Snowflake
  is checked by `run-cloud` on each PR's final commit.
- **The sizes:** step 1 pins today's sizes. Steps 2 to 4 each move pins down only, with the measured before and after
  on macd C, ramp C and the island's Sharpe.
- **The target:** the three statements' compiles within ten times of their hand versions' (about 17 s, 5 s and 6 s),
  and the #TS cloud jobs' wall time down from #239's 15.6 minutes towards 8. Both are measured on the account.

## Tier and landing

Tier 2 (`core/` and the guards): an xhigh audit, plus `run-heavy` and `run-cloud` on each final commit.
1. **Step 1's PR:** the measure, the #TS set, the pins and the planted violator. It lands first, so each later PR's
   pins can only move down.
2. **Step 2's PR:** the strict fact, the rule and the per-dialect test.
3. **Step 3's PR:** the translator, after its finding.
4. **Step 4's PRs:** one each, needing no design beyond this page. They can start beside step 1.
