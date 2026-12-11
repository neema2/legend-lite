# Snowflake: a statement whose reads compile out of bounds is planned in staged parts (2026-12-11)

**Signed off:** Not yet signed off.

## The problem
The #TS lanes on Snowflake spend almost all their time compiling (TS_DECISIONS row 18b). Snowflake's query history for
the ten CI runs of 2026-12-09 to 11 (`INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER`): per run, 3,055 s of compile in
statements over 2 s (the gallery's replay 1,365 s, the island 1,139 s, the documents 551 s). The slowest, by median
compile: macd C 345 s, the island's seven-word Sharpe (`theSharpeRatioIsGsQuants`) 336 s, spec-13 234 s, macd B 157 s,
the island's 26,858-character statement 114 s, ramp C 114 s, spec-15 109 s; each executes in under 1 s. Once the
catalog test is split (the CI work), these single statements are the #TS job's floor.

**Why, measured (EXPLAIN on the account, 2026-12-11).** Snowflake compiles a statement by writing each column a level
reads as that column's definition, through every level below, with nothing shared:
- a synthetic chain, each level a CASE reading the one below 8 times, 1 KB of SQL: 0.07, 0.13, 0.37, 4.4 and 34 s of
  compile at 1 to 5 levels, about 8 times a level;
- nothing inside a SELECT stops it: an identity window between the levels (`MAX(x) OVER (... ROWS BETWEEN CURRENT ROW
  AND CURRENT ROW)`), a CTE a level, a VARIANT round trip, `TRY_CAST`, `HASH`: 4.2 to 6.9 s at 4 levels, against
  3.1 s with none. A table function does: the chain through a `LATERAL FLATTEN` a level, 0.1 s at 6 levels;
- in the product's SQL: volatility B's levels compile in 0.04, 0.05 and 0.11 s, then 5.6 s at the level whose two
  windows each read the periods-a-year value (a CASE reading the dates' gap 13 times) twice; that level with its
  window argument one column, 0.2 s.

**Lite's own level merging is not the cause** (row 18b's A/B: the same statements with `SelectMerge` and `SelectLayers`
off, run on the account, answers identical): ramp C 111.1 s of compile with them, 107.5 s without; volatility B 26.5 /
18.8; macd B 147.2 / 164.3; macd C 388.6 / 347.8 (one run each; the same statement varies 15 to 40% across runs). The
passes regroup the same reads into fewer levels and Snowflake writes them out the same. Without them the gallery's SQL
is larger (Snowflake 960 KB, not 845 KB; DuckDB 720 KB, not 633 KB; Postgres 943 KB, not 818 KB) and its run a little
slower (DuckDB 2,488 ms, not 2,374 ms; Postgres 5,187 ms, not 5,127 ms; the 215 statements, median of 3). They stay.

## The rulings it rests on
- The execution tenet and G4: the plan is SQL and data only, and exec runs the plan's statements. A staged part is a
  statement of the plan, as a shared relation's temporary table is today.
- The existing staging contract: a relation computed once into a temporary table of the session, ahead of the
  statement that reads it by name (TS_DECISIONS item 9b, decision 16 (b); `PlanMaker.stagedShared`, decided by the
  dialect's fact `SqlDialect.writesEachReadOfAWithAgain`, ClickHouse's).
- Invariants 2, 3 and 3a: the decision is the planner's, over the MIR; the dialect renders only statements it already
  renders (`SqlDml.CreateTempTableAs` and its drop). No new MIR variant; no SQL text inspected.
- Invariant 4: staging is a fact of the database, decided before anything runs, never a retry after a slow compile.
- No answer moves; the product's SQL size pins only go down.

## The approach
One mechanism widened, not a new one. `stagedShared` stages a WITH's relation the statement reads more than once, where
the dialect says the database writes each read of a WITH again. It gains a second case, where the dialect says the
database compiles each read of a value again:
1. **A dialect fact** beside `writesEachReadOfAWithAgain`: the most a statement's reads, written out, may come to
   (Snowflake: a bound calibrated in the PR on the gallery, the island and the documents; every other dialect: none,
   so no other database's plan changes).
2. **The measure, over the MIR**: each column a level reads counted as its definition through the levels below,
   windows included, memoized per level and column (linear in the tree). A first scratch measure correlates with
   Snowflake's compile time at 0.62 (log-log, 70 statements), against 0.39 for the characters; the PR refines it.
3. **The cut**: a statement past the bound has its lowest level (a `SqlSource.Subselect`, or a WITH's relation) whose
   reads pass a share of it staged, `CREATE TEMPORARY TABLE __stage<n> AS <that level>`, holding only the columns the
   levels above read (so a value the database would not compute, and its raise, stays uncomputed), and the level above
   reads it by name; repeated until every statement is within the bound. Snowflake also stages a WITH's relation read
   more than once, as ClickHouse does.
4. **Names and drops**: `__stage<n>` from the plan's first, as today. Snowflake's `DROP TABLE IF EXISTS` can drop a
   user's permanent table of the name (`Snowflake.deliver`'s note); the PR measures the safe form (a LOCAL TEMPORARY
   table's drop alone, or `CREATE OR REPLACE TEMPORARY TABLE`) before any staging lands.

**Why not the alternatives.** Staging only the WITH relations (the existing mechanism, Snowflake's fact flipped): the
Sharpe statement 365 s to 183 s, one relation still 83 s; macd C's one relation is a scan, so it gains nothing. A
`LATERAL FLATTEN` fence keeps one statement but carries every value through VARIANT (each type's round trip, NaN, a
timestamp's digits, all to be proven) and joins every row to a table function: it imitates a fence the database lacks.
Fewer reads in the lowering (a null-strict operation's IS NULL guards, a raise's guard) cut a constant factor per
pattern and leave the exponent. Turning the merges off changes nothing (above).

## What it will not do
- Change any other database's plan or SQL: the fact is Snowflake's alone until another database is measured so.
- Touch the test harness's own cost (the catalog test's workspace a query: a new session, a schema, four tables, four
  inserts and a drop: a median 3.0 s of Snowflake statements in a 5.3 s span a query, the query's own compile 0.6 s),
  the timeseries library, or the lowering's SQL.
- Stage a statement within the bound: the lean-SQL baseline's Snowflake statements are far below it.

## The proof
- Before this design, a prototype: the statement's text (as CI sent it) cut at every third level and at every WITH
  relation, run on the account in a scratch schema over the replay's samples (the island's and the documents' tables
  stood in for by rows of the same shape), its answer compared with the uncut statement's row for row, every value:

  | statement | compile, uncut | compile, cut | parts | running the parts | wall, cut | answer |
  |---|---|---|---|---|---|---|
  | macd C | 325.2 s | 4.2 s | 8 | 4.4 s | 12.8 s | 1,304 rows, identical |
  | the island's Sharpe (7 words) | 365.3 s | 14.1 s | 30 | 17.8 s | 47.5 s | 24 rows, identical |
  | spec-13 | 267.0 s | 9.7 s | 14 | 10.1 s | 28.4 s | 522 rows, identical |
  | volatility B | 20.4 s | 1.7 s | 3 | 1.1 s | 4.6 s | 1,241 rows, identical |

  A cut by the bound makes fewer parts than every third level.
- To land: every #TS answer on Snowflake as before (`ts_island_snowflake_test`, `ts_replay_snowflake_test`,
  `ts_documents_snowflake_test`, with results.json v3's per-test times); DuckDB's, Postgres's and ClickHouse's SQL
  byte-identical; the lean-SQL baseline unmoved; planner unit tests of the measure and the cut over planted chains.

## Tier and landing
Tier 3, xhigh (`core/`: the planner and a dialect). One PR: the fact, the measure, the cut and Snowflake's safe drop;
`run-cloud` on its final commit for the Snowflake lanes, `run-heavy` once. Expected: the slowest #TS statements on
Snowflake from 250 to 390 s each to under 50 s of wall each, so the job's floor becomes a shard's serial sum.
