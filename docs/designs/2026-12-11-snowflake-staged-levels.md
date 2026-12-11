# Snowflake: a query whose reads compile out of bounds is planned in staged parts (2026-12-11)

**Signed off:** Not yet signed off.

## The problem
The #TS lanes on Snowflake spend almost all their time compiling (TS_DECISIONS row 18b). Snowflake's query history for
the ten CI runs of 2026-12-09 to 11 (`INFORMATION_SCHEMA.QUERY_HISTORY_BY_USER`): per run, 3,055 s of compile in
statements over 2 s (the gallery's replay 1,365 s, the island 1,139 s, the documents 551 s). The slowest, by median
compile: macd C 345 s, the island's seven-word Sharpe (`theSharpeRatioIsGsQuants`) 336 s, spec-13 234 s, macd B 157 s,
an island statement of 26,858 characters 114 s, ramp C 114 s, spec-15 109 s; each executes in under 1 s. Once the
catalog test is split (#239), these single statements are the #TS job's floor.

**Why, measured (EXPLAIN on the account, 2026-12-11).** Snowflake compiles a statement by writing each column a level
reads as that column's definition, through every level below, with nothing shared:
- a synthetic chain, each level a CASE reading the one below 8 times, 1 KB of SQL: 0.07, 0.13, 0.37, 4.4 and 34 s of
  compile at 1 to 5 levels (1.9, 2.8, 11.9 and 7.7 times a level, approaching the 8 reads);
- nothing inside a SELECT stops it: an identity window between the levels (`MAX(x) OVER (... ROWS BETWEEN CURRENT ROW
  AND CURRENT ROW)`), a CTE a level, a VARIANT round trip, `TRY_CAST`, `HASH`: 4.2 to 6.9 s at 4 levels, against
  3.1 s with none. A table function does: the chain through a `LATERAL FLATTEN` a level, 0.1 s at 6 levels;
- in the product's SQL: volatility B's levels compile in 0.04, 0.05 and 0.11 s, then 5.6 s at the level whose two
  windows each read the periods-a-year value (a CASE reading the dates' gap 13 times) twice; that level with its
  window argument one column, 0.2 s.

**Lite's own level merging is not the cause** (row 18b's A/B, recorded there by this PR): ramp C 111.1 s of compile
with `SelectMerge` and `SelectLayers`, 107.5 s without; volatility B 26.5 / 18.8; macd B 147.2 / 164.3; macd C 388.6 /
347.8 (one run each; a statement varies 15 to 40% across runs); answers identical. Without them the gallery's SQL is
larger (Snowflake 960 KB, not 845 KB; DuckDB 720, not 633; Postgres 943, not 818) and its run a little slower (DuckDB
2,488 ms, not 2,374; Postgres 5,187 ms, not 5,127; the 215 statements, median of 3). They stay.

## The rulings it rests on
- The execution tenet and G4: the plan is SQL and data only; exec runs the plan's statements. A staged part is a
  statement of the plan, as a shared relation's temporary table is today.
- The existing staging contract (TS_DECISIONS item 9b, decision 16 (b); `PlanMaker.stagedShared`): a relation computed
  once into a temporary table of the session, ahead of the statement that reads it by name, decided by two dialect
  facts together, `writesEachReadOfAWithAgain` (ClickHouse, Trino, BigQuery, MongoDB) and `stagesSharedRelations`
  (ClickHouse alone). **Both stay false on Snowflake:** they say how a database executes, and this design measured
  compile.
- Invariants 2, 3, 3a and 4: the cut is the planner's, over the MIR; the statements it makes are MIR the dialect
  renders (`SqlDml.CreateTempTableAs`, `SqlUnion`, typed nulls); no fallback, no retry after a slow compile.
- No answer moves but the one case "For the user to rule" names (a raise on rows a later filter drops), where the
  staged plan gives Pure's answer; the product's SQL size pins only go down.
- The upstream-fidelity tenet: that case is posted with Pure's answer, read from the pinned sources, and
  legend-engine's, asked of the engine runner, and recorded as a register row once ruled.

## The approach
A second case beside `stagedShared`, on the query path alone (`PlanMaker`'s reading plan, never a program's steps):
1. **A dialect fact**, the compile bound: the most a statement's reads, written out, may come to. Snowflake's is
   calibrated in the PR on the gallery, the island and the documents; every other dialect has none, so no other
   database's plan changes.
2. **The measure, over the MIR**: each column a level reads counted as its definition through the levels below,
   windows included, memoized per level and column (linear in the tree). It grows about 8 times a level (macd C's 21
   levels near `Long.MAX_VALUE`), so it saturates at the bound rather than overflow. A scratch version correlates
   with Snowflake's compile at 0.62 (log-log, 70 statements), against 0.39 for the characters; the PR refines it.
3. **The cut**, where a query passes the bound:
   - **Not cut at all:** a query that binds a value (a declared parameter, or a `data:` payload `Snowflake.deliver`
     binds as one parameter). A staged part is an `ExecutionPlan.Effect`, and exec binds no slot of an effect
     (`PlanRunner.effectIn`: "an effect binds no slot"), so such a query is sent as one statement, as today, and a
     planner test holds it. None of the measured slow statements binds a value (the replay and the documents bind
     nothing; the Sharpe test declares no parameter). Cutting a bound query (as an `ExecutionPlan.Update` whose slots
     exec binds, once Snowflake is measured binding a placeholder in `CREATE ... AS`) is a later amendment, not this
     design.
   - **What counts as a stored read:** a `SqlSource.Table`, a `SqlSource.Catalog`, and a `SqlSource.RawSql` (authored
     text lite does not read: it may read any table, and counts as a clock read too).
   - **The first part holds every stored read** (M4): each lowest level that reads a stored table, in one statement,
     so the whole query reads one snapshot; several such levels (spec-13's two, spec-15's seven) staged side by side in
     one table, a `UNION ALL` under a tag, each its own columns, pruned as the later parts are (only the columns some
     level above reads), and the others' typed nulls, read back by tag. A level that joins a stored table above
     derived levels takes the stored side into the first part, as its own branch, and reads it back by tag. A query
     that reads a stored table anywhere else (a subquery in an expression, the top level itself) or reads `now()`,
     `today()` (Snowflake's `CURRENT_TIMESTAMP()`, `current_date`, each fixed per statement) or a `RawSql` is not cut.
     Of the 244 gallery and documents statements, none reads either and every stored read is a derived table's or a
     WITH's; the island's statements are checked the same way in the PR's first step.
   - **Then levels bottom up**: the lowest `SqlSource.Subselect` or WITH relation whose reads pass a share of the
     bound, staged with only the columns the levels above read (so a value the database would not compute, and its
     raise, stays uncomputed), until every part is within the bound.
   - **A cut point reads no name defined outside it.** So never a cut point: the right side of a lateral join (it
     reads the left's alias); a subselect inside a correlated subquery (it reads an outer alias); a level inside a
     recursive WITH's step (it reads the WITH's own name, `Lowerer.recurse`). A level that reads a WITH relation by
     name is cut only after that relation is staged, which it then reads by its table's name (as `stagedShared` does
     with `readBy`). A DISTINCT, GROUP BY or set operation level is staged whole, never pruned (its columns decide
     its rows).
   - **A part still past the bound** (one level alone, or no cut point left) is sent as it is, as today: the bound is a
     cost, never a meaning, and a planner test names the case.
   - **How exec runs the parts.** Today an effect of one statement makes the run a change, so exec brackets it in a
     transaction (`ProgramRunner`'s shape: `changes`), and Snowflake's DDL commits an open transaction: the parts
     would commit a transaction the caller holds open, and break `productSequence`'s one transaction. So the PR plans
     these parts as writing only the session's own temporary tables, and exec's shape counts such an effect as no
     change: a cut query runs unbracketed, as one SELECT does today. This is a change to exec's contract, held by a
     test of the shape and by an exec test on a session the caller holds. The answer's rows are held until the last
     part has run (`Held`), where one statement streams them: accepted, as a #TS answer is at most some thousands of
     rows, and named in the PR's tests.
4. **One new Snowflake spelling, its scope, and no drop:**
   - `tempTableAs`, for a session's own table (`CreateTempTableAs.staged` false; `stagedShared` also writes false
     inside a program, which reaches Snowflake only if its staging facts turn true, and they stay false):
     `CREATE OR REPLACE TEMPORARY TABLE <name> AS <query>`, the name as Snowflake's `tableName(…, BARE)` writes it
     (folded and quoted, `"__STAGE0"`). A program's staged rows (`staged` true:
     `stagedGridLet`'s raw grid, `stagedLet`'s rows) stay refused by name: Snowflake's DDL commits an open transaction
     (documented, not measured), so the staged raw grid does not open on Snowflake. `TempTableAsTest
     .everyOtherDialectRefusesIt` changes: Snowflake leaves its list, and a new case holds both halves.
   - **No drops written:** `CREATE OR REPLACE` replaces a table a failed or earlier run left in the session, and the
     session's temporary tables end with it (a fresh session with the plan's use, `SessionSource.Fresh`; a session the
     caller holds when the caller closes it). Measured on the account (2026-12-11, a scratch schema, the column-list
     form, which needs no warehouse): over a user's permanent table of the same name, `CREATE OR REPLACE TEMPORARY
     TABLE` made a temporary table that hid it in its own session only. Another session still read the permanent table
     after a second `OR REPLACE` and after the first session closed, so the permanent table was never replaced. No
     drop is needed before or after a part, and the plain drop (`Drop table if exists`) is never written on Snowflake.
     That probe used the column-list form; the PR's first step repeats it with the design's own `... AS <query>` form
     (a warehouse, cents) before any code, and the design stops there if it replaces the permanent table.

**Why not the alternatives.** Staging only the WITH relations (the existing facts set true): the Sharpe 365 s to
183 s, one relation still 83 s; macd C's one relation is a scan, so it gains nothing. A `LATERAL FLATTEN` fence keeps
one statement but carries every value through VARIANT (each type's round trip, NaN, a timestamp's digits, unproven) and
joins every row to a table function. Fewer reads in the lowering (a null-strict operation's IS NULL guards, a raise's
guard) cut a constant factor per pattern and leave the exponent.

## What it will not do
- Change another database's plan or SQL, a program's steps, or Snowflake's staged raw grid (still refused).
- Touch the test harness's cost (the catalog test's workspace a query: a new session, a schema, four tables, four
  inserts and a drop, a median 3.0 s of Snowflake statements in a 5.3 s span, the query's compile 0.6 s; #239's to
  change), the timeseries library, or the lowering's SQL.
- Cut a query within the bound: the lean-SQL baseline's Snowflake statements are far below it.

## For the user to rule
**A raise on rows a later level filters.** The expression: `$t->extend(~y:x|<a value that raises on some row>)
->filter(x|<false on that row>)`.
- **Pure's answer: it raises.** Read from the pinned interpreter (legend-engine 4.145.0,
  `legend-engine-pure-runtime-java-extension-interpreted-functions-relation`): `extend` adds its column over every row
  of its input (`ProjectExtend` → `processFuncColSpec` over `tds.wrapFullTDS()`, `AggregationShared`'s loop over the
  row count) before `filter` reads the result (`Filter`'s loop over the extended TDS, dropping rows after).
- **legend-engine's answer on Snowflake:** one statement, so whatever Snowflake's optimizer does: it may push the
  filter below the computation and answer. Asked of the engine runner in the PR's first step, before the row is
  written.
- **Lite's answers:** today, one statement: as legend-engine's. Staged: the level computes every row, SQL's logical
  order, which lite's SQL is written for (`SelectMerge`'s rule: a value that may raise stays on its level's rows): it
  raises, Pure's answer.
- **The draft register row:** "Snowflake, a query planned in staged parts raises on every row of a level, as Pure
  computes an `extend` before a later `filter`; one statement (lite's below the bound, and legend-engine's) may let the
  optimizer filter first and answer."
- **The alternative:** no cut below a level whose raising values a later filter does not read. It keeps today's
  answer, which is not Pure's, and gives up an unmeasured share of the gain.
- **Recommended: the staged plan.** It answers as Pure does, so it moves lite toward the spec. The alternative would
  keep, at a cost, an answer where Pure raises, which the upstream-fidelity ruling does not accept for cost.

## The proof
- Before this design, a prototype: the statement's text as CI sent it, cut at every third level and at every WITH
  relation, `CREATE OR REPLACE TEMPORARY TABLE` and no drops, run on the account in a scratch schema over the replay's
  samples (the island's and the documents' tables stood in for by rows of the same shape). Each answer was compared
  with the uncut statement's, row for row, every value:

  | statement | compile, uncut | compile, cut | parts | running the parts | wall, cut | answer |
  |---|---|---|---|---|---|---|
  | macd C | 325.2 s | 4.2 s | 8 | 4.4 s | 12.8 s | 1,304 rows, identical |
  | the island's Sharpe (7 words) | 365.3 s | 14.1 s | 30 | 17.8 s | 47.5 s | 24 rows, identical |
  | spec-13 | 267.0 s | 9.7 s | 14 | 10.1 s | 28.4 s | 522 rows, identical |
  | volatility B | 20.4 s | 1.7 s | 3 | 1.1 s | 4.6 s | 1,241 rows, identical |

  The prototype wrote the design's spelling, `CREATE OR REPLACE TEMPORARY TABLE` with no drops, so its walls are the
  estimate's. It did not cut as this design does: a cut by the bound makes fewer parts than every third level, and
  one first part where the prototype made one a relation. The first part (a `UNION ALL` of the stored-read levels,
  typed nulls and a tag) never ran.
- **The PR's first step, before code** (on the account, cents of warehouse): the `... AS <query>` probe over a
  permanent table of the same name; the design's own cut, first part included, of macd C, the Sharpe and spec-13,
  every answer compared; the first part's cost over the largest stored table the #TS lanes read (no predicate
  crosses a part, so it copies rows a later filter would have pruned); the island's statements checked for clock and
  opaque reads; legend-engine's answer to the raise case, from the engine runner. A result that contradicts this
  design comes back to the user before code.
- To land: every #TS answer on Snowflake as before (`ts_island_snowflake_test`, `ts_replay_snowflake_test`,
  `ts_documents_snowflake_test`, with per-test times from #232's results.json v3); the PCT's Snowflake lanes unmoved;
  DuckDB's, Postgres's and ClickHouse's SQL byte-identical; the lean-SQL baseline unmoved; planner tests of the
  measure, the first part, each never-a-cut-point case, a bound query left uncut and a part left past the bound,
  over planted chains; exec tests of a cut query unbracketed and of one on a session the caller holds.

## Tier and landing
Tier 2, xhigh (`core/`: the planner and a dialect). One PR: the fact, the measure, the cut and the Snowflake
spellings; `run-cloud` on its final commit for the Snowflake lanes, `run-heavy` once; the changed `TempTableAsTest`
expectation and any moved answer brought to the user before it lands. The signed-off head of this design is audited
again. Expected, from the prototype (macd B not prototyped): the slowest #TS statements on Snowflake (macd C 345 s,
the Sharpe 336 s, spec-13 234 s) to under 50 s of wall each, no drops written; the job's floor becomes a shard's
serial sum.
