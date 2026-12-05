# Independent audit: spike "setup SQL on every database" (branch claude/spike-setup-sql-f4703r, 2026-12-05)

Auditor read the code first (`git diff origin/main...origin/claude/spike-setup-sql-f4703r`), then the committed
replay logs, then SPIKE.md. Nothing edited, nothing committed, no Bazel run, nothing sent to a cloud database.
"Read" = proven by reading code; "Count" = re-derived by me from the committed files; "Unverified" = the record does not
hold the evidence.

## Verdict

**B (parse into SqlDdl/SqlDml, render with each dialect) is the better design, with four conditions for the build.**
B is the design the repository already names as the replacement: `RawSqlBoundary`'s own javadoc says "The designed
replacement is the parser leg -- raw statements parsed into the SQL IR and rendered per dialect ... at which point this
class shrinks to the parser call" (compatibility/test-harness/.../RawSqlBoundary.java:26-30). B runs at least as many
statements as A everywhere measured, and it takes two upstream imitations out of the product that A puts in (below).
But the spike's wiring hides a silent fallback and a scope problem the build must not copy.

## 1. Is B honest by the rules?

**1a. Layer and module -- SHOULD-KNOW (Read).** The reader is in the product: `core/src/main/java/com/legend/sql/dialect/H2Reader.java`
(649 lines, 586 of code by my count), called from the base renderer `AnsiSqlRenderer.raw` (spike diff, AnsiSqlRenderer.java:292-307).
The product would not have it otherwise. The product door refuses raw SQL (`planner/QueryDoor.refuseRawSql`, QueryDoor.java:166),
so its only callers are the test runner (`testplan/EffectPlanner.java:106`, 119,709 of the 119,847 statements) and core's
`setup/CsvSeed.java:54` (a connection's setup SQL, 138). The user did rule on 2026-12-04 that H2 adaptation may live in
the product ("adding crappy sql rewrite into product", quoted in build 8's commit 46c73c46), so placement in core is
within a ruling; but that ruling was about A's text rules. Note that 99.9% of the traffic enters at `EffectPlanner`,
in `test-runner/`: the reader could live there and render the tree with the session's dialect, leaving only CsvSeed's
138 statements to place. Worth a spike-sized look before building.

**1b. A second SQL parser -- SHOULD-KNOW (Read).** Yes. Core already has one SQL reader, `protocol/sql/SqlParser`
(Postgres grammar toward Pure). H2Reader is a second tokenizer and recursive reader, in another package, toward another
tree. It is not a duplicate of SqlParser's job, and SqlParser cannot absorb it cheaply. But it escapes the parse guard:
`ArchitectureTest.theBuildTimeCodeParsesThroughTheDoorsOrIsNamed` / `isParseEntry` (ArchitectureTest.java ~646-770)
finds parsers by package (`lexer`, `parser`) and by the named list `ISLAND_READERS`; a reader in `sql.dialect` is
invisible to it. The build must register it (or place it outside core).

**1c. Deciding by database, editing rendered SQL -- MUST-KNOW (Read).**
- The reader itself reads H2 grammar only and never asks what database it is on. Good.
- The spike's `raw` keeps H2 text as written on H2 with `"H2".equals(product())` -- a "what am I" check (AnsiSqlRenderer
  spike lines 297-299). SPIKE.md drops it because the H2 roster held with `-Dspike.b.h2=true`. **That proves less than it
  says.** With no check, every raw statement whose connection declares H2 is read by the reader on H2 too -- users'
  own tests' `executeInDb` (the test runner is a product feature, AGENTS.md "Asserts are a product feature") and a
  product connection's setup SQL (CsvSeed). Today those run as written (`SqlDialect.raw` javadoc on main, B4 (ii),
  2026-11-17). Anything outside the five kinds (ALTER, UPDATE, CREATE VIEW, INSERT ... SELECT, a SELECT) would then be
  refused (invariant 4) or silently passed through (a fallback). The corpus's H2 lane cannot see this: its raw text is
  exactly the five kinds. The build needs a rule, stated as data, for "text written for the session's own database runs
  as written", or the reader confined to the harness's lanes.
- No rendered SQL is edited: B writes from a tree. A edits text with 13 regular expressions (build 8's
  `sql/dialect/H2Text.java`).

**1d. Silent fallback -- MUST-KNOW (Read).** The reader refuses by name (`H2Reader.Unread`). The spike's `raw` then
catches it, prints to stderr and returns the statement as written (AnsiSqlRenderer spike lines 300-305). That is exactly
an invariant-4 fallback. It is also how the 6 `executeInDb` SELECT reads "worked" under B: they reach the same `raw`
through `SqlSource.RawSql` (AnsiSqlRenderer.java:682) and fell through. The build must route the reads by WHERE the
text stands (a query's raw source vs a setup statement), never by try/catch.

The reader also widens a few statements silently (Read): CREATE SCHEMA -> IF NOT EXISTS, DROP TABLE -> IF EXISTS,
DROP SCHEMA RESTRICT -> CASCADE (H2Reader.java:253-294, the tree has no other form), TIME(n) and TIMESTAMP(p<=6) lose
their precision (:446-470). None of these is exercised by the corpus (I grepped the 2,057 distinct statements: no
RESTRICT, no TIME(n), only TIMESTAMP(9)), so NOTE only; the build should refuse what the tree cannot say.

**1e. MIR growth -- NOTE (Read).** None. `SqlDdl`/`SqlDml` on main already have every record the reader builds
(CreateTable with `temporary`, DropTable, Create/DropSchema, InsertValues with `quotedColumns`, DeleteAll; Kind
`TIMESTAMP_NS`). The spike does not touch SqlDdl.java or SqlDml.java.

**1f. A puts upstream imitations into the product -- SHOULD-KNOW (Read).** Build 8's `H2Text` (moved from
RawSqlBoundary.java:97-114) rewrites `count(*)` to `count(*) AS "COUNT(*)"` (H2's JDBC label) and `H2VERSION()` to the
literal `'2.1.214'` inside the product's DuckDB and Postgres. That is the product's SQL imitating upstream's text (print
rule 6) and a Java-chosen value (tenet 2). B does neither.

## 2. The numbers

**Re-derived exactly (Count, from capture-duckdb.tsv.gz):** 123,690 lines; 119,847 raw (executeInDb 119,709, setupSql
138), all declared H2; 2,057 distinct; five kinds: INSERT 1,484/80,195, CREATE TABLE 316/17,900, DROP TABLE
239/17,861, CREATE SCHEMA 10/1,951, DROP SCHEMA 8/1,940. No SELECT in the capture.

**Per-database distinct counts match the committed summaries (Read):** DuckDB 2057/2057, H2 2057/2057, SQLite
1878/2057, Postgres 2033/1991 (strict) and 2033 (plain), MariaDB 1865/1969, MySQL 1831/1969, ClickHouse first 60
783/859 of 965, Snowflake 1636/1907. Postgres B's 1,991 checks out: 3 `TIMESTAMP_NS` refusals plus 39 "relation does not
exist" cascades = 42 fewer than 2,033 (Postgres-B/statements.tsv.gz).

**What the counts mean -- MUST-KNOW (Read, SetupReplay.java).** "Distinct handled" means "ran without error the first
time it was sent", not "stored the same as H2":
- `record()` keeps the first outcome (SetupReplay.java:365-367): SQLite B reports 2,057 ok with 28 failed sends hidden.
- Tables are compared only when a segment's whole setup succeeded (:271). So on MariaDB and MySQL (351 of 428 segments
  failed), Postgres strict (343), ClickHouse (48 of 60) most stored values were never compared.
- Snowflake ran with `-Dspike.nocompare=true` (tools/run_snowflake.sh): **no Snowflake value was compared at all**, and
  "tests 60, setup ok and tables equal 60" in Snowflake-B-upper-first60/summary.txt means only "setup ran".

**Is the typed comparison sound? Mostly, with blind spots (Read, SetupReplay.java:450-489).** Cells are read by the
H2-declared column type, never the target's actual column type, so a column made as the wrong type but holding the same
digits passes. A DATE is cut to its first 10 characters (hides a stored time part); TIME and VARCHAR use `toString`
(TIME hides its fraction); CHAR strips trailing blanks; a binary cell would print an array identity (none in the
corpus). Within those limits, a difference it reports is real.

**Other cases like 'true' into VARCHAR (Count, from tests.tsv.gz):**
- `TRUE` into a VARCHAR: H2 'TRUE', DuckDB and Postgres 'true', **SQLite '1'** (337 segments). MySQL/MariaDB would store
  '1' too, but were never compared there.
- **SQLite B, non-ISO and date-only text in DATE/TIMESTAMP columns:** 39 segments, 76 distinct tables
  (e.g. `d:2015-8-15`, `t:2015-1-1T00:00:00` against H2's ISO values). SPIKE.md says "31 tests' tables": understated.
  SQLite then compares these dates as text, so later query answers would be wrong. SHOULD-KNOW.
- **SQLite B, a dropped schema's tables survive** ("gone on H2, still here", 35 segments): stale tables, not only the 26
  "already exists" errors SPIKE.md lists.
- TIMESTAMP(9) read as plain TIMESTAMP: Postgres rounds (333 segments), DuckDB truncates (3 more segments). A does the
  same on Postgres today, silently.

**Postgres B strict (Read + Count):** correct as reported. `TIMESTAMP_NS` is refused by the Postgres, MariaDB and MySQL
dialects by name (SqlDdl.java javadoc: "a dialect whose timestamps keep microseconds refuses it by name"); 974 sends
never run; `tradeTable` is never made; 343 of 428 segments fail.

## 3. The corpus lanes -- MUST-KNOW (Unverified)

The roster evidence is **not committed**. SPIKE.md cites `runs/<label>/` (commits, Bazel logs, fail rosters, the
`[spike-B] unread` lines); `tools/run_corpus.sh` writes them to another session's scratchpad, and `git ls-tree` of the
branch has no `runs/`. So "A keeps both rosters", "B moves only ddl::dropAndCreateTable", "6 distinct SELECTs, 22 sends",
"none unread on H2", and the whole "Tests whose setup ran (of 2,613)" column (tools/unblocked.py needs the uncommitted
`corpus2-elapsed.txt`) cannot be checked from the record. By reading, the one move is plausible: A's regex aliases an
unaliased `count(*)` (RawSqlBoundary.java:68-75, 113-114), the test reads `.value('COUNT(*)')` (named there as the
witness), and B passes the SELECT through as written. The test is already listed `UNEXPLAINED dialect` in
spec/src/test/resources/rcorpus/door-parity-duckdb.tsv.findings.txt:165. The build should re-run both lanes and commit
the fail rosters.

The SELECT reads are outside setup (Read): they enter through `SqlSource.RawSql` inside a query (AnsiSqlRenderer.java:682),
and their rows are the test's answer. A rewrites them (alias, CURRENT_TIMESTAMP(), H2VERSION()); B leaves them as written,
by way of the fallback in 1d.

## 4. Snowflake

**T1 bare-name fold -- MUST-KNOW (Read).** The spike's switch folds inside `Snowflake.ident()` (spike Snowflake.java:296-302).
`aliasIdent` and `cteName` call `ident()` (AnsiSqlRenderer.java:2590; Snowflake.java `cteName`), so the switch upper-cases
EVERY identifier: aliases, CTE names, result labels, not only store names. That is broader than D8, which folds "a name
the store declares bare" and keeps "a name the query writes (an alias, a derived label) quoted as written", with two
prerequisites (docs/DIALECT_LEAK_CENSUS_AND_PLAN_2026_10_12.md:564-590). It IS a meaning change for the product: lite's
own Snowflake queries would name `PERSONTABLE` where today they name `"personTable"`. Measured only on the setup replay
of the first 60 tests (965 statements); no product query, no PCT lane ran under it. Also 24 "INSERT, other" failures in
classes-B.txt are unexplained.

**T3 CREATE SCHEMA block -- SHOULD-KNOW (Read).** It is a product DDL change: `Snowflake.render(SqlDdl)` changes what
the product sends for its own schemas too. It is right for the product: probe g shows an unqualified CREATE TABLE after a
CREATE SCHEMA lands in the new schema, which no plan means. It needs no ruling, but it needs the Snowflake lanes, an arm
in the DDL switch (not an `instanceof` override), and care with names: `'USE SCHEMA "' || :s || '"'` breaks on a schema
name holding `"`, and the `$$` body breaks on one holding `$$` (NOTE).

## 5. What gets deleted (Read)

Credible. Build 8 already deletes `HarnessText` (106 lines), `PlanStyle.Writers`, `PRODUCTS` and `withWriters`, leaving
`record PlanStyle(List<Setting> settings, String objectReferenceConnection)` plus `dialect(type)` (checked on
origin/claude/build-raw-sql-f4703r). A MOVES RawSqlBoundary into core as `H2Text`; B can delete it. What remains either
way: `SqlDialect.raw` as the entry point, the referee's second DDL rendering in `EffectPlanner.ddl`. What arrives with B:
H2Reader (586 code lines, more than A's 120), the routing rule from 1c/1d, per-dialect DDL arms (Snowflake's block; the
MariaDB/MySQL `DROP SCHEMA ... CASCADE` and ClickHouse schema gaps B exposes are product DDL bugs that need fixing anyway).

## 6. The three decisions put to the user

1. **TIMESTAMP(9) strict or plain -- already settled.** S181 (RULED 2026-11-10, "refused, never cut") and its cost ruling
   of 2026-11-11 ("refuse for now and put this on feature list") cover it: a value finer than its column is refused,
   never sent to be rounded. Plain would round silently. **Recommend strict**; tell the user the cost (createTablesAndFillDb
   blocked on Postgres, MariaDB, MySQL until the nanosecond type), and record that A's lane on Postgres rounds silently
   today.
2. **Bare-name case -- the user's, with a precedent.** Snowflake: D8 ("fold, as legend-engine does") ruled this for
   Postgres only; extending it changes the product's Snowflake SQL. **Recommend folding store-declared bare names to upper
   case, D8's shape exactly** (not every identifier, as the spike did), measured on Snowflake's PCT lanes first.
   ClickHouse: there is nothing to fold to (it has no case folding); not a decision -- record the corpus text's case
   mismatches as that lane's gap.
3. **executeInDb SELECT reads -- settled in principle.** B4 (ii) (raw text runs as written, as legend-engine does) and
   S447 (a label is each database's own; lite never promises upstream SQL text) say: leave them as written. **Recommend
   leave as written**, route them by site (not by fallback), and bring the one roster move with a register row to the user,
   as every moved answer is.

## MUST-KNOW summary
- The spike's B silently falls back to as-written on anything it cannot read; the SELECT reads only "work" that way.
- Dropping the "am I H2" check makes the reader the gate for every H2 raw statement, users' tests and connection setup
  SQL included; the H2 roster cannot show this.
- "Handled" counts are "ran", not "stored the same"; Snowflake values were never compared; most MariaDB/MySQL/ClickHouse
  segments were never compared.
- The corpus lane logs and the SELECT-read counts are not committed.
- The spike's Snowflake fold changes every identifier, broader than D8, and was never run against product queries.
