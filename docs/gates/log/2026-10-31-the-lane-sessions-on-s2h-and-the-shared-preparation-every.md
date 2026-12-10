# 2026-10-31 — The lane sessions on S2h and the shared preparation: every server and cloud lane identical, statements included (round 5)

The arrangement of D81, round 5: the five lane sessions MEASURE ONLY on 90896121 (S2g's third step, S2b, S2h and the
shared preparation: four moves of planning work) against their b84b51df runs, every statement compared, and asked in
particular for any "names the store's tables" error (the check S2h added) and any change in the system statements.

| session | lanes | round 5 (90896121 vs b84b51df) |
|---|---|---|
| sibling 1 | Trino channels A and B; Postgres channel B (unprivileged) | identical per test; both commits with the SQL dumped: 22,680 statements per commit, byte-identical in order (`cmp`); the system statements (46, Postgres channel B grammar) identical; whole logs 0 differing lines |
| sibling 1b | SQLite, MariaDB, MySQL, ClickHouse, channels A and B (40 targets) | identical per test (0 of 20 rows); both commits re-run with the SQL dumped: 92,841 statement records per commit (session 52,208, other 29,689, fallback 10,610, system 262, statement 68, seed 4), 39 of 40 targets byte-identical in order, the 40th differing in one generated anonymous id inside a test's own literal (run-to-run, seen both ways in earlier rounds); the system statements (MariaDB 52, MySQL 51, ClickHouse 45, SQLite 114) identical in order |
| sibling 2 | Snowflake, channels A and B | identical per test; every statement byte-identical in order; the system statements (46, channel B grammar) identical |
| sibling 3 | Databricks, channels A and B | identical per test; every statement byte-identical in order in all 10 targets; the system statements (36, channel B grammar) identical |
| sibling 4 | BigQuery, channels A and B | identical per test (the known `filter::testFilterInstance` order message, same verdict); every statement byte-identical in order; the system statements (45, channel B grammar: `CREATE TEMP TABLE` ...) identical |

No "names the store's tables" error and no `IllegalStateException` anywhere; every keyword scan unchanged. The only
red is main's: SQLite channel B essential at 332. CI on 4cb6358b (S2d) green on every OS (run 41185519882); on
90896121 one red not of the commit (`linux / pct_h2`: the runner's disk filled before any test ran).
