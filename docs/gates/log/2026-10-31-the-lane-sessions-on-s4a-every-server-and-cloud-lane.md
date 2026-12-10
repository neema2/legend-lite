# 2026-10-31 — The lane sessions on S4a: every server and cloud lane identical, statements included (round 7)

The arrangement of D81, round 7: the five lane sessions MEASURE ONLY on 3de15e7d (S4a's code, 8a842acb, plus docs)
against their fe643205 runs. Every statement was compared, the system statements in particular, since S4a opens the
system route's session after planning instead of before.

| session | lanes | round 7 (3de15e7d vs fe643205) |
|---|---|---|
| sibling 1 | Trino channels A and B; Postgres channel B (unprivileged) | identical per test; every statement byte-identical in order (Trino A 1688/1108/948/1410/244, Trino B 2747/1237/1967/2303/433, Postgres B 2727/1169/1967/2303/429); the 46 system statements (Postgres channel B grammar) byte-identical in the same positions; whole logs 0 differing lines |
| sibling 1b | SQLite, MariaDB, MySQL, ClickHouse, channels A and B (40 targets) | identical per test (0 of 20 rows); 92,841 statement records (session 52,208, other 29,689, fallback 10,610, system 262, statement 68, seed 4), 40 of 40 targets byte-identical in order; system statements (MariaDB 52, MySQL 51, ClickHouse 45, SQLite 114) and effect statements identical |
| sibling 2 | Snowflake, channels A and B | identical per test; every statement byte-identical in order in all 10 suites; the 46 system statements (channel B grammar) identical |
| sibling 3 | Databricks, channels A and B | identical per test; every statement byte-identical in order in all 10 targets, session, system (36) and effect statements included |
| sibling 4 | BigQuery, channels A and B | identical per test (no flake this round); all 10 dumps byte-identical in order; the system and session temporary-table statements (channel A grammar 2, channel B grammar 45) identical |

No "names the store's tables" error, no `NotImplementedException` or `IllegalStateException` anywhere; every keyword
scan unchanged. The only red is main's: SQLite channel B essential at 332.

CI on the M0 checkpoint had two infrastructure failures. On 3de15e7d:
- `windows / pct_duckdb` failed while loading, on Maven Central 403s;
- every macOS job was cancelled with no runner.

On 96affb24, every Linux, linux-arm and Windows job passed, `windows / pct_duckdb` included. The macOS jobs were again
cancelled with no runner assigned (`runner_id` 0, about 8 minutes queued), which alone left `gates green` red. This
session cannot re-run jobs (403); PR comment 6546129674 records both.
