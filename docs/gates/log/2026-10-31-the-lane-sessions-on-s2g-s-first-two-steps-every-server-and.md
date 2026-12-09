# 2026-10-31 — The lane sessions on S2g's first two steps: every server and cloud lane identical, statements included (round 4)

The arrangement of D81, round 4: the five lane sessions MEASURE ONLY on b84b51df (S2g's first two steps, a pure move)
against their 745b76de runs, asked for every statement as well as every test, since nothing observable may move.

| session | lanes | round 4 (b84b51df vs 745b76de) |
|---|---|---|
| sibling 1 | Trino channels A and B; Postgres channel B (unprivileged) | identical per test; both commits re-run with the SQL dumped: 22,680 statements per commit (session, system, fallback and plan statements), byte-identical in order (`cmp`, no normalization); whole logs 0 differing lines |
| sibling 1b | SQLite, MariaDB, MySQL, ClickHouse, channels A and B (40 targets) | identical per test; every engine-JSON marker's SQL byte-identical in order (these runs dump no SQL; a re-run with it offered); whole logs differ only in the echo's let order and one ClickHouse result's row order |
| sibling 2 | Snowflake, channels A and B | identical per test; every statement, session statements included, byte-identical in order in all 10 suites |
| sibling 3 | Databricks, channels A and B | identical per test; every statement, session statements included, byte-identical in order in all 10 targets |
| sibling 4 | BigQuery, channels A and B | identical per test (the known `filter::testFilterInstance` UNION ALL order message, same verdict); every statement byte-identical in order in all 10 dumps |

The only red is main's: SQLite channel B essential at 332 (and BigQuery channel A essential's failure block,
`removeDuplicates...MixedTypes`, identical); the user's ruling on it is owed. CI on b84b51df (run 41171130793) green on
every OS; on 3c18418e (S2g's third step) two reds not of the commit -- a runner's disk filled before any test ran, and
one drag-timing check of DataCube's layout page on Linux (two 70 ms browser tasks) -- both green on e7b9d9a5's run.
