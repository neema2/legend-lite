# 2026-10-31 — The lane sessions on S2d and S2j: every server and cloud lane identical, effect statements included (round 6)

The arrangement of D81, round 6: the five lane sessions MEASURE ONLY on fe643205 (S2d: an effect's statements
planned; S2j's view SQL) against their 90896121 runs. Every statement was compared, effect statements in particular.

| session | lanes | round 6 (fe643205 vs 90896121) |
|---|---|---|
| sibling 1 | Trino channels A and B; Postgres channel B (unprivileged) | identical per test; every statement byte-identical (Trino A 1688/1108/948/1410/244, Trino B 2747/1237/1967/2303/433, Postgres B 2727/1169/1967/2303/429); whole logs 0 differing lines; these channels send no effect natives (only the 45-46 system statements of Postgres channel B grammar, identical) |
| sibling 1b | SQLite, MariaDB, MySQL, ClickHouse, channels A and B (40 targets) | identical per test (0 of 20 rows); 92,841 statement records, the same per target and kind as round 5; 38 of 40 byte-identical, 2 differing only in the generated anonymous id inside a test's literal (run-to-run); effect statements identical in text, order and count (SQLite CREATE 35 DROP 35 INSERT 12; MariaDB CREATE 35 INSERT 12 SET 27,447; MySQL CREATE 35 INSERT 12 SET 23,538; ClickHouse CREATE 35 INSERT 12) |
| sibling 2 | Snowflake, channels A and B | identical per test; every statement byte-identical in all 10 suites; no effect DDL on this lane (45 system INSERTs identical) |
| sibling 3 | Databricks, channels A and B | identical per test on both channels; every statement byte-identical in order in all 10 targets, session, system and effect statements included (channel B grammar 34, channel A grammar 1) |
| sibling 4 | BigQuery, channels A and B | identical per test (the known `testFilterInstance` row-order message, same verdict); all 10 dumps byte-identical; the effect and DDL statements only the system and session temporary tables, identical |

No `NotImplementedException`, `IllegalStateException` or "is EFFECT but no arm" anywhere; every keyword scan
unchanged. The only red is main's: SQLite channel B essential at 332.
