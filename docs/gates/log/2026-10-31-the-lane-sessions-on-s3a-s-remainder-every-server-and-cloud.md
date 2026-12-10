# 2026-10-31 — The lane sessions on S3a's remainder: every server and cloud lane identical per test (round 3)

The arrangement of D81, round 3: the five lane sessions MEASURE ONLY on 745b76de (S3a's remainder: the staticizer
deleted, a dynamic pivot's key compared as the database's text) against their 29286366 runs. The pivots' statements
were asked about by name, since they change by design.

| session | lanes | round 3 (745b76de vs 29286366) |
|---|---|---|
| sibling 1 | Trino channels A and B; Postgres channel B (unprivileged) | identical per test |
| sibling 1b | SQLite, MariaDB, MySQL, ClickHouse, channels A and B | identical per test |
| sibling 2 | Snowflake, channels A and B | identical per test; channel B relation 1,531 -> 1,503 statements (the staticizer's 14 key reads, each dumped twice, gone; the native `PIVOT` statements byte-identical); channel A relation: 5 dynamic pivot bodies changed only in the key comparison (`CAST("year" AS VARCHAR) = ?` for `"year" = CAST(? AS BIGINT)`); every other statement byte-identical |
| sibling 3 | Databricks, channels A and B | identical per test on both channels (A: essential 345/0, grammar 137/0, relation 469/0, standard 205/0, unclassified 93/0; B: 0 differences per test in every suite); channel B relation 1,522 -> 1,494 (the same 28 key reads); channel A relation 5 of 474 statements changed (``CAST(`year` AS STRING) = ?``), all 5 still pass; the keyword scan (variant, JSON, reported, raw grid, grid report, DialectCapability, snapshot, pivot) 0 new, 0 gone |
| sibling 4 | BigQuery, channels A and B | identical per test; the same statement picture (28 fewer on channel B relation, 5 channel A pivot bodies `CAST(year AS STRING) = ?`); one message differs with the same verdict, `filter::testFilterInstance` (the known UNION ALL with no ORDER BY) |

No dynamic pivot test changed outcome on any lane; no REAL or float key appears among the lanes' pivots as a changed
outcome. The two reds are main's, as every round: SQLite channel B essential at 332 and BigQuery channel A essential
(`removeDuplicates...MixedTypes`); the user's ruling on both is owed. CI on 745b76de (run 41164742968): green on every
OS ("gates green" 04:12Z).
