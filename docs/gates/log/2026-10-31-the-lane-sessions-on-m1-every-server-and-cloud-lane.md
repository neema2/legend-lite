# 2026-10-31 — The lane sessions on M1: every server and cloud lane identical, ids included (round 8)

The arrangement of D81, round 8: the five lane sessions MEASURE ONLY on 5befecda (M1: one object-id minter per
program) against their 3de15e7d runs, every statement compared and every `'__id'` value called out.

| session | lanes | round 8 (5befecda vs 3de15e7d) |
|---|---|---|
| sibling 1 | Trino channels A and B; Postgres channel B (unprivileged) | identical per test; every statement byte-identical in order, ids included (Postgres `'__id', 'i1'` pairs in up to 86 statements per suite; Trino `"__id"` fields in up to 170); 0 errors in 15 logs; whole logs 0 differing lines |
| sibling 1b | SQLite, MariaDB, MySQL, ClickHouse, channels A and B (40 targets) | identical per test (0 of 20 rows); 117,990 `'__id'` values unchanged (the same 26, all `i<n>`); 39 of 40 targets byte-identical in order, the 40th one SQLite record carrying the anonymous id that flips between runs (not an `'__id'`, predates this work); system and effect statements identical |
| sibling 2 | Snowflake, channels A and B | identical per test; every statement byte-identical in order in all 10 suites, the 46 system statements included; no `'__id'` value changed |
| sibling 3 | Databricks, channels A and B | identical per test; every statement byte-identical in order in all 10 targets; 4,612 `'__id'` occurrences, the same 26 values in the same sequence |
| sibling 4 | BigQuery, channels A and B | identical per test (the known `removeDuplicates` failure included); all 10 dumps byte-identical in order; channel B's `'__id'` counts unchanged |

No `NotImplementedException` or `IllegalStateException` anywhere; every keyword scan unchanged. The only red is main's:
SQLite channel B essential at 332.

CI on 5befecda (run 41228804475): all 35 Linux, linux-arm and Windows jobs passed; the 15 macOS jobs were cancelled with
no runner assigned, for the third push in a row, which alone left `gates green` red (PR comment 6546129674).
