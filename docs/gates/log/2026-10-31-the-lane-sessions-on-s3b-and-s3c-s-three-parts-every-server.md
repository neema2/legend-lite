# 2026-10-31 — The lane sessions on S3b and S3c's three parts: every server and cloud lane identical per test (two rounds)

The arrangement of D81 (the user, 2026-10-30: "use the other warm sessions here to run all the tests on the other
server and cloud backends so we gain comfort on those as well"), the plan's §4 (the heavy lanes at every S3 step):
the five lane sessions MEASURE ONLY -- no edits, commits, pushes or credential reads -- on 77dfa672 (S3a's first part,
S3b, S3c's first two parts) against their PR #82 runs (86d60625), then on 29286366 (S3c's third part and the audit's
fold) against 77dfa672.

| session | lanes | round 1 (77dfa672 vs 86d60625) | round 2 (29286366 vs 77dfa672) |
|---|---|---|---|
| sibling 1 | Trino channels A and B; Postgres channel B (unprivileged) | identical per test; 0 whole-log difference | identical per test; 0 whole-log difference |
| sibling 1b | SQLite, MariaDB, MySQL, ClickHouse, channels A and B (40 targets) | identical per test; only the echo's let order and engine-JSON row order differ | identical per test; the same |
| sibling 2 | Snowflake, channels A and B | identical per test; 12 channel B statements changed (6 pivot #TDS texts lose a re-projection layer: S3a's first part, by design) and 14 side statements run one place earlier (the sides planned before any is sent) | identical per test; every statement byte-identical |
| sibling 3 | Databricks, channels A and B | identical per test; the same 12 changed and 14 moved statements; channel B relation timed out at 900 s in the batch (881 s at the base) and passed alone, identical | identical per test; every statement byte-identical; channel B relation alone 670 s |
| sibling 4 | BigQuery, channels A and B | identical per test; one message (`filter::testFilterInstance`, a UNION ALL with no ORDER BY read in two orders) matches main's and one base run's, not the other's | identical per test |

No body on these lanes reaches a raw grid's report (the refusal by name on a dialect not measured for it appears 0
times) or moves under the dialect's declared snapshot. The two reds every round are main's: SQLite channel B
essential at 332 (`removeDuplicates...MixedTypes`, `SQLITE_TOOBIG`: lite's SQLite spelling of a mixed list's dedup and
sort, 1.8 MB, measured 2026-10-31) and BigQuery channel A essential (the same test refused at render: "a list of lists
reached BigQuery, whose arrays hold no array"); the user's ruling on both is owed.
