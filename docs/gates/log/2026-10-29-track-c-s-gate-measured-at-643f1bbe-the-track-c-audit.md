# 2026-10-29 — track C's gate, measured at 643f1bbe; the track C audit

The chain the track C entry above names, run as root in the cloud container after the commit: `//core:core_tests`,
`//core:guardrails`, `//core:census`, `//pct:pct_discipline`, `//core:mongodb_plan_test` 29 of 29; `//spec:judge_lanes`,
`//gates:corpus_duckdb`, `//gates:corpus_h2` 12 of 12 (the rosters unchanged, both judges); the PCT lanes 21 of 21
(channel B x5 on DuckDB identical, `//pct:pct_h2`, channel A x5 on DuckDB, SQLite and MongoDB exact); the nine Postgres
targets as the unprivileged user 9 of 9; `//datacube:python_execute_test` passes. Not measured: the lanes (the S1.4
entry, item 5). The track C audit: the entry "the track C audit recorded" (33737fa2) and the decisions log D41. CI on
PR #80 at `643f1bbe` (run 40818308003): `windows / parser_equivalence` died at Bazel's repository fetch (Maven Central
403 on two pinned jars, before any test; commented on the PR), the run then superseded by the records push.
