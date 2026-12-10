# The heavy failures: status (the orchestrator's tracking table)

Kept by the orchestrator session (`session_0195rQEnXwDHNqJoHBJgXKmP`) on `claude/laughing-edison-us83jj`, per
`ORCHESTRATE.md` section 8. The user, 2026-12-10, of the plan brought to them: "Yes do 5 sessions, don't worry about
cloud or token cost for now", and "You should be able to run throw away CI specifically for platform or job that you
want to run only - from a branch we have like 500 slots so feel free to iterate quickly on just the jobs you need to
run". Five workers, not the brief's four: A2 split from A (A1 and A3 load upstream's world through the front end and
may share a cause; A2's first reading is warehouse-only, and corpus runs are the long pole). Each worker's brief is in
`workers/`.

## Workers

| Worker | Items | Branch | Session | Draft PR |
|---|---|---|---|---|
| A, the front end's corpus measures | A1, A3 | `claude/heavy-a-corpus` | `session_0195rQEoVLieZXNVhGY6PekR` | |
| A2, the warehouse verdict | A2 | `claude/heavy-a2-warehouse` | `session_0195rQEkwEd9WXeKtTVdp71p` | |
| B, DataCube | B1, B2 | `claude/heavy-b-datacube` | `session_0195rQEjdahkJq6roXxZnv7N` | |
| C, PCT channel B | C3, C1, C2 | `claude/heavy-c-pct` | `session_0195rQEoH3nUGcQuURaGqpE7` | |
| D, timing and memory | D1, D2 | `claude/heavy-d-limits` | `session_0195rQEoHsuQHbyJbg4DXekN` | |

## Items

| Item | Target | Worker | Root cause | Report to user | Fix PR | On main, next night |
|---|---|---|---|---|---|---|
| A1 | `//spec:update_reference_lane_test` | A | | | | |
| A2 | `//spec:corpus_warehouse_verdict` | A2 | | | | |
| A3 | `//spec:manifest_world_census` | A | | | | |
| B1 | `//datacube:timeseries_sql_measure` | B | | | | |
| B2 | `//datacube:ts_examples_measure` | B | | | | |
| C1 | `//pct:pct_channel_b_lite_postgres_standard` (arm) | C | | | | |
| C2 | `//pct:pct_channel_b_bigquery` | C | | | | |
| C3 | `//pct:pct_channel_b_mariadb` | C | | | | |
| D1 | `//core:ts_replay_postgres_test` | D | | | | |
| D2 | `//core:seam_benchmark_small_heap` | D | | | | |

## Rulings asked of the user

(none yet)

## CI problems found in passing (for the user; not fixed here)

- 2026-12-10, no dispatch runs one heavy target (the user: "I hope don't have to run whole platform for one job"):
  `gate.yml`'s dispatch runs only the named lanes, one job each from the cache, and only the 16 per-push lanes can be
  named (`gates-run.yml`'s lanes mode); the heavy groups and the cloud suites are reached only by a `nightly.yml` trial,
  which runs a whole platform afresh (`nightly: true`), or all four cloud suites. `gates-run.yml` already has a
  `suites` mode; a `gate.yml` dispatch input reaching it (or a targets input) would give one job per heavy group. CI's
  files are the CI session's (ORCHESTRATE.md section 7): brought to the user, not made.

## Log

- 2026-12-10: plan approved; five worker briefs written (`workers/`); sessions started 06:56 UTC.
