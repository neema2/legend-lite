# 2026-10-29 — B1b's gate, measured at 6cf0e83b; the B1b audit

The chain the B1b entry above names, run as root in the cloud container after the commit: `//core:core_tests`,
`//core:guardrails`, `//core:census`, `//pct:pct_discipline`, `//core:mongodb_plan_test` 29 of 29; `//spec:judge_lanes`,
`//gates:corpus_duckdb`, `//gates:corpus_h2` 12 of 12 (the rosters unchanged, both judges); the PCT lanes 21 of 21
(channel B x5 on DuckDB, `//pct:pct_h2`, channel A x5 on DuckDB, SQLite and MongoDB); the nine Postgres targets as the
unprivileged user 9 of 9; `//datacube:python_execute_test` passes. Not measured: the lanes (the S1.4 entry, item 5).

The B1b audit (an independent agent, read-only against `6cf0e83b` and the pinned sources; the decisions log D38):
every behavior question CONFIRMED with file:line evidence (the established state's key and logic, the two sides'
identity compare, the transaction brackets, the trace on every send, the system route's seeding, the version read, the
generator's door, the MongoDB refusals, the guards' dated notes, the ledger's 2290 reproduced exactly, the records'
counts and names); two cosmetic findings (a dangling javadoc link in `PlanSessions.statementsOf`, a stale "ambient
connection" comment in the driver) and one guard limit (an ArchUnit dependency rule cannot see a `.connection()` call
chained into a `com.legend` callee) fixed with B2's commit: the spelling pinned at zero over the thirteen files
(`JavaEvalLedgerTest.theBodyDriverSpellsNoConnection`), and MongoDB's `version()` refused by name.
