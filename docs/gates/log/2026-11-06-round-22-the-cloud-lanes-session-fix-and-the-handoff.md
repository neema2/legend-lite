# 2026-11-06 — Round 22, the cloud lanes' session fix, and the handoff

**Round 22** (PCT, every suite; channel A; channel B under BOTH and under the DATABASE judge alone; no "the runtime
wall" line, no unledgered failure anywhere): DuckDB and H2 (local) green; Postgres, SQLite, MongoDB (A) 35/35 at
`b59aeedd`; Trino, MongoDB (A) 16/16 at `b59aeedd`; Databricks 15/15 at `b59aeedd`; MariaDB, MySQL 20/20 at
`4a492594`; ClickHouse 10/10 channel B at `c1bf51fc`; Snowflake 15/15 at `b59aeedd` (resent from its logs after the
usage limit stopped it: essential {335,10}, grammar {133,4}, relation {469}, standard {205}, unclassified {93}, the
same under both settings; times within ~10% of round 21 but BOTH relation 647 -> 533 s, BOTH essential and standard
still ~700 s against 588/596 s in round 18). BigQuery at `b59aeedd` (resent from its logs): **the bound-list shape accepted** (no refusal in any of its 15 runs;
`exists::testExistsInSelect` passes under both judges, largest statement 80,958 under BOTH and 360,665 under the
database judge, against 1,244,880 in round 21); channel A 5/5; channel B essential {330,15}, relation {457,12},
standard {205}, unclassified {91,2}; grammar red twice: `equal::testEqualNonPrimitive` under the database judge alone
(its fused statement 2,132,166 characters, past BigQuery's 1,024K -- `b59aeedd` predates the budget, `c1bf51fc`, which
splits it under 500K), and `filter::testFilterInstance` passing while ledgered as failing under both settings (the
lane reads it as row order, UNNEST without an ordinal, not a fix). Asked again at `5d870b40`, grammar twice under each
setting, to confirm the budget and tell a flaky row from a fix. The census per lane is the
handoff's §5.2.

**One session per held cloud connection** (`7c93fbc5`, the owner's quick win): `CloudBackend.open()` answered a new
unclosable proxy per call, the platform keys its session by the connection object (`TestSessions.over`), so channel B
made a new session per test and re-sent the session statements (`SET TimeZone`) before every test -- on Snowflake one
of the database judge's two statements per test, ~0.3-0.5 s each. One view per held session now; channel A's own
workaround (`PctBackend.heldSession`) stays, its comment updated. Checks: //core:core_tests_lib and //pct:all build;
measured on Snowflake at `5d870b40` (channel B essential, DATABASE judge, `sql-sizes`): `session` statements 343 -> 1 per
suite, census unchanged {335,10}, 293 -> 265 s (-10%; the estimate of "about half" was wrong: a session statement costs
~0.16 s there, and the suite's 358 `body` statements sum 4,413,833 characters -- the time is the SQL's size).

**Also on the branch:** `78554443`, another session's fix of CI on `28a27931` (`PostgresArmTest` compile, broken by
`53b52c80`; the stress suites' walk door; three generated files regenerated). CI's corpus lanes stay red on
`strictdate::testProject` (both lanes, from before 2026-11-05).

**The handoff:** `docs/PCT_CORE_CLOSEOUT_START_HERE_2026_11_06.md` (the rules and tenets, the concepts, why BOTH plans
a different program from the DATABASE judge alone, the state, the roadmap from PCT and core at 100% to lean SQL, the
measurements and lessons, the checks, the lane sessions, the research index, the open work), pointed to from
`AGENTS.md`. The old container's three worktrees with uncommitted work are copied to `claude/backup-*-2026-11-06`.
