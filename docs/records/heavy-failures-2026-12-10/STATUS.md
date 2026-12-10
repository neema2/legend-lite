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
| A, the front end's corpus measures | A1, A3 | `claude/heavy-a-corpus` | `session_0195rQEoVLieZXNVhGY6PekR` | #183 |
| A2, the warehouse verdict | A2 | `claude/heavy-a2-warehouse` | `session_0195rQEkwEd9WXeKtTVdp71p` | #182 |
| B, DataCube | B1, B2 | `claude/heavy-b-datacube` | `session_0195rQEjdahkJq6roXxZnv7N` | #180 |
| C, PCT channel B | C3, C1, C2 | `claude/heavy-c-pct` | `session_0195rQEoH3nUGcQuURaGqpE7` | #179 (C3), #186 (C1), C2's to come |
| D, timing and memory | D1, D2 | `claude/heavy-d-limits` | `session_0195rQEoHsuQHbyJbg4DXekN` | #181 (records; superseded), #184, #185 |

## Items

| Item | Target | Worker | Root cause | Report to user | Fix PR | On main, next night |
|---|---|---|---|---|---|---|
| A1 | `//spec:update_reference_lane_test` | A | Proven: today's diff is NOT a regression: S463 (ruled 2026-12-03) refuses `is` of a primitive, and `624aec3fd` (2026-12-04) walled testIsEnum and testIsPrimitive a day after the golden's re-bless; their 48 call sites are every moved line (probe: S463 lifted, the report equals the golden). BIGGER: the 2026-12-03 re-bless `d94a88ed6` ("(measurement)") hid AGREE 79,436 -> 74,637 and OVERLOAD 70 -> 40 with no cause: `b45280a41`/`be118a48f` (2026-11-27, step 6) strip a body comparison's source position (`EqualityClasses.notTheQuerys`), so the lane reads them ABSENT (probe: positions kept, AGREE 79,621, OVERLOAD 70). Checked by the orchestrator (the commits, the golden's history, the code) | 2026-12-10, rulings asked: agree the re-bless for S463 (and A3); (c) comparisons keep their positions (the product) or the lane adapts | | |
| A2 | `//spec:corpus_warehouse_verdict` | A2 | Proven: warehouse-only. The warehouse's JDBC driver (`WhStatement`) binds no parameter (every setter and `getParameterMetaData` throw Unsupported); since November core's DuckDB plans bind four kinds of slot (data: payloads `fba0a0f18`/`101b557bf`, a CSV path's check `eb5ff81fd`, a region's key, the #stamp id `e743dadad`); the server takes them since `a9a6ac4b5` (2026-11-17), the client was never wired. No single breaking commit. Reproduced locally (LOST 41, same names); each test's error by setter. Checked by the orchestrator (the setters, the commits) | 2026-12-10, no ruling on answers; go sent (the count from the server's describe; no per-family bisect) | #182 | |
| A3 | `//spec:manifest_world_census` | A | Proven: the 28th wall is legend-pure's cast.pure (`Primitive P(x:Integer[1]) extends Integer`, `P(8)`): `NameResolver` (408-415) rebuilds a primitive extension without its type variables whenever its base resolves to another spelling, and never resolves the variables' types; harmless until `3e7e1d1d2` (2026-11-05) checked type-variable values. Probe: kept and resolved, loadWalls 27, PASSED. Checked by the orchestrator | 2026-12-10, no ruling needed; go sent | #183 | |
| A2b | `//spec:corpus_warehouse_verdict`: `loadCsv::testLoadCsv` | A2 | Found while fixing A2: a second, independent cause. Since `eb5ff81fd` (2026-11-10) core stages a CSV in the CLIENT's temp directory and the database reads it by path (`read_csv(?)`); the warehouse is a server whose database is locked to its own import directory (`Database.lockDown`), so it cannot read a client's path. A design gap in how a CSV reaches a server database. Checked by the orchestrator (both) | 2026-12-10, ruled: "A2b okay" (reading (ii)); go sent. Reframed by the 2026-11-10 data-delivery ruling (`docs/DATA_DELIVERY_DESIGN_2026_11_10.md`: a database that cannot read files refuses by name; no Java binds data; the server's startup settings name its folders; native loaders one database at a time, when needed): shipping the bytes is against it. Readings: (i) refuse by name (needs a fact on the connection, and a per-lane exception), (ii) the runner stages into the folder the server names (recommended), (iii) a native upload loader for the warehouse | | |
| B1 | `//datacube:timeseries_sql_measure` | B | Proven: `2abbcf59d` (2026-11-15, C5-T step 6) made Node's DuckDB sends refuse a statement outside a run and wrapped every test's own sends in `asTest`; the two `manual` measures were not in the suite it checked and kept sending on the bare engine. Probe: wrapped, both pass. Checked by the orchestrator (the commit, the lines, the measures unchanged since 2026-11-13) | 2026-12-10, no ruling needed; go sent | #180, ready to merge (head `c13a8e7d0`; gates 48493237844 green; heavy 48493820562: `timeseries_sql_measure` PASSED, checked by the orchestrator in its job log); MERGED 2026-12-10 (`54289803`) | after the next night |
| B2 | `//datacube:ts_examples_measure` | B | Proven: `2abbcf59d` (2026-11-15, C5-T step 6) made Node's DuckDB sends refuse a statement outside a run and wrapped every test's own sends in `asTest`; the two `manual` measures were not in the suite it checked and kept sending on the bare engine. Probe: wrapped, both pass. Checked by the orchestrator (the commit, the lines, the measures unchanged since 2026-11-13) | 2026-12-10, no ruling needed; go sent | #180, ready to merge (head `c13a8e7d0`; gates 48493237844 green; heavy 48493820562: `ts_examples_measure` PASSED, checked by the orchestrator in its job log); MERGED 2026-12-10 (`54289803`) | after the next night |
| C1 | `//pct:pct_channel_b_lite_postgres_standard` (arm) | C | Proven: Postgres's `float8_accum` is contracted to a fused multiply-add by GCC on arm64, not on x86-64, so `stddev_samp` answers 3.14 on arm and 3.1399999999999997 on x86 (register S421, ruled 2026-11-26); channel B's `ledger.tsv` rows (265, 553) have no CPU condition, channel A's do. No breaking commit: red since its first arm run. Checked by the orchestrator (the formula rerun with and without FMA; arm log line 699) | 2026-12-10, ruled: "C1 okay"; go sent | #186 (`claude/heavy-c1-cpu-ledger`, `68b71309`): an `@x86_64` lane qualifier, closed; arm dispatch running | |
| C2 | `//pct:pct_channel_b_bigquery` | C | Proven: the host judge's batch puts `assertEquals([], coalesce([], []))`'s side in a UNION ALL branch as `COALESCE(NULL, NULL)` under a VARCHAR label; BigQuery types it INT64; the dialect's `rootNulls` casts a NULL-shaped value to its label only at the root (`depth != 0`, `BigQuery.java:475`). Jaro-Winkler already ledgered (225-226); the other 16 of 19 were #152's date tests, now passing. Reproduced on the account (ledger (3), 88 PASS). Checked by the orchestrator (`rootNulls`) | 2026-12-10, no ruling needed; go sent | | |
| C3 | `//pct:pct_channel_b_mariadb` | C | Proven: a LATENT FLAKE, passing by luck. The host side batch numbers a side with no defined ordinal by `ROW_NUMBER() OVER ()`; a list literal of instances (`SELECT UNNEST(<array literal>)`, MariaDB: a UNION ALL of one-row selects) has none in `SideOrdinal.defined`, and MariaDB 11.4's window filesort rotates it. Green since #152 (2026-12-06) moved every other side onto the product's planner ("10 to 50 order-only failures a run to 3"); what is left is the zip tests' Pair lists. Repro on main: `--runs_per_test=4`, essential FAILED 2 of 4. Checked by the orchestrator (#152's text, `SideOrdinal`'s cases) | 2026-12-10, no ruling needed (the equality rule); go sent | #179 (`fe243b76`): a literal list as a UNION ALL of one FROM-less select per element carrying its index (a VALUES form broke ClickHouse's nested Pairs); MariaDB channel B 50 of 50; no SQL pin moved; heavy and cloud once on the final commit | |
| D1 | `//core:ts_replay_postgres_test` | D | Proven: a race with Postgres's auto-analyze. The replay loads and queries at once; before statistics exist Postgres estimates `gallery_prices WHERE symbol='SPX'` at 5 rows (about 1,300) and plans the Sharpe statement's last join as a Nested Loop under the CASE/power() join filter (38-120 s); after auto-analyze, a Hash Join (about 0.1 s). Since `23a007a3f` (2026-11-08). Probe: `ANALYZE` before sharpe A: 236 ms, the test 37 s instead of 117 s. Checked by the orchestrator (the night's 120,119 / 389 / 361 ms, the commit, `TsScaleMeasureTest`'s ANALYZE) | 2026-12-10, ruled: "D1 okay"; go sent | #184 (`claude/heavy-d1-replay-analyze`) | |
| D2 | `//core:seam_benchmark_small_heap` | D | Proven: path 5 (the whole CSV text in one value) runs out of memory under 256 MB by design (the 2026-10-18 record; `mustDrain` false), and H2 shuts its database down on any out-of-memory (H2 2.5.252 `Command.java`); `feb7c13bb` (2026-11-01) added the product paths after path 5 on the same connection, asserted for H2 lazy, so they meet a closed database. Probe: path 5 skipped on H2 under the small heap, PASSED. Checked by the orchestrator (the record, the commit, path 2''s same note in the code) | 2026-12-10, ruled: "D2 yes/okay"; go sent | #185 (`claude/heavy-d2-small-heap`) | |

## Rulings asked of the user

**Ruled by the user, 2026-12-10:** "C1 okay" (option (a)); "D1 okay" (option (a), the seed; (b) and (c) follow-ups); "D2 yes/okay" (the purpose confirmed; option (a)); "A2b okay" (reading (ii); (i) and (iii) follow-ups). Go sent to workers C, D and A2.

- C1 (2026-12-10): how channel B's ledger holds an answer that differs by CPU: (a) a closed CPU qualifier on a lane, as channel A's `os.arch` row; (b) the two-pass formula on Postgres (declined 2026-11-26); (c) a tolerance (against the equality and text rules).
- D2 (2026-12-10): what the small-heap run shows (the 10-18 record: the streaming and product paths drain in 256 MB; the whole text is measured, expected not to); path 5 on H2 (a) apart, on its own in-memory database, (b) last, or (c) left out.
- D1 (2026-12-10): `ANALYZE` after the load in the test's seed (as `TsScaleMeasureTest`), or in lite's own load step on Postgres (a product change: the plan's load would carry the statement); and the Sharpe SQL's shape (a join of window results under an error-raising CASE) as a G3 backlog item.

## Follow-ups for the user (recorded, not done in this program)

- D1 (b): `ANALYZE` after a load in lite's own load step on Postgres (a planned statement of the load, the Postgres dialect's), so a user who loads and queries at once does not meet the cold-statistics plan.
- D1 (c): the Sharpe SQL's shape (a join of window results under an error-raising CASE as the join filter) turns a bad estimate into a quadratic run: a G3 lean-SQL candidate.
- A2b (i): a database that cannot read the runner's files refuses a CSV load by name, the connection saying so (the dialect alone cannot tell a fenced warehouse).
- A2b (iii): a native CSV upload for the warehouse (to its import directory), the only way for a truly remote warehouse; the 2026-11-10 ruling: "added one database at a time, only when someone needs it".
- C2: an empty `[]` is labelled VARCHAR in a planned side; if that is a default, an invariant-4 question (worker C to say where it comes from).
- C3: the other side shapes that still reach `ROW_NUMBER() OVER ()` (worker C to list them).

## CI problems found in passing (for the user; not fixed here)

- 2026-12-10, no dispatch runs one heavy target (the user: "I hope don't have to run whole platform for one job"):
  `gate.yml`'s dispatch runs only the named lanes, one job each from the cache, and only the 16 per-push lanes can be
  named (`gates-run.yml`'s lanes mode); the heavy groups and the cloud suites are reached only by a `nightly.yml` trial,
  which runs a whole platform afresh (`nightly: true`), or all four cloud suites. `gates-run.yml` already has a
  `suites` mode; a `gate.yml` dispatch input reaching it (or a targets input) would give one job per heavy group. CI's
  files are the CI session's (ORCHESTRATE.md section 7): brought to the user, not made.
- 2026-12-10, worker B: a `manual` test is in no per-push lane, so a change that tightens a shared rule can leave it red
  until a heavy run: B1 and B2 went red on 2026-11-15 and were first listed on 2026-12-08.
- 2026-12-10, worker A2: the warehouse verdict, a `manual` heavy lane, was the only test of the warehouse's JDBC driver
  against core's plans, and went red unseen (last green 2026-10-17, red by 2026-11-26).

## Log

- 2026-12-10: plan approved; five worker briefs written (`workers/`); sessions started 06:56 UTC.
- 07:00: C1's report (worker C, #179); checked; brought to the user.
- 07:01: B1/B2's report (worker B, #180); checked; brought to the user; go sent (no ruling needed).
- 07:08: B's fix on #180 (f8cc04fae), gates green, audit clean; orchestrator's review asks the audit's hoist (the timed region) and one run-heavy, the two targets' own lines read (the known-red list leaves the job green either way).
- 07:04: C3's report (worker C, #179); checked; brought to the user; go sent (no ruling needed). C2 corrected: Jaro-Winkler already ledgered.
- 08:10: the user: "Okay on is()" (S463 kept, enum-against-primitive included; the refusal holds at every door: `Typer` applies it before the edition); "Why do you keep asking about 180? If it's ready then it's ready" (read as: a fix PR that is green and checked is merged without asking again): #180 marked ready and MERGED (`54289803`); B1, B2's known-red entries can come off (the CI session's or the user's). On (c): "is the flag the right expert design or a hack? ... Another sane option is not to distinguish at all and accept the generic error instead": worker A's spike now measures (c1) the boolean, (c2) provenance recorded by the inliner, (d) no distinction.
- 08:04: worker C: C1 on #186, arm dispatch running; C3 on #179 (`fe243b76`), reviewed by the orchestrator, heavy+cloud once on its final commit; C2 started.
- 08:00: the user asked: "Is -> should we allow it on enums at least or no?" (S463 already allows enums: `EqualityFacts.hasIdentity` refuses primitives only; testIsEnum is walled for its two mixed lines, `is(TestEnum1.FIRST, 1)` and `is('a', TestEnum1.SECOND)`); and "What's the downside to this new flag on compare" (the one-seam ruling's definition of a flag reads literally on an `inABody` boolean; worker A's spike now also assesses a flag-free form from the position's `sourceId`, and the two signals for "not the query's own").
- 07:55: the user asked: (1) "Should we allow is on numbers then to match pure?" (S463 reopened as a question; legend-pure's is.pure read at the pin: testIsPrimitive asserts is($x,$x), not is($x,7), the same for strings; testIsEnum adds is(enum, 1) and is('a', enum) false); (2) "do we know what the alternative way to mark the comparison is already? Do we need a spike first to confirm?" (worker A's local prototype is the spike; its measurement asked before any push; no re-bless until both are settled).
- 07:51: worker D pushed D1 as #184 and D2 as #185 (the audit clean; its D2 nit taken); heavy runs next.
- 07:50: worker A: A3's fix committed locally (`41d0f921f`; core_tests, test-runner tests and the census PASSED at loadWalls 27), audit running, then pushed to #183. (c) prototyped locally, not pushed: an explicit `inABody` mark on `TypedNativeCall` instead of a null position, the ledger's files changed within existing lines; being measured. Side finding: the null position also drops line:column from a body comparison's runtime error (`PureSql.raise`).
- 07:43: check-in: A, A2, C, D running; B idle (done, #180 ready). Nothing blocked but the user's answers (A1's two, #180's merge).
- 07:41: A1/A3's reports (worker A, #183); checked; A3 go sent; A1's rulings brought to the user (the re-bless waits for them, once, every number's cause named).
- 07:40: the user ruled C1, D1, D2, A2b (above); go sent to C (C1), D (D1, D2), A2 (A2b). #180's merge not yet answered.
- 07:35: worker D: both recommended fixes ready as LOCAL commits, nothing pushed (D1 `548c239f0`: ANALYZE in the seed, the test PASSED in 33.8 s; D2 `d2ccdb27e`: path 5 on its own H2 database, small heap PASSED, 2 GB PASSED); audit running; waiting on the user's rulings.
- 07:28: B's fix ready on #180 (`c13a8e7d0`, the hoist in); both measures PASSED in the labelled heavy run (jobs 148971851793, 148971851878; read by the orchestrator); label off. Brought to the user for the merge. Worker A: A3's fix in hand; A1's two new failures traced to S463's deliberate refusal (`624aec3fd`), being proven.
- 07:25: A2b research: no database but DuckDB and H2 loads a CSV (`AnsiSqlRenderer.csvLoad` refuses by name); the 2026-11-10 ruling governs. Checked.
- 07:24: A2 interim: 40 of 41 fixed on #182 (`f1fe27d2d`, the audit's `5b364a6c2`); the 41st, testLoadCsv, has a second cause (A2b), brought to the user. #182 goes toward landing with the lane red on 1 (its known-red entry stays).
- The user, 2026-12-10: "Workers can push to whatever branches they need to do their work effectively" (relayed to all five), and, of C1, D1 and D2: "I need more information very clearly in plain English including any downsides".
- 07:19: C2's report (worker C, #179); checked; brought to the user; go sent. Worker C may push only to `claude/heavy-c-pct` without the user's word: C3's fix there; separate branches for C1/C2 asked of the user.
- 07:18: D2's report (worker D, #181); checked; brought to the user; ruling asked.
- 07:08: A2's report (worker A2, #182); checked; brought to the user; go sent.
- 07:05: D1's report (worker D, #181); checked; brought to the user; ruling asked.
