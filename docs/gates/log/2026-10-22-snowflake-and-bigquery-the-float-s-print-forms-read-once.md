# 2026-10-22 — Snowflake and BigQuery: the Float's print forms read once

The user, 2026-10-21: "2-3x timing cannot go to main". Snowflake's channel A ran its grammar suite in 304 s against
the merge-base's 216 s (at eee1e560), and its compile time followed statement size: Pure's print form of a Float read
the double's text nine times, and since d36a7f0f that text is Snowflake's own 5 KB expression (its exact shortest
digits). For `|1.5 + 2.25` the PCT statement was 48,288 characters and the served one (`pure/v1` execute, legend-engine's
text) 5,973,345; BigQuery's 11,029 and 320,970 (its text is a subquery of its own).

**Landed:**
- `SqlFn.FLOAT_PRINT` (Pure's `toString` of a Float) and `SqlFn.FLOAT_PRINT_ENGINE` (legend-engine's text): one call
  per value, as `FLOAT_CANON` is since 2026-10-11. `LiteralSpelling.floatPrint` and `floatPrintJava` emit them (a Float
  the store holds as an integer still prints its integer, decided in the lowering); their portable spellings moved
  unchanged to `sql/dialect/FloatPrintText`, expanded before every other pass on every database that does not spell
  them itself, so that SQL is the SQL of before.
- **Snowflake** spells both from its digits read once (`Snowflake.floatPrint`, `floatPrintEngine`), the same decisions
  the portable spelling made over its text. A value that is no double (a literal, a decimal slot) still prints through
  the database's own text of it, as before.
- **BigQuery** reads the value and its text once: the expansion binds them in a one-row derived table under a scalar
  subquery (`bindsFloatPrint`), the canon's binding's shape. A value that is no double is read in place, as before.
- `docs/dialect-capability/` regenerated (the two functions' rows; it also refreshes three rows already stale on the
  branch: Snowflake's and Postgres's COALESCE, Snowflake's TYPEOF and FLOAT_CANON).

**Measured locally** (a throwaway test, the plans of ten Float-printing queries on eleven databases in every output
and legend-engine's wire, each statement's length and hash, before and after; each plan round-tripped):
- **Byte-identical** on DuckDB, H2, SQLite, Postgres, MariaDB, MySQL, ClickHouse, Trino and Databricks: 0 of their
  statements changed.
- **Snowflake:** PCT text 48,288 -> 6,763; served 5,973,345 -> 5,918; an in-query `toString` of a column 48,695 ->
  7,352; CSV 291,783 -> 39,593 (the CSV cell reads its text in each of its quoting tests). Literal cases unchanged.
- **BigQuery:** PCT text 11,029 -> 3,117; served 320,970 -> 19,984; an in-query `toString` 11,469 -> 3,739. **CSV
  grew, 11,919 -> 17,262:** the cell's text is read five times, and the common-subexpression pass, which bound the
  portable spelling once before, moves no node holding a subquery. Recorded, not fixed: the served CSV route only.
- MySQL's and MariaDB's served statements are 2.6 MB and 2.4 MB, since before the branch (`MariaDb.floatLayout`,
  2026-10-15): out of this change's scope; `docs/RESULTS_AND_RENDERERS_2026_10_22.md` removes them with the route's SQL.

**Local gate** (`bazel test --lockfile_mode=error //gates:local` on 26936f52; 373 targets, 350 passed, 22 failed,
1 skipped), every failure read:
- **This change's, fixed:** `//core:core_tests_sql` (the BigQuery test counted every `BIGNUMERIC` cast; the print
  form's HUGEINT and DECIMAL casts are BIGNUMERIC there too: 1c5ceb11) and one `//core:guardrails` finding
  (`FloatPrintText.fresh` a mutable field: 81960bf7). `core_tests_sql` 183 of 183 at 81960bf7.
- **The container, not the change:** the seven Postgres-backed targets (`//core:postgres_arm_test`,
  `sql_parity_postgres_test`, `cypher_parity_postgres_test`, `iq_parity_postgres_test`, `sql_island_postgres_test`,
  `host_operations_postgres_test`, `//datacube:verify_app_test`): initdb refuses root; all pass under
  `--run_under=tools/postgres/as_unprivileged.sh` (docs/CLOUD_SESSIONS.md). Seven browser and JavaScript targets
  timed out on a 4-core container at a load of 7 (`//datacube:upload_test`, `typed_values_test`,
  `typed_values_new_york_test`, `typed_values_tokyo_test`, `json_read_test`, `verify_remote_test`,
  `//engine-client:model_data_test`): re-run one at a time, result pending.
- **The branch's, not this change's** (every other database's SQL is byte-identical here): `//query:verify_test`, the
  tab's DuckDB refusing `rpad(VARCHAR, BIGINT, ...)` in the served Float text (`floatPrintJava`'s layout since
  2026-10-18); and guard drift from the branch's earlier commits, which never ran this gate: the generated
  `native-claims.tsv`, the ladder fixtures 6 and 8 (`SideOrdinal`'s `__ord`), the parser-equivalence ratchet
  (`own_corpus.matched` 2873 -> 2879), and `ArchitectureTest.execsReachIntoPlanningOnlyShrinks`, `CodeShapeGuardrailTest`
  (two methods over 250 lines, a `withOutputs` site, a mutable field), `IdentityGuardrailTest`,
  `PlatformNamesGuardrailTest`, `CarrierPurityRatchetTest`, `DialectLeakRatchetTest` and `JavaEvalLedgerTest`. Half of
  those files conflict with main's own moves (37 files conflict), so they are fixed or re-pinned, each with its
  reason, on the merged tree when the branch merges main, not twice. **Until then this branch is not mergeable.**

**On the lanes, at 81960bf7** (each lane session, measure only):
- **Snowflake, the probe** (`SnowflakeFloatPrintProbe`, never committed: the old portable spelling and the new forms
  rendered from the lane's own checkout, run side by side on 1,948 doubles and NaN, the infinities, NULL and -0.0):
  Pure's print form identical to the old for 1,948 of 1,948 (`printDiff=0`); legend-engine's text Java's
  `Double.toString` for 1,948 of 1,948 (`engineBad=0`). The rendered sizes: old 47,663, new 6,346, engine 5,214.
- **Snowflake, channel A:** 5 of 5 exact, nothing to add, remove or replace, as at the merge-base. Wall time against the
  merge-base: unclassified 78 s (77), essential 348 s (361), grammar 233 s (216; 304 at eee1e560, 517 at d36a7f0f),
  relation 235 s (268), standard 397 s (314): 1,291 s against 1,236 in all. Grammar's SELECT compile time is the
  merge-base's (56.4 s against 56.9 s; 145.1 s at eee1e560). Standard is the one suite over: 19 SELECTs of 20 to 100
  thousand characters at about 2.7 s of compile each (asked of the lane's query history: what they are).
- **Snowflake, channel B**, test by test against the merge-base: 1,233 against 1,231; lost 2 (relation sort's
  testSimpleSortShared and testSimpleSort_MultipleExpressions: the database judge read a sorted value side by arrival,
  fixed by b4c8be0d, below); gained 4. Grammar's WIRE-BUG census 4 > 2: no test lost, the same four eq/equal tests
  refused in channel B as at the merge-base, channel A now passing two of them; re-pinned to 4 (b4c8be0d), Postgres's
  move of 2026-10-20.
- **BigQuery, channel A:** 5 of 5 exact. Every suite about twice as fast as at e6e9c9ef: essential 626 s (1,400),
  grammar 409 s (854), relation 379 s (905), standard 583 s (1,126), unclassified 134 s (227). No error names the
  binding or a correlated subquery.
- **BigQuery, channel B:** 1,217, the merge-base's count; lost exactly the three known tests (filter's
  testFilterInstance's order; least's testLeast_Number and min's testMin_NumbersArray, 1D against 1.0D), gained three;
  the 32 erroring tests identical to e6e9c9ef's. The three wait on the user's decisions.

**b4c8be0d, the sorted value side.** `VerdictSql.canonRows` numbered a plain value side's rows by the wrap's own
ORDER BY, empty where the order is the side's plan's (`$res->map(x|$x.id)` over a sorted relation): `ROW_NUMBER() OVER
()` over the derived table, Snowflake's ORDER BY NULL. 9dfb0ae1 fixed the layered side only. Where the side's plan
defines an order (`SideOrdinal.defined`: a sort, a literal's rows, a select passing one through), the rows are now
numbered by it, computed inside the plan. Local: `//core:core_tests` (25) and `//pct:pct_channel_b` (DuckDB, 5)
green, the dump showing `ROW_NUMBER() OVER (ORDER BY side.__ord)`; the corpus judges measured below; the lanes next.
