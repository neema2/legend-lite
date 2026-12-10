# 2026-11-26 — The edition program's step 3: the corpus plans as legend-engine's own tests (six tests gained a lane)

The relational corpus plans under its own style, `PureText.ENGINE_TESTS` (until now `PureText.UPSTREAM`, shared with
PCT): the queries a test hands legend-engine get legend-engine's meaning, the test's own code keeps Pure's (the
planner's stamp on a test body; the plan record's section 6a has the design, the measurement and the limits).

**The rosters, re-blessed (`bazel run //spec:update_rcorpus_duckdb`, `//spec:update_rcorpus_h2`), each lane the same:**
- **`<lane>-fail-roster.txt` loses six tests, which pass now.** Three run a query whose `substring` is the database's
  own, as legend-engine sends it, where lite's raised Pure's range error ("Range [1, 5) out of bounds"):
  `meta::relational::tests::query::function::testFilterUsingSubstringFunction`,
  `...::testFilterUsingParseIntegerFunction`, `...::testFilterUsingParseDecimalFunction`. Three compare the SQL text
  of such a query, which has no range check now, as legend-engine's has none:
  `meta::relational::tests::functions::sqlstring::testToSQLStringSubstrFoldsLiteralIndexes`,
  `...::testToSQLStringSubstrWithComputedIndex`, `...::testToSQLStringSubstringIsUncorrectedByDefault`.
- **`<lane>-unordered-register.txt` gains five `unordered-chain` rows,** for five of the six (their queries have no
  sort; the rows are compared as a multiset, as the register records for every such test).
- **Nothing else moves:** no test lost; the skipped rosters, the accepted rosters and the engine-order registers are
  unchanged. Totals: DuckDB 2281 pass, 276 fail, 7 skipped of 2613 (before: 2275, 282); H2 2140 pass, 422 fail, 7
  skipped (before: 2134, 428).
- **Three tests that would pass for the wrong reason stay failing** (`testPlanForDateTimeConstantParameterGMTTimeZone`
  and its EST and no-time-zone siblings): with legend-engine's table and no stamp, the test's own
  `indexOf(...) != -1` was the database's position function (0 on a miss) and could not fail. Their real failure is
  lite's plan text, which writes a timestamp literal differently from legend-engine's (SQL text is never promised).

**Guards and pins moved, each dated:**
- `PlanStyleSurfaceTest` and `PlanStyleFacetsTest.STYLES`: a third plan style, legend-engine's own tests'.
- `JavaEvalLedgerTest`, two size pins DOWN: `planner/BodyPlanner.java` 318 to 316, `testplan/BodyDriver.java` 547 to
  544 (the driver's own copy of a side's inlining left for the planner's).
- `EdgeOnlyMembersTest`: `CrossTypeComparisons#in(List)`, read by legend-pure's door (the audit of step 2b).
- `PlannerSurfaceTest`: `TypedQuery#comparing(CrossTypeRule)` is filed as a callback (the same audit).
- **The corpus's product-SQL size pins, DOWN** (`rcorpus/lean-sql-baseline.tsv`, re-pinned with
  `bazel run //spec:update_lean_sql_corpus_<lane>`): the corpus plans under its own style, so the queries it hands
  legend-engine write no check where legend-engine's SQL writes none. Every pin that moved shrank, none grew:
  on DuckDB the `sqrt` and `rem` families and their parent (`query::function` 8088 to 7761 characters,
  `mapping::sqlFunction::sqrt` 395 to 122); on H2 nine pins.
- **The parser-equivalence ledgers** (the lane was red on the branch since B3 step 5a's review, whose
  `CrossTypeComparisonsTest` holds a function generic over relations and was never declared; found by the full round
  on `d9c16617`): three hosts declared in `OwnDialectCensusTest` (`CrossTypeComparisonsTest`, `CrossTypeRuleTest`,
  `PureComparisonsTest`, one model each), `PURE-DIALECT-generics` 12 to 15 in `OwnCorpusConformanceTest` (register
  S112: only lite's dialect admits a user function's type parameters), and the matched-elements ratchet 3347 to 3352
  (`bazel run //parser-equivalence:update_ratchets`): `EngineTestsStyleTest`'s model joined and matched, five
  elements (a class, a database, a mapping, a connection, a runtime).
- New tests: `EngineTestsStyleTest` (the query is legend-engine's, written in place or bound by a `let`; the test's
  own code Pure's; a test's `let` read inside a query Pure's; a query's own store-free `let` Pure's);
  `PureComparisonsTest` and `CrossTypeRuleTest` gain the audit's cases; `EngineTablePlacementTest` gains the stamped
  checks.
- **The independent audit of the step** (`docs/records/edition-homework/r3/audit-step3-tests-door.md`) found three
  faults at the tests' door before anything was pushed, each fixed with a test; the plan record's section 6a lists
  them and the limits that remain.

Checked on the commit that holds it: the guards (`//core:guardrails`, `//core:guardrails_edge`, `//core:census`,
`//core:census_edge`), `//core:core_edge_tests`, core's compiler, lowering, planner, root and testplan suites,
`//spec:spec_tests`, the generated-file tests, `//parser-equivalence:parser_parity`, the corpus's SQL size pins
(`//spec:lean_sql_corpus_duckdb`, `//spec:lean_sql_corpus_h2`) and both corpus lanes (`//spec:corpus_duckdb`,
`//spec:corpus_h2`); PCT on DuckDB, both channels, on the step before it (`d585e5b8`, 25 targets).

**Added the same day: SQLite's `chunk` (the user's ruling of 2026-11-25 on the Pure-mode gaps).** `chunk` with a
written size writes a literal pattern. Ledgers moved: channel B's `ledger.tsv` loses ten SQLite Relation rows (the
tests pass); the edge golden `edge/channel_b_sqlite_relation_outcomes.tsv` is re-recorded, the same ten rows from
ERROR to PASS (`bazel run //pct:update_edge_contract`), no other golden row. Checked: the guards and census, core's
sql and lowering suites and edge tests, `//core:lean_sql_baseline_test` (no pin moved), PCT's Relation suite on
DuckDB and SQLite on both channels, the ledger test and every edge golden.

**Added the same day: the lanes' ledger rows, and H2's lateral join.** Round 4 of the server and cloud lanes found
the ten `chunk` tests pass on BigQuery, MariaDB and MySQL too: channel B's `ledger.tsv` loses those thirty rows, and
28 older rows the MariaDB/MySQL/ClickHouse lane saw pass in each of its five rounds (MySQL 21, ClickHouse 5, MariaDB
2). H2's dialect writes a lateral that only filters its source as a join on that filter (`CorrelatedFiltersAsJoins`;
the user's ruling of 2026-11-25 on the Pure-mode gaps). Ledgers moved: `Test_LegendLite_H2_RelationFunctions_PCT`
loses its four lateral expected failures; `ledger.tsv` loses the four H2 lateral rows; the edge goldens
`edge/channel_b_h2_relation_outcomes.tsv` and `edge/h2_relation_answers.tsv` are re-recorded, those four tests from
ERROR to PASS and to their RELATION answers (`bazel run //pct:update_edge_contract`), no other golden line;
`SqlFnSortedTest`'s pinned writers of `AND` gain the pass (it joins again, by `AND`, the conjuncts it split a
lateral's filter into: a shape rearranged, nothing computed).

**Added the same day: three recorded sets the pull request's CI found stale.** (1) The edge golden net's corpus files
(`spec/src/test/resources/edge/corpus_duckdb_host_judge-host.tsv`, `corpus_h2_host_judge-host.tsv`), re-recorded for
the corpus as legend-engine's own tests (`bazel run //spec:update_edge_corpus`): 13 assert lines a lane, the six gained
tests' asserts to PASS and three plan-text failures' messages. (2) The legend-engine lane's pins (`pct/engine_lane/`,
`bazel run //pct:update_engine_lane`): nine error tests and H2's four lateral tests from BOTH_FAIL to LITE_FIXES (the
nine because a PCT case is planned as host-side code since the stamp; the lane's own edition is next). (3)
`Test_LegendLite_Postgres_StandardFunctions_PCT`'s `testFloatStdDev` row holds on x86-64 alone: Postgres built for
arm64 (the macOS lane) answers `3.14`.

**Added the same day: step 5's start (a row names a rule; `round`; PCT's legend-engine edition).** Ledgers moved,
each down or re-recorded with its rows read:
- `NativeCatalogGovernanceTest`: `INTERNAL_DESUGAR` 42 to 40; `CatalogUpstreamDiffTest`: `NOT_UPSTREAM_MAX` 80 to 76;
  spec's ratchets: `implementation.kinds.Intrinsic` 742 to 738; `native-claims.tsv` regenerated (`bazel run
  //:update_generated`): `substringAsGiven` and `substrAsGiven` are rules of the lowering's (`lowering/NamedRule`),
  no natives.
- `ClaimRegistryTest`'s two claim pins for those natives (the user's rulings of 2026-11-19 and 2026-11-20) are
  replaced by `SystemArchitectureTest.anEditionsTableAloneNamesARule`, with its planted violation
  (`lowering/PlantedNamedRule`); put to the user.
- `PlanStyleFacetsTest.STYLES` gains `PureText.ENGINE_PCT`; `PlanStyleSurfaceTest`'s `PureText$3` is the class of
  both `ENGINE_TESTS` and `ENGINE_PCT` (one helper, two styles).
- The legend-engine lane's pins (`pct/engine_lane/`, `bazel run //pct:update_engine_lane`): 24 rows to BOTH_FAIL
  under PCT's own edition and `round`'s row, each named in the commit; none to LITE_BEHIND.
- The corpus's SQL size pins (`spec/src/test/resources/rcorpus/lean-sql-baseline.tsv`): the two `round` families on
  DuckDB and H2, down (the database's own ROUND inside a test's `execute()` in the place of lite's half-to-even form).
- channel B's ratchets (`relation.judge.chars`, `relation.judge.plan`): down, measured.
- New SQL function `SqlFn.ROUND_RAW` (the database's own ROUND): an arm in every dialect, MongoDB's a refusal by
  name; `Postgres.call` and `BigQuery.call` stay within the 250-line limit (the arm shares `ROUND_HALF_UP`'s).
