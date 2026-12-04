# Build 2A, round 4: what each commit changed and what the runs measured (2026-12-04, work in progress)

Branch `claude/build-2a-road-f4703r`. Stopped on the orchestrator's word the same evening ("STOP BUILDING on 2A ... I am
taking the design back"), after the fourth audit (`audit-build-2a-round4.md`, on the working branch). This file is the
record of the round as it stands; nothing here is a final shape. (`build-2.md` still describes `178122d14c`; it is not
updated by this round.)

## The commits

| Commit | What it changed |
|---|---|
| `0df82e53fb` C0 | Tests only: the base's behaviour for a `${name}` in a JSON source URL pinned. `BodyRouterParityTest#aSidesUrlTemplateIsWrittenFromTheBodysLetAsOnTheBase` (a side writes the body's let into the URL: one row) and `JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorIsSentAsWrittenAsOnTheBase` (lite's query door sends `${who}` as written) |
| `c9253ded6a`, `58273a61c4` C1 | LETS, the statement road's rule on sides: `BodyPlanner.side` no longer puts every consumed let in the environment (only the lets the inlined body reads, as a statement); the prepared record's `consumed` field gone; `OnePreparationTest#aSideKeepsEveryLetItsInlinerConsumed` rewritten as `#aSideKeepsTheLetsItReads` |
| `7f8f4e755e` C2 | THE SECOND INLINING, the statement road's rule on sides: `BodyPlanner.Pasted` records each frame the first inlining reads and counts the pastes; `ResultEnvelopeSplice.Frames#readingAsCte(Set)` replaces `inlineAgain`; the program's recorder no longer counts; the judges' frames (`BodyDriver.spliceHook`) paste on a first inlining (a planned frame was read by reference wherever a side read it) and read by reference on a second; the splice's two views refuse the question; `BodyRouterParityTest#theDoorsNodePlannedThroughTheTestPlanner` restated without the frames watching the body |
| `c50c02bfba` C3 | FLAGS, the statement road's rule on sides: `BodyPlanner.settled` (one form) settles a side's own, its lets', the environment's and its frame's flags before it is prepared, as a statement's |
| `a7d1c6392f` C4 | ITEM 4: `BodyPlanner.resolvedQuery` (flags settled, the one preparation, the statement's stamp `ProductStatements.stampOf`, `sideStamp` until then) for `PlanAllocations.activityLite` and `Compiler.lowerResolved` |
| `d3587cd0ef` C5 | The guard: `ArchitectureTest.onePreparation(INLINER_SITES)` also refuses `UserCallInliner`'s public constructor and `forVerdictSource` outside named sites, each with why; its system twin `SystemArchitectureTest#thePointAfterInliningIsReachedThroughTheOnePreparationInTheSystem` with the test runner's and compatibility's sites (the generic list no longer runs it); `planner.PlantedConstructorRoad` bites it. Pins: `BodyPlanner` 329 -> 402, `BodyDriver` 490 -> 502, each a growth with its reasons beside it |
| `d2567057d5` | `OnePreparationTest#aFramePastedTwiceIsPutToTheFramesAndTheirAnswerInlinesAgain` |
| `533ed14f02`, `bf7381cdf0`, `33a8e326da` | Piece 1's head merged (`87b198c8`): `CoreContractLedgerTest` 1,368 -> 1,367 and 253 -> 252 (2A's shrink); the parser ratchet 3,411 -> 3,420; `Compiler.lowerResolved` reads the product's style once and hands it to the preparation (`EditionReadsLedgerTest` `Compiler -> PlanStyle.PRODUCT` 2 -> 1); `OneEqualityLedgerTest` 13,857 -> 13,854 (`AssertVerdicts` 1,184 -> 1,181, 2A's); the rule test's body one statement |

`testBody` and `frameAnswered` are untouched (the next piece's).

## What the runs measured

Every measurement compares test cases by target, name, outcome and first message line, and both corpus lanes by every
failure line. The suites: `//core:core_tests`, `//core:edge_tests`, `//test-runner:runner_tests`, compatibility's
`:tests`, `:tests_as_legend_engine`, `:tests_integration_h2`, `:tests_integration_sqlite`, `:update_edge_cases_test`,
both corpus lanes, PCT channel A on DuckDB and H2 (9,729 test cases on `8c5e5ee754`); for the candidates also PCT
channel B on DuckDB (its five suites) and H2, and the five SQL size sets (`//spec:lean_sql_corpus_duckdb`, `_h2`,
`//core:lean_sql_baseline_test`, `query_capture_test`, `cast_case_census_test`; red on `8c5e5ee754` already, compared by
content).

### Each round-4 change, cumulatively, against `8c5e5ee754` (2A as it stood)

| Change | Moved |
|---|---|
| C1 lets | ONE answer: `BodyRouterParityTest#aSidesUrlTemplateIsWrittenFromTheBodysLetAsOnTheBase`, DuckDB and H2, in `:tests` and `:tests_as_legend_engine`. The body `{\| let n = 'b'; assertEquals(1, m::P.all()->from(m::MM, ^Runtime(... ^JsonModelConnection(class = m::Raw, url = 'data:application/json,[{"name":"${n}"}]')))->filter(p\|$p.name == 'b')->size());}`: before, the side kept `n` and wrote it into the URL, one row, the assert held; after, `n` is not kept, the URL is sent as written, no row, "expected: 1, actual: 0". (And the old rule's own pin, rewritten.) |
| C2 second inlining | No answer, refusal or sentence. SQL text: reads of a planned frame by a side that the base read by reference and C2 pastes (a temporary print in `BodyDriver.spliceHook`, on a worker's tree, reverted): compatibility `:tests` 216 and `:tests_as_legend_engine` 216, the test runner's ladder 12, the corpus 0, PCT 0; no side pasted a frame twice anywhere (the second inlining never fired on a side). And `//core:update_ladder` (in the local gate, below): 8 goldens of the database judge's fused verdict statement moved, each smaller, two of them now reading the frame's query more than once in that one statement |
| C3 flags | Nothing (alone too, on `8c5e5ee754`: nothing) |
| C4 item 4 | Nothing (no activity SQL, no lineage row) |

### The three differences: both candidates, each alone on `8c5e5ee754`

P is the statement road's rule on every road, S the side road's on every road, X a third read from the code's history.
PCT channel B and the SQL size sets were run on each S and X candidate alone and on the P candidates together
(`a7d1c6392f`, last row); the P candidates alone ran the other suites.

| Candidate | Corpus (both lanes) | PCT A / B | SQL size sets | Core, edge, runner, compatibility |
|---|---|---|---|---|
| Lets P (`claude/exp-2a-e1a-f4703r`, with C0's tests run on C1) | nothing | nothing | nothing | the side URL answer above (1 row -> 0) |
| Lets S, keep-all (`exp-2a-e1b`, with C0's tests: `exp-2a-e1b-url`) | nothing | nothing | nothing | `JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorIsSentAsWrittenAsOnTheBase`: lite's query door now writes `${who}` from its let, `[[${who} Smith]]` -> `[[Ann Smith]]`; the side URL answer holds (one row) |
| Lets X, keep-read with a URL's `${name}` counted as a read (`exp-2a-e1x`) | nothing | nothing | nothing | as S on both URL tests (`[[Ann Smith]]`; the side's one row) |
| Second inlining P (C2 on C1) | nothing | nothing | nothing | no answer; the SQL text above |
| Second inlining S, by reference wherever it can be (`exp-2a-e2b`) | nothing | nothing | `lean_sql_corpus` duckdb and h2: one family grows, `projection::functionvariables` (`testProjectOnQualifiedPropertyReturningAConstant`): chars 6,023 -> 6,366 and 6,799 -> 7,143, plan JSON 178,341 -> 180,158 and 184,985 -> 186,817, subselects 15 -> 16 | no answer; product SQL pins `TestDoorTest#aFrameReadTwiceInAStatementIsItsCteAndReadOncePasted` and `#aFramesActivitiesAndOneValuesReadPasteNoCte` (a frame read once is a `MATERIALIZED` CTE); `BodyRouterParityTest#theDoorsNodePlannedThroughTheTestPlanner` x4 (that commit's version watched the body through `inlineAgain`, which the candidate does not call: a test artefact) |
| Flags P (`exp-2a-e3a`; C3) | nothing | nothing | nothing | nothing |
| Flags S, a statement's own flags not settled (`exp-2a-e3b`) | nothing | nothing | nothing | three at legend-engine's door, a query's own `withFeatureFlags(CORRECT_SQL_SUBSTRING_INDEXING)` no longer applied: `PureMeaningEngineTest#aCorrectedSubstringPastTheEnd_legendEnginesCutShortValue` (legend-engine's rows `bc, ox, bc, b` no longer answered), `EngineTablePlacementTest#eachRowWritesTheDatabasesOwnCall` ("select substr("t0".name, 1, 3) ...": expected true, was false), `#onADatabaseNotYetCheckedACallARowAnswersIsRefusedByName` (the refusal "legend-engine's answer for substring/3 ... is not yet checked on Postgres" no longer raised) |
| P for all three and C4 (`a7d1c6392f`) | nothing | nothing | nothing | the side URL answer alone |

### The ladder (the database judge's fused verdict statement), P on sides against the committed goldens

| Golden | Chars (committed -> P) | Scans of the frame's table |
|---|---|---|
| `r05_countOneLet` | 686 -> 600 | 1 (the CTE read once -> pasted once) |
| `r06_columnVsList` | 971 -> 869 | 1 |
| `r07_projectRows` | 821 -> 657 | 1 |
| `r08_positionalCell` | 937 -> 757 | 1 |
| `r09_twoAssertsOneLet` | 1,744 -> 1,542 | 1 materialized CTE read twice -> 2 scans |
| `r10_twoLets` | 1,413 -> 1,230 | 2 (two frames, each read once) |
| `r11_floatLeniency` | 987 -> 885 | 1 |
| `r12_classLetManyReaders` | 2,300 -> 2,162 | 1 materialized CTE read three times -> 3 scans |

### The final commit, `33a8e326da` (P for all three, C4 and the guard, merged with `87b198c8`), against `87b198c8`

- `87b198c8` is green on every suite above (corpus 2,282 / 276 / 5 and 2,153 / 411 / 5).
- `33a8e326da`: the corpus identical on both lanes (2,282 / 276 / 5; 2,153 / 411 / 5, the same failure lines); every
  other test as on `87b198c8` but 2A's own added tests (all pass) and
  **`BodyRouterParityTest#aSidesUrlTemplateIsWrittenFromTheBodysLetAsOnTheBase` FAILS** (DuckDB and H2, `:tests` and
  `:tests_as_legend_engine`: "the side writes in the body's let: ... expected: 1, actual: 0"), C1's move.
- The guard targets (`//core:guardrails`, `//core:census`, `//test-runner:guardrails`,
  `//compatibility/test-runner:guardrails`, `//parser-equivalence:update_ratchets_test`): green.
- `//gates:local --lockfile_mode=error` with `//core:guardrails_edge`: 579 targets, 553 pass, 25 fail, 1 skipped
  (`//tools/guards:classpath_test`). The 25: `//tools/guards:shrink_only_check` (red by design until `main` has the
  watch-list edit); compatibility's `:tests` and `:tests_as_legend_engine` (the URL test above, alone);
  `//core:update_ladder_4_test` to `_11_test` (the eight ladder goldens above, C2); and fourteen that fail only because
  the container runs as root, twelve of them Postgres-backed (below) and `//core:is_numeric_probe_test` and
  `//datacube:verify_app_test`, not rerun.
- Postgres-backed targets through `tools/postgres/as_unprivileged.sh`: all 17 pass: `//pct:pct_postgres` (its five suites),
  `//compatibility/test-runner:data_delivery_matrix_postgres_test` and `//core:`'s `cypher_parity_postgres_test`,
  `iq_parity_postgres_test`, `postgres_arm_test`, `pure_meaning_postgres_test`, `relation_to_one_postgres_test`,
  `sql_island_postgres_test`, `sql_parity_postgres_test`, `store_writes_postgres_test`, `ts_documents_postgres_test`,
  `ts_island_postgres_test`, `window_read_through_a_list_postgres_test`.
- The corpus's timings, each lane's pass alone with its disk cache off, three runs a lane: one independent run a lane on each commit
  (`bazel build --disk_cache= //spec:judge_host_<lane>`, the pass's own "in Ns"; the second and third runs of each were
  action-cache hits of the first, so they are not counted): `87b198c8` DuckDB 73 s, H2 46 s; `33a8e326da` DuckDB 74 s,
  H2 47 s (the bound: DuckDB under 100, H2 50 to 60).

## The facts behind the three differences (read, not guessed)

- **Lets.** The statement road's read filter: `ac813c50f` (2026-10-31, M2): "bound in the resolver it would rename a
  lambda parameter of its name, seeded it would spend alias numbers"; widened by `5398f5456` (M10c item 12). The side's
  keep-all: the walk's `ae81d0fcc` (2026-07-25), carried by `2bd364501` (2026-08-19) as "the same sequence as the
  generic statement tail", before the statement road narrowed. The seeds already converged (`be800f70f`, 2026-12-01).
  A recorded bug of the keep-all accumulator: G10, `c659501c2` (2026-11-16, a referee's plan-parameter value leaked,
  `${offsetDays}` read as 22; patched locally). The rename is reasoned, never observed. Pure evaluates a let eagerly,
  read or not (legend-pure `FunctionExpressionExecutor.java:73-81`, `FunctionExecutionInterpreted.java:797-801`);
  legend-engine runs every allocation (`ExecutionNodeExecutor.java:223-233`) but defers a relational TDS let
  (`RelationalExecutionNodeExecutor.java:539-542`). In lite an unread let is made the statement it binds
  (`TestPlanner.withUnreadLets`, the user's ruling of 2026-11-02), whatever this rule; the rule decides binding and
  seeding alone. legend-engine reads a JSON URL as a FreeMarker template over the query's top-level lets
  (`StoreStreamReadingExecutionNodeContext.java:66-69`; `build-2-url-template.md`).
- **The second inlining.** The side's: leg 3.4 step 2, `aed23d06d` (2026-09-20): "materialized CTE = evaluate-once",
  "a nondeterministic order breaks positional asserts"; the database judge writes a body's asserts as ONE statement
  (`VerdictBatch`), each planned frame's CTE defined once for every side. The statement's: M3g, `bb9de6ce9`
  (2026-11-01; B10/D31: "a let read more than once materialized once (a CTE) where both judge modes and the product read
  it alike"). Pure binds a variable once (`VariableContext.java:83-98`); legend-engine re-runs a relational TDS let's SQL
  for each statement that reads it (`DeferredRelationalResult.java:49-54`, `RelationalExecutor.java:284-300`).
- **Flags.** The statement's: `aaa48ccde` (2026-09-12), `a356dd295` (2026-11-25: "until then a product query's own
  flags never reached its lowering"), L4 `98a6a567c` and `8909439f0` (2026-12-03); sides were not considered there.
  `withFeatureFlags` is the identity (legend-engine `executionPlanFeature.pure:30-33`); legend-engine reads flags only
  while routing a store query inside `execute`/`executionPlan`, from that query's own expression (`:75-85`;
  `pureToSQLQuery.pure:361-371`). No suite holds a side with a flag of its own (nine sides' let prefixes do; count
  `874f13bc70`).
