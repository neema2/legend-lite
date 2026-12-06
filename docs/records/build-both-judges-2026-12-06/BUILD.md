# Both judges for lite's own tests, fallbacks refused by name, channel B in CI (2026-12-06)

The build of the three items the user ruled on 2026-12-06 ("Flip / CI - okay"; "Channel B okay but we have to be careful
not to overload CI in general"). Branch `claude/build-both-judges-f4703r`, on `main` at e515db55 (main has not moved
since). The spike it started from: `claude/spike-test-product-f4703r` at 2aeac19e; the census:
`claude/census-test-product-f4703r`, `docs/records/test-vs-product-census-2026-12-06/CENSUS.md`.

## The numbers first

- Lite's own tests: the default judge is BOTH everywhere the product makes options; compatibility names HOST in two
  places (`ExecuteOptions.recording`, `EdgeProgram.upstream`) plus legend-engine's project door
  (`EngineProjectAudience`, which built on `NONE`).
- The judge-matrix lane `//core:core_tests_judges` and its 16 targets are deleted.
- Fallbacks: **F2, F7, F9c, F14 are refusals by name. F9a, F9b and F10a are NOT** (measured, reverted, for the user's
  word: below).
- Channel B at lite's door: **H2 per push inside `//gates:pct_h2`** (+17 s); **Postgres in `//gates:heavy`** until two
  product defects are fixed (six bodies the judges disagree on).
- No numeric pin moved. One allowlist row grew (below). Both corpora's rosters are unchanged.

## 1. Lite's own tests take both judges by default

**Changed:**
- `testdoor.ExecuteOptions`: the public three-argument constructor, and with it `NONE`, take BOTH; `recording()`
  (compatibility's options) names HOST.
- `testing.Program.laneJudge()`: BOTH with no property. `-Dlegend.test.judge` still names one judge for a desk run.
- `PureTestRunner`'s default (`ExecuteOptions.NONE`) follows.
- Compatibility keeps HOST: `recording()`; `EdgeProgram.upstream()` (the one site the round-4 audit named);
  `EngineProjectAudience.options` (it started from `NONE`); `HarnessDoor`'s PURE and ENGINE doors go through
  `recording()` and allow HOST alone. The corpus reads its judge through `HarnessDoor` (`DOOR.judge(null)`), as before.
- `IsolatedRun.difference` compares a verdict's message and a run's ending without a driver's statement offset
  (`Position: N`, Postgres's): follow-up 5c5. It bit on the Postgres lane (five `testAdjustBy*BigNumber` bodies), so it
  is fixed here; the text each run reports is unchanged.
- PCT's `PctBackend.connect(PlanStyle)`: channel B opens its session in its door's style (`DOOR.bodyStyle()`), so the
  door is read once (`HarnessDoor`), never `legend.harness.door` a second time.

**Deleted:** `//core:core_tests_judges` (core/BUILD.bazel), `runner_tests_<pkg>_judge_{database,both}` and
`runner_tests_root_judge_*` (test-runner/BUILD.bazel), `judged_packages()` (runner_tests.bzl), and the suite's entry in
`//gates:core`. The default run is the two judges' run, now on every platform (the matrix was Linux only).

**Test sites, each with its reason** (a lite-door site keeps BOTH unless it has one):
- Compatibility sites that build options at a compatibility door now name HOST, or the door's own judge
  (`door.judge(null)`): `AssertErrorNativeTest`, `HookRulingTest` (2), `ExecuteInDbDuckDbEdgeTest`,
  `MixedRunRefusalTest`, `BodyRouterParityTest` (`UPSTREAMS.dressed`, 2), `DatabaseHalfDe5Test`.
- Lite-door sites that name HOST, with a measured reason:
  - `DataDeliveryMatrixTest` (two sites; `CatalogTurnFailureTest` runs through one): the bodies load data, so they
    write, and both judges isolated need a session each; the matrix hands one session and measures delivery.
  - `AssertBarTest` (the two plan-shape reads at the end of `aComparedJoinIsTheDatabasesAndAMessageKeepsItsJoin`) and
    `BodyRouterParityTest.assertSeedFormInTheScriptAlone`: each reads the shape of one judge's plan. Each judge's
    outcome is asserted elsewhere in the same tests.
  - `HostOnlyCompatibilityTest.theOptionsHoldTheJudgesTheirDoorAllows`: it builds host-only options; it now asks HOST
    before restricting to HOST.
- The round-3 spike's other HOST namings on lite's door (`UpstreamDdlTextsTest`, `UpstreamPrintsTest` x3,
  `AssertBarTest` beyond the two above) were NOT carried: they run under BOTH. `UpstreamPrintsTest.theProductRefusesAMarkedSide`
  now accepts either judge's refusal by name ("printed at the compatibility edge" from the host's planner, "a
  compatibility door took a print off" from the database judge's).

**Moved outcomes:**
- `RelationCellsSortTest#cellsSortNumbersThenDates` and `#cellsOutOfOrderFail` on H2: refused by name, `LIST_FILTER
  reached a dialect without a list encoding`. The test holds that refusal itself, off the platform's lane only (the
  lane floors `lanes/*.txt` name the core's tests alone, and naming a database in a test trips
  `DialectLeakRatchetTest`). On DuckDB and SQLite both pass.
- The spike's "one DuckDB test that already fails changes its kind of failure" was not identified in this build's runs:
  every target here is green, and no test was found that fails both before and after.
- Nothing else moved: core, the test runner's targets, the compatibility tests, the edge tests, PCT DuckDB, channel B,
  both corpora, the stress suites, core's SQLite and H2 lanes, `//gates:checks`.

**N1 of the audit, measured: the test runner's own default under BOTH.** `PureTestRunner` hands every body a given
session, and both judges isolated refuse a body whose plan writes on a given session ("isolated BOTH needs a session per
judge"). A temporary probe printed the calling test wherever that refusal was thrown, over every target that plans a
body under a default: `//test-runner:all`, `//compatibility/test-runner:all`, `//pct:pct_duckdb`, `//pct:pct_h2`,
`//pct:pct_channel_b` (lite's DuckDB lane included), `//pct:pct_channel_b_lite_h2`, `//pct:pct_duckdb_lite`,
`//core:core_tests_lanes` (58 targets green; the probe itself tripped one guard, and the Postgres matrix needs a non-root
user). **Zero hits: no test goes from pass to that refusal.** The only bodies ever refused that way were the data
delivery matrix's, measured in this build's first round before HOST was named there: `DataDeliveryMatrixTest#theMatrix`
(TEST_BODY/CSV_FILE on DuckDB and H2), `#theFailureCases` (MALFORMED_RECORD and CHANGED_FILE on DuckDB and H2), and
`CatalogTurnFailureTest#aFailedGuardedCatalogReadBesideTheBodysOwnLeavesTheNextOneAnswered` on the three in-process
databases, all through `testBodyOn`/`runBody` on one session, none through `PureTestRunner`. The corpus, the one heavy
`PureTestRunner` user, stays on the host judge (its door). The smallest fix if a user's test meets it: `PureTestRunner`
hands a session per judge (`SessionSource.Fresh`) where the body writes and the judge is BOTH.

**Allowlist row grown (for the user; no numeric pin moved):** `SystemArchitectureTest`'s planner entries:
`testplan.PlanningOptions$JudgeMode#BOTH` gains the caller `com.legend.testdoor.ExecuteOptions` (it was HarnessDoor's
alone). The flip itself is that read. Dated in the row.

**Follow-ups:**
- Lite's H2 dialect writes no list filter (and no list get: PCT channel B below). H2 2.5 has arrays (AGENTS.md mistake
  12): it is lite's dialect, `sql/dialect/H2.java` `listCall`, research D7 of `database-recheck-2026-11-26`.
- The test runner's tests now run both judges on macOS and Windows too: watch the `core` job's time there on the first
  CI run.

## 2. Fallbacks as refusals by name

| # | Site | Now | Moved |
|---|---|---|---|
| F2 | `TestPlanner` (a frame program with no assert under the DATABASE judge) | Refused by name ("a frame program with no assert under the database judge alone ..."). Under BOTH an assert-less body is still the host's one plan (F3, not in scope) | `BodyRouterParityTest#aRunsExecutesShareItsId_aSecondRunHasAnotherAndTheSamePlan`: its DATABASE answer body is refused (the test now expects it). The spike's 10 lite tests reached F2 only on the deleted DATABASE lanes |
| F7 | `HostAsserts` (an `assertIs`/`assertInstanceOf` whose arm declines) | Refused by name at planning, without lowering it first | `BodyRouterParityTest`: `{| assertInstanceOf(1, type(2));}` is refused with the new words (it was refused with the lowering's "no scalar lowering registered ..."); its row updated |
| F9c | `ElementConsumption` (an un-typeable callee "consumes nothing") | Refused by name; its in-progress memo row dropped first | none (no reach) |
| F14 | `ServiceTestRunner` (an assertion kind it does not judge was SKIPPED) | FAIL, "refused by name: ..." (content type, `EqualTo`, `Relation`). Provisioning skips stay SKIPPED (a test it cannot run, not a verdict) | Stress suites: 36 service tests per lane SKIPPED to FAIL (skipped 48 to 12 on each lane); passes unchanged (5,714 DuckDB, 5,620 H2), floors hold |
| F9a | `BodyClass` (an un-typeable callee "reads no store") | **Reverted** | refused, it fails passing corpus tests (below) |
| F9b | `SeededStores` (... "seeds nothing") | **Reverted** | as F9a |
| F10a | `OpSeeds.classOrNull` (a class that does not compile is left out of the catalog seed) | **Reverted** | refused, it fails the corpus's catalog preload, so every corpus test |

**F9a and F9b, measured on DuckDB's corpus:** 30 passing tests fail, as the spike predicted. 20
`toPostgresModel::tests::testConvert*`, 7 `objectReferenceIn::*`, `enumPushDown::testPushDownProject` and
`...WithParameter`, `graphFetch::union::rootLevel::testSpecialUnion_m2m2r`. Each reaches a legend-engine planner function
lite does not have, in an arm the test never runs. Keeping the refusal would raise the fail roster, which is the user's
word, not mine. The honest form is lazy typing (decide on what runs), or the user's word to take the 30.

**F10a, measured:** the corpus's preload is refused at
`meta::external::store::relational::sqlPlanning::SqlPlanningModuleExtension` (it names a type the corpus does not
carry), so the whole corpus fails. The spike suggested the corpus leave such classes out, but `Compiler.buildModule`'s
own rule is "poison, don't drop" (dropping a walled element cascaded to 182 tests before). It needs a ruling: what
the catalog answers for a class that does not compile in a tolerant model.

## 3. Channel B at lite's door in CI

**Targets** (`pct/BUILD.bazel`, `_LITE_CHANNEL_B_LANES`): `pct_channel_b_lite_h2_relation` and
`pct_channel_b_lite_postgres_{essential,grammar,relation,standard,unclassified}`, `-Dlegend.harness.door=lite`, both
judges, tagged `ci-linux-only`. Each judged by its own rows of `channelb/ledger.tsv`: lanes `h2-lite` and
`postgres-lite`.

| Lane | Pass | Ledgered failures | Judges disagree | Where | Time added |
|---|---|---|---|---|---|
| H2, Relation | 406 | 63, whole text | 0 | `//gates:pct_h2`, per push | about 17 s (one target, 12.8-17.2 s locally) |
| Postgres 16, five suites | 1,155 | 88, whole text (`NotPinnedYet.PINNED_WHOLE`) | **6** | `//gates:heavy`, manual | about 50 s of tests (5.4-15.8 s a suite) when it joins `//gates:pct_postgres` |

No new CI job: H2's target is in the `pct_h2` job. H2's 63:
- 30 `AssertFailed` whose `#TDS` texts differ only in a date-time's spelling (H2's `2000-10-25 06:30:00` where the
  expected text is `2000-10-25T06:30:00.000+0000`): 26 `over::testRangeInterval_*` and 4 `asOfJoin` tests;
- 33 refusals by name of lite's H2 dialect: 12 `STRING_AGG`, 5 `LIST_GET`, 4 `UNNEST`, 4 `LIST_FILTER`, 2 `LIST_SORT`,
  and one each of a fold, a membership, `LIST_TRANSFORM`, `LIST_SLICE`, `LIST_REVERSE`, `LIST_POSITION`.

**Why Postgres is not per push yet:** six bodies the two judges disagree on, which a ledger may never hold. They are
the two product defects of the round-4 audit, follow-ups 5c3 and 5c4, in lite's Postgres SQL:
- `ERROR: function min(jsonb) does not exist` in comparing two instances: `first::testFirstComplex`,
  `find::testFindInstance`, `find::testFindUsingVarForFunction`, `head::testHeadComplex`;
- `ERROR: UNION types text and character varying[] cannot be matched` in `instanceOf`:
  `hashCode::testHashCode`, `parseDate::testParseDateTypes`.

Once they are fixed, `//pct:pct_channel_b_lite_postgres` moves from `heavy` into `//gates:pct_postgres` (the comment is
there) and the CI title gets "and channel B at the lite door" back. Run it locally as root with
`tools/postgres/as_unprivileged.sh` (`chmod o+x /root` once).

**CI titles** (`.github/workflows/gates-run.yml`): the corpus lanes said "both judges"; the corpus runs the legend-engine
door with the host judge alone (the database pass left the corpus 2026-11-17), so they now say so. `pct_h2` says it
holds channel B at the lite door. (The titles sit in a single-quoted shell string, so no apostrophes.)

## Checks run (this container, the final commit)

Green: `//core:core_tests`, `//core:edge_tests`, `//core:core_tests_lanes`, `//test-runner:all`,
`//compatibility/test-runner:all` (with `data_delivery_matrix_postgres_test` unprivileged), the three guardrails
targets, `//core:census`, `//pct:pct_duckdb`, `//pct:pct_channel_b`, `//gates:pct_h2`, `//gates:corpus_duckdb`,
`//gates:corpus_h2` (rosters unchanged), `//gates:stress`, `//gates:checks`. Red by design and outside every per-push
lane: `//pct:pct_channel_b_lite_postgres` (the six disagreements above).

Not run: SQLite (parked by the user), the server and cloud lanes, `//gates:local` as one command (its members were
run above), CI.

## What the user is asked

1. F9a and F9b: take the 30 corpus moves, or keep the default until lazy typing decides on what runs?
2. F10a: what the catalog answers for a class that does not compile in a tolerant model.
3. The allowlist row (`JudgeMode#BOTH` read by `ExecuteOptions`): the flip's own read.

## Since the audit (2026-12-06, evening)

- **The audit's notes** (ca9e1a79): N1 measured (above: no test goes from pass to "a session per judge"); N5 the sort
  test's refusal tied to the h2 lane; N8 `ServiceTestUnjudgedAssertionTest` pins F14; N12 this record's labels; N13
  `docs/GATES.md`'s corpus and channel B rows, and `tools/step9/s5_core_build.py`'s dead judge-matrix block; N6
  `postgres-lite` pinned whole (`NotPinnedYet.PINNED_WHOLE`).
- **Main merged** (0d595e79: the one-seam guard pinned on main, PR #156; the referee build, PR #155), no conflict.
- **No new flag door** (3d62f39f; the user, 2026-12-06 ~20:45Z: "Really want to focus on getting test and product
  untangled and editions untangled"): the engine project audience named HOST with `withJudgeMode`, a new flag-door row
  (FLAG 8 to 9). Dropped. Instead `PlanningOptions.withJudges` takes a door's one allowed judge as the options' mode: a
  door that allows only the host judge has chosen it. A door that allows several keeps the options' judge (refused by name
  where not allowed), and a judge asked for after the door is refused as before. `EdgeProgram.upstream` is back to main's
  line. The full fold (one value for the allowed judges and the mode) was not built: it would change how a door refuses a
  judge asked for afterwards, more than S.
- **The guard on the final tree:** calls from outside a hook's place (the ruled seams) 166, flags 4, hook types 22,
  flag doors 47 rows, 8 of kind FLAG: main's pins, unchanged.
- **Checks on 3d62f39f** (52 of 52 green): the three guardrails targets, `//test-runner:all`, compatibility's tests (its
  H2, SQLite and legend-engine-door lanes), both corpora with every roster diff test (rosters unchanged), channel B,
  lite's channel B on H2, the stress suites.
