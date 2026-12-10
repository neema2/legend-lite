# 2026-11-05 — One H2 for lite, 2.5.252; the referee keeps legend-engine's 2.1.214; no plan names a server version

The user: "I want latest version of H2" (register S141), then, for the replay referee: "Engine's 2.1.214, isolated".

**A broken push, repaired by this one.** 2bed81ec (the assertError judge-symmetry commit) carried four of this
change's deletions by mistake -- `H2Modern`, `GridReportCtesInline`, `H2LostCteParameterTest`, `H2VersionPinTest` --
without the rest of it, so the branch did not build at 2bed81ec and CI failed every job there. This commit completes it.

- **One H2 for lite: 2.5.252** (`tools/deps/jars_table.bzl` `h2`, core, the corpus and PCT's lane; `h2_modern` deleted).
  One dialect: `H2Modern`'s typed-JSON navigation folded into `H2` (`(j)."key"`, one-based `(j)[i]`, struct values on
  `JSON_OBJECT`, a navigation's scalar cast through its text, `CARDINALITY`), and two spellings new to it: `ACOS`/`ASIN`
  guarded to NaN outside [-1, 1] with the argument CLAMPED (H2 2.5 raises there, the engine's H2 answers NaN, and H2
  folds a constant inside a CASE's untaken branch too), and `JSON_TYPE` from the standard's `IS JSON` predicates and the
  value's text (H2 has no `json_type`; probed over every kind, a navigation's result included).
- **No server version anywhere.** `SqlDialect.forServer`/`serverVersions`, `ExecutionPlan.Servers` (the plan JSON's
  `servers`), the runners' version checks (JDBC and MongoDB), `PlanMaker.serversFor`, `Databases.majorMinor`, every
  planner's `serverVersion` parameter (`TypedQuery.executionPlan`, `TestDoor.plan`/`planned`, `PlanMaker`), the
  session's `version()` and PCT's `serverVersion()` are deleted; the TypeScript plan runner no longer reads `servers`.
  The JDBC census's `Sessions` row loses CHECKS (no version is read).
- **H2 fixed a defect we carried a pass for.** H2 2.5.252 keeps a bound parameter inside a common table expression
  another one reads; `H2LostCteParameterTest` pinned the defect and said the day it answers 1 its pass goes:
  `GridReportCtesInline` and the test are deleted.
- **The replay referee is legend-engine's H2** (`testbackend/EngineH2Referee`): the engine's 2.1.214, a file every test
  JVM and corpus pass is handed by path (`-Dlegend.referee.h2[.rlocation]`, `@h2_engine//jar:file`) and loads through
  a class loader of its own that reads `org.h2.` from that jar first; it is never on a classpath and DriverManager never
  hands it to lite. `TestBackends.referee()` is it; `H2Backend` is lite's H2 alone, its corpus workspaces keeping the
  engine's extension functions. The H2 lane's goldens now replay on a mirror as every lane's (it was the same-session
  referee). `SELECT H2VERSION()` keeps answering 2.1.214, now pinned to the engine POM (`EngineH2VersionPinTest` in
  spec; core's `H2VersionPinTest`, which pinned lite's jar, went).
- **Measured** (each against the committed records):
  - core's H2 lane: 13 floor lines went (their tests pass: typed-JSON navigation, zips, a struct); 86 re-measured with
    their new reasons (`lanes/h2.txt`, its header dated); nothing that passed fails.
  - the DuckDB corpus: every roster and register unchanged with the engine's referee (with lite's 2.5.252 as referee,
    acos/asin failed and four accepted calendar divergences lost their witnesses -- the measurement that chose the
    isolated referee).
  - the H2 corpus: 19 newly pass (11 from the upgrade: six cross-store graph fetches, four result-sourcing JSON queries,
    the self-join; 8 from the engine-H2 mirror: `tdsTwoJoinThreeDB` and seven temp-table `in` executions), each now an
    unordered-chain register row; the database pass's lost register gains `selfJoin::testSelfJoinPropertyMapping` (the
    host newly passes it; the database judge's canon reads a struct field H2 carries as JSON and keeps its quotes -- a
    corpus-phase item) and loses `testMilestoningColumnProjectionWithNonMilestonedTable` (both judges pass it now).
    `strictdate::testProject` fails on the H2 host pass as on DuckDB's database pass, the nested-window regression from
    before today: left unaccepted on both lanes, a corpus-phase item.
  - the H2 corpus's database-pass registers had drifted BEFORE the upgrade, and none of their moves is a test outcome.
    CI on c185b047 (H2 2.1.214, none of this change) stopped at the outside-body register, NEW 19 and STALE 5, and so
    never reached the host-compared register; the first register that differs ends the check. Measured here, each row
    read with `//spec:corpus_one`:
    - outside-body 55 -> 73 (+23, -5): CI's 19 and 5 (17 `fallback=1` -- compatibility mode's ruled 2-ULP comparison
      run as a statement after the exact one, S132, which landed after the register's last measurement on 11-03 --
      and two `getAll` bodies that flush twice), plus four tests that already failed under the database judge and now
      fail one statement later: `testFirstNotNull`, `testExecuteInDbToTDS` and `dropAndCreateTable` (on 2.1.214 the
      dialect had no JSON; on 2.5.252 the verdict statement fails, their lost-register reasons refreshed) and
      `enumPushDown::testPushDownProjectWithParameter` (fails on both judges). An earlier reading of this entry put
      the `fallback=1` rows on 2.5's higher decimal precision; CI on 2.1.214 shows them already there.
    - host-compared 1 -> 32: 31 tests that FAIL on both H2 versions and both lanes (the fail roster unchanged for
      each), whose failure is a wall at planning -- a root resolved at planning, judged at its step, so decided
      outside a verdict row (`testConnectionEqualityTypeDiff`: the lowering has no runtime arm list for a scalar match
      over extension-contributed arms; the graph-fetch plan tests: `instanceOf` over an `ExecutionNode` row). The
      register was last checked on H2 at 624724e2 (11-02). Each row says so.
    - the judge differential (the last check, never reached on either lane before: DuckDB's database pass stops at
      `strictdate::testProject`): one unregistered pair, `alloy::testAlloyTestDatGenWithQuotedColumnsForViews` -- the
      host fails at its frame (`class query under if()` with a runtime condition) before #1, the quantified guard,
      which the database judge passes before failing at the plan-text assert; DuckDB shows the same pair. A
      differential-register row.
    - the unjudged ceiling 5 -> 46 (set 2026-10-14): 41 `null-canon-cell` and 5 JSON-not-byte-equal declines, every
      one in a test the database judge already lost (45 on the lost register, one failing on both judges). On 2.1.214
      they failed at planning (`variant navigation reached a dialect without JSON support`) and were never judged;
      with JSON in the dialect they reach the judge and are declined. A ceiling of work items for the corpus phase,
      never a fallback; DuckDB's is 0.
    - the database-lost register's 61 rows that read "no JSON support" carry their measured reasons now (41
      `null-canon-cell`; 16 where the database judge reads `''` for a JSON-navigated value the host reads as
      `'STOCK'`, a database-judge canon item for the corpus phase; two verdict statements H2 2.5 refuses on a JSON
      parameter; two other values the database judge reads differently), each with its 2.1.214 reason kept.
  - PCT's H2 lane, both channels: green.

Checks: //core:core_tests and //core:core_tests_judges (every package under the three judges),
//core:core_tests_integration_h2, //core:guardrails, //core:census, //spec:spec_tests, //pct:pct_h2,
//pct:pct_channel_b_h2, //pct:pct_channel_b (DuckDB), //engine-client:plan_runner_test, //wasm:planner: green.
//spec:corpus_duckdb and //spec:corpus_h2 (both passes, every register through the judge differential and the
unjudged ceiling): green but for `strictdate::testProject`, the regression from before today on both lanes.
