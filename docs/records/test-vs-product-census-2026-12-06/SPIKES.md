# Spikes from the test-vs-product census (2026-12-06)

*The user, 2026-12-06: start the real spikes for test against product. Both spikes are measure only. Each change
lives only as a patch beside this file and was never committed as code. The census is on
`claude/census-test-product-f4703r` (`CENSUS.md`).*

## A1. Both judges for lite's own tests

**The change** (`spike-a1-both-judges.patch.txt`):
- `ExecuteOptions.NONE` judges with BOTH (`test-runner/src/main/java/com/legend/testdoor/ExecuteOptions.java:32`,
  `JudgeMode.HOST` changed to `JudgeMode.BOTH`);
- the test door's helper defaults to BOTH (`test-runner/src/test/java/com/legend/testing/Program.java:71`,
  `legend.test.judge` defaults to `"BOTH"`). Without this, the helper would put HOST back on every lite test that
  goes through it.

**Run on `88ad08d1`:** `bazel test //test-runner:runner_tests //compatibility/test-runner:{tests,tests_as_legend_engine,tests_integration_h2,tests_integration_sqlite}`.

**The core's tests were not run, and need not be.** The core's test targets cannot reach the test runner
(`tools/deps/CoreTestsReachNoTestMachineryTest`), so `ExecuteOptions` does not exist for them. A1 cannot change one
of their answers.

### The result

**No lite-door test has two judges that disagree.**
- 10 of the test runner's 11 package targets pass whole under BOTH; only `testplan` fails, below.
- That includes the 6 methods the census's M2 found host-alone everywhere.

The failures, classed:

| Target | Failed | Class | Count | Tests |
|---|---|---|---|---|
| `//test-runner:runner_tests_testplan` | 2 | **The test reads one judge's plan** (not a disagreement) | 1 | `AssertBarTest#aComparedJoinIsTheDatabasesAndAMessageKeepsItsJoin`: it reads the plan's JSON for the host's `"folded":true`; under BOTH the plan is the AGREEMENT plan |
| | | **A ruled refusal** (tenet 5: a compatibility door's judge is the host alone) | 1 | `HostOnlyCompatibilityTest#theOptionsHoldTheJudgesTheirDoorAllows`, which tests exactly that refusal |
| `//compatibility/test-runner:tests` (and `:tests_as_legend_engine`, the same 105) | 105 | **A ruled refusal: the compatibility door allows only the host judge** (`PlanningOptions.withJudges` `:125`, "the host judge is compatibility's only judge, rule 4"; or `compat.AppealRun` refusing a DATABASE plan) | 86 | 82 tests by the refusal's own words; `ServiceTestProvisionKeyTest` ×2 ("control: B alone failed: ... allows [HOST]"); `NumberKindsEdgeTest#anEqOverADeclaredDecimalIsOneVerdictUnderEveryJudgeOnTheEdge`; `DataDeliveryMatrixTest#theMatrix` (its SERVICE cells) |
| | | **A ruled refusal: the print rule** (a side a compatibility door took a print off is the host judge's, from typed rows) | 13 | the `TypedPrinted` refusals ("a side a compatibility door took a print off ... is never lowered") |
| | | **A harness limit:** isolated BOTH needs a session per judge, and the test hands one session | 4 | `CatalogTurnFailureTest#aFailedGuardedCatalogReadBesideTheBodysOwnLeavesTheNextOneAnswered` ×3; `DataDeliveryMatrixTest#theFailureCases` (its TEST_BODY cells) |
| | | **The test reads one judge's plan** | 2 | `BodyRouterParityTest#seedFormEffectMapPrograms` ×2 ("the form's insert in a script": it reads the host plan's script steps) |
| `:tests_integration_h2`, `:tests_integration_sqlite` | 16 each | ruled refusal at the compatibility door: 12 (9 + 2 service + the matrix's SERVICE cells); harness session: 4 (3 + the matrix's TEST_BODY cells) | 16 | — |

**Against the classes asked for:**

| Class | Count |
|---|---|
| A product bug (the database judge wrong) | **0** |
| A host bug | **0** |
| An unruled difference | **0** |
| A database lite cannot judge on yet | **0** (only the targets' own databases ran: DuckDB, plus H2 and SQLite in the two compatibility lanes) |

Everything else falls in three classes:
- a ruled refusal at a compatibility door (tenet 5, and the print rule);
- a test written against one judge's plan;
- a harness limit (one session handed to two isolated judges).

**Pass:** every failure is classed.

**What it means for H2 of the census.** Making BOTH the default on lite's door moves no answer. It costs three things:
- three test fixes: `AssertBarTest` and `BodyRouterParityTest` should read the host's half of the plan;
  `CatalogTurnFailureTest` should take a Fresh source;
- the compatibility tests stating their judge (HOST) instead of relying on `NONE`;
- the data-delivery matrix's TEST_BODY cells taking a Fresh source.

**Not run:**
- the test runner's integration lanes on H2 and SQLite (`runner_tests_integration_{h2,sqlite}`);
- database lanes other than these.

PCT channel B in lite's edition already plans every body under BOTH (census M2) and passes on DuckDB.

The classification script is `classify.py`, run over each target's `test.log`. It keys on the refusal's own words.
