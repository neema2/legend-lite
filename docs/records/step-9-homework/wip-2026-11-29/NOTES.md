# Step 9 homework in progress (2026-11-29): a backup of what is known so far

Written so that nothing is lost if the session ends. The plan
(`docs/records/step-9-PLAN-2026-11-28.md`, revision 6) does not hold these results yet; it will, in a section 0d.
The user asked for four pieces of homework before any slice is built.

## Branches

| Branch | What it holds |
|---|---|
| `claude/step9-plan-xm1q5` | The plan and this folder. Documentation only |
| `claude/step9-plan-homework-xm1q5` | Test-only changes a builder can take, on `claude/one-equality` at `ec4e388b3`: the order-dependent test fixed, `testing/Lean.run` taking feature flags, five test files moved onto the product's door |
| `claude/step9-plan-spike-xm1q5` | Throwaway experiments. Never to land |

## 1. The order-dependent test: fixed

`exec/ProgramRunnerTest.aSystemTargetOpensTheSystemOpenersSession`. **run** on `ec4e388b3`, alone
(`bazel test //core:core_tests_exec --test_filter='ProgramRunnerTest#aSystemTargetOpensTheSystemOpenersSession'`): it
fails, "the wall: a session's statements outside a plan's run". So the fault is older than step 9. Cause, **read**
(`exec/SystemDatabase.Leases.take`): the first lease of a process makes the catalog, which sends its loads; the test
took its lease outside a run, so the run wall refused the statement, and the catalog is then marked broken for the
JVM. The fix: the lease is taken inside `RunScope.enter()`, as exec does. **run** alone, on the scratch branch and
on the homework branch: passes.

## 2. The test files not tried before

The product's door already takes feature flags (`Execution.run`); only the test helper `testing/Lean` did not. With
an overload added (**run**, scratch branch; per test in `../logs/product-door-per-test.tsv`):

| File | Through the product's door | So |
|---|---|---|
| `SubstrIndexingTest` | 1 of 1 | Stays in the core |
| `exec/SubstringRangeTest` | 5 of 5 | Stays in the core |
| `integration/MetamodelQueryFunctionsTest` | Its query helper swapped: all 8 pass; one of the eight still calls the test door itself (asserts under each judge) | 7 stay, 1 moves |
| `exec/TaggedListTest` | Its store-backed helper swapped: 16 of 17 pass; the one refused needs a let-bound `execute`; its `executeInDb` and judge-mode tests call the test door themselves | Split |
| `exec/LiteralChannelTest` | Not swapped: it tests asserts and the database judge's claims | Moves |
| `integration/RelationCellsSortTest` | Not swapped: both tests are a let-bound `execute` and an `assertEquals` | Moves |
| `CatalogOnEveryDatabaseTest` | By reading: two tests use the product's `executionPlan` only; three plan test bodies | Split |

## 3. "Splitting `Appeals`": the design

`appeals-design-draft.md` in this folder. In one line: `Appeals` is not split; the product needs the 57 lines of
`CompiledPureHostForms`, about ten lines in `NoEdgeRun`, and a third `test/Audience`.

## 4. `TypedNullCell`

The user: "That's just a marker for a null value? There is no product version of that". **read:** right. It marks
a NULL cell inside the flat list of cells of legend-engine's `execute(...)` result (`$result.values.rows.values`),
which only a test body can write (the product's door refuses a let-bound `execute`). The product's own `^TDSNull()`
is SQL NULL (`lowering/Lowerer`, line 4344). The node is typed String, is made in one place
(`compiler/spec/VerdictQueries.tdsNullSentinel`, called by both judges' planners for an assert's EXPECTED side) and
lowers to a string literal holding the marker U+2400 (`sql/SqlExpr.NULL_CELL_WIRE`), which the judges' canon and the
host judge read as a null cell.

**The experiment to run** (`g_nullcell.py.txt`): the maker writes a String literal holding the same marker in the
node's place. If the tests that use it still pass, the node and its thirteen arms can be deleted (the first way of
the plan's section 0c.4: say it with a node the core already has). To judge it:
`bazel test //core:core_edge_tests --test_filter=AssertVerdictSpliceTest`,
`bazel test //core:core_tests_compiler --test_filter=TdsNullTypingPinTest`, and two corpus tests whose goldens hold
`^TDSNull()`: `bazel run //spec:corpus_one -- duckdb host meta::relational::tests::mapping::selfJoin::testSelfJoinPropertyMapping`
and `... duckdb both meta::relational::tests::tds::groupBy::GroupByWithIfInMap`, each before and after.
**Run so far** (branch `claude/step9-plan-nullcell-xm1q5` at `1a4e4285b`, the experiment on top of the homework
branch): `AssertVerdictSpliceTest` passes, 14 tests, one of them the `^TDSNull()` golden;
`TdsNullTypingPinTest` passes, 2 tests; the corpus test
`meta::relational::tests::mapping::selfJoin::testSelfJoinPropertyMapping` passes on DuckDB before and after. (The
second corpus command above is wrong: the corpus takes `host` only, "the host judge is the only judge in
compatibility".) 74 corpus tests hold a `^TDSNull()` golden (`../logs/tdsnull-corpus-tests.txt`); the whole DuckDB
corpus gate, `bazel test //spec:corpus_duckdb`, which holds every verdict to the committed rosters, PASSES on the
experiment (**run**): 2,613 bodies in 468 seconds, 2,280 pass, 277 on the committed fail roster, 7 skipped; the
verdict check and the four roster comparisons pass. So the node is not needed: a String literal of the marker says
the same thing, and `TypedNullCell` with its thirteen arms can be deleted. Not run: the H2 corpus lane, PCT, any
database lane.

## Still to run when this was written

1. DONE. The verification round on the homework branch at `2163620e7` (**run**): 8 of 8 targets pass.
   `//core:core_tests_exec` 263 tests, `_root` 172, `_compiler` 643, `_integration` 1,966; `//core:guardrails` 82,
   `//core:guardrails_edge` 228, `//core:census` 41, `//core:census_edge` 23. So the test-only changes trip no guard
   and no census. Not run on it: the other core packages, the corpus, PCT, any database lane.
2. The two corpus baselines above, then the `TypedNullCell` experiment (running). The first try could not build
   `//spec:corpus_one`: this container had not fetched the legend-pure source archive (GitHub archives are refused
   here); `tools/cloud-distdir.sh //spec:corpus_one` fetches it (`docs/CLOUD_SESSIONS.md`).
3. The edge's tests for a product-shaped audience (`h_product_audience.py.txt`, with
   `--jvmopt=-Dlegend.spike.productAudience=true`): how many of them need the appeals at all.
