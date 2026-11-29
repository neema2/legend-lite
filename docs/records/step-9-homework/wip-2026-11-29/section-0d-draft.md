## 0d. The homework done before any slice (2026-11-29)

The user: "Why don't we do the homework we haven't done yet first? Like fix the one test, try the 6 product
feature tests and the ones you said use some feature the product API didn't have yet? Design the appeals too", and
of the null-cell node: "That's just a marker for a null value? There is no product version of that".

Four pieces. Each was run, not only read. Where they live:

| Branch | What it holds | May land |
|---|---|---|
| `claude/step9-plan-homework-xm1q5` (`2163620e7`) | Test files only, on `claude/one-equality` at `ec4e388b3`: the test fixed, the helper's overload, five test files on the product's door | Yes: it passes its packages and the guards (0d.1) |
| `claude/step9-plan-nullcell-xm1q5` (`1a4e4285b`) | The null-cell experiment, on top of the first | Not as it stands: it is the experiment, without the deletion (0d.4) |
| `claude/step9-plan-spike-xm1q5` | The throwaway experiments of sections 0a and 0c and of 0d.2 and 0d.3 | Never |

### 0d.1 The order-dependent test: fixed

- **run**, on the unmodified tree (`ec4e388b3`), the test alone
  (`bazel test //core:core_tests_exec --test_filter='ProgramRunnerTest#aSystemTargetOpensTheSystemOpenersSession'`):
  it FAILS, "the wall: a session's statements outside a plan's run". So the fault is older than step 9; the split
  only exposed it.
- **read** (`exec/SystemDatabase.Leases.take`): the first lease of a process MAKES the catalog, which sends its
  loads. The test took its lease outside a run, so the run wall refused the statement; and a failed making marks the
  catalog broken for the rest of the JVM, which is why 28 metamodel tests fell with it where they shared its JVM.
  It passed only where an earlier test of its JVM had made the catalog.
- **The fix** (five lines): the test takes its lease inside `RunScope.enter()`, as exec does.
- **run**, the test alone: passes, on the scratch branch and on the homework branch.
- **run**, the homework branch whole (`2163620e7`): `//core:core_tests_exec` 263 tests, `_root` 172, `_compiler`
  643, `_integration` 1,966, `//core:guardrails` 82, `//core:guardrails_edge` 228, `//core:census` 41,
  `//core:census_edge` 23: 8 of 8 targets pass. The changes trip no guard and no census. Not run on it: core's
  other packages, the corpus, PCT, any database lane.

### 0d.2 The test files not tried before

"Some feature the product API didn't have yet" was wrong, and reading the code corrected it: the product's door
already takes the query's feature flags (`Execution.run`, its own parameter since 2026-11-03). Only the TEST helper
for the product's door, `testing/Lean`, had no way to pass them. With an overload added to the helper:

| File | Through the product's door (**run**) | So |
|---|---|---|
| `SubstrIndexingTest` | 1 of 1, with the flag | Stays in the core. On the homework branch |
| `exec/SubstringRangeTest` | 5 of 5, with the flag | Stays in the core. On the homework branch |
| `integration/MetamodelQueryFunctionsTest` | Its query helper swapped: all 8 pass; one of the eight calls the test door itself, to assert under each judge | 7 tests stay, 1 moves |
| `exec/TaggedListTest` | Its store-backed helper swapped: 16 of 17 pass; the one refused needs a let-bound `execute(...)`. Its other helper writes an `executeInDb`, and some of its tests assert under each judge | Split, test by test |
| `exec/LiteralChannelTest` | Not swapped: its four tests are about asserts and what the database judge claims | Moves |
| `integration/RelationCellsSortTest` | Not swapped: both tests are a let-bound `execute(...)` and an `assertEquals` | Moves |
| `CatalogOnEveryDatabaseTest` | By reading: two tests use the product's `executionPlan` alone; three plan test bodies | Split: 2 stay, 3 move |

With section 0c.2's eleven, every one of the 18 files that test a product feature through the test door has now
been tried or read. The count by test is `docs/records/step-9-homework/logs/product-door-per-test.tsv`. Five files
are already converted on the homework branch (the two above and the three that passed unchanged in 0c.2:
`compiler/PctFunctionSuppressionTest`, `integration/MetamodelStoreSubstitutionTest`, `integration/StagedRowsTest`).
The files that split are left for slice S4, which has the list of which test goes where.

@@DESIGN@@

### 0d.4 `TypedNullCell`: a marker, with no product version, and not needed as a node

**The user is right on both counts. read:**
- It marks a NULL cell inside a flat list of cells: `assertEquals(['p1', ^TDSNull(), 'p2', ^TDSNull()],
  $result.values.rows.values)`. That flat list is what legend-engine's `execute(...)` result object gives
  (`$result.values.rows.values`), and only a test body can write one: the product's door refuses a let-bound
  `execute(...)` by name (0c.2).
- The product's own `^TDSNull()` is plain SQL NULL (`lowering/Lowerer`, line 4344): in a typed row a null is a
  null, and nothing needs a marker.
- The node exists because the judges compare an expected side as text, where a SQL NULL would simply be missing
  from the list. So its one maker (`compiler/spec/VerdictQueries.tdsNullSentinel`, called by both judges' planners
  for an EXPECTED side) swaps each `^TDSNull()` for a node that lowers to a marker string, U+2400
  (`sql/SqlExpr.NULL_CELL_WIRE`), which the judges' canon and the host judge read back as a null cell.

**It is already a String literal in everything but name. read** (its thirteen arms): the node is typed `String[1]`
by its maker; it lowers to a string literal; and in every arm that passes it through it answers exactly as the arm
for a String literal beside it answers (`lowering/CollectionLanes.valueLane`, `resolver/AggregationAwareRouting`,
`resolver/StackBuilder`). The one difference is `resolver/LiteralFolds.literalValue`, which folds a String literal
to its text and this node to nothing.

**The experiment** (`claude/step9-plan-nullcell-xm1q5`): the maker writes a String literal holding the same marker
(`TypedCString(SqlExpr.NULL_CELL_WIRE)`) in the node's place. One line.

| Check (**run**) | Result |
|---|---|
| `AssertVerdictSpliceTest`, 14 tests, one of them the `^TDSNull()` golden above | Pass |
| `compiler/spec/TdsNullTypingPinTest`, 2 tests | Pass |
| The corpus test `meta::relational::tests::mapping::selfJoin::testSelfJoinPropertyMapping`, whose golden holds `^TDSNull()`, on DuckDB | Passes before and after |
| The whole DuckDB corpus gate, `bazel test //spec:corpus_duckdb`, which holds every body's verdict to the committed rosters; 74 of its tests hold a `^TDSNull()` golden (`logs/tdsnull-corpus-tests.txt`) | **Passes.** 2,613 bodies in 468 seconds; the verdict check and the four roster comparisons pass, so every body's verdict is the committed one (2,280 pass, 277 on the committed fail roster, 7 skipped, 49 accepted differences) |

**So: the node is not needed, and it is not an exception.** The first way of section 0c.4 works: the test runner
says "a present null cell" with a node the core already has, a String literal of the marker. `TypedNullCell` and
its thirteen arms can be deleted. Not run on the experiment: the H2 corpus lane; PCT (its channel B judges through
the same two planners); any database lane. And no test run told apart the one difference read above (the literal
folder folds a String literal to its text, and folded the node to nothing).

The earlier objection in the code ("never the String 'TDSNull' it was spelled as") is about a different string:
the word `TDSNull`, which a user could write. The marker is a character no golden is written with, and the node
already lowers to it, so a literal of the marker confuses nothing that is not confused today.

*What changes in the plan:* count 10 of the ledger (section 3) drops `TypedNullCell` from "watched" to "to delete":
the one-line change and the deletion of the node and its thirteen arms are a small slice of their own, in
`compiler/spec/VerdictQueries` (one of step 6B's seventeen files, so it lands when 6B's owner agrees, or with S10).
