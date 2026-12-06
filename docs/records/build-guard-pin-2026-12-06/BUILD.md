# The one-seam guard, pinned on main (2026-12-06, the roadmap's step 0)

*Piece 5's guard, the one-seam scoreboard (`OneSeamScoreboardTest`), was built and audited on
`claude/build-guard-f4703r` (4e6bfbba, its record `docs/records/edition-homework/builds-2026-12-04/build-5.md` on that
branch). This step brought its code onto `main` (e515db55) and pinned every number at what it measures there. Its
code is six files and its rows in `compatibility/test-runner/tests.bzl`. The branch was not merged, and its scoreboard
dumps were not brought. Build 7(a), the WebAssembly edge, is parked, and nothing of it was taken: the base is the guard
branch, not `claude/build-last-calls-f4703r`'s re-pin. No main code changed. A first pin at the measured value is not a
raise. From here no pin moves up without the user's word; the guard's header says so.*

## The three headline numbers, on main (e515db55)

| Number | On main | On the guard's branch (4e6bfbba, not main) |
|---|---|---|
| **Calls from outside a hook's place** (the ruled seams alone, method level: `RULED_TOTAL`) | **166** (139 if `CrossTypeRule` is ruled part of the edition's seam) | 425 |
| **Flags** (a hook type's "what am I" methods, raw; the edition rows' 2 are the ruled exception, beside the count) | **4** (3 at the method level) | 22 |
| **Hook types** | **22** | 30 |

Beside them, also pinned: raw 320 (78 direct, 242 through a wrapper; the literal fixed point 4,231, reported); method
level 317; under the proposal 23 counted, 257 at a layer, 24 at a place; ways into DOOR_INPUT 5, HARNESS 9,
AFTER_INLINING 0; chain ends 60; named objects 7; function doors 11 rows; flag doors 47 rows, 8 of kind FLAG; edge-only
checks 22.

The 4 flags: `CrossTypeRule#answersAKeptComparisonByItsTypes`, `CrossTypeRule#readsBodies`,
`LegendHttpServer$Routes#rawPath`, `testexecutionplan.Edge#records`. The ruled exception: `EditionRows#edition` and
`EditionRows#impossibleCastIsTheDatabases`.

### The 22 hook types, each with its place

Only two places are ruled: the edition rows in `compiler.spec.edition`, and `test.Audience` at
`test.PureTestRunner`. Every other place below is the guard's PROPOSAL (`PROPOSED`): pinned as a label, not ruled.

| Hook type | Calls from outside its place (ruled measure) | Raw | Place (RULED, or the proposal) |
|---|---|---|---|
| `compiler.spec.edition.EditionRows` | 0 | 147 | **RULED** at `compiler.spec.edition.` (proposed: LAYER, the type-checker) |
| `test.Audience` | 0 | 4 | **RULED** at `test.PureTestRunner` (proposed: PLACE HARNESS, the same class) |
| `compiler.spec.CrossTypeRule` | 40 | 43 | LAYER (the type-checker); counted in the ruled measure unless ruled part of the edition's seam |
| `compiler.spec.OrderedAsserts$AtAssert` | 4 | 4 | LAYER |
| `error.ErrorRecord$Words` | 15 | 15 | LAYER |
| `result.ResultSink` | 44 | 44 | LAYER (the result writer) |
| `testdatagen.TestDataPlanner$Queries` | 2 | 2 | LAYER |
| `testdatagen.TestDataPlanner$Views` | 2 | 2 | LAYER |
| `compiler.spec.typed.TypedJudgedAtEdge$Judgment` | 0 | 0 | PLACE DOOR_INPUT at `compiler.spec.typed.TypedJudgedAtEdge` |
| `compiler.spec.typed.TypedPrinted$Print` | 0 | 0 | PLACE PRESENTER at `testplan.JudgePlans` |
| `server.LegendHttpServer$Mount` | 1 | 1 | PLACE DOOR_INPUT at `server.LegendHttpServer` |
| `server.LegendHttpServer$Routes` | 3 | 3 | PLACE DOOR_INPUT at `server.LegendHttpServer` |
| `server.MountProvider` | 3 | 3 | PLACE DOOR_INPUT at `server.LegendHttpServer` |
| `server.LiteV1Api$Models` | 7 | 7 | PLACE DOOR_INPUT at `server.LiteV1Api` |
| `server.LiteV1Api$Runner` | 0 | 0 | PLACE DOOR_INPUT at `server.LiteV1Api` |
| `server.LiteV1Planning$Runner` | 2 | 2 | PLACE DOOR_INPUT at `server.LiteV1Api` |
| `testexec.EdgeHearing` | 7 | 7 | PLACE HARNESS at `testexec.BodyRun` |
| `testexec.EdgeRun` | 4 | 4 | PLACE HARNESS at `testexec.TestRunner` |
| `testexecutionplan.Edge` | 14 | 14 | PLACE HARNESS at `testexec.TestRunner` |
| `testplan.UpstreamPlans` | 4 | 4 | PLACE HARNESS at `testplan.SeedSqlForms` |
| `testexecutionplan.Extension` | 0 | 0 | OPEN (the user's to rule) |
| `testexecutionplan.ExtensionCodec` | 14 | 14 | OPEN (the user's to rule) |

The ruled measure counts a call into a hook as outside its place unless the hook has a ruled place and the call is
there. So it counts every call into the 20 types with no ruled place (166 = 40 + 4 + 15 + 44 + 2 + 2 + 1 + 3 + 3 + 7 +
2 + 7 + 4 + 14 + 4 + 14). The two ruled types read 0.

## What changed, and the main commit that changed it

The guard's lists were made to fit the code as it is on main. Each change is below. Where a PR merged several commits,
the commit named is main's merge of that PR (first parent).

| What changed in the guard | Why (the code on main) | Main commit |
|---|---|---|
| Hook type `compiler.spec.NativeDispatch$Routine` gone (its proposal, label, `HOOK_TYPES` and `CALLS` rows out) | build 3: `edge.EnginePlans`' native routines deleted with the plan texts | 987bd963 (PR #148) |
| Hook type `planner.AfterInlining` gone (its proposal, label, rows; its named object `StepAfterInlining.REFUSING` gone) | build 3, commit Z: the step after inlining deleted | 987bd963 (PR #148) |
| Ruled seam `planner.AfterInlining at planner.StepAfterInlining` taken out of `RULED`, and the headline's wording | the seam itself was deleted; the user, 2026-12-04, "Okay" (piece 1's batch 3, row 5; AGENTS.md's one-seam table, back to four places) | 987bd963 (PR #148) |
| Hook type `sql.SqlRewriter` gone | build 3: its edge subclass `edge.InProtocol` deleted | 987bd963 (PR #148) |
| Hook types `database.PlanStyle$Writers`, `sql.dialect.AnsiSqlRenderer`, `DuckDb`, `Postgres`, `SqlDialect` gone (and the SQL writer's 18 flags, its 3 class tests in M7, its `HarnessText` flag door; the named object `PlanStyle.PRODUCT`) | the setup-SQL build, part 6 (85546560): `compat.HarnessText`, `RawSqlBoundary`, `SqlDialect.raw` and `PlanStyle.Writers` deleted | e515db55 (PR #153) |
| `testplan.UpstreamPlans`: `c(10, 10, 10, 6, 0, 2, 2)` -> `c(4, 4, 4, 0, 0, 2, 2)` | build 3 deleted its plan texts; legend-engine's seed SQL stays | 987bd963 (PR #148) |
| Flag doors `SqlDdl$DropSchema.<init>(String, boolean)` from `edge.EnginePlans` and `edge.EngineSeedText`: kind EDGE_ALONE -> DATA (a label: no number moves; EDGE_ALONE's own check refuses it once a class outside the edge calls the code unit) | the test planner makes the record too (`testplan.SetupTextReader`, part 6, 85546560) | e515db55 (PR #153) |
| Flag door `record ExecutionContext.<init>(...) <- compat.SqlTextAtTheDoor`: the same call under a new signature; kind DATA and its reason carried over | build 3 took the context's connection fields out of its signature | 987bd963 (PR #148) |
| New flag door `record TypedCBoolean.<init>(boolean, ExprType) <- compat.UpstreamTestBodies`, kind DATA (a reviewer's: the literal `true` the door writes as `assertSize(S->at(i), 1)`'s condition, a value of the program it rewrites) | piece 2A: a test's asserts answered by the product | 88ad08d1 (PR #152) |
| New function doors `TypedSpec.mapChildren(UnaryOperator)` from `compat.UpstreamTestBodies` and from `compat.UpstreamDdlTexts` (and 8 of `EnginePlans`, `EngineParams` and `TestDataFetches` gone) | the door's rewrites of a test body (piece 2A) and of a test's DDL text (build 3); the edge's plan-text code deleted (build 3) | 88ad08d1 (PR #152); 987bd963 (PR #148) |
| New edge-only checks `TypedPrinted <- testplan.HostAsserts (instanceof)` and `<- testplan.HostSides (instanceof)` | piece 2A | 88ad08d1 (PR #152) |
| Flag doors 64 -> 47 rows (19 gone: `compat.HarnessText`'s `Databases.dialect`; `TestDataFetches`' eight (`SqlExpr$Call.of`, `SqlExpr$Column.physical`, `TestDataGenerator.onDate`, `RelationalOperation$BooleanOp` and `$Comparison`, `SqlExpr$BoolLit`, `SqlSelect`, `SqlSource$Join`); `PlanEnumForm`'s four (`SqlExpr$Call`, `$Case`, `$Cast`, `SqlSelect`); `PlanText`'s two (`SqlSelect`, `SqlSource$Join`); `EngineAllocations`' `SqlSelect`; `EngineParams`' `SqlExpr$PlanParam`; `InProtocol`'s `SqlExpr$Call`; and `SqlTextAtTheDoor`'s `ExecutionContext.<init>` under its old signature, the same call now pinned under the new one); chain ends 165 -> 60 (the SQL writer's and the deleted plan texts' wrappers, and `OrderedAsserts#rewrite`, gone with piece 2A's order rule in one entry, 0c44fc57); named objects 9 -> 7; edge-only checks 27 -> 22 (`DropSchema`'s four switch labels left M7 when the type stopped being edge-only) | the deletions above | 987bd963 (PR #148), 88ad08d1 (PR #152), e515db55 (PR #153) |
| `FLAG_DOORS_OF_KIND_FLAG` stays 8 (the same eight rows) | — | — |

The place AFTER_INLINING stays in the guard's vocabulary (`Place`), with no hook of the product placed there: the bite
tests plant their point in it, and its ways in read 0. Whether to rename the bites' place and drop it is a tidy-up, not a
measure.

**For the orchestrator:** what enters the first pin that the guard's branch did not hold, to put to the user:
- two kinds, which are labels: `DropSchema` EDGE_ALONE -> DATA (forced by the code), and the new `TypedCBoolean` row
  kinded DATA. They change no number the guard counts (FLAG stays 8), but the guard's rule says a label is the user's
  to rule;
- new rows, pinned at first pin as measured: M5 +2 function doors (`TypedSpec.mapChildren` from
  `compat.UpstreamDdlTexts` and from `compat.UpstreamTestBodies`); M7 +2 edge-only checks (`TypedPrinted` in
  `testplan.HostAsserts` and `testplan.HostSides`); M6 +1 flag-door row (the `TypedCBoolean` row above; the
  `ExecutionContext` row is the branch's own call under a new signature).

## How to run the guard

```
export PATH=/root/.local/bin:$PATH
tools/cloud-distdir.sh //compatibility/test-runner:guardrails        # in a cloud session, once
bazel test //compatibility/test-runner:guardrails --test_filter=OneSeamScoreboardTest --cache_test_results=no
```

It runs inside `//compatibility/test-runner:guardrails` (a gate lane holds it; no new CI job). The full report is the
test's undeclared output `one-seam-scoreboard.txt` (`bazel-testlogs/compatibility/test-runner/guardrails/test.outputs/`).
Its last section, "THE MEASURE, AS PINNED", prints every pin as Java. A failure prints the headline, what moved, and
the measure as pinned. A number above its pin is refused (the user's word). A number below its pin fails too, until it
is pinned down in that change with a dated note. A label that moves is refused (the user's word). Its 9 bite tests
(planted classes: `testplan.PlantedScoreboardSeam`, `testplan.PlantedScoreboardGate`, `compat.PlantedScoreboardEdge`,
`testexec.PlantedScoreboardOutsider`) prove that each measure bites: a planted extra call site, a second way into a point,
a planted "what am I" method, a function the edge fills, a flag the edge hands over, and an edge-only type checked
outside the edge.

Measured on e515db55: `//compatibility/test-runner:guardrails`, `//core:guardrails`, `//test-runner:guardrails` all
pass, and the guard's 21 tests pass (10 pins, 2 report tests, 9 bites).

## The three builds in flight, measured against the pin (measure only)

Each build's head was merged with this branch on a throwaway local branch (not pushed), and the guard was run there
(`--test_filter=OneSeamScoreboardTest`).

| Build | Head | Calls from outside a hook's place | Flags | Hook types | Other pins | The guard |
|---|---|---|---|---|---|---|
| A2, piece 2(b) (`claude/build-piece2b-f4703r`) | 392ff224 | 166 (=) | 4 (=) | 22 (=) | none moved (the literal fixed point, reported and not pinned: 4,231 -> 4,242) | green, 21 of 21 |
| A1, both judges (`claude/build-both-judges-f4703r`) | 18ea9022 | 166 (=) | 4 (=) | 22 (=) | **flag doors 47 -> 48 rows: one NEW row** (the literal fixed point 4,231 -> 4,228) | **red**, `m6_theFlagDoorsAreThePinnedOnes` |
| A3, the referee (`claude/build-referee-f4703r`) | efca720e | 166 (=) | 4 (=) | 22 (=) | none moved | green, 21 of 21 |

**The finding, A1:** `com.legend.testdoor.ExecuteOptions.withJudgeMode(com.legend.testplan.PlanningOptions$JudgeMode)
<- com.legend.compat.EngineProjectAudience`, added by 1a6d46e5 ("Both judges by default for lite's tests; five
fallbacks refused by name; ..."). legend-engine's project audience (`EngineProjectAudience.options`, an
implementation of the harness's door table `test.Audience`) names `JudgeMode.HOST` because the product's default
becomes both judges. The test planner branches on that value (`TestPlanner`: HOST, DATABASE or BOTH). By the plan's
test this is a flag riding in as data: the harness sets a value that test-runner code branches on. Tenet 5 says
compatibility uses the host judge alone, so the choice itself is ruled, but the guard refuses a new row until its kind
is given on the user's word. If it is kinded FLAG, the FLAG count goes 8 -> 9. A1 cannot land against this pin as it
stands. It needs either the user's word on the row (its kind) or a way of choosing the judge that is not a new flag
door.
