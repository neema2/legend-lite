# Spike: theme E (roadmap step B1) and S482, measure only (2026-12-06)

Branch `claude/spike-theme-e-f4703r`, from `main` at `e515db55`. Nothing here is for landing as it stands: the probe
test and its line in `core/edge_tests.bzl` are spike-only, and the two product changes are the smallest form of the fix,
measured. The brief: the orchestrator's, for roadmap step B1 (`docs/records/ROADMAP-goals-2-and-3-2026-12-06.md` on
`claude/c07-wip-z7trsb`).

## The headline

**S482's diagnosis is wrong, measured.** Model code is not typed outside the door's edition. Every `toOne()` S482
lists, in model code and in a query, is typed in legend-engine's edition. The `toOne()` row of that edition fires only
where the operand is TYPED `[0..1]`, and the store resolver makes a `[*]` or `[1]` operand a `[0..1]` read after the
type-checker (a filtered to-many navigation, a milestoned navigation, a LEFT OUTER JOIN's column). legend-engine itself
sends `toOne_T_MANY__T_1_` to `processNoOp` by function, whatever the operand's multiplicity
(`pureToSQLQuery.pure:10793`, read from the pinned 4.145.0 tree). The fix is one edition row, plus one resolver rebuild
that dropped the record of what the code wrote. Question 2's fix ("type model code in its edition") is already how the
code works on every product road; what is left of it is the per-project declaration (row 1.6), not B1's.

## 1. The 37 core sites (35 today)

The ledger (`EditionReadsLedgerTest.CORE_READS`) holds 64 sites; 29 are the type-checker's own classes outside the
edition package (Typer, SpecCompiler, CastChecker, GenerateTestDataChecker, ContextReading). The other **35** are row
1.1's "37 core sites" (two went with the setup-SQL build, 2026-12-05). By kind:

| Kind | Sites | Count | What it decides | Move | Size |
|---|---|---|---|---|---|
| Connection data, misfiled | `Compiler` (4: `lowerResolved`'s object-reference connection and Float-literal kind), `TypedQuery` (3: `PRODUCT` defaults), `edge.PureText` (2: `EDGE_CONNECTION`), `planner.*` (11: `PlanMaker` 4, `OutputPlan`, `ProductStatements`, `PlanAllocations`, `PlanEnv` 2, `SystemCatalog`, `SystemRoutes`) | 20 | which dialect, given a connection's settings; an object reference's connection text | `PlanStyle` is a record of two fields of connection data since the setup-SQL build; it varies by DOOR (two values, `PRODUCT` and `EDGE_CONNECTION`, the pure and engine doors share the second), never by edition. Take it off the ledger's carriers (AGENTS.md's one-seam table: connection data is data the dialect reads, not a hook) | S: the ledger's carrier list and 20 rows, a dated note; no product code |
| A door names its code's edition | `Compiler` → `Edition.LITE` (3: `compileAllBodies`, `compileErrors`), `server.LiteV1Planning` (1), `edge.EngineComparisons` (3), `edge.ModelInput` (2), `edge.PureComparisons` (1) | 10 | the edition the type-checker types the code in | stays: the door's input seam. Optional: `Compiler`'s three take the edition from their route | 0 (or S) |
| The edge supplies the edition rows | `edge.EngineEditionRows` (2), `edge.PureEditionRows` (2) | 4 | each row set names its edition and cross-type rule (ServiceLoader, `EditionRules`) | stays: the edition seam's one hook | 0 |
| A read after the type-checker | `planner.BodyPlanner` → `Feature.answered` (`featuresOf`) | 1 | refuses a flag nothing consumes | into the type-checker (`ContextReading`, where a flag is read); the rest is row 1.2 | S: about 3 lines, then 1.2 |

**Not counted by the ledger, and row 1.1's real "edition code after the type-checker"** (the edition package's
non-carrier classes, called from after G):

| Class | Calls (real, not javadoc) | Reads the code's edition? | Move | Size |
|---|---|---|---|---|
| `OutsideAStoreQuery` | 6: `resolver/ClassSources:245,247`, `resolver/StoreResolver:3112`, `compiler/spec/UserCallInliner:211,295,361` | no: the installed rows (`EditionRules.puresOwn`) and `Edition.PURE` | WHERE code runs is learned at G-half and H (a planner fact, ruled), so it cannot be decided in G. Two forms: move the class (106 lines) to the planner and accept the rows read there; or the type-checker writes each swapped call's Pure twin on the typed call (`TypedNativeCall` already keeps `written`), so after G nothing reads the rows | M: about 15 lines on the typed call, the class rewritten over it |
| `OfTheDatabase` | 1: `planner/BodyPlanner:75` | no: every installed row set's `databaseRows` | (a) the flags (substring indexing, legacy null-unsafe equals) into G with row 1.2; (b) the per-database choice cannot be in G (the database is the runtime's, placed after G): the type-checker writes the per-database twins on the call, the planner picks by its database | M |
| `EditionRows` types in `edge/EmptyCellTexts`, `edge/UpstreamTies` | 6 references | row data | stay (the edition seam's providers) | 0 |

**Three reads the ledger misses** (the helper's reading, checked where cited):
1. The test plan's equality name: `TestPlanner` asks `given.specs().equalityFunction()` after typing
   (`EditionRules.comparisonFunction`), and `BodyFacts.equality` chooses `HostEquality` (an enum with behaviour). Move:
   chosen in G with the body. S, about 10 lines.
2. `SpecCompiler.unchecked` types code as lite with `CrossTypeRule.AS_WRITTEN` whatever its edition: `Compiler.lowerResolved`
   (a nested query's column lineage, `PlanAllocations:344`) and `testplan.ProgramFacts:108`. Move: type in the query's
   own spec compiler. S-M.
3. The rows read after the type-checker by the two classes above.

**Row 1.2, `platform.Feature`'s carriers:** (1) `TypedQuery.executionPlan(runtime, features...)` and `planned`; (2)
`Execution.run(..., features, ...)`; (3) the planner's state (`PlanMaker.plan`/`program`, `ProgramState.features`,
`PlanEnv.features`, `ProductStatements.prepare`); (4) the typed tree's `ExecutionContext.features`, filled in G and read
after it by `BodyPlanner.featuresOf`. Every door passes an empty set (PCT's route; `ExecuteOptions.withFeatures` has no
non-empty caller): the flags that arrive are the ones the code wrote. Move: delete the door parameter; settle each
flagged call in G (`OfTheDatabase.flagged` moved, about 25 lines); refuse an unconsumed flag where the typer reads it;
drop the field from `PlanEnv`, `ProgramState`, `ExecutionContext`. M: about 13 files and 110 lines mention them.

**Row 1.4:** `TypedQuery.unchecked()` is not legend-pure's rule: it is lite's functions with the "checks nothing" rule,
an edition of no one's. Callers: PCT's report-only measurement (`PctPlanRoute:200`, its comment stale since build 4) and
`EngineTablePlacementTest:99`. Move: delete it (5 lines), plan the measurement as its door typed it. The plan's equality
name: item 1 above.

## 2. Model code in its edition

**Where each kind of model body is typed today, and in which edition** (all through the query's own spec compiler,
`TypedQuery.specs()`, whose `Editions` are the door's, `Editions.all(door)`; a function body by
`Typer.inFunctionScope` -> `inEditionOf`, so in its package's edition where a door names one, the admitted edition
otherwise):

| Kind | Where typed | Edition | Measured |
|---|---|---|---|
| A function's body, a qualified or derived property in a query | the type-checker, on demand (`SpecCompiler.compile`) | the door's | the probe; `EditionMixingTest` |
| A qualified property a graph fetch reads; a model-to-model transform | the resolver, `ClassSources.compileSynthFn` / `:785` -> the query's `specs.compile` | the door's | the probe: the graph fetch's `nickOne()` gets lite's check in lite's edition and none in legend-engine's |
| A constraint under `validate` | desugared into the QUERY before typing (`validation/ValidateDesugar`) | the door's (it is query code) | corpus debug: `milestoningModel.pure:228` typed `in=ENGINE` |
| A constraint under a checked graph fetch | `ClassSources.compileConstraintFn` -> the query's `specs.compile`; then placed outside a store query (`OutsideAStoreQuery`) where legend-engine runs it in Java | the door's | read |
| A qualifier the corpus reaches (`tradeDateEventTypeInlined`) | the type-checker, on demand | the door's | corpus debug: `simpleTestModel.pure:587` typed `in=ENGINE` |
| A milestoning filter | written by the resolver as typed nodes (no Pure body) | none to read | read |
| Exceptions | `SpecCompiler.unchecked` (`Compiler.lowerResolved`'s lineage, `ProgramFacts`), `TypedQuery.unchecked()` (PCT's measurement), `Compiler.compileAllBodies` (lite's model check) | lite with no cross-type check, or lite | read; none answers a query |

**What S482 really is (the debug runs, at the parked branch's 4efa1a94, never committed):** a print where the type-checker
chooses a `toOne`'s edition function, and where the lowering writes the row lane's check.

| Test | Its `toOne()` | Typed in | Operand when typed | What the lowering met |
|---|---|---|---|---|
| `isolationTest` | the query's own (`testForcedSelfJoin.pure:127`) | ENGINE | `[*]` | Pure's `toOne` of a `[0..1]` read |
| `testQualifierWithFilterWithDataTypeResult` | the qualifier (`simpleTestModel.pure:587`) | ENGINE | `[*]` | the same |
| `testConstraintUsageOfThisMilestoningContext2` (both) | the constraint (`milestoningModel.pure:228`) | ENGINE | `[1]` | the same |
| `testMilestoningFilterPropagationWithNowInFilter` | line 1275 | ENGINE | `[*]` | the same |
| `testNestedIfWithIsEmpty` | line 521 | ENGINE | `[1]` | the same |
| `testTDSContainsType2` | lines 59, 67, 75 | ENGINE | `[1]` | the value lane's `[0..1]` (checked on `main` already) |

**The design's answer.** The ruled design (the edition is the code's; until projects declare one, the door that admits
the code sets it) is what the code does: every request admits its model with its query, and the model's bodies are typed
per query in that door's edition. Nothing needs building for S482 beyond the row. What the design still asks (row 1.6) is
the DECLARATION: a project names its edition, and `Editions.byPackage` (P4, built, tested by `EditionMixingTest`, used by
no door) carries it.

**The open sub-question: a model held once and queried through two doors.**
- Today: the browser tab's planner (`wasm/.../planner/Boundary`) holds models by their TEXT (`HeldModels`) and serves
  both lite's routes and legend-engine's pure/v1 routes (`edge/wasm/EdgeBoundary`) from that one store; the server
  compiles per request (`LiteV1Api.Models.COMPILED`). A held `ModelContext` holds no typed body: bodies are typed per
  query, in that query's spec compiler (`TypedQuery`: "a model held for two audiences never hands one the other's
  typing"). Every legend-engine request carries its model's text; only lite's routes query a held model by HANDLE
  (`Boundary:78,89`, lite's planning). So a model held once and asked through two doors is typed twice, each time in
  its request's door's edition.
- The ruled design: the model's code in the model's edition, the query in its own; until projects declare one, the door
  that admits the code sets it. Each request admits its model, so the two agree: nothing in B1 forces a choice.
- When it does become a choice (not B1's): (a) when projects declare an edition (row 1.6), a project's declared edition
  wins over the door for its model's code, so legend-engine's door asking a lite project gets lite's meaning for the
  model's code (the design's table, section 8: "same answers through both doors"); (b) if typed bodies are ever kept on
  the held model across queries (a speed-up), the cache's key must carry the edition. Neither is built; no ruling is
  needed before B1.

## 3. The spike, measured

The fix, two commits on the branch:
- `8a37d6e8`: legend-engine's edition makes every `toOne` (but of an operand always empty, which keeps its own function)
  `toOneAsTheDatabase` (`EngineEditionRows`, `Fact.ALWAYS` for the `FIRST_OPERAND_ZERO_OR_ONE` it had). Outside a store
  query it is Pure's own `toOne` already (`OUTSIDE`); inside, the lowering writes no check for it (`Scalars.checked`).
- `1af868dc`: `resolver/SyntheticHeads.foldWrappedSpelling` rebuilt a wrapping call from its callee and lost what its
  code wrote; with the wider row that call is an edition's (`->filter(..)->toOne().firstName`) and the rebuild raised
  (`testSavedRootPropogatedCorrectlyThroughFilter`, both lanes). `TypedNativeCall.with` keeps it.

**The round on the spike branch (`1af868dc`: `main` and the fix), all green:**
`//spec:corpus_duckdb` and `//spec:corpus_h2` (both rosters EXACT: the fail rosters and the unordered registers, every
`update_rcorpus_*` diff test passing), `//core:core_tests` (all 22 targets), `//core:core_edge_tests`, `//core:guardrails`,
`//compatibility/test-runner:guardrails`, `//test-runner:guardrails`, and PCT channel B on DuckDB
(`//pct:pct_channel_b_{essential,grammar,relation,standard,unclassified}`): 42 tests, 42 pass.

**Every test whose answer moved:** one, on the way, and fixed. With `8a37d6e8` alone,
`meta::relational::tests::projection::filter::testSavedRootPropogatedCorrectlyThroughFilter` went from pass to fail on
both lanes (`IllegalStateException: a call of meta::legend::lite::toOneAsTheDatabase ... holds no record of what the
code wrote`); `1af868dc` restores it. With both commits, nothing moves.

**The five corpus tests 4efa1a94 moved.** 4efa1a94 alone on `main` moves none of them (measured: on `main` plus it, all
pass but `testQualifierFunctionConsistencyWithDataTypeProperty` on DuckDB, which fails on `main` too, roster EXACT). They
moved on the parked branch, where 4efa1a94 meets the branch's earlier commits (7869f69f: a navigated read keeps the
typer's `[0..1]`). So the measure that answers the question is the parked branch at 4efa1a94, with and without the fix:

| Test (DuckDB / H2) | `main` | parked at 4efa1a94's parent | parked at 4efa1a94 | parked at 4efa1a94 + the fix | spike + 4efa1a94 |
|---|---|---|---|---|---|
| `forcedselfjoin::isolationTest` | pass / pass | pass / pass | FAIL / FAIL | pass / pass | pass / pass |
| `businessdate::testConstraintUsageOfThisMilestoningContext2` | pass / pass | pass / pass | FAIL / FAIL | pass / pass | pass / pass |
| `...Context2WithNonTemporalStore` | pass / pass | pass / pass | FAIL / FAIL | pass / pass | pass / pass |
| `qualifier::testQualifierWithFilterWithDataTypeResult` | pass / pass | pass / pass | FAIL / FAIL | pass / pass | pass / pass |
| `qualifier::testQualifierFunctionConsistencyWithDataTypeProperty` | fail (rostered) / pass | fail / pass | fail / FAIL | fail / pass | fail / pass |

Each FAIL is `DataError: Cannot cast a collection of size 0 to multiplicity [1]`. **The fix restores every one of the
five to its main answer**, rosters EXACT (`claude/spike-theme-e-parked-f4703r`, `15128e10`).

**PR #154's whole branch with the fix.** At the parked head (`09d5ae1c`) plus the fix
(`claude/spike-theme-e-parkedhead-f4703r`, `14588205`), `//spec:corpus_duckdb` and `//spec:corpus_h2` both pass, all four
roster files EXACT on both lanes (the fail rosters and unordered registers, which the parked branch does not change from
`main`). So with the fix, PR #154 moves no corpus verdict: the record's "no corpus verdict moved" becomes true, measured on
the roster suites this time.

**Scratch branches:** `claude/spike-theme-e-f4703r` (`main` + the fix + 4efa1a94's `Coercions` change + this record),
`claude/spike-theme-e-parked-f4703r` (4efa1a94 + the fix), `claude/spike-theme-e-parkedhead-f4703r` (09d5ae1c + the fix).

**How it was measured** (per the fast loop): the probe `//core:core_edge_tests --test_filter=...ModelCodeEditionProbeTest`
(spike-only; v1 on `main`, v2 with 4efa1a94's arm applied); `bazel run //spec:corpus_one -- <lane> <fqn>` for the five, at
each commit above; two temporary prints (never committed) where the type-checker chooses a `toOne`'s edition function
and where the lowering writes the row lane's check, read at 4efa1a94 on the corpus tests; one full round for the spike.

## 4. B1's price

B1 is smaller than the roadmap's M-L, because S482 is an S.

**What goes:**
1. **S482, S (a day).** The two spike commits as they are (one edition row; one resolver rebuild that keeps its
   record; the other rebuild of a callee in the resolver, `Substitution.strictReadHoist`, rebuilds only `isEmpty`, which no
   edition swaps). Then:
   - a test at legend-engine's door pinning legend-engine's NULL for a `toOne()` of nothing in a qualified property, in a
     constraint under `validate`, and in the query, with the operand typed `[*]` and `[1]` (the shapes the corpus
     has), on H2 and DuckDB;
   - S482's row deleted (its premise was wrong);
   - PR #154 picked up again, with 4efa1a94 then moving nothing (measured on the five; the parked head's whole roster
     above).
2. **The ledger's 20 `PlanStyle` rows, S.** `PlanStyle` taken off the carriers: connection data, varying by door, never
   by edition. No product code moves.
3. **The one real read and row 1.2, M (about 13 files, 110 lines).**
   - `BodyPlanner -> Feature.answered` goes into the type-checker.
   - The feature flags are settled in G: the door parameter is deleted (every caller passes none), and the field is
     dropped from `PlanEnv`, `ProgramState` and `ExecutionContext`.
4. **Row 1.4 and the misses, S-M.**
   - `TypedQuery.unchecked()` deleted.
   - `SpecCompiler.unchecked`'s two users type in the query's own spec compiler.
   - The test plan's equality name is chosen in G.
5. **`OutsideAStoreQuery` and `OfTheDatabase`, M.**
   - The type-checker writes each swapped call's Pure twin, and its per-database twins, on the typed call.
   - The planner reads typed data, never the rows. Where code runs, and on which database, stay planner facts, as ruled.
6. **The guard, S.**
   - The ledger widened to count the calls into the edition package from after G, and `SpecCompiler`'s
     `equalityFunction`.
   - Then the zero rule of row 1.1's "done when": nothing after the type-checker imports the edition package.

**What stays, and why:** 14 of the 35 sites.
- The 10 places a door names its code's edition: the door's input seam, its one hook.
- The 4 places the edge supplies the edition rows: the edition seam's one hook.
- Both are rows of AGENTS.md's one-seam table. The roadmap's "every one of the 37 sites is gone or inside the
  type-checker's one reader" should read "every read after the type-checker gone; the doors and the rows provider stay
  as their seams".

**The size:** M, about 4 to 6 days. Items 1 and 2 are a day; 3 to 6 are the rest. The guard's numbers go down by:
- the ledger's 35 to 14, by 2 and 3;
- the 7 uncounted calls to 0, by 5.

**What the user must rule first: nothing forces a design choice.** To put to them, none blocking:
- (a) S482's corrected diagnosis, and that the fix moves legend-engine's door toward legend-engine (a `toOne()` inside a
  store query no longer checks a `[*]` or `[1]` operand the planner made `[0..1]`); no measured answer moved;
- (b) the restated done-when above (the 14 seam sites stay);
- (c) the 20 `PlanStyle` rows leaving the ledger as connection data, a guard file's change (a shrink, with its dated
  note);
- (d) for later, not B1: the held-model question becomes real when projects declare an edition (row 1.6), or if typed
  bodies are ever cached on a held model.
