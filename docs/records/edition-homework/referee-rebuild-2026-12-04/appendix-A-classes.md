<!-- Research appendix, written by a read-only research agent on 2026-12-04 for the referee rebuild's homework, at commit ceaeacbdc; its claims cite file:line and were spot-checked by the working session, not re-derived line by line. -->
# The SQL-text referee: classes, the door's record, special cases, verdict outputs

Worktree `/home/user/referee`, commit `ceaeacbdc` (branch `claude/spike-referee-f4703r`). Read-only; every claim cites
file:line. "Inferred" marks anything not read directly. Paths are abbreviated:

- `CH` = `compatibility/test-harness/src/main/java/com/legend/compat/`
- `CR` = `compatibility/test-runner/src/main/java/com/legend/compat/`
- `TR` = `test-runner/src/main/java/com/legend/`
- `SH` = `spec/src/test/java/com/legend/harness/`
- `RC` = `spec/src/test/java/com/legend/rcorpus/`

## 0. The flow in one paragraph

`Harness.CORPUS` marks every admitted corpus body with `SqlTextAtTheDoor.marked(UpstreamPrints.marked(q))`
(`CH/Harness.java:40-42`, called from `CH/HarnessDoor.java:365`). The door replaces each SQL-text assert it claims by a
`TypedJudgedAtEdge` node (core, `core/.../compiler/spec/typed/TypedJudgedAtEdge.java:31-33`) whose `judgment` is
`SqlTextAtTheDoor.Judged` (`CH/SqlTextAtTheDoor.java:114-125`). The test planner's `AssertVerdicts.planHost` sends the
node to `EdgeJudgedPlans.plan` (`TR/testplan/AssertVerdicts.java:739-741`), which plans the golden as a compared side and
our rows (plus an unpaged population) as carried sides, wrapping the record into `HostJudgment.EdgeJudged`
(`TR/testplan/EdgeJudgedPlans.java:34-63`; `TR/testexecutionplan/HostJudgment.java:298-317`). The plan round-trips through
JSON on every lane (`CH/EdgeCodec.java:59-85` writes, `:305-324` reads the record). At the verdict step
`HostJudgments` calls `BodyRun.judged` → `EdgeHearing.judged` (`TR/testexec/HostJudgments.java:310`,
`TR/testexec/BodyRun.java:75-77`, `TR/testexec/EdgeHearing.java:27`), implemented by `Appeals.judged`
(`CH/Appeals.java:49-56`) → `SqlTextAtTheDoor.judged` (`CH/SqlTextAtTheDoor.java:1061-1086`) → `failure`
(`:1089-1136`) → `SqlTextRuns.rowsAtTheDoor` (`CH/SqlTextRuns.java:27-65`) → the harness's
`ReplayReferee.verify`/`verifyPlan` (`SH/ReplayReferee.java:499-512`, `:588-601`), which replays the golden on a
legend-engine H2 (2.1.214, `MODE=LEGACY;DEFAULT_NULL_ORDERING=HIGH`, extension functions;
`compatibility/test-harness/src/test/java/com/legend/testbackend/EngineH2Referee.java:63-86`) seeded from the
`RawLedger.Recorder` that `CompatEdge` fills (`CH/CompatEdge.java:59-115`), and compares with `RefereeVerify`
(`SH/RefereeVerify.java:347-405`). The referee instance is made per test in the corpus observer
(`RC/MinimalCorpus.java:606-616`) and handed in through `AppealRun::with` (`CH/HarnessDoor.java:315-316`, `:364`).

## 1. Classes

### 1a. The eleven named classes

| Class | Lines | What it does | Called by | Calls in the core (and test runner) |
|---|---|---|---|---|
| `CH/SqlTextAtTheDoor.java` | 1154 | The door's one body rewrite: recognises `assertEquals` (2- and 3-arg/message), `assertSameSQL`, `assertEqualsH2Compatible` over legend-engine's SQL/plan text (`judgedOrNull`, `:492-525`) and replaces each by a `TypedJudgedAtEdge` carrying its `Judged` record (`node`, `:960-1000`); unrolls a `map` over such asserts (`:431-487`); drops lets the rewrite left unread (`:206-233`); counts every SQL-text assert it does NOT claim in `Census` family `sql-text-unclaimed` (`:150`, `:171`). Also holds the verdict half: `judged`/`failure`/`enumsHeld` (`:1061-1153`): checks the carried-side shape, declines a foreign dialect or underivable rows, fills `${...}` holes, hands off to `SqlTextRuns`. | `Harness.CORPUS` (`CH/Harness.java:42`); `Appeals.judged` (`CH/Appeals.java:52`); `EdgeCodec` (record); `MinimalCorpusTest:408-409` reads `UNCLAIMED_CENSUS` | `TypedQuery.body/withBody/specs/resolved/context`; `FreeVars.ofBodyReadingTrees`; `StatementEffects.containsEffect`; `SourceSubst.letName/freeVarsOfBody`; `Lets.bound/binding/bare`; `Calls.calleeOf/calleeIdOf`; `NativeFn.Handle.runsAFrame/isExecute`, `NativeFn.Verdict.of`; `AssertConditions.assertEqualsOf/distinctTrueWrapper/unrollElements/unrolledElement/valuesRead`; `AssertMessages.split`; `ExecuteChainAssembly.narrowSideStamps`; `UserCallInliner.inlineBody`; `ExecutionContext.reader/froms`; `edge.RuntimeContexts.boundContext`; `edge.SqlTextInputs.of`; `builtin.Comparisons.name`; `PlatformTypes.*`; `diagnostics.Census.incKeyed`; `edge.PureMessages.compile`; test runner: `testplan.RefereeCopy.DATABASE` (`:778`), `testexecutionplan.Failures.raised`, `Verdicts.ok` |
| `CH/SqlTextRuns.java` | 91 | The verdict's rows leg: builds `ReplayFacts` (gates + population), picks `verifyPlan` vs `verify`, derives the numbered in-list temp (`inListTemps`, `:81-90`), reports `refereed`/`declined` to the listener and words the failure per outcome (`:56-64`). | `SqlTextAtTheDoor.failure` (`CH/SqlTextAtTheDoor.java:1135`) and `.failure`'s declines via `declinedTo` (`:1095`, `:1105`) | none in core (types only: `ExecutionPlan.Target`, `TypedSide`, `AssertListener`) |
| `CH/SqlTextReads.java` | 144 | Typed-tree/model reads for the door: `unpagedRead` (the chain without its tail page, `:25-61`) and `enumsOf` (the enum types and per-mapping decode tables, `:67-143`). | `SqlTextAtTheDoor` (`:615`, `:628`, `:711`, `:804`, `:1020`, `:1040`) | `OrderView.ORDER_PRESERVING`; `ModelContext.findEnum/findClass`; `plan.EnumMappings.of`; test runner `testexecutionplan.EnumFacts` |
| `CH/SqlTextVerdicts.java` | 428 | Shape finders over the typed tree, by exact callee FQN through lets: text producers (`findProducer`, `:347-379`), plan producers (`findPlanProducer`, `:245-275`, refusing a side that executes a plan, `:222-251`), `sql`/`sqlRemoveFormatting` reads (`findSqlRead`, `:119-162`), helper look-through (`lookThrough`, `:205-219`), statement lets (`:61-77`), population shapes (`:87-112`), in-list seed (`:287-339`), plan text's single SQL node (`planReplaySql`, `:168-190`), `readsSqlText` (`:394-407`, the unclaimed census's predicate). | `SqlTextAtTheDoor` throughout; `SqlTextAtTheDoor.failure` (`:1131`) | `ResultEnvelopeSplice.SQL_FQN/SQL_REMOVE_FORMATTING_FQN`; `NativeFn.JavaRoutine` (`TO_NON_EXECUTABLE_SQL_STRING`, `ofDerived`); `NativeDispatch.RoutineCall.of`; `UserCallInliner`; `Lets.binding/bare`; `PlatformTypes.EXECUTION_PLAN/EXECUTION_PLAN_EXECUTE/ASSERT_SAME_SQL/ASSERT_EQUALS_DUAL_GOLDEN`; `Comparisons.name`; `Pure.IN__ANY_1__ANY_MANY`; `values.PureDateLiteral` |
| `CH/SqlReplayReferee.java` | 172 | The SPI the harness implements: `rows(sql)`, `verify(on, goldenSql, ours, mapping, class, facts, enums[, temps])`, `verifyPlan(...)` (default declines, `:138-146`); records `RefereeRows`, `ReplayFacts` (gates + population, `:79-99`), `TempTable` (`:113`), `RowVerdict{MATCH,DIVERGED,DECLINED,FAULT}` (`:148-171`). | `AppealRun`, `Appeals`, `SqlTextRuns`, `SqlTextAtTheDoor.judged` (types); implemented by `SH/ReplayReferee.java:29` (and a test stub, `BodyRouterParityTest.java:2571`) | none (types: `ExecutionPlan.Target`, `TypedSide`) |
| `CH/RawLedger.java` | 141 | The referee's seed ledger: `Raw(sql, query, FileRead)` (`:27-37`), `FileRead` (a file load's verified bytes + H2 `CSVREAD` statements + undo, `:46-83`), `Recorder` (append-only list, `seeds()` = non-query entries, `mark/truncateTo` for rollback, `:94-140`). | `CompatEdge` (writes), `HarnessDoor:254-287` (per-test factory), `RC/MinimalCorpus.java:543-616` (keeps the session's seed prefix), `SH/ReplayReferee.java:38,760,784,805` (reads `seeds()`) | none |
| `CH/RefereeLoad.java` | 34 | Plan extension: the referee's copy of one seed step's load (`LoadStep`s + content blobs), validated that every `Statements` step's blob is present (`:21-33`). | `CompatEdge.seed` (`CH/CompatEdge.java:54-56`), `CompatEdge.seedOf` (`:119-134`), `EdgeCodec:46-56,301-302` | `executionplan.ExecutionPlan.LoadStep` |
| `CH/Appeal.java` | 68 | Now only three records the door's `Judged` carries: `Enums(enums, decodes, properties)` (`:37-52`), `TempTable(name, kind, values)` (`:55-60`), `InListSeed(kind, values, zone)` (`:63-67`). | `SqlTextAtTheDoor.node` (`:990-995`), `SqlTextRuns`, `SqlTextVerdicts.populationShape` (`:103-105`), `SqlReplayReferee` (`verify` signature), `ReplayReferee.verifyArmed`, `AppealJson`/`EdgeCodec` | test runner `testexecutionplan.EnumFacts` (`Enums.of`, `:41-43`) |
| `CH/CompatEdge.java` | 157 | The test runner's `Edge` under compatibility rules: at planning returns `EffectTexts`/`RefereeLoad` extensions per effect/seed step (`:42-57`); at run records into the `Recorder` the statements each seed step actually ran (`seeded`, `:59-93`; a file load re-verified by digest, `:96-110`) and each effect's ledger texts (`effectRan`, `:112-116`). Imports `RawSqlBoundary` but does not use it (`:9`). | `HarnessDoor:362` builds it per test into `ExecuteOptions.recording`; test runner `TestDoor` (`TR/testplan/TestDoor.java:157-166`, planning) and `TestRunner` (`TR/testexec/TestRunner.java:418`, `:439`, run) through the `Edge` interface | `executionplan.DataRef`, `DataRef.Statements.decode`, `DataStores.read/sha256`, `ExecutionPlan.LoadStep` |
| `TR/testexec/EdgeHearing.java` | 71 | The run's ruled hook interface: `judged(EdgeJudged, sides)` (`:27`), `printed(...)` (`:58-59`, print rule), `caught(error)` (`:66`). | `BodyRun.judged` (`TR/testexec/BodyRun.java:75-77`) ← `HostJudgments` (`TR/testexec/HostJudgments.java:310`) | n/a (interface); implementations `CH/Appeals.java:25`, `CR/ProjectRun.java:45`, `TR/testexec/NoEdgeRun.java:45` |
| `TR/testplan/EdgeJudgedPlans.java` | 86 | Plans the generic node: each compared side as an `Ask` (`:39-42`); each carried side once after the body lets + `carriedLets`, under the node's context (`:43-58`); a carried side whose PLANNING throws a listed failure kind is recorded as `CarriedRead(null, failure)` (`:49-54`, `listedFailure` `:67-73`) -- that is the "rows-underivable" source; wraps in `HostJudgment.EdgeJudged(record, reads, env.target())` (`:59`). | `AssertVerdicts.planHost` (`TR/testplan/AssertVerdicts.java:739-741`) | `JudgePlans.edgeRecord/plannedSide`; `HostSides.Ask/Check`; `HostJudge.messaged`; `Failures.of`, `Failure.Kind.named`; `BodyDriver.ExecEnv.withFrame/withPlan/withTableReplace` |

### 1b. Other classes that exist only (or mostly) for the referee

| Class | Lines | What it does | Called by |
|---|---|---|---|
| `CH/SqlTextReferee.java` | 236 | Golden-text shapes and the door's mints: `stripChainedPlanWarning` (`:186-192`), `isPopulationGolden` (`select distinct`, `:196-199`), `refereeBindings` (fixed parameter values, `:83-162`), `sqlStripRead` (`:40-55`), `fromWrapped` (wrap our read in `from(mapping, frame context)`, `:218-224`), `text`, `scalarString`, `fail` (throws `AssertFailed`, `:177-179`). Dead (no caller found): `firstStatementRead` (`:28-32`), `activitiesRead` (`:164-167`), the 2-arg `fromWrapped` (`:210-214`) -- inferred from grep over compatibility/, spec/, test-runner/, core/. | `SqlTextAtTheDoor`, `SqlTextVerdicts` |
| `CH/Appeals.java` | 72 | The `EdgeHearing` implementation for the corpus: `judged` dispatches a `Judged` to `SqlTextAtTheDoor.judged`, anything else is an `IllegalStateException` (`:49-56`). | `AppealRun.open` |
| `CH/AppealRun.java` | 36 | `EdgeRun` factory: `with(referee)` (`:26-28`); `open` requires a host-judge-only plan and returns `new Appeals(callers, referee)` (`:31-35`). | `HarnessDoor:364` (`AppealRun::with`), tests pass `with(null)` |
| `CH/AppealJson.java` | 125 | JSON for `Appeal`'s records inside the `Judged` record. | `EdgeCodec:69,80,312-313,320-321` |
| `CH/EdgeCodec.java` | 373 | The plan's extension codec: `EffectTexts`, `RefereeLoad`, `SqlTextAtTheDoor.Judged` (tag `doorSqlText`, `:59-85`, `:305-324`), `PrintedSides.Print`. Every corpus body runs its plan read back from JSON (inferred from `spec/BUILD.bazel:208-209`'s comment). | test plan JSON |
| `CH/EffectTexts.java` | 28 | Plan extension: an effect step's ledger texts. | `CompatEdge.effect/effectRan`, `EdgeCodec` |
| `CR/ReplayGates.java` | 143 | The comparison gates read off the typed chain: `extentSubset` (`:32-62`), `ordered` (`OrderView.of == SORTED`, `:22-27`), tail-most `sortKeys` (`:77-142`). NOT referee-only: `sortKeysUncut` (`:69-71`) serves the print rule's ties (`UpstreamPrints`). | `SqlTextAtTheDoor` (`:615`, `:627`, `:711`, `:803`, `:1018`) |
| `TR/testplan/RefereeCopy.java` | 85 | `DATABASE = H2` (`:27`); builds a seed's referee copy (author SQL as written, rows/DDL in the referee's dialect), one step per plan step (`:34-64`). | `TR/testplan/TestKinds.java:432`, `TR/testplan/EffectPlanner.java:62`, `SqlTextAtTheDoor:778` |
| `TR/testplan/EffectPlanner.java` (part) | 313 | Each effect statement carries `recorded` (the referee's spelling of DDL; `:53-63`). | the test planner |
| `TR/testexecutionplan/HostJudgment.java` (`EdgeJudged`, `CarriedRead`) | `:298-317` | The plan's form of the node. | `EdgeJudgedPlans`, `HostJudgments`, `SqlTextAtTheDoor.judged` |
| `core/src/main/java/com/legend/edge/SqlTextInputs.java` | 70 | One read of `toSQLString`'s overloads: query, mapping, dialect, runtime, receiver form (`:37-69`). | `SqlTextAtTheDoor.producerOver` (`:753`) |
| `SH/ReplayReferee.java` | 833 | The SPI's implementation and the referee's session machinery: one static per-session H2 mirror with an incremental seed cursor and poison (`:56-89`, `:184-237`), the fresh-replay fallback (`:199-220`), seed replay incl. file loads (`:248-291`), the attempt protocol (`beginAttempt/commitAttempt/rollbackAttempt`, `:104-152`), `verify1` (in-list/population temps, `:514-560`), `verifyPlan0` (plan replay with allocation tables, `:603-655`), `tempSeeds` + zone shift (`:660-715`), `verifyArmed` (enum decode wiring, `:717-774`), system-database refusal (`:796-801`); counters `OUTCOMES` (`:31-32`) and `EMPTY_MATCHES` (`:452-460`). Dead: `tdgChainedReplay`/`goldenWithTemps` (`:382-443`) and `ATTEMPT_GOLDENS` (`:119-120`) -- no caller (grep, inferred). | `RC/MinimalCorpus.java:572,579,592,612,623,635,647,686`; `SqlTextRuns` through the SPI |
| `SH/RefereeVerify.java` | 1417 | Comparison policy: `compareFrame` (`:347-405`), tabular `goldenRowsCompare` (`:707-844`), graph `goldenGraphCompare` (`:450-702`), ordered/tie verdict (`:1032-1056`), page membership (`:1115-1132`), 2-ULP pairing (`:880-968`), cell canon `norm` (`:1333-1416`); decline/fault funnels and the censuses `VERDICT_ROSTER`, `UNVERIFIABLE_CENSUS`, `ORD_CENSUS`, `LENIENCY_CENSUS` (`:88-202`). Dead (no caller found): `carrierList` (`:113-141`), `coerceTemporal` (`:237-263`), `decodeOf` (`:1176-1216`), and `multisetCompare/transcriptRows/rawRows` only from the dead `tdgChainedReplay`. | `ReplayReferee` |
| `SH/PlanReplay.java` | 406 | Replays a multi-node golden PLAN text: parses Allocation/Constant/Relational nodes (`:42-46`, `:53-128`), fills `${...}` holes from bindings, bound rows, relations, `?replace`, and legend-engine's freemarker helpers `collectionSize`, `renderCollection`, `varPlaceHolderToString`, `optionalVarPlaceHolderOperationSelector`, `GMTtoTZ` (`:320-405`). | `ReplayReferee.verifyPlan0` (`SH/ReplayReferee.java:617`) |
| `compatibility/test-harness/src/test/java/com/legend/testbackend/RefereeBackend.java` / `EngineH2Referee.java` | 31 / 174 | The referee database: legend-engine's H2 jar in its own class loader; each session `MODE=LEGACY;DEFAULT_NULL_ORDERING=HIGH` + `H2ExtensionFunctions.aliases()` (`EngineH2Referee.java:63-86`). | `ReplayReferee.onReferee` (`SH/ReplayReferee.java:200`), `RC/MinimalCorpus.java:570` |
| `RC/MinimalCorpus.java` `CorpusObserver` | `:538-673` | Per test: sets `RefereeVerify.CURRENT_TEST` (`:554`); opens the mirror per package session (`:563-574`); makes the `Recorder` (session seed prefix when shared) and a new `ReplayReferee` (`:606-616`); brackets effectful bodies (`:620-651`); keeps the seed ledger (`:654-664`); records each `declined` into `textDecided` (`:668-672`). `run` reports empty-match-only tests (`:686-699`) and the DIFFERENTIAL strength (`:722`). | the corpus test |

## 2. The door's record: `SqlTextAtTheDoor.Judged` (`CH/SqlTextAtTheDoor.java:114-125`)

Built in exactly one place, `node(...)` (`:969-1000`, constructor call `:990-995`). Every route ends there:
`routed` let route (`:608-618`), population-let route (`:622-631`), main exec read (`:632-634`); `planText` (`:713-715`);
`producerOver` (`:805-806`); `sameSql`'s Result route (`:854-857`). (`dualGolden` goes through `routed` with
`stripFirst=true` (`:886`) or through `producerOver` (`:878-880`).) Note the javadoc (`:101-113`) omits three fields
(`extentSubset`, `ordered`, `sortKeys`).

| # | Field | Type | Holds | Read at | Determined by |
|---|---|---|---|---|---|
| 1 | `name` | `String` | The assert's short name for the failure's words: `"assertEquals"`, `"assertSameSQL"` or `"assertEqualsH2Compatible"`. (The node's own `name` is the callee's full name, `listenerOf`, `:724-727`.) | `judged` error texts (`:1064`, `:1073`, `:1079`); `failure` (`:1095-1106`); `SqlTextRuns.rowsAtTheDoor:32,54,58-62` (listener `refereed`/`declined`, failure text); `enumsHeld:1148` | The entry the door took: `judgedOrNull:499-502` (assertEquals), `sameSql:840`/`:854` (assertSameSQL), `dualGolden:886` (assertEqualsH2Compatible over an exec read) or `:879` ("assertEquals" over a producer) |
| 2 | `golden` | `@Nullable String` | The golden text when the program writes it as a String literal or a let of one (`literal`, `:900-904`), chained-plan warning stripped when `strip` (`:975`); null = read from the compared side at the verdict. | `judged:1077-1080` (must equal the side read); `EdgeCodec` | The golden argument: the side of `assertEquals` that is not our text (`execRead:563-564`, `planText:661-662`, `producerOver:752-753`); `assertSameSQL` arg 0 (`:837`); dual golden arg 1, the upgraded golden (`:869`) |
| 3 | `strip` | `boolean` | Whether legend-engine's `\nWarning: Results only shown for first relational query.` tail (`CH/SqlTextReferee.java:186-192`) is cut from the golden. | `node:975`; `judged:1081` | `true` for exec reads (`routed`, all three `node` calls) and producers (`:805`); `false` for plan texts (`:713`) and `assertSameSQL(golden, $result)` (`:855`) |
| 4 | `population` | `boolean` | Whether the carried sides are `[ourRows, unpagedPopulation]` (2) rather than `[ourRows]` (1). | `judged:1062` (expected carried count); `failure:1110-1118` → `SqlTextRuns:38-40` `facts.withPopulation` → `RefereeVerify` page membership (`:353-360`, `:640-651`, `:808-818`) | `node:979-984`: true iff no `contract` and `Frame.populationRead() != null`, i.e. `SqlTextReads.unpagedRead` found a `limit/take/drop/slice` at the chain's tail through order-preserving wrappers (`CH/SqlTextReads.java:25-61`) |
| 5 | `mappingFqn` | `@Nullable String` | The mapping our rows are read under. | `SqlTextRuns:45-48` → `ReplayReferee.verifyArmed:739,749` (enum decode only where a mapping exists); door's `enumsOf` (`:990-994`) | `execute(...)` arg 1 (`frame:1008`), `executionPlan(...)` arg 1 (`planText:692-693`), `toSQLString`'s mapping (`producerOver:753-756`, `SqlTextInputs`) |
| 6 | `classFqn` | `@Nullable String` | Root class when the query returns instances (graph frame), else null. | `verifyArmed:749` (per-property enum decode for graphs) | `SqlTextVerdicts.rootClassFqn` (`:383-389`) of the frame lambda (`frame:1009-1011`, `planText:710`, `producerOver:798`); a statement let's class in the let route (`:614-615`) or `let0` route (`:793-794`) |
| 7 | `extentSubset` | `boolean` | Chain is a class extent through subset-preserving ops. | `SqlTextRuns:36` → `RefereeVerify.goldenGraphCompare:627-639` (golden fan-out collapse) | `ReplayGates.extentSubset` (`CR/ReplayGates.java:32-62`) |
| 8 | `ordered` | `boolean` | Chain ends in a sort (order is contract). | `RefereeVerify:576,657,669,733,819,823` | `OrderView.of(chain) == SORTED` (`CR/ReplayGates.java:22-27`) |
| 9 | `sortKeys` | `@Nullable List<String>` | Tail-most sort's key names (null = underivable). | `RefereeVerify.sortKeyIndexes:980-1002` | `ReplayGates.sortKeys` (`CR/ReplayGates.java:77-142`) |
| 10 | `seed` | `@Nullable Appeal.InListSeed` | The query's ONE inline `in([...])` literal list: kind (`date`/`datetime`/`string`/`integer`), values (date-times as UTC ISO), the connection zone for date-times. | `SqlTextRuns:43,49` → `inListTemps` (`:81-90`) → `ReplayReferee.tempSeeds` (`:660-699`) | `SqlTextVerdicts.inListSeed(fm.query(), seedLets, fm.context().timeZone())` (`node:987-989`; `SqlTextVerdicts.java:287-339`): exactly one `in(_, [literal collection])` in the frame query + lets, one literal kind |
| 11 | `enums` | `Appeal.Enums` | Enum types our columns may hold, each one's source→name decode under the mapping (identity where no enumeration mapping), and the root class's enum properties. | `enumsHeld:1141-1153`; `ReplayReferee.verifyArmed:725-757`; `RefereeVerify.enumPrecheck:274-282`, graph `keyDecode:472-484` | `enumsOf` (`:1028-1041`) → `SqlTextReads.enumsOf` (`CH/SqlTextReads.java:67-143`): every `EnumType` among the frame query's node types + class properties (with supers) |
| 12 | `spellings` | `@Nullable Map<String,String>` | Plan text only: each lambda parameter's SQL literal text for the golden's `${name}` hole. | `failure:1126-1133` | `SqlTextReferee.refereeBindings` (`CH/SqlTextReferee.java:83-162`), fixed values: String `A`, Integer `22`, Float/Number `1.0`, Boolean `true`, Date/StrictDate `2015-10-16`, DateTime `2015-10-16 00:00:00`; String/Integer collections `A,B` / `22,23` (no spelling) |
| 13 | `planBindings` | `@Nullable Map<String,List<String>>` | Plan text only: parameter → raw spellings (a scalar a singleton; a collection two elements). | `SqlTextRuns:45` → `ReplayReferee.verifyPlan` → `PlanReplay.finalSql(goldenPlan, params, ...)` (`SH/PlanReplay.java:53-63`) | same as 12 (`PlanBindings.lists`) |
| 14 | `contract` | `@Nullable String` | A dialect the referee cannot replay (no rows carried). | `judged:1062`; `failure:1092-1098`; `node:978-984` (no carried sides), `:999` (no carried lets) | `producerOver:766-778`: the `toSQLString` dialect enum literal, or the runtime's `databaseType` (`"unresolved"` when none, `:774`); null iff it equals `RefereeCopy.DATABASE` = `H2` |
| 15 | `temps` | `List<Appeal.TempTable>` | Named `tempTableForIn_<let>` population temps (`kind` `population:integer` / `population:string`, no values). | `SqlTextRuns:41-42,49` → `ReplayReferee.verify1:528-551` | `routed:621,634` → `SqlTextVerdicts.populationShape` (`:87-112`): golden reads `tempTableForIn_<name>` where `<name>` is a to-many leading let |

The node itself (`node:996-999`): `compared = [golden literal or the golden side]`; `carried = [rowsRead, populationRead?]`
(none for a contract); `carriedLets` = the plan lambda's or producer lambda's leading lets (+ referee bindings for plan
texts, `:697-708`); `context` = the runtime frame for the runtime `toSQLString` overload only (`:806`); `message` set only
by `messaged` (`:528-536`).

## 3. Every special case of the replay/judgment, and where to count it

Counter recipe for all rows: `com.legend.diagnostics.Census.incKeyed("referee-spike", "<key>")` works from both the door
(compat main code already calls it, `CH/SqlTextAtTheDoor.java:150`) and the spec harness; print beside
`RC/MinimalCorpusTest.java:408-409` as `"[corpus2] referee-spike " + Census.family("referee-spike")`. For per-test keys
append `com.legend.base.Attribution.now()` (set per test at `RC/MinimalCorpus.java:557`; `base/.../Attribution.java:29`)
or, in spec code, `RefereeVerify.CURRENT_TEST.get()`. Note: the door-side counts are per assert claimed at admission;
referee counts are per verify call (a test can verify several asserts). A new `Census.incKeyed` call site in the door may
trip guards that pin the core contract (`CoreContractLedgerTest`, `SystemArchitectureTest:2117`) -- harmless for a
corpus run, not for `//compatibility/test-runner:guardrails` (inferred).

### 3a. At the door (claim time, changes what is replayed or compared)

| Special case | Where | What it does | Reason string | Counter goes in |
|---|---|---|---|---|
| Chained-plan warning stripped | `CH/SqlTextAtTheDoor.java:975`, `:1081`; `CH/SqlTextReferee.java:186-192` | Cuts legend-engine's `\nWarning: Results only shown for first relational query.` | -- | `node`, after `:975`: `if (g != null && !g.equals(golden))` |
| Statement-index route (`sql($r, k)`) | `routed:589-618`; `SqlTextVerdicts.readIndex:50-55`, `statementLets:61-77` | golden k < #statement-lets replays let k's rows; k == #lets the main statement; else unclaimed | (unclaimed, `noShape`) | `routed`, inside `if (let != null)` at `:608` |
| Population golden (`select distinct ...` at k=0) | `routed:602`, `:619-631`; `SqlTextVerdicts.populationShape:87-112`; `SqlTextReferee.isPopulationGolden:196-199` | our rows = the to-many let's rows | -- | `routed`, inside `if (pop != null && pop.rowsRead() != null)` at `:622` |
| Named population temp `tempTableForIn_<let>` | `routed:599-601`, `:620-634`; `SqlTextVerdicts:79-80,99-106` | main statement + a temp filled at replay from the last `select distinct` golden | -- | `routed:632`: when `pop != null && !pop.temps().isEmpty()` |
| Golden chooses route but is not a literal | `routed:591-596` | unclaimed | `a golden that chooses the route, which the door does not read` | already counted (`sql-text-unclaimed`) |
| In-list seed (numbered temp source) | `node:987-989`; `SqlTextVerdicts.inListSeed:287-339` | records the one `in([...])` literal list + zone | -- | `node`, after `:989`: `seed != null` (+ `seed.zone() != null`) |
| Rows read under the mapping and frame context | `SqlTextReferee.fromWrapped:218-224`, used `:612,:626,:709,:802,:1020-1021` | wraps our query in `from(mapping, frame context)` (time zone, post-processors) | -- | `node` (always) -- count `fm.context().timeZone() != null` there for the zone case |
| `toNonExecutableSQLString` post-processor | `producerOver:781-782`; `nonExecutable:821-829` | our rows under `nonExecutable` (none) | -- | `producerOver:782` when the ternary picks `nonExecutable` |
| Foreign dialect (contract) | `producerOver:766-778`; `node:978-984` | no rows carried; fails at verdict | (verdict: `foreign-dialect:<X>`) | `producerOver:778` when `contract != null` (key the dialect) |
| `let0` route of a producer lambda | `producerOver:788-796` | our rows = the first statement let's rows | -- | `producerOver`, inside `if (!stmtLets.isEmpty())` at `:788` |
| Referee parameter bindings (plan text) | `planText:688-708`; `SqlTextReferee.refereeBindings:83-162` | binds every lambda parameter to fixed values A/22/1.0/true/2015-10-16/... on our side and in the golden's holes | unclaimed: `a plan whose parameters the referee cannot bind` (`:690`) | `planText`, after `:688` when `bindings != null && !lam.parameters().isEmpty()`; collection case: `bindings.lists()` entries of size 2 |
| Helper look-through (plan producer behind a helper) | `planText:648-684`; `SqlTextVerdicts.lookThrough:205-219` | inlines the helper to find `executionPlan(...)` | unclaimed: `a helper the inliner refuses (<Ex>)` | `planText:678-684` (`producer == null` branch, `through != null`) |
| Frame read through a helper | `frameOf:910-937`, `helperFrame:939-957` | inlines a helper to find the `execute(...)` | unclaimed: `a helper the inliner refuses (<Ex>)` | `frameOf`, inside `if (rhs instanceof TypedUserCall helper)` |
| Paged chain population | `SqlTextReads.unpagedRead:25-61`; `node:981-984` | carries our unpaged rows for page membership | -- | `node:983` (`population = true`) |
| Map over asserts unrolled | `marked:139-143`; `unrolledOrNull:431-487` | one node per literal element | unclaimed: `an unrolled element with a let of its own` (`:474`) + noShape | `marked:141-143` add `unrolled.size()` |
| Unclaimed dual golden rewritten to `assertEquals(upgraded, actual)` | `marked:154-162` | the function's own meaning on our H2 | counted as unclaimed (`:166-172`) | `marked`, inside the `if` at `:154` |
| Unread lets dropped | `withoutUnreadLets:206-233` | removes lets only the replaced asserts read | -- | `withoutUnreadLets:227` (`kept.remove(i)`) |
| All unclaimed reasons | `marked:146-151`, `:164-172`; reasons at `:447,:453,:474,:483,:555,:561,:585,:595,:657-658,:676,:686,:690,:873,:884,:948`, `SqlTextVerdicts:213` | the assert stays the program's own comparison | `both sides read an execute's SQL`, `a side that is no text`, `an execute's SQL whose frame the door does not find`, `a golden that chooses the route, which the door does not read`, `both sides read a plan's text`, `a plan's text against a side that is no text`, `a plan of no written lambda`, `a plan whose parameters the referee cannot bind`, `a dual golden against a side that is no text`, `a dual golden over a text the door reads no rows of`, `a helper the inliner refuses (<Ex>)`, `an unrolled element with a let of its own`, `no shape the door claims: <callee>` | ALREADY counted: `Census` family `sql-text-unclaimed`, printed `RC/MinimalCorpusTest.java:408-409` |

### 3b. At the verdict, before the referee (`SqlTextAtTheDoor.judged/failure`, `SqlTextRuns`)

| Special case | Where | What it does | Reason string | Counter goes in |
|---|---|---|---|---|
| Foreign dialect decline | `CH/SqlTextAtTheDoor.java:1092-1098` | fails the assert, listener `declined` | `foreign-dialect:<dialect>`; failure `... (sql-text, <d> — no reference database replays this dialect, and no text of ours is written)` | ALREADY: `textDecided` (`RC/MinimalCorpus.java:671`), printed `text-decided` (`MinimalCorpusTest:630-632`) |
| Rows underivable | `:1100-1107` (source: `EdgeJudgedPlans.java:49-54`) | our rows' planning raised a listed failure; fails | `rows-underivable`; failure `... (sql-text, rows underivable — <Ex>: <msg>)` | ALREADY in `textDecided`; key by exception class at `:1103` for detail |
| Enum column not in the door's set | `enumsHeld:1141-1153` | `IllegalStateException` (test error) | `... which the door's enumerations do not hold ...` | `enumsHeld:1147` |
| `${...}` holes filled from bindings | `:1126-1133` | replaces `${name}` with spellings (TreeMap order) | -- | `:1126` (`d.spellings() != null`) |
| Plan text → single SQL node | `:1131`; `SqlTextVerdicts.planReplaySql:168-190` | a formatted plan with ONE `sql = ... connection =` node replays that SQL | -- | `:1131-1132`: `replaySql != null && !filled.strip().toLowerCase().startsWith("select")` |
| Plan text → full plan replay | `:1131-1132`; `SqlTextRuns:44-46` | holes left or several nodes → `verifyPlan` | -- | `SqlTextRuns:44` (`goldenPlan != null`) |
| Numbered in-list temp `tempTableForIn_N` | `SqlTextRuns.inListTemps:81-90` | seeds the one numbered temp from the query's in-list literal (only if `temps` is empty and exactly one numbered name in the golden) | -- (a missing temp later fails as `golden execution: ...`) | `SqlTextRuns.inListTemps:87` when it returns non-empty; also count `seed != null` but `names.size() != 1` |
| No referee | `SqlTextRuns:33-35` | `IllegalStateException` | `... an assert decided with no replay referee` | `:34` |
| Outcome mapping | `SqlTextRuns:56-64` | MATCH → pass; DIVERGED / FAULT / DECLINED → `AssertFailed` (`SqlTextReferee.fail:177-179`) | `oracle-declined` (listener); failures `(sql-text ROW verdict — golden rows vs ours diverged): ...`, `(sql-text: referee FAULT — ...)`, `(sql-text, oracle declined: <detail>)` | ALREADY per call in `ReplayReferee.OUTCOMES` (`verify8 <OUTCOME>`, `verifyPlan <OUTCOME>`); per test: `SqlTextRuns:56` keyed `rv.outcome()` |

### 3c. In the referee (`SH/ReplayReferee.java`, `SH/PlanReplay.java`)

| Special case | Where | What it does | Decline/fault string | Counter goes in |
|---|---|---|---|---|
| Seeds: incremental mirror vs fresh replay | `ReplayReferee.onReferee:184-221`, `applyPendingSeeds:225-237` | mirror per package session; fresh H2 when mirror absent/suspended | `seed replay: ...` (FAULT, poisons), `h2 connection: ...`, `golden replay: ...` | `onReferee:199` (fresh path taken) |
| Mirror poison | `:188-190`, `:231-233` | every later verify in the session FAULTs | `seed replay: <msg>` (fault=true) | `:189` |
| File load seeds | `replay:248-291` | writes the verified bytes to a temp file, runs `CSVREAD` statements with `?` = path | (fault via seed replay) | `replay:260` |
| Population temp from the last `select distinct` golden | `verify1:528-551`; `ATTEMPT_SQL_GOLDENS:581-582` (cleared only in `beginAttempt:107-108`, i.e. effectful bodies -- so it can read a previous test's golden: inferred) | creates `tempTableForIn_<let>` and inserts the population golden's rows | `population temp <name>: no population golden asserted before this statement` | `verify1:529` (inside `if kind startsWith population`) |
| Temp tables from literals, date-time shifted to the connection zone | `tempSeeds:660-699`, `inZone:709-715`, `ISO_TIMESTAMP:703-704` | `CREATE LOCAL TEMPORARY TABLE ... (ColumnForStoringInCollection <type>)` + inserts; UTC ISO shifted to zone | -- | `tempSeeds:683-684` when `inZone` is applied |
| Extra seeds outside the mirror cursor | `verify:313-329` | temp statements never advance the cursor | `seed replay: ...` | `verify:321` |
| System-database side refused | `refusedOnTheSystemDatabase:796-801` | declines | `referee: the side's session is the product's own (the system database's route): no connection to send on` | `:797` |
| Enum decode tables | `verifyArmed:725-757` | per column decode when the column's type is in `enums.enums()` and a mapping exists | -- | `verifyArmed:742` (`enumDecode.put`) |
| Plan replay: unformatted plan | `PlanReplay.finalSql:56-62` | declines | `plan-text unformatted (planToStringWithoutFormatting) — its SQL is not a statement` | `:59` |
| Plan replay: Constant allocations | `:84-94` | binds `values=[...]` | -- | `:92` |
| Plan replay: Relational allocations | `:98-117`; table materialized for multi-column (`ReplayReferee.verifyPlan0:617-640`) | runs the node's SQL on the referee, binds first column / row / relation | `plan-text: allocation table '<n>': ...` | `PlanReplay:99`; `:113-116` for materialized |
| Plan replay: holes | `fill:151-184`, `evaluate:188-233` | `name`, `name.col`, `name![]`, relation names | `plan-text: unterminated hole`, `plan-text: hole ${...} reads no bound row column`, `plan-text: unbound hole ${...}` | `evaluate:188` (by form) |
| Plan replay: `?replace` | `evaluate:190-205` | freemarker builtin | `plan-text: template builtin not modeled: ...` | `:191` |
| Plan replay: template functions | `call:320-380` | `collectionSize`, `renderCollection`, `varPlaceHolderToString`, `optionalVarPlaceHolderOperationSelector`, `GMTtoTZ` (time zone, `:364-377`, `gmtToZone:391-405`) | `plan-text: template operation <fn> not modeled`, `plan-text: unbound template argument <id>`, `plan-text: unbalanced template call`, `plan-text: no Relational sql node to replay` | `call:321` keyed `fn` |
| Decline vs fault funnel | `outcome:567-576`; `verifyArmed:766-773` | `Unverifiable.fault` → FAULT, else DECLINED; prints and buckets | prefix `verdict-arm: ` / `verdict-arm-plan: ` | ALREADY: `UNVERIFIABLE_CENSUS` buckets |

### 3d. In the comparison (`SH/RefereeVerify.java`)

| Special case | Where | What it does | Decline string / census tag | Counter goes in |
|---|---|---|---|---|
| Paginated golden without a typed page | `compareFrame:361-369`, `PAGINATED:408-410` | declines | `paginated golden without a typed tail page: page contents depend on the arrival/tie order` | ALREADY a decline bucket |
| Page membership | `compareFrame:353-360`; tabular `:808-818`; graph `:640-651`; `pageMembership:1115-1132` | golden page size == ours and every golden row in our unpaged population (multiset, 2-ULP) | roster `page-membership` | ALREADY `VERDICT_ROSTER` |
| Two-instant golden (`datediff` to `now()` in the select list) | `compareFrame:380-401`; `instantInSelectList:302-342` | declines | `datediff-to-now golden: referee replay and our execution are two instants — row verdict non-reproducible` | ALREADY a decline bucket |
| Golden execution error | `Unverifiable.goldenExecution:68-72` (`:700`, `:765`) | DECLINE; FAULT if it mentions `LEGEND_H2_EXTENSION_` | `golden execution: <msg>` | ALREADY a bucket (`bucketOf:207-223`) |
| Enum decode precheck | `enumPrecheck:274-282`; graph `:474-484` | an enum column with no table declines | `enum-decoded column (post-transform rows)` | ALREADY a bucket |
| Enum value decode applied | tabular `:752-754`; graph `:589-591` | raw source code → enum name on the golden side | -- | `:753` when `dec != null && dec.containsKey(cell)` |
| Value-frame single-column all-NULL golden row dropped | `goldenRowsCompare:725-726`, `:756-758` | skips the engine's raw NULL row under `[*]` | -- | `:757` |
| Column arity mismatch | `:767-785` | declines (positional compare needs equal arity) | `column arity differs: golden N vs frame M`; `population statement of a chained plan — no counterpart statement in our one-statement plan` | ALREADY buckets |
| Tabular columns matched by POSITION (names ignored) | `:742-755`, `:786-797` | cells compared positionally | -- | (structural; no counter needed) |
| Graph: bookkeeping aliases dropped | `bookkeepingAlias:426-434`, `:503-506` | `pk_N`, `u_type`, `from_z/thru_z/in_z/out_z`, `k_businessDate`, `k_processingDate` excluded | -- | `:504` |
| Graph: milestoning context keys removed | `:550-555` | drops `businessDate/processingDate` frame keys the golden doesn't select | -- | `:553` |
| Graph: frame keys must be golden aliases | `:565-568` | declines | `graph keys mismatch golden aliases: golden [...] vs frame [...]` | ALREADY bucket |
| Graph: golden-only stitch keys dropped | `:569-571` | extra golden columns ignored | roster `golden-stitch-keys-dropped` | ALREADY `VERDICT_ROSTER` |
| Graph: empty frame, all-NULL data rows ignored | `:526-541` | counts only golden rows with a non-NULL data cell | -- | `:533` |
| Graph: extent-subset fan-out collapse | `:625-639`, used `:662-665`, `:676-678`, `:691-695` | collapses golden rows identical in every column incl. pk | roster `golden-fanout-collapsed` | ALREADY `VERDICT_ROSTER` |
| Graph: nesting / not an array / duplicate alias / population not a graph | `:1062-1076`, `:517-519`, `:461-463` | declines | `graph nesting in result frame`, `graph frame is not a json array`, `duplicate data alias in golden select`, `paginated graph golden: population is not a graph frame` | ALREADY buckets |
| Graph: temporal decode by golden JDBC type | `:509-514`, `graphCells:1093-1104` | ISO text → `LocalDateTime/LocalDate` | -- | `graphCells:1098` |
| Ordered with keys: in order, ties grouped | `orderedVerdict:1032-1056`; `:657-668`, `:819-822` | key sequences equal positionally; multiset within tie runs | -- | `:819` / `:657` |
| Sort keys by name, exact then case-insensitive | `sortKeyIndexes:980-1002` | -- | -- | `:990-991` (case-insensitive fallback hit) |
| Ordered, keys unmappable, sequences equal | `:823-830`, `:669-680` | pass | ord `ordered-in-sequence` | ALREADY `ORD_CENSUS` |
| Ordered, keys unmappable, differ → multiset | `ordFallback:1014-1016` | multiset compare | ord `ordered-keys-unmappable` | ALREADY `ORD_CENSUS` |
| Unordered → multiset | `:832-837`, `:682-684` | sorted lexicographically by cell | ord `unordered-chain` | ALREADY `ORD_CENSUS` |
| Float tolerance (2 ULP), pairwise over leftover rows | `residuePaired:880-882`, `unpaired:889-932`, `cellEquals2Ulp:955-968` (rule `CompiledPureHostForms.withinUlps`) | only where a cell has a `.`; integral spellings exact | leniency `float-2ulp` | ALREADY `LENIENCY_CENSUS` |
| Cell canon | `norm:1333-1416` | NULL → `<null>`; numbers via `BigDecimal.stripTrailingZeros().toPlainString()` (integral exact); `PureDateLiteral` ≥ hour → instant floor; `Timestamp`/`LocalDateTime` → `yyyy-MM-dd HH:mm:ss[.frac]`; trailing fractional zeros trimmed | -- | (per cell; count only if needed) |
| Microsecond floor | `norm:1395-1398` | drops nanosecond digits 7-9 | leniency `micro-floor` | ALREADY `LENIENCY_CENSUS` |
| NULL / `TDSNull` | `norm:1334-1336` | NULL is `<null>`; no `TDSNull` special case exists in the referee (grep found none) | -- | -- |
| Empty-against-empty match | `ReplayReferee.countEmptyMatch:454-460` | counted weak witness | -- | ALREADY `EMPTY_MATCHES` |

## 4. Where categories are decided and where a run records them

Decided:
- **Unclaimed** (door leaves the assert as the program's own comparison): `CH/SqlTextAtTheDoor.java:146-151`, `:164-172`.
- **Declined before the referee**: `foreign-dialect:<d>` (`:1092-1098`) and `rows-underivable` (`:1100-1107`) -- both now FAIL the
  assert (`judged:1084-1085`).
- **Referee outcome** MATCH/DIVERGED/DECLINED/FAULT: produced in `SH/ReplayReferee.java:759-773` (verifyArmed) and `:567-576`
  (outcome funnel), mapped to pass/fail at `CH/SqlTextRuns.java:56-64`; DECLINED is told to the listener as
  `oracle-declined` (`:61`), every outcome as `refereed(name, OUTCOME)` (`:51-55`).

Recorded per lane (the lanes `//spec:corpus_duckdb`, `//spec:corpus_h2` are build actions `judge_host_<lane>`; their
stdout+stderr go to `bazel-bin/spec/judge_host_<lane>/host.log`, `spec/corpus.bzl:107-124`,
`tools/junit/JUnitAction.java:51-64`):

| Output | Line format | Source | What it counts |
|---|---|---|---|
| `host.log` | `[h2-unverifiable] replay declined [<test>]: <reason>` (each decline) | `SH/RefereeVerify.java:175-176` | each DECLINED verify, with its test |
| `host.log` | `[h2-fault] referee FAULT [<test>]: <reason>` | `SH/RefereeVerify.java:184` | each FAULT |
| `host.log` | `[corpus2] referee-outcome verify8 MATCH=N` / `DIVERGED` / `DECLINED` / `FAULT`; `verifyPlan <OUTCOME>=N` | `RC/MinimalCorpusTest.java:401-402` ← `SH/ReplayReferee.java:509,598` | verify calls by outcome (per call, not per test); `verify8` = SQL replays, `verifyPlan` = plan replays |
| `host.log` | `[corpus2] referee-declined Nx <bucket>` (incl. `FAULT ...` buckets) | `RC/MinimalCorpusTest.java:403-404` ← `SH/RefereeVerify.java:177,185` | declines/faults by canonical bucket |
| `host.log` | `[corpus2] referee page-membership=N`, `golden-fanout-collapsed=N`, `golden-stitch-keys-dropped=N` | `RC/MinimalCorpusTest.java:397-400` | roster kinds |
| `host.log` | `[corpus2] sql-text-unclaimed {reason=N, ...}` | `RC/MinimalCorpusTest.java:408-409` | unclaimed asserts by reason |
| `host.log` | `[corpus2] empty-match-only <test> <status> refereed=N [+other-verdicts]` | `RC/MinimalCorpus.java:686-699` | tests whose every refereed leg matched empty |
| `host.log` | `[corpus2] FAIL <test> :: <reason>` (reason holds `(sql-text ROW verdict ...`, `(sql-text, oracle declined: ...`, `(sql-text: referee FAULT ...`, `(sql-text, rows underivable ...`, `(sql-text, <d> — no reference database ...`) | `RC/MinimalCorpusTest.java:389-391`, list built `:262` | failing tests, first failure only |
| `host.log` (reference lanes only, full or `-Drcorpus.test`; skipped for `listed` runs and non-reference lanes, `:418-422`) | `[corpus2] text-decided <reason> <test>`; `text-decided-tests <reason>=N` | `RC/MinimalCorpusTest.java:627-632` ← `RC/MinimalCorpus.java:668-672` | `foreign-dialect:<d>`, `rows-underivable`, `oracle-declined` per test (name is historical: these now fail) |
| same | `[corpus2] referee-faults=N`; `leniency-tests float-2ulp=N`, `micro-floor=N`, ...; `[corpus2] ord <tag> <test> xN`, `ord-unordered-chains=N` | `RC/MinimalCorpusTest.java:633-651`, `:459-465` | faults (pinned 0, `:672-675`), leniencies, order census |
| `judge-host.tsv` | `test \t ordinal \t assertName \t PASS|FAIL|UNJUDGED [\t message]` | `RC/JudgeLedger.java:88-115`, written via `-Dlegend.judge.ledger` (`spec/corpus.bzl:117`) | per-assert; the SQL-text category is visible only in a FAIL row's message; PASS rows do not say whether the referee judged them (the `Verdict.refereeOutcome` is not written: inferred gap) |
| committed rosters | `spec/src/test/resources/rcorpus/{duckdb,h2}-{fail,skipped,accepted}-roster.txt`, `-ord-register.txt`, `-unordered-register.txt` | `RC/MinimalCorpusTest.java:58,99-101,431-475`; ceilings `REFEREE_TEXT_DECIDED`/`PLATFORM_TEXT_DECIDED` `:773-801` | test names only (no per-assert categories). No `*sql-text*`, `*referee*` or `*verdicts*` file exists under spec/ (searched) |
| `corpus2-{pass,fail,skipped,elapsed}.txt` | `<test> :: <reason>` | `RC/MinimalCorpusTest.java:297-307` into `TestOutputs.dir()` (`-Dlegend.outputs.dir` for a build action: a scratch dir, not a declared output, `testing/.../TestOutputs.java`) | per test |

So per-lane counts of match/diverge/declined per assert are best read as: `referee-outcome verify8|verifyPlan <OUTCOME>`
(per verify call) + `text-decided-tests` (door-level declines, per test) + `sql-text-unclaimed` (unclaimed, per assert);
per-test attribution from the `[h2-unverifiable]`/`[h2-fault]` stderr lines and `[corpus2] FAIL` reasons. A temporary
per-test outcome key at `CH/SqlTextRuns.java:56` would close the per-test MATCH/DIVERGED gap.

## 5. Findings worth noting

1. `ATTEMPT_SQL_GOLDENS` (`SH/ReplayReferee.java:581-582`) is static and cleared only by `beginAttempt` (`:107-108`), which the
   corpus calls only for effectful bodies (`RC/MinimalCorpus.java:623`); a population temp (`:530-537`) can therefore be
   filled from an earlier test's `select distinct` golden (inferred).
2. Dead code in the referee (no caller found by grep): `ReplayReferee.tdgChainedReplay/goldenWithTemps`, `ATTEMPT_GOLDENS`;
   `RefereeVerify.carrierList`, `coerceTemporal`, `decodeOf`, and `multisetCompare/transcriptRows/rawRows`;
   `SqlTextReferee.firstStatementRead`, `activitiesRead`, 2-arg `fromWrapped`; `CompatEdge`'s `RawSqlBoundary` import.
3. Ceiling `plan-params-unbindable` (`RC/MinimalCorpusTest.java:774`, `:800`) no longer has an emitter: the door now
   leaves such asserts unclaimed with reason `a plan whose parameters the referee cannot bind` (`CH/SqlTextAtTheDoor.java:690`).
4. `Judged`'s javadoc (`CH/SqlTextAtTheDoor.java:101-113`) lists 12 params; the record has 15.
5. The `golden` for `assertEqualsH2Compatible` is always the UPGRADED golden (arg 1, `:869`); the legacy golden is never read.
