# A. How an assert's sides are planned today, and how that differs from a product statement

Branch `claude/c07-wip-z7trsb` @ a43541be (= PR #148's code). Read-only. Paths are repo-relative.
`TP` = test-runner/src/main/java/com/legend/testplan/, `PL` = core/src/main/java/com/legend/planner/.
"(inferred)" marks anything not read directly in code.

---

## 0. The entry, in order (TP/TestPlanner.java)

1. `plan(TypedQuery, given, options)` L35-62: `BOTH` -> `planIsolated` (L90-108: host plan, then database plan, each
   whole and separate, wrapped in one `TestPlan.Isolated` step). Otherwise: `facts(typed)` over the body as given
   (L47); runtime `PlanMaker.runtimeOf` (L49); dialect `options.style().dialect(executesOn(..).type())` (L50);
   `GeneratedTestData.planned(...)` then `withUnreadLets` (`LetPlanner.unreadAsStatements`, L77-82).
2. `plan(given, runtimeFqn, dialect, options, facts)` L116-220, inside `RunScope.plans("a test body")` (L127):
   - `lifted` L254-270: `AssertLift.lift`, `RelationCountAsserts.refuse`, `OrderedAsserts.refuse`,
     `CrossTypeComparisons.refuse`; the run's `PlanOption`s merged into the query's options.
   - `BodyClass.of(typed, runtime, true)` L130; `assertsPlanned` iff `ASSERT_PROGRAM` or `FRAME_PROGRAM` (L135).
   - `systemRouted` L140-141; `BodyDriver.bodyEnv(...)` L142-143 (the judges' environment, §1.1);
     system-routed: `env = on.onCatalogBody(route)` L156-165; edge-judged + system-routed refused L148-155.
   - judge's planner L166-184: `HostAsserts.plan(typed, runtime, on, systemRouted)` or
     `DatabaseAsserts.plan(...)`; a FRAME_PROGRAM with no assert always takes HOST (L176-177).
   - null asserts / no class -> `NotImplementedException("the program road does not plan this body: ...")` L188-196.
   - then, in a second `RunScope.plans` (L200-204), `TestDoor.planned(typed, runtime, features, asserts,
     systemRouted, stores, edge, style, facts, catalogPreloaded)`; then `TestPlanJson.readBack(plan)` L214.

So the asserts are planned by a SEPARATE pass over the whole body (its own let loop, its own environment) BEFORE
`PlanMaker.program` runs; `PlanMaker.program` then re-walks the same body and, at each assert statement, asks
`TestKinds.plan` which pastes the pre-planned steps in (§4).

---

## 1. How an assert's sides are planned today

### 1.1 The environment both judges plan in: `BodyDriver.ExecEnv` (TP/BodyDriver.java L59-193)

Record fields (L59-66): `plan` (a `PlanEnv`), `target`, `options` (`PlanningOptions`), `verdictBatch` (null for the
host judge), `failureMessage`, `verdictIds` (one counter shared by every copy).

Made once per body: `BodyDriver.bodyEnv` L41-49 -> `ExecEnv.of` L74-82:
- `plan = PlanEnv.of(ctx, runtimeFqn, dialect, options.style(), options.features()).withOptions(options.options())`.
  `PlanEnv.of` (PL/PlanEnv.java L54-64) makes FRESH run-scoped accumulators: `queryLets = new LinkedHashMap`,
  `instanceIds = new ObjectSites("i")`, `planRows = new LinkedHashMap`, `stamps = new ArrayList`. The dialect is SET
  (a product statement's `ProductStatements.env` passes `null`, PL/ProductStatements.java L218-221).
- `target = JudgePlans.target(Compiler.executesOn(ctx, runtimeFqn), dialect)` (TP/JudgePlans.java L49-58):
  `Targets.repeatable(Platform|Declared(first connection), dialect)`.
- `withProtocolBody(rlf.body())` when the resolved query is a parameterless lambda (L44-47).
PlanEnv's javadoc (PL/PlanEnv.java L30-33): `queryLets`, `planRows` (and `stamps`) are "shared by every environment
derived from the body's: a derived environment changes what it names, never the maps it was handed". Every
`withX` on `ExecEnv`/`PlanEnv` (L121-164; PlanEnv L68-146) keeps the same map objects.

Derived per assert: `BodyDriver.frameReplaceEnv(statement, frames, env, before, specs)` (L312-322: the union of the
table renames of the frames the statement reads, via `FramePlanner.renames`, applied BEFORE the side is planned);
`env.withTarget(other)` (L154-164: re-dialects to the catalog's for a system-routed side); `withVerdictBatch(b)`
(database judge, L127-129); `withFailureMessage(m)` (L146-149).

### 1.2 The `queryLets` map: who writes, in what order, what a side resolves against

Writers into the body's ONE shared `env.plan().queryLets()`:
1. `BodyPlanner.inlinedSide` PL/BodyPlanner.java L203-215: `env.queryLets().putAll(inliner.queryLets())` -- EVERY
   lets the inliner consumed for THIS side (not filtered by what the side reads), written at the moment that side is
   planned. Called from `BodyDriver.planHostSide` (TP/BodyDriver.java L713), `BodyDriver.helperAssertRoot` (L277),
   `BodyPlanner.sideBody` (L192-198, used by the database judge's `planBare`, TP/BodyDriver.java L752-759, and by
   `BodyPlanner.bare`, L429-438).
2. Frame chains: `FramePlanner.chain(..., env.queryLets(), testBody)` passes the map into
   `ExecuteChainAssembly.chain` / `.chain(lq, ...)` (PL/FramePlanner.java L167-169, L204-206); reached from
   `BodyDriver.buildFrame` (TP/BodyDriver.java L391-422) for every frame let (`plannedFrame`, L371-378) and every
   inline `execute(...)` the splice hook meets (`spliceHook.inlineExecute`, L483-491; `relationalActivitySql`, L509-513).
   (inferred: `ExecuteChainAssembly.chain` writes the frame query's consumed lets into that map; the TestKinds twin
   reads them back as `fc.env().queryLets()`, TP/TestKinds.java L279.)
Order = the judge planner's walk order: statement by statement in body order (HostAsserts L129-234; DatabaseAsserts
L122-327), and within an assert, the arm's asks in order (HostSides.plan L167-192), each side's inlining before its
resolution. Nothing removes entries; a later side sees what an earlier side or frame added.

Readers: `BodyPlanner.resolver` -> `.withLetBindings(env.queryLets())` (PL/BodyPlanner.java L79) -- so a side is
RESOLVED against every let any earlier side/frame of the body consumed; `ProductStatements.seeded(body, env, ctx)`
(PL/ProductStatements.java L395-404) -- the LOWERING seeds only the lets the side's body reads free;
`RootComparison.asking(..., env.queryLets(), ...)` (PL/RootComparison.java L283-288).

Contrast (product statement): `ProductStatements.prepared` (PL/ProductStatements.java L121-185) builds a FRESH
`PlanEnv` per statement (L131-139, via `env(...)` L218-221 -> `PlanEnv.of`), and puts into it only the inliner's
consumed lets the inlined body READS free (`FreeVars.ofBodyReadingTrees`, L153-158) plus the program frames'
consumed lets it reads (`putIfAbsent`, L160-164). planRows are the program's (`frames.statementRows()`, L129).

The lets a side is planned AFTER (`letPrefix`) are built by the judge's own let loop, not by `PlanMaker`:
HostAsserts L140-181 (DatabaseAsserts L126-167 is the same rule): by `LetPlanner.kind`:
- `FRAME` -> `BodyDriver.plannedFrame(...)` into a `frames` map (NOT on letPrefix), stamp `"<STAMP>.let<i>"` (L146-153;
  `stampOfFrameLet` L275-277), registered on `env.plan().stamp(stamp)` (BodyDriver L374).
- `ALIAS` -> the aliased frame under the let's name (L154-157).
- `STAGED_GRID` -> `StagedRows.gridBoundTo(name, PlanMaker.gridRead(StagedRows.gridTable(name, i), dialect), ...)`
  on letPrefix (L158-165): the side reads the table `PlanMaker.stagedGridLet` will make (PL/PlanMaker.java L599-635).
- else (VALUE, and STAGED) -> `PlanAllocations.registerHandlesIn(name, rhs, letPrefix, specs, env.plan())` then the
  raw let on letPrefix (L166-170). (`BodyClass.admittedLet`, TP/BodyClass.java L740-742, admits only VALUE and
  STAGED_GRID lets into an assert program, so STAGED does not reach here -- inferred from that rule.)
- A let whose registration raises an error `Failures.atItsTurn` accepts is held (`pendingLet`) and raised as the NEXT
  assert's planned raise (L171-179, L199-224, L235-237); any other error refuses the body.

### 1.3 The HOST judge

**What a side is.** `AssertVerdicts.planHost(bare, letPrefix, specs, env, hook)` (TP/AssertVerdicts.java L734-815)
classifies the statement-root assert: an edge-judged node -> `EdgeJudgedPlans.plan` (L739-742); a quantified form ->
`planQuantified` (L744-756); a helper call -> `BodyDriver.helperAssertRoot` reduces it (L771-788; BodyDriver
L252-305); a caller's message is split off (`AssertMessages.split`, L792-793) and re-added as one more side
(`HostJudge.messaged`, TP/HostJudge.java L175-180, `Fold.MESSAGE`). The family arm `planArm` (L827-930) reads the
arguments as `EqForm.held(ExecuteChainAssembly.narrowSideStamps(raw, letPrefix, specs))` (L831-832) and returns a
`HostSides.Check(asks, judgment)`. A side = one `HostSides.Ask(arg, identity, fold, hook, at, lets, planned)`
(TP/HostSides.java L59-84). Per family (TP/HostJudge.java):
- `assertEquals/NotEquals(e, a)`: two canon asks `[tdsNullSentinel(e), a]` (`planEquals` L364-372) -- identity lane,
  `Fold.NONE`; two relations -> `planGridPair` (L73-75, two value asks); a reader gap -> ONE condition side, the
  product's comparison `AssertConditions.sameSides(e, a)` (planArm L845-850 -> `planCondition` L146-164, identity ask).
- `assertSize(c, n)`: `[n, c]` value asks (L79-81); `assertEmpty(x)`: `[x]` (L182-187); `assert(c)`/`assertFalse`:
  `[c]` identity ask (L163) or, for forAll-contains, two value asks (L154-158); `assertEq`/`assertIs` of primitives:
  two canon asks (L189-196); `assertContains`: two asks or the product's `containsOf` condition; tolerance: three
  value asks (L140-144); tdsEquivalent: grids + tolerances (L58-66).
- `valueAsk` = `(arg, identity=false, Fold.TOKENS)`; `identityAsk` = `(arg, true, TOKENS)`; `canonAsk` =
  `(VariantEquality.asItsVariant(arg), true, Fold.NONE)` (L34-49; HostSides L81-83).
- `assertError(f, ...)`: `HostAsserts.planAssertError` L377-469: f's working lets then its last statement, each an
  `Ask(side, false, Fold.NONE, hook)` (L442-445); an inner single assert is planned as that assert (L393-405).

**Which planner call makes the SQL.** `HostAsserts.planAssert` L284-362 -> `HostSides.planChecked` (TP/HostSides.java
L109-123) -> `HostSides.plan` L157-194 -> per ask `JudgePlans.plannedSide(arg, lets, specs, at|env, identity, fold,
hook)` (TP/JudgePlans.java L212-253):
1. `TypedPrinted` (a door's print): the operand planned, wrapped as `Side.Printed` (L219-245).
2. `BodyDriver.planHostSide` (TP/BodyDriver.java L707-731):
   a. `BodyPlanner.inlinedSide(value, letPrefix, specs, env.plan(), hook)` (PL/BodyPlanner.java L203-215):
      `UserCallInliner.ofTestBody(specs, hook, true).inlineBody(letPrefix + [value])` (no mark), then
      `queryLets.putAll` (§1.2).
   b. fold: `Fold.any()` -> `foldedSide` (BodyDriver L619-627: `Literals.tokens`, or `Literals.joined` for MESSAGE)
      -> a constant, nothing planned (L713-718).
   c. `BodyPlanner.stagedSide(inlined, specs, env.plan())` (PL/BodyPlanner.java L219-223):
      `StepAfterInlining.checked`; `resolvedToExecute(resolver(specs, env, ProductStatements.sideStamp(body)), ...)`
      (L228-235: `StoreResolver.resolve` + `CrossStoreGuard.check`).
   d. `BodyDriver.planStaged(..., rider=null, identityLane=identity, hostSide=true)` (L765-784) ->
      `SidePlanner.staged(body, env.plan(), identityLane)` (PL/SidePlanner.java L63-78): `SystemRoutes.of` + optional
      `onCatalog` + `BodyPlanner.prepare` (L36-40); a non-`Planned` prepared kind -> `Unplanned` (answered by
      `BodyDriver.answer`, L632-652: print/println/connection handle -> `TypedSide.Scalar(null)`; effects, store writes,
      effectful maps -> IllegalStateException); else `BodyPlanner.lowerAndPrepare(p.body(), penv, ctx, writtenIn,
      identityLane)` (PL/BodyPlanner.java L131-149: `lowererFor`, `ProductStatements.seeded`,
      `SqlPostProcessors.applyRecorded`).
   e. second fold of the planned root `LiteralFold.fold` (BodyDriver L723-729).
   f. `SideWrap.wrap(plan, root, declaredInfo, rider=null, env)` (TP/SideWrap.java L33-69): shape and shape type
      only (no canon wrap without a rider) -> `WrappedSide(plan, shapeInfo, shape, target, storeFree)` (BodyDriver
      L733-740).
3. `JudgePlans.plannedOf(w, env, assertBoundary=true, root)` (TP/JudgePlans.java L258-274) on `env.withTarget(w.target())`:
   - GRAPH: `objectsPlan` (L369-380): one-cell VALUE `TdsResult` of a String column (the objects' JSON array).
   - TABULAR: `tabularPlanned` (L382-428): late-bound raw grid -> columns-less RELATION result; unnamed dynamic pivot ->
     `PlanMaker.keyed(...)` (`Side.KeyedRows`); else `VerdictSql.inBranchOrder`, `ScanOrder.stabilize` (always, "a
     FEATURE of the assert surface"), `withFrames` (frames CTE only under a batch, L107-110), `rowsPlan`.
   - SCALAR/COLLECTION: `rowsPlan(withFrames(VerdictSql.inBranchOrder(plan)), TypedRows.schema(shapeInfo), env)`
     (L270-272) -> Shape RELATION (`rowsPlan` default, L67-70).
   - `rowsPlan` L83-100: `PlanColumns.of`, a column-order check, then
     `PlanMaker.rowsOrGridKeyed(shape, columns, TypedRows.statement(env.read(statement)), dialect, target, style)`
     (`env.read` = `DataSources.read`, BodyDriver L91-93).
4. `HostSides.plan` enforces one target for the step (store-reading sides on two databases -> refused, L181-191);
   `planAssert` returns null (body refused) when the group's target is neither the program's nor the catalog (L352-360).
   A side's planning error becomes `HostAssert.raising(...)` (a planned raise at the assert's turn, L345-351).

**What step the plan gets.** `HostAsserts.planned(assertion, sides, savepoint, env)` L483-527:
`TestPlan.Verdicts(List.of(Verdict(id, listenerName, name, base, wrapper=null, message)
.withHost(Host(assertion, judgment, shapes))), fused=null, savepoint)`. `base` = the planned sides' `TestPlan.Side`s
(`Side.Rows`/`KeyedRows`/`Constant`/`Printed`); the caller's message side is held apart as `message` (L487-493);
each side's `SideShape` from `JudgePlans.shapeOf` (L294-348). Then `HostSideBatching.steps` (TP/HostSideBatching.java
L35-44, `close` L62-138): per PLAIN assert (one verdict, no savepoint/raise/assertError, L49-56) its batchable sides are
re-read from ONE `HostSideBatch` statement (`Side.FusedCell`s, the `Verdicts.fused` statement), when the dialect
writes it and it fits `fusedBudget`. A branch -> `TestPlan.Branch(condition side, then steps, otherwise steps)`
(HostAsserts L244-258). `HostAsserts.at(i)` L530-541 answers branch / batched / own step.
Statement kinds the plan can hold: `TestPlan.TestStep permits Run, FrameRun, Verdicts, Branch, Isolated`
(test-runner/.../testexecutionplan/TestPlan.java L77; `Verdicts` L368-371; `Verdict` L503-505; `Side` permits
`Rows, KeyedRows, Constant, FusedCell, Printed`, L592).
At run: the runner reads each base side's rows and hands them to `TestRunner.sides(verdict, rows)` (test-runner/.../
testexec/TestRunner.java L255-260), which shapes and judges in Java (the host judge).

### 1.4 The DATABASE judge

`DatabaseAsserts.plan` (TP/DatabaseAsserts.java L91-337):
- `plannable` (no lineage scan unless system-routed, L586-595); a STATIC PASS `everyAssertPlansStatically`
  (L456-567) over a fresh `PlanEnv` (L459-460) that builds every let and gates every assert first.
- One `VerdictBatch` per SEGMENT: `BodyDriver.newVerdictBatch(env)` (TP/BodyDriver.java L197-200: fusion
  `VerdictSql::batch`, runner `JudgePlans.runner(env)`, ids); `benv = env.withVerdictBatch(batch)` (L113-114).
  A segment closes at an effect (L169-181), before a branch (L207-213), before an assertError (L242-248), at a
  wall (L320-326) and at the body's end (L328-333): `close` -> `closePlanned` (L612-654).
- Per statement-root assert: `at = frameReplaceEnv(statement, frames, benv, ...)`, `hook = spliceHook(frames, ...,
  benv)` (L297-298) -> `AssertVerdicts.planDatabase(batch, bare, letPrefix, specs, at, hook)` (TP/AssertVerdicts.java
  L67-110): helper reduction; `databaseGate` (L115-163, which itself runs `planHost` as the shape check, L158);
  `batch.open(name)`; `adjudicate` (L338-638); errors -> `batch.resolve`/`batch.wall`; `batch.close()`.
  The statement's step is `List.of()` -- ABSORBED (L318); the segment's groups go to its last assert (`closePlanned`
  L643-653).
- assertError: the host planner's step (`HostAsserts.planAssertError`) re-planned as a raising verdict whose wrapper
  compares by `SidePlanner.over(AssertConditions.raisedAs(...))` (`errorVerdict` L347-409).

**Sides under the database judge.** `adjudicate` -> `VerdictArm` (`arm(env)`, L1477) -> `DatabaseJudge.*`
(TP/DatabaseJudge.java). e.g. `databaseVerdict` L43-...: each side `BodyDriver.planValue(spec, letPrefix, specs, env,
rider, hook)` (L91-92) = `planBare` (`BodyPlanner.sideBody` = inline + stage, then `planStaged` with
`identityLane=true` always, `hostSide=false`, TP/BodyDriver L752-759, L771-773) + `SharedRelationsInPlace.all()
.rewriteRoot` (L687-697) + `SideWrap.wrap(..., rider, ...)` with a `CanonRider` (the canon wrap, `CanonWrapSql`,
TP/SideWrap.java L43-67). Constants become literal sides (`constantSide`, DatabaseJudge L831-).

**What is fused.** Each assert becomes ONE typed verdict member: `VerdictSql.typed*(...)` builds `TypedRow(row, schema)`
(TP/VerdictSql.java L59) whose condition is the PRODUCT's comparison lowered over the bound sides:
`SidePlanner.over(condition, bound, env.plan())` (PL/SidePlanner.java L85-89, `Lowerer.over`) or
`SidePlanner.overSides(comparison, values, rows, env.plan())` (L95-100, `Lowerer.overSides`), the condition being
`AssertConditions.sameSides/sameElements/containsOf/withinTolerance/raisedAs/...`
(core/.../compiler/spec/AssertConditions.java L572-723) -- e.g. `DatabaseJudge.theProductsComparison` L294-318 via
`SideEqualities.boundOnce` + `overBound` L322-331; `databaseCondition` L765-787 (`VerdictSql.typedCondition`).
`DatabaseJudge.runTyped` L422-439 -> `batch.deferTyped(name, row, schema, report, target)` (TP/VerdictBatch.java
L327-...): a `Pending` member on the open root.

**How the segment's members become one statement.** `VerdictBatch.plan()` L460-...: members grouped by target
(L469-476); keyed members (reading a raw grid's report) a group of their own (L508-512); the rest split into runs at
each member that may raise (`raisingRuns`, L517-522); each run `fusedOf` (L802-811) =
`fusion.fuse(members, schemas, frames)` = `VerdictSql.batch` (TP/VerdictSql.java L797-...): ONE top-level `WITH` --
the frames the members reference first, `MATERIALIZED` (L811-822), then every member's own CTEs hoisted under
per-member names with identical bodies de-duplicated (L823-...); a TALL `UNION ALL`, one row per member, its MEMBER
number first, one shared column per (position, SQL type, Pure type) (javadoc L797-808); typed as a plan by
`runner.plan` = `JudgePlans.rowsPlan(statement, schema, env.withTarget(on))` (JudgePlans L115-121). Over budget
(`statementCharacterBudget`, `unionMemberBudget`) it is halved (`withinBudget` L783-795). A dialect refusal
(`DialectCapability`) -> each member its own statement (L526-537). Output: `TestPlan.Verdicts(verdicts, fused
TdsResult, savepoint, roots=null, layout)` (L547-548); the segment's `RootLoop` on its last group (DatabaseAsserts
L650-652).

**How a frame used by several asserts becomes a CTE.** A frame let under the batch: `BodyDriver.plannedFrame`
(L371-378) -> `buildFrame(..., eager = verdictBatch != null, ...)` (L391-422): `FrameCtePlanner.cte(fc, letPrefix,
specs)` plans its CTE (L408-412; `VerdictBatch.frame(FrameRead)` census L413-418). When a side's inlining splices a
read of that frame, `spliceHook.frame(name)` (L460-480) calls `batch.defineFrame("frame_" + name, extentRows or plan)`
(VerdictBatch L262-270: aliases prefixed, one plan per name) and returns a `View` naming the CTE; the side's SQL
references `frame_<name>`. `VerdictSql.batch` puts every referenced frame at the head of the fused WITH
(L815-822). Its stamp `"<STAMP>.let<place>.<i>"` (DatabaseAsserts L138-139, L659-661) is adopted by the program
(`TestKinds.frame` lazy branch, TP/TestKinds.java L264-274, `frames.adoptStamp`); the program does NOT run the frame at
its let unless a check reads it (`asserts.runsFrames()` false, DatabaseAsserts L674-677; `readByCheck`, TestKinds
L366-385).

---

## 2. The same expression as (a) a product statement and (b) one side of an assert

(a) = `PlanMaker.plan` for a read-only query (PL/PlanMaker.java L97-185) and, for a program's last statement
(writes, or a test body's answer), `PlanMaker.planStatement` (L665-731). (b) = host side (§1.3); database side noted
where it differs again.

| # | Step | (a) product statement | (b) assert side |
|---|---|---|---|
| 1 | Who walks the body | `PlanMaker.programmed` loop L480-496 (program) or one `prepare` of the whole body (query, L127) | the judge planner's own loop, HostAsserts L129-234 / DatabaseAsserts L122-327, before and outside `PlanMaker.program` |
| 2 | Environment | fresh `PlanEnv` per statement, `dialect = null` (ProductStatements L131-139, L218-221) | the body's one `ExecEnv`/`PlanEnv`, dialect set (BodyDriver L74-82), shared across all sides |
| 3 | queryLets | only the consumed lets the body reads free (+ frames' consumed lets read) (ProductStatements L153-164) | every side's consumed lets accumulated in one map (BodyPlanner L213); the resolver binds all of them (BodyPlanner L79) |
| 4 | Lets visible | program: `state.lets()` -- VALUE lets as written, STAGED as `StagedRows.boundTo` temp-table reads, STAGED_GRID as `gridBoundTo` (PlanMaker L555-662); query: the whole body inlined at once | judge's letPrefix: VALUE lets after `registerHandlesIn` on the judge env; FRAME/ALIAS lets in a separate `frames` map; STAGED_GRID via `gridBoundTo` (HostAsserts L140-170) |
| 5 | Handle rows (planRows) | the program's `frames().planRows()` (ProductStatements L129) | the judge env's own `planRows` (`registerHandlesIn(..., env.plan())`, HostAsserts L167-168) |
| 6 | Inliner | `UserCallInliner.ofTestBody(specs, ResultEnvelopeSplice.hook(recorder), testBody)`, `inlineBody(statements, mark, stamp=true)`, re-inlined once if it pastes a frame twice (`recorder.again`) (ProductStatements L230-245); `mark` = statement index in a program, null for a query | `UserCallInliner.ofTestBody(specs, hook, true).inlineBody(single)`: no mark, `testBody` always true (BodyPlanner L208-212) |
| 7 | testBody placement flag | `ProgramFrames.ofATestBody()` = `kinds.answersAsATest()` (PlanMaker L455; ProductStatements L144-145); false for a query (L83, `new ProgramFrames(false)`) | always true (BodyPlanner L210; `FramePlanner.chain` 4-arg default true, L124-127) |
| 8 | Frames read | `ProgramFrames` recorder: frame chain pasted, or its CTE (`TestKinds.cte`/`FrameCtePlanner`) attached by `FrameCtes.attach(..., st.reads().definitions())` (ProgramState.lowered L130-135) | `BodyDriver.spliceHook` over `ExecFrame`s (BodyDriver L453-516): pasted under the host judge; `frame_<name>` CTE on the batch under the database judge |
| 9 | Frame table renames | after resolution, `FramePlanner.renames(...)` widens the env (ProductStatements L180-183); eager run under runtime renames (L100-105) | before the arm, `frameReplaceEnv` (BodyDriver L312-322), for the whole side |
| 10 | Feature flags | env widened with `BodyPlanner.featuresOf(made, statements)` (tree flags included) before resolve (ProductStatements L139) | `featuresOf(env, body)` only called for its refusal in `lowererFor` (BodyPlanner L175); the env's features are the options' (BodyDriver L76-78) |
| 11 | Resolve + guards | `resolver(...).resolve`; `executesOn`; `CrossStoreGuard.check`; `CrossStoreGuard.oneSession(SystemRoutes.stores)` (ProductStatements L171-179) | `resolvedToExecute`: resolve + `CrossStoreGuard.check` (BodyPlanner L228-235); no `oneSession`; routing by `SystemRoutes.of` in `SidePlanner.prepare` (L36-40) |
| 12 | System store routing | query: whole plan on `SystemCatalog.forQuery` (PlanMaker L135-154); program: `kinds.targetOf` -> `BodyClass.storesOf` (TestKinds L143-150) + catalog registration (PlanMaker L490-494) | per side `SystemRoutes.of(body, env)` -> `onCatalog` dialect (SidePlanner L36-40; `ExecEnv.withTarget` L154-164); the program registers the catalog for steps planned ahead (PlanMaker L473-478) |
| 13 | Lowerer config | `ProductStatements.configured` (L441-455): `objectLayoutOf`, `withInstanceKeys`, `withObjectIdentity(program ObjectSites "o")`, streaming root when last, declared parameter slots; `RootComparison.over(body, queryLets, parameter names, ...)` (L414-430) | `BodyPlanner.lowererFor` (L153-186): identity lane -> `layoutOf(ctx,t,true)` + `withInstanceIds(env.instanceIds() "i")`; value lane -> `objectLayoutOf` + `withObjectIdentity("i")` + `withDeclaredEgress()`; `env.stamps()` bound as String params; no declared-parameter slots; `RootComparison.asking(... Set.of() parameters ...)` (RootComparison L283-288) |
| 14 | Identity lane | never | canon asks and condition asks (`identity=true`); database judge: always true (BodyDriver L771-773) |
| 15 | Post-lowering | `postProcessed` (L501-505); `EnumValueTables.apply`; `FrameCtes.attach`; `DataSources.read` (ProgramState L130-143; PlanMaker L156-161) | `SqlPostProcessors.applyRecorded` (BodyPlanner L142-145); no `EnumValueTables.apply` anywhere in testplan (grep: none); `VerdictSql.inBranchOrder`; grids `ScanOrder.stabilize`; `withFrames`; `DataSources.read` (JudgePlans L270-272, L382-428) |
| 16 | Shared relations | ClickHouse-style `stagedShared` temp tables (PlanMaker L161-182, L719-723) | none (host); database judge rewrites them in place (`SharedRelationsInPlace`, BodyDriver L687-697) |
| 17 | Constant answers | only a String/Boolean literal root (`ProductStatements.constant`, L268-286, `ADMITTED` L68); last: `asATestAnswers` (L300-307) | `Fold.TOKENS` = `Literals.tokens` (String/Integer/Boolean texts, `JudgePlans.constantText` L467-478), MESSAGE = `Literals.joined`, then `LiteralFold.fold` of the planned root (BodyDriver L713-729); canon asks never fold |
| 18 | Result shape | `PlanMaker.typed` (L984-1026): GRAPH -> OBJECTS streaming root (one object per row); TABULAR -> RELATION (+ keyed); SCALAR/COLLECTION -> Shape VALUE | GRAPH -> one-cell VALUE String (JSON array); TABULAR -> RELATION, scan-order stabilized; SCALAR/COLLECTION -> Shape RELATION (JudgePlans L67-70, L270-272) |
| 19 | Effects/handles | query: refused (`ProductStatements.planned` L358-374); program: handle before last = no step, last = no value (test); effects -> `unplannedOnTheTestDoor` (PlanMaker L694-716) | `BodyDriver.answer` (L632-652): print/println/connection -> `Scalar(null)`; effect/store write/effectful map -> IllegalStateException |
| 20 | Stamps | `stampedIfRead(..., st.reads().ownStamp())` (PlanMaker L223-246) | `env.stamps()` bound as params (BodyPlanner L179-184); inline execute stamped `"<STAMP>.execute@<scope>"` (BodyDriver L384-389) |
| 21 | Target | program target (test: `Targets.repeatable`, PlanMaker L435-443) | `JudgePlans.target` (`Targets.repeatable`, L49-58), retargeted per side; must equal the program's or be the catalog (HostAsserts L352-360) |
| 22 | Errors | thrown at planning | `Failures.atItsTurn` errors become planned raises at the assert's turn (HostAsserts L297-351; DatabaseAsserts L302-312) |
| 23 | Refusals before | query: `CrossTypeComparisons.refuse`, `QueryDoor.refuseTestOnly` (PlanMaker L101-106) | `lifted`: `RelationCountAsserts`, `OrderedAsserts`, `CrossTypeComparisons` (TestPlanner L254-258); `planArm` argument rewrites `EqForm.held`, `narrowSideStamps`, `tdsNullSentinel`, `VariantEquality.asItsVariant` |
| 24 | Step produced | `ExecutionPlan.TdsResult`/`Keyed`/`Constant`/`Check` as a `PlannedStep.Product` | `TestPlan.Side` inside a `TestPlan.Verdicts` (host) or a member of a fused `Verdicts.fused` statement (database), placed as `PlannedStep.Extension` (§4) |

---

## 3. Why sides are planned outside `PlanMaker.program`

Git history is squashed: every class here shows its introduction in one merge commit (`git log -S` -> c16c3b6c
2026-10-29, b96ef867 2026-11-06; the file paths first appear in fcb49767 2026-11-30, step 9's S10 move). The
reasons are in the records:
- **History: the judges' planners are the WALK's arms, moved whole.** docs/TEST_IS_THE_PRODUCT_PLAN_2026_10_31.md
  R16 (L44): bodies move class by class onto the program road, "never a statement of a body"; M6 (L566): "verdict steps
  planned on the program road"; HostAsserts' javadoc (TP/HostAsserts.java L29-35): asserts "planned as the walk plans
  it ... before the program is". M6's residue (L686-688): "the assert planning (`AssertVerdicts.planHost`,
  `HostJudge.planX`, `HostSides.plan`, `driver/HostAsserts`) lives in the driver, not the test-planning library
  (M10d)". The walk was deleted 2026-11-06; the planners stayed (TestPlanner L131-134 still says "the walk that ran it
  is deleted").
- **Library placement (B4, L336-338):** test-only planning (the assert module, fused composition) must not ship in
  `//core:plan_side` / WebAssembly; `ProgramKinds` (PL/ProgramKinds.java L9-18) is the hook that keeps it out. Since
  2026-11-30 the assert's CONDITION is core (`AssertConditions`, `SidePlanner.over/overSides`; AGENTS.md "Asserts are
  a product feature"), so B4 now constrains only the judges' parts (inferred from SideWrap/SidePlanner javadocs).
- **Database judge fusion (leg 3.4, VerdictBatch L24-47; M7, L569):** one statement per segment needs every assert of
  the segment before any is placed; `PlanMaker` places statement by statement (`ProgramState.place`, L268-275).
  Measured reason: round trips (HostSideBatching javadoc L17-26: "2275 round trips against ... 892").
- **The host judge needs typed rows in Java (D7; seam program L8-10; TestRunner.sides L255-260):** a product program
  drops a non-last statement's rows (`ExecutionPlan.Check`, PlanMaker L726-729); only a `Verdicts` step hands rows to
  the judge. This constrains the STEP KIND, not where planning happens.
- **Runtime wall:** planning inside `RunScope.plans` (TestPlanner L127, L200), nothing sent. Holds equally if
  `PlanMaker` planned the sides (inferred).
- **One target per verdict step / one session per program:** HostSides L181-191, HostAsserts L352-360; the program
  has one target plus the catalog beside it (TestKinds.targetOf L143-150). A constraint on the plan shape either way.
Hard: the step kind for host rows (D7), the library wall (B4, for judge-only code), the run plans nothing, one
target per step. Historical: the separate pre-pass, its own let loop and env, the duplicated frame planning
(ExecFrame vs ProgramFrames), the static pass (DatabaseAsserts L446-455, "so a body this planner leaves for the walk
has counted nothing" -- the walk no longer exists).

---

## 4. The composition: `TestDoor.planned`, `TestKinds`, and what `PlanMaker` does differently

`TestDoor.planned` (TP/TestDoor.java L131-180): `new TestKinds(body, runtime, asserts, stores, catalogPreloaded)`;
`PlanMaker.program(body, runtime, features, kinds, systemRouted, style)` (L139); each `PlannedStep` mapped
(L144-151): `FrameRun` -> `TestPlan.FrameRun`, `Product` -> `TestPlan.Run`, `Extension(handle)` ->
`kinds.extension(handle)` (the judge's pre-planned `TestStep`); effects/seeds texts keyed by step for the edge
(L152-169); `answersLastVerdict = asserts.at(last) != null` (L172); `TestPlan(parameters, steps, asserts.judge(),
byStep, answersLastVerdict, PlanMaker.repeatableTarget(...), facts)` (L177-178).

`TestKinds.plan` (TP/TestKinds.java L176-253), asked FIRST at every statement (PlanMaker L483): closes the open effect
script unless EFFECT (L180-185); seeds (L187, `seed` L421-451); eager `size(execute(...))` reads of a value let
(L188-192); a bare frame-run statement -> `Check` (L193-203); kinds empty -> false (planner plans it); a let holding
only helper asserts -> false (L207-211); `LET_EXECUTE` -> `frame` (L212-215, L261-299: eager `FrameRun` under the host
judge, lazy with adopted stamp under the database judge, plus the frame's CTE for program readers); **a statement-root
assert or assertError -> `eagerReads`, then `asserts.at(index)`'s steps, each `program.addExtension(handle,
TestPlan.statements(step))` (L216-232); empty list = absorbed, returns true placing nothing**; EFFECT -> `effect`
(L233-238); else refused by name (L239-252).

Every use in `PlanMaker` (PL/PlanMaker.java):
| Line | Use | What it changes |
|---|---|---|
| L73, L118, L123 | `NO_TEST_KINDS` | the product's write program asks no kinds |
| L435-443 | `kinds.ownsItsTarget()` | target: system-routed -> `SystemCatalog.target(ctx, runsOn, kinds.catalogPreloaded())`; else `Targets.repeatable(database(decided, null), dialect)` -- vs product `SystemCatalog.forQuery` / `target(..., projectDatabase)` |
| L438 | `kinds.catalogPreloaded()` | the catalog target named for the preloaded model |
| L450-453 | `kinds.ownsItsTarget()` | `CatalogReads.ANY` (no probe/catalog/runtime read check) |
| L455 | `kinds.answersAsATest()` | `ProgramState(..., testBody)` -> `ProgramFrames(testBody)` -> inliner placement (ProductStatements L144-145) and `FramePlanner.chain(..., testBody)` (ProgramFrames L351, L385) |
| L463-467 | `kinds.catalogPreloaded()` | no registration load placed |
| L468 | `!kinds.ownsItsTarget() && systemRouted` | product's catalog acquisition load holds the registration |
| L473-478 | `kinds.plannedAhead()` | if a pre-planned verdict step reads the catalog, its registration (`SystemCatalog.seeds`) is placed (`TestKinds.plannedAhead`, L155-164, flattens every `asserts.at(i)`) |
| L483-486 | `kinds.plan(state, i, stmt, last)` | a test kind's statement planned by the library; the planner skips it |
| L490-494 | `kinds.targetOf(state, i, stmt)` | a non-let statement routed to the catalog beside the program (+ registration) |
| L566-567 | `kinds.targetOf(state, i, let)` | a STAGED let on the catalog is spliced, not staged |
| L675 | `last && kinds.answersAsATest()` | `frameAnswered`: an `execute(...)` answer reads its frame's chain (ProductStatements L249-263) |
| L690 | `kinds.answersAsATest()` | a last constant answered `asATestAnswers` (no value = no row) |
| L694-700 | `last && kinds.answersAsATest() && handle` | a last handle answers no value (query door refuses) |
| L715-717 | `kinds.answersAsATest()` | `unplannedOnTheTestDoor`: an unplanned effect refused in test-door words |
Also: `finished`/`withoutUnreadStamps` (L911-927, L260-279) count an `Extension`'s declared statements as stamp readers
(`sqls(Extension)`, L330-341), so a frame run's stamp is kept when a verdict side reads it; `products()` (L284-293)
refuses an extension in a product program. `ProgramState.addExtension` (PL/ProgramState.java L265-267) places the
step, the catalog registration ahead of it when it reads the catalog (`place`, L268-275).

---

## 5. Size (lines, `wc -l`) and what would be dead (all "dead" calls inferred)

Test planner (TP/), involved: AssertVerdicts 1736, BodyClass 1316, DatabaseJudge 1218, VerdictSql 1167, BodyDriver
821, VerdictBatch 822, CanonWrapSql 644, DatabaseAsserts 694, TestKinds 581, HostAsserts 558, JudgePlans 526,
HostJudge 386, TestPlanner 286, HostSideBatch 276, TestDoor 219, HostSideBatching 205, HostSides 196, CanonRider 191,
FrameCtePlanner 137, AssertBranch 104, VerdictArm 109, LiteralFold 60, SideWrap 70, JsonKeyOrder 71, AssertErrorRoots
57, AssertErrorNative 126. testplan total 15,089; testexec total 5,882. Core: PlanMaker 1403, BodyPlanner 460,
RootComparison 437, ProductStatements 510, ProgramState 305, ProgramFrames 389, FramePlanner 274, QueryDoor 234,
SidePlanner 114, ProgramKinds 79, PlannedStep 44; compiler/spec/AssertConditions 905; lowering/SideEqualities 1426.

Would be dead if sides were ordinary program statements planned by `PlanMaker` (inferred):
- The judges' second let loop and env: HostAsserts L110-239 (let handling L140-181), DatabaseAsserts L91-337 (let
  handling L126-167) and its static pass L456-567; `BodyDriver.ExecEnv` and `bodyEnv` (L41-193, ~150).
- The side-only planning road: `BodyDriver.planHostSide/planValue/planBare/planStaged/planned/answer/foldedSide/
  EFFECT_ARMS` (~L518-784, ~260); `JudgePlans.plannedSide/plannedOf/tabularPlanned/objectsPlan/rowsPlan` (~L67-428,
  ~300, except the shape facts the run needs); `HostSides.plan` (L157-194); in core `BodyPlanner.sideBody/inlinedSide/
  stagedSide/resolvedToExecute/lowerAndPrepare/lowererFor/bare` (~L115-235, ~L420-438) and `SidePlanner.staged/prepare`
  (L36-78), `RootComparison.asking` (L283-288), `ProductStatements.sideStamp` (L202-204).
- The duplicated frame planning for sides: `BodyDriver.ExecFrame/buildFrame/plannedFrame/spliceHook/inlineStamp/
  frameReplaceEnv` (~L307-516, ~210) and the composition hooks `TestDoor.Asserts.frameStamp/runsFrames`,
  `TestKinds.plannedAhead`, `ProgramFrames.adoptStamp`, `PlanMaker` L473-478.
- NOT dead by this change alone: the classification (`planHost`/`planArm`, which decides the asks and the judgment
  data), the host judgment records, `AssertConditions`, `SidePlanner.over/overSides`, the fusion
  (`VerdictBatch`/`VerdictSql.batch`, a cross-statement step), `HostSideBatching`, the run side (testexec) -- each
  needs a home whatever plans the side.
