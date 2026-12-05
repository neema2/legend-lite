# B. Lets and frames: a statement vs an assert's side, on the working branch

The code read is branch `claude/c07-wip-z7trsb` at `0e77dc73`, which is PR #148's code. Its main code equals `87b198c8`:
`git log 87b198c8..HEAD` shows only records and parser-ratchet commits. `87b198c8` is the base the 2A audit calls "the
base". So the audit's "on the base" statements describe this branch. 2A's C1 to C4 are NOT here:
- no `BodyPlanner.inlined`, no `side`, no `Pasted`;
- no `Frames#readingAsCte`, no `inlineAgain` (grep finds none).

The second inlining on this branch is `ProductStatements.inline` plus `ProgramFrames.Recorder.again`.

Facts carry file:line. Anything I did not read in the code is marked "inferred".

---

## 1. LETS

### 1a. A product program (`PlanMaker`, `ProductStatements`, `LetPlanner`)

**A query on the product's query door** is ONE statement: the whole body, lets and the last expression
(`PlanMaker.java:124-125`, `ProductStatements.prepare(query, query.body(), ...)`).

**A writing program** walks its statements (`PlanMaker.java:480-498`):
- A let before the last statement goes to `planLet` (`PlanMaker.java:555-582`), which dispatches on `LetPlanner.kind`
  (`LetPlanner.java:61-80`):
  - `VALUE` becomes `state.let(let)` (`PlanMaker.java:564`, `ProgramState.java:270-272`). It is only appended to the lets
    the later statements are prepared with (`with(state.lets(), stmt)`, `PlanMaker.java:674`, `:930-935`).
  - `STAGED` (`rows->stage()`) becomes a temporary table at the let's turn, bound to a read of that table
    (`stagedLet`, `PlanMaker.java:627-662`).
  - `STAGED_GRID` (a raw grid read after an effect) becomes a temporary table (`stagedGridLet`, `PlanMaker.java:587-614`).
  - `ALIAS` is the same frame (`PlanMaker.java:558-560`).
  - `FRAME` (`let r = execute(...)`) throws on the product door (`PlanMaker.java:561-562`). Only the test door's library
    plans it (`TestKinds.frame`).

**How each statement is prepared** (`ProductStatements.prepared`, `ProductStatements.java:121-185`):
- **Its own environment.** `env(...)` → `PlanEnv.of(...)` makes a NEW `LinkedHashMap` for `queryLets`
  (`ProductStatements.java:131-133, 218-221`; `PlanEnv.java:54-63`, line 58).
- **Inlining.** `UserCallInliner.inlined` β-substitutes every prefix let into its readers (`UserCallInliner.java:405-445`).
  It records EVERY prefix let, read or not, in `queryLets` (`:436`, `queryLets.putAll(scope.terms)`). A let read twice is
  "EVALUATED twice in SQL", by the inliner's own comment (`:412-420`). A value drawn afresh (`random()`,
  `generateGuid()`) that is read more than once is refused (`readOnce`, `:442, 466-`).
- **Filtered back to the lets the body READS.** Only those enter the statement's own env: free in the inlined tree,
  graph-tree arguments included (`FreeVars.ofBodyReadingTrees`, `ProductStatements.java:153-158`). The frames' consumed
  lets are filtered the same way (`:160-164`).
- **The resolver** binds the whole statement map (`BodyPlanner.resolver` → `withLetBindings(env.queryLets())`,
  `BodyPlanner.java:79`; `StoreResolver.java:121-124`).
- **The lowering** seeds the lets the body reads, by a DIFFERENT definition of "read": `FreeVars.ofBody`, which does not
  read trees (`ProductStatements.seeded`, `:395-404`).
- **Whole comparisons** read the env map as "seeded" (`ProductStatements.java:425`, `RootComparison.over`).
- **A let read by a later statement** is therefore pasted into it. Within ONE statement the lowering writes a relation
  reached twice by identity once, as a NON-materialized `__let<n>` CTE (`Lowerer.java:280-297`,
  `SqlWith.Cte(name, body)` = materialized false, `SqlWith.java:45-48`; `lowering/SharedRelations`). Where the dialect
  inlines a WITH (ClickHouse, `ClickHouse.java:3353-3358`), that CTE becomes a temporary table (`PlanMaker.stagedShared`,
  `:740-`). On Trino and BigQuery it stays a WITH, computed per read, and an unordered limit is refused (`:745-760`).
- **Leak on the statement road too.** An INLINE `execute(...)` in a statement is built by the statement's recorder on the
  statement's own env (`ProgramFrames.java:345-370`, `FramePlanner.chain(ec, letPrefix, specs, env, testBody)` at `:351`).
  `FramePlanner.chain` passes `env.queryLets()` as the sink (`FramePlanner.java:168-169, 205-206`).
  `ExecuteChainAssembly.chain` then does `queryLetsSink.putAll(inliner.queryLets())`, which keeps everything
  (`ExecuteChainAssembly.java:532-540`). So the inline execute's prefix lets enter the statement's env UNFILTERED, during
  inlining, before the read filter adds to the map.

**An unread let on the product door is never evaluated** (inferred from code):
- `LetPlanner.unreadAsStatements` (`LetPlanner.java:94-130`) has one main caller, the TEST planner
  (`TestPlanner.java:59, 77-82`). No core main code calls it (grep).
- On the product door an unread VALUE let is dissolved by the inliner, which returns only the last statement
  (`UserCallInliner.java:443`), or is never read by a later statement.
- Register row S129 (`docs/SEMANTICS_REGISTER.md:164`) records the test door's rule: an unread let runs as its own
  statement, and a read let is "evaluated where it is read ... once per reader".

### 1b. A test body (`TestPlanner`, `BodyDriver`, `HostAsserts`/`DatabaseAsserts`)

**Unread lets become statements first.** `TestPlanner.withUnreadLets` (`TestPlanner.java:59, 77-82`) turns each unread
let into the statement it binds, except one that does no work, a stage, or an alias (`LetPlanner.java:111-119`).

**One environment for the whole body.**
- `BodyDriver.bodyEnv` → `ExecEnv.of` → `PlanEnv.of`: ONE `queryLets` map for the body (`BodyDriver.java:41-50, 74-82`;
  `TestPlanner.java:142-143`).
- `PlanEnv`'s javadoc: `queryLets` is "the body's run-scoped accumulator ... shared by every environment derived from the
  body's" (`PlanEnv.java:30-32`). Every `with*` copies the reference (e.g. `withFeatures`, `:118-121`). Only
  `withOwnQueryLets` copies it (`:88-90`), and its one main caller is `EdgeJudgedPlans.java:43`.
- The asserts are planned on that env, statement by statement, BEFORE the program is planned:
  - host judge: `HostAsserts.plan`, `HostAsserts.java:110-237`;
  - database judge: `DatabaseAsserts.plan`, `DatabaseAsserts.java:99-325`.
  - Then `TestDoor.planned` runs the program (`TestPlanner.java:200-204`).

**Who writes the shared map, and when** (every write is put-all, no read filter):
1. **Every side's inlining.**
   - Host: `HostSides` → `BodyDriver.planHostSide` → `BodyPlanner.inlinedSide(..., env.plan(), hook)`
     (`BodyDriver.java:712`).
   - Database: `planValue` → `planBare` → `BodyPlanner.sideBody` (`BodyDriver.java:686, 752-759`;
     `DatabaseJudge.java:91-92`).
   - `inlinedSide` does `env.queryLets().putAll(inliner.queryLets())` (`BodyPlanner.java:203-215`, line 213). Because the
     inliner records every prefix let (`UserCallInliner.java:436`), each side adds EVERY value let before it
     (`HostAsserts.java:165-169` / `DatabaseAsserts.java:155-157` append each `VALUE` let to `letPrefix`).
2. **A helper assert's root**: `BodyDriver.helperAssertRoot` → `inlinedSide` (`BodyDriver.java:277`).
3. **Every frame let.**
   - The path: `HostAsserts.java:151-153` / `DatabaseAsserts.java:140-141` → `BodyDriver.plannedFrame` (`:372-378`) →
     `buildFrame` (`:391-428`) → `FramePlanner.chain(ec0, letPrefix, specs, env0.plan())` (`:396-397`) →
     `ExecuteChainAssembly.chain` `putAll` (`:540`).
   - What it adds: the body's prefix lets AND the query lambda's own lets (`qb = letPrefix + lam.body()`, `:536-539`).
   - `FramePlanner.chain`'s `env.withTableReplace(tr)` (`FramePlanner.java:201`) keeps the same map.
4. **The database judge's frame CTE planning**: `FrameCtePlanner.cte` → `FramePlanner.bareLowering` → `BodyPlanner.bare`
   → `sideBody` → `inlinedSide`, on `fc.env()`, the same map (`BodyDriver.java:408-409`; `FrameCtePlanner.java:41-43`;
   `FramePlanner.java:63-66`; `BodyPlanner.java:429-438`).
5. **An inline `execute(...)` inside a side**: `spliceHook.inlineExecute` → `buildFrame` (`BodyDriver.java:483-490`).
6. **A branch's sides** reuse the same `env` (`HostAsserts.java:247-251`; `DatabaseAsserts.java:207-210`). Inferred: a
   then-body's lets stay in the map for the outer sides after the `if`.

**What a side resolves against.**
- The resolver gets the WHOLE shared map (`BodyPlanner.stagedSide` → `resolver` → `withLetBindings(env.queryLets())`,
  `BodyPlanner.java:79, 219-223`).
- `RootComparison.asking` reads it as "seeded" (`BodyPlanner.java:185`; `RootComparison.java:283-288`).
- The lowering's seeds are filtered by `FreeVars.ofBody` (`BodyPlanner.java:139` → `ProductStatements.seeded`). So the
  seeding matches the statement's; the RESOLVER's bindings do not.
- The resolver uses the map to:
  - substitute a JSON source URL's `${name}` (`JsonSourceFrame.java:52-73`, `letBindings.get` at `:65`);
  - lift subqueries (`SubQueryLift.java:46-98`);
  - read temporal dates (`StoreResolver.java:255`);
  - RENAME every lambda binder whose name is a key of the map (`reserved`, `StoreResolver.java:235-249`). A larger map
    renames more binders (inferred effect; "reasoned, never observed" per the 2A record).

**Consequence.** A side's bindings are:
- every value let before it, read or not;
- every let any frame or inline execute built EARLIER in the body consumed, its query lambda's internal lets included;
- earlier sides' lets.

So they depend on what was planned before the side. A statement's bindings are only the lets it reads, plus its own
inline executes' prefix lets.

**Example 1: a statement and a side see different lets today.** The 2A audit's shape. The base side answer of 1 was
measured by 2A's C0 pin; the statement answer is inferred from the code and from the JsonM2M pin on 2A.

```
{| let n = 'b';
   assertEquals(1, m::P.all()->from(m::MM, ^Runtime(... ^JsonModelConnection(class = m::Raw,
                      url = 'data:application/json,[{"name":"${n}"}]')))->filter(p|$p.name == 'b')->size()); }
```
- **As a side:** the inliner consumes `n`, and `inlinedSide` puts it in the shared map (`BodyPlanner.java:213`). The
  resolver substitutes `${n}` → `b`, giving one row, and the assert holds.
- **As a statement:** the same expression as the program's last statement (or on lite's query door) gives
  `ProductStatements.java:153-158`. `n` is not free in the tree (it sits inside a String), so it is not put. `${n}` is sent
  as written, and the count is 0 (2A's `JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorIsSentAsWrittenAsOnTheBase`
  pins the query door sending `${who}` as written).

**Example 2: a side's lets depend on what was planned before it** (inferred from writes 3 and 1 above).
- Body: `{| let r = execute(|let n = 'b'; T.all()->project(~[a]), M, RT); assertEquals(1, <the URL expression above>); }`
- The side's prefix holds no `n`. But the frame's chain consumed its lambda's `let n` into the shared map, so the side
  substitutes `b`. Remove the frame statement and the same side sends `${n}`.

**Also unread-let asymmetry:** `{| let x = <raises>; 5 }` raises at the test door (`TestPlanner.java:77-82`) and answers 5 on
the query door (inferred, 1a). Not a statement-vs-side difference, but a test-door vs product-door one.

---

## 2. FRAMES

### What a frame is

A frame is the result of an `execute(...)` / `executeLegendQuery` / plan-execute: a from-wrapped typed chain its readers
splice (`FramePlanner.FrameChain`, `FramePlanner.java:55-57`).
- **Built by `FramePlanner.chain`** (`:124-208`). It folds the query lambda's lets via `ExecuteChainAssembly.chain`
  (`ExecuteChainAssembly.java:532-540`) and attaches the mapping, the runtime and the renames.
- **Readers splice it** through `ResultEnvelopeSplice.Frames` (`ResultEnvelopeSplice.java:111-137`), which has two
  implementations:
  - the product's `ProgramFrames.Recorder` (`ProgramFrames.java:269-388`);
  - the judges' anonymous `Frames` in `BodyDriver.spliceHook` (`BodyDriver.java:453-525`).
- **A frame may carry a planned CTE** (`FramePlanner.Cte`, `FramePlanner.java:213-217`), made only by
  `FrameCtePlanner.cte` (`FrameCtePlanner.java:41-105`):
  - a relation frame of static schema: its plan;
  - a plain class frame: its extent rows.
- **Program road record**: `ProgramFrames.Frame` (`:54-65`); `readsAsCte()` = `cte.plan != null && (relationRooted ||
  extentRows != null)`.
- **Judges' record**: `BodyDriver.ExecFrame` (`BodyDriver.java:342-355`).

### Paste or reference, by road

| Road | Who decides | Rule | Unit counted |
|---|---|---|---|
| Product / program statement (incl. a test body's non-assert statements, a frame's eager run, its CTE) | `ProductStatements.inline` (`:230-245`) + `Recorder.again` (`ProgramFrames.java:302-315`, `pastes` `:248-260`) | First inlining pastes every frame (`Recorder.frame`, `:331-332`). If a frame with `readsAsCte()` is pasted MORE THAN ONCE in the inlined statement, the statement is inlined again with that frame read by reference (`:333-341`). Its definition goes into `Reads.definitions` and is attached MATERIALIZED ahead of the statement (`ProgramState.java:130-135`; `PlanMaker.java:645-647`; `FrameCtes.java:27-47`, `true` at `:38`). An inline `execute` is never a named frame, so it is always pasted (`:345-370`; inferred: `again` only iterates `asked` named frames). | ONE product statement's inlined tree, by identity of the chain |
| Host judge side | `BodyDriver.spliceHook.frame` (`:459-481`) | `verdictBatch` is null on the host, so it ALWAYS pastes (`:468-473`). Its frames never get a CTE either: `buildFrame` plans one only `eager && env.verdictBatch() != null` (`:408-409`), and `HostAsserts` never sets a batch. On the program, the frame is ALSO run at its let as a `Check` (`TestKinds.frame`, `:288-293`; `eagerRun` `:390-396`; `TestDoor.runsFrames()` default true, `TestDoor.java:79-83`). Sides are batched PER ASSERT into one statement (`HostSideBatching.java:16-26`): the chain is pasted in each side. | none (no count) |
| Database judge side | the same `spliceHook.frame` (`:474-480`) | With a batch and a planned CTE: ALWAYS by reference, first read included. `batch.defineFrame("frame_r", ...)` (`VerdictBatch.java:262-270`) defines it once per batch. Otherwise pasted. The frame is not run at its let (`DatabaseAsserts.runsFrames()` false, `:675-677`; `TestKinds.java:264-274`). | none per side; the frame is defined once per `VerdictBatch`, i.e. per SEGMENT (a new batch at each effect, branch or assertError: `DatabaseAsserts.java:177-178, 212-213, 247-248`) |

### Where the database judge fuses a body's asserts

- **Collection**: `DatabaseAsserts.plan` opens a `VerdictBatch` (`DatabaseAsserts.java:113-114`). Each assert's verdict
  statement is deferred into it (`AssertVerdicts.planDatabase(batch, ...)`, `:301`). At a segment's close the batch is
  planned (`close`, `VerdictBatch.plan`).
- **Fusion**: `fusedOf` (`VerdictBatch.java:802-811`) calls `Fusion.fuse(members, schemas, frames)` → `VerdictSql.batch`
  (`VerdictSql.java:809-`). That is ONE `UNION ALL` statement. Every frame a member references is hoisted ONCE at its head
  as `MATERIALIZED` (`:816-822`).
- **Budget split**: an over-budget group is halved (`withinBudget`, `VerdictBatch.java:783-795`). Each half is fused
  again with the batch's frames, so a frame is defined once per PART (inferred from `fusedOf` passing `frames` each time).
- **Databases that ignore MATERIALIZED**: ClickHouse (`ClickHouse.java:3353-3358`) and BigQuery (`BigQuery.java:193-197`)
  compute a WITH at each read. The frame CTE is not staged there: `stagedShared` only stages `__let` CTEs of product
  statements (`PlanMaker.java:741-743`). So on those two databases even today's reference is evaluated per read
  (inferred).

### The "second inlining"

- It exists only on the statement road (`ProductStatements.java:236-242`, `Recorder.again`).
- Its unit is one statement's inlined tree, so it already counts "per statement the database runs" for a product
  statement.
- It never runs on a side on this branch. 2A's C2 added it to sides counted PER SIDE (audit M2).

### Within-statement sharing by the lowering (a third mechanism)

- A chain pasted twice in ONE side or statement (same object) may be written once as a non-materialized `__let<n>`
  (`Lowerer.java:280-297`).
- Not when it is ordered, a union's serial order, or "bare": a planned frame's read is never shared (SharedRelations
  javadoc).
- The database judge writes every `__let` back in place (`BodyDriver.planValue` → `SharedRelationsInPlace.all()`,
  `BodyDriver.java:686-697`; `SharedRelationsInPlace.java` javadoc).

**Example: a frame read by two asserts is evaluated once today and twice if counted per side** (database judge):
```
{| let r = execute(|T.all()->project(~[a]), M, RT);
   assertEquals(3, $r.values->size());
   assertEquals('x', $r.values->at(0).a); }
```
- **Today:** `r` is a static-schema relation frame, so `buildFrame` plans its CTE (`BodyDriver.java:408-409`). Both sides
  reference `frame_r`, defined once (`VerdictBatch.java:262-270`) and hoisted once as MATERIALIZED in the one fused
  statement (`VerdictSql.java:816-822`). That is one evaluation, on DuckDB, Postgres and SQLite.
- **Counted per side:** each side reads `r` once, so each pastes the chain, and the one fused statement holds it twice:
  two evaluations, which can differ for `random()`, `generateGuid()` or an unsorted `limit`.
- This is measured on 2A: ladder golden `r09_twoAssertsOneLet`, "1 materialized CTE read twice → 2 scans"; `r12` three
  scans (2A record, "The ladder").
- **Host judge today, the same body:** one run at the let (a `Check` whose rows are dropped), plus one paste per assert's
  side statement (inferred from `TestKinds.java:288-293` and `BodyDriver.java:468-473`). So the host already evaluates it
  three times.

---

## 3. Pure's meaning (pinned sources, read)

Pure source root: `$PURE=/root/.cache/bazel/_bazel_root/e8817d619d2dbe75028d8b0114f08e2c/external/+http_archive+legend_pure_src/legend-pure-runtime`.

Interpreted (`$PURE/legend-pure-runtime-java-engine-interpreted/src/main/java/org/finos/legend/pure/runtime/java/interpreted/`):
- **Parameters are evaluated before the native runs** unless it defers: `FunctionExpressionExecutor.java:73` (defer flag)
  and `:75-81` (`params.collect(... executor.execute ...)`). `NativeFunction.deferParameterExecution()` is false by
  default (`natives/NativeFunction.java:35-38`). `Let` does not override it.
- **The let stores the evaluated value**: `natives/grammar/lang/Let.java:39-43` →
  `variableContext.getParent().registerValue(varName, value)`. A second registration of the name raises
  (`VariableContext.java:83-95`).
- **A read returns the stored value; nothing is re-evaluated**: `VariableExpressionExecutor.java:48` →
  `variableContext.getValue(varName)` (`VariableContext.java:50-54`).
- **Every statement of a function body runs in order, read or not**: `FunctionExecutionInterpreted.java:797-800` (the
  `for` over `expressionSequence`).
- So in legend-pure's interpreter a let is evaluated ONCE, AT the let, and its value is reused. A let nothing reads is
  still evaluated, so it CAN raise.

Compiled:
- `legend-pure-runtime-java-engine-compiled/.../natives/grammar/lang/Let.java:50-66` generates `final T _x = value`, a
  Java local initialised at the statement.
- Inferred: it is evaluated there once. Whether a lazily built collection value defers its work is not read.

legend-engine (`$ENGINE=.../+http_archive+legend_engine_src`):
- **Every allocation runs**: `ExecutionNodeExecutor.java:223-233` (`visit(AllocationExecutionNode)`).
- **But a relational TDS in an allocation is deferred**: `RelationalExecutionNodeExecutor.java:539-541` returns a
  `DeferredRelationalResult`.
- **The deferred result re-runs its SQL on each consumption**: `DeferredRelationalResult.java:48-53` (`accept` →
  `evaluate()`). Inferred: each statement that reads it runs it again.
- **A JSON URL is a FreeMarker template over the execution state's variables**:
  `StoreStreamReadingExecutionNodeContext.java:66-69`.

Lite's recorded departure: S129 (`docs/SEMANTICS_REGISTER.md:164`), the user's ruling of 2026-11-02. A read let is
evaluated where it is read, once per reader. An unread let runs at its turn, on the test door.

---

## 4. The one rule (inferred design, from 1 to 3)

### LETS

**Rule.** A statement and a side are each prepared in an environment of their OWN (a fresh map, as
`ProductStatements.env` makes). It holds exactly the lets that statement's text READS after inlining. "Read" has ONE
definition used for binding, seeding and comparison: free in the tree, graph-tree arguments, and a source URL's `${name}`
(the orchestrator's reading in the close-out plan, `a43541be`). Nothing is accumulated across statements.

**Unit:** per prepared statement. A side is one statement. Each member of a fused batch is prepared alone, so lets need no
batch unit.

**Evaluation.**
- An unread let is evaluated at its turn (Pure: `FunctionExecutionInterpreted.java:797-800`). That needs
  `LetPlanner.unreadAsStatements` on EVERY door, or the product door keeps its current answer as a register row.
- A read let stays "once per reader" (S129), unless frames or lets are materialized.

**Places that would change:**
- `BodyPlanner.inlinedSide` `putAll` (`BodyPlanner.java:213`): keep-all into the shared map.
- `PlanEnv` as the body's accumulator: javadoc `:30-32`; `of` `:58`; reference-sharing `with*` `:67-148`. And
  `BodyDriver.bodyEnv`/`ExecEnv.of` (`BodyDriver.java:41-50, 74-82`): one map per body.
- `ExecuteChainAssembly.chain` keep-all sink (`:540`) and `FramePlanner.chain` passing `env.queryLets()`
  (`FramePlanner.java:168-169, 205-206`).
- Its callers that write to the shared or statement map:
  - `BodyDriver.buildFrame` (`:396-397`);
  - `BodyDriver.spliceHook.inlineExecute` (`:488`, `:511`);
  - `ProgramFrames.Recorder.inlineExecute` (`:351`) and `relationalActivitySql` (`:385`);
  - `TestKinds.frame` → `ProgramFrames.consumed` (`TestKinds.java:279`; `ProgramFrames.java:141-148`).
- `BodyDriver.helperAssertRoot` (`:277`), `planHostSide` (`:712`), `planBare` (`:758`); `BodyPlanner.sideBody`/`bare`
  (`:192-198, 429-438`).
- `ProductStatements.prepared`'s two filters (`:153-164`) against `ProductStatements.seeded` (`:395-404`). Two definitions
  of "read": `FreeVars.ofBodyReadingTrees` (`FreeVars.java:133`) vs `FreeVars.ofBody` (`:123`).
- `JsonSourceFrame.substituteUrlParams` (`:52-73`): a `${name}` must count as a read.
- The resolver's binder renaming over the map's keys (`StoreResolver.java:235-249`).
- `RootComparison.asking` (`RootComparison.java:283-288`) and `ProductStatements.java:425`.
- The asserts' let loops and branch reuse: `HostAsserts.java:141-180, 247-251`; `DatabaseAsserts.java:128-170, 207-210`.
- `TestPlanner.withUnreadLets` (`:77-82`), the only caller of `unreadAsStatements`.

### FRAMES

**Rule.** A frame is evaluated at most once PER STATEMENT THE DATABASE RUNS. Within one sent statement, a frame read more
than once is one MATERIALIZED CTE (staged where the dialect inlines a WITH), and a frame read once is pasted. It is
counted over the whole sent statement, after composition:
- a product or program statement;
- a host side-batch statement (one per assert);
- a fused verdict statement, or each budget part of it.

The frame's CTE must be planned on every road, so the host is not left with frames that have no CTE. This is legend-engine's
behaviour for a relational TDS let (re-run per consuming statement). Pure's once per body would need staging the frame at
its let (a temporary table, as `STAGED` does) or a single statement. Inferred cost: not measured.

**Places that would change:**
- `ProgramFrames.Recorder.again`/`pastes` (`:248-260, 302-315`) and `ProductStatements.inline` (`:230-245`). The count is
  made on one statement's inlined tree, before the judges compose sides, so it would have to move to (or be repeated at)
  where the sent statement is assembled:
  - `VerdictBatch.fusedOf` (`:802-811`) and `VerdictSql.batch` (`:809-822`);
  - `VerdictBatch.withinBudget` (`:783-795`);
  - `HostSideBatching`/`HostSideBatch` (per assert);
  - `ProgramState.lowered` (`:130-135`); `PlanMaker.stagedLet` (`:645-647`).
- `BodyDriver.spliceHook.frame` (`:459-481`): today it always pastes on the host and always references on the database
  judge.
- `BodyDriver.buildFrame` (`:408-418`): a CTE only under a verdict batch. The same place feeds the `FrameRead` census.
- `TestKinds.frame`/`cte` (`:261-299, 401-410`) against `FrameCtePlanner.cte`'s second lowering through
  `FramePlanner.bareLowering` (`FramePlanner.java:63-66`). Two lowerings of one CTE.
- `VerdictBatch.defineFrame` (`:262-270`); `FrameCtes.attach` (`:27-47`).
- `PlanMaker.stagedShared` (`:740-`): stages only `__let`, not `frame_` CTEs, and never the verdict batch.
- `Lowerer` shared relations (`:280-297`) and `SharedRelationsInPlace` on the database judge (`BodyDriver.java:686-697`):
  a third, within-statement mechanism the rule must name or absorb.
- The host's eager run at the let (`TestKinds.java:288-293`): an extra evaluation the rule must keep (Pure runs it there)
  or count.

Not read: how the split rung's keyed or unspelled members (`VerdictBatch.java:498-561`) attach frame definitions.
