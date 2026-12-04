# Audit of build 3 (X=4bd7d544, Z=c2591392) -- findings as found

## F1 (A line 1/4, B, C) -- a by-door switch on plan handles is LEFT: UpstreamPlans.check
- test-runner/.../testplan/TestPlanner.java:54 `options.upstreamPlans().check(typed)`.
- NoUpstreamPlans.check (NoUpstreamPlans.java:38-56): refuses ANY executionPlan call anywhere in a test body, the one an execute runs included (bindsAPlanHandle has no peel exception).
- compat.EnginePlanTexts.check: empty ("Every body is admitted: the harness answers what its tests call" -- now false: it answers nothing).
- So an executed plan's .values in a TEST BODY: refused on lite's test door (TestExecution, NONE), answered with rows at the compat doors (HarnessDoor, EngineProjectAudience). The `handles` flag was deleted from StepAfterInlining but its distinction survives as this hook's two implementations. Contradicts "same on every door, no which-door parameter". Also inconsistent inside lite: the query door (Execution.run) answers it (PlanHandleOnLitesDoorTest), the test-body door refuses.
- `check` is now redundant but for that difference (StepAfterInlining.checked + StoreResolver refuse every non-peeled handle on every door). Fix: delete UpstreamPlans.check and both implementations (and TestPlanner:54) -- or put the lite-test-door refusal to the user. Untested: no test runs an executed plan through TestExecution.

## F2 (D/F/H) -- register row S427 not brought up to date
- docs/SEMANTICS_REGISTER.md:287 still says the harness's doors install a step after inlining (compat.EnginePlanTexts) that answers these functions "as before", and cites planner.AfterInlining.refusal. Both false since X/Z. No register row for the four (five) tests that become "not offered" (the plan's build 3 asks for one). Register untouched by X and Z.

## F3 (A line 6) -- a label comparison moved INTO the core planner
- core/.../planner/StepAfterInlining.java:52 `call instanceof TypedTestDataGen g && "plan".equals(g.flavor())` -- moved from the deleted edge/TestDataPlanText.java:31 into the core. The label is the type-checker's (GenerateTestDataChecker.java:89), not a door's, so not a flag; but it is a NAME comparison selecting behaviour in the planner (line 6). Same pattern pre-exists (BodyClass.java:1070, GeneratedTestData.java:92). Fix: refuse planTestDataGeneration by its native id (it is a TypedNativeCall at the typer: Typer case PLAN_TEST_DATA_GENERATION) or give the node a typed kind; or put to the user.
- StepAfterInlining.java:51,64-66: PlatformTypes.EXECUTION_PLAN / EXECUTION_PLAN_EXECUTE FQN comparisons: name comparisons, the same as FramePlanner.chain:77-80/119-124 and StoreResolver:657-660 -- a platform function's identity, not a door; acceptable but they are three copies of one rule (see F4).

## F4 (B) -- "the plans the peel consumes": two copies of the rule, not one shared rule
- Refusal skip: StepAfterInlining.java:64-76 -- execute(...) whose arg 0 IS literally an executionPlan(...) call.
- Peel: FramePlanner.chain:116-145 (and relationRooted:77-84) -- arg 0 through Lets.bound(letPrefix), parametersValues must be [] (else its own NotImplemented "plan-execute: ...").
- They differ (let-bound plan; non-empty values). The resolver backstop (StoreResolver.java:653-660) makes the leftover case the same S427 sentence on every door, so no door difference; but the "shared rule" the brief asks for is not there. Fix: one predicate (e.g. FramePlanner.peeledBuild(ec, letPrefix)) read by both.

## F5 (D/F) -- the note is not quite true
- docs/records/engine-plan-generator-NOTE-2026-12-04.md lists `PlanEnv.floatLiteralKind` as deleted: it is live (PlanEnv.java:77; read by BodyPlanner:165, ProductStatements:419). Only the edge's call went.
- Says "the four" tests become not offered; c66d672c (build 3's own record, before Z) says FIVE. Not updated in Z.
- "EnginePlans (1,044; 98 kept)" true after Z (98 lines); X's commit says 128 (fine, Z cut more).
- LAST COMMIT a5542f5b: ancestor of X, on pushed origin/claude/build-sqltext-f4703r (and c07-wip): TRUE.
- Section 1 (product route PureV1Routes): X and Z do not touch PureV1Routes or its tests/goldens: TRUE.

## F6 (D) -- dead code and stale text left
- core/src/main/java/com/legend/edge/EngineText.java:28-44 `InListTempTables`/`inListTempTables(type)`: no reader left (its readers PlanEnvelope/InProtocol deleted); tools/deps/core-layers.txt:51 comment (edited by X) still says "the plan's envelope writer passes in".
- EngineText javadoc :8-13 names `PureText.engineText/enginePlanText` (absent).
- compat/EnginePlanTexts.check javadoc "the harness answers what its tests call" (false); UpstreamPlans/NoUpstreamPlans headers still "PLAN-TEXT HOOK"; Seeds.ddlTextSource javadoc (Seeds.java:~120) still says "the tests' harness's step after inlining spells it".
- NativeFn.NOT_A_USERS_TO_CALL ends "and so does this door" -- now said at every door incl. the harness's.
- MappingDefinition$EnumColumn facts still written by the normalizer, read by nothing (acknowledged in EdgeOnlyMembersTest as a follow-up).

## F7 (C) -- PlanHandleOnLitesDoorTest pins a fragment, not the sentence
- refusedByName: assertThrows(Throwable.class) + message contains "are not a user's to call". Should pin NotImplementedException and NativeFn.NOT_A_USERS_TO_CALL exactly. Four shapes = the brief's four. Query door only (Lean.established -> Execution.run); no test on the test-body door (see F1).

## F8 (E) -- UpstreamDdlTexts
- compat/UpstreamDdlTexts.java: typed program -> typed program, plans and runs nothing; text from the compiled store via EnginePlans.ddlText (model only). Installed: HarnessDoor.Edge.COMPATIBILITY marks (HarnessDoor.java:361-366, called once from admittedBody:157-158, which also admits set-ups via PureTestRunner.runSetup:237) and EngineProjectAudience.admitted:62-67. One call per door.
- Walks only the body as written: a call inside a user helper (TypedUserCall's callee body), or whose arguments come through a let/variable, is no longer answered (was answered after inlining) -- now refused by name (unreadable at the door, or StepAfterInlining.checked after inlining). A semantics shift; lanes are the author's claim, not verified here. assertError's arguments skipped (same as the old step).
- Seeds.ddlTexts: a generator left -> refusal by name (Seeds.java:150-153). OK.
- No unit test of UpstreamDdlTexts (unreadable refusal, let, set-up); covered indirectly by DeclaredQuotedTableH2Test and the corpus.

## F9 (G) -- guards
- Shrinks, each dated: OneSeam (Routine row gone, AfterInlining 6->5->gone, SqlRewriter gone, UpstreamPlans 7->5), JavaEval (EnginePlans 770->75->57, BodyPlanner 291->290, PlanText row gone), SystemJavaEval BodyDriver 508->497->492->490, CoreContract members 1377->1368(->1369 merge)->1367, OneEquality OUTSIDE rows gone, SqlFnSorted's both-sides map gone (its edge writers deleted), Hook*/Edition* rows of the step gone with their planted bites (FACET_PLANTS Step), FinishLine C07 -> DOOR_INPUT gone, GuardNamesExist "held deleted" anchor added for it.
- Growths, PENDING marked: CoreContract TEST_ONLY_DOORS 250->254 (X; merged 253); SystemJavaEval compat funnel register + UpstreamDdlTexts.java (Z). Reasons given are true as far as read.
- Floors lowered (both guard a blind scan): OneEqualityGuardTest 1,080->1,060 (scan 1,087->1,072 measured; margin 7->12); OpenClassMembersTest reads 80->15 (X, measured 21) ->10 (8da3fe58, measured 13). Each follows deleted files; dated; acceptable, though the second floor now sits close to its measure.
- Parser ratchet own_corpus.matched 3400->3395 (X: InCollectionSpliceRefusalTest's five model elements) then ->3396 (8da3fe58: one model of the merged builds). A floor going down: dated, measured, reason true.
- ArchitectureTest: registerPlanRows dropped from the scan list (subject deleted; comment says the rule was red since batch A); metamodel-channel pattern narrowed to AggAwareActivities (exists). No rule left matching nothing found.

## F10 (H) -- AGENTS.md made false, not edited (only the standing-docs row for the note was reworded in X)
- line 214: the goal table's fifth row (planner.AfterInlining / StepAfterInlining as its call site) -- the hook is deleted.
- line 220: `StepAfterInlining.REFUSING` named as a do-nothing hook implementation -- deleted (NoUpstreamPlans.NONE still exists).
- lines 238-245: the amendment's item 1, "the fifth place is the planner's one step after inlining", and line 253 "exactly ONE of the five places".
- docs/SEMANTICS_REGISTER.md S427 (F2). I found no plan-text or DDL sentence in the print rule or text rule.

## VERDICT: ready with fixes (F1 first; it is a by-door switch the brief said would be gone).
