# Second audit of build 3's fixes (a5406b38 Y .. 0beacdea), worktree /home/user/ll-audit-b3f

Ledger pins checked by replicating the counting rule (JavaEvalLedgerTest.surfaceDrift: strip /* */ and //, count non-blank):
SqlTextAtTheDoor 864, FramePlanner 167, BodyDriver 490, BodyPlanner 290 -- each equals its pin.

## F1 -- DONE
- UpstreamPlans.check, NoUpstreamPlans.check (+bindsAPlanHandle), EnginePlanTexts.check, TestPlanner's call: deleted (176f8d05).
  No reference left but comments. Guard rows shrunk: OpenClassMembers member, SystemEditionReads row, EdgeSeparation entry,
  OneSeam UpstreamPlans 5->2.
- Remaining UpstreamPlans: engineSeedSql, engineSeedSqlFromRecords; reached only from testplan.SeedSqlForms:38 and :56
  (through upstream(env) :62, env.options().upstreamPlans()). Still a by-door hook (NoUpstreamPlans.NONE refuses, compat answers),
  called from the test runner -- a known remainder, not a seam of the table.
- GAP (F1a): PlanHandleOnLitesTestDoorTest (test-runner) pins only Y's TYPE refusal. All four shapes are refused at TYPE, so the
  test never reaches the code F1 changed. Without Y (176f8d05's own message), all four are refused by the body-class rule
  ("no class admits the body [declares-test-data,last-query]") -- also before the planner. So no test on lite's test door
  reaches StepAfterInlining/the resolver for a handle in either world. A shape the body classes admit (an assert over
  execute(PLAN,[],[]).values) would.
- DEFECT (F1b): the test's javadoc says that without Y "the values of an executed plan are its query's rows, and the three other
  shapes are refused by the same sentence where the planner meets them"; the commit message says without Y all four are refused
  by the body-class rule. They contradict; the commit message's is the measured one (the model declares testDataSetupCSV).
  The javadoc is the revert instruction for Y: fix it.

## F3 -- DONE as one function; one reading only where the lets survive; one sentence made worse
- FramePlanner.executedPlan(execute, letPrefix) is the one predicate; chain (:132), relationRooted (:98) and
  StepAfterInlining.refuseAny (:71) read it. checked(body) passes body.subList(0,i) as the prefix.
- Residual (F3a, low): a BUILD bound by a let is accepted by the predicate, but wherever that let statement survives into
  checked's body, refuseAny meets the executionPlan call in the let's own value first and refuses it (noValueOfTheCores). So
  the predicate's let arm for the build is reachable in the refusal only after a frame has consumed the let (product path:
  inliner/frames remove it; GeneratedTestDataProgramTest's let-bound plan passes that way). The outcome is the same sentence
  either way, so I found no shape answered on one road and refused on the other, but "leaving exactly that build unrefused" is
  true only where the let was consumed earlier. No test pins a let-bound build reaching checked.
- Inside a lambda/map/if: refuseAny recurses with the OUTER prefix; an in-place build under execute is skipped, then refused by
  the resolver's executionPlan case if no frame plans it: same sentence, same as before F3. No path to lowering found.
- Answers changed: nothing newly answered. In-place build with NON-EMPTY values: before, chain's own wall "plan-execute:
  parametersValues binding pending (the values-binding cut)"; now S427's sentence, from the refusal (earlier) or chain.
  relationRooted now null for it, so the test runner's body-class rule may refuse first ("the program road does not plan this
  body"). Same exception type (NotImplementedException).
- DEFECT (F3b, medium): that new sentence is untrue for the shape. S427's sentence says the functions "are not a user's to call:
  legend-engine refuses a query or a model that calls one ... and so does this door". At legend-engine's and legend-pure's doors
  executionPlan IS admitted (Y's ENGINE/PURE arms) and legend-engine runs a plan with parameter values; lite simply does not bind
  them. A lite gap is now worded as a ruled refusal (S427 covers "the user/product path", not a harness test executing a plan
  with values). Keep a sentence of its own (the old wall's meaning), or put it to the user. No corpus test reaches it (author).

## F6 -- DONE (pins exact), but pins Y
- PlanHandleOnLitesDoorTest: ModelException, exact class, Phase.TYPE, NativeFn.NOT_A_USERS_TO_CALL. Would fail if the refusal
  changed. With Y, the product door's PLANNER refusal (NotImplementedException) is pinned exactly by no test on lite's door;
  ProductStatementsTest/ProductStatementsEdgeTest/BodyRouterParityTest still match a fragment.

## F7 -- DONE
- UpstreamDdlTextsTest: five tests, each would fail with its subject broken (text replaced; computed args exact message; let
  args exact message; set-up: two CStrings; helper: TypedUserCall left, planBody throws exact NOT_A_USERS_TO_CALL). Unit-level:
  calls UpstreamDdlTexts.answered directly, not through HarnessDoor's install (one call per door not exercised here).
- The let and helper tests pin a narrowing (answered after inlining before Z; refused now) -- first audit's F8, still unruled.

## F4 -- DONE; F5 -- DONE (one item deferred)
- NOTE: floatLiteralKind no longer listed deleted (live: PlanEnv:77); count five, plus FirstDayOfWeek "beside them" (six move to
  not offered in all -- the sentence reads as five; say six or say it plainly).
- EngineText InListTempTables/inListTempTables deleted, no reader left (only a historical comment in core-layers.txt:51).
  Javadocs fixed (EngineText, Seeds.ddlTextSource, UpstreamPlans/NoUpstreamPlans headers, EnginePlanTexts.check gone).
- NOT DONE (deferred to the user, said so): NativeFn.NOT_A_USERS_TO_CALL "and so does this door". Also stale: NativeFn:37-40
  javadoc says the sentence is read by the planner's step and the resolver; it is now thrown by three more places (chain via
  refusal(), PlanHandles at TYPE).

## F2 -- DONE for the named errors; the row is wrong for the branch as it stands (Y)
- S427 lite cell no longer cites planner.AfterInlining or the harness answering. No new RULING wording: the ruling cell is
  unchanged; the quotes cited ("Okay we can delete the second PlanGen", "Yes to the first two") are earlier rulings.
- DEFECT (F2a): the cell was rewritten AFTER Y and does not describe Y. On this branch: executionPlan is refused at TYPE in
  lite's edition (ModelException), not "when it is planned"; "the plan an execute runs, planned as its query ... on every door"
  is false on lite's doors; "STILL DIFFERENT: the compile route accepts a model whose function calls one" is false for
  executionPlan (PlanHandleEditionTest: compileErrors refuses the body). Add Y as PENDING in the cell, or keep the cell
  Y-free and say so.
- Unruled narrowing written as fact: "refused by name there where its arguments are not written literally" (toDDL via a let or
  a helper at a compatibility door, answered until Z). A difference from legend-engine at its own door; no row rules it.

## Y (a5406b38) -- correct by the edition rule; not cleanly revertable alone
- compiler.spec.edition.PlanHandles.admit: reads the edition only there; switch over LITE / PURE,ENGINE, no default; LITE throws
  ModelException(TYPE, builtin.NativeFn.NOT_A_USERS_TO_CALL), the same constant the planner (StepAfterInlining.refusal) and
  StoreResolver:660 throw. builtin is already a dependency of the edition package (PureOnlyTexts imports builtin.Pure); allowed.
- Called in Typer.doorsOwn (:405) beside PureOnlyTexts.admit, same reach (all native calls with a definition; the
  litesOwn->LITE override at :367 is for comparisons only). Bodies: refused only when typed, like PureOnlyTexts (lazy G; eager on
  compileAllBodies/compileErrors routes) -- so lite's compile route now refuses a model whose function calls executionPlan.
- Inconsistency for the user: in lite's edition executionPlan is refused at TYPE (ModelException) while toSQLString,
  planToString, the DDL generators and planTestDataGeneration are refused at planning (NotImplementedException) -- one sentence,
  two exception types and phases.
- Re-pointed tests: BodyRouterParityTest (retyped in PURE, expectations unchanged: honest); DatabaseHalfDe5Test (PINNED BEFORE
  said: honest); ElementConsumptionTest (PINNED BEFORE said, but the claim that "the same analysis is held ... by
  BodyRouterParityTest's handed body" is half true: BodyRouterParityTest checks only systemRouted==false; consumedElementLet(0)
  and !elementOnlyLet(1) are pinned nowhere now) -- F-Y1.
- No guard row moved; PlanHandles is a new edition row (pending), held by no finish-line or registry row (PureOnlyTexts has a
  OneEditionFinishLineTest row C08).
- Revert alone: NOT clean. Beyond d10f2094's parser lines (which the message names), a revert also breaks PlanHandleOnLitesDoorTest
  (F6 pins ModelException), PlanHandleOnLitesTestDoorTest (F1, same), and 1b5a7116's floor 3405 and its HISTORY line (built on
  3402; becomes 3399). Each of those must be edited with the revert.

## d10f2094 / 1b5a7116 -- guard numbers
- Parser floor 3396->3402 (Y: six model elements) and 3402->3405 (F7's two functions and a store; F1's model a duplicate):
  plausible and dated; standing word "parser bumps are always okay".
- Intrinsic 841->843: message says stale "between a5542f5b and d0dd56e: X, Z and the two merges"; the two natives come from
  0784e1c7 (C10/C11, dateTimeTextAsPure, formatAsPure), an ANCESTOR of a5542f5b: stale before build 3 began. The attribution is
  wrong (the record must say so; the message cannot be edited).
- native-claims.tsv: planTestDataGeneration's owner column lost PlatformTypes (now empty) -- consistent with the deleted constant.
- Shrinks (JavaEval FramePlanner 172->167, DialectBoundary EngineText row, EdgeSeparation, OneSeam 5->2): each dated, measured
  values match.
- Merge 9bb12d0f, SqlTextAtTheDoor 865->864: the note says both "measured on the merged tree" and "not yet measured by the guard
  here"; my count of the merged file is 864, so the pin is right; the note's last clause is stale.

## Hidden-switch checklist (main code of these commits)
1. New interface/abstract/function-typed member: none (PlanHandles and executedPlan are static).
2. Flag: none new. executedPlan returns @Nullable from the typed tree, not door data. The edition switch is inside
   compiler.spec.edition (the one allowed reader).
3. instanceof of a compat-only type outside compat: none.
4. "what am I": none.
5. Name comparisons: `"plan".equals(g.flavor())` still at StepAfterInlining:59 -- first audit's F3, NOT in the fix list, not
   done. PlatformTypes.EXECUTION_PLAN FQN compares now in five places (noValueOfTheCores, executedPlan, relationRooted via it,
   StoreResolver:658, PlanHandles:31): a platform identity, not a door; acceptable.
6. Catch-continue / default / assume-if-absent: none; executedPlan's `args().size() > 1` treats a missing values argument as
   none (the native has one 3-arg signature: harmless).
7. Guard rows: all moves shrinks or the parser floor rising; no rule loosened.

## Not in the fix list, still open
- First audit F10: AGENTS.md:214 (the fifth seam's hook planner.AfterInlining, deleted) and :220 (StepAfterInlining.REFUSING,
  deleted) are still false on the branch. AGENTS.md is the user's: put the edit to them.
- First audit F8: toDDL via a let or a helper at a compat door no longer answered -- unruled.
