# Build B: the audit's fixes (2026-12-04)

On `claude/build-b-one-step-f4703r`, after `8b28d15`, as further commits (no squash). The audit:
`claude/c07-wip-z7trsb`, `docs/records/edition-homework/spikes-2026-12-03/audit-build-b.md`.

## The numbers

| | base (`claude/spike-baseline-f4703r`) | build B with the fixes |
|---|---|---|
| `OneSeamLedgerTest` hooks / call sites (the old measure) | 33 / 297 | 31 / 287 (unchanged by the fixes) |
| Corpus DuckDB pass / fail / skipped | 2277 / 279 / 7 | 2277 / 279 / 7 |
| Corpus H2 | 2148 / 414 / 7 | 2148 / 414 / 7 |
| Rosters, `judge-host.tsv`, per-test statement origins | | identical, both lanes |
| Moved answers | | ONE a lane, as before: `testAdjustDateTranslationInMappingAndQuery`, now "SQL dialect for database type 'DB2' is not implemented yet". New in the fixes: lite's read QUERY door refuses a query whose let binds a plan handle nothing reads (S427's sentence; the base answered it) |
| Guards (all five targets), focused round | | all pass; focused round 42 / 42 |
| PCT | | not run: the fixes touch lite's door only in the let pass (the point's reuse of an answer does nothing on lite's door, where no handle is ever answered) |

**The ways into the step** (`AfterInlining#statement`, ONE call, in `StepAfterInlining#afterInlining`): three roads
call the point from outside its class, `ProductStatements#prepared` (the statement road), `BodyPlanner#stagedSide`
(the side road), `BodyPlanner#stagedRoot` (a helper's assert root); and a let's turn reaches it through the class's
own `atALetsTurn`, from `PlanMaker` (the program road) and `ProductStatements#prepared` (`atUnreadLets`, the whole-body
road). The ledger follows one wrapper level, so it counts the three and the call (4) and does not see the let's turn's
two callers.

**Pending the user's word** (each marked in its pin, none ruled):
- `JavaEvalLedgerTest` `edge/EnginePlans` 770 -> 806 -> **811**: the seed-SQL and handle answers moved in, then (the
  fixes) a handle's arguments bound through the lets (P4) and `planToString` reading through an answered handle.
- `LiteralJoinCensusTest` `edge/EnginePlans` 0 -> 1: the seed CSV folded through the let prefix by the step.
- `CoreContractLedgerTest` count 9 1366 -> 1367 (pending); count 5's doors 240 -> 241 (pending) -> 240 (a shrink in
  the fixes: by the change `ProductStatements#env`, now also the planner's). The lists NOT READ.
- `TypedPlanHandleRows`, a new permitted variant of the sealed typed tree (marked in `TypedSpecChildrenTest`, the one
  guard that names it; no guard pins the tree's count).

## The fixes

1. **P1, the let pass.** `PlanMaker`'s whole `ProductStatements.prepare` (its result thrown away) is gone. A let that
   binds a plan handle that NO later statement reads (transitively: a let read only by an unread let is unread) hands
   its plan handles, their arguments bound through the lets, ALONE to the planner's one point at the let's turn
   (`StepAfterInlining.atALetsTurn`), on both roads that plan a let: the program road (`PlanMaker`, at the let's turn)
   and the whole-body road a read query takes (`ProductStatements.prepared` with no statement mark,
   `StepAfterInlining.atUnreadLets`: its inliner drops such a let -- the audit's P1 was right in substance but not in
   place: the pre-pass sat on the program road alone, so lite's read query door still ANSWERED such a query on the
   build; the new test failed until this road was added). The product refuses by S427's sentence; a let that IS read
   reaches the step where it is read, as before, never twice. **One answer a handle**: a handle the point already
   answered, met again as the same call, is handed the answer node the step itself returned (the planner mints no typed
   node: invariant 7's rule), which the staging walk leaves standing; so a compatibility door builds a handle's plan
   once on a road (a handle whose plan the step could not build is asked again). Errors at a compatibility door: the
   unread let's handle is computed on the planner's road at the let's turn and its error raised there; the judges' let
   handling (`registerHandlesIn`) is unchanged (it hands no handle; a read let's handle is computed in the judge's side
   where it is read, its error that assert's). A mapping error in an unread let refuses the body at planning, as the
   base's judges did (register S393; `anUnreadLetsPlanHandleAtTheHarnessIsTheBases`). NOT done as asked: HOLDING an
   error the base held "at its turn" (`Failures.atItsTurn`: a data error, a compile error stating RUNNING) for an
   unread let's handle: the planner's road has no held failure, and the judges' plan rows are their own
   (`BodyDriver.ExecEnv`), so computing it in the judges as well would compute it twice. No plan-model error of that
   kind is known. S427's text in `docs/SEMANTICS_REGISTER.md` is the base's again.
2. **P2: no refusal lost.** A plan handle only inside an `assertError`'s function: refused by S427's sentence under
   every judge on lite's door (never taken for the error the assert expects); at the harness its plan is built as the
   same handle's anywhere (`aPlanHandleOnlyInsideAnAssertErrorIsRefusedOnTheProductAndPlannedAtTheHarness`). Not run on
   the base.
3. **P3.** A handle met at one place with different arguments, the plans differing, is refused BY NAME
   ("executionPlan written at <scope> is met with different arguments (a function that calls it inlined at two calls,
   or an assert over a list unrolled per element), and the two plans differ: ..."; `NotImplementedException`); the
   same call answered two ways stays an internal error (a step's bug). Can keying by position still be wrong, not
   refused? Only where the resolver's registrar meets a handle the point never met at a place another handle answered:
   no road does that today (every road into the resolver passes the point first); nothing guards it.
4. **P4: fixed.** The edge binds a handle's arguments through the lets before it builds the plan (as
   `registerPlanRows` did); the call is put back as written. Its test (`aPlanHandleOverALetBoundFunctionIs...`) does NOT
   bite: in that model the storeless runtime's mapping error comes first with or without the binding (checked by
   removing the binding). The fix is by reading.
   **P5: a plain statement.** `TestKinds` reads an effect's DDL texts from the prepared map's source where it is a written
   collection; where the preparation leaves no written collection the body is refused ("an effect under an expression
   of another kind") where the base wrote the texts from the statement as written. Which bodies: an effect mapped
   over a DDL collection the planner rewrites into something other than a literal collection; none in the corpus.
5. **The vector rule**: `VectorRuleTest` (a quantified assert over a plan handle is unrolled; a plain one keeps the
   vector form); it fails with the two conditions removed (checked).
6. **`thePlanHandlesScansLetTheRawSqlRefusalThrough`**: the raw-SQL check must stand in the catch's handler (after
   every line its try block reaches). The rethrow itself is not checked: a `throw` is an instruction, not an access, and
   ArchUnit imports no such fact.
7. Notes: `OneSeamLedgerTest` (Routine RETYPED to a JDK function type the measure does not count; who passes what into
   `NativeDispatch.stage`; three ways in, named); `StepAfterInlining`/`AfterInlining` docs name the three ways; the core
   contract's note (no `EffectfulMap#map`; the lists still NOT READ: the base's lists are not in this session to diff).
8. `TypedPlanHandleRows` marked PENDING THE USER'S WORD where a guard names it (`TypedSpecChildrenTest`; no guard pins
   the sealed tree's count); `SystemArchitectureTest`'s `StepAfterInlining#REFUSING` row noted as a rename.
9. Stale names fixed: `OneSeamLedgerTest:89`, `HookLambdasTest:192`, `PlantedLowering:111`, `EdgeOnlyMembersTest`'s lead
   comment, `RoutineCall`'s javadoc.
10. `AGENTS.md` untouched; no roster under `spec/` touched.
