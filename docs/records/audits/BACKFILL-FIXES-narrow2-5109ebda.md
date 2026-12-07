# Independent audit: claude/build-audit-backfill-f4703r, db52f073..5109ebda (the narrow audit's fixes)

Auditor: an independent subagent, given the range, the narrow audit of db52f073 and the rules, not the author's
conclusion. Read only: no Bazel run, no tracked file edited. Line numbers are at 5109ebda.

Range: 6 commits, no merges. Main code is +55 / -30 in 4 files: HarnessDoor, PlanningOptions, JsonEmission and
ServiceTestRunner (a comment only). 10e4aeab..5109ebda changes the register, BUILD.md and FrameBoundaryTest's javadoc,
so the last round the record reports (10e4aeab) covers all of the code.

## Verdict: land after fixes

There is no blocker. The fixes do what they claim. One SHOULD-FIX: the sibling JSON envelopes still lose a dynamic
pivot's columns silently. Fix it with one move, or record it as a definite known wrong answer.

## BLOCKERS
None.

## SHOULD-FIX

### S1. Two sibling JSON envelopes still drop a dynamic pivot's columns silently (question 2)
- **Where:** `core/src/main/java/com/legend/lowering/JsonEmission.java:77-107` (`result`, the `TypedJsonResult`
  envelopes) and `:154-155` (`columns`, which both envelopes share).
- **Why:** the new refusal (`:120-128`) sits in `resultValue` alone. `result` builds its keys from `rel.outputs()`
  through the same `columns()` helper. For a pivot, those outputs are the type's static columns only
  (`Pivots.java:113`, `lw.outputsOf(pv.info())`), so they never include the generated columns.
- **The typer lets it through:** `TdsJsonChecker.check` (`TdsJsonChecker.java:58`) turns away only a late-bound schema
  (`rt.isLateBound()`). A pivot that still carries its templates passes.
- **Failure scenarios** (DuckDB, by reading, not run):
  - `#>{s::DB.T}#->select(~[ID, NAME])->pivot(~NAME, ~[n: x|$x.ID : y|$y->plus()])->toJSON()` answers
    `{"columns":[],"rows":[{"values":[]},...]}`.
  - The same pivot through `tdsToJSONKeyValueObjectString` answers `[{},{}]`: one empty object per row.
  - With a group column G, both keep G and drop every generated column.
  - The KV kind's `tdsValue` branch (an `execute(...).values` cast to `TabularDataSet`, schema null) reaches the same
    helper.
- **Severity:** this predates the range and the build. No test pairs a pivot with `toJSON` or
  `tdsToJSONKeyValueObjectString`, so no answer is pinned.
- **The record understates it:** BUILD.md:319 says the defect "may stand ... not measured". The code shows both paths
  are reachable.
- **Fix, preferred:** move the refusal into `columns()`, the one helper both envelopes call. That closes the whole class
  in one place, as `ProductRelationText.columns` already does (`ProductRelationText.java:243-249`, same condition, same
  wording).
- **Fix, if deferred:** rewrite BUILD.md section 5 to name the two reachable paths as known wrong answers, so they read
  as lost data, not a maybe.

## NITs

### N1. The "one definition" tie test is now a tautology, and it does not cover the options a door actually makes (question 1)
- **The tautology:** `HookRulingTest.java:181-186` compares `door.judge(null)`, which is
  `allowing(ExecuteOptions.NONE).judgeMode()`, with `door.dressed(NONE, harness).judgeMode()`, which is `allowing(...)`
  over the same NONE with only style and plan text changed. Both sides are the same derivation, so the test cannot fail.
- **A second statement of the judge remains:** the options a compatibility door actually makes,
  `door.options(harness, recorder, stores)`, are built on `Edge.COMPATIBILITY.base` (`HarnessDoor.java:358`), which is
  `ExecuteOptions.recording(...)`. `recording` asks for HOST itself (`ExecuteOptions.java:122`, main code).
- **Today:** the two agree. Every harness caller also re-asks the judge afterwards (`PureTestRunner.java:344`
  `judgedAs`, `ChannelB.options`), so no run is affected.
- **Scenario:** a one-word change to PURE's allowed set (to `allOf`) would make `judge(null)` answer BOTH while
  `door.options(...)` plans HOST. Nothing would turn red.
- **Fix:** tie `judge(null)` to `door.options(harness, new RawLedger.Recorder(), DataStores.none()).judgeMode()`. Or say
  in the record that `recording`'s HOST is the one remaining second statement.

### N2. The floor comment and the record name one deleted read; three went (question 3)
- **Where:** `OpenClassMembersTest.java:252-255` and BUILD.md:428.
- **What went:** the 9th constructor argument held `JudgeMode.BOTH` (LITE) and `JudgeMode.HOST` twice (PURE, ENGINE). All
  three were edge reads of `testplan` (`ArchitectureTest.plannersPackage`).
- **The count fits:** at least 11 at db52f073 (the `> 10` floor passed in round 2), 9 now.
- **Fix:** the comment should say "HarnessDoor's judge argument (one BOTH and two HOST reads)".

### N3. A residual call-order dependence, loud rather than silent (question 1)
- Options that already ask for a judge X fail on `withJudges(S)` when S does not hold X, even if a later
  `withJudgeMode(Y)` with Y in S would make them valid. The reverse order succeeds.
- No main caller does this. It is a refusal by name, never a silent answer.
- **Fix:** BUILD.md:445 should say "with no judge asked before" rather than flatly that call order no longer decides the
  outcome.

### N4. Stale javadocs on the default
- `ExecuteOptions.java:27` says "BOTH judges where the door allows every judge". The rule is now: BOTH where the door
  allows BOTH, and a refusal where it allows several judges but not BOTH.
- `PlanningOptions`' `@param judges` (`:18-22`) says options are "refused by name wherever they are made". A door's own
  judge is now refused where it is read.

### N5. `PlanningOptions.judgeMode()` is a record component accessor that derives a value and can now throw
- Record's documented copy invariant fails: `new PlanningOptions(..., o.judgeMode(), ...)` does not equal `o`.
- The derivation predates the range. The throw for a door allowing `{HOST, DATABASE}` is new.
- No code copies the record generically today, so nothing breaks.

### N6. The new refusal's placement and wording
- **Placement:** it sits in lowering. Its two siblings, the class-rooted refusal and the "SQL is not written" refusal,
  are in the planner, `ProductStatements.wholeResult` (`:250-262`). Lowering already does this elsewhere
  (`ProductRelationText`), so this is optional.
- **Wording:** the condition (`dynamicColumns` not empty) also matches late-bound raw-SQL grids
  (`Type.RelationType.lateBound()`, `Overloads.java:241`) and erased rows. The parenthetical names only a pivot.

### N7. Register row S486 does not list the new refusal
- S486 lists the other whole-Result refusals: the class-rooted one, and CSV and Arrow.
- A pivot whose columns nothing names is now refused too, where Pure answers.
- **Fix:** one clause in S486.

### N8. S488's claims go beyond what was read and tested
- **legend-engine's answer is partly inferred:** the row says that nothing intercepts the call "is inferred from where
  `from` is handled", while the runners themselves were not read. The upstream-fidelity tenet asks that the answer be
  READ or ASKED. The engine runner exists, and S485 asked it.
- **"At EVERY door ... the body above passes" is not shown everywhere:** it is shown only at legend-engine's door and on
  the product road (`FrameBoundaryTest.java:161-170`). At legend-pure's door, its cross-type `==` rewrite may answer
  `1 == 1.0` differently.
- **Fix:** ask the engine runner, and narrow the claim or add a test at legend-pure's door.

### N9. Housekeeping on the rows
- S487 marks legend-engine's answer "(READ ...)" but legend-pure's only by citations. Say "READ" for both.
- S487 and S488 are not on `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`. S485 and S486 are not there either, so this may be
  the established practice.
- `docs/records/build-piece2b-2026-12-06/BUILD.md:238-239` still cites the old test name. It is a dated record, so
  editing it is optional.

## VERIFIED FINE

### Question 1: the door's judge
- **One derivation:** `PlanningOptions.planned` (`:73-89`). The accessor (`:69`) returns it.
- **No judge field on the door:** `HarnessDoor` lost its `judge` field and 9th argument. `judge(null)`
  (`HarnessDoor.java:316-318`) answers `allowing(ExecuteOptions.NONE).judgeMode()` through the one private helper
  `dressed` uses (`:259-268`).
- **No silent default:**
  - a judge asked for wins;
  - a door allowing one judge gets that judge;
  - otherwise BOTH, only where the door allows BOTH (the ruled product default, tenet 5);
  - `{HOST, DATABASE}` with no judge asked is refused by name where it is read (`:84-87`).
- **The refusal comes first:** `TestPlanner.plan` reads `judgeMode()` before anything is planned
  (`TestPlanner.java:36`, `:118`), so the refusal precedes any statement.
- **A door allowing BOTH but not both single judges:** BOTH is planned, and `planIsolated`'s `withJudgeMode(HOST)` or
  `withJudgeMode(DATABASE)` is refused by name. No such door exists.
- **Order-free from a fresh options:** the constructor checks only a judge that was asked for (`:60-62`).
  `HostOnlyCompatibilityTest.java:106-116` shows both orders, and the refusal, as the code reads.
- **Messages:** `PlanningOptions`' refusal no longer gives the compatibility reason. `HarnessDoor.judge` keeps it, and it
  fires only at the compatibility doors.
- **One-seam counts:** no new hook, flag or call site.
  - `allowing` is private.
  - `HarnessDoor` still calls `ExecuteOptions.withJudges` from one site (`SystemEditionReadsLedgerTest.java:167`).
  - No method with an enum parameter was added (M6 unaffected).
  - The edge's reads of the planners only shrank.
  - The new branch (`!judges.contains(BOTH)` throws) is a refusal of an invalid set. No existing door takes it.

### Question 2: the whole-Result refusal is right for the path it guards
- **The condition is exact:**
  - Non-empty `dynamicColumns` is exactly when the plan's outputs, which come from the type's static columns, lack the
    generated columns.
  - That includes a static pivot over two or more pivot columns, which keeps its templates (`PivotChecker.java:93-111`)
    and before this fix answered only its group keys.
  - It excludes a one-column static pivot and a cast over a pivot (no templates), so neither is refused.
- **Where it refuses:** at plan time, under a placeholder mapping and a named one (`WholeResultTest.java:224-237`).
- **No other whole-Result path:** every whole-Result road goes through `ProductStatements.wholeResult` and
  `TypedResultValue`, lowered only at `Lowerer.java:1139-1140`.
- **Other paths I traced:** besides S1, they handle such a pivot already:
  - `ProductRelationText` (toString and CSV) refuses by name;
  - `TypedRows.dynamicPivotUnnamed` (typed rows) handles it;
  - `PrintedRelations.knownColumns` (the edge's prints) leaves it to the lowering.
- **Not proven safe (unverified, not a finding):** a join with a pivot on its RIGHT drops the right side's templates
  (`InferenceKernel.java:1023`, the left's only). Whether such a join lowers at all was not checked.

### Question 3: the guard moves
- **OpenClassMembersTest:** `reads > 10` becomes `reads > 8`.
  - It is a sanity floor that shows the scan reads something; exactness is the `unlisted` assertEquals that follows.
  - The move is dated 2026-12-07 and names the narrow audit's SHOULD-FIX 3 and the orchestrator's word.
  - It follows a deletion, as 15 -> 10 did. (The cause is mis-stated: N2.)
- **SystemArchitectureTest:** the row `JudgeMode#BOTH <- compat.HarnessDoor` is deleted. HarnessDoor reads
  `JudgeMode.BOTH` nowhere now, so this is a shrink.
- **own_corpus.matched 3457 -> 3458:** dated in `ratchets.tsv:77` and in `PeRatchets`. It is a floor rising, under the
  user's standing word on parser bumps. The cause is traced to one element, `TestDoorTest`'s `x::rt()`.

### Question 4: register rows S487 and S488
- Both quote the user's words: "Okay so throw on message form in engine mode? I'm okay with that" and "From() okay".
- Both state upstream's answers with sources and versions, and say how each was obtained.
- S487 names the dropped message as a gap, not ruled.
- The ids are free on `origin/main`, whose last row is S486. No fetched branch uses them.

### The rest of the earlier narrow audit
- `docs/GATES.md` now says "probably right".
- `ServiceTestRunner`'s comment no longer says "shared seed".
- `FrameBoundaryTest`'s method name and display name no longer credit legend-engine's router.
- BUILD.md "No pin moved up" now names the parser floor.
- The rounds are recorded with their commits (round 3 on 10e4aeab; I did not re-run them).

## MOVED ANSWERS IN THE RANGE
1. A whole Result over a relation with pivot templates:
   - `"values":[{}]` (DuckDB, named mapping on main; placeholder mapping after item F) -> refused by name at plan time.
   - A static pivot over two or more pivot columns: values keyed only by group columns -> refused.
   - Recorded, except the multi-column static pivot case.
2. `NONE.withJudges({HOST, DATABASE})`:
   - before: refused when made ("the BOTH judge ...");
   - now: made, then refused when read ("no judge asked of a run whose door allows [HOST, DATABASE]: ...").
   - A judge asked for is accepted in either order.
3. The messages of the options' judge refusal lose the compatibility reason. The tests are updated to match.

No other verdict, refusal or message moves.
