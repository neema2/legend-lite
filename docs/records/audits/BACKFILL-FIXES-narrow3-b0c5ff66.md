# Independent audit: claude/build-audit-backfill-f4703r, 5109ebda..b0c5ff66 (the second narrow audit's fixes)

Auditor: an independent subagent. It was given the range, the narrow audit of 5109ebda and the rules, not the author's
conclusion. The task named 70fd25e9 as the head; that sha does not exist, and the coordinator corrected it to b0c5ff66.

How it was done:
- Read only. No tracked file was edited, and no Bazel run was made.
- Every finding comes from reading the code at b0c5ff66, extracted to a scratch tree with `git archive`.
- Upstream citations were spot-checked in the cached legend-engine source under the Bazel externals.
- Line numbers are at b0c5ff66.

The range: 3 commits.
- 212862ce and 36ed8b2e hold the code.
- b0c5ff66 holds the round's record only.
- Main code: JoinChecker, JsonEmission, PlanningOptions, ExecuteOptions, AssertVerdicts and TestPlanner.

## Verdict: land after fixes

There is no blocker. Each fix does what it claims for the case it names:
- **JsonEmission:** the refusal now sits in the one helper all three JSON documents call.
- **PlanningOptions:** the derived judge is out of the record's accessor.
- **The tie test:** it can now fail.

But the join refusal does not cover the join class it was added to close. Two of the three join forms it guards drop a
pivot's generated columns when the pivot is on the LEFT. The refusal's own advice, "put the pivot on the left", sends a
user straight to that loss. `asOfJoin` is not guarded at all. The late-bound grid's exemption rests on a reason the code
says has been false since 2026-10-30.

Fix before landing: SHOULD-FIX 1 to 4 below.

## BLOCKERS

None.

## SHOULD-FIX

### SF1. The join refusal misses three join constructions, and its advice leads to silent loss (question 2)

**Where:**
- `core/src/main/java/com/legend/compiler/spec/JoinChecker.java:84-96`, `namedRight`.
- It is called at :80, :372 and :490.
- Not called anywhere in `AsOfJoinChecker.java` (:47, :86).

**The mechanism.** It is the same one that lost the right-side pivot the author measured:
- **The type loses the templates.** The root type carries no pivot templates.
- **So the planner reads plain rows.** It plans a plain `TdsResult` over the type's static columns, not the keyed
  result (`PlanMaker.java:1066-1072`: keyed only when `KeyedPivot.dynamic(lowered) != null` and the root schema still
  has templates).
- **So the SQL never selects them.** The renderer spells a star from each source's declared outputs, and a pivot
  source's outputs are its group columns alone (`AnsiSqlRenderer.java:220-240`, `starred`; `Pivots.lower` builds the
  source with `lw.outputsOf(pv.info())`). Nothing refuses, and the column count matches.

**Where templates are dropped and nothing refuses:**
- **The prefix join, with the pivot on the LEFT.**
  - `Checkers.prefixedUnion` returns `new Type.RelationType(cols)` (`Checkers.java:72`), which drops the left's
    templates too.
  - The lowering projects `Star(leftAlias)` (`Lowerer.java:3495`), spelled as the pivot's group columns.
  - Scenario on DuckDB, by reading:
    `#>{s::DB.T}#->select(~[ID, NAME])->extend(~K: x|$x.ID)->pivot(~NAME, ~[n: x|$x.ID : y|$y->plus()])->join(#>{s::DB.T}#->select(~[ID]), JoinKind.INNER, {a, b | $a.K == $b.ID}, 'p_')`
    answers `[{"K":1,"p_ID":1},{"K":2,"p_ID":2}]`. The `Acme__|__n` and `Beta__|__n` columns are gone, with no refusal.
  - The unprefixed form with the pivot on the left keeps them: that is the left-side answer the new test pins.
- **The legacy TDS shared-key join, with the pivot on the LEFT.**
  - `sharedKeyLegacyJoin` types the output `new Type.RelationType(kept)` (`JoinChecker.java:373`), with no templates.
  - The lowering projects the merged list (`Lowerer.java:3471`). Same loss.
- **`asOfJoin`, with the pivot on the RIGHT.**
  - Its signature is `Relation<T+V>` (`Pure.java:1574-1575`), resolved through the same schema union as `join`. That
    union keeps the left's templates only (`InferenceKernel.java:1020-1023`).
  - So it drops the right pivot's columns exactly as the measured join did.
  - The prefix `asOfJoin` (`AsOfJoinChecker.java:83-87`, `prefixedUnion`) drops them on either side.
  - Product-reachable on DuckDB (ASOF LEFT JOIN).

**The JSON documents inherit the miss:**
- Such a join's type carries no templates, so `JsonEmission.columns`' refusal does not fire either.
- Example: `<the prefix join above>->toJSON()` writes the static keys alone.

**Severity:** this predates the range; the range made no case worse. But the range adds a refusal that names the class
("put the pivot on the left") and the record says it guards "each of its three TypedJoins". The audit was asked
whether every join construction is covered. It is not, and for two of the three forms the advice is wrong.

**Fix:**
1. In the type-checker:
   - refuse, by the same name, a pivot's templates on the LEFT of the prefix join and the legacy shared-key join, or
     carry `lr.dynamicColumns()` through `prefixedUnion` and `sharedKeyLegacyJoin` and pin the keyed answer by a test;
   - apply `namedRight` in both `AsOfJoinChecker` paths, and refuse the left's templates in its prefix form.
2. Word the advice so it is true for each form. For example, "name its columns with a cast" alone for the prefix forms.
3. Add a test per form.

Putting the refusal in the union (`InferenceKernel.resolveSchemaAlgebra`) would cover `join` and `asOfJoin` at once. The
union is where both resolve `T+V` (see N3). The two bespoke schemas (`prefixedUnion`, the shared-key list) need their
own check either way.

### SF2. The late-bound grid's exemption states a false reason and, by reading, is not sound (question 2)

**Where:** `JoinChecker.java:87` ("its columns are stamped before lowering") and the condition `!rr.isLateBound()` at :90.

**The reason is false.** Nothing stamps a grid's columns before lowering:
- `BodyPlanner.java:243-244`: "a late-bound grid is never pinned here: its columns are the ones its result reports, read
  when the plan runs (the seam program's S3c, 2026-10-30; until then RawGridSchema.stamp took GridProbe's LIMIT-0
  roster)". `RawGridSchema` no longer exists.
- `Lowerer.gridOutputs` (:3152-3156) gives a raw grid empty outputs.

**What a grid on the right does.** The union drops the right's wildcard, so the joined type is the left's alone. Then:
- **Prefixed join: silent loss.** The right's columns are enumerated from its type (`Lowerer.java:3497`), which has none
  for a grid, so the grid's columns are lost silently.
- **Unprefixed and legacy joins: a loud failure at run.** The star over the RawSql source is kept whole
  (`AnsiSqlRenderer.java:231`), so the database answers more columns than the plan declares. `JdbcStatements.java:432`
  then throws an IllegalStateException: loud, but no refusal by name at typing.

**Scope:** raw SQL is refused on every product door (`QueryDoor.TestOnly.RAW_SQL`), so this is the test road only (PCT,
the corpus).

**Fix:** correct the javadoc. Then either:
- drop the exemption and name the grid in the refusal, measuring the corpus; or
- pin by a test what each join form answers with a grid on its right.

### SF3. DIFFERENCES entry 44 says "read" where S488 says "inferred" (question 4)

**Where:** `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`, entry 44.

**What it says:** "Their test runners never send such a `from` to a store, so `P.all()` finds no instance. This was read
in the pinned sources, not run."

**What S488 says:** "legend-engine's PCT and test-body runners themselves not read, so that nothing intercepts the call
is inferred from where `from` is handled".

**Why it matters:** the user-facing page presents an inference as read. That is the previous audit's N8, half fixed: the
register row was narrowed, the page was not. S488's own "why" column also states the runner's behaviour as fact.

**Fix:** say "inferred from where `from` is handled; the runners were not read" on the page and in S488's last column. Or
ask the engine runner, as S485 did.

### SF4. The round on the final code did not run the shards the change touches (verification)

**What ran:** the round on 36ed8b2e (BUILD.md section 8) ran these, of core's own tests:
- `//core:core_tests_planner`;
- the edge tests;
- the guards.

**What the change touches:**
- JoinChecker, in `compiler/spec`, refuses at typing;
- JsonEmission, in `lowering`, refuses at lowering.

**What did not run:**
- `//core:core_tests_compiler`, `_lowering`, `_integration`, `_root`;
- the test runner's integration lanes;
- `//gates:local`.

A static scan found no core test joining a pivot on a join's right. But the refusal's condition also matches other
right operands carrying templates (a composite over a grid, an extend over a pivot).

**Fix:** run `//core:core_tests` (all shards) and the local gate on the final commit before landing.

## NITs

### N1. Stale references to the old accessor as "the one definition"
- `PlanningOptions.java:150-152`: `withJudges`' javadoc links `{@link #judgeMode}`, now the raw accessor. It should be
  `#judge`.
- `HarnessDoor.java:313-315`: `judge`'s javadoc says `{@code PlanningOptions#judgeMode}: one definition`.
- `SystemArchitectureTest.java:376-377`: the comment "its own judge read from PlanningOptions#judgeMode, the one
  definition".

### N2. A guard row was renamed without a dated note in the guard file
- `SystemArchitectureTest.java:342`: `PlanningOptions#judgeMode()` became `#judge()`.
- It is a rename, not a widening. But AGENTS.md asks a dated justification comment for any allowlist entry that moves,
  and the note is only in BUILD.md.
- Add one line, for example "(2026-12-07, the narrow audit of 5109ebda, N5: the derived judge is `judge()`; the record's
  `judgeMode()` is unlisted)".

### N3. The record's reason for leaving the schema union is not shown
- **What it claims:** BUILD.md section 8 says the union is something "a join does not reach: measured, the test stayed
  red".
- **The union is on the join's road:** `join` and `asOfJoin` declare `Relation<T+V>`, and their output resolves through
  `InferenceKernel.resolve`'s `SchemaAlgebra` arm (`:943`) to `resolveSchemaAlgebra` (`:1000`).
- **The red test proves nothing about it:** at 212862ce the test called `Compiler.query(...)` without
  `.executionPlan(...)`, the record's own second cause. Both changed in 36ed8b2e together, so the red run does not show
  the union is off the join's road.
- **Fix:** correct the record. It matters for SF1, because the union is where `asOfJoin` would be covered.

### N4. The join refusal names a pivot where its condition also matches a grid
- `JoinChecker.java:90` matches any right operand that is not late-bound and carries templates.
- That includes a join result carrying a grid's wildcard beside typed columns, for example `grid->join(typed)` used as a
  right operand.
- The message names only "a pivot". This is the test road only.

### N5. The new refusals are not on the user-facing page's list of gaps
- The `DIFFERENCES_FROM_LEGEND_ENGINE.md` section "Gaps lite has today" does not list:
  - `toJSON` and `tdsToJSONKeyValueObjectString` of a pivot whose columns nothing names;
  - a join with such a pivot on its right.
- Pure answers both; lite now refuses. Entry 42 covers the whole Result only.

### N6. The record's "still open" item on `tdsValue` can be narrowed
- **The item:** BUILD.md section 5 says the key-value document of an `execute(...).values` cast to `TabularDataSet` may
  reach `JsonEmission.columns` with no type.
- **By reading, it does not:**
  - `ResultEnvelopeSplice.java:242-248` removes a `cast(@TabularDataSet)` over a spliced relation.
  - The `TypedJsonResult`'s chain therefore carries the relation's own type, templates included.
  - So the refusal applies.
- **Fix:** say so, or pin it by a test.

### N7. `recording`'s comment slightly overstates "the one statement"
- `ExecuteOptions.java:120-126` calls `recording`'s HOST "the one statement of the judge beside a door's allowed set".
  For the judge itself, that holds in main code. Other HOSTs:
  - PCT's `ChannelB` and the spec corpus tests state HOST, but they are test code.
  - `EngineProjectAudience.java:56` states a door's allowed set, `{HOST}`, a second time beside HarnessDoor's ENGINE
    door. That is an allowed set, not a judge. It predates the range (L8), and `EngineProjectAudienceTest` holds it.
- Name it in the comment, or leave it.

## VERIFIED FINE

### Question 1: JsonEmission.columns

**One helper, every document:**
- `columns()` is called from `result` (:83-84, `toJSON` and `tdsToJSONKeyValueObjectString`) and `resultValue` (:123).
- `rel.outputs()` is read for keys nowhere else in the file.
- Other JSON emitters in `lowering`, `edge` and `sql` build class objects, seeds or canons, not a relation's column keys:
  `CanonicalRenderSql`, `SnapshotEnvelope`, `AsorReaders`, `TestDataRoutes.seedJson`.
- The product's `JsonRows` writer reads a keyed plan's per-key columns (the left-side answer in the new test shows it).

**The condition, `schema != null && !dynamicColumns().isEmpty()`, matches the type exactly:**
- **A one-column static pivot is not refused.** It has concrete columns and no templates (`PivotChecker.java:93-104`).
- **A cast pivot is not refused.** Its type is the cast's literal schema, which has no templates, and
  `castOverDynamicPivot` projects the named columns (`Lowerer.java:5236-5270`).
- **These are refused, correctly:**
  - a dynamic pivot;
  - a static pivot over two or more columns (templates kept, generated columns not planned);
  - an erased row;
  - a grid composite.
- **The exception:** where a join has already dropped the templates (SF1).

**The refusal comes before the keys are built.**

### Question 2: the measured loss on the right is real, by reading
- The union keeps the left's templates only (`InferenceKernel.java:1020-1023`).
- So the planner plans plain rows.
- The star is spelled from the pivot source's static outputs.
- That matches the author's measured `[{"ID":1,"K":1},...]`.
- The refusal is in the type-checker (`compiler/spec`), the right layer.
- It covers `TypedJoin` at the generic (:80), legacy shared-key (:372) and prefix (:490) constructions, on the RIGHT.
- The slot join (`TypedJoinSlot`, :455) takes a table reference as its target, never a pivot.
- The resolver's `TypedJoin`s are mapping joins.

### Question 3: `PlanningOptions.judge()`

**The derivation is out of the accessor:**
- `judge()` (:72) returns `planned(judgeMode, judges)`.
- The record component `judgeMode` is plain data again: the judge asked for, or null.

**Every caller has moved** (a grep of every `.java` file in the tree):
- `TestPlanner` :36 and :118;
- `AssertVerdicts` :418 and :1481;
- `ExecuteOptions.judgeMode()` :51;
- `ChannelB` :389.

**No other reader:**
- The remaining `judgeMode()` calls are all on `ExecuteOptions`, whose method delegates to `judge()`.
- The record accessor is no longer a listed planner entry, so a new outside reader of the raw value would fail
  `thePlannersAreReachedByTheirListedEntriesAlone`.

**The tie test can fail.** `HookRulingTest.java:182-189` compares `door.judge(null)` with
`door.options(harness, recorder, none).judgeMode()`. At a compatibility door that is `recording`'s HOST, dressed with the
door's set. It fails in two cases:
- PURE's or ENGINE's allowed set widened to `allOf`: `judge(null)` becomes BOTH and the options HOST.
- `recording` changed to DATABASE or BOTH: `door.options` throws.

**The only other statement of the judge in main code** is `recording`'s HOST (see N7 for the allowed sets).

### Question 4: register rows and DIFFERENCES 41-44

Accurate except SF3.
- **S486:** quotes the refusal's real message, "the whole Result of a relation whose columns are not known when the
  query is planned ...", and names the two documents.
- **S487:** marks both upstream answers READ, NOT RUN.
- **Citations spot-checked** in the cached legend-engine source:
  - `pureToSQLQuery.pure:10793` maps only `toOne_T_MANY__T_1_`;
  - `:2892` is the "No SQL translation exists" fail;
  - `mappingExtension.pure:404-407` is the `NotImplementedFunction` `from`;
  - `legend.pure.version` is 5.99.0.
- **Numbering:** no number is duplicated in DIFFERENCES (41-44 follow 40), and S485-S488 are each one row.
- **The piece-2(b) record** now names `FrameBoundaryTest.aQuerysOwnFromIsNotABoundary_theDatabasesMeaningAfterIt`,
  which exists (:163).

### Rules
- **One-seam:**
  - no new hook, flag or call site;
  - `namedRight` and `columns` are private static helpers;
  - `columns`' `what` names a message, never a branch;
  - `judge()` has one implementation.
- **No fallbacks:** every new path refuses by name.
- **Guards:**
  - no pin moved;
  - OpenClassMembersTest changed its comment only (N2 of the previous audit);
  - the one guard row was renamed (N2 here).

## Outside the range, noticed while tracing (not verified, no severity)

`RootComparison.tables` (`planner/RootComparison.java:342-357`) refuses only a late-bound side. A table whose type still
carries pivot templates passes its size check: the lowered outputs equal the static columns. So `pivotA == pivotB` may
compare the group columns alone. That would be the same class of loss, in a verdict. It is worth a probe.

## Moved answers in the range (by reading)

1. **`toJSON` and `tdsToJSONKeyValueObjectString` of a pivot whose columns nothing names:**
   - before: the static keys only;
   - now: refused by name, "<doc> of a relation whose columns are not known when the query is planned ...".
2. **The whole Result over such a relation:**
   - refused as before;
   - the message's parenthetical now names a grid too, and it ends "its keys exist only once the database is asked".
3. **A join, user, legacy shared-key or prefix, with such a pivot on its RIGHT:**
   - before: the generated columns lost;
   - now: refused when the query is planned, "a relation joined with a pivot whose columns nothing names: ...".
4. **The options' judge:** no answer moves. `judge()` derives what the accessor did.
