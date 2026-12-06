# Piece 2A: the independent audit of the build

2026-12-06. Auditor: an independent subagent at high effort, given the diff and the rules, not the author's conclusion.
It read the code only; nothing was built or run. Subject: `837c14a5..27ca4b58` on `claude/build-piece2a-f4703r` (the
pin move of item 16, `83c4f7fb`, landed after the audit read the branch). The spec: RULINGS.md items 5, 6 and 16
(`docs/records/honest-verdicts-2026-12-05/`).

**Verdict: land after fixes.**

## MUST-FIX
1. **The H2 corpus lane is red at the head (read).** `testDataGeneration::tests::testGenerateNecessaryTableColumnsForSingleTable`
   moved refused -> pass but is still in `spec/src/test/resources/rcorpus/h2-fail-roster.txt:204`, which is checked
   exactly (`MinimalCorpusTest.pinRoster`, ~l.903-921). `spec/src/test/resources/edge/corpus_h2_host_judge-host.tsv` has
   no lines for it (DuckDB's golden has two PASS lines). Neither file changed. Re-record both, with the reason.
2. **`CoreContractLedgerTest.TEST_ONLY_DOORS` still 253 at 27ca4b58.** Moved at `83c4f7fb` with item 16's dated line
   (after the audit read the branch).
3. **`OrderView` loosens the order rule for any user call (read).** `core/src/main/java/com/legend/compiler/spec/OrderView.java:255`
   returns `DEFINED` for every `TypedUserCall`; on main a user call fell through to `leastOrdered(s, s.children())` (its
   arguments), so `helper(X.all())` was INCIDENTAL and is now DEFINED. This narrows S131's `assertEquals` refusal, the new
   position-read refusal, and the door's S131 rewrite (`rowsOrderFree`, `UpstreamPrints`, `ReplayGates`,
   `DatabaseJudge`); with `ScanOrder` gone those comparisons run in the database's arbitrary order. Added for one false
   positive (`graphFetch::testGraphFetch`); `UpstreamTestBodies.frameLetsSeen` (~l.660) already works around the blind
   spot. Fix narrowly (DEFINED only when the result is no rows and no argument reads rows, or inline the call as
   `frameLetsSeen` does).
4. **A position read bound by a `let` escapes the widened refusal (read).** `OrderedAsserts.refusePositionReads`
   (`:66`) and `positionRead` (`:316`) look only inside the assert's own argument; `|let r = x::A.all()->at(0);
   assertEquals(1, $r.n);` is neither refused in lite's edition nor rewritten at a door. The measure lists 7 corpus
   tests as "HELPER" (`position-reads-measure.md`); with `ScanOrder` deleted they pass or fail on DuckDB's arbitrary
   order. Follow lets in `positionRead`, as `OrderView` does.

## SHOULD-FIX
- **The rewrite is not exact past the row count (read).** `exactForms` (`UpstreamTestBodies.java:285`; forms at `:361`,
  `:382`) writes `filter(...)->size() >= c` and never requires `size() > maxIndex`: `assertEquals('a', $rows->at(1).name)`
  over one row `'a'` fails in Pure (out of bounds) and passes rewritten. Groups with a size assert are exact;
  PICK-NOSIZE and ROWS-NOSIZE are not. Add `size() >= maxIndex+1`.
- **Tuples grouped by record equality (read).** `:369`, `:376` use `Objects.equals`, and `TypedNativeCall` carries its
  source position: projections holding a native call never group (refused, not wrong); written values holding a native
  call at different places count as different tuples, undercounting duplicates and accepting a test no order passes.
- **The door and the refusal share a predicate, not a walk (read).** Both use `isPositionRead`/`positionRead`; the
  refusal walks nested asserts, lambdas and a helper's non-root statements (`BodyDriver.java:303`, a widening); the door
  rewrites only statement-root asserts. The residue is refused at compatibility doors (measured as none).
- **`EdgeOnlyDataTest`'s sharpening can be gamed (read/inferred).** `who()` (`EdgeOnlyDataTest.java:255`) counts a make as
  a copy only where the same method calls a method on an instance, reads a field, or has an `instanceof`. A pattern
  `switch` compiles to `typeSwitch` plus a checkcast, so `UnqualifyPivotArgs.java:38`
  (`case SqlExpr.RowOrder ignored -> new SqlExpr.RowOrder(null)`) is a rebuild now counted as a make; a helper-split
  read and make also counts as a make. The planted `Rebuilt` uses an explicit `instanceof`, so the bite misses the idiom
  real rewriters use. The rule was changed on the orchestrator's word.
- **Dead code (read).** `HostSides.planChecked`'s 5-argument overload (`:109`); `HostAsserts.written`'s `TypedPrinted` arm
  (`:523`, unreachable); `writable`'s unused `name` and its discarded `why` (the "named, never dropped in silence"
  javadoc over-claims); `TestKinds.java:255`'s `read == null` branch; `OrderedAsserts.refusePositionReads` public with no
  outside caller.
- **Stale text (read).** `BUILD.md:34` says "no text parsed"; the code parses a template string with
  `Compiler.parseQuery`/`resolveQuery` (`UpstreamTestBodies.java:412-416`), the product's public parse door at planning
  (acceptable). `TaggedListProgramTest.java:133` says a raw grid's position read "is refused"; `readsARawGrid` exempts it.
- **Coverage lost (read).** `TaggedListProgramTest` and `PlanHandleAtACompatibilityDoorTest` ×2 changed `at(0)` to
  `toOne()`; nothing exercises `readsARawGrid`, `aPlansEnvelope` or `readsActivities`; no unit test of
  `positionsOrderFree`.
- **`readsActivities` matches by name (read)** (`OrderedAsserts.java:305`), not by owner type.
- **`TestDoor.java:208` dispatches by type (inferred):** `asserts instanceof HostAsserts`, a "what am I" test on a judge
  implementation chosen per door; `OneSeamLedgerTest` does not count `instanceof`.
- **One lean-SQL move unexplained against main:** `query::qualifier` 11 -> 10 statements on both lanes (explained against
  an intermediate head only).
- **The `cast(@Any)` form unverified outside the corpus (inferred).** The form at `:540` was measured on the corpus
  (legend-engine's edition, where the column holds the integer). At legend-pure's door the property is cast to text
  (ruling 1); confirm `Any == Integer` inside a store filter compares by type, not by SQL coercion
  (`CastPolicy.comparisonWireOperand`), or `'1'` would equal `1` there.
- **Other order-dependent reads now unguarded (inferred):** reads of unsorted rows other than by position or list
  comparison (`joinStrings`, `makeString`) were stabilised by `ScanOrder` and are now neither refused nor made
  order-free. No such test is reported as moved.

## Answers (in brief)
1. **`ScanOrder` is gone.** No main code in `test-runner/` or `compatibility/` constructs `SqlExpr.RowOrder` or adds an
   ORDER BY; tombstone comments only (`JudgePlans.java:485`, `CanonWrapSql.java:389`). The remaining makers (the core
   dialect's `LateralExplodeToUnion`, `AliasPrefix`, `UnqualifyPivotArgs`, `MirJson`) are pinned by
   `TestLaneOrderGuardrailTest.rowOrderOwners`. The guard matches only `new SqlExpr.RowOrder(`.
2. **The door's rewrite.** Exactness gaps above. Templates are Pure text built in Java (names escaped, `:529-531`),
   parsed by the product parser at planning and typed with the body's typed nodes substituted; nothing parsed at run, no
   SQL text built. The `tree` tests' `$row.col->cast(@Any) == written` compares the raw cell by its run-time type: in
   legend-engine's edition upstream's meaning, not a loosening; the pure-edition behaviour is unverified.
3. **Lite's refusal.** Shares only the predicate. Not edition-gated: `TestPlanner.java:259` and `BodyDriver.java:303` call
   it unconditionally, after the door's rewrite; no flag, no edition read. Refuses `at`, `first`, `head`, `last`
   (`OrderedAsserts.java:219`); named, at TYPE, both fixes (`:76-84`; `OrderedAssertsTest`).
4. **F2.** `TestKinds.java:243` catches `AssertFailed | DataError | LegendCompileException` and calls
   `HostAsserts.raisedAtItsTurn` -> `Failures.planned`, which rethrows unless `Failures.atItsTurn` (`AssertFailed` with no
   unjudged reason, `DataError`, or `CompileKind.atRun()`, `CompileKind.java:136`, unchanged). A compile-time kind still
   refuses the body. `assertError`'s inner assert is never written (`HostAsserts.planAssertError`, `written=false`).
5. **The judge's road.** `HostSides.writable` (`:197`) decides by facts about the side. No silent drop:
   `everyWrittenAssertJudged` (`TestKinds.java:199`, called at `TestDoor.java:227`) refuses a written assert without a
   verdict step.
6. **`ProgramState.addExtension` (`:265`).** The planner's own placement rule applied to an extension's declared
   statements; data-driven, no audience branch. A planner rule completed, not a test input moved in.
7. **Guards.** Shrinks, each dated: OneSeam `Edge` 9->8, `AtAssert` 3->2; JavaEval `BodyDriver` 490->489; `ScanOrder.java`
   rows removed (JavaEval, HarnessDiscipline); TestLaneOrder's system override removed; lean SQL `qualifier` 11->10 (×2),
   `testDataGeneration::tests` refused 5->4. `EdgeOnlyDataTest`'s rule changed (above); its planted Fresh/Rebuilt bite
   as written.
8. **Moved answers.** `AssertBarTest.java:1131` per judge, dated. Test inputs changed in `TaggedListProgramTest`,
   `PlanHandleAtACompatibilityDoorTest` ×2; `OrderedAssertsTest` +2. No roster or golden changed (MUST-FIX 1).
9. **Size.** Let lookups by name repeated (`OrderedAsserts` ×2, `OrderView`, `UpstreamTestBodies`); hand-rolled walks
   (`contains`, `callsAUserFunction`, `holdsAGraph`, `runsAFrame`); `UpstreamTestBodies.reads` calls `positionRead` at
   every node (quadratic).
10. **Other.** `ProgramKinds.catalogPreloaded` relabelled "connection data", still a boolean set only by the test door,
    unchanged behaviour. `PlanMaker.planStatement` -> `answerOf` behaviour-preserving. No fallbacks or defaults added.
