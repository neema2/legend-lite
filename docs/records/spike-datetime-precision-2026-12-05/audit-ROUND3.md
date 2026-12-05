# Date-time precision, round 3: the independent audit

2026-12-05. Auditor: an independent subagent at high effort, given the diff and the rules, not the author's conclusion.
It read the code only (git and grep); nothing was built or run.
Subject: `837c14a5..52979a6a` on `claude/spike-datetime-precision-f4703r` (form A plus the three-state fact; form B,
`4c2e77c0`, reverted by `2361da3c`). Earlier audits: `audit-SPIKE.md`, `audit-ROUND2.md`. The user's rulings on it:
RULINGS.md items 12-15 (`docs/records/honest-verdicts-2026-12-05/`).

**Verdict: land after fixes.** The design is right, and 6h, the ledgers and the edition rule hold. But the one new pass,
`DatePrecisions.stated`, breaks the sharing of nodes by identity that two planner mechanisms depend on, and no suite the
record lists exercises that.

"Read" means checked at 52979a6a with file:line. "Inferred" means it follows from reading but was not run.

## MUST-FIX

**M1. `stated` breaks node sharing by identity: a let read twice loses its CTE, and so does a frame read twice.**
- **The cause (read).** `DatePrecisions.java:62-69` rebuilds every DateTime or Date node with `n.withInfo(...)`, even
  when its fact is unchanged.
  - `withInfo` always builds a new record, so every ancestor is rebuilt too, through `mapChildren`.
  - There is no identity memo. The javadoc's "A node whose fact and children are unchanged is itself" (`:61`) is false.
  - A node the inliner splices into several places is rebuilt once per place. The inliner knows this hazard: `finish`
    memoises by identity (`UserCallInliner.java:609-617`, `finishedOnce`). `stated` runs after it (`:446`).
- **What breaks (read).** Two mechanisms find sharing with `==`:
  - `lowering/SharedRelations.java:48-58`: a let read twice becomes one CTE (the fix for the timeseries "pasted 27
    times" blow-up);
  - `planner/ProgramFrames.java:248-260` (`pastes`, `t == chain`), used by `Recorder.again` at `:302-307`: a frame read
    twice is read as its CTE (B10).
- **The effect (inferred).** A shared relation or frame chain holding any DateTime or Date node (a date literal, a
  lambda's `$r.d`, `now()`) is no longer seen as shared. Its SQL is pasted at each read: it grows, and a
  non-deterministic frame runs twice.
- **Exposure (read).** `projects/timeseries/model.pure:129-130, 473-474` bind
  `let base = $t->extend(~[... d:r|$r->read($date) ...])`, read `$base` twice, with `adjust` over `d`.
- **Not run by the record.** `LetSharingTest` has no date column. `//core:ts_documents_test` (which has a SQL size cap),
  `timeseries_library_test`, `ts_island_test` and `ts_adversarial_test` are outside `core_tests`
  (`core/BUILD.bazel:640-643, 1975-2010`).
- **Fix.** Memoise `stated` by identity; rebuild a node only when `withStatedDigits` returns a different `ExprType`; add a
  `LetSharingTest` case with a DateTime column; run the four timeseries targets.

**M2. Rulings needed before landing.** S118 rewritten, R-a, `adjust` by a smaller unit, S312 kept: ruled since, items
12-15. S-b (stated digits past what the database's computed timestamp keeps are padded and labelled WRITTEN, e.g. a
nine-digit `parseDate` on DuckDB or MongoDB): open, to be recorded as a follow-up.

## SHOULD-FIX

- **S1. The lost-fact refusal is proven at the unit level only (read).**
  - Two readers call `writtenDigits()`: `PlanColumns.java:69` and `MixedEncoding.java:1237`.
  - The resolver builds DateTime-typed nodes with a fresh `ExprType` (no fact) after inlining: `ClassSources.java:652,
    703-715` (subtype and primary-key pseudo-bindings); `StoreResolver.java:884`; `SyntheticHeads.java:1017, 1044`;
    `AssociationJoins.java:2061`; `CastReRoot.java:113`. `queryLets` are stored before `stated`
    (`UserCallInliner.java:436`) and the resolver substitutes them (`withLetBindings`, `BodyPlanner.java:79`).
  - Any such node that becomes a mixed-selection candidate now fails planning with a phase-less `IllegalStateException`,
    where main answered (inferred).
  - `DatePrecisionFactLostTest` would fail if the refusal were removed, but no test drives a resolver-rebuilt node
    through a planning road. Probe: a class-mapped DateTime (a primary key or subtype column) inside
    `[%2015-01-01, $p.dt]->greatest()` in a project lambda.
- **S2. `MixedSelectionDateTimeTest` is vacuous on refusal (read).** It catches any `RuntimeException` and continues, so
  it cannot show that `.338` is answered and passes on any refusal. Narrow the catch to `DataError` plus H2's named
  refusal. The same file is in `standalone-4c-on-main.patch`.
- **S3. `refineAdjust` types more narrowly than legend-pure declares (read).** legend-pure declares
  `adjust(...):Date[1]` (`adjust.pure:48`); the DateTime class is only the run-time class (`AdjustDate.adjustDate`).
  Lite now types it statically as DateTime (`Overloads.java:674-679`). Inferred: under strict equality,
  `$dt->adjust(1,DAYS) == %2015-01-02` and `<` against a StrictDate become compile errors in lite's edition, where main
  compared them at run time. Unrecorded: add a register row or say it in S118.
- **S4. The Decimal second's carrier and its fact disagree on trailing zeros (inferred).** `DatePrecisions.constructed`
  states `59.990D` as 3 digits (`toPlainString`, `:165`); the text carrier writes the RTRIM'd `.99`
  (`DateCtorRule.java:108-128`); `RowDecode.temporalText` ignores `c.date()` (`RowDecode.java:341-344`), so the answer is
  `.99`. legend-pure's compiled `newDate` gives `.990`. Already so on main (the trim), but it contradicts the record's
  "carrier and fact agree per node".
- **S5. R-a's firing depends on the database (inferred).** `[%2015-01-01, now()]->greatest()` is refused (`DataError`)
  where `now()` has a fraction (DuckDB, Postgres) and answers where it is second-precision (MySQL and MariaDB `NOW()`);
  on main it answered, with the fraction cut, everywhere. This is the source of the `orElse(0)` default
  (`MixedEncoding.java:1238`): an unknown precision defaults to the second, guarded at run time. Say both in R-a's row.
- **S6. legend-pure's door prints differently, without a ruling (read).** `Presenter.java:441-446`: a nested date at
  legend-pure's door is now printed as decoded, where main trimmed it; a nine-digit decoded nested instant prints
  `.000000000+0000`. Fold into S118.
- **S7. Stale comments (read).** `WriterCarriageGuardTest.java:143` (legend-pure's door "refuses an unstated date-time";
  round 3 removed that refusal); `TypedSpec.java:108` ("Its one consumer is GENERIC INSTANTIATION"; `stated` is a second);
  `DatePrecisions.java:61` (M1).

## Answers

1. **The fact on the node.** `statedDigits` is outside `equals`, `hashCode` and `toString` (`ExprType.java:62-73`; read).
   The fact is a pure function of the subtree, so structurally equal stated nodes carry equal facts; value-keyed sets
   (`StackBuilder.java:1159, 1454`, `ConstructedRowForm.java:49`) can only conflate a stated copy with a fact-lost copy,
   harmless. Type comparison is safe; identity is not (M1).
2. **Where it is written.** Every `inlineBody` and `inlineFrameQuery` goes through `inlined`, the only caller of `stated`
   (`UserCallInliner.java:446`). Callers: the product query (`ProductStatements:234,240`), programs (`PlanMaker:1229`),
   the test body (`BodyPlanner:212`), frames (`FramePlanner`), `ExecuteChainAssembly`, `Compiler:951`, and the
   resolver's own (`Pipelines:1734`, `ClassSources:244`, `RoutingContext:75`). Both `Lowerer` constructors are in the
   planner (`BodyPlanner:160`, `ProductStatements:444`). Nodes built after inlining do not carry the fact (S1). Store
   value roots become relation-typed `TypedProject`s (`ScalarValueReads.java:59-61`), so `writtenDigits` neither throws
   nor states for them. All read.
3. **The three-state refusal.** The test bites at the unit level (read). UNKNOWN is written as "unknown", not a guess
   (`DatePrecisions.java:66-68`). The one default is `MixedEncoding.java:1238` (`orElse(0)`), guarded at run time by
   R-a (S5).
4. **Invariant 2 and 6h.** The lowering reads only `e.info().writtenDigits()`, the planner only
   `root.info().writtenDigits()`. The only new type dispatch, `second instanceof Type.PrecisionDecimal`
   (`DateCtorRule.java:108`), reads an annotation: permitted. 6h (`ArchitectureTest.java:1360-1410`) allows
   `compiler.element.type` and `compiler.spec.typed`; lowering no longer references `DatePrecisions`. Green by reading.
5. **R-a.** A carriage check against the plan's fact (`RowDecode.java:407-413`) that computes no value: acceptable under
   tenet 2 with a register row. It fires on lite's own road for tagged mixed selections with a fractional store column
   or `now()` (S5). For value roots the stated digits are never fewer than the value holds, so it does not fire; the risk
   there is S-b's padding (Trino computes nine digits; MongoDB keeps three, so a stated 6 or 9 is padded). MongoDB and
   JDBC apply `stated` to TIMESTAMP slots only (`MongoDbDecode.java:183-188`, `JdbcDecode.java:321-326`); TEMPORAL_TEXT
   is left as written on both. Consistent.
6. **Answers moved.** All five pin changes are spelling only, with the same instants: `PctPlanRoutePrintTest` ×2 and
   `PureRelationTextParityTest` ×2 (`.25`→`.250`, none→`.000`, legend-pure's print); `PrintedRelationsTest`
   (`adjust(DateTime)->toString()` lifted to the edge at legend-pure's door, a StrictDate case added). Other expectation
   changes: the PlanJson version and the new tests. Unpinned movements: S3 and S6.
7. **The +177.** +521 is consistent with `DateCtorRule.java:105-110` (`PrecisionDecimal` takes STRFTIME/RTRIM/CASE);
   −344 with `refineAdjust`. Read, not re-run. On main `59.999D` was not cut on microsecond databases (3 digits); a real
   cut needs more than 6 digits (DuckDB, Postgres) or more than 3 (MongoDB). The fix adds `keptSecond`'s refusal past 6
   (`DateCtorRule.java:161-173`; inferred).
8. **`adjust`'s class.** The run-time class is legend-pure's (`AdjustDate.adjustDate`: zero returns the input; the `add*`
   methods keep the class with a time). The static type is not (S3). No edition is read in `refineAdjust` or
   `DatePrecisions`.
9. **Guards.** `CoreContractLedgerTest.java:192` 1,368→1,364, dated; `OneEqualityLedgerTest.java:242` 13,857→13,854,
   dated; `SystemJavaEvalLedgerTest` SideShapes 281→261, dated; `WriterCarriageGuardTest` `trimmed` row removed (comment
   stale, S7); `PlanJson.VERSION` 61→62 with the TypeScript and Python clients bumped. OneSeam and channel B's pins
   untouched. All moves downward; read, not re-measured.
10. **Else.** The `PureValueText` trim remains for unstated values, as recorded (`PureValueText.java:89-96`). `trimmed()`
    and the probe test are deleted. The standalone 4c patch carries the same `DataError` and S2's vacuous test.

## Previous findings

- Round 2: M-a, M-b, M-c fixed (MongoDB's TEMPORAL_TEXT unchanged, consistent with JDBC); S-c fixed (with S6's side
  effect); S-e, S-f fixed; S-a fixed, but the Decimal residue remains (S4); S-d partial, honestly recorded; M-d, S-b, S-g
  honestly left open.
- Round 1: M1-M3 have tests in `DatePrecisionAuditCasesTest`, fixed by design; S2 fixed; S3 fixed, but it opened the new
  S3 above.
