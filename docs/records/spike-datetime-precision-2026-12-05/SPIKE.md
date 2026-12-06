# Spike: a DateTime's precision in the type-checker, the PCT trim deleted (2026-12-05)

Branch `claude/spike-datetime-precision-f4703r` from `main` 837c14a5. A spike: measured, not for landing as is.
Brief: the orchestrator's message of 2026-12-05; evidence it builds on:
`docs/records/honest-verdicts-2026-12-05/research-datetime-precision.md` (branch `claude/c07-wip-z7trsb`, af5455bf).
"Run" = measured with Bazel in this session; "read" = quoted from code with file:line.

## Round 4 (2026-12-06): the round-3 audit's fixes and the user's rulings (items 12-15, 18)

Code head `32031b07` (and this record's commit). Run, against `main` 837c14a5 and round 3's head.

| | |
|---|---|
| verdicts moved | **0** across 7,614 cases common with `main`'s baseline and 7,619 with round 3's (`core_tests`, both guard targets, `guardrails_edge`, `edge_tests`, compatibility's tests both ways, PCT A on DuckDB, channel B, the print route), but the pin below |
| `OneSeamLedgerTest` | **unchanged** (one move during the round, `AdjustUnits` asking `EditionRules.comparisonFunction`, removed: the check compares two Integers, as every edition does) |
| `OneEqualityLedgerTest`, `CoreContractLedgerTest`, the census, `ObservabilityGuardrailTest` | unchanged, green |
| channel B essential judge chars | **668,174** with everything in (unchanged by this round; S5's nine-digit slot moved no judge text). The pin stays 667,997: its raise was blocked in this session by its permission check, and is the user's (item 15) |
| timeseries SQL (`ts_documents`, `timeseries_library`, `ts_island`, `ts_adversarial`; a print-only probe, never committed) | **identical to `main`**: 366,880 / 384,633 / 3,834,185 / 33,072 characters over 29 / 187 / 734 / 20 plans, plan by plan (two of `ts_island`'s swap places in the run order) |

What changed, by the audit's finding:
- **M1.** `DatePrecisions.stated` is memoised by identity and leaves a node whose fact is unchanged as itself; a
  statement and its query lets share one memo. `LetSharingTest`: a let whose rows carry a DateTime, read twice, is one
  CTE. The timeseries SQL above is `main`'s.
- **S1.** The pass runs again at the resolver's exit (`StoreResolver`, beside invariant 7's wall): a mapping's property
  expression the resolver splices in (the normalizer's `trustOne`, which the probe hit) carries its fact; a store's read
  is `ExprType.stored` (UNKNOWN). The read that refuses a lost fact is `compiler.spec.typed.WrittenDigits`, a
  `TypeInferenceException` (phase TYPE), not on `ExprType`, whose build target may not reach `error`
  (`tools/deps/core-layers.txt`). `DatePrecisionStoredTest` (a mapped DateTime in a mixed selection; `now()`). The
  audit's exact shape, a mixed `greatest` inside a project's column, is refused on `main` too ("a tagged value reached
  the renderer"), so the probe is a value root.
- **S2.** `MixedSelectionDateTimeTest` accepts `DataError` and H2's named `DialectCapability` only; the standalone patch
  too (regenerated, `252f24b6` on the local branch).
- **S3.** `%2015-01-01T00:00:00->adjust(1, DAYS) == %2015-01-02`: lite a compile error naming the fix; legend-pure's and
  legend-engine's doors `false` (run, DuckDB). In S118.
- **S4.** A stated column's text-carried temporal is presented at its digits (`RowDecode.temporalText`), and a Float
  second is read as legend-pure's `newDate` reads it (`BigDecimal.valueOf(double)`, CoreHelper.newDate:395): `59.990D` is
  `.990`, `59.990` is `.99` (`PctPlanRoutePrintTest`). Three typed-row pins move to the written digits
  (`AuditRound3Test.dateCarrierMicros`, `AuditRound5Test.fractionalSecondsStayLegal`,
  `TypeInferenceIntegrationTest.testDateFromSubSecondPrecision`): the same instants; the writers keep S312.
- **S5.** A mixed selection's candidate whose digits nothing fixes takes a nine-digit slot (`DateTime(9)`), not the
  second: nothing cut, nothing refused, on any database. In S479.
- **S6.** In S118. **S7.** The stale comments fixed.
- **Items 13 and 18.** `compiler.spec.edition.AdjustUnits` (S480): legend-pure's edition refuses a written amount in
  legend-pure's words and checks an unwritten one when it runs (`if($n == 0, adjust(...), fail('...'))`, one CASE, the
  product's raise typed as the slot). Its sentence drops legend-pure's `+0000`: the core writes no compatibility
  spelling (`CompatSpellingGuardTest`).

### Round 4's confirming audit: fixed, and the follow-ups (2026-12-06)
`audit-ROUND4.md` (branch `claude/c07-wip-z7trsb`, 14af2526): land after fixes. Fixed in the landing freeze, as the
orchestrator asked: F1 (S480 says a date through a parameter, a let or a StrictDate-typed value is computed in
legend-pure's edition), F2 (a branch that only raises -- `fail`, `typeRaise`, `assertRaise` -- states no digits in a
selection, so `adjust(1 - 1, ...)` keeps its date's digits: `PctPlanRoutePrintTest`), F4 (`MixedSelectionDateTimeTest`
catches no `DataError`). B1: the plan JSON pin behind the characters pin, measured with the ratchet generator
(`//pct:ratchets`, its output only; no pin edited), numbers in the report.
Follow-ups, not done:
- **F3.** `WrittenDigits`' message says "after inlining"; facts are also written at the resolver's exit. It labels an
  internal error as phase TYPE.
- **F5.** `TypedFrom` and other pass-through wrappers are not in `HeldValues.valuesOf`, so a stated root under `from()`
  is unknown (from round 3).
- **F6.** The inserted `fail` counts as a reached verdict (`StatementEffects.callsVerdict`) in a legend-pure-edition
  test body; no PCT test has the shape (the audit's inference).
- **F7.** Type `stated`'s memo as `IdentityHashMap`.
- **F8.** A StrictDate input with `adjust($n, HOURS)`: the raise is cast to TIMESTAMP (the abstract Date) beside a
  DATE-typed arm. Unrun.
- **F9.** `DatePrecisionStoredTest`'s `now()` check (`contains("T")`) is weak.
- **F11 (found in this round, 2026-12-06).** At legend-pure's door a last-step `toString()` of `adjust($n, finer)` is
  not lifted: option B's check puts an `if` before it, and the door's `PrintedRelations.mayBeASpelledDate` takes any
  `if` to be a possibly spelled date, so the run prints lite's text (`...:11.200000000Z` for
  `%...:11.20->adjust(1 - 1, MILLISECONDS)->cast(@DateTime)->toString()`, where legend-pure prints `...:11.20+0000`).
  A fix would read an `if` by its branches and a raise as no date. F2 itself is tested on the plan's stated digits
  (`DatePrecisionDoorTest.theCheckOfAZeroAmountKeepsTheDatesDigits`).
- **F10.** A Float second below 0.001 gives 5 digits in lite and in compiled legend-pure, 4 in interpreted legend-pure
  (negligible).

## Round 3 (2026-12-05, after the audit of round 2): the fact on the node

The audit of round 2 (`audit-ROUND2.md`, branch `claude/c07-wip-z7trsb` b468b76e): the separate fact is sound and beats
the in-type form; land after fixes. Round 3 made them, one commit each. This section supersedes round 2's where they
differ.

### The numbers
Head: the commit this record lands in (code head `7b3523ae`). Run, against `main` 837c14a5.

| | round 2 (`5039266e`) | round 3 (head) |
|---|---|---|
| where the fact lives | read from the tree on demand (`DatePrecisions`) by the planner and the lowering | **written on each node's `ExprType` by the type-checker** (one pass at inlining); planner and lowering read `info().statedDigits()` |
| invariant 6h (`//core:guardrails_edge`) | red (by the audit's reading; never run) | **green** (run) |
| `statedType` / lowering re-typing | yes | **deleted**; the Typer types `adjust` of a DateTime as DateTime |
| `OneEqualityLedgerTest` (13,857) | 13,857 | **13,854, a shrink, pinned down** |
| `CoreContractLedgerTest` (1,368) | 1,364 | **1,364** (`Column.named`) |
| `OneSeamLedgerTest` | green | **green** (S-b's dialect call reverted with S-b) |
| channel B essential judge chars (667,997) | 651,405 (carriers narrowed) | **668,174: +177, growth, NOT moved** (cause not isolated; the carriers are back, and the Decimal second now rides the text carrier) |
| verdicts moved | 0 | **0** across `core_tests`, both guard targets, `guardrails_edge`, `edge_tests`, PCT A and B on DuckDB, PCT A on H2, SQLite, MongoDB (`main` run too: identical) and Postgres, `corpus_duckdb` (rosters and 5,618 host rows identical), `corpus_h2` (committed rosters) |
| answers moved in lite's own tests (pins updated, toward legend-pure) | -- | `PctPlanRoutePrintTest` 2, `PureRelationTextParityTest` 2 (`adjust` keeps `.250`/`.000`, legend-pure's print), `PrintedRelationsTest` 1 (`adjust` of a DateTime is lifted: a DateTime now) |
| not done | -- | **S-b** (below) |

**S-b, not done (run).** A refusal at planning of a value root stating more digits than the dialect's TIMESTAMP keeps,
read from `SqlDialect.timestampColumnDigits`, was built and reverted: that fact is a COLUMN's width, and a computed
value's is the renderer's (`literalFractionDigits`, protected): Trino keeps 9 there and 6 in a column, so
`TrinoNanosecondTest` was refused a correct answer; on MongoDB (3) it moved `testParseDateTypes` (pass to fail) and
`testAdjustByMicroseconds`'s expected error; and it added a hook call site (one-seam 110 to 111). Doing it needs the
dialect's computed-timestamp width as a fact the planner can read through an existing seam: a design question.

### Channel B's +177, isolated (run, 2026-12-05)
Per test, `pct_channel_b_lite_essential` with a print-only line in `ChannelB` (never committed), `main` 837c14a5 against
`2361da3c`: 667,997 against 668,174 over the same 345 bodies; two tests moved, nothing else.
- `testDateFromSubSecond` +521: its third assert, `date(2015, 4, 16, 14, 51, 59.999D)`, now takes the text carrier its
  Float twin (`59.999`) takes: the statement is 1,355 on `main`, 1,876 on the branch, beside the Float's 1,878. It is
  probe 4a's fix (`DateCtorRule`: a Decimal literal is a `Type.PrecisionDecimal`, which `main`'s `== DECIMAL` missed, so
  `59.999D` reached a TIMESTAMP).
- `testAdjustByMicrosecondsBigNumber` -344: `adjust` of a DateTime is a DateTime (`Overloads.refineAdjust`), so the
  judge compares two DateTimes and no longer through the abstract Date's StrictDate-or-DateTime text compare (1,932 to
  1,760 and 1,999 to 1,827).
Back to 667,997 only by reverting 4a, which would put a Decimal second's written digits through a TIMESTAMP again
(cut past the database's width, the case the carrier exists for). The pin is not moved.

### Follow-up: `adjust` of a LatestDate (the orchestrator, 2026-12-05)
legend-pure refuses every time unit on `%latest` ("Invalid operation for LatestDate", m4 `LatestDate.java:129-161`);
`compiler.spec.edition.AdjustUnits` (register S480) leaves it out. To decide with the rest of S480's open case.

### Follow-up, not this round: S-b (the orchestrator, 2026-12-05)
A value root stating more digits than its database keeps for a COMPUTED timestamp (`parseDate` of nine digits on a
microsecond database, `adjust` by NANOSECONDS there) is padded over the database's cut and labelled WRITTEN. The fix is
to cap the stated digits, or refuse by name at planning, from the dialect's computed-timestamp width -- not
`timestampColumnDigits` (a column's width: Trino keeps 9 computed and 6 in a column, MongoDB 3), and read through an
EXISTING seam (the attempt above added a dialect call: one-seam 110 to 111). Today that width is the renderer's
protected `literalFractionDigits`. To design: where the planner reads that fact as data without a new hook call site.

### What changed
1. **The fact is the type-checker's, on the node** (form A, built after its sizing was sent). `ExprType` carries
   `statedDigits` beside the type -- out of its equality, hash and text, so no type comparison sees it. One bottom-up
   pass, `compiler.spec.DatePrecisions.stated`, writes it on every node when a body is inlined
   (`UserCallInliner.inlined`, the funnel of every `inlineBody`), so it survives inlining and a user function's body
   states what its caller's arguments fix. The planner (`PlanColumns.of`) and the lowering (`MixedEncoding`) read
   `info().statedDigits()`; nothing below the type-checker reaches `DatePrecisions` (6h green). `adjust` of a DateTime
   is typed DateTime by the Typer (`Overloads.refineAdjust`, beside `refineParseDate`; legend-pure's class), and
   `statedType` is deleted.
2. **The plan-time mixed-selection refusal is dropped.** An unstated date-time's slot kind is the second, as on
   `main`; the reader refuses a cut at run time (item 8). Whole-second values answer as on `main`.
3. **`Column.named(String)`**, one core entry for `HostSideBatching` and `PlanRunner.named`.
4. **MongoDB's decoder** presents a stated column at its digits (`RowDecode.stated`).
5. **S-b**: built, measured and reverted (see above).
6. **S-a**: the two narrowed carriers are REVERTED to `main`'s (a fractional `date()` and a root subsecond literal keep
   their text carrier), so carrier and fact agree per node, and no dialect's TIMESTAMP width is assumed in the lowering
   (MongoDB keeps 3). The Decimal second's carrier is fixed (4a: `59.999D` is a `PrecisionDecimal`).
7. **The rest**: S-c the edge `Presenter` has no unreachable branch and no digit-count guess (a structure's date as the
   reader decoded it); S-d `PureValueText` prints a stated value at its digits (an unstated one keeps its trim, the one
   left); S-e the plan is v62; S-f the probe test and `PureDateLiteral.trimmed()` are deleted (its last caller went); the three round-2 shrinks are pinned down, and round 3's shrink too.
8. **The standalone 4c fix** is a `DataError` in `RowDecode.presented` (the run-time error type of S181's other "never
   cut" refusals), with `MixedSelectionDateTimeTest`. Built on `main` alone as commit `f34d8412` (local branch, not
   pushed: the patch is `standalone-4c-on-main.patch` in this directory, `git am` applies it to 837c14a5). Run on
   `main` with it: `//core:core_tests_integration`, `_h2`, `_sqlite` green.

### Product-road refusals that remain (S-g): a draft register row, for the user to rule
- **R-a, the reader's cut refusal** (`RowDecode`, a `DataError`): a date-time whose value holds a non-zero digit past
  the digits its column or slot states is refused by name, never cut. On `main` with the standalone fix it fires for a
  computed date-time with a fraction in a mixed selection (`[%2015-01-01, parseDate('…:11.338')]->greatest()`), where
  `main` answers `…:11.000000000Z`; with the fact that query answers `…:11.338000000Z` and the refusal fires only where a
  stated precision is contradicted (none in the suites).

### The rulings still open, worded to be put to the user
1. **S118, rewritten** (proposed text): "legend-pure prints a DateTime at the precision it was written. Lite states
   that precision where legend-pure's rules fix it from what the program writes -- a literal; `date()` with a written
   second; `adjust`, keeping its input's; `parseDate` of a written text; a selection whose candidates agree; what passes
   a value on -- as a fact the type-checker writes beside the type, which the plan carries as data and the reader
   presents each value at, on every door. Where nothing states it (`now()`, a store column, a computed second,
   candidates that differ), lite's own writers write nine digits (S312), legend-engine's door nine digits, and
   legend-pure's door the instant as read, but for a last-step `toString()`, which writes the digits the instant shows
   (`PureValueText.dateTime`, the one trim left); PCT channel A refuses such a value by name. A value whose data
   contradicts its stated precision is refused, never cut."
2. **`adjust` by a finer unit**: "`%2015-04-15T13:11:11->adjust(1, DurationUnit.MILLISECONDS)`, a written non-zero
   amount in a unit finer than the input holds: legend-pure refuses it when it runs -- a bare
   `UnsupportedOperationException` with no message for a whole-second input (`DateWithSecond.addMilliseconds`, read:
   legend-pure-m4 `DateWithSecond.java:45-47`), 'Cannot add milliseconds to a date that does not have milliseconds: ...'
   for a subsecond input of fewer than three digits (`AbstractDateWithSubsecond.java:67-69`); legend-engine computes it in SQL inside a store query (the corpus's
   `testAdjustWithMicroseconds`). Lite's answer, run on DuckDB (2026-12-05, `2361da3c` plus a probe, not committed; lite's JSON writer at each door):
   `2015-04-15T13:11:11.001000000Z` on lite's road and at both doors (the database computes it; `.33` by one
   millisecond answers `.331`, where legend-pure refuses with its message). Lite now states no precision for the result and lets the database compute it, in
   every edition. Keep that, or refuse it in legend-pure's edition in the type-checker (the edition's one reader) and
   leave it unknown in lite's and legend-engine's? A register row either way."
3. **S312**: "Lite's own writers (LEAN JSON, CSV, Arrow) keep S312's nine digits and `Z` for every time-bearing cell,
   whether or not its digits are stated; the stated digits shape only the compatibility doors' text. Keep S312 as ruled
   on 2026-11-22, or have lite's writers spell a stated value at its digits (a change of S312)?"
4. **The carriers**: nothing to rule. The two narrowed text carriers were reverted in round 3 (the lowering cannot know a
   database's TIMESTAMP width; MongoDB keeps 3); `main`'s carriers stand, with the Decimal second's carrier fixed.
5. **R-a**, the reader's cut refusal, as a register row; and the growth of channel B's essential judge characters
   (+177).

## Round 2 (2026-12-05, after the independent audit): the SEPARATE-FACT form

The audit (`docs/records/spike-datetime-precision-2026-12-05/audit-SPIKE.md`, branch `claude/c07-wip-z7trsb`
20e41839) found that the precision INSIDE the type leaks (M1 a type variable keeps the first binding's digits and a
fraction is cut; M2 two relations of different stated precisions do not unite; M3 a relation's `toString` changes text;
M4 81 erase sites). Round 2 keeps the DateTime type as on `main` and carries the precision as a FACT beside it. Sections
"The numbers" to 9 below describe the round-1 IN-TYPE form (code head `60ac7fc0`, record head `6603fba7`); this section
supersedes them where they differ. Head of round 2: the commit this record lands in.

### The two forms, measured the same way

DuckDB, against `main` 837c14a5; the in-type form's six targets (49 test targets, 6,934 cases), the separate-fact form's
the same six plus `//core:edge_tests` (52 test targets, 8,477 cases; `main`'s edge baseline run for it). Run.

| | in-type (`60ac7fc0`) | separate fact (round 2 head) |
|---|---|---|
| where the precision lives | `Type.PrecisionDate`, the node's type | `compiler.spec.DatePrecisions.digits(spec)`, read from the typed tree; the type as on `main` |
| erase sites (`withoutDatePrecision`, `heldKind`) | 87 | **0** |
| test verdicts moved | 0 | **0** (corpus rosters and 5,618 host-verdict rows identical; channel A 0 refusals) |
| the audit's M1, M2, M3 on the product road | wrong answer, refusal, text change (the audit's runs) | **pass** (`DatePrecisionAuditCasesTest`, 4 tests; they pass on `main` too, run) |
| `CoreContractLedgerTest` (count 9, pin 1,368) | 1,370 (+2) | **1,364 (−4, pinned down)** after round 2b: the test runner copies a column by `Column.renamed` and reaches one `PlanColumns.of` (4 arguments) where it reached the 3-argument one (1,369, +1, before 2b) |
| `OneEqualityLedgerTest` (ceiling 13,857) | 13,898 (+41) | **13,857 (0)** after round 2b: `MixedEncoding` net zero lines (its stale literal-only comments rewritten, the kind helper compacted; nothing moved to another file). 13,873 (+16) before 2b |
| channel B essential judge chars (pin 667,997) | 649,560, a shrink, not re-pinned | 651,405, a shrink, **pinned down** |
| channel B standard plan JSON (pin 12,152,587) | +5,289 bytes | **unchanged** (only a value root's column carries the digits) |
| trims deleted | 1 (PCT harness) | **3 of 3**: `ValueBridge` (harness), `SideShapes.valueLane` (test runner), the edge `Presenter`'s MINIMAL trim (refuses instead) |
| net lines, main code + bridge | +398 | **+307** |
| other pins moved | none | three SHRINKS pinned down: the edge's `trimmed` registry row (gone), `SideShapes` 281 → 261, the essential chars above |

### Other databases (round 2b head, run)
PCT channel A, all five suites (1,249 cases each), against each lane's pinned ledger: H2, SQLite, MariaDB, MySQL,
ClickHouse (in-process) and Postgres (unprivileged): **all green, 0 `DATE PRECISION UNSTATED`**. Postgres on `main` too:
5/5 green against the same ledger, so both answer alike there.

### What round 2 built (items 1-9 of the brief)

1. **The separate-fact form.** `DatePrecisions.digits(spec)` states the digits from the typed tree by the same rules as
   round 1, and passes them through what keeps its values (`HeldValues.valuesOf`), a non-wire cast, `if`, a written list,
   `concatenate` (node and call), `add`, and the selections, where every candidate agrees; anything else is unknown. The
   planner writes them on a value root's column (`PlanColumns.ofValue`, from `PlanMaker`'s value roots and the judges'
   value sides, `JudgePlans.rowsPlan`); the reader presents each cell at them (`RowDecode.stated`); the lowering reads them
   for a mixed slot's kind. No type changes, so schema equality and type-variable binding are `main`'s (M1, M2 cannot
   arise) and no `== DATE_TIME` needs erasing (M3, M4).
2. **M1, M2, M3 and a two-list union as tests** (`core/.../integration/DatePrecisionAuditCasesTest.java`): pass on
   `main` (run) and on round 2 (run). The in-type form fails M1-M3 (the audit's runs).
3. **`presentedAt` refuses to cut a non-zero digit** (`PureDateLiteral.presentedAt`): a stated precision the value
   contradicts is refused by name, never cut.
4. **The three trims.** `SideShapes.valueLane` deleted (the judges' value sides carry the digits); the edge's
   `Presenter.legendPure` refuses an unstated value root (`MINIMAL`) and a structure's nine-digit instant at legend-pure's
   door instead of trimming (a structure's text-carried date keeps its written precision: a first version refused those
   too and moved `PureDatesArrowTest`, fixed). What moved: no test verdict (the edge suites green); `SideShapes`' Java
   evaluation shrank 20 lines.
5. **The needle's kind** returns the family `DateTime`; the digit label (never read: the audit's S2) is deleted.
6. **4c alone, for `main`**: commit `7c7085f1` (`presentedAt`'s refusal plus `MixedSelectionDateTimeTest`). Cherry-picked
   onto `main` alone and run on the six targets: **0 verdicts moved, 49/49 green** (run); on `main` the selection now
   answers a named refusal instead of `…:11.000000000Z`; with the separate fact it answers `…:11.338000000Z`.
7. **Stale docs**: section 1 below (adjust's finer unit is unstated, not refused) and the `DatePrecisions` javadoc.
8. **`heldKind` deleted.** The lowering reads `DatePrecisions.statedType(spec)`: the type-checker's statement that a
   value whose digits it states is a date-time (an `adjust` declares `Date`; legend-pure answers the input's class).
   `Scalars.dateKind` is untouched (it never saw a precise type in this form).
9. **Postgres**: `//pct:pct_postgres` (channel A, all five suites, 1,249 cases) on the round-2 head, run unprivileged
   (`tools/postgres/as_unprivileged.sh`): **5/5 green against its pinned ledger, 0 `DATE PRECISION UNSTATED`** -- the
   two narrowed carriers and the deleted trim move nothing there. `main` was not run on Postgres (the suite's ledger is
   the comparison).

### Places that reach "unknown" (round 2)
The same six kinds of source as section 2. The reading sites: `ValueBridge`'s refusal (0 in channel A), `MixedEncoding`'s
refusal (0 in the suites, 2 in the probe: `now()` in a mixed selection), the edge `Presenter`'s refusal (0 in the edge
suites). No default to the second remains (the needle's is a family now).

### Rulings still the user's
The round-1 list (section 8) stands, with the audit's recommendations: (2) adjust's finer unit: refuse in legend-pure's
edition in the type-checker, unknown elsewhere, ledgered; (3) rewrite S118 for legend-pure's door, whose trim this round
replaces with a refusal (measured: nothing moved); (4) keep S312's nine digits; (5) keep the narrowed carriers (DuckDB,
H2, SQLite by the audit; Postgres above). New: whether to land the separate-fact form at its two growth pins (+1 contract
member, +16 equality lines).

## The numbers

Measured on DuckDB, `main` 837c14a5 against the branch head (the commit this record lands in; code head `60ac7fc0`),
the same six targets on each: `//pct:pct_duckdb` (channel A), `//pct:pct_channel_b`, `//core:core_tests`,
`//core:guardrails`, `//compatibility/test-runner:guardrails`, `//spec:corpus_duckdb` (49 test targets, 6,934 test cases).

| | |
|---|---|
| **trims deleted** | **1 of 1 in the PCT harness**: `ValueBridge.trimmedDates` (`main` `ValueBridge.java:63-68, 337-350`). The edge's own trim of a MINIMAL value (`Presenter.legendPure`, `Presenter.java:442, 456`) stays: it is product code, not harness, and was not in scope. |
| **places that reach "unknown"** | 6 kinds of source (section 2) and 4 reading sites: `ValueBridge.refuseUnstated` (reached **0** times in channel A), `MixedEncoding.dateTimeKind(e, true)` refusal (2 callers; reached **0** times in the suites, 2 in the probe), `MixedEncoding.dateTimeKind(e, false)` (a needle's kind: the one remaining default at the second), `Presenter`'s MINIMAL trim (2 lines, product edge). |
| **verdicts moved** | **0 test verdicts** (channel A 1,165 cases, channel B, core, the corpus: its fail and unordered rosters and all 5,618 per-assert host verdicts identical). **4 guard/ratchet tests** red, every one a pin that would move up (section 7). |
| **net lines** | +457 (579 added, 122 deleted, 54 files, docs excluded); +398 in main code and the bridge; the rest is the probe test (53) and one test's expectation. |
| **guards red** | 2 guards in `//compatibility/test-runner:guardrails` (`CoreContractLedgerTest` +2, `OneEqualityLedgerTest` +41 lines) and 2 channel B size ratchets (`pct_channel_b_lite_essential`: judge characters shrank 2.8% past the 1% band; `pct_channel_b_lite_standard`: plan JSON +5,289 bytes). `//core:guardrails` green. None was moved. |

The 23 trim-dependent tests of the research all pass with the trim deleted, each now carrying legend-pure's own
digits (a probe line per cell: `type=… slot=TIMESTAMP precision=WRITTEN date=DateDigits[subsecond=n]`), including
`testParseDateTypes`' `.000000`.

## 1. What was built

**The type.** `Type.PrecisionDate(Primitive base, int subsecondDigits)` (`core/.../compiler/element/type/Type.java:299`),
beside `Type.PrecisionDecimal`: a date whose written precision the program fixes, `subsecondDigits` after the second
(0 = the second). `base` is the declared type it refines (`DateTime`, or the abstract `Date` that `adjust` and
`parseDate` declare), and everything that is not about precision reads the base: `typeName()` is the base's, subtyping
and overload fit erase it (`InferenceKernel`: `primitiveFqn`, `nominalFqn`, `typeFit`, the score and unify arms), and
the join keeps it only where both sides agree (`commonSupertype`). Unknown is the plain base: nothing defaults.

**The rules: one class, `compiler/spec/DatePrecisions.java`**, the same in every edition (nothing reads the edition),
applied where every native call node is minted (`CallNodes.mint`, `CallNodes.java:49`), at `if`
(`IfChecker.java:71`) and at a literal's typing (`Typer.dateType`). Each rule was read in legend-pure's pinned source:
- a literal at the second or finer: its own digits (a literal at the hour or minute keeps its text carrier, unstated);
- `date(y,m,d,h,mi,s)`: an Integer second is the second; a written Float or Decimal second is the digits after its
  point (legend-pure `NewDate.getSecondAndSubSecond`: `valueName.substring(decimalIndex + 1)`); a computed one unknown;
- `adjust`: its input's digits (legend-pure `AbstractDateWithSubsecond`, `DateWithSecond`); a written non-zero amount in
  a unit finer than the input holds is left UNSTATED -- not refused, not defaulted (legend-pure refuses it when it runs,
  "Cannot add milliseconds to a date that does not have milliseconds"; legend-engine computes it in SQL inside a store
  query; section 8, ruling 2). A first version refused it at compile time and moved the corpus's
  `testAdjustWithMicroseconds`; that was dropped in round 1. A zero amount is the date itself (`AdjustDate.adjustDate`);
- `parseDate` of a written text: the digits written after its second (a zone suffix kept); otherwise unknown;
- a selection (`date::max`, `date::min`, `greatest`, `least`, collection `max`/`min`, `if`): the candidates' common
  digits where they agree; unknown where they differ or one is unknown (the database picks the winner).

**The plan.** `ExecutionPlan.DateDigits(int subsecond)` on `ExecutionPlan.Column` (`ExecutionPlan.java:700`),
beside `DecimalDigits`, written by `PlanColumns.date(type)` and carried by `PlanJson` (omitted when null, as
`decimal`). No flag: the digits are data. `ColumnFacts.precision` answers `WRITTEN` for a value root whose digits are
stated (`ColumnFacts.java:267`): the cell then carries its precision, so every reader that keyed on `WRITTEN`
(`ValueBridge`, the edge's `Presenter`) needs no change.

**The reader.** `JdbcDecode.temporal` presents each cell of a column with stated digits at them
(`PureDateLiteral.presentedAt(n)`, `JdbcDecode.java:325`), as a tagged slot's kind already presents its own
(`RowDecode.presented`).

**The trim.** `ValueBridge.trimmedDates` is deleted. A value root's date-time whose precision nothing states (the plan
says `MINIMAL`) is refused by name (`DATE PRECISION UNSTATED`, `ValueBridge.java:341`), never trimmed.

**The per-row form.** A mixed selection's tagged slot kind reads the stated digits (`MixedEncoding.dateTimeKind`,
`MixedEncoding.java:1256`; its three callers :214, :504, :805) instead of a written literal's alone; a date-time whose digits nothing states has no kind and
the encoding is refused by its caller.

## 2. Places that reach "unknown"

Counted by reading the code (`DatePrecisions.java`; the consumers named). "Unknown" is the plain declared type; nothing
defaults it.

**Where a precision is not stated (6 kinds, in `DatePrecisions`):**
1. any function with no rule: `now()`, `today()`, a store column, a parameter, a property, `toDateTime`-style
   conversions, `timeBucket`, `firstDayOf*` (`refine`'s fall-through);
2. `adjust` of an input that is itself unstated, by a unit the program computes, or by a WRITTEN unit finer than the
   input holds with a non-zero amount (legend-pure refuses it when it runs; legend-engine computes it in SQL inside a
   store query; see section 8);
3. `date()` of arity 4 or 5 (an hour, a minute: precise but not a digit count), or a computed fractional second;
4. `parseDate` of a text the program computes, or of a text with no second;
5. a selection whose candidates disagree or include an unstated one;
6. a literal at the hour or minute (its text carrier keeps it; no digit count says it), or with more than nine digits.

**Where an unstated precision reaches a reader (3 places):**
- `ValueBridge.refuseUnstated` (`ValueBridge.java:341`): a value root's date-time at `MINIMAL` in PCT channel A is
  refused by name (`DATE PRECISION UNSTATED`). **Measured: reached 0 times** in channel A on DuckDB (grep of the five
  suites' logs, both rounds).
- `MixedEncoding.dateTimeKind(e, true)` (a mixed list's and a mixed selection's tagged slot, callers
  `MixedEncoding.java:214, 805`): a computed date-time whose precision nothing states is refused by name
  (`NotImplementedException`), where until now it was presented at the second and lost its fraction (item 4c).
  **Measured: reached 0 times** in the six targets (the corpus's host log and every test log), twice in the probe.
- `MixedEncoding.dateTimeKind(e, false)` (a needle's equality kind): an unstated precision keeps the kind `DateTime`, as
  before -- the one remaining default at the second, kept because equality reads the kind's family there, not its
  digits. A residue to name, not a fix.
- Outside the PCT harness, `ColumnFacts.precision` still answers `MINIMAL` for an unstated value root, and the edge's
  `Presenter.legendPure` (legend-pure's door) still trims it (`Presenter.java:442, 456`). That trim is the product edge's,
  not the harness's; this spike did not delete it.

## 3. The three probes (item 4)

**4a. `testDateFromSubSecond`: why a later assert came back a TIMESTAMP (read + run).** The test's three asserts are
`date(…, 11.0)`, `date(…, 59.999)` and `date(…, 59.999D)` (legend-pure `date/creation/date.pure:126-128`). On `main`,
`DateCtorRule` writes the text carrier only when the second's type is `== Type.Primitive.FLOAT` or
`== Type.Primitive.DECIMAL` (`DateCtorRule.java:105-106` on main). A Decimal LITERAL is typed `Type.PrecisionDecimal`
(`Typer.java:615`, `decimalType`), never the plain `DECIMAL`, so the third assert went to `MAKE_TIMESTAMP`. The probe line
on the branch shows exactly that split: `11.0` and `59.999` arrive in a `TEMPORAL_TEXT` slot, `59.999D` in a `TIMESTAMP`
slot (run: a temporary print in `ValueBridge`, not committed). The same type test sits in `Scalars.datePrecision`'s
`date()` arm (`Scalars.java:3685-3689`), so on `main` `date(…, 59.999D)->hasSubsecond()` would answer from the SECOND
arm (read; not run). On the branch the Decimal second is stated (3 digits) and presented exactly; the text path also
accepts a `PrecisionDecimal` second now (`DateCtorRule.java:105-107`).

**4b. `testParseDateTypes`: a vacuous pass (read + run).** Its asserts are `assertInstanceOf($dt, DateTime)` and
`assert($dt->hasSecond())` over `parseDate('2014-02-27T00:00:00.000000')`, then the StrictDate pair (legend-pure
`string/parse/parseDate.pure:72-80`). Neither reads the fraction's digits. On `main` the trim turned the cell
`…00:00:00.000000000` into `…00:00:00` (a DateWithSecond): still a DateTime with a second, so it passed with legend-pure's
answer `.000000` never produced. On the branch the cell arrives stated at 6 digits: `2014-02-27T00:00:00.000000`
(probe line `date=DateDigits[subsecond=6] cells=[2014-02-27T00:00:00.000000]`), legend-pure's own answer. The pass is
vacuous as to the digits on `main`, exact on the branch.

**4c. A computed date-time in a mixed selection loses its fraction: CONFIRMED on `main` (run).**
`core/src/test/java/com/legend/integration/DatePrecisionProbeTest.java` (prints only), run on both trees, DuckDB:

| query | `main` | branch |
|---|---|---|
| `[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->greatest()` | `2015-04-15T13:11:11.000000000Z` (fraction lost) | `…:11.338000000Z` |
| `[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->max()` | `2015-04-15T13:11:11.000000000Z` (fraction lost) | `…:11.338000000Z` |
| `[%2015-01-01, now()]->greatest()` | `…T18:56:09.000000000Z` (fraction lost) | refused by name ("a date-time among mixed kinds whose written precision the compiler does not state") |
| `[%2015-01-01, %2015-04-15T13:11:11.338->adjust(1, MILLISECONDS)]->greatest()` | refused: "a date-precision predicate over the abstract Date type is not statically decidable" | `…:11.339000000Z` |
| `[%2015-01-01, %2015-04-15T13:11:11.338]->greatest()` (literal) | `…:11.338000000Z` | `…:11.338000000Z` |
| `[%2015-01-01, parseDate('…:11.338')]` (a list, no selection) | `…:11.338000000Z` | same |
| `[%2015-01-01, date(2015, 4, 15, 13, 11, 11.338)]` | refused by DuckDB: "Cannot deduce template type 'T' in function: list_value" (the text carrier beside a DATE) | `…:11.338000000Z` (the written second now rides a TIMESTAMP, item 5) |
| `[%2099-01-01, now()]->greatest()` | not run on `main` | refused by name, as `now()` above |

An intermediate branch commit (`eecb551f`) let an unstated candidate fall back to the untagged carrier; that answer is
not trusted (the fallback can hand a StrictDate winner back as a date-time; not run) and was replaced by the refusal.

The cause is as the research read it: a computed element's slot kind was `DateTime` (`MixedEncoding.java:214-215, 500-501, 803-804` on
main: three literal-only sites, the last the selection's encoding) and the reader presents that kind at the second (`PureDateLiteral.presentedAt(0)`). A plain mixed LIST is not
affected (it is not tagged on DuckDB: same JSON on both trees).

## 4. The lowering's one-off text paths (item 5)

Each is listed with what the stated type makes of it. Two were narrowed on the branch, as a separate commit
(`c4be52e3`), and the round below measures them; the rest are untouched.

| carrier | lines (branch) | keeps | redundant once the type carries the digits? |
|---|---|---|---|
| `RootLiterals.swap`, a root literal at the hour, the minute, or a subsecond | `RootLiterals.java:37-58, 83-91` | the written text, `TEMPORAL_TEXT` | **subsecond with ≤ 6 digits: yes, narrowed** (the literal's type states the digits; the TIMESTAMP holds six). Hour and minute: no (not a digit count). 7-9 digits: no (no TIMESTAMP lite runs on holds them). |
| `DateCtorRule`, `date()` with a fractional second | `DateCtorRule.java:101-136` | `STRFTIME` + `RTRIM '0'` text | **a written second: yes, narrowed** (`MAKE_TIMESTAMP` + the stated digits; the S181 refusal past 6 digits kept, `keptSecond`). A computed second: no -- its digits are row data, and `RTRIM` is itself a default (minimal digits) where legend-pure keeps the number's text. |
| `DateShifts`, adjust of a partial date | `DateShifts.java:139-162` | a year or year-month text | no: a partial date is not a digit count. |
| `DateShifts`, adjust of a literal with more than 6 digits | `DateShifts.java:163-182` | the source's 7th-9th digits as text | no: the TIMESTAMP holds six. |
| `timeBucket`'s zero padding | `Scalars.java:727-741` | `.000…` text of the input literal's length | yes in principle, for ≤ 6 digits, once a `timeBucket` rule states the input's digits; not built (its rule was not read in the pinned sources). |
| `Scalars.datePrecision` / `datePrecisionOrUnknown` | `Scalars.java:2678, 3666-3711` | a precision RANK, re-derived from the tree in the lowering (invariant 2's territory) | partly: it now reads the stated type first (`Scalars.java:3694-3697`); its literal, `date()`-arity and upcast arms duplicate `DatePrecisions.digits`, and its `DateTime → SUBSECOND` arm is a default. Folding it into the type-checker needs the rank for hours and minutes too (a `PrecisionDate` that says HOUR/MINUTE). 9 callers. |
| `MixedEncoding`'s literal-only `DateTime(n)` | `MixedEncoding.java:214, 504, 805, 1256-1281` | a slot kind | **replaced**: reads the stated digits (item 4c). |
| `Overloads.refineParseDate` (a typer refinement, not a text) | `Overloads.java:673-690` | parseDate of a literal typed DateTime/StrictDate | overlaps `DatePrecisions.parsed`; one could hold both. Not merged. |

## 5. Verdicts moved

**None.** `tools/verdicts.py`-style comparison of every JUnit case (6,934 on each side) moved exactly four, all pins
(section 7). The corpus lane's measured rosters (`duckdb-fail-roster.txt`, `duckdb-unordered-register.txt`,
`duckdb-skipped-roster.txt`) are byte-identical to `main`'s, and so is every row of `judge-host.tsv` (test, assert,
verdict; 5,618 rows). Channel A: 1,165 cases, the same verdicts, no `DATE PRECISION UNSTATED`.

What the first branch round moved, and what fixed it (each found by the run, fixed in the type's readers, not in a
test): `TypeCheckerTest.dateLiteralsTypeByPrecision` (the literal's type is now `PrecisionDate`: the expectation
updated, the hour and minute cases added); `DatesTypedByTheirColumnsTest` x2 (an hour/minute literal and a store column
had lost their tagged kind: restored); `PctPlanRoutePrintTest` (`LiteralUnroll.literal` matched a date literal only by a
`Primitive` type: erased); channel B's 17+19 `UNJUDGED … no typed form` (the database judge's kinds: erased where the
judges read a side's type, `VariantEquality.sideType`, `CanonRider.Wrap`); corpus `testConvertLiteral` (a `match` over a
date literal), `testDateTimeInQuery` (a graph leaf's `Fold.jsonDateWrap`), and `testAdjustWithMicroseconds` (the
compile-time refusal of a finer unit: dropped, section 8).

## 6. Lite's own result writers at the stated precision

**Measured: no change, because the product's writers do not write MINIMAL today.** Every time-bearing cell the
product writes, a value root's included, is spelled nine fraction digits and `Z` (`CellText.productDate` →
`productTime`, `CellText.java:251-263`; register S312, amended by the user 2026-11-22: "always pretty print to iso
nanos"). The probe's JSON on `main` shows it for value roots: `parseDate('2015-04-15T13:11:11.330')` writes
`2015-04-15T13:11:11.330000000Z`, a second-precision adjust writes `…:12.000000000Z` (run). Presenting a cell at its
stated digits before the writer changes nothing it writes, because the writer re-spells every instant at nine digits.
So **S118's sentence "lite's own outputs (LEAN JSON and CSV) write a VALUE root's DateTime … at the precision its
digits show" is stale** (read: `docs/SEMANTICS_REGISTER.md:153`; S312 superseded it for the product). Where MINIMAL still
shapes text: the compatibility edge's `Presenter.legendPure` (legend-pure's door), which trims a `MINIMAL` cell
(`Presenter.java:442, 456`); with the branch, a stated column is `WRITTEN` there and printed at its digits. What the
user would rule: whether the product's writers should spell a value at its stated precision (a change of S312), or keep
nine digits; and whether S118's row is rewritten to say where MINIMAL still applies (the edge alone).

## 7. Guards

Every red guard is a pin that would move up. None was moved.

| guard | `main` → branch | what moved it |
|---|---|---|
| `CoreContractLedgerTest` (count 9) | 1,368 → 1,370 | the test runner reaches two new core members: `Type.withoutDatePrecision` (the judges erase a stated precision: `CanonRider`, `VerdictSql`, `AssertVerdicts`, `DatabaseJudge`) and `ExecutionPlan.Column.date()` with the 8-argument `Column` (`HostSideBatching` copies a column). |
| `OneEqualityLedgerTest` | ceiling 13,857 → 13,898 (+41) | `MixedEncoding` +40 net (`dateTimeKind`, `heldKind`, the refusal), the rest the erasure wraps in `Equalities`, `EqTagged`, `EqForm`, `VerdictSql`, `EqualityClasses`. |
| channel B `Essential judge characters` | 667,997 → 649,560 (−2.8%, past the 1% band) | a shrink the ratchet asks to re-pin; not re-pinned. |
| channel B `Standard judge plan JSON` | 12,152,587 → 12,157,876 bytes (+5,289) | the plan's new `date: {subsecond}` on each stated column. |

Red in the first round and made green without a pin, by moving code: `WriterCarriageGuardTest` (the decoder presents
through `RowDecode`'s one registered `presentedAt`), `ErrorShapeGuardrailTest` (a `default -> 0` in the adjust rule:
every `DurationUnit` named), `PlatformNamesGuardrailTest` (FQN strings replaced by the `Pure.AT_*` catalogs),
`JavaEvalLedgerTest` (no line added to `JudgmentFacts`). The one-seam rule: the change adds no hook, no flag and no
"what am I" method; the rule set reads no edition (read: `DatePrecisions.java` takes the call and its arguments only).

## 8. What the user must rule

1. **Land the design or not.** A precise date type (`Type.PrecisionDate`) beside `PrecisionDecimal`, minted by one
   rule class, carried in the plan as data, presented by the reader; the harness trim gone. It costs the two guard pins
   above (+2 contract members, +41 equality lines) and two ratchet re-pins, and 87 places that read a date type
   erase the precision (`Type.withoutDatePrecision`, `MixedEncoding.heldKind`: counted by grep): the type is new, and every `== DATE_TIME` written before it
   is a place it could slip through (four slipped in the first round; the suites caught them).
2. **`adjust` by a unit finer than the input holds** (`%2015-04-15T13:11:11->adjust(1, MILLISECONDS)`). legend-pure
   refuses it when it runs ("Cannot add milliseconds to a date that does not have milliseconds", or a bare
   `UnsupportedOperationException` from a second-precision date; a zero amount is the date itself); legend-engine
   computes it in SQL inside a store query (the corpus's `testAdjustWithMicroseconds`, `dateadd(microsecond, 123456,
   …)`). The branch states no precision for it (unknown), refuses nothing, and lets the database compute it, as
   `main` does. A compile-time refusal "in every edition" moved that corpus test, so it is the user's to rule: refuse
   in legend-pure's edition, or leave it unstated. No PCT test exercises it.
3. **Where MINIMAL still applies.** S118's row says lite's own LEAN JSON and CSV write MINIMAL; they do not (S312:
   nine digits and `Z` for every time-bearing cell). Where it still applies is legend-pure's door
   (`Presenter.legendPure`) for an unstated value. Rewrite S118, and decide whether that trim goes the same way (refuse
   an unstated value at legend-pure's door, as the harness now does).
4. **The product writers at the stated precision** (section 6): today they write nine digits always (S312). Changing
   that is a change of S312, the user's ruling of 2026-11-22.
5. **The two narrowed text carriers** (`c4be52e3`: `date()`'s written fractional second and a root literal's ≤ 6
   subsecond digits ride a TIMESTAMP with stated digits). Measured on DuckDB only. Other databases' TIMESTAMP widths were
   not run (section 9); keep or revert.
6. **The needle's default.** A needle's equality kind still defaults an unstated date-time to `DateTime` (the second):
   the one remaining default. Equality reads the kind's family, so no answer moved; it is named, not fixed.

## 9. Not run

- Every database but DuckDB: H2, Postgres, SQLite and the server and cloud lanes (PCT channel A and B there, H2's
  corpus). The narrowed carriers (`c4be52e3`) and the decoder's presentation are the parts a database could answer
  differently (a TIMESTAMP's width).
- `//gates:local`, the heavy lanes, the stress corpus, the edge's own test suites (`//core:edge_tests`,
  `//compatibility/test-runner:tests`), lite's own PCT channel A (`heavy`).
- `[%2099-01-01, now()]->greatest()` on `main` (the probe ran it on the branch only), and the intermediate fallback
  commit's answer to it.
- `date(…, 59.999D)->hasSubsecond()` on `main` (item 4a's claim about `Scalars.datePrecision` is read, not run).
- `now()`'s and `today()`'s precision in legend-pure (not read; they are unstated on the branch).
- `timeBucket`'s precision rule (not read; its text carrier is untouched).
