# Independent audit: the datetime-precision spike (2026-12-05)

Branch `origin/claude/spike-datetime-precision-f4703r` (head 6603fba7, code 60ac7fc0) against `origin/main` 837c14a5.
Read in this order: the main-code diff and the files around each hunk, the tests, then SPIKE.md. "Read" = from the code
or the pinned sources (file:line on the spike branch). "Run" = an untracked probe test I added to a scratch worktree
(never committed, deleted afterwards), run with `bazel test //core:core_tests_integration[_h2|_sqlite]
--test_filter=...AuditConcatProbeTest`, on the branch and on main. Logs: `/tmp/claude-0/s/840299938062/scratchpad/probe/`.

## Verdict

The direction holds: the precision is legend-pure's rule, it is stated in the type-checker, it travels in the plan as
data, it does not read the edition, and it adds no hook. But the build as it stands is **not landable**. Putting the
precision INSIDE the type leaks into places the spike did not erase. I ran three of them, and they give wrong answers
or new refusals on the PRODUCT road that main does not give. The "0 verdicts moved" result is true, but it only shows
that no test exercises these shapes.

## MUST-KNOW findings

**M1. A type variable keeps the FIRST argument's precision, so a value's fraction is silently dropped (run).**
`InferenceKernel.compatibleRebind` treats precision as irrelevant (`InferenceKernel.java:2356`, "precision-agnostic").
When `T` is already bound to `PrecisionDate(3)` and then meets `PrecisionDate(0)`, or the other way round, or a plain
`DateTime`, the rebind is accepted and the first binding is kept (`:647`). `DatePrecisions.refine` then returns that
inherited type unchanged whenever its own rule says "unknown" (`DatePrecisions.java:85`). The reader presents every cell
at the stated digits, and `PureDateLiteral.presentedAt` cuts extra digits without a word (`PureDateLiteral.java:343`).

| query (DuckDB; SQLite the same) | main | spike |
|---|---|---|
| `[%2015-04-15T13:11:11]->add(%2015-04-15T13:11:12.338)->last()` | `…12.338000000Z` | `…12.000000000Z` (data lost) |
| `[%2015-04-15T13:11:11]->concatenate([%…:12.338])->max()` | `…12.338000000Z` | `…12.000000000Z` (data lost) |
| `[%…:11.338]->add(%…:12)->last()` | `…12.000000000Z` | same text, but stated at 3 digits (`.000`, where legend-pure has none) |

Pure-side wrong digits fail legend-pure's equality. A lost fraction is "data lost", which AGENTS.md never accepts. Any
generic function with two `T` inputs is affected (`concatenate`, `add`, `defaultIfEmpty`, `fold`'s accumulator, and
others). It is the same mechanism as main's 4c, a kind that says fewer digits than the value holds. There is one fix
for both: `presentedAt` should REFUSE when it would drop a non-zero digit (a stated precision contradicted by the data).
The rebind should also join two date bindings (`commonSupertype`) instead of keeping the first.

**M2. Concatenating two relations whose date columns have different stated precisions is now a compile error (run).**
`#TDS…#->extend(~d: x|%…:11.338)->concatenate(#TDS…#->extend(~d: x|%…:12))`: main answers both rows. The spike refuses
it with `TypeInferenceException: concatenate: column 2 ('d' DateTime) cannot unite with 'd' DateTime`, a message that
contradicts itself. The cause is that a relation's identity compares its column types with `equals`
(`InferenceKernel.java:2375`). The same will happen with a store column (plain `DateTime`) against a computed literal
column, and wherever else schema equality is used (union, join checks).

**M3. A relation's product `toString` no longer writes S312's DateTime text (run).**
`#TDS\nid\n1#->extend(~d: x|%2015-04-15T13:11:11.338)->toString()`: main writes `1,2015-04-15T13:11:11.338000000Z`. The
spike writes `1,2015-04-15 13:11:11.338`, the database's own cast. The cause is `ProductRelationText.valueText`
(`:380`, `t == DATE_TIME`) and `PLAIN_TEXT` (`:313`), which read the column type without erasing it. `toCSV`'s
`csvCell` (`:170`, `:298`) has the same unerased read (read only, not run). This is a product answer changed outside
any ruling.

**M4. The 81 erase sites are the design's weak point.** A grep finds 81 `withoutDatePrecision` sites in main code,
plus `heldKind` and the test edits, which matches SPIKE.md's 87. Four sites slipped in round 1. M1 to M3 are three more
classes the suites never reached, and I found further unerased reads by grep:
- `InferenceKernel.conformsUpValueLattice` (`:718`);
- `Numerics.compareKind` (`:129`);
- `GraphEmission.isDateFamily` (`:2848`);
- `EditionRules.canHoldATie`;
- `ExecuteChainAssembly:364`;
- `Overloads.refineParseDate:674`.

The probes I ran on `eval({d:Date[1]|…})` and on `compare` across kinds were harmless. The rest were not run.

Precision inside the type changes three things:
- **Type equality.** `PrecisionDate(DT,3) != DateTime`, which caused M2.
- **Type-variable binding.** The first binding wins, which caused M1.
- **Every `== Primitive.X` check written before this spike**, which caused M3.

Subtyping and overload choice are erased correctly (`typeFit`, `primitiveFqn`, `isPrimitiveSubtype`), and I found no
overload that changed.

**Would a separate fact need fewer erasures? Yes, by construction.** Suppose the digits were a field beside the type,
on `ExprType` or on the node:
- None of the 81 `== DATE_TIME` and `instanceof Primitive` sites would change.
- Schema equality and type-variable binding would be untouched.
- The OneEquality growth from erasure wraps and the +1 contract member would mostly go away.

The cost is that the fact needs explicit propagation through what passes a value along. The list of such functions
already exists, in `HeldValues.valuesOf` (toOne, first, at, filter, sort, take, and so on) plus `if`, `match` and a
collection literal. That propagation is exactly where M1 shows the type route gets the answer wrong anyway. The
precedent, `PrecisionDecimal` inside the type, carries the same latent M2 for decimals. Recommendation: spike the
separate-fact form, or else land the type with a guard that fails any `== Type.Primitive.DATE_TIME` or `DATE` read that
was not erased (an ArchUnit or source scan) plus M1's two fixes.

## SHOULD-KNOW

**S1. The rules against the pinned sources (read).**
- **A literal.** The digits as written. Matches `DateFormat.parsePureDate` (m4 `DateFormat.java:455-482`).
- **`date()` with six arguments.** An Integer second gives the second. A written Float or Decimal second gives the
  digits after the point. This matches compiled legend-pure, `CoreHelper.newDate`
  (`legend-pure-runtime-java-engine-compiled/.../CoreHelper.java:383-412`): a Float goes through
  `BigDecimal.valueOf(double).toPlainString()`, and a Decimal through `toPlainString`, where no point means the second.
  The interpreted runtime uses the value's name (`NewDate.getSecondAndSubSecond`).
  - Lite uses `Double.toString` (`DatePrecisions.java:155`), so `11.10` gives 1 digit, as compiled legend-pure does.
  - A Decimal `11D` gives 0 digits, which matches.
  - For a Float second below 0.001 written in exponent form, lite answers "unknown" where legend-pure gives a digit
    count. That is safe.
- **`adjust`.** It keeps the input's digits: `AbstractDateWithSubsecond.addMilliseconds/Micro/Nano` (`:60-110`) refuses
  when the input has fewer than 3, 6 or 9 digits. `DateWithSecond` (`:45-60`) refuses every subsecond unit. A zero
  amount returns the date itself (`AdjustDate.adjustDate`). The spike's thresholds match. Leaving a finer unit "unknown"
  (`DatePrecisions.java:124`) is consistent with ruling 2.
- **`parseDate` of a literal.** The written digits. A zone shifts by `addMinutes` and keeps them
  (`DateFormat.java:460-482`). Lite's regex also accepts a space separator, which legend-pure's parser refuses
  (`DATE_TIME_SEPARATOR = 'T'`). That is a pre-existing difference.
- **max, min, greatest, least.** These are legend-engine's standard Pure, not legend-pure: `if($left < $right, |$right,
  |$left)` (`core_functions_standard/date/aggregator/max.pure:17-30`), and `greatest` calls `max`
  (`collection/greatest.pure:22-34`). The answer is one of the inputs, so "common precision where they agree" is right.
- **`if`.** Correct (`IfChecker.java:71`).
- **Missing.** Only the type-variable passing in M1. `now()`, `today()` and `timeBucket` were not read by the spike
  either.

**S2. The four places that read "unknown" (read).**
- **ValueBridge.** Refuses by name (`ValueBridge.java:346`, "DATE PRECISION UNSTATED"). Not a default.
- **MixedEncoding's slot kind.** Refuses by name (`NotImplementedException`, `MixedEncoding.dateTimeKind`). Not a
  default.
- **The needle's kind.** `dateTimeKind(e,false)` returns `DateTime` (`MixedEncoding.java:504, 1265`). I followed every
  caller: `kindOf`, `kindOfValue`, `kindThroughUpcasts`, `oneKindOf`, `channelsOf`, `TaggedLists.sameElement` and
  `contains`. All of them read the kind through `KindFamilies.of`/`family()`, which maps any `DateTime(n)` to
  `DateTime`. So no digit is ever read from a needle, and no answer depends on it. It is a family label written in the
  vocabulary of a precision. The honest fix is to return the family (`MixedEncoding.family`) and delete the "default".
- **The edge Presenter.** `Presenter.legendPure` still trims MINIMAL quietly (`Presenter.java:442, 456`). This is a real
  remaining default, on legend-pure's door.
- **A trim the spike missed.** `testexec/SideShapes.valueLane` (`SideShapes.java:342`) trims EVERY TIMESTAMP-slot
  cell in the test runner's value lane, stated digits included. SPIKE.md's "1 of 1 trims" counts only the PCT harness.
  The full inventory is three: ValueBridge (deleted), Presenter (product edge) and SideShapes (test runner).

**S3. The lowering decides a type (invariant 2).** `MixedEncoding.heldKind` (`:1281`) re-types `PrecisionDate(Date, n)`
as a DateTime. `Scalars.dateKind` (`:4127`) erases the same type to "Date". These two disagree. legend-pure's `adjust`
returns the input's class, so the type-checker should state base `DATE_TIME` when the digits are stated. Then
`heldKind` can be deleted.

**S4. Stale text in SPIKE.md and javadoc.**
- SPIKE.md §1 says a finer `adjust` unit is "refused at compile time with legend-pure's sentence". §8 and the code
  (`DatePrecisions.java:124`) do not refuse it.
- `DatePrecisions`' class javadoc (`:34`) says "a literal keeps its plain type". `Typer.dateType` (`:2148`) now types a
  literal at the second or finer as `PrecisionDate`.

## Q4. "0 verdicts moved": how it was measured

The measure is a JUnit case-by-case comparison of six DuckDB targets (6,934 cases), plus byte-identical corpus rosters
and 5,618 host-verdict rows. It is sound for verdicts. It cannot see an answer change in a shape no test writes (M1 to
M3), and it covers DuckDB only.

For the 23 tests, channel A hands lite's value back to legend-pure's own `assertEq`. That equality compares the
subsecond text (`AbstractPureDate.equals`), so a wrong digit count fails the test. This makes the passes meaningful for
22 of the 23. I traced each rule by reading:
- `adjust` of a second-precision literal gives `PrecisionDate(Date,0)`, presented as a `DateWithSecond`;
- `date(…,59.999D)` gives 3 digits;
- `parseDate('…35.231-0500')` gives 3 digits.

The exception is #21, `testParseDateTypes`: its asserts read only `instanceOf` and `hasSecond`, so its `.000000` rests
on the spike's uncommitted probe print alone.

## Q5. Findings on main

- **4b is confirmed (read).** `parseDate.pure:72-80` asserts only `assertInstanceOf($dt, DateTime)` and `hasSecond`.
  On main the trim turns `.000000000` into a `DateWithSecond` and the test passes. Legend-pure's `.000000` is never
  produced. This is NOTE grade: the pass says nothing about the digits.
- **4c is confirmed (read).** Main's `MixedEncoding.java:213-215` and `:803-804` give a non-literal DateTime the kind
  `DateTime`, and `RowDecode.presented` then applies `presentedAt(0)`. The spike's probe ran it on main:
  `…11.000000000Z`. It is a **wrong answer on main today in EVERY edition**, the product (lite) included: the probe went
  through lite's door, and the tagged encoding is core lowering that no edition reads. Rank it MUST-KNOW as a defect on
  main, whatever happens to the spike.

## Q6. The two narrowed carriers on other databases (run on H2 and SQLite; Postgres not run)

| query | DuckDB | H2 | SQLite |
|---|---|---|---|
| `%…:11.338` | `.338000000Z` | same | same |
| `%…:11.100` | `.100000000Z` | same | same |
| `%…:11.123456` | `.123456000Z` | same | same |
| `date(2015,4,15,13,11,11.338)` | `.338000000Z` | refused: "a date-time constructor reached H2, which has no make_timestamp()" (H2 has no `date()` today) | `.338000000Z` |
| `date(…,11.100D)` | `.100000000Z` | refused, as above | `.100000000Z` |

I found no change in answers on H2 or SQLite. SQLite's `MAKE_TIMESTAMP` is printf text with up to 6 digits and
`rtrim('0')` (`SQLite.java:2825-2833`). The stated count pads it back correctly.

By reading Postgres:
- `CAST(… AS TIMESTAMP)` and `make_timestamp` hold microseconds, so the root literal of 6 digits or fewer is safe.
- On a database whose TIMESTAMP is coarser than the stated digits, the reader would pad zeros over a truncated value
  instead of refusing. M1's `presentedAt` refusal would also catch this case.
- Trino casts to `TIMESTAMP(6)` and `(9)`, and MariaDB writes `DATETIME(6)`. Neither should cut 6 digits.

Recommendation: keep the carriers, after M1's refusal lands and one Postgres channel A run.

## Q7. The pins

- **CoreContractLedger 1,368 to 1,370.** One member is `Type.withoutDatePrecision`, reached from the test runner. It
  would not exist under the separate-fact design (M4). The other is the 8-argument `Column`. It is inherent while the
  test runner copies columns. A core `Column.renamed(name)` would serve both HostSideBatching and `PlanRunner.named`.
- **OneEqualityLedger +41.** The file-based count includes all of `MixedEncoding`, so its tagged-slot presentation kind
  (`dateTimeKind`, `heldKind`, the refusal) is counted as comparison code although it is presentation. That is
  **misclassified in substance, but correctly counted by the rule**. Do not move the code to escape the count. The other
  lines are erasure wraps in `Equalities`, `EqTagged`, `EqForm`, `VerdictSql` and `EqualityClasses`. They are inherent
  to the type design and avoidable with a separate fact. S3's fix (delete `heldKind`) and S2's (needle returns a family)
  would remove some of the MixedEncoding lines.
- **Channel B ratchets.** The −2.8% judge characters is a shrink: re-pin it down. The +5,289 bytes of plan JSON is
  inherent to carrying the digits. It could be cut by writing `date` only on value-root columns, because a relation
  cell's digits are re-spelled at nine by every product writer (S312). They are still presented by `JdbcDecode`
  (`ColumnFacts.java:79` writes them on relation columns too).

## Q8. The six rulings, restated, with recommendations

1. **Land the type design at these pin costs?** Not yet. Fix M1 to M3 first, then either add a guard on unerased date
   reads or spike the separate-fact form (M4).
2. **`adjust` by a finer written unit.** legend-pure refuses it when it runs; legend-engine computes it inside a store
   query. Recommend: refuse in legend-pure's edition, in the type-checker (the edition's one reader). Leave it
   "unknown" (computed by the database) in the lite and engine editions. Ledger the difference.
3. **S118 and the edge's MINIMAL trim.** S118 is stale. It says lite's LEAN JSON and CSV write MINIMAL (read:
   `SEMANTICS_REGISTER.md:153`), but `CellText.productDate` writes nine digits per S312 (`d-register-rows-2026-11-16.md`
   rows 17-18). Recommend: rewrite S118 to cover only legend-pure's door. Refuse an unstated value there as the harness
   now does, instead of trimming. Also decide `SideShapes.valueLane`'s trim (S2).
4. **Product writers at the stated precision (a change of S312).** Recommend no: keep nine digits and `Z` (the user's
   2026-11-22 ruling). The stated digits are a compatibility-door concern for presentation.
5. **The two narrowed carriers.** Keep them: no answer moved on DuckDB, H2 or SQLite (run). This is conditional on M1's
   `presentedAt` refusal and one Postgres run.
6. **The needle's remaining "default".** It is not a value default, because only its family is read (S2). Recommend:
   return the family name and delete the default, rather than rule on it.
