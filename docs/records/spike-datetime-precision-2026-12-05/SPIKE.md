# Spike: a DateTime's precision in the type-checker, the PCT trim deleted (2026-12-05)

Branch `claude/spike-datetime-precision-f4703r` from `main` 837c14a5. A spike: measured, not for landing as is.
Brief: the orchestrator's message of 2026-12-05; evidence it builds on:
`docs/records/honest-verdicts-2026-12-05/research-datetime-precision.md` (branch `claude/c07-wip-z7trsb`, af5455bf).
"Run" = measured with Bazel in this session; "read" = quoted from code with file:line.

## The numbers

@@NUMBERS@@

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
  a unit finer than the input holds is refused at compile time with legend-pure's sentence ("Cannot add milliseconds to
  a date that does not have milliseconds"). A zero amount is not refused: `AdjustDate.adjustDate` returns the date
  itself for 0 before it dispatches (read);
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
`MixedEncoding.java:1250`) instead of a written literal's alone; a date-time whose digits nothing states has no kind and
the encoding is refused by its caller.

## 2. Places that reach "unknown"

@@UNKNOWN@@

## 3. The three probes (item 4)

@@PROBES@@

## 4. The lowering's one-off text paths (item 5)

@@CARRIERS@@

## 5. Verdicts moved

@@VERDICTS@@

## 6. Lite's own result writers at the stated precision

@@WRITERS@@

## 7. Guards

@@GUARDS@@

## 8. What the user must rule

@@RULINGS@@

## 9. Not run

@@NOTRUN@@
