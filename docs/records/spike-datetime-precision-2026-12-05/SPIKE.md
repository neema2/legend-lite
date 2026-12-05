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
- `MixedEncoding.dateTimeKind(e, true)` (the mixed selection's tagged slot): a computed date-time whose precision
  nothing states now has no kind and its encoding is refused by the caller, where until now it was presented at the
  second and lost its fraction (item 4c).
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
| `[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->greatest()` | `2015-04-15T13:11:11.000000000Z` (fraction lost) | @@B1@@ |
| `[%2015-01-01, parseDate('2015-04-15T13:11:11.338')]->max()` | `2015-04-15T13:11:11.000000000Z` (fraction lost) | @@B2@@ |
| `[%2015-01-01, now()]->greatest()` | `…T18:56:09.000000000Z` (fraction lost) | @@B3@@ |
| `[%2015-01-01, %2015-04-15T13:11:11.338->adjust(1, MILLISECONDS)]->greatest()` | refused: "a date-precision predicate over the abstract Date type is not statically decidable" | @@B4@@ |
| `[%2015-01-01, %2015-04-15T13:11:11.338]->greatest()` (literal) | `…:11.338000000Z` | @@B5@@ |
| `[%2015-01-01, parseDate('…:11.338')]` (a list, no selection) | `…:11.338000000Z` | same |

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

@@VERDICTS@@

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

@@GUARDS@@

## 8. What the user must rule

@@RULINGS@@

## 9. Not run

@@NOTRUN@@
