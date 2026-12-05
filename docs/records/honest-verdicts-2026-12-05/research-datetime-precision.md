# Can lite know a DateTime's precision, so that PCT channel A's trim (S118) can go?

Read-only research, 2026-12-05. Pinned sources: legend-pure 5.98.1-SNAPSHOT and legend-engine under
`~/.cache/bazel/_bazel_root/53572778b753eb18e198085634b65a04/external/` (the second cache's copy is identical, diff -rq).
`LP` = legend-pure-core/legend-pure-m4/src/main/java/org/finos/legend/pure/m4/coreinstance/primitive/date/;
`LPR` = legend-pure-runtime/legend-pure-runtime-java-engine-interpreted/.../interpreted/natives/essentials/;
`LPP` = legend-pure-core/legend-pure-m3-core/src/main/resources/platform/pure/essential/;
`LES` = legend-engine .../legend-engine-pure-functions-standard-pure/src/main/resources/core_functions_standard/.
"read" = read in the source; "counted" = counted from the JUnit XML; "constructed" = my example, not run.

## 0. What the spike measured (read)
`-Dhonest.t5=trim` does not switch the trim off: it THROWS wherever `trimmedDates` changes a cell
(spike branch ValueBridge diff, after today's `ValueBridge.java:68`). So the 23 are "the trim fired", and the message
carries our untrimmed cell. Counted: base 1249 test cases all pass (expected failures count as passes), trim run 23
errors, every one `honest.t5 trim` (essential.xml 15, standard.xml 8), 0 others newly failing, 0 newly passing.
A throw stops at the FIRST trimmed answer of a test; the later asserts of the same test are the same shape (read).

## 1. The 23 (counted from the XML; expressions read in the pinned sources)
Untrimmed = `PureDateLiteral.fromDatabaseTimestamp`'s nine digits (`PureDateLiteral.java:325-328`).
| # | test | first trimmed assert (source) | functions | expected | ours untrimmed |
|---|---|---|---|---|---|
| 1 | testAdjustByHours | `%2015-04-15T12:12:11->adjust(1,HOURS)` LPP date/operation/adjust.pure:137 | adjust | `…T13:12:11` | `…T13:12:11.000000000` |
| 2 | testAdjustByMicroseconds | `%2015-04-15T13:11:11.338000->adjust(1,MICROSECONDS)` adjust.pure:191 | adjust | `….338001` | `….338001000` |
| 3 | testAdjustByMilliseconds | `…T13:11:11.338->adjust(1,MILLISECONDS)` adjust.pure:212 | adjust | `….339` | `….339000000` |
| 4 | testAdjustByMillisecondsBigNumber | `%2016-02-29T00:00:00.000->adjust(12345678912,MILLISECONDS)` :224 | adjust | `%2016-07-20T21:21:18.912` | `….912000000` |
| 5 | testAdjustByMinutes | `%2015-04-15T13:11:11->adjust(1,MINUTES)` :155 | adjust | `…T13:12:11` | `.000000000` |
| 6 | testAdjustByMinutesBigNumber | `%2016-02-29T00:00:00->adjust(12345678912,MINUTES)` :167 | adjust | `%25489-04-20T03:12:00` | `.000000000` |
| 7 | testAdjustByMonths | `%2015-01-31T13:55:21->adjust(1,MONTHS)` :81 (the one DateTime assert) | adjust | `%2015-02-28T13:55:21` | `.000000000` |
| 8 | testAdjustBySeconds | `%2015-04-15T13:11:11->adjust(1,SECONDS)` :173 | adjust | `…T13:11:12` | `.000000000` |
| 9 | testAdjustBySecondsBigNumber | `%2016-02-29T00:00:00->adjust(12345678912,SECONDS)` :185 | adjust | `%2407-05-19T19:15:12` | `.000000000` |
| 10 | testDateFromSecond | `date(1973,11,13,23,9,11)` LPP date/creation/date.pure:119 | date/6, Integer second | `%1973-11-13T23:09:11` | `.000000000` |
| 11 | testDateFromSubSecond | `date(2015,4,16,14,51,59.999)` or `…59.999D` date.pure:126-127 | date/6, Float/Decimal second | `….999` | `….999000000` |
| 12 | testGreatest_DateTime | `greatest([%2025-02-10T20:10:20, %2025-01-10T15:25:30])` LES collection/greatest.pure:92 | greatest→max (Pure-defined) | `%2025-02-10T20:10:20` | `.000000000` |
| 13 | testGreatest_Single | `greatest([%2025-02-10T20:10:20])` greatest.pure:55 | greatest | same | `.000000000` |
| 14 | testLeast_DateTime | `least([…T20:10:20, …T15:25:30])` LES collection/least.pure:92 | least→min | `%2025-01-10T15:25:30` | `.000000000` |
| 15 | testLeast_Single | `least([%2025-02-10T20:10:20])` least.pure:55 | least | `…T20:10:20` | `.000000000` |
| 16 | testMax_DateTime | `max(%2025-02-10T20:10:20, %2025-01-10T15:25:30)` LES date/aggregator/max.pure:108 | date::max(l,r) | `…T20:10:20` | `.000000000` |
| 17 | testMax_DateTimeArray | `max([%2025-02-10T20:10:20])` max.pure:115 | date::max(list) fold | `…T20:10:20` | `.000000000` |
| 18 | testMin_DateTime | `min(…T20:10:20, …T15:25:30)` LES date/aggregator/min.pure:108 | date::min(l,r) | `%2025-01-10T15:25:30` | `.000000000` |
| 19 | testMin_DateTimeArray | `min([%2025-02-10T20:10:20])` min.pure:115 | date::min(list) | `…T20:10:20` | `.000000000` |
| 20 | testParseDate | `parseDate('2014-02-27T10:01:35.231')` LPP string/parse/parseDate.pure:47 | parseDate | `….231` (assertEq) | `….231000000` |
| 21 | testParseDateTypes | `parseDate('2014-02-27T00:00:00.000000')` parseDate.pure:74 | parseDate | (assertInstanceOf DateTime, hasSecond) | `.000000000` |
| 22 | testParseDateWithTimezone | `parseDate('2014-02-27T10:01:35.231-0500')` parseDate.pure:65 | parseDate + zone | `%2014-02-27T15:01:35.231` | `….231000000` |
| 23 | testParseDateWithZ | `parseDate('2014-02-27T10:01:35.231Z')` parseDate.pure:56 | parseDate | `….231` | `….231000000` |
(# 1-11, 20-23 in essential.xml; 12-19 in standard.xml: counted.)

## 2. Legend-pure's precision rules for these functions (read)
- **Equality reads the precision.** `AbstractPureDate.equals` compares every component and
  `Objects.equals(getSubsecond(), …)` (LP AbstractPureDate.java:30-58); a second-precision date's subsecond is `null`
  (LP DateWithSecond.java:39-42). So `%2015-04-15T13:12:11 == %2015-04-15T13:12:11.000` is FALSE, and `.1 != .10`
  (`DateFunctions.compare` doc, LP DateFunctions.java:626-690: "compare(…00.1, …00.10) == -1", "agrees with equals").
- **adjust keeps the input's class and digit count.** `AdjustDate.adjustDate` dispatches to `addHours/addMinutes/…`
  (LPR date/operation/AdjustDate.java:66-125); each returns `newWith(...)` of the same class (LP AbstractDateWithHour.java:48-68,
  AbstractDateWithDay.java:73-76); sub-second adds keep the digit array (`char[] digits = this.subsecond…`, LP
  AbstractDateWithSubsecond.java:113-226) and REFUSE a unit finer than the digits held (:60-110, "Cannot add
  milliseconds to a date that does not have milliseconds"); a second-precision date refuses milliseconds outright
  (LP DateWithSecond.java:45-48). Result precision = input precision, always.
- **date(y,m,d,h,mi,s):** arity fixes year..minute; a 6th argument that is an Integer gives a DateWithSecond; a
  Float/Decimal gives subsecond = the TEXT of its name after the '.' (LPR date/creation/NewDate.java:99-126, 140-150).
  So `11.0` → 1 digit, `59.999` → 3 digits: fixed by a literal, row data for a computed number.
- **parseDate:** the core instance is made from the string itself (LPR string/parse/ParsePrimitive.java:55); the
  subsecond is the digits as written, and a zone shifts with `addMinutes`, keeping them (LP DateFormat.java:455-482).
  Fixed by a literal string; row data for a computed one.
- **max/min/greatest/least** are Pure (legend-engine's standard): `if($left < $right, |$right, |$left)` and a fold
  (LES date/aggregator/max.pure:27-30, 77-92; min.pure:27-30), greatest/least call max/min (greatest.pure, least.pure:22-34).
  The answer IS one of the inputs, so its precision is the winner's.
- Not used by the 23 (read only to place them): firstDayOfMonth is `date(y, m, 1)`, a StrictDate (legend-engine
  core/pure/corefunctions/dateExtension.pure:467-470). now()/today() are natives in legend-engine's unclassified
  functions; their precision was NOT read.

## 3. Static or row data, test by test
All 23: **fixed by the written literals and Pure's rules** (a type-checker could state it):
SECOND for #1, 5-10, 12-19 (input/candidate literals at the second; date/6 with an Integer second);
SUBSECOND(6) for #2; SUBSECOND(3) for #3, 4, 11, 20, 22, 23; SUBSECOND(6) for #21.
- #21's verdict does not depend on it: legend-pure answers `.000000` (6 digits); the trimmed `T00:00:00` and the
  untrimmed `.000000000` are both wrong spellings, and both are DateTimes with a second, so it passes either way. So
  **22** verdicts truly depend on the trim, not 23.
- #11 is odd: lite's `date()` with a Float/Decimal second already builds a text carrier (DateCtorRule.java:100-127,
  TEMPORAL_TEXT → `Precision.WRITTEN`, ColumnFacts.java:241-243), which is why its first assert (`11.0`) passed untouched.
  Yet a later assert reached a TIMESTAMP. Which one and why is NOT determined from the logs (no SQL in them); a probe
  (`--test_filter` + a debug line) would say.
Precision becomes row data only in shapes the 23 do not use: a computed Float second to date(); parseDate of a
computed or column string; a selection (max/min/if/first/sort) over candidates of DIFFERENT precisions (the winner is
chosen by the database: dates are compared by the database under the fold rule); a DateTime read from a store column
(legend-engine reads nine digits there, S118's `fromSQLTimestamp` — itself a fixed rule).

## 4. What lite already has that carries precision (read)
- **Literals keep it:** `TypedCDate` holds the `PureDateLiteral` with its precision (Typer.java:619;
  `PureDateLiteral.Precision` YEAR..SUBSECOND, PureDateLiteral.java:185-191, :247-257).
- **The TYPE does not:** `Type.Primitive.DATE_TIME` has no precision (Type.java:85); `ExprType` is type + multiplicity
  (ExprType.java:11). Precedent for a fact-bearing type: `Type.PrecisionDecimal(precision, scale)` (Type.java:196),
  written into the plan as data by `PlanColumns.decimal` (PlanColumns.java:43-48) as `ExecutionPlan.DecimalDigits`
  (ExecutionPlan.java:655-678) — "the type as data, never a spelling a reader parses".
- **Plan fact:** `ExecutionPlan.Precision` {WRITTEN, DAY, INSTANT, MINIMAL} (ExecutionPlan.java:697-725), set by
  `ColumnFacts.precision` from Pure type + SQL slot + shape (ColumnFacts.java:224-250, called at PlanMaker.java:1000,
  1101). It says HOW precision is known, not WHAT it is; no digit count.
- **Tagged slots already carry a digit count as data:** a mixed column's slot kind is `DateTime` (second) or
  `DateTime(n)` (n subsecond digits) (MixedEncoding.java:110-114, 213-215, 499-501), and the decoder presents each cell at
  it with `PureDateLiteral.presentedAt(n)` (RowDecode.java:385-395; JdbcDecode.java:184; PureDateLiteral.java:343-357).
  This is exactly the needed reader. testGreatest_Date / testMax_Date (StrictDate+DateTime mixes) are NOT among the 23
  because they ride this path (counted: both pass in the trim run).
- **Ad-hoc text carriers in the lowering** keep precision where a TIMESTAMP cannot: a literal at hour/minute/subsecond
  (RootLiterals.java:22-52, 83-87); date() with a fractional second (DateCtorRule.java:100-127); adjust of a partial or
  of >6 written digits (DateShifts.java:136-182); timeBucket's digit count (Scalars.java:725-742).
- **The lowering re-derives precision** from the typed tree (`Scalars.datePrecision`, Scalars.java:3660-3700: literal,
  date() arity, Float second) — type knowledge in the lowering (invariant 2's territory), and the seed of the rule set.

## 5. Does today's trim give a WRONG answer anywhere in channel A? (counted + read)
- On DuckDB's channel A: **no**. Base: 0 non-passing of 1249 (counted). The trim changed a cell only in the 23, and all
  23 pass with it (counted). Every PCT assertion whose expected DateTime has a trailing fraction zero
  (adjust.pure:204-207 `.4990000`, date.pure:125 `.0`, LES date/operation/timeBucket.pure:53-101 `.000000000`) is served by
  a lowering text carrier (§4), not the trim (read). No expected-failure pin under pct/src/test is about trailing digits
  (grep of every `one(` with date/time: S181 refusals, column mismatches, BigNumber ranges, H2 list encodings).
- In principle it is wrong for any computed value whose Pure precision ends in a zero digit (constructed, not run):
  `%2015-04-15T13:11:11.338->adjust(2, MILLISECONDS)` is `.340` in Pure (digits kept, LP AbstractDateWithSubsecond.java:136,
  191) and would be trimmed to `.34`, which Pure's equals rejects. No PCT test writes one.
- Side finding (read, NOT run; needs a probe): a tagged slot's kind is `DateTime(n)` only for a written literal; any
  computed DateTime gets kind `DateTime` (MixedEncoding.java:213-215) and is presented with `presentedAt(0)`, which drops
  its fraction (PureDateLiteral.java:345-346), e.g. a StrictDate mixed with `%…:11.338->adjust(1, MILLISECONDS)`.

## 6. Conclusion
- **All 23** have a precision fixed by the program's literals and Pure's function rules; a type-checker can state each.
  22 of them need it for the verdict; #21 passes either way and is inexact either way (`.000000` in legend-pure).
- **Cannot be stated by types alone:** a precision chosen per row: mixed-precision selections; date() with a computed
  fractional second; parseDate of non-literal text. These need the existing per-row carriers (a tagged slot whose tag the
  database computes, or the database-built text) or stay a ledgered row. More than 6 digits on a microsecond TIMESTAMP
  also needs the text carrier (a stated count would pad zeros over the source's real digits).
- **Smallest design (no hook, no flag):**
  1. Type-checker: a DateTime's precision as part of its type, like `PrecisionDecimal` (e.g. a `DateTime` carrying
     SECOND / SUBSECOND(n), or "unknown"), computed by Pure's rules in every edition: a literal's own; date/6 by arity
     and the second's type or literal digits; adjust = its input's (and refuse a finer unit, as legend-pure does); parseDate
     of a literal = its text's; a selection = the candidates' common precision, else unknown. It is the function's rule,
     not an edition difference, so nothing reads the edition for it (whether lite's own writer USES it is a format question
     for the door/presenter, a ruling of S118).
  2. Planner: write it into the column as data beside `DecimalDigits` (an `ExecutionPlan.Column` fact; `PlanColumns`
     reads the type exactly as `decimal(...)` does). No new plan field reads a door.
  3. Reader: present each cell with `presentedAt(n)` (already the tagged slots' reader). ValueBridge then builds the
     PureDate at the stated precision and `trimmedDates` (ValueBridge.java:63-68, 337-350) is deleted for every stated
     column. MINIMAL stays only for "unknown" (the shrinking residue of S118) — or is refused, the user's call.
  4. Consolidation it enables (each to be proven by a spike): `Scalars.datePrecision` and MixedEncoding's
     literal-only `DateTime(n)` read the type instead of the tree; the text carriers whose only job is a digit count
     (RootLiterals' subsecond/hour/minute literals, DateCtorRule's RTRIM text, timeBucket's zero padding) become plain
     TIMESTAMPs + the stated count; the >6-digit and partial-date carriers stay.
- Open: why #11 reached a TIMESTAMP (probe); now()/today() precision (not read); lite's own `==` on DateTimes of different
  precision in legend-pure's edition (Pure says false; not checked here).
