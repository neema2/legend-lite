# The one-seam spikes: results (2026-12-03 on)

*Filed as each spike reports. The briefs are `BRIEFS.md` beside this page; the list and its order are the plan of
record's section 0a, "As amended". Each entry: the question, the answer, the evidence, and what it changes.*

## The baseline: the corpus on the base (a measure-only session; branch `claude/spike-baseline-f4703r`, `28f8e8e5`)

Batch A had only ever run the focused round. This is its first measurement on the corpus, at `6e8cd3b0d` (the corpus
lanes took 2 minutes 35 seconds wall, the host passes 109 seconds on DuckDB and 80 on H2):

| Lane | Pass | Fail | Skipped | Against the committed rosters |
|---|---|---|---|---|
| H2 | 2,148 | 414 | 7 | identical, all three rosters |
| DuckDB | 2,277 | 279 | 7 | 4 tests differ (below) |

On DuckDB, against the committed rosters:
- NEWLY FAILS, `sqlFunction::testAdjustDateTranslationInMappingAndQuery`: "NotImplementedException: toSQLString over a
  database argument whose type is not statically readable". **This is batch A's** (the sentence is its new refusal,
  where the facet defaulted to H2). The body calls `toSQLString(..., $db, ...)` inside a map over a written list; the
  earlier spike's audit named this very body (the map's section 5, audit finding 1). After inlining and unrolling the
  step should see `$db` bound; it does not, so one of the five roads hands the step a statement before its map is
  unrolled. An answer batch A moved, owed to the user; spike B was told to find the road. Whatever is built in batch
  A's place must pass this test on DuckDB without the H2 default coming back.
- NEWLY FAILS, `projection::qualifier::testQualifierFunctionConsistencyWithDataTypeProperty`: an SQL-text assert,
  expected alias `tradeDateEventType`, actual `tradeDateEventTypeInlined`; passes on H2.
- NEWLY PASS, `map::testSubAggregationMultiLevelJoinString` and `sqlFunction::base64::testBase64H2` (both still fail
  on H2, as committed).

**Settled** (each of the four run alone on DuckDB at `0784e1c79`, batch A's base, and at the spikes' base;
`spike-baseline/moved-with-batch-a.md`, `6068c96`): `testAdjustDateTranslationInMappingAndQuery` passes at `0784e1c79`
and fails at the base -- **the one regression of batch A on the corpus**. The other three answer the same at both
commits: the committed DuckDB rosters were stale before batch A (the drift the map's measurements recorded at
`1560db354`: "two now pass, one now fails"). The spikes compare against the measured rosters in `spike-baseline/`,
never the committed ones.

On H2 the same test fails at both commits, so no roster moves (a roster lists names), but batch A changed its
message: "DialectCapability: UNNEST reached a dialect without an unnest placement" at `0784e1c79` (the gap of lite's
H2 dialect, reached after the plan text was answered), the new refusal at the base (`4e5d02d`). The same regression,
seen earlier in the body.

**The focused round on the base:** 42 of 42 targets passed, no failing case, 11 minutes wall on a warm build; the
system guards among them, so every pin matches the base.

### The PCT size pin that is red on the base: C10's own 47 characters, one test (the baseline session; `spike-baseline/pct-ratchet-drift.md`, branch head `bb84d5f`)

Found by build C's round: `//pct:pct_channel_b_lite_essential` fails on the base with "Essential judge characters
grew: 667997 > 667950". Traced by the baseline session (measure only; a temporary print in the build tree, reverted,
never committed):
- **Not batch A's.** The lane is red at `0784e1c79` (the step branch's head, batch A's own base) with the same
  message; a bisect over the 27 commits since the pin was last set (`d94a88e`) names `0784e1c` itself, "C10/C11: a
  list prints [a, b] in every edition", as the first bad commit. Its parent is at the pin.
- **One test, one statement:** `toString::testPairCollectionToString`, 1,070 -> 1,117 characters. A Pair's
  list-valued `second` was printed `CAST(to_json(CAST(p.second AS JSON)) AS VARCHAR)` and is now
  `concat('[', coalesce(list_aggregate(CAST(p.second AS VARCHAR[]), 'string_agg', ', '), ''), ']')`: C10's stated
  change of the answer. Judge statements 475 at both commits; the plan-JSON and discovered pins hold.
- **No second drift:** the other four suites of channel B at lite's door and all five of channel A at lite's door
  pass at both commits.

So the step branch itself carries a red heavy lane since C10 landed on it; nobody had run the lane there. What is
owed: the pin moved for C10 with a dated note (a size pin going UP is the user's word), after trying the shorter
native spelling first (DuckDB's `array_to_string` in place of the `list_aggregate` and the `coalesce`: about 29
characters less, to be proven equal on an empty list and a null element through the narrow runner before it is
claimed). Nothing was re-pinned.

**Done, 2026-12-04** (the user's word: "Size pin is fine"; the baseline session's branch `claude/size-pin-c10-f4703r`,
applied on the working branch as `b3f44c31`): `array_to_string` was run against today's spelling on DuckDB 1.5.6 and
DROPPED: an empty list answers `''` where `list_aggregate(x, 'string_agg', sep)` answers NULL (twelve other cases
agree; all three callers wrap the reducer in a `coalesce`, so no output of today would differ, but the arm itself
would). The chars pin is moved 667,950 -> 667,997. **A second pin of the same test was hidden behind it** (the lane
checks chars first): the verdict step's plan JSON, 13,233,727 -> 13,234,573 (+846). Applied so the lane is green, and
put to the user as its own decision; why a 47-character statement grows the plan by 846 is asked of the baseline
session. The dated note is in `PctRatchets`' javadoc (the pin file is generated whole).

**Why 846 for 47, answered by the baseline session** (both plan JSONs dumped with a temporary print, reverted;
`spike-baseline/pct-ratchet-drift.md`, branch head `5e5892d`): all 846 characters are in that one fused step's `sql`.
Its `statement`, the SQL text, carried once: +47. Its `tree`, the same query as a typed expression tree: +799, all in
the actual side's CTE: two more call nodes, four more string literals and one more list reduction, each node carrying
its full typed "type" object, about 90 characters a node. Nothing duplicated and nothing escaped; the verdicts, the
roots and the layout are unchanged. So the plan pin moves about eighteen times as much as the chars pin because a
test plan carries a fused statement twice, as text and as a typed tree whose size goes by its nodes: the same change,
no second cause.

### How strong a referee MATCH is: measured for the first time (the baseline session; `spike-baseline/referee-match-strength.md`, branch head `d491bb2`)

Asked by the working session while explaining the referee to the user (2026-12-04): a MATCH says the golden's rows on
the reference H2 equal ours; with both sides empty it proves nothing, and nobody had counted that. Measure only (nine
temporary lines in the build tree, reverted, never committed; the probed run's lane results and referee outcomes
identical to the baseline).

| Lane | MATCH verdicts | both sides 0 rows | exactly 1 row | 2 to 5 | more than 5 |
|---|---|---|---|---|---|
| DuckDB | 1,598 | **120** | 335 | 777 | 366 |
| H2 | 1,560 | **120** | 335 | 746 | 359 |

- **By test:** 1,475 tests (DuckDB) hold a MATCH; in **110** (the same 110 on both lanes) EVERY referee verdict is a
  match of nothing against nothing. In 68 of those the test has no more asserts than referee verdicts, so it plausibly
  passes on no evidence at all (a count match, not a proof: the ledger does not record what decided each assert); the
  other 42 hold a further assert. 27 of the 120 empty matches never reach the comparison (`goldenGraphCompare`'s early
  return: no instances of ours, no rows of the golden).
- **Page-membership** (45 a lane, all MATCH): 8 over an empty page on both sides, 1 over an empty population.
- **DIVERGED** 13 on DuckDB, 11 on H2; **DECLINED** 28 on each, the same 28: 8 a `datediff` to now (two instants), 20 a
  golden the reference H2 cannot run (a schema or table it does not hold; legend-engine's unspaced `select"root"`).
- **How often our text equals the golden, measured by the working session** (2026-12-04; four temporary print
  lines in `compat.SqlTextRuns.judge` in the build tree, at its three "equal" answers and its two holds, reverted with
  `git checkout` after the run and never committed; `bazel build //spec:corpus_duckdb`, the lines read from the pass's
  `host.log`; the probed run's results the baseline's: 2,277 / 279 / 7, the referee's outcomes identical): of **1,660**
  SQL-text asserts judged on the DuckDB lane, our text equals the golden **once**; 1,659 differ (`assertEquals` 902,
  `assertSameSQL` 452, `assertEqualsH2Compatible` 305). Of the 1,659, 1,639 reach a replay; the other 20 are a
  contract's failure or rows that could not be read.

**What the text count means for spike D's design.** Reading our rows ONLY when the texts differ saves one read in
1,660. So the read on demand buys nothing, and it is what costs the design most: the reader handed to the hook (a
widened hook, the user's word), a read that is none of the three things exec may do beyond the plan's statements (the
charter's A3, the user's word), the demand declared beside the sides, and the hole the audit found (a refused read
swallowed into a verdict). The simpler form: our rows are an ORDINARY SIDE of the assert, read as any side is, and the
harness is handed typed sides and answers a verdict, the same shape as a printed side's. Expected, to be proven by
the build and not claimed before it: no verdict moves; the 17 tests a lane whose rows cannot be read (failing today on
the text, "rows underivable") word their failure differently unless a side's failure is handed to the harness as a
value; the audit's finding 3 (declared sides change a body's shape) applies to this form the same and is measured the
same.

**RULED by the user, 2026-12-04** (to the count above and "our rows as an ordinary side"): "Even if the texts are
equal, I don't mind always running the sql for row match no matter if equal or not". So:
- **The rows always decide.** An SQL-text assert's rows are read and the golden is replayed whether or not the two
  texts are equal; equal texts are no longer a pass on their own. The read on demand is dropped, and with it the
  reader handed to the hook, the demand declared beside the sides, and the read that was none of the three things exec
  may do beyond the plan's statements: none of those needs a ruling any more.
- **What the text is still for** (to be confirmed by spike E's census, not assumed): the sentence of a failure
  ("expected ..., got ..."), and the answer where the reference cannot replay the golden or our rows cannot be read
  (today "the text is the contract": 28 and 17 tests a lane, failing on the text). Whether an SQL-text assert needs
  OUR text at all then is a question of its own, and a large one: our text is what the step after inlining exists to
  answer.
- **What may move, to be listed by the build:** the one assert in 1,660 whose texts are equal is now compared by rows
  too (a match keeps it passing; a divergence would be new information; a decline leaves the text deciding).
- **Still owed by the user when it is built:** the goals of record's P1 line, which says the appeal runs its own
  statements after the body's run; it would say an SQL-text assert's rows are ordinary sides of its assert.

**What the row counts mean.** About nine matches in ten compare at least one row, seven in ten at least two: the referee is
real evidence for most of the corpus. About 7% of the matches (and 110 tests, 4% of the corpus) are empty against
empty; up to 68 tests pass on nothing. Two honest uses: a match of nothing against nothing is REPORTED as its own
outcome (it is not a failure: upstream's own test proves no more), and the 68 are listed, so nobody reads them as
coverage.

## The scoreboard: PASS (the working session; branch `claude/spike-scoreboard-f4703r`)

**The question.** Can the amended goal's number -- the calls into a hook type from outside its place -- be measured from
the compiled classes, without the first guard's blind spots?

**The answer.** Yes. `OneSeamScoreboardTest` (compatibility's system guards; it pins nothing) measures it. On the base
the spikes start from (`6e8cd3b0d`, batch A with its audit's fixes):

| | The first guard's measure | The scoreboard |
|---|---|---|
| Hook types | 33 | 35 (the two concrete SQL writers the harness subclasses were unseen) |
| Calls | 297 call sites | **247 from outside a hook's place**; 39 at a hook's place |
| Ways into the places | (counted among the 297) | 46 |
| Flags | 21 | 27 (six more on the two concrete SQL writers) |

The full listing, every call by its class, method and line, is `scoreboard-at-6e8cd3b0.txt`.

**Where the 247 are:**

| Group | Hook types | From outside | Spike |
|---|---|---|---|
| The SQL writers the harness subclasses (`SqlDialect` 112, `AnsiSqlRenderer` 11, `DuckDb` 2, `Postgres` 0) | 4 | 125 | A1 |
| `PlanStyle` 17, the planner's `Edition` 1 | 2 | 18 | A2 |
| The plan texts beside the step (`testplan.UpstreamPlans` 7, `NativeDispatch.Routine` 1) | 2 | 8 | B |
| The test run (`EngineTestText` 15, `EdgeHearing` 13, `TextCollector` 10, `AssertListener` 10, `Edge` 9, `SideReader` 5, `TypedPrinted.Print` 5, `ExtensionCodec` 4, `EdgeRun` 3, `OrderedAsserts.AtAssert` 3, `Extension` 2, `Failure.Kinded` 2) | 12 | 81 | C, D |
| Not classified yet: the server's lite routes the edge reuses (`LiteV1Api.Models` 6, `LiteV1Planning.Runner` 2, `LiteV1Api.Runner` 0), the test-data generator's callbacks (`Queries` 2, `Views` 1), `sql.SqlRewriter` 1 (called inside the SQL writer) | 6 | 12 | -- |
| Left over at a seam that has a place (`CrossTypeRule` 1, `EditionRows` 1, `ResultSink` 1) | -- | 3 | small |

So if A1 and A2 pass the number is 104; with B, 96; with the test run, about 15.

**What the definition needs, found by measuring it.**
1. *The place is a class a row of the table names, never a class a session picks.* A gate class in the middle
   (`EngineTextGates`) is not a place because it funnels calls; its callers still count (the first guard's rule for a
   static wrapper, kept for every call outside a place).
2. *Two kinds of place.* A POINT in a flow -- the planner's one step after inlining, the door before the planner, the
   harness's run entry -- has ONE way in, and the ways in are counted: the step after inlining has 5 today
   (`ProductStatements#prepared`, `BodyPlanner#stagedSide`, `PlanAllocations#registerPlanRows`,
   `BodyDriver#helperAssertRoot`, `Seeds#ddlTexts`), where the goal is 1. A LAYER of the product -- the type-checker
   reading its reader, the result library writing to the door's writer, an error worded from its record -- is passed
   through by many of the product's own roads, which are not decisions by who is asking: the type-checker asks its
   reader at 13 places, 14 places word an error, the run streams rows to the writer from 10. Those are reported, not
   targeted.
3. *What was unseen is small.* One call through a method reference. The function values the edge hands over (11
   signatures, 18 calls) are all the edge calling a utility of the core's with its own function (`mapChildren`, a
   `Lowerer` it builds, an `ArrowWriter` it builds): the edge driving, not the middle calling out. Where a hook is
   carried and passed along (the step after inlining: 4 fields, 28 calls, 10 of them a record copying itself) is
   plumbing; it shrinks with the ways in.

**The places proposed** (nothing ruled; `OneSeamScoreboardTest.PLACES`): the edition rows at
`compiler.spec.edition.EditionRules`; the comparison rule at `compiler.spec.Typer`; the step after inlining at
`planner.StepAfterInlining`; the result writer at `result.Batcher`; an error's words at `error.ErrorRecord`; the
server's mounts at `server.LegendHttpServer`; the test audience at `test.PureTestRunner`.

**What it changes.** The first guard's two numbers are replaced, once the user rules on the definition above, by:
calls from outside a hook's place (247 today, to 0), flags (27, to 0), ways into each point place (the step after
inlining 5, to 1), and the hook types of each place, listed. `OneSeamLedgerTest` stays as it is until then.

## Spike C, printing through one presenter call: PASS, with conditions for the build (branch `claude/spike-c-one-print-f4703r`, `80796da3`; audited)

**The question.** Can a test run's printing go through one call, covering the four printed answers and a caught
error's words?

**The answer, as its session reported it.** Five calls to two, with the reason.
- *Printing, one call.* `EdgeHearing`'s four members (`printedText`, `printedLines`, `printedInteger`,
  `printedBoolean`) become one, `Rows printed(TestPlan.Side.Printed side, Rows operand)`, called once, in
  `TestRunner.Moved#printed`. The switch on the plan's `Answers` and the "one value, operand holds none" rule move to
  the edge (`compat.PrintedSides.value`); the test runner reads neither the answer nor the print. No flag, no enum.
- *An error's words, a second call, in one place.* The three catches of `AssertErrorRuns` hand the exception to
  `AssertErrorRuns#judged`, which asks the hearing once (`BodyRun#caughtMessage` deleted). Through the hearing and not
  `error.ErrorRecord.Words`: for an error that has a record the edge's `Words` gives the product's own catalog sentence;
  every difference the edge makes is outside the record (a planned site's sentence, the carriage mark, the parameter
  refusals, the test-data generator's errors: `PureMessages.compile`).
- *Why two and not one.* A printed side is presented while its rows are shaped, before the judge runs; an error is
  caught inside the assertError judge, and in two of its three cases it was never a side's rows (an inner assert's
  failure the judge computes; a failure caught at planning, carried as plan data).
- *One behaviour-bearing move:* the database judge's `RAISED_MESSAGE` binding (`TestRun`) is the error's own message,
  where it asked the run's hearing: the database judge runs at no compatibility door, and lite's hearing answered
  exactly that. A convention, not yet a refusal.

**The measurement, as reported, against the baseline.** Corpus DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7 on both;
the three rosters byte-identical on each lane; the failure messages' diff empty. `//compatibility/test-runner:tests` and
`:tests_as_legend_engine` 360 of 360 each, as on the base. No test moved. By the first guard's measure: hooks 33 ->
33, call sites 297 -> 294 (`EdgeHearing` 13 -> 10; the other eight are spike D's).

**Guards it leaves red** (none re-pinned): `OneSeamLedgerTest` (the shrink), `SystemEditionReadsLedgerTest` (five rows
gone, two new: a move, net down), `SystemJavaEvalLedgerTest` (`AssertErrorRuns` 56 -> 57 lines),
`ValueTextCensusTest` (`TestRun.java` 0 -> 1: the database judge's binding).

**For the real build** (its session's list): a neutral columns-and-rows record outside `testexec` in the hook's
signature, so neither hearing wraps; "the database judge is the product's alone" as a refusal where the edge's hearing
opens; the value-text row for the database judge's binding; the print rule's sentence in `AGENTS.md` that names the
four members. Not run by the spike: PCT's two channels, the corpus on Postgres, the other judge lanes of the focused
round.

**The working session's reading.** The diff is what the report says (11 files, +82 / -152). Two calls at two points,
both where a typed value is back in Java for the host judge; which ONE class is this hook's place is settled with
spike D, which decides what else of `EdgeHearing` stays.

**The independent audit** (a subagent given the brief and the diff, not the report; read only; its findings are
`audit-spike-c.md` beside this page): **the PASS stands with conditions.** The printing half keeps its behaviour; two
calls is the honest answer; the error's words through the hearing and not `ErrorRecord.Words` is right. What the build
must do differently:
1. **Keep the hook typed out.** The user's word on this very hook (2026-11-29): "make it all strongly typed both ways
   in and out". The four members answered a `String`, a `List<String>`, a `long` and a `boolean`; the spike's one
   member answers untyped rows, and the edge makes the column facts the host judge types the side by, checked against
   nothing. The build's one member answers a sealed result in `testexecutionplan` (a text, its lines, an Integer, a
   Boolean), each variant giving its own rows: still one call, still no switch in the run.
2. **No second copy of lite's words.** The database judge's binding now hard-codes `String.valueOf(error.getMessage())`
   in `TestRun` where `NoEdgeRun#caught` already holds it. It answers the same on every run a door builds (both
   compatibility doors allow the host judge alone, enforced where the options are made), but only by convention: the
   hearing and the options are handed in apart, and under both judges with an edge's hearing the two halves would word
   an error differently. The build makes the edge's hearings refuse a plan whose judge is not the host's when they are
   opened (tenet 5 as a refusal, in edge code), and keeps lite's words in one function both sites call.
3. **The product's hearing refuses at a different moment.** A printed side of one value whose operand held none was
   answered empty without asking the hearing; now the product's hearing refuses every printed side by name. Stricter,
   and in line with invariant 4, but a change nothing tests: decided and tested in the build.
4. **By the amended measure the two calls are still outside every place** (a verdict step; the assertError judge's
   catch): 5 to 2, not to 0, until the table says where a test run's presenter is called. The print rule's step 3 names
   that point; it is the user's to add.
5. **Run what the spike did not:** `//test-runner:tests` (its `AssertBarTest` cases under the database judge and both
   are the only tests that reach the changed binding), PCT's channel B at lite's door under both judges and at
   legend-pure's door (a value's print answers an Integer and a Boolean through the moved switch), the corpus at
   legend-pure's door, the service tests through `compat.ProjectRun`.
6. **The guards it moves**, each in the change with its dated note: `OneSeamLedgerTest` (13 to 10),
   `SystemJavaEvalLedgerTest` (`AssertErrorRuns` 56 to 57), `ValueTextCensusTest` (gone with 2), and
   `SystemEditionReadsLedgerTest`, which grows by two keys while five leave and so needs the user's word (keeping the
   `caught` call in `BodyRun` avoids one of the two).

### Build C: built, green against the baseline, as reported (branch `claude/build-c-print-f4703r`, `5c559a27`, two commits); audited: ready with fixes (`audit-build-c.md`)

**What was built** (its session's report, against the audit's conditions).
- *One typed member.* `EdgeHearing`'s four printed members are one, `PrintedAnswer printed(print, answers, oneValue,
  columns, rows)`, called once in `TestRunner.Moved#printed`. `testexecutionplan.PrintedAnswer` is sealed (a text, its
  lines, an Integer, a Boolean); each variant gives its own columns and rows, so the run makes no switch and the edge
  makes no column facts. The edge is handed the print's record, the answer the plan states, the one-value mark and the
  operand's columns and rows, not its statement. The product's hearing refuses every printed side by name, the empty
  one included (`NoEdgeRunPrintedTest`).
- *An error's words asked once,* at `BodyRun#caughtMessage` (kept, so no edition-reads key is added), the three
  catches of `AssertErrorRuns` handing the error to their one verdict.
- *The edge's hearings refuse any judge but the host's* when they are opened (`ProjectRun#hostJudged`, called by
  `ProjectRun.open` and `AppealRun.open`; `HostJudgeAloneTest`: both hearings under the host's judge, the database's
  and both).
- *Lite's words in one function,* `NoEdgeRun#productWords`, called by the product's hearing and by the database
  judge's binding; no copy in `TestRun`.
- `AGENTS.md`'s print rule amended.

**Measured, as reported.** Corpus DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7, the three rosters byte-identical a
lane, the failure messages' diff empty. The focused round 42 of 42. PCT's channel A on DuckDB and H2 green. Channel B:
legend-pure's door on DuckDB green; H2's relation suite green; lite's door under both judges 4 of 5 green -- the fifth,
`//pct:pct_channel_b_lite_essential`, is RED ON THE BASE TOO ("Essential judge characters grew: 667997 > 667950", a
planning-only size pin; its outcome lines identical on base and build). Where those 47 characters came from is asked
of the baseline session. No target runs the corpus at legend-pure's door. Not run: Postgres, the cloud lanes. By the
first guard's measure: call sites 297 -> 294 (`EdgeHearing` 13 -> 10).

**Guard rows it marks PENDING THE USER'S WORD** (seven): in the edition-reads ledger, one key where four of the same
caller and hook left (`TestRunner -> EdgeHearing.printed`), and two new ones (`AppealRun -> ProjectRun.hostJudged`,
the refusal; `TestRun -> NoEdgeRun.productWords`, the database judge's binding); a line pin (`AssertErrorRuns` 56 ->
57); `PrintedAnswer`'s four constructors as members the edge alone calls; its four variants as data the edge alone
makes; the ruled hook re-typed, four members to one.

### The independent audit of build C (a subagent given the brief and the diff, never the session's report; read-only, nothing built or run; `audit-build-c.md`)

**Its verdict: ready with fixes.** By reading, neither edge hearing changes behaviour: for a text, lines, an Integer
and a Boolean, and for the one-value case with no rows or a null first cell, the host judge is handed the same
columns, multiplicities, cell classes and empty rows as on the base; an error's words are asked once, the same
exceptions at the same moment; the refusal covers every way an edge hearing opens. No new hook type, no "what am I"
method, no function value. Its findings, the first four CHECKED in the code by the working session:

1. **A new test does not test what it says** (`NoEdgeRunPrintedTest`): it calls the product hearing's `printed`
   directly, which throws whatever it is given; the regression its javadoc names lived in the RUN (the base's
   early return of empty rows for a one-value print of an empty operand, `TestRunner.Moved#printed`), and that line
   put back leaves the test green. Fix: run a plan holding such a side through `TestRunner.run` with no edge, and
   assert the refusal.
2. **Nothing checks the edge's answer against the answer the plan states.** On the base the four members' Java return
   types did; now the run takes the columns and rows of whichever variant comes back (`TestRunner.java:384`). The
   edge's one implementation matches by construction, so nothing moves today; a mismatch would reach the judge as an
   Integer in a column stated to be text. Fix: one static check in the plan's package that refuses a mismatch by
   name, and a test with a hearing that answers wrongly.
3. **Both new edition-reads rows were avoidable, and one names a real smell:** the database judge's path calls the
   product's hook implementation by name for lite's words of an error (`TestRun` -> `NoEdgeRun.productWords`). Lite's
   words of an error is a product function, not a member of a hook's implementation: in a plain class of the test
   runner it is no carrier read at all, and the product's hearing calls it too. The same for the check that an edge
   hearing serves the host judge alone (`ProjectRun.hostJudged`).
4. **A javadoc the build made untrue** (`compat.UpstreamPrints`: "four `printed...` members, one per answer").
5. **The pending notes leave out the hook's history** (step 8's burndown, A9, 2026-11-29): a closed type on one member
   was tried first, two hook guards refused it, and the user then agreed to four typed members ("make it all strongly
   typed both ways in and out"). This build returns to one member with a closed type, the type now a record of the
   plan's package and not nested in the hook. The user rules knowing that; the notes must cite A9.
6. Smaller: the agreement test opens a plan the runner never opens that way (the runner splits it first; no door
   builds one at an edge); the refusal names "the relational corpus's hearing" where the class serves every
   compatibility door, and throws a not-implemented exception for a permanent rule; the empty-operand rule moved into
   the edge (`PrintedSides.answer`) with no unit test; two ledger notes misplaced or misworded. Older than the build:
   `HarnessDoor` (lite's harness door) spells lite's words of an error a second way.

**The seven guard rows, as the audit read them:** the one-seam ledger's `EdgeHearing` 13 -> 10 is a shrink, dated and
consistent; the four `printed*` edition-reads rows out and one in is a rename and shrink; two edition-reads rows are
growth and avoidable (finding 3); one line of the host judge's Java (56 -> 57), four constructors only the edge
calls, and four variants of the typed answer "by the edge" are growth with true reasons. No growth beyond the seven
reported.

**What it means.** The build's shape holds. Sent back to its session: findings 1 to 4 and the smaller ones, which
take the pending rows from seven to five. Not integrated until that is in and re-measured.

### Build C's audit fixes, and its merge onto the working base (commit `de84cad`; merged as `60b51b26`, 2026-12-04)

**As its session reported, the first guard's numbers:** hooks 33 -> 33; call sites 297 -> 294 (`EdgeHearing` 13 -> 10).
Pending rows 7 -> 5. Both corpus lanes identical to the baseline (rosters byte for byte, no failure message moved);
the focused round 42 of 42. PCT not re-run at the fix commit (green at the commit before it; the fixes change no
planning and no printing path).

**The fixes, read by the working session in the diff:** the empty one-value side is tested through the run
(`UpstreamPrintsTest.theProductRefusesAnEmptyOneValueSide`; its session reports it fails with the base's early return
put back); each variant of the typed answer names its answer and `PrintedAnswer.stated` refuses a mismatch by name, an
equality in the run (a test with a hearing that answers an Integer where a text is stated); lite's words of a caught
error are one function of a plain class (`testexec.LiteWords#caught`: the product's hearing, the database judge's
binding and lite's door in the harness all call it; the same expression each had); the host-judge rule is one check of
a plain class (`compat.HostJudgeAlone.required`); both avoidable edition-reads rows are gone; the pending notes cite
step 8's A9.

**Pending the user's word, put to them 2026-12-04 (seven decisions):** (1) the ruled hook re-typed, four printing
members to one answering a closed typed answer (A9's history stated: the user agreed to four typed members on
2026-11-29 after one member with a closed type was refused by two guards; the real cost named to them: the
compiler's guarantee of each answer's type becomes a check when the test runs); (2) the typed answer's four
constructors, made by the edge alone; (3) its four variants as data "by the edge"; (4) one edition-reads row where
four of the same caller and hook left; (5) the host judge's Java, `AssertErrorRuns` 56 -> 57; (6) `HostJudgeAlone` in
compatibility's funnel register (its session did not mark it pending; the working session counts it as growth);
(7) the plan-JSON pin below. The working session's recommendation: yes to 1 to 6, 7 held until explained.

**RULED by the user, 2026-12-04, for build C's six:** after asking "What is C? And what are the implications of the
decisions? Any downside?" and being told the one real cost (with one member, the compiler's guarantee of each answer's
type becomes a check when the test runs; `PrintedAnswer.stated`, with a test that bites) and that saying no would keep
the four members and the rest of the build: "Okay I'm good with C". Decisions 1 to 6 are build C's; the pending
marks in the five guard files now quote that word (`HookRulingTest`, `EdgeOnlyMembersTest`, `EdgeOnlyDataTest`,
`SystemEditionReadsLedgerTest`, `SystemJavaEvalLedgerTest`, the register's `HostJudgeAlone` entry with them).
Decision 7 is not build C's (the size-pin job's second pin): **ruled by the user the same day, once the 846 was
explained (the fused statement's typed tree): "Yes to 7".** The note in `PctRatchets`' javadoc quotes it.

**The integration check on the merged working branch** (`b3f44c31`: build C, the two PCT pins, the records):
`//core:guardrails`, `//core:census`, `//compatibility/test-runner:guardrails`, `//test-runner:guardrails`,
`//pct:update_ratchets_test` and `//pct:pct_channel_b_lite_essential` all pass (the last was red on the base since C10).

## Spike D, an SQL-text assert judged at the verdict: the approach stands, with conditions (branch `claude/spike-d-replay-f4703r`, code `efefdb60`; audited; two follow-up measurements running)

**D1, the question.** For one shape -- `assertEquals('<golden sql>', toSQLString({|...}, mapping, DatabaseType.H2,
extensions))` -- can the assert be judged at its verdict step in the run, our rows read at the assert as a side and the
referee called once there, with no hold and no decision after the run?

**The answer, as its session reported it.** Yes for the shape. Our rows (and the population) are sides the verdict
reads on demand through the run's own reader (as a caller's message is read), declared in the plan
(`HostJudgment.EdgeJudged.demand`, `TestPlan.statements`); the referee is called once at the verdict. No hold, no
decide, no report kept back, no reader of the harness's. 46 appeals a lane moved into the run; every referee outcome
count is identical; every corpus test but one keeps its verdict and its message. (`compat.Appeal` carries an
`atVerdict` mark as scaffolding for the one shape; the same route is reached by `assertSameSQL` over that producer and
by the shape inside helpers and maps.)

**The one answer that moved, on both lanes -- owed to the user.**
`meta::relational::tests::functions::sqlstring::testToSqlGenerationFirstDayOfWeek`, an assert of the shape that carries
a caller's message. It is an ACCEPTED divergence (`engine-golden-defect:firstDayOfWeek-h2-week-start`, witness
`2014-11-30`; register S387: legend-engine's golden's week starts on Sunday on H2, Pure's on Monday).
- On the base its failure is a refusal that happens to carry the witness: "IllegalStateException: assertEquals
  (sql-text): the appeal failed on an assert with a caller's message, which is read inside the body's run and not after
  it: assertEquals (sql-text ROW verdict -- golden rows vs ours diverged ...): golden-only [2014-11-30 ...], ours-only
  [2014-12-01 ...]".
- In the run the caller's message can be read, so the spike fails it in the caller's words ("SQL not as expected for
  H2 | expected: select ..."), which carry no witness: "accepted-divergence WITNESS MISSING". The same divergence;
  only the words moved, and with them the accepted status (DuckDB 2,277 / 279 / 7 with 50 accepted becomes 2,277 / 280
  / 7 with 49; H2 2,148 / 414 / 7 with 44 becomes 2,148 / 415 / 7 with 43).
- The working session's recommendation: the failure of a row verdict keeps the rows' sentence (golden-only, ours-only)
  and ADDS the caller's message; the witness is then in the failure, the test stays accepted, and the refusal ("read
  inside the body's run and not after it") goes because its reason is gone.

**The known risk, the H2 lane.** Observed: the 46 replays ran on the body's own session in the middle of the run, each
a read through the harness's own JDBC; no verdict moved but the one above; the outcome counts are identical. No guard
sees it (the statement does not pass exec's seam; exec still sends only the plan's statements, and the harness reads
between two of them). The corpus's attempt bracket is outside the run either way, so the golden sees the same open
transaction and the rows at the assert. The alternative, H2 replaying on the referee's copy as DuckDB does, risks
declines the session route exists to avoid (DDL made from the model that the copy lacks). Its session would keep the
session route.

**Deletable if every shape followed** (its list): in `compat.Appeals`, the held appeals, the kept reports, the
keeping listener, `hold`, `decide`, `afterFailure`, the harness's reader and the two write marks; in `SqlTextRuns`, the
hold branches and three refusals by name; in `EdgeHearing`, `listener`, `writing`, `decide` and `afterFailure` (about
5 of its 13 call sites) with the run's decision after it; `RunScope.judging()`.

**Guards it leaves red** (no pin moved): `ProductFormsUseTheirArgumentsTest` (the product's hearing never calls the new
sessions argument), `SystemEditionReadsLedgerTest` (a rename), `SystemJavaEvalLedgerTest` (`SqlTextVerdicts` 1,084 ->
1,095, `SqlTextRuns` 204 -> 206). `OneSeamLedgerTest` is green at its pins: the spike adds the new road beside the old
one, so no call left yet.

**D2, the ledger: a design, not built** (`spike-d/D2-design.md` on its branch). The ledger is a function of the plan
and two step events exec already reports. Run side: the events go to the run's one hook as one member
(`stepRan(step, answeredRows)`, one call), and `Edge.seeded`, `Edge.effectRan` and the run's three `records()` branches
go. Planning side: the plan carries per step what a copy is made from (the effect's texts as authored; a seed's typed
source) and the harness makes the H2 copy (`RefereeCopy` moves to compatibility); `Edge` and its flag go. The cost it
names: the test plan carrying a seed's typed source on every route. A smaller first step is the run side alone.

**For the real build** (its list): every rows appeal declares its demand (no `atVerdict`); the reader and the sessions
handed to the hearing once, where it is opened; the moved answer posted first. Not run by the spike: PCT, the other
database lanes, the rest of the focused round.

**The independent audit of spike D** (a subagent given the brief and the code diff, not the spike's own account; read
only, nothing built or run; `audit-spike-d.md` beside this page): **the approach stands, with conditions.** Reading our
rows as declared sides on demand at the verdict works and removes the hold for the shape. Judged in the run, a body
that writes after the assert and a run that fails later are both MORE right than before (each was refused by name);
the listener's report order is kept. Three things are not acceptable as built:
1. **On H2 the golden is a statement outside the plan, sent on exec's own connection in the middle of the run.** The
   path: `SqlTextRuns.rowsLegNow` -> `referee.verify(sessions.apply(r.on()))` -> `ReplayReferee.verifyOnSession` ->
   `RefereeVerify.compareFrame`'s `executeQuery(golden)`, inside the attempt's open transaction and outside the verdict
   group's savepoint. No guard sees it (it does not pass `session.statements()`; `SentStatementsAreThePlansTest` never
   runs the compatibility harness; the JDBC census reads core's main code). It contradicts a ratified line of
   `docs/GOALS_OF_RECORD_2026_11_07.md` (P1: "the appeal plans and runs its own statements at the edge after the body's
   run, never through the body's reader"). And a golden is not guaranteed read-only (one holding `;`, or a function with
   a side effect). Before the spike this statement ran after the run had ended. **Its recommendation: the H2 lane
   replays on the referee's copy too**, and the referee's session branch goes: the run's session is then for the plan's
   statements alone on every lane, a referee branch that depends on the lane goes, and the session route's silent drops
   (temp tables; plan-text allocation tables) are fixed. Condition: measure the H2 verdicts that move (expected: a few
   "table not found" from DDL made from the model that never reaches the ledger) and bring each to the user.
2. **Declaring the sides changes the program even when no appeal is heard.** By its reading: a body whose sides were all
   constants sent nothing and now opens the rows' target; a rows target that differs from the body's is refused before
   anything runs, where the reader after the run tolerated it; a keyed rows side puts the whole body in a snapshot
   bracket. "Every verdict kept" measures none of it.
3. **The hook is wider than it needs to be.** `EdgeHearing#judged` now takes a general reader (it can read any
   statement any step declared) and live sessions in the middle of a run. The narrowest honest form, with the copy
   adopted: the run reads the judgment's own demand sides on request and hands back rows; no general reader, no
   sessions.

Also: the mark is wider than the brief's shape (every `toSQLString` equality arm over an enumeration's database,
helpers, branches and unrolled maps included); the plan carries the same sides twice (the appeal's record and the
judgment's demand) with nothing checking they agree; an unrolled element's failure is now framed at its index (a
text change); the population's temp-table goldens depend on the order goldens are decided in, which mixing moved and
held appeals changes until every shape moves; the plan's JSON round trip never carries a demand. On the messaged
assert: the caller's message as the failure's text is right under the asserts tenet and is what upstream's
`assertEquals(expected, actual, message)` raises; the rows' detail then survives only in the referee's report.

**What this asks of the user** (posted 2026-12-03):
- the goals of record's P1 line amended: an appeal's rows are sides of its verdict, declared in the plan and read on
  demand through the run's own reader at the verdict; the referee's golden never runs on the run's session;
- the H2 lane replaying on the referee's copy, once its moved verdicts are measured;
- the failure text of a messaged SQL-text assert whose rows diverge: the caller's message alone (as Pure raises it; the
  accepted roster's witness for `testToSqlGenerationFirstDayOfWeek` then re-decided), or the caller's message with the
  rows' sentence (the witness stays in the failure).

**Follow-ups asked of spike D's session:** D3, the H2 corpus with every replay on the referee's copy: which verdicts
and messages move, by cause; D4, what declaring the demand sides changes when no appeal is heard: statements sent per
lane, and the bodies under each of the three cases.

### The follow-ups' answers, and a CORRECTION (spike D's session; branch head `ee5922a`, `spike-d/FOLLOWUP.md`)

**CORRECTION: the golden never ran on the run's own session, on any lane, on the base or in the spike.** The spike's
first report ("the 46 replays ran on the body's own session in the middle of the run") and the audit's trace (finding
1 above) both read the code path without checking its condition, and the working session passed both on to the user.
`ReplayReferee.verifyAuto` takes the session route only when `TestBackends.of(session) == RefereeBackend.instance()`.
The H2 lane's backend is `testbackend.H2Backend.INSTANCE` (lite's H2); the referee's is `EngineH2Referee.INSTANCE`
(legend-engine's own H2, 2.1.214): two classes, so the condition is false on every corpus lane and every replay goes to
the referee's own copy, on H2 as on DuckDB. (Checked against the code by the working session: `ReplayReferee.java:362`,
`H2Backend.java:21`, `EngineH2Referee.java:31`.) What did touch the run's session in the middle of the run was one
read of its metadata (the database's product name), to evaluate that condition.

**D3: nothing moves.** With the route switched so every replay goes to the copy (which also removes that metadata
read): H2 2,148 / 415 / 7, the three rosters and every failure message identical to the spike's; against the baseline
only D1's one test differs. All 1,599 replays have the same outcome and the same detail, test by test; the statement
census is identical in every origin (109,180). The four plan-text goldens and the seven temp-table goldens match both
ways: the mishandling the audit named could not happen, since no replay reached the session. So finding 1's
recommendation is already how it works; what is left of it is deleting the dead session route and the metadata read.

**D4: the declared sides change the program's shape, at no cost in the corpus.** 45 bodies declare on-demand sides, the
same on both lanes. (a) 36 of them would send nothing without the sides and now open the rows' target at the program's
start (its check and the target's session statements); (b) a rows target other than the body's: 0; (c) a keyed side:
0. An appeal is heard in all 45, so no corpus body declares a side it does not read. Statements sent, every origin,
base to spike: DuckDB 110,191 to 110,192 and H2 109,179 to 109,180 -- every origin identical, the session's included,
but one more read of ours (D1's moved test reading its caller's message). (a) costs nothing here because the base
opened the same session after the run; it would cost one session open where an earlier step fails before the appeal.
Keeping the sides out of the program's shape altogether is an exec change (its list: the callback carries its on-demand
statements apart; the shape ignores them; a program with no target opens the side's target at its first read and
refuses another by name; a keyed read takes its snapshot at the read).

**What is left to ask of the user from spike D, after the correction:** the goals of record's P1 line amended for the
ROWS alone (an appeal's rows are declared sides read on demand at the verdict through the run's reader); and the
failure text of a messaged SQL-text assert whose rows diverge. The H2 question is closed: nothing to rule.

### Spike D5: PASS as a spike; the approach stands WITH CONDITIONS -- every SQL-text shape is judged at its verdict; the hold, the decision after the run and the kept reports are deleted (branch head `fa57164`; record `spike-d/D5.md`; audited, `audit-spike-d5.md`)

**The question.** Can EVERY SQL-text shape be judged at its verdict the way the one shape was, so that the hold, the
decision after the run and the kept-back reports are deleted outright?

**The answer, as its session reported it.** Yes: the equality arm (the `toSQLString` producers and the read of an
executed result), the root arms (`assertSameSQL`, the dual golden), a golden read at the step, the plan-text goldens,
and the population and in-list temp-table goldens. Done in five stages and then the deletion; after each, both corpus
lanes are identical to the baseline -- the counts, the fail, skipped and unordered rosters, every failure message, the
accepted rows (50 and 44) -- and all 1,639 (DuckDB) and 1,599 (H2) referee replays keep their outcome and detail,
test by test.
- *The mechanism.* An appeal's side names its entry in the judgment's demand by index, so the plan carries each side
  once (no mark for a shape). The hook is narrow: `judged(EdgeJudged j, List<TypedSide> sides, IntFunction<Rows>
  demanded)`, the reader built per call by the run over that judgment's demand alone (the hearing opens once per run,
  before the program's reader exists, so a reader handed at open would have to reach every side of the plan). The
  referee is handed the appeal's target, never a session.
- *The messaged assert.* It fails with the caller's message, then the appeal's sentence; `testToSqlGenerationFirstDayOfWeek`
  stays ACCEPTED on both lanes, and its message is the one that moves (from the refusal by name to "SQL not as
  expected for H2 | expected: ... | actual: ... | assertEquals (sql-text ROW verdict -- ...): ... golden-only
  [2014-11-30 ...], ours-only [2014-12-01 ...]"). The caller's message alone is one marked line to delete, should
  the user rule that way.
- *The unrolled frame:* no message moves (the frame is put on a failure that carries a record; the edge's appeal
  failures are bare sentences, and a caller's message is left unframed).
- *The temp-table goldens' order:* goldens are decided in body order at the verdict, the same sequence the base
  decided after the run; all match at every stage.
- *The plan's JSON round trip* carries a demand and an appeal's read by index, and passes.

**The measurement, as reported.** By the first guard's measure: hooks 33 -> 31, call sites 297 -> 275:
`EdgeHearing` 13 -> 6 (the error's words, the judgment, the four printed members); `SideReader` 5 -> gone and
`AssertListener` 10 -> gone (the harness's keeping listener and its own reader were the only implementations outside
the product); `EdgeRun` 3 -> 3. Statements sent: DuckDB 110,191 -> 110,074, H2 109,179 -> 109,114 (mostly session
statements the reads after the run re-sent). The deletion: 562 lines out, 45 in; `compat.Appeals` 349 -> 97 lines.
Green: compatibility's two test targets (360 each), the test runner's guards and its test targets, the core's guards,
both corpus verdict targets. Red in compatibility's guards (305 of 312), none re-pinned: the one-seam ledger (fewer),
the core contract (1,366 -> 1,367: the messaged wording reads a failure's message), the product's hearing no longer
calls an argument, an edition-reads row renamed, three line pins of the harness's and the host judge's code, and a
stale row for `RunScope#judging`.

With spike C's build (the four printed members to one), `EdgeHearing` would stand at three calls: a printed side, an
error's words, an edge judgment -- each at the verdict, each handed typed values and handing a value back.

### The independent audit of spike D5 (a subagent given the brief and the diff, never the session's report; read-only, no build run; `audit-spike-d5.md`)

**Its verdict: the approach stands only with conditions.** Deciding each appeal at its verdict reproduces the old
outcomes and the report order in every case it traced. What it found, most severe first, and what the working session
checked in the code before filing it:

1. **A refusal from exec's wall can become a verdict** (against G4's run-time proof and invariant 4). CHECKED, the
   structure holds: `TestPlan.edgeDemand` looks through a caller's message and an unrolled assert only, never inside
   `AssertError.inner` (`HostAsserts.planAssertError` plans an `assertError(| <one assert>)`'s inner assert as any
   assert, so it can be the SQL-text arm, its demand sides then undeclared); and `SqlTextRuns.rowsLegNow` catches every
   `RuntimeException` around the read and answers "rows underivable", an assert's failure, which `assertError` can then
   match. So the program reader's "a statement no step of the program declared" would be swallowed. Whether the
   corpus holds the shape, MEASURED afterwards by the working session over the pinned legend-engine Pure sources
   (2,392 `.pure` files in the 4.145.0 jars; `probe-asserterror-sqltext.py.txt`): of 33 `assertError` calls NONE
   holds an SQL-text function (`toSQLString`, `assertSameSQL`, `sqlRemoveFormatting`, the plan-text functions); six
   `assertFalse(...)` hold `sqlRemoveFormatting` (`testTDSProject.pure:753`, `testTDSRestrict.pure:75, 177, 206,
   237, 238`), each a text compared with a text or searched for a word, with no golden's rows to read. So the hole is
   real in the code and not reached by the corpus: a build closes it anyway (invariant 4), and no corpus answer
   depends on it. The fix is three small
   things: catch only the kinds that mean "rows underivable"; walk every judgment that can nest one; check each demand
   index against its verdict's demand when a plan is read.
2. **Six exact-pin guards are red and none is re-pinned** (the session's own report said so: 305 of 312). One of them
   is a FINDING and not a re-pin: the product's `NoEdgeRun.Hearing#judged` is handed a reader it never calls
   (`ProductFormsUseTheirArgumentsTest`: "move it to the edge, or rule"), and the reader parameter widens a hook the
   user ruled on (`HookRulingTest`). Both are the user's.
3. **Declaring the demand sides changes the shape of every body that carries an appeal,** heard or not: the one-target
   check, the snapshot bracket, which session is the program's home (a body routed to the system database whose appeal
   is planned on the user's environment). Spike D4 measured only the first of these. To be measured on both lanes
   before a build, or the demand sides kept out of the program's shape.
4. **It departs from the goals of record's P1 line** ("the appeal plans and runs its own statements at the edge after
   the body's run, never through the body's reader") on all three clauses, and its read on demand is not one of the
   three things exec may do beyond sending the plan (the charter's A3). Known since D1 (it is ruling 3 of the list
   waiting on the user); the audit adds the A3 row.
5. **A branch on a compatibility-only judgment inside the host judge** (`HostJudgments.messagedOf`: an `instanceof
   EdgeJudged` that appends the appeal's sentence to the caller's message): by the one-seam goal a flag outside the
   places. One flag deleted (`messaged`), one added. The fix: the edge words the sentence, or it is the failure's
   cause.
6. Smaller: the demand read binds the program's live values where the read after the run bound none (a side that
   failed "underivable" may now read); a failed demand read inside a body that changes the database happens inside the
   transaction and outside the group's savepoint; leftovers (`ProgramSink#writing` with no implementer and three dead
   calls, `ReplayReferee.tdgSqlReplay` with no caller, the `spikeD3` probe, `TestPlan.sent()` not counting demand
   statements, stale javadoc).

**Its answers to the questions put:** the goldens are decided in execution order, before and after alike (one
difference: a later wall refusal used to leave the held appeals undecided, now they are decided before it); no message
moves by an unrolled frame; the listener hears the same sequence, except that an assert after a failing appeal is no
longer run; no referee path the harness calls touches the run's session.

**Not run by the spike, and owed before a build is called green:** PCT's two channels (the test runner's changes
apply to every body), the service tests through `compat.ProjectRun`, the corpus on Postgres (where a failed read
inside a transaction matters), the stress corpus, the test runner's own tests under the database judge and both
judges.

**What it means.** The spike answered its question: every SQL-text shape CAN be judged at its verdict and the hold
deleted, with the corpus unmoved. It is not a build. The build is findings 1, 3 and 5 fixed and measured, the guards
re-pinned or ruled, the leftovers deleted, and four words from the user: P1's line, the read on demand as a thing exec
may do, the reader parameter on the hook, and the failure text of a messaged assert.

## Spike E, an SQL-text assert recognised once at the door: PASS as reported, 1,656 of 1,694 asserts a lane through the door; its audit and a follow-up (the rows always decide) running (session `session_0195rQEksRfwuHAZt47Po8EK`; branch `claude/spike-e-door-text-f4703r`, head `4f41e0a`, code `08aed8c`, from spike D5's head; record `spike-e/E.md`; brief in `BRIEFS.md`)

### The interim report: the census (stage 1), as its session reported it, 2026-12-04

The probed run is identical to the baseline on both lanes (counts, the three rosters, every message, all 1,639 and
1,599 replays as D5's); the probe was print lines in `SqlTextVerdicts`, in the build tree only.

**The shapes the arm plans** (DuckDB / H2: 1,694 / 1,676, and 30 declined a lane):

| Shape | DuckDB / H2 |
|---|---|
| `assertEquals(golden, sqlRemoveFormatting($result))`, the executed result's rows | 746 / 740 (and `sql($r)` 44 / 44) |
| `assertSameSQL(golden, $result)` | 425 / 416 (and its String overload 22 / 21) |
| `assertEqualsH2Compatible` | 305 / 303 |
| a `toSQLString` producer (the query never executed by the test) | 63 a lane |
| a plan text | 46 direct, 30 through a helper |

- The golden is a constant of the plan in all 1,694; at the door it is a literal in 1,500, a let of a literal in 110,
  a join of literals in 83, a helper's in 1. Our text is read at the step in 50 (plan-text navigations), a constant
  otherwise. The texts are equal in none of the planned asserts. 1,684 stand at the body's root, 10 inside an
  unrolled map (the per-dialect `sqlstring` tests), 16 in bodies routed to the system database.
- **The ways back into the planner, classified.** (a) Stateable at the door before planning: the recognition itself
  (which helpers are roots, what reaches upstream's text, the arm's own look through user calls), the golden's text
  for routing where it is a literal or a let of one, the frame behind `$result`, the mapping, class and replay gates,
  the declines (all static). (b) A fact the planner works out for any side, to be handed over generically: whether a
  side is a constant and its value; a String side read at the step (the collector's `defer` is "plan the side"); each
  rows side's plan, shape and planning failure; the target it reads; its own lets. The statement-origin marking is a
  census label only.
- **Possibly (c), to be settled in its stages 2 and 3:** (1) the enumerations the referee decodes need the planned
  rows' column types and the model; (2) the 10 asserts in an unrolled map take their dialect and golden from a list
  element known only after the planner's unroll; (3) the runtime overload (5) plans its texts and rows under the
  producer runtime's frame; (4) the 83 goldens that are joins of literals route by a text the door gets only by
  joining them (none chooses another route today).

Its stage 2 builds the executed-result route (44% of the arm).

**A correction this census makes to what the working session told the user** (the same day, explaining the referee:
"the test usually only asked for the SQL text and never ran the query"): wrong for about nine asserts in ten. About
1,555 of the 1,694 are over a result the test EXECUTED; only the 63 `toSQLString` producers never run their query. So
"our rows" are, for most, the rows the test fetched already. Cross-checked in the pinned legend-engine test sources
(`probe-count-sqltext-kinds.py.txt`, the relational store's core Pure jar): `sqlRemoveFormatting(` 1,229,
`assertSameSQL(` 495, `assertEqualsH2Compatible(` 378, `toSQLString(` 112. Corrected to the user at once. The lesson
is the one already recorded: a claim is checked against the code or a count before it is told.

### Spike E's report: PASS (as its session reported it, 2026-12-04; its independent audit running)

**The answer.** Yes: the door's one rewrite, after the print rule's, recognises an SQL-text assert and puts ONE generic
node in its place; the test planner plans it as it plans any assert's sides and calls none of `EngineTestText`,
`EngineTextGates`, `TextAsk`, `TextPlanned`, `TextCollector` or `EngineTextPlanning` for it. Built for all but 38
asserts a lane; both corpus lanes identical to the baseline; the census finds nothing that cannot be stated at the
door or handed over generically.

**What it built.**
- *The core, generic:* `compiler.spec.typed.TypedJudgedAtEdge` (a name, a family, the compared sides, the demand
  sides with their own lets, an opaque judgment and its record). Its CHILDREN are the compared sides alone; the demand
  is carried, not walked. A verdict call to the effects reader; refused in the lowering.
- *The plan:* the edge judgment gains the demand's reads (each side's index and shape, or its planning failure) and
  the target, with their JSON.
- *The test planner:* one generic path, `AssertVerdicts.planJudgedAtEdge`, about 90 lines: the compared sides planned
  as any side (a constant, or a String read at the step); the demand planned on the appeal's environment with its
  lets; no appeal numbering.
- *The harness:* `compat.SqlTextAtTheDoor` (567 lines, reusing 15 of the arm's helpers), installed in the corpus's
  harness after `UpstreamPrints.marked`: the executed result's route, `assertSameSQL` and its String overload, the
  dual golden's main route, a `toSQLString` with a written H2 dialect over one statement, plan texts direct and through
  a helper. The enumerations: the door decodes every one the frame's query names and the class's; the verdict filters
  by the planned shape.

**Measured, at every stage, both lanes, against the baseline:** 2,277 / 279 / 7 and 2,148 / 414 / 7; the three
rosters, every message, the accepted rows, all 1,639 and 1,599 replays with outcome and detail, every statement
origin: identical. Through the door 1,656 asserts a lane; left to the arm 38.

**The one answer that moved, and the design lesson.** With the demand among the node's CHILDREN, a plan text's query
(which the arm read beside the statement) read as the statement's own, and 21 bodies were refused by the body's class
rule on both lanes. Carrying the demand, not walking it, made it identical again. So "our rows as an ordinary side"
is not free in the typed tree: for a plan-text assert the rows' query is not part of the statement the test wrote.
"Always read" (the user's ruling) is about when the run reads the plan's sides; whether the tree's walks see them is
a separate question, and the answer for these is no.

**The 38 left to the arm, a lane:** 10 in an unrolled map (the dialect and the golden are the list element's: the
dialect as a third compared side, or the door unrolls the written list); 5 on the runtime overload (a context on the
node); 6 `toSQLString` over several statements or a helper; 8 whose frame is a helper's call; 6 population, temp or
statement-let routes; 2 String overloads over a producer; 1 other. Argued as stateable at the door or as generic
facts; not built.

**The numbers.** The first guard: hooks and call sites 31 / 275 (its base, D5) -> 32 / 278. The scoreboard: 33 / 225
-> 34 / 228. `EngineTestText` 15 and `TextCollector` 10 are UNCHANGED, because the old arm still serves the 38
through all 25 call sites: only deleting the arm takes them to zero. So this spike moves no number yet: it shows the
road by which 25 calls and six classes go.

**`SqlTextVerdicts`' 1,631 lines, by what they do:** about 940 recognition (the door's), about 345 planning the
generic path does, about 220 making the record.

**Guards red by the spike** (none re-pinned; the core's and the test runner's guards green): the comparison code's
ledger up (a road added beside the old one); the door reaching four members of the test planner; a constant's literal
minted as its ask in the generic path; a literal fold on the compared sides; a new class in the funnel register; a
planning failure carried as prose in the plan; a new implementation of a hook type; two broad catches more in
`AssertVerdicts`. Not run: PCT, the focused round, legend-pure's door, Postgres.

**NOT in the report, asked for as a follow-up (E2):** the user's ruling that the rows always decide. The spike kept
its base's read on demand. E2 builds the door's road with the carried rows read ALWAYS by the run and handed to the
harness as typed rows (no reader handed to the hook), lists what moves by that alone (the one equal-text assert; the
"rows underivable" messages; a body's home, snapshot or target), and counts what our text is still needed for.

### The independent audit of spike E, at its first report's commit `4f41e0a` (a subagent given the goal, the brief and the diff, never the spike's record; read-only; `audit-spike-e.md`)

**Its verdict: the answer stands, with conditions.** The door's rewrite and one carrier node work as a shape, and the
core learns nothing of SQL text: it touches the node only in the sealed tree's list, as a verdict call for the
effects reader, and as a refusal by name in the lowering; nothing reads its record. Lite's own door never writes the
node, and the product refuses one by name. The findings, the first two CHECKED in the code by the working session:

1. **The equal-text pass survives, in the test planner too** (`planJudgedAtEdge`'s `oneConstant`: where the golden and
   our text are equal constants the rows are never planned; the door's verdict answers `ok()` on equal texts). Both
   copy the base, which is why the corpus was identical, and both contradict the user's ruling. (Stage 5, below, has
   since removed them.)
2. **The "generic" path is text-shaped.** Every side is planned with `HostSides.Fold.EDGE_TEXT`, the edge's SQL-text
   carve-out, an enum value code branches on: a flag by the goal's definition, used four times. The compared sides are
   accepted only as a String constant or a String-to-one side (the arm's own rule copied in). The origin is the
   literal "REFEREE_OURS". Whether the assert is counted is derived from whether a nullable String is present. So the
   test planner no longer ASKS the harness, but it still KNOWS: by the goal, that is not yet consolidation.
3. **A new hook type by the first guard's own construction:** the node's `Judgment` is an empty interface the harness
   implements, as `TypedPrinted`'s print record is; its cast to the plan's extension is unchecked and unguarded. It
   needs a place, on the user's word.
4. **The door plans and runs nothing, but reaches past the typed tree:** `planner.LetPlanner.rhs`, the test planner's
   `EngineTextPlanning.unpagedRead` and `enumsOf`, `RefereeCopy.DATABASE`, and about 14 helpers of the old arm. A
   guard lists those entries for the old arm alone.
5. **The door and the arm disagree only in failure modes** no corpus test meets (a golden read at the step that
   chooses another route; a compared side the generic path cannot take refuses the whole body; a planning failure
   worded by its message, not its record). A half-recognised assert falls through to the arm.
6. **Carried, not walked:** the body's walks do not see the rows' query (effects, the class rule, the unread-let
   scan); each side's own walks still run when it is planned (the inliner, the staging, the store resolver's
   post-condition). The hole: the catch around a carried side's planning rethrows only `java.*`, so a refusal of the
   planner's or of the escape walk becomes "rows unreadable", and with equal texts a silent pass. The base does the
   same; under "the rows always decide" it matters more.
7. **Deleting the arm does NOT by itself take `TextCollector` to zero:** `BodyDriver.planHostSide` calls the
   engine-text marking on every side it plans; and `EngineTextPlanning` lives while the door reaches it.

**Its conditions for a build, in order:** the ruling applied; the fold, the origin and the count made data on the node
(or the carve-out deleted) and compared sides of any type; the catch narrowed and the error's record carried; the
judgment's interface placed or replaced by a checked conversion, with a guard that only a compatibility door makes
the node; the door's reaches moved into compatibility or a public typed utility; the record grown for the 38 left,
then the arm and its facades deleted, the marking included; while both roads exist, a test that the arm would route
each claimed assert the same way, and the door's enumeration set made to fail by name where it drops a column today.

**For the user, as the audit lists them:** what a decline means once the rows always decide and the texts are equal
(one assert in the corpus: `executeProjectWithNestedDerivedProperty` passes today on equal texts while its rows cannot
be planned at all); whether the node's judgment is a listed hook type of the door's input; whether the text carve-out
is deleted now. Brought with spike E3's priced list.

**Sent to the spike's session for its stages E2b and E3:** the four text-shaped things answered as data or deleted;
the catch as the base's closed list and nothing wider, with every assert whose rows lite cannot plan listed by
failure; the remaining reaches counted in what could be deleted; the enumeration drop made loud.

### Spike E, stage 5 ("E2"): the rows always decide, built as ORDINARY sides: it moves 5 verdicts and 31 messages a lane; the form is wrong, the ruling is not (branch head `6e7e746`, code `c8a9f5b`; `spike-e/E.md`, "Stage 5")

**What was built** (as the working session had asked: "our rows as an ordinary side"): the node's rows, and a paged
chain's population, planned with the two texts as one verdict's sides and always read; the run hands the harness
typed sides and takes a verdict back; the golden always replayed; equal texts no longer pass on their own; the text
decides only where the referee declines. Gone: the demand sides, the reader in the hook.

**Measured, both lanes alike:** DuckDB 2,272 / 284 / 7 (baseline 2,277 / 279 / 7); H2 2,143 / 419 / 7 (2,148 / 414 /
7). Every replay that still runs keeps its outcome and detail; 17 replays a lane no longer run.

**What moves, the same tests on each lane, and why:**
1. *The one equal-text assert* is `m2m2r::tests::executeProjectWithNestedDerivedProperty`. Its rows cannot be PLANNED
   (a mapping-resolution error), so the referee says nothing. As an ordinary side the planning failure raises at the
   assert's turn: it now FAILS. Were a side's failure handed to the harness as a value it would still pass (rows
   unreadable, the text decides, the texts are equal).
2. *The 17 "rows underivable"* fail with the read's own error where they failed with the text-contract sentence.
   Still failures; the words move.
3. *14 bodies are refused at planning* (the 10 `relationalMapper` tests, 3 `testPlanForDateTimeConstantParameter*`,
   `testToSQLStringWithAbs`): their texts are on the system database and their rows on the user's, and one verdict
   step's sides run on one target. All 14 failed on the base already; words move. 13 of the 17 lost replays are
   theirs.
4. *4 tests NEWLY FAIL* (`m2m2r::tests::planProjectWithDerivedProperty`, `...DerivedProperty1`,
   `...NestedDerivedProperty`, `...NestedProperty`: "Table Person not found"). Read on demand their rows matched. The
   cause is its session's untraced hypothesis (the ordinary side runs where the plan's test database is not set up).

**So.** The ruling moves no verdict where a side's failure reaches the harness as a value. The ordinary-side FORM
moves five (1 and 4) and 31 messages a lane, by three causes the form brings: a side's failure is not a value; one
target a verdict step; a store not set up where the side is read. The working session's "simpler form" was wrong in
this, and said so to the user. What is asked next of the spike (E2b): the rows CARRIED (as its stage 3c), read ALWAYS
by the RUN at the verdict, each on its own target, a read that cannot be done caught NARROWLY into a value of the
plan's vocabulary and handed to the harness beside the typed sides; no reader in the hook. Expected: both lanes
identical to the baseline in verdicts and messages. The four are to be traced to their cause first.

**Its count of what OUR TEXT is still for** (no code acted on): nothing routes, replays or records by our text. It
supplies the sentence of a text-contract failure, and it decides a VERDICT in exactly the cases where the text is the
contract: 28 referee declines a lane, the 17 unreadable rows (where a failure is a value), no contract appeal. 45
asserts a lane; in 44 the texts differ and the assert fails whatever our text says; in ONE the texts are equal. So
across the corpus's 1,694 SQL-text asserts, our own text changes the verdict of one.

### Spike E, "E2": the rows always decide with NO verdict moving (branch head `aa252c8`, code `b8cc87f`; `spike-e/E.md`, "E2"; sent before its session read the working session's "E2b")

**The form.** As stage 5 (the rows and the population ordinary sides: always planned, always read by the run, handed
typed to the harness; the golden always replayed; no reader for the door's road; "carried, not walked" kept in the
typed tree), with ONE change: a rows side whose PLANNING fails reaches the harness as a value, so "rows underivable"
still lets the text decide there. A RUN failure is not a value: it raises like any side's read.

**Measured:** DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7; the three rosters identical to the baseline on both
lanes; accepted 50 / 44. NO VERDICT MOVES.
- *The equal-text assert* is `m2m2r::tests::executeProjectWithNestedDerivedProperty` on both lanes, the only one. Its
  rows cannot be planned (the runtime binds no mapping for its class), the referee says nothing, the text decides,
  the texts are equal: it passes, as on the base, on no row evidence.
  **CORRECTED the same day (the audit of E3, below; the test's source read):** "on no row evidence" is wrong. The
  test compares an EXECUTED response, eleven rows as JSON, with a written JSON; the "equal texts" are those. The arm
  mis-claims it as a plan-text assert; its pass is real, reached through the wrong mechanism.
- *Stage 5's "4 newly failing" explained, a fact and no longer a hypothesis:* raised at planning, that test's body
  never ran and never created the `Person` table in its package's shared session, and four later `m2m2r` tests failed
  reading it. Those four pass on the base only by TEST ORDER; run alone they fail on the base too.
- *30 failure messages move a lane; every one in a test that fails on the base.* 16 asserts whose rows fail at RUN
  now fail with the read's own error (they failed with the text-contract sentence); 14 bodies are refused at planning
  (system-routed: their texts on the system database, their rows on the user's, and one verdict step's sides run on
  one target).
- *Statements:* every drop belongs to the 13 refused bodies (13 replays a lane: 10 declines, 3 matches). Reading the
  rows always adds NO read in the corpus. No body's home session, snapshot or target changes (each body's plan
  printed on both forms and compared).
- *Our text* decides a verdict on the base's rules in 45 asserts a lane, and in 29 as built (28 referee declines and
  the one unplannable); nothing else reads it.

**The working session's call.** This form is the one to build, and its "E2b" (per-read targets; a run failure as a
value; identical messages) is WITHDRAWN: it would add machinery to keep the wording of 30 failing tests, and a read
that fails at run raising like any side's read closes the hole the audit of spike D5 found. Kept, small: the
planning-failure value limited to the base's closed list, the error's record carried; the audit's four text-shaped
things answered; and one variant measured for the user's decision: where there is no row verdict (rows unplannable, or
the referee declines) the assert FAILS whatever the texts say (expected: exactly one verdict moves, the equal-text
test, with its body still running so the four tests that lean on it by test order are not dragged down).

### Spike E3, the PRICE of answering no plan or SQL text at the corpus door (as its session reported it, 2026-12-04; branch head `cb3390c`; `spike-e/E.md`, "E3", lists in `spike-e/e3/`); its independent audit running

**What was built, throwaway:** the corpus door's step answers no plan handle and refuses a statement that still
holds `planToString`, `toSQLString` or their kin with S427's sentence; DDL texts and the seed SQL still go to
`EnginePlans`; the door's SQL-text node carries no text of ours (the golden alone, the rows deciding; a declined
replay or unreadable rows fail in the harness's words); a let nothing reads any more that held a text or a handle is
dropped at the door.

**The totals.** DuckDB 2,277 / 279 / 7 -> 2,265 / 294 / 5; H2 2,148 / 414 / 7 -> 2,136 / 429 / 5. 24 tests newly fail
a lane, the same on both (21 passed on the base, 1 was an accepted divergence, 2 were skipped); 9 newly pass.

**The 24, by cause:**

| Group | Tests | Why | Is it the price? |
|---|---|---|---|
| A | 13 | their assert is a shape the spike's door leaves to the old arm, which needs our text | no: the spike's limit. All 13 had a row verdict on the base; once the door claims them the rows decide |
| B | 4 | `m2m2r::tests::planProject*`: their rows read a table only a sibling test's seed creates in the package's shared session, and that seed no longer runs | not traced. They pass on the base only by test order |
| C | 5 (4 passing, 1 skipped) | the verdict reads the plan handle ITSELF: a plan node against a golden (`testPersonToFirmUsingFromProject`, `testSQLCommentsInPlan`), a count of the plan's nodes (`testDatabaseConnectionSQLPopulation` and its `Legacy` twin) | yes, inherent: 4 passing tests |
| D | 1 (skipped) | prints a plan text outside any assert; now refused by name | no verdict lost |
| E | 1 | `executeProjectWithNestedDerivedProperty`: its rows cannot be planned and the equal text that passed it is gone | yes: the one test that passed on no row evidence |

**The 9 that newly pass** (all `planToString`): on the base our plan text could not be MADE (H2 refuses an untyped
plan parameter), so the text decided and failed; now the golden replays and our rows match.

**What keeps passing with no text:** of the 61 tests whose rows the referee judged, 44 (the other 17 are A's 13 and
B's 4); of the census's 20 whose verdict leaned on the text, 8 now and 15 predicted once A is built (the other 4 are
C); all 31 that run something. **The 28 that execute a plan handle need no rewrite and no handle:** the planner's own
plan-execute peel plans `execute(executionPlan(q, m, rt, ext), [], ext)` as the query's execution, and all 28 pass.

**Messages that move in tests already failing:** 156 a lane (73 now S427's refusal; 24 "oracle declined" where our
text used to decide; 16 bodies refused at planning; 13 failing in the lowering because their handle is unanswered; 22
the rows read's own error; the rest "rows underivable").

**What could then be deleted** (a static, name-based reading, leaning toward keeping): 16 classes of the edge in
`core/`, 3,238 lines (`PlanText` 980, `TestDataFetches` 384, `RelationalMapperRenames` 370, `PlanEnumForm` 295,
`InProtocol` 205, `EngineAllocations` 177, `EngineParams` 156, `EnginePlanRows` 146, `TestDataPlanText` 116 and seven
smaller), and about 974 of `EnginePlans`' 1,044 lines: about 4,200 of the edge's 12,773. It assumes the door of a
legend-engine project's own tests (`EngineProjectAudience`) stops answering plan text too: not measured.

**What the step after inlining would still answer:** the DDL texts (62 answers in 6 tests: three run the DDL and
pass, one compares it and passes, two fail on the base) and the seed SQL (3 tests, failing on the base). No plan
handle. So the planner's fifth place would stand for four passing tests' DDL text and nothing else.

**The working session's reading, put to the user as a priced option (not acted on):** the inherent price is 5 passing
tests (C's four, which assert legend-engine's plan structure itself, and E's one, which passes on no evidence), 9 if
B's four cannot be brought back; against 9 that newly pass. For that: a third of the compatibility edge in `core/`
deleted, no plan handles, and most of build B's and spike F's machinery unneeded. To be confirmed by the audit: that
A's 13 really return, what B's cause is, that the 9 pass on real rows, and what else uses the deletable classes.

### The independent audit of the first price (spike E3 at `cb3390c`; a subagent given the question, the data files and the code, never the spike's prose; read-only; `audit-spike-e3.md`): TRUE WITH CORRECTIONS

**The counts are right.** The same 24 newly failing and 9 newly passing on both lanes account for every unit of the
totals' change, an accepted divergence counted as its own outcome. **Several causes were filed wrongly:**

1. **Group A (13), joined with the base's referee data:** 8 are solid (a match over 1 to 11 rows on each side); 4
   would "pass" with nothing compared, zero rows against zero (`testNonExecutableSQLString`,
   `...WithMilestonedEntity`, `testViewChainsWithBusinessDate`, `testToSqlStringReplaceTablesPostProcessor`); 1 is
   false: `testToSqlGenerationFirstDayOfWeek` DIVERGED on the base and stays an accepted divergence. The door would
   also have to claim through a chain of `replace` (8 tests) and through a message argument (2).
2. **Group C:** four are inherent (an assert on legend-engine's trace comment in the SQL; on the size of a plan
   node's setup-SQL list, twice; one SQL text against another). The fifth, `testPersonToFirmUsingProject`, has no
   assert at all and was skipped on the base; it now fails with an internal error from a plan-handle let nothing
   reads: a defect of the spike, not a price.
3. **Groups B and E are the spike's limits, not the trade, AND THE WORKING SESSION HAD TOLD THE USER OTHERWISE.**
   `executeProjectWithNestedDerivedProperty` is no text assert. CHECKED by the working session in the pinned source
   (`m2m2rExecutionPlanTests.pure:120`): it runs `generateAndExecutePlan(query, mapping, runtime, setupData)` and
   compares the RESPONSE, eleven executed rows as JSON, with a written JSON. Its "equal texts" are real rows compared
   as JSON. The arm's look-through mis-claims it as a plan-text assert, and the spike's door copied that. So the
   working session's statement to the user, twice, that this test "passes on no evidence" was WRONG: it passes on
   real evidence, through the wrong mechanism. With our text removed from the mis-claimed assert nothing read the
   response, the seed inside the helper never ran, and the four sibling tests lost their table (on the base they
   matched eleven rows against eleven).
4. **The 9 newly passing are not established as evidence:** all nine failed on the base while our plan text was made
   for a query with a parameter; they can pass now only by a referee match with its fixed bindings, and no file
   records those verdicts or their row counts. Filters such as `firstName == 'A'` very likely give no row on either
   side.
5. **The plan-execute peel** (`FramePlanner.chain`) checks nothing about the door. By reading, not by a run: on
   lite's OWN door `execute(executionPlan(...)).values` is very likely answered with rows, the call gone before the
   product's refusal can see it, against S427; a bare final `execute(executionPlan(...))` is refused. No test covers
   either. (Older than this program; to be measured.)
6. **18 tests a lane end in an internal error** ("class query under TypedMap is not resolvable yet", "lowering not
   yet implemented for TypedGetAll") where a refusal by name is owed.
7. **The deletable count is a little high:** `EngineMount` is registered as a service (the shipped server's
   legend-engine mount) and stays: 15 classes, 3,211 lines at most, and 9 classes, 1,433 lines, without moving one
   small helper. Seven guard classes name them. And the second door is a real risk: `EngineProjectAudience` serves a
   legend-engine project's own tests and the service-test runner (the stress suites run through it), with the host
   judge alone and no referee, so a plan or SQL text there would be refused outright. Not measured.

**The corrected price, as the audit states it.** Of the 22 base-passing or accepted tests the first run lost: lost
for good 5 (C's four, and the accepted divergence that stays one); back with real row evidence 13 (A's eight; B's
four and E's one once the mis-claim is fixed: not run); back with nothing compared 4. Newly passing with real
evidence: none established. So the inherent price in PASSING tests is C's four.

**To measure before the trade is acted on:** the referee's row counts for the 9; a run with the mis-claim fixed; the
second door and the service and stress suites with plan text off; whether lite's own door answers an executed plan
handle; refusals by name in place of the internal errors. The first, second and last are with the spike's session
(its revised E3); the others asked of the baseline session.

### The price, REVISED (spike E3 again, with the audit's corrections taken in; as its session reported it, 2026-12-04; branch head `4b9e362`, code `d740539`; `spike-e/E.md`, "The E2 items" and "E3 revised", lists in `spike-e/items/` and `spike-e/e3r/`)

**The totals** (pass / fail / skipped / accepted): DuckDB 2,277 / 279 / 7 / 50 on the base; 2,270 / 289 / 5 / 49
revised (the first run: 2,265 / 294 / 5 / 49). H2 2,148 / 414 / 7 / 44; 2,141 / 424 / 5 / 43. **19 newly failing a
lane, the same on both; 9 newly passing.**

| The 19 | Tests | What they are |
|---|---|---|
| A: shapes the revised door still does not claim (a chain of `replace`, 8; a message argument, 2; `toNonExecutableSQLString`; `SQLResult.toSQLString`), so refused by name | 13 (12 passing, 1 accepted) | NOT the price. By the base's referee: 8 match on rows (1 to 11 a side), 4 match zero rows against zero, 1 (`testToSqlGenerationFirstDayOfWeek`) DIVERGED eleven against eleven and stays an accepted divergence |
| C: the verdict reads the plan itself | 4 passing | THE PRICE, inherent: `testSQLCommentsInPlan`, `testDatabaseConnectionSQLPopulation` and its `Legacy` twin, `testPersonToFirmUsingFromProject`; now S427's refusal |
| no assert at all, or a plan text printed outside any assert | 2 skipped | refused by name; no verdict lost |

**The mis-claim, fixed and measured.** One predicate (`SqlTextVerdicts.findPlanProducer`: a side that EXECUTES the plan
through its lets has no plan-text producer) serves the arm, the door and the look-through. On the base the arm reached
the helper's `executionPlan` through the response's let and took the executed rows' JSON as "our text"; equal texts
answered before any appeal, so the base passed the test on real rows compared as JSON, through the text shortcut,
the referee never running. Fixed: `executeProjectWithNestedDerivedProperty` passes as an ordinary `assertEquals`; its
four siblings match eleven rows against eleven. The helper needs NO plan handle answered (the planner's peel runs the
plan's execution from the build).

**Why a failure of that one test dragged four others** (traced): the corpus's harness brackets every effectful body
in an attempt and ROLLS BACK a failed body's writes; that test alone creates the `Person` table its four siblings
read in the package's shared session. Run alone on the base, the four fail.

**With the mis-claim fixed, NO assert in the corpus has equal texts** (a print at every point where equal texts
decide fired zero times on both lanes). So our own text decides no pass anywhere.

**The 9 newly passing, with the referee's rows:** 7 match zero rows against zero; 2 match on rows
(`testMapWithOpenVariable` 4 against 4, `tdsExtend::testFunctionOnVariable` 7 against 7). Evidence for two of nine.

**Refusals by name:** an unanswered handle is refused with S427's sentence wherever it stands (a statement reading
one that is not the plan an execute runs; a let of one nothing reads, at the door). Internal errors 30 a lane -> 1,
and that one is on the base and no handle. Messages moved in tests already failing: 167 a lane.

**The planning catch** is the base's own partition, class for class: `java.*` thrown; the plan's listed failure kinds
(the escape walk's refusal among them, on the BASE's list) the plan's record; anything else the base's unlisted
decline. Two asserts a lane have rows that cannot be planned, both a mapping-resolution error.

**The four text-shaped things in the generic path, answered:** the text fold behaves as the message's does and can
be the ordinary one (measured with the String-only check deleted too: no verdict and no message moves; 82 more
statements a lane, the joined goldens read from the database); the origin label and the count are census lines,
written by the door as data or deleted; none decides a verdict.

**What could go:** the edge's plan-text classes, 15 and 3,211 lines with one small helper moved (9 and 1,433
without), and about 974 lines of `EnginePlans`; the SQL-text machinery, once the 38 shapes are at the door: the test
runner's seven classes, 466 lines, and the compatibility arm's 1,791. Nine guard classes name a deletable class.
`EngineProjectAudience` still installs the plan texts and is unmeasured.

**The peel, read in the code** (not run): it checks nothing about the door and is reached on lite's product road
before the product's refusal, so an executed plan handle's `.values` very likely has a product answer. (The spike's
first report said otherwise and withdraws it.) The run that settles it is the baseline session's.

**So the price is firm:** FOUR passing tests, which assert legend-engine's plan structure or text itself. Everything
else that fell in the spike returns when the door covers its shape (12 passing tests: 8 on rows, 4 on nothing
compared) or was never a verdict.

### The second door, and lite's own door with an executed plan handle: measured (the baseline session, measure only; `spike-baseline/second-door-and-peel.md`, branch head `d101668`)

**The second door answers nothing.** `compat.EngineProjectAudience` (a legend-engine project's own tests, the
service-test runner) is installed only by `ServiceTestRunner` and by two tests of its own. With the step census's
probe on build B's head, each line tagged by its calling test class: compatibility's two test targets (365 cases each,
the door's 19 among them) printed 650 probe lines, ALL from the corpus harness's callers and none from the service
runner or the door's tests; the two stress suites (every stress service, through the service runner) printed none,
and none of the 226 stress sources names these functions. So the door installs the step and the step answers nothing
there: plan text can be switched off at that door with no test touched.

**Lite's own door answers ONE shape of an executed plan handle, and refuses the others** (a temporary test through
`Execution.run`, no harness, DuckDB, deleted after the run; the same on the working base and on build B's head):

| The query | Lite's own door |
|---|---|
| `execute(executionPlan(...), [], []).values` | ANSWERED, with the query's rows |
| `execute(executionPlan(...), [], [])`, bare and last | refused, S427's sentence |
| `executionPlan(...)` alone | refused, S427's sentence |

The path, shown: the product's inlining splices a `.values` read over an inline execute before the step after
inlining runs, and `FramePlanner.chain` peels `execute(plan, [], ext)` to the plan's own query where the plan traces
to an `executionPlan(...)` through the lets; it reads nothing about the door. So the `executionPlan` call is gone
before the product's refusal can see it. Older than this program, and against S427 as ruled ("refusing those engine
functions in the user/product path"): one shape answered, two refused. The user's to rule; the working session's
recommendation is to refuse it on lite's own door and keep the peel as the compatibility door's rewrite (the 28
corpus tests that execute a plan handle need it), in build 3.

**What this closes.** The trade's price is the four passing tests and nothing else: no test of the second door, of
the service tests or of the stress suites uses legend-engine's plan or SQL texts.

### Spike E4, every remaining shape at the door (build 1's own session, at the user's word before build 1 starts; branch `claude/spike-e4-shapes-f4703r`, from spike E's head with the no-text pricing set aside): in progress, the interim reports as received, 2026-12-04

**Its base, measured:** DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7, the three rosters identical to the baseline, the
moved messages exactly E2's 30 a lane; `executeProjectWithNestedDerivedProperty` passes on the ordinary path WITH plan
handles answered, its four siblings with it. 1,655 (DuckDB) and 1,637 (H2) asserts through the door; the arm serves 38
a lane, in 32 tests. The two lists (spike E's 38 and the pricing run's 13 tests of group A) are ONE set.

**Group (a), the unrolled map: all 10 claimed; the arm at 28; no verdict moves, no new message.** The door unrolls
the WRITTEN list itself with the two public core functions the planner's own unroll calls, reaching nothing of the
planner; each element becomes one closed assert and one node. The DB2 and Composite elements raise where the generic
path plans their side, the same sentence as the base ("SQL dialect for database type 'DB2' is not implemented yet").
The node gained, all generic: its own lets; a caller's message planned as any assert's; and the record a field for a
dialect the reference cannot replay.

**Group (b), the runtime overload and the producer route: the arm at 14; TWO TESTS CANNOT BE CLAIMED in E2's form.**
Claimed with nothing moved: the runtime overload proper (`tdsExtend::testDecimal`), the six `toSQLString` asserts
inside a dual golden, the two String overloads, a let0. The node gained a context: the producer runtime's execution
context as data, under which the generic path plans every side.
- **The two:** `testViewChainsWithBusinessDate` and `testToSqlStringReplaceTablesPostProcessor`. Claimed, both go
  pass -> fail ("the program road does not plan this body: host judge's planner refused an assert"). Left on the arm.
- **Why, in the code:** both bodies are SYSTEM-ROUTED (their text side reads the metamodel, so the body's program
  runs on the system database), and their rows are read on the user's database; `HostAsserts.planAssert` refuses a
  verdict whose sides are on two targets unless the second is the system's ("a moved body's program has ONE target").
  The old arm read the rows as plans of its own beside the program. It is the same limit that refuses E2's 14
  system-routed bodies, which fail on the base anyway; these two pass.
- **Not fixable at the door or on the node.** The choices are the user's: accept the two as failures by name (by the
  base's referee data both pass today on a match of zero rows against zero), or let a system-routed body's verdict
  read a side on the user's database (planner and exec work; spike D5 ran such bodies with the corpus identical, at
  the price of the body's home session moving, which its audit said must be measured).

**The rest: claimed; THE ARM ANSWERS ZERO asserts on both lanes.** The eight whose frame is a helper's call (the
door follows the lets to the helper's own execute), the two temp-table tests (the population route; the values route
with named in-list temps, carried in the door's record and handed to the referee), the dual golden's statement-let
route and a read past the first statement. Each matches as on the base; no new message. The node gained nothing more.

**The final report: PARTIAL by its own criterion (branch head `6ff2cfe`; record `spike-e4/E4.md`).**
- *Through the door:* every SQL-text assert, both lanes. With the arm switched OFF altogether (the corpus harness
  installing the product's do-nothing arm, the state build 1 leaves) everything equals the baseline but: the two
  system-routed tests (pass -> fail), E2's 30 failure messages a lane, and 15 replays a lane not run (E2's 13 and
  those two).
- *What the node gained in all:* a caller's message (planned as any assert's) and a context (the execution context
  its sides are planned under). The door's record gained a contract field (a dialect the reference cannot replay)
  and the temps. A lets field it tried is unused and goes.
- *A finding for build 1:* THE ARM'S GATES DO WORK BEYOND THE ARM. With the arm off, a third verdict moved
  (`testDataGeneration::testQualifier`, accepted -> its witness missing) and seven failing tests' messages: all eight
  from one behaviour, the test planner's rewrite of a TOTAL dual golden to `assertEquals(upgraded, actual)`, reached
  only through the gate `isRoot`. Moved to the door (a public core utility), all eight return. Build 1's deletion
  list did not name it; it does now.
- *Also measured:* with the arm installed and claiming nothing it was still ASKED in 49 tests a lane (declining in
  22; raising while it made our text in 27, all failing on the base); switched off, those 27 keep their messages by
  the ordinary path.
- *Not run:* PCT, the focused round, the guards (red by construction), legend-pure's door, Postgres.

**What it changes in build 1's design, as its session says:** "no verdict moves" cannot be met with the rows as
ordinary sides while those two bodies are system-routed (a decision, or the experiment below); and the dual golden's
rewrite must move to the door when the gates are deleted. Otherwise the plan stands: every shape was claimed by
reading and rewriting at the door with public core utilities and the arm's own static helpers, which move to the door.

**The two tests, read in their sources by the working session** (the user: "What do those two tests actually look
like/do concretely, why can't we pass them properly"): `testViewChainsWithBusinessDate` reads the test runtime's
connection OBJECT for its database type, time zone and quoting flag, asks for the SQL of one query with those, and
compares the text with a golden; `testToSqlStringReplaceTablesPostProcessor` looks up four TABLE OBJECTS in the
database's definition, asks for the SQL of one query under a runtime that swaps those tables, and checks the text
reads the swapped tables. Neither runs its query. Both pass on the base on zero rows against zero. Their metadata
reads are what route the body to the system database, and those reads exist only to feed our SQL text (the first)
or to build the producer's runtime (the second). HYPOTHESIS, asked of the spike as a last experiment: with no text
of ours as a side (the texts are not written for tests any more, by the user's ruling), neither body is
system-routed and both are ordinary asserts.

**The last experiment: with NO text of ours as a side, the two tests pass, with no planner change** (spike E4,
commit `9bd970d`, the switch off again at the head `d84045c`; `spike-e4/E4.md`, "The experiment"; narrow runner, both
lanes). The node carrying the golden and our rows only, and the door dropping the lets nothing reads any more (none
with an effect):
- `testViewChainsWithBusinessDate`: the door drops the let of our text and the let of the connection (the metamodel
  read). The body is NOT system-routed (`BodyClass.systemRouted` false: an ordinary assert program); planned; the
  referee matches, zero rows against zero; passes on both lanes.
- `testToSqlStringReplaceTablesPostProcessor`: the door drops our text's let and the two table pairs (read statically
  into the node's context). Not system-routed; planned; matches zero against zero; passes on both lanes.
- Why: a body is system-routed when it reads the system store and NO statement reads a user store; the node's rows
  are carried, not walked, so the rule never saw their read of the user's store, and the metamodel lets were read by
  our text alone.
- The other option, stated for the record and not taken: the planner accepting a system-routed body's side on the
  user's target (exec already runs such a program, its home moving to the user's session with the system database
  beside it: what spike D5 did by declaring the rows as the edge judgment's demand). It would plan E2's 14 refused
  bodies again; predicted, not measured, that they stay failures.
- Both tests' matches are zero rows against zero by three readings (the baseline's probe, this spike's replay, the
  experiment's count).

**So build 1 builds the node WITHOUT our text from the start** (the working session's call, 2026-12-04: the user has
ruled that the texts are not written for tests; with our text as a side those two bodies stay system-routed and
move). The user's condition for build 1 ("spike those first") is met: every shape is claimed at the door and nothing
is left that cannot be done.

**The no-text form MEASURED on both full lanes** (spike E4, branch head `579ff19`, `spike-e4/notext/`; no text of
ours in ANY node, otherwise its final configuration), correcting the working session's estimate of "about 30 more
moved messages":
- *Verdicts:* NONE moves down. TEN move UP (fail -> pass), the same on both lanes: the nine untyped-parameter
  `planToString` tests of the pricing run (on the base our plan text could not be made; seven match zero rows against
  zero, two match on rows), and `testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes` (refused on the base, "no
  class admits the body"; now a plan replay that matches). The two system-routed tests pass. Accepted divergences
  unchanged, 50 and 44.
- *Messages:* 78 a lane move against E4's final configuration, 96 against the baseline, all in tests that fail both
  ways: 21 DB2 or Composite elements now fail as "the contract, with no text" in place of the dialect's refusal; 11
  declined replays worded by the harness alone; E2's ten refused `relationalMapper` bodies are PLANNED again (no
  longer system-routed) and fail on the referee's decline; the rest replace a failure of making our text (an untyped
  H2 plan parameter, a missing class mapping) with the rows' own.
- *Its session's judgement, taken:* build the node without our text from the start: the simpler node, the two
  system-routed tests settled with no planner change, the last "text decides" path gone, no verdict down.

**For the user with build 1:** ten tests newly pass (seven of them on nothing compared, listed as such), and about 96
failure messages a lane move in tests that already fail.

### A guard red on the working base since batch A, found 2026-12-04

`//core:guardrails_edge` fails on one rule, `ArchitectureTest.thePlanHandlesScansLetTheRawSqlRefusalThrough`
("registerPlanRows answers no rows without asking"). Found when the working session re-ran the guards after adding a
comment to the product's plan route; CHECKED not to be that edit's: the same failure at the commit before it
(`1ba13e92`) and at the spikes' base (`6e8cd3b0`). The audit of build B had noted it red on its base and build B
restored its subject, but build B is dropped. Its subject is the plan handles' code, which build 3 deletes. Until
then it is a known red rule on the working branch (not on the step branch, which does not hold batch A); build 3
closes it with the deletion, and it is fixed sooner if build 3 slips.

## Spike B, the step after inlining as one call: the approach stands, with conditions; build variant (a) (branch `claude/spike-b-one-step-f4703r`; variant (a) `0a86ac48`, variant (b) `05a5d849`; audited)

**The question.** Can the planner hand statements to the step after inlining at ONE point, under a contract that is
exactly its signature, with every plan-text corpus test keeping its verdict?

**The answer, as its session reported it.**
- *The rows as returned data: held.* The edge's step returns a new typed leaf (`TypedPlanHandleRows(handle, rows)`)
  wherever a plan handle stands; the planner registers the rows at the one point and puts the call back. The edge no
  longer writes `PlanEnv#planRows`. The rows are recomputed each time a handle is met; wall time unchanged.
- *The test runner's other members folded into the one step: held.* The options carry the step itself; the edge's step
  answers `setUpDataSQLs` as a String collection, and the test runner's arm refuses what is left by name; `check` is
  deleted (the product's step refuses a handle where it stands). `testplan.UpstreamPlans`, `NoUpstreamPlans` and
  `compat.EnginePlanTexts` are deleted, and `NativeDispatch.Routine` is no longer a hook (the edge walks the statement
  itself). One gap it names: a product let holding a plan handle that nothing reads is no longer refused.
- *One point: five roads to three, not one.* The one point is `planner.StepAfterInlining.afterInlining`, the only call
  of `AfterInlining.statement`. Two roads only re-asked the step for what it already answers on the statement road and
  are deleted (`PlanAllocations.registerPlanRows`, `Seeds.ddlTexts`). Three remain: `ProductStatements.prepared` (a
  statement), `BodyPlanner.stagedSide` (an assert's side) and `BodyDriver.helperAssertRoot` (a helper's root, inlined
  and not resolved). What stops one: in `BodyDriver.planHostSide` the host judge folds the program's literals BEFORE the
  step runs. Variant (b) moves the step inside the side's inlining (two roads); then `toSQLString(..)->replace(a, b)`
  becomes literals joined in Java where on the base the database computed the replace, 13 corpus tests a lane send one
  statement fewer, and `BodyRouterParityTest.deferredTextPrograms` fails. One call would also mean merging the
  statement's and the side's inliners.

**The measurement, as reported.** Variant (a): DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7, as the baseline; the
failure messages, the three rosters, the host judge's ledger and the statement origins of every test identical on both
lanes. Variant (b): verdicts, messages and rosters identical; 13 tests a lane one statement fewer; one pinned test
red. By the first guard's measure, variant (a): hooks 33 -> 31, call sites 297 -> 287; the plan-text decision 14 calls
-> 4 (`AfterInlining` 6 -> 4, `UpstreamPlans` 7 -> gone, `Routine` 1 -> gone). The focused round on (a): 39 of 42
targets green (red: compatibility's guards, `//core:census`, `//core:core_tests_compiler`, by the rows below).

**Guards it leaves red** (none re-pinned): the literal-join census (+1 site in `EnginePlans`: the seed CSV's fold moved
there; it asks for a ruling); the Java-eval ledger (`EnginePlans` 770 -> 853 lines: the walks moved in, a real cost);
the typed tree's round trip (the new node needs a dummy rule); the planner's entries (the renamed option;
`HarnessDoor.Edge` reads `REFUSING`); the core contract 1,366 -> 1,365 (a shrink); two core members now dead
(`NativeDispatch#stage`, `Routine#value`). And a blind spot it found: `SystemArchitectureTest.aDoorsPartsAreInstalledByTheDoorsAlone`
matches by the old name, so after the rename it no longer sees who installs the step.

**The follow-up: batch A's one corpus "regression" is a false pass exposed** (its session, probed with one corpus
test and temporary prints; branch head `e61c429`). The body of `testAdjustDateTranslationInMappingAndQuery` is
`$toAssertDbTypes->map({db | let s1 = toSQLString(.., $db, ..); let s2 = ...; assert($s1 == $s2)})`: a quantified
assert. Its road is a side (`HostAsserts.planAssert` -> `AssertVerdicts.planQuantified` -> `BodyPlanner.stagedSide` ->
the step), and the test planner takes the VECTOR form on purpose: the database judges the predicate once an element,
so `$db` is a row variable with no value at planning. The step is handed `[DB2]->map(db | equalAsWritten(toSQLString(..,
$db, ..), toSQLString(.., $db, ..)))`, the map not unrolled; nothing unrolls it on any road, so moving the step cannot
bind `$db`.
- **Before batch A the test passed for the wrong reason:** `toSqlString` read a database it could not read as H2, so
  both texts were H2's and equal -- for a list that says DB2.
- **The fix is in the vector form's rule, not in where the step sits:** a quantified assert whose lambda holds a call
  whose value the core does not compute (`StepAfterInlining.noValueOfTheCores`) is unrolled, not judged as a vector.
  Probed: `$db` is then bound, the step is handed `equalAsWritten(toSQLString(.., DB2, ..), ...)`, and the test fails
  BY NAME, "SQL dialect for database type 'DB2' is not implemented yet".
- **So the honest answer is a refusal by name, and the test joins DuckDB's fail roster** (it is on H2's already).
  legend-engine has a DB2 writer and passes it; lite has none and refuses the database by name (the compatibility
  program's A2). A moved answer, owed to the user with that reason; the build includes the vector rule's fix so the
  message is the DB2 refusal and not "not statically readable".
- **Built and measured** (commit `949b3d7`, `AssertVerdicts.answeredAtPlanning`; record `spike-b/FOLLOW-UP.md`, head
  `eb8e8b4`): against the baseline DuckDB stays 2,277 / 279 / 7 and H2 2,148 / 414 / 7; the rosters, the host judge's
  ledger and every test's statement census identical; ONE failure message moves a lane, this test's, to the DB2
  refusal. (The written list is `[DatabaseType.DB2]`, bound by a let, `testSqlFunctionsInMapping.pure:627`; the
  `[H2, Composite]` body the earlier audit named is another test, `testToSQLStringWithLength`.)

**For the real build** (its list): decide first whether the host judge's fold may see the step's answers (that decides
three roads or two); memoize a handle's rows by scope without reading planner state, or accept recomputing; delete
`NativeDispatch.stage` and `Routine`. Not run by the spike: PCT, the database lanes, Postgres.

**The independent audit of spike B** (a subagent given the brief and the code diff, not the spike's account; read
only, nothing built or run; `audit-spike-b.md` beside this page): **the approach stands, with conditions.** The rows as
returned data and the test runner's members folded into the step hold in substance. One call does not: variant (a)
has three ways into the point, one of them a call from the test runner (`BodyDriver#helperAssertRoot` calls the
planner's point directly); every way in is after inlining and after the inliner unrolls a map over a written list. The
first guard undercounts them (it follows one level of wrapper). Build **variant (a)**: it keeps the base's order, the
database computing `replace` over the edge's text constant; variant (b) has Java compute that compared value through
a carve-out ruled temporary ("until B3"), and widens where it fires, so it needs the user's word first. Before (a) is
built for real:
1. **The new typed node hides the handle.** `TypedPlanHandleRows.children()` is empty, so the step's own "no user call
   written in" check cannot see inside an answered handle, and invariant 7's escape check does not name the node (its
   one refusal is a single lowering lane). Its children are its handle, and the escape check refuses it.
2. **`setUpDataSQLs` is answered wherever it stands,** on the execution road too, where the base answered it on the
   assert road alone: the harness's seed text then runs (and can throw on a TIME or an unknown cell) for an answer that
   is thrown away; and it folds the CSV with no lets, where the base folded through the let prefix. Answer on the
   assert road alone, through the let prefix.
3. **Refusals lost with the deleted `check`.** A plan handle in a let that only an unread lambda reads, and a handle
   the resolver meets through its registrar, are no longer refused; and `PlanAllocations.registerHandleRows`' arm for
   a plan handle is now a silent return where the base answered or refused (invariant 4). That arm throws, with a test
   that both judges refuse the same body.
4. **A handle's rows are recomputed at each meeting** and the first result kept silently; a later one that differs is
   dropped, and one that throws fails a body the first served. Compare, and refuse a mismatch by name.
5. **Second implementations in the edge** (`EnginePlans` 770 -> 853 lines): its `routinesAnswered` is
   `NativeDispatch.stage` again (now dead in the core, yet still ruled as compiler work); `recordsArg` twice; the same
   skip written in four walks. And `TestKinds` reads the planner's prepared form by position.
6. **The helper's root reaches the step through a planner method,** not a call from the test runner.
7. **One way in needs the side's road to go through the statement road's preparation:** two inliner set-ups
   (`ProductStatements.inline`, `BodyPlanner.inlinedSide`) are the planner's own duplication, which G1 says should not
   exist. That is its own step.
8. **The guards it leaves red** (about 12 tests): most name what was deleted; one silently lost its subject
   (`thePlanHandlesScansLetTheRawSqlRefusalThrough`: the edge's catch that rethrows a raw-SQL refusal now has no
   guard). Growth that needs the user's word: the new literal-join site in `EnginePlans`, the test runner's new reach
   `Prepared.EffectfulMap#map()`, the new edge-only member, and the new typed node.

### Build B: built, as reported (branch `claude/build-b-one-step-f4703r`, final commit `8b28d15`, six commits unsquashed; record `build-b/RESULT.md`); audited: ready with fixes (`audit-build-b.md`)

**The numbers, as its session reported them (the first guard's, the old measure):** hooks 33 -> 31; call sites
297 -> 287. `AfterInlining` 6 -> 4: ONE call of the hook (`StepAfterInlining#afterInlining`), reached three ways, all
the planner's: `ProductStatements#prepared` (the statement road, a let holding a plan handle included),
`BodyPlanner#stagedSide` (the side road), `BodyPlanner#stagedRoot` (the helper root). `NativeDispatch.Routine`,
`testplan.UpstreamPlans`, `NoUpstreamPlans` and `compat.EnginePlanTexts` are gone. The planner's two inliners are not
merged, so variant (b), one way in, is not built.

**Measured, as reported:** corpus DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7, the rosters, the host judge's ledger
and the per-test statement origins identical to the baseline; ONE moved answer a lane, the false pass the spike
exposed (`testAdjustDateTranslationInMappingAndQuery`: "SQL dialect for database type 'DB2' is not implemented yet").
The five guard targets pass; the focused round 42 of 42; PCT channel A on DuckDB and H2 and channel B on H2, 12 of
12; channel B on DuckDB 13 of 14, the one red the base's own size pin (moved since, above).

**The audit's conditions, as reported:** the new typed node's children and the escape walk (a test); `setUpDataSQLs`
answered on the statement and side roads, the CSV folded through the let prefix; no lost refusal (a plan handle the
one point never met is refused with S427's sentence; a let holding a handle goes to the statement road); a handle's
rows COMPARED, two different answers refused by name; ONE staging walk, in the core
(`NativeDispatch.stage(TypedSpec, UnaryOperator)`), the edge's second implementation deleted; the helper root through
a planner method; the vector rule folded into existing lines.

**Pending the user's word, each marked so in its pin:** (1) the literal-join census, `edge/EnginePlans` 0 -> 1 (a
seed's CSV folded through the let prefix where the harness answers `setUpDataSQLs`); (2) the Java-eval ledger,
`edge/EnginePlans` 770 -> 806, growth by a move (the seed-SQL answer and a plan handle's rows, from code that is gone);
(3) the core contract, 1,366 -> 1,367 and 240 -> 241 (the lists not read: behind the path rule; from the diff, four
members in and four out).

**Left, by its session:** the two inliners; a `setUpDataSQLs` root under `from(...)` is not answered by the step (no
test has one); PCT on the other databases and the cloud lanes not run.

**Asked of the audit in particular** (the working session, from the diff's shape, before any reading of the report):
whether the core's staging walk taking a function is itself a hook by the goal's definition; what the four lines in
`Lowerer` and in `CollectionLanes` are for; whether any rule of the architecture tests was weakened by its rename.

### The independent audit of build B (a subagent given the goal, the spike's audit's conditions and the diff, never the build's report; read-only, nothing built or run; `audit-build-b.md`)

**Its verdict: ready with fixes.** The design holds and the nine conditions are met in the code (the new typed node's
children and the escape walk; `setUpDataSQLs` on the roads it had; no refusal lost in substance; a handle's rows
compared; one staging walk; the helper root through a planner method; the guard's subject restored; the javadoc
mostly true; the vector rule in code). It found nothing that now passes silently where it threw. What it found, the
first CHECKED in the code by the working session:

- **P1, a product answer moves.** A query on lite's own QUERY door whose let binds a plan handle that nothing reads
  is refused now; on the base it was answered (only the test door refused it, by a scan of the body). The cause is a
  new pass in the product's planner (`PlanMaker`, at each let that holds a plan handle: a whole
  `ProductStatements.prepare` of the let's value, its result thrown away). Two things in one: the ANSWER (a refusal
  where there was none: in the direction of S427's ruling, "I'm good with refusing those engine functions in the
  user/product path", and still a moved answer on the product's door, the user's to hear), and the WAY (a discarded
  prepare: at a compatibility door it computes the handle's rows or text once more, and an error there fails the body
  at once where the judges' let handling held it for the next assert). The register's S427 was reworded for it ("read
  or not") with no ruling.
- **P2.** The base's scan covered every node; a handle that stands only inside an `assertError`'s lambda is now
  refused only if that lambda is planned as a side. No test.
- **P3.** Handles are keyed by source position: a helper's `executionPlan` inlined twice with different arguments, or
  a quantified assert the vector rule now unrolls, fails with an internal "answered two ways" error. The base silently
  kept the first rows, which was wrong; loud is the right direction, but it is not yet a refusal by name.
- **P4, P5 (read, not observed).** A handle's arguments are no longer bound through the lets where a side road
  leaves a let-bound lambda unsubstituted; `TestKinds` reads DDL texts only while the prepared map's source is a
  written collection, and refuses otherwise where the base computed them from the statement as written.
- **The one-seam accounting.** The hook has ONE direct call, inside its place. Three planner methods outside the
  class call the place's entry: by the goal's definition (a call "directly or through a wrapper") that is three, not
  zero; the first guard follows one wrapper level and reports 4. The test runner reaches those roads (`BodyDriver`,
  `TestKinds`). `NativeDispatch.Routine` was RETYPED, not removed: the core's walk now takes a JDK function, a type
  the ledger does not count; in substance a generic walk and no seam hook (only the edge's own step passes edge
  behaviour into it), but the note must say "retyped", not "went". No new flag, no "what am I".
- **Guards.** Unmarked growth: the new permitted typed node (the spike's audit had listed it as the user's), and a
  renamed reach from the harness's door. One restored rule is looser than it was (any `instanceof` of the raw-SQL
  refusal passes, where "is rethrown" was meant). The contract's note says its list was not read and names a member
  that was the spike's, not the base's. `AGENTS.md`'s ruled one-seam wording was edited (a deleted class's name moved
  into a dated bracket).
- **Tests.** Four of the five new plan-handle tests fail without their fix; the product-refusal one passes on the
  base too. No unit test for the vector rule. The corpus rosters under `spec/` are untouched: they are stale on the
  base already (the roster diff tests are red there), to be regenerated at the landing with the moved answers.
- **Stale names:** five places still cite `StepAfterInlining.handed` or the old staging.

**Sent back to its session** (the working session's calls): P1 kept as a refusal on both doors but handed to the step
alone, with no discarded prepare and with a compatibility door's error held as before, S427's wording put back until
the user has heard the moved answer; tests for P2 and P4; P3 a refusal by name with a test; P5 shown harmless or
restored; a unit test of the vector rule; the loosened rule tightened; the notes made exact (retyped; three ways in;
the contract's list); the typed node marked pending the user's word; the stale names. Not integrated until that is in
and re-measured.

### Build B's audit fixes: done, as reported (two further commits, the fixes `e56f2fc` and the record `857c101`, `build-b/REPORT2.md`); NOT merged, held for the priced option below

**The numbers, as its session reported them:** the first guard's hooks 31 and call sites 287 (the base 33 / 297),
unchanged by the fixes. The corpus on both lanes as the baseline (rosters, the host judge's ledger, the per-test
statement origins identical) but for the one known answer (`testAdjustDateTranslationInMappingAndQuery`). All five
guard targets pass; the focused round 42 of 42. PCT not run (the fixes touch lite's door only in the let pass).

**The ways into the step, stated exactly:** one call of the hook; three roads from outside its class
(`ProductStatements#prepared`, `BodyPlanner#stagedSide`, `BodyPlanner#stagedRoot`); and a let's turn, through the
class's own `atALetsTurn`, from `PlanMaker` and from `ProductStatements#prepared`. The first guard follows one wrapper
level: it counts 4 and does not see the let's turn's two callers.

**The fixes.**
1. *The let pass (the audit's P1).* The discarded prepare is gone: a let binding a plan handle that no later statement
   reads hands its handles, their arguments bound through the lets, alone to the one point at the let's turn. **A
   correction to what the working session told the user:** the audit's P1, which the working session "checked", was
   right in substance and wrong in place. At `8b28d15` the pass sat on the program road only, so lite's READ QUERY
   door still answered such a query; the session's new query-door test failed until the whole-body road got the pass
   too. So the moved product answer exists from THIS commit, made by the working session's own instruction to keep
   the refusal on lite's doors: a query whose let binds a plan handle nothing reads is refused by S427's sentence.
   Still the user's to hear. One thing not done as asked: an error in an unread let's handle is not held for the next
   assert at a compatibility door (the planner's road has no held failure); a mapping error there refuses at planning
   as on the base. The register's S427 is back to the base's text.
2. *P2:* a handle only inside an `assertError`'s function is refused by name under every judge on lite's door; at the
   harness planned as the same handle anywhere. *P3:* one place met with other arguments is a refusal by name; the
   same call answered two ways stays an internal error. *P4* fixed (the edge binds a handle's arguments through the
   lets), but its test does NOT bite (another error comes first with or without the binding; its session checked).
   *P5,* stated: an effect whose DDL collection the preparation leaves as no written collection is refused where the
   base wrote the texts from the statement as written; none in the corpus.
3. A unit test of the vector rule that fails with the two conditions removed; the raw-SQL rule tightened as far as
   the bytecode reader allows (the rethrow itself cannot be checked); the notes made exact (the walk RETYPED; three
   roads named); stale names fixed.

**Pending the user's word, each marked:** the Java-eval ledger's `edge/EnginePlans` 770 -> 811; the literal-join
census's one new site; the core contract's count 9, 1,366 -> 1,367 (count 5's doors back to 240); the new sealed
variant `TypedPlanHandleRows`. The contract's lists not read.

**Held, 2026-12-04.** Build B is not merged onto the working branch and its rows and its moved answer are not yet put
to the user: the step census (below) shows the texts this machinery answers win nothing where they alone decide, and
spike E3 is pricing a corpus door that answers no plan or SQL text at all. If the user takes that trade most of build
B goes; if not, build B is merged as it stands after a second audit of its fix commit. Nothing is lost by the wait
but merge conflicts with build C's guard rows, which are the same either way.

## What the step after inlining is needed for: counted (the baseline session, measure only; `spike-baseline/step-after-inlining-census.md`, branch head `03b898a`; on build B's head `8b28d15`)

Asked 2026-12-04, after the user's ruling that the rows always decide an SQL-text assert: before anyone proposes
shrinking the planner's fifth place, who consumes each kind of answer it gives, and for what? A temporary print in
`edge.EnginePlans` and context markers in the test runner, in a worktree, reverted, never committed; the probed run's
lane results are build B's. The same on both lanes (the step runs at planning; no database enters it).

**Every answer: 500, in 281 of the corpus's 2,613 tests.** PCT: none (no PCT test function calls one of these).

| Kind | Answers | Tests |
|---|---|---|
| a plan handle (`executionPlan`) | 156 (and 11 with no rows) | 90 (and 11) |
| a plan text (`planToString` and its kin) | 147 | 112 |
| an SQL text (`toSQLString` and its kin) | 121 | 89 |
| a DDL text (`createTableStatement` and its kin) | 62 | 6 |
| seed SQL (`setUpDataSQLs`) | 3 | 3 |

The SQL text of a result the test EXECUTED (the 1,555 asserts of spike E's census) is not the step's: only the 121.

**Where the answers go, by test (DuckDB; passing / failing in the lane):**

| What the answer is for | Tests | Passing | Failing |
|---|---|---|---|
| a side the referee judges by rows (our text beside a row verdict) | 65 | 61 | 4 |
| a side the TEXT would decide: no replay at all | 119 | **0** | 119 |
| a side the TEXT would decide: the referee declined | 28 | **0** | 28 |
| an assert that looks INTO the text (`contains`, a size, two of our own texts) | 14 | 2 | 12 |
| the host judge's equality with a written golden (a plan handle's node properties among them) | 61 | 18 | 43 |
| something that RUNS (28 execute a plan handle for its rows; 3 run generated DDL) | 31 | 31 | 0 |
| a failure's sentence only; a print | 5 | 3 | 2 |

**The three numbers a lane.** A verdict depends on the CONTENT of our SQL or plan text in 198 tests, of which 20
pass (15 of those also hold a referee match, so rows may be what decides them; the firm five:
`testPersonToFirmUsingFromProject`, `testSQLCommentsInPlan`, `createDropTableStatement`,
`testDatabaseConnectionSQLPopulation` and its `Legacy` twin). The text is needed only for a sentence, a print or as
"ours" beside a row verdict in 50. The step must RUN something in 31, all passing.

**What the working session reads in it** (and checked in the code: no class of the server or of any product route
uses the edge's plan-text code; it is reached from the step and the SQL-text arm alone):
- Where legend-engine's text ALONE decides a test, lite's imitation of it wins nothing: 0 of 147 tests pass.
- The code that writes those texts is about 3,700 lines of the compatibility edge's product half, in `core/`
  (`EnginePlans` 1,103, `PlanText` 980, `EngineSeedText` 341, `PlanEnumForm` 295, `EngineAllocations` 177 and ten
  smaller classes), and it is why the planner has a step after inlining, a hook on it, a typed node for a plan
  handle's rows, and build B's and spike F's work.
- What it buys today, at most: 20 passing tests by the text's content (five firm), and 31 by running something, 28 of
  them one shape (`execute(executionPlan(...))`), which a door rewrite might serve without any plan text.
- So the working session's expectation ("the step is needed to run things, so the idea of removing it is dead") was
  half right: it cannot simply go, but the TEXTS, the bulk of it, earn a real spike: the corpus door answering no
  plan or SQL text at all (refused by name, as lite's own door refuses them under S427), a plan handle executed for
  its rows rewritten at the door, and the list of passing tests that flip, for the user to rule on with the price in
  hand. Asked of spike E's session as its next follow-up (E3), after E2, because it needs that spike's door and
  "the rows always decide".

## Spike F, one road to the step after inlining: PASS as reported; audited: the answer stands with conditions (`audit-spike-f.md`); a follow-up asked (session `session_0195rQEkXaZqmuJv7adp9uRZ`; branch `claude/spike-f-one-road-f4703r`, head `4064c41`, code `ca6626d`, from build B's head `8b28d15`; records `spike-f/MAP.md`, `spike-f/RESULT.md`; brief in `BRIEFS.md`)

### The interim report: the map (stage 1), as its session reported it, 2026-12-04; nothing built yet

**The roads today.** Three ways into `StepAfterInlining.afterInlining`: `ProductStatements.prepared` (11 callers of
`prepare`: `PlanMaker` 6, `TestKinds` 4, the test-data seed 1); `BodyPlanner.stagedSide` (through `sideBody`, from the
database judge three times and `BodyPlanner.bare`; through `BodyDriver.planHostSide`, from `JudgePlans` twice and the
database judge once); `BodyPlanner.stagedRoot` (from `BodyDriver.helperAssertRoot`, from `AssertVerdicts` three times).
Two set-ups, `ProductStatements.inline` and `BodyPlanner.inlinedSide`: both build the SAME inliner
(`UserCallInliner.ofTestBody`) and call `inlineBody`.

**The differences between the two set-ups, each by kind** ((a) accidental, the same thing written twice; (b) needed
by what a side is; (c) the order problem):
1. Where the frames come from: the statement's a splice hook over the program's recorder, the side's a bare function
   the test runner makes from the judges' frames; the same interface underneath. (a).
2. A frame read twice: the statement road inlines in two passes, the side's frames answer a planned frame at once.
   (a): one rule written in two frame worlds; data, if "inline again?" is a member of the frames.
3. to 6. The test-body stamp, the store-free stamp (no effect on a test body), the mark, whether a frame was
   answered: data already.
7. The lets handed to the environment: the statement road only those still read free, into a fresh environment; the
   side ALL of them, into the body's shared environment, accumulating across sides. (a): the statement road's rule was
   corrected once (an unread let bound in the resolver renames a lambda's parameter) and the side kept the old one.
   One rule may move an answer: to be measured.
8. The environment the step sees: the side lacks the side's own feature flags before resolution, and one refusal.
   Noted, outside the set-up.
9. THE ORDER PROBLEM, (c): the host judge folds the inlined form before the step. But the fold accepts only string
   and whole-number literals, collections, let variables, `+`, `joinStrings` and `replace`, so no call the step answers
   can stand in a side the fold accepts: the step is the identity there. So the fold can read the form from BEFORE the
   step, handed back as data beside the stepped form, the step applied once at one point; a `replace` over
   `toSQLString` stays the database's.
10. After the step, each road's own continuation.

**Its reading.** No difference of kind (b) that cannot be stated as data. The real cost is 1 and 2: the side must hand
the planner its frames as the interface they already are, a retype of the side's hook from a bare function across
about 14 test-runner files (about 130 mentions), with no behaviour in it. Stage 2 builds ONE planner method (the
set-up and the point) called by all three roads, answering the form written before the step and the body after it,
the lets by the statement road's rule.

### Spike F's report: PASS (as its session reported it, 2026-12-04; its independent audit running)

**The answer.** Yes. A side and a helper's root are prepared by the same preparation as a statement: ONE inliner
set-up (`BodyPlanner.inlined`), the only caller of `StepAfterInlining.afterInlining`. Both corpus lanes and PCT on
DuckDB identical to its base, no statement count moved. No difference between the two set-ups was of the kind a side
needs: the order problem is solved by handing back the form from BEFORE the step for the host judge's fold, and the
side takes the statement road's let rule with nothing moving.

**What it built** (12 files, +197 -177; no new hook type, flag or "what am I"):
`BodyPlanner.inlined(statements, mark, testBody, frameAnswered, frames, framesLets, specs, env)` answers the written
form, the body after the step, and the lets; it inlines, inlines once more where the frames ask
(`ResultEnvelopeSplice.Frames.inlineAgain`, a new default member answering no), applies the frame's answer, keeps the
lets still read, then hands the body to the step. `ProductStatements.inline` is deleted (the recorder's second
inlining done in place); `inlinedSide`, `stagedSide` and `stagedRoot` are deleted; `planHostSide` folds the written
form; the test runner's splice hook extends the frames' interface.

**Measured** (against its own run of its base and the shared baseline): corpus DuckDB 2,277 / 279 / 7 and H2 2,148 /
414 / 7 at three commits: the rosters, every failure message, the host judge's ledger and the statement-origin
census with no difference; round trips and SQL characters on DuckDB the same as the base. The paths taken (temporary
prints, reverted): 146,562 preparations (the statement road 129,831; the side road 16,841, of them 81 helper roots);
the second inlining fired 30 times; the step answered something on 174; 7,700 host sides were folded and on NONE of
them had the step answered anything; 157 sides the step answered were not folded, so the database computed their
value as on the base. PCT: `//pct:pct_duckdb` green; channel B on DuckDB 13 of 14, the red the base's size pin.

**The numbers.** The first guard: hooks 31 (unchanged), call sites 287 -> 285, `AfterInlining` 4 -> 2. Calls into the
step's place from outside it: 3 -> 1. The core contract's count 9 unchanged at 1,367 (four members out, four in);
doors 241 -> 240.

**Guards red, none re-pinned:** `BodyPlanner` 291 -> 329 lines in the Java-eval ledger, a move (the statement's
set-up came in from a file with no pin, which lost 51 net); the rest shrinks (`AssertVerdicts`, `BodyDriver`, the
comparison code's ledger 12,070 -> 12,066, the one-seam and contract rows).

**Limits it names.** Not merged: the environment each road passes in (a side's lacks its own feature flags and one
refusal: latent, the next step). Risks: the side's new let rule (the judges' frame chains read lets from the body's
environment; not run on PCT's H2 or Postgres, channel B on H2, the database lanes); the recorder's second inlining in
place. Tests to add: a `replace` over a plan text on the side road stays the database's; the second inlining; the
side's let rule. Of build B's audit: P4 goes (every road dissolves lets the same way before the point); P2 stays;
spike A3's seed problem is not fixed by this alone, but the body after the step is now the one place seeds could be
planned from.

**The working session's note.** This is the planner's own duplication removed (G1), and so worth building whether or
not the step after inlining survives the priced trade above: asked of its audit explicitly (how much of the diff
stands without the step).

### The independent audit of spike F (a subagent given the goal, the brief and the diff, never the spike's record; read-only; `audit-spike-f.md`)

**Its verdict: the answer stands, with conditions.** The two inliner set-ups really are merged, the step after
inlining has ONE caller (`BodyPlanner.inlined`; three on the base), and the product's road is step for step what it
was (the same inliner, the same let filter on the same list, the same step call; the recorder's second inlining in
place is equivalent). CHECKED by the working session in the code: the one caller, and finding 2 below.

1. **The fan-in moved up a level; it did not shrink.** `inlined` is called from `ProductStatements.prepared` and from
   `BodyPlanner.side`, and `side` from the same places that reached the step before (the helper's root, the host
   side, the bare side, the frame's). So the honest number is "calls into the step's place from outside it 3 -> 1;
   the places that reach the step unchanged". Two sub-steps inside the merged method are still taken by one road
   only (the frame's answer; the second inlining, by the frames' own member).
2. **The environment each road plans in is NOT merged, and that is a road-dependent answer already on the base.** A
   statement is resolved in a fresh environment carrying its own feature flags; a side is resolved with the flags of
   an EMPTY statement list (`BodyPlanner`, the resolver's call, the same line on the base). So a side's own
   `withFeatureFlags` (the substring-indexing and the null-unsafe-equals flags) is checked and never applied. Latent;
   to be settled the statement's way inside the one preparation, and measured: an answer may move.
3. **The side's new let rule has a blind spot.** A side now keeps only the lets it reads free, but writes them into
   the body's SHARED map, and three readers take a let BY NAME without the free-variable scan seeing them: a JSON
   source's URL template `${name}` (an unbound name is left as written, silently: against invariant 4; statements
   already behave so); a plan lambda's free parameter bound by name (fewer lets now means fewer wrong captures: a
   correction that could move a plan text); and a quantified unroll, where each element writes the same let name and
   an unread let no longer refreshes it (a by-name reader could see an earlier element's value).
4. **The order problem: the claim holds.** The fold accepts only string and whole-number literals, their
   collections, `+`, `joinStrings` and `replace` over foldable arguments; none of the calls the step answers is
   among them; a `replace` over a `toSQLString` is not folded and stays the database's. One real change: the step now
   runs before the fold on every host side (it does nothing on a literal-only side).
5. **`Frames.inlineAgain`** is implemented by the recorder, two core decorators that do not forward it and the test
   runner's splice hook: no edge or compatibility class, so not "who is asking". But a difference that was an absence
   on the base is now a do-nothing default behind a name: make it abstract, answered explicitly.
6. **The numbers:** calls of the hook outside its place 0 -> 0; into the place's entry 3 -> 1; the first guard's
   `AfterInlining` 4 -> 2 and total 287 -> 285; no new hook type, flag or "what am I"; function-typed parameters go
   DOWN (the bare functions and about ten adapters are gone). The spike added no test.
7. **If the step were later removed:** about four fifths of the diff still stands as the planner's own clean-up (one
   preparation for statements and sides, one let filter, the frames' interface in place of function plumbing); the
   rest (the record's two forms, the step before the fold) exists for the step.

**Its conditions for a build, in order:** the scope of a side's lets settled (its own copy of the map, or the reads
by name modelled) and an unbound `${name}` a refusal by name; a side's feature flags applied in the one preparation;
`inlineAgain` abstract and the recorder's reads frozen inside `inlined`; the tests (the let rule both ways, the URL
template on a side, a quantified unroll with no stale binding, a folded side with the refusing step, the product's
SQL pinned for a lite query and for a program that reads a frame twice); the guard pins moved as measured.

**For the user, when measured:** whether a side gets its own let scope, and the feature-flag fix: each can move a
plan text, an SQL text or an answer, and any that moves is theirs to hear.

**Sent to the spike's session as a follow-up (F2):** conditions 1 to 3 built and measured on both lanes and PCT on
DuckDB, every moved answer listed with its cause; the tests; whether any corpus test meets the three by-name readers.

### Spike F's follow-up, "F2" (as its session reported it, 2026-12-04; branch head `8aeb8e0`, main code `e1aca12`; `spike-f/RESULT.md`, "F2"): PARTIAL by its own count, and nothing in the corpus moved but one SQL text, which is a fix

**The numbers, the audit's way:** calls into the step's place from outside it 3 -> 1 (`BodyPlanner#inlined`, which has
two callers); the places that reach the step unchanged (11 call sites of `ProductStatements.prepare`, and the four
callers of `side`); the first guard: hooks 31, call sites 287 -> 285. The core contract MEASURED against its base's
own passing run: count 9 unchanged at 1,367 (four members out, four in); doors 241 -> 240; test-only units 439 -> 440.

**Counted, both lanes alike** (temporary prints, reverted): sides carrying their OWN feature flags: none; sides whose
let prefix carries flags: 9, all inside a plan lambda held by a let. A URL template's `${name}`: met twice on sides,
both bound; met four times on the STATEMENT road, all UNBOUND and sent as written, silently
(`testSourcingJsonResultToQueryWithParametersInUrl`). A plan lambda's parameter bound by name: never. The quantified
unroll writes no let, so nothing can go stale.

**Built:** a side's flags settled the statement's way inside the one preparation (moved nothing); the URL template's
names added to the free-variable scan, one pattern for the scan and the substitution; an unbound `${name}`, or one
bound to no String literal, REFUSED BY NAME; `inlineAgain` abstract and answered explicitly, the recorder's reads
frozen before the step.

**Measured:** both lanes: verdicts, rosters, failure messages, the host judge's ledger and the statement-origin
census identical. ONE SQL text moved: on H2 the SQL's characters fall by 6, `${firmName}` becoming `Apple`. The test
is the one that passed while leaving a name unbound: its author wrote `let firmName = 'Apple'` inside the query and
the base sent the literal text `${firmName}` as a firm's name; its verdict is the same either way; the new text is
the right one. No test fails by the new refusal. PCT on DuckDB green; channel B 13 of 14, the base's pin.

**The tests:** five of the audit's seven written or found, each shown to fail with its fix removed where it can; two
not written because nothing can reach the case today (a dissolved let binding a plan parameter; a stale unroll
binding).

**If the step were removed:** about 25 of the 490 changed main lines would go (5%, not the fifth the audit
estimated). Everything else stands on its own as the planner's clean-up.

**For the user, with build 2:** one moved SQL text (a fix, the verdict unchanged), and the new refusal of an unbound
`${name}` in a JSON source's URL.

## Spike A4, `PlanStyle` as connection data in the world being built (de-risks build 4): PARTIAL as reported (spike A's session; branch `claude/spike-a4-style-f4703r`, `f1d1ba8`, from the working branch; nothing of A1 ported)

Asked 2026-12-04 while build 1 ran: A2 had been proven only on top of A1 (the H2 setup SQL moved to the step), which
is not built; and the second plan generator is being deleted. What is `PlanStyle` then?

**As its session reported it:**
- *The two-form hook has ONE kind left,* the planner's edition, asked at one site for one CHECK (that a query was
  typed in the edition of the style it is planned in). The type-checker already holds the edition, set by the doors.
  Deleted with nothing left over: `twoForm`, `planner.Edition`, its three implementations, the check and its two
  callers.
- *The dialect is NOT chosen by connection data alone.* The product's per-database plug-in point refuses two
  plug-ins for one database; a harness dialect registered under a name the door writes would be a hook under another
  name. Built: `PlanStyle` as a record `(h2Settings, objectReferenceConnection, writers)`, where `writers` is one
  named interface, `(type, h2Settings) -> SqlDialect`: the product's `Databases::dialect`, the harness's
  `HarnessText::writer`. **It says so plainly: that interface IS a hook,** reached by about 17 planner calls through
  one instance method the first guard does not follow; acceptable only if the user rules the SQL writer a layer.
- *Measured:* corpus DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7, the rosters and every failure message identical to
  the baseline; PCT channel B on DuckDB at legend-pure's door, the five suites, pass. No verdict moved. The first
  guard: hooks 33 -> 32, call sites 294 -> 277. Main code 12 files, +94 -448.
- *The checklist of section 1a, answered for its own diff:* one new interface (it replaces a three-member interface
  with five implementers); no new boolean, enum or nullable; no new type check, "what am I" or do-nothing object;
  edition reads removed, none added; no rule loosened.

**Asked as a follow-up:** the VALUE form: no interface at all, the record carrying a dialect value for each database
type the door serves, a miss refused by name; the only difference by who is asking then being the harness's subclass
of the product's own dialect type, which `AGENTS.md` already names. And its session's own judgement whether that is
plainer and truer, or the same hook hidden from the guard as data.

**The follow-up's answer: the value form is NOT built, for a reason in the code.** A map from database type to a
dialect INSTANCE shares the instance across every statement of a run and every thread of the server, and the
product's dialects hold writing state on the instance (`AnsiSqlRenderer.inlineMode`, `Snowflake.fresh`, the
per-render counters of `ExplosionMarkers` and `MongoDbPipeline`); the code's own rule is "one dialect per use ... a
dialect keeps state while it writes, so none is shared statically". On one thread DuckDB and H2 would probably pass
by luck of ordering; the server's concurrent planning and Snowflake's fresh names would not. (Its other reason, the
dialect chosen per target, it withdrew: a map keyed by type covers the catalog's target.) Its judgement, which the
working session takes: the map is the plainer and truer form ONLY once a dialect is a value; until then it is a
latent defect and worse than the interface. So build 4 keeps `PlanStyle.Writers`, `(type, h2Settings) -> a NEW
dialect per use`, as the one named entry, with that reason stated.

**What differs by who is asking, in the end:** the harness's two subclasses of the product's own dialects
(`compat.HarnessText.DuckDb`, `compat.HarnessText.Postgres`), each overriding ONE arm, `raw(statement, writtenFor)`,
which translates text written for H2; `raw` is called from three places.

**A follow-up OUTSIDE this program, recorded so it is not lost:** make the product's dialects stateless (the writing
state of those four classes into the per-render `SqlWriter`); then `PlanStyle` carries dialect values and `Writers`
goes. A product change across every database's writer, with its own lanes.

**For the user, with build 4 and the guard (build 5):** the SQL dialect as a layer a product would have anyway, and
`Writers` as its one entry (a one-member interface in place of the three-member one with five implementers).

## Spike A, the H2 setup SQL at the step after inlining, then `PlanStyle` deleted: A1 holds for two of its three sources and not for the third; A2 stands with conditions (branch `claude/spike-a-setup-sql-f4703r`; A1 `b677cacd`, A2 `b915ee98`; audited; one follow-up running)

**A1, the question.** Can legend-engine's H2 setup SQL be translated by the harness at the step after inlining, so
that `SqlDialect.raw` and the harness's two SQL writers are deleted, with no corpus verdict or message moved?

**The answer, as its session reported it.** Yes. `SqlDialect.raw`, `AnsiSqlRenderer.raw` and `HarnessText`'s `DuckDb`
and `Postgres` are deleted; the core runs every raw statement as written. The harness's step
(`compat.H2SetupText`: the plan texts' step, then a walk) translates text written for H2 when the statement's database
is DuckDB or Postgres, in three places: an `executeInDb` text (folded as the effect planner folds it, translated a
statement at a time); a raw SQL relation's text (a third caller of `raw` the brief did not list:
`AnsiSqlRenderer`'s arm for `SqlSource.RawSql`); and an execution context's setup SQL, through ONE new core entry
(`ExecutionContext.withSqlSetups`). Installed for the corpus's harness alone.
- *Its weak point, named by itself:* the ledger's authored text is found through a table the harness keeps from the
  translated text back to the authored one -- static, mutable, keyed by text. Measured: 2 collisions on DuckDB, both
  differing in white space alone. The build needs a carrier that holds both texts.
- *Not covered* (the earlier audit's finding 5): the runtime handed to `execute(...)` is assembled AFTER the step
  (`ExecuteChainAssembly.chain`), so the step never sees its setup SQL. No corpus test reaches it.

**A2, the question.** With the harness needing no SQL writer of its own, can `database.PlanStyle` and
`planner.Edition` be deleted?

**The answer, as reported.** Yes. `planner.Edition` (with `LiteEdition`, `PureEdition`, `EngineEdition`,
`PlanEnv.edition`, `refuseAnothersEdition` and the style's `twoForm`) is deleted. `PlanStyle` is a final record of
connection data that nothing implements: H2's settings and the object reference's connection. The edge's three styles
are one value.

**The measurement, as reported.** Corpus on DuckDB, base / A1 / A2: 2,277 pass, 279 fail, 7 skipped each; the three
rosters and all 279 failure messages identical to the baseline. On H2: 2,148 / 414 / 7 on all three, identical. No
test moved. By the first guard's measure:

| | Hooks | Call sites | "What am I" |
|---|---|---|---|
| The base | 33 | 297 | 21 |
| A1 | 31 | 177 | 9 |
| A2 | 29 | 159 | 8 |

**What it leaves red.** Compatibility's own tests (not the criterion): 4 after A1 (a pin whose subject is deleted; two
tests that plan in the harness's style without the new step), 128 after A2 -- nearly all a test helper that read an
edition off the style and must now be handed it; 77 of them one parity test's class-level check; the door-parity
canary no longer compiles. Guards: 24 after A1 and 18 more after A2, most rows naming what was deleted; the core
contract count 1,366 -> 1,372 and its test-only doors 240 -> 242; two new edge-only members; a new literal-join site.
Real problems in the spike's own code: the reverse table (static mutable state), a log line, and a translation table
that names databases.

**For the real build** (its list): a typed carrier (the text sent and the text authored) on `executeInDb`'s text and
the setup SQL, in place of the reverse table; the session's database handed to the step as data; the `execute(...)`
ordering fixed; `PlanStyle` renamed for what it is and its H2 choice moved into `Databases`. Not run by the spike:
PCT, Postgres, the focused round.

**The working session's reading, before the audit.** A2's corpus result proves legend-engine's edition alone. Whether
legend-pure's door still types its code in legend-pure's edition, now that the three styles are one value and the
planner's check is gone, is the first thing the audit is asked, and PCT at legend-pure's door is the lane that shows it.

**The independent audit of spike A** (a subagent given the brief and the two diffs, not the spike's report; read only,
nothing built or run; `audit-spike-a.md` beside this page).

*A1: does not stand as built.* The `executeInDb` half and the raw read's half hold: text that cannot be folded is
refused by name as before, the "written for H2" check is kept, nothing is translated twice. That is what takes the SQL
writers out of the hooks (2 hook types, 120 call sites, 12 flags). But:
1. **Setup SQL carried by an execution context is no longer translated, and the step's branch for it reaches
   nothing.** A statement's seeds are planned from the RAW body statement (`TestKinds.seed` ->
   `LoadPlanner.statementSeeds(statement, ...)`), never from the statement the step returns, and `CsvSeed.planned` now
   sends a setup statement as written. Three paths: a `from()`'s inline setup SQL; a declared runtime's
   `testDataSetupSqls` (the target's acquisition load too); the runtime handed to `execute(...)`. On the base the
   harness's writers translated all three; now H2 text reaches DuckDB or Postgres silently. The corpus exercises none
   of them, so "identical" proves nothing here. (Checked against the spike's code by the working session.)
   `ExecutionContext.withSqlSetups` and the ledger's mapping for seeds are dead code as built.
2. **Compatibility's own tests that relied on the harness's writers go red** (`ExecuteInDbDuckDbEdgeTest`,
   `EdgeSpellingHookTest`), and `HookRulingTest.onlyTheHarnessesDoorInstallsThePlanTexts`' rule (two plan-text objects)
   is broken by a third.
3. **The ledger's authored text is global mutable state:** a static table keyed by the translated text, first writer
   wins. The translation is many-to-one (Postgres lowers bare names; a quoted and a bare name can meet), so one test's
   statement can be recorded with another's authored text, by test order. The pair belongs in the plan, as
   `EffectPlanner.Statement(executed, recorded)` already carries it.
4. **The step chooses the translation from planner state** (`PlanEnv.runtimeFqn`, `database`: the runtime's declared
   database), where the base chose by the session's writer; they differ for a model-only runtime and a system-routed
   program. The lane's database is handed to the step as data.
5. Growth that needs the user's word: the core contract count (compatibility newly reaches `withSqlSetups`,
   `PlanEnv.database()`, `ExecutionContext.declaredDatabase` and `reader()`); a new literal-join site.

*A2: stands with conditions.* No main path types code in a different edition than on the base, and nothing after the
type-checker reads an edition now. But:
1. **The safety net went with no guard in its place.** A door that skips its admit step is now planned silently in
   lite's edition; `PlanStyle` is a public record product code could build legend-engine's values of. Two rules to
   add: who may construct one (the type itself and the edge), and that every door admits before planning. The spike
   also turned guards into a `fail()` or an empty plant (`theHookRuleBitesAPlantedStyle`,
   `onlyTheEdgeImplementsTheHooksUpstreamSide`, `PlantedEditionReader`), and one core rule now matches a deleted class
   by name and always passes.
2. **Tests that now type the wrong edition or test nothing, without failing.** With the edge's three styles one
   object: `EngineTestsStyleTest` admits legend-engine's door as legend-pure's; `EngineSubstitutesTest` types lite's
   edition where it typed legend-engine's, so its `substring` battery no longer tests legend-engine's meaning;
   `HostOnlyCompatibilityTest`'s planted style equals the product's; `UpstreamTiesTest.withNoRow` compares a plan with
   itself. Each takes the door and admits through it.
3. **Loud breakage that only needs the edition handed in** (the helper `Lean.editionOf` and its eleven callers; the
   door-parity canary).
4. **What proves legend-pure's door unmoved** (the corpus runs legend-engine's edition alone): PCT's channels A and B
   on DuckDB, H2 and Postgres; compatibility's two test targets; the pure/v1 golden tests; the service tests; the
   corpus at legend-pure's door; the door-parity corpus test.

New and unseen by the first guard, for the user's ruling: `HarnessDoor.Edge.plans` is now a function chosen by door and
by harness, and `Harness` gains a column for it with the corpus's harness alone differing.

**Follow-up asked of spike A's session (A3):** reproduce finding 1 with one test a path on the base and on A1; then
have the seeds planned from the statement the step returns, and say which of the three paths that reaches and what
reaches the rest (the door's input, or a refusal by name); the ledger's pair as plan data, by design.

### Spike A's follow-up (A3): the audit is right about one path of three; that one is fixed; a gap older than the spike found (branch head `45917f6`, the code `63624de`)

**Reproduced** with a new test (`exec.SetupSqlPathsDuckDbEdgeTest`: H2 setup SQL with an unquoted keyword column sent
to DuckDB on the edge's road; Postgres not run):
- *A `from()`'s inline setup SQL* (the corpus's shape: a lambda bound by a let, run by `execute`): passes on the base,
  FAILS on A1 with DuckDB's parser error. The audit is right here. (The corpus stayed identical because none of its
  bodies of this shape holds text that needs translating.)
- *A `from()` naming another runtime's declared setup SQL:* refused by name on the base and on A1 alike. *The program's
  own runtime declaring H2 test data on a DuckDB session:* refused by name on both (the corpus moves every connection
  onto its lane's database, so that load is never H2 text there). Neither is a regression of A1.
- *The runtime handed to `execute(...)`:* its setup SQL never runs, **on the base too** ("Table with name T does not
  exist"). Not A1's: `ExecuteChainAssembly.chain` assembles that context at planning, after the seeds are planned, and
  the setup SQL is dropped SILENTLY. A gap older than this program, and against invariant 4. Whether it is refused by
  name or seeded is the user's.

**The fix for the live path, built small:** `TestKinds.seed` plans the seeds from the statement the step answers where
a `from()` in it carries setup SQL. The path passes; the other three behave as on the base. Its cost, named by its
session: a SIXTH way into the step, from the test runner, handed the statement before inlining. The one-point form
(designed, not built): the answered body exists only inside `ProductStatements.prepared`, after the step and before
the resolver; plan the seeds there, so the seeds and the statement's plan feed from one answer. That is the same
restructuring spike B's one way in needs, so A1's build follows it.

**The ledger's pair, designed:** carried as data on the precedent of a swapped call's record of what its code wrote
(`TypedNativeCall.written`): a string literal the step rewrites keeps what the code wrote; an execution context's setup
SQL and a seed's step carry the text sent and the text written; the effect planner's statement already holds the
pair; the static table goes. The lane's database is handed to the step when the harness builds it, with no read of
the planner's environment; H2 text in a statement routed to another target is refused by name.

**Measured** (A1 + A2 + A3): corpus DuckDB 2,277 / 279 / 7 and H2 2,148 / 414 / 7, the rosters and every failure
message identical to the baseline. Guards not re-run for A3.

**What follows for the order of builds.** A1's build needs the planner to hand a statement to the step at ONE point
whose answer feeds the seeds too, so it comes after spike B's build and after the step that merges the planner's
preparation roads; A2 follows A1.
