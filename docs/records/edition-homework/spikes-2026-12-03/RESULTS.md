# The one-seam spikes: results (2026-12-03 on)

*Filed as each spike reports. The briefs are `BRIEFS.md` beside this page; the list and its order are the plan of
record's section 0a, "As amended". Each entry: the question, the answer, the evidence, and what it changes.*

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
