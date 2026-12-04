# The one-edition builds: everything waiting on the user, in one list (kept current; from 2026-12-04)

*One page, plain English. Each line: what is asked, what the working session recommends, what happens if the answer
is no. Nothing here lands on the step branch, the pull request or `main` before it is ruled. A line leaves when it is
ruled (the ruling goes to the build plan and `PROGRESS.md` in the user's words).*

## RULED SO FAR, piece 1's batch 1 (the user, 2026-12-04, in conversation)

| Row | The user's word |
|---|---|
| A1 (ten corpus tests newly pass; twelve on DuckDB) | "A - okay" |
| A3, A8, A10 (eight newly "not offered" with the plan generator deleted: five that passed, one accepted difference, two that were skipped) | "B - hmm, okay" |
| A2 (failure messages reworded: 109 on DuckDB, 108 on H2), and with it the rows deciding an SQL-text assert at the door, not fail-then-appeal | Asked "is there an elegant way to run the test as-is then appeal or no?"; told: not literally, and a harness-side text check from the plan's own statement was offered; "Okay fine then leave it as is" |
| A7 and `testQualifierFunctionConsistencyWithDataTypeProperty` (two DuckDB tests pass to fail) | "E - okay" |
| A9 (the system-store limit: six tests a lane, all failing before, refused by name) | "D fine" |
| A6 (lite's edition refuses an executed plan; legend-engine's code keeps running one): commit Y STAYS | "F fine" |
| D2, first half (the test-data routes' line order: the product's row order) | "G1 fine" |
| A12 (on H2 only, a `toString()` of an `Any`-typed value holding a list, mid-chain, refused by name) | "H fine I guess" |
| D2, second half (H2's null order in an ordered list aggregate): the fix stands, with NO register row | "Why do we need a registered row then if that's what pure and engine mean too" -- right: the register holds differences, and this is lite's H2 brought to the shared rule (read 2026-12-04 in the pinned source, legend-engine's `dbExtension.pure`, `NullOrderingSupport.processSortItem`: with no stated placement, NULLS FIRST on a descending key and NULLS LAST otherwise). Held by `H2OrderedListAggregateTest` |

BATCH 1 IS CLOSED.

## RULED SO FAR, piece 1's batch 2 (guard numbers that go up; the user, 2026-12-04, in conversation)

| Row | The user's word |
|---|---|
| B1 (the door's note on its node, a listed hook type with zero calls), B6 and B7 with the moved error catch and the lowered sanity floor of `OpenClassMembersTest` (the node's exemptions), and the four new plan-data fields of the door's record | Asked "Are 3 and 5 the right mechanisms or hacks? 5 def feels like a hack but I'm not sure", then "Sounds like we didn't build the referee correctly?"; told: the carrying is right, the referee's construction is not what would be built today, and it is one item of the list of record now; "Hmm okay" |
| B2 (the core's contract: 1,361 to 1,368 members, 240 to 253 test-only doors), the SQL-text door's size ceiling (766 to 864) and four new files, B3 (`PlanStyle.Writers`, temporary until build 8 deletes it), B9 (natives upstream lacks, ceiling 179 to 181), B10 (walled tests, ceiling 26 to 28), the door-edition test lists | Put as six rows each recommended "Accept", and B8 as a choice with "Widen it" recommended; the user: "Okay" |
| B8 (the comparison code's ledger): WIDENED, the orchestrator's reading of that "Okay" (the recommended option, and the stricter one): the SQL-text comparison files are counted too, at their size before build 1; the number reads 15,079 before and 13,831 after, and those files are shrink-only from now on. Said back to the user the same hour; "+42" instead is one line if they meant it | "Okay" |

BATCH 2 IS CLOSED.

**Batch 2 AS IT WAS PUT to the user, row for row (added 2026-12-04 at the pre-landing audit's finding that five guard
marks cite wording no record held). The orchestrator's table in conversation, to which the user said "Hmm okay" (rows 3
to 5, after their questions) and "Okay" (rows 1, 2, 6 to 10):**

| | What goes up | Why, as put | As recommended |
|---|---|---|---|
| 1 | The core's contract with the test runner: 1,361 to 1,368 members, and test-only entry points 240 to 253 | The new SQL-text door reads the typed tree through the core's helpers | Accept |
| 2 | The size ceiling of the SQL-text door: 766 to 864 lines, plus four new compatibility files registered | It replaced SQL-text code that fell from 3,009 to 1,719 lines | Accept |
| 3 | One new listed hook type: the note the door leaves on its node for the harness | Same pattern as the print rule's note; nothing in between reads it | Accept |
| 4 | Three exemptions for that node: its carried rows are not walked by scans, its optional parts, one error-shape row (and, said after, a sanity floor lowered from 100 to 10) | They are the program's own structure, not labels | Accept |
| 5 | Four new plan-data fields the referee reads | They are data; before, the plan carried the SQL made from them | Accept |
| 6 | "`PlanStyle`'s writer hook and its 12 guard rows" | "It lands as it is and is deleted in piece 3, per your ruling today" | Accept as temporary |
| 7 | The comparison-code ledger: 12,112 against 12,070 | Build 1's planning code landed in counted files | Widen it |
| 8 | Natives lite has that upstream lacks: ceiling 179 to 181 | Two natives added on 3 December with the list and date-time text ruling | Accept |
| 9 | Walled upstream tests: ceiling 26 to 28 | Two upstream tests ask `is` of a primitive | Accept |
| 10 | "Test lists for the doors' editions: 11 to 14 in one, two rows in another" | Tests added by build 4's audit | Accept |

*What the user was NOT shown one by one, and the orchestrator read as covered:* which twelve rows row 6 counts (the
`PlanStyle` record's own surface and constructor rows among them: `PlanStyleSurfaceTest`, `EditionReadsLedgerTest`); that
row 10's "two rows in another" are `SystemEditionReadsLedgerTest`'s two for `planJson`, which are reads in main code and
not tests; and `SqlTextVerdicts`' ceiling (294 to 312), told to the user afterwards in one sentence. The marks in the guard
files say this, as the orchestrator's reading.

## RULED, piece 1's batch 3 (wording; the user, 2026-12-04: "Okay", to the six rows as put, each with its proposal)

1. **The refusal of legend-engine's text functions (S427's sentence, B11).** Its end "..., and so does this door" becomes
   "...; lite refuses a call of one when it plans the query". (To be checked true at every place it is raised before it is
   written; a place where it is not comes back to the user.)
2. **A plan met as a value (B13).** The sentence becomes: "an execution plan is not a value lite computes: lite never
   reads, compares or navigates one; in legend-engine's and legend-pure's code it runs meta::pure::executionPlan::execute
   of a plan meta::pure::executionPlan::executionPlan builds, with no parameter values, as that plan's query" (put to the
   user with the two functions' short names).
3. **A plan executed with parameter values (B11's second half).** Kept as it is: "meta::pure::executionPlan::execute with
   parameter values is not run yet: lite plans the plan an execute runs as its query, and binds no parameter values into
   it".
4. **legend-engine's deprecated DDL text at the compatibility doors (B12, an answer, not wording).** Accepted: written by
   the door before planning; a call whose arguments come through a let, a variable or a helper function is refused by
   name where it was answered; no corpus verdict moved.
5. **`AGENTS.md` brought in line (C1, C4, C5, D6).** The goal's table back to four places (the planner's step after
   inlining is deleted); the line on an SQL-text assert ("its rows are sides of its assert, read at the assert; the harness
   judges them in one call"); the ruling of 2026-09-21 marked superseded by the user's words of 2026-12-04; the
   reference-checkout tenet's guard pointer corrected.
6. **The register rows for batch 1's accepted answers**, written in the register's form and read by the user in the pull
   request: the test-data routes' line order; the H2 refusal (A12); the system-store limit (A9); "not offered" for the
   eight tests (S467); S427 brought up to date with A6.

**THE PUSH TO PR #148'S BRANCH IS GIVEN (the user, 2026-12-04): "push the CI when ready, dont wait for me unless there
is something wrong".** It covers the push of piece 1 to `claude/jolly-dirac-z7trsb` once its round is green and its
independent audit is clean; the database lanes start on that same commit. It does NOT cover the merge to `main`, which
stays the user's own word, and anything wrong (a red check, a must-fix, a moved answer on no ruled row) stops the push
and goes to them.

ALL THREE BATCHES OF PIECE 1 ARE CLOSED. Not in piece 1: the generator's typed flavour (B14, +2 on the core's contract;
the user was told it stays out unless they say yes). What follows is the orchestrator's: the wording, the marks, the
rows, ONE re-pin, the full run; then the user's word to push to PR #148's branch.


**A follow-up the user named the same day, for another day:** "I think we need a follow up - to rethink if/how we want to
support all these pure functions on platform like toSqlString - like we built the whole platform to emulate pure, why
can't we actually run or implement those functions (that's for another day though)". Entered in the list of record
(`one-edition-COMPREHENSIVE-LIST-2026-12-04.md`, section 10).

## A. Answers that move (tests whose verdict or failure text changes)

| # | What moves | Why | Recommended |
|---|---|---|---|
| A1 | Ten corpus tests go from fail to pass (build 1). Seven of them compare zero rows against zero rows | Our text could not be made for them on the base; now only the rows decide, and the rows agree | Accept; they are listed with the rows compared, and an empty match is reported as its own outcome |
| A2 | About 96 failure messages a lane change, all in tests that fail before and after (build 1) | The failure now says what the rows did, not that a text differed | Accept |
| A3 | FIVE corpus tests go from pass to "not offered" (build 3), where the price ruled on was four: `testSQLCommentsInPlan`, `testDatabaseConnectionSQLPopulation` and its `Legacy` twin, `testPersonToFirmUsingFromProject`, and one more, `testToSqlGenerationMonth` | The four assert legend-engine's plan structure itself. The fifth passes on its rows, but its assert's failure MESSAGE prints our SQL text, and lite plans a whole test body before running it, messages included, so a message that cannot be planned refuses the assert | Ruled in substance ("Okay we can delete the second PlanGen"); the fifth and the register row's wording are asked. The alternative for the fifth (plan a message only when it is read) would change lite's rule for every assert, and is not recommended |
| A4 | One SQL text changes (build 2): `testSourcingJsonResultToQueryWithParametersInUrl` sends `Apple` where it sent the literal text `${firmName}` | A bug fix: the name was never substituted; the verdict is the same | Accept |
| A5 | A `${name}` inside a JSON connection's URL (build 2, its own separable commit). legend-engine writes the query's parameters and lets into it. Lite on the base sends it AS WRITTEN (measured: a row's name came back as `${who} Smith`), on two roads: a connection built in the query, and a runtime element's connection. Proposed: a String or Integer let is written in; anything else, and any template on a runtime element's connection, is refused by name | Silent wrong answers today (against "no fallbacks"); the difference from legend-engine that remains needs a register row | Accept, with the row as its session writes it from the sources. Three answers move on the base, all corrections or refusals of a wrong answer |
| A6 | On lite's own door, `execute(executionPlan(...), ...).values` is refused where it answers rows today (build 3, its own commit). Built as ONE row of lite's edition, beside the texts lite's edition already refuses where they are typed: lite's code has no `executionPlan`. legend-engine's code keeps running an executed plan as its query (the planner's existing rule, the same for every door) | Lite's door already refuses the bare forms (register S427, "I'm good with refusing those engine functions in the user/product path"); this one shape slipped through. A rewrite at the compatibility door was the first plan and cannot work: all 28 tests run the plan inside a private helper the door never sees | Refuse it in lite's edition. If NO: lite's door answers an executed plan in every shape, including the bare final `execute` it refuses today Note: this commit is on the working branch now and is NOT a plain revert if the answer is no: two door tests and one parser count pin it; a NO is one prepared, measured commit (`claude/build3-no-y-f4703r`, `19df9aef`: every touched test passes; the parser floor 3,411 to 3,405) |
| A7 | `testAdjustDateTranslationInMappingAndQuery` fails on DuckDB (it passed before this program's batch A, for the wrong reason: a list that says DB2 was read as H2) | Honest failure: lite has no DB2 writer; after build 3 the sentence is the plan-text refusal | Accept as a recorded difference |
| A9 | A new known limit (build 1): an SQL-text assert in a test body routed to the system store is refused by name when the body is planned. SIX corpus tests a lane meet it (`datetime::testPlanForDateTime...` x5, `sqlstring::testToSQLStringWithAbs`), all failing before and after (the session first reported zero, then corrected itself) | Its rows read the user's tables while the body runs on the system database; judging it would need a second session inside one assert | Leave it refused by name |
| A8 | `testToSqlGenerationFirstDayOfWeek` (already an accepted difference) becomes "not offered" (build 3) | Its assert fails on its rows, and its failure message prints OUR SQL text, which is no longer written | Re-word its row as not offered |
| A10 | Two corpus tests that were SKIPPED ("no assertion reachable") now fail as "not offered" (build 3): `twoDBRenameColumns`, `testPersonToFirmUsingProject` | They read a plan's text; the refusal by name is now reached | Accept |
| A11 | (measured; now part of A3) `testToSqlGenerationMonth`: lite's one rule plans a message ahead, so it is the fifth "not offered" | | |
| A12 | ON H2 ONLY, one expression is refused where it was answered before 2026-12-03: a `toString()` of an `Any`-typed value that holds a list, in the middle of a chain (the PCT case `[^Pair(first='a',second='b'), ^Pair(first='a',second=1)]->map(p|$p.toString())->joinStrings(',')`). Brought by C10/C11 (`0784e1c79`, "a list prints [a, b] in every edition", register S466), found by the full run of 2026-12-04 | legend-pure's bracketed list needs a list joined to text; lite's H2 dialect does not write that operation yet (H2 itself can). The same commit grew that expression's SQL on every other database (DuckDB +47 characters, ClickHouse +1,464) and its two size pins were never refreshed | Accept and record it with the known H2 list gaps (`docs/records/database-recheck-2026-11-26/START_HERE.md`, D7); refresh the two pins in the landing's one re-pin |

## B. Rules and guard rows that grow (a pin moves up only on the user's word)

| # | What | Why | Recommended |
|---|---|---|---|
| B1 | A new listed hook type of the door's input: the record the door leaves on its node (`TypedJudgedAtEdge.Judgment`), which nothing between the door and the harness reads | The same pattern as the print rule's note (`TypedPrinted`) | Accept |
| B2 | The core's contract with the test runner grows (build 1: about +11 members, +10 test-only doors; the exact count after its fixes) | The door plans nothing itself, so it reads typed-tree helpers | Accept the count the fixed build reports; it is asked to be smaller |
| B3 | `PlanStyle.Writers` (build 4): the one named way the harness's SQL dialect reaches the planner. The planner asks for a database's SQL writer at SEVEN places (through one method), whoever is asking; on the base the same seventeen calls went to a three-member interface with five implementers | It cannot be plain data while a dialect object holds writing state (a follow-up outside this program) | Accept, with the SQL dialect ruled a layer (C2). Optional: rename `PlanStyle` for what it now is, one mechanical commit after the merges |
| B4 | Guard rows of the deleted plan-text classes leave (build 3) | Their subjects are gone | Accept |
| B6 | One named exemption in a typed-tree test (build 1): the new node's carried rows are not its children | Carried, never walked: a scan of the statement sees what the assert compares, as it saw the assert the door replaced | Accept |
| B7 | The new node's optional parts (build 1): a message (as any assert may have one), an execution context its sides are planned under (as a `from` gives one), and its carried rows (empty or not). The door writes them; the test planner reads them the same way for every assert of that shape | They are the program's own structure, not labels. Said by name because the checklist counts any door-written value code branches on | Accept |
| B8 | THE COMPARISON CODE'S LEDGER reads 12,112 against its pin of 12,070 (+42), and its test is left RED until ruled (build 1): the files it counts grew by 42 lines (the new node's planning and reads landed in counted files), while the SQL-text assert's own files, which compare rows too and were never in the ledger, fell by 1,290 lines (3,009 to 1,719) | The ledger's rule: its pin goes up on the user's quoted word alone | Count those SQL-text files in the ledger from now on, at their size before this program's build 1, so the one number covers all comparison code: it then reads 15,079 before and 13,831 after, down 1,248, and those files become shrink-only too. Or simply accept +42 |
| B9 | A CEILING red since before the builds (attributed 2026-12-04): the count of natives lite has that upstream does not reads 181 against its ceiling of 179. The two are `meta::legend::lite::dateTimeTextAsPure` and `formatAsPure`, added on 2026-12-03 with the list and date-time text change the user ruled ("Okay let's do it"). Every past rise of this ceiling carries the user's word | Raise it to 181 with that note |
| B10 | Two more named walls (landing prep): upstream's own tests `is::testIsPrimitive` and `is::testIsEnum` ask `is` of primitives, which lite refuses by the user's ruling of 2026-12-03 (register S463). They have failed unwalled since that change; the census's rule is zero unwalled. The walled ceiling goes 26 -> 28 | Accept: they are the ruling's own consequence |
| B11 | Wording of refusals, proposed and not applied (build 3): the one refusal sentence for legend-engine's plan and SQL text functions ends "and so does this door", which is no longer true of every door it is raised at (proposed: "...; lite refuses a call of one when it plans the query"); and a plan executed WITH parameter values gets a sentence of its own (lite does not run one yet; legend-engine does), where it briefly got the ruled refusal's | Accept both |
| B13 | A NEW refusal sentence (build 3's follow-ups, merged 2026-12-04): a plan met as a value (read, compared, navigated; or a plan executed some other way than `execute(executionPlan(...))` with no parameter values) is refused with "an execution plan is not a value lite computes: the one use of a plan lite plans is meta::pure::executionPlan::execute of a plan meta::pure::executionPlan::executionPlan builds, with no parameter values, run as that plan's query". On both corpus lanes the same 29 tests' failure messages move to it from S427's sentence; no verdict moves. It is chosen by WHAT is refused, never by the door | S427's sentence ("legend-engine refuses ... and so does this door") was untrue at a compatibility door, where `executionPlan` types and legend-engine's own tests run it. One wrinkle the second audit found: `planTestDataGeneration`'s plan reaches this sentence on lite's own doors too, where, with A6's refusal in, "the one use of a plan lite plans" is not true of lite's edition | Accept the sentence for the compatibility doors; for lite's doors its last clause is re-worded once A6 is ruled |
| B14 | The core's contract with the test runner +2 (1,368 to 1,370), NOT merged (`claude/build3-flavour-f4703r`, `1d599f3e`): the test-data generator's flavour as a typed variant, where it is a text label compared with a literal in the core's planner and twice in the type-checker today | What it buys: a misspelt flavour is a compile error, not a silent "no", and the last text label compared in the planner goes. What it costs: two more members the test runner reads from the core. No zero-growth form was found without a contortion | The user's: yes takes the branch; no leaves the text label, named in the list of record |
| B12 | A narrowed answer at the compatibility doors (build 3): legend-engine's deprecated DDL text is now written by the door before planning, so a call whose arguments come through a let, a variable or a helper function, answered before, is refused by name. No corpus verdict moved | Accept |
| B5 | Any single ledger row that goes up by a MOVE (code arriving from a file with no pin), each with its net | Stated per build in its report | Case by case |

## C. Wording of the rules

| # | What | Recommended |
|---|---|---|
| C1 | The goals of record's line on an SQL-text assert: "its rows are sides of its assert, read at the assert; the harness judges them in one call" (it says "appeal after the run" today, which is no longer true) | Accept the new sentence |
| C4 | The ruling of 2026-09-21 ("a byte-equal text is the verdict, no replay") is superseded by the user's words of 2026-12-04 ("I don't mind always running the sql for row match no matter if equal or not"); wherever it is still cited as in force, the citation is corrected | Confirm |
| C5 | THE GOAL'S TABLE BACK TO FOUR PLACES (build 3, its commit Z): the planner's step after inlining is DELETED whole. Its last use, a table's DDL text for three tests, is answered by one more rewrite at the compatibility door's input, and nothing after the door calls out any more | Accept: the fifth row leaves `AGENTS.md`'s table |
| C2 | THE MEASURE THAT PROVES THE GOAL (build 5, the new guard; its numbers follow a call through one wrapper, static or instance). Calls from outside a hook's place: 271 before the builds, 197 with builds 1 and 4, 193 with build 3. The proposal the user says yes or no to (the guard's "finish table": every hook type gets a place, or is a LAYER, or goes): with it, 10 calls are left to fix (3 go with build 3's fixes; the rest are a small last build), and 204 calls are REPORTED, not counted, because they pass through four parts of the product that would exist with no compatibility at all: the SQL writer (141: every statement is written by a dialect; the one compatibility tie is the harness's two subclasses that translate H2 setup text), the type-checker reading the edition rows (41), the result writer (15), the test plan's codec (6), an error's words (1) | Accept the point-and-layer definition; the guard then replaces the old two numbers. The honest alternative for the largest layer: translate H2 setup SQL at the door (as the DDL text now is), delete the harness's two SQL writers and the `Writers` entry, and the SQL writer stops being a hook at all: a follow-up build, half-proven by spike A1 |
| C6 | THE FLAG ROWS, each the user's (a boolean or an enumeration the edge SETS and product code branches on: the plan's own definition). SEVEN: legend-engine's grammar level handed to the parser (two rows; the one-edition program's F02); the composer's layout, pretty by default at legend-engine's route (two rows); the harness's session policy handed to a test audience; a route's constant the test-data planner words a refusal by; and the `nonExecutable` post-processor the SQL-text door sets for the one function legend-engine defines by it (one test). The working session had re-kinded some of these as plain data on a looser test ("the product can pass the value too"); the guard's audit called that out, rightly: a row leaves the flag list on the user's word only | Rule each: accepted at its door (and why), or to go. The session policy and the route's constant can go in the last build |
| C7 | WHICH NUMBER IS THE HEADLINE (the guard's audit: under the proposed places and layers, 183 of 193 calls leave the count by a LABEL, with no code changing). Three numbers will be shown side by side: raw (no places); method-level (for a product class the edge subclasses, only the methods it overrides count: the harness overrides ONE method of two dialects, so the SQL writer reads a handful, not 141); and under the proposal | The method-level number as the headline, places and layers as a separate, ruled list |
| C3 | `AGENTS.md`'s goal table and print-rule text brought in line with what was built | After C2 |

## D. Older gaps found on the way (not caused by this program)

| # | What | Recommended |
|---|---|---|
| D1 | Setup SQL on a runtime handed straight to `execute(...)` is dropped silently | Refuse by name (no fallbacks); its own small change after the landing |
| D2 | Batch A's two small moved texts (test-data line order; H2's `JSON_ARRAYAGG` null order) and the handoff's section 7 items | In the landing's one list |

| D4 | A KNOWN REMAINDER: the referee's ledger is still planned for the harness (four calls from the test planner and one "do you record?" flag). The referee keeps a mirror of each test's data on a reference H2, written in H2's dialect from the typed seed, so it must exist before the run; the run cannot hand it over | Leave it, counted and named. The three ways it could change (typed seed steps in every test's plan; the copy planned as a fact of every seed; the referee replaying on the run's own database) each cost more than they save |

| D5 | COMPATIBILITY'S VOCABULARY LIVES IN THE CORE'S LIBRARY (the user's catch, 2026-12-04: "we've missed some architecture or design piece if we have tables and concepts in our system metadata database that define compatibility concepts"). Counted, read-only (`../library-census-2026-12-04/CENSUS.md`): the core's built-in library is ONE set for every edition (687 declarations, 240 of them from legend-engine); of its 551 types a first pass reads 156 upstream-only and 36 unsure; 8 to 12 of the system store's 33 tables; about 41 native names. The library's generator pulls in any class the core's Java names, the edge's included, so compatibility code puts declarations into the core by construction. An edition today decides what a function MEANS, never which declarations EXIST. No guard reads the library file or the table definitions | Its own program after the landing: "an edition has a library", supplied by the edge for legend-engine's and legend-pure's code. It would touch about 107 places in 33 core files, much of it the core refusing these names today. Sized, not designed |
| D6 | A stale sentence in `AGENTS.md`: the reference-checkout tenet says its mechanical guard is `Runner.registerLibrarySource` refusing platform elements. The guard test (`LibraryPlatformNamespaceGuardTest`) EXISTS, in the corpus's tests; only the method it cites moved (`MinimalCorpus.refusePlatformNamespace`), and it guards the corpus harness's loading, not a product road. (The working session first wrote that neither existed: wrong, corrected by the sweep of 2026-12-04) | Correct the sentence, on the user's word |
| D7 | One more hook that could not go whole (build 3, tried and dropped): legend-engine's seed SQL text where a test ASSERTS on it. A rewrite at the door cannot write it: the text is made from the test-data generator's output, which exists only after the test planner's generator step; forcing it moved five unit tests and 35 corpus bodies a lane | Left, named: one hook, reached in one place |

## D2. Small deletions proposed on the way

| # | What | Recommended |
|---|---|---|
| D3 | The system store's plan tables: NOT deleted. Nothing writes their rows any more, but deleting them also removes seven platform declarations (legend-engine's plan node classes) and one function that a legend-engine project's own model can name, and turns a refusal by name into "unknown function" for nine failing tests. The saving would be 21 statements in the system store's one load | A follow-up outside this program, written up with the three ways it could be done |

## E. At the landing

The one list of every moved answer (A above, final counts from the final commit), then the go for the step branch,
the pull request's branch, and `main`: each only on the user's word.
