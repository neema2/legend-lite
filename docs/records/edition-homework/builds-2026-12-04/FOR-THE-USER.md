# The one-edition builds: everything waiting on the user, in one list (kept current; from 2026-12-04)

*One page, plain English. Each line: what is asked, what the working session recommends, what happens if the answer
is no. Nothing here lands on the step branch, the pull request or `main` before it is ruled. A line leaves when it is
ruled (the ruling goes to the build plan and `PROGRESS.md` in the user's words).*

## A. Answers that move (tests whose verdict or failure text changes)

| # | What moves | Why | Recommended |
|---|---|---|---|
| A1 | Ten corpus tests go from fail to pass (build 1). Seven of them compare zero rows against zero rows | Our text could not be made for them on the base; now only the rows decide, and the rows agree | Accept; they are listed with the rows compared, and an empty match is reported as its own outcome |
| A2 | About 96 failure messages a lane change, all in tests that fail before and after (build 1) | The failure now says what the rows did, not that a text differed | Accept |
| A3 | FIVE corpus tests go from pass to "not offered" (build 3), where the price ruled on was four: `testSQLCommentsInPlan`, `testDatabaseConnectionSQLPopulation` and its `Legacy` twin, `testPersonToFirmUsingFromProject`, and one more, `testToSqlGenerationMonth` | The four assert legend-engine's plan structure itself. The fifth passes on its rows, but its assert's failure MESSAGE prints our SQL text, and lite plans a whole test body before running it, messages included, so a message that cannot be planned refuses the assert | Ruled in substance ("Okay we can delete the second PlanGen"); the fifth and the register row's wording are asked. The alternative for the fifth (plan a message only when it is read) would change lite's rule for every assert, and is not recommended |
| A4 | One SQL text changes (build 2): `testSourcingJsonResultToQueryWithParametersInUrl` sends `Apple` where it sent the literal text `${firmName}` | A bug fix: the name was never substituted; the verdict is the same | Accept |
| A5 | A new refusal by name (build 2): a `${name}` in a JSON source's URL that nothing binds | It was sent as written, silently (against "no fallbacks") | Accept |
| A6 | On lite's own door, `execute(executionPlan(...), ...).values` is refused where it answers rows today (build 3, its own commit). Built as ONE row of lite's edition, beside the texts lite's edition already refuses where they are typed: lite's code has no `executionPlan`. legend-engine's code keeps running an executed plan as its query (the planner's existing rule, the same for every door) | Lite's door already refuses the bare forms (register S427, "I'm good with refusing those engine functions in the user/product path"); this one shape slipped through. A rewrite at the compatibility door was the first plan and cannot work: all 28 tests run the plan inside a private helper the door never sees | Refuse it in lite's edition. If NO: lite's door answers an executed plan in every shape, including the bare final `execute` it refuses today |
| A7 | `testAdjustDateTranslationInMappingAndQuery` fails on DuckDB (it passed before this program's batch A, for the wrong reason: a list that says DB2 was read as H2) | Honest failure: lite has no DB2 writer; after build 3 the sentence is the plan-text refusal | Accept as a recorded difference |
| A9 | A new known limit (build 1): an SQL-text assert in a test body routed to the system store is refused by name when the body is planned. SIX corpus tests a lane meet it (`datetime::testPlanForDateTime...` x5, `sqlstring::testToSQLStringWithAbs`), all failing before and after (the session first reported zero, then corrected itself) | Its rows read the user's tables while the body runs on the system database; judging it would need a second session inside one assert | Leave it refused by name |
| A8 | `testToSqlGenerationFirstDayOfWeek` (already an accepted difference) becomes "not offered" (build 3) | Its assert fails on its rows, and its failure message prints OUR SQL text, which is no longer written | Re-word its row as not offered |
| A10 | Two corpus tests that were SKIPPED ("no assertion reachable") now fail as "not offered" (build 3): `twoDBRenameColumns`, `testPersonToFirmUsingProject` | They read a plan's text; the refusal by name is now reached | Accept |
| A11 | (measured; now part of A3) `testToSqlGenerationMonth`: lite's one rule plans a message ahead, so it is the fifth "not offered" | | |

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
| B5 | Any single ledger row that goes up by a MOVE (code arriving from a file with no pin), each with its net | Stated per build in its report | Case by case |

## C. Wording of the rules

| # | What | Recommended |
|---|---|---|
| C1 | The goals of record's line on an SQL-text assert: "its rows are sides of its assert, read at the assert; the harness judges them in one call" (it says "appeal after the run" today, which is no longer true) | Accept the new sentence |
| C4 | The ruling of 2026-09-21 ("a byte-equal text is the verdict, no replay") is superseded by the user's words of 2026-12-04 ("I don't mind always running the sql for row match no matter if equal or not"); wherever it is still cited as in force, the citation is corrected | Confirm |
| C5 | THE GOAL'S TABLE BACK TO FOUR PLACES (build 3, its commit Z): the planner's step after inlining is DELETED whole. Its last use, a table's DDL text for three tests, is answered by one more rewrite at the compatibility door's input, and nothing after the door calls out any more | Accept: the fifth row leaves `AGENTS.md`'s table |
| C2 | The measure that proves the one-seam goal (build 5): a POINT in a flow has one way in and is counted to zero; a LAYER the product would have anyway (the SQL dialect, the result writer, an error's words, the type-checker's reader) is listed and reported, not counted to zero | Accept; the guard then replaces the old two numbers |
| C3 | `AGENTS.md`'s goal table and print-rule text brought in line with what was built | After C2 |

## D. Older gaps found on the way (not caused by this program)

| # | What | Recommended |
|---|---|---|
| D1 | Setup SQL on a runtime handed straight to `execute(...)` is dropped silently | Refuse by name (no fallbacks); its own small change after the landing |
| D2 | Batch A's two small moved texts (test-data line order; H2's `JSON_ARRAYAGG` null order) and the handoff's section 7 items | In the landing's one list |

## D2. Small deletions proposed on the way

| # | What | Recommended |
|---|---|---|
| D3 | The system store's plan tables: NOT deleted. Nothing writes their rows any more, but deleting them also removes seven platform declarations (legend-engine's plan node classes) and one function that a legend-engine project's own model can name, and turns a refusal by name into "unknown function" for nine failing tests. The saving would be 21 statements in the system store's one load | A follow-up outside this program, written up with the three ways it could be done |

## E. At the landing

The one list of every moved answer (A above, final counts from the final commit), then the go for the step branch,
the pull request's branch, and `main`: each only on the user's word.
