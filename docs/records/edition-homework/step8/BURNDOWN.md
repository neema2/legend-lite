# Step 8: the burn-down list

*One list of everything left before step 8 lands (the user, 2026-11-29: "Do we have all of these follow ups written
down on a list somewhere to burn down all of them?"). Until that day they were spread over the design record, the
spike's record, the re-specified plan, commit messages and a session's own task list. This file is the list: an item
leaves it only by being done (struck, with its commit) or by the user's word that it is not wanted. A new follow-up is
added HERE in the commit that finds it. The rule the work serves is AGENTS.md's "the print rule".*

*State when written: `claude/edition-step8` at `6c725a54` (the print rule built for a test body's sides, the
independent audit's fixes, `split` and `assert(print == x)`), step 7 merged in at `ec4e388b`.*

Legend: **[ ]** open, **[~]** in progress, **[x]** done (commit), **[?]** a question for the user before it can be done.

## A. Finish the print rule

| # | State | Item | Done when |
|---|---|---|---|
| A1 | [x] | A red guard on `6c725a54`: `CodeShapeGuardrailTest.mutableInstanceStateIsExplicit` read the interface constant `PrintTail.STRINGS` as a mutable field (the guard reads the source's words, and an interface's constant is written without them) | done 2026-11-29: written `static final`; `//core:guardrails` green |
| A2 | [x] | The re-recording on `6c725a54` (all five recordings) | read 2026-11-29: all five ran, no file moved (`split` and the assert rewrite in place) |
| A3 | [~] | `+` with literal Strings after a print (the print rule's item 4): `PrintTail.Joined`, the set's ninth member, the literals before the text and after it as written; a `+` with another computed text is no member | written 2026-11-29 with its tests (`PrintTailTest`, `UpstreamPrintsTest`); the set's pin and the ledger's note name it; to be built and re-recorded |
| A4 | [ ] | Delete the product's old rendered-text path: `AssertVerdicts.renderForm` and `renderedPlan`, `HostJudge.planRendered`, `HostJudgment.Rendered` with its codec arms and its three entries in `PlanTypesAreDataTest`'s facts, `HostJudgments.renderedOf` | measured on lite's own door first (core's tests, PCT's lite lanes): no verdict moves, or the user rules on the ones that do. `AssertVerdicts` is counted by `OneEqualityLedgerTest`: agree with the step 6B session who lowers that pin |
| A5 | [~] | `assert(print == x)` where the assert carries a message, or where the comparison is reached through a `let` | written 2026-11-29: the message is the `assertEquals`'s as written (the two take the same forms); through a let where no name the comparison reads is bound again before the assert, else left as written; to be built and re-recorded |
| A6 | [~] | An unordered printed table under an `assertEquals` that carries a message was still compared as lite's text in the database's order (the audit's finding 8). The user, 2026-11-29: "A6 okay" (to: cover it, the message kept on the rewritten assert). Under `assertNotEquals` the corpus holds none by its text (measured 2026-11-29); the probe's count through lets is in the measurement record | written 2026-11-29 (`UpstreamPrints.withSides`); to be built and re-recorded |
| A7 | [~] | A joined golden (`toCSV()->replace('\n', ',')`) whose cell holds the separator cannot be cut back into the table's rows by the column count: the assert is left as written (a failure where the orders differ, never a pass that should not be) | recorded with a test 2026-11-29 (`UpstreamPrintsTest.anUnorderedTableIsItsLines`); the cut is not made exact: nothing in a joined text says where a cell ends |
| A8 | [~] | The second review's fix to `PrintedRelations.mayBeASpelledDate` (a call of a user's function or a property that is no primitive may be a spelled date), drafted on `claude/step-8-edit` | carried over 2026-11-29 with its test (`PrintedRelationsTest`); the review's other two fixes were to the read before the body, which is deleted; to be built |
| A9 | [~] | The new members on the ruled hook `testexec/EdgeHearing`. The user, 2026-11-29, asked what the hook is and whether it is a code smell, then: "A9 okay makes sensen at least make it all strongly typed both ways in and out, yeah?" So: the plan states what each printed side answers (`SideShape.Print.Answers`: a text, its lines, an Integer, a Boolean, from the door's marker function), and the hook has one member per answer (`printedText`, `printedLines`, `printedInteger`, `printedBoolean`), each taking the side's typed columns and rows and handing back a Java type; no `Object`, nothing told apart by class. (A closed Java type on one member was tried first: two hook guards refuse it, a ruled hook declares no nested type and a product member only the edge calls needs a ruled pin) | written 2026-11-29; the user's word is quoted in `HookRulingTest`'s entry with the product's four refusals; to be built |
| A10 | [ ] | The guards that make the print rule mechanical: (a) nothing is run in order to print: the edge's test-body door reaches nothing that plans or runs a query, and a test body sends no more statements at a compatibility door than at lite's own; (b) one printer per format | the guards exist and fail when broken; AGENTS.md's `[CONVENTION until step 8's guards]` is changed to `[ENFORCED]` |
| A12 | [~] | A row's text over a table the program SORTS, under an assert that reads the rows' order: the list's statement ordered a sort's ties by each row's place, the side's own table statement by the sort's keys alone, and the database orders the ties (measured 2026-11-29 on DuckDB: `tdsConcatenate::testConcatenateWithJoin`). Until 2026-11-30 such a side was left as written. The user, 2026-11-30: "What do you think we should do for sort row order ties? Is it crazy for all sorts to first try to match sorted and then if not try multi-set compare with a known list of tests that we know are not uniquely sorted? And remove all this rowid stuff from everywhere?" Answered: one rule instead of a try and a list -- in the order of the sort's keys, the rows a sort ties in any order (what a sort defines: Pure's sort is stable, and rows a database returns have no order before it). Built as a print, no new comparison: the door hands the side the sort's key columns and the written golden (`PrintedSides.Ties`), and the print writes each run of tied rows in the order the golden writes them where the golden holds exactly that run there; the judge's equality is unchanged. Left as written, and counted: a cut after the sort (which tied rows are kept is the database's choice too), a key that is no column of the side, a golden that is no written text or list | written 2026-11-30 (`claude/step8-a12`) with its tests (`PrintedSidesTest`, `UpstreamPrintsTest.aSortsTiesInTheGoldensOrder`); to be built, re-recorded and counted; register S131 amended for the user's word. The test checker's row ordinal (`lowering/SideOrdinal`) goes with part B2 of the remaining-work plan, not here; a list's positions are a list's meaning and stay |
| A11 | [ ] | A second independent audit: of the audit-fix commit, `split`, the assert rewrite and whatever A3 to A8 add | its findings fixed or listed here |

## B. What legend-engine sends to the database (meaning, rows of the door's table)

| # | State | Item | Done when |
|---|---|---|---|
| B1 | [ ] | **A DateTime's text inside a store query: the database's plain cast on every database legend-engine has** (the user, 2026-11-29: "why can't we just do a cheap format on each database that matches what engine does?"; decision D10). Today Snowflake, BigQuery and ClickHouse write lite's own text for that cast | each dialect tells "the database's own cast to text" from lite's text; each lane runs it; the probe record's table shows legend-engine's text on all six |
| B2 | [ ] | What B1 leaves different, to record: a LITERAL on ClickHouse (legend-engine's is a millisecond type; lite's keeps six or nine digits); Snowflake's text follows a session setting; Trino's literal was read, not run; a stored column was never run on any lane | register rows, each with upstream's answer READ or RUN |
| B3 | [ ] | Snowflake's own date-time text drops digits seven to nine (`FF6`): the one-token fix is on `claude/snowflake-datetime-text-nine-digits` (`06d6e6c6`), proved by hand-run statements only: no PCT test on Snowflake sends that line (the lane searched every statement of both channels) | folded in with B1 with a test that reaches the line; the other quoted `FF6` forms the lane saw (the epoch and format paths) checked for the same cut |
| B4 | [ ] | **The `TDSNull` word as a row of the doors' table**, replacing the edge's last SQL print pass (`edge/PurePrintForms`, about 100 lines, and the `spellingPasses` hook). A draft is on `claude/step-8-edit` (`bd9d9132`); its audit (`clean-sheet-2026-11-28/audit-tdsnull-row-and-trim.md`) found: the `"TDSNull"` literal must live at the edge (three guards), the `SqlFn` census entries, the nullability facts | built with the audit's findings fixed; `PurePrintForms` deleted; no recorded answer moves |
| B5 | [~] | `rows->map(r \| $r.values->makeString(','))` (330 lines of the corpus by its text) as a print Java does, like `toCSV`. The user, 2026-11-29: "B5 measure it, seems better in java what do you think". Its goldens hold Floats (`33.49999999999999`, `0.0`) and `TDSNull`: each cell is a value's own spelling, which is the edge's by the text rule (D1) | measured (the measurement record), built, re-recorded; then what of the `TDSNull` word still has to be SQL is counted (B4) |
| B6 | [ ] | **`trim`, one function per meaning through the doors** (the user, 2026-11-29: "can we use our rewrite door mechanism to match pure and engine and lite all faithfully at the doors"): Pure's on lite's and legend-pure's doors (every white-space character up to a space); spaces only for the Postgres and IQ SQL front-ends; the database's own inside a store query at legend-engine's door, a row | built; the size pins of the families that call `trim` rise only by what it needs, each rise named (the user's earlier word); the control characters left out of the set, and `ltrim`/`rtrim` (another set in legend-pure), recorded; Cypher's `trim` follows Pure's, noted; Trino written as `TRIM(BOTH ... FROM ...)` |
| B7 | [ ] | The Float rows at legend-engine's door (`FLOAT_TEXT_BY_CAST`, `..._OF_A_DOUBLE`) were measured on DuckDB and H2 only | run on the lanes with B1 |

## C. Records and the register

| # | State | Item | Done when |
|---|---|---|---|
| C1 | [~] | Register rows S437 (a Float's text) and S438 (a DateTime's text) described the read before the body | amended 2026-11-29: what "the end" is at a test body (an assert's own side, through a `let`, under an `assert` of `==`; the closed list with `split` and `+`; each cell of a row's text), what "the middle" is, and the year-below-1000 note; lands with the batch they describe |
| C2 | [~] | Recorded differences that came with the print rule: the `format` lift is dropped (this reverses decision D7 for `%s` and `%r`; the user, 2026-11-29: "drop the format lift and record it"); the door no longer replaces a print that is no assert's side | written into S436 and item 30 of `DIFFERENCES_FROM_LEGEND_ENGINE.md` 2026-11-29; lands with the batch |
| C3 | [~] | Register S131 (an unordered printed table's lines) named the old place | amended 2026-11-29: the door marks, the run prints, the judge compares; what is compared as written (another assert, a golden that is no literal, a row's text); lands with the batch |
| C4 | [ ] | `printed-asserts-design-2026-11-28/README.md` sections 2.2, 2.3, 3.3 and 3.4 describe a design that was not what was built | a note at its top: what was built, and that 3.3 (the four H2 tests) was the probe's own artefact |
| C5 | [ ] | The helper-calling tests (167 in the corpus by a lexical count): a print inside a helper's body is not reached, as before | stated in the landing note; no change intended |

## D. Not decided, not started

| # | State | Item | Why it is here |
|---|---|---|---|
| D1 | [x] | `edge/EdgePureOnlyTexts` (134 lines): `format`'s zero padding, `%r`, `toRepresentation` and an instance's `toString`, legend-pure's text composed in SQL at the edge. The user, 2026-11-29: "I don't mind if these all have cheap SQL versions that are known formatting across databases - pure functions that print well specified things that are cheap in SQL are fine, it's the whole 'try to print a float like java in SQL' that I'm really trying to get rid of - the rule could even be 'things that java prints like floats that are expensive to replicate in SQL should be pushed to the edge in JAVA' what do you think the rule should be". **The text rule put back to them, and ruled the same day ("Yes"; AGENTS.md, "the text rule"):** a text whose format the function itself defines (pad to a width, wrap in quotes, a fixed prefix, join with a separator) is the database's, on every door, where it costs a cast or one native function a value; a value's own spelling (a Float, a Decimal, a date-time: what upstream's Java runtime prints) is never imitated in SQL: the product has one spelling a type, and upstream's is written in Java at the edge where the print is at the end. The test: can the format be said in one line without "as Java prints it"? | done 2026-11-29: the rule is in AGENTS.md; the five texts stay in SQL by it; three PCT tests reach them and no corpus test (`print-census-2026-11-29.md`). Left as a follow-up, not step 8's: padding and `%r` are Pure's own definition of `format`, so they could be the product's and leave the edge |
| D2 | [ ] | The host judge sends one statement a side where the database judge sends one a body (the clean-sheet record, 3.4). The user asked for the single statement; it is a change to the product's test planner | sequenced with step 6B; not step 8's |
| D3 | [ ] | Step 9 ("test machinery out of the product") moves the test planner's and the run's parts of the print rule with the judges | its plan read against `STEP-8-PLAN-respecified-2026-11-28.md` section 4 |

## E. Landing

| # | State | Item |
|---|---|---|
| E1 | [ ] | Lite's own door, not run in this work so far: core's full tests, PCT's lite lanes, `//gates:local`, the equality measure |
| E2 | [ ] | The database lanes on the FINAL commit, once (AGENTS.md, "no check twice"): PCT's two channels on Postgres, Trino, MariaDB, MySQL, ClickHouse, Snowflake, Databricks, BigQuery. The print rule has run on no server or cloud database |
| E3 | [~] | Merged the pull request's branch instead (#141, `claude/modest-galileo-h6swr4` at `8a2c6641`, 2026-11-30: the user, "pr141 is basically final now ... stack on top of that"), on `claude/step8-on-141` (`e70c79fe`): five conflicts, step 8's register rows renumbered S437 to S442; then the fast set; the five recordings; the register's numbers re-checked for a clash |
| E4 | [ ] | The size: step 8 against the program branch stood at 1,217 lines added and 912 deleted in main code at `140f33ae` (a net gain of 305). Counted again at the end and said plainly in the landing note |
| E5 | [ ] | The landing note `LANDING-<date>.md`: every moved answer as a table, every new difference with its register row, the size, what was not verified |
| E6 | [ ] | Scratch branches deleted or named as kept: `claude/step-8-edit` (the paused drafts: B4's and B6's are still read from it), `claude/step-8-spike`, `claude/step-8-print-rule`, `claude/step-8-audit-fixes`, `claude/snowflake-datetime-text-nine-digits` (until B3) |
| E7 | [ ] | Push `claude/edition-step8`; tell the user the branch and the commit. Never to `claude/compat-b3-nufdlk`, the pull request's branch or `main` |

## Done (kept so the list shows its own history)

| What | Commit |
|---|---|
| The five tenets and the measurements behind them | `5e2650ec`, `64155c3a` |
| Decision D8's four differences as register rows (now S439 to S442) | `37e84d47` |
| D10 measured on all six databases, legend-engine's own SQL beside lite's | `b085d0a3` to `263a9b59` |
| "H2 has no lists" corrected wherever it was written; AGENTS.md common mistake 12 | `b6e78ace`, `79d230c5` |
| The print rule written into AGENTS.md | `ac58adef` |
| The spike and its fallout (no recorded line moved; about 345 fewer statements a corpus run) | `6263a1ea` |
| Step 7 merged (`ec4e388b`); the five recordings unmoved; step 8's rows renumbered S436 to S441 | `ff30039b`, `1c3441e6` |
| The print rule for a test body's sides; the read before the body deleted | `3bae0e2f` |
| The independent audit's fixes (a re-bound name, the markers' claim, the message, three refusals by name) | `140f33ae` |
| The catalog's count 102 to 106 on the user's word; the measured counts regenerated | `c9f5b4fa` |
| `split` after a print; `assert(print == x)` as the `assertEquals` it means | `6c725a54` |
