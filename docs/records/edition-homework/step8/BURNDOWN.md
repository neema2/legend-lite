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
| A3 | [ ] | `+` with literal Strings after a print (the print rule's item 4; `PrintTailTest` still says it is no member) | a member of the closed list with its test; the set's pin and the ledger's note name it |
| A4 | [ ] | Delete the product's old rendered-text path: `AssertVerdicts.renderForm` and `renderedPlan`, `HostJudge.planRendered`, `HostJudgment.Rendered` with its codec arms and its three entries in `PlanTypesAreDataTest`'s facts, `HostJudgments.renderedOf` | measured on lite's own door first (core's tests, PCT's lite lanes): no verdict moves, or the user rules on the ones that do. `AssertVerdicts` is counted by `OneEqualityLedgerTest`: agree with the step 6B session who lowers that pin |
| A5 | [ ] | `assert(print == x)` is not rewritten where the assert carries a message, or where the comparison is reached through a `let` | covered, or recorded as left to lite's text |
| A6 | [?] | An unordered printed table under `assertNotEquals`, or under an `assertEquals` that carries a message, is still compared as lite's text in the database's order (the audit's finding 8; unchanged from before step 8). `assertNotEquals(golden, $unordered->toString())` holds whatever the rows are | the user says: cover both (the message kept on the rewritten assert), or record them |
| A7 | [ ] | A joined golden (`toCSV()->replace('\n', ',')`) whose cell holds the separator is cut wrongly by the column count and the assert is left as written (a false failure, never a false pass) | recorded with a test, or the cut made exact |
| A8 | [ ] | The second review's fix to `PrintedRelations.mayBeASpelledDate` (a call of a user's function or a property that is no primitive may be a spelled date), drafted on `claude/step-8-edit` and never built | carried over with its test, or shown not needed |
| A9 | [?] | The one new member on the ruled hook `testexec/EdgeHearing` (`printed`): built on "we have to try it" and "Step 7 is landed"; the user's explicit word is not on record. It hands back an `Object` (a text, its lines, an Integer or a Boolean), which the run checks by class and refuses otherwise. A closed Java type for it was tried on 2026-11-29 and two hook guards refuse it as written: a ruled hook declares no nested type (`HookRulingTest.eachRuledHookIsAnInterfaceOfSignaturesOnly`), and its four constructors would be public product members only the edge calls, each needing a ruled pin (`EdgeOnlyMembersTest`). The choices: keep it as built; four members, one per marker function (`printedText`, `printedLines`, `printedInteger`, `printedBoolean`), the plan saying which; or a closed type with four ruled pins | the user's word quoted where the hook's guards list its members, or the member reshaped as they say |
| A10 | [ ] | The guards that make the print rule mechanical: (a) nothing is run in order to print: the edge's test-body door reaches nothing that plans or runs a query, and a test body sends no more statements at a compatibility door than at lite's own; (b) one printer per format | the guards exist and fail when broken; AGENTS.md's `[CONVENTION until step 8's guards]` is changed to `[ENFORCED]` |
| A11 | [ ] | A second independent audit: of the audit-fix commit, `split`, the assert rewrite and whatever A3 to A8 add | its findings fixed or listed here |

## B. What legend-engine sends to the database (meaning, rows of the door's table)

| # | State | Item | Done when |
|---|---|---|---|
| B1 | [ ] | **A DateTime's text inside a store query: the database's plain cast on every database legend-engine has** (the user, 2026-11-29: "why can't we just do a cheap format on each database that matches what engine does?"; decision D10). Today Snowflake, BigQuery and ClickHouse write lite's own text for that cast | each dialect tells "the database's own cast to text" from lite's text; each lane runs it; the probe record's table shows legend-engine's text on all six |
| B2 | [ ] | What B1 leaves different, to record: a LITERAL on ClickHouse (legend-engine's is a millisecond type; lite's keeps six or nine digits); Snowflake's text follows a session setting; Trino's literal was read, not run; a stored column was never run on any lane | register rows, each with upstream's answer READ or RUN |
| B3 | [ ] | Snowflake's own date-time text drops digits seven to nine (`FF6`): the one-token fix is on `claude/snowflake-datetime-text-nine-digits` (`06d6e6c6`), proved by hand-run statements only: no PCT test on Snowflake sends that line (the lane searched every statement of both channels) | folded in with B1 with a test that reaches the line; the other quoted `FF6` forms the lane saw (the epoch and format paths) checked for the same cut |
| B4 | [ ] | **The `TDSNull` word as a row of the doors' table**, replacing the edge's last SQL print pass (`edge/PurePrintForms`, about 100 lines, and the `spellingPasses` hook). A draft is on `claude/step-8-edit` (`bd9d9132`); its audit (`clean-sheet-2026-11-28/audit-tdsnull-row-and-trim.md`) found: the `"TDSNull"` literal must live at the edge (three guards), the `SqlFn` census entries, the nullability facts | built with the audit's findings fixed; `PurePrintForms` deleted; no recorded answer moves |
| B5 | [?] | Should `rows->map(r \| $r.values->makeString(','))` (about 300 places in the corpus) be a print Java does, like `toCSV`? If so the `TDSNull` word may not need to be in SQL for tests at all | measured (which tests depend on it), then the user's word |
| B6 | [ ] | **`trim`, one function per meaning through the doors** (the user, 2026-11-29: "can we use our rewrite door mechanism to match pure and engine and lite all faithfully at the doors"): Pure's on lite's and legend-pure's doors (every white-space character up to a space); spaces only for the Postgres and IQ SQL front-ends; the database's own inside a store query at legend-engine's door, a row | built; the size pins of the families that call `trim` rise only by what it needs, each rise named (the user's earlier word); the control characters left out of the set, and `ltrim`/`rtrim` (another set in legend-pure), recorded; Cypher's `trim` follows Pure's, noted; Trino written as `TRIM(BOTH ... FROM ...)` |
| B7 | [ ] | The Float rows at legend-engine's door (`FLOAT_TEXT_BY_CAST`, `..._OF_A_DOUBLE`) were measured on DuckDB and H2 only | run on the lanes with B1 |

## C. Records and the register

| # | State | Item | Done when |
|---|---|---|---|
| C1 | [ ] | Register rows S436 (a Float's text) and S437 (a DateTime's text) still describe the read before the body | amended: what "the end" is now (an assert's own side, the closed list, `assert(print == x)`), what "the middle" is (a print passed to a function, under a function outside the list), and the year-below-1000 note |
| C2 | [ ] | New recorded differences: the `format` lift is dropped (this reverses decision D7 for `%s` and `%r`; `%f` was already recorded); the door no longer replaces a print that is no assert's side | register rows and `DIFFERENCES_FROM_LEGEND_ENGINE.md` items, each ruled |
| C3 | [ ] | Register S131 (an unordered printed table's lines) names the old place | reworded: the rule is unchanged, the door marks and the judge compares |
| C4 | [ ] | `printed-asserts-design-2026-11-28/README.md` sections 2.2, 2.3, 3.3 and 3.4 describe a design that was not what was built | a note at its top: what was built, and that 3.3 (the four H2 tests) was the probe's own artefact |
| C5 | [ ] | The helper-calling tests (167 in the corpus by a lexical count): a print inside a helper's body is not reached, as before | stated in the landing note; no change intended |

## D. Not decided, not started

| # | State | Item | Why it is here |
|---|---|---|---|
| D1 | [?] | `edge/EdgePureOnlyTexts` (134 lines): `format`'s zero padding, `%r`, `toRepresentation` and an instance's `toString` are still legend-pure's text composed in SQL at the edge (the user's ruling of 2026-11-10: "%r and padding at the edge"). By the print rule they are the next thing to go, but lite has no text of its own for them | measure which tests depend on them; then propose Java at the end of a chain, or a refusal, to the user |
| D2 | [ ] | The host judge sends one statement a side where the database judge sends one a body (the clean-sheet record, 3.4). The user asked for the single statement; it is a change to the product's test planner | sequenced with step 6B; not step 8's |
| D3 | [ ] | Step 9 ("test machinery out of the product") moves the test planner's and the run's parts of the print rule with the judges | its plan read against `STEP-8-PLAN-respecified-2026-11-28.md` section 4 |

## E. Landing

| # | State | Item |
|---|---|---|
| E1 | [ ] | Lite's own door, not run in this work so far: core's full tests, PCT's lite lanes, `//gates:local`, the equality measure |
| E2 | [ ] | The database lanes on the FINAL commit, once (AGENTS.md, "no check twice"): PCT's two channels on Postgres, Trino, MariaDB, MySQL, ClickHouse, Snowflake, Databricks, BigQuery. The print rule has run on no server or cloud database |
| E3 | [ ] | Merge `claude/compat-b3-nufdlk` again; the fast set; the five recordings; the register's numbers re-checked for a clash |
| E4 | [ ] | The size: step 8 against the program branch stood at 1,217 lines added and 912 deleted in main code at `140f33ae` (a net gain of 305). Counted again at the end and said plainly in the landing note |
| E5 | [ ] | The landing note `LANDING-<date>.md`: every moved answer as a table, every new difference with its register row, the size, what was not verified |
| E6 | [ ] | Scratch branches deleted or named as kept: `claude/step-8-edit` (the paused drafts: B4's and B6's are still read from it), `claude/step-8-spike`, `claude/step-8-print-rule`, `claude/step-8-audit-fixes`, `claude/snowflake-datetime-text-nine-digits` (until B3) |
| E7 | [ ] | Push `claude/edition-step8`; tell the user the branch and the commit. Never to `claude/compat-b3-nufdlk`, the pull request's branch or `main` |

## Done (kept so the list shows its own history)

| What | Commit |
|---|---|
| The five tenets and the measurements behind them | `5e2650ec`, `64155c3a` |
| Decision D8's four differences as register rows (now S438 to S441) | `37e84d47` |
| D10 measured on all six databases, legend-engine's own SQL beside lite's | `b085d0a3` to `263a9b59` |
| "H2 has no lists" corrected wherever it was written; AGENTS.md common mistake 12 | `b6e78ace`, `79d230c5` |
| The print rule written into AGENTS.md | `ac58adef` |
| The spike and its fallout (no recorded line moved; about 345 fewer statements a corpus run) | `6263a1ea` |
| Step 7 merged (`ec4e388b`); the five recordings unmoved; step 8's rows renumbered S436 to S441 | `ff30039b`, `1c3441e6` |
| The print rule for a test body's sides; the read before the body deleted | `3bae0e2f` |
| The independent audit's fixes (a re-bound name, the markers' claim, the message, three refusals by name) | `140f33ae` |
| The catalog's count 102 to 106 on the user's word; the measured counts regenerated | `c9f5b4fa` |
| `split` after a print; `assert(print == x)` as the `assertEquals` it means | `6c725a54` |
