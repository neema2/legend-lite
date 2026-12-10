# The print rule, tried with real code: the spike and its fallout (2026-11-28)

*The step 8 session, after the user: "Maybe it's bc we haven't actually tried to prove it with real code and see the
fallout that we are scared of it? But yeah we have to try it - especially in our new world where corpus is hybrid
pure + engine in the exec call so we have to see how all the stripping would actually work even if it's written in
different ways like let vs inside exec vs inside the assert etc". The rule is AGENTS.md's "the print rule". The code
is on the scratch branch `claude/step-8-spike` (`b12fed55`, `d8fd6947`), NOT for landing: it is unbuilt against the
guards on purpose. Everything below is **run** unless marked.*

## 1. What was built (390 lines added, 10 files)

| Where | What |
|---|---|
| The door: `edge/UpstreamPrints.marked` | each print that is an assert's own argument (where it stands or through the `let` it is bound to, with `replace` and `trim` after it) is taken off: the argument becomes the print's OPERAND under a note of which print it was. Nothing is read before the body. A literal's print is written at the door. An unordered printed table under `assertEquals` against a literal golden becomes `assertSameElements` of the two texts' lines, as before |
| The note: `edge/PrintedSides` | one opaque text (which print, which string functions, text or lines), made and read by the edge alone |
| The marker: two natives in `builtin/Pure` (`printedText`, `printedLines`) | they type the argument as the text it stands for; they have no lowering rule |
| The planner: `testplan/JudgePlans.plannedSide` (15 lines) | a marked side is planned as its operand, exactly as any side is; the note rides on the planned side to its shape in the plan (`testexecutionplan/SideShape`) |
| The run: `testexec/TestRunner` (30 lines), one member on `testexec/EdgeHearing` | where the sides are shaped for the host judge, a noted side's typed rows go to the edge, which prints them (`PrintedSides.print` over `PureRelationText`); the judge is handed the text or its lines and judges the assert it was given |

The pre-read's own code is still in the file, unreached: the spike did not delete it.

## 2. The fallout

Re-recorded with `bazel run //spec:update_edge_corpus` and `bazel run //pct:update_edge_contract`.

| Suite | Asserts through the new path | Recorded lines that moved |
|---|---|---|
| Corpus, DuckDB | 407: 274 as text (249 a table's `toString`, 25 `toCSV`), 133 as lines in any order (41 with a joining `replace`, 1 a TDS's `csv`) | **0** |
| Corpus, H2 | 407 | **0** |
| PCT channel B, DuckDB (relation, standard) | 431 (373 and 58; 6 as lines) | **0** |
| PCT channel B, SQLite | 431 | **0** |
| PCT channel B, H2 (relation) | 373 | **0** |

- **The first full run moved four asserts per database in the corpus,** all the spike's own bug: the door's cut of a
  joined golden computed its row width wrongly for a one-column table (a modulus), so four calendar asserts were left
  as written; one of them then failed on H2 with lite's Float text (`"ytd,10,"` against `"ytd,10.0,"`). Fixed
  (`d8fd6947`); the confirming corpus run moved no line. PCT has no joined print, so it was not re-run after the fix.
- **The four H2 tests pass** (`project::testSimpleProject`, `testSimpleProjectList`, `testSimpleProjectWithEmpty`,
  `composition::testFilterPostProject`). Their failure under the morning's probe was the probe's stand-in assert
  (`assertContains`), which planned its side through a list; the real path does not. Section 3.3 of the design record
  is withdrawn.
- **Bodies that write** are marked like any other (the pre-read skipped them). No verdict moved.
- **Every assert kind met:** `assertEquals` (266 in the corpus, 367 in PCT's relation suite) and
  `assertSameElements` (8 as text; the unordered ones by the door's rewrite). No other assert kind holds a print as
  its argument in these suites.
- **Left as written, as today** (32 in the corpus): an unordered printed table that is not under an `assertEquals`
  against a literal golden. It prints lite's text in the database's order, which is what the pre-read did with it too.
- **No computed Float's or DateTime's `toString()`** stood as an assert's argument in any suite (none was marked).

## 3. Statements sent, the whole corpus

From each run's own count by origin (`[corpus2] statement-origins`), the unchanged branch (`ac58adef`) against the spike:

| | Unchanged | Spike | Fewer |
|---|---|---|---|
| DuckDB | 120,312 | 119,967 | 345 |
| H2 | 118,385 | 118,043 | 342 |

The pre-read's programs are gone (the `let` origin 2,192 to 1,941, the `statement` origin 340 to 21); 225 more are
counted under `other`, the printed sides now fetched by their own statement where a pasted literal needed none.

## 4. What a real build still has to do

**Guards the spike trips** (run: `//core:guardrails`, `//core:guardrails_edge`, `//core:census`,
`//core:core_edge_tests`, `//pct:pct_route_print_test`; 13 tests fail, the last target passes):

| Guard | Why | What the build does |
|---|---|---|
| `PlanTypesAreDataTest.noComponentHoldsProse` | the note is a text in a plan type | the note becomes the edge's own record in the plan (`testexecutionplan/Extension`), as designed |
| `EdgeOnlyMembersTest.theEdgeOnlyMembersAreCountedOrRuled` | the new member on `EdgeHearing` | ruled by the user and listed (`HookRulingTest`) |
| `JavaEvalLedgerTest.theFunnelPackagesAreClosedRegisters` | a new class in `edge` | registered with its tenet argument |
| `ObservabilityGuardrailTest.stderrPrintsOnlyShrink` | the spike's debug lines | removed |
| `UpstreamPrintsTest` (9 tests) | they test the pre-read and its guards | rewritten for the door's marking; the guards' tests go with the guards |

Not in that set and not run: the catalog's guards for the two natives (`NativeCatalogGovernanceTest`, the claims),
lite's own PCT lanes, core's full tests, the server and cloud databases, the equality measure.

**Not carried by the spike:**
- a string function after the print that answers an Integer or a Boolean (`length`, `indexOf`, `startsWith`,
  `endsWith`, `contains`) and `+` with literals: the note can hold them (`PrintedSides`), the marker's type cannot yet
  (it is a String or its lines). No real test has one;
- the cut of a joined golden where a cell holds the separator (the door cuts by the table's column count);
- the deletion of the pre-read (about 420 lines of `UpstreamPrints`, the harnesses' `Reads`), of the product's old
  rendered-text path, and the merge with step 7.

## 5. Read as

The rule holds on every printed assert of the relational corpus on two databases and of PCT's channel B on three: the
print taken off, the rest planned as lite plans any side, typed rows back to the host judge, Java printing. No recorded
answer moved, and about 345 statements a corpus run are no longer sent.
