# The print rule: how compatibility writes upstream's text

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 306-358 at `a3152dc6`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**The print rule — how compatibility writes upstream's text (the user, 2026-11-28: "we strip toString and toCSV off
the end of everything and then plan exactly like lite would plan nothing different and then get typed results back
to the host java judge that would then print all the presentation stuff in java"; and, of this rule being lost and
re-derived more than once: "why do we keep losing this plan?") `[ENFORCED in part since step 8's part A, 2026-11-30: nothing is run to print (`SystemArchitectureTest.thePrintDoorPlansAndRunsNothing`); every edge class that builds SQL is named with its kind (`theEdgesSqlWritersAreEachNamedWithTheirKind`); no edge class rewrites the product's SQL after lowering (`noEdgeClassRewritesTheProductsSql`). One printer per format, in part, since part B's A10 (b), 2026-11-30: the edge's classes that spell a value with a statically typed JDK speller are named, each the printer of its format but two that re-spell a written literal (`SystemArchitectureTest.theEdgesValueSpellersAreItsNamedPrinters`), and the callers of legend-engine's JSON cell writer are named (`legendEnginesResultJsonHasOneCellWriter`); a concatenation, `String.format`, an `Object`'s `toString()` or a printer that spells by hand is still the reviewer's, and legend-engine's result frame is written twice (BURNDOWN A10)]`.** It is tenet 1
of the six made concrete. Do not re-derive it; do not replace it with a mechanism of your own.
1. **Strip.** At a compatibility door, a print at the END of what is answered or compared (a relation's
   `toString()`, `toCSV(...)`, a TDS's `csv`, a Float's `toString()`) is taken off by the door, however the test
   wrote it: as an assert's argument, through a `let`, after an `execute(...)`'s `.values`.
2. **Plan as lite plans.** What is left (the table, the value) is planned exactly as lite plans it. No second
   program, no second run, nothing in the planner that knows a door. The door leaves only a note of which print it
   took off (a typed record on one node of the typed tree since 2026-11-30, `compiler.spec.typed.TypedPrinted`,
   which the planners carry and never read).
3. **Typed results back to Java.** A query's answer comes back to the door; an assert's side comes back to the HOST
   judge. Java at the edge prints upstream's text from the typed rows with the edge's one printer per format
   (`edge/PureRelationText`, `PureValueText`). The host judge then judges the assert it was given: it already has
   every assert kind, and the edge compares nothing. One named exception (2026-11-30, A12; register S131): a sort
   is strict on its keys and leaves its ties free, so the rows a sort ties are printed in the order the test's
   written golden lists them (`compat/PrintedSides.Ties`); the verdict is still the host judge's equality.
4. **Basic string functions after the print are Java too:** a closed list whose Java meaning is legend-pure's own,
   with literal arguments (`replace`, `length`, `trim`, `startsWith`, `endsWith`, `contains`, `indexOf`, `split`;
   `+` with literals), applied to that text at the edge (`edge/PrintTail`); and a plain `sort()` of a printed list
   (the rows' texts, a split's pieces: `edge/PrintedRelations.PLAIN_SORT`; the user, 2026-11-29: "Let's apply our
   tenet/rule for the sort case - what comes before the sort?" -- a print does, so the sort is after it, and left to
   the database the order itself would follow lite's spelling). And a second closed list, **the JSON walk** (the
   user, 2026-12-01: "Okay add it"): where a legend-engine test reads into `executeLegendQuery`'s result, the JSON
   text legend-engine prints, with legend-pure's JSON functions (`parseJSON`, `get`, `keyValuePairs`, `toOne`,
   `size`, `cast`), the door prints that JSON in Java from the typed rows and the walk runs on it in Java at the edge
   (`edge/JsonWalk`, `compat/PrintedSides`; step 8's B8). legend-engine's door only; the product never walks JSON.
5. **The one recorded difference:** a print in the MIDDLE of a computation (its text is computed with further by
   the database: per row, inside a lambda, under any function outside the list) is lite's own text, a row of the
   register.
6. **The product's SQL never imitates upstream's text.** What legend-engine itself sends to the database inside a
   store query (its plain casts to text, its `TDSNull` word, its `trim`) is MEANING, not printing: a function of
   legend-engine's edition that the type-checker writes (the one-edition program's L4, 2026-12-02, amended under the
   plan of record's item 22 (4), "1-4 okay": a row of the door's table until then).

Never: run anything in order to print (a pre-read, a query of its own); make the print a special kind of assert or
judgment; add a printing special case that none of 1 to 6 covers. Built: a query's answer since step 8's first
slices (`edge/PrintedRelations.lift`); a test body's sides since 2026-11-29 -- the door marks each print that is an
assert's argument (`compat/UpstreamPrints.marked`), the test planner plans its operand as any side
(`testplan/JudgePlans.plannedSide`), and the run hands the side's typed rows to the edge where it shapes them for the
host judge (`testexec/EdgeHearing#printed`, one member the run calls once, answering a typed
`testexecutionplan.PrintedAnswer`, one variant per answer the plan states, each giving its own value rows;
`compat/PrintedSides`; the one-seam program's build C, 2026-12-04: four `printed...` members, one per answer, until
then). The read before the body it replaced is deleted.
The measurement (no recorded answer moved in the corpus or PCT's channel B; about 345 fewer statements a corpus run)
is `docs/records/edition-homework/step8/print-rule-spike-2026-11-28.md`; the design is
`docs/records/edition-homework/step8/printed-asserts-design-2026-11-28/README.md` (section 11); the five tenets are
in `docs/records/edition-homework/step8/clean-sheet-2026-11-28/README.md`.
**What is left of step 8 is ONE list: `docs/records/edition-homework/step8/BURNDOWN.md`** (the user, 2026-11-29: "Do
we have all of these follow ups written down on a list somewhere to burn down all of them?"). A follow-up is added
there in the commit that finds it and leaves only by being done or by the user's word.
