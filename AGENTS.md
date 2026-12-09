# Legend Lite — Architectural Invariants

> **This file is read by AI coding assistants. Follow these rules strictly.**
>
> **The goals of record (ratified by the user, 2026-11-07): `docs/GOALS_OF_RECORD_2026_11_07.md`.
> Read it before reopening any "where does this live / may this run here" debate.**
> - **G1 One road:** one compiler, one planner, one exec. No walk, no second evaluator.
> - **G2 Judge parity:** the host and database judges reach the same verdict everywhere.
> - **G3 A lean product path:** typed values matched by type and value, lean SQL, fast exec.
> - **G4 Provable separation:** plan only plans, exec only execs, judge and driver included.
>   - The plan is SQL and data only, never Java and never stuffed to dodge the rule.
>   - Exec runs only the plan's statements.
>   - It is proven at run time (`RunScope`) and at compile time (ArchUnit).
> - **G5 Compatibility at the edge:** contained, one direction (the edge depends on the product, never the reverse).
> - **G6 The database does the work.** Small Java formatting, the appeals and the referee are allowed only at the edge.
>
> G7-G11 were accepted by the user (2026-11-07): no fallbacks, ledgered fidelity, a guard for every goal, determinism,
> and the plan as portable data.
>
> **North-star tenet:** *Total Knowledge, Demand-Driven Work* — be eager and
> total about Knowledge (parse/index/manifest), lazy about Work (type-check
> bodies, lower, SQL, execute). See `docs/TENETS.md` before any "lazy vs
> eager?" decision.
>
> **Guard files are load-bearing.** The ArchUnit rules, ratchet
> constants, allowlists, and ledgers under `core/src/test` (and
> `PctDisciplineTest`) are the mechanical form of this file's rules. A
> ceiling, pin, or allowlist entry moves ONLY with a dated justification
> comment naming the task/incident — never as an edit-in-passing to make
> a build green (docs/FOUNDATIONS_PLAN.md §0.4).
>
> **Execution tenet — an INVARIANT, not an aspiration (eviction program
> closed 2026-08-18; claim recalibrated by
> docs/ADVERSARIAL_TENET_AUDIT_2026_08_18.md):** *Java orchestrates, the
> DATABASE executes.* The honest, measurable form: NO host interpreter
> remains; the QUERY COMPILER executes no values; the egress boundary is
> a small set of irreducible carriage sites plus a NAMED, SHRINKING
> residue (the register in `JavaEvalLedgerTest`). Enforcement is
> mechanical, with known limits (guards catch drift, not adversaries —
> the audit's §3): `JavaEvalLedgerTest` (shrink-only pins on the
> registered residue), `ArchitectureTest.javaSqlIsFunnelledToTheCharteredSeam`
> (JDBC and the drivers only in the JDBC census's registered classes: one
> list with `JdbcSurfaceCensusTest.REGISTER`, each class pinned to the acts
> it may perform -- opens, checks, sends, loads, decodes, transacts, closes
> -- and no `java.sql` or driver type in a public signature outside `exec`,
> `noJdbcTypeInAPublicSignatureOutsideTheSeam`; D69, 2026-10-30; a session
> is made by `exec` alone -- its connection the seam's, its state its own --
> `onlyTheSeamMakesSessions`, D70, 2026-10-30; the judges and the
> probes are planning-side work the runtime does not carry --
> `com.legend.judge` and the driver (the root until step C), D71,
> 2026-10-30 -- and THE WALL:
> `exec` depends on no planning library: `//core:exec`'s deps are base,
> json, the records (model, execution_plan, sql, values, result) and the
> switchboards (cache, diagnostics, error), pinned by
> `tools/deps/core-layers.txt`, and the class-level rule
> `ArchitectureTest.execReachesNoPlanning` allows an exec class those
> packages and no other of `com.legend` -- D72, 2026-10-30),
> `ArchitectureTest.theRunnerIsTheOneCallerOfTheSessionsStatements` (every
> statement a session runs is the plan runner's: the probes, the seeds,
> the system store's rows, the plan path's and the server's held database's
> seeds are plan setup steps it sends -- "the doors", 2026-10-29, and the
> three routings, D65; a raise a MariaDB or MySQL session holds is read
> back by the seam from the two statements the plan's target declares (C2,
> 2026-11-12; the charter's A3(c)); in core's
> main sources the seam `JdbcStatements` is the only JDBC sender (its
> DuckDB bulk loader went with A2, 2026-11-10), the census's SENDS act -- the warehouse's server
> and client, the datacube's Postgres tool and the test harnesses send
> their own) and
> `ArchitectureTest.theInterpreterPerformsNoJdbc` (the metamodel channel
> cannot reach a connection — grid chains COMPILE to SQL at the exec
> seam, `GridReads.tryLower`, scheduled for deletion by the
> relation-typed `fetchDb` leg). The adjudication authority is `docs/TENET_CHARTER.md`
> (clauses C1-C5) plus `docs/JAVA_EVICTION_PLAN.md` §1's decision rule
> (query-time values → the DB; build-time model text → typed constants;
> engine-exact text → a render TARGET of the one compiler). Consult them
> before any "may Java compute this?" decision.
>
> **Reference-checkout tenet — an INVARIANT (V7 correction 2026-08-28,
> user catch):** legend-lite exists to REPLACE legend-pure and
> legend-engine. The reference checkouts (`-Dlegend.engine.root` /
> `-Dlegend.pure.root`) are SPEC and TEST INPUT only — corpus test
> sources, PCT trees, parity fixtures, signature verification. They are
> NEVER runtime components: no platform behavior (resolution, typing,
> stdlib bodies) may depend on files from those checkouts. The platform
> stdlib (`meta::pure::functions::*`) is OURS — registry natives with
> signatures verified verbatim against the real `.pure` sources
> (spec by VERIFICATION, never by LOADING), platform-owned so parsed
> twins suppress. The line to draw: does the checkout feed the thing
> UNDER TEST (fixture — fine) or the thing DOING THE JUDGING/RUNNING
> (violation)? Mechanical guard: the corpus harness's loading refuses
> `meta::pure::functions::` elements (`MinimalCorpus.refusePlatformNamespace`,
> held by `LibraryPlatformNamespaceGuardTest`); it guards the corpus
> harness's library sources, not a product road (the method was
> `Runner.registerLibrarySource` until it moved; corrected 2026-12-04, the
> user's "Okay" to piece 1's batch 3, row 5, and to D6 of
> `docs/records/edition-homework/builds-2026-12-04/FOR-THE-USER.md`).
>
> **Upstream-fidelity tenet (the user, 2026-10-29; amended 2026-11-19 to the
> goal the user ruled ~13:25 for the compatibility program, "Okay agree with
> all"; the goal's sentence is the program's wording: Lite follows Pure.
> legend-engine's formats are matched, and its answers where they agree with
> Pure. The rest is recorded.):** lite follows PURE: a Pure program means
> what legend-pure's definition of it says. legend-engine's and
> legend-pure's FORMATS (result and error envelopes, printed values) are
> matched, at the edge. legend-engine's ANSWERS are matched where they agree
> with Pure. Where legend-engine departs from Pure's own definition (a
> database's meaning for a Pure function, an older database's behaviour, its
> SQL text), lite answers Pure's way, and the departure is POSTED to the user
> before it lands (case by case: the expression, upstream's answer, lite's)
> and LEDGERED as a row of `docs/SEMANTICS_REGISTER.md`. Both answers, Pure's
> and legend-engine's, are READ from the pinned sources or ASKED of the engine
> runner (`docs/result-boundary-homework/README.md` §7), never recalled or
> guessed. A divergence that is not a row is a defect; a row the user did not
> rule is a defect too. People bringing a legend-engine project read the
> recorded differences as one page: `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`.
> **Amended 2026-11-22 (the user, "Yes good"; the full wording in
> `docs/records/compat-rules-of-record-2026-11-19.md`, last section): the core
> follows Pure; compatibility lives at the edge.** The core takes Pure's
> meaning whenever there is a choice (a reasoned departure where Pure's answer
> is an artifact of its implementation, as a ruled register row). Where
> matching Pure would need disproportionate SQL -- a CASE tree per dialect, a
> subquery per value, a table function; a cast or one native function per
> value is proportionate -- for a rare or cosmetic difference, the core takes
> the database's native typed answer and records it (a register row and a
> known-quirks table the both-judges runs read, grown only by the user's
> word). Never accepted for cost: a verdict that flips on ordinary inputs, data
> lost, a NULL where Pure raises. Core presentation is one product spelling
> per type (program text by the database's cheapest native expression; returned
> typed values by the result writer, which never changes them); upstream's
> spellings and legend-engine's departures from Pure belong to the edge.
>
> **The six tenets (adopted by the user, 2026-11-19: "Adopt tenets yes";
> `docs/records/compat-rules-of-record-2026-11-19.md`) `[CONVENTION until B5's
> guards]`.** Each has a test, so it cannot quietly erode. The tests are
> questions a reviewer asks; nothing turns red until B5's guards land. Cite
> them as "tenet N of the six", never as "invariant N": the invariants below
> and `core/README.md`'s are separate lists.
> 1. **The database computes.** In the PRODUCT, every value a program produces
>    is computed by the database: numbers, `toString()` and `format()` text, an
>    error's values, product verdicts. *Test:* could this value differ from one
>    row to the next? Then the database computes it. In COMPATIBILITY, how a
>    value is written for legend-pure or legend-engine is presentation, done in
>    Java at the edge from the typed value the database computed, wherever it
>    can be; the database writes lite's own text only where the program goes on
>    computing with it (a `toString()` in the middle of a chain). A mode changes
>    the SQL only where the answer itself differs (rule zero of the edition
>    design v3). Amended by the user, 2026-11-25: "Tenet 1 should say for the PRODUCT, database computes every value in database including toString(), for compatibility everything presentation that can be should be done at the edge as much as possible (excluding toString in middle of chain for example)".
> 2. **Java orchestrates and decides nothing about a value.** It plans, sends
>    the statements, carries typed results and serializes them; product
>    presentation never chooses, rounds, reorders or rewords. *Test:* does
>    this Java change what a value is, or only how it is written on the wire?
> 3. **Compatibility re-spells, never re-computes.** At the edge, Java may
>    change how lite's typed output is written to match legend-pure or
>    legend-engine. If upstream's value differs, that is a meaning difference:
>    answered Pure's way and recorded. *Test:* would this fix change the answer
>    for some input, not just its spelling?
> 4. **Upstream is the spec of the answer, never the design.** *Test:* is the
>    reason for a design "upstream does it that way"? Then stop. Where a tenet
>    and upstream fidelity conflict, the tenet wins and the difference is
>    recorded.
> 5. **Two judges in the product, one in compatibility.** In the product the
>    database judge and the host judge implement the same rules independently
>    and must agree; the host judge is the one Java comparison allowed, because
>    its independence catches bugs. Compatibility uses the host judge alone.
> 6. **No modes in the core.** The core never branches on who is asking;
>    differences between audiences live only at the door (input) and in the
>    presenters (output).
>    Made precise by the switch rule (the user, 2026-11-19 ~20:35, "Agree with
>    the decision 2 and 3"): only door switches, read in one place and turned
>    into a rewrite or a refusal before the planner; one closed registry; a
>    ceiling of 5; guarded (`docs/records/compat-rules-of-record-2026-11-19.md`).
>    The registry is empty: its first entry, `LEGEND_LITE_PURE_MEANING`, was
>    deleted by the user's ruling of 2026-11-20 ~07:55 ("Delete the settings,
>    make engine only mode for engine for everything"); legend-engine's door
>    always answers legend-engine's meaning, with no setting.
>    **One exception, the edition** (the user, 2026-11-25: "Edition seems best
>    of all options", "Yes to all the amendments";
>    `docs/records/edition-design-2026-11-25.md`): every piece of code has an
>    edition, `lite`, `pure` (legend-pure's meaning) or `engine` (legend-engine's),
>    a property of the code (per project; until projects declare one, the door
>    that admits the code sets it). Only the typer reads it, in one package
>    (`compiler.spec.edition`), which turns each edition-dependent construct into
>    ordinary typed calls that mean the same in every edition; nothing after the
>    typer can see it (an architecture test, and no edition field in the plan).
>    Meaning follows the code; format follows the door. It is the registry's one
>    permanent entry, and B5's goal is "the switch counts read one". `[CONVENTION
>    until the edition's guards land, phase E1]`
>
> **The one-edition goal: consolidate and DELETE, proven** (the user, 2026-12-02: "make sure it's clear that we want to
> consolidate and delete all other mechanisms and that has to be a proved goal/outcome - not good enough to build get
> another mechanism - everything else must be consolidated and deleted") `[CONVENTION until its guard, L1]`. Every
> mechanism that makes behaviour differ by who is asking -- 54 in product code, 199 decision points after the
> type-checker, counted from the code on 2026-12-02 -- is deleted or moved to its kind's one home (the edition read by
> the type-checker alone; the edition rows; the planner's facts about the program; the door's input, presenters and
> connection data; one harness setting naming the door). Building a new mechanism beside the old ones is never the
> outcome; a step is done when its old mechanism is gone, and success is the census's numbers reaching zero, held by
> a guard -- made exact by the one-seam goal below, which says what "consolidated" means. Start at
> `docs/records/edition-homework/one-edition-PLAN-2026-12-02.md`; the list is
> `docs/records/edition-homework/one-edition-code-census-2026-12-02.md`.
>
> **The one-seam goal: the finish line, and the one meaning of "consolidated"** (the user, 2026-12-03: "shouldnt we
> only have exactly one hook per blessed seam and that hook should only be used exactly once at that seam? each hook is
> just a glorified if statement is it not?"; then "we need to write this down somewhere and make it the actual goal ...
> so that is cannot be misunderstood", and "yes lets do it" to the wording below) `[CONVENTION until its guard,
> OneSeamLedgerTest]`. Written because "are we consolidating the calls into one place?" was answered "yes" more than
> once when the honest answer was "sometimes, but really no": the core's decision points went from 94 to 17, but the
> test runner's stayed near 99, and the differences moved behind interfaces called from about 50 places (two
> independent audits, `docs/records/edition-homework/handoff-2026-12-03/`).
> Behaviour may differ by who is asking (lite, legend-pure or legend-engine; a door; a harness) only at these seams,
> each with ONE hook, each hook called from ONE place:
>
> | Seam | Its one hook | Its one call site |
> |---|---|---|
> | The edition | the edition rows | the type-checker's reader (`compiler.spec.edition`) |
> | The door's input | admit: program -> program, or a refusal | the door, before the planner |
> | The door's presenter | present: typed answer -> text | the door, after the run |
> | The harness | the harness's door table | the harness's run entry, once |
>
> (A fifth row, the planner's step after inlining (`planner.AfterInlining`, called at `planner.StepAfterInlining`), was
> added on 2026-12-03 and DELETED by build 3 of the one-edition program, its commit Z (2026-12-04): its last use, a
> table's DDL text for three tests, is written at the compatibility door's input since, and nothing after the door calls
> out. The table is back to four places: the user, 2026-12-04, "Okay", to piece 1's batch 3, row 5, and to C5 of
> `docs/records/edition-homework/builds-2026-12-04/FOR-THE-USER.md`. `planner.StepAfterInlining` keeps its name as the
> planner's refusal of a function whose value the core does not compute, no seam.)
>
> Connection data (which database, its settings) is data the dialect reads, not a hook. A seam is added only on the
> user's word, as a row of this table.
> - **A hook** is any interface, abstract class, function-typed field or parameter, or enum constant with behaviour,
>   whose implementation differs by who is asking. A product "does nothing" object (`NoEdgeRun.NONE`,
>   `NoUpstreamPlans.NONE`; `StepAfterInlining.REFUSING` until build 3's commit Z deleted it, 2026-12-04) is a hook
>   implementation, not an absence of one.
> - **A flag** is a boolean or enum value that code branches on (a field, a parameter, a method answering "what am I",
>   a comparison with a named door, style or product object). Flags are allowed nowhere but inside the edition rows'
>   one reader.
> - **A call site** is each place in main code that calls a hook, directly or through a wrapper.
> - **"Consolidated" means the measured hooks and call sites equal the table above, and nothing else.** Fewer ifs is
>   not consolidated; an if moved behind an interface is not consolidated; a do-nothing object in place of a null is
>   not consolidated; a hook "in one class" called from many places is not consolidated.
> - **Proof is a number.** `OneSeamLedgerTest` (compatibility's system guards) finds the hooks from the compiled
>   classes itself (every type the edge, compatibility or the harness implements, and every type a door installs) --
>   never from a list a session keeps -- counts their call sites, and pins both: shrink-only, a new hook or call site
>   fails the build, a pin moves up only on the user's word. A planted second call site and a planted "what am I"
>   method each fail it (its bite tests).
> - **Every report leads with the numbers** ("hooks N -> target 4; call sites M -> target 4"). "Are we consolidating?"
>   is answered by those two numbers, never by a description. Every step that claims to lower them gets an independent
>   audit given this definition and the diff, never the author's conclusion.
>
> **Amended the same day, once the goal was measured against the code** (the user, 2026-12-03: "is the goal even
> correct? if no, what should it be?", then "yes to both", to the two asks put to them: "the corrected finish line: five
> places, and zero calls from outside a hook's place", and "adding the after-inlining row to the goal's table")
> `[CONVENTION until the guard measures it: the one-seam program's first spike, the scoreboard]`.
> 1. **The fifth place is the planner's one step after inlining**, the table's last row. Ruled for legend-engine's
>    plan texts the same day (the plan of record's item 35, "one neutral core step") and proven needed: the spike that
>    answered them before inlining broke three ways, and its audit found a wrong default it hid
>    (`docs/records/edition-homework/one-edition-MAP-2026-12-03.md`, section 5). It was missing from the table.
>    SUPERSEDED (2026-12-04): build 3 of the one-edition program deleted the step (commit Z, the orchestrator's ruling on
>    the user's "Okay we can delete the second PlanGen"), and the table is back to four places (the user, 2026-12-04,
>    "Okay", piece 1's batch 3, row 5).
> 2. **The finish line is ZERO CALLS FROM OUTSIDE A HOOK'S PLACE, not "4 and 4".** The rule stands as written: a
>    difference by who is asking lives only at a named place, and nothing in between calls out. What changes is the
>    number that proves it. One hook called once cannot be reached by the design the spikes proved, and the guard's own
>    list of call sites shows why: the result writer (`result.ResultSink`) is the product's own streaming protocol (its
>    columns, its batches, its end), which the JSON, CSV and Arrow writers implement too, so one call would hold every
>    answer whole; and the type-checker asks the edition rows ten different questions, every one of them inside the
>    type-checker. Chasing "4 and 4" is how a step came to move a decision and call it progress (batch A: hooks 31 to
>    33, the plan-text decision 15 calls to 14, measured by the guard on both commits). So:
>    - every hook type belongs to exactly ONE of the places (five as ruled that day; four since build 3's commit Z,
>      2026-12-04), named as one class;
>    - the number that must reach zero is the calls into a hook from outside its place, and the flags with them;
>    - the hook types of each place are listed, and the list grows only on the user's word.
>
>    A report then leads with "calls from outside a hook's place N -> 0; flags M -> 0; hook types K, each listed".
>    Until the guard measures that number, a report leads with the two old numbers and says they are the old measure.
> 3. **Unchanged:** what a hook and a flag are; what is NOT consolidation (fewer ifs, an if moved behind an interface, a
>    do-nothing object in place of a null); proof by a guard that reads the compiled classes, never a list a session
>    keeps; an independent audit of every step. And how the work is done (the user, the same day): "the thing that has
>    been working is real spikes for each thing we are unsure about instead of trying to guess and then doing the work
>    expertly after spike proves" -- each uncertain piece gets a spike with a pass or fail measured by the real suites,
>    and only what passed is built and landed.
>
> Two readings were ruled the same minute. **Folds:** the compiler may fold
> constants and facts fixed by the types, never row data. *Made precise by the
> fold rule (the user, 2026-11-26: "Yes apply fold rule", then "Whole numbers
> fine"):* the compiler compares two written values only of a kind whose
> written token IS the value -- a String, a Boolean, an enumeration's value, a
> whole number. A Float, a Decimal and a date are compared by the database,
> which knows what each denotes (a Decimal by its number, a date-time by its
> instant). Whole numbers stay because a function that recurses over a written
> list ends at a guard like `size() == 0`, which the compiler must answer to
> stop (`compiler.spec.LiteralUnroll.comparedHere`). **Error records:** a
> raised error's record is lite's typed output, so compatibility may word
> upstream's sentence in Java from it (tenet 3).
>
> **Asserts are a product feature, run by the test runner** (the user, 2026-11-30: "Yes love it", to the wording below;
> before it, "I think the tenet is that asserts are a product feature executed by test-runner - bc we will want users
> to write their own tests too and those tests would also run through the test-runner") `[CONVENTION]`. An assert is a
> platform function: the core defines what it computes, a typed condition and message over the product's own
> comparison, planned and computed like any query (the entry is part of the core's contract with the test runner, the
> step-9 plan's D7: the user, the same day, "I think this matches"). Running a test is the test runner's, a product
> feature above the core that runs every Pure test (users' own, PCT, the corpus): it reads the typed answer, decides
> pass or fail, words the failure and throws, in Java, the way a writer formats output -- never in SQL (the text rule:
> a failure's sentence is the values' own spelling). Compatibility only adapts legend-engine's tests at its door. Not
> decided by this tenet: shipping the test runner (a user-test door is its own ruling, adding that artifact by name),
> and whether a product query may call an assert (the query door refuses one today).
>
> **The print rule — how compatibility writes upstream's text (the user, 2026-11-28: "we strip toString and toCSV off
> the end of everything and then plan exactly like lite would plan nothing different and then get typed results back
> to the host java judge that would then print all the presentation stuff in java"; and, of this rule being lost and
> re-derived more than once: "why do we keep losing this plan?") `[ENFORCED in part since step 8's part A, 2026-11-30: nothing is run to print (`SystemArchitectureTest.thePrintDoorPlansAndRunsNothing`); every edge class that builds SQL is named with its kind (`theEdgesSqlWritersAreEachNamedWithTheirKind`); no edge class rewrites the product's SQL after lowering (`noEdgeClassRewritesTheProductsSql`). One printer per format, in part, since part B's A10 (b), 2026-11-30: the edge's classes that spell a value with a statically typed JDK speller are named, each the printer of its format but two that re-spell a written literal (`SystemArchitectureTest.theEdgesValueSpellersAreItsNamedPrinters`), and the callers of legend-engine's JSON cell writer are named (`legendEnginesResultJsonHasOneCellWriter`); a concatenation, `String.format`, an `Object`'s `toString()` or a printer that spells by hand is still the reviewer's, and legend-engine's result frame is written twice (BURNDOWN A10)]`.** It is tenet 1
> of the six made concrete. Do not re-derive it; do not replace it with a mechanism of your own.
> 1. **Strip.** At a compatibility door, a print at the END of what is answered or compared (a relation's
>    `toString()`, `toCSV(...)`, a TDS's `csv`, a Float's `toString()`) is taken off by the door, however the test
>    wrote it: as an assert's argument, through a `let`, after an `execute(...)`'s `.values`.
> 2. **Plan as lite plans.** What is left (the table, the value) is planned exactly as lite plans it. No second
>    program, no second run, nothing in the planner that knows a door. The door leaves only a note of which print it
>    took off (a typed record on one node of the typed tree since 2026-11-30, `compiler.spec.typed.TypedPrinted`,
>    which the planners carry and never read).
> 3. **Typed results back to Java.** A query's answer comes back to the door; an assert's side comes back to the HOST
>    judge. Java at the edge prints upstream's text from the typed rows with the edge's one printer per format
>    (`edge/PureRelationText`, `PureValueText`). The host judge then judges the assert it was given: it already has
>    every assert kind, and the edge compares nothing. One named exception (2026-11-30, A12; register S131): a sort
>    is strict on its keys and leaves its ties free, so the rows a sort ties are printed in the order the test's
>    written golden lists them (`compat/PrintedSides.Ties`); the verdict is still the host judge's equality.
> 4. **Basic string functions after the print are Java too:** a closed list whose Java meaning is legend-pure's own,
>    with literal arguments (`replace`, `length`, `trim`, `startsWith`, `endsWith`, `contains`, `indexOf`, `split`;
>    `+` with literals), applied to that text at the edge (`edge/PrintTail`); and a plain `sort()` of a printed list
>    (the rows' texts, a split's pieces: `edge/PrintedRelations.PLAIN_SORT`; the user, 2026-11-29: "Let's apply our
>    tenet/rule for the sort case - what comes before the sort?" -- a print does, so the sort is after it, and left to
>    the database the order itself would follow lite's spelling). And a second closed list, **the JSON walk** (the
>    user, 2026-12-01: "Okay add it"): where a legend-engine test reads into `executeLegendQuery`'s result, the JSON
>    text legend-engine prints, with legend-pure's JSON functions (`parseJSON`, `get`, `keyValuePairs`, `toOne`,
>    `size`, `cast`), the door prints that JSON in Java from the typed rows and the walk runs on it in Java at the edge
>    (`edge/JsonWalk`, `compat/PrintedSides`; step 8's B8). legend-engine's door only; the product never walks JSON.
> 5. **The one recorded difference:** a print in the MIDDLE of a computation (its text is computed with further by
>    the database: per row, inside a lambda, under any function outside the list) is lite's own text, a row of the
>    register.
> 6. **The product's SQL never imitates upstream's text.** What legend-engine itself sends to the database inside a
>    store query (its plain casts to text, its `TDSNull` word, its `trim`) is MEANING, not printing: a function of
>    legend-engine's edition that the type-checker writes (the one-edition program's L4, 2026-12-02, amended under the
>    plan of record's item 22 (4), "1-4 okay": a row of the door's table until then).
>
> Never: run anything in order to print (a pre-read, a query of its own); make the print a special kind of assert or
> judgment; add a printing special case that none of 1 to 6 covers. Built: a query's answer since step 8's first
> slices (`edge/PrintedRelations.lift`); a test body's sides since 2026-11-29 -- the door marks each print that is an
> assert's argument (`compat/UpstreamPrints.marked`), the test planner plans its operand as any side
> (`testplan/JudgePlans.plannedSide`), and the run hands the side's typed rows to the edge where it shapes them for the
> host judge (`testexec/EdgeHearing#printed`, one member the run calls once, answering a typed
> `testexecutionplan.PrintedAnswer`, one variant per answer the plan states, each giving its own value rows;
> `compat/PrintedSides`; the one-seam program's build C, 2026-12-04: four `printed...` members, one per answer, until
> then). The read before the body it replaced is deleted.
> The measurement (no recorded answer moved in the corpus or PCT's channel B; about 345 fewer statements a corpus run)
> is `docs/records/edition-homework/step8/print-rule-spike-2026-11-28.md`; the design is
> `docs/records/edition-homework/step8/printed-asserts-design-2026-11-28/README.md` (section 11); the five tenets are
> in `docs/records/edition-homework/step8/clean-sheet-2026-11-28/README.md`.
> **What is left of step 8 is ONE list: `docs/records/edition-homework/step8/BURNDOWN.md`** (the user, 2026-11-29: "Do
> we have all of these follow ups written down on a list somewhere to burn down all of them?"). A follow-up is added
> there in the commit that finds it and leaves only by being done or by the user's word.
>
> **The text rule — which texts the database writes and which the edge writes (the user, 2026-11-29: "pure functions
> that print well specified things that are cheap in SQL are fine, it's the whole 'try to print a float like java in
> SQL' that I'm really trying to get rid of - the rule could even be 'things that java prints like floats that are
> expensive to replicate in SQL should be pushed to the edge in JAVA' what do you think the rule should be"; the wording
> below was put back to them and ruled the same day: "Yes") `[CONVENTION]`.** The line is drawn at WHO DEFINES THE
> FORMAT, with cost as the second test ("expensive" drifts: a cheap-enough CASE tree on one database is how Java's
> print got imitated per dialect).
> 1. **The function defines the format** (pad to a width, wrap in quotes and escape, a fixed prefix or suffix, join
>    with a separator): the database writes it, on every door, where it costs a cast or one native function a value.
>    A format of this kind that would need a CASE tree per dialect goes to the edge or is refused.
> 2. **Upstream's Java runtime defines the format** (a value's own spelling: a Float's digits, a Decimal's scale, a
>    date-time's precision): never imitated in SQL. The product has one spelling a type, the database's cheapest;
>    upstream's spelling is written in Java at the edge where the print is at the end (the print rule), and in the
>    middle of a computation it is lite's spelling, a row of the register.
> 3. *Test:* can the format be said in one line without "as Java prints it"? Then SQL. Otherwise the edge.
>
> Applied 2026-11-29: `format`'s zero padding, `%r` and `toRepresentation`'s quotes, `%` and `D` are formats the
> function defines and stay in SQL (`lowering/PureTexts`, the functions legend-pure's and legend-engine's editions
> call and lite's edition refuses where it is typed, since the one-edition program's L4, 2026-12-03, amended under the
> plan of record's item 22 (4): `edge/EdgePureOnlyTexts` until then; an instance's `toString` stays there too,
> legend-pure's own name for an instance, compatibility only); each row's text in test code (`$r.values->makeString(',')`, a cell's
> `toString()` joined to literals) is a value's own spelling, the edge's (`edge/PureRelationText.rowTexts`). Measured:
> `docs/records/edition-homework/step8/print-census-2026-11-29.md`.
>
> **The equality rule — strict typing (ruled by the user, 2026-11-24: "Love it";
> `docs/records/compat-stage-b-plan-2026-11-24.md`) `[CONVENTION until B3 step 3]`.**
> Two values are equal only when they have the same type and the same value; a
> value is what it denotes, not how it was written. Decided as a tenet, never by
> matching upstream's answers (the user: "We just should decide our tenets").
> - **Different types never compare.** Where the types are known when the query is
>   compiled (literals, columns, parameters, computed expressions), comparing two
>   different types is a compile error naming the fix: an exact number and a Float
>   (below); a day and a date-time; an enumeration and a String; two unrelated
>   classes. `==`, `!=`, `in`, `contains`, `indexOf`, the deduplications, joins and
>   ordering (`<`, `max`, `min`, `sort`) all hold to it.
> - **Numbers are of two families** (the user, 2026-11-27: "Yes I like the rule, keep
>   ordering strict"; the rule is the user's own, "exact with exact (int and decimal
>   when fits) vs approx (float) only and let untyped literals only when lossless"):
>   exact (Integer, Decimal) and approximate (Float). Within a family a comparison is
>   by value: `1 == 1D` is true, `2 < 2.5D` is true. Across the two the writer
>   converts: an exact number against a Float is the compile error above, ordering
>   included, and at run time the two are never equal. In a mixed list an Integer and
>   a Decimal of one value are one element (a duplicate, a member, the same position);
>   a sort places a tie of value by family, an exact number before a Float, and two
>   equal exact numbers keep the order they were written in. Until this ruling
>   Integer, Float and Decimal were three types never equal (2026-11-24).
> - **A type only a column gives** (the user, 2026-11-27: "great do it"; for dates,
>   "You can do the error way if it's only for lite mode"): a property declared
>   `Number`, `Any` or the abstract `Date` takes the type its column holds once the
>   query is planned. Two that can never be equal there (an exact number's column
>   against a Float's, a day's against a date-time's) are refused where the query is
>   planned, in lite's mode alone (`lowering.HeldKinds`), for "the same" and for an
>   ordering alike (the user, 2026-11-27: "We don't really want date vs datetime to
>   work for greater than/less than vs not for equal"). Only a comparison the
>   query's author wrote: one in a function's body is the function's.
>   A written number literal still adapts; a written day does not read as a
>   date-time (a day is no instant).
> - **Inside a function whose types the caller gives** (the user, 2026-11-27: "the
>   split with compile error when we know"): a parameter declared `Any`, `Number` or
>   the abstract `Date` is compared when the query runs; a comparison between the
>   caller's own columns or a type variable's values is that call's compile error
>   where the two types differ, naming the function.
> - **Two tables** (the user, 2026-11-27, to "should we be strict with 2 table equals and have a separate operator
>   or function for multiset compare?": "Yeah or ~= if want to be cute, or setCompare()"): `==` compares two tables'
>   columns by name and their rows IN ORDER; a side whose order the query does not define is a compile error naming
>   the fixes. `hasSameElements(a, b)` (lite's own function, register S430) compares two lists or two tables in any
>   order, duplicates counted. One operator, one meaning. A list whose order the query does not define is refused
>   under `==` the same way.
> - **Wherever it stands** (the user, 2026-11-27: "why cant we do the work we promised to get to one equality?"): a
>   comparison of two whole sides (computed lists, maps, tables) answers the same as a query's last statement, as an
>   `if`'s condition, under `&&`, `||` or `!`, and in a test's `assert(...)`: one statement plans it
>   (`planner.RootComparison`). Only a comparison whose sides read the row it stands in is still the database's own.
> - **An empty side** (the user, 2026-11-27: "Yes do the empty side fix"; the closing batch's rule after its two
>   reviews): `$x.nick == 'a'` where `nick` holds no value is false, and two empty sides are equal, as Pure says,
>   wherever the comparison stands. Where it is a POSITIVE condition (a filter's, a join's, an `if`'s, and `&&`, `||`
>   beneath them) the database's "no value" already is that answer and the statement is as written
>   (`Lowerer.asCondition`); everywhere else -- a kept value, an operand, a window's or an aggregate's input, anything
>   under `!` or a `forAll` -- the equality answers for its empty side where it is written (`Lowerer.written`,
>   `lowering.Equalities.emptySidesAsPure`). On lite's route and at legend-pure's door; legend-engine's door answers
>   as legend-engine does, by where the comparison runs (legend-engine's equality is a function of its own,
>   `Pure.Lite.EQUAL_AS_WRITTEN_IN_PLACE`: outside any store query the planner makes it legend-pure's, worked out from
>   the program's shape (`compiler.spec.edition.OutsideAStoreQuery`), and one that reaches `Lowerer.written` is inside
>   a store query by construction. The one-edition program's P6 and L4, 2026-12-02, amended under the plan of record's
>   item 22 (4): until then read with a stamp on the call; before step 6B's slice 7, 2026-11-28, the lowering asked
>   the door's table).
> - **`eq`** (the user, 2026-11-29, to the two answers put that day: "Yes to all decision"): `eq` is the same type
>   and the same value, as legend-pure defines it -- `eq(1, 1D)` is false where `1 == 1D` is true -- and an object's
>   identity (two instances written apart are never `eq`, whatever their keys). Two Pairs or Lists built apart,
>   never `eq` in legend-pure, are compared by their values in lite, which holds no identity for a written value
>   (register S436). A whole-number literal against a Decimal value still reads as a Decimal (`lowering.EqSame.eq`).
> - **NOT ONE EQUALITY YET, and how it is measured** (the user, 2026-11-28: "Each time I ask the bad code somehow
>   keeps going up ... How do we make this actually real one equality for real?"): the code that compares two values
>   was 12,556 lines before step 6B and 13,470 when its slices 1 to 6 landed; the answers converged, the code did
>   not. The finish line is numbers, in `docs/records/edition-homework/step-6b/ONE-EQUALITY-FINISH-LINE.md`, and
>   `OneEqualityLedgerTest` holds them: the comparison code only shrinks; its pins move up on the user's own word
>   alone, never by a dated note; a step is done when its deletion is done and its independent audit is in; every
>   report leads with the ledger.
> - **Two codes still, until step 6B** (the architecture audit of step 6's closing batch, 2026-11-27; the user:
>   "let's do A and then fast follow with B"): two WHOLE sides are compared by one code wherever they stand
>   (`planner.RootComparison` over `lowering.SideEqualities`, which the test checkers call too); two SINGLE values
>   where they stand are lowered by another (`lowering.Equalities`). They hold the same rules and are meant to
>   agree; where they are known not to is listed in
>   `docs/records/edition-homework/step-6-closing-batch-2026-11-27.md`. Do not describe the product as having one
>   comparison code until 6B lands, and do not add a third.
> - **An assert is the comparison it means** (the user, 2026-11-26: "yes compile
>   error"): on lite's own door an assert of two written types is refused when the
>   body is compiled.
> - **A test's verdict is the product's own answer** (the user, 2026-11-29: "the tests actually reflect and TEST
>   what the product/platform actually does not its own implementation of what the product does (except the java
>   host which is exactly explicitly that carved out exception as a check on the product)"): under the database
>   checker an assert is the Pure condition it means (`compiler.spec.AssertConditions`), lowered by the product
>   (`planner.SidePlanner.over`, `overSides`) or planned as a side whose one Boolean the checker reads; the
>   checker builds the failure's record and decides nothing. A move that exposes a wrong answer or an error on a
>   database with lists is a product bug, fixed in the product; a refusal that is H2's own (no list functions) is
>   accepted and recorded, and the Java host judges there (the user, the same day). Every assert is moved: two
>   tables take the product's own table comparison (the one `==` of two tables takes), `assertEqWithinTolerance`
>   and `assertTdsEquivalent` are the conditions legend-pure defines with no kind cast (`abs($e - $a) - abs($t) <= 0`;
>   the user, "Go"), and `assertError`'s match of what was raised is the product's `==`. Guard:
>   `OneEqualityGuardTest.theTestCheckerComparesNothingOfItsOwn_onlyTheNamedMethodsWriteAComparison`; the list is
>   section 6 of `docs/records/edition-homework/step-6b/ONE-EQUALITY-BURNDOWN.md`.
> - **A number literal reads as the type of the value it is written against** (the
>   user, 2026-11-26: "okay for float/decimal literal compare"): `$x.qty > 0` over a
>   Float is `> 0.0`, `$x.salary < 50000` over a Decimal is `< 50000D`, when the
>   literal is exact in that type. Still a compile error: two literals (`1 == 1.0`),
>   two values, a literal that is not exact there (`1.5` against an Integer), a
>   Decimal literal (`1.5D`: its suffix states its type). The literal is read by its
>   written digits; nothing is computed from a row (`compiler.spec.NumberLiterals`).
> - **Inside functions and mapping code too** (the edition program's step 4,
>   2026-11-26): a function's, a derived property's, a constraint's and a mapping's
>   Pure hold to the same rule, the error raised when the body is compiled. A
>   function whose body is typed into each call (generic over a relation's columns,
>   or taking a table with no declared columns) is held to it at the call (below,
>   since the edition program's step 6).
> - **Types known only at run time** (`Any`, `Number`, the abstract `Date`, a generic
>   position) carry their type beside the value; equal means the same type and the
>   same value, and a mixed list orders by value, then by type.
> - **Within one type, the value, not its spelling:** a Decimal by its number (S139),
>   a date-time by its instant (S399).
> - **Classes:** the run-time class is part of the value — the same class, then the
>   keys of a keyed class or the identity of a keyless one.
> - **Arithmetic keeps its typed promotion** (`1 + 1.5` is a Float): computing is not
>   comparing.
> - **Upstream's looseness lives at the doors:** legend-pure's door rewrites a
>   cross-type `==` to `false`, legend-engine's to the database's comparison inside a store query and to legend-pure's
>   answer outside one, where legend-engine's own Java runs it (the one-edition program's item 14: outside a store
>   legend-engine means Pure, its Java agreeing with legend-pure's but in the registered places, S456 to S460; L4,
>   2026-12-03, amended under the plan of record's item 22 (4): until then the database's comparison wherever it stood).
>   One case found since is the user's to rule (that plan's item 28): an Integer and a Float of one value each, which
>   legend-engine's Java compares as Java primitives, `1 == 1.0` true, where legend-pure and lite answer false.
>
> **World-map tenet — ratified 2026-09-03 (`docs/WORLD_MAP.md`,
> `docs/TENET_CHARTER.md` Clause 6):** Pure code is NATIVES (one Java SQL
> lowering rule each), PLATFORM SEMANTICS (Java, designed from the engine's
> Pure as spec — the deletion test decides), or PROGRAMS (input to the
> compiler, whoever wrote them — never ported to Java). The unroll COMPARES
> spelled tokens and rearranges shapes; it never COMPUTES a value — the
> database does, through residual `CASE`s. The platform ships declarations
> (shapes with keys, native signatures) and views over its own system
> tables; no other Pure bodies. Residue is named, never ported.
>
> **Authoritative spec:** `core/README.md` — folder layout, per-package
> contracts, open decisions. This file is the short form.
>
> Layer design rationale: `docs/pipeline-architecture.md` (backend, HIR → MIR
> → SQL) and `docs/frontend-architecture.md` (frontend, text → HIR). **Both
> were written against the frozen `engine/` tree** — their reasoning governs,
> their type names do not. Each carries a name-mapping banner. Take names from
> here and from `core/README.md`.

## Read this first: ONE tree — the engine module is deleted (2026-08-11)

`core/` is the whole product. The legacy `engine/` module (`com.gs.legend`)
was deleted after everything real moved in:

- **Server shell** (HTTP, LSP, diagrams, query service, JSON lib,
  serializers) → `core com.legend.server`.
- **Behavioral test suite** (checker/integration tests, ~4,000 tests) →
  `core/src/test/.../com/legend/integration`.
- **Relational corpus scoreboard** → `com.legend.rcorpus` (gates 4/5:
  `//spec:corpus_duckdb`, `//spec:corpus_h2`).
- **Stress benchmarks** → ported onto `Compiler.compileModel`/`lowerResolved`.
- Hosted services and the mapping-testSuites runner were engine-lite
  inventions and were deleted, not ported —
  `docs/DEFERRED_TEST_EXECUTION.md` is the re-implementation charter.

Recover legacy sources via git history (last present at tag-commit
`4e3f0552`'s parent chain). Do not resurrect them.

**Three folders since step 9 (2026-11-30, `docs/records/step-9-PLAN-2026-11-28.md`):** `core/` is the product: the
compiler, the planner, exec, the dialects, the server, the compatibility edge's product half, and the product's own
tests. `test-runner/` is the test runner, built on the core: the test planner (`testplan`), the test plan
(`testexecutionplan`), the test's run (`testexec`), the Pure test runner (`test`), the test body's door
(`testdoor.TestExecution`, `testdoor.ExecuteOptions`) and their tests. `compatibility/` is the test machinery under the compatibility
rules: `compatibility/test-runner` (running a legend-engine project's own tests, its service test runner) and
`compatibility/test-harness` (the SQL-text replay referee, the appeals, the corpus's harness hooks; an assert on
legend-engine's SQL or plan text is recognised at the corpus's door, and its rows are sides of its assert, read at the
assert; the harness judges them in one call -- the user, 2026-12-04, "Okay", to piece 1's batch 3, row 5, and to C1 of
`docs/records/edition-homework/builds-2026-12-04/FOR-THE-USER.md`; the ruling of 2026-09-21, "a byte-equal text is the
verdict, no replay", is SUPERSEDED by the user's words of 2026-12-04, "Even if the texts are equal, I don't mind always
running the sql for row match no matter if equal or not", C4). A file is placed
by what it is: product code in `core/`, the machinery that runs a Pure test body in `test-runner/`, what exists to run
legend-engine's tests or judge against its text in `compatibility/`. Each module's main code has packages of its own:
the test runner's are `testplan`, `testexecutionplan`, `testexec`, `test`, `probe` and `testdoor`; compatibility's is
`com.legend.compat` (the compatibility edge's product half keeps `com.legend.edge`, in `core/`). What is measured, and no
more (step 9's audit, 2026-11-30):
- **No package is in two modules** (step 9's S11, 2026-11-30): no package the main code of the core, the test runner or
  compatibility declares is declared by another of the three (`SystemArchitectureTest.noPackageIsInBothTheCoreAndAnotherModule`,
  bitten by `theLockBites`), so no outer module reads the core's package-private members. Main code alone: a test of
  another module may stand in a core package (a planted class must stand in the package of the rule it bites). A
  test's setup text written for H2 is read by the test planner into the product's tree and written by each database's
  own dialect (`testplan.ForeignSql`; the harness's subclassed dialects, `compat.HarnessText`, deleted by the setup-SQL
  build, 2026-12-05), and the core opens nothing for it. And no TEST of those two modules reaches a part of the
  core's main code that is not public (`SystemArchitectureTest.noOuterTestReachesTheCoresPackagePrivateCode`, bitten by
  `theOuterTestsLockBites`; reflection and inlined constants are not seen). Their tests' sharing of the core's own test
  helpers (the guards' twins, shared fixtures) is test code sharing test code, outside the rule.
- **The core collects no answer for a caller** `[CONVENTION: no guard measures it]`: exec writes every answer to the
  writer its caller hands it, a read step of a program included (`ProgramRunner.OpenProgram.read` takes a
  `ResultSink`; exec still holds a read step's rows whole, `PlanRunner.Held`, and then streams them to that writer);
  collecting a whole answer is the test runner's (`testexec.Collector`, `testexec.Rows`; the core's own tests have
  `testing.Collector`, `testing.PlanRows`). The planner's one observer hook has a product user, the server's query log
  (`server.QueryLog`, `--query-log FILE`, written by a thread of its own, never on the planning thread).
- **The core's contract with the test runner only shrinks** (`CoreContractLedgerTest`, compatibility's system guards;
  the user, 2026-11-30): count 9, the core's members the test runner and compatibility call directly, and count 5's
  directly-called test-only units, each pinned exactly -- a new reach is refused, a shrink is pinned down in its
  change. The proposal for the real public API (one entry per feature the test runner uses) is the follow-up step.
- **The core's classes reach no test runner class**: `ArchitectureTest.theCoreReachesNoTestMachinery` judges the
  core's own jars (`//core:core_jars`) against the test runner's packages. The compatibility edge's product half
  (`//core:edge`) is not in those jars; it is held by its build: its dependencies name no library of `//test-runner`
  or `//compatibility`, and no other `//core` library does either (Bazel refuses an import a target's dependencies
  do not carry).
- **The product's test targets reach neither folder**: the closure of the product's test targets
  (`//core:product_test_targets_closure`, which leaves out the targets tagged `edge_test`) names no target of
  `//test-runner` or `//compatibility` (`tools/deps/CoreTestsReachNoTestMachineryTest`; it measures java_test and
  testonly java_binary targets: `//core:ladder_report`, a testonly java_run, still names the test runner's test library,
  a follow-up named by step 9's final audit, 2026-12-01). `//core:core_tests` is the
  product's tests alone; the edge's tests are `//core:edge_tests`, a suite of their own. The edge's tests that run a
  test body live in `compatibility/test-runner/src/test` (since 2026-11-30); `//core:core_edge_tests_lib` depends on no
  target of `//test-runner` or `//compatibility` (step 9's S6, 2026-11-30).
- **No shipped artifact carries the test runner or the harness**: `tools/deps/ShippedArtifactsHoldNoTestMachineryTest`,
  and every harness target is `testonly`.
- **The core's guards read the core alone; compatibility's guard target reads the whole system** (step 9's S6,
  2026-11-30). `//core:guardrails`, `//core:census` and the core's edge guard targets declare the core's sources and
  jars only (`//core:guard_reads` hands them to the other two targets), and no row of a core guard registers a
  test-runner or compatibility class or file. `//compatibility/test-runner:guardrails` reads every module's sources
  (`:system_sources`) and jars (`:system_product_jars`, `:system_edge_jars`) and runs: the rules whose subject is the
  test runner or compatibility (`SystemArchitectureTest`, and the guard classes that moved whole, among them
  `OneEqualityLedgerTest`, whose one number spans the product's and the test checker's comparison code); the core's
  generic architecture rules and its source guards with no such row, again, unchanged (`tests.bzl`,
  `GENERIC_ARCHITECTURE_RULES`, `SYSTEM_SOURCE_GUARDS`); and, for each core guard whose rows named one, a subclass
  that adds those rows and inherits every check (`System<Guard>`, rows read through one overridable method).
  `//test-runner:guardrails` runs three jar-reading guards over the test runner's jars
  (`-Dlegend.guard.subject=test-runner`). What still names the test machinery in the core's guards, by design: the
  wall that forbids reaching it (`theCoreReachesNoTestMachinery`) and the generic rules' package exemptions, the bans
  (the spellings, patterns and deleted mechanisms a scan must not find), `GuardSubject` (which leaves a test-runner
  class's row to its own run), `TestMachineryLedgerTest` (step 9's ledger of what must leave), and one planted class
  in the test runner's package name (`testexec.PlantedRunValue`), the wall's bite.

What is left of step 9 is in the plan's PROGRESS block.

## Pipeline — 11 steps, one driver

`com.legend.Compiler` (the planner, `//core:planner`) owns step ordering through J;
`com.legend.Execution` (the execution front door) runs a planned query on a
session (K). The planner's library has no execution dependency — planning never
touches a database (C2a, docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md);
a plan-only consumer depends on `//core:plan_side`. Every step is the same method
its own unit tests exercise; there is no orchestrator-only code path.

```
text                                                             [FRONTEND]
  A  lexer/            Lexer.tokenize                 text → TokenStream
  B  parser/           ElementParser.parse            tokens → ParsedModel
  C  parser/           SpecParser.parse               tokens → ValueSpecification
  D  compiler/         NameResolver.resolve           simple name → FQN
  E  normalizer/       ModelNormalizer.normalize      ParsedModel → NormalizedModel
  F  compiler/element/ PureModelContext.from          → TypedElement + ModelContext
  G  compiler/spec/    SpecCompiler                   spec + model → TypedSpec
  G½ compiler/spec/    UserCallInliner.inlineBody     TypedSpec → β-inlined TypedSpec
                                                                 [MIDEND]
  H  resolver/         StoreResolver.resolve          logical → physical TypedSpec
  I  lowering/         Lowerer.lower                  TypedSpec → sql.SqlQuery
                                                                 [BACKEND]
  J  sql/dialect/      SqlDialect.render              SqlQuery → SQL string
                                                                 [RUNTIME]
  K  exec/             PlanRunner.stream              a plan + a session → typed rows to a sink
                       result/                        (the writers spell each cell at the boundary)
```

**G½ runs on every execution path** — do not omit it when reasoning about the
pipeline.

**A second, user-facing phase vocabulary exists** and does not use letters:
`error/LegendCompileException.Phase` = `PARSE, RESOLVE, NORMALIZE, MODEL,
TYPE, MAPPING, LOWER, EXECUTE`. Note there is **no `RENDER`**. Every
user-visible error carries one of these eight.

### Entry points

| Method | Does | On error |
|---|---|---|
| `Compiler.compileModel(String)` | A→F | **STRICT** — first error aborts |
| `Compiler.buildModule(ParsedModel)` | A→F | **TOLERANT** — poison-don't-drop, returns a wall map |
| `Compiler.compileAllBodies(ctx)` | eager G over all bodies | **never throws**, returns walls |
| `Compiler.compileFailures(model, edition)` | A→F, then eager G over all bodies: a whole model, in the code's edition (legend-engine's routes read its text in legend-engine's grammar, `compileFailures(model, GrammarLevel.LEGEND_ENGINE, edition)`, as `compileModel(model, grammar)`: a lite extension refused in its words; the one-edition program's F02, 2026-12-03) | its errors as a list of typed failures: the first element error alone, else every body's; each `compilation/compile` route words them (lite's as its refusal record, legend-engine's in its own sentence, `edge.PureMessages`; the one-edition program's L7, 2026-12-03: until then the core took each door's words, `compileErrors`, which keeps lite's messages) |
| `Compiler.query(ctx, query)` | names + G, typed once → `TypedQuery` | STRICT |
| `TypedQuery.plan(runtime)` | G½ → J (also `.resultType`, `.expression`, `.target`; the lowering's own steps are the planner's, package-private in `planner/` since 2026-11-13 and 2026-11-14 (each named in the javadoc of `SystemArchitectureTest.thePlannersAreReachedByTheirListedEntriesAlone`); from outside the planner, the test planner and the lowering, a class (the root `Compiler` too, since 2026-11-14) reaches those packages by a listed entry point alone, by its full signature from its listed callers, default-deny, `ArchitectureTest.PLANNER_ENTRIES_ONLY`; `Compiler.lowerResolved` refuses an executeInDb's read inside itself) | STRICT — **the production seam** |
| `Execution.run(...)` | A→K: the query planned by its one planning entry (`TypedQuery.executionPlan`), the plan run by exec's product run (`ProductRun`), its rows written in the caller's `Output` (a format and a stream, data: the result library makes the writer from the plan; 2026-11-09); `Execution.runOnProjectDatabases` is the server's (pure/v1's execute) | STRICT — **the production seam** |
| `testdoor.TestExecution.facts(TypedQuery)` | a TEST BODY's facts, data (its effects, inline CSV seeds, verdicts and shape), stated by the test planner over the body as given, before any rewrite: the record its test plan carries, for a caller that chooses the body's session before it is planned (the PCT runner; C5-J, 2026-11-15). Plans, never runs: one planning call, refused inside a run | STRICT |
| `testdoor.TestExecution.runProgram(...)` | a TEST BODY planned whole by the test planner (`testplan/TestPlanner`; `testplan/BodyClass` names its class) into a test plan, which is data, and run by the test runner (`testexec/TestRunner`), its asserts judged at their verdict steps; a body the program road does not plan is refused by name (the walk was deleted 2026-11-06); the verdicts to a listener, the last statement's answer written in the caller's `Output` (data, the writer the result library's). Its halves `planBody`/`runBody` let a caller run a package's setups (`runFixture`) before a body; no fixture is provided between a body's halves (2026-11-10, census M9) | STRICT |

The old door (`Execution.execute*`, `executeResolved`, the query service's materialized `execute`, a materialized
`ExecutionResult` as a product answer) was deleted 2026-10-29 (the result boundary program's track D): a product
answer is a plan, written at the boundary; `docs/result-boundary-homework/probes/oldpath_census.py.txt` reads zero on every
old-door symbol (two named residues remain by the user's question D51 and by a shared name: `Fold.conformValueEgress`,
and MariaDB's own `floatLayout` literal helper; the Z audit, 2026-10-29).

`compileModel` and `buildModule` differ by **one argument**:
`NameResolver.resolve(parsed)` vs `resolve(parsed, walls)`. If you want every
error rather than the first, you want `buildModule`.

**The driver and judge packages are deleted (slice 5, 2026-11-09, docs/PLAN_AS_DATA_2026_11_07.md section 11).** A
test body is planned by `testplan/` (`TestPlanner`: the body's class, `BodyClass`; each assert planned by its judge's
planner, `HostAsserts`, `DatabaseAsserts`, `AgreementAsserts`; `BodyDriver` is what remains of the body's planning
environment) into a test plan, which is data (`testexecutionplan/`), and the plan is run by `testexec/` (`TestRunner`:
exec's program runner with the judges as its callback), which reaches no planning library. **The walk is deleted
(2026-11-06)**; a body no class admits, or whose judge's planner refuses an assert, is refused by name
(`NotImplementedException: the program road does not plan this body`, with its kinds and the class rule's reason).
The root package holds the public doors alone: `Compiler`, `TypedQuery`, `HeldModels` (the plan side, `//core:planner`),
`Execution` (the product's door, `//core:execution`). The test body's door, `TestExecution` and `ExecuteOptions`, is the
test runner's own package, `com.legend.testdoor` (`//test-runner:test_execution` since step 9's S5, 2026-11-30, and out
of the root package since its S11, the same day: the test runner -- the test planner, the test plan, the
test run, the test door and the Pure test runner -- lives in `test-runner/`, beside the core, and the tests' harness
under the compatibility rules in `compatibility/`); each door mints its run's one execution id (C's final audit, 2026-11-12); beside the doors, only the server's two host routes mint one, `PureV1Api.arrowPlan` and `jsonPlan`, for the run a host performs, which `jsonAnswer` reads back (`SystemArchitectureTest.theServersMintsAreItsHostDoorsAlone`; the final full audit, 2026-11-12). Each door method is one planning call and one run call (`SystemArchitectureTest.theDoorsOnlyCompose`,
`JavaEvalLedgerTest.theDoorsHoldNoLogic`); only the test door sees both halves of a test (`onlyTheDoorSeesBothHalves`),
and a class above the doors reaches each side through its public types alone (`onlyTheDoorsCompose`). The planner depends
on no execution class (`plannerIsExecutionFree`).

## Layer ownership (the contract)

| Layer | Owns | Forbidden |
|---|---|---|
| **Lexer** | text → tokens | anything else; it is JDK-only and stays that way |
| **ElementParser / SpecParser** | tokens → `model.PackageableElement`, `protocol.spec.ValueSpecification` | type info, semantic decisions |
| **NameResolver** | simple name → FQN over the parsed model | consulting the compiled model; type checking |
| **ModelNormalizer** | legacy mapping DSL → synthesized `FunctionDefinition`s | mutating the model; running after the typer |
| **PureModelContext** (phase F) | definitions → `TypedElement` in a `ModelContext` | type-checking bodies (that is G, on demand) |
| **SpecCompiler / Typer** | `ValueSpecification` + model → `TypedSpec`; resolves overloads; computes types and multiplicities | mutating `ModelContext`; emitting MIR |
| **StoreResolver** | logical `TypedSpec` → physical | re-running type checks |
| **Lowerer** | `TypedSpec` → `SqlQuery` | naming SQL functions; SQL syntax; importing a dialect; any `String` field encoding a SQL operation |
| **SqlDialect** | `SqlQuery` → SQL string | inferring types; rewriting HIR; consulting the model |
| **PlanRunner / the writers** | a plan + a session → typed rows; a cell's text at the boundary (`result/`) | everything above; a writer decides nothing (`WriterCarriageGuardTest`) |
| **The judges** (the test runner's `testplan/` and `testexec/`, in `test-runner/` since step 9's S5; `judge/` from D71, 2026-10-30, until slice 5, 2026-11-09) | a test body's verdict over typed rows: the host lattice, the grid compare, the canonical instruments, the verdict batch (the SQL-text replay referee is compatibility's, `compatibility/test-harness`) | sending a statement; reaching a connection; a product query's path (reachable from the verdict seam alone: `hostVerdictIsReachableOnlyFromTheVerdictSeam`) |

## Invariants

> **These numbers are load-bearing.** 31 javadoc sites under
> `core/src/main/java` cite them *by number* — "AGENTS.md invariant 4" appears
> 15 times alone. **Do not renumber.** Append new rules at the end.
>
> **Enforcement is marked honestly.** `[ENFORCED]` means a test fails if you
> break it. `[CONVENTION]` means the rule is real and expected but **nothing
> checks it** — breaking it will not turn anything red, so it is on you.

### 1. The frontend does ALL AST walking and typing `[CONVENTION]`

Two cooperating compilers:

- **Element compiler** (phase F — `compiler/element/PureModelContext.from`,
  plus `ModelBuilder` and `element/{ClassCompiler,FunctionCompiler,StoreCompiler}`):
  builds the typed model from parsed definitions.
- **Expression compiler** (phase G — `compiler/spec/SpecCompiler`, `Typer`,
  `InferenceKernel` and the per-construct checkers): type-checks
  `ValueSpecification` against the model and produces typed HIR.

Together they are the **single source of truth for types**:

- Every expression and every call MUST get a type.
- Every overload MUST resolve to a concrete signature.
- If a type is missing downstream, **the frontend has a bug — fix the
  frontend**, usually `Typer` or the relevant checker.

### 2. The Lowerer does no type inference `[CONVENTION]`

The Lowerer reads **annotated HIR** — structure from typed nodes, types from
the annotations.

It MUST NOT: infer or resolve types (no model lookups, no compatibility
checks); validate correctness; inspect HIR for **type** dispatch
(`instanceof CInteger` to pick a MIR shape); parse function names to guess
types; contain SQL syntax or SQL function names; import a dialect.

It MAY: read HIR structure (function names, parameters, lambda bodies, ColSpec
names, nesting); read type annotations; pattern-match typed HIR for
**structural** dispatch; use binding tables to map a resolved signature to a
typed MIR variant.

The Lowerer emits typed MIR records — never raw SQL, never SQL function names.

### 3. The dialect owns ALL SQL rendering `[CONVENTION]`

Type-name mapping, keyword spellings, function names, syntactic quirks, and
dialect-specific decompositions all live **here**, not in lowering.

**Core's render entry points are on one interface** (`core/src/main/java/com/legend/sql/dialect/SqlDialect.java`):

```java
String render(SqlQuery query);                       // a query as text: no bound parameters
RenderedStatement renderStatement(SqlQuery query);   // a query to execute with bound values: text + its ? parameters
String render(SqlDdl ddl);                           // a table's or schema's DDL
String render(SqlDml dml);                           // rows in, rows out
```

Base impl `AnsiSqlRenderer`. **A dialect writes SQL into ONE `SqlWriter`** (2026-10-08,
docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §10, "E"): text in order, and each bound parameter at the place its `?` is
written, so a statement's parameters are in placeholder order by construction. A render method writes and returns the
writer (so its dispatching switch stays an expression javac checks, below) — never a rendered string that a caller
pastes (a piece pasted twice would carry its parameter once); a method that only spells a name, a literal or a type
returns its text; a helper that wraps SQL it does not build takes or returns a `SqlWriter.Piece`, never that SQL's
text. E is complete (2026-10-09): every dialect writes all of a query, and DML's rows, into the writer; DDL spells only
names, types and keywords, so it is text. Never edit rendered SQL after it is written, at planning or at run: the
runner sends a plan's text as it is. Exec may do THREE things beyond that, and nothing else (`docs/TENET_CHARTER.md`
A3 says what and why; the user ratified the list, 2026-11-12):
(a) **keyed regions**: a dynamic pivot's columns are data, so the runner writes the plan's fragment once per key read
by the plan's first statement, each copy's key BOUND (`PlanRunner.expand`; the hosts' `expandKeyed`);
(b) **planned branches**: a test body's `if` whose sides hold asserts -- the database computes the Boolean, the runner
sends the named side's planned statements and never the other (a product `if` stays the database's `CASE`);
(c) **declared read-backs**: statements the plan's target declares, sent as written -- MariaDB's and MySQL's raised
error (a SELECT cannot raise our text there: `SIGNAL` runs only in a stored program, so the message waits in
`@legend_raise` and is read back after the failure, `SqlDialect.raiseReadBack`; D4, C2), and H2's settings, which the
DATABASE compares on a session lite did not open (`JdbcStatements.verifySettings`). A bound parameter is not an
exception. The per-execution trace comment `JdbcStatements.stamped`
wrote at run (D3) went with C1, 2026-11-12: the execution id is a bound value, S304. It is proven by type: a session's
statements take a `PlannedSql` and no `String`, minted only where a plan is read and by `expand`
(`ArchitectureTest.onlyThePlansReadersMintPlannedSql`, `aSessionsStatementsTakeNoText`; the C checkpoint's MUST-FIX 1,
2026-11-12), and witnessed at run on every road (`SentStatementsAreThePlansTest`; MongoDB's command,
`MongoDbPlanTest.theCommandSentIsThePlans_itsParametersBoundByTheLet`).
A run-time parameter's placeholder is typed by its DECLARED Pure type when the plan
is made, per database, as upstream's database extension writes its template (D1 of docs/GOALS_OF_RECORD_2026_11_07.md;
`SqlDialect`'s `parameterType`, a date or date-time bound as its text); the type hole that let the runner write a
value's type into the statement was deleted 2026-11-09 (the total wall's M2, P4). The legacy engine-text printers
(`EngineStyleH2`, `EngineStyleDB2`, `EngineStyleComposite`, which wrote legend-engine's own SQL spellings) were deleted
2026-11-19 (A2 of the compatibility program, stage A ratified by the user; CP-4: upstream's SQL text is never promised):
the compatibility routes print lite's own SQL through the edge's dialect (`PureText.dialect`), and a database lite has no
dialect for is refused by name.

> **If you have read otherwise:** `SQLDialect`, `SqlAggregate`, `SqlRelation`
> and legend-engine's three-render-method contract on that `SQLDialect` are **engine-only**. They do not exist
> in core. `WindowAggregate` exists in neither tree.

Dialects: `AnsiSqlRenderer` → `DuckDb`, `Postgres`, `SQLite`, `MariaDb` (→ `MySql`), `Trino`,
`ClickHouse`, `Snowflake`, `Databricks`, `BigQuery`, `MongoDb` (whose text is an aggregation pipeline, not SQL:
docs/MONGODB_PLAN_2026_10_16.md); `H2` (lite's one H2, 2.5.252; `H2Modern`, the second dialect a server's version
chose, went 2026-11-05 with every plan's server versions). `com.legend.database.Databases` constructs the
one a declared database type runs on; a compatibility door plans in the same dialects (`PureText.dialect`), H2's given
legend-engine's session settings as its connection's data (P8; census C03, L6). (Until 2026-12-02, its L2, the edge
subclassed every database's dialect; ten of them overrode nothing since A2. The last two went in L3 and L4 the same
day: H2's, and SQLite's, which wrote a Decimal's arithmetic as REAL where the product refuses it -- the user, that day:
"for sqlite try to be consistent with other dbs"; item 22 (4) of the one-edition plan of record.)

Render methods are switch **expressions** with **no `default ->` arm**, so
javac enforces exhaustiveness. When a dialect genuinely cannot express a
variant, the arm **throws** `UnsupportedOperationException` — that is still an
arm. `default ->` is not an acceptable substitute.

### 3a. The MIR is closed and pure data `[CONVENTION — dependency half ENFORCED]`

Sealed roots in `com.legend.sql` (15 files, ~1,743 LOC):

| Root | Variants |
|---|---|
| `SqlQuery` | `permits SqlSelect, SqlUnion, SqlWith` |
| `SqlSource` | 11 — `Pivot, SourceUrl, Table, Cte, VarSetPlaceholder, Dual, Subselect, Values, RawSql, Catalog, Join` (counted 2026-10-17) |
| `SqlExpr` | 45 — incl. `Lambda` (**not** `LambdaExpr`), `Call`, `Cast`, `WindowCall`, `SqlAgg.Reducer`, `Tagged` (a mixed selection's winner as a tag plus typed slots, 2026-10-23; recounted from the permits clause that day -- `RowJson` went 2026-10-20) |
| `SqlAgg` | carries `enum Fn` (~35) + `Reducer` |
| `SqlType` | `Scalar` enum, `Decimal(p,s)`, `Array`, `Map` |
| `DateFmt` | — |

- **No method on a MIR type returns SQL.** No `toSql()`, no `render()`.
- **No MIR type references a dialect.**
- **No MIR record has a `String` field encoding a SQL operation.** The single
  carve-out is `SqlExpr.Cast(expr, pureTypeName)` — a *Pure* type name mapped
  by the dialect. Pure type names are not SQL.
- **No `FunctionCall(String name, args)` catch-all in MIR.** Every operation is
  its own typed record. New native = new MIR variant + new render arm.
- **Lambdas live in MIR as data** — `SqlExpr.Lambda`. MIR never holds a Pure
  AST node.
- **New dialect = one class implementing `render(SqlQuery)`.** MIR does not change.

`ArchitectureTest`'s `sqlLayerIsStandalone` and `sqlLayerIsFullyStandalone` enforce that `sql/` depends on nothing else.
The "no `toSql()` / no SQL-encoding `String` field" half has **no test**.

> **A record named `FunctionCall` does exist** at
> `model/RelationalOperation.java:189` — the parsed `###Relational` dynaFunc
> node. That is not MIR and is fine.

**Stop signs** — if you are writing one of these, re-read this section:

- `record Foo(...) implements SqlExpr { String toSql(...) {...} }`
- a `FunctionCall("someFunc", args)` in a lowering
- `private static String mapXxxName(String pureName)` in a lowering
- `default ->` in a render method (add a real arm; throw if unsupported)
- `sealed interface ...` with no `permits` clause

### 4. NO FALLBACKS. NO DEFAULTING. `[CONVENTION]`

*The most-cited invariant in the codebase — 15 javadoc sites.*

- The **whole point** of the compiler is to catch mistakes early.
- If a type is unknown, **fail**. Do not guess, default, or fall back.
- If a binding is missing for a resolved overload, **throw** — never fall
  through to a stringly-typed catch-all.
- Every defaulting branch is a bug hiding behind a safety net.

### 5. Lazy loading of user packageable elements `[CONVENTION in core]`

Cross-project dependencies must not force-load the transitive graph.

- **Platform types** (everything in `builtin/Pure.java`) are always loaded and
  safe to classify eagerly.
- **User types** are referenced by FQN. `Type.ClassType("my::app::Person")` is
  an FQN in a typed wrapper; it does **not** imply the class is loaded.
- Structural access (`findProperty`, `isSubtype`, superclass walks) MUST go
  through `ModelContext.findClass` / `findEnum` / `findFunction` — the sole
  layer that owns load triggering.
- Long-lived fields hold **FQN strings**, never resolved element objects.
  `TypedClass.superClassFqns: List<String>` is the canonical example.
- Never walk a dependency graph by field access; go through `ModelContext`
  every step.

> **The two automated guards — `NoEagerTypeReferencesTest` and
> `NoEagerUserClassLoadsTest` — died with the engine module.** Core has
> **no lazy-loading enforcement at all**. If
> you break this in core, nothing turns red.

### 6. F must not trigger G `[CONVENTION]`

Function bodies stay as `ValueSpecification` inside `TypedFunction` and are
type-checked on demand. Compiling elements must not compile specs.

### 7. Store-only nodes must not escape their phase `[ENFORCED — runtime]`

`TypedGetAll` and `TypedUserCall` MUST NOT survive phase H.
`StoreResolver.assertNoStoreOnlyEscapees:220` walks every resolved statement
and throws, naming the construct; `StoreResolverTest` pins it. Likewise no
store-only node reaches the Lowerer — those are "resolver bug" walls.

### 8. The wall `[ENFORCED — ArchitectureTest, rule "THE WALL"]`

No `com.legend..` → `com.gs.legend..` dependency, ever. Also: no `util/`
package anywhere (`ArchitectureTest`, the `..util..` rule).

`ArchitectureTest` is mostly dependency-direction rules (37 tests as of
2026-09-29, including `staticFieldsAreFinal`); it asserts no sealedness,
record-ness, or exhaustiveness (plan W1.11 adds an exhaustiveness check).
Line numbers drift: search by rule name. It uses its own
numbering ("6g", "7a-c") that does **not** map to this list or to
`core/README.md`'s. Do not merge the numbering schemes.

> `core/README.md` has its **own** 12-invariant list, also cited by number from
> code (`TypedElement.java:11`, `Type.java:16` cite "core/README invariant 11").
> The two lists are separate. Do not merge or renumber either.

## Standing documents

**Current work: the build rebuild and the self-contained upgrade bump. Start at
`docs/build-inventory/program/START_HERE.md`** (the goal, the state, the rules, how to run
every check, one brief per remaining phase); the plan is `docs/REBUILD_PROGRAM_2026_10_06.md`
(its §0 says what the whole program is for). `docs/IN_FLIGHT.md` says who is working.
**The compiler rebuild (`docs/EXECUTION_PLAN_2026_09_26.md`) is parked since 2026-10-04**
(`docs/IN_FLIGHT.md`): do not follow its §0 checklist unless the user resumes it. Every deliberate difference from legend-pure/legend-engine is
a row of `docs/SEMANTICS_REGISTER.md`. Older plans and queues (PROGRAM_MAP,
ONE_PLATFORM_PLAN, END_TO_END_PLAN, OPEN_REGISTER, ENGINEERING_LOG's queue,
REAL_PLAN_2026_09_25) are history, not instructions.

The live process layer. None of it is reachable from any always-loaded file
otherwise, which is how it drifted:

| Doc | What it is |
|---|---|
| `docs/records/edition-homework/one-edition-BUILD-PLAN-2026-12-04.md` | **The one-edition program's design and build plan of record** (the user, 2026-12-04: "should wrap up measurements and get to actual real plan and execute for real"): the design on one screen, six builds in order with what makes each done (the SQL-text assert in its final form; one preparation in the planner; no plan or SQL text for tests; `PlanStyle`; the guard and the rules; the landing), the one decision the plan forks on, what the user is asked and when. The plan that is EXECUTED; its reasons are the clean-sheet page below, its evidence `spikes-2026-12-03/RESULTS.md` |
| `docs/records/engine-plan-generator-NOTE-2026-12-04.md` | **legend-engine's plan, generated by lite: where the code is** (the user, 2026-12-04: "we need a note to find the code when we want to fully flesh that out"): the product's generator (the legend-engine door's `generatePlan` route: one SQL node in legend-engine's plan JSON; how it works, what it does not do, how it is tested; no import), and the fuller, test-only generator the one-edition program deleted in its build 3, 2026-12-04 (class by class what it knew of legend-engine's multi-node plans, and the last commit that holds it). Read it before growing plan export or adding plan import |
| `docs/records/edition-homework/one-edition-CLEAN-SHEET-2026-12-04.md` | **The direction of the one-edition program, on one page** (the user, 2026-12-04: "Have we written down your whole clean sheet vision and explain so compaction does not lose it?"): the clean-sheet answer the user liked, word for word ("I like everything you explained here - I very much like the vision and the program/test view") -- two goals hide inside "compatibility" (upstream's programs, a product promise; upstream's test suites, our measure of fidelity), the five things a clean sheet builds, an extension point is fine if a product would have it anyway; the referee explained and its plan in four parts; the measurements; the user's rulings of that day in their words; what is proven and what is opinion. A DIRECTION, not rulings: this file's rules stand where the two differ |
| `docs/records/edition-homework/handoff-2026-12-03/START_HERE.md` | **Start here to continue the one-edition program from any account** (the user, 2026-12-03): the one-seam goal, the branches (PR #148, the step branch, batch A's scratch branch), batch A's state and what is left to land it, the order of work after it, how to run every check, the decisions waiting on the user, and the two independent audits of that day |
| `docs/records/edition-homework/WHAT-IS-LEFT-2026-11-30.md` | **What is left after step 8's part A, in one list, in order** (the user, 2026-11-30: "do we have it written down anywhere like this consolidated and detailed in English"): step 9, step 8's part B, the plan PR #141 landed with (its parts A to G), the decisions waiting on the user, and what is parked |
| `docs/records/edition-wrap-up-plan-2026-11-28.md` | **How the edition program is wrapped up** (the user, 2026-11-28): where each step stands, what is true today and what may not be claimed yet, the order of what is left (land 6B's slices, the doors, part 2, step 8 re-specified, step 9, step 10, `main`), and what makes a step done |
| `docs/records/edition-program-START-HERE-2026-11-25.md` | **Start here for the edition program** (the user's rulings of 2026-11-25; branches `claude/compat-b3-nufdlk` and `claude/compat-b2-nufdlk`): every piece of code carries an edition (`lite`, `pure`, `engine`) read only by the typer; the whole context for a session with none -- background, every approach tried and why it was rejected, the rulings verbatim, the measurements, the open decisions, the phases E0c-E7 step by step, how to run every check, the traps. The design is `docs/records/edition-design-2026-11-25.md`, the census `docs/records/edition-census-2026-11-25.md` |
| `docs/records/database-recheck-2026-11-26/START_HERE.md` | **Start here for lean SQL on every database** (the follow-up to Stage B; the user, 2026-11-26: "we should write down all the research and all the context and any artifacts so we can do it next as a follow up right after B is done"): researched, nothing built. Where each database's SQL blows up and why (a list written more than once per operation; ClickHouse's settings on every statement), fourteen fixes ranked with estimates, every "this database cannot" of ours checked against the vendor and the database, versions against the latest, the defects found, the probe programs, the rules a slice is held to |
| `docs/TOTAL_WALL_START_HERE_2026_11_11.md` | **Start here for the total-wall program** (branch `claude/total-wall`, the user's go of 2026-11-11): total plan/exec separation, phases A-F, then ONE PR. The orchestrator's handoff: every ruling, the state, what remains in order, the runbook (fast loop, lane rounds, audits, checkpoints), the sessions, and the templates for a fresh worker, lane round and audit |
| `docs/DATA_IN_THE_PLAN_2026_11_09.md` | **Data in the plan** (the user's go, 2026-11-09): data enters a database through a load and only a load -- a reference with a digest (never a machine path, never large rows), resolved, verified and delivered by exec, the delivery chosen at planning per database; today's 17 mechanisms each replaced and deleted (13) or bounded by a guard (4, not loads); the deletion census as the proof; slices L1-L8. Evidence: `docs/data-in-the-plan-homework/` |
| `docs/PLAN_AS_DATA_2026_11_07.md` | **Start here for P1's remaining work** (branch `claude/corpus-walk-deletion`, the user's rulings of 2026-11-08): a test body's run reads only its plan, which is data; two plan types; the judgments, failures and connection description as plan data; the edge's typed extension point; exec as the one walker with a callback; no `driver` package (`testplan`/`testexec` beside `planner`/`exec`); the guards that prove no code is in the plan; the order of work and its verification |
| `docs/PCT_CORE_CLOSEOUT_START_HERE_2026_11_06.md` | **Start here for the test-is-the-product program** (branch `claude/wizardly-dirac-rw6tim-seam`, PR #83): the state on 2026-11-06, the user's rulings, the concepts (the program road, the three judges, the runtime and exec walls, channels A and B), the roadmap from PCT and core at 100% through the corpus, the walk's deletion, the special-casing audit and lean SQL, the measurements and the lessons |
| `docs/build-inventory/program/START_HERE.md` | **Start here**: the build rebuild and the self-contained bump (the plan: `docs/REBUILD_PROGRAM_2026_10_06.md`) |
| `docs/PLAN_PATH_PROGRAM_2026_10_17.md` | **The plan path program** (the user, 2026-10-17): everything executes through a plan -- the types in the plan, the text carrier, both judges, the callers switched, the legacy executor deleted; its §0 the rulings, §7 the order, §9 the status |
| `docs/PLAN_AND_RESULT_MODEL_2026_10_18.md` | **The plan and the result** (ratified 2026-10-18): one plan record with three renderers, one result model that is a stream with sinks, per-row formatting, the typed session seam, the fast path's invariants; governs the program from step 7 |
| `docs/RESULT_BOUNDARY_START_HERE.md` | **The result boundary program, start here** (rewritten 2026-10-28 for a session from any account): the whole remaining roadmap in order with a brief per item (stage 1's S1.4 to S1.6; tracks B the body runner, T core's tests as the LEAN twin of PCT and the corpus, C the corpus on plans, D the deletions, L mixed lists, A Arrow, F open findings), the state with every commit, the rules, how to run every check, how to raise the lanes, the traps, the user's rulings verbatim; its evidence is `docs/result-boundary-homework/` (the audit, the code maps, the measurements, every probe's source); the program and its rulings are `docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md` (§8); its design is `docs/RESULTS_AND_RENDERERS_2026_10_22.md` |
| `docs/PLANNER_DRIVER_SEAM_PROGRAM_2026_10_30.md` | **The planner-driver seam program** (planned 2026-10-30, NOT ratified; the user rules on its §6 first): lite's execution model applied to the test body -- planned once as one `Sequence` the database executes, the verdict the database's (or the host judge's, D7), a shape the planner cannot know a step whose rows fill the next statement's regions (the `Keyed` pattern), the driver the runner plus the judges, the four probes retired shape by shape, step C's widenings reverted; its evidence `docs/planner-driver-seam-homework/` (the code measured; upstream read in the pinned sources as spec input, not as a model to copy) |
| `docs/EXECUTION_PLAN_2026_09_26.md` | The compiler rebuild's plan (rev H4): **parked since 2026-10-04**, reference until the user resumes it |
| `docs/SEMANTICS_REGISTER.md` | Every deliberate difference from the reference, with evidence |
| `docs/CORE_SQL_SIZE_2026_11_04.md` | **Core's SQL size, measured** (the user's question, 2026-11-03): 85% of core's SQL is the system metamodel's seed re-sent per test; the metamodel queries' 84K statements are the generic lowering's (no metamodel special case in lowering or SQL); where the metamodel IS special; the H2 OOM; what to do once the walkers and doors are gone (the user's order) |
| `docs/GATES.md` | The gate chain. **Read before claiming anything is green.** |
| `docs/CLOUD_SESSIONS.md` | Bazel in a Claude Code cloud session: GitHub archives refused (`tools/cloud-distdir.sh`), the disk allowance, root |
| `docs/ENGINEERING_LOG.md` | Standing tenets (its active queue is history; the plan above replaced it) |
| `docs/TENETS.md` | Eager-Knowledge / lazy-Work, the north star |
| `docs/WORLD_MAP.md` | Java vs Pure vs input: the three kinds of Pure code, the prelude, compare-not-compute, the decision procedure |
| `docs/AUDITS.md` | Audit index and reading order |
| `docs/CORPUS_BURNDOWN_HANDOFF.md` | History: the corpus burn-down program (paused; its ledger is Maven-era) |
| `docs/RELATIONAL_CORPUS.md` | History: the Maven-era corpus scoreboard (not regenerated by the Bazel chain; the roster files are the gate) |
| `docs/OUTSTANDING.md` | History: the Maven-era non-passing ledger (not regenerated) |

## The fast dev loop (the user, 2026-11-24: "write this down so we stick to this loop")

A full round is 1-2 hours and a corpus regeneration about 40 minutes; one Bazel run at a time per container. So:

1. **A failure goes through the narrowest runner first, never a full regeneration.** A corpus test:
   `bazel run //spec:corpus_one -- <duckdb|h2> <test fqn>` (about 2 minutes); a PCT or core test: its own
   target with `--test_filter`. Only when every failure of a round is fixed this way does the step regenerate.
2. **Probe, don't guess.** Where a fix depends on a shape you have not seen (a typed tree, a plan, a SQL text), print
   it once with a temporary debug line in the Bazel tree (never committed) and the narrow runner, then write the fix.
3. **Read the whole round before fixing anything.** Every failure of a round is read and grouped first; the fixes
   are made together; then ONE regeneration and ONE confirming round per step -- never a regeneration per fix.
4. **The cadence** (2026-11-24, docs/records/compat-b3-progress.md): a fast check after editing (the guards, the census,
   the touched packages: 5-15 minutes); one full round per step; one independent review per step, run beside the next
   work, its fixes in the next commit; the warm lanes only for a change a database could answer differently, and at
   milestones; CI at milestones through the pull request.
5. **While a run goes, do the next thing** (edit in another tree, write the record, prepare the next step) -- never
   wait idle, never start a second Bazel run.
6. **Never block on a run** (the user, 2026-11-25: "make sure we're not always blocking waiting for something in
   background to finish"). Start every long run in the background and let its completion post back; never hold a turn
   in a foreground wait loop (`until ...; sleep`) for a run to end. The one limit is one Bazel server per container:
   while it builds, the work is whatever needs no Bazel -- code, test fixes, records, reviews.

## The fast setup: who does what, all at once (the user, 2026-11-25)

The loop above says what one session does. This is how the work is spread so nothing waits on anything else. The
user's words: "we have to go much much much much much faster"; "very fast loops and then at end of a big chunk or big
step or big milestone do in parallel round of testing, independent audit, update a PR so CI can run in parallel early,
and the subset of the manual tests and heavy tests in subagent or another session, and use the warm lanes"; "when run
long things here run them in background so you can parallelize to do research or other read-only work so we not
sitting idle". Tried on the edition program's step 1 (2026-11-25): a database lane went from nothing to its report in
about 30 minutes.

**Who does what:**

| Work | Where | Model |
|---|---|---|
| Design, code, the fast test loop | the working session (the best code and reasoning stay here) | the session's own |
| Research and other read-only work while a run goes | subagents | Opus 5.5 |
| Independent audits | subagents, given the diff and the rules, never the author's conclusion | Opus 5.5 at high effort; xhigh before a landing |
| Full rounds, the local gate, heavy and manual tests | a new session for each big step | Opus 5.5 at medium effort |
| The server and cloud database lanes | one new session per group of databases, measure only | Opus 5.5 at medium effort |

**What judges a change** is the tests' answers (core, PCT, the relational corpus, the stress corpus) and the product's
SQL size pins, which may only go down. SQL text staying the same is not a goal, and no harness is built to check it.

**For every small change, in the working session (minutes):** compile, then run only what exercises it: one test
class (`--test_filter`), one corpus test (`bazel run //spec:corpus_one -- <duckdb|h2> <test>`), one PCT suite.
No full round and no regeneration for a small change.

**At the end of each big step, all of these at once:**
1. the full round and `//gates:local` in a new session, so the working session's one Bazel stays free;
2. an independent audit of the step's diff;
3. a push to the pull request's branch, so CI runs on every operating system;
4. the heavy and manual lanes in another session;
5. a round on the database lanes.

**Every database lane, every major change** (the user, 2026-11-27: "Have to run the lanes always when making major
changes"): the embedded-server lanes, the cloud lanes and the heavy run (the local gate and the relational corpus) are
started for each big step without asking, and run again after the fixes its checks bring. Saving tokens is no reason
to leave one out.

**No check twice** (the user, 2026-11-27: "do we need to remember to only run the subset of heavy and manual that we
need/doesnt overlap with other stuff running?"; and, the same day, of lanes started before the code was final: "Don't
start all the work if it's not done that mean we have to do it again"). The outside runs start once, on the FINAL
commit: after the working session's own round and the audit of the last fixes are in and fixed. And each check has
one runner:
- **CI on the pull request** (`gate.yml`; the CI clean sheet, 2026-12-07, `docs/records/ci-clean-sheet-2026-12-07/PLAN.md`
  §14) holds every per-push lane (`gates/BUILD.bazel`, `lanes`: the product build, core, the guards, both corpora, PCT on
  DuckDB, H2 and Postgres (channel A), channel B on DuckDB, parser equivalence, stress, the warehouse, DataCube, the UI)
  on LINUX, as shards packed by measured time (`tools/ci/shards.json`, repacked by `tools/ci/repack.sh`; a new test in a
  lane fails `//tools/ci:shards_test` until repacked), with the numerics-sensitive lanes on Linux arm64 too. Test
  results are cached (an unchanged test answers from BuildBuddy). macOS, Windows and Linux arm run nightly, and the
  label `run-platforms` adds them to a PR; PRs never read the night (the simple nightly, 2026-12-09:
  `docs/records/ci-clean-sheet-2026-12-07/NIGHTLY-SIMPLE.md`). **The nightly** (`nightly.yml`, started daily by the
  clock, GitHub's 06:41 and 09:47 UTC schedules its backups) runs everything afresh on every platform, the heavy groups
  and the cloud databases, and fills the cache the PRs read; its failures go to its issue and to the PRs merged since
  the night before. A target red on main is on `tools/ci/nightly_known_red.txt`: people add and remove its entries.
  With CI running, NO session reruns the local gate, the corpus or the stress suites; a red CI job is reproduced
  alone, by the session that will fix it.
- **The database lanes** hold what CI cannot: PCT's two channels on the databases with no per-push lane (channel B alone
  on Postgres), and each database's own manual tests the change can touch (the time-series replays on ClickHouse,
  Postgres and Snowflake when the library's text moved; MongoDB's plan test).
- **The heavy session** holds only the manual tests left over that the change can touch (`gates/BUILD.bazel`, `heavy`:
  lite's own PCT channel A, channel B on H2, channel B twice). Measurements, benchmarks and probes that judge nothing
  are not run for a landing.
- **The working session** runs its focused round before the push (it overlaps CI's Linux lanes on purpose: a push that
  is red on something a local run shows wastes a CI cycle) and the equality measure.

The working session goes on to the next step meanwhile. What the checks find is fixed in the next commit. Every test
whose answer moves and every new difference from legend-engine is gathered and brought to the user at the end of the
step, with its register row.

**While a run goes in the working session:**
- it runs in the background and its completion posts back (rule 6 above: never a foreground wait loop);
- code for the next step is written in a second worktree (`git worktree add <dir> <branch>`), because a tree Bazel is
  building must not be edited; it is merged into the build tree when Bazel is free;
- research for the steps ahead goes to subagents: an inventory of the guards a draft will trip, a sheet of the rows to
  add with upstream's own text beside lite's, the list of tests that will judge a change.

**Scratch branches** (the user, 2026-11-26: "Def can push to scratch branches or make any number of branches you
need without my permission"): a session may create and push any number of scratch branches (`claude/...`) without
asking: work in progress for a worker session to build or measure, a backup of an edit tree, a worker's own results.
So the pull request's branch carries verified work only, and a push to it is a deliberate CI run. Never `main`, and
never a merge of a pull request, without the user's word (below).

**Starting a session** (`create_session`): the environment **Legend Dev** (it sets `DB_AWS_ACCESS_KEY_ID` and
`DB_AWS_SECRET_ACCESS_KEY`, which the cloud lanes need), `model` Opus, `effort` medium, `source_url` this repository,
`source_revision` the branch under test, and a prompt that says: measure only (no tracked file edited, no commit, no
push, no pull request); one Bazel at a time, long runs in the background; what to read (`docs/CLOUD_SESSIONS.md`); the
setup command; the commits to compare; exactly what to report; and to send the report to the orchestrator's session
with `send_message`, then stay available with its logs and its warm Bazel. The reply arrives as a notification.

**The database lanes,** one session each (two or three embedded servers fit a container):

| Lane | Targets (`//pct:pct_<name>` is channel A, `//pct:pct_channel_b_<name>` channel B) | Needs |
|---|---|---|
| Postgres, Trino | `postgres`, `trino` | Postgres run unprivileged (`tools/postgres/as_unprivileged.sh`) |
| MariaDB, MySQL, ClickHouse | `mariadb`, `mysql`, `clickhouse` | nothing |
| SQLite, MongoDB | `sqlite`; `mongodb` (channel A only) | nothing |
| Databricks | `databricks` | credentials |
| Snowflake | `snowflake` | credentials |
| BigQuery | `bigquery` | credentials |

A lane's setup: `export PATH=/root/.local/bin:$PATH; tools/cloud-distdir.sh <its targets>` (about 8 minutes cold). A
cloud lane also needs, in `~/.bazelrc`, `test --test_env=JAVA_TOOL_OPTIONS --test_env=HTTPS_PROXY
--test_env=https_proxy --test_env=NO_PROXY --test_env=no_proxy`, and its credentials:
`tools/cloud-lane-credentials.sh <database>`, then `export LEGENDLITE_PCT_CLOUD_PROPERTIES=$HOME/.legendlite/cloud-pct.properties`.
The script holds no secret: it reads the two environment variables and fetches the database's secret; nobody pastes a
key into a session, a message or the repository. A lane runs each suite with
`bazel test //pct:pct_<name> --keep_going --test_timeout=3600 --cache_test_results=no` and keeps each suite's
`test.log` per commit in its scratchpad, so a later round compares test by test without re-running the base. Its first
round is a baseline: a lane's value is its history.

**Measured (2026-11-25, the Databricks lane, 4 cores):** setup 8 minutes, credentials under a second, a cold build 1
minute, channel A about 5 minutes and channel B about 4 a commit. In the working session a full round is 1.5 to 2
hours and the local gate another 30 minutes, which is why neither runs there for a small change.

**Traps:**
- At Bazel's default concurrency the container's memory limit kills a heavy test now and then (its log ends mid-run,
  the summary says `Killed`): rerun it alone, and give a round `--jobs=3 --local_test_jobs=2`.
- Fourteen targets fail only because the container runs as root (the Postgres-backed tests,
  `//core:is_numeric_probe_test`, `//datacube:verify_app_test`): rerun them through
  `tools/postgres/as_unprivileged.sh` before calling one a regression.
- A golden regenerated at the end of a step can carry a line that is not that step's: read every regenerated diff
  against what the step predicted, and run the odd test alone on the base to see whether it had moved before.
- A session in another account cannot be reached with `get_session` or `send_message`; its work reaches this one only
  through a pushed branch.

## Pushing to main

Sessions may push to `main` directly (decision D17 of `docs/BAZEL_FIRST_CLASS_WORKPLAN_2026_10_03.md`, the
fast loop), on three conditions. `main`'s ruleset (applied with P0-14) blocks direct pushes from everyone
except the repository owner, and sessions run as the owner, so these conditions are kept by convention, not
by GitHub:

1. **The local gate is green.** Rebase onto the latest `origin/main`, then
   `bazel test --lockfile_mode=error //gates:local` (CI's lock check: a `MODULE.bazel` edit without its lock
   fails here, not in CI); push only if it passes. Say so in the commit message ("local gate: //gates:local
   green"). It is lighter than CI: the heavy lanes and `bazel build //...` run there only.
2. **(Retired 2026-12-07, kept so the numbering holds.)** Windows-sensitive changes went through a PR by
   `.github/CODEOWNERS`, suspended since 2026-10-04; the user deleted CODEOWNERS ("we can completely remove that is not a
   real thing", the CI clean sheet, 2026-12-07). The Windows guard is the nightly (above), and `run-platforms` on a PR. A change
   large enough to need an independent review still goes through a PR (`.github/pull_request_template.md`).
3. **Revert on red.** After a push, watch `main`'s CI. If it goes red, revert your own commit at once, then fix
   it in a PR. Tell the user either way.

**The build rebuild program lands without PRs** (the user, 2026-10-06): an audit, the local gate, one full CI run on
the branch, then that exact commit pushed to `main` (`docs/build-inventory/program/START_HERE.md` §4). Whether other
work keeps a PR path is open (`docs/build-inventory/program/PHASE_8.md` OD-9).

**No session pushes to `main` without the user's explicit word, in that session (the user, 2026-10-26, after the
plan path branch's 170-commit landing went straight to `main` on the strength of the rules above, turned 15 CI lanes
red, and was reverted and reset).** The three conditions are necessary, never sufficient: a session that has met them
says so and asks; a ratified plan that names a landing is not the go. A landing of more than one change (a long-lived
branch, a merge of `main` carried back) goes through a PR whatever the rules above say, so CI runs on every OS before
it lands: the local gate does not cover Windows, arm, macOS, the corpus lanes or the product build, and the branch had
never run CI. Decision D17's fast loop stays for one small change the user asked to land. A revert, a reset or a
force push of `main` is likewise the user's call, never a session's own.

A documentation-only PR gets no gate run (`gate.yml`'s `paths-ignore`), so `gates green` never reports on it:
the owner merges it by bypass.

## Common mistakes (don't repeat)

1. **`(int) longValue`** — boxed `Long` cannot raw-cast to `int`. Use `.intValue()`.
2. **Hardcoding SQL in lowering** — emit a typed MIR variant; the dialect renders it.
3. **Naming SQL functions in lowering** — no `FunctionCall("name", args)`.
4. **`String mapXxxName(String pureName)` helpers in lowering** — the smoking
   gun of stringly-typed dispatch leaking SQL into the wrong layer.
5. **Adding a normalization instead of fixing the root cause.**
6. **Adding fallbacks or defaults** — fail loudly; fix the compiler.
7. **"Fixing" a fallback by changing what it defaults to** — if a default
   branch is being hit: (a) make it throw, (b) find why the upstream layer
   produced nothing, (c) fix that layer. The fallback existing is the bug.
8. **`default ->` in a render method** — add the missing arm.
9. **Type inference in the Lowerer** — it reads types, never infers them.
10. **Making the compiler lenient on missing model elements** — it MUST throw
    if a referenced class, property or type is absent. If a test fails because
    a class is not found, **fix the test's model setup**. Never degrade silently.
11. **(Retired with Maven, 2026-09-22 — kept so the numbering holds.)** Under
    Maven, `mvn -pl <module> test` resolved `legend-lite-core` from `~/.m2`, not
    the reactor, and silently tested a stale jar. Bazel builds every dependency
    from source on every `bazel test`; there is no installed jar to go stale. The
    lesson that remains: a gate result is only about the target that produced it
    — `bazel test //...` for the whole chain (docs/GATES.md).
12. **"H2 has no lists" (the user, 2026-11-28: "h2 can do lists, we have to change wherever it says it can't bc
    every single session keeps getting this wrong").** H2 2.5 HAS arrays: a literal, an element by position, its
    size, membership, concatenation, a slice, `ARRAY_AGG` with an order and a filter, `UNNEST` of a constant array
    (with its ordinal), arrays of rows and of arrays (run: `docs/records/database-recheck-2026-11-26/h2-arrays-run-2026-11-28.md`).
    What H2 lacks is `LATERAL` and an `UNNEST` of ANOTHER table's column; a row's array is still read by position
    over `SYSTEM_RANGE`. The refusal `... reached a dialect without a list encoding` on H2 is LITE'S dialect not
    writing the operation yet (`sql/dialect/H2.java`, `listCall`; the fix is researched as D7 of
    `docs/records/database-recheck-2026-11-26/START_HERE.md`). Never write "H2 cannot" for a list: write "lite's H2
    dialect does not write it yet", and never design around it as if it were H2's limit.
