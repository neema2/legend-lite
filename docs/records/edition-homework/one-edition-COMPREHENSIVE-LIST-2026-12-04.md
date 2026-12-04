# The one-edition program: everything that must be fixed, deleted or untangled (2026-12-04)

*The user, 2026-12-04: "My list was indicative not complete. Please step back and figure out comprehensive list of
things we need to fix or delete or untangle for this program to be a success." This page is that list. It is NOT
written from a session's memory: six independent read-only sweeps of the tree (`sweep-2026-12-04/A` to `F`, each a
different lens), the library census (`library-census-2026-12-04/`), the builds' audits, and one full test run. It
REPLACES section 2 of the close-out plan of the same day, which a sweep of the program's own documents found to miss
38 of 56 items the program had already written down.*

*The numbers are the sweeps' first passes (read and grep, nothing built); each item names the file that holds its
detail. The goal they are measured against: THE CORE AND THE TEST RUNNER CAN BE READ WITHOUT KNOWING COMPATIBILITY
EXISTS; a difference by who is asking lives in a few ruled places; a guard proves it; nothing is red or pending.*

## 1. Meaning: the edition is not confined to the type-checker (sweeps A, C, E)

| # | What | Size | Done when |
|---|---|---|---|
| 1.1 | Edition code runs AFTER the type-checker: `OutsideAStoreQuery` is called from the resolver and the inliner, `OfTheDatabase` from the planner (`BodyPlanner:75`) | 37 read sites in the core, 54 in the system (the edition-reads ledgers) | Nothing after the type-checker imports the edition package; both ledgers read zero and become a zero rule |
| 1.2 | `platform.Feature` (legend-engine's execution flags) is carried through the planner, `Execution`, `TypedQuery` | 4 carriers | Out of everything after the type-checker, held by a guard (the rules of record already require it) |
| 1.3 | Functions that exist only for legend-pure's and legend-engine's editions live in the core's catalog and lowering: 69 in `Pure.Lite` (`...AsTheDatabase`, `...AsWritten`, `dateTimeTextAsPure`, ...), the comparison table `Comparisons.doors()`, `lowering/AsWritten` ("the rules of the compatibility doors' comparison functions"), `PureTexts`, `planner/Placement` ("as legend-engine places it") | about 15 files, 1,500 lines; 314 lines of the doors' comparison rules in the lowering | Each is a ruled product function with a product name and product documentation, or it lives in its edition's library (section 2) |
| 1.4 | The edition's choice made outside the edition package: `TypedQuery.unchecked()` (public; its one caller is PCT's route) picks legend-pure's comparison rule; the plan carries an equality name that selects how the host judge compares | 2 mechanisms | The type-checker alone chooses; the plan carries no name that selects a comparison |
| 1.5 | legend-engine's GRAMMAR is a mode of the core's parser | 111 references in 27 parser files, 29 branches; the door-switch registry holds two entries where `AGENTS.md` says one | One product grammar; legend-engine's door refuses lite-only syntax itself; or the user rules the grammar part of the code's edition |
| 1.6 | Where a project DECLARES its edition and grammar; a test of every edition row in every edition, and of a lite project depending on a legend-engine project | not built | Built and tested |
| 1.7 | Open questions of meaning: an Integer and a Float of one value at legend-engine's door (the plan of record's item 28); the chained model-to-model filter's placement; the census's defects F06, F07, F10, F13, F15 | 7 | Each ruled or fixed |

## 2. The library: compatibility's vocabulary lives in the core (the census; sweeps A, B)

| # | What | Size | Done when |
|---|---|---|---|
| 2.1 | ONE built-in library for every edition; its generator pulls in every class the core's Java names (the edge's included), every legend-engine profile and the types of its native signatures | 687 declarations, 240 from legend-engine; of 551 types 156 upstream-only, 36 unsure | The core's library is the language and the product; an edition's vocabulary is a library the edge supplies; the generator does not read the edge |
| 2.2 | legend-engine's functions and machinery in the catalog: plan, SQL and DDL text, raw database effects, test set-ups, plan and routing wrappers; `EngineHandlers` and its table, `Subsumed`, `PlatformPure`'s engine machinery, 66 natives declared and not implemented | about 41 names (66 overloads) of 1,020; 142 engine handlers | They belong to legend-engine's library; the core's catalog names none |
| 2.3 | The core NAMES upstream's concepts in code, mostly to refuse them or read through them | 446 literals in 78 files (222 legend-engine API names); 107 refusal or read-through sites in 33 files; one refusal named in 14 files | Lite's edition does not have the names; one mechanism refuses an unknown name |
| 2.4 | legend-engine's test asserts recognised BY NAME in the core and the test planner (`assertEqualsH2Compatible`, `ASSERT_SAME_SQL`, the dual golden) | `PlatformTypes`, `AssertVerdicts` | Recognised at the door alone (build 1 was meant to finish this and did not) |
| 2.5 | Upstream's spellings pinned in the core (`TDSNull` eleven times; legend-engine's H2 lexicon in the product's H2 dialect) | 56 pinned spellings | Each at the presenter or in connection data, or ruled a product spelling |
| 2.6 | The system store's tables and functions that are upstream's alone: seven plan tables nothing fills, one primary-key table, four functions; the lineage and reflection tables unsure | 8 to 12 of 33 tables | Deleted or moved with 2.1 |
| 2.7 | Walled bodies of the standard library | 28 walls; 14 carry an open decision in their own reason; 26 cite no register row | Each ruled with a register row, or gone with 2.2 |
| 2.8 | No guard gives a declaration, a table or a native an OWNER | none | A guard that fails on an upstream-only one in the core |

## 3. The planner and the doors: who is asking still reaches the product (sweeps A, C, D)

| # | What | Size | Done when |
|---|---|---|---|
| 3.1 | "Is this a test body?" in the product's planner: `ProgramKinds.answersAsATest`, `ownsItsTarget`, a nullable target; `answersAsATest` changes the ANSWER (an empty constant; a handle answered where it is refused) | 13 reads in `PlanMaker` | The planner plans a program one way; what a test needs is a program the test planner writes |
| 3.2 | `PlanningOptions.catalogPreloaded`, set by the corpus's harness alone, read by the product's planner | 1 flag | Deleted, or the product's own option with a product caller |
| 3.3 | The SQL writer is a hook: the harness's two dialect subclasses, the writers' entry threaded through about 30 planner signatures, a class-identity test in `PlanMaker` | 4 hook types, 1 entry | Setup text read into typed tables and rows at the door; the subclasses, the entry and the pattern translator deleted |
| 3.4 | Nodes only a compatibility door writes sit in the compiler's typed tree (`TypedPrinted`, `TypedJudgedAtEdge`), and the core's lowerer, order analysis and effect analysis branch on them | 16 type checks; `OrderView` answers "order defined" for one | The user rules them the door's two ruled notes, or they leave the core's tree |
| 3.5 | Flags the edge sets: the grammar level (2), the composer's layout (3), the session policy, the test-data constant, `nonExecutable` | 8 | Each deleted, moved into the type-checker, or ruled |
| 3.6 | "What am I" methods, named do-nothing or product objects chosen by name, function values handed across | 3 methods; 13 singletons (one dead); 13 function-typed doors | Each deleted with its hook or shown to choose nothing |
| 3.7 | Environment switches and tolerant modes in the product: one turns an invariant from a throw into print-and-continue; a nullable parse sink switches strict to tolerant for the harness; a plan round-trip property | 21 debug switches in core main; the census of them cannot fail | Deleted, or product options with product callers; the census a real ceiling |
| 3.8 | A probe left in the compiler: `DecisionProbe`, bound only by a class nothing calls; its javadoc says "deleted at step 4" | 33 hook calls, 410 lines | Deleted |
| 3.9 | Catches that absorb an upstream shape: a compile error turned into null for "a corpus class"; a dialect capability turned into null; error codes that encode "upstream raises this at run" | 3 real, 13 unsure sites; 33 and 31 broad catches; 32 fallbacks | Each a refusal by name or the product's own rule |
| 3.10 | Door gaps: setup SQL on a runtime handed to `execute` is dropped silently; the test-data route builds its own SQL and re-parses the product's text; legend-engine's route writes parameters into the statement; a plan executed with values worded as a ruled refusal; the WebAssembly engine module's lite query-plan route plans against the PROJECT's database (built and seeded from the model) while the tab's own export plans against the runtime's: one request, two targets | 6 | Each fixed or refused by name |
| 3.11 | `testdatagen` is reached only through the edge's routes and the test runner | 5 files, 2,609 lines | Ruled a product feature with a product door, or moved to the edge |

## 4. The test runner knows compatibility (sweeps A, B, C, D, E)

| # | What | Size | Done when |
|---|---|---|---|
| 4.1 | Whole classes that are compatibility's by content: the referee's copy, the seed SQL forms, the upstream plans, the edge's ledger, run and hearing, the extension and its codec, the printed answer, the audience | 15 classes, about 1,330 lines | The test runner has one product extension point at an assert; the rest is in compatibility |
| 4.2 | The referee inside the test planner and run: every DDL rendered a second time for a reference H2 on every session; referee copies of seeds; "do you record?" branched on at eight sites; about 42 edge references in the run | about 250 more lines | The test runner names no referee |
| 4.3 | Referee reporting in product types: the listener's `refereed`, the result's `refereeMatched`, a label compared with "MATCH" | 4 | Compatibility's own report |
| 4.4 | A measurement instrument in the verdict path (`CanonicalForm`, `CanonicalDivergence`) | 610 lines | Deleted, or a harness's |
| 4.5 | The test checker still decides things in Java (the earlier remaining-work list's B1 to B9: the verdict-only lane, `isDecided`, `ValueBridge`, H2's Java functions, `SideOrdinal`) | 9 | The checker reads the product's answer and decides nothing |
| 4.6 | The core's contract with the test runner | 1,368 members called directly (the stated target about 360); 253 test-only units (target 0) | A designed public surface, one entry a feature; the ledger at its target |
| 4.7 | Left from step 9: the let frames (`FrameCtePlanner`); `//core:ladder_report` depending on the test runner | 2 | Done |
| 4.8 | Options only compatibility sets (`edge`, `style`, `judges`, `upstreamPlans`) | 4 | Gone with 4.1 |

## 5. One comparison code (sweeps B, D, E)

| # | What | Size | Done when |
|---|---|---|---|
| 5.1 | The ledger of comparison code is red | 12,112 against 12,070 | Down by deletion |
| 5.2 | "Two codes still" in the product (whole sides; single values) and the finish table's zero counts; six guards "to build" | the one-equality burndown's parts A to E | One comparison code, its guards built |
| 5.3 | Other comparisons outside the host judge: the corpus's referee check, a JSON equality, a host-forms helper, the canonical forms, a row comparison with its own tie search, the SQL-text referee's | about 1,700 lines and the referee's | The host judge is the one Java comparison |

## 6. The edge and compatibility code itself (sweep D; step 8's burndown)

| # | What | Size | Done when |
|---|---|---|---|
| 6.1 | Test-only code ships in the product's jar: seven edge classes called only by the test machinery (one called by nothing); more reachable only through a test-side boolean | 692 lines; about 1,400 more (inferred) | The edge holds only what a shipped route reaches |
| 6.2 | Running a legend-engine user's tests is ruled a product feature (D12) and is built test-only | about 3,290 lines | It ships, or the ruling is reworded: the user's |
| 6.3 | Second implementations: two legend-pure date printers; JSON rewritten by scanning text; three CSV splitters; a route parsing the product's own text; a second let-liveness analysis in the SQL-text door; two JSON libraries; a second seed renderer; a plan replay | about 10 | One of each |
| 6.4 | Java that computes values at the edge beyond the three ruled exceptions | 5 classes; the Java-evaluation ledgers hold 1,882 lines in the core and 7,183 in the system | Re-spelling only |
| 6.5 | The print rule's own list (step 8's burndown and its round 2); legend-engine's result frame written twice | about 25 lines unstruck | Struck |
| 6.6 | Dead code and comment graveyards: dead members; four "dead" data rows promised deleted on 2026-11-18; ledger rows pinned at zero; 23 of 75 files more than a third history comments | listed in D | Deleted |
| 6.7 | Product members only the edge calls, classed "an API the edge reads" and counted nowhere | 88 | Each moved to the edge or justified as product API, and counted |

## 7. The proof: guards (sweeps B, E, F; the guard's two audits)

| # | What | Size | Done when |
|---|---|---|---|
| 7.1 | The amended one-seam finish line has NO merged guard; the new guard's definition is open (places, layers, the wrapper rule) | the scoreboard, unmerged | Merged as a ratchet; the proof when the user rules the allowed list |
| 7.2 | The guards do not read everything that ships: the WebAssembly module's product package, its edge and the native library reach only a few rules (all 28 generic architecture rules, the hook rulings, the mode census and the edge-only members guard are blind to them); nine classes of `wasm/.../conformance` and the native edge are read by no guard; the PCT and corpus harnesses are outside the one-seam measure | `sweep-2026-12-04/G-guards-scope.md` | Every shipped module and every harness in scope of the rules that apply to it |
| 7.3 | Rules without their guard: the six tenets ("B5's guards" never landed); lazy loading; "the core collects no answer"; asserts as a product feature; the text rule; step 10 (a guard for every "convention until" rule) never started | 6 and a step | Each guarded or struck |
| 7.4 | Hollow guards: a census that only reports; a coverage floor lowered from 100 to 10 in a day; a bite test that cannot fail; three empty ruled lists; a census row that says deleted for a thing that grew; an admit rule that is class-level | 11 named in B and F | Each bites |
| 7.5 | "Pending the user's word" marks; "INTERIM" pins left by batch A | 55 in 25 guard files and 3 in main code; 28 in 10 files | Zero |
| 7.6 | The original census: rows relabelled, not deleted | 2 to go, 5 "harness hooks", 11 "kept" (the grammar level and the judge mode among them) | Each deleted or on the ruled list |
| 7.7 | Known debt the guards hold in all | about 600 named rows in about 60 guards, 70% compatibility's | Burned down with the items above |

## 8. Tests and records (sweep F; the full run)

| # | What | Size | Done when |
|---|---|---|---|
| 8.1 | Red on the working branch | the full run of 2026-12-04 lists them (section 11) | Zero |
| 8.2 | Corpus rosters stale; moved verdicts not ruled | 10 newly pass (7 on zero rows); 5 to "not offered" (one unruled); 3 more change kind; 6 newly refused by name; about 170 messages a lane | Ruled, regenerated once |
| 8.3 | The fail rosters carry no reason a test; the reasons for one batch sit on another branch | 279 and 414 failing; 37 accepted rows cite no register row | Every failing test has a recorded reason; every accepted one a ruled row |
| 8.4 | Tests that pass on nothing: an empty match against an empty match | 114 a lane, 75 with no other assert | Ruled, or given data |
| 8.5 | The register: rows naming no ruling; provisional, pending and drafted rows; rows citing deleted code; differences the builds made with no row | 61 of 289; 49; at least 4; 7 | Every row ruled and true |
| 8.6 | Weak tests named by the audits and not known fixed; silent skips; no guard that a test file of the test runner or the harness is registered | listed in F | Fixed |
| 8.7 | PCT: wrong answers pinned as "expected"; expected failures citing no register row | 49; about 536 of 583 | The user's scope (section 10) |

## 9. Documents and rules (sweeps A, E)

| # | What | Size | Done when |
|---|---|---|---|
| 9.1 | `AGENTS.md` is stale: "Current work" names a program that ended; it cites deleted things as live; the goal's table has a row for a deleted seam; the switch registry's count is wrong | 6 identifiers, 4 sentences, 1 section | True, on the user's word |
| 9.2 | Other pages that would mislead the next session (`GATES.md`, the handoff, three superseded "what is left" pages, `IN_FLIGHT.md`) | 7 | Superseded pages marked; live ones true |
| 9.3 | Decisions waiting on the user across ALL the program's pages, the oldest from 2026-11-25 | 13 groups | Each ruled or withdrawn |
| 9.4 | The core's and the test runner's COMMENTS explain the code by compatibility | 6,352 mentions in 776 of 1,138 files | Product documentation; history in the records |
| 9.5 | Scratch branches left by the program | to be listed | Deleted by the owner |

## 10. Scope: what the user is asked to rule IN or OUT

Earlier pages labelled these "after this program". The user's rule is that nothing is deferred, so each is IN unless
the user rules it out:
- the rest of ONE EQUALITY (5.2);
- the test runner's designed public surface (4.6);
- step 8's round 2 (6.5);
- stateless dialects (needed before 3.3's entry can be plain data);
- step 10's guards (7.3);
- PCT's pinned wrong answers and unrecorded expected failures (8.7), and the database-specific items (MariaDB's list
  order, BigQuery's nineteen tests, a Windows timeout, MySQL's trailing-space equality): these are about a
  DATABASE's answer, not about who is asking; the working session recommends a separate program;
- lean SQL on every database (its own page says "after stage B"): recommended out.

**A follow-up the user named, 2026-12-04 (not this program's; for another day):** "I think we need a follow up - to
rethink if/how we want to support all these pure functions on platform like toSqlString - like we built the whole
platform to emulate pure, why can't we actually run or implement those functions (that's for another day though)". It
reopens, on purpose, the refusals of legend-engine's plan and SQL text functions (register S427) and what an SQL-text
assert is judged by (rows today, by the user's rulings of 2026-12-04). Nothing is built for it here.

**The referee as ONE item (the user, 2026-12-04: "Sounds like we didn't build the referee correctly?").** Put to the
user that day: the idea is right (an SQL-text assert judged by rows, their SQL on their own H2 version against our
query: 1,598 matches, 13 divergences, 28 declined, 0 faults on the DuckDB lane) and the construction is not what would
be built today. It grew case by case as test machinery BESIDE the product: its own row comparison (a third, item 5),
its own copy of each test's data on the reference database, planned for the harness (`FOR-THE-USER.md` D4), and an
emulation of parts of legend-engine's executor (parameter holes, in-list temp tables, enum decodes, the zone), whose
inputs are the door's 15-field record. Build 1 changed how it is CALLED (a planned side and one call, where it was a
detour after the run), not what it IS. The form it should have: the door rewrites the assert into an ordinary program
(their SQL on a second, reference connection; our query; the product's own comparison), with what cannot be said that
way declined. NOT MEASURED: how many of the 1,598 matches hold under the product's comparison. It gathers items 4, 5 and
D4 of this list into one piece, spiked first; it is not part of piece 1.

**Found by piece 1's database lanes, 2026-12-04, red on `main` too and not this program's change** (each lane compared
`origin/main` f9d7c7c5 with PR #148's head 87b198c8 test by test; nothing differed on any of them):
- **BigQuery, PCT channel B:** 19 tests fail on both commits, unledgered (essential 16: the date constructors,
  `datePart`, `adjust` and `parseDate`; unclassified 3: `coalesce*_AllEmpty`), each "Column N in UNION ALL has
  incompatible types: INT64, STRING". A product defect in what lite writes for BigQuery.
- **MariaDB, PCT channel B:** fails on both commits, a different set each run (six runs, 79 failure lines over 40
  tests), every one the same elements in another order; the "expected" side is itself often scrambled. A list's order is
  not stable on that path. Not a regression; needs its own cause.

## 11. What is red today, measured

*Measured: `bazel test //... --keep_going` on the working branch, code at `46a364e6` (builds 1, 3 and 4 and the landing
prep merged; build 3's follow-ups, build 2, the guard and build 8 not), 2026-12-04. **702 targets: 652 pass, 49 fail, 1
skipped.** The log is not in the repository; the red targets and the first failure of each are below.*

| Group | Targets | Count | What it is | State |
|---|---|---|---|---|
| A. The root container | 13 Postgres tests of `//core`, `//compatibility/test-runner:data_delivery_matrix_postgres_test`, the five `//pct:pct_postgres_*`, `//warehouse:postgres_live` and `_native`, `//core:is_numeric_probe_test`, `//datacube:verify_app_test` | 22 | each log says initdb (or chromium) refuses root | NOT yet verified green: being rerun unprivileged (the baseline session's item 5) |
| B. Killed by the memory limit | `//datacube:stress_markets_test`, `//datacube:timeseries_ts_parity_test` | 2 | `Killed`; every test in each log passes up to the kill | being rerun alone (item 5) |
| C. Red by the user's rule | `//compatibility/test-runner:guardrails`: `OneEqualityLedgerTest`, 12,112 lines against 12,070 (the one failing test of 313) | 1 | item 5.1 above: fixed by deleting, never by a pin | open |
| D. Generated files and exact pins, cause known | `//spec:update_ratchets_test` and `//spec:spec_tests` (implementation kinds Body 2018 to 2016, Refused 131 to 133: the two walls of S463; and natives upstream lacks 181 against the ceiling 179: `0784e1c`'s two, the user's to rule); `//parser-equivalence:parser_parity` (one stale entry); `//tools/guards:shrink_only_check` (three watched pins build 4 deleted, `TWO_FORM_CALLERS`, `OVERRIDERS`, `TWO_FORM_EXCEPTIONS`: its list takes a dated note); the three door-parity lanes (PCT's reads 1,249 of 1,249 identical: its pin file is stale); the six `//spec:update_rcorpus_*` and four `//spec:update_edge_corpus_*` | 17 | one re-pin on the final tree, every moved line read first | the corpus rosters' moved NAMES are group E's |
| E. NOT EXPLAINED | see below | 5 (7 as first written: the two corpus verdict targets are group D's, question 4 below) | sent to the baseline session for the commit and the cause of each | open |

**Group E, what is not explained (five targets, three questions; the fourth withdrawn).**
1. **The corpus's product SQL: queries refused.** `//spec:lean_sql_corpus_duckdb` and `_h2`: against the committed
   baseline (DuckDB's re-pinned on 2026-12-03, `1560db35`) the queries the product road refuses GREW in about 125
   families a lane, in total **130 to 965 on DuckDB and 207 to 1,012 on H2**. Either a product regression or the
   measure counting bodies the product never answered; not known which.
2. **The core's product SQL.** `//core:lean_sql_baseline_test` and `//core:query_capture_test`: family `let` of PCT's
   channel A GREW on ten databases (DuckDB 130,666 to 130,713 characters; BigQuery, ClickHouse and Databricks by 700 to
   1,500), subselects on five. Lean SQL is shrink-only (G3).
3. **The casts and cases.** `//core:cast_case_census_test`: `carrier` casts GREW by 1 or 2 on every database (`print`
   casts shrank by 2 to 4).
4. **WITHDRAWN: the corpus tests that moved are all accounted for.** First written here as "12 tests newly fail on
   DuckDB and 10 on H2", which was the roster diff read BACKWARDS (those names are the committed file's: they newly
   PASS). Checked against the committed roster files and the records: the ten newly passing on both lanes are build 1's
   (`FOR-THE-USER.md` A1); the eight newly failing on both lanes are build 3's reported price (five that passed,
   `testSQLCommentsInPlan`, `testDatabaseConnectionSQLPopulation` and its `Legacy` twin, `testPersonToFirmUsingFromProject`,
   `testToSqlGenerationMonth`; the accepted divergence `testToSqlGenerationFirstDayOfWeek`; two that were skipped,
   `twoDBRenameColumns`, `testPersonToFirmUsingProject`); DuckDB's other four (`testSubAggregationMultiLevelJoinString`
   and `testBase64H2` passing, `testQualifierFunctionConsistencyWithDataTypeProperty` and
   `testAdjustDateTranslationInMappingAndQuery` failing) are recorded since 2026-12-02 (A7; build 1's record). The two
   verdict targets belong to group D. **Group E is questions 1 to 3: five targets.**

**ALL 49 EXPLAINED (the same day; the baseline session's record, `spike-baseline/red-list-2026-12-04.md` on
`claude/spike-baseline-f4703r`, `48564ae76`, every probe's source beside it).**
- *Groups A and B, verified:* all 22 root-container targets pass when run unprivileged
  (`tools/postgres/as_unprivileged.sh`), and the two killed ones pass run alone. None is a regression.
- *Question 1, a fault in the CHECK, not the product:* `LeanSqlCorpusTest` (and `DoorParityCorpusTest`) kept a COPY of
  the corpus door's admission, which had missed the door reading a body in legend-engine's edition (L8) and its SQL-text
  asserts recognised at the door (build 1); the measure planned those asserts as plain product statements and counted
  them refused (bisected: 195 at build 4's merge, 908 at build 1's, 1,029 at build 3's). Fixed on the working branch
  (`6c156f02`: both call the door's own entry, `HarnessDoor#admittedBody`). Run on both lanes with the fix: the refused
  count is below the baseline in total; what still grows is `advanced::resultSourcing` (statements 16 to 23: bodies the
  measure refused before and plans now), `query::function` (+1 statement), `functions::objectReferenceIn` (+5
  characters: C06's `%` in a graph key, register S465, ruled 2026-12-03 and not re-pinned) and build 3's reported
  plan-text refusals. Door parity with the fix: 2,241 of 2,613 bodies identical on DuckDB (1,404 before), 2,252 on H2.
- *Questions 2 and 3, one ruled change never re-pinned:* one PCT expression (a `Pair`'s `toString` over an `Any`-typed
  value holding a list), one commit (`0784e1c79`, C10/C11, "a list prints [a, b] in every edition", register S466): both
  pins hold exactly at its parent and drift identically at it and at the head. ONE REAL LOSS with it: on H2 that
  expression is now refused (lite's H2 dialect does not write a list's `STRING_AGG` yet; H2 can), put to the user.
- *What is left for the landing:* the user's decisions; the comparison ledger; ONE re-pin, every moved line read; a
  test and a register row for H2's null order in an ordered list aggregate (batch A's F9, owed since its audit).

*Questions 1 to 3 were not caught by the builds' own reports, each of which compared its lanes with a base that was
already red on these targets. That is the cost of working on a red tree, and the reason the rules of the close-out put
"green first".*
