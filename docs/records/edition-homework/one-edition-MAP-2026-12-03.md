# The one-edition program: the map of what is left (2026-12-03)

*Asked for by the user, 2026-12-03: "yes let's do map to see recommendations", after asking "are we actually sticking
to our goal of one place to make decisions?". Written from the code on the step branch `claude/one-edition-l4-z7trsb`
and the parked scratch branch `claude/one-edition-c07b-wip-z7trsb`. The plan of record is
`one-edition-PLAN-2026-12-02.md`; the census ids (C01 and so on) are its rows, given in brackets for tracing only.*


*Recovered 2026-12-03 (late): this is the map as it stood on the spikes' branch (`claude/one-edition-spikes-z7trsb`,
`35b3c64b0`), with section 5's spike findings, measurements and independent audit. The working branch carried only the
first draft (`0893cfd0e`, no results), so a session handed that branch could not see what the spikes had proven. Since
this was written: the user ruled on its decisions (the plan of record's item 35), and the rule of section 1 was made
exact by the one-seam goal and its amendment of the same day (`AGENTS.md`): five places -- the type-checker, the door's
input, the door's presenter, the planner's one step after inlining, the harness's door table -- and zero calls from
outside a hook's place. Section F below ("the harness's hooks: already home ... no change") is overruled by that goal:
a harness hook called from inside the test planner or the test runner is a call from outside its place.*

## 1. The rule this map holds to

Every difference by who is asking has one of three homes, and nothing else:

1. **The edition** (meaning): read only by the type-checker, which turns it into ordinary typed calls that mean the
   same in every edition.
2. **The door** (format): its input before the core sees it, its presenters after the core answers, and its
   connection's data.
3. **The harness** (running legend-engine's and legend-pure's own tests): test machinery installed by the one harness
   door definition (`compat.HarnessDoor`), never inside the core.

The core takes a typed program and a database, and writes and runs SQL. **Nothing for legend-engine's tests is inside
the core.** A carrier in a core type that exists only so a harness or an audience can reach in breaks the rule, however
tidy. The parked plan-text slot (section 3, piece B) is the example that made this explicit.

## 2. Where we stand

- **Meaning:** done in substance. Every legend-engine and legend-pure table row became an edition function the
  type-checker writes (L4); where code runs is worked out from the program's shape (L5); connection data is data (L6).
- **Format:** mostly done (L7): words of errors, cell texts, activities, the trace comment.
- **What is left:** five things the core still carries for other audiences, all listed below, plus the harness's hooks,
  which are already in their home.
- **The finish-line ledger:** 15 live census rows in the core on the step branch. The parked scratch branch says 13
  only because it relabelled one row instead of deleting it.

## 3. The map

### A. The door's "plan style": one object every door hands the planner (C01, C12, C16a)

Today a door hands the planner a `PlanStyle`, and the planner and the lowering ask it questions. It is a door switch
inside the core. It goes once each question below has its home (step L9). Its questions:

| What it answers | What it really is | Home | Known? | Recommendation |
|---|---|---|---|---|
| **Which SQL writer for a database** | The product's writer on every database. Only H2 differs, and only in its two session settings (`MODE=LEGACY, DEFAULT_NULL_ORDERING=HIGH` against the product's `REGULAR, LOW`), which already travel as connection data into the plan and are checked by the database (L6). The harness's own DuckDB and Postgres writers are deleted by spike 2. | Connection data | Known (spike 3) | The door hands the connection's settings with the connection; the style's dialect choice then has nothing left to choose. |
| **Which edition** (C16a) | The door's edition, read by the planner only to check that the query was typed in it. | Edition | Known | The door hands the edition to the type-checker directly; delete the planner's copy and its check. |
| **A graph fetch's key text** (C06) | legend-engine writes a qualified property's key with its written argument (`synonyms('a')`, a date with `+0000`). Lite writes its own text of the type. 41 corpus tests carry such a key and none reads one in the middle of a computation. | **The edition** (changed by spike 3) | Known | The key is not printed after the answer: the planner builds it in Java from the typed tree and the database writes it into each row as a string. The door cannot re-spell it afterwards, because lite's text has lost what was written (a date's precision; whether a string had quotes). So in legend-engine's edition the type-checker writes the key as a constant from the written argument, exactly as for a written date-time's text (C11). Its only planning hook (`BodyPlanner`'s `GraphKeyText`) then goes. |
| **One result as a bare object** (C12c, `executeValues`) | legend-engine prints a graph fetch that holds exactly one object as the object, not a one-element array. Format. | The door's presenter | **Known**: the earlier spike moved it into Java at the edge and changed no answer, the 16 graph-fetch tests included | Do it; the product keeps its always-an-array answer. Waiting on your word (C12). |
| **An object reference's connection** (C12d) | legend-engine's object reference embeds a description of the connection the query ran on; lite's embeds a fixed H2 description at legend-engine's door. Lite builds the reference in SQL, base64-encoded, per row. | **Connection data** (changed by spike 3) | Known | Legend-engine embeds the actual connection. So the door hands the connection's description with the connection, and the planner writes it into the reference as it writes any connection fact, with no style. Spike 3 also found two differences to post: legend-engine uses URL-safe base64 where lite uses the standard alphabet, and lite's H2 writer cannot encode base64 at all (`H2.java`, so the three tests that read a reference pass on DuckDB and fail on H2). |
| **A written date-time's text** (C11) | legend-pure prints a written date-time literal with `+0000`. Measured as **meaning**, not format: tests read it in the middle of a computation. | **The edition**, not the presenter: the census row says presenter, which is wrong | Known | In legend-pure's and legend-engine's editions the type-checker writes the literal's text as a constant. That is a fold of a written token, which the fold rule allows. No answer moves. Correct the census row's home. |
| **A list's text** (C10) | legend-pure prints a list as `[a, b]`; lite prints its JSON array. Measured as **meaning** in the middle of a computation. | **The edition** | Known | The type-checker writes a different core function in legend-pure's and legend-engine's editions. Brackets and a separator are a format the function defines, cheap in SQL (the text rule's first case). No answer moves. Correct the census row's home. |
| **The routing activity** (C15) | legend-engine reports an aggregate-aware query's rewritten form (`rewrittenQuery`). Five corpus tests a lane read it, all in one file. | Nowhere | Known | Delete it with a register row: an activity says what ran (S461), and lite already reports one query (S361). Keeping it would need a planner fact the harness reads, which repeats the planner's routing logic. The five tests are in one file (`aggregationAware/test/rewrite/NOP/nonGroupBy.pure`); the deletion touches six files and keeps the routing itself (`AggregationAwareRouting.chooseSet`). Waiting on your word (C15). |

### B. The plan-text answers (C07b)

- **What it is:** legend-engine's tests read plans as text: `toSQLString`, `planToString`, a table's DDL, an
  `executionPlan` handle's parts. In legend-engine's relational tests that is about 600, 160, 180 and 200 uses.
  Users never call these functions: every query door refuses them by name (S427).
- **Where it is:** on the parked scratch branch, a slot the planner reads (`planner.PlanTexts`), filled by the harness.
  That breaks section 1's rule, and it spread into about 30 guards, which shows it is a core carrier.
- **Home:** the harness, through the print rule's existing path.
  1. The door marks a plan-text call, as it already marks a print at the end.
  2. The test planner plans the call's operand through the core's public planning entry, as it plans any side.
  3. It hands the resulting plan, which is data, to the harness's printer, which writes legend-engine's text in Java.
  4. The host judge compares, as for every print.
  5. A table's DDL is printed by the harness from the model's table definition, which is the door's input.
  6. The core refuses the functions everywhere, as its query doors already do.
- **Known?** **Unknown.** This is spike 1. The risk is a plan-text call in the middle of a computation that is not a
  closed print tail. The print rule already makes that a register row; the spike counts how many there are.
- **Recommendation:** drop the parked slot (keep that branch's other two changes, below) and build this.

### C. The H2 setup translation (C04)

- **What it is:** legend-engine's tests set up their databases with SQL written for H2. The harness runs them on DuckDB
  and Postgres, so the text is translated. Today the translation is a method on every core SQL writer
  (`SqlDialect.raw`), and the harness's own DuckDB and Postgres writers override it.
- **Two sources:**
  1. A test body's `executeInDb` statements, planned by the test runner. In legend-engine's relational tests that is
     about 2,250 calls.
  2. A model connection's declared setup SQL, planned by the core's seed code (`setup.CsvSeed`).
- **Home:**
  1. For the test body: a translator in the test runner's options, installed by the harness. This is what you ruled
     ("11 okay"). It is test machinery, outside the core.
  2. For the model's setup SQL: the door's input. The harness already moves a legend-engine model's connection from H2
     onto the lane's database, and translates the connection's setup text at the same moment, before the core sees the
     model.
  3. Then `SqlDialect.raw` and the harness's writers are deleted.
- **Known?** The first half is known. The second half is **unknown**: does every declared setup text reach the door as
  text? This is spike 2.

### D. The writer hooks (C35)

- **What it is:** two calls on the core's result writer, the run's id and the whole plan. Only the edge's writers use
  them, to write legend-engine's result frame.
- **Home:**
  - The run's id becomes a product feature. Every answer may carry its run's id; the server's query log already wants
    it.
  - The plan is never handed to a writer. What legend-engine's frame needs from it travels as facts of the result: its
    columns and types, which the result already has, and the statements that ran, which are lite's own SQL since S461.
- **Known?** Yes, after spike 3, which found the frame needs more than its columns. legend-engine's frame reads from the
  plan: the answer's SQL, whether the run writes anything, whether the answer is sent at all, and its stated columns,
  all before the run. So "no writer sees the plan" needs those four as facts the result states up front. The run's id
  is not exposed to the server's route today either.
- **Recommendation:** as above, with the four facts added to what a result states. This is waiting on your word (C35).

### E. The test-data generator's printing (C13, its second half)

- **What it is:** two things on the server's legend-engine routes:
  1. legend-engine orders the generated tables by schema and table name.
  2. It words the "no row identifier" refusal as its own error.

  The first half, the timestamp to the second, is done: an edition fact.
- **Home:** the route's presenter, which re-orders lite's generated blocks and words the refusal from its typed facts.
  The core's `Printing` interface then shrinks to plain data and goes.
- **Known?** Known. **Waiting on your word (C13, second half).**

### F. The harness's hooks: already home

The test runner has extension points that the one harness door definition installs:
- the SQL-text assert arm (C09);
- the SQL-text ledger recorder (C27);
- the run hook (C28);
- the test audience (C30);
- the plan's compatibility data (C31);
- the test-body rewrites (C41).

Two are plain run options, kept by design: the judge's choice (C26) and the catalog preload (C40). None is in the
core. **Recommendation:** no change. A new harness need goes through the same door definition, never through a core
type. Piece B joins the print path that is already here; it does not add a hook.

## 4. The parked scratch branch (`claude/one-edition-c07b-wip-z7trsb`)

It holds three changes:
1. The plan-text slot (piece B). Drop it.
2. The trace comment's `aroundEach`. Keep it, verified in the next round.
3. The rework of legend-engine's door reading model text in its grammar (F02). Keep it, verified in the next round.

## 5. The spikes

All on one scratch branch, measured in one round, then an independent audit of this map and the results:

1. **Plan texts without a core slot** (piece B): every corpus test that reads a plan text keeps its verdict, and the
   planner names no plan-text function.
2. **The H2 setup translation in the test runner and at the door** (piece C): every setup statement translated before
   the core sees it, and `SqlDialect.raw` deleted, with no verdict moved.
3. **The small format moves** (pieces A and D): the graph keys from the door's own input, the object reference's
   connection, the routing activity deleted (with its five tests counted), the SQL writer chosen from connection data,
   and what legend-engine's result frame reads from the plan.

### What the spikes found (2026-12-03)

**Spike 1, the plan texts in the test runner** (branch `claude/one-edition-spikes-z7trsb`):
- Built. The test planner writes each plan-text answer into the body before the core plans it
  (`testplan.PlanTextStage`), and the core refuses every plan-text call with one sentence (`planner.NoPlanTexts`).
- Three things broke and are fixed, all because the stage first ran on the body as written, before any helper was
  inlined and any let was folded into its readers, where the core used to answer each call after both:
  1. The SQL-text assert (`assertSameSQL`) reads its producer call itself, and the stage had already replaced it with
     its text, so the assert was refused. The stage now leaves an assert's sides to where its judge plans them, after
     inlining, which is where the core answered them before (`BodyDriver.harnessStaged`).
  2. A plan text computed from the body as written could fail where the inlined form succeeds. The stage now reads a
     statement through the test's own helpers with the print door's helper reading (step 8's B8), moved into the test
     runner so all three share it (`testplan.ThroughHelpers`; your suggestion, 2026-12-03). A failure that remains is
     kept and raised only where the core reaches the call, so a body fails the same way it did before. A plan handle
     a helper builds registers its rows under its call site, whichever form the planner inlines.
  3. A let holding a plan text that only `assertSameSQL` reads (`let sql = toSQLStringPretty(...)`, then
     `assertSameSQL(golden, $sql)`) was replaced too, so the assert could not find its producer (three corpus bodies).
     The planner never planned such a let on its own: it is folded into the assert's side. The stage now leaves a let
     that only asserts read for their judges.
- Measured with a temporary line listing every corpus body the lean-SQL run refuses, base against spike, on DuckDB:
  194 on the base; on the spike, before fix 3, the same 194 plus those three.
- The cost, from the guards: the test runner reaches 12 more of the core's members (the contract count goes from 1,360
  to 1,372), and the stage mints typed nodes outside the compiler (a pinned rule). Most of the new reaches are the
  staging walk and the plan-text catalog. The build should give the test runner one core entry for this instead.
- Verdicts: no corpus test's verdict or failure message moves (below, "The measurements").

**Spike 2, the H2 setup SQL translated outside the core:**
- Built. Setup SQL comes from three places, and the test runner now translates the two that need it before the core
  plans the body, using a translator the harness installs: a test body's `executeInDb` statements (the effect planner),
  and the setup SQL a query's execution context carries in the typed body (`testplan.SetupTextStage`).
  `SqlDialect.raw` and the harness's own DuckDB and Postgres writers are deleted, so the core now runs every statement
  exactly as written.
- The third place, a model connection's declared test data (`setup.CsvSeed.declaredSteps`, which the core reads from
  the model), is not translated by the spike. It never needed it: a session always runs on the database its connection
  declares, so that text is always written for the database it runs on, and the base's translation there was never
  reached. (The service test runner builds its connections with the session's own type.)
- The cost: the stage rebuilds the execution context through its 16-part constructor, which is fragile. The build
  should add one narrow core method for replacing the setup statements instead.
- Like spike 1, it reads a statement through the test's helpers (`testplan.ThroughHelpers`) and leaves an assert's
  sides to where the judge plans them, so a setup text a helper writes is met, and none is translated twice.
- Verdicts: measured with spike 1 (below).

**Spike 3, the small format moves** (read only, no code): the results are in the rows above. Two recommendations
changed: the graph keys go to the edition, not the presenter, and the object reference's connection goes to
connection data. The SQL writer choice is already connection data. The writer hooks need four more facts on the
result. The routing activity's deletion is six files.

### The measurements (2026-12-03, a worker session, base `1560db354` against the spike `d4b95f1b0`)

- **Corpus on DuckDB:** 2,278 pass, 278 fail, 7 skipped on both commits; the fail, skipped and unordered rosters
  identical, and every failure message the same. The lane is red on both, by the same three tests against its
  committed roster (two now pass, one now fails): a drift already on the base, not the spike's.
- **Corpus on H2:** 2,148 pass, 414 fail, 7 skipped on both, green, every failure message the same.
- **Corpus on Postgres:** the full run runs out of memory on both commits (the nine `debugPrint` tests); a subset of
  2,380 tests (every test with an assert verdict on DuckDB but those nine) gives 484 pass, 1,889 fail, 7 skipped on both,
  with no verdict or message moved.
- **PCT** (channels A and B on DuckDB and H2): green on `d4b95f1b0`, 39 of 39 targets, as on the two earlier spike
  commits; every measured roster equals its committed pin, so no PCT test moved. It does not settle the audit's first
  finding: it shows only that no PCT verdict on these lanes depends on where the plan texts are staged.
- The earlier spike commits moved 55, then 27 and 28, corpus tests to failing; `d4b95f1b0`'s fixes removed all of them.

### The independent audit (2026-12-03, of this map and both spikes; read only)

What it found, most severe first. The two marked "Confirmed" were checked against the code by this session; the
others are the audit's, each checked when its piece is built:

1. **Spike 1 stages the body as written, before the core inlines it.** The core answered each plan-text call after
   inlining (`ProductStatements`, `BodyPlanner.stagedSide` on the base). So the stage enters a lambda before a `map`
   over a written list is unrolled: a `toSQLString(..., $db, ...)` inside `[H2, Composite]->map(db| ...)`
   (`testToSQLString.pure`'s `testToSQLStringWithLength`; `testSqlFunctionsInMapping.pure`'s
   `testAdjustDateTranslationInMappingAndQuery` and its three copies) reaches `EnginePlans.toSqlString` with `$db`
   unbound, which then takes H2 (`EnginePlans.java:86`, a default already on the base, against invariant 4). No corpus
   verdict moves (those bodies fail earlier for other reasons), so the defect is latent, not measured. Confirmed.
2. **The stage's planning environment is not the planner's:** it is built afresh (`PlanTextStage.staged`), without the
   body's lets, its feature flags or the inlined lets before it, and a handle registered for the body wins over one a
   side would compute.
3. **Any call of the test's own that answers a Boolean counts as an assert** (`PlanTextStage.judged`), where the base
   used the assert-shaped rule (`BodyDriver.helperAssertRoot`). `testDataGeneration.pure`'s `loadAndTestExecution`
   (a Boolean helper that runs `executionPlan` and `executeInDb`, called 33 times) is left to the side stage. Confirmed.
4. **A statement that holds a plan-text call both directly and through a helper** is staged as written, so the helper's
   call is left to the core, which now refuses it.
5. **Spike 2 misses setup SQL the core builds at planning:** the runtime handed to `execute(...)` in a body
   (`ExecuteChainAssembly`, its `testDataSetupSqls` to `LoadPlanner.statementSeeds`), and in principle `from()`'s
   element runtime's declared steps. On the base both went through `SqlDialect.raw`'s H2 translation. No corpus test
   exercises either. (So "a model connection's declared test data never needed translation" holds for model
   connections alone.)
6. **Wrong home, missing from this map:** legend-engine's plan machinery stays in the core and the spike widened it for
   the harness (`edge.EnginePlans`, its `TEXTS` and `engineSeedSql` made public, `SqlTextInputs`, `EngineSeedText`), as
   do the plan-handle rows the resolver reads (`plan.PlanRows`) and the body environment's slot for them.
7. **The deferred failures:** a failure in `handles()` is raised at once, outside the try, and a deferred failure is
   matched back by its message's text, not by its statement.
8. **Graph keys (C06):** how a key is written is format, the door's by section 1's rule, not the edition's.
9. **The routing activity (C15):** 12 more corpus tests read the activity list (4 in `rewrite/objectGroupBy.pure`, 8 in
   `rewrite/NOP/nonAggregationAware.pure`), each asserting that no `AggregationAwareActivity` is present. They would
   keep passing after the deletion and test nothing.
10. **Smaller:** `NoPlanTexts` names legend-engine at lite's own door; the side stage answers a table's DDL in more
    places than the base; `readByJudgesOnly` reads top-level statements alone; `SetupTextStage` rebuilds the 16-part
    execution context by hand; PCT channel A and legend-pure's door no longer answer plan-text natives (intended; to be
    stated).
11. **Not in the census:** legend-engine's DDL type spellings (`setup.Ddl.dataTypeToSqlText`,
    `sql.dialect.DdlSpelling.engineText`) sit in the core with no main caller, only a test.
12. **The contract:** the 12 new reaches are avoidable with two core entries (findings 1, 2 and 4 with them).

**What changes, as recommended to the user the same day:**
- **Spike 1, staged after inlining:** the core offers one generic step, a body as the planner reads it after inlining
  and unrolling, in the planner's own environment; the test runner answers the plan-text calls on that and hands the
  body back. Nothing in it is legend-engine's, so section 1's rule holds, and `ThroughHelpers`' copy of the helper
  reading goes. `EnginePlans.toSqlString`'s H2 default is replaced by a refusal.
- **Spike 2:** the setup stage is handed the statements the core builds from an `execute(...)` runtime too, or the
  core refuses an H2 statement there by name.
- **Pieces added to the map:** `EnginePlans` and its helpers, the plan-handle rows and their slot, to compatibility
  (the rows the harness's data, handed in through one entry); legend-engine's DDL type spellings deleted.
- **C06 back to the door:** the key's parts carried as data to the edge's printer.
- **C15's register row** names all 17 tests.

## 6. Then build, in this order

1. **The ruled items (2026-12-03):**
   - one way to record what the code wrote (`WrittenAs` deleted);
   - `is` for objects, refused for primitives;
   - the model-to-model placement fix, test first. Found while building it and left for now: under a chained
     connection, the transforms substituted into a filter legend-engine pushes into its source query are still placed
     outside the store, where legend-engine writes them into its SQL. A smaller case of the same rule; what it
     moves is not measured yet.
2. **The spiked moves,** each deleting its census row, then `PlanStyle` itself (L9).
3. **The matrix test** (L10): every edition row in every edition, and a lite project that depends on a legend-engine
   project.
4. **One full round, an independent audit, the database lanes, CI** on pull request #148. `main` only with your word.

## 7. Decisions waiting on you (from the map)

- **One result as a bare object** at legend-engine's door only (C12): recommended.
- **The writer hooks** (C35): the run's id a product feature, and no writer ever sees the plan. Recommended.
- **The generator's layout** at the route's presenter (C13, its second half): recommended.
- **The routing activity** deleted with a register row (C15; 5 corpus tests a lane fail, and 12 more keep passing but
  test nothing; the row names all 17): recommended.
- **Graph keys** (C06): spike 3 moved this to legend-engine's edition, because the key is built at planning; the audit
  moved it back to the door, where a format belongs, with the key's parts carried as data to the edge's printer.
  Recommended.
- **Spike 1's staging after inlining**, through one generic core step (the audit's finding 1): recommended.
- **An object reference's connection** as connection data (C12d), and the base64 alphabet: legend-engine's URL-safe
  alphabet at its door, a difference to post (spike 3).

## 8. After this program: what comes next, as it stands today

- **A graph fetch's answer as a typed struct** (the user, 2026-12-03: "I guess it can return a struct? All the rows
  should have same shape"). The graph fetch tree fixes the shape when the query is planned: one row per root object,
  a to-one child a Struct, a to-many child a List of Structs, a missing value a null field; a subtype branch's extra
  properties are fields that are null when the row is not that subtype, plus a field naming the row's class. Lite's
  Arrow writer already writes a Struct for a column whose plan declares `STRUCT<...>`; a class-typed column is carried
  as JSON text today (`ArrowWriter.byPureType`). The work: the planner declares the tree's shape as the column's type;
  a database whose driver returns nested values is read directly, any other still builds JSON, which the reader
  decodes into the declared shape (the parse cost to measure first). Then legend-engine's door prints its JSON in Java
  from the typed rows (the print rule), and the graph keys (C06) and the one-object result (C12c) leave the core with
  nothing carried for them. Recommended as its own step right after this program; the user's choice whether it
  replaces C06's interim fix (the key's parts carried to the door).
- **One equality.** The code that compares two values is 12,093 lines (the ledger's pin). The finish line is about
  1,500 lines of clean equality (`step-6b/ONE-EQUALITY-FINISH-LINE.md`). It is not one equality yet; that is the next
  big program.
- **Lean SQL on every database.** Researched, nothing built: 14 fixes ranked with estimates
  (`docs/records/database-recheck-2026-11-26/START_HERE.md`).
- **The core's public API.** The test runner and compatibility reach 1,361 of the core's members, and 244 test-only
  doors (`CoreContractLedgerTest`). The proposal of one entry per feature is not started.
- **Step 8's burndown, round 2** (`step8/BURNDOWN.md`):
  - one register row each to write: B2, B7 and G1;
  - fixes and tests for edge cases: G3 to G8 and G12;
  - the stale design note: C4;
  - the old scratch branches: E6;
  - the host judge's single statement a body: D2;
  - the duplicate golden copy: F2;
  - the test closure check: F3.

  None of these blocks this program.
