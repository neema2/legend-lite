# What is left after step 8's part A (2026-11-30)

*Written at the user's request (2026-11-30: "What is left after part A? Clearly with detail in plain English", then
"do we have it written down anywhere like this consolidated and detailed in English"). Until this page the list lived
in three places: step 8's burn-down list (`step8/BURNDOWN.md`), the plan PR #141 landed with
(`remaining-work-2026-11-30.md`), and the conversation. This page is the one consolidated list, in order. The detail of
each item stays in its own record, named in brackets; an item leaves this page only by being done or by the user's
word. Where this page and a record disagree, the record is out of date: fix it.*

*State when written: PR #141 merged into `main` (`8d6bc27c`, a merge commit). Step 8's part A is on
`claude/step8-carrier`, landing through its pull request (the user, 2026-11-30: "land A"): the print rule finished for a test body's sides, the
`TDSNull` word a row of the doors' tables, a sort's ties printed in the golden's order, the print carried as typed data
end to end, and the guards that the edge writes no presentation SQL.*

## 1. Step 9: test machinery out of the core

**DONE: landed on `main` 2026-12-01 (PR #144, merge `e0381aa5e`), merged by the user.** Its follow-ups are in
section 3, each in the phase it belongs to (the step 9 session sent them, 2026-12-01, at the user's request: "tell the
pr141 session what you have for follow-ups so it can add the follow-ups to our running list and prioritize"). What
follows is the brief it ran on.

Runs in its own session; it waited only for part A to land. It moves the test planner, the test runner and the judges
out of the product core, the print rule's carrier with them. Two things from 2026-11-30 belong in its brief:

- **Keep the printed side its own kind of plan side** (`TestPlan.Side.Printed`, the print the edge's typed record), never
  a string note or a field every side carries. The user asked for this design in part A ("Have to fix this properly in
  A") and it must survive the move.
- **The print's record crosses from the typed tree to the plan by one guarded check** (`testplan/JudgePlans.plannedSide`,
  `ArchitectureTest.aDoorsPrintIsAPlanExtension`): the compiler and the test plan may not see each other's types, so each
  declares an empty marker for the edge's data. The user, 2026-11-30, offered one shared type instead: "Keep the check".
  If step 9 moves the test planner, the check moves with it.
- **Who owns what while step 9 and step 8's part B run side by side** (the user, 2026-11-30, "Agree"): step 9 starts
  from part A's audited commit on `claude/step8-carrier` (it merges that branch again if A is fixed later, and `main`
  once #142 lands) and owns the print's carrier and its check (A13), the read-back plan (F1), the golden's copy in the
  ties (F2) and one statement per body for the host judge (part B's item 6, D2), all test-planner work; part B stays at
  the edge (the result JSON and the door's reach into helpers, the scan order, `trim`, the records, the proof, the small
  items). B10 waits for step 9.
- **Run every test body on its plan read back from JSON**, as the corpus lanes already do, and drop the copy of the
  written golden in a sort's ties if the item below (read the golden) is ruled (`step8/BURNDOWN.md`, F1 and F2).
- **Delete the test checker's own row numbering** (`lowering/SideOrdinal`) with the verdict-only lane (below, B2 of
  section 3). The user asked to remove "all this rowid stuff"; the numbering the checker adds to zip two sides by place
  is that, where nothing defines the order.

## 2. Step 8, part B: beside step 9, none of it blocks step 9

1. **The result JSON and the door's reach into helpers (first, the user's ruling: "put JSON and helper reach first in
   B").** `meta::legend::executeLegendQuery` answers legend-engine's result serializer's JSON, and lite composes it in the
   database today (`edge/EngineResultEnvelopes`), which is presentation in SQL. The five corpus tests that pass read it
   back through `parseJSON` and walk to the rows' values; four do it inside a helper (`runLegendTest`). The fix: the
   JSON written in Java at the edge from the query's typed rows (`edge/PureV1Writer` writes that envelope already), the
   JSON walk a closed list of steps with literal arguments (`parseJSON`, the three casts, a key read by a literal name,
   `values`, `value`, `toCompactJSONString`), anything else refused by name; the door reads through helper functions by
   the product's own inliner (`compiler/spec/UserCallInliner`), never by naming a test's helper. Then
   `EngineResultEnvelopes`, the lowering's STYLED path and their facet are deleted. Measured on those five tests on both
   lanes (four fail on H2 today) and on the up to 167 corpus tests that print inside a helper, whose answers may move,
   each read. *(BURNDOWN B8 and C5.)*
2. **The corpus's imitation of H2's row order.** About 600 lines (`edge/StableScanOrder`, `sql/ScanOrder`) make DuckDB
   return rows in H2's insertion order so upstream's positional goldens match. With unordered results compared as
   multisets (register S131) and a sort's ties left free (A12), much of it may be unneeded; a test that reads a place in
   unordered rows (`at(0)`, `first()`) still leans on it. A measured step: delete it, see which tests move, keep only
   what is truly needed, each kept case named. *(BURNDOWN B9.)*
   **[~] Built on `claude/step8-b9b` (2026-11-30):** measured with the imitation off, 897 of the 898 DuckDB corpus tests
   it changed a statement of still pass; the one that does not, `testMilestoningQueryWithGroupByFilterWithMilestoning`
   (a `joinStrings('*')` over a group whose order its query does not define), fails on DuckDB by the user's ruling that
   day ("okay lets fail that test - seems like a bad test to depend on without ordering"; register S446, DuckDB's fail
   roster, and out of its unordered-chain register). Deleted: `edge/StableScanOrder`, its hook and the edge's
   override, the corpus lanes' flag and the engine-order register; `sql/ScanOrder` stays, the assert boundary's own
   order and not the imitation. The corpus's rosters and recordings are regenerated by a separate round.
   **Carried by step 9** (the same day, which lands first and owns the files it moved): the same deletion on step 9's
   files (`compat.HarnessText`, the harness's `StableScanOrder`, `testplan.ScanOrder`); part B's merge drops its copy.
3. **`trim`, one meaning per door.** Pure's `trim` strips every white-space character, the SQL language's strips spaces;
   each door's meaning a row of its table, the differences recorded (control characters, `ltrim`/`rtrim`, Cypher's).
   A draft exists on `claude/step-8-edit`, with its audit. *(BURNDOWN B6.)*
4. **Record what the database cast leaves different.** A date-time's text inside a store query is now each database's
   own cast, as legend-engine sends it (B1, with Snowflake's nine digits, B3). What stays different gets a register
   row, upstream's answer read or run: a literal on ClickHouse (legend-engine's is a millisecond type), Snowflake's text
   following a session setting, Trino's literal (read, never run), a stored column (never run on any lane). *(BURNDOWN B2,
   B7.)*
5. **The proof that the edge writes no presentation SQL.** Plan every test body of PCT and the corpus at lite's own door
   and at legend-pure's, with no database (planning only), and require the SQL to be identical except where a named row
   of the door's table applies; a difference no row explains is presentation in SQL. Part A's guards catch drift (every
   edge class that builds SQL named with its kind; no edge rewrite of the product's SQL); this proves it. *(BURNDOWN A10.)*
6. **One statement per body for the host judge.** The host judge sends a statement per side where the database judge
   sends one per body; the user asked for the single statement. A change to the test planner. *(BURNDOWN D2.)*
   **DEFERRED by the user, 2026-11-30** ("can defer host judge statment work"; reported by the step 9 session): in
   section 5.
7. **Read the golden instead of printing the actual (put to the user 2026-11-30; PARKED until step 9 is done, the user:
   "Agree, park B10 until step 9 is done").** Where an assert compares
   a print with a text the test wrote, the door would read that text at compile time into a typed value of the
   operand's type, strictly (printed back, it must be the text exactly), and the assert would be the product's own
   typed comparison: nothing printed at run time, a sort's ties the equality's rule instead of A12's print. What still
   needs upstream's text (`length`, `contains`, `indexOf` after a print, a separator inside a cell, a computed golden)
   is written as a query's answer is. It changes the print rule's item 3, and compatibility tests would check meaning,
   not spelling. *(BURNDOWN B10.)*
8. **The server's legend-engine door and a print at the end of a user's query.** The print rule is wired into the
   test harnesses (PCT's route and channel B, the corpus); for users, the doors' meaning rows (a store query's casts,
   `TDSNull`) and the result writers' Java apply already, but the server's `pure/v1` answers no single value yet
   (a scalar's JSON is unprobed), so no user query can end in a print there. When it does, that door calls the same
   edge code (`PrintedRelations.lift`), or a user gets lite's text where a test gets upstream's. *(The user,
   2026-11-30: "it's not just hard coded for tests right?"; step 8's slice-3 record, "pure/v1's last-step lift".)*
9. **`pure/v1`'s answers side by side with a running legend-engine.** The server's legend-engine answers (a table, a
   graph fetch's objects, each cell kind: a Float, a NaN, a Decimal, a date, a date-time) are written in Java at the
   edge as legend-engine's serializer writes them, READ from its source and pinned by lite's own recording
   (`PureV1EdgeGoldenTest`); no check runs the same requests through a running legend-engine and compares the JSON.
   Add that run, with the result JSON item (1) and the scalar answer (8). *(The user, 2026-11-30: "Add it to list
   for B".)*
10. **Small items.** A guard for "one printer per format" (A10 (b)); a note at the top of the printed-asserts design
   record saying what was built instead (C4); the scratch branches deleted or named as kept (E6).

## 3. After steps 8 and 9: the order the user set (2026-11-30)

*The user's order, 2026-11-30: the test suites fast again first ("after step 8 and 9, we should try to do one session
for corpus fast again"), "then right after that P3, P4 as the highest priorities" (B, then one edition), "then P5 as
you say" (one equality as code), and the wrong answers with part 2 after those foundations ("even though wrong answer
feel bad right now and Part 2 class instances/tables/mixed list - i would do those all after P3, P4 with solid
foundations"; "i would move P1 to P7 where we fix all the types together"). Each phase's detail, with files, lines and
what "done" means, is `after-step-9-plan-2026-11-30.md`; the items of the plan PR #141 landed with keep their wording
in `remaining-work-2026-11-30.md` section 2; the holistic audit of PR #141 is `audits/holistic-pr141-2026-11-30.md`;
step 9's follow-ups are in its records (`step-9-PLAN-2026-11-28.md`'s last "Left of step 9" bullet;
`step-9-homework/contract-research-2026-11-30/`).*

### Phase 1. The test suites fast again (one session; a design ruled before building)

- **Start from what was already found** (`docs/records/corpus-speed-2026-11-29.md` on `claude/system-store-once-wip`,
  not on `main`): the DuckDB lane measured at 533 s alone (77 s in October); 82% of it 224 tests that read the model
  itself, each registering the corpus model's catalog rows again and rolling them back; 9% writing each test plan to
  JSON and reading it back. A first fix (a kept turn, and the round trip as a gate) measured 180 s and 139 s and was
  then taken back (`595aebacd`); a runner-owned hold on the catalog is work in progress there. The real fix, the
  model's rows (about 8 MB) out of the plans, is designed and not built.
- **Measure all three suites first** (the user: "measure core tests and PCT, maybe they also ballooned? to for same
  reasons").
- **The design, for the user's ruling** (the user: "this needs a design bc for small product queries we probably do
  not want too different plans we probably DO want everything inlined MAYBE but for corpus we obviously want to run it
  exactly ONE time in the right way"); then built across product and test.

### Phase 2. B: the test machinery decides nothing, through the core's real API for it

0. **First, the guards on the boundary this phase moves** (step 9's follow-ups E1 to E3 and its weak guards): rules
   for the ten classes that moved into `testplan` (`VerdictSql`, `CanonRider`, `HostSideBatch`, `ScanOrder`,
   `JsonKeyOrder`, `RelationCountAsserts`, `SeededStores`, `VerdictRoutes`, `ConnectionLets`, `ProgramFacts`: they left
   the lowering's, the planner's and `sql`'s rules and nothing stands in); a check that every test runner test has a
   target; `//core:ladder_report` inside what `CoreTestsReachNoTestMachineryTest` measures, its stale exemption gone;
   `TestMachineryLedgerTest`'s two empty counts, `GuardNamesExistTest`'s silent skip, a planted bite for
   `CoreTestsReachNoTestMachineryTest`; and whether the compatibility code that left the core (the holistic audit's
   finding 9) is under a shape and evaluation guard. **With the user's word, the shrink-only script that follows a
   renamed file** (step 9's F: built and tested, 46 tests, uncommitted in step 9's worktree on
   `claude/shrink-only-renames-xm1q5`; one fix left, the grow-only lookup by the listed path; its own small PR).
1. **The core's real public API for the test runner** (step 9's A; the user: "we have to think about how to truly
   shrink - so we have real set of public APIs in core"): the test runner and compatibility reach 1,325 of the core's
   members and 240 test-only units (`CoreContractLedgerTest` pins both, shrink-only); about a dozen entries, one a
   feature (the assert's meaning, the core planning the verdict, an opaque plan context, the test data planner, the
   effect and seed plans, statement effects, the error), about 1,290 reaches down to about 360. **Its decisions A to H
   are the user's** (the largest: A, the core plans the verdict statement). B's items below are carried out AS these
   entries, in the proposal's order: the assert's meaning and the core planning the verdict first (they are B2 to B4),
   then the rest, then the deletions.
2. **B1 to B9** of `remaining-work-2026-11-30.md`: the database checker's reports heard; every side planned exactly as
   the product plans a query (the verdict-only lane, its wrapper and `lowering/SideOrdinal`'s row numbering deleted);
   the product's real functions run (the lineage tree's printer, `assertJsonStringsEqual`, `assertTestData`); no verdict
   decided in Java (`assertIs`, `assertInstanceOf`); the give-up paths that never fire deleted; the small re-encodings;
   the guard widened; the test environments' converters; the host judge's enumeration leniency (F2).
3. **The let frames become a product feature** (step 9's B; the user: "leave the frame code for now with follow
   up"): the eager let in the product, the test planner's frame entries (`FramePlanner`, `ProgramFrames`, about 47
   reaches) deleted.

### Phase 3. One edition (the user, 2026-11-30: "We have to put as a follow up to have exactly one way for each edition")

- **Two censuses, to be read together:** `edition-switch-census-2026-11-30.md` (eight mechanisms, about thirty values)
  and the holistic audit's (`after-step-9-plan-2026-11-30.md` section 5), which counts some the first does not:
  `platform.Feature`'s flags (one read twice, some that change nothing), the `outsideStore` stamp the lowering reads,
  `parser/GrammarLevel`, the server's door. And a defect: legend-engine's meanings reach legend-pure's door (one edge
  form of `LoweringForms` serves every compatibility style: DECIMAL(5,2) for `parseDecimal`, the lenient `parseJSON`).
- **In order:** stop the growth first (`ArchitectureTest.EDITION_READS_ARE_LISTED` exempts the lowering and the edge
  whole: the holistic audit's finding 4); the edition value and its one package; every reader after the type-checker
  made an ordinary typed call the type-checker chooses (`round`, `substring`, the raise checks, the sort and extreme
  ties, the stamp, the flags, `LoweringForms`, H2's settings, the texts: the old item F); `PlanStyle` deleted; the
  guards. Done when the census reads one.

### Phase 4. One equality, as code

The old item C (the old comparison files folded into the clean classes, one carrier at a time; the landing audit's
deferred items), with the holistic audit's findings 3 (one type rule, in the type-checker, and one registry of the
functions that compare), 6 (the clean classes depend on nothing old), 7 (one ledger counting every bucket against a
stated base) and 8 (no lowering that silently takes the plain comparison).

### Phase 5. The types together, and the wrong answers by database

1. **The holistic audit's two wrong answers** (probed on DuckDB, H2 and SQLite): a comparison in a function's body
   over `Date` or `Number` parameters given columns answers by the database's own `=`, differently per database (ALREADY
   RULED: compared when the query runs, by type and value, so false); an enumeration value mapped from several source
   codes misses the empty-side rule (`!=` drops the row with no value).
2. **Part 2:** class instances, tables and mixed lists (`claude/step-6b-next`), whatever phases 3 and 4 did not do.
3. **The wrong answers by database:** the grid's DuckDB 123 and H2 416 (most of H2's are list operations its dialect
   does not write yet); ClickHouse's grid errors (three dialect fixes parked); Postgres's empty side bound as text;
   **MariaDB PCT channel B** (step 9's G1, older than step 9: an assert's two sides come back in different orders, 9 to
   29 failures a run, 2 or 3 every run; likely an aggregate or list with no ORDER BY in lite's MariaDB SQL);
   **BigQuery PCT channel B** (step 9's G2: 19 tests, "Column N in UNION ALL has incompatible types: INT64, STRING").
   The dialect-only ones may run in a session beside, if the user wants.
4. **An effect's slots are never bound** (step 9's S8 audit; older than step 9; was parked): `PlanRunner.effect` sends
   its SQL without binding its slots, so a table output over a query with a declared parameter or a `file:` source
   would be sent with unbound placeholders.

### Phase 6. Lean SQL on every database

`docs/records/database-recheck-2026-11-26/START_HERE.md`: researched, fourteen ranked fixes, nothing built.

### Phase 7. Close

A guard for every rule `AGENTS.md` still marks "convention" (step 10); `AGENTS.md` rewritten to what is true (among
the false today: "two codes still, until step 6B", the edition seen after the type-checker, `AgreementAsserts`, which no
longer exists, the build rebuild named "current work"); step 9's small items (the stale comments its final audit
lists; the query log's unbounded queue, opt-in; a product sequence of reads alone would run without a transaction,
unreachable today); the scratch branches; full rounds on every database, an outside audit, one pull request to `main`,
the user's word (step 11).

### Any time (small, no phase)

- `//spec:reference_lane` fails: `reference-lane/reasons.tsv` has no reason for the disagreement class `PACKAGE`
  (step 9's G3).

## 4. Decisions waiting on the user

- **Phase 1's design:** the plans of a product query and of a test body, and how a model's catalog rows enter a
  database exactly once.
- **The core's API for the test runner:** the proposal's decisions A to H (`core-public-api-proposal.md`).
- **The shrink-only script following a renamed file** (phase 2, item 0): a change to a guard.
- **`is`:** the product answers identity (it has object identities), or `is` is a refusal by name on lite's own door.
- **"The same JSON document":** a product function, or the assert's own definition (today's record).
- **`eq` of two Pairs or Lists built apart:** confirm the recorded difference (Pure: identity, false; lite: by value).
- **A recorded inconsistency, not fixed:** `abs(1.5 - 2.5)->cast(@Number) <= 1->cast(@Number)` is false while
  `abs((1.5)->cast(@Number) - (2.5)->cast(@Number)) <= 1->cast(@Number)` is true.
- **Read the golden instead of printing the actual** (section 2, item 7): parked until step 9 was done, which it now
  is; ready to put.
- **Slice 7:** the explicit yes to its pins (314 / 17 / 102), and deleting its scratch branches.

## 5. Parked, not forgotten

- **Raw SQL translated as a platform feature, "n in, m out"** (the user, 2026-11-30: "that might leave only a 'take raw
  sql and change it to another dialect' which maybe arguable could be platform feature eventually (that is our sqlglot
  n in, m out idea)"; and "park raw sql translation"). Today the product runs a raw statement as written (Phase 6's B4
  (ii), 2026-11-17), and only the tests' harness rewrites legend-engine's H2 text for DuckDB and Postgres, by regular
  expressions (`compat.RawSqlBoundary`, through `compat.HarnessText`'s two dialects). Lite already has the "m out" half:
  the MIR and its twelve dialects. The missing half is "n in": a SQL parser into the MIR, the statement read as the
  database its connection declares (`writtenFor`) and written in the session's dialect. Built, it would replace the
  harness's rewriting and reverse the "as written" ruling, so it waits for the user's word. Not designed.
- **One statement per body for the host judge** (section 2, item 6; the user: "can defer host judge statment work").
- **legend-engine projects' own SQL-text asserts,** refused by name (CP-4): a ruled follow-up recorded in step 9's
  plan.
- **The automated upstream upgrade** (the user, 2026-11-30: "Ah eventually we want automated upgrade but later"):
  October's build rebuild program (`docs/REBUILD_PROGRAM_2026_10_06.md`), read against the code as it is then.
- **About sixty time-series words** whose refusal check sits on rows a later filter drops.
- **The `map` guard's gap** inside nested filters.
