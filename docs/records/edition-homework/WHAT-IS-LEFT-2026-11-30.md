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
   **[~] Built on `claude/step8-part-b-next` (2026-11-30):** measured with the imitation off, 897 of the 898 DuckDB corpus tests
   it changed a statement of still pass; the one that does not, `testMilestoningQueryWithGroupByFilterWithMilestoning`
   (a `joinStrings('*')` over a group whose order its query does not define), fails on DuckDB by the user's ruling that
   day ("okay lets fail that test - seems like a bad test to depend on without ordering"; register S446, DuckDB's fail
   roster, and out of its unordered-chain register). Deleted: `edge/StableScanOrder`, its hook and the edge's
   override, the corpus lanes' flag and the engine-order register; `sql/ScanOrder` stays, the assert boundary's own
   order and not the imitation. The corpus's rosters and recordings are regenerated by a separate round.
   **Carried by step 9** (the same day, which lands first and owns the files it moved): the same deletion on step 9's
   files (`compat.HarnessText`, the harness's `StableScanOrder`, `testplan.ScanOrder`); part B's merge drops its copy
   (done 2026-12-01, the merge of step 9 into part B).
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
   **[~] Built on `claude/step8-b8-scalars` (2026-11-30):** `pure/v1` execute answers a value (legend-engine's
   relational frame of a `dataTypeBuilder`, its column lite's statement's `value`, S447; a String or Boolean the program
   wrote, folded, bare, S449) and lifts a print at the end of a user's query with the same edge code
   (`PrintedRelations.lift`; `PrintedRelations.Lifted.printed`, the one composition PCT's route calls too), the
   relation run by the route's own runner and legend-pure's text written in Java (S448: legend-engine casts the first
   column per row on H2 and fails on DuckDB). Arrow keeps refusing a value by name. After the user's rulings of
   2026-11-30: a query with no store runs on the storeless runtime (lite's in-process DuckDB) and is answered bare, as
   legend-engine answers it; a mapped property's plain read is labelled as legend-engine labels it; the rows S447-S455
   ruled (S451 and S454 removed, their differences gone). Their review (2026-11-30): a storeless query runs on the
   platform's own engine, filled with nothing; S456 and S457 drafted for the user's word.
9. **`pure/v1`'s answers side by side with a running legend-engine.** The server's legend-engine answers (a table, a
   graph fetch's objects, each cell kind: a Float, a NaN, a Decimal, a date, a date-time) are written in Java at the
   edge as legend-engine's serializer writes them, READ from its source and pinned by lite's own recording
   (`PureV1EdgeGoldenTest`); no check runs the same requests through a running legend-engine and compares the JSON.
   Add that run, with the result JSON item (1) and the scalar answer (8). *(The user, 2026-11-30: "Add it to list
   for B".)*
   **[~] Built on `claude/step8-b8-scalars` (2026-11-30):** slice R's oracle already runs the net's requests through
   legend-engine in-process on H2 and DuckDB and compares the JSON path by path
   (`//tools/engine-runner:pure_v1_oracle_test`, in `//gates:heavy`); the list grew by 27 requests (each cell kind: a
   NaN and an infinity, a Decimal, a midnight date-time, a Boolean, Strings with a solidus, a tab and U+2028; values;
   prints; storeless values), each difference a register row (S447-S455, ruled by the user 2026-11-30) or an earlier one
   (`docs/records/engine-oracle-pure-v1-2026-11-18.md`, section 9). Not yet in it: a graph fetch's objects (the
   requests' model holds no class), lite's net on DuckDB beside legend-engine's DuckDB answers.
   **[~] Round 2 (2026-11-30, `claude/step8-b8-scalars`, BURNDOWN B12):** lite's net recorded on DuckDB and set against
   legend-engine's DuckDB answers; a graph fetch asked (legend-engine refuses it, the requests' table has no primary
   key: objects against objects left for a model with one); a write program's count asked and built (`1`, bare); a
   query with no store under Arrow answered in JSON as legend-engine answers a constant; S460 to S463 drafted (the
   oracle record's section 10).
10. **Small items.** A guard for "one printer per format" (A10 (b)); a note at the top of the printed-asserts design
   record saying what was built instead (C4); the scratch branches deleted or named as kept (E6).

## 3. After steps 8 and 9 land: the plan PR #141 landed with

*(`remaining-work-2026-11-30.md`, sections A to G; its own wording governs.)*

- **A. Take steps 8 and 9 in.** Merge `main` into the working branch; the equality grid, both guard groups and the probe
  sets against their baselines before anything else changes.
- **B. The test machinery decides nothing** (the user, 2026-11-29: the tests must "actually reflect and TEST what the
  product/platform actually does"; the Java host judge is the one ruled exception). In order:
  1. let the database checker's reports reach the lanes' ledgers (today they are compared and dropped);
  2. plan every side exactly as the product plans a query: delete the verdict-only lane and the wrapper that adds its
     own columns and orderings, the side's kinds from the type-checker alone;
  3. make asserts run the product's real functions: the lineage tree's printer, `assertJsonStringsEqual` (and decide
     whether "the same JSON document" is a product function), `assertTestData`;
  4. decide no verdict in Java: `assertIs` and `assertInstanceOf`;
  5. delete the checker's give-up paths that never fire (about 35);
  6. the small ones (Java constants written as rows, the `TDSNull` sentinel string, a cast that loses a Decimal's scale
     past 18, a failure record's spelling);
  7. widen the guard so none of this comes back;
  8. the test environments: PCT's value converter (re-spells only, or recorded) and the Java functions the corpus
     registers into H2, which the product's H2 never has;
  9. the host judge's enumeration leniency (F2), legend-engine's door answering as legend-engine does.
- **C. One equality, as code.** Fold the old comparison files into the clean classes, one carrier at a time, until one
  class writes the comparison of two values; the ledger proves the code shrank (it is 44 lines over its start until
  this is done). Then the deferred audit items: a fallback kept for six corpus tests, type decisions left in the lowering,
  a guard that only prints, the probes owed.
- **D. Wrong answers by database.** The equality grid's wrong places, DuckDB 123 and H2 416 (most of H2's are list
  operations lite's H2 dialect does not write yet: H2 has arrays, AGENTS.md common mistake 12); ClickHouse's grid errors
  (three dialect fixes parked unverified); Postgres's empty side bound as text. Dialect-only fixes can run beside B.
- **E. Part 2, re-read.** Class instances, tables and mixed lists: whatever C and D did not already do, item by item.
- **F. The rest of the door's table into the type-checker, then step 10.** `round`, `substring`, the raise checks and the
  sort and extreme ties move to the type-checker's side as the comparisons did; then the old switch machinery is
  deleted and every rule AGENTS.md still marks "[CONVENTION until ...]" gets its guard.
- **G. Step 11.** Full rounds on every database, an outside audit, one pull request to `main`, the user's word.
- **H. Exactly one way per edition** (the user, 2026-11-30: "How many different flags do we have that say to do things
  in pure vs engine vs lite - seems kind of crazy? We have to put as a follow up to have exactly one way for each
  edition"). Eight mechanisms carry the choice today, about thirty named values among them: the plan style (7 values),
  the 14 questions a style answers, the planner's edition, the lowering's edition table, the type-checker's comparison
  rule, the door's body rewrites, the test run's audience (host forms, run hook, audience) and the harnesses' own two
  switches. The target is AGENTS.md's edition ruling: one edition value carried by the code, read once by the
  type-checker, format alone at the door, and a guard pinning the reads at one. Census and steps:
  `edition-switch-census-2026-11-30.md`. It overlaps F (the door's table into the type-checker) and is done when the
  census reads one.

## 4. Decisions waiting on the user

- **`is`:** the product answers identity (it has object identities), or `is` is a refusal by name on lite's own door.
- **"The same JSON document":** a product function, or the assert's own definition (today's record).
- **`eq` of two Pairs or Lists built apart:** confirm the recorded difference (Pure: identity, false; lite: by value).
- **A recorded inconsistency, not fixed:** `abs(1.5 - 2.5)->cast(@Number) <= 1->cast(@Number)` is false while
  `abs((1.5)->cast(@Number) - (2.5)->cast(@Number)) <= 1->cast(@Number)` is true.
- **Read the golden instead of printing the actual** (section 2, item 7): a change to the print rule's item 3; parked
  until step 9 is done.
- **Slice 7:** the explicit yes to its pins (314 / 17 / 102), and deleting its scratch branches.

## 5. Parked, not forgotten

- **Raw SQL translated as a platform feature, "n in, m out"** (the user, 2026-11-30: "that might leave only a 'take raw
  sql and change it to another dialect' which maybe arguable could be platform feature eventually (that is our sqlglot
  n in, m out idea)"). Today the product runs a raw statement as written (Phase 6's B4 (ii), 2026-11-17), and only the
  tests' harness rewrites legend-engine's H2 text for DuckDB and Postgres, by regular expressions
  (`compat.RawSqlBoundary`, through `compat.HarnessText`'s two dialects). Lite already has the "m out" half: the MIR and
  its twelve dialects. The missing half is "n in": a SQL parser into the MIR, the statement read as the database its
  connection declares (`writtenFor`) and written in the session's dialect. Built, it would replace the harness's
  rewriting and reverse the "as written" ruling, so it waits for the user's word. Not designed.

- **An effect's slots are never bound** (found by step 9's S8 audit, 2026-11-30; older than step 9): `PlanRunner.effect`
  sends `e.sql().planned()` without binding its slots, yet an effect can carry them (`OutputPlan.make`'s
  `CREATE ... AS` copies the rows' slots; `admitSources` walks an effect's slots). A table output over a query with a
  declared parameter or a `file:` source would be sent with unbound placeholders. Both walks did the same.

- **The corpus speed work** (`claude/system-store-once-wip`; `docs/records/corpus-speed-2026-11-29.md`): 533 s to 100 s
  measured; the real fix, keeping the model's 8 MB of catalog rows out of the plans (a private catalog per runner,
  loaded once, torn down at the end), designed and not built; why 224 corpus tests are routed to the catalog where one
  reads it, uninvestigated.
- **Lean SQL on every database** (`docs/records/database-recheck-2026-11-26/START_HERE.md`): researched, fourteen
  ranked fixes, nothing built.
- **About sixty time-series words** whose refusal check sits on rows a later filter drops.
- **The `map` guard's gap** inside nested filters.
