# The one-edition program: the close-out plan (2026-12-04)

*Written at the user's word: "We can't keep deferring all of these problems we keep finding ... we need a holistic
plan not a 'put it on the list to do later' mentality that shifts responsibility - we as part of this program are the
owners and responsible party to fix all of this." This page REPLACES every "follow-up outside the program", "known
remainder" and "left, named" in the builds' records: each is an item below, owned by this program. The program is
closed when every line of section 2 is ticked, and not before.*

## 1. The rules of the close-out

1. **Nothing is deferred.** An item leaves section 2 only by being DONE (its "done when" measured) or by the user
   ruling, in their words, that it is an allowed difference. "Follow-up" is not a state.
2. **Green first.** Nothing new starts until the working branch has zero red checks and zero "pending the user's
   word" marks (phase 0). Red hides new breakage.
3. **Land in phases, close at the end.** Each phase ends green and lands on `main` through a pull request with full
   CI and the database lanes, on the user's go. Landing a phase is not closing the program.
4. **The guard is a ratchet from phase 0 on:** nothing new, numbers only down. It becomes the PROOF only in phase 4,
   when the user rules the short list of allowed differences.
5. **A count is never the goal.** Each item's "done when" is a thing deleted or a behaviour shown, with the number as
   its evidence. No item is closed by a label.

## 2. Everything that is open, by the user's seven headings (SUPERSEDED the same day)

*The user: "My list was indicative not complete." Six independent sweeps then found this section to miss most of what is open (38 of the 56 items the program had itself written down, and far more in the code). THE LIST OF RECORD IS `one-edition-COMPREHENSIVE-LIST-2026-12-04.md`; the phases of section 4 are re-cut from it once the user rules its scope. The table below is kept as first written.*

| # | Item | Phase | Done when |
|---|---|---|---|
| **R** | **Red tests, lanes and guards** | | |
| R1 | The comparison code's ledger red (12,112 against 12,070) | 2 | The referee compares rows with the product's own comparison, its private one deleted; the ledger at or below 12,070 with NO file added to make it so |
| R2 | Exact generated numbers stale (the native table's kinds, the parser's count, the native claims) | 0 | Regenerated once on the integrated tree, each moved line attributed |
| R3 | The ceiling of natives upstream lacks (181 against 179) | 0 | The user's word on the two lite natives, or the two removed |
| R4 | Three door-parity lanes (one red on `main` too) | 0 | Regenerated once; every moved line read |
| R5 | The corpus rosters stale | 0 | Regenerated once, every moved answer ruled first |
| R6 | Every guard row marked "pending the user's word" (the core's contract counts, ledger sizes, the walled ceiling, the door's size, plan-data rows) | 0 | Each ruled, or its growth removed; zero such marks in any guard file |
| **F** | **Flags and enums** | | |
| F1 | legend-engine's grammar level handed to the parser (2) | 1 | The parser reads one grammar; legend-engine's door refuses lite-only syntax itself; the parameter deleted |
| F2 | The composer's layout chosen by legend-engine's route (3) | 1 | The route passes the request's own field; no default chosen by a door reaches the composer, or the user rules it the presenter's format |
| F3 | The harness's session policy handed to an audience | 1 | Deleted |
| F4 | A route's constant the test-data planner words a refusal by | 1 | Deleted; the route words its own refusal |
| F5 | `nonExecutable` set by the SQL-text door | 1 | The type-checker writes `toNonExecutableSQLString` as its definition for legend-engine's code; the door sets nothing |
| F6 | "What am I" methods compatibility answers (3, beside the edition's) | 1 | Deleted or shown to be the product's own question |
| F7 | A text label compared with a literal in the planner (the test-data generator's flavour); the "written for H2" label a dialect compares | 1, 2 | A typed variant; the H2 label gone with S1 |
| F8 | Flags no guard can see (a field left empty on purpose, a label, a number code) | 1 | One read-through of every value compatibility writes that product or test-runner code reads, by an independent auditor; its findings fixed; the report filed with none open |
| **S** | **Side channels** | | |
| S1 | Compatibility counting in the core's process-wide census | 1 | The count lives in the harness's own report |
| S2 | Plain Java functions compatibility hands the product (13) | 1 | Each deleted, or named in the ruled list of section 3 |
| S3 | A do-nothing or "product" object chosen by name (9 objects, 29 reads) and class-identity tests (9) | 1, 4 | Each deleted with its hook, or shown to choose nothing by who is asking |
| S4 | Static mutable state in compatibility | 1 | Listed from the existing guard; each per-run or deleted |
| **A** | **Architecture** | | |
| A1 | The SQL writer is a hook: the harness subclasses two dialects to translate H2 setup text, and an entry hands them over | 2 | Setup text read into typed tables and rows at the door (model and body); the two subclasses, the entry, the pattern translator and the label deleted; `PlanStyle` plain data |
| A2 | The referee's ledger planned for the harness (4 calls, one flag) | 2 | The reference H2 seeded from the same typed setup as the lane's database; the planning-time calls and the flag deleted |
| A3 | The seed SQL text's hook in the test planner | 2 | With typed setup, the text a test asserts on is written by the door from typed data; the hook and its do-nothing twin deleted |
| A4 | The WebAssembly edge serving lite's own paths from a copy of the tab's models | 0 | The edge hands those paths to the product's tab boundary; two hook types gone |
| A5 | The order rule for asserts reached twice; the test run's two entries | 0 | One each |
| A6 | A plan executed with parameter values worded as a ruled refusal | 0 | Its own sentence, tested |
| **L** | **Libraries tangled** | | |
| L1 | One built-in library for every edition: 156 types and about 41 native names that are upstream's alone (36 types unsure) | 3 | The core's library holds the language and the product; legend-engine's and legend-pure's vocabulary is a library the edge supplies for code of that edition; the generator no longer reads the edge's Java |
| L2 | The core naming upstream's concepts to refuse them (about 107 places in 33 files) | 3 | Lite's edition does not have the names: one mechanism refuses an unknown name; the per-name refusals deleted |
| L3 | No guard reads the library file or a table definition | 3 | A guard that gives every declaration, table and native an owner and fails on an upstream-only one in the core |
| L4 | A rule in `AGENTS.md` cites a method that moved (`Runner.registerLibrarySource`; the guard test itself exists, in the corpus's tests, and guards the corpus harness's loading, not a product road) | 0 | Corrected on the user's word |
| **H** | **Hooks not deleted** (25 by the old measure) | | |
| H1 | The SQL dialect types and the writers' entry (5) | 2 | A1 |
| H2 | The server's lite routes reused by the edge (3) | 0 | A4 |
| H3 | The test run's: the hearing at an assert, the run, the ledger, the test plan's extension and its codec, the print's note, the SQL-text node's record, the order rule's callback, the audience, the seed SQL, the test-data callbacks (about 12) | 2, 4 | Each deleted (A2, A3), or placed at ONE ruled seam with one way in, or ruled by the user as the test run's one conversation with the harness (print, word, judge) |
| H4 | The edition's (the rows, the comparison rule), the presenter's (the result writer, an error's words), the server's mounts | 4 | Ruled as the allowed list of section 3, each with its one place |
| **T** | **Dead tables** | | |
| T1 | Seven plan tables nothing fills; one more table and four functions that are upstream's alone | 3 | Deleted with L1 (their classes move to legend-engine's library) |

## 3. What "done" is: the allowed list, ruled once by the user (phase 4)

Behaviour may differ by who is asking in these places and no other; the guard refuses anything outside them:
1. the type-checker reading the code's edition (meaning, and from phase 3 which names exist);
2. a door rewriting or refusing a program before planning;
3. a door writing the answer in its format;
4. the test run's one conversation with the harness at an assert;
5. which doors a server serves.

## 4. The phases

| Phase | What | Ends when | Size (an estimate) |
|---|---|---|---|
| 0 | FREEZE AND GREEN: finish build 2, the guard as a ratchet, the small fixes (A4, A5, A6, L4), ONE re-pin of everything generated, ONE batch of rulings on moved answers | Zero red, zero pending marks, landed on `main` | Small: days |
| 1 | FLAGS AND SIDE CHANNELS (F1-F8, S1-S4) | The guard's flag counts read zero beside the edition; the read-through filed with none open; landed | Small to medium |
| 2 | SETUP TEXT AS DATA (A1-A3, H1, R1, F7): a census of the corpus's setup statements first, then the reader at the door, then the deletions | The SQL writer is no hook; the ledger and the seed-SQL hook gone; the comparison ledger down by deletion; landed | Medium to large |
| 3 | A LIBRARY PER EDITION (L1-L3, T1): a design the user rules, then the split | The core's library and system store hold nothing that is upstream's alone, held by a guard; landed | Large |
| 4 | THE PROOF (H3, H4, S3): what is left placed at its seam; the user rules section 3; the guard pins it; the old guard retired; `AGENTS.md` brought in line | Every line of section 2 ticked | Small |

## 5. What the user is asked, and only this

- The shape of this plan.
- Phase 0: one sitting on the moved answers (`builds-2026-12-04/FOR-THE-USER.md`), each with a recommendation.
- Phase 3: the library design, before it is built.
- Phase 4: the allowed list of section 3.
Everything else is this program's to decide, build, audit and fix.
