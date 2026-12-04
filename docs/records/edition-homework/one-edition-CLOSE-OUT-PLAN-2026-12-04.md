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

## 6. ONE PIECE AT A TIME: the queue of record (the user, 2026-12-04)

*The user: "We are doing way too many things at once and getting crazy confused and making tons of mistakes and not
landing anything. How can we be more systematic and actual close real issues one by one single threaded until we finish
this program. Can we go through each piece one by one - either name it done or what it needs to be done to land and then
go through each and do the work one by one to land". This section governs; where sections 1 to 5 differ, this wins.*

**The rules.**
1. ONE piece is in flight. Every other piece is parked on its branch and its session is silent until asked.
2. A piece is DONE only when it is on `main`: its audit clean, the user's decisions for it made, CI and the database
   lanes green on its final commit, merged on the user's word. "Merged on the working branch" is not done.
3. The orchestrator relays only what it has checked itself, and says when it has not (2026-12-04: a roster diff read
   backwards and reported to the user as twelve new failures).
4. The next piece starts when the one before is on `main`, and not before.

**The queue.**

| # | Piece | State on 2026-12-04 | What it needs to land |
|---|---|---|---|
| 1 | WHAT IS ALREADY MERGED on the working branch: batch A, build 1, build 3, build 4, the landing prep | **DONE: ON `main`** (2026-12-04 ~22:05 UTC, PR #148 merged as `987bd963`, the user: "if you feel great, do the merge"): CI 56 of 56 green, the pre-landing audit and the CI fixes' audit clean, the database and heavy lanes differing from `main` in no test. Left behind, owned by the next pull request: the three empty watched pins to delete (`HookLambdasTest.TWO_FORM_CALLERS`, `PlanStyleSurfaceTest.TWO_FORM_EXCEPTIONS` and `OVERRIDERS`); main's CI on the merge commit watched | -- |
| 2 | PRODUCT AND TEST PLANNED ONE WAY (widened 2026-12-04; the user: "are we fixing rows 1&2 as part of Piece2? can we? should we?"). (a) BUILD 2, one preparation in the planner. (b) The planner's "is this a test body?" questions (`ProgramKinds.ownsItsTarget`, `answersAsATest`, the corpus's `catalogPreloaded`; items 3.1 and 3.2 of the list of record): the test planner writes the program and states the target as data, and the planner asks nothing | (a) coded, audited twice, NOT ready (`audit-build-2-round2.md`: moved answers not shown to the user, a false "no new refusal" for sides, no round on its own commit); parked. (b) not started | (a) its audit's fixes, the moved answers put to the user, a round on its own commit, its own pull request. (b) a spike first (does any test answer move; the corpus's timings, since the preload is a speed measure of 2026-12-01), then the build, its own pull request. (a) is not held for (b) |
| 3 | TESTS AS ORDINARY PROGRAMS OVER TWO CONNECTIONS (re-cut 2026-12-04, the user: "that piece maybe needs to be the whole rebuild of referee including that piece"): the referee rebuilt as a program the door writes (their SQL on a reference connection, our query, the product's own comparison), and with it the two things it needs: H2-written raw text adapted by the product's dialects (build 8's part 1), and legend-engine's H2 mode as the reference connection's data, `PlanStyle` deleted (build 8's part 2) | build 8's part 1 half-built and PARKED on `claude/build-raw-sql-f4703r` (resumed for an hour on the orchestrator's own call, which the user had not asked for; parked again); nothing else started | a design on one page and a spike first (how many of the 1,598 row matches hold under the product's comparison; what is declined; the corpus's timings), then the build; build 8's parked code reused or dropped by that design |
| 4 | BUILD 7 (a): the WebAssembly edge | audited, not accepted (one hook moved, not removed); parked | a finish that deletes; any moved route answer put to the user; its own pull request |
| 5 | THE GUARD (build 5) | built, audited twice; parked | pinned once, after pieces 1 to 4 are on `main`; the user rules which number is the headline |
| 6 | THE REST OF THE PROGRAM: the list of record (`one-edition-COMPREHENSIVE-LIST-2026-12-04.md`, about sixty items in nine themes) | not started | after piece 5: walked with the user theme by theme and ordered; each item then takes its turn in this queue |

**Piece 2 (b), what it IS (the user, 2026-12-04, correcting the orchestrator's "handed over as plain data"): "Row 1 is
surely NOT about moving the ifs/flags to data instead? its about actually converging the product and test planning for
real? and 2 yeah should be generic product feature i think - when we start up, load the model so every run uses the load
(there will be a question of other models set later or changes to model i guess?)".**
- *Row 1, converged for real:* ONE planning path and no question asked of a program. Each difference the planner makes
  for a test body today gets ONE rule that holds for a product program and a test body alike, and the question is
  deleted: what a program whose last statement is a value with no value answers; what one ending on a handle answers
  (the test answers nothing, the query door refuses it); what an `execute` of a relation-rooted query answers as a last
  statement; an effect no kind plans (worded two ways today); the target (a test's own, with no declared setup, any
  statement free to read the catalog, a repeatable session, against the runtime's with its declared setup). A boolean
  passed as data is the same branch and is NOT this. Where the one rule changes a product answer, it goes to the user.
- *Row 2, CORRECTED by the user the same hour, after the orchestrator twice proposed changing the corpus's preload
  without having read its record (`docs/records/corpus-catalog-preload-2026-12-01.md`):* "no we tried that for corpus
  already it is no good, we KNOW the corpus uses the metamodel and we KNOW that the corpus is a long running test so we
  KNOW that doing it ONCE upfront with nothing in the plans is the RIGHT/FASTEST way - we dont want to change that. for
  other things, we want to be lazy probably and reuse. the lazy reuse has a json serialization penalty that is huge in the
  corpus so we dont want that". So:
  - THE CORPUS'S PRELOAD STAYS EXACTLY AS IT IS: once, up front, nothing in the plans (77 seconds against 10 minutes; the
    user's rule of 2026-12-01, "Only optimize for this use case ONLY").
  - What this program fixes is only that the option is the test harness's alone (item 3.2): the SAME mechanism gets a
    product caller, a long-running holder of a model loading its catalog once when it starts (the user: "when we start up,
    load the model so every run uses the load"). No new mechanism. Open, the user's own question: another model set later,
    or a changed one (today a process holds ONE preloaded catalog and refuses a second by name).
  - Loading lazily and reusing, for runs that do not preload (the core's tests), is a SEPARATE optimisation and not part
    of this piece; if it is ever built it must put no rows in a plan (the JSON cost).

**Piece 3 after its spike (2026-12-04; two rounds on `claude/spike-referee-f4703r`, `db030f215`, each independently
audited: `builds-2026-12-04/audit-referee-spike.md`, `audit-referee-spike-round2.md`).** The referee rebuilt as an
ordinary program is NOT VIABLE NOW, and the reason is the plumbing, not the percentages: the product cannot run one
program over two databases (exec's sessions are one to a program; a run starts no run), the declared types do not reach
the door, and 392 graph-fetch matches were never measured. Measured in the form that plans, under the corpus's own
equality: 924 of today's 1,610 matches on DuckDB (57%) survive strictly; the "85%" is an arithmetic bound, not an
estimate. The record's "smallest honest improvement" is not well defined yet (its verdict would have to move after the
body, a new call of the referee's hook; the graph path keeps most of the referee's comparison; its cast is a Java
conversion in exec's decoder, not a database cast, with no register row). The spike's "silent runtime override" is
register row S187, ruled by the user on 2026-11-10 (legend-engine runs on the `from()`'s runtime; lite lets a given one
win): not a new finding. Its one-line `Fold` change moves answers on H2, Postgres and Snowflake and is NOT landed.
*The orchestrator's recommendation, put to the user:* piece 3 goes back to what the user ruled that morning, standing on
its own: H2-written raw text adapted by the product's dialects, and `PlanStyle` deleted (build 8, half-built, parked).
The referee stays as it is until the product can run one program over two databases, which is a product feature to be
decided on its own merits; the research (15 of 15 checked claims right) is kept for that day.

**Piece 3 as it stands after the user's words of the same evening** ("i dont mind the referee not being a pure program, it
really is for QA purposes so it does not need to be some polished thing - what i dont want though is a bunch of hacks
bleeding into the product bc of it"; and, of the H2 text: "so really what we need is a executeInDb() test function that
does some dialect stuff? Is it better to encapsulate that in a executeInDB or in the Planner?", answered: declared by
`executeInDb` and by a connection's setup SQL, adapted by the target database's SQL writer, the planner only carrying;
"okay"):
- (a) H2-WRITTEN RAW TEXT ADAPTED BY THE PRODUCT'S SQL WRITERS, `PlanStyle` DELETED (build 8, half-built, parked). The
  text is the corpus's own data setup (about 2,250 `executeInDb` calls and the connections' setup SQL), which must run on
  the lane's database for our query to have its tables; it is not the referee's. Raw SQL is test-road only (register
  S307), so the adapting code is reached by tests alone: the trade the user accepted that morning.
- (b) THE REFEREE STAYS QA MACHINERY and is not rebuilt; what it leaks into the product and the test runner is taken out
  (items 4.1 to 4.3 of the list of record: the compatibility classes inside the test runner, every DDL rendered a second
  time for the reference H2, the "do you record?" branches, the referee's fields in the run's result types). Sized and
  ordered when the piece's turn comes.
- NOT in this piece: a product that runs one program on more than one database (the one thing that would reopen a real
  rebuild; a product feature to decide on its own merits).

**Piece 2A, the rule for converging (the user, 2026-12-04, correcting the orchestrator's "the product statement road's
behaviour is the one"): "you are correct that we MUST converge the product and test - that does not mean you have to pick
the current product behavior if the test behavior (or something else) is BETTER/MORE CORRECT etc - our choice, but
obviously has to pass the upstream tests".** So for each difference between the roads (which lets enter; whether a
frame's chain is inlined again; whose feature flags are settled; allocations and lineage preparing on their own): both
candidates are measured on every road, with why each road has its rule and what Pure means there; the better one is
chosen on its merits by the orchestrator and, where a product answer changes, ruled by the user; the upstream suites
pass. Never: both kept, or a setting that keeps a road's old behaviour.

**Piece 2A, the four differences measured both ways (2026-12-04, `claude/build-2a-road-f4703r` at `200b9cae6a`, its
record `build-2a-round4.md`; the fourth audit, `audit-build-2a-round4.md`). The orchestrator's reading:**
- *Flags:* the statement road's rule on every road (a side's own `withFeatureFlags` settled as a statement's). Measured:
  moves nothing. The other way loses legend-engine's `CORRECT_SQL_SUBSTRING_INDEXING` on three edge tests. DECIDED.
- *Allocations and lineage through the one preparation:* moves nothing. DECIDED.
- *Lets:* keep the lets a statement or side READS, a JSON URL's `${name}` counted as a read. Measured: the upstream suites
  move nothing; one product answer moves (lite's query door fills `${who}` from a let bound to a literal: "Ann Smith"
  where it answered "${who} Smith"), which is the URL rule and the user's to rule. Pure evaluates every let; lite plans an
  unread let as its own statement whatever the rule, so no error is lost.
- *A frame read more than once:* Pure binds a value once. Counting pastes per side (as built) computes a frame two or
  three times inside the database judge's one fused statement (two ladder goldens), so it is wrong in principle; reading
  by reference everywhere keeps it once, moves no answer, grows one corpus family's SQL a little. The right unit is the
  statement the database runs: not measured.
- *Still structural, per the fourth audit:* a side resolves in the test body's shared lets, so what it keeps depends on
  what was planned before it; and the frame rule's unit. Both are where a test body is planned unlike a program: the
  proposal put to the user is to design 2A and 2B as one piece, "a test body planned as a product program".

**Piece 2 as ONE piece (the user, 2026-12-04: "Lets do Piece 2 design and spike", after the orchestrator's account that a
cut 2A deletes no hook or flag and adds about 150 lines of main code, by the program's own measure not consolidation): "a
test body planned as a product program".** 2A's proven parts (flags settled alike, allocations and lineage through the
one step, one refusal caller) are its first commits; it is done when the planner asks nothing about whether it plans a
test, the measured hooks, flags and main code go down, and an audit says so. The orchestrator writes the design on one
page (research first, read-only); a spike measures it; the user rules what moves; then the build.

**The list of record mapped onto the pieces (2026-12-04, the user: "Let's look at everything we wanted to do in this
program - especially the other 60 places we wanted to fix - what overlaps with 2 and 3 and what's separate").** Item
numbers are `one-edition-COMPREHENSIVE-LIST-2026-12-04.md`'s.
- *Closed or mostly closed by piece 1 (on `main`):* 8.1 (the red list), 8.2 (the rosters and the moved verdicts, ruled),
  7.5 (this program's pending marks; older ones remain), 9.1 in part (`AGENTS.md`'s seam table and the SQL-text line).
- *Piece 2 (a test body planned as a product program):* 3.1 and 3.2 (the planner's test questions; the preload option),
  4.7 (the let frames), 4.5 in part (the test checker deciding in Java), 3.11 (test-data generation: the platform
  functions package), 1.1 in part (`OfTheDatabase` read by the planner's preparation), 2.4 (legend-engine's asserts
  recognised by name in the test planner), 4.6 (the core's contract with the test runner changes most here), and from 5.2
  the instance comparison by key or identity the spike lost.
- *Piece 3 (H2 raw text in the product, `PlanStyle` deleted; the referee's leaks out):* 3.3 (the SQL writer hook), 4.1 to
  4.3 (compatibility's classes, the referee's DDL and "do you record?" in the test runner, its fields in the run's
  result types), 4.8 (options only compatibility sets), 5.3 in part (the referee's own row comparison), 6.3 in part (a
  second seed renderer), D4.
- *Piece 4 (the WebAssembly edge):* the wasm half of 3.10.
- *Piece 5 (the guard):* 7.1, 7.2, 7.4, 7.6.
- *SEPARATE, not in pieces 2 to 5:*
  - E. THE EDITION CONFINED TO THE TYPE-CHECKER (theme 1: 1.1 to 1.7): the program's own stated goal. Edition code read
    after the type-checker (37 core sites), `platform.Feature` carried through the planner, the 69 edition-only
    functions in the core's catalog, the grammar as a parser mode, where a project declares its edition.
  - L. THE LIBRARY PER EDITION (theme 2: 2.1 to 2.3, 2.5 to 2.8): legend-engine's vocabulary out of the core's library.
    It meets piece 2's platform-functions package (functions offered at some doors only) and should be designed with it.
  - F. FLAGS AND SIDE CHANNELS (3.4 to 3.9, the rest of 3.10): door-written typed nodes, eight flags the edge sets, "what
    am I" methods, debug and tolerant switches, catches that absorb an upstream shape; `DecisionProbe` (3.8) is a plain
    deletion.
  - Q. ONE EQUALITY (5.1, 5.2): the product's two comparison codes and the ledger; it meets piece 2 at the host judge.
  - X. THE EDGE'S OWN DEBT (6.1 to 6.7): test-only code shipped, the service-test runner (a ruling), second
    implementations, Java computing at the edge, the print rule's list, dead code, edge-only members.
  - T. TESTS AND RECORDS (8.3 to 8.7) and DOCUMENTS (9.2 to 9.5).
  - D. DATABASE-SPECIFIC (BigQuery's 19, MariaDB's list order, and the rest of section 10's): about a database's answer,
    not who is asking; recommended as its own program.

Dropped: build 7 (b) (it removed no call).
