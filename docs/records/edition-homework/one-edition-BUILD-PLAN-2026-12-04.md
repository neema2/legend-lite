# The one-edition program: the design and the build plan of record (2026-12-04)

*Written when the user called time on measuring (2026-12-04: "should wrap up measurements and get to actual real plan
and execute for real - do we have a holistic design and plan now"). This page is the plan that is EXECUTED. The
direction and its reasons are `one-edition-CLEAN-SHEET-2026-12-04.md`; every measurement and audit behind a line here
is in `spikes-2026-12-03/RESULTS.md`. No new spike is started; a build that meets something unknown stops and says so.*

## 1. The design, on one screen

| Part | End state | Proven by |
|---|---|---|
| Meaning | each edition's meaning is ordinary calls the type-checker writes; nothing after it sees an edition | landed before this program's last leg |
| A door | a request in, a program out (or a refusal by name); a typed answer in, upstream's format out; connection differences are data | landed, but for `PlanStyle` (build 4) |
| The test run and the harness | the run calls the harness only AT AN ASSERT, with typed values: print this side; word this error; judge these sides | printing and wording: build C, merged. Judging: spikes D5, E, E2 |
| An SQL-text assert | recognised ONCE by the door before planning and replaced by one generic node; the test planner plans it as it plans any assert and knows nothing of SQL text; its rows always decide; the old arm and its six classes are deleted | spike E (1,656 of 1,694 asserts a lane, corpus identical), E2 (no verdict moves), both audited |
| The planner | ONE preparation for a statement, an assert's side and a helper's root | spike F (corpus and PCT identical), audited |
| legend-engine's plan and SQL texts for tests | NOT WRITTEN (refused by name, as lite's own door refuses them); no plan handles; the step after inlining left with DDL text and seed SQL only | priced (inherent price: four passing tests); THE USER'S DECISION, section 3 |
| H2 setup SQL | stays a dialect the harness supplies, chosen by connection data | no work |
| The proof | a guard that reads the compiled classes: a POINT has one way in; a LAYER the product would have anyway is reported; calls from the middle into compatibility-only things are zero | the scoreboard spike; the measure is the user's to rule (build 5) |

## 1a. The standing rule for every build, and how it is held (the user, 2026-12-04)

**The user's words:** "keep going don't stop until fully done with 'one edition' make sure everything sticks to our
tenets of not checking or building new hidden flags or enums or 'ifs' or workarounds or hooks that change behavior or
hidden checks for what edition is being run".

**What holds it mechanically today** (each fails the build; pins move down with a dated note, up only on the user's
word):
- a NEW hook type, a new call into a hook, a new "what am I" method: `OneSeamLedgerTest` (it finds the hooks from the
  compiled classes itself; shrink-only; two planted violations prove it bites);
- a NEW read of the edition after the type-checker: `EditionReadsLedgerTest`, `SystemEditionReadsLedgerTest`, and
  `ArchitectureTest`'s edition rules (a planted reader fails; nothing decides by what an edition swapped);
- a hook implemented outside the edge, by a class or by a lambda; a product member or a piece of plan data only the
  edge uses; a product form handed a function it never calls: `HookRulingTest`, `HookLambdasTest`,
  `EdgeOnlyMembersTest`, `EdgeOnlyDataTest`, `ProductFormsUseTheirArgumentsTest`;
- the product branching on upstream's shape or carrying upstream's spellings; the product's build reaching the edge
  or the test machinery: `UpstreamBranchesTest`, `CompatSpellingGuardTest`, `EdgeSeparationTest`, the architecture
  tests' walls;
- the old mechanisms staying deleted: `OneEditionFinishLineTest`.

**What no guard sees today, found so far only by the audits** (each was found at least once in this program):
- a hook passed as a JDK function type (a `UnaryOperator`, an `IntFunction`, a `BiFunction` parameter or field): the
  first guard does not count `java.*` types;
- a flag carried as DATA: a field a door writes on a node or a plan record that product or test-runner code then
  branches on (an enum value such as a text-only fold; "is this field null"; a label compared with a literal);
- an `instanceof` of a compatibility-only judgment or record inside the test runner;
- a catch that turns a refusal into another path.
Build 5 makes the scoreboard the guard, and it counts the first two kinds (function-typed doors; flags). Until then
they are held by the audit below, and a build that needs one STOPS and says so.

**THE HIDDEN-SWITCH CHECKLIST: every build's independent audit answers each line, with file and line, for the whole
diff of main code** (and the working session checks the audit's answers in the code before merging):
1. Every new interface, abstract class, function-typed field or parameter (JDK function types included), and who
   passes or implements it differently: a door, the harness, the edge?
2. Every new boolean, enum, nullable field or parameter that code branches on, and where its value comes from. A
   value a door, the harness or an edition sets, directly or as data on a node or a plan record, and that product or
   test-runner code branches on, is a FLAG, whatever it is called.
3. Every new `instanceof`, cast or class comparison of a type only compatibility implements or only a door writes,
   outside compatibility.
4. Every new method that answers "what am I" or "who is asking", and every comparison with a named door, style,
   product object or do-nothing object. Every do-nothing object put where a null stood.
5. Every read of the edition outside the type-checker's one reader.
6. Every comparison of a NAME (a function's, a test's, a dialect's, a label's) that selects behaviour.
7. Every new catch that continues on another path, every default arm, every "if absent, assume".
8. Every guard row that grew and every rule that reads looser than before.
A build passes only with each line answered "none", or each finding either removed or put to the user by name.

## 2. The builds, in order

Every build: its own session from the working branch (`claude/c07-wip-z7trsb`), the spike's branch as its reference
and never its base; staged commits; both corpus lanes against the baseline, the guards, the focused round, PCT; an
independent audit given this page and the diff; then merged onto the working branch by the working session. Guard
rows that grow are marked pending the user's word. Nothing reaches the step branch before the landing (build 6).

**Build 1. The SQL-text assert in its final form.**
- The door's one rewrite (after the print rule's) claims EVERY SQL-text assert shape: spike E's 1,656 a lane and the
  38 it left (10 in an unrolled map, 5 on a second runtime, 6 `toSQLString` over several statements or a helper, 8
  whose frame is a helper's call, 6 population, temp or statement-let routes, 2 String overloads, 1 other). An assert
  that only looks like one is NOT claimed (`executeProjectWithNestedDerivedProperty` compares executed rows as JSON).
- One generic node in the typed tree; the rows' query CARRIED, not walked. The test planner's generic path knows no
  text: the fold, the origin label and the count are data on the node or gone; compared sides of any type.
- The rows always planned and always read, as the assert's sides; the golden always replayed; rows that cannot be
  PLANNED handed over as a value (the base's closed list, the error's record); a read that fails at RUN raises.
- At the assert, ONE call to the harness with typed sides, a verdict back. The hold, the decision after the run, the
  kept-back reports, the harness's own reader and listener: deleted.
- The old arm deleted: `EngineTestText`, `NoEngineTestText`, `TextCollector`, `TextAsk`, `TextPlanned`,
  `EngineTextGates`, `EngineTextPlanning` (a typed utility the door needs moves to a public place), the recognition
  in `SqlTextVerdicts`, the side-marking call in `BodyDriver`.
- The work the arm's gates did BEYOND the arm moves to the door with them (spike E4's finding): the rewrite of a
  total dual golden to an `assertEquals`, reached today only through the gate `isRoot`; without it one accepted test
  loses its witness and seven failure messages move.
- Spike E4 (2026-12-04) proved every shape claimable at the door, the arm answering zero on both lanes. Two tests
  moved while our text was a side (system-routed bodies: `testViewChainsWithBusinessDate`,
  `testToSqlStringReplaceTablesPostProcessor`); its last experiment showed both pass, with no planner change, once
  the node carries NO text of ours. So:
- **THE NODE CARRIES NO TEXT OF OURS** (the golden and the rows; the user has ruled the texts are not written for
  tests): a declined replay or rows that cannot be planned fail the assert in the harness's words; the door drops the
  lets nothing reads any more, keeping any whose value has an effect. Our SQL and plan texts are still answered by
  the step for whatever the door does not claim; their deletion is build 3's.
- STARTED 2026-12-04 on the user's conditional go ("We can start build 1 but ... are we sure we don't want to
  test/spike those first"), the condition met by spike E4.
- A match of nothing against nothing reported as its own outcome; the tests that hold only such matches listed.
- DONE WHEN: no verdict moves DOWN on either lane; the ten that move UP are listed with the rows compared (measured
  by spike E4 on both full lanes: nine `planToString` tests whose text could not be made on the base, seven of them
  matching nothing against nothing, and one cross-database plan test); every moved failure message is listed by
  cause (about 96 a lane against the baseline, all in tests that fail both ways); `EngineTestText` and
  `TextCollector` have ZERO calls and no class; the first guard's and the scoreboard's numbers are reported; the
  audits' conditions for spikes D5 and E are each closed or answered.

**Build 2. One preparation in the planner.** After section 3 is answered and spike F's follow-up (F2) is in.
- `BodyPlanner.inlined` as the one preparation and the one place the step is applied; a side's feature flags applied
  there; a side's let scope settled; an unbound `${name}` refused by name; the tests the audit lists.
- If section 3 is YES: built on the working branch with the step answering DDL text and seed SQL only; build B is
  dropped but for its vector-rule fix (the false pass it exposed stays exposed). If NO: build B merged first (after a
  second audit of its fix commit), then this on top.

**Build 3. No plan or SQL text for tests** (only if section 3 is YES, and the second door's count allows).
- The compatibility doors refuse `toSQLString`, `planToString`, `executionPlan` and their kin by name at the door.
  The SQL-text node carries the golden and the rows, no text of ours. Plan handles and their typed node never land.
- The edge's plan-text classes deleted (at most 15 classes, 3,211 lines, and most of `EnginePlans`); their guard rows
  moved on the user's word.
- The note that finds this code again is brought up to date IN THE SAME COMMIT as the deletion
  (`docs/records/engine-plan-generator-NOTE-2026-12-04.md`: the last commit that holds it, the classes actually
  deleted): the user, 2026-12-04, "we need a note to find the code when we want to fully flesh that out".
- The four tests that assert legend-engine's plan structure become accepted rows with a register row; the executed
  plan handle on lite's own door settled as the user rules once it is measured.

**Build 4. `PlanStyle` reduced to connection data and one named entry** (spike A4, 2026-12-04, measured: no verdict
moves on the corpus; PCT green at legend-pure's door). The two-form hook goes with its last kind, the planner's
edition check (the type-checker already holds the edition), and `planner.Edition` with its three implementations.
What is left: a record of connection data (H2's session settings, the object reference's connection) and
`PlanStyle.Writers`, how the harness's SQL dialect reaches the planner, a new dialect per use. It cannot be plain data
while a dialect holds writing state (a follow-up outside this program: stateless dialects). The user rules the SQL
dialect as a layer, with build 5's measure; the audit's conditions for spike A2 carry over.

**Build 5. The guard and the rules.** The scoreboard becomes the guard (shrink-only, bite tests), the old count
retired; `AGENTS.md`'s goal table and the goals of record's line on the appeal reworded, each on the user's word.

**Build 6. The landing.** The working branch's pieces onto the step branch; the corpus rosters regenerated once,
every moved answer put to the user in one list first; the outside checks once on the final commit (CI on the pull
request, the database lanes, the heavy tests); the pull request's branch and `main` only on the user's word.

## 3. The one decision the plan forks on: RULED YES (the user, 2026-12-04: "Okay we can delete the second PlanGen")

*Ruled after the working session had first called it "dropping the plan", which the user rightly questioned ("will we
not be able to generate upstream plans for backwards compatibility? ... We want to be able to import/export engine
plans"). What is deleted is the SECOND, test-only generator (the plan and SQL TEXTS answered inside upstream's test
bodies, and the plan handles). The PRODUCT's generator stays: the legend-engine door's route
`pure/v1/execution/generatePlan` (`edge.PureV1Routes`), which answers legend-engine's plan JSON around lite's own
statement and uses none of the deleted code. So: build B is dropped but for its vector-rule fix; build 3 is on.
One thing to keep in view when it is deleted: the test-only generator knows legend-engine's MULTI-node plan shapes
(allocations, the temp-table protocol for a long in-list, enumeration forms), as text; the product's route writes one
SQL node. If the product route is ever grown to those shapes, that code is the reference, in the history.*


**Stop writing legend-engine's plan and SQL texts for tests?** The price, audited: FOUR passing tests that assert
legend-engine's plan structure or text itself (`testSQLCommentsInPlan`, `testDatabaseConnectionSQLPopulation` and its
`Legacy` twin, `testPersonToFirmUsingFromProject`) become "not offered". What it removes: about 3,000 lines of the
compatibility edge in `core/`, plan handles, and most of what build B added. Where the text alone decides a test
today, 0 of 147 pass. The revised price is in (`spikes-2026-12-03/RESULTS.md`, "The price, REVISED"): the four are
the whole inherent price; with one mis-claimed test fixed, no assert in the corpus has equal texts at all; 12 other
passing tests fall only while the door does not claim their shape (build 1 claims them). The second door is measured
too ("The second door, and lite's own door"): it answers NOTHING (the service tests and the stress suites use none of
these functions), so the four tests are the whole price. One more thing came out of it for the user: lite's own door
ANSWERS `execute(executionPlan(...), [], []).values` with rows and refuses the bare forms, against S427; recommended:
refuse it there, keep the peel as the compatibility door's rewrite (build 3). The working session's recommendation on
the fork: YES, built third.

## 4. What is finishing, and then no more measuring

All four measurements that were running are in and filed (the revised price; the second door; lite's own door with
an executed plan handle; spike F's follow-up). ONE spike was added at the user's word before build 1 starts ("are we
sure we don't want to test/spike those first"): E4, every remaining SQL-text assert shape at the door, run by build
1's own session; build 1 is on hold until it reports.

## 5. What the user is asked, and when

| When | What |
|---|---|
| now | section 3, in principle |
| with build 1 | the 30 moved failure messages a lane; the goals of record's line on the appeal; the wording of a messaged SQL-text assert's failure; the new node's record as a listed hook type of the door's input |
| with build 2 | any answer the side's feature flags or let scope moves; build B's rows if it is kept |
| with build 3 | the four tests as accepted rows; the executed plan handle on lite's door; the guard rows of the deleted classes |
| with build 5 | the measure's definition; the wording of the amended rules |
| at the landing | the one list of moved answers; the go for the pull request's branch |
