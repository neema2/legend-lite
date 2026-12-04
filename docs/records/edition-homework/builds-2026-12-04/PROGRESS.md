# The one-edition builds: progress as it arrives (from 2026-12-04)

*The working session's log of the builds of `../one-edition-BUILD-PLAN-2026-12-04.md`: each stage as its session
reported it, what the working session checked or changed, what is owed to the user. Each build's own full record is
on its branch (`build-N.md` in this folder there).*

## Build 1, the SQL-text assert in its final form (session "One-edition BUILD 1"; branch `claude/build-sqltext-f4703r`)

**Stage 1 (the door, the generic node, the generic path for every shape; the hold left in place and unused):
commit `c79354c`, as reported 2026-12-04.**
- Both lanes against the baseline: 0 verdicts down, 10 up (the ten the no-text experiment found). DuckDB 2,287 pass /
  269 fail; H2 2,158 / 404. The old arm judged 0 asserts; the node was planned 1,771 times (DuckDB) and 1,753 (H2).
- The node carries no text of ours; a declined replay, unplannable rows and a foreign dialect fail in the harness's
  words; unread lets dropped, those with an effect kept; the total dual golden's rewrite moved to the door; the
  referee takes a target. `executeProjectWithNestedDerivedProperty` passes alone on both lanes.
- Failure messages against the no-text experiment: 65 (DuckDB) and 63 (H2) differ, wording only.

**A correction by the working session to its own brief (the caller's message).** The brief's amendment 5 asked for a
messaged SQL-text assert to fail with "the caller's message, then the rows' sentence". To build it the session made
the caller's message a compared side read at every verdict. WITHDRAWN: a caller's message is read only when the
assert fails (lite's one rule for every messaged assert, and Pure's), and a wording special to one kind of assert is
a rule that exists only because of who is asking (the plan's section 1a). Built instead: the planner's ordinary lazy
message wrapper around the node; the failure is the caller's message alone, upstream's own answer; the rows' detail
stays in the harness's report line. **Owed to the user at the landing:** `testToSqlGenerationFirstDayOfWeek` stays an
accepted divergence, but its row's witness (`2014-11-30`, carried on the base by the hold's refusal text, by
accident) is no longer in its failure message and must be re-worded on the user's word. (This also changes the
working session's earlier recommendation to the user, which was the composite.)

**Stages 2 and 3 (the deletions; the empty match as its own outcome): commit `a5542f5`, as reported 2026-12-04. NOT
yet audited, NOT yet merged.**
- Both lanes identical to stage 1: 0 verdicts down, 10 up. Of the ten up: 7 match on zero rows against zero, 3 on
  rows (7 of 7, 4 of 4, 7 of 7).
- The old measure (`OneSeamLedgerTest`): hooks 33 -> 29, call sites 294 -> 246. The new measure (calls from outside a
  hook's place) is owed by the build's stage 4, on the base and on the build.
- Main code: 59 files, +1,578 -3,418 (the working session's own count, `git diff --stat 2a4d5ede a5542f5b`). Deleted:
  `EdgeEngineTestText`, `EngineTextJudgment`, `NotAConstant`, `PlannedAppeals`, `EngineTestText`, `EngineTextGates`,
  `NoEngineTestText`, `NumberedExtensions`, `TextAsk`, `TextCollector`, `TextPlanned`, `NamedExtensions`;
  `SqlTextVerdicts` loses 1,358 lines. New: `compat.SqlTextAtTheDoor` (865), `compiler.spec.typed.TypedJudgedAtEdge`
  (66), `testplan.EdgeJudgedPlans` (86).
- A match of nothing against nothing is its own outcome (`MATCH_EMPTY`): 114 tests a lane hold only empty matches, 75
  of them with no other assert.
- The four guard targets green, as reported.

**What the working session does not take on the report's word, and asked its independent audit (given the plan, the
rules and the diff, never the report):**
1. `EngineTextPlanning` is KEPT as a facade of four members (`unpagedRead`, `enumsOf`, `isoTimestamp`, `inZone`); the
   plan said the class goes. Is it planner-internal reach from the door?
2. The comparison code's ledger reads 12,070 -> 12,038, "partly a move": the node's planning (86 lines) is a new class
   the ledger's file set may not count; counted, about 12,104, which would be GROWTH and needs the user's word.
3. Whether the caller's message is the ordinary lazy wrapper (the correction above): the stage report does not say.
4. The broad catch that moved from the edge into `EdgeJudgedPlans`: the base's closed list, or wider.
5. The hidden-switch checklist (the plan's section 1a): the stage reports never carried the line.

**Pending the user's word (growth; nothing lands until ruled):** `TypedJudgedAtEdge$Judgment` as a listed hook type
of the door's input (0 call sites); the core's contract with the test runner +11 members and +10 test-only doors; two
register rows (`SqlTextAtTheDoor`, `EdgeJudgedPlans`); `TypedSide#rowCount` and `#rows` read by the edge alone; the
ten tests that newly pass (7 on zero rows) and the moved failure messages.

## Builds 2, 3 and 4 started beside build 1 (2026-12-04), so nothing waits

The user, 2026-12-04: "keep going don't stop until fully done". Each in its own session with a warm Bazel, each from
a brief that carries the plan's section 1a (the hidden-switch checklist) and a STOP rule for any new hook, flag or
check; each audited independently and merged by the working session, in the order 1, 4, 3, 2.

| Build | Session (its spike's) | Branch | Base | Depends on |
|---|---|---|---|---|
| 4, `PlanStyle` as connection data and `Writers` | spike A | `claude/build-planstyle-f4703r` | the working branch `8a84aa09` | nothing; merges the working branch once build 1 is on it |
| 3, no plan or SQL text for tests | spike E | `claude/build-noplantext-f4703r` | build 1's head `a5542f5b` | build 1's audit fixes, merged when they arrive |
| 2, one preparation in the planner | spike F | `claude/build-one-prep-f4703r` | build 1's head `a5542f5b` | build 3's deletion commit, merged before its final measure |

**Decided by the working session in the briefs, each to be put to the user with its build:**
- *Build 3 refuses by the core's existing refusal* (`StepAfterInlining.refusal`, register S427), not by new door
  code: no second list of names.
- *The executed plan handle* (`execute(executionPlan(...), ...)`, 28 corpus tests) becomes one rewrite at the
  compatibility door's input and the planner's peel is deleted, in its OWN commit; lite's own door then refuses the
  shape as S427 says (today it answers rows). Pending the user's word.
- *Build B's vector rule is not ported* unless something still reaches it: with `toSQLString` refused by name
  wherever it stands, `testAdjustDateTranslationInMappingAndQuery` fails honestly without it. Build 2 checks and
  reports the test's sentence on each lane.
- *Build 4's guards for the safety net that went with the planner's edition check:* who may construct a `PlanStyle`;
  every door admits before planning; each with a bite test.

## Build 1's independent audit: READY WITH FIXES (`audit-build-1.md` beside this page; at `a5542f5b`, base `2a4d5ede`)

*A subagent given the plan, the rules and the diff, never the build's report; read-only, nothing built or run.*

**What holds:** one generic node and one road; the hold, the decision after the run, the kept-back reports, the old
arm, its gates, the collector and the appeals by number are deleted, with nothing of them alive in main code; the
rows are always planned and always read; nothing passes silently. The first guard's pins read hooks 33 -> 29 and call
sites 294 -> 246.

**What does not, each CHECKED in the build's code by the working session before it was sent back:**
1. *The caller's message is a compared side,* read at every verdict, and the failure is the message glued to the
   rows' sentence, marked "pending the user's ruling". The working session's correction (above) was not applied.
2. *The door drops every unread let with no database effect in a body it touches,* not only those its rewrite
   orphaned. An unread let runs and what it raises fails the test (the ruling of 2026-11-02); a raising let could now
   be skipped. It also reads liveness more narrowly than the planner does, so it could drop a let still read.
3. *`EngineTextPlanning` is kept as a four-member facade* and its guard rows re-attributed to the door.
4. *Flags carried as data:* the node's `family`, `origin` and `counted` are written by the door and branched on in
   the test runner (`AssertRuns`, `Verdicts.deferredTextOrigin`, `TestRunner`). They feed the census, never a
   verdict; they are the old arm's labels moved onto the new node. And one new label comparison in the test runner
   (`"MATCH_EMPTY"`).
5. *The comparison code's ledger was pinned down by a move:* 12,070 -> 12,038 with 86 lines of the node's planning in
   a file the ledger does not count; counted, about 12,124.
6. *A carried side's planning failure:* the base's own partition (a listed kind as its record; any other project
   exception as a class name and a message), not narrowed as spike E's audit asked; each carried side planned twice.
7. Smaller: an assert the door half recognises is left to plain equality uncounted; one catch leaves an assert
   unclaimed silently; a decode reads a malformed field as null; no guard that only a door constructs the node; a
   dead referee member; stale comments; one finish-line row's fate changed without a pending mark.

**Sent back to build 1's session, as new commits on its head** (builds 2 and 3 stand on it): the ordinary lazy
message wrapper and the caller's message alone; only orphaned lets dropped, liveness read the planner's way; the
facade deleted; the three labels OFF the core's node and the test plan (the origin deleted, the rows being the
assert's own sides; the SQL-family census lines deleted if only these fed them, else counted by the harness inside
its own call); no new label comparison in the test runner; an unlisted planning failure raises and is never a value,
each carried side planned once; the ledger counted honestly; every unclaimed SQL-text assert counted by reason in the
harness's report; a guard for who constructs the node; unit tests of the door and of the node's planning; the
clean-up. Then both lanes, the guards and PCT again on the fixed tree, and the checklist's eight lines.

**Not checked by the audit** (asked of the build's report): the lanes' numbers; that the door claims each of the 38
shapes; whether a body that was system-routed on the base now runs its carried sides on the user's session; whether
the inliner can move a node's compared sides out of step with its carried sides.

**Build 1, stage 4 interim (`2eca1c7`, as reported 2026-12-04; sent before its session had read the audit's fixes).**
The focused round 42 of 42 after three test-code fixes. Moved failure messages classified: 109 (DuckDB) and 108 (H2),
eight causes. Two findings, and the working session's calls:
- *A system-routed body that holds an SQL-text assert is refused by name at planning* (the old arm held it): its
  carried rows read the user's tables on the body's session while the program runs on the system database. Zero
  corpus tests on either lane. CALL: left refused by name, with a test and the sentence; no runner change, no second
  session inside an assert. For the user's list (A9).
- *The ruling of 2026-09-21 (a byte-equal text is the verdict, no replay) cannot hold* once the node carries no text
  of ours. CALL: not a conflict; superseded by the user's words of 2026-12-04 ("I don't mind always running the sql
  for row match no matter if equal or not"). The places that still cite it are to be listed (C4).
- Smaller: `assertEqualsH2Compatible` over a plan handle's SQL bound by a let is not claimed; build 3 refuses the
  handle by name.

**Build 3, a STOP from its session on the executed plan handle (2026-12-04), and the working session's call.**
- *The fact:* all 28 executed plan handles stand inside a PRIVATE HELPER
  (`meta::relational::testDataGeneration::tests::loadAndTestExecution`, `testDataGeneration.pure:1784`), not in the
  test body. A door rewrites the body before inlining and never sees a helper's body, so "the peel as the
  compatibility door's rewrite" (the brief's item 4) reaches none of them. The planner's peel works because it runs
  after inlining.
- *The call:* the planner's peel STAYS, unchanged and the same for every door (a plan executed is its query
  executed: a rule about the program's shape); the refusal is made uniform and the `handles` parameter (a "which door"
  flag) is deleted; a bare or navigated handle becomes S427's refusal everywhere, where it is an internal lowering
  error today. Lite's own refusal is built as ONE ROW OF LITE'S EDITION beside `PureOnlyTexts` (lite's code has no
  `executionPlan`; refused where it is typed, by the type-checker's one reader), in its own commit, pending the
  user's word. Not a refusal at lite's door's input (it would need a scan through helpers), not a second inliner at
  the door.
- The brief's item 4 and the build plan's "keep the peel as the compatibility door's rewrite" are corrected by this.

**Build 1's report at `973d66d` (as reported 2026-12-04; written BEFORE its session read the audit's fixes, which
are queued to it; its own record is `build-1.md` on its branch).**
- *The new measure* (the scoreboard, copied in, not committed): calls into a hook from outside its place 244 -> 195;
  hook types 35 -> 31; flags 27 -> 25. Where the 49 went: `EngineTestText` 15 and `TextCollector` 10 (deleted, no
  class, no call), `AssertListener` 10 (no edge class implements it now), `EdgeHearing` 10 -> 3, `SideReader` 5,
  `Failure.Kinded` 2. One new hook type, the node's `Judgment`, with 0 calls.
- *The old measure:* hooks 33 -> 29; call sites 294 -> 246.
- *The corpus against the baseline:* DuckDB 2,287 / 269 (was 2,277 / 279); H2 2,158 / 404 (was 2,148 / 414). 0
  verdicts down, the same 10 up on each lane.
- *The ten up:* nine failed on the base because H2 could not bind an untyped plan parameter of OUR text (no text of
  ours now); one was refused because no class admitted its body and now matches 7 rows of 7. Three match on rows (7
  of 7, 4 of 4, 7 of 7); seven on nothing against nothing.
- *Empty matches,* now their own outcome: 114 tests a lane (the same tests), 39 of them holding other verdicts too.
- *Moved failure messages,* all in tests that fail before and after: 109 (DuckDB) and 108 (H2), by cause: a dialect
  no reference database replays, 21 / 20; the referee declined, 33 / 31; rows underivable, 7 / 10; rows diverged, 4 /
  2 (these four without the old tail quoting our text); an `assert(...)` over plan text the door does not claim, now
  refused by name, 6 / 6; our side fails when RUN (a table missing) and the raw error is the test's, 16 / 16; our
  side is now planned and fails on the same missing tables where it was refused earlier, 10 / 11; a second assert
  reads the plan handle, so the plan's let is planned as a statement and refused by name, 12 / 12.
- *Green, as reported:* the four guard targets; the focused round 42 of 42; PCT channel A on DuckDB and H2; channel B
  on DuckDB and H2.
- *One more answer it names:* an `execute` Result compared with a text is unequal now (legend-pure's answer); the
  arm used to read the result's SQL. No corpus verdict moved by it.
- *Rosters:* none regenerated, none edited (the landing's).

## Build 4, `PlanStyle` as connection data and one named entry: built, as reported (branch `claude/build-planstyle-f4703r`, head `3ebef22`, 12 commits on `8a84aa09`; its independent audit running)

- *The old measure:* hooks 33 -> 32; call sites 294 -> 277. Gone: `database.PlanStyle` as a hook type (17 call
  sites) and `planner.Edition` (1). New: `PlanStyle.Writers`, ONE call site (`PlanStyle#dialect`). "What am I"
  methods 21 -> 20. Main code 12 files, +109 -506.
- *Verdicts moved: none.* Both corpus lanes: the rosters and every failure message identical to the baseline. PCT
  channel A on DuckDB, H2 and Postgres and channel B on DuckDB, H2 and Postgres: green. Compatibility's test targets,
  the edge's tests with the pure/v1 golden net, the door-parity canary, the test runner's targets: green. The guard
  targets green but the one test red on the base.
- *The checklist, as its session answered it:* one new interface (`Writers`), nothing else function-typed; no new
  boolean, enum or nullable branched on; no type check of a compatibility-only type; no "what am I", no comparison
  with a named door or style in main code; no edition read added, one deleted; no name comparison selecting
  behaviour (`HarnessText.writer`'s two comparisons of a database type are the base's, moved); no catch or default.
- *The safety net's guards:* only `PlanStyle` itself and the edge construct one, only compatibility hands its own
  writers (a planted maker fails it); every class that reads a door's connection data also calls that door's admit
  (a planted door fails it). Its limit, said by its session: it measures that the class calls an admit, not that
  every path does nor that the admit comes first.
- *The spike's emptied guards restored:* each rule that had been turned into a `fail()` or an empty plant either
  bites a real plant again or is deleted with its subject, dated. Four tests the audit of A2 named, and two more its
  session found, each shown by a mutation to fail when the meaning it tests is removed.
- *Growth, each pinned "pending the user's word":* `PlanStyle.Writers` as a hook type with one call; two edition-read
  rows where the edge makes legend-engine's connection data as a value; `PlanStyle#withWriters` (the harness hands
  its writers: two reads, one edge-only member, one test-only door of the core's contract, 240 -> 241); the
  re-measured surface of the record. Shrinks: the core's contract 1,366 -> 1,364; the finish line's still-to-leave 3
  -> 2 in the core and in the system; ten edition-read rows; the dialect boundary's rows for `PureText`.
- *Not run:* the other database lanes (the landing's).

**Found on the way, older than build 4: the door-parity lanes are RED ON THE WORKING BASE** (`//pct:door_parity_pct`,
`//spec:door_parity_corpus_duckdb`, `_h2`; its session ran the base to check: the failure text is byte-identical).
Their pins name parts batch A deleted on 2026-12-03. They are gate lanes (`gates/BUILD.bazel`), so they are
regenerated ONCE at the landing, with the corpus rosters (`bazel run //pct:update_door_parity_pct -- '<date and
reason>'`, `//spec:update_door_parity_corpus_<lane>`), and every moved line read before it is committed.

## Build 3, interim (as reported 2026-12-04; nothing pushed yet), and the working session's calls

- *The deletion compiles on build 1's head:* 15 edge classes (3,211 lines) and `EnginePlans` 1,044 -> 128; the plan
  handles' rows; `NativeDispatch.Routine` (a hook type gone); the typed tree's plan connection; three dead members.
  Main code +151 -4,461. The old measure: hooks 29 -> 27, call sites 246 -> 243.
- *The corpus with the deletion, against build 1:* DuckDB 2,282 pass / 277 fail / 5 skipped; H2 2,153 / 412 / 5. All
  28 executed plans still pass. Eight more failures a lane: the four expected; two that were SKIPPED and are now
  refused by name; and TWO NOT EXPECTED (`testToSqlGenerationMonth`, pass -> fail; `testToSqlGenerationFirstDayOfWeek`,
  accepted divergence -> fail), both because build 1's door plans the caller's message as a compared side and the
  message prints our SQL text. 73 moved messages a lane, every one now S427's sentence (23 of them were internal
  lowering errors: closed).
- *Guards:* shrinks across the ledgers, each dated; one rule tightened; growth pending the user's word: the core
  contract's test-only doors 250 -> 258 (eight members whose one product caller was the deleted plan text).
- *A correction it made to itself:* it had deleted the resolver's handle registrar, which also serves an inline
  lineage handle; the contract guard caught it; restored.

**The calls sent back:**
1. *The deletion's commit moves nothing on lite's door.* Its first cut moved the bare final
   `execute(executionPlan(...))` from S427's refusal to an internal error: the refusal must skip exactly the plans
   the peel consumes, by one shared rule, on every door alike.
2. *The two unexpected verdicts are build 1's message defect,* being fixed there; build 3 merges those fixes when
   told and re-measures the two. No rule special to an SQL-text assert's message.
3. *THE STEP AFTER INLINING IS DELETED WHOLE* (its commit Z): build 3 measured that the step's last use, a table's
   DDL text, stands only in bodies the door admits, so one more rewrite at the door's input answers it. The goal's
   table goes from five places back to four (`AGENTS.md`'s table: the user's word). Build 2 was told the same hour:
   its one preparation then calls no step, and what it built only for the step goes on the merge.
4. *The system store's plan tables* (dead rows in every test's seed): deleted in their own measured commit, last.
5. *Lite's refusal of `executionPlan`* as designed (one row of lite's edition, at TYPE), its own commit, pending.
6. *The eight members now test-only:* each moved to its only callers' module or deleted where that costs nothing.

### Build 4's independent audit: READY WITH FIXES (`audit-build-4.md` beside this page; at `3ebef226`, base `8a84aa09`)

*A subagent given the plan, the rules and the diff, never the build's report; read-only.*

**What holds:** no meaning changed on any main path (on the base nothing in main code read the style's edition but
the deleted check, so no code was ever typed from the style; every door still sets its edition where it did); the
checklist's eight lines answered with nothing hidden in the main-code diff (one new interface, `Writers`; no flag, no
type check, no "what am I", no comparison with a named value in main code); every deletion's subject is gone; no
guard emptied or made always-true; the four tests the audit of A2 named are fixed; the bite tests plant real
violations.

**What does not, the first two CHECKED in the code by the working session:**
1. *The honest number for `Writers` is 7, not 1.* The first guard pins one call site (`PlanStyle#dialect`), and
   `dialect` has seven callers outside the edge (five in the planner, two in the test planner). "17 -> 1" is mostly
   the guard not following an instance wrapper. It is the SQL dialect layer: the planner asks for a database's
   writer at seven places whoever is asking. To be said in the guard's note and reported beside the pin.
2. *"A door's plan is typed in its door's edition" is held by nothing now.* The deleted check refused a door that
   admitted in the wrong upstream edition; no test pins each door's admit edition, and one PCT test now compares
   legend-pure's and legend-engine's doors against values that are equal.
3. The new "every door admits" guard is class-level (its javadoc says so) and its list of connection data is
   hand-written, so a new constant would be missed.
4. One latent path: `ServiceTestRunner.planJson(..., options)` types in lite's edition and plans under the caller's
   options; no caller passes an edge's today.
5. Smaller: one guard entry filed under the wrong ruling's list; three stale javadocs.

**Sent back to build 4's session:** a test pinning each door's admit edition (failing with one door's admit swapped),
the PCT test rewritten to assert the edition; the edge's equal-by-value constants made one; the number 7 stated; the
guard's list derived from the classes; the latent overload deleted or refusing by name; the entry re-filed; the
javadocs. The rename of `PlanStyle` is left for one mechanical commit after the merges, if the user wants it.

**The order of merging changes:** build 4 first (it stands on the working branch and its fixes are small), then 1,
3, 2.

### Build 1's fix commit (`4f41c585`), read by a second independent audit: READY WITH FIXES (`audit-build-1-fixes.md`)

*Given the fix list and the diff, never the build's report; read-only, nothing run.*

**Done as asked (seven), or safely otherwise (one):** the caller's message is the planner's ordinary lazy wrapper and
the failure is the message alone; only a let the rewrite orphaned is dropped; `EngineTextPlanning` is deleted with no
new reach into the test planner, the planner or the lowering (one kept: `RefereeCopy.DATABASE`); the census labels
are gone from the node and the test plan, with `deferredTextOrigin`, the run's text origins and a function-typed
parameter of `TestRun`; the empty match's label is compatibility's again; a listed planning failure rides as its
record and any other raises, each carried side planned once; the guard for who writes the node, with a plant; the
system-routed refusal by name, tested. Nothing new that differs by who is asking.

**Left, sent back the same hour:**
1. *The comparison code's ledger was RAISED on a dated note* (12,038 -> 12,112; +42 over the base's 12,070). That
   pin goes up on the user's quoted word alone. To be brought to 12,070 or below by deletion, or the pin put back to
   12,070 and the test left red and named. (The picture for the user, if it comes to that: the counted files +42,
   while the SQL-text comparison code outside the ledger's set fell by about 1,358 lines.)
2. *Three paths still uncounted:* a declined `map` unroll; a dual golden rewritten to a plain equality before the
   count; plan text made inside a helper (closed by build 3's refusal by name). One catch still turns a Java defect
   into "unclaimed".
3. *A side channel:* the reason an assert is not claimed travels by a `ThreadLocal`, and the count is a static.
4. *A new defect of the fix:* the zone shift now meets a Year or YearMonth literal in an in-list and throws.
5. *Tests missing:* a non-Java unlisted failure; planned once; a raising message on a passing assert.
6. Stale comments; one pin row not marked pending; three "shrinks" that are partly moves into an unpinned file.

**For the user, added by this audit:** a LISTED planner refusal on carried rows fails the assert alone, where the
same refusal on a compared side refuses the whole body (the form spike E2 settled, so that no verdict moves); under
a messaged assert the rows' reason is in the harness's report only.

### Build 4: its audit fixes in (`275dfb1`), and MERGED onto the working branch (`d44b2afc`, 2026-12-04)

- *The fixes, as reported and spot-checked in the branch:* `edge.DoorEditionsTest` and `EngineComparisonsEditionTest`
  pin each door's admit EDITION from the typed query (shown to fail with legend-engine's admit swapped for
  legend-pure's); the PCT audience test asserts editions; the edge's three equal styles are ONE constant
  (`PureText.EDGE_CONNECTION`), the harness's `HarnessText.HARNESS_CONNECTION`; the guard's list of connection data is
  derived from the classes and counts `PureText.dialect` as a read; `ServiceTestRunner.planJson` admits through the
  project audience (its session rightly did not refuse "non-product options": that is a comparison with a named
  style); `withWriters` re-filed with the hook's entries, pending; the guard's note and `Writers`' javadoc say ONE
  direct call and SEVEN callers through `PlanStyle.dialect`, "17 -> 7 by the goal's definition".
- *Runs on `275dfb1`, as reported:* the guard targets green but the test red on the base; compatibility's and the
  edge's tests, the service tests, the PCT planted and audience tests green; both corpus lanes identical to the
  baseline. PCT's channels not re-run after the fixes (renames only since the green run on `3ebef22`).
- *The merge:* the merged tree's code is byte-identical to `275dfb1` (the working branch had moved in `docs/` alone),
  so its runs stand; no integration run needed.
- *Offered and NOT built (the working session's call):* its session showed the seven callers could read four by
  putting pairs of callers behind one method. A call through a wrapper is still a call; lowering the number that way
  is what the goal forbids. The seven are reported as the SQL dialect layer.
- *Told to merge the working branch:* builds 1, 2, 3 and 5.

### Build 1 on the fixed tree (`4f41c58`, then `71908c3`; as reported, before its session read the second audit's list)

- *The numbers:* the scoreboard: calls from outside a hook's place 244 -> 195, flags 27 -> 25, hook types 35 -> 31;
  the old measure 33 / 294 -> 29 / 246. The fixes moved no hook.
- *The corpus:* DuckDB 2,277 / 279 -> 2,287 / 270; H2 2,148 / 414 -> 2,158 / 405. The same ten up. ONE counted down
  a lane, `testToSqlGenerationFirstDayOfWeek`: an accepted difference whose witness (`2014-11-30`) is no longer in
  its failure, which is now the caller's message alone (the referee's detail: golden 11 rows, ours 11, five differ).
  Its message prints lite's SQL text, still answered on this branch; build 3 refuses it.
- *Three defects its own lanes found in its fixes, fixed in `71908c3`:* the free-name check left out the names a
  frame's query binds (one test refused wrongly); liveness from the typed tree alone kept lets the typer had
  substituted (one of the ten up was lost; the door now asks the source too, as the planner does: +3 members of the
  core's contract, pending); the unclaimed census never printed.
- *A CORRECTION by its session:* system-routed bodies holding an SQL-text assert are SIX corpus tests a lane, not
  zero (the working session's call above was made on zero). All six fail on the base; they are now refused by name.
  The call stands; the user's list says six.
- *The door claims all 36 asserts of the 38 judgments spike E left.* 1,774 nodes written a lane. Unclaimed and
  counted by reason: 120 a lane (24 dual goldens over a text the door reads no rows of; 11 plans whose parameters
  the referee cannot bind; 13 a plan's text against a side that is no text; 5 and 1 both sides texts; 3 plans of no
  written lambda; 63 asserts of no shape the door claims, by name). Unlisted carried-side planning failures: 0.
- *The checklist, as answered:* one interface (`Judgment`); the node's optional parts read by the test planner (a
  message, a context, carried rows: put to the user by name, B7); seven type checks of the node outside
  compatibility, none reading the door's record; nothing else.
- *Guard rows:* 127 touched: 77 shrinks, 33 leaves, 2 new guards, 15 that grow, each marked pending. The comparison
  ledger still reads 12,112 against the base's 12,070 (the second audit's first item, sent).
- *Green, as reported:* the four guard targets, compatibility's tests both ways, the test runner's, PCT (17 targets).

### Build 3's commit X: the deletion, pushed (`claude/build-noplantext-f4703r` at `4bd7d54`; as reported)

- *The old measure:* hooks 29 -> 27, call sites 246 -> 243 (against build 1 at `a5542f5b`). Main code +186 -4,584.
- *The plan-generator note* is brought up to date in the same commit: the last commit that holds the code is
  `a5542f5b`.
- *Lite's own door: nothing moves,* one test a shape (`PlanHandleOnLitesDoorTest`): an executed plan's `.values`
  answered with rows; a handle, a navigated handle and an executed plan whole each refused by S427's sentence.
- *The corpus against build 1:* 8 down a lane, both lanes alike: the four expected, now refused by name; two that
  were skipped; and the two that are build 1's message defect, to be re-measured after merging build 1's fix. All 28
  executed plans still pass. 73 moved messages a lane, every one now S427's sentence; the 23 internal errors under a
  plan handle are gone.
- *The full round, as reported:* 77 of 78 targets green (both corpus lanes, PCT both channels on DuckDB and H2,
  stress, compatibility's suites, core, edge and runner tests, the five guard targets: so the edge guard red since
  batch A is CLOSED); the one red is build 1's, fixed on its branch.
- *The checklist, as answered:* nothing added on any of the eight lines; deleted: a hook type
  (`NativeDispatch.Routine`), a "which door" parameter (`handles`), two nullable members of the typed tree's context.
- *The eight members that became test-only:* three deleted, one no longer a door, four left pending with reasons
  (one move was tried and REVERTED because it raised the comparison code's ledger).
- *Next on its branch:* merges of the working branch (build 4) and of build 1's fixes, the two message tests
  re-measured, then Z (the step after inlining deleted whole), then Y (lite's edition refuses `executionPlan`).

### Build 3 merged with build 4 and build 1's fixes (`8da3fe5`); the two message tests measured: the price is FIVE, not four

- *The merged tree, as reported:* corpus DuckDB 2,282 / 277 / 5 and H2 2,153 / 412 / 5, no verdict moving against the
  deletion alone; the round green (both corpus lanes, the five guard targets, core's compiler, planner and
  integration tests, the runner's tests, compatibility's suites). PCT, stress and the edge's tests re-run with Z.
  Its resolutions of the build 1 / build 4 conflicts aligned word for word with build 2's.
- *`testToSqlGenerationMonth` does NOT pass again.* Lite's ordinary message wrapper (`HostJudge.messaged`, called for
  the node's message at `EdgeJudgedPlans.plan`) adds the message as one more ask of the assert's check, and every
  ask is planned when the body is planned, though a message is read only when the assert fails. Its message calls
  `toSQLString`, so planning refuses it by S427's sentence whether or not the assert holds. THE WORKING SESSION'S
  CALL: no change; a test body is planned whole before it runs (the plan is data), for every assert alike. So it is
  the FIFTH test that goes from pass to "not offered": to the user plainly, since the ruling was made on four.
- *`testToSqlGenerationFirstDayOfWeek`* moves from an accepted divergence to "not offered" the same way (its rows'
  failure, five of eleven differing, is not what it reports any more). Its row is the user's to re-word.
- One more failing test's sentence moves to S427 (`m2m2r::testProp1`, failing before on a missing schema).

### Build 1: the second audit's six items done, build 4 merged, re-measured (`9bec840`; as reported; a short third audit pass running)

- *The new measure on the tree with builds 1 and 4:* calls from outside a hook's place 244 -> 178; hook types 35 ->
  30; flags 27 -> 24. The old measure 33 / 294 -> 28 / 229.
- *The corpus on the merged tree:* DuckDB 2,287 / 270 and H2 2,158 / 405, test for test as build 1 alone; the same
  ten up; the one accepted row whose witness left its message.
- *The six items:* the comparison ledger's pin is back at 12,070 and its test is RED, for the user (measured 12,112:
  the node's planning +86 and the door's reads +144 landed in counted files, `AssertVerdicts` -105, `JudgmentFacts`
  -83; no dead comparison code was left to delete; the SQL-text assert's own files, outside the ledger, fell 1,290
  lines); every unclaimed path counted by its reason, one catch narrowed to a named refusal; NO side channel (the
  recognition returns its reason as a value; the count lives in the core's census; the `ThreadLocal` and the static
  counter deleted); the zone shift only for an ISO timestamp; the three tests; the clean-up.
- *A fact the tests pin, for the user:* a caller's message that RAISES at run on a holding assert leaves it passing;
  a message lite CANNOT PLAN refuses the assert even when it holds, as for any assert (so build 3's fifth test).
- *Green, as reported:* 58 of 60 targets (the focused round, PCT both channels on DuckDB and H2). Red: the
  comparison ledger, by design; and three native-registry census checks in `//spec:spec_tests` that fail identically
  on the base (`ImplementationTableTest` 843 against 841, `SpecBodyCensusTest`, `CatalogUpstreamDiffTest`): OLDER than
  these builds, for the landing's list of pins to bring up to date.

### Build 1: the third audit pass, and MERGED onto the working branch (`4412a9e9`, 2026-12-04)

- *The third pass* (`audit-build-1-round3.md`; on `71908c3` and `62546aa`; read-only): READY WITH SMALL FIXES. Nothing
  changes an answer; nothing passes silently where it raised before; no new interface, flag, type check or "what am
  I"; the door's new records are read only inside the door; the comparison ledger's pin is truly back at 12,070 (its
  own count of the twenty files: 12,112 on the build, 12,070 on the base) with every other grown pin marked pending.
- *Its follow-ups, sent to build 1's session:* the map unroll's count (a false count for a map over asserts with
  lambda lets; an element that reads SQL text and answers nothing not counted); the let rule's second half ("still
  read after" asks the typed tree alone, so a let an untouched statement reads only through the typer's substitution
  is dropped); the count written to the core's process-wide census where the test runner's own census is the home;
  two "shrinks" that are moves; two tests that do not exercise the path they name.
- *The merge:* the working branch's code is byte-identical to build 1's `36f7cde` (which holds build 4 and took build
  2's resolutions of the seven conflicts word for word), so its merged-tree runs stand: DuckDB 2,287 / 270, H2 2,158
  / 405; 58 of 60 targets green. RED ON THE WORKING BRANCH NOW, both known: `OneEqualityLedgerTest` by design (the
  user's, B8); three native-registry census checks in `//spec:spec_tests`, red on the base too (the landing's).
- *Told to merge the working branch:* builds 3, 2 and 5.

## Build 5, the guard: its measures run on the working branch; the first hidden flag it found (as reported, 2026-12-04; branch `claude/build-guard-f4703r`, `52f19b1`, 13 of 13 green: 7 measures and 6 bites)

- *The headline on the working branch with builds 1 and 4:* calls from outside a hook's place 197 (17 of them
  through an INSTANCE wrapper the first guard did not follow: the SQL writers' entry reads 9, its one direct call and
  eight callers of `PlanStyle#dialect`); flags ("what am I") 24; hook types 30, of which 9 have a place and 21 have
  none yet; ways into the step after inlining 5.
- *A hook passed as a JDK function:* 13 signatures the edge fills.
- *A compatibility-only type checked outside compatibility:* 15 (the new node in five places, the print rule's note in
  five, the test plan's extension record in two classes, the edition rows in one).
- *A flag carried as data:* 64 places where the edge hands the core or the test runner a boolean or an enumeration.
  THE WORKING SESSION'S CALL: all 64 pinned (a new one fails the build); each carries a KIND with a one-line reason:
  `DATA` (carried, written, bound or counted; nothing chooses a behaviour by who handed it), `EDGE_ALONE` (no caller
  outside the edge; checked mechanically), `EDITION` (the ruled exception: read by the type-checker's reader), `FLAG`
  (a value the edge chooses and the product branches on). The reviewer's test for a flag: a value of the parameter
  that ONLY the edge passes. The headline counts the FLAG rows, to zero. Said plainly in the guard: finding the rows
  is mechanical; the kind is a judgement no reading of the classes can make.
- *The FLAG rows as first kinded (five, or seven with the composer's layout option, being checked):* legend-engine's
  grammar level handed to the parser (two rows); the harness's session policy handed to an audience's options; a
  route's constant handed to the test-data planner, which words a refusal by it; and ONE THAT BUILD 1 CARRIES: the
  SQL-text door copies the program's execution context and sets `nonExecutable = true`, which the program never
  wrote, and the planner branches on it. Found by this guard, missed by three audits. Asked of build 1's session:
  what it changes, why executed rows need it, whether it can go (measured on both lanes without it).
- *Asked for the user's ruling on the measure:* THE FINISH TABLE: for every hook type, its proposed place, or LAYER
  with the reason a product would have it anyway, or TO GO with the build that deletes it, and what the headline
  reads if the proposal is accepted.

### Build 3's commit Z: THE STEP AFTER INLINING IS DELETED WHOLE (`c259139`; merged with the working branch as `d0dd56e`; as reported; its independent audit running)

- *The old measure:* across build 3, hooks 29 -> 25 and call sites 246 -> 219; on the tree with builds 1, 4 and 3:
  hooks 33 -> 25, call sites 294 -> 219. Z's own: the hook type `planner.AfterInlining` and its five ways in gone;
  `testplan.UpstreamPlans` 7 -> 5.
- *What Z is:* legend-engine's deprecated `toDDL` texts are written at the compatibility door's input by one
  rewrite (`compat.UpstreamDdlTexts`); a call the door cannot read statically is refused by name there. Deleted:
  `planner.AfterInlining`, `EnginePlans.AFTER_INLINING`, the do-nothing `StepAfterInlining.REFUSING`, and every
  field and method that carried the step (`PlanEnv`, `ProgramKinds`, `ProgramFrames`, `ProgramState`, `TestKinds`,
  `TestPlanner`, `UpstreamPlans`). `StepAfterInlining` is the planner's refusal alone. Main code +175 -312.
- *Verdicts moved by Z: none.* Corpus DuckDB 2,282 / 277 / 5 and H2 2,153 / 412 / 5, no message moving; the DDL tests
  and `aggregationAware`'s set-up answer as before. Z's full round 78 of 78 green (PCT both channels on DuckDB and
  H2, stress, core, edge and runner tests, compatibility's suites, every guard target). On the merge with the
  working branch the one red is the comparison ledger, by design.
- *The checklist, as answered:* nothing added; a hook type, a do-nothing object and seven carriers deleted.
- *`AGENTS.md` sentences Z makes false* (not edited; the user's): the goal table's fifth row; the sentence naming
  `StepAfterInlining.REFUSING`; "the fifth place is the planner's one step after inlining"; "one of the five places".
- *Told build 2:* merge `d0dd56e` once; its one preparation then calls no step.
- *Next on build 3's branch:* Y (lite's edition refuses `executionPlan`), then W (the dead plan tables).

### Build 3's independent audit: READY WITH FIXES (`audit-build-3.md`; X `4bd7d544`, Z `c2591392`, the pins of `8da3fe58`)

*A subagent given the plan, the rules and the two diffs, never the build's report; read-only.*

**What holds:** the deletions are clean (nothing of the generator alive or dangling in main code); nothing else on a
product door changed (no server, exec or `Execution` file in either diff; the deleted typed-tree members were read
only by deleted edge code or the SQL-text door); the product's plan export and its tests untouched; the note's last
commit is right and reachable; Z's rewrite is program to program at the door's input, called once a door, its text
written from the model alone, and nothing is left as written to fail later; every guard row of a deleted subject
left or shrank with a dated note; no rule green and empty; the two lowered coverage floors follow the deleted files.

**What does not, the first CHECKED in the code by the working session:**
1. *A check that differs by door was left in the test planner.* `TestPlanner` calls `upstreamPlans().check(body)` on
   every test body; lite's implementation refuses ANY `executionPlan` in the body (the executed one included), the
   harness's is empty. So the "which door" parameter the build deleted lives on as a hook member's two
   implementations, and lite's test door refuses a shape lite's query door answers. To be deleted with a test of the
   four shapes on lite's test-body door.
2. *What is left of that hook* (`testplan.UpstreamPlans`: legend-engine's seed SQL text, five call sites; lite's
   implementation is the do-nothing-that-refuses object `AGENTS.md` names). Asked: MEASURE whether the same kind of
   rewrite at the door's input answers it, so the hook goes whole.
3. *The peel and the refusal's skip are two copies of one rule* that read their argument differently: one shared
   predicate.
4. Smaller: lite's door test pins a fragment, not the exact type and sentence; no unit test of the DDL rewrite; the
   note says a live member was deleted and says four tests where it is five; dead code (`EngineText`'s in-list
   members) and stale comments; register row S427 still describes the deleted step; a String label compared with a
   literal moved into the core planner.

**Sent back to build 3's session, before Y.** The register's wording and the "not offered" row stay the user's.

### Build 1's follow-ups from the third pass: merged (`8ac5258`, as `ae04631b`); one item still owed

- *As reported:* both corpus lanes identical to the merged tree test for test (DuckDB 2,287 / 270, H2 2,158 / 405;
  every failing test and its message the same); the unclaimed count 120 -> 121 a lane (one map element that reads SQL
  text, now counted). The guard targets green but the comparison ledger, by design; compatibility's and the runner's
  tests green.
- *The let rule:* both halves from ONE reading of the source (a let's readers; still read if a reader is a statement
  the door left); the door's copy of the planner's private rule deleted; a test that fails on the old rule. *The
  unroll's count:* a reason only for an assert that reads SQL text; the three uncounted cases take the top level's
  bucket. *The census* stays in the core's (the test runner's counts a closed set of keys), pending. *Tests* now go
  through the test planner (planned once, shown by a counting hook; an unlisted failure comes out as itself).
- *Once a body:* the test runner admits a test body once; a set-up is admitted each time it runs. No guard holds it.
- *Pinned higher, pending the user's word:* the door's size 797 -> 865.
- *STILL OWED (sent after the six):* the `nonExecutable` flag the door sets on the program's execution context, which
  the planner branches on: what it changes, why executed rows need it, and both lanes without it.

### The `nonExecutable` value the SQL-text door sets: measured, and NOT a flag by who is asking (a correction to what the working session told the user)

*Measured by build 1's session, nothing committed for it.*
- *What it is:* one pass of the product's planner (`SqlPostProcessors.nonExecutable`: every SELECT gets `AND 1 = 2`),
  applied where a statement's or a side's SQL is post-processed. The PROGRAM sets it: a connection whose
  `sqlQueryPostProcessors` holds legend-engine's `nonExecutable` (read by `ContextReading.postProcessors`; one corpus
  test does). So the planner's branch is the product's, for any such program, and does not go with build 3.
- *Where the door sets it:* in ONE route, for `toNonExecutableSQLString`, which legend-engine DEFINES as `toSQLString`
  under that post-processor (`toSQLString.pure:83-86`). One corpus test
  (`sqlstring::testNonExecutableSQLString`), an empty-against-empty match.
- *Without it* (planted, both lanes, the narrow runner): that test goes pass -> fail ("golden 0 rows, ours 1"); the
  control test with the program's own post-processor is unchanged. So it is legend-engine's MEANING of that function,
  not a choice by who is asking.
- *THE CALL:* kept, with the reason in the door's javadoc; the guard's row is kind DATA by the reviewer's test (the
  product's own code passes the same value for a program that installs the post-processor). The purer home (the
  type-checker writing the function as its definition) is a follow-up, not built: after build 3 `toSQLString` has no
  value in any edition outside an assert the door claims.
- The working session had told the user this was "the first hidden flag the guard found, in build 1". Corrected: the
  guard was right to raise it and it passes the test. The guard's FLAG rows read four (or six with the composer's
  layout option, being checked).

### Build 3's commit Y, pending the user's word: lite's edition refuses `executionPlan` where it is typed (`a5406b3`, on `d0dd56e`; as reported)

- One static admit in `compiler.spec.edition` beside `PureOnlyTexts` (`PlanHandles`, 40 lines; 3 in `Typer`): an
  exhaustive switch over the editions; lite's arm refuses with S427's sentence at TYPE; legend-pure's and
  legend-engine's admit. No hook, no flag outside the edition's reader, no guard row moved.
- *On lite's door:* an executed plan's `.values`, answered with rows before, is refused by name at TYPE; the bare
  handle, the navigated handle and the executed plan whole are refused at TYPE where they were refused at planning.
- *The corpus:* nothing moves on either lane (its doors type a body in their own edition). Three tests that typed a
  legend-engine body in lite's edition were re-pointed at their door's edition or now pin the refusal, each with what
  it pinned before; a new test follows `PureOnlyTextsEditionTest` (lite refuses even in a body no query calls).
- *Order sent:* the audit's fixes first (its session had not read them when it built Y), then W (the dead plan
  tables) as a deletion only: if the generated prelude loses a class anything else resolves, it stops and asks.

### Build 3: the generated files, and W (the dead plan tables) LEFT, by the working session's call

- *`//:generated` is red at `d0dd56e`* (not among the targets of X's and Z's rounds): the native claims file still
  names the deleted `edge.EnginePlans` as an owner (build 3's own), and a native-registry count reads 843 against a
  pinned 841 (older than the builds: build 1's session saw the same on the base). Build 3's fix is `0863eeb`. The
  baseline session was given the attribution of every pin red on the base (these, and the three door-parity lanes)
  to its commit, measure only.
- *W stopped at the working session's condition and is NOT done.* Removing the seven plan tables also pulls out of
  the generated prelude seven declarations of legend-engine's plan metamodel and the function `allNodes`, which a
  legend-engine project's model can name; three test bodies of the SQL-text door type against one of them, and nine
  failing H2 bodies would fail with "unknown function" where they are refused by name today. No verdict moved in
  what ran. THE CALL: left; a follow-up outside the program, with its map in build 3's record. (The measured saving:
  21 DDL statements in the system store's one load; one PCT size pin 7,413,842 -> 7,371,422.)
- *One branch:* its session was about to open a second branch for the audit's fixes; told to stay on one, the fixes
  on top of Y (Y stays separable by a revert).

## Build 5, the guard: final report (branch `claude/build-guard-f4703r`, `79b53fc`; as reported; its independent audit running)

- *The headline, on one measure that follows a call through one wrapper (static or instance) and counts method
  references:* calls from outside a hook's place 271 on the base before the builds; 247 with build 4; 197 with
  builds 4 and 1 (the working branch); 193 on build 3's head. Flags ("what am I") 27 -> 26 -> 24 -> 24. Hook types 35
  -> 34 -> 30 -> 27.
- *Seven measures, each pinned exactly (up refused; down "pin it down in this change"), six with a planted
  violation:* hook types with their place; calls from outside a place; ways into each point; "what am I" methods;
  JDK function-typed members the edge fills (13); booleans and enumerations the edge hands over (64 rows by kind:
  DATA 48, EDITION 7, EDGE_ALONE 4, FLAG 5: the grammar level twice, the model print's layout, the audience's session
  policy, the test-data planner's constant); a compatibility-only type checked outside compatibility (15: the
  SQL-text node in five classes, the print's note in five, the test plan's extension in two, the edition rows in a
  second reader). Broad catches: an existing census covers all three modules (a ceiling a file); nothing new built.
- *The finish table* (a proposal, nothing ruled): every hook type a place, a LAYER, or TO GO. On build 3's head: 10
  calls counted, 204 reported at a layer (the SQL writer 141, the type-checker's reader 41, the result writer 15,
  the test plan's codec 6, an error's words 1), nothing left to go. The ten: `LiteV1Planning` beside `LiteV1Api`
  (2); the print's hearing called outside `BodyRun` (1); the referee's ledger recorder asked at planning (4); the
  seed SQL's hook and its check (3, which build 3's audit fixes take).
- *What no guard sees still, as its session lists it:* a value-level flag (a nullable a door writes, a label
  compared with a literal); a decision by a compared name; a wrapper of a wrapper; a call through a subtype's name;
  reflection; a narrow catch that continues on another path.
- *Asked next:* a PLAN for the last calls (the real change for each, not a wrapper), built after builds 3 and 2
  land ("build 7").

## The path to zero, as planned 2026-12-04 (the user asked: "Why didn't the measurements drop to zero")

**What the 193 calls on build 3's head are** (the guard's own table, the working session's addition of its columns):
- 150 are calls into four parts of the product that exist with no compatibility at all, counted because
  compatibility plugs ONE thing into each: the SQL writer 141 (the planner asking a dialect to write SQL; the tie is
  the harness's two subclasses that translate H2 setup text, and the writers' entry), the test plan's codec 6, the
  type-checker's reader 2, the result writer 1. They leave the count by the user's ruling them layers, or, for the
  SQL writer, by a further build that removes the tie.
- 33 are calls at the home the guard proposes for their hook; they count until the proposal is accepted.
- 10 are in the wrong place: 3 go with build 3's audit fixes; 7 are build 7.
Of the 24 "what am I" methods, 18 sit on the SQL dialect types (a database's capabilities).

**Build 3, one more hook to go whole** (its session's measure, 2026-12-04): legend-engine's seed SQL text is reached
by THREE corpus bodies a lane (`testDDL.pure`'s three `testSetupDataSqlGeneration...` tests), all readable at the
door's input; the other 153 `setUpDataSQLs` calls a lane seed through the execution surface and never reach the
hook. APPROVED: the text written by a rewrite at the door beside the DDL text's; `testplan.UpstreamPlans`,
`NoUpstreamPlans` (the do-nothing object `AGENTS.md` names) and `compat.EnginePlanTexts` deleted whole. Conditions:
the door's rule is the base's own distinction between the assert surface and the execution surface, shown; PCT run
before the commit.

**Build 7, the last calls** (planned by the guard's session; the working session's calls):
- *(b), being built:* the print's hearing asked through `BodyRun` like the word and the judgment; its getter deleted.
- *(a), being built:* the two server hook types (`LiteV1Api.Models`, `LiteV1Planning.Runner`) are hooks for ONE
  reason, found by reading: the WebAssembly edge re-serves lite's own paths with a copy of the tab's held models.
  The edge hands those paths to the product's tab boundary; both types stop being hooks (8 calls, 2 hook types).
- *(c), spike first, built after builds 3 and 2 land:* the referee's ledger handed its data at RUN, nothing planned
  for the edge: a flag ("do you record?"), two hook members, the test door's ledger block and the test plan's
  per-step extension map deleted. Done when the ledger is byte-identical on both lanes.
- *Two accidents for the same build:* the order rule reached twice; the test run's two entries.
- *NOT decided by a session:* calling two more product features layers. A layer lowers the count with no code
  changing, so each is the user's word; both go into the table as proposed.

### The guard's independent audit: NOT YET FIT TO BE THE GOAL'S PROOF; fit as a shrink-only ratchet once fixed (`audit-build-5.md`, at `79b53fcc`)

*A subagent given the goal and the code, never the build's record; read-only.*

**What holds:** the bytecode reader is sound; every measure and every bite runs through the same code; every pin is
exact; no planted class shows in a real pin.

**What does not:**
1. *The headline can be lowered by a LABEL, and the guard's own message then says "pin it down".* A hook's place
   class is not pinned (only the place's name); a place's kind (point or layer) is a free edit; places multiply (five
   classes for the door's input, four for the harness). Under the proposal on build 3's head, 183 of the 193 calls
   leave the count through labels, with no code changing.
2. *The flag count was lowered by re-kinding, on the working session's word* (11 as the build's session first kinded
   them, then 6, then 5), by a test looser than the plan's own ("can the product pass the value too" in place of "who
   SET it"). The door's `nonExecutable` is the plan's blind spot 2 word for word and was kinded plain data. A row
   leaves the flag list on the user's word only. THE WORKING SESSION'S ERROR; put back to the plan's definition
   (seven rows) and each row put to the user.
3. *Shapes the measures miss:* one private helper hides every caller of its wrapper; a call through a subtype's or an
   implementer's type; a function value built over a hook; ways in through constructors and from the edge (so two of
   the three points read a structural zero); a check of a type another guard "holds" is counted by neither; class
   identity tests (a live one in `PlanMaker`); a do-nothing object chosen by name.
4. *Per type is too coarse for a subclass:* the harness's whole tie to the SQL writer is ONE overridden method
   (`raw`) in two dialects; the guard counts 132 ordinary dialect calls and 15 capability questions the edge never
   overrides, then hides them under LAYER.
5. Not said in the guard: the PCT and corpus harnesses outside `compatibility/` are not read; two "layers"
   (`Extension`, `ExtensionCodec`) have no product implementer; no bite plants a wrapper's caller.

**Sent back, before anything else of build 7:** labels pinned and moved only on the user's quoted word (never "pin it
down"); the headline shown THREE ways side by side (raw; method-level, the truest; under the proposal, marked not
ruled); wrappers to a fixed point; ways in measured; the plan's flag definition; the checks another guard holds
counted; bites for the wrapper rule and the kinds; the limits said plainly.

**What it changes in what the user was told:** "about 150 calls are into parts any product has" was the proposal's
labels speaking. Counted by method, the SQL writer's real tie is the calls of one method; the true size of what is
left is smaller, and it is code, not a ruling. The numbers follow when the guard is fixed.

### Build 7, as it now stands (2026-12-04)

- *(b), built, and described as what it is:* `BodyRun.hearing()` is deleted and `BodyRun` answers the print as it
  answers the word and the judgment. BY THE GUARD'S OWN NUMBERS IT REMOVES NO CALL: with no place for the hearing it
  reads 5 -> 6 (one more, through a wrapper); it reads 5 -> 0 only under a label nobody has ruled. What it does: no
  class but `BodyRun` CAN ask the harness at an assert, held by the compiler. Kept for that, reported under all three
  headlines.
- *(c), NOT built and not spiked:* its session read on build 3's head that the referee's seed copy is the seed
  written AGAIN for the reference H2 from the typed seed steps (`RefereeCopy.of`), so it must exist before the run;
  the run holds only the target's load steps. Handing it over at run would mean typed seed steps in every test's
  plan. THE CALL: left; four planning-time calls and one flag are a KNOWN REMAINDER, named for the user (D4).
- *(a):* after the guard's audit fixes.

### Two things that could not be done as planned, and one found (2026-12-04)

- *Build 3's seed SQL hook stays* (its "F1b", tried, measured, NOT pushed): legend-engine's seed SQL text on its
  assert surface is read AFTER the test planner's generator step, where a test-data generator's CSV becomes a
  planning-time value; a rewrite at the door's input runs before it. Forced, five unit tests of the generator path
  fail and 35 corpus bodies a lane move to the door's refusal (12 verdicts down a lane: accepted rows losing their
  witness). Moving the rewrite after the generator step would be the test planner calling compatibility again: not
  consolidation. THE CALL: dropped; `testplan.UpstreamPlans` stays as the seed SQL text alone, one place, named for
  the user (D7). Its `check` is gone (the audit's F1). Build 3's head for build 2's last merge: `9bb12d0f`.
- *The user's catch:* compatibility concepts in the core's built-in library and system store. A read-only census is
  filed (`../library-census-2026-12-04/CENSUS.md`): one boot layer for every edition; 687 declarations, 240 from
  legend-engine; of 551 types, 339 the language's (122 of them legend-pure's relational classes, arguable), 20 the
  product's, 156 upstream-only, 36 unsure; the generator (`spec/.../PreludeGenerator`) pulls in every class the
  core's Java names, the edge's included, every profile of legend-engine's, and the types of its native signatures;
  8 to 12 of 33 system tables; about 41 native names (66 overloads) of 1,020; a split would touch about 107 sites in
  33 core files. No guard reads the library file or a table definition for whom a declaration is for. And
  `AGENTS.md` cites a guard and a method that no longer exist (`LibraryPlatformNamespaceGuardTest`,
  `Runner.registerLibrarySource`). Put to the user as its own program after the landing (D5, D6).
- A stray scratch branch, `claude/build-noplantext-v2-f4703r` (three superseded commits, nothing builds on it): a
  session cannot delete a remote branch here; the user can.

### The checks red on the working base, attributed to their commits (the baseline session, measure only; `spike-baseline/red-checks-attribution.md` on `claude/spike-baseline-f4703r`, `fcb81c8`)

None is the builds'. All three `//spec:spec_tests` checks are green on `main` and red on the step branch `0784e1c7`
and on `2a4d5ede` alike.
- *The native table's Intrinsic count 841 -> 843:* commit `0784e1c` (the one-edition program's C10/C11): two NEW
  native rows, `meta::legend::lite::dateTimeTextAsPure` and `formatAsPure`; nothing changed kind. An exact
  measurement: re-pinned with its reason (build 3's `0863eeb` carries it).
- *The count of natives upstream does not have, 179 -> 181:* the same commit and the same two names. A CEILING whose
  every rise carries the user's word: stays red, put to the user (B9).
- *Two unwalled boot failures* (upstream's `is::testIsEnum`, `is::testIsPrimitive`): commit `c0dc609` (`is` by
  identity; a primitive refused, S463). The rule is "zero"; the fix is a named wall, not a pin. Given to build 1's
  session as landing-prep (branch `claude/landing-prep-f4703r`).
- *The generated native-claims file:* green on the base, red on build 3's head only: build 3's own three rows
  (owners that named deleted classes); regenerated in `0863eeb`.
- *The door-parity lanes:* their pins were last written at `d94a88e`; seven later commits of the one-edition program
  (C05, C06, C12d, C13b, C14, C15, C10/C11) deleted parts the pins name. Every moved refusal count is a shrink (the
  allowed way); held bodies are exact and are re-pinned with a dated reason. Regenerated ONCE on the final
  integrated tree. And one is red on `main` itself (`door_parity_corpus_h2`: `main`'s own drift since 2026-12-01,
  not bisected): the landing's regeneration covers it.

### Landing prep merged (`624aec3`): the two inherited boot failures are named walls

- `WalledBodies` gains `is::testIsPrimitive` and `is::testIsEnum` ("is of a primitive, refused by decision, S463");
  `SpecBodyCensusTest` reads zero unwalled, and fails with the two named when the walls are removed (shown on the
  base). Its walled ceiling 26 -> 28, pending the user's word (B10).
- *For the ONE re-pin of generated numbers on the integrated tree* (the landing): the implementation table's kinds
  (Body 2018 -> 2016, Refused 131 -> 133 by these walls; Intrinsic 841 -> 843 by `0784e1c`'s two natives, NOT "between
  a5542f5b and d0dd56e" as build 3's re-pin commit `d10f209` says: its note is wrong on the cause and is corrected in
  the landing's own note); the parser's `own_corpus.matched` (3401 generated against 3400 committed on the working
  base, found on the way; build 3 moves it again for its own test model); the native claims; the door-parity pins;
  the corpus rosters. Every moved line read and attributed before it is committed.
- The ceiling of natives upstream does not have (179 -> 181): its note proposed in the form of the earlier rises,
  not raised (B9).

### The guard after its audit's nine fixes (`7de9d71` on `claude/build-guard-f4703r`; as reported; a second audit running)

- *The headline three ways, on the working branch:* (i) raw, no places: 639 (151 direct, 488 through a wrapper); (ii)
  method level, no places: 398; (iii) under the proposal, marked not ruled: 60 counted (31 of them go with build 3),
  533 at a layer, 25 at a place. On build 3's head: 596 / 385 / 23. Flags 22, or 3 at method level beside the edition
  rows' 2. Flag doors of kind FLAG: 8 (the grammar level twice, the composer's layout three times, the audience's
  session policy, the test-data planner's constant, the door's `nonExecutable`); its history in the pin's note: 11,
  6, 5, 8.
- *WHY THE NUMBERS ARE BIGGER THAN 197, as its session explains:* the audit asked for wrappers followed to a fixed
  point. Within a class, a class whose own code reaches a hook is now a wrapper for every outside call of it: 79
  calls of the type-checker count against the edition rows (147 in all); across classes the chain follows only a
  forwarder. Followed without that bound it would read 6,293: the whole call graph above the type-checker and the
  SQL writer.
- *What that shows, the working session's reading:* a count with NO notion of place cannot be the headline, because
  the type-checker reading its own edition rows is the goal's own first seam, and without it every caller of the
  type-checker counts. The honest fourth number is method level with ONLY the goal table's four ruled seams as
  places and nothing of the unratified proposal: asked of the second audit.
- *The fixes, as reported:* labels pinned (a move fails asking for the user's quoted word; a drop the raw count does
  not match is refused as "a label's drop, not the code's"); the SQL writer's tie at method level is 9 calls of
  `raw` against 216 raw; ways into the points measured (the door's input 5, the harness 9); class tests read (nine,
  three in `PlanMaker`); nine named objects chosen by name (29 reads); nine bites.
- *Still unseen, as its session lists:* a nullable or a label compared with a literal; a value changing inside a
  pinned door; functions in collections; a chain past a non-forwarder; reflection; narrow catches; the PCT and
  corpus harnesses.

### Build 3's audit fixes done (`0beacdea` on `claude/build-noplantext-f4703r`; as reported; a second audit running, which also reads the never-audited commit Y)

- *The old measure:* hooks 25; call sites 219 -> 216 (`testplan.UpstreamPlans` 5 -> 2). On the tree with builds 1, 4 and
  3: hooks 33 -> 25, call sites 294 -> 216.
- *The fixes:* the test door's per-door check of a body DELETED with both implementations and its call; the plan an
  `execute` runs is ONE predicate (`FramePlanner.executedPlan`), read by the peel and by the refusal; lite's door
  tests pin the exact type, phase and sentence; a unit test of the DDL rewrite at the door; the register's S427
  facts, the note's two errors, dead members, stale text.
- *Lite's test-body door and plan handles, the four shapes:* before the fix all four refused through the deleted
  check; with the fix and without Y, all four are refused there by the body-class rule ("no class admits the body")
  before the planner's sentence is reached, and lite's query door answers an executed plan's values with rows; with
  Y, all four are refused at TYPE on both doors by S427's sentence, pinned exactly.
- *The corpus:* no verdict and no message moved against Y's run (DuckDB 2,282 / 277 / 5, H2 2,153 / 412 / 5). The
  round on the head: 114 of 115 targets, the one red the comparison ledger by design. PCT on both channels on DuckDB
  and H2 passed on the tree where the door refused any unreadable seed call, so no PCT test reaches the seed SQL.
- *Pending the user's word, as its session lists:* Y; the core contract's test-only doors 250 -> 254; one register
  row of the compatibility funnel; S427's "not offered" row and its roster rows; the refusal sentence's proposed
  last words; a typed variant for the test-data generator's flavour; the `AGENTS.md` sentences made false.

### The guard's second audit (`audit-build-5-fixes.md`, at `7de9d718`): FIT as a shrink-only ratchet; NOT fit as the goal's proof

- *As a ratchet:* fit. It refuses a new hook, call, flag, function door, flag door, edge-only type check or label.
  A drop must not be reported as consolidation on its word alone.
- *As the proof:* not fit, and what is missing is the user's: each hook type's place and its one class (the edition
  rows' place being the package); whether a "layer" exists at all and for which types; whether a place may be more
  than one class; whether the PCT and corpus harnesses are in scope; the wrapper rule; the FLAG rows.
- *The fourth number, estimated by the audit:* method level with ONLY the goal table's ruled seams as places and
  nothing of the proposal: about 247 on the working branch (241 with the step's row; about 203 if the comparison rule
  is ruled part of the edition's seam). Raw and method level with no places mostly count the product's own call
  graph (10 of the result writer's 44 are `Execution#run`; the edition rows' 147 include the inliner's and the
  resolver's callers), so neither can reach its printed zero while the edition exists.
- *A hole in the method level that the working session had repeated to the user:* a hook reached through the base
  class's own code (the product's renderer calling `raw`, which the harness overrides) reads zero; "9 calls of
  `raw`" is therefore not yet a measurement. Sent back first.
- *Also sent back:* the fourth number printed first; the labels' last gap (three messages still say "pin it down"
  once the label pins are edited); a real consolidation refused as a label's drop; the forwarder cut decided by a
  return type (a call can be moved across it); three missing bites; limits to state.
- *The plan:* the guard merges LAST and is pinned once on the integrated tree.

### Build 3: its second audit, and MERGED onto the working branch (`bb6eb29c`, 2026-12-04)

- *The second audit* (`audit-build-3-fixes.md`; the fix commits and the never-audited commit Y; read-only): READY WITH
  SMALL FIXES; no hidden switch. The per-door check is truly gone; the executed plan is one predicate read by the
  peel and the refusal, with no shape answered on one road and refused on another, nothing newly answered and no
  path to an internal error; Y is correct by the edition rule (one class in `compiler.spec.edition` reads the
  edition, an exhaustive switch, lite's arm the same sentence the planner raises).
- *Its follow-ups, sent:* a test's javadoc that contradicts the session's own measurement of the world without Y; a
  plan executed WITH VALUES now worded as a ruled refusal that is untrue at legend-engine's door (a sentence of its
  own); S427's register cell written after Y and not describing it; no test reaches the planner's own refusal on a
  test-body door any more; two checks of `ElementConsumptionTest` pinned nowhere; a String label still compared with
  a literal in the core's planner; texts.
- *Y is NOT revertable alone:* two door tests and one parser count pin it. Its session writes down exactly what a
  "no" takes.
- *The merge:* the working branch is build 3's `0beacdea` plus the landing-prep wall (two files). On it, the old
  measure reads hooks 33 -> 25, call sites 294 -> 216. Its session's runs on its head stand for all but the two wall
  files; build 2's confirming round and the landing's run are on the integrated tree.
- *On the working branch now:* builds 4, 1 and 3. Next: build 2, then the guard, then the landing.

### The raw-SQL hook: the user's ruling, and build 8 (2026-12-04)

- *What was put to the user:* a narrower hook for the harness's H2 clean-up (one adapter interface in place of the two
  dialect subclasses). The user: "So basically this fixes almost nothing from what is happening today essentially -
  still all the same thing". True: hook types 27 to 27, `PlanStyle` still the carrier. The three requirements (the
  rewrite unchanged; it works on text built from pieces; the product never rewrites) force product code to call test
  code when the SQL is written, and that call is the hook.
- *The ruling* (the user, 2026-12-04): "Only makes sense to do both I think"; "I think the product tradeoff is worth
  doing to get rid of both threading ... Seems way worse to have this weird threading of options and callbacks all
  throughput the product code vs adding crappy sql rewrite into product". So: (1) the product's DuckDB and Postgres
  dialects adapt H2-written raw text themselves, triggered by the plan's own data (`writtenFor`); `PlanStyle.Writers`,
  the harness's two subclasses and the hand-in are deleted; (2) `PlanStyle` is deleted whole. This reverses "the
  product and the edge never" translate (`SqlDialect.raw`, 2026-11-17).
- *Held to:* product code with product tests; the list of product roads that can send text written for one database
  to another goes to the user before a landing; part 2 is spiked first and reported honestly if it fails.
- *Build 8:* the session that built build 4, on `claude/build-raw-sql-f4703r`; part 1, then part 2's spike.
- *Part 2's research* (read-only, `research-planstyle-deletion.md`): H2's settings never change a written SQL text
  (they are the plan target's data, needed at two points that hold a connection); the object reference's connection
  is one constant per door, legend-engine's meaning (S362), a fit for an edition row; five `PlanMaker` methods take a
  style and never read it; the hard part is who supplies legend-engine's H2 mode, which no program text can state. The
  spike first measures whether a supplier is needed at all.

### The full run of every target, and what it showed (2026-12-04)

- *49 red of 702* on the working branch (`46a364e6`): 22 the root container's (unverified), 2 killed by the memory
  limit, 1 red by the user's rule, 17 generated files and exact pins of known cause, 7 NOT EXPLAINED (the list of
  record's section 11): the corpus's product road refusing 965 queries where its baseline has 130 (DuckDB; 1,012
  against 207 on H2); the core's product SQL grown on family `let`; carrier casts up; and 12 corpus tests newly failing
  on DuckDB (10 on H2) against the committed rosters, where the user was told 5 and 6.
- *Why the builds' reports missed them:* each compared its lanes with a base already red on these targets.
- *Sent for the commit and the cause of each:* the baseline session (measure only), the refused queries first.

### Build 3's follow-ups audited; build 7 (a) under audit (2026-12-04)

- *`audit-build-3-followups.md`:* no hidden switch; ONE MUST-FIX, the core's contract pin raised 1368 to 1370 under a
  "pending" label (reworked so the contract does not grow, or taken out into a commit of its own); four should-fix (a
  let-bound plan executed with values untested; a compatibility-door test pinning a sentence untrue there; the
  register's "one commit a revert undoes"; stale revert numbers). Sent back; not merged.
- *Build 7 (a)* (`claude/build-wasm-boundary-f4703r`, `ab462c42`): its independent audit is running.
- *CORRECTED the same hour:* "12 corpus tests newly failing on DuckDB (10 on H2)" was the roster diff read backwards.
  Those newly PASS (build 1's ten, and two recorded on 2026-12-02); the eight that newly fail on both lanes are build
  3's reported price, name for name (its session's own records agree: none of the ten is build 3's). Every moved
  corpus name is accounted for. Not explained: three questions, five targets (the refused queries, the grown SQL, the
  casts).
