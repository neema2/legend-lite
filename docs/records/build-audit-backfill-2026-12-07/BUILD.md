# The audit backfill build (2026-12-07)

Branch `claude/build-audit-backfill-f4703r`, made from `origin/main` at `836bd31e`. It fixes forward what two
independent audits found in code that reached `main` without one:

- `docs/records/audits/BACKFILL-150-155-158-159-on-main-836bd31e.md`
- `docs/records/audits/BACKFILL-157-late-commits.md`

Both are on `claude/c07-wip-z7trsb`.

**Numbers.**
- Pins moved up: **none**. One floor rose, `own_corpus.matched` 3,457 -> 3,458 (section 6), under the user's standing
  word of 2026-11-24 on parser bumps ("parser bumps are always okay").
- Pins moved down, each dated in the code:
  - `CoreContractLedgerTest.CONTRACT_MEMBERS` 1,398 -> 1,396 (item D).
  - `MinimalCorpusTest.PAGE_VERDICTS["page-keys-unmappable"]` 1 -> 0 (item C).
- New hooks, flags, call sites, "what am I" methods: **none**.
- New `default ->` arms: **none**.
- New broad catches: **none**. `ServiceTestRunner` keeps its 4.

## 1. The items

### A. A judge override that went silent (#158; `PlanningOptions.withJudges`)

**What was wrong.** From 2026-12-06, a door that allows one judge replaced the options' judge silently, and the
result depended on call order:
- `withJudgeMode(DATABASE).withJudges({HOST})` became HOST;
- `withJudges({HOST}).withJudgeMode(DATABASE)` was refused.

**What was done.**
- `PlanningOptions` now tells a judge asked for (`withJudgeMode`) apart from none asked for: its stored judge is
  `@Nullable`.
- A judge asked for is never replaced. It is refused by name where the door does not allow it, in either order: by the
  constructor, as before #158.
- Options that asked for none take the door's own (`PlanningOptions.judgeMode()`). As first built: the one judge of a
  door that allows one, BOTH where the door allows several -- worked out from the allowed set. The build audit's
  SHOULD-FIX 3 asks that the door state it as data instead; that waits on the user's word, its cost measured (section
  6). Since then the derived judge is checked against the allowed set.
- `ExecuteOptions`' base constructor asks for none. `NONE` still judges BOTH where nothing narrows the door.
- `EngineProjectAudience.options` asks for no judge and gets HOST from its one allowed judge. So no door names a mode
  besides its allowed set.
  - First tried: restoring `withJudgeMode(HOST)` there, as before #158. The one-seam scoreboard refused it as a new flag
    door: M6 went 47 -> 48, and its rows are up only on the user's word.
- `EdgeProgram.upstream` (test code) passes `ExecuteOptions.NONE` and takes its door's own judge. In #158 it passed
  the lane's judge, which was replaced silently.
- The javadocs the audit named are true again: `HarnessDoor.dressed` ("Refused by name here"), `PlanningOptions`'
  `@param judges`, and `ExecuteOptions.withJudges`.
- A choice kept here, `judgeMode()` reading the door's allowed set, `judges.size() == 1`: the audit's Q3. The build
  audit found it a second definition of the door's judge, with its BOTH unchecked. The check is added; the alternative,
  `withJudges(allowed, own)`, was built and refused by the one-seam scoreboard (M6 47 -> 49), so it waits on the
  user's word (section 6).

**Tests.**
- `HostOnlyCompatibilityTest.theOptionsHoldTheJudgesTheirDoorAllows`: the other order is refused too.
- `HookRulingTest`: each compatibility door's `dressed` refuses options asking DATABASE or BOTH, for every harness.
- The default case: `EngineProjectAudienceTest` (HOST by default) and `HookRulingTest` (`door.judge(null)` is HOST).

**Answers moved:** none.

### B. A catch that covered too much (#159; `ServiceTestRunner.runOne`)

**What was done.**
- A session that does not open (`opener.open()`, or the shared session `shared(rt.data())` opens on first use) is
  rethrown from the test's one catch and propagates to the runner's harness wording (`harness: <exception>`), as before
  B1a. (Corrected 2026-12-07 by the build audit: this said "or a shared seed that fails". `shared()` seeds nothing,
  `ServiceTestRunner.java:526-533`: a seed runs inside `runProgram` and a failing one is still worded `execute:`.)
- The admission and the effect scan stay worded as the test's `execute:` failure (B1a's N6).
- First tried: a second catch for the admission. The broad-catch pin refused it (`ServiceTestRunner` 5 > 4). So there is
  one catch, and a local `opening` marks the session's step.
  - Said plainly (the build audit, 2026-12-07): the `opening` boolean works as a second catch region inside the one
    catch statement. The broad-catch pin counts catch statements, so it does not see it. It is accepted because it
    narrows what the catch takes (the session's step is rethrown, not caught), never widens it.

**Test.** `ServiceTestUnjudgedAssertionTest.aSessionThatDoesNotOpenIsTheHarnessesFailure_neverTheTestsExecute`, for
both session policies, `FRESH_PER_TEST` and `SHARED` (the shared path added 2026-12-07, the build audit's NIT).

**Answers moved** (corrected 2026-12-07; "none" until then, the build audit's moved answer 4): a `ServiceTestRunner`
test whose session fails to open, "execute: ..." -> "harness: IllegalStateException: ...". No corpus, PCT or core
answer moved.

**Code growth:** +8 lines of main code: the `opening` marker and the rethrow.

### C. A referee page that passed on membership alone (#155; `RefereeVerify.pageVerdict`)

**What was done.**
- A page of a sorted input whose sort keys are not columns of its output (`overSort`, no `pageKeyIdx`) is now refused
  by name (`Unverifiable`), as N1 refuses a page whose keys cannot be derived. Until now it was judged by membership
  (`page-keys-unmappable`).
- A page that holds the whole population is still judged as the population.
- The ceiling `PAGE_VERDICTS["page-keys-unmappable"]` goes 1 -> 0, dated.

**Test.** `RefereeVerifyNormTest.aSortedPageWhoseKeysAreNotItsColumnsIsRefusedByName`.

**The verdict that moves:** `meta::relational::tests::query::paginate::testPaginatedByVendor`, on both corpus lanes.
- Before: PASS. Its assert is on legend-engine's SQL text of `Person.all()->sortBy(firstName)->paginated(1,4)`, and the
  referee judged the replayed page by membership (`page-keys-unmappable`, the ceiling's one).
- After: FAIL. The oracle declines: "a page of a sorted input whose sort keys are not columns of its output: which rows
  the page holds is defined, and the referee cannot tell which". So the text assert fails.
- The fail rosters take it, with the written reason in `docs/GATES.md`.
- **Lite's page is not shown to be wrong** (the build audit's SHOULD-FIX 2, 2026-12-07). The FAIL is the referee's
  limit: the replay's witness (`RefereeVerify.java:381-383`) is a tie cut on "John" (golden `22|John|Johnson`, ours
  `12|John|Hill`), and Pure leaves a cut tie free (S131), so lite's page is probably right. The referee cannot judge a
  cut tie while the sort key is not among the rows it compares. Refusing is still right: no false PASS remains (the
  size, foreign-row, membership and whole-population checks run before the refusal, `RefereeVerify.java:1375-1381`).
  The sound judgment is a follow-up (section 5).

### D. A new reach paid for by a pin that went up (#157; `ProductStatements.handleRefused`)

**What was done.**
- The side's planner, `SidePlanner.staged`, now refuses a handle itself, with the same product wording:
  `ProductStatements.notAHandle`, package-private, applied where `staged` hands back an unplanned kind.
  - `SidePlanner.staged` is already in the contract, and the test runner is its one caller.
  - `SidePlanner`'s line count holds. It is in the one-equality ledger's count, whose first cut went 5 lines over.
- `ProductStatements.handleRefused` is package-private again.
- `BodyDriver.answer`'s handle arm cannot be reached now. It throws an `IllegalStateException` that says so.
- `CoreContractLedgerTest` count 9: 1,398 -> 1,396, dated. Two members went: `handleRefused`, and
  `Prepared$Handle#type()`, which the test runner no longer reads.
- #157's record lines are corrected with dated notes in `docs/records/build-piece2b-2026-12-06/BUILD.md`:
  "pins moved up: none" and "the reach shrank".

**Answers moved:** none (the same message). The refusal now comes before the side's route is opened, not after.

**Found by the build audit, fixed 2026-12-07** (it predates this build): `notAHandle` checked `Prepared.Handle` alone,
while `ProductStatements.handle()` also counts the effect `connectionByElement`. A judge's side over it answered a null
(`BodyDriver`'s `CONNECTION_BY_ELEMENT` effect arm), so `assertEquals($c, $c)` passed comparing two nulls, against
decision 4. `notAHandle` now asks `handle()`, and the arm is deleted. See section 6.

### E. The activity text hid keyed regions (#157; `PlanAllocations.sent`)

**What was done.** `sent` refuses by name a statement that holds a per-key region (a dynamic pivot's columns), as the
old `SqlWriter.text()` did. The runner writes such a region once per key, so no one text is what runs.

An activity is computed only when it is read (`LazyRows`), so the refusal fires only where a program reads the
activity of a pivot's query.

**Measured:** no test reaches it. No verdict or message moved in the round, which covers core, the edge, the test
runner, compatibility, both corpora and PCT's channels A and B on DuckDB.

### F. A wrong refusal pinned as intended (#157; `PlanAllocations.activity`, `WholeResultTest`)

**What was done.**
- An execute's activity is written when the call names no mapping (a placeholder `^Mapping()`, and none in the chain):
  the chain is resolved with no explicit mapping.
- A relation query needs none. A class fetch with no mapping is refused by the resolver, by name, when the activity is
  read. Until now there was no activity, and a read of it was a loud missing member.
- `WholeResultTest.aResultWithNoActivitySqlIsRefused` is replaced by `aRelationQuerysResultNeedsNoMapping`.

**The moved answer.**
- Expression: `execute(|#>{s::DB.T}#->select(~[NAME])->from(s::RT), ^Mapping(name=''), ^Runtime(), [])`, its whole
  Result.
- Before: refused, "a program answering the whole Result of an execute(...) whose query's SQL is not written: its
  activity has no SQL to answer -- read its .values".
- After: the Result, its values and one activity holding the SQL lite runs.
- Pure's answer: `meta::pure::router::execute` is defined in legend-engine's Pure (`router_entry.pure:20-48`,
  `router_execution.pure:29-62`), not in legend-pure.
  - A store cluster that is not a mapping cluster runs under a dummy mapping, `^Mapping(package=meta::pure::executionPlan,
    name='dummy')` (`router_execution.pure:78-82`), and its activities are the store query's.
  - So the Result is answered with an activity. The mapping argument is not read for a relation query.

### G. A NULL where Pure raises (#159; `EngineEditionRows`, `toOne(values, message)`)

**Upstream, read from the pinned sources** (legend-pure 5.99.0, legend-engine 4.145.0):
- **legend-pure raises the message.**
  - The declaration is in `platform/pure/grammar/functions/lang/cast/toOne.pure:64`; its test, `:81-87`, is
    `assertError(|[]->toOne('Something wrong'), 'Something wrong')`.
  - The native is `ToOneWithMessage.java:26`, which calls `CompiledSupport.toOneWithMessage`
    (`CompiledSupport.java:340` and `:354`). It throws `PureExecutionException` with the caller's message.
- **legend-engine refuses the call inside a store query, when the plan is made.**
  - `pureToSQLQuery.pure:10793` maps only `toOne_T_MANY__T_1_` to `processNoOp`.
  - No main source names `toOne_T_MANY__String_1__T_1_`, so the message form reaches the `fail` at
    `pureToSQLQuery.pure:2892`: "No SQL translation exists for the PURE function 'toOne'...".

**What was done.**
- The message form's row is deleted, with its outside-a-store mapping.
- In legend-engine's edition, `toOne(values, message)` is Pure's `toOne` for every operand. An empty `[0..1]` raises, as
  `[*]` and `[1]` operands already did (B1a's audit, B1).
- What it raises, measured: Pure's size text, "Cannot cast a collection of size 0 to multiplicity [1]". It does not
  raise the caller's message: lite's store lowering of `toOne` (`lowering/Coercions`) ignores the message argument for
  every operand of the message form. That gap was there before this build; it is a follow-up below.

**Test.** `EngineToOneOfNothingTest.theMessageFormOfAZeroOrOneOperandThatIsEmpty_raisesPuresSizeText_notYetTheCallersMessage`.
It asserts Pure's size text, what lite raises, and names the dropped message as a known gap (corrected 2026-12-07 by
the build audit's SHOULD-FIX 1: the test was named `..._raisesItsMessage` and asserted the size text).

**For the user.** Lite now raises where it answered NULL, but it raises Pure's size text ("Cannot cast a collection of
size 0 to multiplicity [1]"), not the caller's message, which legend-pure raises. The dropped message is a known gap
and a follow-up (section 5), shared with the `[*]`/`[1]` operands. legend-engine refuses when the plan is made. This is
the same departure the `[*]`/`[1]` operands have had since B1a. It is posted here and has no register row until the
user rules it. (Corrected 2026-12-07 by the build audit's SHOULD-FIX 1: this paragraph said lite raises the message.)
**RULED** by the user 2026-12-07 ~09:30Z, "Okay so throw on message form in engine mode? I'm okay with that": register
row S487. The dropped message stays a follow-up, not part of the ruling.

**Answers moved:** in the round, none beyond the new test. No corpus, PCT or core test holds the message form over a
`[0..1]` operand. The answer that moves, at legend-engine's door, inside a store query (the build audit's moved answer
3): `toOne(values, 'no kind a')` over an empty `[0..1]` operand, NULL -> raises "Cannot cast a collection of size 0 to
multiplicity [1]".

### H. Reading only (#157; `FrameBoundaryTest`)

The body: `{| assert(m::P.all()->filter(p|$p.id == 1)->from(m::M, m::RT.runtimeValue)->toOne().id == 1.0);}`.

- **Lite today:** passes (`true`). `FrameBoundaryTest.java:140-163` credits that to legend-engine.
- **legend-engine:**
  - The three-argument `from` is `<<functionType.NotImplementedFunction>> ... { $t }`
    (`core/pure/mapping/mappingExtension.pure:404-407`).
  - Only the router (`router/store/routing.pure:688-692`), plan generation (`executionPlan_generation.pure:135`) and
    the protocol (`protocol/vX_X_X/invocations/execution.pure:120`) handle it. None of them sees a test body's top
    level.
  - So `P.all()` is the native `GetAll` over in-memory instances (legend-pure `GetAll.java:54,66`), which finds none.
    `toOne()` then raises "Cannot cast a collection of size 0 to multiplicity [1]" (`CompiledSupport.java:354`).
  - Not read: legend-engine's PCT and test-body runners themselves. The conclusion that nothing intercepts the call is
    inferred from where `from` is handled.
- **legend-pure (Pure):** the same raise. Had an instance been found, `1 == 1.0` is false in legend-pure:
  `CompiledSupport.eq(Number, Number)`, `:994-1011`, compares `equals`, then the two numbers' texts, "1" against "1.0".
- **So:** Pure and legend-engine raise, and lite passes. **RULED** by the user 2026-12-07 ~09:30Z, "From() okay": a
  ruled departure, register row S488 (upstream's raise comes from its test runner, not from what `from` means).

### NITs fixed

- `AnsiSqlRenderer.PER_KEY_PREFIX`: the comment now says it is not the one spelling. `PlanRunner`, `MongoDb` and
  `CorrelatedSubselects` spell `"_pk"` too.
- `FunctionBodyRows.scopeId`: the comment no longer claims the rows are the same in every edition. They walk the
  edition's tree.
- `TypedFrom`:
  - Its javadoc no longer contradicts `ExecuteChainAssembly`: the from()s an execute's query carries itself are marked.
  - The 5-argument constructor that defaulted `executeRows` is deleted. Its one caller, the Optional constructor, now
    calls the canonical one.
- `PureTestRunnerTest.aSetupNameThatNeedsQuotingStillParses`: the middle input is the model's unquoted name, and every
  input's round trip is asserted equal. The assertion could never fail before.
- `MinimalCorpusTest`: a roster key's kind is read by `kindOf`, which refuses a key with no test by name. Before, a
  bare index-out-of-bounds was thrown from four places.

### The `-Dlegend.test.judge` property and the edge tests

`-Dlegend.test.judge` names the lane's judge for the test runner's own tests (`testing.Program.judge()`). The edge
tests (`//core:edge_tests` and compatibility's) do not read it: they run at a compatibility door, under the host judge
alone (rule 4 of the compatibility program's rules of record), so `-Dlegend.test.judge=DATABASE` leaves them under
HOST, silently. Since item A that is because the property is not read there, not because it is replaced; the outcome
is the one the earlier audit's scenario described (said here by the build audit's NIT, 2026-12-07).

## 2. Pins

| Pin | Before | After |
|---|---|---|
| `CoreContractLedgerTest.CONTRACT_MEMBERS` | 1,398 | 1,396 (D, dated) |
| `MinimalCorpusTest.PAGE_VERDICTS` page-keys-unmappable | 1 | 0 (C, dated); the entry deleted (section 6) |
| `parser-equivalence` `ratchets.tsv` `own_corpus.matched` (section 6) | 3,457 | 3,458 (a floor rising, dated) |

No pin moved up. One floor rose, `own_corpus.matched`, under the user's standing word of 2026-11-24 ("parser bumps are
always okay"), its dated note in `ratchets.tsv` and `PeRatchets`.

## 3. The round

Round 2 was one invocation on `d226076b` with `--jobs=3 --local_test_jobs=2`. The commits after it change tests and
records alone:
- `98512333`, the record;
- `74b3a5dd`, one guard row taken down.

Results:
- **110 test targets, 109 passed.** They were:
  - `//core:core_tests`, `//core:edge_tests`, the three guardrails;
  - `//test-runner:all`, and `//compatibility/...` less its Postgres target;
  - `//spec:corpus_duckdb` and `//spec:corpus_h2`;
  - `//pct:pct_duckdb` (channel A) and `//pct:pct_channel_b`;
  - `//tools/guards:shrink_only_check`;
  - and the 30 non-Postgres targets of CI's core lane (`tests(//gates:core)`) that the first round did not cover, among
    them `//core:core_edge_tests_integration_h2` and `_sqlite`, `//core:core_tests_integration_h2` and `_sqlite`, and
    `//spec:spec_tests`.
- **The one failure:** `//compatibility/test-runner:guardrails`, `SystemArchitectureTest.thePlannerEntriesAreTheMeasuredOnesExactly`.
  `ExecuteOptions` no longer names `JudgeMode.BOTH`, because of A. The row was taken down, a shrink, in `74b3a5dd`, and
  the guardrails target then passed on that commit.
- **The Postgres-backed targets,** through `tools/postgres/as_unprivileged.sh` on `74b3a5dd`: the 13 of CI's core lane
  and `//compatibility/test-runner:data_delivery_matrix_postgres_test`. 14 of 14 passed.
- **The corpus rosters against main:** one line moved on each lane, `testPaginatedByVendor` IN (item C). Nothing else
  moved.
- **PCT on DuckDB:** channels A (the five suites of `//pct:pct_duckdb`) and B (`//pct:pct_channel_b`'s ten suites and
  its ledger and twice guards) all passed. They pass only when their verdicts equal the committed ones that `main`
  passes with, so no PCT verdict moved.
- **Round 1, on `23294c55`,** found what round 2 fixed. Five guards in `//compatibility/test-runner:guardrails` failed:
  - the contract count (1,396, not 1,397);
  - `ServiceTestRunner`'s broad catches (5 > 4);
  - `BodyDriver`'s Java-eval lines (490 > 489);
  - the one-equality ledger (`SidePlanner` +5 lines);
  - the one-seam scoreboard's M6 (a new flag door, `withJudgeMode <- EngineProjectAudience`).

  It also found the two corpus roster diffs.

## 4. Not run

- The local gate (`//gates:local`): its datacube, ui, warehouse and sdlc lanes. This change touches none of them.
- PCT on any database but DuckDB, and the database lanes.
- A separate PCT run of `main`. The PCT targets judge against their committed verdicts, which `main` passes with.
- The stress corpus, the parser-equivalence lane and the heavy lanes.

## 5. Follow-ups (named, not fixed)

- `DuckDb.holdsACheck` does not descend into `ScalarSubquery` or `Exists`. A check nested in a subquery gets the
  five-fold CASE text again. This is size only.
- DuckDB's CASE form evaluates a non-column value up to five times. A volatile value (random, guid) could read
  inconsistently.
- `MinimalCorpus.java:347`: `catch (RuntimeException) -> effects = true` also hides a bug in the effect scan itself.
- `PureTestRunner.java:275` caches the effect verdict by setup name, not by setup and audience.
- `FunctionBodyRows.asWritten` recurses through `mapChildren`. A typed node holding a lambda outside its `children()`
  is left typed.
- `ReplayGates.java:35-43` uses an empty list as an in-band marker for "sorted, keys not derivable".
- `Pure.TO_ONE_AS_THE_DATABASE__T_MANY__STRING_1` (`toOneAsTheDatabase(values, message)`) has no edition row since G.
  Deleting the native, its lowering arm (`Coercions`) and its registration is its own small step.
- `toOne(values, message)` inside a store query raises Pure's size text, not the caller's message (legend-pure raises
  the message, `CompiledSupport.java:340,354`). This holds for every operand, in every edition, and predates this build.
  Carrying the message means a raise text that holds it (`SqlExpr.RaiseText`), and it may move PCT's `toOne` tests.
- C: project the tie keys into our population (the 2026-09-07 harness audit's "project the tie keys"): the sort key
  of a sorted page put back into the rows the referee compares, so a page whose sort key is not an output column is
  judged, a tie cut at its edge accepted as Pure leaves it free (S131). It would take `testPaginatedByVendor` off the
  fail rosters if lite's page is right. Not built (the build audit's SHOULD-FIX 2).
- (H: ruled 2026-12-07, S488.)
- E: no embedded database reaches `PlanAllocations.sent`'s per-key refusal (measured 2026-12-07, section 6). A dialect
  whose activity render keeps a per-key region would.
- (A dynamic pivot's whole Result answering `"values":[{}]`, and `toJSON` and `tdsToJSONKeyValueObjectString` of one
  losing its generated columns: refused by name, sections 7 and 8.) The key-value document of an `execute(...).values`
  cast to `TabularDataSet` (`TdsJsonChecker`'s `tdsValue`) reaches the same refusal by reading: the envelope's splice
  strips the cast to `TabularDataSet` (`ResultEnvelopeSplice.java:242-248`), so the helper reads the query's own
  relation type (the narrow audit of b0c5ff66). Not tested.
- `==` of two tables where a side is a pivot whose columns nothing names compares the group columns alone (measured
  2026-12-07 on DuckDB, section 9: `true` where the generated columns differ). A wrong answer, not fixed here.
- (G's departure from legend-engine: ruled 2026-12-07, S487. The caller's message, dropped for the `[*]`, `[1]` and
  `[0..1]` operands alike, stays a follow-up.)

## 6. The build audit's fixes (2026-12-07)

The build audit (`docs/records/audits/BACKFILL-FIXES-build-audit-bce3e2c2.md` on `claude/c07-wip-z7trsb`) found no
blocker, three SHOULD-FIXes and a list of NITs. Each is fixed below, or recorded.

**SHOULD-FIX 3 (A): partly fixed; the rest waits on the user's word, its cost measured.**
- First round (2d6ce865): every judge the options plan was checked against the door's allowed set in the constructor,
  the derivation written twice in `PlanningOptions` (the check and the accessor), and `HarnessDoor` kept a judge field of
  its own, held equal by `HookRulingTest`.
- The door stating its own judge as data, `withJudges(allowed, own)`, was built and run 2026-12-07 (commit 4fa6d159,
  reverted in 2d6ce865, with 425900fa between them still holding it): the one-seam scoreboard's M6 refused it, two new
  flag doors, `ExecuteOptions.withJudges(Set, JudgeMode) <- compat.HarnessDoor` and `<- compat.EngineProjectAudience`,
  rows 47 -> 49, up only on the user's word.
- **Now one definition** (the narrow audit of db52f073's design, adding no row):
  - `PlanningOptions.planned(asked, judges)`, one private static helper, is the judge a door plans: the one asked for,
    else the one judge a door allowing one allows, else BOTH where the door allows it; a door allowing several judges
    but not BOTH, asked none, is refused by name where the judge is read ("no judge asked of a run whose door allows
    [HOST, DATABASE]: which of them it means is not defined"). `judgeMode()` returns it.
  - `HarnessDoor`'s `judge` field and constructor argument are deleted. `judge(null)` answers
    `allowing(ExecuteOptions.NONE).judgeMode()`, through the one private helper `dressed` uses, so the door states its
    allowed judges once and its own judge is read from `PlanningOptions`.
  - The constructor checks only a judge asked for. So, from options with no judge asked before, the order of
    `withJudges` and `withJudgeMode` decides nothing (options already asking a judge X are refused by `withJudges(S)`
    where S does not hold X, even if a later `withJudgeMode` would make them valid: a refusal by name, no main caller
    does it; the narrow audit of 5109ebda, N3):
    `withJudges({HOST, DATABASE}).withJudgeMode(HOST)` and `withJudgeMode(HOST).withJudges({HOST, DATABASE})` both plan
    HOST, and with none asked both are refused when the judge is read (`HostOnlyCompatibilityTest`).
  - The refusal no longer gives the compatibility reason: `PlanningOptions` knows the allowed set, not whether the door
    is a compatibility door ("the DATABASE judge: this run's door allows [HOST]"). `HarnessDoor.judge`'s own refusal,
    at the compatibility doors alone, keeps rule 4's reason.
- `ExecuteOptions.judgedAs` (the NIT): NOT done. Reading the judge a runner ASKS for needs a new `PlanningOptions` member
  reached from `ExecuteOptions`: one row more in `SystemArchitectureTest`'s planner entries (4fa6d159's diff). No
  caller hits it today (the audit).

**SHOULD-FIX 1 (G).** The test is named for what it asserts, Pure's size text, and names the dropped message as a known
gap; `EngineEditionRows`' comment and section G's "For the user" say the same. The message itself is a follow-up
(section 5). No register row: the user is being asked.

**SHOULD-FIX 2 (C).** `docs/GATES.md` and section C say lite's page is not shown to be wrong: the referee cannot judge
a cut tie (S131). "Project the tie keys into our population" is a follow-up (section 5), not built.

**NITs.**
- The orphaned javadocs: `MinimalCorpusTest.kindOf` moved above `pinChannels`' javadoc; `ProductStatements`' "THE ONE
  REFUSAL" javadoc back on `handleRefused`. And `PlanningOptions.withStyle`'s, orphaned by two blank lines.
- `BodyDriver.answer`'s javadoc no longer lists a handle as answered.
- `PlanAllocations.java:96-99`'s comment says a class fetch with no mapping resolves through the `from()`'s runtime's
  mappings, as the run does, and is refused by name only where none or several bind it.
- `WholeResultTest.aRelationQuerysResultNeedsNoMapping` compares the activity with the statement lite sends for the
  query (recorded on the connection): equal.
- E's refusal: **no embedded database reaches it**, measured with a probe test (not kept). DuckDB writes PIVOT natively
  (no region); on H2 the activity's render refuses the pivot first (`DialectCapability`, "pivot reached a dialect
  without a PIVOT strategy"), so the whole Result is refused as "SQL is not written". The probe test was not kept: a
  core test naming H2 is refused by `SystemDialectLeakRatchetTest`. The DuckDB probe found a wrong answer, its whole
  Result `"values":[{}]`, fixed in section 7 (SHOULD-FIX 4).
- B's shared path: `ServiceTestUnjudgedAssertionTest` runs the session failure under both policies.
- The record: answers 3 and 4 (sections G and B), B's "shared seed" wording, the `opening` boolean as a second catch
  region (section B), piece 2b's "by one" now "by two", the `-Dlegend.test.judge` note (section 1).
- `FrameBoundaryTest`'s javadoc no longer credits legend-engine with the `true` answer (item H).
- `PAGE_VERDICTS["page-keys-unmappable"]` deleted (a kind with no entry is held at 0).
- D's `connectionByElement`: refused by name (`ProductStatements.notAHandle` asks `handle()`).
  `TestDoorTest.aJudgesSideThatIsAHandleIsRefusedByName` covers both judges and both kinds of handle.
  Its `BodyDriver` effect arm, which answered a null, now throws: a lite bug if reached.
  The arm is kept because `NativeRegistryGovernanceTest` holds every EFFECT row to a registered arm.
  Deleting the arm, as first done, turned `//test-runner:runner_tests_root` red in the final round.
  No pin moves: `CONTRACT_MEMBERS` stays 1,396 and `BodyDriver.java` stays 489.
  (The first fix moved both down, to 1,395 and 487; both are restored.)
  The answer that moves: a judge's side over `connectionByElement`, a null (`assertEquals($c, $c)` passed) -> refused,
  "a meta::core::runtime::Connection (an orchestration handle) answered by a query: it has no value a plan can answer".
- The final round's goldens:
  - `native-claims.tsv`: `toOne(values, message)`'s claimants no longer list `EngineEditionRows`. The claimant went
    with item G's deleted code `FunctionId.of(Pure.TO_ONE__T_MANY__STRING_1)` (the scan matches `Pure.` and a constant,
    `ClaimsGenerator`), so the golden was stale at bce3e2c2, as the edge golden was.
  - The edge corpus goldens (both lanes): `testPaginatedByVendor` PASS -> FAIL, "oracle declined: a page of a sorted
    input whose sort keys are not columns of its output". This is item C's own move, already in the rosters.
    The build left the edge golden unregenerated (`//spec:update_edge_corpus_{duckdb,h2}_1_test` red at bce3e2c2).
  - `own_corpus.matched` 3,457 -> 3,458: one element more, `TestDoorTest`'s `###Pure function x::rt()` (the handle
    refusal's test); a floor rising under the user's standing word on parser bumps, its dated note in `ratchets.tsv`
    and `PeRatchets`.


## 7. The narrow audit's fixes, and every round (2026-12-07)

The narrow audit of bce3e2c2..db52f073 (`docs/records/audits/BACKFILL-FIXES-narrow-audit-db52f073.md` on
`claude/c07-wip-z7trsb`) found no blocker, four SHOULD-FIXes and a list of NITs. Its verdict: land after fixes.

**SHOULD-FIX 3, the door's judge: one definition.** Section 6 says how. `PlanningOptions.planned` is the one
definition. `HarnessDoor` holds no judge of its own. `FLAG_DOOR_ROWS` stays 47, and no pin moves.

**SHOULD-FIX 4: a refusal that had turned into lost data.**
- What changed: a whole Result over a relation whose columns are not known at plan time (a pivot whose columns nothing
  names, its type's `dynamicColumns`) is now refused by name in `JsonEmission.resultValue`.
  - The refusal: "the whole Result of a relation whose columns are not known when the query is planned (a pivot whose
    columns nothing names): its values' keys exist only once the database is asked".
  - `WholeResultTest.aWholeResultOfColumnsNotKnownWhenPlannedIsRefused` covers both a placeholder mapping and a named
    one, refused when the plan is made.
- **Moved answers:**
  - Under a placeholder `^Mapping()`, on DuckDB: refused by name ("SQL is not written") on main, `"values":[{}]` after
    item F, and refused by name now.
  - Under a named mapping: main's answer was `"values":[{}]` on DuckDB; it is refused by name now.
  - No test reaches either answer beyond the new one: no test source pairs `router::execute` with a `pivot`.

**SHOULD-FIX 2: the parser floor.** `own_corpus.matched` 3,457 -> 3,458, dated in `ratchets.tsv` and `PeRatchets`.
The cause is one element, `TestDoorTest`'s `###Pure function x::rt()`.

**Guard moves (this section).**
- Deleted: `SystemArchitectureTest`'s planner-entry row `PlanningOptions$JudgeMode#BOTH <- compat.HarnessDoor`, a shrink.
- `OpenClassMembersTest.theFacadesAreListedByMember`'s sanity floor `reads > 10` lowered to `reads > 8`. It measured 9
  after `HarnessDoor`'s BOTH read was deleted, and it follows that deletion, as 15 -> 10 did on 2026-12-04. The rows
  themselves stay exact through the `assertEquals` that follows. The orchestrator's word (2026-12-07), and the user
  is told.
- Nothing else moved the loose way.

**SHOULD-FIX 1: the rounds.** Every round is recorded below.

**NITs.**
- In section 6:
  - "Reverted in the next" is corrected.
  - The `judgedAs` reason is cut to the planner-entry row.
  - The native-claims reason is corrected: item G's deleted code, not a comment.
- `docs/GATES.md` now says lite's page is "probably right; not shown wrong".
- "No pin moved up" now names the parser floor.
- `ServiceTestRunner`'s comment says "a shared session that fails to open".
- `FrameBoundaryTest`'s display name and method name no longer credit legend-engine's router.
- The refusal's message no longer gives the compatibility reason at a door that is not a compatibility door.
- Call order no longer decides the outcome (section 6).

### The rounds

1. **2d6ce865, the final round of section 6.**
   - Command: `bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_timeout=3600 //gates:lanes`.
   - Result: 685 tests, 657 pass, 1 skipped, 27 fail.
   - The 21 Postgres-backed targets fail as root ("initdb refuses root"):
     - `//compatibility/test-runner:data_delivery_matrix_postgres_test`;
     - `//core:{cypher_parity,iq_parity,pure_meaning,relation_to_one,sql_island,sql_parity,store_writes,ts_documents,
       ts_island,window_read_through_a_list}_postgres_test`;
     - `//core:is_numeric_probe_test`, `//core:postgres_arm_test`;
     - `//datacube:verify_app_test`;
     - `//pct:pct_postgres_{essential,grammar,relation,standard,unclassified}`;
     - `//warehouse:postgres_live`, `//warehouse:postgres_live_native`.
   - The other 6:
     - `//test-runner:runner_tests_root`: `NativeRegistryGovernanceTest`, "EFFECT rows and registered arms drifted",
       with `meta::core::runtime::connectionByElement` missing from the arms (the arm's deletion).
     - `//core:update_generated_4_test`: `native-claims.tsv`, the `toOne(values, message)` row's claimants
       (`EngineEditionRows` out).
     - `//spec:update_edge_corpus_duckdb_1_test` and `//spec:update_edge_corpus_h2_1_test`: `testPaginatedByVendor`,
       golden PASS, generated FAIL "oracle declined: a page of a sorted input whose sort keys are not columns of its
       output".
     - `//parser-equivalence:update_ratchets_test`: `own_corpus.matched`, golden 3457, generated 3458.
     - `//parser-equivalence:parser_parity`: red in the same run as the ratchet's drift. Its log showed no failure of
       its own beyond the parse report, and it passed on the rerun below.
2. **db52f073, the reruns (the fixes and the regenerated goldens).**
   - All 9 PASS:
     - `//core:update_generated_4_test`, `//parser-equivalence:update_ratchets_test`, `//parser-equivalence:parser_parity`;
     - `//spec:update_edge_corpus_duckdb_1_test`, `//spec:update_edge_corpus_h2_1_test`;
     - `//test-runner:runner_tests_root`, `//test-runner:runner_tests_testplan`;
     - `//compatibility/test-runner:guardrails`, `//test-runner:guardrails`.
   - The 21 Postgres-backed targets above, run through `tools/postgres/as_unprivileged.sh ubuntu` (copied outside the
     workspace, `--strategy=TestRunner=standalone`): 21 of 21 PASS.
3. **10e4aeab, the final round of section 7.** A container restart stopped the first attempt; it was rerun whole.
   - Command: `bazel test --jobs=3 --local_test_jobs=2 --keep_going --test_timeout=3600 //gates:lanes`.
   - Result: 685 tests, 663 pass, 1 skipped, 21 fail.
   - The 21 failures are the same Postgres-backed targets as in round 1, and fail only because the container runs as
     root. No other target was red.
   - The 21, rerun through `tools/postgres/as_unprivileged.sh ubuntu`: 21 of 21 PASS. Two of them,
     `//warehouse:postgres_live` and `//warehouse:postgres_live_native`, were cached from round 2's unprivileged run
     with the same inputs.
4. **The records after it.** 8b4aff1d and 9cf6a669 add register rows S487 and S488 and point `FrameBoundaryTest`'s
   javadoc at S488. No main code changes.
   - `//compatibility/test-runner:tests`, rerun with the javadoc: PASS. The result was cached, since the test's inputs
     were unchanged.

**The numbers at the end.**
- Main code against bce3e2c2: +92 / -43 in 9 files. Of that, +55 / -30 since db52f073 (`HarnessDoor`,
  `PlanningOptions`, `JsonEmission`, `ServiceTestRunner`).
- Pins: none moved up. One floor rose (`own_corpus.matched` 3,457 -> 3,458, dated).
- One sanity floor was lowered on the orchestrator's word (`OpenClassMembersTest` reads > 10 -> > 8).
- One planner-entry row was deleted (`JudgeMode#BOTH <- compat.HarnessDoor`).
- The one-seam scoreboard equals main: `FLAG_DOOR_ROWS` 47, flags 4, hook types 22; ruled 166, raw 320, method 317,
  counted 23. Its pins hold unchanged in `//compatibility/test-runner:guardrails`.

## 8. The second narrow audit's fixes (2026-12-07)

The narrow audit of db52f073..5109ebda (`docs/records/audits/BACKFILL-FIXES-narrow2-5109ebda.md` on
`claude/c07-wip-z7trsb`) found no blocker, one SHOULD-FIX and nine NITs. Its verdict: land after fixes.

**S1, a pivot's generated columns lost in legend-pure's two TDS documents, and in a join.**
- The refusal moved into `JsonEmission.columns`, the one helper all three JSON documents call: the whole Result,
  `toJSON` and `tdsToJSONKeyValueObjectString`. It refuses a relation whose type carries generated columns nothing
  names. The message: "<the document> of a relation whose columns are not known when the query is planned (a pivot
  whose columns nothing names, or a grid whose columns only the database names): its keys exist only once the database
  is asked". It names both cases its condition matches (N6).
  - It stays in lowering, not in `ProductStatements.wholeResult` beside its two siblings: the one shared helper is the
    one place all three documents meet, as `ProductRelationText.columns` is for the texts (N6's reason).
  - Test: `WholeResultTest.theTdsJsonDocumentsOfColumnsNotKnownWhenPlannedAreRefused`.
- A join with a pivot on its RIGHT: probed on DuckDB, it lowered and lost the generated columns,
  `[{"ID":1,"K":1},{"ID":2,"K":2}]`. With the pivot on the left they stay: `[{"K":1,"Acme__|__n":1,"Beta__|__n":null,
  "ID":1},...]`. The type-checker's join (`JoinChecker.namedRight`, at each of its three `TypedJoin`s: the user's join, the
  legacy TDS join and the join with a prefix) now refuses a right operand with a pivot's generated columns, by name
  (first written in `InferenceKernel`'s schema union for a right operand alone; the test stayed red at 212862ce
  because it typed the query without planning it, and typing is lazy -- a join and an asOfJoin DO resolve their
  `T+V` there; corrected by the narrow audit of b0c5ff66, which also found the forms that check missed: section 9): "a relation joined with a pivot whose columns nothing names: the pivot's
  generated columns are known only once the database is asked -- put the pivot on the left, or name its columns with a
  cast". A late-bound grid's wildcard is not refused: its columns are stamped before lowering.
  Test: `WholeResultTest.aJoinWithAPivotOnItsRightIsRefused`, which also pins the left-side answer.

**NITs.**
- N1: `HookRulingTest` now ties `door.judge(null)` to the options the door makes for a run, `door.options(harness,
  recorder, stores)`. `ExecuteOptions.recording`'s HOST is kept and says why: the test runner makes those options
  below the door, and compatibility's own tests take them undressed, so the door's definition cannot be reached there.
  It is the one other statement of the judge, held equal by the test.
- N2: the floor comment names the three deleted reads: one BOTH and two HOST.
- N3: section 6 now says "from options with no judge asked before", and names the refusal that remains.
- N4: `ExecuteOptions`' constructor javadoc and `PlanningOptions`' `@param judges` say the rule as it is now.
- N5: the derivation moved out of the record's accessor into `PlanningOptions.judge()`. The component `judgeMode` is
  plain data again: the judge asked for, or none. Callers moved: `TestPlanner`, `AssertVerdicts`, `ExecuteOptions`,
  PCT's `ChannelB`. `SystemArchitectureTest`'s planner-entry row `PlanningOptions#judgeMode()` became `#judge()`, a
  rename.
- N6: the message and its place, above.
- N7: S486 lists the new refusal.
- N8: S488 says its upstream answer was READ, NOT RUN: neither the engine runner nor legend-pure was asked. "At EVERY
  door" is narrowed to where it is shown, legend-engine's door and the product's road; legend-pure's door is not
  tested.
- N9:
  - S487 says READ for legend-pure's answer too.
  - S485 to S488 are entries 41 to 44 of `docs/DIFFERENCES_FROM_LEGEND_ENGINE.md`.
  - The piece-2(b) record names the renamed test.

**Moved answers.**
- `|<pivot>->meta::json::toJSON()` on DuckDB: `{"columns":[],"rows":[{"values":[]},...]}`, read by the audit, not run ->
  refused, "toJSON of a relation whose columns are not known when the query is planned ...".
- `|<pivot>->meta::json::tdsToJSONKeyValueObjectString()` on DuckDB: `[{},{}]`, read by the audit, not run -> refused,
  "tdsToJSONKeyValueObjectString of a relation whose columns are not known when the query is planned ...".
- A join with a pivot on its right, on DuckDB: `[{"ID":1,"K":1},{"ID":2,"K":2}]`, measured -> refused when typed, "a
  relation joined with a pivot whose columns nothing names: ...".
- A whole Result over such a pivot: the message text is unchanged in substance. Its parenthetical now names both cases
  ("a pivot whose columns nothing names, or a grid whose columns only the database names"), where it named the pivot
  alone, and it ends "its keys exist only once the database is asked" (it said "its values' keys").
- A static pivot over two or more pivot columns carries templates too (the audit's VERIFIED FINE, question 2), so its
  whole Result and JSON documents are refused as well; they answered its group keys alone.


**The round (36ed8b2e, every code change of section 8).**
- PASS:
  - `//core:core_tests_planner`, `//core:core_edge_tests`;
  - `//core:guardrails`, `//core:guardrails_edge`;
  - `//test-runner:runner_tests_testplan`, `//test-runner:runner_tests_root`, `//test-runner:guardrails`;
  - `//compatibility/test-runner:tests`, `//compatibility/test-runner:guardrails`;
  - `//spec:corpus_duckdb`, `//spec:corpus_h2` (the verdicts and the 8 roster diffs: no corpus answer moved);
  - `//pct:pct_duckdb_relation`;
  - and `//pct:pct_tests_lib` built (PCT's `ChannelB` moved to `judge()`).
- One red on the way, 212862ce: `WholeResultTest.aJoinWithAPivotOnItsRightIsRefused`, "Expected
  com.legend.error.NotImplementedException to be thrown, but nothing was thrown". The refusal sat in the schema union,
  which a join does not reach, and the test typed the query without planning it. Both fixed in 36ed8b2e.
- `FLAG_DOOR_ROWS` stays 47, and no pin moved: the guardrails pass with their pins unchanged.

## 9. The third narrow audit's fixes (2026-12-07)

The narrow audit of 5109ebda..b0c5ff66 (`docs/records/audits/BACKFILL-FIXES-narrow3-b0c5ff66.md` on
`claude/c07-wip-z7trsb`) found no blocker, four SHOULD-FIXes and seven NITs. Its verdict: land after fixes.

**SHOULD-FIX 1: the join forms the refusal missed.**
- One check now covers every join form: `JoinChecker.unnamedKept`, called where each typed join is made.
  - In `JoinChecker`: the user's join, the legacy shared-key TDS join and the prefix join.
  - In `AsOfJoinChecker`: the asOfJoin and the prefixed asOfJoin.
- The check: an operand carrying columns nothing names (a pivot's generated columns, or a grid's) whose columns the
  join's own type does not carry is refused by name. It replaces `namedRight`, which looked at the user join's right
  operand alone.
- The message no longer says "put the pivot on the left", which is wrong for the prefix and legacy forms:
  "a join over a relation whose columns nothing names (a pivot's generated columns, or a grid's columns only the
  database names): the join's result would not carry them -- name its columns with a cast before the join". It names
  both cases its condition matches.
- Test: `WholeResultTest.everyJoinFormThatDropsAPivotsColumnsIsRefused` covers the prefix join and the legacy TDS join
  with the pivot on the left, the asOfJoin with it on the right, and the prefixed asOfJoin with it on the left.
  - Each is red without the fix: run with the check disabled, all four planned unrefused (2026-12-07).
  - `aJoinWithAPivotOnItsRightIsRefused` keeps the user's join on the right, and the left-side answer.

**SHOULD-FIX 2: the grid's exemption rested on a false reason.**
- Grids are no longer stamped before lowering: that stamping was deleted on 2026-10-30.
- The exemption is gone. A grid's late-bound wildcard is a dynamic column like a pivot's templates, so the one check
  refuses a join whose result would not carry a grid's columns: a grid on the right of a join, on either side of a
  prefix join, and so on. A grid on the left of the user's join still answers.
- No test pins a grid: a grid is the test road's alone, and core's tests cannot write one. The corpus rounds measure
  whether any corpus test joins one.

**SHOULD-FIX 3: S488 and DIFFERENCES entry 44 now say the same true thing.**
- I read legend-engine's test runners in the pinned sources:
  - `PureTestHelperFramework.java:431-441` builds each test as a `PureTestCase`;
  - its `runTest` (`:341-357`) invokes the test function's compiled Java directly, at `:354`, with no router or plan
    generation;
  - legend-pure's `PureTestBuilderCompiled.executeFn` (`:126-150`) does the same.
- Both documents cite these lines and say "read, not run".

**SHOULD-FIX 4: the round.** `//gates:local` and every shard of `//core:core_tests`, on the final commit (below).

**NITs.**
- The stale "the one definition" comments now name `judge()`: `PlanningOptions.withJudges`, `HarnessDoor.judge`,
  `SystemArchitectureTest`.
- The renamed guard row has its dated note.
- Section 8 now says a join does reach the schema union, and that the red run at 212862ce never planned the query.
- The join message names both cases.
- DIFFERENCES' "Gaps lite has today" lists the JSON documents' refusal, the join refusal and the `==` probe's finding.
- The tdsValue item is narrowed: by reading, the splice strips the cast, so the refusal applies there. Not tested.
- `recording`'s comment names `EngineProjectAudience` and `HarnessDoor` as the doors that state the allowed set
  `{HOST}`, and itself as the one judge stated beside them.

**The probe (measured, not fixed).** `RootComparison`'s table `==` over two pivots whose generated columns differ, on
DuckDB:
- `|<pivot n = plus(ID)>->sort(~K) == <pivot n = plus(ID * 10)>->sort(~K)` answers `[{"value":true}]`, where the
  generated columns hold 1 and 2 against 10 and 20.
- A pivot compared with itself answers `true` as well.
- So the comparison reads the group columns alone. A wrong answer, recorded in section 5 and in DIFFERENCES' gaps.

**Moved answers.**
- A prefix join with a pivot on its left (`pivot->join(T->select(~[ID]), INNER, {a,b|$a.K==$b.ID}, 'p_')`): plain rows
  without the generated columns (`[{"K":1,"p_ID":1},...]`, the audit's reading, not run) -> refused when planned.
- A legacy TDS join with a pivot on its left: likewise, by reading -> refused.
- An asOfJoin with a pivot on its right: likewise, by reading -> refused.
- A prefixed asOfJoin with a pivot on its left: likewise, by reading -> refused.
- A user join with a pivot on its right: still refused; the message changed:
  - before: "a relation joined with a pivot whose columns nothing names: the pivot's generated columns are known only
    once the database is asked -- put the pivot on the left, or name its columns with a cast";
  - after: "a join over a relation whose columns nothing names (a pivot's generated columns, or a grid's columns only
    the database names): the join's result would not carry them -- name its columns with a cast before the join".
- A join whose result would not carry a grid's columns: lost columns or a run-time column-count failure, by the audit's
  reading -> refused when typed. The corpus round says whether any test reaches it.

**The round (f1a4c5df, the tree as committed).**
- Command: `bazel test --lockfile_mode=error --jobs=3 --local_test_jobs=2 --keep_going //gates:local //core:core_tests`,
  plus `//compatibility/test-runner:tests`, `//compatibility/test-runner:guardrails`, `//spec:corpus_duckdb` and
  `//spec:corpus_h2`.
- Result: 575 tests, 560 pass, 1 skipped, 14 fail. Every shard of `//core:core_tests` passed.
- The 14 failures are the Postgres-backed targets and `//datacube:verify_app_test`, which fail as root. Rerun through
  `tools/postgres/as_unprivileged.sh ubuntu`: 14 of 14 PASS.
- No corpus answer moved: the roster diffs and both verdicts passed. So no corpus test joins a grid on a losing side.
