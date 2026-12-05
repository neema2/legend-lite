# Private seeds (rule 3): the independent audit of the build

2026-12-05. Auditor: an independent subagent at high effort, given the diff and the rules, not the author's conclusion.
It read the code only; nothing was built or run.
Subject: `7cfbcb50..e037d5e7` on `claude/build-private-seeds-f4703r`. Base `7cfbcb50` is the honest-verdicts build
merged with the product fixes. The spec is RULINGS.md items 2, 9 and 11 (`docs/records/honest-verdicts-2026-12-05/`).

**Verdict: land after fixes.** No blocking design defect. The rule, the door's admit, the guard and the roster moves
match rulings 2, 9 and 11. Two MUST-FIX items: one fact is named and documented as more than it is, and a new
test-runner rule has no test of its own.

Each claim is marked **read** (seen in the code at e037d5e7) or **inferred**.

## MUST-FIX

**M1. `firstStepWrites` is "the first statement reaches any database effect", not "writes before it reads".** (read)
- `ProgramFacts.java` (test-runner, testplan) sets `firstStepWrites |= i == 0 && effect`.
- `effect` is `StatementEffects.containsEffect || containsTdgGenerator`. `containsEffect` is any
  `NativeFn.Effect.isDbEffect` call (`NativeFn.java:1046-1051`: executeInDb, create/drop temp table, loadCsv,
  dropAndCreate*), found transitively through user-function bodies (`StatementEffects.java:40-118`).
- So a body whose first statement is `executeInDb('select ...')`, or `assertEquals(x, f())` where `f` creates a temp
  table, counts as "writing first". Ruling 9 says "writes", and so do the javadocs in `BodyFacts.java:11-13`,
  `PureTestRunner.java` ("writes before it reads") and `ProgramFacts`.
- The over-reach is harmless in the corpus today (upstream first-writers = 0), but this test-runner rule applies to any
  user's test.
- **Fix:** rename it (`firstStepEffect`), or make the javadocs and the record honest. Raw SQL cannot be classified as a
  write without reading its text, which is forbidden, so the code cannot be narrowed.

**M2. The new test-runner rule has no test of its own.** (read)
- `shared = !seedsInlineCsv && !firstStepWrites` (`PureTestRunner.java`, `run`) is a product rule of the test runner and
  applies to users' own tests.
- Every `BodyFacts` fixture the diff touched passes `firstStepWrites=false`: `TestDoorTest` (106, 113, 120),
  `TestRunTest:124`, `TestPlanJsonRoundTripTest:96/142`, `HookRulingTest:390`, `HostJudgeAloneTest:72`.
- Nothing asserts that a body starting with `executeInDb` states `true`, round-trips it through JSON, or runs on a
  private session. `PureTestRunnerTest` exists and is untouched. The rule is proven only through the compatibility
  corpus.
- **Fix:** a `TestDoorTest` case (the fact is `true`, and the plan's JSON reads it back) and a `PureTestRunnerTest` case
  (the rows a first-writing body writes are not seen by the package's next test).

## SHOULD-FIX

1. **A dead overload that defaults.** The 4-argument `HarnessDoor.audience(...)` (`HarnessDoor.java:293-297`) has no
   caller left; `MinimalCorpus.java:611` calls the 5-argument form. Delete it rather than keep a `SeedRows.NONE`
   default.
2. **A dead constructor extended with a default.** `ProgramFacts`' 4-argument constructor now sets `firstStepWrites` to
   `false`. It had no callers at the base and has none now. Delete it (invariant 4).
3. **The new data mechanism has no row in the data census.** Harness rows now enter a database as body `executeInDb`
   statements written by the door. `DataMechanismCensusTest` ("a mechanism with no row fails") has no row for it, and
   passes only because it detects mechanisms by known symbols. Add a Staying or Bounded row that cites ruling 9 and the
   `MinimalCorpusTest` guard.
4. **The rows' provenance is not in the tree.**
   - The TSV header points to "Item 7 and the 38 of docs/records/honest-verdicts-2026-12-05/". In this tree that folder
     holds only `BUILD.md`.
   - The per-test witness column (which rows the golden predicate keeps or drops) is in `filter38.tsv` and
     `seedtables.tsv` on `claude/spike-private-seeds-f4703r`, and in `round3/item7.*` on
     `claude/honest-verdicts-spike-f4703r`.
   - Land the witness column beside the TSV, or cite branch@commit.
5. **A stale record.** `docs/records/honest-verdicts-2026-12-05/BUILD.md:150-151` still says the seeds are "PARKED ...
   Nothing of it is committed: not `SeedRows`". Annotate it.
6. **S387 does not cite the user's ruling.** The new evidence text in row S387 cites "the orchestrator's correction of
   ruling 10, RULINGS 95eb614d", not item 11, the user's "Okay keep Monday", the ruling that made the test an accepted
   divergence. Add it.
7. **Inaccurate docs.**
   - The TSV header says "written as both H2 and DuckDB read it". The text is H2's. On DuckDB it is rewritten by the
     harness's existing regex boundary: `EffectPlanner.java:99-106` uses `ExecutionContext.rawLanguage` (the connection
     declares H2), then `env.writtenIn().raw(...)`, which reaches `RawSqlBoundary`.
   - `SeedRows.java:17` and `:91` say the connection argument "types the call and is never evaluated". It is also read
     statically to declare the text's language (decision D2), and that read triggers the DuckDB translation. Say so.
   - `TypedQuery.withBody`'s javadoc says "the places kept"; prepending rows does not keep them. No positional coupling
     between the typed body and `resolved()` was found (read: `BodyDriver.java:44` and `PlanAllocations` look lets up
     by name, `LetPlanner.unreadAsStatements` by name and occurrence). Amend the javadoc.
8. **Body or setup is decided by a proxy** (`SeedRows.java:79`, `TestExecution.facts(typed).verdicts()`). It works
   because no corpus setup reaches a verdict, and that is not pinned. A setup that did would get the rows ahead of its
   own DDL and fail loudly as "setup failed", so the risk is low. A one-line comment would do.

## Answers

**1. Where the seed rows come from: hand-written, not upstream data.** (read)
- The TSV is byte-identical to the spike's `seeds.tsv`. The spike says the rows were "read from [the golden's]
  predicates": rows it keeps and rows it drops (`SPIKE.md`, `filter38.tsv`'s `witnesses` and `evidence` columns).
- Upstream's own setups do not hold this data. aggregationAware's `setUp` (`store.pure:163-202`) inserts one Calendar
  row; the TSV holds 32 rows per test for 10 tests.
- Nine tests sampled against the upstream bodies (read):

  | Test | Rows | What they discriminate |
  |---|---|---|
  | testViewSimpleExists | 'Johnson' and 'johnson' | a case-exact filter |
  | testUnionWithPrePostOperation | 'hello' and 'Hello' | a case-exact filter |
  | testForcedIsolationFilterOnTop | 'lala' and 'Lala' | a case-exact filter |
  | testValidateQueryWithMilestoning | ids -900 and 900, an empty type, snapshot 2010-10-11 | the `not id > 0` constraint and the date filter |
  | testSortByLambda_QueryWithParameters_Plan | firstName 'A' / 'Bea' | the referee's bound 'A'; distinct ranks, no tie |
  | testFirstDayOfWeek | Sunday 17, Monday 18, Thursday 21, Monday 25 | which day starts the week |
  | testDayOfWeek | 2022-02-21, 2022-03-01, 2022-03-26 | an exclusive lower bound |
  | testPushFiltersDown...SimpleTDSFilterEqual | trade 100 and 101 | `= 100` keeps one, drops one |
  | aggregationAware (10 tests) | product 2238011724 | the literal in `objectGroupBy.pure:96` |

- No sign of rows tuned to hide a wrong answer (inferred). The rows separate keep from drop. One exposed a divergence
  (testFirstDayOfWeek), and the spike reports two product defects found by the earlier seeds and since fixed.
- Both sides see the rows (read; inferred from the 57 passes). On a private session the recorder starts empty
  (`MinimalCorpus.java:612-616`: `shared ? seedLedger : List.of()`). `EffectPlanner.java:106` records each statement as
  authored (H2) and executes the translated text, so legend-engine's H2 replay and lite's session see the same rows.

**2. `firstStepWrites` is a fact about the program, not a flag.** (read)
- The test planner computes it from the typed tree (`TestPlanner.java:233`, `ProgramFacts.of`). It is read in one place,
  `PureTestRunner` (the `firstWriters` census and `shared`), and carried in `TestPlanJson`. Nothing branches on a door,
  an edition or a harness.
- The rule applies to every test the test runner runs, users' own included: a product rule of the test runner, as
  ruling 9 words it. The harness reaches it only by making its data the program's first statements, and
  `MinimalCorpusTest` bounds that to the seeded tests.

**3. The door's admit: still one hook, one call site.** (read)
- `HarnessAudience.admitted` (`HarnessDoor.java:329`) is the only call of `admittedBody` with seeds. `SeedRows` is a
  record, not a hook: `seeds` is data riding the existing hook.
- `TestExecution.facts` from compatibility is a new call, not a new reach or a hook call site: the dependency
  `//test-runner:test_execution` was already there (`compatibility/test-harness/BUILD.bazel`). The door asks the test
  planner's facts before planning, so seeded programs are typed twice; minor.
- Rows after admission is sound. `TypedQuery.inEdition`/`retyped` (`TypedQuery.java:60-81`) refuses a query whose body
  was rewritten, and the ENGINE door re-types in its edition, so rows written first would be refused. The rows are typed
  by the edition's own `specs()`. It hides no admission defect.

**4. The rows as typed statements.** (read)
- The door and the test runner parse no SQL and no Pure text (`SeedRows.java:92-101` builds protocol nodes by fully
  qualified name).
- The connection is never run, but D2 reads it statically (`EffectPlanner.java:99`).
- The text is H2's. It runs unchanged on H2; on DuckDB the existing `RawSqlBoundary` rewrites it through the harness's
  DuckDB `raw` (`HarnessText.java`), the machinery upstream's own `executeInDb` text already uses. The referee replays
  the authored H2 text.

**5. Guards.** (read)

| File | Change |
|---|---|
| `SystemJavaEvalLedgerTest` | +`SeedRows.java` in compatibility's closed funnel register, dated, citing ruling 9 |
| `MinimalCorpusTest:338-357` | a new assertion |
| unwitnessed rosters | −58 each |
| accepted rosters | +1 each, labelled `(S387)`, whole message |
| unordered registers | +9 each |
| `SEMANTICS_REGISTER` S387 | the evidence cell |
| 5 test fixtures | the new `BodyFacts` component |

- No numeric pin moved. The +9 and +1 are growth in exact rosters and registers, not ceilings.
- Not in the diff: OneSeam, CoreContract, the fixture and data censuses. The record's "unchanged" is inferred only; the
  base's 6 failures cannot be checked without Bazel.
- The new core reaches (`AppliedFunction`, `AppliedProperty`, protocol `CString`, `typeExpression`, `withBody`) already
  have callers in compatibility at the base (`UpstreamPrints.java:426/447/853`, `SqlTextAtTheDoor.java:181`), so
  "CoreContract 1368 unchanged" is plausible.
- The `MinimalCorpusTest` assertion bites and reads the real run. `firstWriters` comes from `PureTestRunner.writesFirst`,
  filled from the admitted body's facts during the run. An upstream body starting with an effect lands in
  `upstreamFirstWriters` and fails it. A seeded test whose rows were not first, were not written, or failed to type is in
  `ranTests` but not `firstWriters`, so `seededNotFirst` fails. `seededTests()` is the harness's data table. Limits: no
  planted bite test; it cannot see whether a seeded test's own upstream body also starts with a write.

**6. Moved answers.** (read) Both lanes, the same counts: 58 leave unwitnessed (exactly the TSV's 58, set diff empty on
DuckDB and H2); 1 becomes accepted (testFirstDayOfWeek, identical line on both lanes); the other 57 become passes (fail
and skipped rosters unchanged and pinned exactly); 0 other moves. DuckDB 2207+57=2264, fail stays 276. The +9 unordered
entries are honest: `unordered-chain` is tagged by a compile-time fact of the chain (`RefereeVerify.java:153, 757, 924`:
`!facts.ordered()`); four upstream bodies read (testViewSimpleExists, testReplaceTablePostProcessorWithExists,
twoRoutedExpressions, testForcedIsolationFilterOnTop) assert SQL or plan text with no sort. They appear now because the
sides have rows to compare (inferred).

**7. The 17 still unwitnessed: the classification is honest against ruling 2.**
- testRewriteWithTDSJoin (read): its golden compares `case ... then 'true' else 'false' end = 'N'`, never true.
- testLimitFilterInSequence (read): `limit(1)` runs over the setup-filled personTable before the filter, so inserts alone
  cannot fix which row is taken. A delete would, but changes the package's fixture.
- simpleExpressionWithVariable (read): a trivial equality under a plan-text assert; "nothing new" is fair.
- Date-relative (7): consistent with the spike's finding that neither database can fix its clock. testNow is counted
  here, though it is also never-rows (true only at midnight). No quoted user ruling against clock-relative seeds was
  found (inferred).
- NestedDynaFunction: not verified.

**8. Other.** No spike leftovers (`SeedScratch`, `scratch.seeds`, `scratch.private`) (read). No `core/` file changed
(read). The TSV's CRLF risk is covered by `.gitattributes` `eol=lf` (read). `TestPlanJson.factsOf` reads
`firstStepWrites` strictly, with no default; there are no persisted plan JSONs (read).
