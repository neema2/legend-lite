# Spike: each assert's condition as the product's own statement (2026-12-07)

*Goal 1, invariants 1.2 and 1.4: tests test the product, through one road, with no test-only planning. A SPIKE,
measure only: nothing here is landed, and no pin was moved.*

Branch `claude/spike-g1-assert-as-product-f4703r`. It starts from the one-road spike's head (`ee0a75e9`) with `origin/main`
(`808d54e6`) merged in (`a58343a2`, a clean merge). That merge is the **base** for every number below. Both trees were
run in this container with the same commands.

| Commit | What |
|---|---|
| `0bbb024f` | The database judge plans each assert's condition as the product's statement. The verdict rows are deleted. |
| `1bf857b5` | The condition is read last, after the values its record names. Also fixes the corpus test's frame-census line. |
| (this commit) | The compatibility tests compile against the new plan model, one dead method is deleted, and this report is added. |

## 0. The numbers first

| | base | spike |
|---|---|---|
| Main code: lines + / − | | **+462 / −5,544** (net −5,082), 27 files |
| Classes deleted whole | | `DatabaseJudge` 1,218, `VerdictSql` 1,001, `DatabaseAsserts` 707, `VerdictBatch` 687, `RootLoops` 359, `VerdictArm` 109, `DatabaseGate` 17 |
| One-seam scoreboard (iv), ruled seams, method level | 164 | **161** |
| Scoreboard raw / method level / counted under the proposal | 318 / 315 / 23 | **315 / 312 / 20** |
| Flags / hook types | 4 / 22 | 4 / 22 (unchanged) |
| `OneSeamLedgerTest` hooks / call sites | 22 / 93 | 22 / **92** (`TypedPrinted$Print` 5 → 4) |
| `CoreContractLedgerTest` count 9 / count 5's doors | 1,366 / 252 (pinned 1,395 / 255) | **1,241 / 213** |
| `OneEqualityLedgerTest`, the code that compares | 13,691 (pinned 13,857) | **10,783** (11,008 if `ProductAnswers` is added to its list) |
| `SystemJavaEvalLedgerTest` | | `HostJudgments` **624 → 663 (a pin that would RISE, +39)**. Every other row shrinks or goes. |
| `TestMachineryLedgerTest` (`//core:guardrails`) | passes | passes |
| PCT B lite: verdicts or messages moved | | **0 wrong answers. 113 tests refused by name** (TdsEquivalent 89, AssertError 22, InstanceOf 2) |
| Corpus DuckDB / H2: rosters, edge `judge-host.tsv` ledgers | | **byte-identical** (every diff test passes) |
| `core_tests` | | all 22 targets pass |
| PCT B judge statements (5 suites) | 2,636 | **6,016 (+128%)** |
| PCT B judge characters / plan JSON | 3,126,486 / 54,922,366 | **1,754,704 (−44%) / 31,874,964 (−42%)** |
| PCT B statements JDBC sent | 9,567 | **12,255 (+28%)** |
| Corpus statements per run, DuckDB / H2 | 15,881 / 15,148 | **15,881 / 15,148 (equal)** |

## 1. What was built

**The design.** The database judge now plans a body exactly as the host judge does. Planning goes through
`HostAsserts`, with the same lets, frames, written branches and written sides. Each assert's judgment is then changed
by one new class, `testplan/ProductAnswers` (225 lines), into two parts:

- **The condition the assert means**, from `compiler.spec.AssertConditions`. It is the check's last side, written into
  the body's program and planned by the product's own entry, `PlanMaker.answer`. The database computes it as one
  Boolean.
- **The values the failure's record names**, the sides before it. They are read back as the product answers them.

The new judgment is `HostJudgment.Answered(report)`, plan data. The runner reads the Boolean, decides pass or fail by
the report's polarity, and words a failure with the one catalog's builders (`AssertRecords.ofTypedRow`). No value is
compared in Java, and no statement is composed by the test planner.

| Assert (host judgment) | Condition planned as the product's statement | Values read back |
|---|---|---|
| `assert`, `assertFalse` (`Condition`) | the argument itself | none |
| `assertEquals`, `assertNotEquals` (`Equals`) | `sameSides` (the product's `==`); of two types, `sameOnlyWhereBothEmpty` | expected, actual |
| `assertSameElements` (`SameElements`) | `sameElements` (`hasSameElements`) | expected, actual |
| two grids (`GridPair`) | `==` in order, or `hasSameElements` | each grid's rows |
| `assertSize`, `assertNotSize` (`Size`) | `size(coll) == n` | n, and the product's `size(coll)` |
| `assertEmpty`, `assertNotEmpty` (`Empty`) | `isEmpty` | the side |
| `assertContains`, `assertNotContains` (`Contains`) | `contains` | the collection, the value |
| `assertEq`, `assertIsNot`, `assertNotEq` (`Eq`) | `==` | expected, actual (a `NOT_EQ` family was added to the record builder) |
| `assertEqWithinTolerance` (`Tolerance`) | `withinTolerance`, its named values bound to the arguments | expected, actual, delta |
| a caller's message (`Messaged`) | the inner's | the message stays a lazy side |
| a planned raise, a verdict decided at planning | unchanged: nothing is compared | |

**What it replaces, deleted, not kept beside it.** Removed:

- The verdict row and its builder: `VerdictSql` and `DatabaseJudge`.
- The database judge's planner, batch and gate: `DatabaseAsserts`, `VerdictBatch`, `VerdictArm`, `DatabaseGate`.
- The root loop: `RootLoops`, and `RootLoop`'s data except `Report` and `Family`.
- From the test plan: the verdict's `wrapper`, `raises` and `inner`, and the group's `roots`.
- In the runner: `TestRun.databaseVerdicts`, `raisingVerdict` and `TestRunner`'s `verdict` and `rejected`.
- In `AssertVerdicts`: the database arms (`planDatabase`, `databaseGate`, `adjudicate`, the quantified database forms; 671
  lines).
- In `BodyDriver`'s environment: the batch and the failure message (the frame CTEs under a batch).

Every method left unreferenced by those deletions was deleted as well. It took two rounds, measured against a scan of
the base.

**No new hook, flag or call site.** The scoreboard went down: three calls from outside a hook's place were removed.
`HostAsserts` carries the judge it was planned for, `TestPlan.Judge`, which already exists and is already in the plan.
`PlanMaker.answer` keeps its two call sites, both in `TestKinds`, the same as on the base.

## 2. What moved, lane by lane

### PCT channel B, lite (five suites, both judges)

**No verdict or message moved to a different answer.** Every one of the 113 moves is a refusal by name:

| Suite | Moves | Refused kind |
|---|---|---|
| Essential | 12 | AssertError (TdsEquivalent and InstanceOf in the rest) |
| Grammar | 1 | AssertError |
| Relation | 90 | TdsEquivalent (most), AssertError |
| Standard | 10 | AssertError, TdsEquivalent |
| Unclassified | 0 | (fails only on its judge-statement ratchet, 260 > 93) |

By kind: **TdsEquivalent 89, AssertError 22, InstanceOf 2.** A refused body is refused under BOTH, so its host verdict
is lost too.

The first round found one real divergence, and it is fixed in `1bf857b5`. It was the four `testAdjustBy*BigNumber`
tests. The condition statement was read first, and its error ("INT64 can't be cast") differed from the host's read of
the same side ("date field value out of range"). With the condition read after the values, the side raises its own
error first, as the host's read does. Those four tests are back to their ledger.

### Relational corpus, DuckDB and H2

Nothing moved. The rosters and the edge net's per-assert ledgers (`corpus_*_host_judge-host.tsv`) are equal to the
golden files, and every `update_rcorpus_*` and `update_edge_corpus_*` diff test passes. The corpus is judged by the host
alone. It shares only `BodyDriver`'s frames and the runner, and neither changed what it does.

### The test runner's own tests (`//test-runner:runner_tests`)

There are 279 cases on the base and 275 on the spike (4 deleted with the road they pinned). The base fails 3, the spike
fails 25.

**Fixed on the spike** (failing on the base):

- `TestRunTest#aConstantHostVerdictGetsItsSidesUnderTheDatabaseJudge`, adapted: the database row event is gone.
- `AssertBarTest#theLastFamiliesAreTypedOrRefusedByName`, the H2 list rows.

**Still failing as on the base:** `AssertBarTest#aSegmentsAssertsAreOneStatementUnderTheDatabaseJudge` (it pins the
fused road; it now reads 0 statements where it expects 1).

**New failures, by cause:**

- **Refusals by name.** 27 refusals across 22 methods:

  | Refused kind | Methods |
  |---|---|
  | AssertError | 5 |
  | AllRows (quantified vector) | 4 |
  | assertSize of a Result envelope's values | 3 (`FrameQuotedColumnTest`) |
  | InstanceOf | 3 |
  | TdsEquivalent | 3 |
  | Rows (quantified row assert) | 3 |
  | Unrolled (quantified unroll) | 2 |
  | a condition that is not written (a graph's size) | 2 |
  | Subset | 1 |
  | flat cells | 1 |

  The methods include `VerdictIdsTest` and `TestPlannerIsolationTest`, whose bodies hold an `assertError`.
- **Product defects the product's own statement exposes. The old verdict row hid them.**
  1. **SQLite, DateTime equality by precision.** `assertEquals(%2020-01-01T10:00:00.5, %2020-01-01T10:00:00.500)`: the
     product's `==` answers false, and `assertNotEquals(%…:00.000, %…:00)` answers true. The equality rule says a
     date-time compares by its instant. The judges now disagree (`AssertBarTest`, two methods).
  2. **DuckDB, a metamodel pair.** `assertEquals` of two `rootClassMappingByClass(...)` concatenations. The product's
     `==` statement fails with `Binder Error: struct_extract(VARCHAR, STRING_LITERAL)`
     (`MetamodelMappingStoreAssertsTest`, and `AssertBarTest`'s metamodel pair).
  3. **The type rule over `Any`.** `assertSameElements(['1']->cast(@Any), [1])`: the product's planner refuses the
     condition ("hasSameElements compares Integer with String", `ModelException`). The old row compared the run-time
     kinds.
- **Named gaps that closed** (the test asserts the old gap):
  - On H2, `assertEquals` of two lists of exact numbers is now answered correctly by the product, where the row was a
    named `LIST_FILTER` gap.
  - On SQLite, `max()` over a mixed date list now passes, where a named gap expected a failure.

  Both are AssertBarTest's expectations to update, not defects.
- **AssertBarTest's `the last families` table** lists rows where the DATABASE and HOST outcomes differ. It is not yet
  read row by row. The full text is in the lane's `test.xml`.

### `core_tests`

All 22 targets pass. Core's main code is untouched.

## 3. Speed

| Measure | base | spike | |
|---|---|---|---|
| PCT B judge statements: Essential / Grammar / Relation / Standard / Unclassified | 859 / 488 / 479 / 688 / 122 | 2,056 / 632 / 1,161 / 1,907 / 260 | 2,636 → 6,016 (+128%) |
| PCT B judge characters | 3,126,486 | 1,754,704 | −44% |
| PCT B judge plan JSON | 54,922,366 | 31,874,964 | −42% |
| PCT B statements JDBC sent (both judges, all statements) | 9,567 | 12,255 | +28% |
| PCT B wall, five suites one at a time, alone | 86.6 s | 78.1 s | −10% |
| Corpus statements JDBC sent, DuckDB / H2 | 15,881 / 15,148 | 15,881 / 15,148 | equal |
| Corpus pass's own time, DuckDB / H2 (other jobs beside it) | 309 s / 255 s | 288 s / 230 s | within noise |

Notes on these numbers:

- **The statement counts understate the spike.** The 113 refused bodies plan nothing, so they add no statements on the
  spike.
- **The PCT wall time is not like for like.** The refused bodies never run on the spike.
- **Why the statements rise.** An assert is now its values plus its condition: three statements for an `assertEquals`,
  where the row was one. The host judge reads the same value statements, so the two halves of a BOTH run each send
  them.
- **What a server database pays.** Each statement is a round trip.
- **Where the shortcut is.** A condition and its values could be one product statement once the product answers a
  tuple, or sent as one batch, a product feature.

## 4. The guards (`//compatibility/test-runner:guardrails`, 328 cases)

The base fails 7 of them. The spike fails 18. Those failures are of three kinds.

**(a) Shrinks, each asking to be pinned down.** The spike pins nothing:

- the scoreboard;
- `OneSeamLedgerTest`;
- `CoreContractLedgerTest`;
- `SystemJavaEvalLedgerTest`'s shrinks (`AssertVerdicts` 1,184 → 716, `BodyDriver` 489 → 421, `DatabaseVerdicts`
  23 → 13, `AssertRuns` 121 → 112, `JudgmentFacts` 123 → 116);
- `SystemHarnessDisciplineTest`, `SystemLiteralJoinCensusTest` and `SqlFnSortedTest`.

**(b) Rows naming deleted files or members:**

- `OneEqualityLedgerTest` and `SystemOneEqualityGuardTest` cannot read `VerdictSql` and `DatabaseJudge`, so the number
  above was counted the test's way, with raw lines over its own list;
- `GuardNamesExistTest`;
- `SystemParkedWorkLedgerTest`: PARK-2's anchor `new SqlWith(` no longer sits in `VerdictSql`;
- `SystemJavaEvalLedgerTest`'s register;
- `PlanTypesAreDataTest`: the root loop's text components went.

**(c) Changes that need a decision:**

- **`SystemJavaEvalLedgerTest`: `HostJudgments` grew 624 → 663 stripped lines** (`answeredOf`: read the Boolean, build
  the record row). **A pin that would rise.** It is offset many times over by the deletions, but it is a rise in that
  file. The row could move to its own class, but that would only be a new register row.
- **`SystemJavaEvalLedgerTest`'s register: a new class in a funnel package, `ProductAnswers`.** It is to be registered
  with its tenet argument.
- **`EdgeOnlyMembersTest`:** a product member now only the edge uses, or one that went. Not read further.

Pre-existing on the base, unchanged:

- `PlannerQuestionsLedgerTest`: `PlanMaker.answer` has 2 call sites against a pin of 1. The one-road spike's part 1
  added the second; it is on the base and unchanged here.

## 5. Refusals by name

Every refusal reads "the database judge plans no X assert as the product's own statement yet (name): refused by name"
(`ProductAnswers.REFUSED`). Each one refuses the body. There is never a fallback to the host or to the deleted road.

| Kind | PCT B lite tests | Runner test methods | Why it is not planned this way yet |
|---|---|---|---|
| TdsEquivalent | 89 | 3 | Needs one condition over two tables, column by column (`cellsAlike` per column, joined by row). The Pure is legend-pure's `tdsEquivalent`; it is a product build. |
| AssertError | 22 | 5 | What a function raised is no value a product statement answers. The match is the host's alone. |
| InstanceOf | 2 | 3 | No product condition yet (`AssertConditions.instanceOfCondition` exists for primitives). |
| AllRows / Rows / Unrolled (quantified) | 0 | 4 / 3 / 2 | The vector is a `map` of conditions; its product form is `forAll`, or `size(filter(!cond)) == 0`, with the first failing element read back. |
| assertSize of a Result envelope | 0 | 3 | The count is the envelope's, not `size()`'s (S137). |
| condition not written (a side of a graph's objects) | 0 | 2 | The product answers a graph one object per row (cause G of piece 2A). |
| Subset (forAll-contains), flat cells, Json, Is, EdgeJudged | 0 | 1 / 1 / 0 / 0 / 0 | Small shapes. EdgeJudged never reaches the database judge: compatibility is host only. |

## 6. What could not be done, and recommendations

1. **AssertError.** Recommended: rule it a host-only assert by design. The host catches; there is no product value to
   compare. Under BOTH, plan it with the host alone and let the database judge abstain by name, instead of refusing the
   whole body. That is a small change to the agreement rule and needs the user's word. Without it, 22 PCT tests stop
   running.
2. **TdsEquivalent (89 tests).** Recommended next build: add `AssertConditions.tdsEquivalentOf(e, a, delta)` in core,
   one condition over the two tables. It is a new member of the core's contract, so count 9 rises by one, on the user's
   word.
3. **The three product defects** in §2 (SQLite DateTime equality, the DuckDB metamodel pair, `Any` under the type rule).
   They are product bugs, to be fixed in the product. The old row hid them.
4. **Statement count.** It is +128% in PCT B and +28% sent. Recommended: before landing, measure a server lane
   (Postgres) for the round trips. If it is too slow, the answer is a product feature: a statement batch, or one
   statement answering a Boolean plus values. It is not a test-only fused row.
5. **Quantified asserts** (runner tests only). Plan the vector as the product's `forAll` and read the first failing
   element with a second statement.
6. **`HostJudgments` +39.** Rule whether `answeredOf` (the database judge's reading of the product's answer) is counted
   in the host evaluator's ledger. It decides nothing about a value, so a register row of its own is the honest home.
7. **Guards.** Pinning the shrinks, the new `NOT_EQ` family and the `Answered` record is a landing's work, not this
   spike's.

## 7. How to reproduce

```
export PATH=/root/.local/bin:$PATH; tools/cloud-distdir.sh //test-runner:runner_tests //pct:pct_channel_b_lite_essential
bazel test //test-runner:runner_tests //pct:pct_channel_b_lite_{essential,grammar,relation,standard,unclassified} \
  //spec:corpus_duckdb //spec:corpus_h2 //spec:update_edge_corpus_duckdb_tests //spec:update_edge_corpus_h2_tests \
  //core:core_tests //core:guardrails //compatibility/test-runner:guardrails --keep_going --jobs=3 --local_test_jobs=2
```

The PCT judge measures came from an uncommitted probe, one `System.out` line before `ChannelBLedger.judge` in
`ChannelBLane`. It printed `ChannelB.judgeSql()` and the `SQL_ROUND_TRIPS` census. The same probe was run on the base.

## 8. Addendum: values read only when needed (the orchestrator's follow-up, the same day)

**Asked.** Plan each assert as its condition alone, with its value statements as planned steps that run only where the
condition is false or raises. The mechanism is exec's exception (b), planned branches, which a test body's `if` already
uses. Mint no new mechanism; if (b) cannot carry it, say so and stop.

**(b) cannot carry the raise case. Stopped; nothing was built.**

- **What (b) does.** `TestRun.branch` reads the branch's condition and runs the arm its Boolean names. It is unguarded:
  a condition that raises leaves the program with the condition's own error. No arm runs.
- **Why that blocks the build.** To read the values when the condition raises (so a side's own error is reported, as
  for the four `testAdjustBy*BigNumber` tests), the branch would need a third outcome, "raised, run this arm". That is a
  change to (b), which `docs/TENET_CHARTER.md` A3 lists and the user ratified (2026-11-12). It is a new mechanism, not
  (b).
- **The false case alone is within (b).** Two arms, each holding the verdict with a constant Boolean side: the failing
  arm with the values, the holding arm with none. That needs no new mechanism.

**What it would save, measured without building.** An uncommitted probe in `TestRun.verdicts` counted each
database-judge verdict's value statements (constants excluded) and its outcome. It ran on the PCT B lite suites, one
at a time:

| Suite | Asserts run | Held / failed / raised | Condition statements | Value statements sent | Needed (failed or raised) |
|---|---|---|---|---|---|
| Essential | 807 | 802 / 5 / 0 | 774 | 1,230 | 5 |
| Grammar | 486 | 486 / 0 / 0 | 357 | 275 | 0 |
| Relation | 385 | 355 / 30 / 0 | 385 | 764 | 60 |
| Standard | 673 | 670 / 3 / 0 | 663 | 1,244 | 6 |
| Unclassified | 122 | 122 / 0 / 0 | 122 | 138 | 0 |
| **Total** | **2,473** | **2,435 / 38 / 0** | **2,301** | **3,651** | **71** |

- **Statements sent.** Lazy values would send about 3,580 fewer statements (98% of the value statements). That takes
  JDBC statements sent from 12,255 to about 8,675, below the base's 9,567.
- **The judge-statement ratchet would not fall.** The ratchet's measure (`TestPlan.sent`) counts what either arm of a
  branch may send, so the plan still holds every value statement. Its figure stays near 6,016. The characters and the
  plan JSON grow slightly, by the constant sides and the branch nodes.
- **No database-judge verdict raised in these suites.** The raise case is narrow here, but it decides the four BigNumber
  tests' ledger.

**The second variant: one statement answering the condition and the values as a tuple. Not possible today without a
new mechanism.**

- **A Pair or another class instance is not written.** `HostSides.writable` writes only primitives, precision Decimals,
  enumerations and relations. A Pair or another class instance stays on the judge's road, because the product answers an
  instance as rows, not as the instance (the audits' causes D and E).
- **A mixed list `[cond, e, a]` does not work either.** It is typed `Any`, which is not written. It would also flatten
  a many-valued side, so the boundaries between the values are lost.
- **A relation built from computed cells has no Pure constructor.** A relation literal holds literal cells only.

## 9. Addendum: one statement per assert answering (condition, expected, actual), the tuple variant

**Asked** (the user's question, relayed by the orchestrator): "Why don't we send 1 statement per assert that does all
three?" One row per assert would serve both judges. The database judge reads the Boolean; the host judge compares the
two values in Java.

**1. Can the product plan it today? No. It needs a product feature, so this part stopped here and nothing was built.**
Each Pure form that could carry one row was checked against the product as it stands:

| Form | Today |
|---|---|
| An instance of a class, or a `Pair` | Not written: `HostSides.writable` admits only primitives, precision Decimals, enumerations and relations. The product answers an instance as rows of its properties, not as one value (the audits' causes D and E). |
| A list `[cond, e, a]` | Typed `Any[*]`, not written. It would also flatten a many-valued side, so the boundaries between the values are lost. |
| A relation literal | Holds literal cells only. Pure has no constructor of a relation from computed cells. |
| `extend` over a one-row relation, each column a computed side | Not probed. A relation's columns are scalar, so a list side would need a list-typed column. |

**What it would need, for the user.** A core builder (`AssertConditions`) of the one-row form, which is a new member of
the core contract (count 9). The product would also have to answer a row of mixed typed values, a list included, as
one value. That means either admitting a carrier or instance type to the written road, or list-typed relation columns.

**2. Which shapes would fit one row.** An uncommitted probe on the PCT B lite suites read each database-judge assert's
widest value side, measured at the plan's result shape:

| Suite | Scalar | List | Table (relation, objects or several columns) |
|---|---|---|---|
| Essential | 688 | 70 | 49 |
| Grammar | 436 | 37 | 13 |
| Relation | 383 | 2 | 0 (its grid asserts are refused, TdsEquivalent) |
| Standard | 638 | 3 | 32 |
| Unclassified | 112 | 5 | 5 |
| **Total** | **2,257 (91%)** | **117 (5%)** | **99 (4%)** |

The 99 table asserts are of the families EQUALS (92), EMPTY (6) and EQ (1). Some may be lists or objects that the plan
answers in a relation's shape. The probe reads only the shape, so it cannot tell those apart.

**3. A raise inside the one statement.** The same blocker as section 8. Exec's exception (b) reads a branch's condition
unguarded and has no "raised" arm. Running the sides' reads in order after a raise would be a change to (b). The four
BigNumber tests cannot keep their ledger without it.

**4. Numbers.**

- **The tuple variant cannot be measured:** it cannot be built without the product feature above.
- **The lazy variant** was measured as a projection only (section 8). It is not built, so its wall time is not
  measured.
- **Under BOTH, the lazy plan sends condition + host reads.** The host's value reads stay in every case, so it saves
  only the database judge's own value reads, about 3,580 statements. The judge-statement ratchet does not move.
- **The tuple would save the most.** It would cut each assert to one statement for both judges. For the 91% of asserts
  with scalar sides, the arithmetic says PCT B's judge statements would fall from about 6,016 to about 2,500, near the
  base's 2,636. That figure is an estimate, not a measurement.

## 10. Addendum: shared reads under BOTH (A), and the tuple as an ordinary product query (B)

**A. One read shared by the two judges' verdicts does not fit what exists. Not built.**

- **How BOTH runs today.** BOTH is `TestPlan.Isolated(host, database)`: two plans, run by `IsolatedRun` one after the
  other, each on its own session, through two program runs. Only the listener reports are compared afterwards.
- **Why a read cannot be shared.** No step of one plan can read the other plan's rows. The isolation is ruled: the
  user's judge model of 2026-11-17, "(b') isolated". Under it, the fused agreement was deleted. A plan that writes also
  needs a session per judge (`IsolatedRun.NEEDS_A_SESSION_PER_JUDGE`).
- **What it would need.** One program run carrying both judges' verdicts at one step. Either of these would do:
  - a verdict with two judgments (the host's comparison, and `Answered`), the disagreement checked at the step;
  - a step whose rows feed two verdicts.

  Either one changes the isolated-BOTH ruling, and needs a rule for bodies that write. That is the user's to rule.

**B. The tuple as an ordinary product query: the product answers it today on DuckDB and SQLite. H2 refuses the list
case.**

The probe used `Compiler.query(...).executionPlan` and `Program.last`, through an uncommitted test that was removed
after it ran. The query:

```
|let e = <expected>; let a = <actual>;
 #TDS x:Integer 1 #->extend(~[ok: r|$e == $a, expected: r|$e, actual: r|$a]);
```

| Case | H2 | DuckDB | SQLite |
|---|---|---|---|
| Scalar, equal (`1`, `3 - 2`) | `[1, true, 1, 1]` | `[1, true, 1, 1]` | `[1, true, 1, 1]` |
| Scalar, different (`1`, `5 - 2`) | `[1, false, 1, 3]` | `[1, false, 1, 3]` | `[1, false, 1, 3]` |
| String (`'a'`, `'a' + 'b'`) | `[1, false, a, ab]` | `[1, false, a, ab]` | `[1, false, a, ab]` |
| List (`[1, 2]`, `[1, 2]->map(x\|$x + 0)`) | **planning refused**: "DialectCapability: UNNEST reached a dialect without an unnest placement" (lite's H2 dialect, AGENTS.md mistake 12) | `[1, true, [1, 2], [1, 2]]`, the list columns typed `Integer[2..2]` | `[1, true, [1, 2], [1, 2]]` |

**What this corrects in sections 8 and 9.** They said a relation could not carry computed cells. It can: `extend` over
a one-row relation computes each cell, a list included, as one typed column.

**What it still needs before a build.**

- **A builder for the typed tree.** The test planner would mint the `#TDS` / `extend` tree around each assert, and
  minting typed nodes is compiler work (invariant 7). The builder belongs in `AssertConditions`, a new member of the
  core contract (count 9), on the user's word. No new execution mechanism is needed.
- **Writing a relation side.** The relation side is written today: a relation type passes `HostSides.writable`.
- **H2's list encoding.** It is a dialect gap to close (database recheck D7), not an H2 limit.
- **Unprobed shapes.** Instances, maps and tables inside a cell were not probed.
- **A raise inside the one statement.** Which side's error is reported is the database's choice. Running the reads in
  order on a raise remains section 8's blocker: exec's exception (b) has no "raised" outcome.

## 11. The split design: each judge sends only what it needs (built as a spike, measured)

**Asked.** Under isolated BOTH, each judge's plan should send only what that judge needs:

- **The database judge** sends its condition alone, first. Its values are read only where the condition answers false,
  through exec's existing planned branch.
- **The host judge** reads its sides as ONE row, a one-row `#TDS` with `extend`. The builder lives in core, as a
  spike-only commit.

**Built:**

- **`fd35583e`, the database judge.** `HostAsserts.conditionFirst` turns each `Answered` verdict into a
  `TestPlan.Branch` on its condition statement.
  - Where the assert holds, a verdict is decided at planning (`Decided(true)`) and nothing more is read.
  - Where it fails, the verdict over the values and the condition runs, so the condition is sent a second time, on
    failures only.
  - Nothing is new in exec.
- **`6a27c197`, the host judge, spike only.**
  - Core: `AssertConditions.sidesAsOneRow(sides, template, specs)` and `oneRowText(n)`. The type-checker types the
    template over the sides' types, and the sides are put in place.
  - The compiler may not read text (its library has no parser dependency), so the test planner parses the template. A
    landing would build the tree in core.
  - Core contract count 9 rises by 2 (`sidesAsOneRow`, `oneRowText`). That is counted from the code; the guard was
    not run.
  - A new test-plan side, `TestPlan.Side.Cell(row, column, shaped)`: one column of the one-row read, sent once per
    verdict and projected by the runner, with a list cell read as one row per element.
  - Written sides, two or more and none a relation, are merged. A table side keeps its own read.

**Numbers.** PCT B lite, the five suites run one at a time on DuckDB, measured by an uncommitted probe that walks each
half of the isolated plan.

| | Head `5aa87573` | Database half only (`fd35583e`) | Split (`6a27c197`) |
|---|---|---|---|
| **Database judge statements** (planned, both arms counted) | 6,016 | 8,343 | 8,197 |
| — per suite: Ess / Gram / Rel / Std / Uncl | 2,056 / 632 / 1,161 / 1,907 / 260 | 2,852 / 989 / 1,550 / 2,570 / 382 | 2,848 / 989 / 1,550 / 2,428 / 382 |
| **Host judge statements** | 4,097 | 4,097 | **2,419** |
| — per suite | 1,357 / 494 / 774 / 1,309 / 163 | (unchanged) | 860 / 387 / 389 / 656 / 127 |
| **JDBC statements sent** (both runs; the pre-spike base sends 9,567) | 12,255 | 8,724 | **7,030** |
| Database judge characters | 1,754,704 | 2,782,746 | 2,744,630 |
| Host judge characters | 846,719 | 846,719 | 930,094 |
| Database judge plan JSON | 31,874,964 | 48,414,275 | 47,593,477 |
| Host judge plan JSON | 18,595,805 | 18,595,805 | 34,524,870 |
| Wall time, five suites one at a time | 70.8 s | 75.4 s | 79.8 s |

Reading the table:

- **What is sent falls; what is planned grows.** JDBC statements fall by 43% against head and by 27% against the
  pre-spike base.
- **The database judge's planned count rises.** The ratchet's measure (`TestPlan.sent`) counts both arms, and the
  condition appears twice (the branch's condition and the failing arm's verdict).
- **The plan JSON grows.** The branch nodes, and a `Cell` side that carries the whole one-row node once per side.
- **The wall time does not fall** on in-process DuckDB. Round trips would matter on a server.

**Verdicts and messages moved:**

- **The database half alone: only the 4 expected raises.** No other move.
- **The split adds 11 PCT tests that move,** all one cause: a mixed-kind (tagged) value in a relation column. The
  product refuses it at planning, "DialectCapability: a tagged value/list reached the renderer".
  - Essential: `testMixedSortNoComparator`.
  - Standard: `testGreatest_Number`, `testGreatest_Date`, `testLeast_Number`, `testLeast_Date`, `testMax_DateArray`,
    `testMin_DateArray`, `testMax_NumbersArray`, `testMin_NumbersArray`, `testMode_Number`, and one more.
  - The planning refusal refuses the whole BOTH plan, so the host's verdict is lost too.
- **The relational corpus (host judge alone) moves under the split:**
  - DuckDB: 3 roster tests are no longer accepted.
  - H2: about 785 lines of the fail roster changed. Two causes:
    - lite's H2 dialect writes no list operation inside a relation column (`LIST_TRANSFORM`, `LIST_GET`,
      `LIST_FILTER`, `LIST_MIN` "reached a dialect without a list encoding"; AGENTS.md mistake 12, a gap in lite's
      dialect, not H2's);
    - a side whose value is a class instance becomes struct columns: "declared output 'side1' missing from the contract
      list [oneRow, side0, side1_name, ...]".
- **The runner's own tests fail 34 of 275,** against 25 of 275 at head.

**Raises.** An assert whose condition statement raises under the database judge leaves the run through the branch's
condition read. Only the 4 expected tests do, in PCT B lite:

| Test | Condition's error (database judge) | Host's error |
|---|---|---|
| `testAdjustByMonthsBigNumber` | Invalid Input Error: Type INT64 with value 9600000000 can't be cast … INT32 | Conversion Error: date field value out of range: "800002016-02-29" |
| `testAdjustByWeeksBigNumber` | … value 12345678912 can't be cast … INT32 | … "236611261-10-03" |
| `testAdjustByDaysBigNumber` | … value 12345678912 can't be cast … INT32 | … "33803336-12-17" |
| `testAdjustByHoursBigNumber` | Out of Range Error: Interval value 12345678912 hours out of range | Conversion Error: timestamp field value out of range: "1410404-07-12T00:00:00" |

**Read.** The database half is clean apart from the 4 raises it was expected to show. The host one-row read is not
clean yet. It needs:

- the product to answer tagged (mixed-kind) values in a relation column;
- the product to answer class-instance values as one column rather than flattened struct columns;
- lite's H2 dialect to write list operations;
- or a narrower merge rule: scalars of one kind only, keeping lists, `Any` and instances on their own reads.

## 12. The tuple: one statement per assert for each judge (built as a spike, measured), and a table assert as the tuple (probed)

**Built: `f295fa44`.** Each judge's written sides become ONE row of the product's answer, each judge in its own session
as now. The row is `AssertConditions.sidesAsOneRow`, one `#TDS ...#->extend(~[side0: ..., side1: ...])`:

- **Host judge:** its values (expected and actual). It does not read the condition; the cross-check stays
  `IsolatedRun.conclude`'s.
- **Database judge:** its values and its condition, last. `Answered` reads the condition's cell and words a failure
  from the values in hand. There is no second trip.
- **Not merged:** a table side, or an assert of one side, keeps its own read. The split's planned branch is removed.

PCT B lite, DuckDB, the suites one at a time, by the uncommitted probe. Head is `5aa87573`.

| | Head | Split `6a27c197` (side column) | **Tuple `f295fa44`** |
|---|---|---|---|
| Database judge statements | 6,016 | 8,197 | **2,473** |
| — per suite: Ess / Gram / Rel / Std / Uncl | 2,056 / 632 / 1,161 / 1,907 / 260 | 2,848 / 989 / 1,550 / 2,428 / 382 | 904 / 394 / 389 / 656 / 130 |
| Host judge statements | 4,097 | 2,419 | **2,419** |
| — per suite | 1,357 / 494 / 774 / 1,309 / 163 | 860 / 387 / 389 / 656 / 127 | 860 / 387 / 389 / 656 / 127 |
| JDBC statements sent, both runs (pre-spike base 9,567) | 12,255 | 7,030 | **7,094** |
| Database judge characters | 1,754,704 | 2,744,630 | 1,710,741 |
| Host judge characters | 846,719 | 930,094 | 930,094 |
| Database judge plan JSON | 31,874,964 | 47,593,477 | 73,921,401 |
| Host judge plan JSON | 18,595,805 | 34,524,870 | 34,524,870 |
| Wall time, the five suites one at a time | 70.8 s | 79.8 s | 77.9 s |

Notes on the table:

- **The database judge statements fall below the pre-spike base** (2,636 there, 2,473 here).
- **The plan JSON's growth is this spike's encoding**, not the design's. A `Cell` side carries the whole one-row node
  once per side. Referring to the row once per verdict would remove it.

**Verdicts and messages moved, against head:**

- **The four BigNumber tests KEEP their ledger.** Both judges run a row statement that computes the side, and on
  DuckDB both surface the side's own error: "Conversion Error: date field value out of range: "800002016-02-29"",
  "…236611261-10-03", "…33803336-12-17", and "timestamp field value out of range: "1410404-07-12T00:00:00"". This is
  the error the host reported at head; the judges agree.
- **New moves: 12 PCT tests,** each refused at planning, which refuses the whole BOTH plan:
  - **11 for a tagged (mixed-kind) value in a relation column.** Essential: `testMixedSortNoComparator`. Standard:
    greatest and least of Number and Date, max and min of a date array and of a number array, `testMode_Number`, and
    one more.
  - **1 for a value drawn afresh read in a row lambda:** `testGenerateGuidWithRelation`, "$res holds a value drawn
    afresh where it is written (random(), generateGuid()) and is read once per row".
- **The corpus is judged by the host alone.** The host half is unchanged from the split, so the corpus moves are
  section 11's: DuckDB 3 roster tests; H2 about 785 fail-roster lines, from lite's H2 dialect's list gap and
  class-instance sides. It was not rerun on `f295fa44`, and the runner's own tests were not rerun either.

**Core contract:** +2 members, `AssertConditions.sidesAsOneRow` and `oneRowText`. A third, `sideColumn`, is public but
is not called by the test runner.

**B. A TABLE assert as the same tuple: it does not work today.** Probed as an ordinary product query (an uncommitted
test, then removed), `let e = <table>; let a = <table>; #TDS x:Integer 1#->extend(~[ok: r|<cond>, expected: r|$e,
actual: r|$a])`, on DuckDB, H2 and Postgres (embedded, run unprivileged). Six shapes: ordered `==` (`sort`),
unordered (`hasSameElements`), one column, a date and a Decimal column, a failing pair, and a computed `extend`.

- **`ok` WORKS on every database tried.** The product's `==` (or `hasSameElements`) of two tables plans inside an
  extend's lambda. On DuckDB the `ok`-only tuple is 902 to 1,066 characters, against 887 to 1,051 for the condition as
  its own statement: one statement, about the same size.
- **`expected` and `actual` do NOT plan, on any of the three databases.** Two refusals:
  - **A table whose columns are all of one kind** (one column; `id, w` Integers; a date with a Decimal): `IllegalStateException:
    no SQL type for generic Relation<(…)> at the lowering boundary`, from `lowering/PureSql.java:166`. The relation-typed
    cell never reaches the Lowerer's arm for a relation value in a scalar position (`Lowerer.java:4959`); the column's
    type has no SQL type.
  - **A table of mixed kinds** (`id:Integer, v:String`): the arm builds `ValueCollections.rowMajorTaggedList`, and the
    renderer refuses it as a projected column, "DialectCapability: a tagged list reached the renderer", from
    `AnsiSqlRenderer.java:1081`.
- **H2's list gap (D7) is not reached:** the refusals come first. Lite's H2 dialect would still have to write the list
  cell once these are fixed; that is lite's dialect, not H2's limit.
- **What new code would be needed**, listed and not written:
  1. a SQL type for a relation-typed computed column, or the Lowerer's relation-value arm reached from an `extend`
     column;
  2. the renderer writing a tagged list as a projected column (an array of tagged structs);
  3. lite's H2 dialect writing list cells;
  4. the host judge rebuilding two tables from row-major cells and the type's column count.
- **SQL size today, the separate reads,** DuckDB characters: e 57 to 115, a 76 to 133, ok 887 to 1,051. H2 and
  Postgres: e 67 to 133, a 90 to 155, ok 1,693 to 2,047.
