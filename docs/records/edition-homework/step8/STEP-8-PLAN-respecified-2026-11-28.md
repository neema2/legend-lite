# Step 8, re-specified against step 7 as built (2026-11-28, evening)

*Written by the step 8 session on its own branch (`claude/edition-step8`). Asked for through the step 7 research
session's message of 2026-11-28 ("a re-specified step 8 plan written against the above, as a document on a branch of
your own. No product code until step 7 has landed"). A PLAN: nothing is built, and nothing in it is ruled. Each claim
is **read** (file named), **run** (how said) or **proposed**. The design it re-specifies is beside it:
`printed-asserts-design-2026-11-28/README.md` (with its independent review as section 10) and the clean-sheet record
`clean-sheet-2026-11-28/README.md` (the five tenets the user accepted).*

*Read for this: `origin/claude/one-equality` at `ec4e388b` (the step 7 build; the message named `343d95eaf`, the
branch has moved since), and on `origin/claude/slice-7-doors-research-bufdvi` at `e9d3afc1` the build spec
(`slice-7-BUILD-SPEC-2026-11-28.md`), the plan's sections 6 and 7, and on the build branch
`ONE-EQUALITY-FINISH-LINE.md` and `OneEqualityLedgerTest`.*

## 0. On one page

- **Step 8 builds no comparison and reads no door for one.** Step 7 moved a door's comparisons into the
  type-checker. Step 8 is about text. The two meet in five files at the merge and in one guard; nothing in the
  printed-assert design depends on how a comparison is chosen.
- **The printed-assert design stands** (the door marks the printed side; the test planner fetches the unprinted table
  as an ordinary side; Java at the edge prints the typed rows where the assert is judged). Three things change in how
  it is built, all because of step 7's guard and the finish-line note (section 2).
- **Step 8 must end smaller than it starts.** The finish-line note records what went wrong before: each slice put its
  deletion off and the code grew. So each slice here deletes what it replaces in the same commit, and the step is
  counted (section 5).
- **No product code until step 7 has landed.** What can be done meanwhile needs no product code: the decisions below,
  and one read-only investigation (the four H2 tests).

## 1. What stands

| Part of the design | Stands? | Note |
|---|---|---|
| Nothing is read before the body; the pre-read (`edge/UpstreamPrints`) and its guards go | Yes | measured by the probe: every printed assert it judged gave today's verdict |
| The door marks the printed side on the typed body, before planning | Yes | It is a rewrite of the typed body at the door, before the store resolver. Step 7's trap 1 ("never add a pass that rebuilds a resolved tree": `lowering/SharedRelations` finds a shared sub-query by node identity) is about a pass AFTER the resolver; this is not one. "A call's function is set where the call is built": the door sets it |
| The marker is one of the compiler's own natives; program text cannot name it | Yes | `builtin/Pure.COMPILER_OWN`; step 7 touched `builtin/Pure`, `NativeFn` and `native-claims.tsv`, so it is added after the merge |
| The judgment is the edge's own record, planned as the existing `HostJudgment.EdgeJudged` | Yes | no new kind in the product's plan |
| Java prints from exec's typed rows at the verdict step; lite's host judge compares the two texts | Yes | step 7 did not touch `testexec` or `testexecutionplan` (**read**: the build's diff holds no file of either) |
| The query door's lift (a query whose whole answer is a print) is unchanged | Yes | |
| The print rows (`FLOAT_TEXT_BY_CAST`, `FLOAT_TEXT_BY_CAST_OF_A_DOUBLE`, `DATE_TIME_TEXT_BY_CAST`) stay rows of the door's table | Yes | the lookup they ride still exists on the build branch for every row that is not a comparison (`lowering/Scalars.doorsRule` > `EditionTable.lowersAs`, **read** at `ec4e388b`: `Scalars.java`:2338, `EngineTable.java`:202, `PureTable.java`:40) |
| The `TDSNull` row | Yes, after the printed assert | same lookup; one more reader in `Lowerer.scalarValueTailArms` |

## 2. What changes

### 2.1 The planner's part goes outside the files the new guard counts

**Read:** `OneEqualityLedgerTest` (on the build branch) pins the total lines of 17 files that compare two values at
13,645, to shrink only; its pin rises only on the user's own quoted word. `testplan/AssertVerdicts.java` is one of
them, and it is where the first draft put the planner's new arm.

**Proposed:**
- The recognition of the marker and the planning of its two sides live in a file of their own in `testplan`
  (not a comparison: it plans a fetch and names the edge's record), reached from `testplan/HostAsserts` before
  `AssertVerdicts` is asked. `AssertVerdicts` gains no line.
- The product's vestigial rendered-text path is deleted in the same slice, not "later": `AssertVerdicts.renderForm`
  and `renderedPlan`, `HostJudge.planRendered`, `HostJudgment.Rendered` and its codec arms, `HostJudgments.renderedOf`.
  Its judge has been plain text equality since B3 step 2b (**read**: `HostJudgments.renderedOf`), so an assert of two
  texts falls to the ordinary equality. That takes lines OUT of a counted file. It is a change to lite's own door, so
  it is measured on core's tests and PCT's lite lanes before it lands (a recorded route name, `rendered-text`, moves in
  the verdict census; no verdict is predicted to move). If any does, the deletion is split off and brought to the user.

### 2.2 The merge

**Run** (a trial merge of `origin/claude/one-equality` at `ec4e388b` into `claude/edition-step8` at `a624a476`, in a
throwaway worktree, aborted): five conflicts.

| File | What meets | Resolution |
|---|---|---|
| `lowering/NamedRule.java` | step 8's print rules stand beside `THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION`, which step 7 deleted | step 7's deletion, step 8's rules kept |
| `lowering/NamedRules.java` | the same, in the rules' arms | the same |
| `builtin/native-claims.tsv` | both added rows | both sets |
| `integration/EdgeCasesGoldenTest.java` | both added cases | both; then re-record `//core:update_edge_cases` |
| `docs/SEMANTICS_REGISTER.md` | both branches used S434 and S435 (step 7: a milestoning snapshot, and `contains`/`in`) | step 8's six rows are renumbered again, S434-S439 to the next free numbers at the merge (S436-S441 today), with the citations in step 8's records and code |

No other file conflicts. Step 8's own commits change none of the 17 counted files (**run**: `git diff --numstat` from
the merge base, empty for all of them).

**After the merge and before any new work:** the fast set, the five recordings re-run with no line moved, and the
equality measure, as at step zero of this session.

### 2.3 What step 8 must not assume any more

- `SpecCompiler.comparedAsInAQuery` is no longer the only way a call built after typing meets the door's setting
  (`asThisQueryCompares` exists beside it, **read** at `SpecCompiler.java`:330-339). Step 8 builds no comparison
  call, so it uses neither. The marker is typed `String[1]` and compared by the host judge in Java.
- The comparisons' rows of `edge/UpstreamTies`, `EditionTable.emptySideIsFalse` and `lowering/NumberFamilies` are gone.
  Step 8's design reads none of them. The paused step 8 code on this branch carries references that came with the
  program branch's merge (`edge/EngineTable`, `lowering/Scalars`); the merge takes step 7's side for each.
- A print row is not chosen like a comparison (the research session's point 3, and this session's own account to it):
  by the function, its operand's type, whether the call runs inside a store query, and the database. Step 7's
  mechanism does not carry them. They stay on the table lookup until the rows' own design (the step 7 plan's section
  6: after the dialect move of step 10's first item). Step 8 adds no new reader of the door in the lowering except the
  `TDSNull` row's (one rule, one more reader), which the user rules with that slice.

### 2.4 Counted, like the finish line

The printed assert is not comparison code, so `OneEqualityLedgerTest` does not count it. The same discipline is
proposed for it anyway, as a line in the landing note and a pin if the user wants one:

| Counted | Today (**run**: `wc -l` on `claude/edition-step8`) | After the printed-assert slices |
|---|---|---|
| `edge/UpstreamPrints.java` | 521 | deleted; its one surviving rule (which asserts the door marks) is about 100 lines in the door's file |
| The harnesses' second call and its `Reads` (`MinimalCorpus`, `ChannelB`, `test/Audience`, `PureTestRunner`) | present | deleted |
| The product's rendered-text path (2.1) | present | deleted |
| New: the marker, the planner's file, two hook members, the edge's record and its print at the verdict | 0 | estimated 250 to 300 lines |

The step is done only if the total is lower than today. If it is not, that is reported as a failure of the step, not
explained away.

## 3. The files step 8 would touch, and who else covers them

| File | Step 8's change | Also changed by step 7 (`ec4e388b`)? | Counted by `OneEqualityLedgerTest`? |
|---|---|---|---|
| `edge/UpstreamTestBodies.java` | the door's marking | no | no |
| `edge/UpstreamPrints.java`, `UpstreamPrintsTest` | deleted | no | no |
| `edge/PrintedRelations.java`, `PrintTail.java` | the recognition kept; the six unused tail members and the value prints removed if the user rules so | no | no |
| `core/src/edge_harness/.../Appeals.java`, `CompatEdge.java`, `EdgeCodec.java` | the edge's record, its print at the verdict | no | no |
| `builtin/Pure.java`, `native-claims.tsv` | the compiler-own marker | **yes** | no |
| `testplan/HostAsserts.java`, a new file in `testplan` | the planner's part | no | no |
| `testplan/TestDoor.java` | one more ask of the edge while planning | no | no |
| `testplan/AssertVerdicts.java`, `HostJudge.java` | only the rendered-text path's deletion | **yes** (8 lines) | **yes** (shrinks) |
| `testexec/TestRunner.java`, `EdgeHearing.java`, `NoEdgeRun.java`, `HostJudgments.java` | the raw rows handed to the edge; `renderedOf` deleted | no | no |
| `testexecutionplan/Edge.java`, `NoEdge.java`, `HostJudgment.java`, `HostJson.java` | one planning member; `Rendered` deleted | no | no |
| `test/Audience.java`, `PureTestRunner.java`; `MinimalCorpus.java`; `ChannelB.java` | the second call deleted | no | no |
| `lowering/NamedRule.java`, `NamedRules.java`, `Scalars.java`, `Lowerer.java` | the `TDSNull` row only | **yes** | no |
| `edge/EngineTable.java`, `PureTable.java`, `PurePrintForms.java` | the `TDSNull` row; `PurePrintForms` deleted | **yes** (`EngineTable`, `PureTable`) | no |
| `testplan/DatabaseJudge.java`, `JudgmentFacts.java`, `compiler/spec/VerdictQueries.java` | **none** | yes | yes |

The research session expected step 8 to touch `DatabaseJudge`, `JudgmentFacts` and `VerdictQueries`. It does not:
compatibility runs the host judge alone, and the marker builds no comparison.

## 4. What moves with step 9 ("test machinery out of the product")

A printed assert is test machinery. So that the two plans do not overlap:

| Part | Where step 8 puts it | Moves with step 9? |
|---|---|---|
| The door's marking of a test body | `edge` | stays at the edge; it follows wherever the edge's test-body door goes |
| The printer (`PureRelationText`, `PureValueText`) | `edge` | no: the query door's lift uses it too |
| The marker native | the catalog | to be decided by step 9: it exists only for test bodies, so it should leave the product's catalog with the asserts if they leave |
| The planner's part, the two hook members, `EdgeJudged`, the raw rows at the verdict | `testplan`, `testexec`, `testexecutionplan` | **yes**, with the judges; step 8 adds nothing outside those packages and `edge`, so it moves as a block |
| The print rows and the `TDSNull` row | `lowering`, `edge` tables | no: they are what a query inside `execute()` means, not test machinery |

Step 8 adds no test code to `compiler`, `planner`, `lowering`, `resolver` or `exec`. If step 9 lands first, step 8's
planner part is written where step 9 puts the host judge's planning; nothing else in this plan changes.

## 5. What step 8 needs from step 7

1. **To have landed**, and its branch to be the base: the merge of 2.2 is done once, on the landed head.
2. **`EditionTable.lowersAs` kept for the rows that are not comparisons** until those rows have their own design. If a
   later step 7 slice deletes or reshapes it, step 8's three print rows and the `TDSNull` row move with it: they should
   be in that slice's inventory.
3. **The register's next free number** at the time of the merge.
4. **A word on the guard:** whether a deletion from `AssertVerdicts` (2.1) should lower `OneEqualityLedgerTest`'s pin
   in step 8's commit, or be left for the step 6B session to take.
5. Nothing else. No facet, no new door read for a comparison, no use of the comparison families.

## 6. Order of work, once step 7 has landed

0. **Meanwhile, read-only (allowed now):** why a table of a class instance with a to-many property is written with a
   list read as an assert's side and not as a query's answer on H2 (the four PCT tests of the design's 3.3). A
   time-boxed investigation with temporary probes, nothing committed; if the cause is not small it comes to the user.
   And: count the real tests whose body writes and holds a printed assert (an answer that could move).
1. Merge the landed head (2.2); the fast set; the five recordings unmoved; the equality measure.
2. The edge's record and its print at the verdict, the two hook members with the product's refusals, unused.
3. The marker and the planner's file.
4. The door marks; the pre-read, its plumbing and the product's rendered-text path are deleted in this slice.
   Re-record; read every moved line against the design's prediction (the 111 and 103 recorded kinds).
5. An independent audit of 2 to 4, fixes, then the lanes on the final commit.
6. The `TDSNull` row, with its own audit.
7. The landing note, with every moved answer as a table and the count of 2.4.

## 7. Open, for the user

1. **Go or no go on the printed-assert design**, with two new members on ruled hooks (`testexecutionplan/Edge` at
   planning, `testexec/EdgeHearing` at run).
2. **Deleting the product's rendered-text path in the same slice** (2.1): it touches lite's own door.
3. **The four H2 tests:** investigate first (step 0); what to do if the fix is not small.
4. **Drop what no real test uses:** the six follow-up functions other than `replace`, `+` around a compared print, the
   `format` lift (reverses the D7 ruling for `%s` and `%r`), and the value prints of S434 and S435 (rows amended).
5. **D10:** the row per database (recommended: Postgres, Databricks and Trino as ruled; the plain cast on BigQuery;
   Snowflake and ClickHouse recorded as differences).
6. **Snowflake's six-digit text** of a date-time (a defect of lite's, older than step 8): fix now or separately.
7. **The `trim` fix's scope.**
8. **Whether the count of 2.4 becomes a pin.**

## 8. Not verified

- The build branch was read at `ec4e388b` and is marked work in progress with one fix owed; everything here is
  re-read against the landed head before any code.
- The trial merge was not built or tested: it shows where text conflicts, not whether the result compiles.
- That deleting the rendered-text path moves no verdict on lite's own door: predicted from reading its judge, not run.
- Everything the design's own section 9 lists (the real `assertEquals` path, an assert with a message, a body that
  writes, failing asserts staying failing, the server and cloud databases, the cause of the four H2 tests).
- The line estimate in 2.4.
- Step 9's plan: it is being written in another session and was not read. Section 4 is this plan's side of the
  boundary only.
