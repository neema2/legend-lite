# A clean-sheet review: tests that test the product, and the doors and editions (2026-12-10)

*Asked for by the user on 2026-12-10: "I would really like to take a clean sheet look at two related pieces of work
with fresh eyes and see if there is useful and important work to be done across both", the two being "tests actually
test the real product" and "the door/edition backwards compatibility work", with the aim of "a very rock solid core for
lite that we can be proud of and stand behind and get other humans and agents to sanely contribute to in the right
layers and architecture". Written down on the user's word of the same day: "Yes let's write this all down somewhere
durable for sure".*

**What this page is.** One session's review, read from the code at `8348b1f9` (`main` after PR #201). It is a
**direction, not rulings**. The user has ruled two things: that it be written down, and the comment rule (its own
section below). Every other recommendation becomes work only on the user's word.

**How it was made.** By reading: greps, counts and three read-only sweeps by subagents, spot-checked. **No build and no
test was run.** Every number is a count of the source at that commit. An independent fact-check of this page against
the source followed; its corrections are in, and "The fact-check", near the end, says what it changed. "How each
number was measured" gives the command or the file for the numbers this session counted; the tables say which numbers
a sweep or the fact-check reported.

## The short version

1. **Both threads are one problem.** The core has no single enforced answer to "who may reach into the core, and
   through what". 33 of the core's 54 library targets are open to the test machinery, and the test runner builds
   verdict SQL itself; the core and the test runner call out to the edge and compatibility through 22 hook types at 93
   call sites. Both are held by counts that only shrink, which tells a contributor "you changed a number" and never
   "you crossed a line".
2. **The tests thread has real, important work left.** The ruling "asserts are a product feature" is not yet the code:
   the test runner assembles an assert's meaning and writes its SQL, in a planner nearly twice the size of the
   product's. Nothing measures where the two planners agree.
3. **The edition and door design is right; the one-seam numbers say how far it is from finished** (the old measure:
   hooks 22 -> target 4; call sites 93 -> target 4). The review's view is that it needs a named extension package, two
   typed nodes replaced, and a few deletions, and that most of it should be left alone.
4. **What a contributor meets needs the cheapest work and gives the most back:** the core's README names files that do
   not exist, comments carry the history of the code in place of its contract, and invariants 3 and 4 are not held by
   the code they govern.

## Thread 1: tests that test the real product

### Where it stands

| Fact | Where |
|---|---|
| The product's door refuses an assert: `ASSERT("an assert", "asserts are a test's")`, one of seven `TestOnly` kinds (effect, inline seeds, another runtime's seeds, a let-bound execute, assertError, assert, raw SQL) | `core/.../planner/QueryDoor.java` |
| The core does type an assert inside a function body, as a raising guard: `case "assertEquals" -> new Guard(Calls.platform("equal", condIn), com.legend.sql.RaiseKind.ASSERT_TRUE);` | `core/.../compiler/spec/LambdaBodies.java:125` |
| The catalog knows the assert family: `NativeFn.Verdict`, 20 members (19 asserts and `TO_CSV`); it is read on 35 lines of the test planner's `AssertVerdicts` | `core/.../builtin/NativeFn.java`, `test-runner/.../testplan/AssertVerdicts.java` |
| The test planner is larger than the product's planner: 16,563 lines against 8,940 | `test-runner/.../testplan`, `core/.../planner` |
| Of the test planner, by concern (this session's grouping of file names): judging an assert 9,872 lines; classifying and driving a body 4,343; setup, seeds and effects 1,990; compatibility's classes 358 | `test-runner/.../testplan` |
| The test runner builds SQL trees itself: 149 lines construct a `sql` node in `VerdictSql.java`, 62 in `CanonWrapSql.java`, 21 in `HostSideBatch.java` | `test-runner/.../testplan` |
| A side of an assert is planned on the product's road only where `HostSides.writable` says so: its type is a primitive, a precision decimal, an enumeration or a relation, and it holds none of: instances or identity, an effect, a frame run, a message's literals joined, a print or a graph, `at`, lets | `test-runner/.../testplan/HostSides.java:199`, chosen at `:342` |
| The census of 2026-12-06 measured what that kept off the product's road: for "a print or a graph" alone, 788 corpus bodies and 423 PCT channel-B bodies in legend-pure's edition, 0 in lite's | `docs/records/test-vs-product-census-2026-12-06/CENSUS.md` |
| The core's contract with the test runner is a count: `CONTRACT_MEMBERS = 1395`, `TEST_ONLY_DOORS = 255` | `compatibility/test-runner/.../CoreContractLedgerTest.java:215`, `:286` |
| 33 of the core's 54 library targets are visible to the test machinery | `core/BUILD.bazel`, `package_group(name = "test_machinery")` |
| Core types whose only implementation is the test runner's: `GeneratorSplice.Generator` (`testplan/GeneratedTestData`), `DecisionProbe` (`probe/Shadow`), `ProgramRunner.Callbacks` (`testexec/TestRun`). `ProgramKinds` has one real implementation, the test runner's (`testplan/TestKinds.java:64`); the core's own is a lambda that answers false (`planner/PlanMaker.java:73`). The test runner also subclasses `sql.SqlRewriter` in 4 files (the core does in 42) | a sweep's report, corrected by the fact-check; `ProgramKinds` and the `SqlRewriter` counts confirmed |
| Java on the test's road that still computes or pairs values: `HostJudgments.pairedOf` (a zip in Java, `:744-761`), `JsonKeyOrder`, `HostSides.Fold`, `LiteralFold`, and the core's `Literals.joined` (`compiler/spec/typed/Literals.java`), which the test planner calls | a sweep's report |
| The default judge mode is both judges (`ExecuteOptions.NONE` is `JudgeMode.BOTH`); compatibility records with the host judge alone | `test-runner/.../testdoor/ExecuteOptions.java` |
| No guard plans a test's side through the product's query entry and compares it with what the test plan sends. The door-parity guards compare a compatibility door's test plans with lite's test door's test plans (corpus on DuckDB: `bodies=2613 IDENTICAL=2357 UNEXPLAINED=73 DOOR_REFUSES=183`; PCT on DuckDB: `bodies=1249 IDENTICAL=1249`) | `compatibility/test-runner/.../doorparity/DoorParity.java`; a search of guard names |

### The gap, in one paragraph

The test runner and the product share the compiler, the lowering and exec. They do not share the planning of an
assert. The test planner decides what an assert means for each shape of side, decides which sides the product's road
may plan, and writes the verdict's SQL from `sql` nodes with its own hands. So a passing test proves that the test
planner's statement for this assert is right. It proves the product's answer only where the two planners would have
written the same statement, and nothing counts where that is. The ruling already says where the line should be: an
assert is "a typed condition and message over the product's own comparison, planned and computed like any query", and
the test runner "reads the typed answer, decides pass or fail, words the failure and throws"
(`docs/decisions/asserts-are-a-product-feature.md`). The code has not caught up with it. The same ruling leaves
undecided "whether a product query may call an assert (the query door refuses one today)"; nothing below needs that
decided.

### Recommended work, in order

1. **A differential guard first.** For every assert side the product's door admits as a query, plan it through
   `Compiler.query(...).plan(...)` and compare the statement with the one the test plan sends for that side. Report
   three numbers by reason: identical, different, the product refuses. This is cheap, changes no behaviour, and its
   number says how large step 2 is. A report first; no new pin.
2. **Make an assert one thing in the core.** The type-checker gives each of the 19 assert functions one typed meaning,
   as `LambdaBodies` already does for `assertEquals` inside a function body. The program planner plans an assert as a
   statement that answers a verdict row, as it already plans `fail` as a check step (`ExecutionPlan.Node` permits
   `Check`). The product's door goes on refusing an assert as a query; what changes is who writes its plan.
3. **Shrink the test runner to what the ruling gives it:** reading the verdict, the independent host comparison (tenet
   5 of the six), wording the failure, and setup (seeds and effects). `VerdictSql`, `CanonWrapSql` and the side
   classification leave it; the 9,872 lines of assert judging are what this step is measured against.
4. **Keep the fused verdict as a product capability.** The user's R4 stands ("we definitely still want the assert
   fuze", `docs/TEST_IS_THE_PRODUCT_PLAN_2026_10_31.md`). Fusing several statements into one is a planner optimisation
   over statements the core planned, not a second planner.
5. **Replace the count with a wall.** Take `:test_machinery` off the core's targets one at a time. Each target that
   loses it is closed by the build, with no ledger; `CONTRACT_MEMBERS` and `TEST_ONLY_DOORS` go when the visibility
   they count goes.

**The decision that is the user's:** whether to do steps 2 to 5, once step 1's number is in. Step 1 is worth doing
whatever the answer.

## Thread 2: the doors and the editions

**The one-seam numbers, which every report on the doors leads with** (`AGENTS.md`, the one-seam goal; the old measure,
until the guard measures calls from outside a hook's place): **hooks 22 -> target 4; call sites 93 -> target 4**
(`OneSeamLedgerTest.HOOK_CALL_SITES`). The 22 hook types are in 11 packages, listed in the table under "What is
left". The new measure (calls from outside a hook's place -> 0; flags -> 0) was not measured by this review.

### What is right

- **The edition stops at the type-checker's side of the pipeline.** No code line in `lowering`, `sql`, `exec`,
  `executionplan` or `result` reads `Edition`, `OutsideAStoreQuery`, `OfTheDatabase` or `Feature` (a grep: its one
  hit in code is an error message's text that names `OfTheDatabase`, `lowering/Scalars.java:2141`, which reads
  nothing). The edge supplies the edition's rows through `ServiceLoader` (`EditionRows`); the edition package is 9 files
  and 873 lines.
- **The layers hold.** A sweep found no import against the pipeline's order among compiler, lowering, sql, dialect,
  resolver and exec, and nothing outside `edge` importing `edge`. Smaller edges exist and are worth knowing, not
  fixing now: `compiler.*` reaches `sql` (19 files by the fact-check's count; the typed tree holds a SQL node in
  `TypedTableSwap`, `TypedFrameRef` and `TypedPlannedValue`), `resolver` reaches `plan` and, in 3 files, `sql`,
  `normalizer` reaches `compiler.spec`, `builtin` reaches `parser` and `door`.
- **The finish line of the one-edition program reads zero in the core:** `OneEditionFinishLineTest.CORE_TO_GO = 0`
  (`OneEditionFinishLineTest.java:275`).

### What is left

| Fact | Where |
|---|---|
| Edition data is still read after the type-checker, in the placement pass: `OfTheDatabase.settle` (`planner/BodyPlanner.java:75`), `Feature.answered` (`:94-103`, `:175`), and reads in `resolver/ClassSources.java:245, 247`, `resolver/StoreResolver.java:3111`, `compiler/spec/UserCallInliner.java:255, 363, 420` | a sweep's report |
| One edition is written into a core class: `EditionRules.crossTypes(Edition.PURE)` | `core/.../compiler/spec/edition/OutsideAStoreQuery.java:63` |
| 22 hook types, 93 call sites, in 11 packages (`compiler.spec`, `compiler.spec.edition`, `compiler.spec.typed`, `error`, `result`, `server`, `test`, `testdatagen`, `testexec`, `testexecutionplan`, `testplan`) | `OneSeamLedgerTest.HOOK_CALL_SITES` |
| The scoreboard's pins: `RULED_TOTAL = 164`, `RAW_TOTAL = 318`, `METHOD_TOTAL = 315`, `COUNTED_TOTAL = 23`, `LAYER_TOTAL = 255`, `FLAG_DOOR_ROWS = 47`, `FLAG_DOORS_OF_KIND_FLAG = 8` | `OneSeamScoreboardTest` |
| Two nodes of the core's typed tree are built only by compatibility: `TypedJudgedAtEdge` (71 lines, built in `compat/SqlTextAtTheDoor`) and `TypedPrinted` (46 lines, built in `compat/UpstreamPrints`). The lowering reads both (`Lowerer`, `CollectionLanes`); so do two other core classes (`compiler/spec/StatementEffects`, `compiler/spec/OrderView`) and several `testplan` files | a grep for their constructors and readers; the two `compiler/spec` readers are the fact-check's |
| A per-package edition map that main code never uses: `new Editions(` outside `Editions.java`, 0; `.inEditions(`, 0 (one test uses them, `EditionMixingTest`). `Editions.byPackage` is the record's component, read by `Editions.of`; what no main code does is build an `Editions` with a map in it | greps |
| A hook with one implementation: the core calls `DecisionProbe` on 32 code lines in 9 files; its only implementation is the test runner's `probe/Shadow` | a grep of `DecisionProbe.` in core main code, comment lines dropped |
| The extension package is nearly empty: `com.legend.spi` holds 3 files and 64 lines (`SectionGrammar`, `SectionSource`, `ElementSink`); its javadoc calls it "the future legend-lite-spi artifact". The core's other `ServiceLoader` seams (`DriverCells`, `DatabaseConnector`, `MountProvider`, `DecisionProbe`, `EditionRows`) live in the packages that call them | `core/.../spi`; a grep for `ServiceLoader` |
| The catalog holds the edition-dependent meanings as ordinary functions: 136 `AT_LEGEND_LITE_*` groups in `builtin/Pure.java`, 62 of them named as-the-database, of-the-database, as-written or as-Pure | a grep |
| The parser reads three grammar levels (`LEGEND_PLATFORM`, `LEGEND_LITE`, `LEGEND_ENGINE`), branched at 63 sites | `GrammarLevel`; the site count is a sweep's |

### Worth doing

1. **One named extension package, and one rule.** Move the hook types into `com.legend.spi` and replace the count of
   call sites with a wall: *a type outside the core implements or extends a core type only if that type is in `spi`.*
   A contributor then reads one folder to learn what can be plugged into the core, and the one-seam ruling's "the hook
   types of each place are listed, and the list grows only on the user's word" (`docs/decisions/one-seam-goal.md`)
   becomes "a file is added to `spi` only on the user's word". This serves the test runner's reach-in (thread 1,
   step 5) as much as compatibility's. **It needs the user's ruling:** the ruled finish line is zero calls into a
   hook from outside its place, and a wall on who may implement a core type is a different line. This item proposes
   replacing the one with the other; it is not a way of meeting the ruled one.
2. **Replace `TypedJudgedAtEdge` and `TypedPrinted` with one neutral extension:** a matcher that the test runner
   applies to a typed side at an assert. The core's typed tree then holds no node whose name or only builder is the
   edge, and the lowering stops reading them. This belongs with thread 1's step 2, since both change what an assert's
   side is.
3. **Name the placement pass as the product's.** "Which database answers this, and may it?" is a product question.
   The pass should take its input as data settled by the type-checker and read no `Edition` and no `Feature`; the
   readers in the table above are the list to close.
4. **Delete what main code never uses:** the per-package edition map (`TypedQuery.inEditions`, and the map in
   `Editions`), with the one test that builds it. `DecisionProbe` is not in this list: the core calls it on 32 lines.
   It is a hook to move into `spi` (item 1), or to delete together with its calls if the probe is no longer run, which
   is a decision of its own.

### Leave alone

- **The 62 or so edition-serving catalog functions.** They are the design working: the type-checker turns each
  edition-dependent construct into an ordinary typed call, and these are those calls.
- **The parser's grammar level.** A parser that reads three dialects of one grammar by a level is ordinary.
- **The `edge` folder's place inside `core/`.** The three-folders ruling put it there; moving it would be moving for
  its own sake.
- **Rewriting the editions' rows in Pure.** No gain a reader would feel.

## What a contributor meets

- **The authoritative spec names files that are not there.** `AGENTS.md` calls `core/README.md` the authoritative
  spec. Its folder layout (lines 75 to 222) names 85 `.java` files, of which 31 are found nowhere in the core's main
  code (the fact-check's count; a sweep, counting another way, had 92 and 36). Five of the missing, confirmed:
  `BuiltinRegistry`, `ElementCompiler`, `Dependencies`, `TypedMapping`, `NativeChecker`. It also names `Sqlite.java`
  where the file is `SQLite.java`. `docs/pipeline-architecture.md` and `docs/frontend-architecture.md` open with
  banners saying they were written against the legacy tree.
- **Comments carry history.** 22% of the core's main code is comment lines (85,257 of 385,943). About 8,300 of them
  carry a date, a person, a program label or was-and-moved wording; the true number of history lines is higher, since
  a history paragraph of several lines is counted only on the lines that match. The rule is the next section.
- **Guards pin counts more than structure.** 55 test files are named `*LedgerTest`, `*GuardTest` or `*CensusTest`; 61
  carry `@Tag("guardrail")` (26,343 lines); `ArchitectureTest` is 3,383 lines and 97 tests.
- **Invariant 3 is not held by the dialects:** 114 `default ->` arms in `sql/dialect`, 58 of which throw on the same
  line. The other 56 were not read one by one; some delegate to a base renderer, which is the pattern the invariant
  forbids.
- **Invariant 4 is not held everywhere:** `resolver/GraphEmission.java:1463-1465` catches `RuntimeException` and
  returns null. Other broad catches carry on in their own ways: `resolver/GraphEmission.java:1596` (`return n;`),
  `:1741` (falls through), `:2333` (`aj = null;`), `resolver/ClassSources.java:876` (skips the subclass),
  `lineage/ScanRelations.java:2653` (`return Optional.empty();`), `compiler/spec/StaticFold.java:479`. The core's main
  code has 281 lines with `orElse(null)` and 169 with `getOrDefault(` (many will be legitimate; none was classified).
- **Everything is public.** `planner` has 30 public types and 2 package-private; `sql` 29 and 0; `compiler.spec.typed`
  108 and 1 (a sweep's counts). There is no `module-info.java`, so every wall is a test, never the compiler.
- **The documents are many:** 422 files and 45 folders at the top of `docs/`, 3,176 files under it.

## Comments: the proposal, and the user's ruling

The user's question, 2026-12-10: "Are you suggesting taking all the comments out from code? Honestly I would love that
and put agents.md to stop doing that - or different suggestion".

**Ruled the same day.** Offered this suggestion or no comments at all, the user chose: "Yours - history out, three
kinds kept". The rule is `docs/decisions/comment-rule.md`, in brief in `AGENTS.md`.

**The suggestion: no comment by default, and never history.** Not every comment out. Three kinds of comment earn their
place, because the code cannot say them:

1. **A contract:** what a type or member promises to a caller or an implementer in another package. An extension point
   needs one.
2. **A reason the code cannot show:** a constraint, a database's behaviour, an invariant held somewhere else.
3. **A name:** the rule, ruling or register row that makes the code deliberately the way it is.

**Never in a comment:** a date; a person or a quote; a program, step, pull request, branch or commit; what the code
was, where it moved from, or that something was deleted; a note standing where deleted code was; a measurement; a
restatement of the next line. All of that is history. Its homes exist already: the commit message, `docs/decisions/`,
`docs/register/` and `docs/records/`; `git blame` gives the date and the commit for any line.

*Test:* would the comment still be true, and still be needed, by a reader who knows nothing of how the code got here?

**One exception:** the dated notes the guard-files rule requires on a pin, a ceiling or an allowlist entry
(`tools/guards/shrink_only.py` checks for them). They stay until that check reads its notes from somewhere else.

### An example

`core/src/main/java/com/legend/planner/ProgramKinds.java` is the planner's extension point for the test runner, 78
lines. One member's comment today:

> Whether the program's target is its OWN, a test body's (R17 C6): no setup and no product data on it -- the program's
> own steps seed it, and any statement may read the process's catalog -- and its session answers the same on every run
> (the dialect's repeatable session statements, G10: `Targets#repeatable`). False, the query door's: the runtime's
> target with its declared setup, or the catalog's, the model's registration its acquisition load. Asked where the
> planner read the program's door until step 9's S9 (2026-11-30).

Under the rule (an illustration, not a reviewed rewrite):

> True when the program owns its target: the target carries no setup and no product data, the program's own steps seed
> it, and its session answers the same on every run (`Targets#repeatable`). False for a product query, whose target is
> the runtime's, with its declared setup.

The same file holds two comment blocks for members that no longer exist (`answersAsATest`, `afterInlining`), each
saying when and by which step it was deleted. Under the rule both go; the commits that deleted them say it.

### How it would be held

- **The rule, in `AGENTS.md`,** so no session adds more. Its ruling is `docs/decisions/comment-rule.md`.
- **A check on a change's added lines,** not built, and its own step on the user's word: an added comment line in
  main code that holds a date, "the user", a pull request number or a commit hash fails. It judges only what a change
  adds, by the merge-base, as `tools/guards/shrink_only.py` does, so it needs no ledger and no pin, and old lines do
  not fail it.

### How the existing comments would be cleaned

- **Not in one sweep now.** 26 pull requests were open when this was read (28 at the audit), and PR #163 alone
  touches 130 files; a rewrite of every file's comments would conflict with all of them.
- **A package at a time, in comments-only commits,** when no open pull request touches the package. The extension
  points and the most-read files first. `spi` can go now: no open pull request touches it. `planner` and
  `compiler/spec/edition` wait for the open pull requests that touch them (read at the audit, from each one's file
  list): #163 (6 files of the one and 3 of the other), #147 (a draft; 7 and 6), #113 (1 planner file) and #204 (a
  draft; at least 6 planner files).
- **Proof that a commit changed comments only:** each file's code, with comments stripped and whitespace normalised
  outside string literals and text blocks, is the same before and after. The guards' own stripper
  (`core/src/test/java/com/legend/JavaText.java`, `code`) replaces a comment with spaces of its length, so its output
  is compared after normalising whitespace. Compiled classes are not byte-identical, because line numbers move.
- **What a comments-only commit can fail in the guards.** Many source guards strip comments before they read code, but
  not all. Found by the fact-check, each confirmed in the guard's source:
  - **Exact line counts with comments in.** `OneEqualityLedgerTest` pins the lines of the code that compares
    (`LINES = 13_857`, `DOORS_RULES_LINES = 314`, and four files by name) with `assertEquals`: shorter fails until the
    pin is lowered in the same commit. It counts 30 main files, two of them in `planner` (`RootComparison`,
    `SidePlanner`). Its pins move up only on the user's word, so a rewrite there must not add a line.
  - **A comment that must be there.** `ErrorShapeGuardrailTest.noUndocumentedEmptyCatch` fails an empty catch body
    that has no comment. By the fact-check's simulation 21 catch bodies hold nothing but a comment (16 in the core).
    Such a comment is a reason the code cannot show: it is rewritten, never deleted.
  - **A pin met by a javadoc line.** `FallbackLedgerTest`'s row `MissProbe.java, 1` is met only by a line of that
    file's javadoc (`normalizer/MissProbe.java:39`).
  - **An anchor on a comment's text.** `ParkedWorkLedgerTest`'s PARK-39 matches a comment in
    `MappingFromProtocol.java`; it is the only one of that ledger's 28 anchors that does.
  - **Generated files.** `builtin/DynaFn.java` and `compiler/CoreImports.java` are written whole by generators,
    comments included, and held by diff tests; `builtin/Pure.java` carries one marker comment its generator looks for
    by its exact text. Their comments change in the generators (`spec/src/gen/java/com/legend/generators`).
  - **A comment the shrink-only check demands.** `tools/guards/shrink_only.py` fails any change to its own text
    that adds no comment holding a date (`OWN_FILES`, `own_files_moved`): the two scripts, the targets that name it in
    `tools/guards/BUILD.bazel`, the `shrink-only` and `green` jobs of `.github/workflows/gate.yml`, and the lines
    that name it in `gates/BUILD.bazel` with their comment blocks. A comment reworded there needs that dated note
    (found by the independent audit, by calling `own_files_moved` on the real files).
  - **A person's words a ledger demands.** A pin of `OneEqualityLedgerTest` or `OneSeamLedgerTest` goes up only with
    the user's word quoted beside it (`OneEqualityLedgerTest.java:29-30`).
  - **Comments that are not prose.** A licence header (715 of the core's 1,071 main files open with a copyright
    line and an SPDX line) and a comment a tool reads (`# noqa`, a shebang, `shellcheck disable`, `# type: ignore`,
    `@ts-expect-error`, `eslint-disable`). The stripped-code proof does not see their loss, so a clean-up's diff is
    read for them (the audit's counts).
  - **Safe:** `CodeShapeGuardrailTest` counts lines with comments in, against upper limits only.
  - Not examined: the TypeScript guards under `tools/guards`, the Python guards other than `shrink_only.py`, and
    spec's census tests.

## The order of work

1. **The differential guard** (thread 1, step 1): a number, no behaviour changed.
2. **The cheap work a contributor feels:** `core/README.md` made true, the comment rule, the `spi` package and its one
   rule (thread 2, item 1), the deletions (thread 2, item 4).
3. **The assert in the core,** with the matcher extension (thread 1, steps 2 to 4; thread 2, item 2). The user's
   decision, once step 1's number is in.
4. **Walls replace ledgers** (thread 1, step 5), and the placement pass named as the product's (thread 2, item 3).

## What was not done or not read

- No build and no test was run. Nothing here is a claim that anything is green or red.
- PR #163 ("Landing train 1: the backfill fixes, the placement pass, the goal-2 deletions") was read by its title and
  its numbers only (130 files; it raises the contract pins by 4 and the test-only doors from 255 to 259), not its
  branch. Its description cites "Goal 1, invariant 1.3" and "Goal 2, invariant 2.4/2.5"; that numbering was not found
  on `main`. Some of thread 2's "what is left" may already be answered there.
- The 56 `default ->` arms that do not throw on their own line, the `orElse(null)` and `getOrDefault(` sites, and the
  63 grammar-level branches were counted, not classified.
- The grouping of the test planner by concern is this session's reading of file names, not a measurement of calls.
- The census numbers (788, 423, 0) are the census's own, measured on 2026-12-06, not re-run.

## The fact-check

An independent reader, given this page and the repository and not the author's reasoning, re-measured its claims
against the source (reading only). What it changed here:

- **Wrong, now corrected:** the claim that source guards do not see a comments-only change (five kinds of guard do,
  listed under "Comments"); `DecisionProbe` as "no caller" (the core calls it on 32 lines); three of the eight README
  names (`Executor` and `Connector` are not named as files there; `Sqlite` differs by case only); the list of core
  types "only the test runner implements" (`ProgramKinds`, `ProgramSink` and `SqlRewriter` have core implementations
  too); `Literals.joined` placed in the test runner (it is the core's).
- **Numbers that did not reproduce, now re-counted:** the SQL constructions in `CanonWrapSql` and `HostSideBatch` (63
  and 35 became 62 and 21 lines), `orElse(null)` and `getOrDefault(` (274 and 101 became 281 and 169), the README's
  missing files (92 and 36 became 85 and 31), the top of `docs/` (422 is files alone).
- **A quote given to the wrong file:** the sentence about asserts quoted `AGENTS.md`'s brief as the ruling's words;
  the ruling's own words are quoted now.
- **Reproduced as written:** the module and package sizes, the comment-line counts, every pin, the door-parity
  counts, the hook counts, the edition grep, the census numbers, the `default ->` counts, the guard-file counts.
- **Not checkable by it:** the user's quoted words (from the conversation), the grouping of the test planner by
  concern, and "no guard plans a side through the product's entry", which rests on a search of guard names.

## How each number was measured

All at `8348b1f9`, from the repository root.

| Number | How |
|---|---|
| Main-code sizes: core 1,071 files and 385,943 lines; test-runner 110 and 28,117; compatibility 32 and 8,051 | `find <module> -path '*/src/main/java/*' -name '*.java'`, then `wc -l` |
| Package sizes: `planner` 33 files, 8,940 lines; `testplan` 47, 16,563; `testexec` 29, 5,894; `edge` 39, 8,428; `compiler/spec/edition` 9, 873; `spi` 3, 64 | the same, per folder |
| Comment lines: core 85,257 (4,968 with a date), test-runner 7,191 (978), compatibility 1,850 (219) | an `awk` pass over main code counting lines that start with `//`, or lie in a `/* */` block; a date is `20dd-dd-dd` |
| History in core's comments: 4,968 lines with a date; 891 naming the user, the orchestrator, a review or an audit; 927 with deleted, retired, moved, renamed, "until then", "no longer" or "used to"; 4,118 with a program label (step 9, piece 2, B12, C07); 8,265 with any of the four | the same pass, one `awk` expression each: `the user\|the orchestrator\|the review\|the audit`; `(^\|[^a-z])(deleted\|retired\|moved\|renamed\|until then\|was the\|no longer\|formerly\|used to)([^a-z]\|$)`; `(step\|piece\|brief\|census\|build\|batch\|leg\|phase\|stage\|item\|round) [0-9]+\|[^A-Za-z](B\|C\|L\|M\|R\|S\|E\|T\|P)[0-9]+[a-z]?[^A-Za-z0-9]`. Rough in both directions: only the date count is exact, and the fact-check's variants gave a union between 8,607 and 9,187 |
| 33 of 54 targets visible to the test machinery | `grep -c '":test_machinery"' core/BUILD.bazel`; `grep -c '^legend_java_library(' core/BUILD.bazel` |
| `CONTRACT_MEMBERS = 1395`, `TEST_ONLY_DOORS = 255` | `compatibility/test-runner/src/test/java/com/legend/CoreContractLedgerTest.java:215`, `:286` |
| The scoreboard's seven pins | `OneSeamScoreboardTest.java:1555-1559`, `:1832`, `:1837` |
| 22 hook types, 93 call sites, 11 packages | `OneSeamLedgerTest.HOOK_CALL_SITES`: its `Map.entry("...", N)` rows up to `WHAT_AM_I`, comment lines skipped; the keys counted, the values summed, the packages listed |
| 149, 62 and 21 lines that construct a SQL node | `grep -cE 'new Sql[A-Z]\|new com\.legend\.sql\.'` on each file (lines, not occurrences) |
| 32 code lines calling `DecisionProbe` in 9 core files | `grep -rnE '\bDecisionProbe\.' core/src/main/java`, without `DecisionProbe.java` and comment lines |
| 42 and 4 files that subclass `SqlRewriter` | `grep -rlE 'extends (com\.legend\.sql\.)?SqlRewriter'` over the core's main code, then the test runner's and compatibility's |
| 281 and 169 lines with `orElse(null)` and `getOrDefault(` | `grep -rc` over `core/src/main/java`, summed |
| `NativeFn.Verdict` on 35 lines | a grep of `testplan/AssertVerdicts.java` |
| 136 catalog groups, 62 named for an edition's answer | a grep of `AT_LEGEND_LITE_` in `builtin/Pure.java`, then of the four namings |
| 114 `default ->` arms, 58 throwing | `grep -c 'default ->'` under `sql/dialect`; then those with `throw` on the same line |
| 55 guard files by name; 61 tagged; 26,343 lines; `ArchitectureTest` 3,383 lines and 97 tests | `find` by name; a grep of `@Tag("guardrail")`; `wc -l`; a count of `@Test` |
| 422 files and 45 folders at the top of `docs/`; 3,176 files under it | `find docs -maxdepth 1 -type f`; `find docs -mindepth 1 -maxdepth 1 -type d`; `find docs -type f` |
| 26 open pull requests (27 with this page's own, #203); PR #163's 130 files | `gh api repos/neems2/legend-lite/pulls`, read on 2026-12-10 |
| Numbers a sweep reported and this session did not re-count | the 63 grammar-level sites and the public-type counts (both since reproduced by the fact-check); the grouping of the test planner by concern (9,872, 4,343, 1,990, 358: file names read by eye, summing to the package's 16,563) |
