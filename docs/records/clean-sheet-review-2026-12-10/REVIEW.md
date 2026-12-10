# A clean-sheet review: tests that test the product, and the doors and editions (2026-12-10)

*Asked for by the user on 2026-12-10: "I would really like to take a clean sheet look at two related pieces of work
with fresh eyes and see if there is useful and important work to be done across both", the two being "tests actually
test the real product" and "the door/edition backwards compatibility work", with the aim of "a very rock solid core for
lite that we can be proud of and stand behind and get other humans and agents to sanely contribute to in the right
layers and architecture". Written down on the user's word of the same day: "Yes let's write this all down somewhere
durable for sure".*

**What this page is.** One session's review, read from the code at `8348b1f9` (`main` after PR #201). It is a
**direction, not rulings**: the only thing the user has ruled is that it be written down. Each recommendation becomes
work only on the user's word.

**How it was made.** By reading: greps, counts and three read-only sweeps by subagents, spot-checked. **No build and no
test was run.** Every number is a count of the source at that commit; "How each number was measured", at the end, gives
the command or the file for each, and says which numbers a sweep reported and this session did not re-count.

## The short version

1. **Both threads are one problem.** The core has no single enforced answer to "who may reach into the core, and
   through what". The test runner reaches in at 33 of the core's 54 library targets and builds verdict SQL itself;
   compatibility reaches in through 22 hook types at 93 call sites. Both are held by counts that only shrink, which
   tells a contributor "you changed a number" and never "you crossed a line".
2. **The tests thread has real, important work left.** The ruling "asserts are a product feature" is not yet the code:
   the test runner assembles an assert's meaning and writes its SQL, in a planner nearly twice the size of the
   product's. Nothing measures where the two planners agree.
3. **The edition and door design is right and nearly finished.** It needs a named extension package, two typed nodes
   replaced, and a few deletions. Most of it should be left alone.
4. **What a contributor meets needs the cheapest work and gives the most back:** the core's README names files that do
   not exist, comments carry the history of the code in place of its contract, and invariants 3 and 4 are not held by
   the code they govern.

## Thread 1: tests that test the real product

### Where it stands

| Fact | Where |
|---|---|
| The product's door refuses an assert: `ASSERT("an assert", "asserts are a test's")`, one of seven `TestOnly` kinds (effect, inline seeds, another runtime's seeds, a let-bound execute, assertError, assert, raw SQL) | `core/.../planner/QueryDoor.java` |
| The core does type an assert inside a function body, as a raising guard: `case "assertEquals" -> new Guard(Calls.platform("equal", condIn), RaiseKind.ASSERT_TRUE)` | `core/.../compiler/spec/LambdaBodies.java:125` |
| The catalog knows the assert family: `NativeFn.Verdict`, 20 members; it is read on 35 lines of the test planner's `AssertVerdicts` | `core/.../builtin/NativeFn.java`, `test-runner/.../testplan/AssertVerdicts.java` |
| The test planner is larger than the product's planner: 16,563 lines against 8,940 | `test-runner/.../testplan`, `core/.../planner` |
| Of the test planner, by concern (this session's grouping of file names): judging an assert 9,872 lines; classifying and driving a body 4,343; setup, seeds and effects 1,990; compatibility's classes 358 | `test-runner/.../testplan` |
| The test runner builds SQL trees itself: 149 constructions of a `sql` node in `VerdictSql.java`, 63 in `CanonWrapSql.java`, 35 in `HostSideBatch.java` | `test-runner/.../testplan` |
| A side of an assert is planned on the product's road only where `HostSides.writable` says so: its type is a primitive, a precision decimal, an enumeration or a relation, and it holds none of: instances or identity, an effect, a frame run, a message's literals joined, a print or a graph, `at`, lets | `test-runner/.../testplan/HostSides.java:199`, chosen at `:342` |
| The census of 2026-12-06 measured what that kept off the product's road: for "a print or a graph" alone, 788 corpus bodies and 423 PCT channel-B bodies in legend-pure's edition, 0 in lite's | `docs/records/test-vs-product-census-2026-12-06/CENSUS.md` |
| The core's contract with the test runner is a count: `CONTRACT_MEMBERS = 1395`, `TEST_ONLY_DOORS = 255` | `compatibility/test-runner/.../CoreContractLedgerTest.java:215`, `:286` |
| 33 of the core's 54 library targets are visible to the test machinery | `core/BUILD.bazel`, `package_group(name = "test_machinery")` |
| Core types that only the test runner implements: `ProgramKinds` (`testplan/TestKinds.java:64`), `GeneratorSplice.Generator`, `DecisionProbe` (`probe/Shadow`), `ProgramRunner.Callbacks` and `ProgramSink`, subclasses of `sql.SqlRewriter` | a sweep's report; `ProgramKinds` confirmed |
| Java in the test runner that still computes or pairs values: `HostJudgments.pairedOf` (a zip in Java, `:744-759`), `JsonKeyOrder`, `Literals.joined`, `HostSides.Fold`, `LiteralFold` | a sweep's report |
| The default judge mode is both judges (`ExecuteOptions.NONE` is `JudgeMode.BOTH`); compatibility records with the host judge alone | `test-runner/.../testdoor/ExecuteOptions.java` |
| No guard plans a test's side through the product's query entry and compares it with what the test plan sends. The door-parity guards compare a compatibility door's test plans with lite's test door's test plans (corpus on DuckDB: `bodies=2613 IDENTICAL=2357 UNEXPLAINED=73 DOOR_REFUSES=183`; PCT on DuckDB: `bodies=1249 IDENTICAL=1249`) | `compatibility/test-runner/.../doorparity/DoorParity.java`; a search of guard names |

### The gap, in one paragraph

The test runner and the product share the compiler, the lowering and exec. They do not share the planning of an
assert. The test planner decides what an assert means for each shape of side, decides which sides the product's road
may plan, and writes the verdict's SQL from `sql` nodes with its own hands. So a passing test proves that the test
planner's statement for this assert is right. It proves the product's answer only where the two planners would have
written the same statement, and nothing counts where that is. The ruling already says where the line should be: "the
core plans and computes an assert's condition and message like any query; the test runner decides pass or fail, words
the failure and throws" (`docs/decisions/asserts-are-a-product-feature.md`). The code has not caught up with it.

### Recommended work, in order

1. **A differential guard first.** For every assert side the product's door admits as a query, plan it through
   `Compiler.query(...).plan(...)` and compare the statement with the one the test plan sends for that side. Report
   three numbers by reason: identical, different, the product refuses. This is cheap, changes no behaviour, and its
   number says how large step 2 is. A report first; no new pin.
2. **Make an assert one thing in the core.** The type-checker gives each of the 20 assert functions one typed meaning,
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

### What is right

- **The edition stops at the type-checker's side of the pipeline.** No code line in `lowering`, `sql`, `exec`,
  `executionplan` or `result` reads `Edition`, `OutsideAStoreQuery`, `OfTheDatabase` or `Feature` (a grep, nothing
  found). The edge supplies the edition's rows through `ServiceLoader` (`EditionRows`); the edition package is 9 files
  and 873 lines.
- **The layers hold.** A sweep found no import against the pipeline's order among compiler, lowering, sql, dialect,
  resolver and exec, and nothing outside `edge` importing `edge`. Smaller edges exist and are worth knowing, not
  fixing now: `compiler.*` reaches `sql` (the typed tree holds a SQL node in `TypedTableSwap` and `TypedFrameRef`),
  `resolver` reaches `plan`, `normalizer` reaches `compiler.spec`, `builtin` reaches `parser` and `door`.
- **The finish line of the one-edition program reads zero in the core:** `OneEditionFinishLineTest.CORE_TO_GO = 0`
  (a sweep's report).

### What is left

| Fact | Where |
|---|---|
| Edition data is still read after the type-checker, in the placement pass: `OfTheDatabase.settle` (`planner/BodyPlanner.java:75`), `Feature.answered` (`:94-103`, `:175`), and reads in `resolver/ClassSources.java:245, 247`, `resolver/StoreResolver.java:3111`, `compiler/spec/UserCallInliner.java:255, 363, 420` | a sweep's report |
| One edition is written into a core class: `EditionRules.crossTypes(Edition.PURE)` | `core/.../compiler/spec/edition/OutsideAStoreQuery.java:63` |
| 22 hook types, 93 call sites, in 11 packages (`compiler.spec`, `compiler.spec.edition`, `compiler.spec.typed`, `error`, `result`, `server`, `test`, `testdatagen`, `testexec`, `testexecutionplan`, `testplan`) | `OneSeamLedgerTest.HOOK_CALL_SITES` |
| The scoreboard's pins: `RULED_TOTAL = 164`, `RAW_TOTAL = 318`, `METHOD_TOTAL = 315`, `COUNTED_TOTAL = 23`, `LAYER_TOTAL = 255`, `FLAG_DOOR_ROWS = 47`, `FLAG_DOORS_OF_KIND_FLAG = 8` | `OneSeamScoreboardTest` |
| Two nodes of the core's typed tree are built only by compatibility: `TypedJudgedAtEdge` (71 lines, built in `compat/SqlTextAtTheDoor`) and `TypedPrinted` (46 lines, built in `compat/UpstreamPrints`). The lowering reads both (`Lowerer`, `CollectionLanes`), and so do several `testplan` files | a grep for their constructors and readers |
| An API with no caller in main code: `new Editions(` outside `Editions.java`, 0; `.inEditions(`, 0. `DecisionProbe` has one implementation, the test runner's `probe/Shadow` | greps |
| The extension package is nearly empty: `com.legend.spi` holds 3 files and 64 lines (`SectionGrammar`, `SectionSource`, `ElementSink`); its javadoc calls it "the future legend-lite-spi artifact". The core's other `ServiceLoader` seams (`DriverCells`, `DatabaseConnector`, `MountProvider`, `DecisionProbe`, `EditionRows`) live in the packages that call them | `core/.../spi`; a grep for `ServiceLoader` |
| The catalog holds the edition-dependent meanings as ordinary functions: 136 `AT_LEGEND_LITE_*` groups in `builtin/Pure.java`, 62 of them named as-the-database, of-the-database, as-written or as-Pure | a grep |
| The parser reads three grammar levels (`LEGEND_PLATFORM`, `LEGEND_LITE`, `LEGEND_ENGINE`), branched at 63 sites | `GrammarLevel`; the site count is a sweep's |

### Worth doing

1. **One named extension package, and one rule.** Move the hook types into `com.legend.spi` and replace the count of
   call sites with a wall: *a type outside the core implements or extends a core type only if that type is in `spi`.*
   A contributor then reads one folder to learn what can be plugged into the core, and the one-seam ruling's "a hook
   type is added only on the user's word" becomes "a file is added to `spi` only on the user's word". This serves the
   test runner's reach-in (thread 1, step 5) as much as compatibility's.
2. **Replace `TypedJudgedAtEdge` and `TypedPrinted` with one neutral extension:** a matcher that the test runner
   applies to a typed side at an assert. The core's typed tree then holds no node whose name or only builder is the
   edge, and the lowering stops reading them. This belongs with thread 1's step 2, since both change what an assert's
   side is.
3. **Name the placement pass as the product's.** "Which database answers this, and may it?" is a product question.
   The pass should take its input as data settled by the type-checker and read no `Edition` and no `Feature`; the
   readers in the table above are the list to close.
4. **Delete what has no caller:** `Editions.byPackage`, `TypedQuery.inEditions`, and `DecisionProbe` if the probe is no
   longer run (check the tests' callers first; main code has none).

### Leave alone

- **The 62 or so edition-serving catalog functions.** They are the design working: the type-checker turns each
  edition-dependent construct into an ordinary typed call, and these are those calls.
- **The parser's grammar level.** A parser that reads three dialects of one grammar by a level is ordinary.
- **The `edge` folder's place inside `core/`.** The three-folders ruling put it there; moving it would be moving for
  its own sake.
- **Rewriting the editions' rows in Pure.** No gain a reader would feel.

## What a contributor meets

- **The authoritative spec names files that are not there.** `AGENTS.md` calls `core/README.md` the authoritative
  spec. A sweep found its folder layout names 92 files of which 36 are missing; this session confirmed eight of them
  missing (`BuiltinRegistry`, `ElementCompiler`, `Dependencies`, `TypedMapping`, `NativeChecker`, `Executor`,
  `Connector`, `Sqlite`). `docs/pipeline-architecture.md` and `docs/frontend-architecture.md` open with banners saying
  they were written against the legacy tree.
- **Comments carry history.** 22% of the core's main code is comment lines (85,257 of 385,943). About 8,300 of them
  carry a date, a person, a program label or was-and-moved wording; the true number of history lines is higher, since
  a history paragraph of several lines is counted only on the lines that match. The proposal is the next section.
- **Guards pin counts more than structure.** 55 test files are named `*LedgerTest`, `*GuardTest` or `*CensusTest`; 61
  carry `@Tag("guardrail")` (26,343 lines); `ArchitectureTest` is 3,383 lines and 97 tests.
- **Invariant 3 is not held by the dialects:** 114 `default ->` arms in `sql/dialect`, 58 of which throw on the same
  line. The other 56 were not read one by one; some delegate to a base renderer, which is the pattern the invariant
  forbids.
- **Invariant 4 is not held by the resolver:** `resolver/GraphEmission.java:1463` reads
  `catch (RuntimeException unresolvable) { return null; }`. A sweep reports the same shape at `GraphEmission.java:1596,
  1741, 2333`, `ClassSources.java:876`, `ScanRelations.java:2653` and `StaticFold.java:479`, and counts 274
  `orElse(null)` and 101 `getOrDefault(` in the core (many will be legitimate; none was classified).
- **Everything is public.** `planner` has 30 public types and 2 package-private; `sql` 29 and 0; `compiler.spec.typed`
  108 and 1 (a sweep's counts). There is no `module-info.java`, so every wall is a test, never the compiler.
- **The documents are many:** 422 files at the top of `docs/`, 3,176 under it.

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
- **A check on a change's added lines,** not built, and its own step on the user's word: an added comment line in main code that
  holds a date, "the user", a pull request number or a commit hash fails. It judges only what a change adds, by the
  merge-base, as `tools/guards/shrink_only.py` does, so it needs no ledger and no pin, and old lines do not fail it.

### How the existing comments would be cleaned

- **Not in one sweep now.** 26 pull requests are open, and PR #163 alone touches 130 files; a rewrite of every
  file's comments would conflict with all of them.
- **A package at a time, in comments-only commits,** when no open pull request touches the package. The extension
  points and the most-read files first: `planner`, `spi`, `compiler/spec/edition`, `QueryDoor`, `ProgramKinds`.
- **Proof that a commit changed comments only:** each file's code with comments stripped is the same before and after.
  The guards already have the stripper (`core/src/test/java/com/legend/JavaText.java`, `code`). Compiled classes are
  not byte-identical, because line numbers move.
- **What a comment clean-up can touch in the guards** (checked for this page): the source guards strip comments before
  they read code (`JavaText.code`, `uncommented`, `replaceAll("//.*", "")`), so they do not see the change.
  `CodeShapeGuardrailTest` counts lines with comments in, against upper limits only, so shorter is safe. One anchor of
  `ParkedWorkLedgerTest` (PARK-39) matches a comment's text in `MappingFromProtocol.java` and would need a new anchor.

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

## How each number was measured

All at `8348b1f9`, from the repository root.

| Number | How |
|---|---|
| Main-code sizes: core 1,071 files and 385,943 lines; test-runner 110 and 28,117; compatibility 32 and 8,051 | `find <module> -path '*/src/main/java/*' -name '*.java'`, then `wc -l` |
| Package sizes: `planner` 33 files, 8,940 lines; `testplan` 47, 16,563; `testexec` 29, 5,894; `edge` 39, 8,428; `compiler/spec/edition` 9, 873; `spi` 3, 64 | the same, per folder |
| Comment lines: core 85,257 (4,968 with a date), test-runner 7,191 (978), compatibility 1,850 (219) | an `awk` pass over main code counting lines that start with `//`, or lie in a `/* */` block; a date is `20dd-dd-dd` |
| History in core's comments: 4,968 lines with a date; 891 naming the user, the orchestrator, a review or an audit; 927 with deleted, retired, moved, renamed, "until then", "no longer" or "used to"; 4,118 with a program label (step 9, piece 2, B12, C07); 8,265 with any of the four | the same pass, with one regular expression each; rough in both directions |
| 33 of 54 targets visible to the test machinery | `grep -c '":test_machinery"' core/BUILD.bazel`; `grep -c '^legend_java_library(' core/BUILD.bazel` |
| `CONTRACT_MEMBERS = 1395`, `TEST_ONLY_DOORS = 255` | `compatibility/test-runner/src/test/java/com/legend/CoreContractLedgerTest.java:215`, `:286` |
| The scoreboard's seven pins | `OneSeamScoreboardTest.java:1555-1559`, `:1832`, `:1837` |
| 22 hook types, 93 call sites, 11 packages | `OneSeamLedgerTest.HOOK_CALL_SITES`: its `Map.entry("...", N)` rows up to `WHAT_AM_I`, comment lines skipped; the keys counted, the values summed, the packages listed |
| 149, 63 and 35 SQL constructions | `grep -cE 'new Sql[A-Z]\|new com\.legend\.sql\.'` on each file (a broader pattern gives 234 for `VerdictSql.java`) |
| `NativeFn.Verdict` on 35 lines | a grep of `testplan/AssertVerdicts.java` |
| 136 catalog groups, 62 named for an edition's answer | a grep of `AT_LEGEND_LITE_` in `builtin/Pure.java`, then of the four namings |
| 114 `default ->` arms, 58 throwing | `grep -c 'default ->'` under `sql/dialect`; then those with `throw` on the same line |
| 55 guard files by name; 61 tagged; 26,343 lines; `ArchitectureTest` 3,383 lines and 97 tests | `find` by name; a grep of `@Tag("guardrail")`; `wc -l`; a count of `@Test` |
| 422 and 3,176 documents | `ls docs \| wc -l`; `find docs -type f \| wc -l` |
| The open pull requests | `gh api repos/neems2/legend-lite/pulls`, read on 2026-12-10 |
