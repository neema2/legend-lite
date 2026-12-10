# The relational corpus on DuckDB: why it took nine minutes, and what was done (2026-11-29)

*The user, 2026-11-29, on hearing the DuckDB corpus described as slow: "Should take no more than 5 min ... That's way
more concerning than the failing test"; then: "Take it now on own branch and look at the json why are we writing to
json and reading it back? We had a tenet that in single pipeline that would be all in memory so I don't know when we
broke that". Branch `claude/system-store-once`, from `claude/compat-b3-nufdlk` at `ec4e388b`.*

> **Carried to `main`'s line on 2026-12-01 (branch `claude/stoic-mayer-mib9wi`), in part.** Carried: the four planning
> fixes ("Repeated work in lite's own planning" and "The trial lowering behind the class types" below: commits
> 05fe4153, 012a8394, e8bc2d40, b3750918) and the ledger pin they lowered. NOT carried: fix 1 below (the catalog's
> turn left open for the next run), which this branch's own later commits deleted, and fix 2 (the test door's JSON
> round trip as a gate), which `main` closed the other way: step 9 made every test plan run from its JSON copy. The
> corpus's catalog cost is answered on that branch by a preload instead (`docs/records/corpus-catalog-preload-2026-12-01.md`).

## What was measured

A 4-core cloud container, one lane at a time, nothing else running. 2,613 tests.

| Run | DuckDB lane | H2 lane |
|---|---|---|
| The repository's own record (docs/GATES.md, October, run alone on the machine of that day) | 77 s | 82 s |
| Every run of this session before the fix (with other work running) | 573 to 635 s | 182 to 197 s |
| Alone on a quiet machine, before the fix | 533 s | not run |
| **After fix 1 (the model's rows kept), the on-demand runner** | **172 s** | not run |
| After fix 2 as well, the gate off (the on-demand runner) | **114 s** | not run |
| **After both, the real lane** (the gate on; DuckDB's also runs the read-back plan) | **180 s** | **139 s** |

The fail and pass counts did not move: DuckDB 2,280 pass, 277 fail, 7 skipped before and after; H2 2,140 pass, 422
fail, 7 skipped, as this branch's base records. The catalog's statements on DuckDB went from 9,746 to 157.

## Where the nine minutes went (a flight recording of the 533 s run)

| Share | What |
|---|---|
| 61% | inside DuckDB executing statements; 88% of that in the step that delivers a load before a test body |
| 9% | writing each test body's plan to JSON and reading it back |
| 6% | SHA-256 of plan content read back |
| 2% | decoding a load's statements out of the plan |
| about 15% | lite itself: type-checking, planning, lowering, SQL text |
| about 1% | the replay referee and its H2 |
| 0% | the row-order pass |

By test: 226 tests took a second or more each and 437 s together, 82% of the run; the median test took 19 ms. They
are the tests that read the model itself (lineage, `mapping::relation`, test data generation, type inference, the
Postgres model translation, the relational mapper). The run's own count: 224 tests sent the catalog 9,746 statements.

## The two causes

**1. The model's rows were registered again for every test that read them.** The process's catalog holds the
platform's rows once. A run that reads the metamodel adds its MODEL's rows inside a transaction and rolls them back
when it ends (`exec.SystemDatabase`: a run's turn). The corpus is one model, so 224 tests inserted the same rows and
rolled them back, about 43 statements and 1.5 to 2 seconds each on DuckDB. H2 does the same inserts far faster,
which is why its lane was three minutes.

**2. The test planner wrote every plan to JSON and read it back.** The plan and result model the user ratified on
2026-10-18 says (section 6, Q1): "No plan JSON on the in-process path. The record is made and run; JSON is rendered
only when a caller asks for the plan itself (the plan endpoints, a test's pin, the round-trip gate)." Goal G11
(2026-11-07) asks for a proof that every plan survives its JSON. On the product's query door that proof is a gate, a
property every JUnit test JVM sets. On the test door it was built as a step: `TestPlanner.plan` called
`TestPlanJson.requireRoundTrip` for every plan, whoever asked. The plan that ran was still the one in memory. The
DuckDB corpus lane also sets a flag to run the copy read back, so it wrote and read every plan twice. For the 224
tests above the model's rows ride inside the plan, so each check serialised them, parsed them and hashed them again.

## What was done

1. **The catalog leaves a run's turn open for the next run that names the same registrations**
   (`SystemDatabase.leases(Set)`). A test plan says which registrations it makes
   (`TestPlan.catalogRegistrations`: its loads on the system database, by their identities, which are their
   content's). Where a run ends with exactly those in place, the transaction is not rolled back; the next run that
   names exactly the same ones reads the rows where they are, and its registration steps send nothing. A run that
   names others, or none, or does not say (a product query), rolls the open turn back before its own begins, as every
   run did. A statement that fails in a turn already rolls it back at once and forgets what was registered, so a turn
   is left open only where the session's memo still holds exactly what the run named.
   Tests: `exec/CatalogKeptTurnTest` (the same model's next body sends the catalog nothing; another model's starts
   from the platform's rows; a body that fails leaves nothing the next could misread).
2. **The test door's round trip is a gate** (`TestPlanner.roundTripGate`): the same property the product's query door
   reads, on in every JUnit test JVM (as before) and now named in the corpus's passes' own flags, off in a product
   process. The lane that runs the read-back copy does one write and one read (`TestPlanJson.readBack`).

## What dominates now (a flight recording of the lane with both fixes and the gate off: 114 s, 135 s recorded)

| Share | What |
|---|---|
| 43% | the test planner planning each body: type-checking, resolving, lowering, writing SQL -- spread over many methods, none above 4% |
| 29% | inside DuckDB: 14% the packages' own setup scripts, 5% the tests' queries, 4% detaching each test's workspace, the rest small |
| 5% | the replay referee |
| 4% | the test-body door |
| 3% | building the corpus's model |
| under 1% | plan JSON |
| none | hashing |

The hash asked about ("What's the hashing of the plan too?") was the data a plan carries -- here the model's rows --
re-checked against its digest each time a plan was READ from JSON; with no JSON read it is gone. A load's own
identity is still checked when it is about to run, over its steps and each data text's digest, not the data; and the
planner digests the model's rows once per model, not per plan (`SystemCatalog.seeds`).

## Repeated work in lite's own planning (the user, 2026-11-29: "Can you check if there are hotspots or bad algos in the lite 43%")

Read from the recording of the 114 s lane. The user's rule for what follows: "Don't memoize without first checking
if bad algo - I don't want caches hiding bad code"; then, of the last four below, "Fix those four by changing the
algorithm, then re-profile". Samples are of about 5,600 Java samples a run (10 ms each).

| What | What it did | What it does now | Before | After |
|---|---|---|---|---|
| The cross-store check (`planner.CrossStoreGuard.check`) | walked the includes of every store the runtime binds before it looked at the statement, for every statement | reads the statement's stores first; walks includes only where a store it reads is not bound by name | 503 | 13 |
| The order of a pipeline's step joins (`resolver.SlotOrder`) | on every round of the placement, re-read every pending step's dependencies, one walk of its join condition per sibling | reads each step's dependencies once, before the placement, in one walk (`Pipelines.aliasesReadOn`) | 144 | 12 |
| A statement's seed key (`testplan.Seeds.Sources`) | held its runtimes' whole definitions and their connections', built and hashed for every statement | a runtime is its name: the key is one program's, and a program is planned over one model | 177 | 23 |
| A body's facts (`planner.ProgramFacts.of`) | to learn whether a statement carries inline CSV, read a whole execution context: ten walks of the statement | asks for the CSV alone (`ExecutionContext.Reader.csvSetups`): one walk | 236 | 63 |
| Lets against writes (`resolver.StagedRows.refuseLetsTheWritesChange`) | every read of a let asked every statement between the let and the read whether it wrote | keeps only the statements that write (most bodies have none); a let is held against each once | 71 | 15 |

Two things tried and taken back the same day (the user: "Did we do the right thing for slotorder or just bc I
asked?"): a topological sort with a priority queue in place of `SlotOrder`'s placement loop, and a by-name index of
a body's lets in place of the scan (`Lets.bound`). With the dependencies read once the loop costs nothing that can be
measured and reads as the rule it implements; with one walk where there were ten, the scan is about a tenth of what
it was, and the index was a second implementation of the lookup's rule. Neither was a cache; both were more code
than the problem asked for.

One failing test reports another reason since the facts ask for the CSV alone:
`meta::relational::tests::postProcessor::testPostProcessTransformJoinOp` was refused by the context read ("hook shape
is not a replaceTables lambda") and is now refused later ("walled body sqlQueryToString"). It fails on both rosters
as before; the pass list and every side report of the DuckDB lane are identical.

**The lane now, no profiler, the machine otherwise idle, two runs: 109 s and 102 s** (2,280 pass, 277 fail, 7
skipped, every failure's message the same in both).

## What the 105 s are (a recording with full stacks, 107 s; and two temporary counters, never committed)

A correction to the shares above this section: they counted samples, and the recorder takes a Java sample every 10 ms
and a native one every 20 ms, so time inside DuckDB was under-weighted by half. By time:

| Seconds | What |
|---|---|
| 23 | inside DuckDB for the tests' own bodies (preparing statements 10, executing 13) |
| 22 | inside DuckDB running the packages' setups: once for each of the 313 packages (and again for a test that seeds inline data and takes a workspace of its own), 124,244 statements in all, about 0.18 ms each |
| 1.5 | opening and detaching workspaces |
| 29 | lite planning the tests' own bodies: 22 of it the asserts' sides, 7 the statements |
| 6 | lite planning those setups, the same programs planned again for each package |
| 4 | building the corpus's model, once |
| 3.5 | running the bodies, Java side: sending, reading rows, judging, the referee |
| 3.5 | the runner and the harness |
| 2.5 | typing the bodies; stating their facts before the plan |

The 35 s of planning, by the innermost piece at work:

| Seconds | Piece | What was found |
|---|---|---|
| 8 | the inliner | **Lets reduced again for every statement and every assert side.** A program is planned statement by statement, and each one hands the inliner every `let` before it (`ProductStatements.inline`, `BodyPlanner.inlinedSide`). Counted: 174,787 inlinings reduced 237,105 lets; 5.4 s went to the lets before the statement and 5.4 s to the statements themselves (these include what the inliner calls). A setup of 300 `executeInDb` statements under one `let connection` reduces that let 300 times. |
| 7 | the store resolver | No one method stands out (the largest is 3% of it): many small walks. What repeats is above it: each assert side that reads a frame resolves the frame's whole query again (`BodyPlanner.resolvedToExecute`, 60% of the resolver's time), and a resolver is made per resolution, so a class's source is built again each time (`ClassSources.build`, 2.5 s, 1.4 s of it type-checking the mapping's functions). |
| 7.7 | lowering, of which 3.1 the SQL type of a class | **A class's SQL type is unfolded through every nested class, each time it is asked.** Counted: 1,055,706 asks, 37.6 million nodes built. Three metamodel classes are 92% of them: `Database` 751 asks of 25,024 nodes each, `Schema` 2,303 of 4,792, `Mapping` 1,375 of 3,566. Two thirds of the asks are a statement's root (`Lowerer.scalarRoot`, for the answer's label and one comparison with JSON), a third a constructed instance's slots. The rest of lowering is flat. |
| 3.5 | writing SQL | flat |
| 3.4 | type-checking function bodies | **Once per query, not once per model**: a `SpecCompiler` and its memo are made per typed query, so every test types the helpers and mapping functions it reaches again. Half is asked by the facts' effect scan, half by the resolver's class sources. |
| 4.4 | the edge's SQL text asserts | planning legend-engine's SQL text for an assert that compares it: edge work, flat |
| 2.1 | a body's facts | stated twice per test (the runner's, then the plan's) |

Small, local: `TypedNewInstance.children()` copies its list on every call (0.7 s across every tree walk);
`LiteralUnroll.is` looks a function up in lists (0.6 s); `UserCallInliner.liveArms` scans every class's ancestors
per arm (0.5 s); `Compiler.executesOn` re-reads all of a runtime's bindings per statement (0.4 s);
`Pipelines.closeOverConditions` has the shape `SlotOrder` had (a handful of samples).

CORRECTION, the same day: an earlier wording of the two setup rows said "for each test". Setups run once per
package; the first test of a package costs 141 ms on average, the others 25 ms. Nothing new was found inside DuckDB,
and nothing in the lane's own records says this part regressed.

## The trial lowering behind the class types (fixed), and two caches tried and taken back

A second recording, with full stacks, showed where the class-type unfolding was asked from: 292 of its 309 samples
stood inside `lowering.SeedableLets`, a trial lowering that asks "can this let seed?" by lowering each let whole with
a new `Lowerer`, throwing the tree away and reading any failure as "no". The statements' road hands it only the lets a
statement still reads (`ProductStatements.seeded`, its reasons written there); the assert sides' road handed it every
let of the test's body (`BodyPlanner.lowerAndPrepare`, `RootComparison.asking`). So each let was lowered on trial for
every side, read by it or not, and a let holding a `Database` or a `Schema` walked 25,024 or 4,792 nodes of class
layouts to be told the class has no SQL type (`TableAlias`, deep inside, has none), 3,100 times a run.

What was done first, and reverted: the unfolded type held with the model, then the refusal held too (commits
8db7ad405 and e480132d1, reverted by 571e94f34). The user: "Did you cache the refusal? Didn't we explicitly say not to
cache?" Both were caches over the trial lowering, and the second was written after it had been found.

What was done instead (the user, asked whether it was structural: "Do it"): the assert sides' two call sites call
`ProductStatements.seeded`, the statements' own rule. Nothing in the inliner, or in how a let is reduced, changed.

| Samples of about 5,000 | Before | After |
|---|---|---|
| the trial lowering | 368 | 1 |
| the class-type unfolding | 309 | 6 |
| all lowering | 773 | 376 |
| planning the asserts' sides | 2,187 | 1,809 |

**The lane, no profiler, nothing else on the machine: 102 s, 98 s, 98 s** (before it, the same day: 109, 102, 110,
106). 2,280 pass and 277 fail in every run, every failure's message and every side report of the lane the same as
before the fix.

The trial lowering itself stands for a let a side does read: it lowers the value twice where the answer is yes and
uses a failure as the answer where it is no.

## What is not done

- The plan still carries the model's rows inline, so where the gate is on each such plan is still written and read
  with them. Carrying large content by its digest alone, shared between plans, is the "data in the plan" design's own
  rule ("never large rows") and would take most of what is left.
- The hash of content read back is still computed for every plan read.
- When the lane went from 77 s to nine minutes was not established: no older commit was timed.
- Nothing in the section above is fixed: it is what was measured, for the user to choose from.
