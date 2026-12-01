# The relational corpus's catalog preload (2026-12-01)

*Branch `claude/stoic-mayer-mib9wi`. The user's words, this session: "We want to fix the legend lite rcorpus test run to
be much faster it used to be 77 seconds and now it's 10 min"; after a long design discussion that kept growing: "Trying
to solve for too many things at once ... Only optimize for this use case ONLY" (the corpus: one model, used by every
test), then "Fastest and most simple", "Without adding more checks in the executor which we want to stay dumb as
possible, how can we get better guarantees on preloading", and, of the result: "I like this a lot", "Let's do it".*

## What was slow

A test body that reads the system metamodel (or that the test planner routes to the catalog) carried a registration
of its model's own rows (`SystemCatalog.seeds`, cadence `PER_TRANSACTION`), placed by the planner ahead of every catalog
step. Exec inserted those rows inside the run's turn on the process's catalog and rolled them back when the run ended.
The corpus is one model, so about 224 bodies each inserted the same 43 statements and 8.2 MB of rows (about 1.4 s on
DuckDB) and threw them away; and since step 9 every test plan is written to JSON and read back, so each of those plans
copied the 8.2 MB through JSON too (`docs/records/corpus-speed-2026-11-29.md` measured both on an older base).

## What was done: a preload, for the corpus only

1. **The corpus harness preloads once.** `MinimalCorpus`, right after compiling the model, calls
   `TestExecution.preloadCatalog(ctx, RUNTIME)`: one planning call (`TestPlanner.catalogRegistration`, the very load a
   body's plan would place: the same route, `BodyDriver.systemTarget`, and the same rows, `SystemCatalog.seeds`) and one
   run call (`SystemDatabase.preload`: a load's own run that takes a turn, inserts the rows and COMMITS them).
2. **The runner is built from the preload's proof.** `preloadCatalog` returns a `PreloadedCatalog`, which only it can
   make (a package-private constructor). `PureTestRunner(PreloadedCatalog, ...)` takes its model and runtime from it,
   and every body's options get `ExecuteOptions.withPreloadedCatalog(proof)`.
3. **Those bodies place no registration.** The options say so to the test planner (`PlanningOptions.catalogPreloaded`),
   its program kinds to the planner (`ProgramKinds.catalogPreloaded`), and `PlanMaker` marks the program's registration
   decided with none (`registerOnTheCatalog(null)`, the form a product query's catalog target already used). The plans
   carry no rows; exec sends the catalog no insert; each body's turn reads the committed rows and rolls back only its own.

Nothing changes for any other caller: only the corpus harness preloads, so product queries, core's tests, PCT and every
other runner plan and run as before.

## Why it cannot go quietly wrong

- **No proof, no skip.** The only way to plan a body with no registration is options made from the proof, and the proof
  exists only where the preload ran (Java's visibility).
- **No model or runtime mismatch.** The runner's model and runtime are the proof's.
- **A missing flag is loud.** A body of the same model planned without the proof places the registration as before; its
  rows are already committed, and the catalog's tables carry the store's declared primary keys, so the database refuses
  the duplicates and the body fails (`CatalogPreloadTest`, step 3).
- **One model a process.** A second model's preload is refused by name (its rows would sit beside the first's, and
  `Class.all()` would list both); the same model's again sends nothing. This is the one check added to exec, in the
  preload itself, at setup; the run path is untouched.

## What is not done

- The plans of catalog-reading bodies still carry the platform's one-time load (about 330K characters) in their
  catalog target, which the JSON copy writes and reads; measured below.
- It is a second road for the corpus alone. Everything else still registers per run. The general design (whoever owns a
  model loads its catalog once; plans carry nothing; a server-wide catalog) was discussed at length this session and is
  NOT built; this preload is its shape for one caller.

## Measured (commit 6880b1b8; a 4-core container, each lane alone, nothing else running)

| Lane | Host pass | Bazel action | Pass | Fail | Skipped | Catalog statements | Lane's tests |
|---|---|---|---|---|---|---|---|
| `//spec:corpus_duckdb` | 103 s | 115 s | 2279 | 278 | 7 | 157 | 4 of 4 pass (verdict, rosters) |
| `//spec:corpus_h2` | 65 s | 74 s | 2145 | 417 | 7 | 157 | 4 of 4 pass (verdict, rosters) |

Before: about 10 minutes on DuckDB (the user's figure on `main`); the older record measured 533 to 635 s on DuckDB and 182
to 197 s on H2, and 9,746 catalog statements on DuckDB. The four planning fixes carried from the WIP branch are in both
runs above. The 157 catalog statements are the platform's one-time load and the preload, once each.

`//test-runner:runner_tests_catalogpreload` passes: its four steps, the loud refusal by the catalog's keys included.
