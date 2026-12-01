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

## What was done: a preloaded catalog, named for the model, for the corpus only

1. **The catalog is named for the model.** `SystemCatalog.preloaded(ctx, runtime)` names the process's catalog for the
   platform's rows AND the model's own rows' identity (`Platform.KEY + " preloaded " + <the registration's identity>`),
   with no load. A body planned over the preload names that catalog and carries no rows; it places no registration
   (`ProgramKinds.catalogPreloaded` -> `PlanMaker`: `registerOnTheCatalog(null)`, and every catalog target it names is
   the preloaded one: `PlanMaker.systemBeside`, `BodyDriver.systemTarget`).
2. **The preload makes it, with exec's existing mechanism.** `SystemCatalog.preload(ctx, runtime)` is the same catalog's
   target with the loads that make it, both ONCE: the platform's rows, then the model's own. `TestExecution.preloadCatalog`
   is one planning call (`TestPlanner.catalogPreload`) inside one run call (`TestRunner.preload`, which opens the
   catalog for that target): exec makes the catalog with its ONCE loads the first time it is opened, outside every
   run's turn, so they stay -- as it makes every catalog. No new exec method.
3. **Exec names a catalog by the plan's name for it** (its graph key; until now the key plus its ONCE loads'
   identities, equivalent while every catalog was the platform's), and refuses to MAKE one from a target with no ONCE
   load (until now refused before the lookup; now where the catalog is made, so a body naming a made catalog with no
   load finds it).
4. **The corpus harness preloads and plans every body over it.** `MinimalCorpus` calls the door right after compiling
   the model, and its runner's options carry `withCatalogPreloaded()`, which `PureTestRunner` applies to every body's
   options.

Nothing changes for any other caller: only the corpus harness preloads, so product queries, core's tests, PCT and every
other runner plan and run as before (their catalog keeps the platform's name).

## Why it cannot go quietly wrong

Every mistake is refused by the catalog's name, by exec's existing refusals; nothing is trusted and nothing new is
checked:

- **A body planned over a preload nothing made** names a catalog no target in the process can make (its target has no
  load): refused, "nothing in the process made it". Never answered from the platform's rows alone.
- **A body planned without the preload, in a process that holds one,** names the platform's catalog: refused, "a second
  catalog". Never a second copy of the rows.
- **A body of another model planned over the preload** names its own model's catalog: refused, "a second catalog". Never
  the first model's rows as its own.
- **A second model's preload**: refused, "a second catalog".

`CatalogPreloadTest` (its own package, so its own JVM) runs all four, in order, around the preload.

The independent audit of 2026-12-01 (before this shape) found that the first shape's guarantees did not hold: a proof
object meant to make the skip impossible without a preload could be bypassed through public planning types, and two
mismatches answered silently. This shape is the audit's own suggestion: put the model in the catalog's name.

## What is not done

- It is a second road for the corpus alone. Everything else still registers per run. The general design (whoever owns
  a model loads its catalog once; plans carry nothing; a server-wide catalog) was discussed at length this session and
  is NOT built; this preload is its shape for one caller.
- `MinimalCorpus`'s constructor preloads, so a planning-only use of it (`LeanSqlCorpusTest`, the probes) makes the
  catalog too (about 1.4 s on DuckDB, once).

## Measured (the final code; a 4-core container, each lane alone, nothing else running)

| Lane | Host pass | Bazel action | Pass | Fail | Skipped | Catalog statements | Lane's tests |
|---|---|---|---|---|---|---|---|
| `//spec:corpus_duckdb` | 95 s | 105 s | 2279 | 278 | 7 | 157 | 4 of 4 pass (verdict, rosters) |
| `//spec:corpus_h2` | 58 s | 68 s | 2145 | 417 | 7 | 157 | 4 of 4 pass (verdict, rosters) |

Before: about 10 minutes on DuckDB (the user's figure on `main`); the older record measured 533 to 635 s on DuckDB and 182
to 197 s on H2, and 9,746 catalog statements on DuckDB. The four planning fixes carried from the WIP branch are in both
runs. The 157 catalog statements are the preload's two ONCE loads, sent once. The first shape of this change (a
committed registration and a proof object, 6880b1b8) measured 103 s and 65 s; this one carries no catalog load in any
body's plan at all, the platform's included.

Also passing on the final code: `//core:guardrails`, `//core:census`, `//test-runner:guardrails`,
`//compatibility/test-runner:guardrails` (with the core-contract pin moved 240 -> 242, its reason in the test),
`//core:core_tests_exec`, `//core:core_tests_planner`, `//core:core_tests_integration`,
`//test-runner:runner_tests_testplan`, `//test-runner:runner_tests_root`, `//test-runner:runner_tests_catalogpreload`.
