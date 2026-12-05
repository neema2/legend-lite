# The corpus's seeds: why they are re-sent to every package, and what "seed once" must keep (2026-12-05)

Measure only, read at 648c4341. The system-metamodel preload is not part of this: it is sent once and stays as it is.

## What is sent

- **144 distinct setup scripts are sent 3,701 times** (12,330,664 characters, of which 12,066,508 are re-sent identical
  text, 98%). The largest scripts go 454 times each (`BEGIN TRANSACTION; Drop table if exists PersonNameParameter; Create
  Table ...`).
- **454 is the number of sessions that run the setups:** one per test package (313 packages ran), plus one per test
  whose body seeds its own inline CSV data (a private session that re-runs every setup: about 140, by difference).

## Why: the design, quoted

1. **One session per package is the design of record, taken from legend-engine's own grouping.**
   `docs/BATCH_7_PLAN_2026_09_11.md:30-46`, the plan that made the test runner a product feature (batch 7a), lists the
   runner's rules: "one database session per package, its setup functions run once, in order; a setup that fails fails
   every test in its package, with the setup named; a test whose body seeds its own inline data gets a private
   workspace instead of the shared session".
2. **The corpus's own statement of it.** `spec/src/test/java/com/legend/rcorpus/MinimalCorpus.java:50-55`:
   "**seed + session** — one database workspace per test PACKAGE (the engine's grouping), the package's setups run
   THROUGH THE PLATFORM once per session, every raw SQL a body executes recorded for the referee ...; a test that
   carries its own inline data runs on a private workspace".
3. **How the shared fixture rides along.** The corpus-wide fixture is "Zero-arg functions of the SHARED fixture sources
   (the corpus-wide setup — relationalSetUp.pure's createTablesAndFillDb family)" (`MinimalCorpus.java:189-190`, files
   at `:414`: `tests/relationalSetUp.pure` and `relationalExtension.pure`). It is prepended to every package's setups:
   `PureTestRunner.setupCandidates`
   (`test-runner/src/main/java/com/legend/test/PureTestRunner.java:191-202`, "The setups a package inherits: the shared
   fixture units and every BeforePackage of a package that prefixes it, outermost first").
   - Every package starts a fresh session (`beginSession`, `:167-175`, which also clears `setupsDone`).
   - A private session for inline CSV runs them all again (`:312-322`).

   **So nothing chose to re-send the shared fixture for its own sake.** It follows from "a fresh database per package"
   plus "the shared fixture is one of every package's setups". The isolation is the point: legend-engine runs
   `BeforePackage` per package, and a package's setups and effectful bodies change the database it reads.
4. **Seeding once was proposed twice and never built:**
   - `docs/BLOCK_COMPILER_HOMEWORK_2026_09_21.md:118-121`: "The lever is the HARNESS: 307 of 313 packages re-run the
     same ≈220-statement shared fixture into a fresh database. Probe (DuckDB 1.4.4.0, this box): `COPY FROM DATABASE tpl
     TO ws` copies 1,000 rows and a view in one statement, under 1 ms. Design: seed the shared fixture ONCE per lane into
     a template database; each package starts as a one-statement clone and runs only its own setups." GATES.md:4726
     repeats the probe.
   - `docs/CLOUD_BACKENDS_PCT_2026_10_11.md:941-949`: "Seed the shared fixture once per lane, not once per package ... A
     package that only reads it, which is most, reads the one seeded copy; a package that writes, or adds a setup of its
     own, gets a copy". It names each cloud's clone, and the fixture keyed by a hash of its statements.

## What a "seed once" (or "seed only where read") change must keep

1. **Every package starts from exactly today's state:** the shared fixture, then its own `BeforePackage` setups,
   outermost first, in order.
2. **Isolation between packages.**
   - What a package's setups or bodies write must not reach another package: 142 bodies have effects, 34 with an effect
     after an assert.
   - A clone per package (DuckDB `COPY FROM DATABASE`, H2 `SCRIPT`/`RUNSCRIPT`, not probed) keeps this; a single shared
     read-only copy keeps it only for packages proven not to write, which needs the effect facts the planner already
     derives (`TestExecution.statementEffects`).
3. **A failing setup still fails its package's tests with the setup named,** including a failure in the shared fixture
   itself (today it would surface in every package; with one seed it must still reach every test that depends on it).
4. **The private inline-CSV session starts from the same state:** a clone too.
5. **The referee's H2 mirror sees the same seeds.** Every statement that is not a query is replayed on legend-engine's
   H2 (`mirror_seed`, 87,000 to 89,000 statements a run). The mirror needs the same once-and-clone, or its seeding stays
   per package.
6. **The ledgers stay honest.**
   - The `seed` statement-origin counts, the census pins (`inert-setups`) and the lean-SQL corpus baseline will move:
     re-pinned with the reason, not silently.
   - A test's first-in-package timing will drop.
7. **It stays the test runner's product behaviour, not a harness trick.** The runner is a product feature (AGENTS.md:
   asserts are run by the test runner), so "seed once, clone per package" belongs in the runner as a capability of the
   session (a dialect or backend fact: can the database clone?), not in the corpus.
8. **The system-metamodel preload is not touched.**

## The time it would save (estimate, from the profile)

Measured with Java Flight Recorder on the lane's own command, the main thread at 648c4341:

| Where | Time |
|---|---|
| Running setups inside DuckDB | **23.0 s** |
| Planning the same setup programs again, every session, in Java | **9.0 s** |
| Detaching each session's workspace | 7.6 s (unchanged by this) |

**Seed once and clone per package, DuckDB.**
- **The 32 s of setup becomes roughly** one seeding (~0.1 s) plus 454 clones.
  - The clone was under 1 ms for 1,000 rows when probed. The fixture is larger; at 5 to 15 ms a clone that is 2 to
    7 s.
  - The packages' own setups add about 1 s.
- **Saving about 22 to 27 s:** the 124 s lane would go to roughly 97 to 102 s, at or just under the 100 s target.
- **Planning each setup once rather than per session** is part of the 9 s and comes with it.

**Seed only where read, with a shared read-only copy for packages that do not write.**
- Saves a little more for those packages: no clone.
- Needs the per-package write facts, and is riskier (a missed write leaks).

**H2.**
- The seeds are the same 3,703 statements, but H2 is faster per statement, so the share is smaller. Not profiled.
- `SCRIPT`/`RUNSCRIPT` as H2's clone is not probed.
- Estimated 8 to 15 s off its 75 s.
