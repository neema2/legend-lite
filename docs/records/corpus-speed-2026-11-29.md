# The relational corpus on DuckDB: why it took nine minutes, and what was done (2026-11-29)

*The user, 2026-11-29, on hearing the DuckDB corpus described as slow: "Should take no more than 5 min ... That's way
more concerning than the failing test"; then: "Take it now on own branch and look at the json why are we writing to
json and reading it back? We had a tenet that in single pipeline that would be all in memory so I don't know when we
broke that". Branch `claude/system-store-once`, from `claude/compat-b3-nufdlk` at `ec4e388b`.*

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

## What is not done

- The plan still carries the model's rows inline, so where the gate is on each such plan is still written and read
  with them. Carrying large content by its digest alone, shared between plans, is the "data in the plan" design's own
  rule ("never large rows") and would take most of what is left.
- The hash of content read back is still computed for every plan read.
- When the lane went from 77 s to nine minutes was not established: no older commit was timed.
