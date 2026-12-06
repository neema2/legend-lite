# Roadmap: the one-edition structure (goal 2) and tests that test the product (goal 3), 2026-12-06

The user's three goals (2026-12-06):
1. land the product fixes and the landing queue;
2. finish the one-edition pieces that matter, their structure and mechanisms;
3. remove the places where a test and the product diverge.

This page is the order of work for goals 2 and 3. They share most of their road: a step of one is usually a step of the other. It gathers the sources and replaces none of them:
- the census's order (`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`, "A proposed order of work", on `claude/census-test-product-f4703r`);
- the one-edition queue of record (`edition-homework/one-edition-CLOSE-OUT-PLAN-2026-12-04.md` section 6);
- the list of record (`edition-homework/one-edition-COMPREHENSIVE-LIST-2026-12-04.md`);
- `landing-2026-12-06/FOLLOW-UPS-ALL.md` part 1.

The orchestrator keeps it. A step's state changes here in the commit that changes it.

## What "done" means for each goal

- **Goal 2 is done** when behaviour differs by who is asking (lite, legend-pure, legend-engine, a door, a harness) only at the allowed places, ruled once by the user, and nowhere else. The allowed places are the close-out plan's section 3:
  1. the type-checker reading the code's edition;
  2. a door rewriting or refusing a program before planning;
  3. a door writing the answer in its format;
  4. the test run's one conversation with the harness at an assert;
  5. which doors a server serves.

  The proof is a number: a guard that reads the compiled classes (piece 5) and shows calls from outside a hook's place at 0 and flags at 0.
- **Goal 3 is done** when four things hold:
  - a test's verdict is the product's own answer;
  - the only Java comparison on the test road is the host judge (tenet 5 of the six);
  - the planner asks nothing about whether a program is a test;
  - every leniency the test road keeps is a register row the user ruled.

  Each section of the census then reads zero or ruled.

## How we work it (the user, 2026-12-06: "go at maximum dev loop speed safely"; the lessons of PR #154)

1. Every build starts with its scope, its "done means" and a time-box, written in its brief. When it grows past them, it is cut at once, never after the fact.
2. "Nothing moved" is claimed only from the corpus roster suites (`//spec:corpus_duckdb`, `//spec:corpus_h2`, with their `update_rcorpus_*` diff tests), and the orchestrator reads the roster diff itself. A `_verdict` target alone proves nothing (PR #154 was lost to this).
3. At most three builds are in flight, each in code the others do not touch. One audit per build (high effort), its fixes, then the PR and CI. A PR merges on the user's word, one at a time.
4. A design question goes to the user as a spike's result, before the build: never discovered halfway.
5. The user hears from the orchestrator when a step changes state or a decision is theirs, and every message names the steps it moves.

## The order

Sizes are the census's: S is a day or less, M a few days, L a week or more. Every step is one PR with one audit (the final one at high effort), CI, and lands on the user's word.

### Stage A: building now

| # | Step | Goal | Done means | Size | Where |
|---|---|---|---|---|---|
| A1 | **Two judges for lite's own tests, fallbacks into refusals** (census steps 2 and 3) | 3 | All five of: <br>(1) lite's own tests run under BOTH judges by default; <br>(2) `//core:core_tests_judges` deleted; <br>(3) the fallbacks F9, F10a, F7, F14, F2 each refuse by name; <br>(4) channel B on H2 and Postgres held inside existing CI jobs (no new job); <br>(5) every moved answer brought to the user | S-M | `claude/build-both-judges-f4703r` |
| A2 | **Piece 2(b): the planner stops asking "is this a test?"** (census step 4) | 2 and 3 | The planner's test questions (`answersAsATest` and the target reads) are deleted, each replaced by one rule for every program (the user's decisions 1, 1b, 3). `execute()` returns Pure's whole Result: values and activities (decision 2). A print's answer is refused where it is read, with the corpus unchanged (decision 4). The moved answers go to the user; one of them meets the unruled item 28 | L | `claude/build-piece2b-f4703r` |
| A3 | **The referee's first leniencies** (PR #155, CI running) (census step 6, first part; piece 3(b) begins) | 3 | L4 is compared by type inside the referee. L4n is final: S484, with legend-engine asked about the three text Booleans. L9 follows the sort rule. L3 and the dead code are deleted. Nothing changes in the product for the referee | M | `claude/build-referee-f4703r` |

### Stage B: next, in this order

| # | Step | Goal | Done means | Size |
|---|---|---|---|---|
| B1 | **S482: model code typed in the door's edition.** Qualified properties, constraints, milestoning filters and `tdsContains` are typed after the type-checker today, so they miss the door's edition | 2 | A test at legend-engine's door pins legend-engine's answer, and S482 is deleted from the register ("we do have to actually fix it later or backwards compatible projects will break") | M |
| B2 | **Every unruled leniency written down** (census step 1). The candidates: <br>• the referee's 2-ULP floor, micro-floor, fan-out and stitch keys; <br>• `inZone`; <br>• `norm`'s graph path; <br>• `ValueBridge`'s NULL drop and its json-simple Float; <br>• `EqualToJson`. <br>Also: S132 and S118 re-pointed; the 42 lines folded into the equality pin settled | 3 | Each is a register row the user ruled, or deleted. Without this, nobody can tell a fix from a regression in the steps after it | S |
| B3 | **Piece 2's remaining product features** | 2 and 3 | Three parts: <br>• **The corpus's preload gets a product caller:** a long-running holder of a model loads its catalog once at start. It is the same mechanism, and the corpus's own preload stays as it is (the user, 2026-12-04). <br>• **Branches, `assertError` and the database judge** are planned as product statements, so no test-only road remains for them. <br>• **The user's open question is answered:** a second model set later, or a changed one | M-L |
| B4 | **The judge's road moved onto the product's** (census step 5): `HostSides.writable`'s causes, the `zip` in Java, the literal folds | 3 | Each cause gets a product meaning or a ruled refusal; the host judge then compares only what the product computed | L |
| B5 | **Piece 3(b), the rest: the referee's leaks out of the product and the test runner** (list of record 4.1-4.3), and `PlanStyle` deleted whole | 2 and 3 | Gone: <br>• the compatibility classes inside the test runner; <br>• every DDL rendered a second time for the reference H2; <br>• the "do you record?" branches; <br>• the referee's fields in the run's result types; <br>• `PlanStyle`. <br>The referee stays QA machinery (the user: "what i dont want though is a bunch of hacks bleeding into the product bc of it") | M-L |
| B6 | **PCT channel A's route** (census step 7; the PCT-on-DuckDB goal's step 2) | 3 | The route hands typed rows to the bridge, not legend-engine's JSON. Its 17 OTHER failures pass or are ruled. The harness's 45 active deviation sites shrink to the ruled ones | M-L |
| B7 | **One equality** (census step 8; theme Q). Research and spikes 0, 1, 4, 6, 7 are done | 2 and 3 | The product's two comparison codes are one, and `OneEqualityLedgerTest` goes down by deletion. It comes last because A1, B4 and B5 delete the checker's own comparisons first | L |

### Stage C: closing the program

| # | Step | Goal | Done means | Size |
|---|---|---|---|---|
| C1 | **Piece 4: the WebAssembly edge** (build 7 (a), parked) | 2 | A finish that deletes the hook, not one that moves it. Any moved route answer goes to the user | M |
| C2 | **Piece 6: the list of record**, about 60 items in seven themes, walked with the user one theme at a time | 2 | Each theme ordered with the user, then each item takes its turn. The seven themes: <br>• E: the edition confined to the type-checker (37 core sites); <br>• L: a library per edition (its design ruled first); <br>• F: flags and side channels; <br>• Q: one equality (B7); <br>• X: the edge's own debt; <br>• T: tests and documents; <br>• D: database-specific | L |
| C3 | **Piece 5: the guard, pinned once** (built, parked) | 2 | It is pinned after pieces 1 to 4 are on `main`, and the user rules which number is the headline. From then on the finish line is a number the build holds | S |

## Done so far (on `main`)

- Piece 1: the four seams; the second plan generator and the step after inlining deleted (PR #148).
- Step 1: honest verdicts (PR #151).
- Lean SQL on DuckDB (PR #150).
- 2A: plain asserts planned as product statements (PR #152).
- 2B: a connection's H2 setup text written by the product's own dialects (PR #153).

## Not in these goals, and parked

- **PARKED, the product fixes (PR #154, a draft):** picked up after B1 (S482); the record is `landing-2026-12-06/FOLLOW-UPS-ALL.md`.
- **Off the plan unless the user brings them back:** rule 3 (the 75 unwitnessed tests), the let-order fix, date precision.
- **Parked by the user:** SQLite, all of it (2026-12-06).
- **In no queue yet:** the corpus's product themes H, I, K, L and M (57 tests, `FOLLOW-UPS-ALL.md` part 1 C); the corpus's seed-once saving; every database to PCT-on-DuckDB's finish line.

## What the user is asked, and when

- **A2:** the moved answers, with item 28: an Integer and a Float of one value at legend-engine's door.
- **A3:** legend-engine's answer for the three text Booleans, asked of the engine runner before L4n is final.
- **B2:** each leniency's row.
- **B3:** the open model question.
- **C2:** each theme's order, and the library design.
- **C3:** the headline number.
- **Every step:** every pin that would move up.

## The numbers

The one-seam guard is built (piece 5) but not pinned. Until it is, no current total of calls from outside a hook's place, or of flags, is printed on `main`; the last measured totals are in the build records of 2026-12-04. When C3 lands, every report on goal 2 leads with them. Until then, a report says it has no current number.
