# The target architecture, on one page (2026-12-07; its invariants RULED by the user ~02:45Z)

The orchestrator proposed this page on 2026-12-07 ~01:40Z, and the user asked for it at ~02:25Z: "Are we writing the
architecture?". It states where the code is going, which invariant each layer keeps, how each invariant is measured
today, and the work that closes each gap. Nothing here is ruled until the user says so. Where it differs from
AGENTS.md, AGENTS.md stands.

## The two goals (the user, 2026-12-07)

1. **Tests that test the product.** "I want the tests to actually test the product, that means comparisons, that means
   no fallbacks, no duplication of logic etc". Ruled with its rules and its work: "100% agree with everything you said
   on Goal 1 - including the rules and the work".
2. **Editions as wrappers around a lean core.** "I would like editions to be mostly wrappers around the core product,
   so the product is mostly lean, returns lean and fast sql quickly and typed results fast and optimized". On where a
   decision lives: "I would be fine with adding another place after inline and resolution that does the right thing
   if we need it and it helps - but it should be one place not 20 different ifs and checks".

**The order:** structure, layers and invariants first, then hill-climbing on wrong answers, features and tests. No code
is moved for the sake of moving it.

## The layers and what each may know

| Layer | Owns | May know who is asking? |
|---|---|---|
| **Door, input** (`admit`) | A program in, a program or a refusal out. It sets the code's edition until projects declare one | Yes: it IS the asker |
| **Front end** (A-F: lexer, parser, names, normalizer, element compiler) | Text to a typed model | No |
| **Type-checker** (G, with the edition's one reader `compiler.spec.edition`) | Types every call. It turns each edition-dependent construct into ordinary typed calls, and refuses what the edition refuses | Only the code's edition, and only in its one reader |
| **Inliner and store resolver** (G½, H) | Inlined bodies; logical to physical | No |
| **The one placement pass** (proposed; the venue-pass spike decides) | The few decisions that need facts known only after G½ and H, chiefly "is this inside a store query?". Calls arrive marked with their op and edition as data. One pass, type-preserving, with an escape check like `StoreResolver.assertNoStoreOnlyEscapees` | Only the marks it resolves. Nothing after it sees an edition |
| **Lowering, dialects** (I, J) | The MIR, then SQL text per database | No |
| **Exec and the result writers** (K) | Runs the plan's statements and streams typed rows to a sink | No |
| **Door, presenter** (`present`) | A typed answer to text in the asker's format | Yes |
| **Test runner** (`test-runner/`) | Plans a test body with the product's planner. Asserts are product conditions; the runner reads the verdict and words the failure. The host judge is the one independent Java check | No edition. Which judges run is its run's data |
| **Compatibility** (`compatibility/`) | Runs legend-engine's tests. The referee and the appeals are QA machinery that read the typed results at the harness's one seam | Yes, but it shapes neither the product nor the test runner |

The walls already enforced, and kept: exec reaches no planning library; the planner has no execution dependency; the
core reaches no test machinery; no package is declared in two modules; the MIR depends on nothing (`ArchitectureTest`,
`SystemArchitectureTest`, `tools/deps`).

## The invariants, derived from the two goals, each with an exact target (v2)

**RULED** (the user, 2026-12-07 ~02:45Z, to v2's twelve: "Yes those look exactly like what I want"). They are the measure
of the two goals from here on. The one-seam count stays as invariant 2.5's guard.

One design consequence, sent to the venue-pass spike the same minute: a marked call carries the edition's ANSWER for each
placement, never the edition, so the one placement pass (2.4) never reads an edition (2.1).

Rewritten on the user's word (~02:40Z): "Reads of the edition outside of compiler - teach me why that's not exactly one?
... Most of the rest don't seem to have targets for the invariant - try the invariants again from the two main goals I
laid out". v1's targets were what the builds in flight would leave, not what the goals require; v1's "about 12" edition
reads was that mistake. The census's numbers are of 2026-12-06, before A1 landed.

### Goal 1: tests that test the product ("comparisons, no fallbacks, no duplication of logic")

| # | Invariant | Measure | Today | Target |
|---|---|---|---|---|
| 1.1 | **Every value a test checks is computed by the product** | Test sides not planned by the product's planner (`HostSides.writable`'s judge's road; the census's M1), apart from prints, which the product computes and the edge spells by the print rule | Lite's own tests (PCT channel B, lite's edition): 194 bodies. Corpus: 1,305 bodies, 788 of them with a print | **0** |
| 1.2 | **Exactly one comparison in the product, and exactly one independent check** (the host judge) | The product's comparison codes; Java value comparisons on the test road that are not the host judge | 2 product codes (`Equalities`, `SideEqualities`); 8 other Java comparisons | **1 and 0** |
| 1.3 | **No fallbacks** | Census fallback rows neither refused by name nor ruled | 7 (F1, F3, F9a, F9b, F10a, F10b, F11) | **0**; the 4 kept by a ruling stay register rows and grow only on the user's word |
| 1.4 | **No duplicated logic on the test road** | Planners of one test side; Java computing or converting values on the test road, unruled (census section 2) | 2 planners; 8 sites | **1 and 0** |
| 1.5 | **The referee shapes neither the product nor the test runner** | Referee classes, branches and fields inside `core/` and `test-runner/` | 15 classes, 4 "do you record?" branches, 5 fields in run and result types, 2 places rendering DDL twice | **0**; the harness reaches the run through 1 hook called from 1 place |
| 1.6 | **The same answer on every run** (added by the user, ~02:55Z, "Yes to both"; G10, determinism) | Answers whose order Pure defines but our SQL leaves undefined, per database | Not measured. First known case: on MariaDB, PCT channel B's five `zip` tests answer the right pairs in a varying order (fails on main in 3 of 4 runs) | **0** |

### Goal 2: editions as wrappers around a lean core ("one place, not 20 different ifs and checks")

| # | Invariant | Measure | Today | Target |
|---|---|---|---|---|
| 2.1 | **The edition is read exactly once** | Places that read an edition value. Today `EditionRules` switches on the edition in each of its questions, and the type-checker carries the edition and passes it to about ten questions | The edition-reads ledger: 64 sites (35 outside the compiler) | **1**: one call turns the edition into its rows; after it, nothing holds an edition |
| 2.2 | **The edition is set exactly once** | Places that name an edition to say which edition code is | 9: lite named in `Compiler` (3), `SpecCompiler` (2), `Typer` (1) and `server.LiteV1Planning` (1), most as default overloads; legend-engine named in `edge.ModelInput` (2) | **1**: the door table; 0 once projects declare their edition |
| 2.3 | **Each edition's meaning is written in one place** | Classes defining an edition's rows | legend-engine: `EngineEditionRows`, `EngineComparisons`, `EngineCrossTypes`; legend-pure: `PureEditionRows`, `PureComparisons`, `PureCrossTypes` | **1 per edition** (lite's rows are the core's own) |
| 2.4 | **Decisions needing facts after inlining and store resolution are made in one place** | Sites deciding by placement after the type-checker | Spread across the planner and resolver on main; B1b brought them to 6 picks in 3 classes | **1 pass**, if the venue-pass spike proves it; otherwise 0 |
| 2.5 | **Nothing else branches on who is asking** | `OneSeamScoreboardTest`: calls from outside a hook's place, and flags. Always reported as two numbers, "deleted N, reclassified M" (the user, ~02:55Z, "Yes to both"): a site leaves the count by deleting code, or by a reclassification the user ruled, never silently | 166 and 4 | **0 and 0** |
| 2.6 | **The product's SQL is lean** | The SQL size pins | Pinned | **No pin rises**: shrink-only |
| 2.7 | **The product is fast** | Typing, planning and run time against main | Not measured. B1b typed about 13% slower and nothing caught it | **No build slower than main beyond the measured noise**; numbers when the speed measurement reports |

Every structural build also reports main code lines added and deleted, and deletes more than it adds or says why.

## How the next build is picked

1. By which invariant it closes. A build that closes none is not structural work.
2. Deletion first. A build that grows the code names why.
3. A design question goes to the user as a spike's result, before the build.
4. Wrong answers that are structural signals belong here, not in the hill-climb. One example: MariaDB's `zip` order
   changes between runs because our SQL leaves the order undefined.

## In flight (2026-12-07 ~02:25Z)

| Work | Invariants | State |
|---|---|---|
| B1a, PR #159 | 2.1, 2.5 | Every lane and the heavy round clean; CI running on 2eeb4f90; then your word |
| PlanStyle's deletion | 2.1, 2.5, 1.5 | Built and frozen; its PR follows #159 |
| The Postgres fixes | Hill-climb (two Postgres defects) | Built; its PR follows #159 |
| The venue-pass spike (the one placement pass) | 2.4, 2.5, 1.3 (F9) | Running; B1b is held for it |
| Spike: instances as product sides | 1.1, 1.2, 1.3 (F1), 1.4 | Running |
| Spike: the referee out of the test runner | 1.5, 2.5 | Running |
| Spike: no test-only road | 1.1, 1.4 | Running |
| Spike: PCT channel A's typed route | 1.1, 1.4 | Running |
| Build: the last fallbacks | 1.3 | Running |
| Measurement: speed baselines and budgets | 2.6, 2.7 | Running |
| **Not started:** the edition read once, set once, its rows in one place | 2.1, 2.2, 2.3 | A small build that deletes code: the type-checker holds its edition's rows, not the edition; the default-to-lite overloads go (they are defaults, invariant 4); one door table sets the edition. After the venue-pass spike, because both touch the type-checker |

## What the user is asked

1. **This page.** Are these twelve invariants, with their targets, the measure of the two goals? (Ruled yes, ~02:45Z; 1.6 added ~02:55Z: thirteen.)
2. **The one placement pass:** the venue-pass spike's result decides between it and B1b. That ruling comes with the
   result.
3. **Speed budgets:** their numbers, when the measurement reports.
