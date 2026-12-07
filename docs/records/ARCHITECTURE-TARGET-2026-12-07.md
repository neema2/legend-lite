# The target architecture, on one page (2026-12-07, a proposal for the user's word)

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

## The invariants, how each is measured, and the gap

The numbers are on main 3b336f7cdf unless a branch is named.

| # | Invariant | Its measure | Today | Target | The work that closes it |
|---|---|---|---|---|---|
| 1 | **Nothing after the type-checker (or the one placement pass) knows the edition** | `EditionReadsLedgerTest`: the reads outside the compiler package | 35 | about 12, every one of them a door naming its own edition | B1a (#159, in CI), PlanStyle's deletion (frozen until #159), then B1b or the one placement pass (the spike decides) |
| 2 | **The core never branches on who is asking**, apart from the places ruled | `OneSeamScoreboardTest`: calls from outside a hook's place / flags / hook types | 166 / 4 / 22 | 0 calls and 0 flags, once invariant 1 is met and the referee and the edge are out. The 140 left after B1b were mapped: 49 to delete, 22 to move, 69 to rule. A site whose only fix is a new label is dropped, not chased | The rows above and below. Label-only rulings stay off the queue unless they unlock a deletion |
| 3 | **A test's verdict is the product's own answer** | The census's M1: bodies with a side kept on the judge's road, per lane | Corpus on DuckDB 1,305 of 2,540; PCT channel B 617 in legend-pure's edition and 194 in lite's. The print rule covers the prints (788 corpus bodies, 423 PCT). The largest cause outside it is instances (447 corpus, 172 PCT) | Only sides the print rule rules, plus causes the user ruled | Spike: instances as product sides. Spike: no test-only road (branches, `assertError`, the fused verdict statements). Spike: PCT channel A hands the bridge typed rows |
| 4 | **The test runner compares nothing itself except the host judge** | `OneEqualityLedgerTest`: lines of comparison code | 13,857 | One comparison code: the product's, and the host judge's | One equality (B7) comes last, after the spikes in row 3 delete the test runner's own comparisons |
| 5 | **No fallbacks; each is refused by name** | The census's fallback rows | Refused by name: F2, F7, F9c, F14. Kept by a ruling: F4, F5, F6, F15. Open: F1, F3, F9a, F9b, F10a, F10b, F11 | Every row refused by name or ruled | Build: F10a (as ruled), F11, F3; F10b measured. F9a and F9b wait on the placement pass (decide on what runs). F1 is row 3's instances spike |
| 6 | **Compatibility and the referee are outside the core, the test plan and the test run** | The census's 6.3 | 15 referee classes (1,328 lines) inside the test runner; 4 "do you record?" branches; every DDL rendered twice; a referee step that can refuse a test; referee fields in product types | None. The harness reaches the run at one seam | Spike: the referee out of the test runner (on PlanStyle's head) |
| 7 | **The product stays lean and fast** | SQL size: pinned. Typing time: nothing. Run time: nothing | B1b typed about 13% slower and nothing caught it | One budget each, guarded inside an existing CI job | Measurement running; a guard per budget once you rule the budgets |
| 8 | **Structural work deletes more than it adds** | Main code lines added and deleted, reported by every build | B1b about +420 net; PlanStyle's deletion +87 net (+438 / -351) | Each build shrinks the main code, or says why it cannot | Every brief asks for it; an audit checks it |

## How the next build is picked

1. By which invariant it closes. A build that closes none is not structural work.
2. Deletion first. A build that grows the code names why.
3. A design question goes to the user as a spike's result, before the build.
4. Wrong answers that are structural signals belong here, not in the hill-climb. One example: MariaDB's `zip` order
   changes between runs because our SQL leaves the order undefined.

## In flight (2026-12-07 ~02:25Z)

| Work | Invariants | State |
|---|---|---|
| B1a, PR #159 | 1, 2 | Every lane and the heavy round clean; CI running on 2eeb4f90; then your word |
| PlanStyle's deletion | 1, 2, 6 | Built and frozen; its PR follows #159 |
| The Postgres fixes | Hill-climb (two Postgres defects) | Built; its PR follows #159 |
| The venue-pass spike (the one placement pass) | 1, 2, 5 (F9) | Running; B1b is held for it |
| Spike: instances as product sides | 3, 4, 5 (F1) | Running |
| Spike: the referee out of the test runner | 2, 6 | Running |
| Spike: no test-only road | 3, 4 | Running |
| Spike: PCT channel A's typed route | 3 | Running |
| Build: the last fallbacks | 5 | Running |
| Measurement: speed baselines and budgets | 7 | Running |

## What the user is asked

1. **This page.** Are these eight invariants the measure of the two goals, with the one-seam count kept as a guard but
   no longer the headline?
2. **The one placement pass:** the venue-pass spike's result decides between it and B1b. That ruling comes with the
   result.
3. **Speed budgets:** their numbers, when the measurement reports.
