# Sweep E: every open item, promise and IOU the edition / one-edition program wrote down (2026-12-04)

Tree: `/home/user/legend-lite`, branch `claude/c07-wip-z7trsb` at `79d41997` (builds 4, 1, 3 merged; build 2, build 5
(the guard), build 7 and the landing NOT merged). Read-only; no Bazel run.
Legend: [V] verified by reading code or docs in the tree; [I] inferred (identifier still present, or doc says so,
current state not re-measured). "COP" = `docs/records/edition-homework/one-edition-CLOSE-OUT-PLAN-2026-12-04.md`.
"COP: MISSES" = no row of COP section 2 carries it.

## A. MASTER LIST (deduplicated, by theme)

### A1. The edition (meaning)
| # | Item | Written in | State as written | COP |
|---|---|---|---|---|
| E1 | `PlanStyle` DELETED (plan of record L9; START-HERE-11-25 E5; census C01 fate DELETED) | PLAN-2026-12-02 s4 L9; OneEditionFinishLineTest C01 `live(... Fate.DELETED)` [V] | partly: build 4 reduced it to connection data + `PlanStyle.Writers`; class live [V] | A1/H1 has it but with a WEAKER done-when ("plain data", not deleted) |
| E2 | Stateless dialects, so `PlanStyle` can be plain data and `Writers` goes | RESULTS.md spike A4 "A follow-up OUTSIDE this program"; FOR-THE-USER B3; BUILD-PLAN build 4 | open, explicitly put outside the program | MISSES (A1's done-when depends on it) |
| E3 | `platform.Feature` out of the planner/lowering; guard "nothing in compiler/planner/lowering references Feature" | rules-of-record switch rule; START-HERE-11-25 E6/E7; compat-stage-b B5 | open [V]: `Set<Feature>` still in `PlanEnv`, `Execution`, `TypedQuery`, `BodyPlanner`, `PlanMaker`, test doors | MISSES |
| E4 | L10 matrix test: every edition row in every edition + a lite project depending on a legend-engine project (its grammar) | PLAN s4 L10, item 24(b); MAP s6.3 | not built [I] | MISSES |
| E5 | Where a project declares its edition; a dependency carries its own edition AND grammar | PLAN s6 q3, item 24(a) | open | MISSES (L1 is adjacent, not this) |
| E6 | Library per edition (156 types, ~41 natives, 107 refusal sites, 8-12 system tables) | library-census; FOR-THE-USER D5 | open | HAS (L1-L3, T1) |
| E7 | Chained M2M: transforms in a pushed filter placed outside the store | PLAN item 34; MAP s6.1 | "left as found", unmeasured | MISSES |
| E8 | Census defects F06, F07, F10 (`UpstreamTestBodies.admittedForPure` still feeds legend-pure the engine rewrites [V]), F13 (`PUSH_DOWN_ENUM_TRANSFORM`), F15 | code-census s3 | F01, F02 fixed [V]; others unverified [I] | MISSES |
| E9 | World census red: 28 walls vs pin 27 (`cast.pure` `P(8)`), "a finding of its own, not raised" | PLAN item 30 | open | MISSES |
| E10 | Edition read "only by the typer": today a LEDGER (`EditionReadsLedgerTest`), not a zero rule | AGENTS.md tenet 6 tag "until ... phase E1" | partly [V] | partly (H4/s3) |
| E11 | The 2026-12-02 finish-line numbers (54 mechanisms, 199 decision points, 11/16 doors) never re-measured; COP uses another measure | PLAN s1; code-census s4 | stale | MISSES (no reconciliation) |
| E12 | Census rows still live: C01 PlanStyle, C04 `SqlDialect#raw` (`CORE_TO_GO = 2`) | OneEditionFinishLineTest [V] | open | HAS (A1/H1) |

### A2. Equality (one comparison code)
| E13 | Ledger red 12,112 vs 12,070 | OneEqualityLedgerTest:226 [V] | waiting on user / deletion | HAS (R1) |
| E14 | Finish table: `SideEqualities.Pair.Form` 7->0, the checker's own path 2->0, door reads ->0, guard "one class writes a comparison" | ONE-EQUALITY-FINISH-LINE | open | MISSES (MAP s8 calls it "the next big program") |
| E15 | Burndown parts A1-A7 (wrong answers per DB), B1-B10 (grid never asked), C1-C9 (code not one), E1-E8 | ONE-EQUALITY-BURNDOWN s0 | open [I] | MISSES |
| E16 | Guards D-G1, D-G4..G8 "to build", D-G9 break test, D-G10 | BURNDOWN Part D | open; D-G2, D-G3 exist [V] | MISSES |
| E17 | Deferred audit items: `Lowerer.comparedByForms` NoForm catch (inv. 4), `EqSame.readsAsDecimal` third literal rule, `SAME_TYPE` lambda, `OneEqualityGuardTest` only prints, probes owed | remaining-work C | identifiers present [V] | MISSES |
| E18 | "Two codes still" (`Equalities` vs `SideEqualities`) | AGENTS.md | open | MISSES |

### A3. Print and text rules (step 8)
| E19 | BURNDOWN open lines: A10[~] (findings 1,4,10-13; "result frame written twice"), B2, B6[~], B7, B8[~], B9[~], B11[~], C4, D2, F2, F3, G1-G8, G9[?], G12, E6 | step8/BURNDOWN.md | open | MISSES (MAP s8 "after this program") |
| E20 | Round 2: S447/S451/S454 rulings; server-door gaps (value under Arrow, graph fetch in oracle, lite's net on DuckDB, a write's count) | BURNDOWN "Part B in two rounds"; WHAT-IS-LEFT s2.8-9 | open | MISSES |
| E21 | Print rule enforced only in part: concatenation, `String.format`, hand spelling are "the reviewer's" | AGENTS.md print-rule tag | no guard | MISSES |

### A4. Test runner and the core's contract (step 9)
| E22 | The core's public API, one entry per feature (count 9 ~1,325+, count 5 240->254 pending) | step-9 PROGRESS; MAP s8 | not started | MISSES (B2 rules a pin, not the API) |
| E23 | Let frames: eager let as product feature, `FrameCtePlanner`/`ProgramFrames.let`/`FramePlanner.Cte` deleted | step-9 PROGRESS (ruled follow-up) | open [V: classes present] | MISSES |
| E24 | `ASSERT_SAME_SQL` / `ASSERT_EQUALS_DUAL_GOLDEN` named in the core ("B-full") | step-9 PROGRESS | open [V: PlatformTypes:612-627] | partly (L2) |
| E25 | testplan rules standing in for lowering/planner/sql; every test-runner test has a target; `//core:ladder_report` reaches the test runner | step-9 PROGRESS final audit | open [I] | MISSES |
| E26 | remaining-work B1-B9: DB checker's reports dropped (`IsolatedRun`); verdict-only lane + canon wrapper (`identityLane`, `withInstanceIds`, `CanonicalRenderSql`); `LineageTreeLines`; JSON assert; `assertTestData` via `GeneratorSplice`; `AssertVerdicts.isDecided`; ~35 give-ups; `tdsNullSentinel`, `constantSide`; guard widening; `ValueBridge`, H2Backend's Java functions; host enum leniency | remaining-work-2026-11-30 s2.B; WHAT-IS-LEFT s3 | identifiers present [V], outcome open [I] | MISSES |
| E27 | Delete `lowering/SideOrdinal` row numbering | WHAT-IS-LEFT s1 | present [V] | MISSES |
| E28 | 28 "INTERIM" guard pins from batch A ("8 is okay as temporary") in 10 guard files | handoff s4/s7.0 [V count] | open | partly (R6 counts only "pending" marks) |

### A5. Doors and presenters
| E29 | Runtime handed to `execute(...)`: setup SQL dropped silently (inv. 4) | FOR-THE-USER D1; RESULTS spike A3 | open | MISSES |
| E30 | Seed route (`TestDataRoutes.seedData/seedJson`) writes its own SQL, timestamps spelled in SQL | handoff s7.2 | open [V present] | MISSES |
| E31 | pure/v1 `execute` writes parameter values as constants | handoff s7.4 (F8) | unverified | MISSES |
| E32 | H2 dialect has no base64; legend-engine's URL-safe alphabet | PLAN item 35 (C12d); handoff s7.5 | open | MISSES |
| E33 | Test-data route's line order: register row | handoff s4, s7.1 | waiting on user | MISSES |
| E34 | Dead DDL spellings `setup.Ddl.dataTypeToSqlText`, `DdlSpelling.engineText` | handoff s5.6 | present [V] | MISSES |
| E35 | Y (`executionPlan` refused in lite's edition); refusal sentence "and so does this door"; DDL narrowed | FOR-THE-USER A6, B11, B12; build-3-follow-ups s4 | waiting on user | partly (A6 covers only the with-values sentence) |
| E36 | Register row S467 "not offered" + 8 roster rows (absent from register [V]) | build-3-follow-ups s4 | proposed | partly (R5) |
| E37 | Graph fetch answer as a typed struct | MAP s8 | after program | MISSES |

### A6. Harness and referee
| E38 | Referee ledger planned for the harness | FOR-THE-USER D4 | known remainder | HAS (A2) |
| E39 | Seed SQL hook `testplan.UpstreamPlans` | FOR-THE-USER D7 | known remainder | HAS (A3) |
| E40 | CONFLICT: H2 setup SQL "LEFT as it is" (CLEAN-SHEET s2, s6.2.5) vs COP A1 "deleted, read into typed tables" | both docs | undecided | HAS A1 but does not cite the conflict |
| E41 | Spike asks: P1 line (C1); exec "read on demand"; reader parameter on the hook; messaged SQL-text failure text; side's own let scope; feature-flag fix; `HarnessDoor.Edge.plans` chosen by door | RESULTS spikes D, E, F, A | unverified whether answered | partly (C1 only) |
| E42 | `BodyRun.hearing()` still present on this branch (build 7(b) built elsewhere) [V] | PROGRESS build 7 | not merged | partly (H3) |

### A7. Guards promised
| E43 | Build 5 (scoreboard) unmerged; "fit as ratchet, not as proof"; unseen shapes (JDK function types, flags as data, instanceof, catches, reflection, PCT/corpus harnesses) | PROGRESS; BUILD-PLAN s1a | open | partly (F8, phase 4) |
| E44 | Step 10: "the guard on for each rule AGENTS.md marks [CONVENTION until ...]"; no line outside a dialect names a database; compiler folds of Decimals/dates (map `get`, `groupBy`) vs the fold rule; engine meaning refused on unchecked DBs; DataCube workarounds; PCT on compiled legend-pure | wrap-up-plan; open-decisions-11-26 s2 "Step 10"; remaining-work F | never started | MISSES |
| E45 | B5's guards for the six tenets (incl. tenet 5's "two judges agree" = D-G4) | AGENTS.md tag; compat-stage-b B5 | never built under that name | MISSES |
| E46 | `OneSeamLedgerTest` measures the OLD two numbers; amended finish line ("zero calls from outside a hook's place") unmeasured | AGENTS.md | open | HAS (phase 4) |

### A8. Database-specific
| E47 | MariaDB channel B: 17 list tests nondeterministic order | PLAN item 30 | open | MISSES |
| E48 | BigQuery channel B: 19 tests "UNION ALL incompatible types STRING/INT64" | PLAN s3 + item 30 | open | MISSES |
| E49 | Windows `//core:core_tests_exec` 300 s timeout ("if it recurs it is this work's") | PLAN item 30 | watch | MISSES |
| E50 | MySQL/MariaDB trailing-space equality (D15) | open-decisions-11-26 | unverified | MISSES |
| E51 | Lean SQL on every DB; lite's H2 list ops (AGENTS.md mistake 12, recheck D7) | database-recheck START_HERE | out of program by its own word | MISSES (correctly out) |

### A9. Other
| E52 | Generated numbers, door-parity, rosters re-pin; ceiling 181; walled 28 | FOR-THE-USER B9, B10 | | HAS (R2-R5) |
| E53 | Scratch branches: `claude/build-noplantext-v2-f4703r`, step-8's (E6), slice-7's 17 (archived; owner deletes) | PROGRESS; BURNDOWN E6; PLAN item 33 | user's action | MISSES |
| E54 | Parked: "n in, m out" SQL; ~60 time-series refusal words; `map` guard gap in nested filters; corpus speed (catalog rows) | WHAT-IS-LEFT s5; wrap-up | parked | MISSES |
| E55 | "An effect's slots are never bound" | WHAT-IS-LEFT s5 | appears CLOSED: `PlanRunner.effectIn` throws "an effect binds no slot" (line 215) [V] | n/a |
| E56 | Stage B's detailed plan `compat-stage-b-plan-2026-11-20.md` lives only on `claude/compat-program` | compat-stage-b-plan | not in tree; unverifiable | MISSES |

## B. RULES WITHOUT THEIR GUARD (AGENTS.md)
- Six tenets `[CONVENTION until B5's guards]`: B5 never landed by that name (became E5-E7, then L1/L9). No per-tenet guard.
- Edition `[CONVENTION until the edition's guards land, phase E1]`: guards exist in part (`noPlanHoldsTheEdition`,
  `EditionReadsLedgerTest` as a ledger, `DoorInputsRegistryTest`); tag never updated.
- One-edition goal `[CONVENTION until its guard, L1]`: `OneEditionFinishLineTest` exists [V]; tag stale.
- One-seam goal `[CONVENTION until its guard, OneSeamLedgerTest]`: exists [V]; tag stale.
- Amended goal `[... until the guard measures it: the scoreboard]`: build 5 not merged [V].
- Equality rule `[CONVENTION until B3 step 3]`: B3 step 3 superseded by step 6/6B; ledger exists but RED.
- Asserts-as-product, text rule, "the core collects no answer" (`no guard measures it`), invariants 1, 2, 3, 4, 5
  (lazy loading: no guard at all), 6, 3a's no-`toSql` half: plain conventions.
- STALE TEXT: the switch registry is described as "empty" with the edition its "one permanent entry"; the registry has
  TWO entries (edition, grammar level) [V `DoorInputsRegistryTest`:47-60].
- Identifier check: 375 backticked identifiers checked; 39 not found, of which ~30 are intentional mentions of deleted
  things or JDK/placeholder words. Genuinely stale (cited as live): `GridReads.tryLower` (l.71), `Runner.registerLibrarySource`
  (l.90), `planner.AfterInlining` + the table's fifth row, `StepAfterInlining.REFUSING`, `AgreementAsserts` (l.660),
  `PureV1Api.arrowPlan`/`jsonPlan` (class now `edge.HostAnswers`).
- CORRECTION TO COP L4 / FOR-THE-USER D6: `LibraryPlatformNamespaceGuardTest` EXISTS (`spec/src/test/java/com/legend/rcorpus/`,
  in `spec_tests_lib`'s glob) [V]; only the method moved (`MinimalCorpus.refusePlatformNamespace`).

## C. DECISIONS WAITING ON THE USER (oldest first)
1. 2026-11-25 START-HERE s7 items 4-11 (B2's S7a/S7b, `.csv` of `#TDS`, raw grid CSV, `toCSV` digits; what is `pure`; one
   engine edition or two; may lite projects choose `engine`; pure/v1 losing `planToString`) - probably superseded; unconfirmed.
2. 2026-11-26 D14 (instant ties in a sort), D15 (MySQL trailing spaces).
3. 2026-11-27 register rows S431, S432, S433 "DRAFTED for the user's word in the landing summary".
4. 2026-11-29 equality F1 (compile error for a year/Date vs String/Integer/Float); F7 (one sitting of moved answers).
5. 2026-11-29 step-8 G9 (`TDSNull` wording of the print rule's item 6).
6. 2026-12-03 handoff s7 items 1, 2, 4, 5 (line order; seed route; pure/v1 params; S466 `asTheEditionMeans` rename; C15's
   S361 amendment; C12d gaps; guard-list entries; empty-connection decode fix; C07b wording; `allowEmptyShould`).
7. 2026-12-03 PLAN s6 q3 (project's edition).
8. 2026-12-04 FOR-THE-USER A1-A11, B1-B12, C1-C7, D1-D7.
9. 2026-12-04 build-3: flavour enum (+2 contract), S467, refusal wording.
10. 2026-12-04 spikes D/E/F/A asks (E41).
11. 2026-12-04 guard audit: each hook's place, layers, multi-class places, harnesses in scope, wrapper rule, FLAG rows.
12. NEW: the H2 setup SQL conflict (E40); the registry text (B).
13. COP's own: its shape; phase-3 library design; phase-4 allowed list.

## D. STALE DOCUMENTS
- AGENTS.md "Current work: the build rebuild" (l.902) - state of 2026-10-10.
- AGENTS.md standing-documents table does NOT list the COP, FOR-THE-USER or PROGRESS.
- `handoff-2026-12-03/START_HERE.md`: batch A "in progress", five places, step-after-inlining.
- `WHAT-IS-LEFT-2026-11-30.md`, `remaining-work-2026-11-30.md`, `edition-wrap-up-plan-2026-11-28.md` ("step 9 slice 1"),
  `edition-program-START-HERE-2026-11-25.md` (E0c-E7, `planner.Edition` live).
- `docs/IN_FLIGHT.md` never mentions the program.
- `CLEAN-SHEET` s6.2 vs COP A1 (E40).
- `docs/GATES.md` l.22710-22727 describes `planner.Edition` live.
- `PLANNER_DRIVER_SEAM_PROGRAM_2026_10_30.md` "NOT ratified"; `TOTAL_WALL_START_HERE` and several older programs listed as current.

## E. COUNT
56 numbered items (E1-E56; E55 appears closed): 55 open. COP has 7 fully (E6, E12, E13, E38, E39, E46, E52) and 2 with a
gap (E1 weakened done-when, E40 conflict not cited); partly 8 (E10, E24, E28, E35, E36, E41, E42, E43); MISSES 38
(E2-5, E7-9, E11, E14-23 minus none, E25-27, E29-34, E37, E44, E45, E47-51, E53, E54, E56). Of the 38, about 15 are explicitly
"after this program" in MAP s8 (equality, step 8 round 2, API, lean SQL) - the user's "nothing deferred" makes that
an open question, not a settled exclusion.
