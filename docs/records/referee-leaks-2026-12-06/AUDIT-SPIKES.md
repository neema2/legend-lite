> Independent audit of the referee-leaks spikes 2-5 (SPIKES.md at dc2734b2 on claude/spike-referee-leaks-f4703r), by reading code and logs at main 88ad08d1. By a subagent of the orchestrator, 2026-12-06; no Bazel run. The numbers hold; four conclusions do not, or need conditions: L9 is not shown deletable; "3 not 10" is wrong as worded; L4 is an upper bound; a product query could reach the relationalSqlRead branch.

# Independent audit: the referee-leak spikes (2026-12-06)

What was audited: `docs/records/referee-leaks-2026-12-06/SPIKES.md` on `claude/spike-referee-leaks-f4703r` (dc2734b2),
its logs and scripts, and the instrumentation (5a0b1c5d, 14dab239) against main 88ad08d1. The research it checks is
RESEARCH.md on `claude/c07-wip-z7trsb`. I only read code and logs: no Bazel run, no edit, no commit.

Abbreviations: RV = `spec/src/test/java/com/legend/harness/RefereeVerify.java` and RR = `ReplayReferee.java`. Line
numbers are 88ad08d1's unless marked "spike". RES = `core/.../compiler/spec/ResultEnvelopeSplice.java`.

## 0. Checks on the runs themselves (all pass)

- **The instrumentation changes no verdict in plain mode.** The FAIL set in `base-duckdb.log` matches
  `spec/src/test/resources/rcorpus/duckdb-fail-roster.txt` at 88ad08d1 exactly: 276 tests, 0 differences. H2 matches
  too: 410 tests, 0 differences. UNWITNESSED is 75 on both, matching the pinned roster.
- **The two plain runs agree.** `base` and `base2` agree on every test, on both lanes.
- **The subset runs are faithful.**
  - Each subset run executed exactly the tests on its list (`of N` equals the list's length, for every
    `sub-<lane>-<Lx>.log` and both `sub-*-base.log`).
  - Each run printed the strict set it was meant to have (`[spike4] strict=[Lx]`).
  - The subset plain run agrees with the full plain run on every listed test: 0 disagreements on both lanes.
  - The lists equal the `fire Lx` sets of `base-*.log` and `base2-*.log`.
- **The single-leniency moves add up to the all-strict run.** The union of the single-leniency moves is exactly the
  all-strict run's moves on each lane: 425 on DuckDB and 423 on H2, with 0 left over on either side. No test moved
  without firing a leniency.
- **The switches were not changed between runs.** 5a0b1c5d..14dab239 touches only `MinimalCorpus` (the spike 3 hook)
  and `RES` (a firing print).

My recount script is at `/tmp/claude-0/s/840299938062/scratchpad/myscripts/recount.py`. It reproduces every number in
spike 4's table exactly. The only exception is the L8 aside (below).

## 1. Spike 4, leniency by leniency

### L2 (2-ULP): 3 DuckDB, 4 H2. HOLDS
- **What the switch covers.** All four uses of the pairing go through the one `unpaired` (RV:977-1020): the tabular
  multiset (RV:928), the tie groups of `orderedVerdict` (RV:1146), page membership (RV:1223) and `multisetCompare`
  (RV:1357).
- **What strict does.** It returns every leftover golden row exactly when the pairing decided (`paired &&
  missing.isEmpty()`, spike RV:1078-1082). When some rows are still missing, the base already fails. A pairing always
  involves at least one cell compared at 2 ULP: rows equal as text were matched exactly before.
- **No other 2-ULP site.** There is none in RR or the harness. `git grep withinUlps` finds only RV:1052.
- **Counts.** 17 tests and 17 firings move 3 on DuckDB. 5 and 5 move 4 on H2. All recounted.

### L3 (micro-floor): 0 and 0, deletable, and the comment is false. HOLDS
- **The switch.** It is the only floor site (spike RV:1579-1590). Strict keeps `ldt.getNano()`.
- **Both sides carry nine digits.** The `L3-side` lines of `base-*.log` show the value
  `2014-12-04T15:22:23.123456789` on both sides of all 7 tests, on both lanes:
  - our side reaches it through `graphCells` in 6 tests and through `ours` in `testAdjustWithMicroseconds`;
  - the golden side reaches it through `goldenGraphCompare` (twice per row, for the cells and the full row) and through
    `goldenRowsCompare`.
- **Strict moves nothing.** `sub-*-L3.log`: pass 7 of 7 on both lanes.
- **Why the comment is stale.** The comment at RV:1503-1512 says DuckDB holds microseconds by storage. Lite's DuckDB
  dialect has written a nanosecond literal as `TIMESTAMP_NS` since S181 (`core/.../sql/dialect/DuckDb.java:79`).
- **Condition.** "Deletable" holds for today's corpus. After deletion, a future DuckDB value cut to microseconds
  against a nine-digit golden fails loudly. That is the intended strictness.

### L4 (type dropped in norm): about 117 and 130. HOLDS AS MEASURED, but the definition is not the only fair one
- **The counts recount exactly.**

  | Pair of kinds | DuckDB | H2 |
  |---|---|---|
  | tabular, our Float against a golden DECIMAL, declared Float | 53 | 53 |
  | the same pair, declared Number | 27 | 40 |
  | graph, our JSON BigDecimal against a golden DOUBLE | 36 | 36 |
  | mixed | 1 | 1 |

  The script is `myscripts/l4b.py`.
- **"H2 2.1" holds.** The referee is legend-engine's H2 2.1.214 (`spec/BUILD.bazel:339`;
  `compatibility/test-harness/BUILD.bazel:53`).
- **Sites the switch covers:**
  - the tabular path: our cells (spike RV:479-486, in `ours`) and our page's population, which also goes through `ours`.
    `simpleGroupByAggFuncAsLambdaWithTake` is moved through the population, so that part works.
  - the graph path: our page's cells (spike RV:718-731).
- **Sites the switch misses:**
  1. **The graph page path's population.** It is spelled by `graphCells` with no check (RV:716-719). `pageMembership`
     uses `mine` only for its size (RV:1216-1219), so on that path a strict L4 changes nothing. Today 0 tests fire both
     a graph L4 and L9: the only test in L4∩L9 is tabular. So no count moves today, but the switch is incomplete.
  2. **Non-numeric type dropping.** `norm` also drops the type between non-number kinds. Examples: a golden VARCHAR
     `'true'` against our Boolean `true` (the "text Booleans" that the `ours` javadoc names, RV:409-420); our String
     `"1"` against a golden INTEGER `1`. The check only runs when our value is a number and the golden's column delivers
     a number. So this slice of L4 is **unmeasured**, not zero.
  3. `multisetCompare`, `transcriptRows`, `tdgChainedReplay` and `goldenWithTemps` (RV:1343-1367, RR:382-401) have
     **no caller** at 88ad08d1 (`git grep` finds only their definitions). They are dead, so missing L4 there costs
     nothing. They should be deleted, though, and with them L2's site at RV:1357.
- **Is the family definition fair? It is an upper bound, not the only fair form.** It matches lite's equality rule:
  exact and approximate numbers never compare, while Integer against Decimal compares. But the golden column's JDBC
  type is H2 2.1's typing of legend-engine's SQL. It is not a Pure type. The golden side has no Pure type at all: the
  only Pure type is our declared one, the same query's.
- **Narrower forms that were not measured:**
  - **(a) The golden's family against our declared concrete numeric type.** Number and Any are skipped. This drops the
    27/40 declared-Number moves. It keeps the 53 declared-Float moves plus the one mixed test. On the graph path it
    would need each property's declared type from `rootClassFqn`, not the JSON class, so it likely drops some or all of
    the 36 BigDecimal-against-DOUBLE carrier moves. Its count is ≤ 54 + (a graph subset) per lane, unmeasured.
  - **(b) A value-only form.** The golden cell is converted to our declared type and compared by value. Under it the
    "type half" of L4 is vacuous, and only value differences move.
- The spike itself says the 117/130 are carrier artifacts. A slice must not read them as divergences.

### L5 (bookkeeping columns): 342 and 327, strict is a refusal. HOLDS AS A REACH COUNT
- **The switch.** It is the only `bookkeepingAlias` use (RV:574). It fires per column and throws `Unverifiable` on the
  first one. A DECLINED SQL-text assert fails its test (`SqlTextRuns.rowsAtTheDoor`, the DECLINED arm), so the claim
  "a refusal fails the test" is right.
- **What it measures.** Every graph compare whose golden carries an engine alias, including the empty-frame path.
  That is where the 15 UNWITNESSED→FAIL come from: on that path the columns matter only to the all-NULL data-row count.
- **Not checkable:** "every graph SQL-text pass". Nothing logs how many graph compares there are. The number is how
  far L5 reaches, not how many verdicts it decides.

### L6: 40 and 31. HOLDS AS A REACH COUNT
- **The switch.** It fires only when the coordinate is in the frame and not in the golden (spike RV:656-662). Strict
  then refuses by the existing key rule (RV:634-637).
- **What it measures.** How many tests reach it, as for L5.

### L7: 8 and 8. HOLDS AS A REACH COUNT
- **The switch.** It sits at the verdict site (spike RV:677-683), and its firings are exact.
- **The verdict word is inconsistent.** SPIKES calls L7 "Decides passes" and L5/L6 "Structural". Their strict forms
  are the same kind, a refusal, so L7 is as structural as L5 and L6.

### L8: 1 and 1. HOLDS, with one wrong aside
- **The switch.** Strict sets `collapsed = null` before every use (spike RV:769-771). That covers all three verdict
  sites and the page path.
- **Firings are incomplete.** "fire L8" is logged only at the three verdict sites, not where the collapse feeds
  `pageMembership` (RV:720). The page path is covered by the switch but not by the firing count. Today 0 of the
  collapse-available tests are on the page path.
- **The aside is wrong.** "A collapse was available in 18 tests" is not what the logs say:
  `L8-collapse-available` is **16** tests on DuckDB and **15** on H2. Every base run says the same (base, base2,
  sub-base); the union over both lanes is 16.

### L9 (page membership): 0 and 0, "deletable". THE MEASUREMENT HOLDS; THE CONCLUSION DOES NOT
- **The measurement.**
  - Both page sites are switched: the graph site (spike RV:772) and the tabular site (spike RV:950).
  - The subset runs: pass 35 and unwitnessed 1 of 36 on both lanes, with no move. The all-strict run agrees.
- **Why the conclusion does not follow.** Batch 131 (docs/GATES.md:745) built page membership because "a PAGE over ties
  or over an unsorted chain has no defined contents". It called the verdict "weaker but sound". It also recorded that
  the `top 100` pages "were compared as FULL multisets before and matched on arrival order".
- **What 0 moves shows.** With L9 off, the referee compares contents that Pure leaves undefined. 0 moves shows only that
  today's arrival orders agree: one strict run per lane in the subset, plus the all-strict run. DuckDB's order for
  `LIMIT` with no `ORDER BY` is not guaranteed.
- **Who decides.** Deleting L9 makes the referee stricter than the meaning. Whether that is the "fix" the user asked
  for ("we have to fix") is the user's call. The measurement alone does not discharge it.

### L12 (inZone): 1 and 1. HOLDS
- **The switch.** It is the only `inZone` site (RR:684, spike RR:685-687).
- **What the move means.** The shift writes the seed in legend-engine's dbTimeZone (batch 86). Strict seeds the UTC
  text into a zoned session. So the move shows the replay needs the shift. It does not show a hidden divergence. The
  research's "or the database does the shift" stays open.

### All nine: 425 and 423. HOLDS
- DuckDB: 410 PASS→FAIL and 15 UNWITNESSED→FAIL.
- H2: 408 PASS→FAIL and 15 UNWITNESSED→FAIL.

### Correction 1 in SPIKES. DOES NOT HOLD as worded
"The census's 10 passing tests rest on a leniency with no register row is 3 on DuckDB (L2 alone), not 10" is true only
of the two leniencies the census counted, L2 and L3.
- By the spike's own data, L4, L5, L6, L7, L8 and L12 also decide passes, and none of them has a register row
  (RESEARCH §2).
- The passes resting on an unregistered leniency are therefore far more than 3. Excluding L1 and L13, the union of the
  moves is 425 on DuckDB and 423 on H2, most of them reach counts.

## 2. Spike 5 (ResultEnvelopeSplice)

**Firings: 71 times in 22 tests per lane, and the read arm 0 times. HOLDS.** Each base log has 22 `sql-producer-call`
keys, `firings=71`, and no `activities-sql-read` key.

**Arm off: 11 DuckDB and 12 H2 passes fail. HOLDS, with one inaccuracy.**
- My recount (`myscripts/s5.py`) gives 11 and 12 moves, each failing with `class query under TypedMap is not resolvable
  yet`.
- "The other firing tests already fail on the base" is **wrong for 3 tests per lane**. These fire the arm and pass both
  with it and without it:
  - `testGroupByComplexAgg`
  - `testProjectAndFilterSamePropertySameJoinInUnion`
  - `testInWithDynaFunction`

**"All bodies that compare two of lite's own SQL texts". NOT FULLY CHECKABLE.**
- The decline SPIKES cites (`SqlTextAtTheDoor.java:555`, "both sides read an execute's SQL") is counted only **5 times**
  per lane in `[corpus2] sql-text-unclaimed`. That is fewer than 11 tests.
- The other moved tests reach the arm through other unclaimed shapes, for example "no shape the door claims:
  assert=26" and "a dual golden ... =24".
- One visible failure is consistent with the claim. `testQualifierFunctionConsistencyWithDataTypeProperty` on DuckDB
  prints two renderings of one query that differ only in an alias. Without the upstream test sources (not in this
  container) I cannot confirm all 11.
- **For the slice.** Either way these passes are verdicts on lite's own SQL **text**, with no referee. Under CP-4
  ("upstream's SQL text is never promised"), that needs a ruling before a slice deletes or keeps the arm.

**No product route reaches `sqlProducerCall`. HOLDS, by a stronger argument than the spike's.**
- The hook runs on product planning: `ProductStatements.inline`, `core/.../planner/ProductStatements.java:233`, used by
  `PlanMaker.plan`.
- But the arm needs `frames.frame(name) != null`.
- Frames are registered only by `ProgramFrames.let`, whose one caller is
  `test-runner/.../testplan/TestKinds.java:391`.
- Every product door plans through `PlanMaker.plan` (`TypedQuery.java:293`; `PureV1Routes`, `HostAnswers`,
  `LiteV1Planning` and `ModelChanges` go through `TypedQuery`), which refuses a let-bound execute first
  (`QueryDoor.refuseTestOnly`, `PlanMaker.java:99`; `QueryDoor.TestOnly.LET_EXECUTE`).

**`relationalSqlRead`, RES:460-512. Its 0 firings do not mean no product user.**
- Its inline-execute branch (RES:494-509, which is the research's ":494-510") needs no frame. It calls
  `frames.relationalActivitySql(ec)` (`ProgramFrames.java`, the `Recorder`).
- So a product query of the shape
  `execute(...).activities->filter(a|$a->instanceOf(RelationalActivity))->at(0)->cast(@RelationalActivity).sql` would
  reach it.
- `PureV1SqlTextTest` tests only the shape without the filter, so it proves nothing for this one.
- Before deleting the branch, probe that shape on the product route, and compare its answer with `activitiesRowsRead`'s.

**Also missed.** Core's main compiler package names a corpus helper by FQN: `SQL_FQN = "meta::relational::mapping::sql"`
and `SQL_REMOVE_FORMATTING_FQN` (RES:516-519). The harness reads them back (`SqlTextReferee.java:44`,
`SqlTextVerdicts.java:131-133`). This is a referee leak into core (RESEARCH's C9) that the spike confirms is live.

## 3. Spike 2 (query flags from text). HOLDS WITH CONDITIONS
- **The hook catches partial seeds.** `PlanRunner.seed` reports `answered` in a `finally` (`PlanRunner.java:507-509`).
  `deliver` adds exactly one entry per step (`PlanRunner.java:521-543`). So comparing index `i` is aligned, and a
  partial seed would reach `CompatEdge.seeded`.
- **The counts.** Every base log has `spike2-seed x10` and `spike2-statement x116`, with no DISAGREE or partial key.
- **Condition 1: the sample is small.** It is 10 seeds and 116 statements per lane.
  - The statements' shapes are not logged: only disagreements are.
  - Memoized seeds report nothing (`PlanRunner.java:486-490`).
  - So `isSingleQuery` is proven only on the seed shapes the corpus uses today.
- **Condition 2: the second half of the research's criterion is vacuous.** With 0 partial seeds, "read later" was
  never exercised.

## 4. Spike 3 (per-test reporting). HOLDS
- **Base and map agree.**

  | Lane | DIFFERENTIAL | LITERAL | CARDINALITY | UNWITNESSED |
  |---|---|---|---|---|
  | DuckDB | 1388 | 792 | 27 | 75 |
  | H2 | 1368 | 684 | 27 | 75 |

  Each row is identical for base and map. On each lane the first three sum to the pass count, so SPELLING is 0.
- **No difference lines.** `base2-*.log` has no STRENGTH-DIFF, UNW-DIFF or ALIGN-DIFF line.
- **Read the right log.** The UNWITNESSED half exists only in `base2-*.log`, because its hook came with 14dab239. The
  record cites `base2`, which is correct.
- **What the map still reads.** It keeps reading `r.verdicts()`'s assert names. Slice C must keep `assertName` on the
  verdict, or the map needs per-verdict keys.

## 5. What must be measured before a slice is built

1. **L4.**
   - Measure the narrower strict forms: (a) the golden's family against our declared concrete numeric type, with the
     graph path using the property's declared type; (b) the value-only form.
   - Give the non-numeric type dropping its own switch, and count it (text Booleans, a String against a number).
   - Add the check to the graph page path's population.
2. **L9.**
   - Get the user's ruling on what batch 131's "fix" is.
   - If deletion is still wanted, run strict L9 several times per lane (DuckDB with threads).
   - Record for each of the 36 whether its page is over ties or over an unsorted chain.
3. **L5, L6 and L7.** Present their counts as how far they reach, not as verdicts they decide. Any change to them is a
   register row or a new alignment design, not a deletion.
4. **L8.** Log a firing where the collapse feeds `pageMembership`. Correct "18" to 16 and 15.
5. **Spike 5.**
   - Probe the product route with the `instanceOf`-filtered activities shape (for `relationalSqlRead`).
   - From the upstream sources, list each of the 22 tests' assert shapes before saying "all compare two of lite's
     texts".
   - Get a ruling on whether the 11/12 text-decided passes stand under CP-4.
6. **Spike 2.** Run `isSingleQuery` against every `LoadStep.Statement` text in every planned seed, not only those that
   reach `seeded` once, and log the shapes.
7. **SPIKES.md wording.** Correct the "3 not 10" correction, which should be 425/423 over unregistered leniencies.
   Correct "the other firing tests already fail" (3 pass either way).
8. **Dead code.** Delete `tdgChainedReplay`, `goldenWithTemps`, `multisetCompare` and `transcriptRows` (no callers at
   88ad08d1).
