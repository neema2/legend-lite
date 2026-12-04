# Independent audit: the referee-rebuild spike (branch `claude/spike-referee-f4703r`, 2026-12-04)

Read-only. Base for every code citation: `origin/claude/spike-referee-f4703r` (spike code identical to
`claude/c07-wip-z7trsb` outside the files in its diff). No bazel run; nothing edited.

## Bottom line: how far to trust the record

- **The homework (1-HOMEWORK.md, appendices) can be trusted.** Fifteen file:line claims I checked are right (list in Q6).
  The class sizes match `wc -l` at the base exactly. The descriptions of the referee, exec's one target, the host
  judge's one target per step, D2, and the raw-grid typing match the code.
- **The spike's headline (88% strict / 93% with the cast) does not measure the proposed design.** It measures something
  much easier: harness Java compares the product's raw read of the golden against our rows. That Java calls the host
  judge's `testexec.Equality` directly, with lite's host rules. The golden is read on the referee's own replayed ledger
  and its per-verify extras. The "cast" is a Java relabel, not a database cast. Every planner refusal is bypassed. Four
  of those bypasses hit parts of the design the record presents as settled (M2-M5). The 93% is also a share of a subset,
  the 1,188 flat goldens, not of today's 1,610 matches.
- **The "product defect" in 3.6 is mostly misattributed.** The probe ran the golden on DuckDB because of ruled,
  documented test-road behaviour (D2), and the run failed loudly. There is a possibly real silent override in the
  planner, but it sits elsewhere and the probe does not prove it (Q3).
- **The size estimates are partly backed and partly not.** The 4,170 sum is exact for the files listed, but several of
  those classes carry other roles. The 600-1,000 line "plumbing" estimate is not derived from anything, and it leaves
  out the hard parts (Q7).

Use the record for its research. Do not use its 88/93% or its cost line to decide on a multi-week rebuild without a
second spike that runs the program form for the hard cases (M2-M5).

---

## MUST-KNOW (changes a decision)

**M1. "Judged by the product's comparison" is not literally true, and the rules used are not the corpus's.**
`ProductGolden.judge` (spike, `spec/.../harness/ProductGolden.java:195-238`) calls `testexec.Equality.grid`, then
`Equality.ordered` or `Equality.rowMultiset`, with `HostRules.LITE`.
- That is the HOST JUDGE's independent Java comparison (test-runner module), not the product's comparison. AGENTS.md
  names the product's comparison as the database's: `planner.RootComparison` over `lowering.SideEqualities`,
  `hasSameElements`.
- Tenet 5 does make the host judge compatibility's only judge, so this is the right *kind* of judge. 3-SPIKE.md 3.1 and
  3.3 say "the host judge's Equality". The README's "the product's comparison" overclaims.
- It is invoked directly by harness code, not as an assert the test planner plans. So every planner refusal the real
  program would meet is skipped. See M2, and `HostSides`' two-database refusal.
- `HostRules.LITE` is hard-coded (`ProductGolden.java:221-222, 229`). The corpus's bodies are legend-engine code, so the
  type-checker chooses legend-engine's equality: `HostEquality.AS_WRITTEN_IN_PLACE`, whose `exactNumbersByValue()` is
  false (`test-runner/.../testexec/HostEquality.java`). Under it, an Integer and a Decimal of one value are NOT equal. The
  strict column (1,047 / 1,025) is therefore lenient in a way the real program would not be. In cast mode it mostly
  washes out, because both sides get our numeric declared kind, except for `Number` columns. Nobody measured how much
  the strict number depends on this.

**M2. The design's ordered form (118 of today's matches) is refused by the product, per the spike's own probe.**
- 2-DESIGN.md 2.1 writes `assertEquals(..., ours)` "where our chain is ordered (118)".
- 3-SPIKE.md 3.6 records that the product refuses `assertEquals` over a raw grid: "its expected side's order is not
  defined ... say assertSameElements". The equality rule makes that refusal correct, because the order of a raw SQL
  text is not something the query defines.
- The spike measured these asserts with `Equality.ordered` called directly, which bypasses that refusal.
- The real program can (a) write `assertSameElements`, which is weaker than today's referee (in order, ties grouped)
  and silently drops order checking for 118 asserts; (b) decline them; or (c) teach the planner a raw text's order,
  which would mean reading SQL text and is likely off the table.
- The record does not see this contradiction.

**M3. Computed goldens (87 asserts, 74 matching on DuckDB) cannot be written as the product's raw read.**
- The product types `executeInDb` as a raw grid only when its first argument is a `TypedCString` literal
  (`core/.../compiler/spec/Overloads.java:216-241`, `rawGridOrSelf`).
- A computed SQL text is refused: "a SQL text built at run time is a text hole, which lite does not have"
  (`test-runner/.../testplan/TestKinds.java:510-515`; also `BodyDriver.evalStringArg`).
- For these asserts the door does not hold the golden as a literal. `Judged.golden()` is null, and the golden is read
  from a side at the verdict (`SqlTextAtTheDoor.java:1077`).
- The spike handed every golden to `ProductGolden.read` as a literal it built in Java (`ProductGolden.java:136-140`).
  The design does not mention computed goldens. Some may fold at planning (`Literals.joined`); the number that do is
  unmeasured.

**M4. The 93% ("one cast per column") is a Java relabel, not something the product can do today.**
- In cast mode, `ProductGolden.judge` replaces the golden's column kinds with OURS (`gk = ours.columns()...pureType`,
  `:216-217`).
- `cast()` (`:167-192`) converts only numbers (with `doubleValue()`, and to an Integer only when the value is exact) and
  the strings "true" and "false". Everything else passes through as it is.
- Appendix C's own gap 4 says the typing step for a late-bound raw grid "does not exist today".
- No Pure construct is shown that casts a late-bound raw grid's columns by position to declared types. The door would
  also have to know our columns' declared types, which exist only after type-checking, while the door works
  program-to-program before the planner.
- That step is absent from the build estimate in 2.5.
- SQL `CAST` semantics differ from the Java relabel at the edges: a non-exact Decimal cast to Integer, Strings cast to
  Boolean, dates.
- Until such a construct is shown, the evidenced figure is 88% strict, and M1 applies to that.

**M5. The measured set includes asserts the design declines, and leans on referee emulation the design never mentions.**
- **Plan texts with holes.** Golden plan texts whose holes are filled with the referee's spellings and which reduce to
  one SQL node go through `referee.verify` and then `goldenRowsCompare` (`SqlTextAtTheDoor.java:1126-1134`;
  `SqlTextRuns.java:45-50`). They are therefore inside the measured 1,188: 19 match today on DuckDB, 5 of them the
  "multi-node, TDSVAR" declines. 2-DESIGN.md 2.3 declines all of them ("65 asserts, 33 matching"). So up to about 14
  asserts counted as "still match" would be declined by the design.
- **Referee emulation.** The deferred read replays the referee's own ledger and its per-verify extras: the in-list temp
  tables `tempTableForIn_N` and the zone shift (`ReplayReferee.verify` -> `ProductGolden.replaying`, `RR.java:312-344`;
  `ProductGolden.judgeDeferred:93-98`). It also applies the referee's enum-decode map in Java (`ProductGolden.java:205-208`).
  42 in-list matches and the enum-decoded matches (19 tests) depend on these. The design has no counterpart for either
  and does not list them as declines.
- **Graph fetches.** 419 matches, 26% of all matches, are unmeasured.
- **What is actually shown.** The best figure is 1,102 of 1,610 (68%) of today's matches surviving. That 1,102 still
  contains asserts that M2-M5 say the program form cannot plan as written. The true figure for the design is unmeasured.

**M6. F5's two-program branch is cheaper on paper than it is.**
- 3-SPIKE.md 3.2 finds that the runtime wall refuses a second program during the body's run.
- So a "two programs" golden can only run after the body. The reference's state at the assert then has to be rebuilt:
  that is a ledger or copy of the data, the very mechanism the rebuild exists to delete.
- It is also wrong for an assert in the middle of a body whose later effects change the data.
- The F5 table says branch B needs "no exec change". It does not say that branch B keeps a replay mechanism.

## SHOULD-KNOW

**S1. The "by cause" table uses a heuristic label, and at least 4 of its rows are impossible as labelled.**
- `judge` reports `kind: column i golden X vs ours Y` for the FIRST column whose type *names* differ (`:232-236`), not
  the column whose values diverged. The grouping is built from that label.
- Per `Equality.same`, a declared kind matters only for Integer, Float and Decimal. Dates and enumerations are judged by
  their carriers. And `cast()` changes nothing but numbers and true/false strings.
- So the rows "a golden DATE against our Date: 3, match with the cast" and "an INTEGER code against our enumeration: 1,
  match with the cast" cannot have been recovered by the cast in those columns. Another column, numeric or Boolean, did
  it.
- The 49 / 43 / 1 split that feeds forks F2 and F3 rests on the same label. The totals stand; the causes are not
  established.

**S2. The counting is not reproducible from the record, and one subtraction does not reconcile.**
- No `host.log` and no aggregation script is committed. Every number is a manual tally from log lines.
- `new` lines are keyed by the test's FQN, not the assert's (`ProductGolden.java:119`). So the record cannot join them
  per assert to the `outcome` lines.
- 1,610 - 1,188 = 422 is said to be "graph fetches or plan replays", but 419 + 14 = 433. On H2, 1,571 - 1,167 = 404
  against 401 + 14 = 415. That is 11 unexplained on each lane.
- The baselines are mixed. 1,610 is the referee on 2.1.214 (step 0). The 1,188 "old = MATCH" are the referee on
  2.5.252 (steps 1b/1c). The effect is small (net +2) but the record does not say so.
- Arithmetic that does hold (DuckDB):
  - 1,047 + 141 = 1,188;
  - 1,102 + 46 + 40 = 1,188;
  - 86 = 44 + 33 + 5 + 2 + 2;
  - 55 recovered = 49 + 3 + 2 + 1;
  - F2's "92" = 49 + 43.
  - So the SETUP outcome must have been 0. The record does not say that either.

**S3. "DECLINED by the product: 40" is not right.** 33 of the 40 are the spike's own
`if (d.facts().population() != null)` (`ProductGolden.java:99-101`). The product was never asked to read them.

**S4. Q3, the claimed product defect: misattributed. See Q3.**

**S5. The deletion list counts whole classes that carry other roles.**
- `compat.Appeals` (72 lines) is the `EdgeHearing` implementation. It also answers `printed` (the print rule's
  hearing) and `caught` (`Appeals.java:40-66`).
- `RawLedger.Recorder` is passed by PCT channel B (`pct/.../ChannelB.java:495`) and by `HarnessDoor`.
- `RefereeCopy` is referenced by core's `database.Databases` and `setup.CsvSeed`, and by the test planner's
  `EffectPlanner` and `TestKinds`.
- The 4,170 is exact for the listed files, but it is an upper bound. The "about 550 in part" is not itemized.

**S6. Placing a raw read by its connection is a semantic change with a hidden-switch risk the checklist does not
answer.**
- Today the connection argument is never evaluated (D2, `BodyDriver.java:786-797`).
- Every corpus `setUp` writes `executeInDb(..., ^TestDatabaseConnection(type=H2))` and must keep running on the lane.
- The reference connection, also H2, must not.
- Telling the two apart is exactly the "is this the corpus's reference" question that 2.6 item 2 says will not arise.
  It is avoidable only if both are distinct connection elements the harness's overlay declares; the design does not
  show this.
- Also unaddressed:
  - the attempt and rollback brackets (`MinimalCorpus.java:619-653`) across two sessions;
  - the legend-engine H2 extension functions as "the connection's own setup". They are `CREATE ALIAS ... FOR` static
    methods in core's TEST sources (appendix B section 4), which exec's classpath does not hold.

**S7. Forks F2 and F3 and the cast are framed without legend-engine's own boundary rule.**
- The `Equality` javadoc quotes legend-engine's `dataTypeTransformer`. A numeric declaration converts the wire's cell,
  and `Number` keeps the wire's kind.
- So casting the golden to our declared Float or Decimal can be justified as legend-engine's own result typing.
- F3's "cast both sides of a Number column to Float" cannot. It would be a comparison rule the door invents.
- The cast also makes type differences undetectable by construction, because the expected side takes the actual side's
  type. That should be said, and justified, in the design.

**S8. Branches are missing from the forks.**
- **F1.** Test runners hand exec sessions (D68; `SessionSource.given`), and `Sessions.check` matches only the product
  name "H2". So the harness could open legend-engine's 2.1.214 itself and hand that session in for the reference target
  without exec loading any jar. That undercuts F1-B's stated cost ("class loading in exec").
- **F5.** Branch C: one target, with the golden adapted to the lane by `H2Text`/`RawSqlBoundary`. Setups are already
  being built this way in build 8 part 1. It needs no plumbing, but it judges against the lane's reading of legend-
  engine's SQL rather than legend-engine's database. It should be costed.

## NOTE

- Within each lane's columns, the arithmetic is internally consistent (S2).
- The timings are honestly labelled as not measuring the program form.
- `EngineH2Referee.load` is patched with `if (Boolean.TRUE)`, which skips the 2.1 version check. This is spike-only and
  correctly not merged.
- The probe's assertion (`TwoConnectionProgramSpikeTest`) pins almost nothing: it fails only if both runs "ran" and one
  passed. The outcomes the record quotes come from `System.out`, not from assertions.

---

## Q1. The numbers: how they were counted

| Number | Source in code | Trust |
|---|---|---|
| 1,684 / 1,642 judged, 1,610 / 1,571 match | step 0's `spikeLine` in `SqlTextRuns.rowsAtTheDoor` (one per referee verdict, plus CONTRACT and ROWS_UNDERIVABLE in `SqlTextAtTheDoor.failure`) | Good: one call per assert; no retries found |
| 1,188 / 1,167 flat measured | `[referee-spike] new` lines with old = MATCH. `defer` is called from `goldenRowsCompare`, which `compareFrame` reaches only for a non-graph side (`RV.java:432-434`), one per verify | Mostly right. Mixed baseline; 11 unexplained versus 419 + 14; includes the plan-text single-node path |
| 1,047 / 1,025 strict | `judge(..., cast=false)` | Host judge's Java, LITE rules, columns by position, referee's ledger, extras and enum map |
| 1,102 / 1,081 cast | `judge(..., cast=true)`: relabel to our types plus Java number conversion | A Java stand-in for a construct that does not exist (M4) |
| 44 / 33 / 5 / 2 / 2 | the `why` text of each `new` line | Totals add up. The cause labels are heuristic (S1). The 33 are the spike's own decline (S3) |
| not measured 422 / 404 | subtraction | Does not reconcile (S2) |
| H2 version moves 6 | the referee's own verdict, step 0 against step 1b | Credible. It measures the referee on 2.5.252, not the program |
| 87 s / 55 s | the record alone | Unverifiable; irrelevant to the design |

**Is "judged by the product's comparison" literally true?** No (M1). The code called is `testexec.Equality`, the host
judge, with `HostRules.LITE`. It is neither the product's database comparison nor the host rules the corpus's edition
would use.

**Does the arithmetic add up?** 1,188 - 1,102 = 86 = 44 + 33 + 5 + 2 + 2: yes. 1,188 - 1,047 = 141 = 86 + 55: yes.
The subtraction 1,610 - 1,188 = 422 does not equal the parts the record names (433).

## Q2. What was not proven

**What ran in step 1c.** The referee judged as today, but on lite's H2 2.5.252. Each flat-golden comparison was
recorded. After the body returned, for each recorded comparison:
1. a fresh referee H2 was opened and the referee's ledger and per-verify extras replayed on it;
2. the golden, as the referee had already processed it (warning stripped, holes filled, the plan's SQL node
   extracted), was run as a separate one-statement program through `TestExecution.runProgram`. That is a real product
   raw read, given that session;
3. the rows were compared in Java against our rows from the original run.

So it measures "the product's raw read of the golden on the referee's data plus the host judge's cell rules". It does
not measure the proposed program.

**How the real design can score differently:**
1. the ordered form is refused (M2);
2. computed goldens cannot be raw reads (M3);
3. the per-column cast is unbuilt (M4);
4. the plan-text single-node asserts are declined by the design but counted here (M5);
5. the in-list temp tables, the zone shift and the enum decode have no counterpart (M5);
6. the reference's data comes from setup planned per target, not from the referee's ledger. `RefereeCopy` versus
   `H2Text`, effect texts and attempt rollbacks may differ;
7. the host rules are legend-engine's equality, not LITE (M1);
8. the planner's two-target refusal in `HostSides` and the store-free placement (Q3);
9. the column rename by name the door must write, where the spike compared by position;
10. the graph fetches, 419, unmeasured;
11. the whole-grid admitted kinds and the NULL-typed column on the side path versus the result path;
12. performance: setup sent twice per test, unmeasured.

## Q3. The claimed product defect

**What the probe does.** `Program.run(MODEL, BODY, "lane::RT", <a DuckDB JDBC connection>)`. It hands ONE DuckDB session
for every target. No H2 session exists in the probe.

**Why the golden ran on DuckDB:**
1. The test road never evaluates `executeInDb`'s connection argument. It reads only the text's language: decision D2,
   `BodyDriver.java:786-797`, `Overloads.rawGridOrSelf`, `ExecutionContext.declaredDatabase`. This is ruled, documented
   behaviour that the corpus relies on: legend-engine's H2 test connection *is* the lane.
2. `PlanMaker.runtimeOf` (`core/.../planner/PlanMaker.java:1208-1243`) returns the GIVEN runtime and ignores the
   `from()` runtimes.
3. `HostSides` (`:161-191`) puts a store-free side, including a raw grid, on any target by design.

The product's query doors refuse raw SQL altogether (`QueryDoor.TestOnly.RAW_SQL`, `:43-59`). So this is the test road,
not the product.

**It was not silent.** DuckDB raised "h2version does not exist". A golden DuckDB could run would have run silently on
DuckDB, which is the documented D2 behaviour.

**What may be a real defect, not shown by the probe.** In core, `runtimeOf` lets a given runtime silently override a
`->from(Y)` naming a different runtime. `BodyPlanner.prepare` takes Y's frame (post-processors, options), but the
statement runs on X, and `CrossStoreGuard` checks only X's bindings. If an ordinary store-reading query on a product door
can be given X while it names `from(Y)` with a different database, that is an invariant-4 override. It needs its own
probe.

**Verdict.** An artifact of the probe as a "defect". The record correctly identifies a missing capability (no second
target), but calls it a silent wrong-database trap in the product, which it is not.

## Q4. The design against the rules

**Hooks and flags.** None needed after the door, if the reference is a declared connection element and placement reads
connection data. The risk is S6: the corpus's own H2 connection must map to the lane while the reference does not.
Unless both are distinct elements that the harness declares as data, that is a "who is asking" branch.

**G4 and A3.** A golden as a plan step that exec sends is consistent with "exec runs only the plan's statements". A
session per target is not forbidden by AGENTS.md. Exec's "one session, one transaction" (`ProgramRunner.sameTarget`,
`:504-510`) and the host judge's one target per step (`HostSides`) are code rules. Loosening them is the user's
ruling, as 2.6 item 8 honestly says. Transaction semantics across two sessions (rollback, attempts) are not designed.

**The cast and the equality rule.** A cast that gives an untyped raw grid a Pure type is the program's own explicit
conversion, so it is not a violation in itself. But casting the expected side to the ACTUAL side's types makes a type
difference undetectable. That is the referee's type leniency moved into the door, narrower than today's text compare.
It is defensible only as legend-engine's own numeric boundary rule (S7). F3 is not defensible on that ground.

## Q5. The five questions for the owner

1. **The H2 version.**
   - It is a real fork, but branch B's stated cost is overstated (S8: the harness can supply the session).
   - On 2.5.252 the 4 "gains" mean lite agrees with a database legend-engine does not run, so they may hide register
     rows. 2 asserts are lost.
   - Recommendation: keep legend-engine's 2.1.214, opened by the harness and handed to exec as a session (upstream's
     answer is read from upstream's database). If that proves infeasible, use A, and post the 6 as register
     candidates.
   - The evidence on why the 6 move is absent.
2. **A golden Decimal against our `Number` (44).**
   - It is a real fork, but "compare both as Float" is a comparison rule the door invents, not legend-engine's boundary
     rule (S7).
   - Missing branch: find out why our carrier for a `Number` column is a Float. It may be a product typing question.
   - Recommendation: diverge and record. Do not rule F3 on the current labels (S1).
3. **Graph fetches (419).**
   - It is a real fork and the biggest bucket.
   - A flat projection judges a different query than the test ran.
   - Missing branch: keep a graph comparison as its own declined-or-kept item while the flat path moves.
   - The evidence is too thin to recommend: spike the projection first.
4. **Paged chains (33).**
   - It is a real fork.
   - Recommendation: decline. A page-membership comparison is test-only judging and does not belong in the product.
     33 asserts is a small, honest cost.
5. **The plumbing.**
   - It is a real fork, but branch B hides a ledger (M6), and branch C (the golden adapted to the lane, one target) is
     missing (S8).
   - Recommendation: do not rule yet. M2-M5 can sink the program form whatever the plumbing.
   - If they are solved, A is the only branch consistent with the record's own runtime-wall finding.

**A question missing from the list:** whose equality judges the rewritten assert, lite's or legend-engine's edition's
(M1)?

## Q6. The homework spot-check (all at the spike branch)

| # | Claim | Result |
|---|---|---|
| 1 | `tools/deps/jars_table.bzl:47-55` pins H2 2.1.214 | correct |
| 2 | `ProgramRunner.java:504-510`, "a plan whose steps name different targets ..." | correct |
| 3 | `ProgramRunner.java:486-492`, the system database a second read-only session | correct |
| 4 | `PlanSessions.java:187-205`, `Given` hands the caller's session to every target but `System` | correct |
| 5 | `HostSides.java:161-191`, a store-free side joins any target; "read stores on two databases" refusal | correct |
| 6 | `TestPlan.java:44-47`, one `session` target | correct |
| 7 | `QueryDoor.java:43-59`, `RAW_SQL` test-only | correct |
| 8 | `BodyDriver.java:786-797`, "the connection argument is NEVER evaluated" | correct (line 790) |
| 9 | `Sessions.java:385-390`, the dialect/connection mismatch message | correct |
| 10 | `SidePlanner.java:63-77`, `storeFree` = no store collected | correct |
| 11 | `RefereeCopy.java:27`, `DATABASE = H2` | correct |
| 12 | `CrossStoreGuard.java:80-86` | correct |
| 13 | 1.2's class line counts | all match `wc -l` at the base |
| 14 | `Overloads.java:206-241`, raw grid only from a literal | correct |
| 15 | `ExecutionContext.java:250-257`, `declaredDatabase` | off by a few lines (253-258); substance right |

No wrong claim was found.

## Q7. Size estimates

**The deletions.** 2.5's whole-class list sums to 4,171 lines, exactly as `wc -l` gives it. But:
- several of those classes have other roles (S5);
- `H2ExtensionFunctions` (223 lines) must survive;
- the "about 550 in part" has no itemized list.
Treat 4,170 as an upper bound, perhaps 3,900-4,100 after the roles that must move.

**The build.** "Plumbing 600-1,000 lines" names four items and derives no figure from any file list. It leaves out:
- the typing of the golden (M4, appendix C gap 4);
- the ordered asserts (M2);
- the computed goldens (M3);
- the enum decode, the in-list temp tables and the zone shift (M5);
- the change to D2 placement and keeping lane substitution apart from it (S6);
- transactions across two sessions;
- the extension functions on the reference;
- the guard and ledger moves (`OneSeamLedgerTest`, `CoreContractLedgerTest`, the ArchUnit rules on exec's one target);
- the graph-fetch projection, which is unestimated and covers 26% of matches.

"Three to four builds" is plausible only if those are declined. Otherwise the plumbing figure hides the hard part.
