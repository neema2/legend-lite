# Narrow audit: claude/build-audit-backfill-f4703r, bce3e2c2..db52f073

Filed verbatim (2026-12-07) by the orchestrator. An independent subagent, given the range, the earlier audit and the
rules, never the author's conclusion; effort xhigh. Its verdict: land after fixes. It read only and ran nothing.

---

## Audit: claude/build-audit-backfill-f4703r, bce3e2c2..db52f073 (fixes for the build audit of bce3e2c2)

I only read code and ran no Bazel. No Bazel server was running, and a run in a new worktree would have been a cold build. The range has 4 commits and no merges. The worktree is removed.

### BLOCKERS
None.

### SHOULD-FIX
1. **The fix commit was never run.**
   - db52f073 changes the very things the guards measure: the arm at `BodyDriver.java:550-553`, and the pins `CoreContractLedgerTest` 1,395→1,396 and `SystemJavaEvalLedgerTest` BodyDriver 487→489.
   - It also regenerates three goldens: `native-claims.tsv`, the two `corpus_*_host_judge-host.tsv`, and `ratchets.tsv`.
   - None of these targets was rerun on db52f073: `//compatibility/test-runner:guardrails`, `//test-runner:runner_tests_root`, `//test-runner:guardrails`, the generated-file drift test, `//spec:update_edge_corpus_{duckdb,h2}_1_test`, and the parser-equivalence ratchet test.
   - `runner_tests_root` is the target that was red on 2d6ce865, so its fix has never been seen green.
   - From reading the code I expect all of them to pass, but that is not a run.
   - BUILD.md does not record this round at all: §3 still describes round 2 on d226076b, and §6 says "the final round" without naming the commit, the targets or the results.
2. **`own_corpus.matched` 3457→3458 has no dated note.**
   - `ratchets.tsv:78` changed the value only. Every earlier move has a `# own_corpus.matched X -> Y (date, cause; UP)` line (`:60-76`).
   - The cause can be traced: `TestDoorTest.java:331-335`, the `###Pure function x::rt()` block added in 4fa6d159.
   - The own corpus for "core" also reads `test-runner` and `compatibility/test-runner` (`InlineSnippets.java:142-143`). This block is the only new `OWN_DECL` line (`InlineSnippets.java:41-43`) in any core, test-runner, compat, spec or pct test between main and db52f073.
   - It adds one element (`matched` counts elements), not "one more file" as `BUILD.md:381` says.
3. **The derivation is now written twice inside `PlanningOptions`, and nothing ties the two copies.**
   - `PlanningOptions.java:60` (the check) and `:78` (the accessor) are the same expression.
   - `HookRulingTest.java:183-186` ties the accessor to `HarnessDoor.judge`, but nothing ties `:60` to `:78`. If `:60` changes alone, the silent BOTH comes back.
   - Make it one private static helper. `BUILD.md:330` ("cannot drift apart unnoticed") overclaims until then.
4. **A moved answer from bce3e2c2's item F is missing from the record (question 7).**
   - The defect itself predates the build. The whole Result's values are built from `rel.outputs()` names at plan time (`JsonEmission.java:119-122,144`), and neither `lowering/` nor `result/` changed between main and db52f073.
   - On main, a named mapping already reached it.
   - F deleted main's `if (mappingFqn == null) return null;` (`PlanAllocations.java:94-103`). So a DuckDB dynamic pivot's whole Result under a placeholder `^Mapping()` went from refused by name ("SQL is not written", `ProductStatements.java:257-260`) to silently `"values":[{}]`. That is a refusal turned into lost data.
   - `BUILD.md:313` says only "predates this build".
   - Fix: refuse a whole Result whose relation's columns are not known at plan time, by name. At minimum, list it as a moved answer for the user.

### NITs
- **"Reverted in the next" is wrong** (`BUILD.md:332`). 4fa6d159 was reverted in 2d6ce865, and 425900fa sits between them with the full fix still in.
- **The judgedAs reason is half unsupported** (`BUILD.md:338`). The extra `SystemArchitectureTest` planner-entry row is real (4fa6d159's diff adds `PlanningOptions#judgedAs`). But "`withJudgeMode` becomes an edge-only member" does not follow from the guard's own definition:
  - `ExecuteOptions.recording` calls it from its own class (`ExecuteOptions.java:122`), which counts as a product use (`EdgeOnlyMembersTest.java:51`);
  - no compat main class calls it;
  - 4fa6d159's `EdgeOnlyMembersTest` diff adds no such row.

  Deferring is still fine: no caller hits it today.
- **The native-claims reason is wrong** (`BUILD.md:376-377`). The claimant went because item G deleted the code `FunctionId.of(Pure.TO_ONE__T_MANY__STRING_1)` (main's `EngineEditionRows.java:275,296`). The scan matches `"Pure."+constant` (`ClaimsGenerator.java:114-125`), not comment words. So this golden was stale at bce3e2c2, like the edge golden.
- **GATES.md overclaims** (`docs/GATES.md:176-179`: "not lite's error … so either page is a right answer"). BUILD.md says "probably right" (`:101`). The witness is batch 0.5b's code comment (`RefereeVerify.java:379-384`), not re-measured. This is the reverse of SHOULD-FIX 1's pattern: wording that pins an unproven answer as right.
- **"No pin moved up"** (`BUILD.md:12,245`): one floor rose. Say so, under the user's standing word on parser bumps.
- **The new refusal's message is misleading.** "the BOTH judge: this run's door allows [HOST, DATABASE] (the host judge is compatibility's only judge, rule 4…)" gives the compatibility reason for a door that is not a compatibility door.
- **Call order still decides the outcome**, now loudly: `NONE.withJudges({HOST,DATABASE}).withJudgeMode(HOST)` is refused, while `NONE.withJudgeMode(HOST).withJudges({HOST,DATABASE})` is accepted. No door has such a set today.
- **`ServiceTestRunner.java:328-329` still says "or a shared seed that fails"**, the wording the record corrected.
- **`FrameBoundaryTest`'s `@DisplayName` and method name** still credit "legend-engine's router". The javadoc is fixed.

### VERIFIED FINE
- **Main code in the range** (the net diff is 6 files):
  - `EngineEditionRows` and `PlanAllocations`: comments only.
  - `ProductStatements.java:317-342,386-391`: `handle`/`handleType` now take a `Prepared`; `notAHandle` asks `handle()`; "THE ONE REFUSAL" javadoc is back on `handleRefused` (`:393-399`).
  - `BodyDriver`'s arm throws. Its only route is `planStaged`'s Unplanned (`BodyDriver.java:783`) ← `SidePlanner.java:70`, which refuses the handle first, so the arm is unreachable.
  - Compat and `ExecuteOptions` main code are net unchanged.
  - No new hook, flag, call site, `default ->` or fallback.
- **SHOULD-FIX 3, the partial fix:**
  - Every construction goes through the compact constructor; the 6-argument constructor uses `allOf`.
  - The planned judge, whether asked for or derived (BOTH included), is refused if it is outside the door's set (`PlanningOptions.java:60-64`).
  - The drift test bites. For LITE (`allOf`), changing `HarnessDoor.LITE`'s BOTH (`HarnessDoor.java:46`) or the accessor's BOTH default fails `HookRulingTest:184`. For PURE and ENGINE (`{HOST}`), a mismatch is already refused by `judge()` (`:311-319`).
- **The full fix's cost is confirmed.** M6 counts test-runner methods with an enum parameter that an edge class calls (`OneSeamScoreboardTest.java:110-115`). `withJudges(Set, JudgeMode)` is called from `HarnessDoor` and `EngineProjectAudience`: 2 rows, `FLAG_DOOR_ROWS` 47→49 (`:1825`). Its other guard edits were signature renames.
- **A cheaper single-definition design exists**, unmeasured:
  - Delete `HarnessDoor`'s `judge` field and constructor argument (`:92,:105`, and the 9th argument at `:46,:56,:64`).
  - Answer `judge(null)` with `allowing(ExecuteOptions.NONE).judgeMode()`, through one private helper that `dressed` also uses. `HarnessDoor`'s `withJudges` call sites then stay at 1 (`SystemEditionReadsLedgerTest.java:167`).
  - It passes no enum (no M6 row). `ExecuteOptions.NONE` is already read at `HarnessDoor.java:344` and is no named object. `judgeMode()` takes no argument.
  - Trade-off: the door no longer states its judge as data. The decision on door-given data stays inside `testplan`, which was Q3's concern.
- **Pins:**
  - The two pin files are byte-identical to bce3e2c2 (1,396 and 489). By reading, the restored arm brings back the one reach 2d6ce865 removed (`NativeFn$Effect#CONNECTION_BY_ELEMENT`); `callee()`/`qualifiedName()` are already reached at `BodyDriver.java:643-647`; and it adds 2 code lines.
  - The `PAGE_VERDICTS` entry is deleted with a dated note; a missing kind is read as 0 (`getOrDefault`, `MinimalCorpusTest.java:728`).
- **Question 5:** db52f073's main-tree changes after 2d6ce865 are the `BodyDriver` arm plus `native-claims.tsv`, a generated ledger that is excluded from the product jar (`core/BUILD.bazel:147-152`). Verdicts cannot move, but the guard and golden targets in SHOULD-FIX 1 do depend on it.
- **The rest:**
  - SHOULD-FIX 1 (G): the rename, javadoc, comment and "For the user" text are all fixed.
  - SHOULD-FIX 2 (C): recorded, and the follow-up is named.
  - B's SHARED test really reaches `shared()`: the service is read-only, `ServiceTestRunner.java:312-315,526-531`.
  - `WholeResultTest` now compares the activity with the statement sent.

### MOVED ANSWERS
1. A judge's side over `connectionByElement` (`assertEquals($c,$c)`): passed on two nulls → refused by name, under both judges (`TestDoorTest:329`). Recorded.
2. `NONE.withJudges({HOST,DATABASE})`: silently BOTH → refused. Recorded.
3. The edge corpus goldens, `testPaginatedByVendor` PASS→FAIL on both lanes. This is bce3e2c2's code move; the golden was catching up. Recorded.
4. **Not recorded:** F's DuckDB dynamic pivot whole Result under a placeholder mapping, refused by name → `"values":[{}]` (SHOULD-FIX 4). It comes from bce3e2c2, not from this range.

No other verdict, refusal or message moves in the range.

Verdict: land after fixes
