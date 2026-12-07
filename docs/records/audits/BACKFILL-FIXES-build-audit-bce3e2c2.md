# Build audit: claude/build-audit-backfill-f4703r (bce3e2c2) against main 836bd31e

Filed verbatim (2026-12-07) by the orchestrator. An independent subagent, given the diff and the rules, never the
author's conclusion; effort xhigh. Its verdict: land after fixes. It read only, and ran nothing.

---

## Build audit: claude/build-audit-backfill-f4703r (bce3e2c2) against main 836bd31e

I only read the code and ran nothing. The legend-pure 5.99.0 and legend-engine sources were read from the Bazel repo cache. My worktree is removed. (`/tmp/claude-0/s/840299938062/scratchpad/wt` already existed and belongs to an earlier session, so I left it alone.)

### BLOCKERS
None.

### SHOULD-FIX

**1. G: the test, the comment and the record say the opposite of what lite does.**
- `core/src/test/java/com/legend/edge/EngineToOneOfNothingTest.java:169` is named `..._raisesItsMessage`. It asserts Pure's size text ("Cannot cast a collection of size 0…"), not the caller's message.
- `EngineEditionRows.java:271` says "an empty one raising the message".
- BUILD.md §G "For the user" says "Lite now answers Pure's way (it raises the message)". Its own measurement in the same section says it does not.
- legend-pure does raise the caller's message. I verified this: `toOne.pure:86` has `assertError(|[]->toOne('Something wrong'), 'Something wrong')`, and `CompiledSupport.java:340,354` throws with the message.
- Deleting the row is the right root fix for the NULL. Leaving the dropped message as a follow-up is fair, because it already happens for `[*]` and `[1]` operands. But the name, the comment and the record must describe the gap as a gap, not pin the wrong text as intended. That is the same pattern as #157's SHOULD-FIX 3.
- legend-engine refuses this call when the plan is made; lite raises when it runs. That departure has no SEMANTICS_REGISTER row and no ruling, for `[*]`/`[1]` too. AGENTS requires it to be posted to the user before it lands, so get the ruling with the landing.

**2. C: the refusal is sound, but the moved verdict is the referee's limit, not lite's error.**
- `RefereeVerify.java:1375-1381` throws only after the size, foreign-row, membership and whole-population checks, so no false PASS remains.
- The witness at `RefereeVerify.java:381-383` shows a cut tie on "John" (golden `22|John|Johnson`, ours `12|John|Hill`). Pure leaves a cut tie free (S131), so lite's page is probably right.
- There is a sound way to judge it: put the sort key back into our population (the 2026-09-07 harness audit's "project the tie keys"). It is not among the follow-ups.
- `docs/GATES.md` should say lite's page is not shown to be wrong.

**3. A: there are two definitions of a door's own judge, and the derived one is not checked.**
- One is `HarnessDoor.judge` (used through `judge(null)` at `MinimalCorpus:369`, `ChannelB:359` and `BodyRouterParityTest`).
- The other is `PlanningOptions.java:69`: `judges.size()==1 ? the one judge : BOTH`. Nothing ties the two together.
- The `BOTH` it falls back to is never checked against the allowed set. `NONE.withJudges(EnumSet.of(HOST, DATABASE)).judgeMode()` answers BOTH, which that door does not allow, and nothing refuses it.
- The earlier audit's Q3 fix (have the door state its judge) was not done. The branch moved from the wither into the accessor; it was not removed. It is not a new flag, but it is still a decision on door-given data inside `testplan`, which is not a listed seam.

### NITs
- `MinimalCorpusTest.java:632-646`: `kindOf` was inserted between `pinChannels`' javadoc and `pinChannels`, which orphans that javadoc. The same happened at `ProductStatements.java:374-381`: `handleRefused`'s "THE ONE REFUSAL" javadoc now sits before `notAHandle`'s.
- `BodyDriver.java:629-631`: `answer`'s javadoc still lists "a handle". The arm itself must stay (sealed switch, no `default`), and throwing `IllegalStateException` matches its sibling arms.
- D: `notAHandle` checks only `Prepared.Handle`. `ProductStatements.handle()` also counts `connectionByElement`, an effect, and a judge's side over it still answers null through `BodyDriver:550`. This predates the build and goes against decision 4.
- `ExecuteOptions.java:56`: `judgedAs` turns "none asked" into an explicit judge. A `PureTestRunner` given `judging = ExecuteOptions.NONE` with a compatibility audience would have every test refused with "the BOTH judge". No caller does this today.
- `-Dlegend.test.judge=DATABASE`: the edge tests still run under HOST and nothing says so. This is now because the property is not read there, not because it is replaced, but the outcome is the same as in the earlier audit's scenario.
- B:
  - The local `opening` boolean works as a second catch region; the broad-catch pin only counts catch statements. It is acceptable because it narrows what is caught, but the record should say so.
  - `shared()` seeds nothing (`ServiceTestRunner.java:526-533`). A seed failure happens inside `runProgram` and is still worded `execute:`, so the record's "a shared seed that fails" is inaccurate.
  - Only the FRESH_PER_TEST path is tested.
- E: no test reaches the new refusal.
- F:
  - The comment at `PlanAllocations.java:96-99` ("refused by the resolver") is imprecise. A class fetch with no mapping resolves through the `from()`'s runtime's declared mappings (`ClassSources.java:1613-1643`), exactly as the run does. It is refused by name only when zero or several mappings bind it.
  - `WholeResultTest` checks the activity only with `contains("select")`; it does not compare it to the statement sent.
- The correction in `build-piece2b-2026-12-06/BUILD.md` says the pin was taken down "by one"; it went down by two.
- `FrameBoundaryTest.java:141-150` still credits legend-engine with the `true` answer that H shows is wrong.
- `PAGE_VERDICTS["page-keys-unmappable"]=0` is a dead entry: nothing counts that verdict now, and the default is already 0.

### VERIFIED FINE
- **A:**
  - No reader can get null: the accessor is overridden, and the copy methods carry the raw field.
  - Both call orders are refused in the constructor (`HostOnlyCompatibilityTest:91-94`, `HookRulingTest:197-203`).
  - The javadocs the earlier audit named are true now.
  - `EngineProjectAudience` names no judge mode.
- **B:**
  - A session that fails to open reaches the runner's `harness:` wording (`:226-228`); a `Refused` still becomes "refused by name".
  - Admission and the effect scan are still worded `execute:`.
  - I found no case where a test's own failure is reported as the harness's, or the reverse.
- **D:** the Handle arm is unreachable. `answer`'s only caller is `staged`'s Unplanned (`BodyDriver:780`). CONTRACT_MEMBERS goes down by exactly the two members 760f9513 added (`handleRefused` and `Prepared$Handle#type()`), dated.
- **E:** detection is complete. Every region in a statement, including inside a CTE or subquery, goes through the one `SqlWriter`, and nesting is refused (`SqlWriter:180-190`). The activity SQL is computed only when read.
- **F:**
  - The activity and the run resolve in the same context (`BodyPlanner:231`), and a chain's own `from()` wins in both.
  - The sentinel mapping still requires a `from()` (`ExecuteChainAssembly:539-545`).
  - No new fallback.
- **G:** the cited sources check out. legend-engine maps only `toOne_T_MANY__T_1_` (`pureToSQLQuery.pure:10793`), no source names the message form, and it fails at `:2892`. `router_execution.pure:80` holds the dummy mapping.
- **Pins:**
  - Both moves are down and dated; no other guard file changed.
  - The `SYSTEM_PLANNER_ENTRIES` row is a real shrink: `ExecuteOptions` now passes null and no longer names BOTH. The default now lives inside `testplan`, which that rule does not count (see SHOULD-FIX 3).
- **NITs fixed:**
  - `PER_KEY_PREFIX`: the other spellings are confirmed (`PlanRunner:815`, `MongoDb:407`, `MongoDbPipeline:1389`, `CorrelatedSubselects:410`).
  - `scopeId`'s comment, `TypedFrom`'s javadoc and its deleted constructor, the `PureTestRunnerTest` round trip, and `kindOf` are all done.

### MOVED ANSWERS
1. `paginate::testPaginatedByVendor`: PASS -> FAIL on both corpus rosters. Matches the record.
2. `WholeResultTest`: the refusal "…whose query's SQL is not written…" became the whole Result: values `[Acme, Beta]` and one activity with SQL. Matches.
3. At legend-engine's door, inside a store query, `toOne(values, 'no kind a')` over an empty `[0..1]` operand: NULL -> raises "Cannot cast a collection of size 0 to multiplicity [1]". The record's "For the user" line misstates this.
4. A `ServiceTestRunner` session that fails to open: "execute: …" -> "harness: IllegalStateException: …". The record says no answers moved for B.
5. `withJudgeMode(X).withJudges({HOST})` with X not HOST: silently HOST -> refused with "the X judge: this run's door allows [HOST]…". Matches.
6. A handle as a judge's side: the same text, now raised before the route opens. Matches.
7. `EdgeProgram.upstream` no longer reads the lane's judge. Matches.
8. `RefereeVerifyNormTest` has a new unit test, and `PureTestRunnerTest`'s input changed.

**Verdict: land after fixes.**
