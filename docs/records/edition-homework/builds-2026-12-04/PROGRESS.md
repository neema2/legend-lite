# The one-edition builds: progress as it arrives (from 2026-12-04)

*The working session's log of the builds of `../one-edition-BUILD-PLAN-2026-12-04.md`: each stage as its session
reported it, what the working session checked or changed, what is owed to the user. Each build's own full record is
on its branch (`build-N.md` in this folder there).*

## Build 1, the SQL-text assert in its final form (session "One-edition BUILD 1"; branch `claude/build-sqltext-f4703r`)

**Stage 1 (the door, the generic node, the generic path for every shape; the hold left in place and unused):
commit `c79354c`, as reported 2026-12-04.**
- Both lanes against the baseline: 0 verdicts down, 10 up (the ten the no-text experiment found). DuckDB 2,287 pass /
  269 fail; H2 2,158 / 404. The old arm judged 0 asserts; the node was planned 1,771 times (DuckDB) and 1,753 (H2).
- The node carries no text of ours; a declined replay, unplannable rows and a foreign dialect fail in the harness's
  words; unread lets dropped, those with an effect kept; the total dual golden's rewrite moved to the door; the
  referee takes a target. `executeProjectWithNestedDerivedProperty` passes alone on both lanes.
- Failure messages against the no-text experiment: 65 (DuckDB) and 63 (H2) differ, wording only.

**A correction by the working session to its own brief (the caller's message).** The brief's amendment 5 asked for a
messaged SQL-text assert to fail with "the caller's message, then the rows' sentence". To build it the session made
the caller's message a compared side read at every verdict. WITHDRAWN: a caller's message is read only when the
assert fails (lite's one rule for every messaged assert, and Pure's), and a wording special to one kind of assert is
a rule that exists only because of who is asking (the plan's section 1a). Built instead: the planner's ordinary lazy
message wrapper around the node; the failure is the caller's message alone, upstream's own answer; the rows' detail
stays in the harness's report line. **Owed to the user at the landing:** `testToSqlGenerationFirstDayOfWeek` stays an
accepted divergence, but its row's witness (`2014-11-30`, carried on the base by the hold's refusal text, by
accident) is no longer in its failure message and must be re-worded on the user's word. (This also changes the
working session's earlier recommendation to the user, which was the composite.)

**Stages 2 and 3 (the deletions; the empty match as its own outcome): commit `a5542f5`, as reported 2026-12-04. NOT
yet audited, NOT yet merged.**
- Both lanes identical to stage 1: 0 verdicts down, 10 up. Of the ten up: 7 match on zero rows against zero, 3 on
  rows (7 of 7, 4 of 4, 7 of 7).
- The old measure (`OneSeamLedgerTest`): hooks 33 -> 29, call sites 294 -> 246. The new measure (calls from outside a
  hook's place) is owed by the build's stage 4, on the base and on the build.
- Main code: 59 files, +1,578 -3,418 (the working session's own count, `git diff --stat 2a4d5ede a5542f5b`). Deleted:
  `EdgeEngineTestText`, `EngineTextJudgment`, `NotAConstant`, `PlannedAppeals`, `EngineTestText`, `EngineTextGates`,
  `NoEngineTestText`, `NumberedExtensions`, `TextAsk`, `TextCollector`, `TextPlanned`, `NamedExtensions`;
  `SqlTextVerdicts` loses 1,358 lines. New: `compat.SqlTextAtTheDoor` (865), `compiler.spec.typed.TypedJudgedAtEdge`
  (66), `testplan.EdgeJudgedPlans` (86).
- A match of nothing against nothing is its own outcome (`MATCH_EMPTY`): 114 tests a lane hold only empty matches, 75
  of them with no other assert.
- The four guard targets green, as reported.

**What the working session does not take on the report's word, and asked its independent audit (given the plan, the
rules and the diff, never the report):**
1. `EngineTextPlanning` is KEPT as a facade of four members (`unpagedRead`, `enumsOf`, `isoTimestamp`, `inZone`); the
   plan said the class goes. Is it planner-internal reach from the door?
2. The comparison code's ledger reads 12,070 -> 12,038, "partly a move": the node's planning (86 lines) is a new class
   the ledger's file set may not count; counted, about 12,104, which would be GROWTH and needs the user's word.
3. Whether the caller's message is the ordinary lazy wrapper (the correction above): the stage report does not say.
4. The broad catch that moved from the edge into `EdgeJudgedPlans`: the base's closed list, or wider.
5. The hidden-switch checklist (the plan's section 1a): the stage reports never carried the line.

**Pending the user's word (growth; nothing lands until ruled):** `TypedJudgedAtEdge$Judgment` as a listed hook type
of the door's input (0 call sites); the core's contract with the test runner +11 members and +10 test-only doors; two
register rows (`SqlTextAtTheDoor`, `EdgeJudgedPlans`); `TypedSide#rowCount` and `#rows` read by the edge alone; the
ten tests that newly pass (7 on zero rows) and the moved failure messages.
