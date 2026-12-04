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
