# PR #162: narrow audit of 2b155a90 (the fixes for the audit of 9469f085)

Filed verbatim (2026-12-07 ~05:00Z). An independent audit agent was given the commit, the earlier audit and the rules,
not the author's conclusion. It read the code and ran nothing.

## Audit of 2b155a90 (PR #162), against the audit of 9469f085

Read-only, no Bazel (the commit's "37/37 green" is taken as stated); no worktree needed.

### BLOCKERS
None.

### SHOULD-FIX
None.

### NITs
1. **The record's reason for keeping `DialectCapability` is wrong** (`BUILD.md:163-164`; `PlanAllocations.java:113`
   "its readers key on the class"). The record says the F8 splitters "still see it"; they can't. The splitters' try
   blocks (`VerdictBatch:526/686/729`, `HostSideBatching:94/126`) wrap only planning of an already-lowered `SqlQuery`;
   the activity is computed earlier — in the splice hook during inlining (`ResultEnvelopeSplice` →
   `relationalActivitySql`) or when `LazyRows` are filled in the resolver. No "sweep UNSUPPORTED" classifier exists in
   the tree (only `DialectCapability`'s javadoc mentions it). The main-code readers that do key on the class
   (`LiteV1Api:401`, `EngineEnvelope:83`, `ChannelB:401`) treat `NotImplementedException` the same way. The real
   difference, which the record doesn't mention: `UserCallInliner:993` catches `NotImplementedException` and leaves the
   call standing, and the hook runs inside that try (`reduceStatements` → `rewrite` → `hook.apply`, `:1714`) — so
   9469f085's `NotImplementedException` could have been swallowed there, while a `DialectCapability` propagates. The
   class chosen is the better one, for an unstated reason.
2. **The record claims more than was measured.** `BUILD.md:96` and `:203` say the second site was "measured unreached in
   every run". For the corpus the evidence is the rosters alone (the prior audit's last NIT, not addressed): a body
   already in H2's fail roster whose failure reason moved would not show (`testConvertSubqueryPredicates` is in that
   roster). Behaviour is now main's, so this is the record only.
3. **"That is no fallback" claims a little too much** (`UpstreamPrints.java:222-227`). Where the planner's splice hook
   takes off a call the door's plain inliner refuses (`sqlProducerCall`), the planner plans the body; if that form ends
   an assert with a print, "no print" leaves lite's text judged against upstream's golden — F11's unfinished half, not
   "no fallback". Theoretical, and identical to main.
4. **The test covers one shape.** `aHelperTheInlinerRefusesIsRefusedByThePlanner` (`UpstreamPrintsTest:841`) uses
   `|t::bad(1);` with no lets; it doesn't exercise the lets-bound form this site exists for. `BUILD.md:17` and `:84`
   call the site "shown" to be no fallback in general.
5. **One long line:** `OpSeeds.java:217` is 170 characters, against the file's 120-column wrap.

### VERIFIED FINE
- **Q1:** `holdsAPrintAsPlanned` is byte-identical to main's code; only comments differ. The new test goes red if the
  door refuses again (`UpstreamPrints.marked` would throw before `assertSame(typed, marked)`), and red if the planner
  stops refusing or refuses through another path (the class and "in function 't::bad'" are both checked). For
  `|t::bad(1)` the second site runs first and short-circuits the first, so the test pins the second site specifically.
  Refusal parity apart from the hook holds: both inliners reduce through the same `reduce`/`specs.compile`, with the
  stamp and the statement mark applied after reduction; the door binds the lets the statement reads, the planner reduces
  every let before it, so any let refused on its own is refused by both. Upstream plan texts are answered after
  inlining, so they add no further case where the planner skips the helper.
- **Q2:** `DialectCapability(String)` leaves the cause unset and `e != refused`, so `initCause` can't throw. The test
  pins the words, the class and the cause. No `IllegalStateException` catch lies on the activity path (the checked
  catches: `Scalars:2685`, `TestKinds:420`, `DatabaseJudge:1159`). `ClassSources:876` catches `RuntimeException`, so it
  treats both classes the same, as before.
- **Q3:** the deleted helper and `superClassFqns` are the same loop (same `rawClassName`, null skip, order and
  duplicates kept). A class with no declaration and cycles are handled by the caller (`cd == null → continue`, the
  `seen` set), unchanged. The method has no other caller outside `KnowledgeLayer`, whose own calls are unqualified, so
  making it static changes nothing. `:planner` already depends on `:compiler` and already imports
  `com.legend.compiler.ResolvedNames`, so no new Bazel or ArchUnit edge.
- **Q4:** the only test files changed are `UpstreamPrintsTest` and `ActivityRefusalTest`; no pin, ceiling or ledger
  moved. The restored catch is main's own; no new hook, flag, call site or default.
- **Q5:** the `PlanAllocations` javadocs now match the code (it throws; the render is lite's). The `UpstreamPrints:185`
  comment is corrected, `GATES.md` annotated, the census rows accurate. "+71, -56 in five files" is right against
  merge-base `3b336f7c`.
- **The prior audit:** SF1 fixed (reverted with a comment, plus a test that plans through the test door). SF2 left on
  purpose, recorded as "half done", follow-up M. NITs fixed: the catch comment, the javadocs, the cause, the duplicate
  helper, the `OpSeeds` comment, `GATES.md`. The roster-only measure is left, and the record repeats it (NIT 2).

**Verdict: land.** Nothing blocks; the NITs are wording in the record and comments.
