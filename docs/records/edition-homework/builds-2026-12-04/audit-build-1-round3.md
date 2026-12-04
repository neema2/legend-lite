# Audit round 3 of build 1: 71908c3b + 62546aa5 (tree /home/user/ll-audit-b1r3 @ 9bec840)
Findings appended as found.

## Item 3 (no side channel)
- Census#incKeyed: EXISTING core member (core/src/main/java/com/legend/diagnostics/Census.java L95), not new code; its only other main caller is exec.StatementOrigin (L93, family "statements"). Census is a process-global STATIC (KEYED ConcurrentHashMap, never reset for keyed families): the door's static map moved into the core's static map. Not per-run. The deletion of the UNCLAIMED/WHY StaticKind rows is labelled "a shrink"; it is a move of the counter into an existing static the guard already covers. LOW (label).
- New reach compat -> core census: counted in CoreContractLedgerTest CONTRACT_MEMBERS 1381->1382, marked PENDING THE USER'S WORD. OK.
- ThreadLocal WHY and static UNCLAIMED: gone (grep clean). Reason returned as Claim/Unroll/FrameRead/LookThrough.why. OK.
- Census is not where the harness's other counts live (those are spec test statics: RefereeVerify.UNVERIFIABLE_CENSUS, ReplayReferee.OUTCOMES) and step 9 moved the test runner's counts OUT of core Census (TestCensus, no keyed family). The door is the first compatibility code to write the core's census; Census javadoc ("the statement origins, the compiler's refusal reasons") not updated. User's call; LOW.

## Item 1 (OneEquality) -- DONE AS ASKED
- LINES = 12_070 (OneEqualityLedgerTest L226), note says RED until the user rules; measured by me with wc over the 20 counted files: 12,112 at 4f41c585, 71908c3b, 62546aa5 and 9bec840 (base 2a4d5ede: 12,070 over its 18). EdgeJudgedPlans and SqlTextReads in COMPARISON_CODE (L63, L66).
- Other pins in the two commits: CONTRACT_MEMBERS 1378->1381->1382 PENDING; JavaEval SqlTextVerdicts 315->317 PENDING then 317->312 "a shrink"; SqlTextAtTheDoor new row 766 then 766->797 PENDING; EdgeJudgedPlans 54 / SqlTextReads 116 new ceilings at measured; OpenClassMembers floor (already 80 at 4f41c585) now marked PENDING; three PlanTypesAreData rows marked PENDING; JudgmentFacts/AssertVerdicts/ValueTextCensus relabelled moves with nets. Unlabelled moves (LOW): SqlTextVerdicts 317->312 is partly a move (lookThroughPlanProducer's logic into the door's planText); the StaticKind UNCLAIMED/WHY deletion "a shrink" is a move into Census.KEYED.

## Item 2 (uncounted paths) -- MOSTLY
- (b) dual golden: `unclaimed` taken before the rewrite (SqlTextAtTheDoor L150, L160); readsSqlText true by fqn -> counted. DONE.
- (c) helper plan text: stated in class javadoc (L46-47) as left to build 3's refusal -- build 3 does not exist yet, so the path stays silent until it lands. User-visible.
- lookThrough catches LegendCompileException|NotImplementedException only (SqlTextVerdicts ~L208-212); others raise. DONE. EdgeCodec door-record casts by name (element(), L344-351). DONE.
- (a) unroll: the one named reason is counted (L143-147). NEW/REMAINING (LOW-MEDIUM, measurement): (i) an element whose judgedOrNull answers Claim.NONE (many routes do: routed k!=lets, mappingRef null, producerOver's guards) returns Unroll.NONE (L380); the map statement then fails readsSqlText (bare is a TypedMap, no verdict) -> SILENT; also elements==null / non-let lambda prefix -> silent. The top level has a "no shape the door claims: <callee>" fallback; the unroll has none. (ii) "an unrolled element with a let of its own" is returned BEFORE asking whether the element reads SQL text at all (L373), so any map over asserts with lambda lets of their own is now counted as an unclaimed SQL-text assert -- false positives (at 4f41c585 this reason was set but never counted). Fix: per element, ask readsSqlText(reduced last, lets) before counting, and fall back to the callee bucket for a NONE element that reads SQL text.

## Item 4 (zone) -- DONE
- ReplayReferee.tempSeeds shifts only when ISO_TIMESTAMP matches (L683-684, pattern L703-704); ReplayRefereeSeedsTest bites ('2014' + EST threw DateTimeParseException before). Kind is re-inferred from the text by a regex in the referee where the door knew the type (iso != null); equivalent for every PureDateLiteral kind (sealed, 7 permits; isoTimestamp now exhaustive with no default). LOW.

## Item 5 (tests)
- anUnlistedNonJdkPlanningFailureRaisesAsItself: bites listedFailure (unit level); the wiring in EdgeJudgedPlans.plan's catch is not exercised. OK.
- aCarriedSidePlannedOnceIsNotPlannedAgain: bites HostSides' reuse of Ask.planned only; if EdgeJudgedPlans stopped passing `planned` (planning the side twice), this test stays green. Partial, LOW.
- heldRaising (parseInteger('x') message on a holding node): would fail if the message were read eagerly. Bites. onTheNode vs onAnyAssert asserts only outcome parity (both "ok" or both the same error pass); its comment's "where it plans, it raises at run and the holding assert passes" is not asserted. LOW.

## Item 6 (clean-up) -- DONE
- Door javadoc L29-51 (message a planned child read only where the assert fails; top-level-only rule explained: a nested dual golden is the helper's own assertEquals by definition). JudgmentFacts L170 / AssertVerdicts L1529 say SqlTextReads. REFEREE_OURS deleted (only comments mention it). Zone row marked PENDING.
- Stale (cosmetic): javadocs of unrolledOrNull ("Null where..."), judgedOrNull ("null otherwise"), frameOf, helperFrame still describe null returns.

## Also in 71908c3b
- frameQueryLets (L282-296): a frame's query's lets bound after it, matching PlanEnv's body-wide queryLets accumulator. Loosens the carriedSidesBound tripwire for names coincidentally equal to a frame-query let; the failure would still be an assert failure, not a pass. LOW.
- Source reads: readInSource (L232-248) is a verbatim COPY of LetPlanner's private readInSource (LetPlanner L143-160) -- a second copy to drift. Core members newly reached: TypedQuery#resolved, SourceSubst#letName, SourceSubst#freeVarsOfBody (existing public members; no core file changed in these commits), counted +3 PENDING.
- Absent source: readInSource returns empty -> readBefore = typed tree alone -> nothing dropped that a read did not show. Never assumes a read. DONE.
- NEW (LOW-MEDIUM): ASYMMETRY. readBefore asks source OR typed, readAfter (L299-310) asks the typed tree ONLY. A let read in the source only through typer substitution by a statement the door did NOT touch is now readBefore=true, readAfter=false, and dropped whenever the door changed anything in the body (before 71908c3b it was kept). The javadoc's rule "a let whose readers the rewrite took away" / "drops only what a read shows it may" is therefore not what the code does. I found no case where it changes an answer (the substituted value is evaluated where read; effects are excluded), but (a) the claim is inexact and (b) a dropped let shifts the occurrence index LetPlanner.unreadAsStatements matches against the unchanged source (same name let twice in one body -> the later let judged by the earlier's source reads). Fix: drop only where every original reader (source or typed) was a statement the door replaced and no node reads it; or state the rule as it is.
- Census print before checks: MinimalCorpusTest L405-409, beside the referee's census, before pass/fail roster checks. DONE.
- isoTimestamp: default replaced by Year/YearMonth/StrictDate arms over a sealed 7-permit type. DONE.

## Hidden-switch checklist (main diff of 71908c3b..62546aa5)
1 new interface / function-typed member: none (Claim, Unroll, FrameRead are records; Claim package-private, Unroll/FrameRead private; none read outside SqlTextAtTheDoor -- grep).
2 door/harness-set boolean/enum/nullable branched on outside compat: none (test-runner main diff is two comments).
3 instanceof of a compat-only type outside compat: none new.
4 what-am-I: none.
5 name/label comparison selecting behaviour: ISO_TIMESTAMP regex on a value's text chooses shift/no shift (harness test code, LOW); census keys are measurement.
6 catch/default/if-absent: helperFrame and lookThrough catch the two named refusals and continue on the program's own path, counted (narrowed; pre-existing pattern). Claim.after's "else earlier" is a reason choice only. readInSource absent -> typed only (sound direction). isoTimestamp default gone.
7 guard rows: all growth marked PENDING; OneEquality restored; no rule loosened in these commits beyond marking the earlier floor.
Passes silently now where it raised/failed before: nothing found; lookThrough and EdgeCodec are stricter. Lets dropped by the asymmetry above are the one widened behaviour.

## VERDICT: ready with fixes (small; none blocks on correctness of answers)
Fixes in order: (1) the unroll's census: count a reason only for an element that reads SQL text, and give a NONE element that reads SQL text the callee bucket (silent path + false positives); (2) withoutUnreadLets: make readAfter as exact as readBefore (or restrict drops to lets all of whose readers the door replaced), or restate the rule in the javadoc as the code does it; (3) label the two remaining moves (SqlTextVerdicts 317->312, the StaticKind deletion); stale null javadocs; (4) optional: a test that EdgeJudgedPlans hands the planned side (planned once end to end).
The user's: OneEquality red at 12,112 vs 12,070 (+42); CONTRACT_MEMBERS +4 (1378->1382); SqlTextAtTheDoor 766->797, SqlTextVerdicts 315->317; compat writing the core's Census (vs a harness-side count); the helper plan-text path silent until build 3.
Not checked: no build or test run (wc counts only); the 62546aa5 behaviour on the corpus lanes (its message cites no re-measure after the lookThrough narrowing); whether the door runs more than once per body (double counting); build 4.
