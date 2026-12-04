# Second audit of build 5 (fixes 1-9), worktree /home/user/ll-audit-b5f at d956d801 (guard code at 7de9d718)
## Running findings
(Guard code at 7de9d718; no main-code change between it and the head d956d801: pins consistent. OneSeamScoreboardTest.java line numbers below.)

FIX STATUS
1 labels: DONE (LABELS L1325-1381; labelMoves L327-334 asks the user's word). Partly: "a DOWN coinciding with a label change is
  refused" holds only while LABELS lags PROPOSED (labelsMoved L322); once LABELS is edited, M3 ways-in DOWN/GONE (countMoves
  L1199-1208), the FLAG count (totalMove L1278-1287 via L2000) and the counted/layer totals (L1956-1957) say "pin it down".
  The per-hook check counted-drop > raw-drop (L1255-1260) is the one check independent of LABELS. Layer counts pinned: DONE.
2 three views: DONE (headline L1085-1134). (ii) has a hole: a self-call is exempt (callsItself L477-485, used at L433), so a
  hook reached by TEMPLATE-METHOD dispatch (base class's own code calling the method the edge overrides) reads 0 at method
  level: SqlRewriter 0, AnsiSqlRenderer 0, DuckDb 0, Postgres 0 while HarnessText's raw and InProtocol's expr/source/with run
  on every render. The bite ENSHRINES it (L2151-2154: writer.render() reaching the overridden raw is asserted NOT method-level).
3 reach: DONE DIFFERENTLY: in-class fixed point by TOP-LEVEL class (L593-598); across classes only through a "forwarder"
  = return type boolean/Boolean/enum/hookish (forwards L494-501). Dispatch via callers() L614-628: DONE. Implementer exemption
  only for self: DONE for interfaces; any subclass of a class hook still exempt (stated L137-138). Lambda: stated (L135-136).
4 M3: DONE (constructor calls in byUnit L394; edge callers kept L653-656; zero said "not measured" L1110-1111). No bite plants
  a constructor way in or an edge way in.
5 M6: DONE (DoorKind.FLAG = plan's words L1575-1579; per-parameter EDITION L1750-1757; history L1591-1595; FLAG 5 -> 8).
  Still a reviewer's judgement (said). Spot-check: ModelException(Phase) DATA reason "branches on nowhere" is inexact
  (server/LiteV1Api.java:398 branches on PARSE; the door passes TYPE, so harmless).
6 M7: DONE (EdgeOnlyData types counted L879-883; GET_CLASS/IDENTITY/CLASS_LITERAL in TypeCheckSites). Unseen, unstated:
  instanceof/cast of a PRODUCT implementation of a hook (edgeOnlyChecks L951 skips non-edge-owned unless a class test), so
  `x instanceof NoEdgeRun` is unseen while `x == NoEdgeRun.NONE` is seen; `NONE.equals(x)`, `Objects.equals(x, NONE)` unseen
  (javac probe: no if_acmp); identity with a named object whose type only HOLDS a hook (PlanStyle.PRODUCT) unseen (hookish).
  No live instance found in core/test-runner main.
7 DONE (NAMED_OBJECTS L1521-1533; METHOD_FLAGS L1510-1518).
8 bites: static wrapper's caller, instance wrapper's caller, method reference (to the hook; none to a wrapper), concrete
  superclass, cast, each kind check, label move: DONE. Missing: the forwarder STOP (no planted caller-of-a-caller; literal==
  bounded in the plant), constructor/edge ways in (fix 4), flag-door kind label lines (labelLines with Map.of()).
  Plants out of real pins: yes (jar import; 0 'Planted' in the 7de9d71 listing).
9 limits: mostly DONE (L130-146, harnesses named). Unstated: template-method hole; instanceof of a product implementation;
  equals-identity; a caller moved into a NESTED class of a place class counts as at the place (atPlace L168-170); a Place
  spans several classes (DOOR_INPUT 3, HARNESS 4) though the javadoc says "A place is one class"; the label-lag (fix 1).

A. Forwarder bound: stated, but a return-type heuristic. Concrete move: SpecCompiler.keptForItsTypes returns boolean (forwarder)
  -> UserCallInliner#rewrite becomes a wrapper -> in-class -> inlineBody's ~21 planner callers count for EditionRows AND
  CrossTypeRule. Return a one-field record instead: same decision, ~40 raw/method calls vanish, guard says "pin it down".
  Raw/method count the call graph: Execution#run (product door) x10 count against ResultSink; LoadPlanner x12 against DuckDb
  via DuckDbHostOperations; OutsideAStoreQuery (fixed Edition.PURE tables) counts resolver/inliner against EditionRows.
  (iv) ruled seams only, method level: 398 - EditionRows 147 (place = package compiler.spec.edition: all 13 direct calls are
  there, and an at-place call does not propagate) - Audience 4 (PureTestRunner, the harness's run entry) = 247; 241 with the
  after-inlining row (AfterInlining 6); ~203 if CrossTypeRule (38) is ruled part of the edition seam. Should be printed.
  The proposal places NO hook at TYPE_CHECKER (EditionRows is LAYER, placed nowhere): the goal's only seam with a code
  location is unused.
B. label-drop check misfires on genuine consolidation: moving N outside calls into a place that keeps one way in drops counted
  by N but raw by N-1-ish (the way in counts raw, not under the proposal) -> refused "a label's drop, not the code's".
C. paths to "pin it down" after a label move: M3 DOWN/GONE, FLAG count, totals (only once LABELS is edited). check() prints a
  paste-ready block under every refusal.
