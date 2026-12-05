# Product fixes: the round-3 audit (the one form, the temporal routes, the toOne() arm)

2026-12-05. Auditor: an independent subagent given the diff and the rules. It read the code only; nothing was built
or run. Subject: `origin/claude/product-fixes-f4703r`, `d6e9b5e2..71bc7d76`, plus `2c559943` (docs only). Line
numbers are at `71bc7d76`.

**Verdict: land after fixes.**
- First, the `&&` probe (M1), and a fix if it raises.
- Then S2 and S3, at least as recorded follow-ups.
- The two held pins need the user's word.

## Numbers

- **OneEqualityLedgerTest:** 13,862 against the pin of 13,857, so +5 (it was +12 after round 1). `Equalities.java` went
  994 -> 987.
- **Nothing was moved into uncounted files.** `NullSemantics.java` went 77 -> 41 (`optionalOperandGuards` deleted).
  `Scalars.java` and `Lowerer.written` shrank. The one decision, `falseWhereEmpty`, stays in the counted
  `Equalities.java`.
- **Lean SQL.** The core DuckDB TypedSort pin is held at 67,858; the run gives 67,943. 28563c2e moved 19 rows, all
  down: 18 corpus rows and the core TypedFrom row.

## MUST-FIX

**M1. The toOne() arm may turn a right answer into a raise under `&&`.** Found by reading; it needs a probe.
- The arm (`Substitution.java:1998-2006`) lowers a path to a `[1]` leaf through a `[0..1]` hop to
  `CASE WHEN col IS NULL THEN error(..) ELSE col END`:
  - the read is `trustOne(col)` (`RelationReads.java:119`), retyped `[0..1]`;
  - it is value lane (`CollectionLanes.java:174`);
  - so it is guarded (`Coercions.java:111`).
- Pure's `&&` is a plain SQL AND (`Scalars.java:166`, `Fold.mergeAnd`). SQL does not promise short-circuit evaluation,
  and DuckDB evaluates every operand of an AND in a value position.
- So `project(o | $o.product->isNotEmpty() && $o.product.id->toOne() > 0)` likely raises on an order with no product,
  where Pure answers false and lite answered false before 9c1f7d55. The same holds for a constraint under `validate`'s
  `!`.
- No suite exercises it: the corpus runs at legend-engine's door, where the `[0..1]` toOne is the edition's
  `toOneAsTheDatabase`.
- **Fix.** Add these cases to `ToOneOverAPathTest`: H2, DuckDB and SQLite, each in a projection, in a filter and under
  `!`. If any raises, an `&&`/`||` whose right side can raise must be written so the right side is not evaluated when
  the left decides, before this lands.

## SHOULD-FIX

**S2. Round 2's (b), the temporal root, is open on four routes.**
- The routes: `NavMaterializer.java:497`, `StoreResolver.java:2528` and `:2778`, `UnionHeads.java:291`.
- Each stamps the dated head by its own date (`navTargetMaterialized`, `NavMaterializer.java:299`), then again by the
  root's context (`applyJoinTemporalFilters(..., Map.of())`, whose else-arm is `TemporalFrame.java:1765`).
- So under a temporal root whose date differs from the head's, the head's rows must be valid on both dates. That
  narrows the answer: Widget v1 becomes null.
- **Fix.** Use `targetJoinTemporalFilters` at these four sites, as at the other five, and add a core case. An extra
  identity of a dated hop is a likely shape.

**S3. A user's toOne() over a path to a `[0..1]` leaf still answers NULL where Pure raises.**
- The same holds for a `[0..1]` property read straight off the instance, and for a relation column
  (`$r.col->toOne()`).
- Why: `RelationReads.java:115-119` wraps only `[1]`-declared properties. A bare column read is row lane
  (`CollectionLanes.java:184`), let through by `Coercions.java:117-125`.
- The new S384 text claims more than the code does.
- FIXES' follow-up list omits this arm and the lowering's own look-throughs (`Lowerer.java:1107, 1382-1385`;
  Coercions' `aggStrip`).
- **Fix.** Restore the row-lane clause in S384 and add these to the follow-up list.

## The asks, answered

- **Round 2's findings.**
  - S4's second form is closed.
  - The ledger is compacted, with nothing hidden.
  - S3's shapes:
    - the association route, exists over a to-many and the graph-fetch child are closed and tested;
    - dotted-exists is changed but untested; with empty demand it probably never joins the head;
    - the temporal root is open on four routes (S2);
    - the refusal of two dated hops is stated only in a test comment.
- **The one form passes.**
  - Every positive condition is written bare: a mapping's join, `Lowerer.java:3555`; a correlation filter,
    `:2524/:2537`.
  - Everything else is written false where a side is empty.
  - Under `!` the comparison is `NOT COALESCE(x>y, FALSE)`, which answers as the deleted guard did.
  - No shape whose answer changes was found.
- **The temporal fixes are right on the routes changed.** The association route's double stamp is redundant only: both
  passes derive the same prefixes and date, so it cannot narrow.
- **The toOne() arm** is keyed by the function the type-checker chose (`AT_MULTIPLICITY_TO_ONE`), with no flag. At
  legend-engine's door a `[0..1]` operand is `toOneAsTheDatabase` (`EngineEditionRows.java:243-247`), read through
  (`Pure.java:1027-1034`), so that door is unchanged. A filled value answers the same, and `first()` still answers
  empty.
- **AGENTS.md.** No flag, no hook, no SQL in lowering, no type inferred in the lowerer. The only pins off their
  measured values are the two held.
- **FIXES.md's follow-up list** misses S2 and S3.

## NOTE

- **Graph-fetch child.** Two children with the same embedded head name and different dates both get the first date:
  `putIfAbsent` by property name (`TemporalFrame.java:2181/2185`). The hop keys had this before.
- **A new refusal path.** A node kind `targetJoinTemporalFilters` does not handle reaches the refusal at
  `TemporalFrame.java:1796`, where main gave every version. Acceptable.
- **At legend-engine's door,** a `[*]` path whose leaf is a native-call read typed `[0..1]` is now checked too.
- **Stale comments:**
  - `NullSemantics.java:6-14`;
  - `Scalars.java:523-524`;
  - `Lowerer.java:220/392`, which cite `NullSemantics.verbatim`; it is `EqNot.verbatim`;
  - S384 calls legend-engine's `[0..1]` case "trustOne's rule", where it is `toOneAsTheDatabase`.
- **FIXES.md stale lines at 2c559943:** `:54`, `:249-250` and `:286-291`.

## What the orchestrator did with it

- **M1, S2, S3 and the notes** were sent to the worker. The probe comes first. If `&&` raises, the arm is fixed or held
  back before landing.
- **legend-engine's own answers** for toOne() of an empty value, shape by shape, are being asked of its runner in a
  separate session. The user asked "It doesn't then check in java or something? What if you try to do something after
  the toOne in engine".
