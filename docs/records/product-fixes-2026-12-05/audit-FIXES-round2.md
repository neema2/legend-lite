# Product fixes, round 2: the independent re-audit (2026-12-05)

Subject: `origin/claude/product-fixes-f4703r`, `baad304f..d6e9b5e2` (0dc22f6d, 11797acc, 5abadf1d, 0a1010db,
d6e9b5e2). It answers the first audit, `audit-FIXES.md`. The auditor read the code and the pinned upstream sources,
built and ran nothing, and was given the diff and the rules, not the author's conclusions.

## Numbers

- `OneEqualityLedgerTest`: 13,869 at the tip against a pin of 13,857, so `theCodeThatComparesOnlyShrinks` is red. All
  12 extra lines are in `Equalities.java` (982 -> 994).
- `EqMember`'s moved-in pin is 369 and matches. The doors' pin is 314 and is unchanged.

## Per ask

- **S1, the resolver keeps the type-checker's [0..1]: PASS.**
  - `rewrite` (Substitution.java:1963) is `mayHoldNoValueAsTyped(substituted(n), n)`. `substituted` has one caller,
    and every route and child recursion returns through `rewrite`, so it really is one entry.
  - No resolver route outside Substitution swaps in a navigated read.
  - No test fails without the commit; the embedded cases already passed with the two-route form.
- **S3, a property's own date under a dated hop: PARTIAL.**
  - Fixed for the to-one navigation route (NavMaterializer.java:299-301; the `ownDated` exclusion,
    TemporalFrame.java:2499-2540). `theHeadsOwnDateWinsOverTheHopsDate` would fail on baad304f, by reading.
  - Not covered or not fixed (by reading):
    - (a) two hops: no test;
    - (b) a temporal ROOT: NavMaterializer.java:496-498 and StoreResolver.java:2527-2529 and 2777-2779 stamp every
      join slot by the root's date, the head's included, so the head may be stamped twice;
    - (c) graph fetch: GraphEmission.java:1171-1173 still stamps every slot of a child by the hop's context, with no
      `ownDated`;
    - (d) the association, exists and dotted-exists routes (AssociationJoins.java:265/407/970/1037,
      NavExistsMaterial.java:178, DottedExists.java:181) never register a head's join slot as its own.

    The auditor could not establish whether (c) and (d) can carry a dated embedded head.
- **S4, one form for "false where a side is empty": PARTIAL.**
  - `Equalities.falseWhereEmpty` (Equalities.java:71) is called by the equality's one-empty-side case and by
    `Lowerer.written`. `orderedAsPure` is deleted. `contains` and `between` no longer write guards.
  - Checked against Pure's bodies, it answers Pure's way as a value, under `!`, `&&` and `||`, and in a filter, a
    join condition and a CASE condition. It throws on a side-count mismatch.
  - A second form remains: `NullSemantics.optionalOperandGuards` (`x IS NOT NULL AND cmp`), in verbatim positions
    (Lowerer.java:405) and the four `AT_LEGEND_LITE_*` ordering shims (Scalars.java:140-142).
    - It differs only for a NULL in a [1]-typed operand, and for [0..*] single-value sides.
    - Its stated reason, "unchanged; not tried", is not a reason of meaning.
  - `between` is never a positive condition (`countPositive` requires 2 arguments, Lowerer.java:363), so it writes
    COALESCE even in a filter. The answer is right; the javadoc at :302 is wrong.
- **The ledger's +12:** code moved from `NullSemantics.orderedAsPure`, which the ledger does not count
  (NullSemantics 103 -> 77). Net for the comparison files: -10. It can be cut by about 4 to 7 lines (an unreachable
  size check, a javadoc, a loop as `anyMatch`). It cannot reach zero without moving logic to an uncounted file, which
  would game the ledger. Raising the pin is the user's word.
- **allVersions / allVersionsInRange: PASS.** `allVersions` is every version in legend-pure
  (MilestoningFunctions.java:60, 279-281). The range form's Pure body is
  `$this.propAllVersions->filter(v|$v.businessDate->eq($start))` (MilestoningStereotypeEnum.java:239), so main's
  every-version answer was wrong and the refusal is justified. FIXES.md's "versions overlapping the range" is
  imprecise.
- **S40: PASS.** Nit: an `if`'s condition is written bare, not as a value. MissingValueInComputedColumnTest's javadoc
  still shows the old form.
- **AGENTS.md:** no SQL text or function names in lowering, no render switch touched, no new hook or flag.

## Findings

- **MUST-FIX:** the guard target is red on the ledger. It needs the user's word, after compacting `falseWhereEmpty`.
- **SHOULD-FIX:**
  - S3's untested shapes: a temporal root (a possible double stamp), two hops, the graph-fetch child stamping.
  - S4's second form: unify it, or record a reason of meaning.
  - DatedEmbeddedPropertyTest.java:101-102 says lite lets a value through `toOne()` unchecked "on every door", citing
    S384. S384's lite column says lite raises Pure's error. `pathOf` reading through `toOne()` on lite's own door is a
    divergence with no ruled row.
- **NOTE:**
  - `getOrDefault(midChain, n)` at TemporalFrame.java:1653 is a default used only to make a check false.
  - Scalars.java:833 has redundant parentheses.
  - The `contains`/`between` tests likely pass on baad304f too.

## Verdict

Land after fixes: the user's word on the ledger, S3's coverage, and S4's second form unified or recorded.
