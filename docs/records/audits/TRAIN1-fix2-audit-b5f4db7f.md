# Landing train 1, fix commit b5f4db7f8a (parent 33d72e4fec, main 2a35b99442): independent audit

I read the code only. I ran no Bazel and edited nothing. CONFIRMED means I traced it through the code at the named
commits. PLAUSIBLE means the trace holds, but I did not run the database's value.

## Blockers

None.

## Checked, no blocker

1. **The predicate is the same as main's `neverEmpty`. CONFIRMED.**
   - Main is `edge/PureCrossTypes.java:105` and `:119-124`. An EQUALITY is `false` if ANY side has
     `Multiplicity.Bounded` with `lower() >= 1`. Otherwise it is the call (the `...AsWritten` twin) through `inABody`.
   - b5f is `OutsideAStoreQuery.java:103` and `:119-122`, with the same rule.
     - `kind == EQUALITY && !aSideAlwaysHoldsAValue(call)` goes to `asWritten`.
     - `anyMatch` reads the same bound (`Bounded`, `lower() >= 1`). A non-`Bounded` multiplicity counts as
       "may be empty" in both.
   - Main reads all children. b5f reads `args().stream().limit(2)`. The two are the same for this case:
     - With a crossing, `EqualityClasses.compares:134-138` admits a non-assert only when `args.size() == 2`.
     - The `across == null` route needs `call.args().size() == 2` (`:92`).
   - The predicate covers the same families as main's.
     - It is EQUALITY only.
     - MEMBERSHIP and INDEX are answered whatever the multiplicities, as on main (`PureCrossTypes:106-107`, false and -1).
     - `hasSameElements` and lite's own `eq` return early in both, through `lites(id).equals(id)`.
     - Main's ordering is kept: the container check first, then the empty-side check.
   - The answer for each case:

     | Case | main 2a35b994 | 33d72e4f | b5f4db7f |
     |---|---|---|---|
     | `==` across never-equal types, neither side `lower >= 1` | as-written twin: the database's null-safe `=` | `answeredNeverEqual`, then `Lowerer:4042-4045` `sameOnlyWhereBothEmpty`: false wherever a side holds a value | as-written twin, as main |
     | the same with one side never empty | false | never-equal: false, or raises | never-equal (unchanged from 33d) |

2. **No answer moves from main beyond the listed moves. CONFIRMED.**
   - The commit only adds a return of `asWritten`.
   - Every case it sends there went to the call on main, under the same crossing. `Placing.across` is
     `EqualityClasses.crossing`, read where main's decision was made.
   - **`eq`:** its parameters are `Any[1]`, so a side always holds a value, and `eq(1->cast(@Number), 1D)` (false, being
     listed) does not change.
   - **The other listed moves** do not reach the new branch: `1 == 1D` true, `at(5) == 1.0` raising, and the
     toSQLString refusal. `at(5)` is `[1]`, and an Integer against a Decimal returns `asWritten` at `:94-98`.
   - **Lite's door** is untouched: lite's own functions return early.
   - **The other paths:** the lowering of `equalAsWritten` is unchanged on the train (`git diff` of `lowering/` shows
     only the `assertPlaced` lines). The returned call is `decided`, or `decided.calling(..)`, which keeps the mark. So
     `Venue.assertPlaced` passes.
3. **No new hook, flag or call site. CONFIRMED.**
   - `aSideAlwaysHoldsAValue` is a private static predicate over the program's multiplicities. It is not an interface,
     a function-typed field or an enum constant with behaviour, and it does not read a door or an edition.
   - `kind == EQUALITY` compares a fact of the comparison, not who is asking. The same method already branched on `Kind`.
   - The guards:
     - `OneSeamLedgerTest` finds hooks from the types that are implemented and installed. There is no new type.
     - `EditionReadsLedgerTest` does not count a class's calls to itself.
     - `OneEqualityLedgerTest` does not count `OutsideAStoreQuery`.
4. **No fallback or default. CONFIRMED.**
   - The branch returns main's documented answer: "equal([], []) is true in legend-pure: only a side that is never
     empty makes the answer the types' alone" (`PureCrossTypes:104`).
   - It does not guess on an unknown type, because the types are known (`across`, or two exact types).
5. **The test reaches the pass. CONFIRMED by trace; the database's values are PLAUSIBLE (not run).**
   - **The query level is not unrolled.** `UserCallInliner.literalArms:1458` unrolls a `filter` only inside an inlined
     body (`stack` non-empty) or for a verdict source. `verdictSource` is false on the product's inliner (`:162`).
     - So the query-level cases keep `TypedFilter` (`|[1, 2]->filter(..)->first() == ..`, and the String-against-number
       case).
     - `LiteralUnroll:750` folds `first()` only over a spelled list, so both sides stay `[0..1]`.
   - **`u::firstsMeet` and `u::textMeetsNumber`:**
     - Their arguments are rewritten at the caller's level before `stack.push` (`:876`, `:931`), so they are not unrolled.
     - In the body they are reduced terms, which `rewrite` does not touch again. So `$a->first()` stays `[0..1]`.
   - **`u::computedMeet`:**
     - It is unrolled in the body (`:1513-1545`), but `$x * 2 > 3` is not folded: `LiteralUnroll:581-588` folds an
       ordering only over two `TypedCInteger`.
     - Each element is therefore a guarded `[0..1]` `TypedIf`, which is no spelled list, and `first()` stays `[0..1]`.
   - **Which cases discriminate:**
     - At legend-engine's door: the Integer-against-Float computed case, the String-against-Integer case and
       `computedMeet`.
     - At legend-pure's door: `computedMeet`, `firstsMeet` and `textMeetsNumber`.
     - 33d72e4f answers each of these `false` and main answers `true`, so 33d fails the test.
   - **Placement:** legend-pure's door places a body's code too (`planner.Placement`: "whichever door admitted it").
   - **Cases that do not discriminate, but are harmless:**
     - `[1]->filter(x|$x > 5)->first() == [1.0]->..` and `u::computedEmpty()`: both sides are empty, so they answer true
       on all three commits.
     - `computedEmpty` folds `1 > 5` to an empty list, which is still `[0..1]`.
6. **The record.** `BUILD.md`'s corrected paragraph and the test's comment describe the code as it now stands.

## Follow-ups (do not hold the landing)

1. **The time the multiplicity is read. PLAUSIBLE no move.**
   - The types are recorded where the call is placed (`Across`). The multiplicities are read at the pass, after store
     resolution. Main read both where the call was placed.
   - This commit did not introduce it: the venue spike's pass (`da46237fc0`) already handed `PureCrossTypes.neverEmpty`
     the call as it stood at the pass.
   - I found no rewrite between placement and the pass that changes an operand's multiplicity:
     - a model-to-model filter is placed after its substitution (`StoreResolver.placedFilter:3152`, `:3387`);
     - frame reads are spliced by the inliner's hook before placement;
     - `StackBuilder:170` keeps the multiplicity.
   - If one exists, record the two lower bounds with `Across`, as the types are.
2. **The database's null-safe `=` for an equality whose sides may both be empty.**
   - Example: `2 IS NOT DISTINCT FROM 2.0`, which is true. legend-pure answers this false (two types).
   - This behaviour is main's own, and `PureCrossTypes`' javadoc names it. I found no `SEMANTICS_REGISTER` row for it.
     Check whether it is recorded.
3. **The String-against-Integer expectation** ("Boolean true") rests on the database coercing `'2'` against `2` in a
   null-safe `=`. It was measured on main by the worker and not re-run here. If a database lane refuses the comparison,
   the expectation is the database's, not this commit's.
4. **Older follow-ups that still stand:**
   - `insideAContainer` repeats `PureCrossTypes.container`.
   - `OutsideAStoreQuery` now holds comparison decisions that no equality ledger counts.

VERDICT: land
