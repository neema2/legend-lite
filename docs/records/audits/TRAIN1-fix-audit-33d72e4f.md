# Landing train 1, fix commit 33d72e4fec (parent 98e3acafeb, main 2a35b99442): independent audit

I read the code only. I ran no Bazel and edited nothing. CONFIRMED means traced through the code at the named
commits. PLAUSIBLE means the trace holds but the database's value was not run.

## Blockers

### B1. B2(b) is not resolved. Its pinning test never reaches the maybe-empty branch: the inliner folds the pinned sides to single values before placement. CONFIRMED (code paths); PLAUSIBLE (main's database value)

**Where:**
- Fix: `core/src/main/java/com/legend/compiler/spec/edition/OutsideAStoreQuery.java:94-106`. An EQUALITY across
  never-equal types (`EqualityClasses.neverEqual`, e.g. Integer and Float, or String and a number) is always
  `answeredNeverEqual()`, whatever the sides' multiplicities.
- `core/src/main/java/com/legend/lowering/Lowerer.java:4037-4047` then lowers it. Where both sides may be empty,
  `bothMayBeEmpty` gives `Equalities.sameOnlyWhereBothEmpty`: false wherever either side holds a value.
- Main: `edge/PureCrossTypes.java:105` (`neverEmpty(c) ? falseOf(c) : c`) left a maybe-empty equality as the
  `equalAsWritten` call. That lowers through `AsWritten.equal` -> `Equalities.nullArms` (`=`) ->
  `Lowerer.written:421-424` -> `Equalities.emptySidesAsPure:57-63`, which is `NULL_SAFE_EQUAL` over the two values.
  That is the database's comparison.

**Scenario:** legend-engine's door, outside any store query, with sides that are not literal lists:
`[1, 2]->filter(x|$x * 2 > 3)->first() == [2.0]->filter(x|$x * 2.0 > 3.0)->first()`.
- The same holds at legend-pure's door in a function body. There `PureCrossTypes.inBody` leaves the
  `equalAsWritten` call, and the pass answers it.
- The same holds for a String against a number with maybe-empty sides.

| Commit | Answer |
|---|---|
| main 2a35b99442 | the database's `2 IS NOT DISTINCT FROM 2.0`, true (PLAUSIBLE: not run) |
| head 98e3acafeb | false |
| fix 33d72e4fec | false (unchanged by this commit) |

**Why the measurement missed it:**
- The cases pinned in `UpstreamTiesTest.containersOutsideAStore_areTheDatabases` (lines 350-378) are
  `[1]->first() == [1.0]->first()` and `['1']->first() == [1]->first()`.
- The inliner's `rewrite` runs `LiteralUnroll.fold` on every node (`UserCallInliner.java:1726`). `fold` turns `first()`
  of a spelled non-empty list into its element (`LiteralUnroll.java:749-756`). The statement is stamped only after that
  (`UserCallInliner.java:265`). Main does the same (its `:1727` and `:420`).
- So at legend-engine's door both commits answer `1 == 1.0` with never-empty sides: false and false.
- At legend-pure's door the query is refused at admission (`PureComparisons.asPures`) and never reaches the pass.
- The test therefore does not test what its name says ("two sides that may both be empty answer as before").
  `BUILD.md:557-560` ("measured unmoved") rests on it.
- At legend-engine's door this is the plan of record's item 28 (legend-engine's Java: `1 == 1.0` true). It moves
  without the user's word.

**Smallest fix:** choose one.
- (i) Restore main's split in `asLitesComparison`. When the kind is EQUALITY and neither side is never-empty, return
  `asWritten`, as `PureCrossTypes.neverEmpty` did. Pin it with the non-foldable scenario above at both doors (at
  legend-pure's in a body), run on main first.
- (ii) List the move and post it to the user: legend-pure's door goes toward Pure; legend-engine's door is item 28's
  case. Correct `BUILD.md:557-560` and the test's name and comment.

## Checked, no blocker

- **B1 restored. CONFIRMED.**
  - `ofTwoExactTypesHeld` (`ExactTypes.java:45-50`) asks the held types with no literal exception. The door uses it
    alone (`OutsideAStoreQuery.java:93`).
  - Membership and index still need `across != null`, the declared types' crossing, as main's `crossing` did.
  - Against 98e, the only moved answer is a literal Integer against a computed Decimal. It is back to false, -1 and
    false, as on main.
- **The B1 tests discriminate. CONFIRMED by trace; not run.**
  - `[1D, 2D]->filter(x|$x > 0D)` and `2D - 1D` are not folded: a Decimal compare and arithmetic are the database's.
    So the cases reach the pass, and 98e would fail them.
  - Files: `UpstreamTiesTest:321`, `PureMeaningEngineTest:718-722`.
- **Lite's own `eq`, `assertEq`, `assertNotEq` and the database judge are back to main. CONFIRMED.**
  - `ExactTypes.ofTwoExactTypes` is now textually equivalent to main's `EqSame.ofTwoExactTypes`: the same upcast reading
    (`upcastHeld` = `EqForm.held`), the same exactness test, and main's single-literal `readsAsDecimal`.
  - Every caller is checked: `EqSame.eq:341`, `AssertVerdicts:895` and `:924`, and `DatabaseJudge:206`. The 98e
    list-of-Decimal-literals branch (`written`) is gone, so shapes like `eq(1, [1D])` read as on main again.
- **B2(a) restored. CONFIRMED.**
  - A pair, list or map side returns `asWritten` on every path: the early return, or `insideAContainer` at `:102`.
  - `ofTwoExactTypesHeld` cannot be true for a container. Main returned the call for containers whether or not a
    crossing existed.
  - The `UpstreamTiesTest` pair and list cases (true, DuckDB) and the `PureMeaningEngineTest` SQL-shape check
    (`'a')=JSON_OBJECT(`, which the never-equal `COALESCE('l'||..='r'||..)` form cannot contain) both discriminate.
    PLAUSIBLE: not run.
- **No new hook, flag or call site. CONFIRMED.**
  - `insideAContainer` is a private type predicate over the program's types.
  - `ofTwoExactTypesHeld` is a static method with one caller.
  - No interface, no door or edition read, and no new public entry into `OutsideAStoreQuery` (`EditionReadsLedgerTest`).
    No new reach from the test runner (`CoreContractLedgerTest`).
- **No new fallback or default. CONFIRMED.**
  - `kind = across == null ? EQUALITY` predates this commit, and is determined: with `across` null only `eq` reaches it.
  - The container return restores main's documented answer. It is not a guess.
- **Guards.** `ExactTypes` stays in `OneEqualityLedgerTest`'s CLEAN list (ceiling 1,500; the file is about 58
  lines). No exact pin covers `OutsideAStoreQuery`'s size.

## Follow-ups (do not hold the landing)

1. **An upcast side under `eq` at the door. PLAUSIBLE no move.**
   - Case: `eq(1->cast(@Number), 1D)` or `eq(1->cast(@Any), 1D)`, outside a store query.
   - The declared types give no crossing, so main left it to `eqAsWritten`: likely false through the tagged `EACH_TYPE`
     comparison.
   - 98e and the fix answer false by the held types.
   - Probe once.
2. **Two statements of "a container side".** `insideAContainer` now repeats `PureCrossTypes.container`. Consider one
   statement once the edge's copy is deleted.
3. **Old audit's follow-up 4 is closed by this commit.** `ExactTypes.written` is gone.
4. **Old audit's follow-up 1 still stands, as `BUILD.md`'s new paragraph confirms.** Under the user's "only compiled"
   ruling, compiled legend-pure answers `in` and `contains` of an Integer against a Decimal true. Lite answers false
   at legend-pure's door. That is unchanged from main, so it is no blocker here, but it is unrecorded.

VERDICT: land after fixing 1 blockers
