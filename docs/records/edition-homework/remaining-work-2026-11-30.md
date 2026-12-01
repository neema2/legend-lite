# What remains after steps 8 and 9, and how to attack it (2026-11-30)

*Written at the user's request (2026-11-30: "if you can write down how we should attack all the remaining we can do
that after 8 and 9 land"). Steps 8 and 9 are being built in another account on top of PR #141's branch; this page is
the order for everything else once they land. It replaces the order in `edition-wrap-up-plan-2026-11-28.md` for the
work that page lists after step 7; the rules of "What makes a step done" there still hold.*

*2026-11-30, later: the ORDER of section 2 is replaced by the running list, `WHAT-IS-LEFT-2026-11-30.md` section 3 (its detail `after-step-9-plan-2026-11-30.md`) (the user's order of that
day: the test suites fast again, then B, then one edition, then C, then the types together). Section 2's items,
section 3's questions and section 4's way of working stand as written; that plan points to them.*

## 1. Where it stands (PR #141 at `c745cd36e`)

| Counted by | Value | Finish |
|---|---|---|
| The old comparison code (`OneEqualityLedgerTest.LINES`, 16 files, every line) | **12,188** | under 12,556, the number before step 6B, counting these files alone; with the clean classes (1,371) and the code moved into them counted, 18,894 lines against 18,850 at `ec4e388b3` (+44, the landing audit of 2026-11-30): **not met in total** until C folds the old files in |
| The clean equality classes (`lowering/Eq*`, `EqualityFacts`; ceiling) | 1,315 (1,500) | the one place a comparison is written |
| The whole-side comparison's own forms (`SideEqualities.Pair.Form`) | 0 | 0: **met** |
| The test checker's own judging path (`tp.row(` in `DatabaseJudge`) | 0 | 0: **met** |
| Asserts the database checker judges with a comparison of its own | 0 in `VerdictSql` and `SideEqualities` (`OneEqualityGuardTest`'s `CHECKER` list, which reads those two files only) | 0 across the checker, guarded (B7) |
| Places outside the clean classes that write a comparison of two user values | 50 sites in 15 files (census of 2026-11-29, `step-6b/comparison-sites-census-2026-11-29.*`, before phase 3 moved 19) | 1 class |
| The grid, wrong places (`tools/equality-measure`, run m6) | DuckDB 123, H2 416 | no row worse at any step; down to the named database refusals |
| Database-checker give-ups in the PCT lanes that run both checkers (round 26) | 0 UNJUDGED, 0 DECLINED of 2,608 verdicts | stays 0 |
| Verdicts decided in Java at planning (round 26) | 5 bodies, all `assertIs` | 0 |

Landing on `main` (the user, 2026-11-30): CI on every OS, the six database lanes and the heavy run on `c745cd36e`,
and an independent audit of `ec4e388b3..c745cd36e` are running; what they find is fixed in one commit, confirmed by
CI, and the PR goes to `main` on the user's word.

## 2. The order after steps 8 and 9 land

Each part says what it deletes or moves, how it is judged, and what may need the user's word. Every part follows
section 4's cadence.

### A. Take steps 8 and 9 in

Merge `main` (with 8 and 9) into the working branch; never rebase it. Run the grid, both guard groups and the
probe sets of 2026-11-29 (section 4) against their baselines before anything else changes: steps 8 and 9 touch
`AssertVerdicts`, `VerdictQueries`, `DatabaseAsserts`, `HostAsserts`, `TestPlanner` and `JudgePlans`, the files B
edits next.

### B. The test machinery orchestrates and decides nothing (the user's goal of 2026-11-29)

The user: "the tests not to have special logic outside of the project - so the tests actually reflect and TEST what
the product/platform actually does ... (except the java host which is exactly explicitly that carved out exception
as a check on the product)". The audit of 2026-11-30 (its report is summarised here; read-only, at `a497d47b6`) found
where the database checker still does the product's work. In order:

1. **Let the database checker's reports be heard.** Under both checkers `testexec.IsolatedRun.conclude` passes the
   listener the host run's reports only; the database run's are compared, never forwarded, so a database give-up
   could never reach a lane's ledger (round 26 had to run the database plans apart to count them). Forward them, and
   ledger an UNJUDGED like any failure. Small; first, because every later step is measured through it.
2. **Plan each side exactly as the product plans a query.** Today every side the database checker reads is lowered
   on a verdict-only lane (`SidePlanner`, `BodyPlanner.lowerAndPrepare(..., identityLane)`: objects laid
   out with an extra `__canon` field, `withInstanceIds` for the product's `withObjectIdentity().withDeclaredEgress()`)
   and wrapped by `CanonicalRenderSql.wrapWithCanon` / `wrapTdsCanon` (extra `__canon<i>` and per-cell text columns,
   a forced scan order, a rewrite of the cells' egress, an ordinal). The wrapper's by-products still decide Pure
   kinds from SQL types (`CanonicalRenderSql`, `Type.kindOfSqlType`, feeding `DatabaseJudge`'s `eKind`/`aKind`,
   `numberKind`, `oneKind`) and are where most give-up paths start. Delete the lane and the wrapper; a side's kinds
   come from the type-checker alone (invariant 1); `SideEqualities.unprinted`, `valueCells` and the
   `heldAsItsKind` gate go with them (they undo the wrapper's prints). Judged by: every lane's verdicts unchanged or
   corrected (each moved answer to the user with its reason), the channel-B judge sizes down, the grid no worse.
   Expect identity asserts that passed on the verdict lane to raise as the same expression raises in a query: a
   product bug where the product should answer, fixed in the product.
3. **Run the product functions the asserts name.** (a) A lineage tree's print: `compiler/spec/LineageTreeLines`
   rewrites `assertEquals(<golden>, $tree->relationTreeAsString(...))` to a comparison of lines, so the product's
   printer never runs; compare the printer's own text. (b) `assertJsonStringsEqual`: `VerdictQueries.
   throughJsonPrettyPrint` removes `parseJSON` and `toPrettyJSONString` from the actual side, and the two documents
   are put in canonical form in Java (`sql/Json.canonical`, `JsonKeyOrder.sort`); run the product's functions, and
   decide with the user whether "the same JSON document" becomes a product function or stays the assert's own
   definition (today's record). (c) `assertTestData`: `GeneratorSplice` and `TestDataPlanner.same` replace the
   assert with the generator's own comparison; make it the product's `assertSameElements` over the loaded rows.
4. **No verdict decided in Java.** `assertIs` (`AssertVerdicts.isDecided`, 5 PCT bodies) compares static type names;
   the product has no rule for `is`. Either the product answers identity (it has object identities) or `is` is a
   ruled refusal on lite's door, the user's call. `assertInstanceOf` (`VerdictQueries`, a `TypedCBoolean` of `isSubtype`) decides from
   the types where the product's `instanceOf` would answer (it answers `1->instanceOf(Integer)`, probed); plan it.
5. **Delete what no longer runs.** The give-up paths (`DatabaseJudge.unjudged`, about 35 reasons) fired 0 times in
   PCT; measure the core suites through B1, then delete each reason that never fires and fix each that does. Then
   the canon members left dead by B2 (the enum frame, the map, instance and identity canons).
6. **The small ones.** Java constants re-encoded as VALUES rows (`DatabaseJudge.constantSide`,
   `VerdictSql.constantPlan`); the `^TDSNull()` cell written as the string `"␀"` (`VerdictQueries.tdsNullSentinel`);
   `SideEqualities.asItsKind`'s cast to `DECIMAL(38,18)` (loses a scale past 18); the comment in
   `DatabaseJudge` (the vectorised `assertEquals`) that the product's `==` over a list "drops a Decimal's scale" (probe it: if true, a
   product bug); the Variant failure record written `? {"a":1}` where the host writes `"{\"a\":1}"`.
7. **Widen the guard so it cannot come back.** `OneEqualityGuardTest`'s checker scan reads `VerdictSql` and
   `SideEqualities` only, for comparing instructions only. Extend it to `DatabaseJudge`, `AssertVerdicts`,
   `VerdictQueries`, `CanonicalRenderSql`, `SidePlanner`, `LineageTreeLines`, `GeneratorSplice` and
   `TestDataPlanner`, and add a rule that no Pure type is decided from an SQL output type outside the type-checker.
8. **The test environments.** PCT channel A's `ValueBridge` converts values before legend-pure judges them (a date's
   precision trimmed, a Float made a BigDecimal, JSON numbers split by json-simple's rule): it re-spells only, or
   the difference is recorded. The corpus's H2 workspaces register Java functions (`core/src/test/.../testbackend/H2Backend`:
   lpad, rpad, split_part, md5, base64 and others) the product's H2 never has: delete them, or record each body that
   needs one.

9. **The host checker's enumeration leniency (F2).** The host checker passes an enumeration's value against the
   String of its name (16 places in the grid, under `assertNotContains`). Fix the host to the rule; at
   legend-engine's door the host answers as legend-engine does, that answer read in its sources or run first, never
   recalled (the user, 2026-11-30: "F2 yes fix but also needs upstream door for engine", then "put it on next follow
   ups to fix with the rest of the work we need to do to move all the stuff out of test into platform").

### C. One equality, as code

The ledger is under its start, but the comparison is still written in several places: fold `Equalities`,
`TaggedLists`, `SideEqualities`' value half, `InstanceEquality` and `MixedEncoding`'s comparisons into the clean
classes, one carrier at a time, the grid identical after each move (task list of 2026-11-29, phase 3's "next";
the census's 50 sites). Done when one class writes the comparison of two values, guarded, and the ledger's files that
are left hold no comparison of their own. After B, because B deletes the checker-only callers C would otherwise move.

From the landing audit of 2026-11-30 (deferred, each confirmed by reading): `Lowerer.comparedByForms` catches
`EqForm.NoForm` and returns null, the phase-0 revert to the landed rule six corpus tests rely on (invariant 4: give
such a key its rule, then delete the catch); type decisions in the lowering (`EqSame.readsAsDecimal`, a third copy
of the literal rule beside `compiler.spec.NumberLiterals` and `HeldKinds.readsAs`; `EqTagged.anEnumAgainstAnotherType`;
`EqMember` and `MixedEncoding` re-typing a side from the lowered SQL; `EqForm.held` reading through casts) move to the
type-checker (invariant 2); `EqSame.SAME_TYPE` repeats `KindFamilies.EACH_TYPE` as a lambda the doors' guard does not
see: one relation, or a guard that sees it; `OneEqualityGuardTest` only prints a count under its pin (a file can
shrink and grow back): make it fail; probes owed: a tolerance at its exact boundary over Floats, `EqSame.overMapKeys`
reading `MAP_VALUES` in the written entries' order, `byItsNumber` normalising a Decimal key only to scale 18, and the
synthetic views (`atMostOne`, `valuesOf`) that `EqForm.held` reads as an author's upcast.

### D. Wrong answers, by database

DuckDB's 123 and H2's 416 wrong places in the grid (H2's are mostly lists it does not have: recorded, not fixed, by
the user's rule of 2026-11-29); phase 4's list (map keys compared by equality, an Integer and a Float through Number
under deduplication, the host's `assertNotContains`); ClickHouse's grid errors (548 runs; three dialect fixes probed
with the ClickHouse lane, parked unverified on `claude/one-equality-parked`); Postgres's Nil side bound as text
(`assertEquals([]->toOne(), value)` raises "integer = text") and its measure (169 of 210 when last read). The
dialect-only fixes can run in a second session beside B, since they touch no file B touches.

### E. Part 2, re-read

Class instances, tables and mixed lists (parked on `claude/step-6b-next`). Read it against the code after C: what C
and D did not already do is listed and done, item by item.

### F. The rest of the door's table into the type-checker, then step 10

`round`, `substring`, the raise checks and the sort and extreme ties move to the type-checker's side as the
comparisons did in slice 7. Then step 10: the old switch machinery deleted, and the guard on for each rule
`AGENTS.md` still marks "[CONVENTION until ...]".

### G. Step 11

Full rounds on every database, an outside audit, one pull request to `main`, the user's word.

## 3. Open for the user

- `is` (B4): the product answers identity, or `is` is refused on lite's door.
- "The same JSON document" (B3b): a product function, or the assert's own definition.
- `eq` over two Pairs or two Lists (Pure: identity; lite: by value) and `eq(1, 1D)` (Pure: false; lite: true).
- A recorded lite inconsistency, not fixed: `abs(1.5 - 2.5)->cast(@Number) <= 1->cast(@Number)` is false, while
  `abs((1.5)->cast(@Number) - (2.5)->cast(@Number)) <= 1->cast(@Number)` is true.
- The explicit yes to slice 7's pins 314 / 17 / 102, and deleting the scratch branches left from slice 7.

## 4. How each part is done

- **The fast loop** (`AGENTS.md`): compile and probe in the working tree; never a Bazel run there while a worker
  builds. Probe sets with their baselines (both checkers, DuckDB and H2): per-element, emptiness, JSON, tolerance,
  two tables, `assertTdsEquivalent`, `assertError`, Variant tables and negative tolerances (131 bodies, 2026-11-29
  and 2026-11-30, in the orchestrator's scratchpad until committed as a probe file); the grid (80,124 cells per database); both guard groups; the ledger and the pins.
- **Per part:** one real build and the PCT lanes by the worker session (it measures the judge's SQL per test and the
  ratchet diff, which is applied by hand); one independent audit, given the diff and the rules, never the author's
  conclusion; the database lanes and the heavy run at each milestone (A, B, C, D, F), started without asking.
- **Every report leads with the ledger**; every answer that moves and every new difference from legend-engine goes
  to the user with its register row; a pin moves only with a dated note, the one-equality ledger's up only on the
  user's quoted word.
- **Kept so they are not lost** (from the wrap-up plan): the lean-SQL follow-up
  (`database-recheck-2026-11-26/START_HERE.md`); about sixty time-series words whose refusal check sits on rows a
  later filter drops; the `map` guard's gap inside nested filters; step 8's decisions D7 to D10.
