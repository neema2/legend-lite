# Piece 2A: the audit of the stacked fixes (18b5d69e..e4d20fde, 2026-12-06)

The range audited:
- `18b5d69e`: step 1's head (`9f268a55`, PR #151) merged into 2A's previous head `3e2b7fb1`.
- `bc3a44d0`: the fixes for `audit-FIXES.md`'s findings.
- `e4d20fde`: the fix for the equality matrix's regression. A keyed object in a map's value was compared by every field.

The auditor was an independent subagent, read-only, given the diffs, the rules and the previous audit's list, never the author's conclusions. It ran no Bazel. Its verdict was **LAND AFTER FIXES**, with one MUST-FIX that predates the range but that `bc3a44d0` now relies on.

## Verified

- **The merge adds nothing beyond its parents.** `git show --remerge-diff 18b5d69e` is empty, and `git merge-tree` gives the same tree.
- **`OrderView.java` equals main's.** The new unit test fails without the fix.
- **A navigation from a pick reads the pick it starts from.** The new test fails on the old code. A pick held to one row (`assertSize`) stays admitted (`getter::testGetterTwice`).
- **The three test inputs are main's `at(0)` again,** not weakened.
- **No pin moved in the range** beyond the date in `CoreContractLedgerTest`'s comment.
- **No hook, flag, call site or fallback was added.**
- **The counts in `docs/GATES.md` are exact on both lanes** (recomputed against `837c14a5`):
  - 151 `assertEquals`, 8 `assertSize`, 3 `assertEq`, 2 `assertSameSQL` and 1 `assertEqWithinTolerance` read `assert`;
  - 8 routing `assertEquals` read `assertSameElements`.
  - No per-test verdict moved.

## MUST-FIX

**M1. `OrderedAsserts.aPlansEnvelope` (:332-349) exempts any `<execute>.values`.** The envelope holds one result only for a relation or TDS query, and class-rooted plans run too.
- At a compatibility door, `$p->execute([], []).values->at(0)` over `Employee.all()` is a pick by the database's order, and it passes silently.
- 2A deletes `ScanOrder` from main code, so nothing steadies that order. Ruling 5 refuses this case.
- Fix: exempt only a plan whose query lambda ends in a relation or TDS, with a refusal test.

## Folded in with M1 (the orchestrator's disposition: each closes a possible silent pass or wrong answer)

- **`HostSides.writable` lists the carriers of instances and defaults any other type to writable,** which is the unsafe side.
  - Still missing: a parameterised user class, `Result<…>`, and a `TypeVar` that survives typing.
  - The fix flips it to an allowlist: primitives, `PrecisionDecimal`, enums and relations. The javadoc is corrected and a Map unit test added.
  - A verdict that moves is held for the orchestrator.
- **`readsARawGrid` (:283-325) follows the first child of any call,** so `concatenate($rs.rows, X.all())->at(0)` is exempt. The fix narrows it to the order-keeping calls, as `readsActivities` does.
- **The pinned case gets a unit test:** `assertSize` first, then a pick and a navigation from it, admitted.
- **BUILD.md is corrected.**
  - Follow-up 2's stale reference goes.
  - It notes that `18b5d69e`'s message says the edge goldens were regenerated in the next commit, which none was. The textual merge stands, and the confirming round must show the edge golden net green.

## Left as follow-ups

- **Option (c),** a pick from a navigation of an object held to one row: the user's word is pending (follow-up 9).
- **`assertedOne` compares typed nodes with `Objects.equals`** (follow-up 10).
- **The raw-grid exemption itself is the orchestrator's follow-up, not a user ruling.** It is inconsistent with `OrderView`, which calls the same grid INCIDENTAL for `assertEquals`.

## Not verified by the audit

- **No test result:** the confirming round runs on the final commit.
- **Whether fix 2 newly refuses a corpus test** that binds an unpinned pick and navigates from it. The round's item 5 answers this.
- **Whether any corpus test reads a class-rooted plan by place.**
