# Piece 2A: the confirming audit of the post-audit fixes

2026-12-06. Auditor: an independent subagent at high effort, read-only (nothing built or run), given the diff, the first
audit (`audit-BUILD.md`) and RULINGS items 5, 6 and 16. Subject: `27ca4b58..3e2b7fb1` on `claude/build-piece2a-f4703r`.

**Verdict: land after fixes.**

## The first audit's MUST-FIXes

1. **Fixed.** The H2 roster and the edge golden lines for `testGenerateNecessaryTableColumnsForSingleTable`. The host
   ledgers, test by test against main: that test is the only verdict that moved. 48 lines go assertEquals -> assert (the
   exact forms), 16 go assertEquals -> assertSameElements (eight `query::routing` tests per lane, S131 through
   `frameLetsSeen`), FAIL messages lose ScanOrder's `_ROWID_`.
2. **Fixed.** `CoreContractLedgerTest` 253 -> 254 quoting item 16. Nit: dated 2026-12-05, the ruling is 2026-12-06.
3. **Partly fixed: MUST-FIX.** `OrderView.java:257-260` skips a lambda argument, so `helper(|X.all())` reads DEFINED
   where main reads INCIDENTAL, against the file's ruled principle (`:19-26`) and `leastOrdered`'s javadoc (`:321-322`).
   No corpus verdict depends on it; its one beneficiary, `graphFetch::domain::testGraphFetch`, is on both fail rosters.
   Fix: delete the arm.
4. **Fixed for the plain case.** `positionRead` follows a let (`OrderedAsserts.java:362-375`), tested; at the door
   `letReadsInPlace` substitutes the let's value; an unrewritable read is left as written and then refused by lite.

## New in the fixes

- **Option (c) hides more than its follow-up records** (`OrderedAsserts.java:371`): its early `return null` also hides
  the pick a navigation starts from (`let f = X.all()->at(0); let e = $f.items->at(0); ...`). Fix: keep checking the
  pick. Option (c) itself is the orchestrator's deferral of part of ruling 5: for the user.
- `assertedOne` (`:249-263`) is sound in principle; gaps: a re-bound name, a statement with effects in between.
- The reach check (`:411-413`) is exact. Grouping by value (`:448-464`) is still inexact for a user call or an instance
  other than `^TDSNull()` (by identity) and for `1` vs `1D` (equal under the equality rule, counted apart).
- `inPlace` (`:147-155`) ignores a `let` inside a lambda's body that re-binds the name.
- `EdgeOnlyDataTest.switchesOn` can only err strict; the planted `Switched` bites.
- Not measured or recorded: ruling 5's list of lite, core and PCT tests the widened refusal refuses (only the corpus is
  stated); the lean-SQL corpus pins (about 25 tests a lane gain one assert); door parity H2's refusal counts (the moved
  test is listed under LIST_GET). The last two are heavy, manual lanes.
- No unit tests for `assertedOne`, option (c), or OrderView's user-call arm. GATES.md's reason should name the
  function-name changes too.

## Pins

Only `CoreContractLedgerTest` moved, dated, with the user's words. The H2 roster lost one line (a shrink).
`IdentityGuardrailTest` recount: 202, under its pin of 207.

## The orchestrator's disposition (2026-12-06)

Fixed in the stacking work: MUST-FIX 3 (the lambda arm deleted, with a unit test), option (c)'s hidden pick (with a unit
test), the pin line's date, GATES.md's wording. Reported with the confirming round: every core, test-runner or PCT test
newly refused (ruling 5). Run by the heavy session on the merged head: door parity and the lean-SQL corpus. The rest are
follow-ups.
