# Date precision, round 2 (the separate fact): the independent audit (2026-12-05)

Subject: `origin/claude/spike-datetime-precision-f4703r` at fe889107, against main 837c14a5, as it would land. The
auditor read the code only, built nothing, and was given the diff and the rules, not the author's conclusions.

## Numbers (neither growth pin was moved, so these guards are red)

- **CoreContractLedgerTest:** 1,368 -> 1,369.
  - Net +1: `ofValue`, `Column.date()` and an 8-argument `Column` added; the 7-argument `Column` and
    `PureDateLiteral.trimmed()` dropped.
  - Avoidable down to 0: one core `Column.named(String)` would serve `HostSideBatching` and `PlanRunner.named`.
- **OneEqualityLedgerTest:** 13,857 -> 13,873. The +16 is all in `MixedEncoding.java`.
  - It is a tagged slot's presentation kind, counted under the file rule, not comparison code.
  - It can be reduced by trimming javadoc, or by dropping the plan-time refusal in favour of 7c7085f1's run-time one.
- **ArchitectureTest#loweringDependencySurfaceIsPinned (invariant 6h): red, by reading.**
  - It lives in `//core:guardrails_edge`, which the spike never ran.
  - `DateCtorRule` and `MixedEncoding` now reach `compiler.spec.DatePrecisions`; the rule admits `compiler.spec.typed`
    only.
- **Shrinks to pin down:** SideShapes 281 -> 261, channel B judge chars 667,997 -> 651,405, the `trimmed` writer row.

## Checks

1. **Where the precision is decided: PARTIAL.**
   - No type-checker code calls `DatePrecisions`. The plan side and the lowering run it on demand, on the tree after
     inlining. `statedType` re-types Date as DateTime at lowering time, so round 1's S3 was moved, not fixed. The fix
     is for the Typer to give `adjust` its input's class.
   - An hour or minute literal gets kind "DateTime" (a pre-existing default).
   - The Presenter (:445) guesses a nested value's origin by its digit count.
2. **A new hook or flag: PASS.** The digits are data about the value.
3. **Data loss: PARTIAL.**
   - `presentedAt`'s refusal is correct.
   - Stated digits beyond what the database's TIMESTAMP holds (`parseDate`, or `adjust` NANOSECONDS on a
     microsecond database) are padded over the database's cut and labelled WRITTEN. The loss predates the spike; the
     false label is new.
   - MongoDbDecode never applies `RowDecode.stated`, yet ColumnFacts marks the column WRITTEN.
4. **The trims: PARTIAL.**
   - ValueBridge's is gone and now refuses by name.
   - SideShapes.valueLane's is gone; unstated sides carry nine digits, and the host judge compares instants.
   - The Presenter's MINIMAL refusal cannot be reached. A nested nine-digit date is refused with an
     IllegalStateException.
   - A fourth trim is not in the inventory: `PureValueText.dateTime` (the print rule's toString) still trims.
   - What users see for unknown digits:
     - lite's door and legend-engine's JSON: unchanged;
     - legend-pure's door: a refusal where main trimmed;
     - a mixed selection on the product road, in every edition: a plan-time refusal, including whole-second values
       main answered correctly.
5. **7c7085f1 alone: PASS.** It applies cleanly to main and is independent of the rest. On main it turns the silent
   cut into a run-time IllegalStateException with no error phase. It was run only on DuckDB.
6. **The guard numbers: CONFIRMED** (above).
7. **Other rules: PARTIAL.**
   - Invariant 6h (above).
   - DatePrecisionProbeTest asserts nothing and is committed into core's integration lanes.
   - `trimmed()` is dead code.
   - PlanJson writes a new `date` field without bumping VERSION (61).
   - No `default ->`, no SQL in the lowering, no Java computing a value.

## Findings

- **MUST-FIX:**
  - M-a: invariant 6h is red. Move what the lowering reads into `compiler.spec.typed`, or have the type-checker write
    the fact on the node.
  - M-b: the two growth pins. The user's word, or bring the contract to 0 net.
  - M-c: MongoDB, by reading and not run. A root literal of 1 to 3 digits comes back at nine digits under WRITTEN; one
    of 4 to 6 digits is now refused. Apply `RowDecode.stated` in MongoDbDecode, then run the MongoDB lane.
  - M-d: S118's replacement by a refusal at legend-pure's door is the user's ruling, still pending; the row is stale.
- **SHOULD-FIX:**
  - S-a: DateCtorRule picks the carrier per call node, but the fact is per root. A fractional `date()` under map,
    match or fold is refused at legend-pure's door.
  - S-b: cap the stated digits at the dialect's TIMESTAMP precision, or refuse at planning.
  - S-c: the Presenter: remove the unreachable branch, replace the digit-count guess, and use a typed refusal (also in
    `presentedAt`).
  - S-d: `PureValueText.dateTime`'s trim.
  - S-e: bump the plan version.
  - S-f: delete the probe test and `trimmed()`.
  - S-g: ledger the new product-road refusal for mixed selections.
- **Round 1:** M1, M2, M3 and M4 fixed; S3 partial.

## Verdict

- (a) 7c7085f1 alone: land, after the H2 and SQLite integration lanes.
- (b) The separate-fact form: land after fixes (M-a to M-d and the user's rulings). The design is sound and beats the
  in-type form.
