# Date-time precision, round 4: independent audit of 52979a6a..925af517

"Read" = checked at file:line at 925af517; "inferred" = from reading, not run.

**Verdict: land after fixes.** One blocking item, B1 (a CI lane is red). M1 and S1-S7 are fixed; items 13 and 18 match the rulings. A condition on landing: round 4 did not re-run `corpus_duckdb`, `corpus_h2`, `pct_h2` or `pct_postgres` (SPIKE.md round-4 table). The new pass at the resolver's exit touches every resolved statement, so those CI lanes must be green on the final commit.

## BLOCKING

**B1. The channel B lane is red, and a second pin is hidden behind it (read).**
- `//gates:pct_channel_b` is in CI's `lanes` and includes `pct_channel_b_lite_essential` (`pct/BUILD.bazel:545-550`, `gates/BUILD.bazel:486`).
- `ChannelBLane.held` fails on any growth (`ChannelBLane.java:53-58`). The pin is `ratchets.tsv:4` = 667997 and the measured value is 668,174, so the lane fails (rule b).
- The checks run in order: statements, then chars, then plan JSON (`:47-49`). So `channel_b.essential.judge.plan` (`ratchets.tsv:5`) has not been read since round 3. Its statement texts moved +521 and −344, and the plan carries the new `date` facts, so it has probably moved too (inferred). Item 15 covers only the chars pin.
- **Fix:**
  1. Set `ratchets.tsv:4` to 668174, with a dated PIN MOVES line in `PctRatchets.java` citing RULINGS item 15.
  2. Re-run the lane and read the plan JSON check.
  3. If that pin grew, take the number to the user, as C10's +846 was (`PctRatchets.java:33-38`). Do not move it without their word.

## FOLLOW-UPS (not blocking)

- **F1.** S480 does not say that a date given through a function parameter, a let, or a StrictDate-typed value is decided only at type time. In those cases legend-pure's edition computes where legend-pure refuses (`AdjustUnits.java:126-131`, `statedRank` at type time). Add one sentence to S480; recommended before landing.
- **F2.** `DatePrecisions.common` counts the `fail` branch as a candidate with unknown digits. So `x::adj(0)` in legend-pure's edition has unknown digits: PCT channel A would refuse it, where legend-pure prints the date's own digits. A branch that only raises should not count.
- **F3.** `WrittenDigits`' message still says "after inlining"; facts are now also written at the resolver's exit. It also labels an internal error as phase TYPE.
- **F4.** `MixedSelectionDateTimeTest` still passes on a `DataError`. With S5, such an error for these stated values would be a defect, so drop that catch.
- **F5.** `TypedFrom` and other pass-through wrappers are not in `HeldValues.valuesOf`, so a stated root under `from()` becomes unknown. From round 3.
- **F6.** The inserted `fail` counts as a reached verdict (`StatementEffects.callsVerdict`) for a legend-pure-edition test body. No PCT test has this shape (inferred).
- **F7.** Type `stated`'s memo as `IdentityHashMap`.
- **F8.** For a StrictDate input with `adjust($n, HOURS)`, the raise is cast to TIMESTAMP (the abstract Date) next to a DATE-typed arm. Unrun.
- **F9.** `DatePrecisionStoredTest`'s `now()` check (`contains("T")`) is weak; a Float second below 0.001 gives 5 digits in lite and compiled legend-pure, 4 interpreted.

## Verified correct

- **M1, fixed (read).** `DatePrecisions.java:70-83` memoises by identity and keeps a node whose fact did not change. `mapChildren` keeps identity when no child changed (`TypedSpec.java:123-133`). The statement and its query lets share one memo (`UserCallInliner.java:446-449`). The new `LetSharingTest` case reads a DateTime let twice and asserts one table read and `__let0`.
  - Frames (inferred): `pastes` only matters for relation- or extent-rooted frames (`ProgramFrames.java:62-63`). Their chains are stated in their own inlining, and `TypedFrom`'s children are not dates (`TypedFrom.java:86-92`), so identity holds.
  - Timeseries SQL identical to `main`: the author's run, not checked here.
- **S1, fixed (read).**
  - The pass runs at the resolver's exit (`StoreResolver.java:283-288`), and every `resolve` overload reaches it (`:184-217`).
  - Store reads use `ExprType.stored`.
  - The refusal now has a phase (`WrittenDigits.java:31`, TYPE). No catch of `LegendCompileException` wraps its two readers.
- **S2:** narrowed as the audit asked.
- **S3:** recorded in S118 and pinned by `DatePrecisionDoorTest`.
- **S4, correct, and no test was bent to pass (read).**
  - The Float rule (`DatePrecisions.java:181`) matches compiled `CoreHelper.newDate:395` and the interpreter, which strips a Float's trailing zeros (`FloatCoreInstance.java:29-46`, `NewDate.java:148-150`): 59.990 gives .99, 59.990D gives .990, 11.0 gives .0.
  - `RowDecode.temporalText` presents text-carried values at the stated digits (`:341-345`).
  - The three moved pins are read back through `RowDecode.cell` with the plan's columns (`Lean.java:253-296`). The writer still writes nine digits (`CellText.java:269-271`, S312). Same instants, legend-pure's digits.
- **S5 (read).** `DateTime(9)` (`MixedEncoding.java:1237-1240`) is already the kind for a relation's cell (`:645-648`) and matches the JDBC decode, which reads nine digits (`JdbcDecode.java:317-325`). It is "as read", not a guess.
- **S6, S7:** fixed (read).
- **Items 13 and 18 (read).**
  - The edition is switched on only in `compiler.spec.edition.AdjustUnits` (`:58-65`), called from the type-checker (`Typer.java:409`) in the same pattern as `PlanHandles`.
  - Lite's and legend-engine's editions return the call unchanged (`:63`); a written amount is refused at TYPE.
  - An amount not written becomes `if(amount == 0, adjust, fail(sentence))`, typed as the call (`:88-96`). The product's existing `fail` rule casts the raise to the slot's SQL type on every dialect (`Scalars.java:193-205`). There is no `sql/` or dialect change, no new MIR, and no new hook.
  - The sentences match m4 (`AbstractDateWithSubsecond.java:60-110`), apart from the dropped `+0000`. That is required: `CompatSpellingGuardTest.java:84` lists `+0000`.
  - The rank table matches each class's `add*` methods (Year, YearMonth, StrictDate, DateWithHour/Minute/Second). A zero amount is admitted, as `AdjustDate.java:68` (interpreted) does.
- **Guards (read).** No pin moved in the diff. `AdjustUnits` does not call the `EditionRows` hook, so `OneSeamLedgerTest`'s pins are untouched.
