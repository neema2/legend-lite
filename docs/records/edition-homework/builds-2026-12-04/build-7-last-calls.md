# Build 7: the last calls (the one-edition program, 2026-12-04)

*Branch `claude/build-last-calls-f4703r`, from the guard's branch (`claude/build-guard-f4703r`), the fixed guard merged
in. Three parts were planned (`PROGRESS.md`, "Build 7, the last calls"): (b) the print's hearing asked through the run's
record, (a) the WebAssembly edge handing lite's own paths to the product's tab boundary, (c) the referee's ledger handed
its data at run. (c) is not built: a known remainder for the user (`build-5.md`, its section on the referee's ledger).*

## (b) The print's hearing asked through `BodyRun` (`a8bf803`): NO CALL FEWER

**What changed.** `testexec.BodyRun` answers the print (`printed(side, operand)`) as it answers the word
(`caughtMessage`) and the judgment (`judged`); its getter `hearing()` is deleted, and `TestRunner$Moved#printed` asks
`BodyRun.printed` where it asked the hearing itself.

**What it is, said plainly.** No call fewer: the run still asks the harness's hearing for a print, from the same place
(`TestRunner$Moved#printed`), once per printed side; the call now goes through `BodyRun`. What it gives is that the
hearing is reachable from ONE class: every call of `EdgeHearing` is written in `BodyRun`. Whether that is a place is
the user's to rule: `BodyRun` is the hook's PROPOSED place (HARNESS), not a ruled one.

**The three headlines, before and after (b)** (the fixed guard, on the guard's branch at `d956d80` and on this branch
with (b), `e2c5525`):

| | Before (b) | After (b) | What it means |
|---|---|---|---|
| (i) raw, no places | 639 (the hearing 7) | 638 (the hearing 6) | NOT progress: the chain's bound. Before, `TestRunner$Moved#printed` was itself the caller, so its class's own code and the two calls that reach it by dispatch (`TestRun$Handler` -> `TestRun$Judges.sides`) counted; after, it calls `BodyRun.printed`, which answers a `PrintedAnswer` (no hook, flag or part of one), so the chain stops there. The literal fixed point reads one MORE (6,293 -> 6,294) |
| (ii) method level, no places | 398 (the hearing 7) | 397 (the hearing 6) | the same as raw: the edge implements all three of the hearing's methods |
| (iii) under the proposal (not ruled) | 60 counted (the hearing 3) | 57 counted (the hearing 0) | lowered ONLY under an unruled label (the hearing's place `BodyRun`): the guard refuses it, "a label's drop, not the code's" |
| ways into the HARNESS point | 9 | 10 | one more way in: `TestRunner$Moved#printed` -> `BodyRun.printed`; refused, "up only on the user's word" |

**The pins are left at their values before (b), pending the user's word.** On this branch the guard reads red on
exactly (b)'s lines, as it should:

```
DOWN 3 -> 0 counted under the proposal (refused: the raw count fell 1: a label's drop, not the code's; the user's word): com.legend.testexec.EdgeHearing
DOWN 7 -> 6 raw (pin it down in this change, ...): com.legend.testexec.EdgeHearing        [not pinned: the chain's bound, above]
DOWN 7 -> 6 method level (pin it down in this change, ...): com.legend.testexec.EdgeHearing [not pinned, the same]
THE PROPOSAL'S COUNTED TOTAL 60 -> 57 (refused: ... a label's drop, not the code's; the user's word)
UP 9 -> 10 (refused: a pin moves up only on the user's word): HARNESS
```

The raw and method-level drops say "pin it down" because the guard cannot tell a drop the chain's bound makes from one
the code makes; they are not pinned here, because the literal fixed point says which it is (it rose). The guard's
javadoc names this limit since this merge.

**Hidden switches added: none** (the seven measures before and after): no hook type, flag, named object, function door,
flag door or edge-only check is added or moved; the only moves are the hearing's counts and the harness's ways in,
above.
