# One equality: the finish line (2026-11-28)

**The user, 2026-11-28:** "Is this written down anywhere? Because I keep asking the same question but we don't ever
seem to be getting closer to making it a reality? Each time I ask the bad code somehow keeps going up and you keep
telling me it's still not merged even though that is the stated goal. How do we make this actually real one
equality for real?"

## What went wrong, in one paragraph

The goal WAS written down: the plan of record's section 3, item 3, "Deleted: the test checker's own comparison
planning; the planner's comparison statement; the second comparison code", and its slices 4 and 6 each end "is
deleted here". But done was judged by item 1 alone, the measure (are the answers right in every place), and a
measure of answers is satisfied by adding an arm beside the old code. Each slice's deletion was its last clause and
each time it was put off "until the kinds it does not take yet move too"; the size pins rose with dated notes.
Nothing failed when the code grew. So it grew:

| The code that compares two values (19 files, all lines) | lines |
|---|---|
| Before step 6B (2026-11-27) | 12,556 |
| Slices 1 to 6 landed (`bc114f81e`) | 13,470 |
| Part 2, "everything that is not a mixed list" (`50b42a057`) | 15,020 |

What those 2,464 lines bought is real and is kept: the answers. 1,660 comparisons asked in every place they can
stand; on DuckDB the product is right or refuses by name on every one that is not a mixed list. That is "one set of
answers". It is not "one equality".

## What "one equality" means, as numbers

One place says what each kind of value is compared by; every comparison, wherever it stands, asks it; nothing else
compares. It is reached when ALL of these read as below, and not before:

| Counted by | Today | Finish |
|---|---|---|
| Lines of the comparison code (`OneEqualityLedgerTest.LINES`) | 15,020 | under 12,556, the number it started from |
| The whole-side comparison's own forms (`SideEqualities.Pair.Form`) | 7 | 0 |
| The test checker's own judging path (`tp.row(` in `DatabaseJudge`) | 2 | 0 |
| The lowering's reads of the door for a comparison (`ComparisonDoorReadsRatchetTest`) | 3 + 1 + 22 | 0 |
| Classes that write the comparison of two values (a guard, to be written with step 1) | several | 1 |
| The grid (`tools/equality-measure`) | as measured | no row worse than today, at every step |

## The rule, in force from this commit

1. **The comparison code only shrinks.** `OneEqualityLedgerTest` fails the build when those files grow. Its pins do
   not move up with a dated note: only on the user's own word, quoted beside the pin.
2. **A step is done when its deletion is done.** Each step below names the code it deletes and the number the ledger
   reads after it. A step whose answers are right and whose old code still stands is NOT done and is not reported
   as done.
3. **No new answers until the deletions are in.** A wrong answer found meanwhile is written down, not fixed by a new
   arm, unless it is fixed inside the one place.
4. **Every report to the user leads with the ledger's numbers**, before anything about answers.

## The order (PROPOSED 2026-11-28; the user rules it)

Each step is a deletion; the grid is the safety net that the answers did not move.

1. **Plain values and dates, whole sides.** The planner already stands aside for them and the lowering writes the
   one instruction. Delete the forms that now have no caller (`VALUES`, `DATES`, `EMPTY_ONLY`), and the members of
   `VerdictSql` only they used. Forms 7 to 4.
2. **Objects.** `INSTANCES`, `INSTANCE_TEXTS`, `COLLECTIONS` go: every caller asks `ComparedBy`. The test checker's
   instance branches become the one bound call. Forms 4 to 1; the checker's own path 2 to 1.
3. **Tables.** A table is a list of rows, a row its cells by column: through the same instruction. `grids` goes as a
   comparison of its own (its two compile-time checks stay as checks).
4. **Single values.** `Equalities.equal`'s chain of arms becomes "reduce each side, one instruction" too: one value
   is a list of one. The duplicate rules found on the way (a year against a day lives in two places today) become
   one.
5. **The test checker's old path deleted.** The checker's own path 1 to 0; `DatabaseJudge` under the 1,088 lines it
   had before step 6B.
6. **Mixed lists** (after the step 7 research, the user's order): the tagged list's comparisons through the same
   reduction; `TAGGED` goes. Forms 1 to 0.
7. **The doors** (slice 7): a door's meaning is its own function chosen before the lowering. Door reads to 0.
8. **Lock:** the guard "one class writes a comparison"; every pin at its finish number.

Not in this list, each its own piece: objects read from a database (identity by primary key); SQLite's date-times;
the other databases' list forms.
