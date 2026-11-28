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

## The order (PROPOSED 2026-11-28, revised the same evening after reading the slice 7 research; the user rules it)

*The user: "is this the right order? ... you have to tell me the right order to get it". And: "Why doesn't the
comparison code go to zero?"*

**Why not zero.** Something has to say the rule once: what each kind is compared by (the reduction), the compile
errors for two types (the type rule), how each database writes the one instruction (the dialect), and how a failed
assert writes its record. That stays, and is the "one" in one equality. What goes to zero is every SECOND statement
of the rule: the seven whole-side forms, the test checker's own judging path, the door's flag inside lite's rule,
the long chain of special arms for single values. The line count is the direction check, the zero counts are the
goal. "Under 12,556" is only the number that can be defended today; the author's estimate is that about half of
today's 15,020 lines is second statements, and the target is lowered at each step by what that step really removed.

**What the slice 7 research says** (`origin/claude/slice-7-doors-research-bufdvi`,
`slice-7-PLAN-2026-11-28.md`, sections 0 and 9; built and measured there on scratch branches, not product code):
a door's comparison becomes a FUNCTION OF ITS OWN, picked by the type-checker, with one lowering rule; the door's
flag that is threaded through nine of the ten branches of lite's equality (`NumberFamilies`, 22 reads) is deleted,
and the doors' tables lose their comparison rows. Run on every suite: the answers hold, the SQL is the same size.
Its independent audit left seven findings to settle in the real slices (comparisons the resolver derives, the
harnesses that type under one setting and plan in another's style, the new functions' names).

**Why that decides the order.** While the door's flag runs through lite's equality, the single-value rule cannot be
collapsed into "reduce each side, one instruction": every branch must go on answering three ways. Once the doors
are functions of their own, everything left in those files means one thing, and collapsing it is a deletion. So the
doors come BEFORE the single values, not last.

0. **Land what is verified, under its true name** ("one set of answers"), with `OneEqualityLedgerTest` in it: from
   that commit the count can only fall.
1. **The doors out of lite's rule** (the research's T1, T2, T3: the families, the doors' functions, the flag
   deleted). Door reads 3 + 1 + 22 to 2 + 0 + 0 (the two left are the door's table for things that are not
   comparisons).
2. **The whole-side forms** deleted, one kind at a time, each caller moved to the one reduction first: plain values
   and dates, objects, then tables as lists of rows. Forms 7 to 1 (the mixed list's).
3. **Single values:** `Equalities.equal`'s chain becomes the same reduction (one value is a list of one); the rules
   that live twice become one.
4. **The test checker's old path deleted.** Its own path 2 to 0; `DatabaseJudge` under the 1,088 lines it had.
5. **Mixed lists** through the same reduction (the user's order: after the doors). Forms 1 to 0.
6. **Lock:** the guard "one class writes a comparison"; every pin at its finish number; the line target fixed at
   what steps 1 to 5 left.

Not in this list, each its own piece: objects read from a database (identity by primary key); SQLite's date-times;
the other databases' list forms.
