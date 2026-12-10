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
| The lowering's reads of the door for a comparison (`ComparisonDoorReadsRatchetTest`) | 3 + 1 + 22 (6 + 1 + 22 as first pinned; 2 + 0 + 0 after slice 7, below) | 0 |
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

## Step 1 (the doors) as built: slice 7, 2026-11-28 (NOT LANDED; on `claude/one-equality`)

| Counted by | Before slice 7 | After |
|---|---|---|
| Lines of the comparison code | 13,470 | **13,423 in the 16 files; the registry `builtin/Comparisons` (222) beside them**, counted by the ledger on the user's word ("Bump the pin for registry", "Bump the ledger pin for the registry's growth from this fix") |
| The whole-side comparison's own forms | 7 | 7 |
| The test checker's own judging path | 2 | 2 |
| The lowering's reads of the door for a comparison | 6 + 1 + 22 | **2 + 0 + 0** (the two are the table's lookup for functions that are no comparison) |

- **What was built.** T1: the registry of comparison families, 59 recognisers asking it. T2: a compatibility
  door's comparison is a function of its own (25 declarations under 17 names: the ten families, legend-engine's
  equality and memberships, `tdsContains` and `relation::in`), called by the type-checker; the doors' tables hold no comparison
  row; a comparison the store resolver DERIVES from a program's `contains`, `in` or `tdsContains` takes the equality
  of its own function (`Comparisons.equalityOf`); a query typed under one door's setting and planned in another's
  style is refused (`planner.PlanEnv.refuseAnothersSetting`). T3: the flag `NumberFamilies` deleted, lite's equality
  one whole rule.
- **Said plainly: slice 7 deleted no second statement of lite's own rule.** It moved the CHOICE out of lite's rule
  and the compatibility doors' rules out of lite's files, which is what lets steps 2 and 3 be deletions. The 16
  files are 13,423 lines, 47 fewer than 13,470, because the door-only step that stood in lite's equality file left
  it; the doors' rules are not gone, they are one file, `lowering/AsWritten.java`, with the relation they compare
  by (`lowering/KindFamilies.java`): 314 lines, counted by the ledger under their own number
  (`OneEqualityLedgerTest.DOORS_RULES_LINES`; 215 for the comparison families' rules, 99 for the tie rules
  below).
- **The layering, and its guard** (the user, 2026-11-28: "Why does scalars have any compatibility code in it at
  all? Feels like we don't have the proper guards and we don't have the right design/architecture layering?"):
  lite's own rules (`Equalities`, `Scalars`) hold no step for a door; a door's rule is whole in `AsWritten` and
  calls by name the steps of lite's rule that it shares; no rule is handed "which door". The first cut passed
  lite's reading of a membership into one shared rule body as a value (`Scalars.Reading`): the old flag's branch
  in another shape, and removed. `ComparisonDoorReadsRatchetTest.theDoorsComparisonRulesAreOneFile` fails the
  build where any other file after the type-checker names a door's function or the doors' relation of kinds; the
  same guard pins the two readers of the planner's stamp.
- **The doors' tie rules are in that file too** (the user, 2026-11-28: "Yes fix the other comparisons"): where
  equal numbers of different types land in a sort and in `max`, `min`, `greatest` and `least`
  (`AsWritten.sortTies`, `extreme`, `extremeOfTwoInTheDatabasesType`). Lite's four extreme rules in `Scalars` took
  a flag, "upstream's ties"; they take a tie rule now (`Scalars.TieRule`: lite's two are named there, the doors'
  three in `AsWritten`), and the guard above fails the build where another file names one of upstream's.
  **Only the rules moved. Their CHOICE is still the doors' table** (`edge/UpstreamTies`, a row per function, asked
  by the lowering once a call), not a function of the door's own. Read in the code before deciding, and why it is
  its own step, with the rest of the table:
  - it is 15 to 17 more declarations (the Number and generic overloads of `max` and `min`, `greatest`, `least`,
    the plain `sort`, and legend-engine's `max` and `min` of two), so the registry and the catalogue pins rise
    again, which is the user's word to give;
  - `max` and `min` are recognised by their own ids as aggregates and reducers (`compiler/element/Reducers` and
    its users, `lowering/Aggregates`, `Lowerer`, `Scalars`, `compiler/spec/EqualityClasses`), and the plain `sort`
    by its own in others (`HeldValues`, `LambdaBinding`, `ValueCollectionOps`, `TdsDesugars`): each must come to
    treat a family alike, as the 59 recognisers of T1 did, and an aggregate that stops being recognised at a door
    is an answer moved across the corpus. (The first draft of this line said "about eight files" and named three
    that never mention `max` or `min`; corrected by the third audit, which also could not reproduce the snapshot
    paragraph's "about 25 construction sites in 8 files" by grep: read that number as an estimate.)
  - legend-engine's `max` and `min` of two numbers depends on whether the DOOR stamps its calls (its API and its
    own tests do; its PCT run stamps nothing and keeps the fold's tie), which a function chosen by the
    type-checker's setting cannot say today: the two engine doors share one setting.
- **Dropped, by the user's rulings in the research's closing note:** the resolver slice (R) -- the store's own
  comparisons mean two things by position, and a function of their own would change no answer; and any pass that
  rebuilds a resolved tree (`lowering/SharedRelations` shares sub-queries by node identity). So what a comparison is
  at legend-engine's door inside a store is still read off the planner's stamp (`TypedNativeCall.outsideStore`).
- **Still asked in the lowering, and counted from here:** `Lowerer` asks once whether a call is legend-engine's
  equality (`Comparisons.emptySideByPlace`, with the planner's stamp); it stays until the empty-side step is
  inside each function's own rule. (Its lite-only steps name lite's own functions where they are called, and a
  door's function never reaches them: the check `Comparisons.aDoors` in `wholeSides` was dead and is removed. This
  is the plan's "is lite's ==" form rather than "not a door's function"; the functions it names include
  `hasSameElements`, the case the plan's trap was about.)
- **The edge's tests run at both compatibility doors** (`//core:core_edge_tests`,
  `//core:core_edge_tests_as_legend_engine`): the shared helper was neither door before (it typed as legend-engine
  and planned in legend-pure's style).
- **Recorded, not built:** register S434 (a milestoning snapshot with a date built to the hour) and S435 (the
  memberships' older difference from legend-engine), from legend-engine's own answers
  (`slice-7-engine-answers-2026-11-28.md` on the research's branch). Legend-engine's "midnight" for a date to the
  hour is a defect of how it prints a date into SQL, READ in its pinned source (`extensionDefaults.pure`,
  `convertDateToSqlString`: one format, for "day, second, and sub-second precision"; the user, 2026-11-28: "Maybe
  the midnight thing is a bug?"), so no door of lite's copies it.
  **The snapshot (S434) was looked at again and is still not built.** The fix would be for the class fetch to
  carry the equality its date filter is defined by, as a membership does. Read in the code: a milestoning date
  does not stay on the fetch. It travels through the resolver's temporal context to every navigation from the
  fetch (`resolver/TemporalContext`, `TemporalSpec`, the milestoned property accesses: about 25 construction sites
  in 8 files, all ending at `TemporalFrame.stampWithBlock`), so the equality would have to travel with it. That is
  the resolver slice the user dropped, and what it would restore at the two compatibility doors is "no row", which
  is neither legend-engine's answer (midnight, the defect) nor legend-pure's (it has no store).
- **What moved at a door, RUN** (`slice-7-door-shapes-run-2026-11-28.md`, the landed base against the slice at
  three doors): one statement, S434's snapshot. The key membership (`objectReferenceIn`) under `!` and kept as a
  value, the memberships with a built date, and an hour literal in a store are the same before and after.

## Part 2 is parked; the work restarts from the landed commit (2026-11-28, evening)

Two checks came back on part 2 the same evening. The one full build round on `50b42a057` was red: a build break, the
DuckDB corpus pass exiting with no message (reproduced alone), four tests whose answers moved, three PCT queries on
lite's lane refused where they answered, and a dozen size and shape guards, the largest the test checker at 1,068
lines against a pin of 907. The independent audit (`review-12-of-part-2.md`) found two wrong behaviours (a key slot
declared as a keyless class compared by identity; `givenAsAny` changing what `match` and `instanceOf` see), that
several changes moved the answers at the compatibility doors with no gate, and that the door-read pin had been
lowered while the reads grew behind one helper.

**The author's recommendation, asked for by the user ("What should we do, do you think?"): do not land part 2 in
this form.** Its product code stays on `claude/step-6b-next` as a measured spike: every expected answer is in the
grid, every fix is in the branch, and the audit says which fixes were wrong. The slice 7 research was measured on
the landed product code (its base `4be6626b` has the same main sources as `bc114f81e`), so the doors are built
there, as measured.

**This branch (`claude/one-equality`, from `bc114f81e`)** carries the grid (test code), `OneEqualityLedgerTest` and
the records, and no product change. The ledger on this base:

| Counted by | On this base | Finish |
|---|---|---|
| Lines of the comparison code (16 files) | 13,470 | under 12,556, lowered at each step |
| The whole-side comparison's own forms | 7 | 0 |
| The test checker's own judging path | 2 | 0 |
| The lowering's reads of the door for a comparison | 6 + 1 + 22 | 2 + 0 + 0 after the doors, then the guard of slice 7's T4 |

**The steps from here, each with one build round and an independent audit BEFORE it is reported done:**
1. This branch: the grid re-baselined on this base, so it says what is wrong today.
2. The doors (the research's T1, T2, T3), its audit's seven findings settled in the slices.
3. The deletions, one kind at a time, each bringing part 2's answers for that kind back INSIDE the one reduction.

## The cadence (the user, 2026-11-28, evening)

"Don't need independent audit after every small change - batch tests and audits up into steps/milestones that make
sense so we can have a decent pace with decently fast dev loop - run tests in much lower setting like opus medium?
And audit can be opus high?" Agreed, and it replaces "one build round and an independent audit per step" above:

- A small change: the fast loop in the working session (compile, the null check, the grid, one targeted test).
- A MILESTONE: one full measurement against the baseline and one independent audit (Opus, high), then the report,
  ledger first. The milestones: slice 7 whole (T1, T2 and T3 together; bisected only if the measurement shows more
  than T2's named movement); slice R; then the deletions in two or three groups.
- The measurement and the heavy lanes run in a worker session (Opus, medium), baseline and candidate on its own
  machine. Slice 7's alone stays in the working session, whose baseline was already being taken there.
- The registry: `builtin/Comparisons` is counted in the ledger and paid for by the pin, on the user's word ("Bump the
  pin for registry - let's not get sidetracked on the small things").
