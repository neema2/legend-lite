# A general rule for a door's comparisons: a suggestion (2026-11-28)

**STATUS: a suggestion from the slice 7 research session. NOT ruled by the user and not built.** The user's rulings of
the same day stand until they say otherwise (`slice-7-BUILD-SPEC-2026-11-28.md`, section 2), among them "the
milestoning snapshot shape is recorded, not built". This file argues for one rule that would replace that case-by-case
treatment. Each claim is marked **read** or **run**; the code was read on `claude/one-equality` at `343d95eaf`.

## Why this was written

The user, 2026-11-28: *"figure out the general mechanism to actually fix door/edition difference right now feels
random which ones we can and cannot fix even just inside comparison ... Like hour and key value and few others the
other account flagged, snapshot dates, and others."*

It felt random because three different kinds of comparison were treated as one problem, each case with a trick of
its own (a door function and a registry for `contains`; "record it" for the snapshot, because a fetch is no function
to swap; a discussion for `tdsContains`), and because legend-engine's own quirks were argued in the same breath.

## The rule

**Every comparison that reaches the SQL has one of three origins, and its origin decides how a door's meaning gets
there.**

1. **The program wrote it** (`==`, `<`, `contains` over a list written in the query, an assert as the comparison it
   means). The type-checker picks the door's function where it types the call. *Slice 7; built.*
2. **A later stage writes it out from something the program wrote, and Pure defines that thing by comparing a value
   the program gave** ("some row's date equals this date", "the version whose snapshot date equals this date"). **The
   construct being written out carries its comparison, set by the type-checker; the stage reads it from the construct
   and never chooses one.**
3. **The store's own:** both sides come from the mapping (a join's condition), or the comparison is a device for
   something that is no comparison of values in Pure (a position, an identity by key, a route between frames). No door
   is involved; it is the database's comparison at every door.

**The test, two questions in order:** does a value the program wrote take part? If not, it is the store's own. If it
does: does Pure define what the program wrote by comparing that value? If yes it is origin 2; if no, the store's own.

**Apart from all three, legend-engine's own quirks.** Where legend-engine's SQL departs from Pure's meaning, lite
answers Pure's way and the difference is a row of the register (the upstream-fidelity tenet of `AGENTS.md`; nothing
new). **run** (`slice-7-engine-answers-2026-11-28.md`): it writes a date built to the hour without its hour, so the
date compares with midnight; it refuses `date(...)` inside a store query; it glues several key columns into one text
for `objectReferenceIn`. These are the cases that "cannot be fixed": they are not to be copied.

## Today's cases through the rule

| Case | Origin | What the rule says | Today |
|---|---|---|---|
| `contains` / `in` over a mapped to-many property | 2 | takes the membership's own equality | the fix in the build specification, rule 6 |
| `tdsContains` | 2 | the same | ruled: fixed with the memberships |
| `objectReferenceIn` | store's own (an identity by key) | its comparison is declared once: Pure's empty side at every door | lite's functions, right by accident: **run**, legend-engine keeps a row whose key is empty under `!`, as lite does after slice 7 |
| A milestoned fetch with a date (`all(date)`, a milestoned property's date, `allVersionsInRange`) | 2 | the fetch carries the equality and the orderings its dates are compared by | lite's at every door; the snapshot shape ruled "recorded, not built" |
| A join's condition, a key join-back, a cast's re-root, a position (`at(k)`), an element by its key | 3 | untouched | untouched |
| The hour dropped, `date(...)` refused, keys glued as text | legend-engine's quirk | register rows | one recorded, the others to record |

**What changes if the rule is adopted:** the snapshot shape stops being an exception. The fetch carries the door's
equality, so a date built to the hour stays "never equal" to a full date-time at the doors, which is Pure's meaning
(**run** 2026-11-27 on all three runtimes, `upstream-step6/answers-request-3-2026-11-27.md`); legend-engine's
comparison with midnight is the register's row. And `objectReferenceIn` is declared instead of being right by
accident.

## The resolver's 18 construction sites, sorted by the rule

The inventory is the research's (`slice-7-resolver-research-2026-11-28.md`, its table). The sorting is this
session's reading of that table; it differs from the table's own "derived or own" column for rows 7d and 7e, which
compare a column with the program's date.

| Rows of the inventory | What is built | Origin | State |
|---|---|---|---|
| 1 | `tdsContains`'s equality | 2 | to fix (ruled) |
| 2, 3 | a membership's equality | 2 | to fix (the fix) |
| 4, 5, 6 | `objectReferenceIn`'s key match | store's own, declared | to declare |
| 7d (snapshot equality, the window), 7e (`allVersionsInRange`) | a milestoned fetch's date filter | 2 | **the open part of this suggestion** |
| 7d (the "latest" equality), 7a, 7b, 7c | milestoning between columns | 3 | as it is |
| 8, 9, 10, 11, 12, 13 | key join-back, cast re-root, delete by key, frame routes, element by key, position | 3 | as it is |
| 14 | an identity rebuilt from the program's own equality | 1, the callee is kept | right today |
| 16 | an assert as a comparison | 1, through the type-checker | built in T2 |
| 15, 17, 18 | `assertIs`'s identity; a native re-made by the inliner; `EvalChecker.referenceEval`'s fallback | 1, not through the type-checker's choice | **to check**: 18 is on T2's list; whether a comparison ever reaches 17 was not examined |

## What it would take

1. **A call carries its comparison in its function,** as built. The registry (`builtin/Comparisons`) says, for each
   function that is written out later, the comparisons it is defined by (`equalityOf` today, for the memberships).
2. **A milestoned fetch is no call.** **read:** `compiler/spec/typed/TypedGetAll(String classFqn, List<TypedSpec>
   milestoning, ...)` holds its dates. It would hold beside them the equality and the orderings those dates are
   compared by, as function references the type-checker sets from the same setting it reads for a call
   (`CrossTypeRule.comparing()`). **read:** `resolver/TemporalFrame` builds its date comparisons by name
   (`cmpCall("...::equal", ...)`, `dateCmpCall("...::lessThan", ...)`); rows 7d and 7e would take them from the
   fetch. Whether a milestoned property's date and `allVersionsInRange` reach the resolver as that node or as
   another was not read.
3. **One guard, so that no fourth trick appears.** **run** (`git grep -c "new TypedNativeCall("`): the resolver
   constructs calls in 71 places and the planner, test planning and the lowering in none, so the resolver is the
   one stage to guard. It may build a call of a comparison family in two ways only: derived from a named construct
   (which hands over the comparison), or as the store's own (a listed site, with its reason). The table above is
   that list.

## What is not known

- **Nothing here was built or costed by a build.** Step 2 is one typed node and two resolver sites by reading; the
  nodes a milestoned property's date arrives on were not read.
- **By the research's reading the orderings of rows 7d and 7e write the same SQL at every door,** so carrying them
  changes no answer; only the snapshot equality with a date built to the hour does. That reading was not run.
- **The other cases the program's author flagged were not seen by this session.** Each should be put to the two
  questions above; one that fits none of the origins is a finding about the rule.
- **Numbers.** A program's Decimal against an INTEGER column in a derived comparison takes the construct's equality
  like any other; no run exercises it.

## A suggested order

1. Land T1 to T3 with the fix as specified (the memberships and `tdsContains`). Do not widen T2 again.
2. One small slice after it, "derived comparisons": the fetch carries its comparisons; `objectReferenceIn` is
   declared; rows 15, 17 and 18 are checked; the guard and its list.
3. The register rows for legend-engine's three quirks above.
