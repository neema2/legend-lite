# The one rule: the independent review of the design draft (2026-11-29)

*An independent reviewer (Opus, high effort, read-only) was given `ONE-RULE-DESIGN-2026-11-29.md`, the rule in
`AGENTS.md`, the inventory, the earlier design and the code, and asked what is wrong or missing before anything is
built. This is its report, as it came. The draft is NOT yet revised for it and is NOT approved.*

**Verdict.** Build it with the changes below, but not from section 4 as written. Before any code, section 4 needs a
mapping from each carrier and kind to existing MIR nodes, and step 1 of section 8 cannot land green in its current
form.

## What is wrong or missing, most serious first

1. **Section 4: text keys would restate the rule in every dialect.** "Canonical text, written by that dialect from
   the same table" has two problems: the dialect cannot read the table (`sql/` depends on nothing,
   `sqlLayerIsFullyStandalone`); and today's text deliberately keeps kinds apart (`CanonicalRenderSql.literalCanon`
   spells `1` and `1D` differently, `byItsNumber` only scales to DECIMAL(38,18)). A text key would need family,
   scale and instant normalisation written again in 12 dialects. **Change:** the lowering normalises each leaf by
   the table (exact numbers to one type, instants as TIMESTAMP) and the dialect only serialises. No new variant is
   needed: `SqlExpr.StructLit` / `SqlType.Struct` is already a record each dialect renders (MariaDB renders it as
   JSON text). Where no record fits, the existing rows form, which pairs typed columns by `IS NOT DISTINCT FROM`
   (`SameValuesForm`). Text then appears nowhere in phase 3; what neither form covers is refused by name.
2. **"Two values of one known kind are the same statement as today" does not hold for lists.** Typed lists of exact
   numbers, Strings or enumerations become `SAME_IN_ORDER` with rows riding (`Equalities.asSameValues`). Mixed
   lists compare channel array by channel array (`TaggedLists.sameListByKinds`), not element by element with a
   tag-then-slot CASE; per element would grow `equal_Any_MANY`. The Integer-against-Decimal row ("one exact type
   wide enough") would add a cast where today's statement is a bare `=`. The table needs two columns: the binary
   comparison (what `same` writes) and the key normalisation (what `key` writes), and the list-level shortcuts
   named as allowed derivations of `same`.
3. **The "Nothing" row does not cover empty sides.** Empty-side behaviour depends on position and multiplicity, not
   kind (`emptySidesAsPure`, `Lowerer.asCondition`, the store-verbatim case, legend-engine's in-place equality), and
   several places pattern-match the exact SQL shape a comparison produces (`emptySidesAsPure`, `guardedSides`,
   `NullSemantics.negate`, `VerdictSql.comparesSides`). **Change:** `same` takes those position facts as inputs,
   answers true or false (never NULL) outside positive conditions, and absorbs negation.
4. **Several carriers cannot be read as (kind, value):** JSON-carried Any lists, H2's JSON lists, mapped
   enumerations held as source values, date-times held as text. Revision 2's point ("a form is decided by the kind
   and how the database holds it") was dropped; restore it and name which carriers are refused until phase 4.
5. **Date-times.** "Digits past the type, beside it" is a carrier change, and contradicts S181 (refuse, never cut)
   and S399's interim nanosecond reading (`VerdictSql.nanos`, asserts only). A user decision; `VerdictSql.nanos` is
   missing from the deletion list.
6. **The keyed-object text stamped at construction is a carrier field** (`__canon`, read by `CellText` and
   `DatabaseJudge`). Deleting it changes construction SQL (the "non-comparison SQL byte-identical" gate); keeping it
   leaves a fourth statement of the key rule. The user has to choose.
7. **Strings.** MariaDB and MySQL run with PAD SPACE, so `'a' = 'a '` there while a JSON-text key says they differ.
   "A String exactly" conflicts with "same statement as today" on those two. Probe it and put it to the user.
8. **"Three readers" is wrong.** `testexec` may not depend on `builtin`, so the host judge cannot read the table:
   two readers, plus an independent restatement checked by an agreement test.
9. **The ledger would not see the moved code.** Dialect arms, `Scalars`, `CanonicalRenderSql` and `Dedup` are not
   counted, and the clean classes are at 1,150 of 1,500. Add the new dialect arms and the table to the counted set,
   or the shrink is not real.
10. **Scope is unstated:** `eq`, `!=`, `removeDuplicatesBy`, map keys, and the relational `distinct`, `groupBy` and
    join are absent. Say whether they are "the database's own" exceptions on the guard's list.
11. **Variants.** The table's "JSON value" does not match S401, which refuses `==` of two whole Variants today.

## Spot-checks of the draft's section 5

Hold: the exact-number copies (five definitions, not six); the seven lists with the named gaps (`Comparisons` has no
distinct or isDistinct family at all); three ways a keyed object is compared; three any-order map comparisons; two
number-literal copies with different tests; the instant copy without a length test; an enumeration against a String
allowed in the lowering; `eq` gets neither after-step. The deletion line counts are the inventory's estimates and
were not checked.

## The three open questions

1. **Where the table lives:** one source, in `builtin`. It names Pure types only, so the typer and the lowering both
   read it; the SQL "typed form" belongs to the lowering; the host restates it, with an agreement test.
2. **Ordering:** move ordering's FACTS onto the table now and leave its SQL where it is. An agreement test alone
   leaves three statements, so "one rule" would be false at the end of the phase.
3. **The doors:** neither a door table nor a list read by the lowering. Only the typer reads the edition and each
   door function already has its own id: register each as `same` plus a typed departures value. Decide before step
   1, because `AsWritten.equal` calls the steps step 1 deletes and the doors' 314-line pin must match exactly.

## Missing probes (section 7)

Records in lists, per database and leaf type (NULL leaves, -0.0, NaN, case, trailing spaces, Decimal scales,
timestamp precision; whether IN, `= ANY`, `list_contains`, `DISTINCT` and `GROUP BY` treat NULL leaves alike); the
laws on each database (`a == b` agrees with `[a]->contains(b)` and with `[a, b]->removeDuplicates()->size() == 1`);
a census of every site that pattern-matches equality SQL, and the sort of the 211 sites; H2's ROW inside ARRAY;
whether MySQL and MariaDB clamp a Decimal cast; which databases have a nanosecond type; a dry count of the lean-SQL
rows per carrier shape.

## Risks, and what to cut or resequence

1. Text keys restating the rule in dialects: cut text from phase 3 (records or rows, else refused by name).
2. Step 1 is not landable as drafted (the doors call the steps it deletes; the after-steps pattern-match today's SQL
   shape; the enumeration-against-String departure would flip and turn the corpus red). Resequence: step 0, the
   doors' shared steps into `AsWritten`; step 1, the facts table only, read by the typer, `HeldKinds` and
   `KindFamilies`, with no SQL change; step 2, `same` as a refactor proven byte-identical, with the after-steps
   folded in. The draft's step 5 overlaps phase 2's "tables' cells" item: drop it there.
3. Scope creep: keep S399's interim nanosecond reading, keep `__canon`, leave ordering SQL and Variants out. The
   guard forbids the family and instant helpers outside the table, plus the break test.
