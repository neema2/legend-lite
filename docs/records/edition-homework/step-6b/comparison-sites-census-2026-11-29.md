# Every place that writes a comparison into SQL, sorted (2026-11-29)

*An independent census (Opus, read-only, at the phase-2 head) for the final guard: entry C6 of the burn-down list.
The table is `comparison-sites-census-2026-11-29.tsv` (298 rows: file, line, method, construct, class, reason).*

| Class | Outside the equality classes | Inside | 
|---|---|---|
| The user's values (must go through the one rule) | 50, in 15 files: about 12 distinct things | 47 |
| The plan's own bookkeeping (a tag, a size, a position, a kind against a literal lite wrote) | 76, in 26 files | 51 |
| The store's own language (a mapping's joins and filters, key matches) | 12 | -- |
| The compatibility doors | 4 | -- |
| Unsure | 4 (`ExistsJoins` twice, `GraphAggDecorrelate`, the user's `groupBy`) | -- |
| Code that looks at a comparison's SQL shape to learn what it was | 54 (21 in the dialects) | -- |

**The 50, grouped (what must move):** the last steps of `in`, `contains`, `indexOf` in `Scalars` (8); list
deduplication and mode (7); a relation's `distinct` and UNION (3); group aggregates over distinct values (4);
writing `!=` and `not(in)` from the `==` the rule wrote, in `NullSemantics` (5); relation quantifiers (4);
enumeration rewrites (3); THE DATABASE TEST CHECKER (`VerdictSql`: canonical texts, cells, any order, an error's
message) and the test-data generator's verify step (7); a Variant list in any order (2); `isOnDay` (1); pivots (3);
the calendar join on the user's date (2).

**What it found that the plan did not name.** The test checker still compares expected with actual itself in
places. The DIALECT package writes comparisons of the user's values too (`SameValuesForm`, `CarrierStrategies`' dedup
and as-of forms, two join strategies; `AnsiSqlRenderer.sameValues` rewrites the in-order form into a plain equal):
a guard that exempts the dialects wholesale would hide a third equality. The store's comparisons ride the user's
rule and are turned back (`NullSemantics.verbatim`). Four passes re-spell an equality after lowering by finding it
by its shape.

**The guard's exception list:** about 20 named entries if the bookkeeping comparisons first go through one helper
class (it replaces 26 files' worth), about 45 if they stay where they are.
