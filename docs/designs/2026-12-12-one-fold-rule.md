# One fold rule: what the compiler may answer, where, and on which road (2026-12-12)

Not yet signed off.

The user signed an earlier text on 2026-12-12 ("Yes sign off on amended fold"), whose rule 2 sent every call over
plain values to the database wherever it is written. This PR's third audit then ran the product's SQL size baselines
under it (S9): costs that text did not name. Rule 2 is reworded below (S11), and the page is back with the user.
The evidence: `docs/records/fold-rule-2026-12-12/SPIKES.md`.

## The problem
- **The rule says what a fold may do, not where.** Eight rulings govern folds (the record, section 1). Clause 4, the
  parent, lets Java answer only a value verbatim in the typed tree, "never a composite, variable, or call". C6.2,
  "Clause 4 applied to the unroll", has no where, and the two were never joined at the query's answer: the unroll
  turns `3 < 4` into `true`, and that literal is then answered with nothing sent. So are `true && false` and
  `[]->isEmpty()`, while `'a' + 'b'` is sent.
- **So tests of a function can pass with no database.** Of 1,249 PCT tests, 43 fold on every side (the measure, on
  PR 207's branch, not yet on `main`). No test of `and`, `or` or `not` (19) and none of `isEmpty` (6) has a side a
  database answers. One fold hides a defect of the database judge (`testLetWithParam`, S1).
- **The test road folds more than the product.** 19 PCT tests hold no statement where the product would send one: 13
  by the test planner's token rule (`HostSides.Fold.TOKENS`, wider than `ProductStatements.constant`), 6 by an
  `assertIs` decided at planning.
- **Most fold sites have no guard, and three do more than is ruled:** 11 of the record's 21 sites have no guard on
  what they fold. The schema fold folds `'a' + 'b'` in a filter, which C6.2a says stays SQL (S5);
  `sqlRemoveFormatting`'s strip is two `replace` calls in Java; the resolver compares Floats.
- **Inside a statement, folds are what keep the product's SQL lean** (S9, S10). With every call over plain values
  sent, a store query's `WHERE t1.FIRSTNAME = 'Peter'` becomes a `CASE` over a list filter; with only comparisons
  and boolean operators sent, another's still gains `AND (FALSE OR ...)`. G3's baselines fail in hundreds of pins,
  and nothing a database should have answered was behind those folds. The fold that matters is the one that leaves
  nothing to send.
- **A fold can stand in front of a gap** (the user, 2026-12-12: "The thing I didn't like is if the folds are
  compensating for product / compiler deficiency"; S8, S9). Sent, calls the compiler answers today over a list of
  Strings it holds (the test-data generator's SQL texts, a helper's names) need list forms lite's H2 dialect does
  not write: 15 corpus tests, and 11 queries of the SQL baseline on H2 and 1 on Postgres. The same H2 gaps refuse 43
  other corpus tests today, by name. The 123 corpus tests that need folds are no such case: they fold model objects,
  and choices in two of upstream's programs.

## The rulings it rests on
`docs/TENET_CHARTER.md` Clause 4, C6.1, C6.2, C6.2a, C6.2b and A2; `docs/WORLD_MAP.md` section 4;
`docs/decisions/folds-and-error-records.md`; tenet 1 of the six; G1, G3 (lean SQL, and its two baselines), G6 and
G9; invariant 4. **It amends C6.2, the world map's section 4 and the fold ruling** by adding a where (what they let
the compiler compare, it may not give as the whole answer), **and Q-D's token rule** for a test's side, which admits
kinds Clause 4 does not (step 2). Clause 4 and "Whole numbers fine" are unchanged.

## The approach
One ruling, `docs/decisions/fold-rule.md`, in these words, with AGENTS.md's brief pointing at it:

> **A fold is the compiler choosing what to plan. It is never the compiler answering for the database, and never
> the reason something works.** *Test:* with the fold, does a database still answer? A truth the compiler worked out
> is never the whole answer.
> 1. **What** (as ruled): a fold compares what is spelled and never computes a new value. The ruled exceptions keep
>    their fences: a schema position, a frame's bound, the named constant texts.
> 2. **Where** (new): a fold may shrink what is sent, never replace it. In a statement that is sent anyway, the
>    compiler may answer a call over spelled values (choose an arm, drop a `false ||`, put `'Peter'` where the first
>    of a written list is asked): the database still answers the query, in leaner SQL. Where a comparison or a
>    boolean operator over spelled values is all that a query, or a side of an assert, asks, it is sent, wherever
>    it is written: folded, nothing would be. What the compiler only reads off what is spelled (the element at a
>    position of a written list, its size, whether it is empty) is no answer of its own, and stays the compiler's.
> 3. **Never a crutch** (new): a fold is the same on every database and for every judge. Where a call that is to be
>    sent cannot be (a dialect cannot write it, a judge misreads it), that is a defect: fixed, or refused by name.
>    Never folded around.
> 4. **Who** (new): the product's compiler alone. A test answers a side without the database only where the product
>    would, and where there is nothing to send (`is`: identity has no wire form; a failure message's literals).
> 5. **Proof** (new): one census of every fold site with its fence, shrink-only; and for each function the compiler
>    may compare, a test that the call, asked alone, is sent, and that the fold answers as the database did.

Four steps, each its own PR, in this order:
1. **The ruling and the census.** No behaviour changes. The census is a new guard; nothing existing can hold it
   (`LiteralUnrollLedgerTest` reads one file).
2. **The test road follows the product:** the token rule becomes the product's (S7: every PCT suite passes, pins
   included, and the 13 tests send the product's statement). The other test-road decisions are each named in the
   census with their reason, or removed.
3. **The where.** A comparison or a boolean operator that is all a query or a side asks is sent (S11: no PCT outcome
   moves; no corpus body that plans today is refused, on DuckDB or H2; no store query's SQL changes; every test of
   `and`, `or`, `not` and the inequalities reaches the database; 43 fully folded tests become 18, and the corpus's
   134 folded size checks are sent). `in` and `contains` are comparisons and follow. Nothing has to be built first.
   **Its mechanism gets its own design page, with a spike, before it starts:** the spike planned such a body twice,
   which is not it.
4. **The strays,** each fixed or brought back to the user as a carve-out: the schema fold's fence and its missing
   test, the strip, the resolver's Floats, the judge's defect behind `testLetWithParam`. The lowering's arithmetic on
   SQL's own positions is named in the census and stays.

**Alternatives, not recommended.** *Every call over plain values sent, wherever it is written* (the text signed on
2026-12-12; S2, S9): it also brings `isEmpty` and the reads of a written list to the database (18 fully folded tests
become 6), for fatter SQL in 9 families of store queries, 786 size pins, 12 more queries refused on H2 and Postgres
and 15 corpus bodies on H2 until those dialects write their list forms, a third place of choice to build, and one of
upstream's SQL-text tests unproven; its recursion clause was never spiked. *The same, keeping what is asked of a
list* (S10): no refusal, and store queries still gain `AND (FALSE OR ...)`. *By position* (S3, the first draft): as
run it lost 15 bodies on H2, and it leaves every call in a function behind a fold. *No where at all:* steps 1, 2 and
4 only, the 43 tests pinned as a count that only goes down.

## What it will not do
- **It does not send what the compiler reads off a written list** (`['a', 'b']->at(0)`, `[]->isEmpty()`), even asked
  alone: 18 PCT tests stay constant on every side (`isEmpty` 6, `at`, `first` and `last` 6, `match` 4, `let` 2).
  Sending those too is the first alternative.
- **No dialect work.** H2's missing list filter and list `at` stay their own work, refused by name where a query
  needs them; the 15 bodies plan on H2 as on every database, the compiler reading a spelled value off a list.
- **No switch that turns folds off for tests** (tenet 6 of the six), and no fold kept because something breaks
  without it (rule 3). No change to the ruled carve-outs; nothing for instances, graphs read as one cell, or the
  database judge's fused statement.

## The proof
Done, in the record: S1 to S11. Still unknown, and each step's PR must show it: the corpus's verdicts (the corpus
spikes planned only; of their SQL, the plans of nine bodies and the two size baselines were read; CI runs both lanes
on every PR); every database but DuckDB (`run-cloud` on step 3: how each answers `false && ((12 / 0) > 0)` sent
whole, where Pure stops at `false`); step 3's mechanism; steps 2 and 3 together; the site that folds PCT's 8 `in`
sides, which no switch reached, as none reached the folds written as nodes (`drop`, `take`, `slice`). The spikes'
base is behind `main`: each step measures again.

## Tier and landing
Tier 2 throughout. This page lands on the user's sign-off. **The sign-off is also asked for what steps 2 and 3
change:** a test's side folds only the kinds Clause 4 admits (Q-D's token rule becomes the product's). **The
product's SQL size pins rise** (`LeanSqlBaselineTest`, shrink-only; 344 pins in the spike): in set `channel_a`, on
each of the 11 databases, the statements, characters and plan characters of 10 families (`and`, `or`, `not`, `eq`,
`equal`, the four inequalities, one query of `at`'s; on DuckDB 63 statements become 152), with one subselect each
for `and` and `or` on MariaDB and MySQL; in set `core`, 2 families on DuckDB. Each is a query of spelled values
alone that plans no statement today, and makes a round trip it does not make now; `LeanSqlCorpusTest`'s pins do not
move. One PCT judge-SQL pin rises (Grammar, 362,908 to 369,204 characters). On the corpus 134 size checks in a
helper become statements. C6.2, the world map's section 4 and the fold ruling gain the where. No test's expected
answer changes; if one would, it comes back unmerged.
