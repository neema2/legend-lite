# One fold rule: what the compiler may answer, where, and on which road (2026-12-12)

Not yet signed off.

The evidence, with every spike's numbers: `docs/records/fold-rule-2026-12-12/SPIKES.md`.

## The problem
- **The rule says what a fold may do, not where.** Eight rulings govern folds (the record, section 1). Clause 4, the
  parent, lets Java answer only a value verbatim in the typed tree, "never a composite, variable, or call". C6.2,
  "Clause 4 applied to the unroll", has no where, and the two were never joined at the query's answer: the unroll
  turns `3 < 4` into `true`, and that literal is then answered with nothing sent. So are `true && false` and
  `[]->isEmpty()`, while `'a' + 'b'` is sent, and `if(3 < 4, |1, |2)` reaches the database as `CASE WHEN TRUE`.
- **So tests of a function can pass with no database.** Of 1,249 PCT tests, 43 fold on every side (the measure, on
  PR 207's branch, not yet on `main`). No test of `and`, `or` or `not` (19) and none of `isEmpty` (6) has a side a
  database answers. One fold hides a defect of the database judge (`testLetWithParam`, the record's S1).
- **The test road folds more than the product.** 19 PCT tests hold no statement where the product would send one: 13
  because the test planner's token rule (`HostSides.Fold.TOKENS`) admits what the product's
  (`ProductStatements.constant`) does not, 6 an `assertIs` decided at planning.
- **Most fold sites have no guard, and three do more than is ruled.** Of the 21 sites the record lists, 11 have no
  guard on what they fold and 2 were not checked; the rule's own, `LiteralUnrollLedgerTest`, reads one file. The
  schema fold, handed a filter that holds `'a' + 'b'`, folds it, which C6.2a says stays SQL, and the test C6.2a names
  has not landed (S5).
  `sqlRemoveFormatting`'s strip is two `replace` calls done in Java for a function matched by its name, where the
  world map gives `replace` to the database. The resolver compares Floats, which the fold ruling gives to the
  database.

## The rulings it rests on
`docs/TENET_CHARTER.md` Clause 4, C6.1, C6.2, C6.2a, C6.2b and A2; `docs/WORLD_MAP.md` section 4 ("the unroll lets
programs over spelled literals compile"); `docs/decisions/folds-and-error-records.md`; tenet 1 of the six; G1, G6 and
G9. **It amends C6.2 and the fold ruling** by adding a where, **and Q-D's token rule** for a test's side, which
admits kinds Clause 4 does not (step 2). Clause 4 is unchanged: the where is its first condition, held at the
query's answer. "Whole numbers fine" stands, inside functions, for the reason the ruling gives (a recursion's guard).

## The approach
One ruling, `docs/decisions/fold-rule.md`, in these words, with AGENTS.md's brief pointing at it:

> **A fold is the compiler making a function plannable for the arguments a call spells. It is never the compiler
> answering the query.** *Test:* is this the compiler choosing what to plan, or answering for the database?
> 1. **What** (as ruled): a fold compares what is spelled and never computes a new value. The ruled exceptions keep
>    their fences: a schema position, a frame's bound, the named constant texts.
> 2. **Where** (new): inside a function the compiler writes into the query (a statement lifted out of one is still
>    that function's), and wherever an operand or the result is nothing a statement can carry: an instance, a class
>    query, a map, a pair, a type, a lambda. A call over values a statement can carry that the query itself writes is
>    the database's, even when every input is spelled.
> 3. **Who** (new): the product's compiler alone. A test answers a side without the database only where the product
>    would, and where there is nothing to send (`is`: identity has no wire form; a failure message's literals).
> 4. **Proof** (new): one census of every fold site with its fence, shrink-only; and for each function the compiler
>    may compare, a test that the query's own call is sent and answers as the fold does.

Four steps, each its own PR, in this order:
1. **The ruling and the census.** No behaviour changes. The census is a new guard; nothing existing can hold it
   (`LiteralUnrollLedgerTest` reads one file).
2. **The test road follows the product:** the token rule becomes the product's (S7: every PCT suite passes, pins
   included, and the 13 tests send the product's statement). The other test-road decisions are each named in the
   census with their reason, or removed.
3. **The where.** The query's own value-only calls are sent; an `if` in a function asks for its condition where a
   caller's argument arrives unfolded (S3: no PCT verdict moves; corpus planning is unchanged on DuckDB; the tests of
   `and`, `or`, `not`, `isEmpty` and the inequalities all reach the database; 43 fully folded tests become 6). A
   query's own `if` keeps both branches, as today; its condition becomes the database's. The database judge's defect
   on `testLetWithParam` is fixed first.
4. **The strays,** each fixed or brought back to the user as a carve-out: the schema fold's fence and its missing
   test, the strip, the resolver's Floats. The lowering's arithmetic on SQL's own positions is named in the census and
   stays.

**The alternative, not recommended:** keep C6.2 everywhere, do steps 1, 2 and 4 only, and pin the 43 tests as a
count that only goes down. Cheaper, and the tests of `and`, `or` and `not` stay database-free.

## What it will not do
- **No switch that turns folds off for tests** (tenet 6 of the six): a test runs the product's road or it proves
  nothing.
- **Not "value-only calls are the database's everywhere"** (S2): library code needs them folded inside functions,
  five corpus bodies stayed unplannable in the spike, and 134 precondition checks would become statements.
- No change to what the ruled carve-outs allow; no dialect work (H2's lists); nothing for instances, graphs read as
  one cell, or the database judge's fused statement.

## The proof
Done, in the record: S1 to S7. Still unknown, and each step's PR must show it: the corpus's verdicts (the corpus
spikes planned only; CI runs both lanes on every PR); the cloud dialects (`run-cloud` on step 3); that step 3's test
for "the query's own" follows a lifted statement (the spike's did not, and H2 lost 15 bodies to it); the folds
written as nodes (`drop`, `take`, `slice`), which the spike's switch did not reach; and the measure's counts after
each step (in the spikes, step 2 alone: 70 test plans with no statement to 57; step 3 alone: to 32, of which 6 fold
on every side; the two together were not run). The spikes' base is behind `main`: each step measures again.

## Tier and landing
Tier 2 throughout. This page lands on the user's sign-off. **The sign-off is also asked for what steps 2 and 3
change:** a test's side folds only the kinds Clause 4 admits (Q-D's token rule becomes the product's), PCT judge-SQL
pins rise (in the spike, the first to fail in each suite: Grammar 362,908 to 371,067 characters, Essential 475 to 477
statements, Standard 728,418 to 728,778 characters), a query of spelled values alone makes a round trip it does not
make today, and C6.2 and the fold ruling gain a where. No test's expected answer changes; if one would, it comes back
unmerged.
