# One fold rule: what the compiler may answer, where, and on which road (2026-12-12)

**Signed off:** the user, 2026-12-12: "Yes sign off on amended fold"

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
  has not landed (S5). `sqlRemoveFormatting`'s strip is two `replace` calls done in Java for a function matched by
  its name, where the world map gives `replace` to the database. The resolver compares Floats, which the fold ruling
  gives to the database.
- **A fold can hide a gap, and two do** (the user, 2026-12-12: "The thing I didn't like is if the folds are
  compensating for product / compiler deficiency"; S8). On H2, 15 corpus tests plan only because the compiler
  answers a call over a written list of Strings (`at` in 14, a size check in 1): sent, they need a list filter and
  list `at`, which lite's H2 dialect does not write, gaps that refuse 43 other tests there today. One PCT fold hides
  the judge's defect above. The 123 corpus tests that need folds are not such a case: what they fold is model
  objects, and choices in two of upstream's programs.

## The rulings it rests on
`docs/TENET_CHARTER.md` Clause 4, C6.1, C6.2, C6.2a, C6.2b and A2; `docs/WORLD_MAP.md` section 4 ("the unroll lets
programs over spelled literals compile"); `docs/decisions/folds-and-error-records.md`; tenet 1 of the six; G1, G6 and
G9; invariant 4 (no fallbacks). **It amends C6.2, the world map's section 4 and the fold ruling** by adding a where
(what they list as the compiler's to decide, it decides only where a choice asks), **and Q-D's token rule** for a
test's side, which admits kinds Clause 4 does not (step 2). Clause 4 is unchanged: the where is its first condition.
"Whole numbers fine" stands for the reason the ruling gives: a recursion's guard is a choice.

## The approach
One ruling, `docs/decisions/fold-rule.md`, in these words, with AGENTS.md's brief pointing at it:

> **A fold is the compiler choosing what to plan. It is never the compiler answering for the database, and never
> the reason something works.** *Test:* does the compiler need this answer to choose what to plan? If the answer is
> only a value, it is the database's.
> 1. **What** (as ruled): a fold compares what is spelled and never computes a new value. The ruled exceptions keep
>    their fences: a schema position, a frame's bound, the named constant texts.
> 2. **Where** (new): only where an operand or the result is nothing a statement can carry (an instance, a class
>    query, a map, a pair, a type, a lambda), where the compiler must choose between such things (which arm, which
>    function, which object), and where a recursion over what is spelled ends. A call over values a statement can
>    carry, whose answer is only a value, is the database's wherever it is written: in the query, or in a function
>    the compiler writes into it.
> 3. **Never a crutch** (new): where sending such a call fails for any reason but a choice the compiler must make (a
>    dialect cannot write it, a judge misreads it), that is a defect: fixed, or refused by name. Never folded around.
> 4. **Who** (new): the product's compiler alone. A test answers a side without the database only where the product
>    would, and where there is nothing to send (`is`: identity has no wire form; a failure message's literals).
> 5. **Proof** (new): one census of every fold site with its fence, shrink-only; and for each function the compiler
>    may compare, a test that a call which is only a value is sent and answers as the fold does.

Four steps, each its own PR, in this order:
1. **The ruling and the census.** No behaviour changes. The census is a new guard; nothing existing can hold it
   (`LiteralUnrollLedgerTest` reads one file).
2. **The test road follows the product:** the token rule becomes the product's (S7: every PCT suite passes, pins
   included, and the 13 tests send the product's statement). The other test-road decisions are each named in the
   census with their reason, or removed.
3. **The where.** A call over plain values is sent wherever it is written, and the compiler decides one only where
   rule 2 says (S2, S8: no PCT verdict moves; the tests of `and`, `or`, `not`, `isEmpty` and the inequalities all
   reach the database; 43 fully folded tests become 6; the corpus's 134 folded size checks are sent; on DuckDB the
   compiler still answers such a call in 34 corpus tests, down from 2,253). An `if` between plain values keeps both
   branches wherever it is written, as the query's own does today, and its condition is the database's. Before it,
   so that no test's answer moves: the database judge's defect on `testLetWithParam`; the place of choice the spike
   lacked (a function looked up by a spelled name: 4 corpus tests on DuckDB, and 1 more whose cause it may not be);
   and, on H2, a written list and list `at` (15 corpus tests). If the H2 work proves large, the 15 come back to the
   user, to wait for it or to be refused by name.
4. **The strays,** each fixed or brought back to the user as a carve-out: the schema fold's fence and its missing
   test, the strip, the resolver's Floats. The lowering's arithmetic on SQL's own positions is named in the census and
   stays.

**Two alternatives, not recommended.** *By position:* fold as today inside every function, and send only what the
query itself writes (S3, this page's first draft). No third place of choice, but it loses 14 of the same 15 H2
tests, its test of position must follow statements lifted out of functions, and it leaves every call in a function
behind a fold. *No where at all:* keep C6.2 everywhere, do steps 1, 2 and 4 only, and pin the 43 tests as a count
that only goes down.

## What it will not do
- **No switch that turns folds off for tests** (tenet 6 of the six): a test runs the product's road or it proves
  nothing.
- **No fold kept because something breaks without it.** What breaks is fixed first, or refused by name (rule 3).
- No change to what the ruled carve-outs allow; no dialect work but the two list forms step 3 names (H2's other
  missing list forms are their own work); nothing for instances, graphs read as one cell, or the database judge's
  fused statement.

## The proof
Done, in the record: S1 to S8. Still unknown, and each step's PR must show it: the corpus's verdicts (the corpus
spikes planned only, and their SQL was not read; CI runs both lanes on every PR); the cloud dialects (`run-cloud`
on step 3); the third place of choice and the H2 dialect's two list forms, neither built; the folds written as nodes
(`drop`, `take`, `slice`), which the spike's switch did not reach; and the measure's counts after each step (in the
spikes, step 2 alone: 70 test plans with no statement to 57; step 3 alone: to 32, of which 6 fold on every side; the
two together were not run). The spikes' base is behind `main`: each step measures again.

## Tier and landing
Tier 2 throughout. This page lands on the user's sign-off. **The sign-off is also asked for what steps 2 and 3
change:** a test's side folds only the kinds Clause 4 admits (Q-D's token rule becomes the product's); PCT judge-SQL
pins rise (in the spike, the first to fail in each suite: Grammar 362,908 to 371,067 characters, Essential 475 to 477
statements, Standard 728,418 to 728,778 characters); a query of spelled values alone makes a round trip it does not
make today, and on the corpus 134 size checks in a helper become statements; and C6.2, the world map's section 4 and
the fold ruling gain a where. No test's expected answer changes; if one would, it comes back unmerged.
