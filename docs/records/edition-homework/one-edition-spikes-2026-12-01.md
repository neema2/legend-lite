# One edition: the spikes, with real code and real tests (2026-12-01)

*The user, 2026-12-01: "Is this going to work? Every time we've tried to only do it at type checker we realized that we
need hooks in store resolution and lowerer since those have information checker doesn't", then "Yes I think we should
do some real spikes with real code and real tests to see". The design being tested (`one-edition-census-2026-12-01.md`,
and the user's ruling that day: "the 'engine' edition is ONE edition that means engine answers from database and pure
answers outside"): every difference has two halves. The type-checker decides WHICH MEANING a call has, once, from the
code's edition. The store resolver, the planner and the lowering decide what only they know (where the call runs, which
database it runs on) as FACTS, read with the meaning the type-checker chose, never by asking who the audience is.*

Throwaway code, not for landing: `claude/edition-spike-z7trsb` (spikes 1 to 4 and a probe, `2d2755b14` to
`a0676b955`) and `claude/edition-spike-stamp-z7trsb` (spike 6, `3dd227fb5`), both on `63ecfa79e`. Each spike is a
hidden function the type-checker writes in the `engine` edition, as the doors' comparisons have been since step 6B's
slice 7 ("twins").

## Results

| # | Case | What was built | Result |
|---|---|---|---|
| 1 | `substring` under `engine`: the database's inside a store query, Pure's outside | the type-checker writes `substringInPlace` (`EditionRules.calledFunction`, at the one spot every resolved call passes, `Typer.doorsOwn`); its lowering reads the planner's mark | **works.** Every placement case the edge tests hold gives the SQL the door's table gave: inside a store query, a host-side `let`, a class constraint, a checked graph fetch, a function value applied, and the corrected-flag form |
| 2 | divide by zero: a check on a call | `divideInPlace`, lowered by `divide`'s own rule; the check reads the function and the mark (`Scalars.guarded`) | **works.** Checked in a host-side `let`, the plain division inside a store query, as before |
| 3 | a cast that can never succeed: a check with no call | the type-checker decides it from the two types (it has them) and, in `engine`, writes a call, `impossibleCastInPlace` | **works.** Inside a store query the value (legend-engine's no-op cast), outside Pure's raise. **One answer moves** (below) |
| 4 | `trim`: legend-engine's answer depends on the database | the planner, which knows the statement's database, hands the lowering an answer per legend-engine function (`planner.EngineDatabases`, `lowering.EngineAnswers`): the database's own, Pure's, or refused by name | **works.** The database's TRIM on the databases recorded, Pure's elsewhere; `substring`'s refusal on an unchecked database restored through the same path |
| 5 | a tie rule both legend-pure and legend-engine have (`sort`, `min`, `max`) | not built: the cost showed first (below) | — |
| 6 | the mark made for every program, lite and legend-pure included | `LiteEdition` and `PureTable` mark as legend-engine's tests do | **lite's SQL moves** in 3 tests (below); every answer held |

**Measured** (against the committed pins and rosters, which are the base):

| Suite | Spikes 1-4 | Spike 6 |
|---|---|---|
| PCT at legend-pure's door, DuckDB (5 suites) | pass | pass |
| PCT's legend-engine lane, DuckDB (7) and H2 (5) | pass, outcomes identical to the pins | — |
| The relational corpus, DuckDB and H2 | pass, rosters identical | — |
| Compatibility's tests | 351 of 351 | — |
| The edge's tests | 745 of 748: the 3 left assert a refusal's wording (it names the hidden function, not `substring/3 at 1:`) | 748 of 748 |
| The core's tests | — | all but 3 (below) |
| Lean SQL pins (the product's baseline, the corpus on DuckDB) | — | pass |

## Findings

1. **The two-halves design works on every hard case tried.** Placement (1), a check on a call (2), a check with no call
   (3, because "can never succeed" is a fact of the two types, which the type-checker has), and an answer that depends
   on the database (4, because the planner can hand the lowering an answer per function for the statement's database).
   No case needed the lowering or the resolver to know who is asking.
2. **The store resolver makes nodes after typing, but none that matter here.** It builds casts in five places: four
   rebuild a cast with its own flags, one casts to text (always a conversion), one reads a Variant (exempt). None can be
   a cast that never succeeds.
3. **One answer moves, as the rule says it should.** At legend-engine's API, a cast that can never succeed in a host-side
   `let` answers the value today (a cast has no mark, so it is read as inside a store query); under one rule it raises
   as Pure does, which is what legend-engine's own Java does outside the database. A register row and the user's word
   before it lands. (At legend-engine's tests' door the reverse: today it raises everywhere; under the rule, inside a
   store query, the value.)
4. **The mark must be made only where it is read.** Made for every program (spike 6), it changes lite's SQL: a shared
   relation that binds a parameter is no longer shared, because the mark is part of a call's equality and one copy is
   marked (`LetSharingTest.aSharedRelationThatBindsAParameter`, `SharedRelationsInPlaceTest`'s two). The fix keeps
   the principle: the planner marks a call only when the call's own function reads the mark (legend-engine's), so
   lite's and legend-pure's code never carries it.
5. **What twins cost, counted properly** (corrected 2026-12-02, the user: "Why are there 24 places that name divide";
   the first count matched the SQL division operator `SqlFn.DIVIDE`, the translators that WRITE a Pure call from
   SQL, IQ, Cypher and TS, the grammar's `/`, and the relational mapping language's own functions -- none of which
   recognise Pure's function, and none of which an edition touches). The passes that recognise Pure's function by its
   id or name, which a twin must be taught: `divide` 2 (its lowering rule, lineage's list of arithmetic); `substring`
   2 (its lowering rule and its flagged rule); `sort` 5 (held values, lambda binding, the door's plain sort after a
   print, two lineage lists); `toOne` about 9 (the type-checker's folds, the resolver, the lowering's coercions,
   lineage, the door's print), though legend-engine's `toOne` differs only for a value that is always empty. The
   count of twins stands: the tie rules alone are 31 overloads (3 of `sort`, 28 of `min`, `max`, `greatest`,
   `least`); the whole table and the checks, an estimated 60 to 85 hidden functions, each declared once.

## The choice this leaves (for the user)

The spikes prove the design; they also show two ways to carry "which meaning this call has" from the type-checker to the
lowering.

- **(a) Twins** (what the spikes built, and how the comparisons work since slice 7): a hidden function per meaning. The
  typed tree says plainly which function a call is, and it is the one mechanism the comparisons already use. Cost:
  60 to 85 hidden functions, which can be declared from one table (the function, its twin, the meaning), and the 2 to
  9 passes per function that recognise it learn its twin.
- **(b) The chosen rule on the call:** the call keeps its own function; the type-checker attaches the rule it means
  from the lowering's existing closed list (`NamedRule`: "the database's SUBSTRING inside a store query", "ties as
  written", "no check inside a store query"), chosen from the edition's row. No new functions, no pass learns
  anything new, the rules the lowering has today are reused, and it is per call, so mixed editions work. Cost: the
  rule rides in the call's field beside the mark (the 22 places that already copy the mark, and its guard,
  `NativeCallStampGuardTest`, carry both), its readers listed and guarded; and the comparisons stay twins unless they
  move too, so two mechanisms until they do.

Either way the edition is read in one place, the type-checker, and everything after it reads a meaning and facts.
