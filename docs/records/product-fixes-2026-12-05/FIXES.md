# Product fixes, 2026-12-05

Branch `claude/product-fixes-f4703r`, from `main` at 837c14a5. One commit per defect.

## The numbers

| | |
|---|---|
| Defects fixed | **2** (A1 and A2, both product defects; one commit each), and after the two audits **4 more wrong answers of the same family, all already wrong on `main`**: a dated embedded head under a dated hop (S3), and under the association, exists and graph-fetch child routes (round 2) |
| Theme N tests found to be legend-engine's departures or its SQL text, not lite defects | **6 of 6**: 5 assert legend-engine's SQL text, 1 is legend-engine binding a lambda to the outer row (each written up as a case below) |
| Verdicts moved | **0** in the round: the corpus on DuckDB and H2 holds its rosters, and core, PCT DuckDB and PCT channel B are green on both commits. The two seeded tests are judged empty-to-empty in the corpus as committed, so their verdict does not move. A2's seeded test now gives Pure's answer. A1's gives Pure's version filter, but **not Pure's whole answer**: Pure raises there (S2 below) |
| Lean-SQL pins moved down | 33 core rows, 31 corpus rows (DuckDB and H2) in the A2 commit; 19 more (18 corpus, 1 core) in round 2's 28563c2e |
| Lean-SQL pins moved UP | **10 corpus rows**: 5 families on DuckDB and the same 5 on H2 (listed below). Held at first, then raised on the user's ruling of 2026-12-05, "Yes on Sql pins" (`docs/records/honest-verdicts-2026-12-05/RULINGS.md`, ruling 4, on `claude/c07-wip-z7trsb` at 792e84a9) |
| New core tests | `exec/EmptySideOrderingTest`, `exec/DatedEmbeddedPropertyTest` (H2, DuckDB, SQLite; each fails on `main`) |

## Round 5: the lean map's lag arm, and Pure's map for a blank (2026-12-06)

The user's direction of 2026-12-06: a blank is Pure's `map`, "Pure's map, with lean SQL from the compiler";
`trustOne` stays internal; DataCube's "zero" keeps `coalesce`.

### The lean map on the window channel, and `PLUS`

- `x->map(v | body)` over one value lowers to the body with `v` read as `x`, and `CASE WHEN x IS NULL THEN NULL ELSE
  body END` only where the body is not NULL-strict in `x` (ef281d5a; `ListEncodings.ofOne`). On the window channel
  (96e971d6), `Lowerer.windowScalar` lowers `x` first, binds `v` to what it lowered to (a binding the channel carries,
  read by its default arm), and lowers the body there: no typed rewrite. `MapOfOneTest` has three window cases (a lag
  source, a lag inside the body, a concatenation that keeps its test), on DuckDB, H2, SQLite and Postgres (its own
  target). With the arm off, each lag case is refused: "lag in relation position".
- `PLUS` in `SqlFn.NULL_STRICT` is numeric addition only: a String's `+` lowers to `CONCAT`
  (`Scalars`, `STRING_PLUS__STRING_MANY`), and every SQL dialect writes `PLUS` as the infix `+`, MongoDB as `$add`
  (null on a null operand). No answer moved.

### The timeseries library (1857f1f1)

Before: `timeseries_library_test` 5 of 11 failing, `ts_island_test` 27 of 67, `ts_adversarial_test` 1 of 2, each on
`Cannot cast a collection of size 0 to multiplicity [1]`; DataCube's timeseries targets the same. After: 11/11, 67/67,
2/2, and DataCube's timeseries queries, parity, view, stress and chart targets pass.

**The scope rule.** A row lambda's `$x.c->toOne()` (a column, `$x->read($p)`, a lag or lead read) is rewritten in
three ways, each Pure's own reading:

1. A comparison's side in an `if`'s condition or a filter's predicate (`<`, `>`, `<=`, `>=`, `==`, no `!` in the
   condition) is read as it is: Pure's comparisons take a value that may be empty and answer false for it. 226 sides.
   (`compare(x, y)` beside none is 0, as gs-quant's `(x > y) - (x < y)`; its test moved back to green.)
2. Any other read is Pure's map, at the innermost scope that holds every read of it, a scope being the column's body
   or a branch of an `if` that is itself a scope (a map's empty never lands where a function takes one value), nested
   in the order first read. 214 lambdas. A column so made, read bare in arithmetic further on, is read with map there
   too (`calendarReturns`' month index and its joins' `+ 1`, `histogramOfLine`'s edges).
3. A filter whose read is in arithmetic keeps the library's guard (`$x.ly->isNotEmpty() && (...)`); the join keys
   below are written without `toOne`.

**The reads left as `toOne`: 199 sites (378 lines with `toOne` -> 124)**, by reason:

| Reason | Sites |
|---|---|
| A read a guard proves (an `if`'s then-branch under `isNotEmpty`, its else-branch under `isEmpty`, after `isNotEmpty() &&` or `isEmpty() \|\|`) | 84 |
| A count, a size, a row number or a rank (never empty) | 26 |
| A function's parameter, the caller's value (most behind its default: `if($limit->isEmpty(), \|2.5, \|$limit->toOne())`; `$fill`, `$sample` read where the function needs one) | 53 |
| A filter's read of a count aggregated over a non-empty group (`gt`, `dup`, `line_lo`) or behind the filter's own guard | 10 |
| A cast's value | 10 |
| A line's date, `$r.date->cast(@Date)->toOne()` (the key of the island's line tables) | 8 |
| The max or min of a written list of values (one value) | 8 |
| Unexplained | 0 |

**The 12 join keys: each line's key and period taken as one value before the meeting (89514fd4).** Written as Pure
reads them (`$a->read($key) == $b->read($lineKey)` on two sides that may be empty), lite writes the equality in a
join's condition as `IS NOT DISTINCT FROM` (probed 2026-12-06 on H2, DuckDB, SQLite and Postgres, an INNER and a LEFT
join): two empty sides are equal, as Pure's equality says (AGENTS.md, "An empty side"). Postgres can neither hash nor
merge on it, so the library's meetings became nested loops there (the cost table below). The orchestrator's ruling,
2026-12-06: option (c). Each meeting's line side keeps the rows whose key and period are present
(`filter(... isNotEmpty())`) and takes them as one value (`extend(~[jk: ... toOne(), jp: ... toOne()])`), so the
condition is an equality of two `[1]` columns, plain `=`, and the extra columns are dropped after the join
(`without`). The 9 meetings (`lines::meet`, `onto`, `within`; 12 keys) are written this way.

**The answer for an empty key:** a line with no key or no period meets nothing, **as main answered** (main wrote
`toOne() == toOne()`, transparent there, plain `=`, which drops the row) and as Pure's program as written says once the
line side keeps only the rows with a key. No answer moves against main. Pinned by
`TimeseriesLibraryTest.aLineWithNoKeyMeetsNothingByAPlainEquality` (3 lines a side, one with no key: one row meets;
the SQL has no `DISTINCT FROM`).

**The cost, measured** (2026-12-06; the library's shape: a spine joined to lines on a key and a period, 1,000 keys ×
1,000 days a side, a key empty on 1% of rows; `EXPLAIN ANALYZE`, two rounds each; a scratch program, not committed):

| Database | Rows a side | `IS NOT DISTINCT FROM` (Pure as written) | Plain `=` (main) | (c): filter, take as one, `=` (this branch) |
|---|---|---|---|---|
| DuckDB 1.5.6 (lite's driver) | 1M | `HASH_JOIN`, 67-68 ms | `HASH_JOIN`, 57-64 ms | `HASH_JOIN`, 57-137 ms |
| Postgres (embedded) | 100k | `Nested Loop`; did not finish in 600 s | `Merge Join`, 165-167 ms | -- |
| Postgres (embedded) | 1M | `Nested Loop`, estimated cost 2.1e10; did not finish in 300 s | `Merge Join`, 1,479-1,515 ms | `Merge Join`, 1,570-1,630 ms |

**A Postgres defect (c) exposed, fixed in 9067be89.** A star a subselect passes through (`t0.*`), narrowed by the
pruner into its own projection, labels its columns as derived (`Projection` normalizes an attached output's origin),
while the outer query's references stamped before the narrowing still read them as physical columns. Postgres's
dialect spells a physical column by its folded name and an alias quoted, so a mixed-case column read through the
narrowed star failed: `column t1.v does not exist`. The pruner now relabels those outer references
(`SubselectPrune.asRelabelled`). **Main has it too** (probed on main, 3f6e6ed7, the same query: the same error); H2
and DuckDB answered it. Pinned by `NarrowedStarReferenceTest` (H2) and
`NarrowedStarReferencePostgresTest` (`//core:narrowed_star_reference_postgres_test`): an upper-case and a lower-case
table, keyed join, and the unfiltered `toOne`'s raise.

### DataCube

- The "Empty" quick fix writes `$x.notional->map(notional|$notional * 1.1)` (2f6078a4).
- One rule for its writers, `datacube/src/empty-reads.ts` (the library's rule 2, on the tree), used by the calculated
  presets, the text tools, Select's retype, the date tools, a similar join's score, a model measure's figure and the
  two example pages' margins; `toOneReads`, its inverse, for the readers of those shapes (e5d856bf, 87d2aac7).
- A case-insensitive filter keeps upstream DataCube's shape, `$x.c->toOne()->toLower()` (legend-engine refuses
  `toLower` of a `[0..1]`), guarded: `$x.c->isNotEmpty() && (...)`, outside a negation. The leaner `map` form was not
  taken: legend-engine's answer to it is not checked here.
- The calculated column's function examples and the multi-field form's examples write `map`.
- Not changed: the timeseries tile's own writer (`timeseries-query.ts`, its `one()` reads: its targets pass) and
  `generate-rows.ts` (its reads are behind its `isEmpty` guard).

**Bundle budgets, over (the user's ceilings, not moved):** the grid's script 442,583 over 440,700; the engine page's
428,054 over 426,250; a notebook cube's module 456,422 over 454,600 (`empty-reads.ts` is 1,344 bytes gzipped); a first
timeseries tile 149,722 over 148,500 (the library's text: a map is longer to write than `toOne`).

**Follow-up 20b** (recorded by the orchestrator): lite takes `filter(x | <Boolean[0..1]>)`; Pure's filter takes
`{T[1]->Boolean[1]}`. Not relied on, not fixed here.

### The final audit of 28d775fb (2026-12-06): two wrong answers fixed, six notes left as follow-ups

The audit is `docs/records/product-fixes-2026-12-05/audit-FINAL.md` (on `claude/c07-wip-z7trsb`).

- **F1, fixed (bf0c68ff).** The lean map left out its empty-value CASE over a body that raises outside its
  parameter. `$r.notional->map(n | $n + $r.notional->toOne())` over a row with no notional raised "Cannot cast a
  collection of size 0 to multiplicity [1]" on H2 and Postgres, where Pure and `main` answer empty. The CASE now stays
  wherever the body raises outside its reads of `x`. `MapOfOneTest` covers the scalar and window channels;
  `MapOfOnePostgresTest` covers Postgres.
- **F2, fixed (6532bf4a).** The lean map wrote a source drawn afresh at each read: `random()->map(v | $v - $v)` was
  not 0 on DuckDB, H2 and Postgres, and `generateGuid()->map(g | $g + '|' + $g)` gave two GUIDs. Such a source now
  keeps the list form, which binds it once (`main`'s answer). On H2, lite's dialect does not write the list form yet,
  so it refuses by name, as on `main`.
  `MapOfOneTest.aMapOverAValueDrawnAfreshBindsItOnce` and `MapOfOnePostgresTest` pin it.

**Follow-ups from the final audit (notes, not blocking), one line each:**
- N1. `mapOfOne` does not call `lw.iterating`, unlike the list path. An object value in the body is refused further
  down, never answered wrong.
- N2. The window arm has no `TaggedList` guard, though the scalar arm has one. A mixed-type source there is unlikely
  to be reachable: the source must be a primitive with upper 1.
- N3. `strictIn`'s `default -> false` is a conservative answer in an analysis switch, not a render switch.
- N4. A statically empty raise cast to its slot type goes through `PureSql.type`, which throws for Byte. It is loud,
  not wrong (follow-up 6 above).
- N5. `andAsPure` and `orAsPure` write a CASE only where a right operand raises. A raise on the left is evaluated
  first, as in Pure; deeper nesting is follow-up 1 above.
- N6. With the toOne check in every lane, a pushdown or decorrelation that moves a predicate above its guard can reach
  a check (follow-up 3 above). No instance found.

## The independent audit (2026-12-05) and what was done

The audit (`docs/records/product-fixes-2026-12-05/audit-FIXES.md` on `claude/c07-wip-z7trsb` at 5d22e72d) found no
blocking defect. Its findings, one commit each:

| | Finding | Done |
|---|---|---|
| S1 | the resolver kept the typer's `[0..1]` on two substitution routes only | 0dc22f6d: `Substitution.rewrite` is the one entry over every route, so no route can narrow `[0..1]`. The audit's new cases (an ordering under `!` over the embedded read at the root and one hop deep) passed with the two-route form already: no other route was found dropping `[0..1]` on these shapes |
| S2 | A1's seeded test: Pure's answer is a `toOne()` raise, not `:abc` | corrected below (A1, "Pure's answer"). Not changed in the product, see there |
| S3 | `$o.product(%d1).productDescription(%d2)` read `%d1`'s version | fixed, 11797acc, with a core test that failed before |
| S4 | the ordering's empty-side form was a second copy, outside the equality ledger, beside the old guard | 5abadf1d: one helper, `Equalities.falseWhereEmpty`, for the orderings, `startsWith`, `endsWith`, a String's `contains` and `between`; `emptySidesAsPure`'s one-empty-side case calls it; it takes the lowered sides and throws by name on a mismatch |
| S5 | the binding case needs a register row | it is "Yes on the 7", ruling 2 (below) |
| S6 | lanes | see "Lanes" below |
| S7 | register row S40's SQL description was stale | updated: a positive condition renders the bare comparison, any other place `coalesce(cmp, FALSE)`; the answers are unchanged |
| NOTEs | `rewritePath`'s javadoc; stale comments; the `nullArms` credit; the sweep/range refusal | the javadoc is back; the comments of the `not` rule, `EqMember`, `positiveConditions`, `asCondition` and `countPositive` are fixed; the credit is corrected below; the sweep keeps every version (11797acc), the range stays refused (below) |

**OneEqualityLedgerTest: 13,857 before, 13,869 after** (`Equalities.java` 982 -> 994: the helper, less the four
lines of `emptySidesAsPure`'s tail it replaces). `LINES` is **not** raised: it moves up on the user's word alone, so
`//compatibility/test-runner:guardrails` reports this one line until then. `EqMember`'s moved-in pin went down,
370 -> 369.

**Verbatim positions: kept at first, unified in round 2.** After the first audit, a mapping's own join and correlation
conditions (`verbatimEquality`) and the `###Relational` dynaFunction shims kept `NullSemantics.optionalOperandGuards`.
The re-audit asked for one form (below): they now take `falseWhereEmpty` too, and `optionalOperandGuards` is deleted.

**Pins after the audit's fixes:** no lean-SQL row moves, up or down (`//core:lean_sql_baseline_test`,
`//spec:lean_sql_corpus_duckdb`, `_h2` pass on 5abadf1d).

## Round 4b: the round's findings fixed, the check made lean, the translators' reads (2026-12-05)

The orchestrator chose (i) for the row lane's check: keep it, because "a NULL where Pure raises" is never accepted
for cost. Then, in order:

1. **A list parameter on the right of `&&` raised on DuckDB (b8181538).** `$r.ID->in([1, 2]) &&
   $ss->contains($r.NAME->toOne())`, planned with `ss` a parameter, raised for a row with ID 3 and no name, where Pure
   answers false (PlanMakerTest's list case).
   - DuckDB plans `x = ANY(?)` apart from the CASE it stands in. Measured: `CASE WHEN i = 1 THEN <raise on row 3> =
     ANY(?) ELSE FALSE END` raised, while `list_contains(?, ...)` did not.
   - Where the needle may raise, DuckDB writes `list_contains` (`DuckDb.boundListMembership`), which answers the same
     for a list parameter.
   - `ShortCircuitTest` has the case on H2 and DuckDB. SQLite binds no array and is refused by name.
2. **The check is one COALESCE a value (5f975fea).** `COALESCE(x, <raise>)` replaces `CASE WHEN x IS NULL THEN <raise>
   ELSE x END`, which wrote the value twice (a LAG twice, say).
   - Probed lazy, with no early fold of the constant raise, on H2, DuckDB, SQLite, Postgres, MariaDB and MySQL: every
     case of `ShortCircuitTest` and `ToOneOverAPathTest` on each, plus a filled row read alone.
   - Postgres and MariaDB type the raise as the COALESCE's slot, as their CASE branches already did.
   - ClickHouse's `coalesce` evaluates every argument for every row (measured: it raised over two filled rows), so
     ClickHouse writes the CASE. So do the databases no probe ran on here: BigQuery, Databricks, Snowflake, Trino and
     MongoDB (`AnsiSqlRenderer.checkAsCase`).
   - ClickHouse types a raise in a Map slot as a map (`mapFromArrays` over an empty key list resized by the raise). An
     Int64 casts to no Map, and that failed two tests of PCT's relation suite on ClickHouse under commit 2.
3. **CoreContractLedgerTest: count 5's doors 253 -> 252 (33101fdf), a shrink pinned down.** `SqlExpr#raisesItself`
   was test-only (called by `testplan.VerdictBatch`) until M1's `raisesWithin` reached it from the product.
4. **The answers that moved, pinned (5f975fea, 162cbe4f).** These now raise Pure's error:
   - a `toOne()` of a partition's first lag (`ExtendWindowCheckerTest`);
   - a `toOne()` of a person's missing firm (`AssociationIntegrationTest`);
   - in `LowerRelationDuckDbTest`, Dan's `$r.FIRM->toOne() + '!'`, whose FIRM is NULL, and Ann's
     `$p->lag($r).AGE->toOne()`, whose lag is empty.

   The first two tests keep their old answers behind an `isNotEmpty()` guard. The last two pin the raise's token,
   tightened from any exception by the round-4 audit's item 7.
5. **The translators' own reads (finding B).** The SQL (`SqlToPure`), Postgres (`Postgres*`), IQ (`Iq*`) and Cypher
   (`CypherToPure`) translators wrote `toOne` for their own reads of a value SQL's or Cypher's NULL flows through. The
   row lane let those flow until commit 2.
   - They now write the platform's `trustOne`: 31 sites through one helper, `SqlToPure.trustOne`, and Cypher's 105
     through its `TRUST_ONE`.
   - Every site was reviewed. None relied on its `toOne` to raise. The raises near them (`raisingWhere`, IQ's raise
     helpers) are separate calls.
   - `IslandNullFlowTest` pins it: each island's `qty + qty` over a NULL quantity is NULL on H2, DuckDB and SQLite.
     The translators' golden Pure texts read `trustOne` (`PostgresToPureTest`, `IqToPureTest`, `CypherToPureTest`).
   - **Kept as `toOne`, 12 sites, each with its reason:**
     - a written empty's `toOne`, the raise the database makes: `SqlToPure.java:543` (a grouped duplicate),
       `SqlToPure.java:599` (a string past its VARCHAR length), `PostgresCasts.java:407` (a NUMERIC out of range),
       `PostgresCasts.java:416` (an integer out of its type's range), `PostgresFunctions.java:1109`,
       `IqDialect.java:5859` (a NUMERIC past 38 digits), `IqDialect.java:6056` (`raiseDecimal`),
       `IqDialect.java:6357` (`floatRaise`), `IqDialect.java:6712` (`raise`), `IqFunctions.java:4781` (IQ's -157),
       `IqFunctions.java:5231` (`raise(type)`);
     - a scalar subquery's rows, to-many, their size checked (SQL raises for more than one row):
       `SqlToPure.java:5506`.
   - The line numbers are as of the commit before the switch.

**The final lanes at a80e74c2, and what they found:**
- **Green:** core, both corpora, PCT A on DuckDB, H2, SQLite, MySQL and ClickHouse, the MongoDB plan, and the
  in-process lanes. ClickHouse's two relation failures under commit 2 are gone (its Map-typed raise).
- **Postgres:** `testVariantMapColumn_keys_LateralFlatten` and `_values_` failed with "COALESCE types jsonb[] and
  character varying cannot be matched": the raise was cast to no Map. Fixed in 2f63dc0e, where a Map's or an unknown
  slot's check is `coalesce(x, CASE WHEN <raise> THEN x END)`. `pct_postgres_relation` passes.
- **MariaDB, the database named by condition 3:** `testExtendLeadAdjustDerivedOffset` (PCT relation) raises Pure's size
  error. Its `if($r.fromDate == $r.toDate, |$p->lead($r).fromDate->toOne()..., |$r.toDate)` reads the lead only on
  rows that have one, and Pure answers. But MariaDB reaches the check of the untaken branch on the last row, whose
  lead is empty ("Subquery returns more than 1 row", the raise's own mechanism).
  - The same happens with the check written as a CASE, so it is not the COALESCE.
  - MySQL, on the same dialect with its own raise, passes, as do the other five databases.
  - Not fixed. MariaDB's raise is an uncorrelated subquery, which this window query evaluates outside its branch.
    Recorded as register row S483 and as MariaDB's expected failure, pinned by its whole message (the orchestrator,
    under the landing freeze).
- **Channel B's relation judge-size ratchet** grew, 1,162,880 -> 1,163,400 (it was 1,164,865 under the CASE form). A
  pin, not moved.

**Finding A, a known gap (S482, reserved by the orchestrator).** At legend-engine's door, the check is written for a
`toOne()` in model code: qualifier bodies, constraints, a milestoning filter, `tdsContains`. That code is typed
outside the door's edition, so its `toOne()` never becomes `toOneAsTheDatabase`. On the corpus (DuckDB) this is 11
statements of 10 tests. No corpus verdict moved, but a row with no value there would raise where legend-engine answers
NULL. It is a follow-up (below), for the user with the pins.

## Round 4: M1 built, the moved answer, DuckDB's swallowed raise (2026-12-05)

The orchestrator chose to build M1 (option (a)), and sent two findings from the measurement of lite against
legend-engine's own runner (`lite-vs-engine-toOne.md` on `claude/c07-wip-z7trsb` at 493eced0).

- **M1, built: `&&` and `||` decide on their left.** legend-pure reads the right side only where the left does not
  decide: its interpreted `And` returns at the first false, its `Or` at the first true
  (`natives/grammar/_boolean/operation/{And,Or}.java`).
  - SQL's AND and OR promise no order. So where an operand after the first holds a raise, the lowering writes
    `CASE WHEN a THEN b ELSE FALSE END` for `&&` and `CASE WHEN a THEN TRUE ELSE b END` for `||`
    (`Scalars.andAsPure`, `orAsPure`).
  - "Holds a raise" is a structural walk of the typed SQL records, `SqlExpr.raisesWithin`, built on `raisesItself`.
    It does not enter a subquery, and casts are left out, as in `raisesItself`.
  - Everywhere else the plain AND and OR are kept. The CASE is the existing typed record, with reason `OPERATOR`.
  - Pinned by `exec/ShortCircuitTest` on H2, DuckDB and SQLite: a projection, a filter and `!`, `||`'s mirror, a chain
    of three with the raise in the middle and at the end, and `fail('boom')` on the right (reached, and never reached).
- **The moved answer: `filter(o | !($o.qty->toOne() > 0))`, `[[2]]` on `main`, `[]` on 2c559943, now Pure's raise.**
  - Lite sent `WHERE NOT t0.QTY > 0`. A user's `toOne()` over a column's own `[0..1]` value is the row lane's, which
    wrote no check (`Coercions`, the flow arm: legend-engine's processNoOp). So order 2's NULL quantity flowed into the
    comparison.
  - On the tip the operand is typed `[1]` (the `toOne()`), so the comparison is written bare, NULL comes through, and
    the NOT drops the row. On `main` the old guard answered false and the NOT kept it. Neither is Pure's answer:
    `toOne()` of an empty value raises.
  - Now the row lane's `[0..1]` arm writes Pure's check too, `CASE WHEN x IS NULL THEN <size error> ELSE x END`. A NULL
    cell is empty, the row lane's own convention.
  - legend-engine's edition is untouched. It calls `toOneAsTheDatabase` for a `[0..1]` operand
    (`EngineEditionRows`), whose check is the database's inside a store query (`Scalars.checked`), so its flow is kept
    by the function, never by the lane.
  - Pinned in `exec/ToOneOverAPathTest`: the moved case, a projection, a filter, and the same read behind
    `isNotEmpty() &&`, which answers `[[1]]`.
  - Still flowing, a follow-up: a many-stamped row-lane collection's `toOne()` (a correlated navigation, a window
    read), where a size above one is not checked.
- **DuckDB swallows a raise: separate from M1, fixed in its own commit at the orchestrator's word.** `[]->cast(@Integer)->toOne() + 1` answers `[[null]]` on
  DuckDB on `main` and the tip, and raises on H2 and SQLite.
  - Lite sends `SELECT error(...) + 1`. DuckDB types `error()` as its NULL type, binds `+` over a NULL-typed argument
    to a constant NULL, and never evaluates the error.
  - Measured on the in-process DuckDB: `SELECT error('x') + 1` gives NULL, while `SELECT CAST(error('x') AS INTEGER) +
    1` raises.
  - The CASE work does not touch it: a CASE takes its other branch's type. The fix types the statically empty
    `toOne()`'s raise as its slot (`Coercions`, as `fail()` already is, `Cast(raise, type, RAISE)`).
    `ToOneOverAPathTest.aToOneOfAWrittenEmptyListRaisesInAComputation` pins it on H2, DuckDB and SQLite.

**Follow-ups from the round-4 audit (9584be78..454e7c7e), one line each:**
1. `andAsPure` checks only the operands after the first: a raising left beside a non-raising right stays a plain AND,
   a value where Pure raises (not a regression).
2. `raisesWithin` does not enter subqueries; DuckDB plans IN, EXISTS and scalar subqueries outside the CASE (inferred).
3. Decorrelation and filter pushdown evaluate checks on rows Pure never reads; the division and parse guards share
   this, and the check makes it more common.
4. A window aggregate's argument is evaluated for rows outside every frame (`rows(1,1)`) (inferred).
5. `toOne(v, 'msg')` raises the size error, not the user's message, now on the row lane too.
6. `[]->cast(@Byte)->toOne()` throws IllegalStateException from `PureSql.type(BYTE)` (3701f617's typed raise).
7. FIXES.md and S384 said a relation column's `toOne()` is unchecked, and two moved answers were unlisted: DONE (this
   commit; the pins tightened to the raise's token).
8. `DuckDb.java`'s `holdsACheck` javadoc dangled above `boundListMembership`: DONE (this commit).
9. MariaDB leaves a Map or Array slot's raise untyped (`castTarget` null), so a COALESCE may turn the value into text
   (inferred).
10. `list_contains` against `= ANY` for a NULL needle whose raise is elsewhere in it (narrow).
11. TemporalFrame (99413755): a re-entry through a helper no longer sees `spared`; not traced.
12. A scalar-carried if's `toOne()` and many-stamped row-lane reads still flow; already recorded.

**Follow-up from round 4b: S483, a spike.** Make MariaDB's raise correlated with the row, so that MariaDB reaches it
only in the branch that holds it. A window function cannot be read inside the subquery, so this may not be possible as
it stands. The test is PCT's `testExtendLeadAdjustDerivedOffset` on MariaDB.

**Follow-up from round 4b: S482.** At legend-engine's door, a `toOne()` in model code (a qualified property's body,
a constraint, a milestoning filter, `tdsContains`) writes Pure's check where legend-engine reads it as a no-op. The
edition does not reach a model element's body. No corpus verdict moved. **KNOWN, to be fixed in the next build** (the user, 2026-12-06: "Okay but we do have
to actually fix it later or backwards compatible projects will break"; `RULINGS-PR.md`, row 2): not accepted.

**Follow-ups from the measurement at 3701f617** (`lite-vs-engine-toOne.md`, section "Round 3", on
`claude/c07-wip-z7trsb`). Each answers as it does on `main`, and none is Pure's answer at lite's own door:
- (a) `$x.product->toOne().id`, and the same `+ 1`, read through a missing join as NULL, where Pure raises. This is the
  "inside a path over an instance" look-through already listed below.
- (b) `...->filter(x|false)->toOne().id + 1` and `...->toString()` answer `[[null]]`, where Pure raises.
- (c) A `[1]` property whose row holds NULL is served as null in a graph fetch, checked or not, and in a class result.
- (d) `[1,2]->toOne()` on H2 is refused: lite's H2 dialect does not write `LIST_FILTER` yet. This is lite's dialect, not
  an H2 limit (AGENTS.md, common mistake 12).

## The re-audit, round 3 (2026-12-05)

The round-3 audit (`audit-FIXES-round3.md` on `claude/c07-wip-z7trsb` at b3d5054c): land after fixes; the one form
passes, nothing is hidden from the ledger, and the association, exists and graph-fetch fixes are right.

- **M1, probed first: the `toOne()` arm turns Pure's false into a raise under `&&`.** On H2, DuckDB and SQLite,
  `$o.product->isNotEmpty() && ($o.product.id->toOne() > 0)` over an order with no product raises in a projection and
  under `!`, and in a filter on DuckDB and SQLite. Pure answers false: legend-pure's interpreted `And` evaluates its
  arguments in order and returns at the first false (`natives/grammar/_boolean/operation/And.java:61`), and the
  compiled form is Java's `&&`. The cause is general: lite writes `&&` as SQL `AND` and `||` as `OR`, which no
  database promises to short-circuit, so any raise on the right can surface where Pure never reads it. A fix (a
  `CASE WHEN` where a later operand holds a raise) is proposed to the orchestrator; the arm does not land until it is
  decided. The three cases are written in `ToOneOverAPathTest`, not committed until then.
- **S2, done (94c4dc8f).** Under a temporal root, four routes stamped a dated head by its own date and again by the
  root's: the extra identity of a hop (`StoreResolver.registerExtraIdentity`), the navigate-slot chain, a union's first
  hop (`UnionHeads.hop`) and the element reroutes. `S.all(%2021)` with `product(%2016).productDescription(%2016)` as a
  second identity answered null; now Pure's `Widget v1`. `TemporalFrame.rootJoinTemporalFilters` spares the heads'
  slots. It also replaces the association route's second pass, so that route no longer repeats the head's window.
- **S3, documented (no code).** A user's `toOne()` is still read through, unchecked, on lite's own door over a path to
  a `[0..1]` leaf, over a `[0..1]` property read off the instance, and over a relation column. S384's text now claims
  only the plain path read to a `[1]` leaf, and names legend-engine's `[0..1]` case `toOneAsTheDatabase`.
- **Notes, done (8566d8cf).**
  - The two refusals (two dated hops; a dotted membership over a to-many) are asserted by name in a test.
  - The stale comments are fixed.
  - A mapping's own filter under a `!` is pinned (`NOT N > 0`, as on `main`).
  - This record's stale lines are corrected.

**A new wrong answer found while probing, not fixed (follow-up).** Two reads of the same dated embedded head at two
dates in one query (`$s.product.productDescription(%2016).description` and `...productDescription(%2021).description`)
both answer the `%2016` version. Pure answers `Widget v2` for the second. The temporal specs are keyed by chain, one
per chain, and the second date is dropped without a word.

**Follow-up: where a user's `toOne()` may still be read through, unchecked (round 3's S3, added to the list below).**
- `RelationReads.java:115-119`, `CollectionLanes.java:184`, `Coercions.java:117-125`: a path to a `[0..1]` leaf, a
  `[0..1]` property off the instance, a relation column. (Round 4: the `[0..1]` property off the instance and a
  relation column are checked now, through `Coercions`' row-lane arm; `LowerRelationDuckDbTest` shows a relation
  column's check, and the round-4 audit's item 7 corrected this line. A path to a `[0..1]` leaf is not re-measured.)
- The lowering's own look-throughs: `Lowerer.java:1107`, `Lowerer.java:1382-1385`, `Coercions`' `aggStrip`.

## The re-audit, round 2 (2026-12-05)

The re-audit (`audit-FIXES-round2.md` on `claude/c07-wip-z7trsb` at 3cd1367a) passed S1, the sweep and S40. What was
done for the rest:

| | Ask | Done |
|---|---|---|
| 1 | compact `falseWhereEmpty` | an `anyMatch` over the sides, a two-line javadoc, the unreachable size check gone (its two callers hand it the call's own lowered arguments). **Ledger: 13,857 on main -> 13,869 after round 1 -> 13,862 now** (`Equalities.java` 982 -> 987), not raised: the user's word |
| 2 | S4's second form | unified: verbatim positions and the four `###Relational` ordering shims call `falseWhereEmpty` with the position's own mark. A mapping's join condition (`sideCondition`) and a correlation filter (`tryPredicate(..., true)`) are lowered as positive conditions already, so they are written bare, and one under a `!` answers false for its empty side. `NullSemantics.optionalOperandGuards` is deleted. Measured on core, both corpora and PCT channel A and B on DuckDB and H2: **no verdict moves**; only SQL shrinks, 19 lean-SQL rows down (re-pinned in 28563c2e), none up. The two forms differed only for a NULL in a `[1]`-typed operand (neither guarded it) and for a `[0..*]` side carried as one value (`falseWhereEmpty` reads it as one that may be empty): no test reaches either difference. `between`'s javadoc fixed: it has three sides, `countPositive` marks two-sided calls only, so it is written false-where-empty in every position, a filter's too, which is the same answer there |
| 3 | S3's other shapes | probed each on DuckDB, then a core test on H2, DuckDB and SQLite (`DatedEmbeddedPropertyTest.theHeadsOwnDateOnEveryRoute`). **Three more wrong answers found and fixed, all already wrong on `main`:** the association route (every version of the head), `exists` over a to-many (read every version), and a graph fetch's child (the hop's version). A temporal root at the root and through a propagated hop were right (the hop one since round 1's S3; on `main` it read the hop's version). **Two shapes are refused by name, before and after:** two dated hops (`multi-hop navigation ... through an embedded/slot head is not supported yet`) and a dotted membership over a to-many (`set membership over the multi-hop to-many navigation ... is not supported yet`), so neither can carry a dated head today |
| 4 | `toOne()` through a path on lite's own door | sized, then built in 9c1f7d55 (below, "S2: built"); round 3 narrowed its claim (below) |
| 5 | NOTEs | the sweep check reads the head's binding explicitly (no default); `between`'s redundant parentheses gone; `MissingValueInComputedColumnTest`'s javadoc and S40 (an `if`'s condition is bare) updated; the range wording above corrected |

**The fix for (c) and (d).** `TemporalFrame.targetJoinTemporalFilters` replaces the routes' `applyJoinTemporalFilters(pipe,
target, Map.of())`: the root's context stamps the target's slots, and the target's dated embedded heads' slots take their
own date (registered as mid slots under the hop's full chain, so the root's date never reaches them). Its callers:
`AssociationJoins` (three sites), `NavExistsMaterial`, `DottedExists`. A graph fetch's child keys its specs by the head
alone: `GraphEmission` leaves those slots out of the hop's stamping and stamps them by their own date. **A known
redundancy:** the association route stamps its target twice (after materializing, and after the condition's widening),
so its SQL repeats the head's window (`... AND t2.from_z <= DATE '2016-06-01' AND t2.thru_z > ... AND t2.from_z <= ...`).
The answer is right; whether the route repeats the root's window on its other slots too was not checked. A follow-up.

**S2: built (the orchestrator's decision, 2026-12-05: not a new ruling).** AGENTS.md never accepts "a NULL where
Pure raises", and register row S384's lite column says lite raises Pure's error. Yet on lite's own door a user's
`toOne()` over a path was read through, unchecked: `Substitution.pathOf` treats it as transparent, and the rewrite
replaced the call by the path's read. Now a user's `toOne()` (`AT_MULTIPLICITY_TO_ONE`; not `trustOne`, not `first()`)
over a path keeps its call, the path rewritten under it (`Substitution.substituted`, about 6 code lines).
- Test: `exec/ToOneOverAPathTest` (H2, DuckDB, SQLite). `$o.product.id->toOne()` raises "Cannot cast a collection of
  size 0 to multiplicity [1]" for an order with no product, and it answered a null before the arm. A filled value is
  read as before, and `first()` still answers empty.
- A1's shape (`...productDescription($date).description->toOne()`) now raises as Pure does.
- Register row S384 is updated: the plain path read raises on lite's own door and legend-pure's; legend-engine's door
  is unchanged (`trustOne`'s rule).
- Measured (the probe of the same arm): no verdict moves in core, the corpus on DuckDB and H2, or PCT (channel A on
  DuckDB and H2, channel B). One core lean-SQL row grows: DuckDB `TypedSort`, 67,858 -> 67,943 chars (a `toOne()` in a
  sort key now checked). It is **left unraised, for the user's word**.

**Follow-up, not done (about one day): the other arms that may still erase a user's `toOne()`.**
- A `toOne()` inside a path, over an instance: `$o.product->toOne().id` is still read through. Checking it needs the
  joined row's existence, not a value's.
- The resolver's other look-throughs, 114 sites (on 71bc7d76; `isToOneCall`, `unwrapToOne`, `stripToOnes`), one line each:
  - `GenericTypeReflection.java:41`: `&& Pipelines.unwrapToOne(vpa.source())`
  - `GenericTypeReflection.java:57`: `Pipelines.unwrapToOne(vpa.source());`
  - `InnerDemand.java:132`: `&& com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())) {`
  - `InnerDemand.java:323`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `InnerDemand.java:382`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `InnerDemand.java:547`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `InnerDemand.java:577`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `ClassSources.java:909`: `TypedSpec inner = Pipelines.unwrapToOne(be.getValue());`
  - `ClassSources.java:1080`: `TypedSpec v = Pipelines.unwrapToOne(e.getValue());`
  - `ScalarValueReads.java:75`: `&& com.legend.builtin.Pure.isToOneCall(`
  - `DriverPkAppend.java:169`: `&& com.legend.builtin.Pure.isToOneCall(nc.callee().qualifiedName())) {`
  - `SubQueryLift.java:117`: `&& (com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())`
  - `UnionHeads.java:173`: `&& Pipelines.unwrapToOne(tb) instanceof TypedNewInstance ctor) {`
  - `UnionHeads.java:228`: `if (Type.asClassType(Pipelines.unwrapToOne(b).info().type()) instanceof Type.ClassType`
  - `UnionHeads.java:229`: `|| Pipelines.unwrapToOne(b) instanceof TypedNewInstance) {`
  - `DottedExists.java:155`: `&& com.legend.builtin.Pure.isToOneCall(c1.callee().qualifiedName())) {`
  - `ClassWrites.java:139`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `ClassWrites.java:303`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `ClassWrites.java:319`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `TemporalFrame.java:387`: `collectVarChains(unwrapToOne(d), chains);`
  - `TemporalFrame.java:394`: `TypedSpec n0 = unwrapToOne(n);`
  - `TemporalFrame.java:399`: `cur = unwrapToOne(pa.source());`
  - `TemporalFrame.java:417`: `TypedSpec d0 = unwrapToOne(specDate);`
  - `TemporalFrame.java:425`: `TypedSpec a0 = unwrapToOne(a);`
  - `TemporalFrame.java:830`: `? col.apply(sv, outerCol) : unwrapToOne(literal);`
  - `TemporalFrame.java:886`: `d = unwrapToOne(d);`
  - `TemporalFrame.java:893`: `&& unwrapToOne(pa2.source()) instanceof TypedPropertyAccess pb2`
  - `TemporalFrame.java:918`: `b = b == null ? null : unwrapToOne(b);`
  - `TemporalFrame.java:980`: `TypedSpec d = unwrapToOne(spec.dates().get(0));`
  - `TemporalFrame.java:1001`: `lb = lb == null ? null : unwrapToOne(lb);`
  - `TemporalFrame.java:1008` (definition): `private static TypedSpec unwrapToOne(TypedSpec d) {`
  - `TemporalFrame.java:1011`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())`
  - `TemporalFrame.java:1332`: `TypedSpec d0 = unwrapToOne(date);`
  - `TemporalFrame.java:1344`: `&& unwrapToOne(p0.source())`
  - `TemporalFrame.java:1654`: `&& Pipelines.unwrapToOne(headBinding)`
  - `TemporalFrame.java:2214`: `TypedSpec eb = Pipelines.unwrapToOne(be.getValue());`
  - `TemporalFrame.java:2754`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())`
  - `SyntheticHeads.java:362`: `&& com.legend.builtin.Pure.isToOneCall(`
  - `SyntheticHeads.java:948`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `SyntheticHeads.java:1326`: `&& com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())) {`
  - `SyntheticHeads.java:1599`: `&& (com.legend.builtin.Pure.isToOneCall(`
  - `SyntheticHeads.java:1739`: `when c.args().size() == 1 && com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName(`
  - `CorrelatedSubselects.java:2239`: `&& Pipelines.unwrapToOne(sources.get(om, ownCt.fqn(), null /* binding-shape probe */)`
  - `CorrelatedSubselects.java:2771`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `Substitution.java:574`: `&& com.legend.builtin.Pure.isToOneCall(c0.callee().qualifiedName())) {`
  - `Substitution.java:757`: `if (com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `Substitution.java:788`: `TypedSpec stripped = stripToOnes(call.args().get(0));`
  - `Substitution.java:813` (definition): `private static TypedSpec stripToOnes(TypedSpec n) {`
  - `Substitution.java:815`: `&& com.legend.builtin.Pure.isToOneCall(`
  - `Substitution.java:817`: `return stripToOnes(c.args().get(0));`
  - `Substitution.java:820`: `TypedSpec src = stripToOnes(pa.source());`
  - `Substitution.java:825`: `TypedSpec src = stripToOnes(ma.source());`
  - `Substitution.java:853`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `Substitution.java:972`: `&& Pipelines.unwrapToOne(call.args().get(0))`
  - `Substitution.java:983`: `List<String> ap = pathOf(Pipelines.unwrapToOne(arm),`
  - `Substitution.java:1320`: `&& com.legend.builtin.Pure.isToOneCall(c3.callee().qualifiedName())) {`
  - `Substitution.java:1370`: `&& com.legend.builtin.Pure.isToOneCall(c1.callee().qualifiedName())) {`
  - `Substitution.java:1402`: `&& com.legend.builtin.Pure.isToOneCall(c4.callee().qualifiedName())) {`
  - `Substitution.java:1580`: `&& com.legend.builtin.Pure.isToOneCall(cc.callee().qualifiedName())) {`
  - `Substitution.java:1612`: `&& com.legend.builtin.Pure.isToOneCall(c1.callee().qualifiedName())) {`
  - `Substitution.java:1704`: `&& (com.legend.builtin.Pure.isToOneCall(`
  - `Substitution.java:1723`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `Substitution.java:2536`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `Substitution.java:2686`: `TypedSpec leafInner = Pipelines.unwrapToOne(leafBinding);`
  - `Substitution.java:2976`: `TypedSpec inner = Pipelines.unwrapToOne(binding);`
  - `Substitution.java:3202`: `&& (com.legend.builtin.Pure.isToOneCall(`
  - `Substitution.java:3484`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `Substitution.java:3524`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `Substitution.java:3540`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `NavMaterializer.java:1184`: `TypedSpec inner = Pipelines.unwrapToOne(drill);`
  - `NavMaterializer.java:1232`: `return expr != null && Pipelines.unwrapToOne(expr)`
  - `FlattenOps.java:413`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())`
  - `NavExistsMaterial.java:56`: `&& com.legend.builtin.Pure.isToOneCall(`
  - `GraphEmission.java:124`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `GraphEmission.java:366`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `GraphEmission.java:941`: `&& com.legend.builtin.Pure.isToOneCall(c1.callee().qualifiedName())) {`
  - `GraphEmission.java:1042`: `&& (com.legend.builtin.Pure.isToOneCall(fw.callee().qualifiedName())`
  - `GraphEmission.java:1957`: `&& com.legend.builtin.Pure.isToOneCall(tc1.callee().qualifiedName())) {`
  - `GraphEmission.java:2279`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `GraphEmission.java:2295`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `GraphEmission.java:2366`: `&& (com.legend.builtin.Pure.isToOneCall(bw.callee().qualifiedName())`
  - `GraphEmission.java:2450`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `GraphEmission.java:2460`: `&& (com.legend.builtin.Pure.isToOneCall(w2.callee().qualifiedName())`
  - `GraphEmission.java:2481`: `&& (com.legend.builtin.Pure.isToOneCall(w4.callee().qualifiedName())`
  - `GraphEmission.java:2497`: `&& (com.legend.builtin.Pure.isToOneCall(w3.callee().qualifiedName())`
  - `GraphEmission.java:2704`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `GraphEmission.java:2735`: `&& (com.legend.builtin.Pure.isToOneCall(mw.callee().qualifiedName())`
  - `ConstructedRowForm.java:79`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())`
  - `CastNav.java:30`: `return unwrapToOne(drill) instanceof TypedNewInstanceCast nic`
  - `CastNav.java:36`: `return java.util.Objects.requireNonNull(unwrapToOne(`
  - `CastNav.java:37`: `((TypedNewInstanceCast) java.util.Objects.requireNonNull(unwrapToOne(drill)))`
  - `CastNav.java:79` (definition): `private static @com.legend.base.Nullable TypedSpec unwrapToOne(`
  - `CastNav.java:82`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())`
  - `CastNav.java:101`: `if (Pipelines.unwrapToOne(e.getValue())`
  - `CastNav.java:103`: `&& Pipelines.unwrapToOne(nic.source())`
  - `StackBuilder.java:291`: `v = Pipelines.unwrapToOne(v);`
  - `StackBuilder.java:630`: `if (Pipelines.unwrapToOne(e.getValue()) instanceof TypedNewInstance ni) {`
  - `StackBuilder.java:696`: `TypedSpec v = Pipelines.unwrapToOne(pe.getValue());`
  - `StackBuilder.java:750`: `: Pipelines.unwrapToOne(b) instanceof TypedNewInstance n ? n : null;`
  - `StackBuilder.java:753`: `ni = sub == null ? null : Pipelines.unwrapToOne(sub) instanceof TypedNewInstance n ? n : n`
  - `StackBuilder.java:835`: `TypedSpec v = Pipelines.unwrapToOne(e.getValue());`
  - `StackBuilder.java:843`: `TypedSpec lv = Pipelines.unwrapToOne(pe.getValue());`
  - `StackBuilder.java:1434`: `if (Pipelines.unwrapToOne(b.getValue()) instanceof TypedPropertyAccess pa`
  - `AssociationJoins.java:108`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())) {`
  - `AssociationJoins.java:1063`: `&& !(Pipelines.unwrapToOne(bv) instanceof com.legend.compiler.spec.typed.TypedNewInstance)`
  - `AssociationJoins.java:1397`: `&& (com.legend.builtin.Pure.isToOneCall(w.callee().qualifiedName())`
  - `AssociationJoins.java:1429`: `&& (com.legend.builtin.Pure.isToOneCall(oneW.callee().qualifiedName())`
  - `StoreResolver.java:1070`: `&& !(Pipelines.unwrapToOne(b) instanceof TypedNewInstance)) {`
  - `StoreResolver.java:1257`: `&& !(Pipelines.unwrapToOne(b) instanceof TypedNewInstance)) {`
  - `StoreResolver.java:1297`: `&& !(Pipelines.unwrapToOne(b) instanceof TypedNewInstance)) {`
  - `StoreResolver.java:1563`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName());`
  - `StoreResolver.java:1865`: `&& com.legend.builtin.Pure.isToOneCall(tc1.callee().qualifiedName())) {`
  - `Pipelines.java:119` (definition): `static TypedSpec unwrapToOne(TypedSpec n) {`
  - `Pipelines.java:122`: `&& com.legend.builtin.Pure.isToOneCall(c.callee().qualifiedName())`
- Most read a path's shape or its demand and are no erasure. Those that may erase a check are:
  - the exists and dotted-exists routes;
  - the aggregates over a navigation;
  - the correlated subselects;
  - graph fetch;
  - the strict-read hoist (`Substitution.strictReadHoist` / `stripToOnes`, task #72).

  Each wants a probe and a core case.

## A2. An ordering on an empty side, under a NOT

**The test.** `meta::relational::tests::milestoning::businessdate::testMilestonedThisBusinessDateUsedAsParameterToFunctionInMilestoningQualifiedPropertyMappedToView`,
seeded by the honest-verdicts spike (`round3/item7.seeds`, branch `claude/honest-verdicts-spike-f4703r`). The
constraint is `$this.product($this.businessDate->adjust(-1, DAYS)).id > 0` with `product: Product[0..1]`, and
`validate` keeps the rows where it fails, `!(...)`. Lite reported no violation. Pure and legend-engine's SQL report 902
(no intermediate row) and 903 (link 999, no product).

**Pure, read in the pinned sources.** legend-pure 5.99.0,
`legend-pure-core/legend-pure-m3-core/src/main/resources/platform/pure/grammar/functions/boolean/inequality/greaterThan.pure:65-88`:
```
function meta::pure::functions::boolean::greaterThan(left:Number[0..1], right:Number[1]):Boolean[1]
{
    $left->isNotEmpty() && greaterThan($left->toOne(), $right)
}
```
`lessThan`, `lessThanEqual` and `greaterThanEqual` are the same for every `[0..1]` overload. So `[] > 0` is false and
`!([] > 0)` is true. legend-engine's `startsWith` and `endsWith` of a `String[0..1]`
(`legend-engine-core/.../core/pure/corefunctions/stringExtension.pure:26-34`) have the same body.

**Root cause.** It was not in the ordering rule. Lite already guarded a `[0..1]` operand of an ordering
(`NullSemantics.optionalOperandGuards`, `x IS NOT NULL AND x > 0`, in every position), but it read the operand's
multiplicity after store resolution. The store resolver replaces a navigated read (`$o.product.id`) by the target
class's mapped read, `trustOne(<joined column>)`. That read is typed `[1]` by the target class's own mapping (`id` is
`Integer[1]` on Product), and it dropped the typer's `[0..1]`. But the hop is a LEFT OUTER JOIN, so the column is NULL
where the order has no product. Probed on H2, DuckDB and SQLite with a small model:
- `filter(o|!($o.product.id > 0))` kept no row. Pure keeps the two orders with no product.
- `project(e: o|$o.product.id == 3)` answered NULL for those orders. Pure says false. The same root cause: the
  equality's empty-side rule (`Equalities.emptySidesAsPure`) also reads the side's multiplicity.

**The fix** (commit 7869f69f):
1. `resolver/Substitution.mayHoldNoValueAsTyped`: a rewritten path from the instance keeps the typer's multiplicity
   where the typer said `[0..1]` and the mapped read says `[1]` (invariant 1: the typer is the source of types).
2. `lowering/NullSemantics.orderedAsPure` (since the audit's S4, `Equalities.falseWhereEmpty`, which also serves a
   String's `contains` and `between`), called from `Lowerer.written` (the one place a scalar native's rule is
   picked): an ordering, `startsWith` and `endsWith` answer for an empty side as the equality does, in the same places
   and the same form.
   - In a positive condition (a filter's, a join's, an `if`'s, through `&&` and `||`; `Lowerer.asCondition` now marks
     these too), the comparison is as written.
   - Elsewhere, where a side may be empty, it is `COALESCE(l > r, FALSE)`: one function per value, the operand written
     once.
   - Verbatim positions (a mapping's own join and correlation conditions) and the `###Relational` dynaFunction shims
     kept the old guard in this commit; round 2 (28563c2e) moved them onto the one form and deleted the old guard.

   Until now the overload's guard was written in every position, with its operand twice.

**SQL before and after**, the milestoning test on DuckDB (from the corpus's lean-SQL measure):
```
before:  WHERE NOT t5.InterTwo_Product_link > 0
after:   WHERE NOT coalesce(t5.InterTwo_Product_link > 0, FALSE)
```
A plain optional column in a filter now writes no guard, a value position writes one `coalesce`:
```
filter(r|$r.qty > 10)              before: WHERE ("t0".qty IS NOT NULL AND "t0".qty > 10)   after: WHERE "t0".qty > 10
project(e: o|$o.product.id > 0)    before: t1.ID > 0 AS e   (NULL where no product)        after: coalesce(t1.ID > 0, FALSE) AS e
```

**Its test.** `core/src/test/java/com/legend/exec/EmptySideOrderingTest.java`, 17 cases on H2, DuckDB and SQLite.
Every navigated case failed on `main`. Two dialect SQL-text expectations were updated, since a filter's ordering no
longer writes the guard: `PostgresDialectTest.identifiersAreQuotedAndSortsSpellTheirNulls`, and
`MongoDbDialectTest.aFilteredSortedSelectIsAPipelineOverTheCollection` (the `$match` keeps D7's three-valued guard, so
a missing value is still dropped).

## A1. A dated embedded property loses its business-date filter

**The test.** `meta::relational::tests::aggregationAware::testRewrite::objectGroupBy::testRewriteWithMilestonedDescriptionPropertyAccess`,
seeded by the spike. `$x.product.productDescription($date).description` with `$date = %2021-01-01`. `productDescription`
is an embedded block of the Product set, `productDescription ( description: @Product_To_Description |
base_view.ProductDescription.prod_description )`. Its class is `<<temporal.businesstemporal>>` and its table declares
`milestoning(business(BUS_FROM=from_z, BUS_THRU=thru_z))`. Lite joined every version of the description and returned
`Widget v1` beside `Widget v2`. Pure, and legend-engine's SQL, take the version valid on the day.

**Pure's answer, corrected (the audit's S2).** The test writes `...productDescription($date).description->toOne()`. In
the spike's seeds product 2238011724 has no description row, and Pure's `toOne()` raises on `[]` (legend-pure
`grammar/functions/lang/cast/toOne.pure`). So **Pure's answer for that test is an error**, not the golden's
`2238011724|:abc|40`. The spike's `DIAGNOSIS.md` §1(d) ("Pure gives the golden's 3 rows") and this record's first
version were wrong on that point. Only the version filter was a lite defect, and only it is fixed.

At this commit lite gave legend-engine's rows, with no raise: `pathOf` reads a `toOne()` over a path as transparent,
so the user's `toOne()` was dropped with the path's read. Since 9c1f7d55 a user's `toOne()` over a plain path read
keeps its check, and A1's shape raises Pure's error (`ToOneOverAPathTest`; register row S384's exception). Whether
that arm can land depends on round 3's M1 (below).

**Root cause.** The head's own date was dropped in two places, whether or not the aggregation-aware rewrite was
involved: a small model over a plain mapping failed the same way, at the root and one navigation deep.
1. At the root (`P.all()->project(p|$p.productDescription(d).description)`), `TemporalFrame.datedEmbeddedMidSlots`
   registered the head's join slot with its spec. But `applyJoinTemporalFilters` returned at once when the root has
   no temporal context and no class navigation.
2. One navigation deep (`$s.product.productDescription(d)`), `NavMaterializer.navTargetMaterialized` stamped the
   target's join slots by the hop's context alone (`stampSlotTargets`). An undated hop to a class that is not
   temporal has no context, so the embedded join was never stamped.

**The fix** (commit 74b31596):
- `applyJoinTemporalFilters` goes on when a mid slot's chain carries a spec. An empty context stamps nothing else
  (`stampByOwnBlocks` returns at once), so nothing else changes.
- `TemporalFrame.stampDatedEmbeddedHeads` runs the root's rule (`datedEmbeddedMidSlots`) over the navigation target's
  bindings, with the specs under the hop's chain keyed as the target's own (`product.productDescription` as
  `productDescription`), and stamps those slots alone. `navTargetMaterialized` calls it when the hop has no context.

**SQL before and after**, the corpus test on DuckDB:
```
before:  LEFT OUTER JOIN "base_view"."ProductDescription" AS t2 ON t1.prod_id = t2.prod_id
after:   LEFT OUTER JOIN "base_view"."ProductDescription" AS t2 ON t1.prod_id = t2.prod_id
             AND t2.from_z <= DATE '2021-01-01' AND t2.thru_z > DATE '2021-01-01'
```
legend-engine's golden puts the same window in a subselect (`where from_z <= '2021-01-01' and thru_z > '2021-01-01'`).

**Its test.** `core/src/test/java/com/legend/exec/DatedEmbeddedPropertyTest.java`: the root, one navigation deep with a
literal and with a `let` date, an earlier day (which reads `Widget v1`), and a `groupBy` as the corpus test groups. It
runs on H2, DuckDB and SQLite, and every case answered both versions on `main`.

**The dated hop, fixed after the audit (its S3, commit 11797acc).** A hop that has a context of its own
(`$o.product(%d1).productDescription(%d2)`, a dated or propagated hop) stamped every slot of the target by the hop's
date, and the head's own date was not read. That is a wrong answer: Pure's generated qualified property filters by its
own argument alone (legend-pure `MilestoningStereotypeEnum.java:223`, `prop(td){$this.propAllVersions->filter(v|
$v.businessDate->eq($td))}`). Now the head's slots (`TemporalFrame.datedEmbeddedSlotPrefixes`) are left out of the
hop's stamping and stamped by their own date. Test: `DatedEmbeddedPropertyTest.theHeadsOwnDateWinsOverTheHopsDate`,
both orders of the two dates. It answered the hop's version on the commit before.

**A sweep and a range on a dated embedded head (the audit's NOTE).**
- `allVersions()` (a sweep with no dates) under a root that is not temporal answered every version on `main`. That is
  Pure's answer. After A1 it would have reached the mid-chain refusal; it keeps every version again (11797acc, with a
  core case that failed before).
- `allVersionsInRange(s, e)` answered every version on `main`. That was **not** Pure's answer: Pure keeps the
  versions whose businessDate equals the start (legend-pure `MilestoningStereotypeEnum.java:239`,
  `$this.propAllVersions->filter(v|$v.businessDate->eq($start))`). It is refused by name now (the existing "only single-date mid stamping is built"), a refusal
  where `main` gave a wrong answer. Building the range window is a follow-up.

## Theme N: six tests settled, none a lite defect

Record: `docs/records/corpus-2026-12-05/THEMES.md` theme N, on branch `claude/corpus-duckdb-f4703r`.

### Five union tests: the failing assert reads legend-engine's SQL text

- `meta::relational::tests::mapping::union::testChainedUnions`
- `meta::relational::tests::mapping::union::testProjectThroughAsso`
- `meta::relational::tests::mapping::union::testProjectThroughAssoWithJoinInMapping`
- `meta::relational::tests::mapping::union::testUnionWithSinglePropertyMapping`
- `meta::relational::tests::projection::view::testUnionOnViewsMapping`

Each runs its query twice. The second run is under
`testRuntimeWithRemoveUnionOrJoinsFeatureEnabled()`, and the test then asserts
```
assert($result2->meta::relational::mapping::sql()->contains('union_gen_source_pk_0'));
```
(`core_relational/relational/tests/mapping/union/testUnion.pure:93,169,368,388`;
`core_relational/relational/functions/tests/projection/testView.pure:70`). `union_gen_source_pk_0` is an alias written
by legend-engine's `removeUnionOrJoins` post-processor
(`postprocessor/defaultPostProcessor/removeUnionOrJoinsPostProcessor.pure`), which replaces an OR-join over a union with
a bridge union of primary keys. The corpus record's "Assert failed" is this bare `assert`. The tests' other asserts
compare rows (`assertEquals`, `assertSameElements`, a CSV of the two runs), give expected and actual on failure, and do
not fail. Confirmed on the branch with `bazel run //spec:corpus_one -- duckdb meta::relational::tests::mapping::union::testChainedUnions`. It prints `FAIL ... :: AssertFailed: Assert failed` and the door's `sql-text-unclaimed {no shape the door claims: meta::pure::functions::asserts::assert=1}`, which marks the one bare `assert` that reads SQL text. `docs/CORPUS_ZERO_PROGRAM_2026_09_12.md` (the 5 rows "fail ONLY on the engine's
removeUnionOrJoins post-processor half") recorded the same in September.

- Expression: `Firm.all()->project([f|$f.legalName, f|$f.employees.lastName], ...)` and the like, over union mappings.
- legend-engine: the rows the tests list, and a SQL text containing its post-processor's alias.
- Pure: the same rows. Pure says nothing about SQL text.
- Lite: the same rows (the row asserts pass). Its SQL is its own and does not contain the alias.
- Verdict: **not a lite defect, and not a meaning difference**. The assert is on legend-engine's SQL text. Matching it
  would mean imitating upstream's SQL ("the product's SQL never imitates upstream's text", AGENTS.md's print rule 6;
  tenet 4 of the six). Theme N should list these under the SQL-text themes (A/E), not "a different answer".

### `meta::relational::tests::mapping::relation::testMixedMappingWithFilterInProject`: legend-engine binds the lambda to the outer row

- **Expression** (`core_relational/relational/tests/mapping/relation/tests.pure:179-198`):
  `Person.all()->project(~[name1:x|$x.firstName, name2:x|$x.firm.employees->filter(e|$e.age < 35).firstName])` with
  mapping `MixedMapping` (`relationMappingSetup.pure:515-540`). Person is a Relation mapping over
  `personFunctionWithProject` (`PersonWithFirmId.all()->filter(x|$x.age > 25)`, `:1020-1031`), Firm is relational, and
  `Person_Firm` is an XStore association (`employees[firm, person]: $this.id == $that.firmId`).
- **Data** (`relationMappingSetup.pure:1211-1225`): the persons over 25 are John (30, firm 1), Fabrice (45, firm 4),
  Oliver (26, firm 4) and David (52, firm 5).
- **legend-engine's answer** (the test's expectation): `David,null / Fabrice,null / John,John / Oliver,Fabrice /
  Oliver,Oliver`.
- **Pure's answer**, worked from the data with ordinary lambda binding (`$e` is each employee):
  - firm 1's employees under 35 are [John];
  - firm 4's are [Oliver] (Fabrice is 45);
  - firm 5's are none.

  So Pure gives `David,null / Fabrice,Oliver / John,John / Oliver,Oliver`.
- **Lite's answer**: `David,null / Fabrice,Oliver / John,John / Oliver,Oliver`, which is Pure's.
- legend-engine's rows are exactly what reading `$e.age` from the OUTER person gives:
  - Oliver (26) takes every firm-4 employee, so both Fabrice and Oliver;
  - Fabrice (45) and David (52) take none;
  - John (30) takes John.

  This is the round-3 case sheet's "filter-lambda-binds-outer-row" (its item 3, the same query over `SimpleMapping`).
  The test has no golden SQL, so the mechanism is inferred from the rows, not read.
- **Verdict: legend-engine departs from Pure** (an artifact of its lowering, inferred). Not fixed. Lite answers Pure's
  way. It is the same departure as the case sheet's item 3, "filter-lambda-binds-outer-row", which the user ruled into
  the register with the other six ("Yes on the 7", `RULINGS.md` ruling 2, on `claude/c07-wip-z7trsb` at 792e84a9).
  That row is being written on `claude/honest-verdicts-build-f4703r` and has no number on `main` yet. This test belongs
  under it beside `testSimpleMappingQueryWithFilterInProject`: the same query over `MixedMapping`.

## Verdicts moved

One full round on each, at `--jobs=3 --local_test_jobs=2`: `//core:core_tests` (23 packages), `//spec:corpus_duckdb`,
`//spec:corpus_h2`, `//pct:pct_duckdb`, `//pct:pct_channel_b`, `//core:guardrails`, `//compatibility/test-runner:guardrails`,
`//core:lean_sql_baseline_test`, `//spec:lean_sql_corpus_duckdb`, `//spec:lean_sql_corpus_h2`. That is 56 targets.

| Target | `main` (837c14a5) | branch |
|---|---|---|
| `//core:core_tests` (all 23) | passed | passed |
| `//spec:corpus_duckdb_verdict`, `//spec:corpus_h2_verdict` | passed | passed: the rosters hold, **no corpus verdict moved** on either database |
| `//pct:pct_duckdb` (5 suites), `//pct:pct_channel_b` (all suites and guards) | passed | passed |
| `//compatibility/test-runner:guardrails` | passed | passed |
| `//core:lean_sql_baseline_test` | passed | passed (re-pinned down) |
| `//core:guardrails` | passed | failed in the round on a `Set.copyOf` that A2 wrote (`NoSaltedIterationOrderTest`). Fixed in the A2 commit, and passed when re-run on the branch's final commits |
| `//spec:lean_sql_corpus_duckdb`, `_h2` | passed | **failed, on the 10 held rows alone** (below) |

**Verdicts moved: none.** The two seeded tests are not seeded in the committed corpus. Their answers, now Pure's, are
pinned by the new core tests:

| Test | `main` | branch |
|---|---|---|
| `exec/EmptySideOrderingTest` (17 cases by 3 databases) | failed: every navigated case | passed |
| `exec/DatedEmbeddedPropertyTest` (5 cases by 3 databases) | failed: every case answered `Widget v1` too | passed |
| `sql/dialect/PostgresDialectTest.identifiersAreQuotedAndSortsSpellTheirNulls` | passed (old text) | passed (expectation updated: no guard in a filter) |
| `sql/dialect/MongoDbDialectTest.aFilteredSortedSelectIsAPipelineOverTheCollection` | passed (old text) | passed (expectation updated) |

Not run: the seeded corpus runs of the spike (its `-Dscratch.seeds` harness is not on `main`). Instead, the corpus's
own SQL for both tests was read from the lean-SQL measure on the branch (A1's window, A2's `coalesce`, above), and the
answers are pinned by the core tests over the same shapes with the spike's rows.

## Lanes (the audit's S6), on the branch at 5abadf1d

Every lane the change touches that runs in this container passed, so **no verdict moves on any of them**: each lane's
suites are judged against its own committed expectations.

| Lane | Result |
|---|---|
| PCT channel A on H2 (`//pct:pct_h2`, 5 suites) | passed |
| PCT channel A on Postgres (`//pct:pct_postgres`, 5 suites, through `tools/postgres/as_unprivileged.sh ubuntu`) | passed |
| PCT channel A on SQLite, MariaDB, MySQL and ClickHouse (5 suites each, embedded servers) | passed (20 suites) |
| MongoDB's plan test (`//core:mongodb_plan_test`) | passed |
| The stress corpus (`//gates:stress`: `stress_suites`, `stress_suites_h2`) | passed |
| After the audit's fixes: corpus DuckDB and H2, PCT DuckDB and channel B, `//core:core_tests`, `//core:guardrails`, the three lean-SQL suites | passed |
| `//compatibility/test-runner:guardrails` | one line red: `OneEqualityLedgerTest`, 13,869 against its pin of 13,857 (S4 above), for the user's word |

Not run: the cloud lanes (Trino, Databricks, Snowflake, BigQuery), by the brief. Trino's embedded lane was not asked.

**Round 2's lanes, on c6a0bca6:** PCT channel A on H2, Postgres (as_unprivileged), SQLite, MariaDB, MySQL and
ClickHouse (5 suites each), MongoDB's plan test, the stress corpus (`stress_suites`, `stress_suites_h2`), core's exec
tests, both corpus verdicts, `//core:guardrails` and the three lean-SQL suites all passed: **no verdict moved**. The one
red line is `OneEqualityLedgerTest`, 13,862 against its pin of 13,857, for the user's word.

## Lean-SQL pins

### Down, re-pinned in the A2 commit (2026-12-05)

- `//core:update_lean_sql_baseline`: **33 rows down, none up**. These are channel A's `TypedFilter` set on every
  database and the core sets. A filter's ordering no longer writes the `[0..1]` overload's guard, and a value position
  writes one `coalesce` where it wrote the guard with its operand twice.
- `//spec:update_lean_sql_corpus_duckdb` and `_h2`: **31 rows down** (DuckDB and H2), the same cause. A1 moves no row
  down.

### Up: 10 corpus rows, raised on the user's ruling of 2026-12-05, "Yes on Sql pins"

Held at their old values in the two fix commits, then raised in a commit of their own. Each row carries a dated `#` line
in `spec/src/test/resources/rcorpus/lean-sql-baseline.tsv` citing the ruling (RULINGS.md, ruling 4, on
`claude/c07-wip-z7trsb` at 792e84a9) and the row's reason. `//spec:lean_sql_corpus_duckdb` and `_h2` pass. Each grows because an answer is now right.
The measured values are those of the branch's tip.

| Family | DuckDB chars | H2 chars | Commit | Why |
|---|---|---|---|---|
| `aggregationAware::testRewrite::objectGroupBy` | 7242 -> 7311 | 7790 -> 7863 | A1 | the missing business-date window |
| `tds::tdsContains` | 2893 -> 3313 | 3060 -> 3550 | A2 | the test's own `toOne()` is now checked |
| `advanced::resultSourcing` | 71572 -> 71593 | 66191 -> 66212 | A2 | two empty sides are equal |
| `mapping::union` | 17412 -> 17433 | 19740 -> 19761 | A2 | two empty sides are equal |
| `projection::functionvariables` | 6023 -> 6086 | 6799 -> 6862 | A2 | two empty sides are equal |

The SQL on DuckDB (from the corpus's lean-SQL measure, `main` against the branch):

1. **`objectGroupBy`**, `testRewriteWithMilestonedDescriptionPropertyAccess` (+69). This is A1's fix itself: the
   join to the milestoned table takes the head's date.
   ```
   before: LEFT OUTER JOIN "base_view"."ProductDescription" AS t2 ON t1.prod_id = t2.prod_id
   after:  LEFT OUTER JOIN "base_view"."ProductDescription" AS t2 ON t1.prod_id = t2.prod_id AND t2.from_z <= DATE '2021-01-01' AND t2.thru_z > DATE '2021-01-01'
   ```
2. **`tdsContains`**, `testTDSContainsType2`, `...Type2Negation` and `...Type2NegationFurtherOps` (+168, +168, +84).
   - The test writes `{a,b|($a.getString('L_NAME')->toOne()->length() == ...) && $a.getString('L_NAME')->toOne()->contains('X')}`
     over `[p|$p.firm.legalName]`.
   - `$p.firm.legalName` is `[0..1]` to the typer, since a person may have no firm. Lite checks a user's `toOne()`
     as Pure does: it raises on an empty value.
   - Before, the resolver's `[1]` made the check look unnecessary and it was left out. No verdict moves: no person
     in the corpus data reaches it without a firm.
   ```
   before: WHERE length(CAST(t1.LEGALNAME AS VARCHAR)) = ... AND strpos(t1.LEGALNAME, 'X') > 0
   after:  WHERE length(CAST(CASE WHEN t1.LEGALNAME IS NULL THEN error(chr(31) || ('LG#1') || chr(31)) ELSE t1.LEGALNAME END AS VARCHAR)) = ...
           AND strpos(CASE WHEN t1.LEGALNAME IS NULL THEN error(...) ELSE t1.LEGALNAME END, 'X') > 0
   ```
   The check is written once for each `toOne()` the test wrote, so twice here.
3. **`resultSourcing`**, `relationalResultSourcingOfList` (+21). An equality of two navigated `[0..1]` sides is now the
   null-safe one. In the corpus (legend-engine's door, inside a store query) the form is `Equalities.nullArms`,
   legend-engine's own `nullSafeEqualsOperation`, not `emptySidesAsPure` as this record first said (the audit's NOTE).
   Either way it is right: legend-engine's own goldens write `is not distinct from` for these tests
   (`testUnion.pure:236-241`). Both sides used to be typed `[1]`, so neither rule saw an empty side.
   ```
   before: WHERE t3.u_map__legalName = t1.LEGALNAME
   after:  WHERE (t3.u_map__legalName IS NOT DISTINCT FROM t1.LEGALNAME)
   ```
4. **`mapping::union`**, `testUnionToUnionJoinSequenceWithMultipleChildrenInUnionSourceTree` (+21), the same cause:
   ```
   before: WHERE t3.legalName = t4.extrainfo
   after:  WHERE (t3.legalName IS NOT DISTINCT FROM t4.extrainfo)
   ```
5. **`functionvariables`**, `testVariableReferenceWithNestedFilterMultiple` (+42) and
   `testProjectReferenceInRhsFilterWithDistinctVarNamesViaNonPropertyFunctionExpression` (+21), the same cause:
   ```
   before: WHERE t7.address_address_NAME = t3.NAME AND ...
   after:  WHERE (t7.address_address_NAME IS NOT DISTINCT FROM t3.NAME) AND ...
   ```

Rows 3 to 5 are legend-engine's own form for two optional sides, which its goldens write too. None moves a
verdict.
