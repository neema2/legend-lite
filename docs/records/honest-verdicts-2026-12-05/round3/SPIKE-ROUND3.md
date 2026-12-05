# The honest-verdicts spike, round 3 (2026-12-05)

This round answers the orchestrator's items 1/1a, 7 and 8, on the user's rulings. It is a measurement only, on the
scratch branch `claude/honest-verdicts-spike-f4703r`. Item 3 (the PCT date trim) is researched elsewhere.

## The numbers

| Item | Result |
|---|---|
| 7: the 37 that witness nothing | 28 easy and useful; 5 easy but test nothing new; 4 cannot return rows |
| 7: seeded (the 22 easy, useful and not date-relative) | **20 now witness and pass; 2 disagree, both PRODUCT DEFECTS**; no other corpus test moved |
| 7: date-relative (6 useful) | **not seeded**: neither DuckDB nor H2 can fix its clock, and lite has no clock hook. They stay unwitnessed. |
| 1/1a: M1 per edition | the value half is one edition row; the type half belongs in the planner's column facts, not the type-checker. **No verdict moves**, corpus or lite's own tests |
| 8: M4 case sheet | 7/7 legend-engine answers are **artifacts of its setup**, not meanings. No edition row is warranted. |

## Item 7: seeding the unwitnessed

The triage, with the exact rows per test, is in `item7.tsv` and `item7.md`; the rows are in `item7.seeds`.
- **The scratch switch** is `-Dscratch.seeds=FILE` (`MinimalCorpus` corpus observer).
- **Before the body**, each statement runs on lite's DuckDB session and is recorded in the referee's ledger, so legend-engine's replayed SQL on H2 sees the same rows.
- **After the body**, each row is deleted (by its insert's first column), so later tests are untouched. The run shows it: with the unwitnessed check also on, the only fails that cleared are the seeded tests (20), and no new fails appeared.
- **The 20 that now witness**, by what they test:
  - the US/Arizona timezone parameter;
  - a two-step routed plan;
  - two mappings joined in one query;
  - the aggregation-aware rewrite (10 tests);
  - the view chain with a business date;
  - the table-replacement post-processor (5 tests);
  - the sort plan's OR filter and CASE ordering.

**The 2 disagreements are lite's bugs** (`DIAGNOSIS.md`). Both were replayed on H2 2.1.214 with the seeds; the golden
gives Pure's answer in each.
1. **`aggregationAware::...::testRewriteWithMilestonedDescriptionPropertyAccess`: a dated embedded property loses its date.**
   - The query is `$x.product.productDescription(%2021-01-01).description`, through an embedded join to the business-milestoned `ProductDescription`.
   - The golden filters `from_z <= '2021-01-01' and thru_z > '2021-01-01'`. Lite's join has no date filter, so it also returns `Widget v1` (valid until 2020).
   - Where to look: `resolver/TemporalFrame.datedEmbeddedMidSlots` (~2195), which walks only the root's bindings; `StoreResolver.applyJoinTemporalFilters` (~2165); and `JoinChainEmission`'s `Embedded` case.
   - Still open: whether the aggregation-aware rewrite is involved, which the same query without the aggregation-aware mapping would show.
2. **`milestoning::businessdate::testMilestonedThisBusinessDate...MappedToView`: an ordering comparison loses its empty side under `not`.**
   - The constraint is `$this.product(...).id > 0`, with `product` `[0..1]`, and the violation filter is its negation.
   - legend-pure's `greaterThan` on `[0..1]` is false for an empty side, so the golden writes `not (link is not null and link > 0)`.
   - Lite writes `NOT t5.link > 0`, which is NULL for a missing product, so lite drops the two violations (902, 903).
   - AGENTS.md's empty-side rule covers `==` under `!` (`Equalities.emptySidesAsPure`). This shows `>`, `<`, `>=` and `<=` (or validate's NOT filter) do not get the same treatment.

**Left unseeded** (reported apart from passes):
- the 6 date-relative tests;
- testNow (a DATE equals now() only at midnight);
- the 2 SQLs that end in `and 1 = 2`;
- testRewriteWithTDSJoin (its filter is false for every row);
- the 5 executionPlan equality tests (they would test nothing that is not already covered).

A clock-relative seed, with rows dated from each database's own clock, would make the 6 date tests deterministic except
across UTC midnight. It is not a fixed clock, so under the user's rule they were not seeded.

## Items 1/1a: M1 under the per-edition ruling (`m1-edition.md`)

- **Value: one edition row.** legend-engine's edition maps `castAsDeclared` to `typeAsDeclared` (the identity); lite and pure keep the cast. Two conditions:
  - `castAsDeclared` also carries Boolean targets, which legend-engine's edition must keep. That needs a String-target function from the normalizer, or a new `Fact`, which grows only on the user's word.
  - A join-path mapping (`declaredAssertion`, `DeclaredCoercions.java:97-121`) writes no cast even for a String, so lite and pure follow the ruling through joins only if it casts too. InnerJoins2's `A.p3` comes this way.
- **Type: not the type-checker.**
  - The plan's column type is the query's schema (String, `PlanColumns.java:55-61`); the mapping is bound later, at H.
  - The smallest honest place is the planner's column facts, reading the resolved cell's typed node. It is a fact of the program, so no new hook.
  - It must be the type the database delivers, not the declared one: `Interaction.id` is declared INT, created VARCHAR, and asserted `'4'` (testIn.pure:202).
- **`cellRootUnwrapWire` can be deleted** once legend-engine's row removes the String-target cast. It has one caller (Lowerer.java:2441), and no test or guard names it.
- **Verdicts:** none move.
  - In the corpus (legend-engine's edition), the five keep the integer.
  - In lite's own tests, the census of 5,007 mappings found no String property on a non-String column.

## Item 8: the M4 case sheet (`m4-casesheet.md`)

All 7 tests run upstream through `Test_Relational_UsingPureClientTestSuite`, so their answers pass through legend-engine's
test client:
- a Relation is round-tripped through CSV (`getTDSResultFromProtocol`, `execution_relational_execute.pure:55-79`);
- a TDS goes through `dataTypeTransformer`.

| Test | legend-engine | Pure = lite | Nature |
|---|---|---|---|
| unfiltered-root-projection | [1,2] | [null,2] | a legend-engine SQL-generation bug |
| h2-literal-coercion | 2 rows | 1 row | test data: H2 2.1.214 gives 1 row however the literal is written (probed); 2 rows fit the sibling seed `.123456789`. The roster's "H2 coerces" wording is wrong. |
| filter-lambda-binds-outer-row | outer row's age | the inner row's | an artifact (inferred; no golden SQL) |
| empty-string-as-null (2) | `''` comes back null | `''` | the test CLIENT's result path, not the table's loading. The honest fix is lite's harness reading a Relation as that client does, at legend-engine's door: a harness change, not a meaning. |
| adjust-strictdate-render | a DateTime at midnight | a StrictDate | the client's `parseDate` of a `Date`-declared cell: a print at the end |
| isDistinct-in-checked-constraint | defects | none | upstream's own to-fix comment gives lite's answer |
