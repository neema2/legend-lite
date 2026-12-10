# Piece 1 of the one-edition close-out, 2026-12-04 -- the corpus rosters', registers' and edge goldens' written reasons (branch `claude/piece1-landing-f4703r`)

ONE re-pin on the integrated tree (builds 1, 3 and 4 merged, `bd8194dc`, and piece 1's own commits), every moved line
read against `docs/records/edition-homework/builds-2026-12-04/FOR-THE-USER.md` before it was committed; no line moved
that is on no ruled row:
- **`{duckdb,h2}-fail-roster.txt`.** OUT on both lanes, build 1's ten (A1, "A - okay"): `executionPlan::tests::`
  `testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes`, `testMapWithOpenVariable`,
  `simpleExpressionWithMultipleVariables`, `simpleExpressionWithVariable`,
  `testFilterEqualsWithOptionalParameterDateTimeWithTimeZone`, `testFilterWithOpenVariable`, `twoExpressionWithConstant`,
  `twoRoutedExpressions`; `tds::tdsExtend::testFunctionOnVariable`; `query::sort::testSortByLambda_QueryWithParameters_Plan`.
  OUT on DuckDB, `map::testSubAggregationMultiLevelJoinString` and `base64::testBase64H2` (recorded since 2026-12-02).
  IN on both lanes, seven of the eight "not offered" (register S467; A3, A8, A10, "B - hmm, okay"): `testSQLCommentsInPlan`,
  `testDatabaseConnectionSQLPopulation` and its `Legacy` twin, `testPersonToFirmUsingFromProject`,
  `testPersonToFirmUsingProject`, `twoDBRenameColumns`, `testToSqlGenerationMonth`. The eighth,
  `testToSqlGenerationFirstDayOfWeek`, is in the accepted roster, not this one, and stays there, its row re-worded
  (below). (Until the pre-landing audit, 2026-12-04, this line counted it among the eight that went in.)
  IN on DuckDB, `sqlFunction::testAdjustDateTranslationInMappingAndQuery` and
  `qualifier::testQualifierFunctionConsistencyWithDataTypeProperty` (A7, "E - okay").
- **`{duckdb,h2}-skipped-roster.txt`.** OUT, `twoDBRenameColumns` and `testPersonToFirmUsingProject`: they reach their
  refusal by name now and fail as not offered (A10).
- **`{duckdb,h2}-unordered-register.txt`.** IN, the newly passing tests whose chains compare as a multiset (build 1's
  `testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes`, `testMapWithOpenVariable`, `testFunctionOnVariable`;
  DuckDB's `testSubAggregationMultiLevelJoinString`, `testBase64H2`), and the SQL-text asserts whose rows decide where
  an equal text decided until build 1, the user's words of 2026-12-04 ("Even if the texts are equal, I don't mind always
  running the sql for row match no matter if equal or not"; C4): `testIsDistinctSQLGeneration`,
  `testToSQLStringJoinStringsSimpleConcat`, `testToSQLStringWithLength`, `testToSQLStringWithRepeatString`,
  `trim::testTriminNotSybaseASE`, and on DuckDB `testToSQLStringReverse` and `executionPlan::tests::withPlatform` --
  their verdicts unmoved. OUT, the tests that fail now: `testToSqlGenerationFirstDayOfWeek`, `testToSqlGenerationMonth`,
  and on DuckDB `testAdjustDateTranslationInMappingAndQuery`.
- **`{duckdb,h2}-accepted-roster.txt`.** `testToSqlGenerationFirstDayOfWeek` re-worded from
  `engine-golden-defect:firstDayOfWeek-h2-week-start ||| 2014-11-30` to
  `not-offered:engine-texts-not-written-for-tests(S467) ||| are not a user's to call` (A8, "B - hmm, okay": its failure
  message printed our SQL text, which is no longer written; the witness is the refusal sentence's opening, which the
  sentence's ruled ending leaves as it is).
- **`edge/corpus_{duckdb,h2}_host_judge-host.tsv`** (`bazel run //spec:update_edge_corpus`; DuckDB 98 lines out and 127
  in, H2 91 out and 112 in; the two `outcomes` files unmoved, `corpus()` SUCCESSFUL on both lanes). Every moved line is one of: build 1's SQL-text assert judged by its rows (its failure words, a carried side's run
  failure raised as itself, the row verdict lines where an equal text decided before; A2, "Okay fine then leave it as
  is"), build 1's ten newly passing (A1), build 3's refusals by name (the plan's sentence, S427's sentence; the
  user's "Okay we can delete the second PlanGen", S467, B13), the system-store limit (S470, "D fine"), and DuckDB's
  `testQualifierFunctionConsistencyWithDataTypeProperty`, its fourth assert failing (A7, "E - okay").
- **`rcorpus/door-parity-{duckdb,h2}.tsv` (re-pin 5, e666eec): the bodies no part explains ("beyond the style"), 36 ->
  54 on each lane** (listed at the pre-landing audit's word, 2026-12-04). The same 18 bodies are new on both lanes; none
  went. Each is a body the measure refused or skipped before its fix (6c156f02: it calls the corpus door's own entry)
  and plans now; each differs from the product's plan by a meaning legend-engine's edition writes (the type-checker's,
  L4; AGENTS.md's print rule, item 6), the door's first differing statement read on both lanes:
  - `trim`, legend-engine's (`trim(x)`) where the product writes Pure's (`trim(x, <every whitespace>)`): eleven --
    `mapping::sqlFunction::trim::testTriminNotSybaseASE`, and the ten chained-unions tests, `mapping::union::` and
    `mapping::union::extend::` each `testChainedUnionsWithAggregation`, `...WithAggregationWithAdditionalColumn`,
    `...WithMapAggregation`, `...WithMultipleAggregation`, `...WithMultipleAggregationWithAdditionalColumn` (a filter's
    `trim` in their union's aggregation).
  - `substring`, legend-engine's (`substr(x, 0, strpos(...))`, the start as written) where the product writes Pure's,
    its bounds held by a `CASE`: three -- `executionPlan::tests::testModelConnectionAgg`, `...DeepFunction`,
    `...MultipleAgg`.
  - `parseInteger`, legend-engine's plain `CAST(... AS BIGINT)` where the product writes Pure's checked parse: one --
    `mapping::sqlFunction::parseInteger::testToSQLStringParseIntegerinH2`.
  - a Float's `toString` mid-chain, legend-engine's plain cast to text (`CAST(revenue AS VARCHAR)`) where the product
    writes lite's spelling: one -- `aggregationAware::testRewrite::objectGroupBy::testRewriteSwitchToSalesTableWithQualifiedProperty`.
  - the join chain of a qualifier, from its first join on (the aliases shift: `t6` against `t10`, `t10` against `t18`):
    two -- `advanced::structure::testQualifierWithForkAndOrWithInlineWithOffset` and `...WithOffsetExplosion`. Their
    query projects `$p.firm->toOne().employeesByCityOrManager('Hoboken', 'Bla')`, a qualifier whose filter is an `||`
    of two `==`; which of those edition meanings moves the plan (`toOne`, or an equality written in place) was not
    read further (the findings hold the first difference alone).
  The other 36 a lane were held so in the pins before, by name.
