# Which of the four DuckDB differences moved with batch A

Each test was run alone, `bazel run //spec:corpus_one -- duckdb <fqn>`, at `0784e1c79` (head of
`claude/one-edition-l4-z7trsb`, batch A's base) and at the base `6e8cd3b0`. The committed DuckDB rosters are identical
at both commits. At the base, each lone run gives the same outcome and message as the full lane. Each run's log is in
`moved-with-batch-a/`. (`corpus_one`'s exit code is 1 whenever the test's outcome disagrees with the committed roster,
so it is 1 even for a pass that the roster lists as a failure.)

| Test | committed roster | at 0784e1c79 | at 6e8cd3b0 (base) | moved with batch A? |
|---|---|---|---|---|
| `mapping::sqlFunction::testAdjustDateTranslationInMappingAndQuery` | pass (unordered-chain) | PASS (unordered-chain) | **FAIL**: `NotImplementedException: toSQLString over a database argument whose type is not statically readable (an enumeration's value, or a connection that names its type)` | **YES: a regression of batch A** |
| `projection::qualifier::testQualifierFunctionConsistencyWithDataTypeProperty` | pass | FAIL: `AssertFailed: expected: "SELECT t1.eventType AS tradeDateEventTypeFROM ...", actual: "SELECT t1.eventType AS tradeDateEventTypeInlinedFROM ..."` | FAIL, the same message | no: already failing at batch A's base (the roster was stale) |
| `map::testSubAggregationMultiLevelJoinString` | fail | PASS | PASS | no: already passing (stale roster) |
| `mapping::sqlFunction::base64::testBase64H2` | fail | PASS | PASS | no: already passing (stale roster) |

On H2, `testAdjustDateTranslationInMappingAndQuery` is in the committed fail roster with the same message at the base.
Whether it passed on H2 at 0784e1c79 was not measured.
