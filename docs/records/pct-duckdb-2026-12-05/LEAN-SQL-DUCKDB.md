# Lean SQL on DuckDB: binding a repeated expression once (2026-12-05)

On `claude/lean-sql-duckdb-f4703r` (from `claude/c07-wip-z7trsb`, equal to main in code). The orchestrator's task of
2026-12-05, on the user's word ("Shouldn't we tackle the repeated sql since that is product"). The research is
`docs/records/database-recheck-2026-11-26/START_HERE.md` sections 3 to 6; its rules of a slice bind this work (rule 3:
nothing outside a dialect names a database).

## 1. Every expression written more than once in one statement, channel A on DuckDB

**Source.** Channel A's SQL as captured for `BASELINE.md`, every line of every statement:
- legend-pure's edition: 2,599 statements, 915,576 characters;
- lite's edition: 2,547 statements, 882,906 characters.

**The measure: what binding would save.** Each statement's largest repeated expression (a balanced call, parenthesis or
`CASE ... END` of 25 characters or more) is replaced by a name, again and again until nothing repeats. What that saves
is what binding every repeat once would save. Not counted as repeats:
- identical rows of a test's own input table (`FROM (VALUES ...)`, data);
- text holding a bound parameter (`?`; a pivot's columns look alike but each binds a different value).

**Total: 34,164 characters (3.7%) in legend-pure's edition, 31,305 (3.5%) in lite's.**
`BASELINE.md`'s 15.9% counted every character inside any repeated 100-character window: the first copy too, and rows of
data that happen to be equal. It overstated what binding can remove; the number above is the one to judge by.

| Group | Written by | legend-pure's edition | lite's edition | Cases (three) |
|---|---|---|---|---|
| variant ARRAY check (DuckDb.variantElements) | `sql/dialect/DuckDb.java:1266-1281` (`variantElements`): writes its input five times | 12,346 | 12,346 | `testFlatten_LateralJoin_Nested_Extend`, `testFlatten_LateralJoin_Nested`, `testFlatten_Variant_Map` |
| instance printed to JSON text (equality by text) | `lowering/CanonicalRenderSql.java` (the instance's canonical JSON, lines 170-380), compared as text by the equality lowering | 9,108 | 7,452 | `testEqualNonPrimitive` |
| null guard around a struct property (CASE WHEN p IS NULL THEN NULL ELSE f(p)) | `lowering/CanonicalRenderSql.java` (each property's `CASE WHEN p IS NULL THEN NULL ELSE ... END`, e.g. lines 86, 110, 177, 240) | 2,798 | 2,124 | `testEqualNonPrimitive`, `testEqualVarIdentity`, `testContainsNonPrimitive` |
| literal list repeated (tagged mixed lists) | `lowering/TaggedLists.java` (a mixed list's tag and slot lists read per branch) | 2,614 | 2,614 | `testRemoveDuplicatesPrimitiveStandardFunctionExplicit`, `testRemoveDuplicatesByPrimitive`, `testRemoveDuplicatesPrimitiveNonStandardFunction` |
| other: CAST( | (not traced) | 1,929 | 1,929 | `testEqualNonPrimitive`, `testPercentile`, `testFlatten_LateralJoin_Nested_Extend` |
| window spec / windowed aggregate repeated | the percentile and OLAP window lowering (`LIST(...) OVER`, `COUNT(...) OVER` and the frame written per use) | 1,177 | 1,177 | `testPercentile_Relation_Window`, `testOLAPAggWithPartitionAndOrderUnboundedWindowMultipleColumns`, `testOLAPAggWithPartitionAndOrderUnboundedWindowMultipleColumns_MultipleExpressions` |
| typed NULL of an instance's struct type | the instance literal's typed NULL per absent property (`CAST(NULL AS STRUCT(...))`) | 1,124 | 958 | `testContainsNonPrimitive`, `testMapInstance` |
| literal cast repeated | a literal's cast written per use (`CAST(DATE ... AS TIMESTAMP)` in a mixed list's `list_position`) | 772 | 601 | `testMax_DateArray`, `testGreatest_Date`, `testMin_DateArray` |
| other: date_diff( | (not traced) | 484 | 484 | `testFormatDate` |
| other: concat( | (not traced) | 366 | 366 | `testMixColumnNamesRenameExtend`, `test_Extend_Sort_Extend_Select`, `test_Extend_Sort_Project` |
| computed list repeated (toOne/at size check, filters) | `at`/`toOne`'s bounds check (`0 >= len(xs) ... list_extract(xs, 1)`) | 349 | 349 | `testAtOtherScenario`, `testPercentile`, `testAtError` |
| other: epoch_ms( | (not traced) | 210 | 210 | `testDateDiffWithDifferentTimeZones`, `testDateDiffMinutes`, `testDateDiffHours` |
| instance literal read twice | (not traced) | 169 | 0 | `testComplexClassToString` |
| other: coalesce( | (not traced) | 165 | 165 | `testVariantColumn_distinct_removeDuplicates` |
| other: ( | (not traced) | 120 | 120 | `testDateDiffWeeks` |
| other: CASE | (not traced) | 105 | 141 | `testRemoveDuplicatesByPrimitive` |
| other: STRUCT( | (not traced) | 98 | 98 | `testAssignNewInstance` |
| other: lpad( | (not traced) | 59 | 0 | `testFormatIntegerWithZeroPadding` |
| other: strpos( | (not traced) | 50 | 50 | `testFromIndex` |
| other: STRING_AGG( | (not traced) | 41 | 41 | `testJoinStrings_GroupBy_ForcingSubSelect` |
| other: to_base | (not traced) | 36 | 36 | `testDecodeBase64RoundTrip` |
| other: list_append( | (not traced) | 26 | 26 | `testFoldCollectionAccumulator` |
| other: greatest( | (not traced) | 18 | 18 | `testVariantColumn_slice` |

The two instance groups (the JSON text and its null guards) are one writer, the lowering's canonical JSON of an
instance. That writer is database-neutral: binding there needs a binding node in the SQL tree that every dialect writes,
which the tree does not have today. The variant check is DuckDB's own dialect method, and it is the largest group, so it
is bound first.
