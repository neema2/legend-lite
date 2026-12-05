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

## 2. Group 1 bound: `toMany(@Variant)`'s check (`DuckDb.variantElements`)

**The form.** The value is written once, as the one element of a list, and read by a lambda's name:
`list_extract(list_transform([CAST(v AS JSON)], __vj -> CASE WHEN json_type(__vj) = 'ARRAY' THEN ... END), 1)`.

**Why a lambda rather than the other two forms.**
- A lambda reads no row, so the bound value can be a column, a lateral's value or a nested check, and no
  correlation is needed.
- A one-row derived table would be a correlated subquery inside an `UNNEST` in a `LATERAL`.
- The row source's own column does not exist here: the value is computed.

**Probed on DuckDB 1.5.6** (the product's JDBC driver) against the five-fold form:
- **The same answers, type (`JSON[]`) and raised text** for arrays, nested arrays, JSON null, SQL NULL, an empty
  array, an object and a number, over a lateral's column.
- **Size:** two nested levels went from 2,210 to 632 characters.

| Measure | Before | After |
|---|---|---|
| Channel A, legend-pure's edition | 915,100 characters | 903,436 (**-11,664**, -1.27%) |
| Channel A, lite's edition | 882,430 | 870,766 (**-11,664**, -1.32%) |
| Statements | 2,599 / 2,547 | unchanged |
| Cases changed | | 4, every one smaller: `testFlatten_LateralJoin_Nested_Extend` -3,792, `testFlatten_LateralJoin_Nested` -3,276, `testFlatten_Variant_Map` -2,490, `testFlatten_Variant_Array` -2,106 |
| `//core:lean_sql_baseline_test` | | 8 DuckDB rows shrank past the 1% re-pin threshold, re-pinned; no row grew (channel_a `TypedCollectionRelation` 6,098 -> 1,502, `TypedSort` 18,064 -> 10,996; core `TypedPivot` 25,064 -> 21,668, `TypedSort` 70,912 -> 68,704, `TypedFold`, `TypedProject`, `TypedSelect`, `TypedSerialize`) |
| `//core:cast_case_census_test` | | passed |

**Verdicts: none moved.**
- `//pct:pct_duckdb` and `//pct:pct_duckdb_lite`: green, so every expected failure still fails with its pinned text
  and every other case passes.
- Channel B's five legend-pure-edition suites: every `[chB]` status line identical to the baseline's.
- `//spec:corpus_duckdb`: verdict passed, its rosters unchanged.
- `//core:core_tests_lowering` and `//core:core_tests_sql`: passed, with `LowerRelationDuckDbTest`'s golden
  following the form.

**Timings** (this commit, the SQL capture on):
- channel A 173 s, lite's channel A 151 s;
- channel B's five suites 48 s (two at a time);
- the corpus's host pass and verdict 109 s.

## 3. What is left, and why it stops here

After group 1 about 22,500 characters (2.5%) of repetition remain in legend-pure's edition, and most of it is not
the dialect's.
- **The instance's JSON text (9,108).** Its repeat is the same per-element printing lambda written for each side of
  the comparison: one function applied to two values. Binding a value does not remove it; it goes with the
  comparison by text itself (the one-equality program).
- **The property null guards (2,798) and a tagged mixed list's slots (2,614).** These are written by the
  database-neutral lowering (`CanonicalRenderSql`, `TaggedLists`). Binding there needs a binding node in the SQL tree
  that every dialect writes, a design for all databases, so it is not a DuckDB slice.
- **The repeated window specification (1,177).** This is DuckDB's own, and the `WINDOW` clause names it once; it is
  small.
- **The rest:** under 1,000 characters a group.

## 4. Group 1b: the SQL written by hand first, then reached

**The target, written by hand from the Pure.** `$x.payload->toMany(@Variant)->flatten(~c)` is one array check of
the value, raising Pure's error otherwise, and its elements as rows. Written by hand on DuckDB 1.5.6, it returned the
same rows as the generated SQL (30 and 2) in:
- `testFlatten_LateralJoin_Nested`: 1,496 characters against 2,130;
- `testFlatten_Variant_Map`: 365 against 676.

Two gaps stood between them, and both are closed in `DuckDb.variantElements`:
1. **The check was written twice.** `CollectionRelations.flatten` takes the elements of its input, and here the
   input was already `toMany(@Variant)`. So the list was cast back to JSON and checked again, a check that cannot
   fail: the inner check is a `JSON[]` or NULL, which as JSON is an array or NULL, whose elements are the same list.
   - It is folded in the dialect, where the equality is DuckDB's fact (probed: nested equals single for every input,
     including the raised text).
   - The lowering would be the cleaner home for every database, once each dialect's elements-of-elements is checked
     the same way.
2. **A value already cast to JSON was cast again.** DuckDB's `CAST(... AS JSON)` passes JSON through untouched.

**Measured.**

| Measure | Baseline | After 1 | After 1b |
|---|---|---|---|
| Channel A, legend-pure's edition | 915,100 | 903,436 | **901,626** (-13,474, -1.47%) |
| Channel A, lite's edition | 882,430 | 870,766 | **868,956** (-13,474, -1.53%) |
| `testFlatten_LateralJoin_Nested_Extend` | 7,736 | 3,944 | 3,350 |
| `testFlatten_LateralJoin_Nested` | 5,406 | 2,130 | 1,536 (the hand-written 1,496) |
| `testFlatten_Variant_Map` | 3,166 | 676 | **365 = the hand-written SQL, character for character** |
| `testFlatten_Variant_Array` | 2,766 | 660 | 349 |

- **Statements:** unchanged.
- **Size guard (`lean_sql_baseline`):** DuckDB rows shrank again, none grew; re-pinned in its own commit. Channel A's
  `TypedCollectionRelation` is now 880 characters (6,098 at the baseline) with 0 repeated.
- **Verdicts: none moved.** Channel A in both editions is green; channel B's five suites have identical `[chB]` lines;
  the corpus verdict passed; the core's lowering and SQL tests passed; the cast census passed.
- **Timings:** channel A 147 s, lite 152 s, channel B 42 s, corpus 115 s.

**What still separates the nested statement from the hand-written one:** its line breaks, and a `CAST(... AS JSON)`
around a value that is JSON already (a JSON column, a `->` result). That is about 30 characters, and knowing the value
is JSON needs its SQL type at the dialect (`storedVariant` reads it for stored columns alone today).

## 5. Group 2: ORDER BY a select's own projection by its name

**The waste.** A sort over an extended column wrote that column's whole expression again in `ORDER BY`. In
`testFlatten_LateralJoin_Nested_Extend` that was 958 characters: the filter, `at(0)` and both checks a second time.
The sort keys already carry their output name (`SqlSelect.SortKey.outputName`); the renderer wrote the resolved
expression.

**The fix: name a key that IS a projection, where the dialect allows it.**
- `AnsiSqlRenderer.byOutputName` writes such a key by the projection's name when two things hold:
  - the key is exactly one of the same select's projections, not a column already, and shared with no other
    projection;
  - the dialect orders by output names (`ordersByOutputName()`, off by default).
- **DuckDB opts in, probed on 1.5.6:**
  - the output name wins over an input column of the same name (`SELECT -t.a AS a ... ORDER BY a` orders by `-a`);
  - a `DISTINCT` select, an aggregate's name and a quoted name order alike.
- **Other databases stay as they were.** Each can opt in with one method once its lane shows the same; MariaDB
  writes a key inside expressions (`(x IS NULL)`), so it needs its own look.

The `at`/`toOne` repeat is not done here. Binding it after the fact in DuckDB's dialect would mean guessing repeats by
size and by which nodes to avoid: a workaround for the binding node the SQL tree lacks, not a fix. It waits for that
node (section 3).

**Measured.**

| Measure | Baseline | After 1b | After 2 |
|---|---|---|---|
| Channel A, legend-pure's edition | 915,100 | 901,626 | **900,573** (-14,527, -1.59%) |
| Channel A, lite's edition | 882,430 | 868,956 | **867,864** (-14,566, -1.65%) |
| `testFlatten_LateralJoin_Nested_Extend` | 7,736 | 3,350 | **2,390** (the hand-written 1,924 adds the `at` bind) |
| `testMixedSortNoComparator` | | | -93 and -132 |

- **Statements:** unchanged.
- **Size guard (`lean_sql_baseline`):** shrinks only, re-pinned in its own commit. Channel A `TypedSort` 9,808 ->
  8,848; core `TypedSort` 68,407 -> 67,407, `sort` 3,022 -> 2,314, and `TypedFrom`, `TypedLimit`, `TypedWrite`.

**Verdicts: none moved.**
- Channel A in both editions: green.
- Channel B's five suites: identical `[chB]` lines.
- The corpus verdict: passed.
- `//core:core_tests_lowering`, `core_tests_sql` and `core_tests_integration`: passed.
- The cast census: passed.

**Timings (SQL capture on):** channel A 197 s, lite 175 s, channel B 47 s, corpus 133 s. Within this container's run
to run spread (channel A was 147 s to 173 s on the two runs before), not a measured slowdown.
