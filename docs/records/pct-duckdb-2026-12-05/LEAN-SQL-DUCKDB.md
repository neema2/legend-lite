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

*Amended by section 6 (the audit's S1 and S3): a bare column's check is the five-fold CASE form again, main's text;
the form below is a computed value's. Of this section's eight re-pinned rows, two had shrunk by less than 1%.*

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

*Amended by section 6 (the audit's M1 and M2): `ordersByOutputName()` and `AnsiSqlRenderer.byOutputName` are deleted;
DuckDB's dialect overrides `orderByKeys`, and writes a key by its name only where that name matches exactly one label
of the select, compared without regard to case.*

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


## 6. The independent audit and its fixes (2026-12-05)

The audit is filed beside this record, verbatim: `audit-lean-sql-duckdb.md`. Its verdict was "land after fixes". Each
finding, and what was done:

**M1, the one-seam guard.** The boolean `AnsiSqlRenderer#ordersByOutputName` was a new "what am I" method on a hook
type, so `OneSeamLedgerTest.theWhatAmIMethodsAreThePinnedOnes_shrinkOnly` would have failed in
`//compatibility/test-runner:guardrails`.
- The boolean and `byOutputName` are deleted. The base writes its ORDER BY keys through an overridable
  `AnsiSqlRenderer#orderByKeys(SqlWriter, SqlSelect)`, each key's expression as before, and `DuckDb` overrides it, as
  ClickHouse overrides `groupByKeys`.
- No method answering a boolean or an enumeration was added, and no pin of any guard moved.

**M2, a wrong row order.** DuckDB matches an ORDER BY name to a select's aliases without regard to case, quoted names
too, and of two that match it takes the last without an error. The branch's check of a name's uniqueness was
case-sensitive, so `project(~[name: x|$x.Name->toLower(), Name: x|$x.Name])->sort(~name)` answered B, C, a.
- `DuckDb#orderByKeys` writes a key by its projection's name only where that name matches exactly one label the select
  writes, compared without regard to case. It counts every alias, a column's own label, a star's columns and a
  per-key name.
- Where a label cannot be known (a star over a source that declares no columns, a computed value with no alias), every
  key keeps its expression.
- The reference is checked as written (`columnRef` against `aliasIdent`), the audit's first latent issue.
- Probed on 1.5.6: an unaliased column and a star's columns never enter DuckDB's alias map, so counting them only errs
  toward the expression.

**S1, the run-time cost.** The lambda form ran 40-55% slower per row than the CASE form over a column.
- A bare column's check is the CASE form again, the column read in each place, character for character main's text.
- The bind-once lambda form is kept for a computed value, where repeating the value costs evaluation and text.
- The flatten fold and the skipped second JSON cast are unchanged; the audit found them correct.

**S2, tests pinning the new paths.** Each runs its SQL on DuckDB and checks the rows, not only the text.
- `DuckDbValidityTest`:
  - the ORDER BY rewrite;
  - each refusal: the audit's pair (`-t.a AS C`, `t.c AS c`), with and without `DISTINCT`; `lower(Name) AS name` beside
    `Name AS Name`; a star's column alike but for case; a key no projection is; a key two projections share;
  - the variant check of a column (the CASE form) and of a computed value (the lambda form): the same answers and the
    same raised text;
  - `VARIANT_ELEMENTS(VARIANT_ELEMENTS(x))` folded, its rows equal to the database's own double check;
  - a value cast to JSON not cast again.
- `LowerRelationDuckDbTest` runs the realistic Pure query above through the whole pipeline.
- Against the branch's previous code these tests fail: the Pure query answered `b|B, c|C, a|a`, and the column's check
  was the lambda form.
- `DuckDbValidityTest`'s rows are each select's own `VALUES` source, the JSON cells cast to JSON as a JSON column's
  are. A first draft made its tables by JDBC writes, which moved the fixture write census
  (`SystemFixtureWriteCensusTest.theFixturesWritesAreBounded`) from the file's pinned 6 to 14; written as `VALUES`
  the file is at 6 again, and no pin moved.

**S3, the records.** Corrected here.
- Section 2's sentence "8 DuckDB rows shrank past the 1% re-pin threshold" was wrong. Two of the eight shrank by less
  than 1%: core `TypedProject` (-21 of 92,307, 0.02%) and core `TypedSerialize` (-294 of 29,529, 0.996%). The tool
  writes every row it measures, so it re-pinned them anyway.
- The guard runs the branch had skipped are run below.

### What the fixes moved

Re-pinned by `bazel run //core:update_lean_sql_baseline` and `bazel run //pct:update_ratchets`. Every changed statement
is a column's variant check back in the CASE form; statement dumps of both sets on both versions show no ORDER BY
rewrite lost to M2's count.

| Row | Main | This branch before the fixes | After the fixes |
|---|---|---|---|
| channel_a DuckDB `TypedSort` chars / plan / repeated | 18,064 / 124,877 / 6,200 | 8,848 / 115,656 / 749 | 8,938 / 115,746 / 667 |
| core DuckDB `TypedProject` chars / plan / repeated | 92,307 / 6,628,411 / 2,690 | 92,286 / 6,628,390 / 2,627 | 92,307 / 6,628,411 / 2,690 (main's) |
| core DuckDB `TypedSerialize` chars / plan / repeated | 29,529 / 455,144 / 1,515 | 29,235 / 454,850 / 1,335 | 29,293 / 454,908 / 1,376 |
| channel B `relation.judge.chars` / `.plan` | 1,176,728 / 21,334,376 | 1,162,064 / 21,319,611 | 1,162,154 / 21,319,701 |

The channel A rows are `testFlatten_LateralJoin_Nested_Extend` and `testFlatten_LateralJoin_Nested`, +45 characters
each. No row is above main's value in any column, and no non-DuckDB row moved.

### The final size against main

`core/src/test/resources/lean-sql/baseline.tsv`, every DuckDB row summed:

| Measure | Main | After the fixes | Change |
|---|---|---|---|
| Characters | 1,118,487 | 1,094,257 | -24,230 (-2.17%) |
| Plan JSON | 33,640,633 | 33,616,292 | -24,341 |
| Repeated | 94,740 | 79,158 | -15,582 |
| Statements, subselects, refused | 5,200 / 1,179 / 54 | the same | 0 |

Before the fixes the branch was at -24,399 characters, -24,510 plan JSON and -15,604 repeated. By set: channel A
-14,566 characters before the fixes and -14,476 after; core -9,833 before and -9,754 after.

### The corpus's size pins

CI on PR #150's head (86c06ae4) failed `//spec:lean_sql_corpus_duckdb`: the relational corpus's DuckDB families had
shrunk past the 1% re-pin threshold, and the branch had never re-pinned `spec/src/test/resources/rcorpus/lean-sql-baseline.tsv`,
so its pins were main's. Re-pinned on the final code by `bazel run //spec:update_lean_sql_corpus_duckdb`. The numbers
are the ones CI measured on 86c06ae4, so the audit's fixes moved none of them. Every moved row is a sort key written
by its projection's name (a `DISTINCT`'s or a group's sort):

| Family | Characters (main -> now) | Plan JSON | Repeated |
|---|---|---|---|
| `meta::pure::tds::tests::extensions` | 15,970 -> 15,760 | 299,594 -> 299,384 | 1,470 -> 1,225 |
| `meta::relational::tests::groupBy` | 14,053 -> 14,023 | 326,338 -> 326,308 | 480 -> 445 |
| `meta::relational::tests::mapping::distinct` | 6,203 -> 6,051 | 140,453 -> 140,301 | 0 |
| `meta::relational::tests::tds::distinct` | 999 -> 971 | 25,985 -> 25,957 | 32 -> 0 |
| `meta::relational::tests::tds::groupBy` | 7,804 -> 7,744 | 157,888 -> 157,828 | 509 -> 439 |
| `meta::relational::tests::tds::tdsRestrict` | 2,275 -> 2,268 | 59,617 -> 59,610 | 0 |

`tdsRestrict` shrank under 1% and is written because the tool writes every row it measures. The corpus's DuckDB
total: statements 2,302, subselects 3,066 and refused 167 unchanged; characters 2,274,437 -> 2,273,950 (-487); plan
JSON 24,157,842 -> 24,157,355; repeated 348,309 -> 347,927 (-382). No row is above main's, and no H2 row moved.

### Timing of a column's check

The audit's benchmark rerun on DuckDB 1.5.6, 2M rows, five interleaved runs (ms). The fixed form of a column's check is
main's text, which `LowerRelationDuckDbTest`'s golden pins:

| Query | Threads | CASE form (main, and after the fixes) | Lambda form (the branch before) | The audit's run of the old form |
|---|---|---|---|---|
| `sum(len(check(json_col)))` | 1 | 340-563 | 520-679 | 310-542 |
| The same over a VARCHAR column | 1 | 535-886 | 692-1,117 | 518-894 |
| `UNNEST(check(j))`, the flatten shape | 4 | 150-198 | 180-232 | 112-159 |
| `len(check(j))` | 4 | 121-154 | 161-231 | 108-141 |

- The CASE form's runs overlap the audit's runs of the old form on every query. Its text is main's, character for
  character, so what differs there is the run, not the SQL.
- On the same runs the lambda form's median is 41-57% above the CASE form's: 581 against 401, 1,035 against 658, 225
  against 160 and 195 against 137.
- A computed value keeps the lambda form: there the CASE form would compute the value five times.

### No verdict moved

The dialect code is the same from the first fix commit on; the commits after it change tests and pins only. Each
lane below is an exact gate: it passes only if every verdict is the one its ledger or roster pins.

| Check | Result |
|---|---|
| `//compatibility/test-runner:guardrails` | passed. `OneSeamLedgerTest` passed from the first run (M1). The first draft of the tests failed `SystemFixtureWriteCensusTest` (see S2), and the run after the `VALUES` rewrite passed |
| `//core:guardrails`, `//core:census` | passed |
| `//core:lean_sql_baseline_test` | passed, after the re-pin and again on the final commit |
| `//spec:lean_sql_corpus_duckdb` | failed before its re-pin, as on CI; passed after it |
| `//spec:corpus_duckdb` | passed on the final code: `corpus_duckdb_verdict` and the three passes' tests, its rosters unchanged |
| `//pct:pct_duckdb`'s five suites, `pct_discipline`, `pct_route_audience_test`, `pct_route_print_test` | passed: every expected failure fails with its pinned text, and every other case passes |
| Channel B, legend-pure's edition: the five suites, `pct_channel_b_ledger_test`, `pct_channel_b_twice_guard_test` | passed: every row of `channelb/ledger.tsv` for the lane, exact |
| Channel B, lite's edition: `pct_channel_b_lite_*`, the five suites | passed: lane `duckdb-lite`'s rows, exact |
| `//core:core_tests`: its 23 targets, the 22 packages and the root package's own, among them `exec`, `planner`, `resolver`, `server` and `root` (S3's list) | passed |
| `//core:edge_tests`: `core_edge_tests`, `//compatibility/test-runner:tests` and `tests_as_legend_engine` | passed |

Not run here: `//gates:local` as one target (its parts this change can reach are above; CI on the pull request runs it).
Not filed: an after-state `lean-sql-per-case.tsv`. That file is channel A's capture before this work, and the
after-state is in the pin files the size guards read: core's `lean-sql/baseline.tsv`, channel B's `ratchets.tsv` and
the corpus's `rcorpus/lean-sql-baseline.tsv`.
