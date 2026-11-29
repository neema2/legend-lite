# H2 lists as ARRAY: scope (read-only research, 2026-11-29, worktree /home/user/ll-p1 @ 80d865a20)

H2 version: `com.h2database:h2:2.5.252` (tools/deps/jars_table.bzl:43; 2.1.214 at :52 is the engine's reference jar).
Every H2 behaviour marked **measured** below was run on the 2.5.252 jar from the Bazel cache in an in-memory database
(scripts under `/tmp/claude-0/-home-user-legend-lite/37e604d0-f16d-5c80-a65e-84a7c2121e8e/scratchpad/h2probe/q*.sql`, `J.java`).
No tracked file was edited and Bazel was not run.

## 0. Conclusion

You cannot copy Postgres's arms, and the reason is not lambdas. **H2 2.5.252 has no correlated table function and no
LATERAL** (measured). `UNNEST(t.xs)`, `SYSTEM_RANGE(1, CARDINALITY(t.xs))`, `TABLE(e INT = t.xs)`, `JOIN UNNEST(t1.xs)`
and a derived table that reads the outer row all fail with `Column "T.XS" not found`. `LATERAL (...)` fails with
`Function "LATERAL" not found`. Every Postgres arm is built on `unnest((SELECT xs)) WITH ORDINALITY` in a correlated
subquery, so none can be used as written.

There is a shape that works, measured, for filter, transform, exists, forAll, the reductions, sort, distinct, find and
nested lists. It is an **index walk over a constant range**:

```sql
ARRAY(SELECT <body, the element read as xs[__n.X]>
      FROM SYSTEM_RANGE(1, 65536) __n
      WHERE __n.X <= CAST(COALESCE(CARDINALITY(xs), 0) AS BIGINT) [AND <pred>]
      ORDER BY __n.X)
```

The bound must be BIGINT and never NULL. A plain `__n.X <= CARDINALITY(xs)`, or a NULL bound, raises H2's own internal
error `General error: "java.lang.RuntimeException: Unexpected code path"` (measured, several forms). Written
`<= CAST(COALESCE(...) AS BIGINT)`, the range is cut by its index: 1000 rows of 3-element lists took 5-19 ms. Without
the index cut it is a 65,536-row scan per row: 3.1 s for 1000 rows. A projection's explode is a plain (non-lateral)
join, `FROM t JOIN SYSTEM_RANGE(1, 65536) __n ON __n.X <= CAST(COALESCE(CARDINALITY(t.xs),0) AS BIGINT)`, and LEFT JOIN
keeps a row for an empty list (measured).

65,536 is H2's documented array limit: the cardinality is "from 0 to 65536 elements" (datatypes.html, ARRAY). So the
range covers every array H2 can hold.

The carrier flip from JSON text to `T ARRAY` is cheap on the read side. `JdbcDecode.array` already decodes a
`java.sql.Array` element by element (core/src/main/java/com/legend/exec/JdbcDecode.java:481-492). The work is in
H2.java (about 15 hooks) plus one decoder change if structs become ROW. Structs can instead stay JSON inside a
`JSON ARRAY`, which is the Postgres pattern, measured: `CAST(ARRAY[JSON_OBJECT('a':1)] AS JSON ARRAY)`, `(xs[2])."a"`.

## 1. What H2 refuses today for a list operation

H2's `call()` routes the list functions to the base hooks, which it does not override
(core/src/main/java/com/legend/sql/dialect/H2.java:712-723). So every refusal is the base renderer's
(core/src/main/java/com/legend/sql/dialect/AnsiSqlRenderer.java).

| Instruction (MIR / SqlFn) | Refusal text | Site |
|---|---|---|
| LIST_FILTER, LIST_TRANSFORM, LIST_CONCAT, LIST_GET, LIST_AT, LIST_POSITION, LIST_ZIP, LIST_DISTINCT, LIST_APPEND, LIST_SUM/MIN/MAX/AVG/MEDIAN/MODE, LIST_SORT(_DESC), LIST_TAIL, LIST_INIT, RANGE_FN, LIST_PRODUCT, LIST_REDUCE, LIST_SLICE, REPEAT_VALUE, LIST_BOOL_AND/OR, LIST_REVERSE, TYPEOF | `<FN> reached a dialect without a list encoding` | Ansi:1705 (`listCall`); routed at H2:712-715 |
| LIST_EXISTS | `collection exists reached a dialect without a list-predicate encoding` | Ansi:1686; H2:716 |
| LIST_FOR_ALL | `collection forAll reached a dialect without a list-predicate encoding` | Ansi:1699; H2:717 |
| ALL_DISTINCT (isDistinct) | `collection isDistinct reached a dialect without a list encoding` | Ansi:1693 |
| UNNEST (projection explode) | `UNNEST reached a dialect without an unnest placement` | Ansi:1715 |
| SqlExpr.Membership (in/contains over a computed list) | `collection membership reached a dialect without a list encoding [collection: …]` | Ansi:1110 |
| SqlExpr.ReduceCollection (STDDEV_*, VAR_*, STRING_AGG, QUANTILE_CONT over a list) | `collection reduction '<FN>' reached a dialect without a list encoding` | Ansi:1122 |
| SqlExpr.FoldCall | `fold reached a dialect without a fold encoding` | Ansi:1677 |
| SqlExpr.CheckedDefects / CheckedChildValue | `… reached a dialect without list lambdas` | Ansi:1040-1043 |
| SqlExpr.Lambda (bare) | `a lambda reached a dialect without lambda support` | Ansi:1736 |
| Struct type (a list of objects cast/typed) | `a STRUCT type reached a dialect without struct support` | H2:137 |
| MAP_EMPTY | `an empty map reached H2, which has no map type` | H2:819 |
| a list-typed plan parameter | `plan parameter '…' …` (Array arm) | Ansi:2415 |
| an ARRAY store column (DDL) | `DdlSpelling.unspelled(ARRAY)` | H2:496 |

**A trap that is not a refusal.** H2.call() spells several list and map functions with DuckDB's names: `flatten`
(H2:736), `map`, `map_from_entries`, `map_extract`, `map_keys`, `map_values`, `map_concat` (H2:756-761),
`regexp_extract_all` and `string_split`. H2 has none of these. They fail at run as an H2 "function not found", not as
a named `DialectCapability`, which is against invariant 4. Count them with the gap.

### How many baseline comparisons each one costs

`tools/equality-measure/positions-baseline.tsv` records the place and the class of the refusal, never its message. So
the cost cannot be split by instruction from the baseline alone. Getting that split needs a run of
`//core:equality_measure --positions` and reading the message column of `positions.tsv`; the brief forbade Bazel. The
counts below are measured from the TSV. The instruction attribution is read from the comparisons' text and the places'
Pure.

- 7,154 H2 lines; 2,303 distinct H2 comparisons; 2,188 of them have at least one `DialectCapability` (2,200 lines).
  DuckDB has 655. **1,641 comparisons are refused on H2 and not on DuckDB** (values 872, functions 769).
- **Places H2 cannot answer even for `1 == 1`** are left out of every per-comparison line. They are pinned as
  `(a place left out)`:
  - values matrix (1,860 comparisons asked): kept-in-map (`[1]->map(..)->at(0)`: LIST_TRANSFORM, LIST_AT), list-exists
    (LIST_EXISTS), list-forAll (LIST_FOR_ALL), reads-element (LIST_FILTER inside LIST_TRANSFORM).
  - functions matrix (1,452 asked): contains-computed and in-inside-a-list-function (Membership), indexOf
    (LIST_POSITION), removeDuplicates, distinct, removeDuplicatesBy and removeDuplicates-by-a-function (LIST_DISTINCT /
    ordered dedup), isDistinct (ALL_DISTINCT), union (LIST_CONCAT + distinct), map-keys-are-one (maps).
  - So up to 4 × 1,860 + 10 × 1,452 place-answers are invisible, on top of the lines.
- **Comparisons refused in every place** (603 of the 1,641): the sides are themselves lists.
  - 315 are pure lists (`[..]->filter(..)`, `->toOne()` over a filter, nested lists): LIST_FILTER, LIST_TRANSFORM,
    LIST_GET/AT.
  - 227 are maps (`newMap`, H2 has no map type).
  - 61 are pairs, or pairs in lists (struct elements).
- **Per place, among the 1,653 H2-only refusing lines:** function-any 800 (an `Any[*]` comparison: runtime-typed,
  mixed lists), map-key-found 756 (maps), the statement/not/if/and/or/list-filter/table places 605 each (the 603 above),
  hasSameElements 572, contains / in-of-two / not-contains 418, in 384, eq 288, the assert places 110-652.

## 2. How H2 could render each one, against Postgres

`P` is core/src/main/java/com/legend/sql/dialect/Postgres.java. `xs` is the list expression. `E(i)` is
`xs[__n.X]`, and the lambda's parameter is rewritten to `E(i)` in its body (as `P.structFields`, P:605-624, rewrites a
body). `RANGE` is
`SYSTEM_RANGE(1, 65536) __n WHERE __n.X <= CAST(COALESCE(CARDINALITY(xs), 0) AS BIGINT)`. Everything below is
measured unless marked otherwise.

| Instruction | H2 2.5.252 shape | Postgres today | Reuse |
|---|---|---|---|
| array literal | `CAST(ARRAY[e1, …] AS T ARRAY)`; empty `CAST(ARRAY[] AS T ARRAY)` | `CAST(ARRAY[..] AS T[])` P:1247 `arrayLiteral` | small change (`arrayTypeName` → `element + " ARRAY"`, Ansi:2181) |
| LIST (aggregate) | `ARRAY_AGG(x ORDER BY k NULLS …)`; zero rows → NULL, as DuckDB's list(). Works ordered inside a derived table, which JSON_ARRAYAGG cannot do (H2:1225-1240) | `array_agg` | own, trivial (H2:1150) |
| LIST_LENGTH | `CARDINALITY(xs)` (already, H2:1472) | `cardinality` P:1021 | as is |
| LIST_FILTER | `CASE WHEN xs IS NULL THEN NULL ELSE ARRAY(SELECT E FROM RANGE AND <body[E]> ORDER BY __n.X) END` | `overElements` P:666-679 over `unnest … WITH ORDINALITY` | same structure, own element source: factor `elementsFrom` (P:594-602) into a hook |
| LIST_TRANSFORM | same, `SELECT <body[E]>`, no predicate | P:1012 `listTransform` | same |
| LIST_EXISTS / FOR_ALL | `EXISTS(SELECT 1 FROM RANGE AND <body>)`; `NOT EXISTS(SELECT 1 FROM RANGE AND NOT COALESCE(<body>, FALSE))`. Or P's `COALESCE((SELECT BOOL_OR(body) …), FALSE)`: H2 has BOOL_OR and BOOL_AND | P:1182-1201 `listPredicate` | same, own source. A NULL body needs the three-valued rule P uses (bool_and over NULL); EXISTS/NOT EXISTS changes it, so keep BOOL_AND/BOOL_OR to match P |
| ALL_DISTINCT | `COALESCE((SELECT COUNT(*) = COUNT(DISTINCT E) FROM RANGE), TRUE)` | P:1206 | same, own source |
| Membership | `CASE WHEN xs IS NULL THEN NULL ELSE ARRAY_CONTAINS(xs, v) END`. ARRAY_CONTAINS is null-safe: `ARRAY_CONTAINS([5,NULL], NULL)` = TRUE, as P's `array_position … IS NOT DISTINCT` | P:1215 | small change (one function) |
| LIST_GET / LIST_AT | `CASE WHEN <i in 1..CARDINALITY(xs)> THEN xs[i] END`. H2 **raises** out of range: `Array element error: "9", expected "1..3"`. A negative index from the end needs `CARDINALITY(xs)+1+i` | P:721-731 | own guard; same semantics |
| LIST_POSITION | `(SELECT MIN(__n.X) FROM RANGE AND E IS NOT DISTINCT FROM v)` (no ARRAY_POSITION in H2 2.5) | `array_position` P:733 | own |
| LIST_CONCAT / APPEND | `xs || ys`, `xs || ARRAY[v]`; NULL on a NULL side (P's `||` treats NULL as empty: needs `COALESCE(xs, ARRAY[])`) | P:719, 740 | small change |
| LIST_SLICE / TAIL / INIT | `ARRAY_SLICE(xs, a, b)` answers NULL out of bounds ("Returns NULL … if an index is out of bounds", functions.html), where DuckDB clamps: clamp a and b to `1..CARDINALITY`; INIT `TRIM_ARRAY(xs, 1)`, which "Throws exception if second parameter is … larger than number of elements": guard the empty case | P:749-753 | own |
| LIST_SORT / SORT_DESC / REVERSE | `ARRAY(SELECT E FROM RANGE ORDER BY E [DESC] NULLS …, __n.X)` | `overElements` P:743-747 | same, own source |
| LIST_DISTINCT (ordered) | `ARRAY(SELECT E FROM RANGE GROUP BY E ORDER BY MIN(__n.X))` (DISTINCT ON refuses the ORDER BY) | P:736 | own |
| LIST_SUM/MIN/MAX/AVG/MEDIAN/MODE/BOOL_*, ReduceCollection | `(SELECT <agg>(E) FROM RANGE)`; H2 has MEDIAN, `MODE(v ORDER BY …)`, PERCENTILE_CONT, STDDEV_*, VAR_*, STRING_AGG, BOOL_AND/OR | P:754-764 `overReduce`, P:1225 | same, own source; aggregate spellings from H2's `reducer` |
| UNNEST (projection) | the select's FROM gains `JOIN SYSTEM_RANGE(1,65536) __n ON __n.X <= CAST(COALESCE(CARDINALITY(xs),0) AS BIGINT)` (LEFT JOIN to keep empty rows), the column `xs[__n.X]`, the order key `__n.X`. A FROM rewrite (a SqlRewriter pass like `LateralExplodeToUnion`), **not** a projection hook | P:1260 `unnest(...)` in the select list | own, structural (pass) |
| FoldCall | **no shape found.** P needs `WITH RECURSIVE … CROSS JOIN LATERAL` (P:1273-1289). A recursive CTE cannot read the outer row in H2 (no correlation into a derived table, measured), and a top-level recursive CTE over 65,536 rows took 14 s for 1000 rows | P:1273 | cannot, except a literal list (already folded) |
| LIST_REDUCE, LIST_ZIP, LIST_PRODUCT, RANGE_FN, REPEAT_VALUE | ZIP: `ARRAY(SELECT ROW(xs[n], ys[n]) FROM SYSTEM_RANGE … <= GREATEST(card…))`; RANGE: `ARRAY(SELECT X FROM SYSTEM_RANGE(a, b))` only with literal bounds (correlated bounds fail); REDUCE: like fold, none | P:1033 (reduce), P:1034 (zip/product refused on P too) | own; REDUCE cannot |
| Nested lists | `INTEGER ARRAY ARRAY`, `ARRAY(SELECT ARRAY(SELECT xs[a][b] …) …)`: measured `[[10,20],[30]]` | P holds inner lists as jsonb, P:525-575 | H2 does better than P (native nesting) |
| Lists of objects (Struct) | either `JSON ARRAY` of `JSON_OBJECT` (the read is `(xs[i])."f"`, already H2's `structGet`) or `ROW(...) ARRAY` | P: `JSONB[]` | JSON ARRAY = P's pattern, no decoder change |
| CheckedDefects / CheckedChildValue | same index walk (lambda bodies) | DuckDB only? (unverified) | own, later |

## 3. What cannot be done on H2, and why

- **Correlated table functions and LATERAL** (the root cause). The documentation does not say: grammar.html's table
  expression lists "a table name, a parenthesized query, UNNEST, a table function, or a data change delta table", and
  LATERAL is never mentioned. Measured: `JOIN UNNEST(t1.xs)` gives `Column "T1.XS" not found`; `LATERAL (…)` gives
  `Function "LATERAL" not found`. lite's own note agrees: "H2: no native lists, no correlated explosion (the ONLY probed
  backend without it)" (H2:229).
- **fold / LIST_REDUCE over a computed list.** It needs iteration that carries state per outer row: recursion
  correlated to the row. There is no correlation into a CTE or a derived table (measured). Only literal lists, which
  are already folded at planning.
- **RANGE_FN / REPEAT_VALUE with bounds read from a row.** `SYSTEM_RANGE(1, CARDINALITY(t.xs))` fails (correlated
  argument). A filtered constant range works: `SELECT X FROM SYSTEM_RANGE(1, 65536) WHERE X BETWEEN a AND b`, cut by
  index (designed, not measured with row bounds). The count is capped at 65,536.
- **Maps.** H2 has no MAP type (H2:819). A map can be carried as an array of entries, as Postgres does (P:386,
  `JSONB[]`): `ROW(K, V) ARRAY` or `JSON ARRAY`. This is design work, not a renderer arm. It is 227 + 756 refusals.
- **Mixed element types in one array.** `ARRAY[1, 'a']` gives `Data conversion error converting "a"` (measured; "The
  base type sets the element type", datatypes.html). That is no blocker: lite's mixed list is a `TaggedList` whose
  channels are each one type (core/src/main/java/com/legend/sql/SqlExpr.java:215-227), so each channel is one ARRAY.
- **ARRAY_AGG over an empty set is NULL** ("If no rows are selected, the result is NULL", functions-aggregate.html),
  as DuckDB's list(). `ARRAY(query)` over no rows is `[]` (measured). Choose the one that matches DuckDB's answer per
  operation: list_filter over [] is [], over NULL is NULL (hence the CASE).

## 4. The carrier change: where "H2 holds a list as JSON text" is decided

The lowering is dialect-free here: it emits `SqlType.Array` and the LIST_* calls. The JSON choice is made only in the
H2 dialect and is read in exec.

| Where | What it does now | Would change to |
|---|---|---|
| H2.java:229-231 `CAPS = (false,false,false,false)` | `nativeLists=false` keeps CarrierStrategies' rewrites on: FULL OUTER emulation, AS-OF, pivot, literal picks (CarrierStrategies.java:97, 105, 357, 1096, 1313) | **keep `nativeLists=false`.** `true` returns every select unrewritten (CarrierStrategies.java:97-99) and drops H2's FULL OUTER and AS-OF emulation. Consider `jsonCarrier`: H2:1313 picks literal positions only when `!jsonCarrier` |
| H2.java:994-1005 `arrayLit` → `JSON_ARRAY(… NULL ON NULL)` | the list literal | `CAST(ARRAY[…] AS T ARRAY)` |
| H2.java:1150, 1225-1243 reducer LIST → `JSON_ARRAYAGG` | the collect | `ARRAY_AGG(… ORDER BY …)` (drops the NULL-clause workaround) |
| H2.java:1266, 1287 `jsonArray`, `jsonArrayAgg` | JSON graph values (Variant, graph fetch) | **unchanged**: these are Variant/JSON, not lists |
| AnsiSqlRenderer.java:2181 `arrayTypeName` (H2 inherits `T[]`) | cast type of a list | override: `T ARRAY` (H2 does not take `T[]`, documented syntax "INTEGER ARRAY") |
| H2.java:1345-1360 `variantAwareCast` (Array arm), 1470-1480 `listLength` | unwrap an Array cast over JSON | review: a real ARRAY cast is now meaningful |
| H2.java:496 DDL `ARRAY` unspelled | a list column in a store | may now spell `<T> ARRAY` (optional) |
| H2.java:512-530 `placeholder`; Ansi:2415 Array parameter refusal | list parameters refused | H2 binds `Object[]` to `CAST(? AS INTEGER ARRAY)` (measured, `setObject(Integer[])`); the documented 65,536 limit (H2:72) stays |
| H2.java:1505-1515 `structLit`/`structGet` (JSON_OBJECT, `(x)."f"`) | objects as JSON | keep; lists of objects become `JSON ARRAY` |
| exec/JdbcDecode.java:481-492 | `java.sql.Array` → elements decoded by slot | already right (measured: H2 returns `org.h2.jdbc.JdbcArray`, elements Integer, BigDecimal(1.50 keeps scale), Timestamp (9 digits), Date, nested JdbcArray) |
| exec/JdbcDecode.java:494-503 | JSON text → list ("the list-less carrier: H2's") | becomes dead for H2 once no JSON list reaches it. Keep it while the Variant path uses it |
| exec/JdbcDecode.java:507-530 `struct` | Struct / Object[] / JSON | **a ROW element comes back as `org.h2.jdbc.JdbcResultSet`** (measured), which this refuses. Needs an arm if ROW is chosen; none if structs stay JSON |
| testplan database judge (H2:1228-1231 comment: "the database judge's typed lists, which drop their NULLs") | judge lists are JSON_ARRAYAGG | ARRAY_AGG; its canon text of a list will differ |
| edge/PureText.java:397, 449 `PureText.H2 extends H2`; Databases.java:31 REPLAY_REFEREE = H2 | compatibility text and the replay referee use H2 | their printed SQL moves: `core/src/test/resources/edge/pure_v1_plan_text.tsv` and the referee ledgers are regenerated (CP-4: upstream text not promised) |
| H2.deliver → `inlineRows` (H2:73-76) | data payload rows | a list cell in a payload would now be an `ARRAY[...]` literal (check `inlineRows`' cell spelling) |
| CSV seeding (H2:314-332, CSVREAD) | scalars only | unaffected |

**Mixed lists.** A `TaggedList` is a tag list plus typed channels (SqlExpr.java:215-227). Each channel is a homogeneous
list, so each becomes one typed ARRAY and the positions/tags lists become `VARCHAR ARRAY`/`INTEGER ARRAY`. Its
operations (TaggedLists.size/exists/forAll/hash, lowering/Scalars.java:428-532, 885-919) emit ordinary list calls per
channel, which then need the index walk. The `function-any` place (800 comparisons) goes through here: it gains once
step 1 lands.

**Lists of objects.** Recommendation: `JSON ARRAY` elements (Postgres's pattern; no decoder change; `structGet`
already reads `(x)."f"`). ROW gives typed fields and native equality (`ARRAY[ROW(1,'a')] = ARRAY[ROW(1,'a')]` TRUE,
measured), but costs a JdbcDecode arm and `structTypeName` (H2:136).

**Equality and grouping over arrays (measured).** `ARRAY[1,2] = ARRAY[1,2]` is TRUE; `<` is lexicographic;
`ARRAY[1,NULL] = ARRAY[1,NULL]` is UNKNOWN; `IS NOT DISTINCT FROM` is TRUE. GROUP BY and DISTINCT over an array column
work; `ARRAY[..] IN (ARRAY[..], …)` works. This bears on SideEqualities/Equalities: a whole-list `==` can become a
single native comparison on H2 (with the empty-side and NULL rules held by the lowering as today).

## 5. Build order

Each step's estimate counts baseline comparisons whose place-refusals go, inferred from §1. These estimates were not
measured; the real figure comes from one `--positions` run per step.

1. **Carrier flip and the cheap arms (no lambda).** arrayLit, arrayTypeName, ARRAY_AGG collect, LIST_LENGTH,
   Membership (ARRAY_CONTAINS), LIST_GET/AT (guarded), LIST_CONCAT/APPEND, LIST_SLICE/TAIL/INIT. Change the
   DuckDB-named `flatten`/`map*` arms to named refusals.
   - Covers the in / in-of-two / contains / not-contains / contains-computed / in-inside-a-list-function places and
     `->toOne()` over a list (LIST_GET).
   - Estimate: about 400-450 functions comparisons (in/contains, 384-418 each) plus 2 left-out places of 1,452.
   - Files: H2.java (and the Ansi `arrayTypeName` hook).
   - Judged by: core's H2 lane (`core/src/test/resources/lanes/h2.txt`, 14 LIST_GET lines and 1 membership line),
     `ProductRaiseProbeTest` (pins the LIST_GET refusal on H2: it flips to a SIZE_NOT_MULTIPLICITY expectation), the
     lean-sql H2 rows, and the equality pin.
2. **The index walk** (one private helper, `elementsFrom` for H2, plus the body rewrite of the lambda parameter to
   `xs[__n.X]`).
   - Covers LIST_FILTER, LIST_TRANSFORM, LIST_EXISTS, LIST_FOR_ALL, ALL_DISTINCT, LIST_POSITION, LIST_SORT(_DESC),
     LIST_REVERSE, LIST_DISTINCT, the LIST_ reductions and ReduceCollection.
   - Opens the 4 values places left out (kept-in-map, list-exists, list-forAll, reads-element: up to 4 × 1,860
     place-answers), the 315 list-valued comparisons refused everywhere, indexOf, isDistinct, distinct, removeDuplicates*
     and union, plus hasSameElements and assertSameElements (572-577).
   - Estimate: the largest step, roughly 900-1,100 comparisons.
   - Judged by:
     - PCT H2 expected failures (`pct/src/test/java/org/finos/legend/lite/pct/Test_LegendLite_H2_*_PCT.java`: LIST_MIN
       13, LIST_MAX 13, LIST_POSITION 11, LIST_GET 11, LIST_FILTER 6, ReduceCollection 13, forAll/exists 4+,
       TRANSFORM 3, MEDIAN 3, AVG 3, SORT 2, MODE 2, SLICE 1, REVERSE 1);
     - the H2 lane floor;
     - `BodyRouterParityTest` (11 `LIST_GET` references, constant at :2032);
     - channel B's `ledger.tsv` and `channel_b_h2_relation_outcomes.tsv` (29 lines each).
3. **UNNEST as a range join** (a SqlRewriter pass in H2's `passes()`, after ConstantLateralsAsRows and beside
   LateralExplodeToUnion).
   - The single largest PCT pin: 46 UNNEST expected failures in the H2 PCT classes.
   - Files: a new pass, H2.java:143-170.
   - Judged by: the PCT relation and essential classes, and `h2_relation_answers.tsv` (17).
4. **Mixed lists and `Any[*]`** (TaggedList channels as arrays): the function-any place, about 800 lines. Mostly
   free after steps 1-2, if TaggedLists only emits list calls. Unverified: check whether any Tagged path asks for
   `jsonCarrier`.
5. **Lists of objects and pairs** (`JSON ARRAY` of objects): the 61 pair comparisons and the grid's "in a computed list
   of Pairs".
6. **Maps as entry arrays**: map-key-found (756), map-keys-are-one and 227 map comparisons. This is design work on the
   order of Postgres's map leg (P:386-470).
7. Not planned: fold and LIST_REDUCE over computed lists (§3).

## 6. Risks

- **The H2 internal defect.** The index walk depends on writing the bound as
  `CAST(COALESCE(CARDINALITY(xs),0) AS BIGINT)`. Other spellings hit `Unexpected code path` (an H2 bug, not a
  documented limit). Pin it with a focused H2 test, as `H2LostCteParameterTest` once pinned an H2 defect.
- **A raise inside the WHERE.** Conjuncts are not short-circuited. `n.X+0 <= card AND xs[n.X] > 1` raised `Array
  element error` (measured) when the range was not cut by its index. With the BIGINT bound the out-of-range rows are
  never produced, but an element read that must be guarded anywhere else needs a CASE.
- **SQL size on H2.** Every walk writes `xs` three or more times: the NULL CASE, CARDINALITY, and each parameter use in
  the body. A nested walk multiplies that. Postgres writes it twice. A hoisting pass (the list as a column of an inner
  select, like SelectLayers) bounds it.
  - `core/src/test/resources/lean-sql/baseline.tsv` holds H2 at 2,161 statements, 517,950 chars and **598 refused**,
    against DuckDB's 54.
  - Turning refusals into statements raises `statements` and `chars`. The pins "may only go down" (AGENTS.md), so
    moving them needs the user's word.
  - Existing list SQL changes text (JSON_ARRAY → ARRAY), which moves `channel_a.jsonl`, `core.jsonl` and
    `pure_v1_plan_text.tsv` (3 lines). The equality baseline also moves: it must be regenerated in the same commit, and
    newly answered places add lines before they remove them.
- **Pinned refusals that would flip.** Counted by grep on the refusal texts:
  - PCT H2 classes: 144 lines (Standard 61, Essential 48, Relation 17, Grammar 13, Unclassified 5).
  - Core's H2 lane floor `lanes/h2.txt`: 111 of 226 lines.
  - Channel B: `ledger.tsv` 29, `channel_b_h2_relation_outcomes.tsv` 29, `h2_relation_answers.tsv` 17.
  - Core tests: `BodyRouterParityTest` (4 matches; 11 `LIST_GET` references), `ProductRaiseProbeTest:108` (asserts
    H2's LIST_GET refusal), `FloatLiteralKindTest` 2, `FailuresAtTheirTurnTest`, `WindowReadThroughAList`,
    `StressServiceSuitesH2Test`, `RelationCellsSortTest` (1 each), and `lanes/sqlite.txt` 1 (not H2).
  - A test that expects the refusal fails once the operation answers. Each moves with a dated line.
- **Semantics to settle per arm, against DuckDB's answers:**
  - ARRAY_SLICE answers NULL out of bounds where DuckDB clamps;
  - TRIM_ARRAY raises past the length;
  - ARRAY_CONTAINS is null-safe;
  - the empty collect: ARRAY_AGG is NULL, `ARRAY(query)` is `[]`;
  - `xs[i]` raises out of range.

  Each answer that differs from Pure needs a register row (AGENTS.md upstream-fidelity rule).
- **Performance.** A walk over a SYSTEM_RANGE cut by its index measured 5-19 ms for 1000 rows. A missed index cut is
  about 3 ms per row. Stress suites on H2 (`StressServiceSuitesH2Test`) would show it.
- **The compatibility edge and the referee** (PureText.H2, REPLAY_REFEREE) render through the same dialect. Their
  ledgers regenerate.
- **Unsure / not measured:**
  - the exact split of the 1,641 comparisons by instruction (needs a `--positions` run);
  - whether `CheckedDefects` / `CheckedChildValue` arise on H2 at all;
  - whether `inlineRows` writes list cells;
  - how the database judge's canon spells an H2 ARRAY;
  - whether a ROW-array JDBC read (a JdbcResultSet element) is worth a decoder arm against JSON objects.

## Added 2026-11-29 (phase 4): H2's wrong answers are one cause, and H2 has the function that fixes it

Measured on the grid at `0a067fd92`: H2 answers wrong in 402 places (49 lines). All but about 40 of them are 17
comparisons in about 22 places each, and every one is a Decimal inside a container H2 holds as JSON text: a Pair, a
Pair in a Pair, a list in a Pair, a list in a list. H2 writes

    JSON_OBJECT('first': 1.0, 'second': 'a') IS NOT DISTINCT FROM JSON_OBJECT('first': 1.00, 'second': 'a')

and compares two texts, so one Decimal at two scales is two values, and so is an Integer beside a Decimal. (The rest:
28 places are a table's columns of two families united, the same named exception as on DuckDB; 3 are the test
checker's enumeration and String through `Any`; 8 are computed lists of Pairs.)

Asked of H2 2.5.252 itself (the JDBC shell, `jdbc:h2:mem:`):

| Statement | H2's answer |
|---|---|
| `JSON_OBJECT('first': 1.00) IS NOT DISTINCT FROM JSON_OBJECT('first': 1.0)` | FALSE |
| the same with each number `CAST(... AS DECFLOAT)` | TRUE |
| `JSON_OBJECT('f': CAST(1 AS DECFLOAT)) IS NOT DISTINCT FROM JSON_OBJECT('f': CAST(1.0 AS DECFLOAT))` | TRUE |
| `JSON_OBJECT('f': CAST(100 AS DECFLOAT))` | `{"f":1E2}` |
| `JSON_OBJECT('f': CAST(12345678901234567890.5000 AS DECFLOAT))` | `{"f":12345678901234567890.5}` |
| `JSON_ARRAY(CAST(1.50 AS DECFLOAT), 2)` | `[1.5,2]` |

So H2's decimal-float type writes an exact number without its scale, and an Integer and a Decimal of one value the
same way. It cannot be the CARRIER (a whole number would read back as `1E2`, and a Decimal would lose the scale it
prints with). It is the comparable FORM of an exact number inside a text-held container: written where two such
containers are compared, by the H2 dialect, for containers written in the query; a container already bound as text
(a let, a column) has lost the type and would be refused by name. A Float is written `1.0`, `100.0`, `1.0E20`, never
the same text as an exact number's, which is the rule (an exact number and a Float are never equal). Not built: it is
H2's containers, deferred with its arrays by the user's ruling of 2026-11-29.
