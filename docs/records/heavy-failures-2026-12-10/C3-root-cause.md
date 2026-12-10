# C3: `//pct:pct_channel_b_mariadb` passes by luck: a latent flake (root cause, 2026-12-10)

Worker C of the heavy-failures program (`ORCHESTRATE.md` on `claude/heavy-failures-brief`, section 4, C3).

## 1. Root cause

The order is **not** defined. The suite passes by luck. The test runner's host side batch
(`test-runner/.../testplan/HostSideBatch.batch`) numbers a side whose plan defines no ordinal by
`ROW_NUMBER() OVER ()`: a window with no `ORDER BY`, over a derived table. One such side is a list literal of instances,
`[^Pair(...), ...]`, planned as `SELECT UNNEST(<array literal>)`. MariaDB's dialect writes that as a `UNION ALL` of
one-row `SELECT`s. `SideOrdinal.defined` finds no ordinal for that shape: it knows a `VALUES` source, a sorted select and
a `UNION ALL` MIR node, but not an unnest of a literal. MariaDB 11.4 feeds a window through a filesort that does not keep
its input's order, so the numbering, and with it the list's order, is whatever the sort leaves. This was found and
measured by hand on 2026-11-25 (`docs/records/edition-homework/lanes/baselines-c06ebbab.md`: `SELECT ROW_NUMBER() OVER ()
rn, value FROM (SELECT 1 UNION ALL SELECT 2) b` answers rotated rows). The "expected" side is scrambled as often as the
actual one, because both sides go through the same batch.

**Why it went green without a fix:** PR #152 (2026-12-06, "a test's assertions answered by the product") moved every
assert side the product has a meaning for (a primitive, a Decimal, an enum, a relation) off the judge's road and onto
the product's planner. Its own description measured MariaDB's channel B going "from 10 to 50 order-only failures a run
to 3". What stays on the judge's road, and so in the batch, are instances: now, in practice, the `zip` tests' lists of
`Pair`s. Those still flake on about half of all runs locally. The three green nights were three lucky runs.

## 2. Evidence

- `bazel test //pct:pct_channel_b_mariadb --runs_per_test=4 --nocache_test_results` at main's head `caa99b35`:
  `//pct:pct_channel_b_mariadb_essential FAILED in 2 out of 4`. The other four suites passed 4 of 4.
  - Run 1: `FAILS, not ledgered: ...zip::testZipBothListsSameLength :: ... expected: [Pair {1,a}, Pair {4,d}, Pair {3,c},
    Pair {2,b}]`, and `testZipSecondListLonger` (`expected: [{1,a},{2,b}], actual: [{2,b},{1,a}]`).
  - Run 4: `testZipBothListsSameLength`, `testZipBothListsAreOfPairs`, `testZipFirstListsIsOfPairs`,
    `testZipSecondListsIsOfPairs`, each with a rotated list.
- A fifth run, with a temporary debug line printing the batch's SQL (not committed), failed again
  (`testZipBothListsSameLength`, `testZipSecondListLonger`). The zip side's statement:

  ```sql
  WITH __bs0 AS (SELECT 0 AS "__ix", ROW_NUMBER() OVER () AS "__rn", "__b"."value" AS "__h0_0", NULL AS "__h1_0"
    FROM ( SELECT JSON_OBJECT('first', 1, 'second', 'a') AS "value"
           UNION ALL SELECT JSON_OBJECT('first', 2, 'second', 'b') AS "value"
           UNION ALL SELECT JSON_OBJECT('first', 3, 'second', 'c') AS "value"
           UNION ALL SELECT JSON_OBJECT('first', 4, 'second', 'd') AS "value" ) AS "__b")
  SELECT ... FROM ( ... UNION ALL SELECT 1 AS "__ix", ROW_NUMBER() OVER () AS "__rn", ... ) AS "__u"
  ORDER BY ("__u"."__ix" IS NULL), "__u"."__ix", ("__u"."__rn" IS NULL), "__u"."__rn"
  ```

  Its MIR: `WindowCall[RankingFn[ROW_NUMBER], partitionBy=[], orderBy=[]]` over
  `Subselect[SqlSelect[Call[fn=UNNEST, args=[CompactList[ArrayLit[StructLit...]]]]]]`.
- The three green nights (48411288270, 48439320609, 48448374297) each ran the five suites once and printed `PASSED`, not
  `FLAKY`. One run apiece, with about half of the essential runs failing locally: luck, not a fix.
- No commit fixed it. `HostSideBatch` and `SideOrdinal` last changed on 2026-11-30 (`dea32a9c`, a move). The change in
  rate is #152's (above).

## 3. Proposed fix

Make the order defined where the plan does define it. A list literal's elements have a place, the same as a `VALUES`
literal's rows, which `SideOrdinal` already numbers by row index:
- **`SideOrdinal.defined`** gives a select of `UNNEST(<list literal>)` (no `FROM`, one projection, the list an
  `ArrayLit`, under a `CompactList` or not) its element index as the ordinal. It writes the side as a `VALUES` source
  with an index column per row, the same as `indexed(Values)`.
- The batch then reads `__ord` (the `ordinal` side, a column) and never numbers by arrival. The database judge's
  numbering (`SideOrdinal.withOrdinal`, used by its verdict statement) gains the same definition, so neither judge reads
  this side by arrival on any database.
- A unit test in core on the MIR: a struct list literal's side has a defined ordinal. The narrow proof is the MariaDB
  essential suite at `--runs_per_test=10`, against today's 2 failures in 4.

A side whose order is still undefined after this keeps `ROW_NUMBER() OVER ()`, and that is honest only where the list's
order is truly the database's. I will list which other shapes still reach it, so the user can see what remains.

## 4. What moves

- No test's answer should move: no lane's channel B ledger holds a `zip` row, so every lane expects them to pass.
  MariaDB's channel B stops flaking.
- The judge SQL pins (`JUDGE_SQL`, `ratchets.tsv`) may move where a list-literal side's statement changes shape (a
  `VALUES` with an index in place of an unnest). Any move is re-pinned with a dated note naming this item.
- No register row: this is the harness's and judge's statement, not a difference from upstream.
- `//pct:pct_channel_b_mariadb` is already off the known-red list.

## 5. Needs the user's ruling

None on semantics: this is the equality rule's own requirement (a list's order must be defined to be compared in
order). It touches the core's lowering (`SideOrdinal`), so it takes `run-heavy` once on its final commit.

## 6. The fix (on the orchestrator's go, 2026-12-10) and what still numbers by arrival

**The fix** (`SideOrdinal.unnestedLiteral`, called from `SideOrdinal.defined`) applies to a one-row select over no
source whose only projection is `UNNEST(<list literal>)`, under a `CompactList` or not. It applies only when the list
has at least two elements, each a written value: a struct counts when each of its fields is a written value
(recursively) or a NULL of its declared type. Such a side is written as `SELECT __lv.value, __lv.__ord FROM (SELECT e1
AS value, 1 AS __ord UNION ALL SELECT e2, 2 ...) __lv`. Each element sits with its index, as `indexed` already numbers a
literal's rows, and every reader orders by `__ord` with no window. A written value is never NULL, so its unnest is its
one row and a compaction drops none.

How the form was reached:
- **A `VALUES` first:** MariaDB went 50 of 50, but ClickHouse's channel B essential failed. Its `values()` table function
  casts a nested Pair's `Tuple` into the column's `Variant` field and refuses (`Code: 70 ... Cannot convert type
  Tuple(Int8, String) to Variant(...)`, on `testZipBothListsAreOfPairs`, `testZipFirstListsIsOfPairs` and
  `testZipSecondListsIsOfPairs`). Spark (Databricks) also folds no call into a `VALUES` row: the first audit's finding.
- **One unnest per branch, numbered by branch:** H2's and other dialects' passes recognise only a lone `SELECT
  UNNEST(...)`, so a branch with more projections beside the unnest did not render.
- **One-row selects:** this is how MariaDB already writes the list, and how Snowflake writes a `VALUES` it cannot fold.
  It renders on every dialect.
- **The first audit's conditions kept:** a struct's fields must be literal, so Trino never meets an untyped NULL field
  away from the list's other elements.

**Proof (local, the final code at the branch's head):**
- `//pct:pct_channel_b_mariadb`, `--runs_per_test=10`: 5 of 5 suites, 50 of 50 runs (before the fix: essential failed 2
  of 4).
- Passed, `--nocache_test_results`:
  - `//core:core_tests_lowering` (the new `SideOrdinalTest` cases);
  - the DuckDB reference suites `//pct:pct_channel_b_{essential,grammar,relation,standard,unclassified}`, which hold the
    judge SQL pins, so no pin grew;
  - `//pct:pct_channel_b_lite_h2` and `//pct:pct_channel_b_twice_h2_relation`;
  - `//pct:pct_channel_b_ledger_test`;
  - channel B on SQLite, MySQL, ClickHouse and Trino (5 suites each);
  - Postgres, both doors (`//pct:pct_channel_b_postgres` and `//pct:pct_channel_b_lite_postgres`, unprivileged);
  - the product SQL size pins `//core:lean_sql_baseline_test`, `//spec:lean_sql_corpus_duckdb` and
    `//spec:lean_sql_corpus_h2`.
- No pin moved. BigQuery, Snowflake and Databricks were not run (cloud). BigQuery's dialect writes a FROM-less union of
  `STRUCT(...)` selects, and its PCT channel B will be checked with C2's cloud run.

**The second audit (of the final diff):** no blocking defect.
- Its main risk, elements of different struct types, which a BigQuery union does not unify: elements must now share
  one SQL type, or the list keeps its unnest (`elementsOfDifferentTypesKeepTheirUnnest`).
- Points recorded but not changed here:
  - Postgres and BigQuery wrote the list as one typed array, and the union types each branch. The batch's typed slots
    widen the union's columns.
  - Snowflake's column was a FLATTEN's VARIANT and is now the union's OBJECT. The `run-cloud` run checks it.
  - `SideEqualities.valueRows`' non-plain branch (`SideEqualities.java:960-974`) numbers by arrival without
    consulting `SideOrdinal`. The zip tests' sides go through the host batch, as probed, so this fix covers them.
    The non-plain branch is listed below.

**Still numbered by arrival (`ROW_NUMBER() OVER ()`), listed for the user, not changed here** (the orchestrator's
condition 2):
- In `SideOrdinal.withOrdinal`, and so in `HostSideBatch`'s sides with no ordinal:
  - a grouped, aggregating, DISTINCT or limited select with no `ORDER BY`;
  - an unsorted select over a stored table, a join, or a derived table whose own order is undefined;
  - an unnest of a computed list, or of an empty list, or of a literal whose struct fields compute or are untyped
    NULLs (the cases this fix excludes);
  - a `UNION ALL` with a branch that is DISTINCT, grouped or limited and defines no ordinal (`branchOrder` returns
    null).
- In the product lowering:
  - `ValueCollections` (a multi-column relation as a row-major value collection numbers its rows by the scan's order);
  - `CollectionRelations` (zip at row position numbers an arm's rows by arrival);
  - `SideEqualities.rowNumber` for a source that carries no `__ord`, including `valueRows`' non-plain wrap
    (`SideEqualities.java:960-974`).

  Where the plan defines no order, arrival is the honest answer. Where Pure does define one (a list built from rows that
  came out of a sort, for example), each of these would need its own look.
