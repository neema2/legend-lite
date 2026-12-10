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

## 6. The fix: a typed node, "a list's elements with their places" (the orchestrator's option (c), 2026-12-10)

**How it got here:**
1. The first form wrote such a side as a `VALUES`, then as a `UNION ALL` of one-row selects. Each fixed MariaDB, but
   #179's run on `fe243b76` showed what it cost. The judge SQL pins rose. The product's lean-SQL ladder grew, because
   the product's root comparison reads such a side too. The carrier ratchet counted a new `SqlFn.UNNEST` site. A test
   named databases. ClickHouse's `values()` also refused a nested Pair's Variant.
2. The orchestrator chose (c) over (a), which was to re-pin the union form, and (b), which was to fix only the host
   batch.

**The fix:**
- **`SqlSource.ListElements(list, alias, element, ordinal)`** carries the list's elements with their 1-based places as
  a column. Every switch site handles it, and the plan's JSON form (`MirJson`) encodes and decodes it.
- **`SideOrdinal.defined`** reads a one-row `SELECT UNNEST(<list literal>)` as `SELECT * FROM <ListElements>`. Readers
  order by the place, never by arrival.
- **List literals only.** That is the flake's own shape. The first round on `b9afc1e1` also read computed lists
  (`sort`, `map`, `filter`) through the node. H2 writes those list functions only through the passes that place a
  lone unnest, so it failed: "LIST_SORT reached a dialect without a list encoding". A computed list keeps its unnest.
- **A compacted literal with computed elements** is compacted by a row filter, `WHERE value IS NOT NULL`. Its places
  stay the list's.
- **A union of such sides** keeps its branches' order: `branchOrder` spells a star frame's columns beside the branch
  index (the landing audit's finding 2).
- **What keeps its unnest:** a NULL, untyped or empty list. DuckDB's table `UNNEST` refuses NULL, so such a list stays
  as it was; with no rows, it has no order to define. A computed list keeps its unnest too.
- **The compaction fold:** a list literal of written values holds no NULL, so its compaction is the list itself (a fact
  the literal fixes). It is written uncompacted.
- **Every dialect writes the node natively. The base writer refuses by name, so no dialect inherits a form:**
  - the standard `UNNEST(xs) WITH ORDINALITY AS a(value, __ord)`: DuckDB, and Postgres with its `unnest((SELECT xs))`
    planning shield;
  - H2: the `UNION ALL` of one-row selects its own explosion pass wrote, each element under the element's column,
    plus the place. H2 holds a list as JSON, so its UNNEST answered `"a"` with its quotes and read `1.0` and `1.000`
    apart: the landing audit's blocker, and #179's round on `b9afc1e1`;
  - MariaDB and MySQL: `(SELECT __e AS value, __o AS __ord FROM JSON_TABLE(xs, '$[*]' COLUMNS (__e <type> PATH '$',
    __o FOR ORDINALITY)) AS __lt) AS __lv`, exactly the two columns. MySQL's table function carries its list as a
    column of its own. A nested element is read through `NULLIF(__e, 'null')` on MariaDB, which answers a JSON null as
    that text; MySQL already answers SQL NULL and compares `'null'` with the JSON string "null", so it is read as is.
    A Decimal list, and a HUGEINT one, is written as the literal's rows instead, because the `DECIMAL(38,18)` and
    `DECIMAL(38,0)` columns would clip a wider value (measured on both servers, the landing audits; since PR #197 the
    HUGEINT column is `DECIMAL(39,0)` and would hold it, the literal's rows kept so that PR moves no C3 SQL). On MySQL a
    HUGEINT literal was itself written `CAST(v AS DECIMAL(38,0))`, which clipped an integer in [10^38, 2^127) on main
    too: a separate defect, put to the user and fixed by PR #197 (HUGEINT is `DECIMAL(39,0)` on MariaDB and MySQL,
    `NUMERIC(39)` on H2 and Postgres). That PR found a wider MySQL defect, recorded below under "Open";
  - `UNNEST ... WITH ORDINALITY` with rows wrapped, its marker form: Trino;
  - `json_each`'s key + 1: SQLite;
  - `ARRAY JOIN __l AS value, arrayEnumerate(__l) AS __ord`, with the list written once: ClickHouse;
  - `WITH OFFSET` + 1: BigQuery;
  - `FLATTEN`'s `INDEX` + 1: Snowflake;
  - `posexplode` + 1: Databricks.
  - MongoDB refuses by name: no MongoDB lane plans a test judge's side.
- **Guards:**
  - The carrier ratchet holds: the shape is recognised with `SqlExpr.expandsRows`, so no new `SqlFn.UNNEST` site.
  - The plan-types guard classifies `ListElements.alias` as a fact.
  - The test names no database.

**Pins moved up**, the user's word "C3 yes raise", 2026-12-10, the price of a defined order. The dated note is in
`PctRatchets`:

| Suite | `judge.chars` before → after | Change | `judge.plan` before → after | Change |
|---|---|---|---|---|
| Essential | 667997 → 666668 | −1329 | 13234573 → 13178821 | −55752 |
| Grammar | 364142 → 362908 | −1234 | 7413842 → 7380073 | −33769 |
| Relation | 1162880 → 1162954 | +74 | 21320443 → 21320823 | +380 |
| Standard | 728307 → 728418 | +111 | 12152587 → 12153155 | +568 |
| Unclassified | 75260 → 75334 | +74 | 1502130 → 1502506 | +376 |

- These are the final, literal-only numbers, all within what was ruled. Two suites ended below their old pins.
- Statements: unchanged.
- Ladders (characters):
  - `r06_columnVsList` 971 → 1008;
  - `r11_floatLeniency` 987 → 1024;
  - `r12_classLetManyReaders` 2300 → 2337.
  Each is +37: the list read `FROM UNNEST([...]) WITH ORDINALITY`, uncompacted, and its reader ordered by the place.

**The plan format version** is 62, on the orchestrator's word after the landing audit: the typed SQL tree's
`listElements` source. A v61 plan is refused by its version, as every older one is. The TypeScript runner and the
Python host move with it (`PlanVersionsAgreeTest`).

**Proof (local, the final code):**
- `//pct:pct_channel_b_mariadb`, `--runs_per_test=10`: 50 of 50 on the final code (before: essential failed 2 of 4).
- All of `//test-runner:all` (H2 and SQLite in-process judges included), compatibility's `tests`,
  `tests_as_legend_engine` and `guardrails`, and `equality_positions_pin_test`: pass.
- Passed:
  - DuckDB: the reference and lite channel B suites; `//pct:pct_channel_b_lite_h2` and `twice_h2_relation`;
  - SQLite, MySQL, ClickHouse and Trino channel B (5 suites each);
  - Postgres, both doors;
  - the ladders and the lean-SQL baseline and corpora;
  - `//core:core_tests_lowering`, `core_tests_sql`, `core_tests_architecture`, `census` and `guardrails`;
  - compatibility's `guardrails`.
- On the accounts: Snowflake 5 of 5 and Databricks 5 of 5. BigQuery passed 4 of 5; its fifth is exactly the three
  `coalesce*_AllEmpty`, which C2 (#187) fixes.

**Still numbered by arrival (`ROW_NUMBER() OVER ()`), listed for the user and not changed here:**
- In `SideOrdinal.withOrdinal`, and so in `HostSideBatch`'s sides with no ordinal:
  - a grouped, aggregating, DISTINCT or limited select with no `ORDER BY`;
  - an unsorted select over a stored table, a join, or a derived table whose own order is undefined;
  - a `UNION ALL` with a branch that is DISTINCT, grouped or limited and defines no ordinal;
  - an unnest of a NULL or empty list (no rows, so harmless);
  - an unnest of a COMPUTED list (sorted, mapped, filtered; and a Variant list). H2 places these only through its
    passes. A typed node for them would need every dialect's list functions in a FROM.
- In the product lowering:
  - `ValueCollections`: a multi-column relation's rows, in the scan's order;
  - `CollectionRelations`: zip at row position;
  - `SideEqualities.rowNumber` for a source with no `__ord`, including `valueRows`' non-plain wrap
    (`SideEqualities.java:960-974`).

Where the plan defines no order, arrival is the honest answer. Where Pure does define one, each case needs its own
look.

## 7. Open: MySQL's ordered array rounds a wide number to a double (found by PR #197, 2026-12-10)

MySQL builds an ordered or distinct array (`MySql.arrayAgg`) as `GROUP_CONCAT` text of `JSON_ARRAY(v)`, then reads it
back with `CAST(... AS JSON)`. MySQL's JSON text parser makes a double of any integer past uint64 and of every decimal
literal. Measured on 8.4.11:
- `CAST('[170141183460469231731687303715884105727, 0.12345678901234567890123]' AS JSON)` answers
  `[1.7014118346046935e38, 0.12345678901234568]`;
- `JSON_ARRAY(CAST(v AS DECIMAL(39,0)))` keeps the value exact.

So on MySQL, `map`, `sort`, `reverse` and a let-bound `map` over a list that holds an Integer past 2^64, or a Decimal of
more than 17 significant digits, answer a rounded double. For example, `[1, 2^127 - 1]->sort()` answers `[1,
170141183460469350000000000000000000000]`. This is a silent wrong value. It predates PR #197; MariaDB is unaffected,
because its JSON is text.

The fix is not one line. `arrayAgg` is an aggregate piece with no element type. An exact form needs either an ordered
`JSON_ARRAYAGG` (MySQL takes no ORDER BY inside it; the window form is ordered, measured, but changes the aggregate's
shape) or the element type threaded through so the value is written as a string and cast back. It was put to the user
through the orchestrator on 2026-12-10 and is not started until a ruling.
`DataSourceServersTest#aThirtyNineDigitIntegerIsExactOnMariaDbMySqlH2AndPostgres` leaves MySQL's computed list
unasserted for this reason.
