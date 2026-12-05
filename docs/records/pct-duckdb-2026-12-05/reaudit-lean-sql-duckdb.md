# Re-audit: the lean-SQL-on-DuckDB fixes, 86c06ae4..d123a07c on `origin/claude/land-lean-sql-duckdb-f4703r` (2026-12-05)

**Verdict: LAND.** No MUST-FIX. M1, M2 and S2 are fixed, and I checked each by running code, not by reading the
summary. S1 is fixed for a bare column. Two SHOULD-FIX items remain, both about the trade the branch still makes for a
computed value:
- a computed value still pays a per-row cost against main;
- the records justify that trade with a claim my measurement contradicts.

## How I checked

Read-only, and no Bazel run. Everything below ran against DuckDB 1.5.6 (`duckdb_jdbc-1.5.6.0.jar`, the product's own
jar) with plain `java`.

- **The dialect code, compiled three times.** I compiled `core/src/main/java/com/legend/sql/**` and
  `base/src/main/java/com/legend/base/**` with plain `javac` (the SQL layer depends on nothing else) at three commits:
  - origin/main (987bd963);
  - the PR head before the fixes (86c06ae4, "old");
  - the branch head (d123a07c, "new").
- **Probes over the compiled classes.** They build SQL-tree selects, render them with each build's `DuckDb`, run the
  SQL on DuckDB and compare rows.
- **The PR's new `DuckDbValidityTest`.** I compiled the branch's version of the file and ran it with the JUnit 5.11.3
  launcher from the Bazel cache, against each of the three builds.
- **Files.** Everything is in `/tmp/claude-0/s/840299938062/scratchpad/audit/reaudit/`:
  - probe sources: `p/OrderProbe.java`, `p/VariantProbe.java`, `p/AllDialects.java`, `p/RunTests.java`;
  - SQL probes: `u1.sql`, `u2.sql`, `k1.sql` to `k3.sql`;
  - benchmarks: `b1.sql` to `b3.sql`;
  - outputs: `out-*.txt`, `b2.out`, `b3.out`.

---

## MUST-FIX

None.

---

## SHOULD-FIX

### SF1. A computed value's check is still about 30% slower per row than main, and the records give the wrong reason
- **Where:**
  - `core/src/main/java/com/legend/sql/dialect/DuckDb.java:1398` (the bare-column test) and `:1404` (the lambda form);
  - `docs/records/pct-duckdb-2026-12-05/LEAN-SQL-DUCKDB.md:320`, "A computed value keeps the lambda form: there the
    CASE form would compute the value five times";
  - the same file at `:227`, "where repeating the value costs evaluation and text".
- **What goes to the lambda form.** Only `v instanceof SqlExpr.Column` takes main's CASE form. Every other input takes
  the lambda, which costs extra per row, and main wrote all of them in the CASE form. `p/VariantProbe.java` rendered
  each of these against main and showed the difference:
  - a navigation `VARIANT_GET(col, 'k')`;
  - `Cast(Column, JSON)`;
  - `Group(Column)`;
  - `StoredRead(Column)`.
- **Measured** on 1.5.6 with 2M rows, 7 interleaved runs each, medians in ms (`b2.sql`, `b3.sql`):

  | Query | Threads | Main (CASE) | Branch (lambda) | Change |
  |---|---|---|---|---|
  | `sum(len(check(CAST((t.j -> 'k') AS JSON))))` | 1 | 612 | 830 | +36% |
  | `sum(len(check(CAST(t.s AS JSON))))`, a cast column | 1 | 616 | 807 | +31% |
  | `UNNEST(check(navigation))`, the flatten shape | 4 | 263 | 276 | about +5% |

  The CASE form over `CAST(CAST(t.s AS JSON) AS JSON)` (main's text, 597-616) runs as fast as the CASE form over a bare
  column, so DuckDB does not pay five evaluations for the repeated value.
- **Severity: SHOULD-FIX.** Both forms give identical answers; the cost is run time only. G3 is "lean SQL, fast exec",
  and the records state the trade wrongly. The earlier audit's S1 suggestion allowed the lambda for a computed value,
  so this is a trade to settle, not a defect.
- **Suggested fix, either one:**
  - (a) Narrow the lambda to the case where it pays off: a value that itself contains a `VARIANT_ELEMENTS`, which is
    where the five-fold text compounds per level. Write every other input in the CASE form. This is a structural test
    on the SQL tree, so it adds no flag.
  - (b) Bring the trade to the user with these numbers.

  Either way, correct lines 227 and 320 of the records.

---

## NOTES (checked: fine or minor)

### M1: no "what am I" method; the base writes the same SQL as main
- **Method signatures.** I diffed `javap -p` of `AnsiSqlRenderer`, `DuckDb` and `DuckDb$Labels`, main against new.
  - `AnsiSqlRenderer` gains only `protected SqlWriter orderByKeys(SqlWriter, SqlSelect)`.
  - `starred` changes from `private static` to package-private `static`, with the same parameters.
  - `DuckDb` gains only private methods with parameters (`labelsWritten`, `byOutputName`, `labelRead`) and the
    `orderByKeys` override.
  - `Labels` is a private record whose no-argument accessors return `List` and `int`, so neither is a "what am I"
    method.
  - No new non-static, no-argument method returns a boolean or an enum.
- **The one-seam guard.** In `OneSeamLedgerTest.callSites`, a call counts only from a class that is not assignable to
  the hook. `orderByKeys` is called only from `AnsiSqlRenderer.select`, so the guard counts no new call site.
- **`starred` at package-private** is narrower than `protected`, which would have reached `compat.HarnessText.DuckDb`.
  Only `DuckDb` calls it, and the "no outer test reaches package-private" guard holds.
- **The base writes main's SQL.** `git diff origin/main` of `AnsiSqlRenderer.java` is three hunks. The new
  `orderByKeys(nl(...).append("ORDER BY "), s)` writes exactly main's `.join(s.orderBy(), ", ", this::sortKey)`.
- **Every other dialect is byte-identical to main.** `p/AllDialects.java` rendered four ORDER BY shapes on Postgres,
  H2, SQLite, MariaDB, MySQL, Trino, ClickHouse, Snowflake, Databricks, BigQuery, MongoDB and DuckDB, main against new.
  Only DuckDB's three ORDER BY lines differ.

### M2: fixed; same rows as main in every adversarial case
- **The probe.** `p/OrderProbe.java` builds 24 selects. Main's rows (each key's expression) serve as the reference
  for the rows the new code writes. The new code matches main's rows in all 24 (`diff out-order-main.txt
  out-order-new.txt`: ORDER BY text only). The old code gave wrong rows in six. The cases:
  - the audit's pair, and the pair reversed;
  - `lower(Name) AS name` beside `Name AS Name`;
  - a root `*` and a root `t.*` beside an alias;
  - inner subselects with LIMIT, one with an implicit `t.c` label, one with a star, and one with a star over a source
    that declares no columns;
  - GROUP BY with `k`/`K`, and an alias that shadows the GROUP BY column;
  - DISTINCT;
  - a key two projections share;
  - `É`/`é`, the Kelvin sign `K`/`k`, `ORDER`/`order`, and a pre-quoted `"C"`/`c`;
  - DESC NULLS FIRST;
  - two keys of which one collides;
  - a CTE body with LIMIT;
  - an alias that shadows an unprojected input column;
  - joins with `*` and with `u.*`.
- **Labels DuckDB does not use.** Probes `u1.sql` and `k2.sql` showed that an unaliased column (`t.a`) and a star's
  columns never enter DuckDB's alias map. The fixer counts them anyway, which only keeps more expressions. The labels
  lite counts are a superset of DuckDB's alias map.
- **Unicode** (`u2.sql`):
  - DuckDB's alias match is ASCII-only case-insensitive. `É`/`é`, `İ`/`i`, `ı`/`I`, `ß`/`SS`, `ẞ`/`ß`, `Σ`/`σ`,
    `ǅ`/`ǆ`, `ﬀ`/`FF`, the Kelvin sign/`k` and `𐐀`/`𐐨` are all distinct to DuckDB.
  - DuckDB applies no NFC normalization: precomposed `é` and decomposed `e`+U+0301 stay distinct.
  - Java's `equalsIgnoreCase` (JDK 21) matches all of those pairs except `ß`/`SS` and the NFC pair, which DuckDB keeps
    distinct too.
  - So "Java folds at least as wide as DuckDB" holds, and the error always leans toward keeping the expression.
- **Names that are keywords in ORDER BY position** (`k1.sql`): `nulls`, `first`, `last`, `rowid`, `excluded`, `year`,
  `interval`, `current_*`, `localtime*`, `session_user`, `"all"`, `"columns"` and `"row"` all resolve to the alias.
  DuckDB's lexicon in lite already quotes `all`, `asc`, `desc`, `collate` and `using`.
- **Other key kinds** (`k2.sql`): a select-list UNNEST, a window and a correlated scalar subquery each order the same by
  name as by expression.
- **Union branches never carry an ORDER BY.** `Lowerer.collectBranches` isolates a sorted branch, so no
  set-operation ORDER BY binder is involved.

### S1 for a bare column: main's text, character for character
- `p/VariantProbe.java` rendered six Column variants with the main build and the new build. The text is identical for
  each:
  - a stored Variant column;
  - the same column quoted (`PHYSICAL_QUOTED`);
  - a `DERIVED` JSON column;
  - an untyped column;
  - a `VARCHAR` physical column;
  - an unqualified column.
- `LowerRelationDuckDbTest`'s `ELEMENTS` golden equals main's; only its comment changed.
- **The dispatch is structural.** It is the SQL tree's node type, `instanceof SqlExpr.Column`, so it cannot misfire on
  correctness: inputs that are not Columns take the lambda form, which the earlier audit proved equal in value, type
  and raised text. Classing them as computed costs speed only (SF1).

### S2: the tests bite, and they assert rows
- **The branch's `DuckDbValidityTest`, run with the JUnit launcher:**

  | Build | Result |
  |---|---|
  | New | 14 of 14 pass |
  | Old (86c06ae4) | 4 fail |
  | Main | 5 fail |

- **On the old build, the four that fail are:**
  - two labels alike but for case (wrong text and wrong rows);
  - a star's columns as labels (text);
  - the column's check (lambda text);
  - elements of elements (the nested text).
- Every ORDER BY and variant test asserts DuckDB's rows, not only text.
- **Not run: `LowerRelationDuckDbTest`'s new case.** It needs the whole pipeline. By reasoning it bites: its `name`
  sort hits exactly the pair that `OrderProbe` case 03 shows the old build ordering B, C, a.
- **Not pinned by a test:**
  - the per-key branch of `labelsWritten`;
  - the "label unknown, so every key keeps its expression" branch (`return null`);
  - the Unicode pairs.

  All three are conservative paths.

### Pins: no column of any row is above origin/main
- I read `git diff origin/main...origin/claude/land-lean-sql-duckdb-f4703r` for the three files. Every changed row is
  at or below main in every column: statements, chars, plan, subselects, repeated and refused.
- `core/src/test/resources/lean-sql/baseline.tsv`: 13 DuckDB rows, every one below or equal to main. `TypedProject`
  is back to main's exact value.
- `spec/src/test/resources/rcorpus/lean-sql-baseline.tsv`: 6 DuckDB rows, all lower.
- `channelb/ratchets.tsv`:
  - `relation.judge.chars`: 1,176,728 → 1,162,154;
  - `relation.judge.plan`: 21,334,376 → 21,319,701.
- Each re-pin is dated and named in its commit.
- The "+45 characters each" claim is exact. The CASE form over `_tds0.payload` is 355 characters and the lambda form
  310.

### Minor maintainability
- **Duplicated spellings.** `DuckDb.java:853` hard-codes the per-key prefix `"_pk"`, which `AnsiSqlRenderer.perKeyName`
  (`:599-601`) also spells. `DuckDb.java:892` hard-codes `'"'` where `quoteChar()` is meant.
- **The risk.** If the per-key spelling changes, `Labels.matching` under-counts a per-key collision without any error,
  which would bring M2's wrong order back for that case.
- **Suggestion:** share one constant, or ask the writer for the prefix.

### Rules
- The SQL is written into the one `SqlWriter`. The `columnRef` string is compared only, never pasted.
- No `default ->` was added, and the SQL-tree types did not change.
- No database is named outside its dialect.
- `labels == null` and "keep the expression" are conservative choices between two correct forms. Neither is a fallback
  under invariant 4 nor a flag about who is asking.
- Rewriting the test fixtures as VALUES to keep the fixture write census at 6 is a legitimate test design. No pin moved.

### Outside this PR (pre-existing, the same on main): case-only column names through a derived table
- **Seen in `OrderProbe` case 21 and `k3.sql`.** Lite's root labeling writes `SELECT w0.C AS C, w0.c AS c FROM w AS w0`
  over a CTE (or a subselect) with columns `C` and `c`.
- **What DuckDB does with it:**
  - it renames the second column to `c_1`;
  - it binds both `w0.C` and `w0.c` to the first column;
  - both result columns therefore come back with `C`'s values, silently.
- **Not caused by this branch:** main, old and new give the same rows.
- **Not verified:** that a Pure query reaches this shape, for example `project(~[name: …, Name: …])` followed by an
  operation that isolates it into a subselect. It is worth a separate look.
