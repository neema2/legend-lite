# Audit: `origin/claude/lean-sql-duckdb-f4703r` against `origin/claude/c07-wip-z7trsb` (2026-12-05)

**Verdict: LAND AFTER FIXES.** The variant check rewrites are correct for every input I probed. Two things block the
landing. First, the new `ordersByOutputName()` will turn the one-seam guard red in `//compatibility/test-runner:guardrails`,
which is part of `//gates:local` and CI. Second, ORDER BY by output name gives a wrong row order in DuckDB when two
aliases differ only by case.

How I checked: I read the code at the branch head (648c4341). I probed on DuckDB 1.5.6, the product's own JDBC jar,
copied out of the Bazel cache and run with plain `java`, not Bazel. The probe sources are in
`/tmp/claude-0/s/840299938062/scratchpad/audit/probesrc/`: `Probe.java`, `Prep.java`, `Bench.java` and `t1.sql`..`t12.sql`.

---

## MUST-FIX before landing

### M1. The guard `OneSeamLedgerTest.theWhatAmIMethodsAreThePinnedOnes_shrinkOnly` will fail: `AnsiSqlRenderer#ordersByOutputName` is a new "what am I" method
- **Where:** `core/src/main/java/com/legend/sql/dialect/AnsiSqlRenderer.java:624` (and the override at `DuckDb.java:831`).
  The guard is `compatibility/test-runner/src/test/java/com/legend/OneSeamLedgerTest.java:132` (`whatAmI`), with the pin
  list at `:240` (`WHAT_AM_I`) and the test at `:292`.
- **Why it fails:**
  - `compat.HarnessText.DuckDb` (in `compatibility/test-harness`) extends the product's `DuckDb`. That makes the abstract
    `AnsiSqlRenderer` a hook type in the guard's eyes (`hooks()`: an abstract superclass of an edge class).
  - `whatAmI()` lists every non-static, no-parameter method declared on a hook type that returns a boolean or an enum. It
    reads `getMethods()` (declared methods) and ignores access, so protected methods count.
  - The pinned set holds exactly the four such methods `AnsiSqlRenderer` has on the base: `floatLiteralKind`,
    `labelsResults`, `supportsQualify` and `writesGridReports`. The branch adds a fifth, `ordersByOutputName`, so the set
    comparison fails.
  - The guard runs in `//compatibility/test-runner:guardrails` (`tests.bzl:172`), a member of `//gates:local` and of CI's
    lanes.
- **Why the branch did not see it:** the records list the run targets as `pct_duckdb`, `pct_duckdb_lite`, channel B,
  `corpus_duckdb`, `core_tests_lowering`/`_sql`/`_integration`, the cast census and `lean_sql_baseline`. No guardrails
  target and no `//gates:local` were run.
- **Is the method itself legitimate?** Yes, by AGENTS.md's own definitions. It is a per-database capability (connection
  data the dialect reads), not a difference by who is asking. Audit F14 of build 5 already calls the dialect "flags"
  noise to this guard. But the guard is shrink-only, and a pin goes up only on the user's word.
- **Fix, either one:**
  - (a) Put the pin to the user and add `com.legend.sql.dialect.AnsiSqlRenderer#ordersByOutputName` to `WHAT_AM_I` with
    their dated word.
  - (b, preferred) Drop the boolean and follow the existing precedent, `groupByKeys(SqlWriter, SqlSelect)` (ClickHouse
    overrides it to write GROUP BY keys by alias, `ClickHouse.java:2167`):
    - add `protected SqlWriter orderByKeys(SqlWriter w, SqlSelect s)` to `AnsiSqlRenderer`, returning
      `w.join(s.orderBy(), ", ", this::sortKey)`;
    - `DuckDb` overrides it to join `keysByOutputName(s)`, a `protected final` helper with a parameter.
    - There is then no flag at all. The decision is the dialect's rendering (invariant 3), and nothing new trips the
      guard.

### M2. ORDER BY by output name sorts by the wrong column when two aliases differ only by case
- **Where:** `AnsiSqlRenderer.java:652`, `s.projections().stream().filter(p -> chosen.equals(p.alias())).count() != 1`.
  This uniqueness check uses Java's case-sensitive `equals`.
- **What DuckDB does:** DuckDB resolves an ORDER BY name through a case-insensitive alias map, quoted names included, and
  the last alias wins with no ambiguity error. The `DuckDb` dialect's own notes say so: "DuckDB compares case-insensitively".
- **Probe on 1.5.6** (`t6.sql`, `t12.sql`):
  ```sql
  CREATE TABLE s(a INT, c INT); INSERT INTO s VALUES (1,2),(2,3),(3,1);
  SELECT -t.a AS "C", t.c AS c FROM s AS t ORDER BY -t.a;   -- base's SQL:   -3,-2,-1 (correct)
  SELECT -t.a AS "C", t.c AS c FROM s AS t ORDER BY "C";    -- branch's SQL: -3,-1,-2 (sorted by c)
  SELECT DISTINCT -t.a AS "C", t.c AS c FROM s AS t ORDER BY "C";   -- the same wrong order
  -- the realistic shape: project(~[name: x|$x.Name->toLower(), Name: x|$x.Name])->sort(~name)
  SELECT lower(t0.Name) AS name, t0.Name AS Name FROM (VALUES ('B'),('a'),('C')) AS t0(Name) ORDER BY lower(t0.Name); -- a,b,c
  SELECT lower(t0.Name) AS name, t0.Name AS Name FROM (VALUES ('B'),('a'),('C')) AS t0(Name) ORDER BY name;           -- B,C,a (wrong)
  ```
- **When it happens:** the sorted projection is not the last of a case-only pair, for example after a `project` or
  `select` that reorders columns. The root `labeled()` gives every star column an explicit alias, so star columns join
  the collision set too.
- **What is not verified:** I did not run these shapes through lite. DuckDB already renames case-only duplicates inside
  derived tables (`A` becomes `A_1`), so such a TDS may be fragile on DuckDB already. Even so, the base answers this
  single-level shape correctly and the branch answers it wrong, silently. That is a verdict that flips, which the rules
  never accept for cost.
- **Fix:**
  - Count every label the select writes, case-insensitively: an explicit alias, the implicit label
    (`implicitLabel`/`outputName`) and a per-key name, compared with `equalsIgnoreCase`.
  - Java's Unicode-aware folding is at least as wide as DuckDB's, so it errs toward keeping the expression.
  - Better still, let the dialect state its own name-matching rule.
  - Add a bite test with the pair above.

---

## SHOULD-FIX

### S1. Group 1's lambda form is measurably slower to run on data
- **The cost:** the single-level check over a column now runs about 40-55% slower per row on DuckDB 1.5.6. It builds a
  one-element list per row and runs `list_transform`; the old CASE was cheaper, since DuckDB's common-subexpression step
  handles the repeated `CAST(col AS JSON)`.
- **Benchmark** (`Bench.java` with `t9.sql` and `t11.sql`, 2M rows, wall-clock ms, five interleaved runs):

  | Query | Threads | Old form (ms) | New form (ms) |
  |---|---|---|---|
  | `sum(len(check(json_col)))` | 1 | 310-542 | 477-798 |
  | Same over a VARCHAR column | 1 | 518-894 | 774-1164 |
  | `UNNEST(check(j))`, the flatten shape | 4 | 112-159 | 156-204 |
  | `len(check(j))` | 4 | 108-141 | 159-199 |
  | Two nested levels | 1 | 1017-1605 | 989-1544 |

  - Two nested levels are about equal.
  - Group 1b's fold makes flatten-of-toMany a single check. That is a clear win: about 480-800 against the old nested
    1000-1600.
- **The records' claim:** the timings are "within run-to-run spread, not a measured slowdown". That covers PCT's tiny
  inputs only, not data. G3 is "lean SQL, **fast exec**".
- **Suggestion:** keep the CASE form when the input is a bare column or a stored Variant, where the repeated text is
  short and cheap to run. Use the lambda only for a computed or nested value. Or bring the trade to the user. Group 1b's
  fold should stay either way.

### S2. Nothing pins the new code paths in a test
- **What is pinned now:** only `LowerRelationDuckDbTest`'s `ELEMENTS` golden changed. It covers only the stored-column
  branch.
- **What is not pinned:**
  - `byOutputName`, both its rewrite and each refusal (a shared expression, a duplicate alias, a case-only pair,
    `PER_KEY`, a Column/IntLit/StringLit key, a quoting mismatch);
  - the `VARIANT_ELEMENTS(VARIANT_ELEMENTS(x))` fold;
  - the skip of a second JSON cast.
- **Where the claims live today:** the javadoc's "probed on 1.5.6" claims are not in the repository as tests.
- **Fix:** add a dialect-level test for each, with the M2 pair as the bite case, executed on DuckDB as
  `LowerRelationDuckDbTest` already does.

### S3. The records assert verdicts without filing evidence, and omit the guard and gate runs
- **Not filed:**
  - "No verdict moved" on channel A, channel B and the corpus is prose only. Unlike `BASELINE.md`, the after-state has no
    TSVs, no `[chB]` line diff and no roster diff.
  - The legend-pure edition totals (-14,527) have no filed artifact, because `lean-sql-per-case.tsv` was not regenerated.
- **What does check out:** the lite-edition totals agree with `baseline.tsv` (see the baseline finding under NOTES).
- **Not run:** `//core:guardrails`, `//compatibility/test-runner:guardrails`, `//gates:local`, `//core:edge_tests`, and
  the core shards `exec`, `planner`, `resolver`, `server` and `root`. M1 shows the gap is real.
- **Inaccurate:** section 2 says "8 DuckDB rows shrank past the 1% re-pin threshold". `TypedProject` (-21 of 92,307,
  0.02%) and `TypedSerialize` (-294 of 29,529, 0.996%) shrank inside the 1% slack (`LeanSqlBaseline.RESHRINK`). The tool
  wrote them anyway, which is harmless, but the sentence is wrong.
- **Fix:** run `//gates:local`, or let CI run on the PR. File the after-state per-case TSV and the channel B line diff.
  Correct the sentence.

---

## NOTES (checked, fine or latent)

### The variant check: same answer as the old form for every probed input
- **Inputs, as a JSON column and as a VARCHAR column** (`t1.sql`): an array, an empty array, JSON `null`, SQL NULL,
  nested arrays, mixed elements (`[null, 1, "a", {"b":2}, [3]]`), a big integer, `1.50`, `1e2`, `-0.0`, and constants.
  - The value, the type (`JSON[]`) and every raised text are identical: `'OBJECT'`, `'UBIGINT'`, `'VARCHAR'`, `'BOOLEAN'`
    and `'DOUBLE'`, each `Invalid Input Error: Expect variant that contains an 'ARRAY', but got '…'`.
  - JSON-null elements stay JSON null, not SQL NULL (`t7.sql`).
- **`__vj` collisions** (`t2.sql`):
  - A user column named `__vj`, qualified or not, in scope: the lambda parameter wins.
  - The value itself being that column: correct.
  - An outer lambda whose parameter is `__vj` and which feeds the check: correct, because the value stands in the list
    argument, outside the inner lambda's body.
  - A check nested inside a check: correct, for the same reason. The body is fixed text that reads only its own
    parameter.
- **Laziness:**
  - `error()` runs only on the failing branch inside `list_transform`. A row guarded by an outer `CASE WHEN ok` does not
    raise.
  - A constant non-array in an untaken branch (`CASE WHEN false THEN check('5') END`) does not raise. Constant folding
    does not evaluate it.
  - A `WHERE ok AND len(check(j)) > 0` does not raise on a filtered row.
- **Contexts:** GROUP BY the expression, a window `OVER (ORDER BY …)`, `list(… ORDER BY)`, a lateral `UNNEST`, nested
  laterals, uncorrelated and correlated scalar subqueries as the value, and a JDBC-bound `?` (`Prep.java`): all equal to
  the old form.

### Flatten's fold (`DuckDb.java:1286`) and the skipped second cast (`:1293`) are sound for every input, not only the tests'
- **The fold:**
  - The inner check's output is a `JSON[]` built by `CAST(json_extract(…,'$[*]') AS JSON[])`, or NULL. It never holds a
    SQL-NULL element.
  - As JSON it is an array or NULL, so a second check is the identity and can never raise.
  - Probed old-nested = new-nested = folded on arrays, JSON-null elements, objects inside, `1e400`, unicode, `[]`,
    `[null]`, `null`, SQL NULL, and a non-array, where the outer and inner errors are the same text.
- **The skipped cast:**
  - Every `Cast` to JSON renders as a JSON-typed expression: the generic `CAST(… AS JSON)`, the stored-Variant arm, or
    the `->>` arm.
  - `CAST(JSON AS JSON)` is the identity, so dropping the outer cast is exact.
- **Placement:** the fold is a database-neutral identity placed in the dialect. The records acknowledge that the
  lowering is the cleaner home for it.

### ORDER BY by name: structure, scope and the default
- **Structure:** the code matches a key to a projection by `SqlExpr.equals`, not by name. It skips Column, IntLit and
  StringLit keys (an IntLit key keeps its positional meaning), a shared expression (`same != 1`), an alias-less
  projection and a `PER_KEY` projection.
- **DuckDB already behaves this way:** its binder points an ORDER BY expression identical to a projection at that
  projection. Even `random()` showed this: `ORDER BY random()` sorted by the projected `r`. So old and new agree apart
  from alias-resolution collisions, which is M2.
- **Probes that pass** (`t3.sql`, `t5.sql`, `t10.sql`):
  - an output name shadowing an input column;
  - an alias shadowing a GROUP BY column (`SELECT g AS k, sum(b) AS g … GROUP BY g ORDER BY g`);
  - DISTINCT, a window alias, QUALIFY, a join;
  - `"all"`, `"order"`, `"x y"`, `current_date`, `user`, `rowid`, `today`;
  - a star beside an alias (star columns stay out of DuckDB's alias map, but lite's root `labeled()` writes them as
    aliases, which M2's check must count);
  - an exact duplicate alias, which is refused correctly; DuckDB itself silently takes the last one.
- **Confined to the statement-level ORDER BY:** `byOutputName` has one call site, `AnsiSqlRenderer.select()` (`:428`).
  Window `OVER (ORDER BY)` (`:1882`), aggregate ORDER BYs and every dialect's own windows use `sortKey` over their own
  lists. Snowflake's `select()` override bypasses `byOutputName`.
- **The default is safe:** with the method off, `byOutputName` returns `s.orderBy()` unchanged, so every other dialect
  writes byte-identical SQL. Nothing else in `AnsiSqlRenderer` changed. `HarnessText.DuckDb` and the test-only `DuckDb`
  subclasses inherit the method; it is the same database, so that is fine.

### Latent issues for any dialect that opts in later
- `byOutputName` checks `aliasIdent(chosen).equals(ident(chosen))`. But the ORDER BY reference is written by
  `columnRef(Column.derived(null, chosen))`, which goes through `columnName`. A case-sensitive dialect whose `columnName`
  quotes derived names differently would pass the check and still mismatch. Compare against `columnRef(...)` instead.
- MariaDB's `sortKey` wraps a key in `(x IS NULL)`, as the records note.

### The baseline (`core/src/test/resources/lean-sql/baseline.tsv`)
- 14 rows changed, all DuckDB, and every measure shrank or held. Statements, subselects and refused are unchanged.
  The totals: chars -24,399, plan JSON -24,510, repeated -15,604.
- Each re-pin is its own commit, dated, naming `bazel run //core:update_lean_sql_baseline` and the rows. That meets the
  file header's rule and AGENTS.md's guard-pin rule.
- Channel A's DuckDB deltas per group agree exactly with the records' lite-edition numbers: -11,664, then -13,474, then
  -14,566.
- Byte-identity to the tool's output cannot be shown without running it. Everything is consistent with it.

### The `LowerRelationDuckDbTest` golden
- The new `ELEMENTS` text is exactly what `variantElements` writes for a stored Variant column, `[CAST(t0.X AS JSON)]`.
- Both uses (`:755`, `:950`) still execute on DuckDB and check rows, so the test checks what it checked before.

### Rules
- The SQL is written into one `SqlWriter`, in order, with no pasted strings, and no `default ->` was added.
- No MIR type changed. The renderer building a `SortKey`/`Column.derived` is already done in `BigQuery.java:321`.
- No database is named outside a dialect.
- The refusals in `byOutputName` are not fallbacks: both outputs are correct SQL.

### DuckDB versions
- Probed on 1.5.6 only. The warehouse (1.5.5.1), Python (1.5.5) and DuckDB-WASM (1.5.4) also run lite's DuckDB SQL,
  through the datacube and python headless tests in `//gates:local`.
- They are the same 1.5 line, so the risk is low, but they are covered only if the local gate or CI runs.
