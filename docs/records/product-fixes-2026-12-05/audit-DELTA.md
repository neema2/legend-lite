# Delta audit: PR #154, 28d775fb..5f5753024f (claude/product-fixes-f4703r) against main e515db55

Read only. Nothing was built or run. Commit messages and FIXES.md were used to find things, not as proof. Pure's answers
below are the rule the audit already relies on: a map over an empty value never applies its function, so it answers empty.

Verdict: **BLOCKERS 1, NOTES 7**

## Blocker

### B1. F1 is not closed: a parse written as a cast is not counted as a raise, so the CASE is still dropped
- Where: `core/src/main/java/com/legend/lowering/ListEncodings.java:194-196` (`ofOne`) and `:217-230` (`raisesOutside`).
  `raisesOutside` asks `SqlExpr.raisesItself`, and that method leaves casts out on purpose
  (`core/src/main/java/com/legend/sql/SqlExpr.java:86-102`: "Casts are left out, measured").
- Pure's parse functions that are lowered as a bare `SqlExpr.Cast` of text:
  - `parseFloat`: `castFamily(FLOAT, AT_STRING_PARSE_FLOAT)` at `Scalars.java:2087`, which builds `new SqlExpr.Cast(args.get(0), ...)` (`Scalars.java:2313-2317`);
  - `parseBoolean`: `Scalars.java:2143`;
  - `parseDecimal` over a column: `Scalars.java:2121-2122`, `Cast(RTRIM(s), DECIMAL)`.
  
  None of these is in `SqlFn.RAISING`, so `raisesOutside` answers false. The codebase already treats such a cast as
  raising in two other places: `SqlExpr.mayFailToParse` (used by `raisesNothing`), and `LetBinding.canRaise`/`castCanRaise`
  (`lowering/LetBinding.java:62-85`, "a cast of anything but a literal").
- Example: a class with `qty: Float[0..1]` and `px: String[1]`, and a row where `qty` is empty and `px = 'n/a'`.
  The query is `T.all()->project(~[v: t | $t.qty->map(q | $q * $t.px->parseFloat())])`.
  - Pure (and main): `v` is empty for that row, because the function is never applied.
    Main writes `CASE WHEN qty IS NULL THEN NULL ELSE list_get(list_transform([qty], ...), 1) END`; the ELSE is not
    evaluated for that row.
  - Branch: `strictIn` is true (`TIMES` reaches `qty`), and `raisesOutside` is false (a `Cast` is not `raisesItself`).
    So it writes `qty * CAST(px AS DOUBLE)`. DuckDB and Postgres evaluate both operands and raise a conversion error.
  - This is a wrong answer and a regression from main, of exactly the class F1 named. The fix's own javadoc names "a parse".
  - The window channel takes the same `ofOne` (`Lowerer.java:3846-3853`), so it has the same gap.
- Fix (one line): in `raisesOutside`, use the predicate that counts casts. Either `LetBinding.canRaise`'s rule
  (`RAISING` plus `DIVIDE`/`MOD`/`SQRT`/`LN`/regex, plus casts that can fail), or `raisesItself || (e instanceof Cast c && mayFailToParse(c))`.
  Add a `MapOfOneTest` case with `parseFloat`.

## Answers to the questions

### 1. F1
- **Fixed:**
  - the toOne check `COALESCE(arg, ERROR)`. The `ERROR` call is reached through `children()`, outside `x`, so the CASE
    stays; the test at `MapOfOneTest.java:80-83` covers both channels;
  - every `SqlFn.RAISING` call (PARSE_INT, CAST_FLOAT, PARSE_DATE, STRPTIME, ASIN, ...);
  - `CheckedOne`, `CheckedDefects`, `CheckedChildValue`, `RaiseText` (an Integer divide's zero guard among them,
    `DecimalKindRules.java:61-72`);
  - raises nested under a `Case`, a `COALESCE`, a `Lambda` or a `FoldCall`, since the walk follows `children()`;
  - both channels: the scalar channel's `mapOfOne` and the window arm both go through `ofOne(x, mayBeEmpty, body)`.
  - Operator precedence (`!mayBeEmpty || strictIn && !raisesOutside`) is right.
- **Still missed:**
  - parse casts (B1);
  - Float or Decimal `DIVIDE` by zero on Postgres or H2 (N1);
  - a raise inside a subquery (N2).
- **Cost only, not a blocker:**
  - The CASE is now kept for any raise anywhere in the body, including one already guarded by its own CASE or
    COALESCE that would never fire when `x` is NULL.
  - It is also kept for a raise in `x`'s own subtree when the body reads `x` in a rewritten form (for example a cast of
    `x`), because `e.equals(x)` then misses.

### 2. F2
- **Fixed on both channels:**
  - scalar: `ListEncodings.java:141` adds `!drawsWithin(mSrc)`, which takes `map(...)`, `list_transform([src], ...)`, and
    binds the draw once;
  - window: `Lowerer.java:3846-3849` sends the map to the scalar channel. There it either takes the list form or refuses
    a lag by name; neither is a wrong answer.
  - `drawsWithin` walks `children()` with `Fold.nondeterministic`, so `SqlFn.drawsAfresh` covers `RANDOM` and `GUID`.
    These are the only two such functions in `SqlFn`, mapped from `random()` and `generateGuid()` at `Scalars.java:539,544`.
- **Missed only inside a subquery** (`children()` does not enter `ScalarSubquery`), and only inferred (N3).
- The list form's optional CASE writes `src` twice (`ListEncodings.map`). That does not matter, because a draw is never
  NULL.

### 3. `ts_island_test` split
- **Memory:** `core/BUILD.bazel:1686` (`ts_island_test`, `memory_mb = 512`, `-Dts.backend=duckdb,sqlite`) and `:1716`
  (`ts_island_h2_test`, `memory_mb = 1024`, `-Dts.backend=h2`). This matches the commit message (512 and 1024).
- **Database coverage:** `TestBackends.inProcess()` is the backends extending `InProcessBackend`: DuckDB, H2 and SQLite
  (MongoDB, the server backends and the warehouse answer false). So every per-database loop (`backends()`, `same(...)`)
  runs each of the three exactly once across the two targets. Nothing is dropped.
- **Duplicated, not dropped:** the one-database cases (`one()`, `deep()`, direct `TestBackends.platform()`) run on DuckDB
  in both targets. The commit says so; it only costs time.
- **Extra coverage:** `backends().get(0)` (`aVariableOfTheEnclosingPureIsAValue`'s refusals) now also runs on H2. Those
  refusals are compile-time, so H2 should give the same answer.
- **Lanes:** the new target is in `//gates:core` (`gates/BUILD.bazel:97`), and `core` is in `lanes`, so CI's lane
  guard is satisfied.
- **The finish-line pin:** `ts.backend` 7 -> 6 in `SystemOneEditionFinishLineTest:400` is a shrink: `one()` no longer
  reads the property.
- **Server lanes are unchanged:** `ts_island_postgres_test` and `ts_island_snowflake_test` name one server backend, and
  `one()` still returns it.

### 4. Pins
- **Every raised pin carries a dated note naming the user's word.** All match `RULINGS-PR.md` rows 3-6 and 8 on c07:
  - `OneEqualityLedgerTest:242-245`: 13,857 -> 13,862;
  - `ratchets.tsv`: chars 1,162,880 -> 1,163,400 and plan 21,320,443 -> 21,327,502, each with a `#` note;
  - `bundle-budget.test.ts`: `BUDGET` 442,700, `ENGINE_BUDGET` 428,100, `TIMESERIES_BUDGET` 150,200, `WIDGET_BUDGET` 456,500;
  - corpus `lean-sql-baseline.tsv`: 33 values up (16 DuckDB, 17 H2), 0 down. Each row carries a `# UP 2026-12-06`
    note, and the six `# UP 2026-12-05` notes are intact;
  - core `lean-sql/baseline.tsv`: 132 values up, 0 down (measured by diffing the two revisions), dated in commit
    2d15f74941. That is the file's own stated convention: "a change is dated in its commit".
- **What moved in the core baseline:** the changed columns are chars (49), plan (48), repeated (27) and subselects (8).
  No `statements` or `refused` value moved, so no verdict moved there.
- **No other pin moved up.** `SystemOneEditionFinishLineTest` went down. The MariaDB PCT expected failure only gained
  a comment citing ruling 1.
- **Whether the grows come from the toOne check:**
  - The corpus rows are the tests S482 names (`forcedselfjoin`, `businessdate`, the qualifier tests, `tdsContains`), plus
    `snapshot`/`processingSnapshot`/`adjust`/`resultSourcing`/`objectGroupBy` (milestoning filters and qualifiers).
    That fits a check in model code.
  - Each row grows by a few tens of characters per statement, and `statements` is unchanged.
  - Spot check: the core rows for DuckDB `TypedSort`, `TypedLimit` and `TypedExtendWindow` at 28d775fb equal main's
    values (held). At head they rise by +250, +50 and +100 chars. That matches FIXES' measure of a toOne in a sort key.
  - Not verifiable without running: whether part of the core's window-family growth is F1's restored CASE rather than
    the toOne check. The count of grown values (132) is the same as before F1, so F1 added no new grown cell.

### 5. Other rules
- **Rules that hold:**
  - No SQL text or function names in the lowering. The new code builds `SqlExpr`/`SqlFn` records only.
  - No `default ->` was added to a render switch.
  - No fallback: the window arm's route to the scalar channel either lowers correctly or refuses by name.
  - No new hook or flag.

## Notes (do not block)
- **N1. `DIVIDE` of Float or Decimal is also not counted.**
  - Where: `DecimalKindRules.java:73`, an unguarded `SqlFn.DIVIDE`.
  - Example: `$t.qty->map(q | $q + $t.a / $t.b)` with `qty` empty and `b = 0.0` raises "division by zero" on Postgres
    and H2. Main's CASE answered empty.
  - Lite's Float divide-by-zero answer already differs by database (DuckDB gives Infinity or NULL), so this is a note.
    The B1 fix with `LetBinding.canRaise`'s set would cover it too.
- **N2. Raises inside a subquery are not seen.** Like `raisesWithin`, `raisesOutside` does not enter a `ScalarSubquery`.
  - Example: a body like `$q + $t.items->map(i | $i.n->toOne())->sum()`, if lowered as a correlated aggregate subquery,
    raises on Postgres. Postgres evaluates all arguments of a strict `+` before testing for NULL. Main's CASE kept it lazy.
  - Inferred, not run. On DuckDB, decorrelation may raise on main too.
- **N3. `drawsWithin` does not enter a subquery either.**
  - Example: a source like `$t.items->map(i | random())->first()`, if lowered as a scalar subquery, would be written
    once per read.
  - Inferred, not run; unlikely in practice.
- **N4. The dated notes in `ratchets.tsv` will be dropped by its generator.**
  - `PctRatchets.main` writes only its header (`PctRatchets.java:72`), so `//pct:update_ratchets_test`
    (`gates/BUILD.bazel:587`, in `//gates:heavy`) now differs from the committed file by the two `#` lines.
  - A run of `//:update_generated` or `//pct:update_ratchets` will erase the notes, as the corpus generator already does
    for its own.
  - Not in a CI lane (heavy only; `gates-run.yml` excludes heavy). The parser skips `#` lines (`PctRatchets.java:100`),
    so gate 9 reads it fine.
- **N5. `drawnTwice` in `MapOfOneTest.java:121-140` passes on any backend that refuses with "without a list encoding".**
  - It does not check that the refusing backend is H2, so a DuckDB or SQLite regression to that refusal would pass
    silently.
- **N6. The window arm still has no `TaggedList` guard**: the earlier audit's N2, unchanged.
- **N7. B1's gap also means FIXES.md overstates F1.**
  - The new FIXES text says "The CASE now stays wherever the body raises outside its reads of x". Under lite's own rule
    (`mayFailToParse`), that is not true for parse casts.
  - The FIXES record and the S-row (if any) should be corrected with B1's fix.

## Blockers, one line each
- B1: `ListEncodings.raisesOutside` (`ListEncodings.java:217-230`) uses `SqlExpr.raisesItself`, which excludes casts.
  So `$t.qty->map(q | $q * $t.px->parseFloat())` (also `parseBoolean`, and `parseDecimal` over a column) still drops the
  empty-source CASE. It raises a conversion error where Pure and main answer empty, on both channels.
