# Final audit: claude/product-fixes-f4703r (28d775fb) against main (e515db55)

Read only: `git diff origin/main origin/claude/product-fixes-f4703r`. Nothing built or run. I used FIXES.md to find
things, not as proof. Where Pure's answer is cited, I did not check it against a pinned legend-pure source (none
was read), except where a lite rule already on main states it.

Freeze rule: a finding BLOCKS only if it makes an answer wrong, turns CI red, or breaks a written rule. Everything
else is a NOTE.

## Findings

### F1. BLOCKS (wrong answer, a regression from main): the lean map drops its empty-source CASE over a body that may raise
- `core/src/main/java/com/legend/lowering/ListEncodings.java:190-210` (`ofOne(x, mayBeEmpty, body)`, `strictIn`),
  reached from `:141-142` (scalar channel) and `Lowerer.java:3844-3849` (window channel).
- The CASE (`WHEN x IS NULL THEN NULL`) is left out when x reaches the body through a `NULL_STRICT` call
  (`PLUS`, `TIMES`, `EQUAL`, ...). `strictIn` looks only for x. It does not check whether another operand of that
  call raises.
- In SQL, `NULL + COALESCE(b, ERROR(...))` still evaluates the ERROR. Dialects evaluate both operands of `+`;
  DuckDB is vectorised. In Pure, an empty source means the lambda is never applied.
- Example 1: `$p.a->map(a | $a + $p.b->toOne())` on a row where a and b are both empty.
  - Pure (and main): empty.
  - Branch: raises "Cannot cast a collection of size 0 to multiplicity [1]".
  - The toOne check is `Coercions.java:124-126`, `COALESCE(arg, ERROR)`.
- Example 2: the same with a body holding a range check (`SqlFn.RAISING`: a parse, ASIN, ...) on another operand.
- Main never evaluated the body for an empty source: `CASE WHEN src IS NULL THEN NULL ELSE list_get(list_transform([src], λ), 1) END`.
- Fix: keep the CASE whenever `SqlExpr.raisesWithin(body)`. The check exists and does not enter subqueries. Or check
  that no operand outside the x path raises.
- No test covers it: the MapOfOneTest cases have bodies that do not raise.

### F2. BLOCKS (narrow wrong answer; breaks a written rule): the lean map writes its source at each read of the parameter
- `ListEncodings.java:163-169` (`mapOfOne`: `param.equals(var) ... ? x`) and `Lowerer.java:3845-3847`
  (`inner.put(param, x)`).
- Pure's map binds the element once. Here a source that draws afresh is drawn once per read.
  - `random()->map(v | $v - $v)` is not 0.
  - `generateGuid()->map(g | $g + '-' + $g)` gives two different GUIDs.
- It passes the `ofOne(TypedMap)` gate, `ListEncodings.java:175-184`: upper 1, a primitive type, one parameter.
- The rule already on main, `UserCallInliner.java:458-476` (`readOnce`), refuses this for a let or parameter:
  "Pure's let and parameter bind one value; the substitution ... writes the term at each read, so each would draw
  again (`let r = random(); $r == $r` false)". `SqlFn.RAISING`'s javadoc (GUID) and `Fold.java:993` hold the same
  line in the dialect and fold passes.
- Main bound it once (`list_transform([src], λ)`).
- Fix: when `UserCallInliner.drawsAfresh(m.source())`, take the list path (or refuse by name, as `readOnce` does).
- Not run. Reachability is inferred from the types alone.

### F3. BLOCKS until the user rules: two register rows the user did not rule, one of them a moved PCT verdict
- `docs/SEMANTICS_REGISTER.md:338` (S482) and `:339` (S483). Both say "KNOWN, a follow-up ... the id reserved for the
  landing". Neither carries a ruling by the user.
- AGENTS.md (upstream-fidelity tenet): "A divergence that is not a row is a defect; a row the user did not rule is a
  defect too", and a departure is "POSTED to the user before it lands".
- S483 is a moved verdict. `pct/src/test/java/org/finos/legend/lite/pct/Test_LegendLite_MariaDB_RelationFunctions_PCT.java:45`
  adds `testExtendLeadAdjustDerivedOffset` as an expected failure ("Cannot cast a collection of size 0 to multiplicity
  [1]"). It passes on main. It is a toOne() check reached in an `if`'s untaken branch: a raise Pure would not
  evaluate. Any claim that "no PCT verdict moved" is wrong for MariaDB.
- S482: legend-engine's door now raises for a toOne() in model code (qualified property, constraint, milestoning
  filter, tdsContains), where legend-engine answers NULL. That is a new difference by the door's meaning. It needs
  the user's ruling per the tenet.

### F4. BLOCKS (CI red as committed, by design, until the user's word): pins held below the measure
Each of these guards fails on a grow, and the branch says the grows "stay at their pins" (28d775fb):
- `spec/.../rcorpus/lean-sql-baseline.tsv`, via `lean_sql_corpus_duckdb` / `_h2`: 33 grows (FIXES's count) held.
  Only 14 values were raised, with the user's "Yes on Sql pins" (see the pin list).
- `core/.../lean-sql/baseline.tsv`, via `LeanSqlBaselineTest`: 132 grows held; no value raised.
- `compatibility/test-runner/src/test/java/com/legend/OneEqualityLedgerTest.java:242`: `LINES = 13_857`. FIXES
  measures 13,862: red.
- `pct/src/test/resources/org/finos/legend/lite/pct/channelb/ratchets.tsv:12`: `channel_b.relation.judge.chars 1162880`.
  Measured 1,163,400: red.
- `datacube/test/bundle-budget.test.ts:573` (`BUDGET = 440_700`) and `:1060` (`TIMESERIES_BUDGET = 148_500`): 4 over
  per FIXES: red.
- `core/BUILD.bazel:1685-1686`: `ts_island_test` stays at `memory_mb = 512`. Out of memory is likely per the brief;
  not verified.

Holding them is correct under the guard-files rule: a pin moves up only on the user's word. But the branch cannot go
green until the user rules each grow, or the code shrinks back. Say so in the PR; do not present it as green.

## Notes (do not block)
- N1. `mapOfOne` does not call `lw.iterating`, unlike the list path. An object or class value in the body is refused
  loudly further down, never answered wrong (the gate requires a primitive source).
- N2. The window arm (`Lowerer.java:3844`) has no `TaggedList` guard. The scalar arm has one (`ListEncodings.java:141`).
  A mixed-type source on the window channel takes the lean path. It is unlikely to be reachable, since the source
  must be a primitive with upper 1.
- N3. `strictIn`'s `default -> false` is a conservative answer in an analysis switch, not a render switch. It is
  not an invariant-3 issue.
- N4. `Coercions.java:63-71`: the cast of a statically empty raise to its slot type goes through `PureSql.type`, which
  throws `IllegalStateException` for Byte (FIXES follow-up 6). The failure is loud, not wrong.
- N5. `Scalars.andAsPure` / `orAsPure` (`Scalars.java:2806-2835`) write a CASE only where a right operand raises. A
  raise in a left operand is evaluated first, as in Pure, so that is fine. FIXES follow-up 1 covers deeper nesting.
- N6. With the toOne check now in every lane (`Coercions.java:118-126`, the `valueLane` condition gone), any
  predicate pushdown or decorrelation that moves a predicate above its guard can now reach a check. FIXES follow-up
  3 tracks this. I found no concrete instance in the diff (inferred only).
- N7. DuckDB `list_contains` with a NULL needle (follow-up 10): answer unchanged from main as far as I read.
- N8. `core/src/test/resources/lanes/sqlite.txt` drops `UnionJoinMappedPropertyTest#joinMappedOnOneMemberOnly`
  (main:60). A fail moved to a pass, which is good, but it is a moved verdict to list in the PR.
- N9. A Postgres check (`coalesceArm` with a row term) writes its value two or three times. That is SQL size, not
  correctness, and it is already counted in the held pins.
- N10. A SQLite `json_quote(NULL)` edge for a JSON cast inside a lean-map body: inferred, not reproduced.
- N11. DataCube's case-insensitive `notEqual` drops empty values. Same as main; not new.

## Rule checks that passed
- The lowering writes no SQL text and no function names: new work is typed `SqlExpr` / `SqlFn` records (`ERROR`,
  `COALESCE`, `Case`, `NULL_STRICT`).
- No `default ->` was added to a render switch in any dialect.
- No new who-is-asking hook, flag or call site.
  - The dialect overrides (`checkAsCase` on ClickHouse, BigQuery, Databricks, Snowflake, Trino and MongoDB;
    Postgres's row term; MariaDB's typed raise) are dialect data.
  - The resolver's temporal-filter split is structural.
- Generated artifacts match their sources: the native claims, the dialect-capability docs, the datacube library
  text (`projects/timeseries/model.pure` and `datacube/src/pure-library-text.ts`), and `wasm/engine-routes.json`
  (two hashes re-pinned with a dated note).

## Every pin changed (old -> new, direction)
| Pin | Old -> new | Direction |
|---|---|---|
| `CoreContractLedgerTest.TEST_ONLY_DOORS` (`:270`) | 255 -> 254 | down |
| `OneEqualityLedgerTest` MOVED_IN `lowering/EqMember.java` (`:309`) | 370 -> 369 | down |
| `OneEqualityLedgerTest.LINES` (`:242`) | 13,857 -> 13,857 (measure 13,862) | held, red (F4) |
| `SqlFnSortedTest` IS_NULL users | Coercions removed | down |
| `lanes/sqlite.txt` | -1 line | down (N8) |
| corpus `lean-sql-baseline.tsv` | 14 values up, each `# UP 2026-12-05` citing "Yes on Sql pins" (RULINGS.md ruling 4, verified at 792e84a9: union, functionvariables, tdsContains x DuckDB/H2, chars/plan/repeated); 163 down; 33 grows held | 14 up WITH the user's word; rest down or held |
| core `lean-sql/baseline.tsv` | 85 down, 0 up; 132 grows held | down / held |
| `wasm/engine-routes.json` | 2 hashes re-pinned (a golden, filter `t0.qty > ?`) | golden |
| MariaDB relation PCT expected failures | +1 (`testExtendLeadAdjustDerivedOffset`) | up, unruled (F3) |
| channel B `relation.judge.chars` | 1,162,880 unchanged (measure 1,163,400) | held, red (F4) |
| datacube `BUDGET`, `TIMESERIES_BUDGET` | unchanged (4 over) | held, red (F4) |
| `ts_island_test` `memory_mb` | 512 unchanged | held |

No pin moved up without the user's word, except the MariaDB expected failure. That one is an allowlist growing
under S483, which the user has not ruled.

## Summary
Four blocking findings:
- **F1:** the lean map leaves out its empty-source CASE over a body with a raise, so it raises where Pure and main
  answer empty. One-line fix: guard with `raisesWithin`.
- **F2:** the lean map duplicates a fresh-draw source (`random()`, `generateGuid()`), breaking the rule
  `UserCallInliner.readOnce` already holds.
- **F3:** S482 and S483 are unruled register rows, and S483 is a MariaDB PCT pass turned into an expected failure.
- **F4:** CI is red by design: the lean-SQL grows (core 132, corpus 33), the OneEquality ledger (13,862 > 13,857),
  the channel B judge characters, the datacube bundle budgets, and possibly ts_island's memory.

F1 and F2 are code fixes in `ListEncodings.mapOfOne` / `ofOne` and the window arm. F3 and F4 need the user's word.

The rule checks passed: no SQL in the lowering, no `default ->` in a render switch, no new hook or flag. Every
raised pin except the MariaDB allowlist carries the user's ruling.
