<!-- An independent audit's report, filed verbatim (a subagent's read-only audit; the orchestrator's brief named the commit in the file name). -->

## Audit of PR #160 (claude/build-postgres-b-f4703r, 0ecc4843): two Postgres dialect fixes, channel B moved into pct_postgres

No blockers. Two should-fix items and a few nits. I read the code and used grep and git only; I ran nothing.

**BLOCKERS:** none.

**SHOULD-FIX**

1. **The struct arm in `extreme` picks by jsonb's own order, not a real min/max** (`Postgres.java:2442-2447`).
   - The same file says jsonb's order differs from DuckDB's for structs: `sortKey`, `Postgres.java:686-689`, sorts struct fields in declared order for exactly that reason.
   - For the one caller that needed the fix, the answer is right. `SideEqualities.single` only sees sides that hold at most one value (`bothOne`, `SideEqualities.java:235-238`). With at most one row, `(array_agg(x ORDER BY x NULLS LAST))[1]` equals MIN exactly, NULL when there are no rows.
   - The problem is that the arm fires for every MIN or MAX whose argument is a struct, not only that caller. Other paths that build one: the `collection::min<X>` / `max` aggregates (`Aggregates.java:45-46`), `uniqueValueOnlyAgg`'s MAX (`CollectionLanes.java:506`), and `reducedOverRelation` (`Scalars.java:3612`).
   - Concrete scenario: two rows of a struct declared `(name, age)`, `{"name":"b","age":1}` and `{"name":"a","age":2}`. jsonb compares `age` first, because it stores shorter keys first, so MIN is b/1. DuckDB's MIN over the struct compares `name` first and gives a/2.
   - Before this PR such a query failed with `min(jsonb) does not exist`. Now it would silently give a different answer from DuckDB. That contradicts the record's own follow-up 1, which says the order of instances is the user's choice.
   - No product path has been shown to reach this, so it is latent.
   - Fix: order a struct by `sortKey`, with a leading `x IS NULL` key to keep NULLs last. Or at least record the choice in the follow-ups.

2. **The round does not cover what is landing.**
   - It ran on base 3b336f7c. `origin/main` is now at 836bd31e (#159). None of the 7 files overlap, but this lane now gates every push.
   - The projection arm changes product Postgres SQL for any NULL-typed value in a list slot, not only the judges' CASE. The core lane's Postgres-backed targets (`gates/BUILD.bazel:65-121`: `postgres_arm_test`, `sql_parity_postgres_test`, `cypher_parity_postgres_test`, `relation_to_one_postgres_test`, `window_read_through_a_list_postgres_test`, and others) were not run.
   - Either rerun after a rebase, or let PR CI run them on the merge ref, and have the record say what was not run.

**NITs**
- A windowed MIN or MAX over a struct now renders `(array_agg(...))[1] OVER (...)`, because `AnsiSqlRenderer.java:1839-1845` appends OVER after the reducer. That is a Postgres syntax error, replacing a clearer "min(jsonb) does not exist". It was already true for JSON. Refusing it by name would be better.
- `carrier()` answers `JSONB` for `SqlType.Tagged` instead of refusing (`Postgres.java:367-375`). The new arm can reach it for an `Array(Tagged)` slot (`SqlTyping.java:66`). The same was already true of the arm at `:1379`.
- The tests cover `VARCHAR[]` only. There is no case for a list of structs (`JSONB[]`) or a Decimal element.
- The `pct_postgres` row in `docs/GATES.md:26` does not say "Linux only in CI" for the lite lane, as the `pct_h2` row does.

**Verified fine**
- **Reach:**
  - The only place that constructs `com.legend.sql.dialect.Postgres` is `Databases.java:90`.
  - Nothing extends it. ArchitectureTest forbids extending a dialect outside its package. `TsSql` extends an unrelated `protocol.sql.PostgresDialect`, and Trino extends `AnsiSqlRenderer`.
  - `single` is reached only from the test runner (`VerdictSql`, and `DatabaseJudge` through `SideEqualities.boundOnce`); `RootComparison` never calls it.
- **The new cast's type** follows the existing list conventions (`Postgres.java:1084`, `1379`, `1622-1634`):
  - scalars and decimals keep their own type: `DECIMAL(p, s)[]`, `NUMERIC(38)[]`, `DATE[]`, `TIMESTAMPTZ[]`;
  - struct, nested-list, map and JSON elements become `JSONB[]`;
  - `DECIMAL_TEXT` fails loudly.
  - No `default ->` arm is added, and no silent default.
- **Fix location:** both fixes are in the dialect, where invariant 3 puts SQL rendering. They correct Postgres SQL that failed; they do not hide a disagreement between the judges.
- **Tests:** each would fail without its arm. Test 1 would render `MIN("__a"."__o")`. Test 2 would fall through to `super.projection` and render the bare CASE.
- **Gate:**
  - No new job: `gates-run.yml` changes only a title, and the matrix keys are unchanged.
  - The lane keeps `ci-linux-only`, so `tools/ci/lane-flags.sh:21` filters it on macOS and Windows. linux-arm runs only the warehouse lane.
  - It needs the same Postgres data and platform compatibility as channel A, on a runner that is not root.
  - The H2 lane and the other heavy members are unchanged, and the lane guard is still satisfied (`lanes` → `pct_postgres`).
- **The record's claims:**
  - The counts add up: 1,155 + 6 = 1,161, split Essential 4, Grammar 1 (`first`), Standard 1 (`hashCode`), which I confirmed from the outcome files.
  - The ledger's 88 `postgres-lite` rows are unchanged, and none of the six tests is a row.
  - `Postgres.java` is +9/-3 as stated.
  - Follow-up 1 is confirmed in the code at `Postgres.java:762` (`min(` over jsonb).
  - Follow-up 2 (`MIN(*)`) cannot be checked without running it.
