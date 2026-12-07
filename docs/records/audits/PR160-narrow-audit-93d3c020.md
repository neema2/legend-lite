# PR #160: narrow audit after its build audit (a44c86b6, 25bc7d96, 93d3c020)

Filed verbatim (2026-12-07 ~04:40Z). An independent audit agent was given the commits and the rules, not the author's
conclusion. It read the code and ran nothing.

## Audit of PR #160 after its build audit (a44c86b6, 25bc7d96, 93d3c020)

Read-only: code and git history; no Bazel, no edits; worktree removed. The PR head contains current origin/main
(836bd31e).

**BLOCKERS:** none.

**SHOULD-FIX**

1. **The record's headline is now false** (`docs/records/build-postgres-b-2026-12-07/BUILD.md:10-11`): it still says
   Postgres.java "+9/-3 lines; two tests in `PostgresDialectTest`, one per arm". Against main Postgres.java is now
   +30/-2, with two new `PostgresDialectTest` cases plus a helper and a new test target/file. §6-§7 are accurate; the
   top summary is stale. Docs-only fix.

**NITs**

1. **Stale test name** (`PostgresDialectTest.java:102`): `aOneValuedSideOfInstancesIsReadInJsonbsOwnOrder` now asserts
   the declared-field order — the opposite of its name. The record's §2 lists it under that name.
2. **The same question, two answers on Postgres** (`Postgres.java:762-765`; record `:168`): the aggregate path
   (`extreme`) now takes DuckDB's declared-field order, but `LIST_MIN`/`LIST_MAX` still write `min(x)` over jsonb, so
   `[^P(..), ^P(..)]->min()` still fails at run. Postgres now answers an aggregate min over instances while failing a
   list min over the same instances. The follow-up at `:168` should say the aggregate path took DuckDB's order and the
   list path did not.
3. **Residual DuckDB differences (all unlikely to be reached):**
   - an instance held as JSON `'null'` (not SQL NULL) passes `x IS NULL` false, its fields all read NULL, and under DESC
     Postgres puts NULLs first, so MAX returns it (DuckDB ignores a NULL struct);
   - a NULL nested-struct field ties with a nested struct whose fields are all NULL (DuckDB ranks the NULL one greater);
   - a Variant/map/list-of-struct field is still ordered by jsonb's order;
   - a struct with no fields would render `ORDER BY x IS NULL, ))[1]` — a syntax error (the same gap `sortKey` already
     has for `LIST_SORT`).
4. **Tests don't cover NULL handling inside an instance:** `InstanceExtremePostgresTest` has no NULL-field or
   all-rows-NULL case; the windowed refusal test covers a struct only, not the JSON (Variant) branch.
5. **Guards not rerun after the fix:** `//core:guardrails` and `//core:census` last ran on c99bb112 (before 25bc7d96),
   and §6's "not run" list omits them. CI covers them.
6. **Duplicate helper:** `structOf` (`Postgres.java:2462`) repeats `typeOf(e) instanceof SqlType.Struct` (`:356`).
   Cosmetic.

**VERIFIED FINE**

- **The merge (a44c86b6):** `--remerge-diff` is empty (no conflicts to resolve). Its diff vs main is byte-identical to
  the PR's own diff from the merge base (3b336f7c), and its diff vs the PR head is byte-identical to main's changes.
  Nothing lost or gained.
- **Q1, the struct MIN/MAX form (`Postgres.java:2446-2457`):** `(array_agg(x ORDER BY x IS NULL, <key> ASC|DESC, ...))[1]`
  is valid on PG 16; field reads are `CAST((x -> 'f') #>> '{}' AS T)`, and `#>> '{}'` turns a JSON null into SQL NULL.
  `dir` is threaded correctly (MIN " ASC", MAX " DESC", `:2397-2398`), and `sortKey` appends it to every field,
  recursing into nested structs. The leading `IS NULL` key has no direction, so a NULL instance sorts last for both.
  All-NULL rows or no rows give NULL, as DuckDB's MIN does. NULL fields: Postgres puts NULLs last under ASC and first
  under DESC, so a NULL field is the greatest in both MIN and MAX; to my knowledge DuckDB's nested rule is "NULL
  compares greater" (not run on DuckDB to confirm). Ties on every declared field (incl. `__id`/`__type`) are equal values
  on DuckDB too, so any tied row is the same answer. The embedded cluster runs `--no-locale`
  (`EmbeddedPostgres.java:110`), so text compares bytewise, as DuckDB does.
- **Q2:** the JSON (Variant) arm is byte-identical to main; `aJsonColumnGroupsOneValueInJsonbsOwnOrder` still pins its
  text.
- **Q3, the windowed refusal (`Postgres.java:2548-2555`):** a named `DialectCapability`, with exactly the `extreme`
  arms' conditions (MIN/MAX, one argument, no ORDER BY, a JSON or struct argument); a Boolean argument still renders
  `bool_and/bool_or(...) OVER`. Nothing that worked on main is refused: on main a windowed JSON MIN/MAX rendered
  `(array_agg...)[1] OVER` (a syntax error) and a windowed struct one rendered `MIN(jsonb) OVER` ("function does not
  exist"). No PCT pin or channel B ledger row carries `min(jsonb)` or an `OVER` syntax error.
- **Q4, the tests:** `InstanceExtremePostgresTest` fails with the first version's arm (jsonb order with `age` stored
  first: MIN b/1 not a/2, MAX a/2 not b/1). It also pins `dir` (ASC alone would make MAX a/2) and the `IS NULL` key
  (without it, DESC NULLS FIRST makes MAX the NULL row). The target matches `window_read_through_a_list_postgres_test`
  field for field (data, jvm_flags, select, runtime_deps, `EMBEDDED_POSTGRES_COMPATIBLE`, deps, visibility), is
  excluded from core_tests_lib (`core/BUILD.bazel:686-688`) and listed in the core lane's Postgres list
  (`gates/BUILD.bazel:122-123`). No other glob compiles it; its strings are not parser-equivalence snippets. The
  JSONB[] and DECIMAL(18, 6)[] list-slot cases are added.
- **Q5, rules and pins:** no `default ->`, no fallback, no hook, flag or call site added (`structOf`'s null means only
  "not a struct"). No guard, ledger or pin file changed against main.

**The build audit's findings:**

| Finding | Status |
|---|---|
| SHOULD-FIX 1 (struct MIN/MAX in jsonb's order) | Fixed |
| SHOULD-FIX 2 (round did not cover what lands) | Merged forward and narrow round rerun; the other Postgres-backed core targets left to CI and recorded (§6) |
| Nit: windowed MIN/MAX was a syntax error | Fixed, refused by name |
| Nit: `carrier()` answers JSONB for Tagged | Left on purpose, recorded as a follow-up |
| Nit: tests covered VARCHAR[] only | Fixed |
| Nit: GATES.md row lacked "Linux only in CI" | Fixed |

- **Q6, the record (93d3c020):** §7 describes the code truthfully (three list slots; MIN a/2 and MAX b/1; the windowed
  refusal). Its run results can only be checked by running them. The one false claim is the stale headline (SHOULD-FIX 1).

**Verdict:** land after fixes (the record's headline; the nits are optional).
