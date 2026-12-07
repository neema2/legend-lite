# Channel B at the lite door on Postgres 16, per push: the two Postgres defects fixed (2026-12-07)

The build of follow-ups 5c3 and 5c4 of `docs/records/build-both-judges-2026-12-06/BUILD.md` (section 3): six PCT
bodies on which lite's two judges disagreed on Postgres, which kept `//pct:pct_channel_b_lite_postgres` out of per-push
CI. Branch `claude/build-postgres-b-f4703r`, on `main` at 3b336f7c. The spike it came from:
`claude/spike-postgres-b-f4703r` at 5fde6d92 (the same two arms, measured first).

## The numbers first

- The fix: one file of product code, `core/src/main/java/com/legend/sql/dialect/Postgres.java`, **+30/-2 lines against
  `main`** (measured on 93d3c020: the two arms of the first build, +9/-3, then the audit's declared-field order for an
  instance's least and greatest and the windowed refusal, section 6).
- Tests: five cases in `PostgresDialectTest` (one per arm, each red without its arm; the windowed refusal's two
  branches, an instance and a Variant; the list slot's three element kinds) and a new target,
  `//core:instance_extreme_postgres_test` (`InstanceExtremePostgresTest`, three cases on the embedded Postgres 16, each
  answer also asked of DuckDB over the same rows as structs), in the core lane's Postgres list.
- The six bodies: all PASS at the lite door, both judges agreeing on the answer the host judge already gave.
- `//pct:pct_channel_b_lite_postgres`: 3 of 5 suites red before, 5 of 5 green after; its census rises by exactly the
  six (Essential 315 -> 319, Grammar 124 -> 125, Standard 187 -> 188; Relation 437, Unclassified 92 unchanged). Its
  ledger (`channelb/ledger.tsv`, lane `postgres-lite`, 88 rows) is unchanged: no row added, none stale.
- The lane moves from `//gates:heavy` into `//gates:pct_postgres` (no new CI job).
- No register row: both arms make Postgres answer what every other database already answers.
- No numeric pin moved (the round below).

## 1. The two causes

**5c3, `ERROR: function min(jsonb) does not exist`** (`first::testFirstComplex`, `find::testFindInstance`,
`find::testFindUsingVarForFunction`, `head::testHeadComplex`). The judges' comparison of two sides that each hold at
most one value reads each side as its least value: `lowering/SideEqualities.single` (`SideEqualities.java:95`) is
`MIN` over the side's rows, which for an instance sent `SELECT MIN("__a"."__o") AS "__v" FROM __a_0`. Postgres holds an
instance (a `SqlType.Struct`) as jsonb (`Postgres.heldAsItself`, `carrier`), and jsonb has an order but no `MIN`.
`Postgres.extreme` already had the arm for that, an ordered `array_agg(...)[1]` (written for a Variant column,
`aJsonColumnGroupsOneValueInJsonbsOwnOrder`), but it fired on `isJson(arg)` alone, which reads `SqlType.Scalar.JSON`:
a struct fell through to plain `MIN`. The defect is the dialect's (Postgres writes the least of a value it holds as
jsonb), not the shared lowering's: `MIN` is the right reading of a side of at most one value, and DuckDB and the others
compare structs natively. Switching `single` to `ANY_VALUE` was the alternative and was not taken: it would change the
SQL of every database.

**5c4, `ERROR: UNION types text and character varying[] cannot be matched`** (`hashCode::testHashCode`,
`parseDate::testParseDateTypes`). Not the mixed-list jsonb carrier. A body's typed verdicts run as one batch, a
`UNION ALL` of its members (test-runner `testplan/VerdictSql.java`, the batch at about :875-906). An
`assertInstanceOf` the planner decided true (`VerdictSql.typedInstanceOf`) writes its value slot, a list, through
`typedRow`'s failure CASE as `CASE WHEN TRUE THEN NULL ELSE NULL END`: `SideEqualities.nullOf` is a bare NULL for a
list, and a CASE of NULLs has no type of its own, which Postgres types as text. Another member's branch writes the same
slot `CAST(NULL AS VARCHAR[])`, and the UNION cannot match the two. `Postgres.projection` already typed a value with no
type of its own by its slot for a scalar, a Decimal and a struct slot (2026-10-19); a list slot was missing.

## 2. The fixes (`Postgres.java`)

- `extreme`: a struct argument takes an arm of its own, an ordered `array_agg(...)[1]` by the struct's fields in their
  declared order (`sortKey`), a NULL instance last (as amended after the audit, section 6; the first version reused
  the JSON arm, jsonb's own order).
- `projection`: a value with no type of its own in a list slot is cast to the slot's type, its elements' carrier
  followed by `[]` (`VARCHAR[]` here; `JSONB[]` for a list of instances), as the scalar, Decimal and struct slots
  already were (+5/-3 lines).

Tests (`core/src/test/java/com/legend/sql/dialect/PostgresDialectTest.java`):
- `aOneValuedSideOfInstancesIsReadByItsDeclaredFields` (named `aOneValuedSideOfInstancesIsReadInJsonbsOwnOrder` until
  the audit of 93d3c020: it asserts the declared-field order of section 6): `SideEqualities.single` over rows of a
  struct, rendered by `Postgres`. Red without the struct arm of `extreme` (measured: `SELECT MIN("__a"."__o") AS
  "__v"`), the other test green.
- `aListSlotWithNoTypeOfItsOwnIsTheSlotsType`: a projection of `CASE WHEN TRUE THEN NULL ELSE NULL END` into a
  `VARCHAR[]` slot. Red without the list arm of `projection` (measured: `SELECT CASE WHEN TRUE THEN NULL ELSE NULL END
  AS "__s1"`), the other test green.

## 3. The reach question: can a product query reach a MIN or MAX of instances on Postgres?

**The type-checker does not refuse it**: `meta::pure::functions::collection::min<X>(values:X[*])` and `max` admit a
class. But **no product query found reaches the changed arm**, and the plans of every probe are byte-identical with and
without the fix (measured with a probe test, never committed, on this branch and with `Postgres.java` at 3b336f7c):

| Query (a class `pg::P` mapped to a Postgres table) | Plan |
|---|---|
| `[^pg::P(...), ^pg::P(...)]->min()` and `->max()` | the list's own minimum, `LIST_MIN`/`LIST_MAX`: `SELECT (SELECT min("__x") FROM unnest(CAST(ARRAY[jsonb_build_object(...), ...] AS JSONB[])) ...)`, not `extreme` |
| `[^pg::P(...)]->min()` | the one value itself, no aggregate |
| `pg::P.all()->min()`, `->max()` | refused by name: `DialectCapability: LIST_MIN over Typed[type=VARCHAR, nullable=false] reached Postgres: a list of unknown element type` (and `LIST_MAX`) |
| `pg::P.all()->groupBy([p|$p.name], [agg(p|$p, y|$y->min())], ['n', 'm'])` | `MIN(*)`, not `extreme` |
| `[^pg::P(...)]->first() == [^pg::P(...)]->first()`, `[^pg::P(...)]->head() == ^pg::P(...)` | the product's own `==`, comparing the two instances in place: no `MIN` |
| `pg::P.all()->first() == pg::P.all()->last()` | refused by name: `DialectCapability: LIST_GET over Typed[type=VARCHAR, nullable=false] reached Postgres: a list of unknown element type` |

`SideEqualities.single` is called by the test runner alone (`testplan/VerdictSql`, `testplan/DatabaseJudge`); the
product planner's uses of `SideEqualities` read a `MIN` over a text mark (`everyValueRead`), never over an instance. So
the arm changes no product answer found, and no register row is written.

**Two pre-existing product defects the probe found, not fixed here (follow-ups for the user):**
- a list of instances' `min()`/`max()` on Postgres plans `min("__x")` over jsonb (the first row above): Postgres has no
  `min(jsonb)`, so it fails at run as 5c3 did. Fixing it is the same choice of order, the user's: what is the least of
  two instances (Pure has no order on a class; jsonb's own order is an artifact of Postgres).
- `groupBy` with `agg(p|$p, y|$y->min())` over a class plans `MIN(*)` on Postgres (the fifth row): a lowering defect on
  every database, refused nowhere.

## 4. The gate

- `gates/BUILD.bazel`: `//pct:pct_channel_b_lite_postgres` is in `//gates:pct_postgres` beside `//pct:pct_postgres`,
  and out of `//gates:heavy`.
- `pct/BUILD.bazel`: the lane's five tests and its suite lose the `manual` tag (`ci-linux-only` kept, as H2's lite
  lane); the comment says why.
- `.github/workflows/gates-run.yml`: the pct_postgres job's title is "PCT on Postgres 16, and channel B at the lite
  door" (no apostrophes: a single-quoted shell string).
- `docs/GATES.md`: the `pct_postgres` row names the lane; the `heavy` row no longer does.
- `bazel query 'tests(//...) except tests(//gates:lanes) except tests(//gates:heavy)'` is empty: every test is still
  in some lane or in `heavy`.

## 5. The round

Run on c99bb112 (the code and the gate as landed; this section is the one change after it) in this container, root,
every target through `tools/postgres/as_unprivileged.sh ubuntu`, one invocation, `--cache_test_results=no --jobs=3
--local_test_jobs=2`, 448 s: **30 of 30 test targets pass.**

| Target | Result |
|---|---|
| `//pct:pct_channel_b_lite_postgres` (5 suites) | pass; census Essential 319/26, Grammar 125/12, Relation 437/32, Standard 188/17, Unclassified 92/1 (pass/error), the 88 ledger rows matched, no disagreement |
| `//pct:pct_postgres` (channel A, 5 suites) | pass; 345/137/469/205/93 test cases, as on main (no expected failure became a pass) |
| `//gates:pct_h2` (`pct_h2` 5 suites, `pct_channel_b_lite_h2_relation`, `engine_lane_h2` 0-4) | pass |
| PCT channel B on DuckDB (`//pct:pct_channel_b_{essential,grammar,relation,standard,unclassified}`) | pass |
| `//core:core_tests_sql` (the two new `PostgresDialectTest` cases among them) | pass |
| `//core:lean_sql_baseline_test` (the product's SQL size pins) | pass: no pin moved |
| `//core:guardrails`, `//core:census` | pass: no pin moved |

The spike measured the same 23 PCT and core targets on 5fde6d92 (the fix alone) with the same answers.

## 6. After the independent audit of PR #160 (2026-12-07)

No blockers. Fixed forward on this branch, after a forward merge of `main` at 836bd31e (#159):

- **SHOULD-FIX 1, a silent different answer.** The struct arm fired for every MIN or MAX over a struct, not only
  `SideEqualities.single`'s side of at most one row: `collection::min`/`max` as aggregates (`Aggregates.java:45-46`),
  `uniqueValueOnlyAgg`'s MAX (`CollectionLanes.java:506`), `reducedOverRelation` (`Scalars.java:3612`). Ordered by
  jsonb's own order (an object's keys in their storage order, shorter keys first), the least of `(name, age)` rows
  `{b, 1}` and `{a, 2}` was `{b, 1}` on Postgres and `{a, 2}` on DuckDB: an error before the fix, a quietly different
  answer after it. The arm now orders by the declared fields (`sortKey`, which exists for that reason: a list's sort of
  structs), with a leading `x IS NULL` key so a NULL instance stays last. **This aligns Postgres with DuckDB and decides
  nothing more**: which order an instance has is the user's open question (the first opened follow-up below).
  Test: `//core:instance_extreme_postgres_test` (`InstanceExtremePostgresTest`, its own target, in the core lane's
  Postgres list), the two rows above and a NULL on the embedded Postgres 16: MIN `a/2`, MAX `b/1`. Red with the first
  version's arm (measured: section 7).
- **Nit, refused by name.** A windowed MIN or MAX over a value held as jsonb (a Variant or an instance) rendered
  `(array_agg(...))[1] OVER (...)`, a Postgres syntax error (`AnsiSqlRenderer`'s window appends OVER). `Postgres.windowCall`
  now refuses it by name, beside the ordered-set aggregates it already refused: `DialectCapability: MIN over a window of
  a value held as jsonb reached Postgres, ...`. Test: `PostgresDialectTest.aWindowedLeastOfAnInstanceIsRefusedByName`.
- **Tests for the projection arm:** a list of instances (`JSONB[]`) and of Decimals (`DECIMAL(18, 6)[]`) beside the
  `VARCHAR[]` case (`aListSlotWithNoTypeOfItsOwnIsTheSlotsType`).
- **`docs/GATES.md`:** the `pct_postgres` row says the lite lane is Linux only in CI, as the `pct_h2` row does.
- **What this branch's rounds did not run:** the core lane's Postgres-backed targets (`gates/BUILD.bazel`'s core lane,
  `//core:postgres_arm_test`, `//core:sql_parity_postgres_test`, `//core:sql_island_postgres_test`,
  `//core:data_loads_postgres_test`, `//core:pure_meaning_postgres_test`, the timeseries, IQ and Cypher Postgres
  parities, `//core:store_writes_postgres_test`, `//core:relation_to_one_postgres_test`,
  `//core:window_read_through_a_list_postgres_test`, `//compatibility/test-runner:data_delivery_matrix_postgres_test`)
  except the new `//core:instance_extreme_postgres_test`: they run in the pull request's CI on the merge ref.

## 7. The narrow round after the audit (on 25bc7d96)

On 25bc7d96 (the audit's fixes, on the forward merge of `main` at 836bd31e), this container, root, every target through
`tools/postgres/as_unprivileged.sh ubuntu`, one test invocation (205 s), then the corpus (180 s):

| Target | Result | Against the merge ref's round (`refs/pull/160/merge` at bc10e0d8) |
|---|---|---|
| `//core:core_tests_sql` (`PostgresDialectTest`: the amended struct case, the windowed refusal, the three list slots) | pass | -- |
| `//core:instance_extreme_postgres_test` | pass (MIN `a/2`, MAX `b/1`) | new; measured red with the first version's arm, jsonb's own order: `expected: <a/2> but was: <b/1>` |
| `//pct:pct_channel_b_lite_postgres` (5 suites) | pass; census 319/26, 125/12, 437/32, 188/17, 92/1 | 0 differences, test by test |
| `//pct:pct_postgres` (5 suites) | pass; 345/137/469/205/93 test cases, 0 failures | 0 differences, test by test |
| `//spec:corpus_on_postgres` (2,611 tests) | pass=642 fail=1964 skipped=5 | the same; 0 verdicts and 0 failure messages moved |

So the declared-field order moves no answer the suites hold: none of them takes the least or greatest of two instances
that jsonb's order and the declared order rank differently.

### The guards after the narrow audit of 93d3c020 (tests and record only; nothing under `src/main`)

`//core:guardrails` and `//core:census` had not run since c99bb112 (the audit's NIT 5). Run on this round's commit,
with `PostgresDialectTest` and `//core:instance_extreme_postgres_test`, unprivileged, one invocation:

- **They found two of this branch's own test faults** (both now fixed in the tests, no pin moved):
  `RawSqlLedgerTest.rawSqlSourceConstructionIsQuarantined` (`//core:guardrails`) failed on a9d8b9b7, and so on
  25bc7d96: `InstanceExtremePostgresTest` built its rows as a `SqlSource.RawSql` (authored SQL as a source, quarantined
  to three main-code sites); `PostgresDialectTest`'s two windowed tests did the same through the fully qualified name,
  which the guard's pattern does not see. A temp table instead tripped the census (a test file's JDBC writes are
  pinned). The tests now read the MIR's own sources: `InstanceExtremePostgresTest` a `SqlSource.Values` of the rows,
  each instance its JSON text cast to jsonb; the windowed tests a `SqlSource.Table` (render only).
- **Then, on the final tests:** `//core:guardrails` pass, `//core:census` pass, `//core:core_tests_sql` pass (276
  tests, `PostgresDialectTest`'s 21 among them), `//core:instance_extreme_postgres_test` pass (3 tests: the declared
  order, a NULL field inside an instance, every row NULL; each answer equal to DuckDB's over the same rows as structs).
  `InstanceExtremePostgresTest` measured red again with the first version's arm (jsonb's own order): `MIN over [b/1,
  a/2, NULL]: Postgres against DuckDB ==> expected: <a/2> but was: <b/1>`, and for the NULL field `expected: <a/2> but
  was: <null/1>`.

## Follow-ups closed

- **5c3** (`min(jsonb)` in comparing two instances): fixed, section 1.
- **5c4** (`UNION types text and character varying[]` in `instanceOf`): fixed, section 1.

## Follow-ups opened

- **The same question, two answers on Postgres** (the audit of 93d3c020, its NIT 2): the AGGREGATE path (`extreme`:
  `collection::min`/`max` as aggregates, `uniqueValueOnlyAgg`, `reducedOverRelation`, `SideEqualities.single`) now
  takes DuckDB's declared-field order; the LIST path (`LIST_MIN`/`LIST_MAX`) still writes `min(x)` over jsonb, so
  `[^P(..), ^P(..)]->min()` still fails at run (`function min(jsonb) does not exist`). Postgres answers an aggregate
  min over instances and fails a list min over the same instances. Both wait on the user's choice of an order on a
  class.
- `agg(p|$p, y|$y->min())` over a class plans `MIN(*)`: a lowering defect.
- `Postgres.carrier()` answers `JSONB` for a `SqlType.Tagged` (a mixed selection's tag and slots) instead of refusing
  it (pre-existing; the audit of PR #160): a tagged value is never held, so it should be refused by name.
- **Residual differences from DuckDB in the struct arm** (the audit of 93d3c020, its NIT 3; all unlikely to be reached,
  recorded, not fixed):
  - an instance held as JSON `'null'` (not SQL NULL) is not `IS NULL`, its fields all read NULL, and under DESC
    Postgres puts NULLs first, so MAX returns it (DuckDB ignores a NULL struct);
  - a NULL nested-struct field ties with a nested struct whose fields are all NULL (DuckDB ranks the NULL one greater);
  - a Variant, map or list field inside an instance is still ordered by jsonb's own order;
  - a struct with no fields would render `ORDER BY x IS NULL, ))[1]`, a syntax error (the same gap `sortKey` already
    has for `LIST_SORT`).
- **Duplicate helper** (the audit's NIT 6): `Postgres.structOf` repeats `typeOf(e) instanceof SqlType.Struct`.
  Cosmetic; left so the audited main code is unchanged.
