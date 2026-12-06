# Piece 2(b) spike: the probes asked for after the audit (2026-12-06)

Measure only. Every probe below is on the scratch branch `claude/spike-piece2b-f4703r` alone:
- `fd273153`, `fa8cda01`, `050401ae`: the placement probe;
- `050401ae`: the Q2-Q4 answer probe, nested in `TestDoorTest`;
- `73b9fb6e`: the `pure/v1` probe, nested in `PureMeaningEngineTest`.

The "base" runs applied the same probe text to `origin/main` (`88ad08d1`) on a throwaway local branch, which was then
deleted. The audit is `AUDIT-SPIKE.md` on `claude/c07-wip-z7trsb` (`5ff52680`). **It is right on Q1, Q2 and Q4;
SPIKE.md's claims for those are corrected below.**

## Q1: where code is placed

### The probe

`UserCallInliner.PlacementProbe` reproduces the deleted test rule (`stampAroundFrames`, `stampedTestCode`) beside the
query rule. The old rule is never used for a result. The probe compares the two rules at every place the old rule
applied:
- every test body's statement and let, except a frame's own query (`ProductStatements.prepared`, `!frame`);
- every let of a frame's prefix (`ExecuteChainAssembly.chain`);
- every assert side (`BodyPlanner.inlinedSide`).

Each place is reported in two ways:
- **ABSTRACT:** the set of calls placed outside a store query differs between the two rules.
- **EFFECTIVE:** the stamped tree differs, i.e. some call's meaning changes.

### Counts, per suite

| Suite | Examined | ABSTRACT | EFFECTIVE |
|---|---|---|---|
| `//core:core_tests` | 0 (no test body) | 0 | 0 |
| test runner's tests (33 targets) | 302,766 | 4,482 (6,834 calls) | 0 |
| `//pct:pct_channel_b` (DuckDB) | 47,124 | 5 | 0 |
| `//spec:corpus_duckdb` | not totalled* | 1,671 | 923 |
| `//spec:corpus_h2` | not totalled* | 1,641 | 921 |

Tests with any difference: DuckDB 727, H2 717. Tests with an EFFECTIVE difference: DuckDB 166, H2 165.

\* The corpus pass's stderr ends before the probe's shutdown line is written. Its counts are one line per difference
(`[placement-probe] D ...`).

### What changes meaning (EFFECTIVE, by the first differing call)

| Old call (placed outside) -> new call (placed inside) | DuckDB | H2 |
|---|---|---|
| `equalAsWritten` -> `equalAsWrittenInPlace` | 674 | 674 |
| `toOne` -> `toOneAsTheDatabase` | 151 | 149 |
| `inAsWritten` -> `inAsWrittenInPlace` | 81 | 81 |
| `containsAsWritten` -> `containsAsWrittenInPlace` | 15 | 15 |
| `toString` -> `floatTextAsTheDatabase` | 2 | 2 |

Where these sit (DuckDB): 528 in statements, 346 in a frame's let prefix, 49 in assert sides.

Named tests:
- **`equalAsWritten`:** `meta::pure::executionPlan::tests::relationalTDSTypeForColumnsAndQuoting` (assert side).
- **`toOne`:** `meta::relational::tests::functions::pureToSqlQuery::calendarAggregations::testAnnualizedDateRange`
  (46 calendarAggregations tests, 138 statements), and `meta::pure::lineage::scanColumns::test::testQualifier`.
- **`inAsWritten`:** `meta::relational::tests::query::filter::in::testConsistencyWithNulls`.
- **`containsAsWritten`:** `meta::relational::tests::query::filter::exists::testContains`.
- **`floatText`:** `meta::relational::tests::projection::aggregation::testSubAggregationWithIf`.

### Why the query rule puts a statement inside (DuckDB, the `why=` line)

| written reaches a store | reduced holds a `TypedFrom` | `readsAStoreItself` | statements |
|---|---|---|---|
| no | yes | yes | 1,155 |
| no | yes | no | 143 |
| no | no | yes | 181 |
| no | no | no (inside by a fragment) | 55 |
| yes | -- | yes | 1,038 |

So the audit's mechanism is confirmed: 1,298 statements read no store as written, but hold the spliced frame's
`TypedFrom` once reduced, and lose every stamp.

### Outcomes

Both corpora's failure messages were compared line by line, base vs spike:
- DuckDB: 276 FAIL lines on each, 0 differ.
- H2: 410 FAIL lines on each, 0 differ.

The `calendarAggregations::test*DateRange` tests fail on H2 on both commits with the same message, "DialectCapability:
LIST_MIN reached a dialect without a list encoding". Lite's H2 dialect does not write it yet (AGENTS.md mistake 12),
and the failure comes before the meaning change could show. Pass counts are identical on both commits.

**So: no outcome moved, but the meaning changed on 166 DuckDB tests.** The changed meanings either agree with the old
ones on these data, or sit behind a failure that comes first.

## Q2: a last `execute(...)` (the `frameAnswered` callers)

Which callers can reach the splice (it needs the prepared body's last statement to be an `EXECUTE` of a
relation-rooted query):

| Caller | Reaches it? | Base | Spike |
|---|---|---|---|
| `PlanMaker.plan` (the product's query door) | yes | refused: `IllegalStateException: no scalar lowering registered for resolved overload 'meta::pure::router::execute'` | rows: `[{"name":"Acme"}]` |
| `PlanMaker.copyInto` (output and snapshot copies) | yes | the same refusal | `CREATE TABLE "COPY_T" AS SELECT t0.NAME AS name ...` |
| `ProductStatements.lowerTestDataSeed` (the `pure/v1` test-data route; `generateSeedDataString`) | yes | the same refusal | lowered to a `SELECT` |
| `pure/v1` execute | yes | the same refusal (500) | a new internal error (500): `IllegalStateException: column 'name' is none the compiler typed: [value]` |
| staged let (`PlanMaker:617`) | no | -- | -- |
| raw-SQL let (`:581`) | no | -- | -- |
| `TestKinds` effect statements (`:553, :576`) | no | -- | -- |
| `TestKinds` frame runs (`:480, :491`) | no | -- | -- |
| `PlanMaker.answer` (`:724`, a written assert side) | no: still `false` | -- | -- |

Why the four "no" rows cannot reach it:
- **Staged let:** `stage()` takes a `Relation`, and `execute` returns a `Result`.
- **Raw-SQL let:** its last statement is the raw relation.
- **`TestKinds` effect statements:** their last statement is an effect; `:576` throws on any other kind.
- **`TestKinds` frame runs:** they go through the frame overload, `prepared(..., frame=true)`, which passes `false`.

The resultType stays `Result<Relation<(name:String)>>[1]` on both commits. On the spike, the plan's answer is the
relation's rows. At `pure/v1` this mismatch surfaces as an internal error.

## Q3 and Q4: what each writer writes

| Query | Writer | Base | Spike |
|---|---|---|---|
| `\|print('x')` | plan | `Constant`, `cells=[[null]]` | `Constant`, `cells=[]`, `value: String [0..1]` |
| | JSON rows | `[{"value":null}]` | `[]` |
| | CSV | `value\n\n` | `value\n` |
| | Arrow IPC | 448 bytes | 272 bytes (not decoded; consistent with one batch of one row, then none) |
| | `pure/v1` (JSON, CSV) | 200, `null` | 200, `null` (unchanged) |
| | `pure/v1` (Arrow) | 500, "a SCALAR result's ARROW_IPC serialization is unprobed" | the same |
| `{\|let c = ^TestDatabaseConnection(...); $c;}` | plan | refused: "an orchestration handle answered by a query: it has no value a plan can answer" | `Constant`, `cells=[]`, `value: TestDatabaseConnection [0..1]` |
| | JSON rows | (refused) | `[]` |
| | CSV | (refused) | `value\n` |
| | Arrow IPC | (refused) | 328 bytes |
| | `pure/v1` (JSON, CSV) | 500, the refusal | 200, `null` |
| | `pure/v1` (Arrow) | 500, the refusal | 500, "a GRAPH result's ARROW_IPC serialization is unprobed" |

## Corrections to SPIKE.md

- **"One rule on every road" (Q2, Q4) does not hold.** `PlanMaker.answer`, the written-assert-side entry, still passes
  `frameAnswered=false` and still refuses a handle (the audit, confirmed by reading `:724-739`).
- **"Q1 moved no answer" is too strong.** Q1 changes meaning in 166 DuckDB and 165 H2 corpus tests (above). It moved
  no corpus outcome and no failure message.
- **Q2 reaches four product entries, not one.** At `pure/v1` it turns one refusal into a different internal error.
