# Goal 1's spike: instance sides on the product's road, and the zip in the database (2026-12-07)

A spike, built far enough to measure. Not for landing. Branch `claude/spike-g1-instances-f4703r`, from `main` at
3b336f7cdf. The orchestrator's brief: the census's H6/F1 (`HostSides.writable`) and the `zip` in Java
(`HostJudgments.pairedOf`).

## What was built

1. **Instances on the product's road** (`HostSides.keptBecause`, `valueKind`). A side of these types is now WRITTEN
   as a statement of the body's program (planned by `PlanMaker.answer`, the product's planner) and compared by the host
   judge:
   - a model class's instances (a `ClassType` that is not `Any` and not a Variant);
   - a relation written as a parameterised type (`Relation<...>`, `TDS<...>`; the old allowlist checked only
     `RelationType`, so these were counted as "instances");
   - `Nil`, the empty list's type, which holds no value.

   These stay on the judge's road, each named: `Any`, a carrier (`List`, `Pair`, `Map`), a type variable, any other
   parameterised type (`Result`, a parameterised class), a Variant, a function, a schema.

   The product answers a class root that its resolver envelopes as one object a row (`TdsResult.Shape.OBJECTS`).
   `JudgePlans.read` now reads that answer as the side's values. Before, it refused it ("a graph's side is the
   judge's"). Graph fetches and serializes stay on the judge's road.
2. **The zip** (`HostJudge.planRows`). The source is asked as ONE side that the database computes, the way
   `planPerElement` asks its pairs. Deleted: `HostJudgments.pairedOf`, `HostJudgment.Pairing` and its JSON codec
   (`HostJson`).

No hook, flag or call site was added. No pin was raised. Three Java-evaluation pins moved down (shrinks) with dated
notes: `HostJudge` 260 → 223, `HostJudgments` 624 → 599, `AssertVerdicts` 1184 → 1183.

## Measured

The method is the census's M1 probe: a print-only line per side with its cause before and after, keyed by
`legend.test.current`. It was never committed. The scripts are here: `probe_summary.py` and `kept.py`.

| Lane | Bodies with a side | Bodies with an instance side, before | Of them, an instance side now written | Bodies kept on the judge's road (any side): before → now | Moved wholly to the product's road |
|---|---|---|---|---|---|
| Corpus, DuckDB | 2,540 | 443 (188 identity) | 313 | 1,306 → 1,008 | 298 |
| Corpus, H2 | 2,540 | 443 (188 identity) | 313 | 1,306 → 1,008 | 298 |
| PCT channel B, lite's edition | 1,227 | 172 (64 identity) | 148 | 194 → 47 | 147 |
| PCT channel B, legend-pure's edition | 1,244 | 172 (64 identity) | 148 | 617 → 470 | 147 |
| Test runner's own tests (test methods) | 70 | 34 (26 identity) | 20 | 39 → 24 | 15 |

Instance bodies still kept, by their new cause:
- Corpus: `Any` 128, a platform value 10, a carrier 3, a type variable 1.
- PCT: a carrier 18, `Any` 7.
- Runner: `Any` 11, a carrier 8, a frame run 3, a Variant 2, a platform value 1.

The lists, by name, are in this folder: `*-moved.txt` and `*-still-kept.tsv`.

The probe does not see the zip's move: its "before" is computed on the new asks. Where a zip's arms were each a
primitive side (written), its pairs are now one `Pair` side, a carrier on the judge's road. The database computes
the pairs there. This affects `QuantifiedRowsTest#equalsRows` and `#toleranceRows`, and the corpus's
`stringToFloat::testProject`.

## Verdicts and messages that moved

**Corpus rosters** (the roster diffs, read; not re-blessed):
- DuckDB: `meta::relational::tests::mapping::sqlFunction::stringToFloat::testProject` moved from pass to fail. Its
  entry leaves `duckdb-unordered-register.txt`.
- H2: the same test moved from pass to fail. 12 tests moved from fail to pass:
  `meta::relational::functions::toPostgresModel::tests::` `testConvertColumnName`,
  `testConvertCommonTableExpressionReference`, `testConvertDynaFnToFunctionCall`,
  `testConvertDynaFnToLogicalExpression`, `testConvertLiteral`, `testConvertLiteralList`, `testConvertTableAliasColumn`,
  `testConvertTableAliasColumnName`, `testConvertVarCrossSetPlaceHolder`, `testConvertVarPlaceHolder`,
  `testConvertVarSetPlaceHolder`, `testConvertWindowColumn`
  - These pass on DuckDB before and after. Inferred, not checked test by test: on H2 the judge's road's identity lane
    builds a canon that H2's dialect does not write (the `LIST_GET` refusal `AssertBarTest` records for the same
    shapes), and the product's road writes no canon. Consistent with this, `LeanSqlCorpusTest` counts 12 fewer refused
    queries in the family on H2 (22 to 10).
- Why `stringToFloat::testProject` fails: it runs `[123.456, 100.001]->zip($result...rows.values)->forAll(... assertEqWithinTolerance ...)`.
  As one side, the database must compute the zip of a literal list with a TDS's rows. The product's lowering refuses
  it by name: "a row value has no SQL carrier yet (Row-vs-Relation split)". **The Java zip hid a product gap.**
  `LeanSqlCorpusTest` sees the same thing on both databases: queries refused grew from 0 to 1 for `stringToFloat`
  (red; not re-pinned).

**PCT channel B**: no move in either edition. Both editions' exact ledgers pass.

**Test runner and compatibility tests:**

| Test | Before | After |
|---|---|---|
| `AssertBarTest#instancesAreComparedByTheirKeysOrTheirIdentity` | H2 under the host judge: refused (`DialectCapability: LIST_GET`) for 9 instance bodies | H2 under the host judge gives the same answer as DuckDB and SQLite. Expectations updated (`H2/DATABASE` and `H2/BOTH` still refused) |
| `AssertBarTest#theLastFamiliesAreTypedOrRefusedByName` | the same, for 3 bodies (`KVN`, two `assertContains` of `p::N`) | the same; updated |
| `InstanceIdentityTest#eqIdentity` | both judges: `expected: m::P (instance i1), actual: m::P (instance i2)` | host: `(instance o1)`, `(instance o2)`. The verdict is the same, the messages differ, so the both-judges run raises `JudgesDisagree`. The product's ids come from the program's `ObjectSites` ("o"); the judge's identity lane uses `PlanEnv`'s `ObjectSites("i")`. **Red** |
| `MetamodelMappingStoreAssertsTest#instanceFailureMessageRenders` | `expected: meta::pure::mapping::SetImplementation {"id":"a",...}` | host: `expected: {"id":"a",...}`. The class is missing: the product's one-object-a-row answer carries no `__type`, and the record writes JSON-carried values as their JSON. Same verdict; `JudgesDisagree`. **Red** |
| `AssertBarTest#aMetamodelPairOfSeveralSetsIsOneOutcome` | DuckDB and SQLite under both judges: pass the parity | the same missing-class message; `JudgesDisagree`. **Red** |
| `BodyRouterParityTest#keyedClassPrograms`, `#helperAssertPrograms` | H2: 10 bodies in its refusal table (`LIST_GET`) | under the host judge some are now planned and answered; under the database judge they are still refused (`LIST_GET`, `LIST_TRANSFORM`). The table is keyed by database, not by judge, so it cannot state this. **Red**, table not edited |
| `LeanSqlCorpusTest` (DuckDB, H2) | baseline | `stringToFloat` queries refused 0 → 1 (above). **Red** |

## Main code lines (diff against 3b336f7cdf, added / deleted)

| File | + | − |
|---|---|---|
| `testplan/HostSides.java` | 52 | 23 |
| `testplan/JudgePlans.java` | 12 | 3 |
| `testplan/HostJudge.java` | 10 | 47 |
| `testplan/AssertVerdicts.java` | 4 | 4 |
| `testexec/HostJudgments.java` (the `zip`) | 4 | 30 |
| `testexecutionplan/HostJudgment.java` | 3 | 12 |
| `testexecutionplan/HostJson.java` | 1 | 53 |
| the host `Equality`, any product (core) file | 0 | 0 |
| **total** | **86** | **172** |

## OneSeamScoreboardTest

The same numbers before and after; the guard passes at its exact pins on the spike as on `main`:
- calls from outside a hook's place: 166 (the ruled seams alone, method level), 320 raw, 317 method level, 23 counted;
- flags: 4;
- hook types: 22.

## The phase-B experiment (measured, reverted, never committed)

`Any`, the carriers and a type variable were written too:
- every instance side in PCT moved (172 of 172), and in the corpus 443 of 443;
- PCT in both editions stayed exact, and the DuckDB corpus showed no move beyond `stringToFloat`;
- the runner's only further move was H2 `assertEquals(list([1, 2]), ...)`: it went from `DataError` and
  `JudgesDisagree` to Pure's answer.

**Not run:** the equality matrix (`//test-runner:equality_measure`), where e4d20fde's Map bug was found (a keyed
object in a map's value, compared by every field). Nothing here proves carriers safe.
