# A3, `//spec:manifest_world_census`: the 28th load wall (root cause, 2026-12-10, worker A)

**Failure:** `manifest-world load walls grew: 28 > 27` (pin `spec/src/test/java/com/legend/generators/ManifestWorldCensusTest.java:368`).
Reproduced locally on `main` (`caa99b35`): `bazel test //spec:manifest_world_census` FAILED, `loadWalls=28 ok=16347 failed=928`.

## 1. Root cause

The 28th wall is `platform:pure/essential/lang/cast/cast.pure: MODEL Wrong type variables count (1) for type: P`.
legend-pure declares `Primitive meta::pure::functions::lang::tests::cast::P(x:Integer[1]) extends Integer` and uses
`P(8)` (`Class Container2 { val : P(8)[1]; }`): one value for one variable, which is right. Lite refuses it because
`NameResolver` (`core/src/main/java/com/legend/compiler/NameResolver.java:408-415`) rebuilds a
`PrimitiveExtensionDefinition` with its two-argument constructor whenever the base type's name resolves to another
spelling, which drops the declared type variables. Under every prelude-on resolution (every production entry) a bare
`Integer` resolves to `meta::pure::metamodel::type::Integer`, so `P`, `NP` and `OP` lose their variable, and so do
legend-pure's `precisePrimitives.pure` declarations of `Numeric` and `Varchar`. Only the platform grammar is affected,
because only it parses a primitive's type variables. The two-argument rebuild dates from before the variables existed:
`5ead5333a` (batch 174, 2026-09-09) added `typeVariables` and left it. Under that, `NameResolver` never resolves the variables' own types either (`x:Integer` stays
bare, and `Type.Primitive.findByFqn` knows full paths only). The latent drop became a wall at `3e7e1d1d2`
(2026-11-05, landed in #83, `1aa9a34b9`): "type-variable values checked" (`TypeClassifier.requireTypeVariables`).
That commit made the type checker compare the values written against the variables declared, and after the drop it
saw none. The pin (27, measured 2026-10-09) predates it. The comment at the pin, written 2026-12-03, already named
this wall as "a finding of its own, not raised here".

## 2. Evidence

- `main`'s census output: the 28th wall line above (`test.outputs/manifest-census-core_relational.txt`).
- Probe 1 (a temporary print in `NameResolver`, not committed), from the census run:
  `PROBE-PE ...cast::P base=Integer -> meta::pure::metamodel::type::Integer tvs=1` (also `NP`, `OP`,
  `precisePrimitives::Numeric` base `Decimal`, tvs=2, `precisePrimitives::Varchar` base `String`, tvs=1).
- Probe 2: passing `pe.typeVariables()` through only. The wall changes to
  `Error for type: P(x:Integer), '8' is not an instance of Integer`: the variable's type is unresolved
  (`PROBE-TV ...cast::P head=Integer found=Optional.empty byFqn=Optional.empty`).
- Probe 3, the proposed fix (resolve the variables with `resolveParameterList` and keep them):
  `core_relational: modules=27 files=1772 loadWalls=27 ok=16358 failed=928`, and `//spec:manifest_world_census` PASSED in 127.3 s.
- The breaking commit: `git log -S requireTypeVariables` gives `3e7e1d1d2`. Its own javadoc says "Lite took any values and
  dropped them until 2026-11-05". Not bisected by build: the old commits' Bazel setup differs, and the mechanism is
  shown directly on `main` by the probes.

## 3. The proposed fix

In `NameResolver`'s `PrimitiveExtensionDefinition` arm:
- resolve the type variables (`resolveParameterList(pe.typeVariables(), scope)`);
- rebuild with the three-argument constructor whenever the base or the variables change.

What landed: four `NameResolverTest` cases.
- `primitiveExtensionKeepsAndResolvesItsTypeVariables` (a base that resolves);
- `primitiveExtensionWithAFullBaseStillResolvesItsTypeVariables` (a base already in full, a variable's type bare);
- `primitiveExtensionWithNothingToResolveIsReturnedAsIs` (identity; it passes without the fix too);
- `aPrimitiveWithATypeVariableCompiles`, end to end through `Compiler.buildModel`, with the model built as the platform
  grammar parses it. Lite's own grammar admits no type variables, and `ParserBoundaryArchTest` forbids the compiler's
  tests naming a grammar level.

Three of the four fail without the fix, the end-to-end one with the census's message. No pin moves: the wall count
returns to 27, under the pin.

## 4. What moves

- `//spec:manifest_world_census`: walls 28 -> 27 (green). Bodies typed 16347 -> 16358 (cast.pure's 11). Failing 928, unchanged.
- `//spec:update_reference_lane_test` (A1's file): `/platform/pure/essential/lang/cast/cast.pure` leaves "dropped
  sources" (23 -> 22). Our functions 16191 -> 16202, our bodies typed +11, functions in both +11, reference only -11,
  `ABSENT cast` +2, `ABSENT new` +9, and some AGREE rows. A1's re-bless carries this, with this cause.
- Answers that move without failing (their ceilings could later be lowered, each with a dated note):
  - `SpecBodyCensusTest` (`//spec:spec_tests`, per push): cast.pure leaves its load walls and its 11 bodies type, with
    zero unwalled failures;
  - each PCT channel B suite loses one model wall, so `docs/records/pct-duckdb-2026-12-05/BASELINE.md:126` ("2 dropped
    files") is stale.
- No register row. This is a defect fixed toward legend-pure's meaning, not a new difference.
- Known-red: `tools/ci/nightly_known_red.txt` has one line per target. The `//spec:manifest_world_census` line is ready
  to come off once a night passes it; a person takes it off, not this PR. `//spec:update_reference_lane_test` stays on
  until A1's re-bless.
- Ledgers: the one-seam ledger (calls from outside a hook's place, flags, hook types) and the equality ledger are both
  unchanged.

## 6. Follow-ups out of scope (from the two audits; on the user's follow-up list)

`NameResolver` rebuilds that drop or skip fields the same way:
- `ClassMapping.RelationFunction` drops `primaryKey` (:1255);
- `PropertyMapping.Embedded` drops `primaryKey` (:1396);
- `ColSpec` drops `colType`, `colTypeMult`, `pos` and annotations (:2079);
- `ParsedModel` drops `unclaimedSections` and `elementSpans` (:260);
- `ConstraintDefinition` drops `externalId`, `owner` and `pos` (:937);
- `resolveParameter` drops a parameter's `pos` (:918);
- `resolveClass` passes a class's own type variables through unresolved (:873).

## 5. Needs the user's ruling

Nothing for the fix itself (no baseline moves for A3). The pin's dated comment would be updated to name this cause.
