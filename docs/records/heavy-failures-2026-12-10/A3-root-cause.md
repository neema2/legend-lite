# A3, `//spec:manifest_world_census`: the 28th load wall (root cause, 2026-12-10, worker A)

**Failure:** `manifest-world load walls grew: 28 > 27` (pin `spec/src/test/java/com/legend/generators/ManifestWorldCensusTest.java:368`).
Reproduced locally on `main` (`caa99b35`): `bazel test //spec:manifest_world_census` FAILED, `loadWalls=28 ok=16347 failed=928`.

## 1. Root cause

The 28th wall is `platform:pure/essential/lang/cast/cast.pure: MODEL Wrong type variables count (1) for type: P`.
legend-pure declares `Primitive meta::pure::functions::lang::tests::cast::P(x:Integer[1]) extends Integer` and uses
`P(8)` (`Class Container2 { val : P(8)[1]; }`): one value for one variable, which is right. Lite refuses it because
`NameResolver` (`core/src/main/java/com/legend/compiler/NameResolver.java:408-415`) rebuilds a
`PrimitiveExtensionDefinition` with its two-argument constructor whenever the base type's name resolves to another
spelling, which drops the declared type variables. In the platform world `Integer` resolves to
`meta::pure::metamodel::type::Integer`, so `P`, `NP` and `OP` lose their variable (and so do lite's own `Numeric` and
`Varchar` in that world). Under that, `NameResolver` never resolves the variables' own types either (`x:Integer` stays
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

Add a unit test of a user model that declares `Primitive x::P(x:Integer[1]) extends Integer` and uses `P(8)`, under a
base name that resolves to another spelling, at lite's door. No pin moves: the wall count returns to 27, under the pin.

## 4. What moves

- `//spec:manifest_world_census`: walls 28 -> 27 (green). Bodies typed 16347 -> 16358 (cast.pure's 11). Failing 928, unchanged.
- `//spec:update_reference_lane_test` (A1's file): `/platform/pure/essential/lang/cast/cast.pure` leaves "dropped
  sources". Our functions 16191 -> 16202, functions in both +11, `ABSENT cast` +2, `ABSENT new` +9. A1's re-bless carries
  this, with this cause.
- No register row. This is a defect fixed toward legend-pure's meaning, not a new difference.
- Known-red: the 2026-12-07 entry covers A1, A2 and A3 together, so it comes off only when all three are fixed.

## 5. Needs the user's ruling

Nothing for the fix itself (no baseline moves for A3). The pin's dated comment would be updated to name this cause.
