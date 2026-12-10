# The NameResolver drops (worker B, 2026-12-10)

A follow-up of heavy failures A3 (`A3-root-cause.md` §6), approved by the user ("Yes worker B"). A3 found that
`NameResolver` (phase D) rebuilt a primitive extension without its type variables, which was harmless until something
read them. Its audit named six more rebuilds that drop fields the same way. This record is the probe of all of them, the
guard for the whole class, and the fix.

## 1. The probe: what each drop loses, and who reads it after phase D

`NameResolverRebuildGuardTest` (below) read the resolver's bytecode and found **20** rebuilds made by a convenience
constructor, not the 6 that were listed. A seventh item is not a constructor's shape: a class's own type variables were
never resolved at all. Readers were traced by grep over `core/src/main`, `test-runner` and `compatibility`.

| Drop | Read after D by | Effect | Proof |
|---|---|---|---|
| `ClassMapping.RelationFunction` loses `primaryKey` (the `~func` branch, when a name resolves) | none: `MappingFromProtocol` only writes it; `MappingEmitter` reads the protocol record, before resolution | none today | code |
| `PropertyMapping.Embedded` loses `primaryKey` (when a sub-mapping changes) | `ViewRelation.pmThroughFrame` (normalizer, `:440-449`) rewrites each key through `frameRewrite`, which refuses a column the view does not carry (`:359`) | none in the repo's inputs (every embedded `~primaryKey` is over a table); in principle a view-rooted set's key was dropped and its mapping compiled where the qualified spelling is refused (section 5) | code |
| `ColSpec` loses `pos`, `colType`, `colTypeMult`, `stereotypes`, `taggedValues` (most lambda column specs) | none: `colType` is read only by `ProtocolEmitter` and `PureComposer`, which run on parser output or client JSON; the typer never reads a column spec's `colType` | none; `colType` counts in `equals` | code |
| `ParsedModel` loses `unclaimedSections` and `elementSpans` (when an element changed) | `elementSpans` by `ParsedModel.position()`, but every caller (`Compiler:145/202/262`) reads the model as given, before resolution, by design | none | code |
| `ConstraintDefinition` loses `externalId`, `owner`, `pos` (nearly always) | none: `externalId`/`owner` are read only by `ProtocolEmitter`/`DomainComposer`, before resolution | none today | code |
| `protocol.ParameterDefinition` (a derived property's parameters, a primitive's type variables) loses `pos` | none | none | code |
| **A class's own type variables, never resolved** | `SpecCompiler:263-271` binds each into scope by `typer.namedType(tv.type())`, FQN-only with a `meta::pure::metamodel::type` fallback | **a wrong error**: a body over `Class my::X(k: Kind[1])` (with `import my::*` or without) was refused "unknown type 'Kind' in @Kind", and `Varchar(10)` likewise; written `my::Kind` it compiled; `Integer` only worked through the fallback. Platform grammar only (legend-pure's sources, PCT, census): lite's own grammar parses no class type variables | probe test on `compileAllBodies`, then `aBodyOverATypeVariableOfAnImportedEnumerationCompiles` |
| 13 more: `AppliedProperty`, `ColSpecArray`, `EnumValue`, `LambdaFunction`, `NewInstance`, `PackageableElementPtr` (×2), `PureCollection`, `Variable`, `TypeAnnotation.Named`, `TypeAnnotation.RelationShape`, `TypeExpression.NameRef`, `TypeExpression.Column`, `Realization.Ref` | spans (`pos`, `enumerationPos`, `typeSpan`, `spelledName`, `source`): none found (the typer places errors by `AppliedFunction.pos`, which was kept). `EnumValue.node` (the wire spelling, re-derived as true) and `AppliedProperty.ownerClass`: read only by emitters, before resolution. **`NewInstance.typeMultiplicityArguments`** (`^X<T\|1>`): lost whenever the class name resolved; nothing reads it after D today (latent, like A3) | none today | code |

Item 7 is a defect toward Pure, fixed Pure's way: no register row. Its refusals become compiles.

## 2. The guard

`NameResolverRebuildGuardTest` imports `NameResolver` and its nested classes and lambdas with ArchUnit. It requires every
record constructor the resolver calls to be that record's canonical constructor, every component passed. Because the
list is read from the bytecode, a new record type is covered by default. A component passed through unresolved (item 7)
is not a constructor's shape: `NameResolverTest` holds those cases one by one.

## 3. The fix

All 20 rebuilds use the canonical constructor, each with a behavioural test in `NameResolverTest`. Each test builds the
record with every component set, resolves a name in it, and compares every component except the resolved ones, spans
included (which the records' `equals` leaves out). A class's own type variables resolve as A3 resolved a primitive's.
Before the fix, all 17 new behavioural tests and the guard fail; after it, they pass.

## 4. Follow-ups, recorded and not fixed here (the orchestrator, 2026-12-10)

For a second PR after this one lands, which could widen the guard to every rebuild in core rather than add a second
guard:
- **The same drops outside the resolver:**
  - `StoreSubstitutionRewrite.java:137` and `AssociationSynthesis.java:308` drop an embedded mapping's `primaryKey`;
  - `Compiler.java:525/598/653` and `KnowledgeLayer.java:482` rebuild a `ParsedModel` with the 7-argument
    constructor, dropping `elementSpans`.
- **`ValueSpecification.withChildren`** (`:170-210`) has the same convenience-constructor drops: a lambda's and a
  column-spec array's `pos`, a `ColSpec`'s stereotypes and tagged values (`:205-208`), and `AppliedProperty.pos`
  (`:178`, noted in the code as W1.2).
- **`SourceSubst`** drops `NewInstance.typeMultiplicityArguments` (`:538`) and `AppliedProperty.pos` (`:473`).

For its own PR, with measurement:
- **`TypeClassifier.requireTypeVariables` returns early for a non-primitive.** So `X(5)` and `X('a')` are both
  accepted whatever the class's type variable is, and `Class my::X(n: NoSuchType[1]) {}` compiles where upstream
  refuses it: AGENTS.md common mistake 10. Fixing it refuses programs that compile today.

Also seen, not fixed (latent unresolved pass-throughs):
- An embedded mapping's `~primaryKey` operations are never name-resolved.
- A relation mapping's column expressions (`RelationFunction.columns`) are never name-resolved.
- A column spec's `colType` is never name-resolved, and its stereotypes' and tagged values' profiles ride through
  unresolved (a derived property's resolve, `resolveProfile`).
- A function reference's written node (`Realization.Ref.source`) is kept as written beside its resolved
  `functionFqn`; `aConstraintKeepsItsExternalIdOwnerAndSpan` pins that.

None of them is read after D today. The guard sees only `new` calls made by NameResolver itself: the with...() methods
of other classes it calls (`AppliedFunction.withParameters`, `withProfile`, `KeyExpression.withValue`,
`GraphFetchLiteral.withArguments`/`withClassNames` and the like) were checked by hand by the audit and keep every
component today.

## 5. What moves

The ledgers: calls from outside a hook's place 0 -> 0, flags 0 -> 0, hook types unchanged (the diff touches no hook,
flag, seam or door); `OneEqualityLedgerTest` unchanged (no comparison code added).

- **No verdict is expected to move**, by the landing audit's search (xhigh, 2026-12-10). Item 7 is reached only by the
  platform grammar, and the only class type variables in the pinned legend-pure and legend-engine sources and this
  repository are `new.pure:123` and `:158`, both `x:Integer[1]`. `Integer` already worked through `namedType`'s fallback
  and is a reserved name, never ambiguous. So the census, PCT and corpus are expected not to move; the labelled heavy
  run on the final commit checks it, and the PR reports the numbers.
- **A new refusal, Pure's own:** a class type variable's type that is ambiguous across wildcard imports now fails
  resolution (a strict build refuses the model, placed at the class; a module build walls the class), as an ambiguous
  property type does today. No input hits it.
- **Error wording, not verdicts:** `NewChecker.java:162` prints a key's value with a record's default `toString`, so a
  resolved value now prints its span (`pos=SourceInfo[...]`) where it printed `pos=null`, and the message's 400-character
  cut shifts. No golden outside `docs/` pins that text. Printing a record's `toString` in a user's message is a
  follow-up of its own.
- **Embedded `~primaryKey`:** it now survives a sub-mapping whose names resolve, and reaches
  `ViewRelation.pmThroughFrame` as a fully-qualified spelling already did, where a key the view does not carry is
  refused (`:359`). The repository's four inputs with an embedded `~primaryKey` (stress 56 and 82, corpus
  02-embedded-nested and 12-embedded) are over tables.
- **Equality:** `ConstraintDefinition.equals` now sees `externalId` and `owner`, and `ColSpec.equals` sees `colType`,
  on resolved trees; no reader after D compares them.
- **Tests:** `//core:core_tests_compiler`, `_platform`, `_normalizer` and `_protocol` green, the 19 new tests (18 in
  `NameResolverTest` and the guard) among them.
