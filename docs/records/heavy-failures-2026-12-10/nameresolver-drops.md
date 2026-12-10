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

## 6. Part 2: the rebuilders outside the resolver (2026-12-10, after #191)

The orchestrator's go, after the step-1 table. The guard form was chosen as (A): an exact canonical-constructor rule
over a declared list of rebuilders.

### The probe

An ArchUnit census measured the alternatives:
- core's product classes make about **8,700** convenience-constructor calls on records;
- the front end alone makes 526, about 144 of them rebuild-like by a heuristic (the method also reads a component of
  the same record type), and many of those are still fresh synthesis.

So a whole-core canonical rule would refuse legitimate fresh construction, and the guard is a declared list instead.

| Site | Drop | Read after by | Effect |
|---|---|---|---|
| `StoreSubstitutionRewrite.pm` | an embedded `~primaryKey` (2/3) | `ViewRelation.pmThroughFrame` (a key the view does not carry is refused) | **none reachable** (see the correction below) |
| `AssociationSynthesis.withInjectedPMs` | the same, when an association's mappings are injected into an embedded block | the same | none reachable, as above |
| `Compiler.boot`/`withoutPreludeShadows`/`normalizeWithSystem`, `KnowledgeLayer` | `ParsedModel.elementSpans` (7/8) | `ParsedModel.position()`, read on the model before resolution | none |
| `Compiler.parseSources` | every file's `unclaimedSections` (6/8): a module of several files reported none | only parse output's readers | none today; a module now reports them (their offsets are into their own file's text, and an `UnclaimedSection` names no file: a follow-up before anything reads them) |
| `Compiler.boot` | the prelude's unclaimed sections and spans (6/8) | as above | none (it has none) |
| `ValueSpecification.withChildren` | `LambdaFunction`/`ColSpecArray` spans; a `ColSpec`'s stereotypes and tagged values; `AppliedProperty`'s span (a literal `null`) | emitters on unresolved trees | none: these were the four W1.2 `@KnownDefect` tests of `WithChildrenFieldPreservationTest`, which pass now and lose the marker |
| `SourceSubst` | `NewInstance.typeMultiplicityArguments`; `LambdaFunction`/`PureCollection`/`ColSpecArray` spans; `AppliedProperty`'s span (a literal `null`) | the typer ignores the multiplicity arguments and places errors by `AppliedFunction.pos` | none |
| Left as they are | `AssociationSynthesis.synthesizeAssociationMapping`, `Compiler.resolveNames`/`resolveQuery`, `Compiler.Layer` | fresh constructions, not rebuilds | — |

**Items 1-2, what a drop could change.** The rebuild ran on more paths than the include:
- `StoreSubstitutionRewrite.applyWith` also serves the import-scope rewrite (`qualifyStoreRefs`, `MappingPrePass:108`),
  which rewrites every set of a mapping whose shadowed short store name an import qualifies, with no include at all.
- An `extends` across a substituted include (`MappingClosures:224-226`, `MappingPrePass.flattenExtends`) merges a
  parent's embedded block into a child set that may be rooted on its own view.

On those paths a dropped key never reached the view's frame. So an embedded key that a view does not carry compiled,
and answered, where the same mapping written plainly is refused "is read under view". **The fix refuses it on every
path: a verdict moves, from an answer to a refusal.** It is consistent with the plain path, but it is a move: lite
enforces no "the new store includes the old" rule (`ModelIntegrity:386-391` checks only that both sides name a
store), so the step-1 table's first correction ("cannot happen") was wrong.

**Proven on the `extends` path** (the probe, kept in the record's scratch and not committed until the user rules):
- The parent set `*v::P[parent]` is over table `[db1]T`, with `firm ( ~primaryKey([db1]T.fid) name: [db1]T.fname )`.
- It reaches `v::m2` through `include v::m1[v::db1->v::db2]`.
- The child `*v::Q[child] extends [parent]` is rooted on `[db2]V`, a view of `T` that carries `id` and `fname` and not
  `fid`.
- `|v::Q.all()->project(~[id: p|$p.id, name: p|$p.firm.name])`: **on main, answered `[[1, Acme]]`; with this PR,
  refused** "'v::m2' failed to normalize this class: column 'T.fid' is read under view 'V', which declares no column
  carrying it".

Not moving on the two other probes:
- a substituted include of a view-rooted set: the included mapping's own normalization refuses first;
- a shadowed store name under an import: it was refused before and after.

The import-shadowing rewrite (`qualifyStoreRefs`) can still flip a mapping where nothing else refuses first. The
association-injection path has the same shape.

**No input in the repository or the pinned upstream sources reaches it.**
- Every embedded block's key in the repo is over a table: corpus `02-embedded-nested`, `12-embedded` and
  `03-embedded-otherwise`, `repro/otherwise`, stress 56 and 82.
- The pinned legend-engine and legend-pure embedded keys have no view on those sets and no include.

Whether legend-engine refuses or answers this shape is not known: there is no register row for the "is read under
view" refusal, a gap that predates this PR, which widens where the refusal applies. **This goes to the user before
landing.**

A side effect, no output change: `collectDatabases` (`StoreSubstitutionRewrite:212`) runs the same rewrite with a
recording map, so it now also records the stores an embedded key names. `qualifyStoreRefs` may therefore fire where the
only shadowed short name is in an embedded key; nothing reads a key's database after that.

The test `aStoreSubstitutionKeepsAnEmbeddedKeySubstituted` pins the rebuild itself (the key survives, its store
substituted). The association-injection rebuild is held by the guard alone: reaching it needs a multi-hop association
into an embedded block.

### The guard

`RebuildGuardTest` (renamed from `NameResolverRebuildGuardTest`) applies the canonical-constructor rule to every listed
rebuilder:
- `NameResolver`;
- `SourceSubst`;
- `ValueSpecification.withChildren`;
- `StoreSubstitutionRewrite`;
- `AssociationSynthesis.withInjectedPMs`;
- `Compiler.parseSources`/`boot`/`withoutPreludeShadows`/`normalizeWithSystem`;
- `KnowledgeLayer`.

Each entry has a line saying why it rebuilds, and the javadoc says a new rebuilder is added there. A second test
checks that every listed method exists and rebuilds a record, so the list cannot go stale. Literal-`null` spans are held
by behavioural tests.

More rebuilders with the same shape, found by the audit and **not listed or fixed here** (follow-ups):
- `AlphaRename.apply` (`:29-50`) uses convenience constructors:
  - `ColSpec`'s 5-argument one, which drops `qualified` (recomputed), `colType`, `colTypeMult` and the annotations;
  - `AppliedProperty`, which drops `pos` and `ownerClass`;
  - `PureCollection`, `ColSpecArray`, `LambdaFunction` and `Variable`, which drop their spans.

  It runs before `SourceSubst` on every inlined body (`Overloads:406-411`), so inlined bodies still lose those there.
- An `Otherwise` embedded block's key: `MappingFromProtocol:700-708` drops it, and the model record has no component
  for it, so the fix covers `Embedded` only.
- `StaticFold.fold` (`:150-155`) and `ColumnHygiene.rename` (`:229-232`), the same shape.

Nothing reads those components after typing today.

The guard's limits:
- Classes declared inside a listed method (`Compiler$1`) are not covered; none exist today.
- A rebuild through a record's own static factory is invisible.
- A canonical call passed a literal default is invisible, which is why each fixed span has a behavioural test.

Follow-up, not built: the guard could notice an unlisted rebuilder by flagging a method that reads a record's
components and constructs the same record type by a convenience constructor (the census's heuristic). It is noisy
(about 144 sites today), so it would be a report to read, not a gate.

### What moves

- The ledgers: calls from outside a hook's place 0 -> 0, flags 0 -> 0, hook types unchanged (the diff adds or removes
  no hook type, call site, door, presenter or seam: it touches rebuild code in compiler, normalizer and protocol.spec,
  and tests). `OneEqualityLedgerTest` unchanged (lines 13,857, clean ceiling 1,500, doors 314).
- **One verdict moves, on a constructed input:** an embedded key that a view does not carry, reached through `extends`
  across a substituted include, answered before and is refused now (above). No repository or pinned upstream input
  reaches it. It goes to the user before landing.
- Four `@KnownDefect` tests (W1.2) become ordinary passing tests. Their gate log (2026-09-29) said `ColSpec`'s
  non-position fields "need an owner ruling". **Ruled 2026-12-10, the user: "Keep them"**: a `ColSpec`'s stereotypes
  and tagged values are kept through `withChildren` and `SourceSubst`. The ruling is recorded in the gate log's row too.
- A module of several files now reports each file's unclaimed sections; nothing reads them after parsing.
- Nodes that `SourceSubst` and `withChildren` rebuild keep their spans. Inlined bodies still lose them in
  `AlphaRename`, a follow-up. So error wording that prints a record's `toString` may show spans where it printed
  `null`, as in part 1.
- The labelled heavy run on the final commit checks the census, PCT and corpus: no movement is predicted.

### Tests

The behavioural tests:
- `RebuildersKeepEveryComponentTest` (4 tests) and `SectionGrammarRegistryTest.aModuleOfSeveralFilesReportsAFilesUnclaimedSection`
  (moved there, a platform parser test, after the first CI run: the parser-equivalence census refuses an
  unknown-section snippet outside the platform parser tests);
- the four W1.2 tests;
- `SourceSubstTest.inliningLetsKeepsTheLambdasSpan`.

The 9 written first fail with the product sources reverted and pass with the fix, and so does the guard;
`inliningLetsKeepsTheLambdasSpan` was added in the audit round. Green: `//core:core_tests_compiler`, `_normalizer`,
`_platform`, `_protocol`, `_resolver`, `_root` and `_parser`.

**Not in this PR (its own PR, later):** `TypeClassifier.requireTypeVariables`' leniency (§4).

### The user's rulings on the verdict move, and what the upstreams answer (2026-12-10)

- "let's run engine first and see what it does then decide": legend-engine, run, answers all three spellings, `[{"id":1,"name":"Acme"}]`.
- "Check engine and pure both to make sure both consistent then yes fix lite with a PR first then 195":
  - **On the `extends` shape, legend-pure and legend-engine DISAGREE.** legend-pure refuses all three spellings at
    compile ("Cannot specify main table explicitly for extended mapping [child]") for a reason unrelated to the key:
    in Pure a set that `extends` cannot be rooted on a relation of its own. legend-engine answers.
  - **On the direct shape (no `extends`), they AGREE that it is legal.** legend-pure compiles it and legend-engine
    answers. Lite refuses it ("is read under view") on main as on #195: a divergence from both upstreams that
    predates #195 and has no register row.
  - The table, the inputs and the citations: `nameresolver-drops-engine/README.md`.
  - Per the ruling's condition, work stopped at the disagreement and it was brought to the user.
- Lite also differs from legend-pure upstream of the key question: lite accepts an `extends` set with its own
  `~mainTable`, which Pure refuses. That is recorded here, not fixed.
