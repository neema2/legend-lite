<!-- An independent audit's report, filed verbatim (a subagent's read-only audit; the orchestrator's brief named the commit in the file name). -->

## Audit: build G1 fallbacks (branch head e9ab062c36, base origin/main 3b336f7cdf)

**Result: no BLOCKER. Three SHOULD-FIX items, four NITs.** No test files changed. I did not run Bazel; every finding below comes from reading the code.

### What holds up

**Classes that compile get exactly the same rows as before.**
- `TypedClass` is built in one place only, `ClassCompiler.java:95`.
- It makes one `Property.Stored` for each entry of `cd.properties()`, with the same name and in the same order (`:50-57`). Derived properties come only from `derivedProperties()` (`:58-76`), so the old `instanceof Stored` filter matches `cd.properties()` exactly.
- Superclasses are named by `headFqn`, which gives the `NameRef` or `Generic` name (`TypeClassifier.java:299-302`). The new `declaredSuperClassFqns` gives the same names.
- `findClass` and `findClassDefinition` both read `classifier.classDef` (`PureModelContext.java:299`, `:309`), so they cover the same classes.
- Rows differ only where a class on the walk failed to compile. Those classes are now listed and walked through.
- There is no catalog path left that compiles a class: no `findClass` remains in `MetamodelSeeds`, `OpSeeds` or `RelationalOpRows`.

**"Refused by name when read" is true.**
- The catalog's `Class` and `Property` mappings expose only `name` (`SystemMetamodel.java:1230-1235`, `:1354-1359`), so no catalog read can reach a property's type.
- A query typed against a class that did not compile calls `findClass`, and `TypeClassifier.classify` throws a `ModelException` naming the unknown type.
- `PureTestRunner.java:322-328` reports it as a FAIL with the message kept. Nothing catches it and falls back.
- What a query sees change: `Property.all()` and `$pm.property` now return the declared names for those classes, where before they returned nothing.

**Invariants 5 and 6 are kept, and it is faster.**
- Nothing is compiled, phase G is never reached, and each step of the walk goes through `ModelContext`. `ModelContext.isDeclaredSubtype` (`:394-416`) already walks classes this way.
- Before, the seed compiled every class. For the 374 failing classes it threw again on every visit, because the class cache only stores successes (`PureModelContext.java:300-301`). Now it does map lookups only.

**F11:** the message is the inliner's own, and nothing re-catches it. The callers are `HarnessDoor.admittedBody`, `EngineProjectAudience.admitted` and `PureTestRunner`, which only reports.

**One-seam goal:** no new hook, flag or call site.

### SHOULD-FIX

1. **No test pins F10a or F11.** The build's own measurement shows both corpus rosters unchanged, so reverting either change would turn nothing red. Missing tests:
   - **F10a:** a core test that builds a tolerant model with `Compiler.buildModule`: class `B { x: Unknown[1]; y: String[1]; }`, class `A extends B`, and a relational mapping of `A.y`. It should assert:
     - `MetamodelSeeds.rows("properties")` holds `(B,x)` and `(B,y)`;
     - the `property_mappings` row for `y` has owner `B`;
     - a query reading `B`'s property throws a `LegendCompileException` naming `Unknown`;
     - for a model that compiles, the rows equal the compiled class's stored properties.
   - **F11:** an `UpstreamPrintsTest` case where `marked(...)` is given a body whose helper the inliner refuses (a recursion). It should assert the exception propagates and its message equals what `UserCallInliner.inlineBody` itself throws. One case for each site.

2. **F11's first site can refuse a body the planner plans.**
   - `UpstreamPrints.java:186-187` inlines the statement on its own. Read that way its arguments are free and every arm is inlined; `holdsAPrintAsPlanned`'s own javadoc says so (`:203-212`).
   - Scenario: `let v = 1.5; my::check($v)`, where `check` matches on its argument. The `Float` arm asserts on a `toString()`; another arm reaches a recursion.
   - The planner's form, with the let, takes one arm and holds a print. Read alone, the inlining is refused, so the test now fails naming a function it never reaches. On main it was planned.
   - Main's comment named exactly this case (main `UpstreamPrints.java:182`). The record's "the planner's words" is true only of the second site.
   - At minimum: pin it with a test, and either word the refusal as the door's, giving the inliner's cause, or say this in the comment and the record.

3. **PCT channel B was not run, but it routes every legend-pure body through `UpstreamPrints.marked`** (`ChannelB.java:479`, `Harness.PCT_BODIES`). Its `ledger.tsv` pins every failure's text exactly. Run `//pct:pct_channel_b_duckdb` (a CI lane) before landing.

### NIT

- **Wrong comment at `OpSeeds.java:215`.** It says a null `cd` means "a platform type", but platform classes are found first (`KnowledgeLayer.java:82-85`). Null means a superclass name that resolves to nothing in a tolerant model. It is still skipped silently, and the owner falls back to the association or null.
- **Unreachable `continue` at `MetamodelSeeds.java:714`.** It cannot fire for this list of classes; invariant 4 says it should throw.
- **Duplicated helper.** `declaredSuperClassFqns` (`OpSeeds.java:254`) copies `TypeExpression.rawClassName` (`:252`, whose comment says "every ancestor walk follows this"). That runs against goal 1's "no duplication of logic".
- **Census label.** The census row calls F10a "Refused by name", but nothing new is refused: the change lists the classes, and the refusal already existed.
