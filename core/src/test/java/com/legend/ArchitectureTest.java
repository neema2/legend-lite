package com.legend;


import com.legend.protocol.TypeExpression;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

/**
 * The wall, and other structural invariants for {@code core/}.
 *
 * <p>If any test in this class fails, you have pierced an invariant
 * documented in {@code core/README.md §Strong invariants}. Do not add
 * an exception. Fix the offending code. The wall is non-negotiable.
 *
 * <p>The {@link #coreModuleHasNoDependenciesOnEngine wall test} is the
 * single most important assertion in this codebase: it guarantees that
 * the Strangler Fig migration stays clean — {@code core/} cannot
 * accidentally inherit a bug, a quirk, or a coupling from
 * {@code engine/}.
 *
 * <p>Permitted external dependencies (anything NOT under
 * {@code com.gs.legend.*}):
 * <ul>
 *   <li>JDK ({@code java.*}, {@code javax.*})</li>
 *   <li>JDBC drivers ({@code org.duckdb.*}, {@code org.sqlite.*})</li>
 *   <li>JUnit 5 + ArchUnit (test scope only)</li>
 * </ul>
 */
@Tag("guardrail")
final class ArchitectureTest {

    /**
     * Imports exactly the production classes: the product's jars, as core/BUILD.bazel's {@code :product_jars} declares
     * them (every core library, //base, //json and {@code :duckdb_cells}; Bazel workplan P3-27). Nothing is found from
     * a class's code source or excluded by where it sits: this test tree and the test support on the classpath are
     * simply not in the list. All structural rules apply to production code; tests may use whatever helpers they need
     * without piercing the production import boundary. {@link #theImportIsEveryProductLibrary} pins that every
     * product library is in it.
     */
    private static final JavaClasses CORE_PROD_CLASSES = importJars("legend.product.jars");

    /** The product's classes and the compatibility edge's ({@code com.legend.edge}, its own jar since phase D's D1.0b):
     *  the JDBC funnel rules hold the edge as they hold the product (the D part 1 audit's S6, 2026-11-15: until then
     *  PureV1Routes, TestDataRoutes and EdgeServer escaped them). */
    private static final JavaClasses CORE_AND_EDGE_CLASSES = importJars("legend.product.jars", "legend.edge.jars");

    /** The classes of the jars the declared lists name (java_jars): a jar is imported as a jar, not as a file path. */
    private static JavaClasses importJars(String... properties) {
        java.util.List<java.util.jar.JarFile> jars = new java.util.ArrayList<>();
        try {
            for (String property : properties) {
                for (java.nio.file.Path jar : com.legend.testing.Runfile.listed(property)) {
                    jars.add(new java.util.jar.JarFile(jar.toFile()));
                }
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars);
    }

    /** One class of every product library (`tools/deps/core-layers.txt`, plus `:duckdb_load`), by library. */
    private static final java.util.Map<String, String> PRODUCT_LIBRARIES = java.util.Map.ofEntries(
            java.util.Map.entry("spi", "com.legend.spi.ElementSink"),
            java.util.Map.entry("cache", "com.legend.cache.ContentStore"),
            java.util.Map.entry("values", "com.legend.values.PureDateLiteral"),
            java.util.Map.entry("error", "com.legend.error.LegendCompileException"),
            java.util.Map.entry("lexer", "com.legend.lexer.Lexer"),
            java.util.Map.entry("sql", "com.legend.sql.SqlQuery"),
            java.util.Map.entry("protocol", "com.legend.protocol.Protocol"),
            java.util.Map.entry("model", "com.legend.model.ConnectionDefinition"),
            java.util.Map.entry("parser", "com.legend.parser.ElementParser"),
            java.util.Map.entry("door", "com.legend.door.ModelFromText"),
            java.util.Map.entry("builtin", "com.legend.builtin.Pure"),
            java.util.Map.entry("platform", "com.legend.platform.WalledBodies"),
            // D71, 2026-10-30: the judge layer, out of exec; the test's run since slice 5 (2026-11-09)
            java.util.Map.entry("testexec", "com.legend.testexec.TestRunner"),
            java.util.Map.entry("compiler_element_type", "com.legend.compiler.element.type.ExprType"),
            java.util.Map.entry("sql_dialect", "com.legend.sql.dialect.SqlDialect"),
            java.util.Map.entry("database", "com.legend.database.Databases"),
            java.util.Map.entry("compiler", "com.legend.compiler.NameResolver"),
            java.util.Map.entry("normalizer", "com.legend.normalizer.ModelNormalizer"),
            java.util.Map.entry("lineage", "com.legend.lineage.ColumnLineageRows"),
            java.util.Map.entry("validation", "com.legend.validation.ValidateDesugar"),
            java.util.Map.entry("lowering", "com.legend.lowering.Lowerer"),
            java.util.Map.entry("plan", "com.legend.plan.QueryPlan"),
            java.util.Map.entry("resolver", "com.legend.resolver.StoreResolver"),
            java.util.Map.entry("setup", "com.legend.setup.CsvSeed"),
            java.util.Map.entry("exec", "com.legend.exec.PlanRunner"),   // Executor until its deletion, 2026-10-27
            java.util.Map.entry("probe", "com.legend.probe.Shadow"),
            java.util.Map.entry("testdatagen", "com.legend.testdatagen.TestDataGenerationNatives"),
            java.util.Map.entry("execution_plan", "com.legend.executionplan.ExecutionPlan"),
            // 2026-11-08 (docs/PLAN_AS_DATA_2026_11_07.md, steps 2 and 3): a test body's plan as data, and the exec
            // package's program half, its own target until step 9's S8 (2026-11-30) folded it into exec
            java.util.Map.entry("test_plan", "com.legend.testexecutionplan.TestPlan"),
            java.util.Map.entry("result", "com.legend.result.Batch"),
            java.util.Map.entry("planner", "com.legend.Compiler"),
            java.util.Map.entry("lite_v1", "com.legend.server.LiteV1Api"),
            // the test-planning library (the test-is-the-product plan's M3c, R17 C7, 2026-10-31)
            java.util.Map.entry("testplan", "com.legend.testplan.TestDoor"),
            // the door (the driver until slice 5, 2026-11-09)
            java.util.Map.entry("execution", "com.legend.Execution"),
            java.util.Map.entry("ide", "com.legend.ide.ModelIndex"),
            java.util.Map.entry("test", "com.legend.test.PureTestRunner"),
            java.util.Map.entry("server_lib", "com.legend.server.ConnectionResolver"),
            // DuckDB's cell types (:duckdb_load, with its Appender, until A2, 2026-11-10)
            java.util.Map.entry("duckdb_cells", "com.legend.exec.DuckDbCells"),
            // MongoDB's connector, beside the drivers (2026-10-17, docs/MONGODB_PLAN_2026_10_16.md D12)
            java.util.Map.entry("mongodb_connector", "com.legend.exec.MongoDbConnector"),
            // Postgres's JSON cells, beside its driver (the plan path program's step 9, 2026-10-19): on the product
            // jars since 2026-10-30 (D69, the audit's finding: a registered JDBC class no rule here had judged)
            java.util.Map.entry("postgres_cells", "com.legend.exec.PostgresCells"));

    /**
     * Every rule here judges {@link #CORE_PROD_CLASSES}; a product library missing from it is a library
     * no rule sees (2026-10-03: {@code :duckdb_load} was). So the import must hold a class of every
     * product library, and nothing of the test support.
     */
    @Test
    void theImportIsEveryProductLibrary() {
        java.util.List<String> missing = PRODUCT_LIBRARIES.entrySet().stream()
                .filter(e -> !CORE_PROD_CLASSES.contain(e.getValue()))
                .map(e -> e.getKey() + " (" + e.getValue() + ")").sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), missing,
                "product libraries no ArchitectureTest rule sees — put them on //core:guardrails's classpath");
        java.util.List<String> support = CORE_PROD_CLASSES.stream().map(com.tngtech.archunit.core.domain.JavaClass::getName)
                .filter(n -> n.startsWith("com.legend.testing.") || n.startsWith("com.legend.tools.")).sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), support, "test support judged as product");
    }


    /** The test runner's libraries among {@link #PRODUCT_LIBRARIES} (//test-runner's since step 9's S5, 2026-11-30): in
     *  {@code :product_jars} still, so every rule here judges them as before, and in none of the core's own jars. */
    private static final java.util.Set<String> TEST_RUNNER_LIBRARIES = java.util.Set.of("testexec", "test_plan",
            "testplan", "test");

    /** The core's own classes (step 9's S6, 2026-11-30): {@code :core_jars}, the product's jars less the test runner's,
     *  as the classes of {@link #CORE_PROD_CLASSES} they hold -- picked out of that import by name, never imported a
     *  second time (a second import of the whole product held twice the heap, and {@code :guardrails_edge}'s
     *  GuardNamesExistTest ran out of it, the first run of S6) -- and, apart, imported whole, a jar of {@code :core_jars}
     *  whose classes are not all in that import (none today: {@code :probe}, the decision probe's, is in both; the
     *  branch is for a core jar the product's would come to lack -- the audit of 2026-11-30's nit a). */
    private static final java.util.List<JavaClasses> CORE_ONLY_CLASSES = coreOnlyClasses();

    private static java.util.List<JavaClasses> coreOnlyClasses() {
        java.util.Set<String> inProduct = new java.util.HashSet<>();
        java.util.List<java.util.jar.JarFile> beyond = new java.util.ArrayList<>();
        try {
            for (java.nio.file.Path jar : com.legend.testing.Runfile.listed("legend.core.jars")) {
                java.util.jar.JarFile file = new java.util.jar.JarFile(jar.toFile());
                java.util.List<String> names = file.stream().map(java.util.jar.JarEntry::getName)
                        .filter(n -> n.endsWith(".class") && !n.endsWith("module-info.class"))
                        .map(n -> n.substring(0, n.length() - ".class".length()).replace('/', '.')).toList();
                if (names.stream().allMatch(CORE_PROD_CLASSES::contain)) {
                    inProduct.addAll(names);
                    file.close();
                } else {
                    beyond.add(file);
                }
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        java.util.List<JavaClasses> out = new java.util.ArrayList<>();
        out.add(CORE_PROD_CLASSES.that(com.tngtech.archunit.base.DescribedPredicate.describe("in :core_jars",
                (com.tngtech.archunit.core.domain.JavaClass c) -> inProduct.contains(c.getName()))));
        if (!beyond.isEmpty()) {
            out.add(new ClassFileImporter().importJars(beyond));
        }
        return java.util.List.copyOf(out);
    }

    private static boolean coreHolds(String className) {
        return CORE_ONLY_CLASSES.stream().anyMatch(c -> c.contain(className));
    }

    /** THE CORE REACHES NO TEST MACHINERY (step 9's S6, 2026-11-30; the plan's section 3): no class of the core's own jars
     *  depends on a class of the test runner -- the test planner, the test plan, the test run, the Pure test runner and
     *  the test door's two classes, whose libraries left the core with S5. */
    static final com.tngtech.archunit.lang.ArchRule CORE_REACHES_NO_TEST_MACHINERY = noClasses()
            .should().dependOnClassesThat().resideInAnyPackage("com.legend.testplan..", "com.legend.testexec..",
                    "com.legend.testexecutionplan..", "com.legend.test..")
            .orShould().dependOnClassesThat().haveFullyQualifiedName("com.legend.TestExecution")
            .orShould().dependOnClassesThat().haveFullyQualifiedName("com.legend.ExecuteOptions")
            .as("step 9: the core reaches no test machinery -- the test runner builds on the core, never the reverse");

    @Test
    void theCoreReachesNoTestMachinery() {
        CORE_ONLY_CLASSES.forEach(CORE_REACHES_NO_TEST_MACHINERY::check);
    }

    /** The rule bites a planted reach ({@link PlantedTestMachineryReach}, a core-shaped class naming the test door). */
    @Test
    void theCoreRuleBitesAPlantedReach() {
        AssertionError failed = org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class,
                () -> CORE_REACHES_NO_TEST_MACHINERY.check(
                        new ClassFileImporter().importClasses(PlantedTestMachineryReach.class)));
        org.junit.jupiter.api.Assertions.assertTrue(failed.getMessage().contains("PlantedTestMachineryReach"),
                failed.getMessage());
    }

    /** The core's own jars hold every product library but the test runner's, and no class of the test runner: the rule
     *  above judges the whole core and nothing above it. */
    @Test
    void theCoreJarsAreTheProductLessTheTestRunner() {
        java.util.List<String> missing = PRODUCT_LIBRARIES.entrySet().stream()
                .filter(e -> !TEST_RUNNER_LIBRARIES.contains(e.getKey()) && !coreHolds(e.getValue()))
                .map(e -> e.getKey() + " (" + e.getValue() + ")").sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), missing, "core libraries :core_jars lacks");
        java.util.List<String> runner = CORE_ONLY_CLASSES.stream().flatMap(JavaClasses::stream)
                .map(com.tngtech.archunit.core.domain.JavaClass::getName)
                .filter(n -> n.matches("com\\.legend\\.(test|testplan|testexec|testexecutionplan)\\..*")
                        || n.equals("com.legend.TestExecution") || n.equals("com.legend.ExecuteOptions"))
                .sorted().toList();
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), runner, "test-runner classes in :core_jars");
        org.junit.jupiter.api.Assertions.assertTrue(TEST_RUNNER_LIBRARIES.stream().allMatch(PRODUCT_LIBRARIES::containsKey),
                "a test-runner library no longer in PRODUCT_LIBRARIES: " + TEST_RUNNER_LIBRARIES);
    }

    /**
     * <strong>Invariant 1 — The wall.</strong> Nothing under
     * {@code com.legend.*} may depend on anything under
     * {@code com.gs.legend.*}.
     */
    @Test
    void coreModuleHasNoDependenciesOnEngine() {
        noClasses()
            .that().resideInAPackage("com.legend..")
            .should().dependOnClassesThat().resideInAPackage("com.gs.legend..")
            .as("THE WALL: no class in com.legend.* may import com.gs.legend.* — "
              + "reimplement what you need inside core/. See core/README.md.")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 2 — No {@code util/} package.</strong> Helpers
     * live with the code that needs them; a {@code util/} package is a
     * landfill in disguise. Matches any package whose path contains a
     * {@code util} or {@code utils} segment.
     */
    @Test
    void coreModuleHasNoUtilPackage() {
        noClasses()
            .should().resideInAnyPackage("..util..", "..utils..")
            .as("Invariant 2: no util/ package — helpers live with the code that needs them.")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The legend-sql wall (LEGEND_SQL_VISION.md).</strong> The SQL
     * layer is built to stand alone: it must not import the Pure compiler.
     * Frontend types meet SQL types only at the lowering boundary
     * ({@code com.legend.lowering.PureSql}).
     */
    @org.junit.jupiter.api.Test
    void sqlLayerIsStandalone() {
        noClasses()
            .that().resideInAPackage("com.legend.sql..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "com.legend.compiler..", "com.legend.parser..",
                    "com.legend.normalizer..", "com.legend.builtin..")
            .as("legend-sql stands alone: no Pure-compiler imports in com.legend.sql..")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 3 — Caches must be content-addressed.</strong> The only
     * sanctioned cache is {@code com.legend.cache.ContentStore}, keyed by a
     * {@link com.legend.cache.Hash} of content, which cannot desync. To keep a
     * name-/version-keyed cache (engine's {@code planCache} scar) from sneaking
     * in unreviewed, every {@code *Cache} / {@code *Store} type is funneled into
     * {@code com.legend.cache}. A reviewer there ensures it is content-addressed.
     *
     * <p>ArchUnit cannot prove the semantic &ldquo;no desync&rdquo; property;
     * the behavioral guarantee lives in {@code ContentStoreTest}. This rule is
     * the structural funnel that backs it.
     */
    /**
     * <strong>Invariant 4 — package layering is acyclic.</strong> Two cycles
     * (compiler&lt;-&gt;normalizer via a convenience overload; spec&lt;-&gt;spec.typed via
     * ExprType's location) shipped invisibly because one direction used
     * fully-qualified names no import-based review sees. This rule makes any
     * package cycle a test failure. The 2026-07 audit's fix; do not exclude
     * packages from it.
     */
    @Test
    void packageDependenciesAreAcyclic() {
        // Slices group by TOP segment: parser.* is one deliberate layer (its
        // parent<->child mutuality is sanctioned, audit §1e); everything else
        // must be acyclic ACROSS top-level packages.
        com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices()
            .matching("com.legend.(*)..")
            .should().beFreeOfCycles()
            .as("Invariant 4: no cycles across com.legend top-level packages — AUDIT_2026_07.md")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 4c — the root package is the TOP layer.</strong>
     * The acyclic-slices matcher {@code com.legend.(*)..} skips root
     * classes, so nothing structural prevented a phase from importing the
     * driver (Compiler/BodyDriver) — audit 19's blind spot. Phases
     * never call up into orchestration. (The harness bridge left
     * production in F1.2 — no exemption remains.)
     */
    @Test
    void phasesNeverDependOnTheDriverLayer() {
        noClasses()
            .that().resideOutsideOfPackage("com.legend")
            // the top layer is three packages since step C (D73, 2026-10-30): the root's doors, the plan machinery
            // (com.legend.planner) and the execution side's machinery (com.legend.driver)
            .and().resideOutsideOfPackages("com.legend.testplan", "com.legend.planner")
            // the server shell is a driver CONSUMER (HTTP/LSP/diagram on top
            // of Compiler) — a top-layer sibling, not a phase
            .and().resideOutsideOfPackage("com.legend.server..")
            // the product's test runner (batch 7a) is a driver CONSUMER too:
            // it discovers tests in a model and runs them through Compiler
            .and().resideOutsideOfPackage("com.legend.test..")
            .and().resideInAPackage("com.legend..")
            .should().dependOnClassesThat().belongToAnyOf(
                    com.legend.Compiler.class,
                    com.legend.testplan.BodyDriver.class)
            .as("Invariant 4c: the root's doors, the planner and the test's planner are the top"
                    + " layer — audit 19; step C, D73; slice 5 (the driver deleted, 2026-11-09)")
            .check(CORE_PROD_CLASSES);
    }

    // Invariant 4d's two rules, the golden-text renderers quarantined (engineStyleRendererIsQuarantinedToTheRootLayer)
    // and their interface quarantined to the root layer and the plan printer
    // (engineTextDialectIsQuarantinedToTheRootLayerAndThePlanPrinter), went 2026-11-19 with their subjects: A2 of the
    // compatibility program (stage A ratified by the user 2026-11-19) deleted legend-engine's SQL text printers
    // (EngineStyleH2, EngineStyleDB2, EngineStyleComposite) and EngineTextDialect under CP-4 (upstream's SQL text is
    // never promised). What prints SQL text on the compatibility routes now is the edge's own dialect
    // (PureText.dialect), handed to the plan text directly since A2's second PR; the edge rule
    // (PRODUCT_REACHES_NO_EDGE) still holds every product class off the edge.
    // (a guard moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards down"))

    /**
     * Sub-rule of Invariant 4 the top-level slices can't see: the typed HIR
     * package must not reach back into the checker package (the old
     * spec&lt;-&gt;spec.typed cycle existed solely because ExprType lived in spec).
     */
    @Test
    void typedHirDoesNotDependOnCheckers() {
        noClasses()
            .that().resideInAPackage("com.legend.compiler.spec.typed")
            .should().dependOnClassesThat().resideInAPackage("com.legend.compiler.spec")
            .as("Invariant 4b: compiler.spec.typed is below compiler.spec — AUDIT_2026_07.md")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 5 — the lowering consumes the TYPED HIR, not the
     * parser AST.</strong> Dispatch keys on {@code signatureKey()} strings and
     * date/time values live in {@code com.legend.values}; a parser import in
     * the lowering means types are being stapled onto syntax again
     * (AUDIT_2026_07 §1c).
     */
    @Test
    void loweringDoesNotTouchTheParserAst() {
        noClasses()
            .that().resideInAPackage("com.legend.lowering")
            .should().dependOnClassesThat().resideInAnyPackage("com.legend.parser..")
            .as("Invariant 5: lowering is parser-free — AUDIT_2026_07 §1c")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 6 — the pipeline's actual layer walls</strong>
     * (audit 15: all measured true, now pinned).
     */
    /** The nullness vocabulary (com.legend.base.Nullable/NonNull) is values-tier:
     * every layer may carry the annotations without breaching its wall. */
    private static final com.tngtech.archunit.base.DescribedPredicate<
            com.tngtech.archunit.core.domain.JavaClass> NULLNESS_ANNOTATIONS =
            com.tngtech.archunit.core.domain.JavaClass.Predicates
                    .belongToAnyOf(com.legend.base.Nullable.class,
                            com.legend.base.NonNull.class);

    @Test
    void sqlLayerIsFullyStandalone() {
        // stronger than Invariant 3's blacklist: sql depends on NOTHING
        // in com.legend outside itself (measured true — keep it so)
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAPackage("com.legend.sql..")
            .should().onlyDependOnClassesThat(
                    com.tngtech.archunit.core.domain.JavaClass.Predicates
                            .resideInAnyPackage("com.legend.sql..", "java..")
                            .or(NULLNESS_ANNOTATIONS)
                            // the runtime wall (2026-11-05, the deep audit): the renderer's one writer refuses to
                            // render while a plan runs -- RunScope, JDK-only in base, the scope the runner enters
                            // (its Exemption type went with the one exemption, 2026-11-05: zero exemptions)
                            .or(com.tngtech.archunit.core.domain.JavaClass.Predicates.type(
                                    com.legend.base.RunScope.class)))
            .as("Invariant 6a: com.legend.sql depends only on itself and the JDK")
            .check(CORE_PROD_CLASSES);
    }

    @Test
    void typedHirIsParserFree() {
        noClasses()
            .that().resideInAPackage("com.legend.compiler.spec.typed")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "com.legend.parser..", "com.legend.lexer..",
                    "com.legend.normalizer..")
            .as("Invariant 6b: the typed HIR never references the frontend")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * THE PRIZE RULE (audit 15 slice E): model-element records moved from
     * parser.element to {@code com.legend.model}, so every
     * post-normalization phase is FULLY parser-free — the model arrives
     * via the ModelContext facade as {@code com.legend.model} records and
     * nothing after the normalizer can see grammar machinery. The
     * resolver additionally never sees the untyped AST (model.spec).
     */
    @Test
    void postNormalizationPhasesAreParserFree() {
        noClasses()
            .that().resideInAnyPackage(
                    "com.legend.resolver", "com.legend.lowering",
                    "com.legend.exec", "com.legend.compiler.spec.typed")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "com.legend.parser..", "com.legend.lexer..",
                    "com.legend.normalizer..", "com.legend.ide..")
            .as("Invariant 6c: post-normalization phases never see the parser"
              + " — the model lives in com.legend.model")
            .check(CORE_PROD_CLASSES);
    }

    @Test
    void resolverNeverSeesTheUntypedAst() {
        // Strengthened 2026-08-04 with the protocol move: the resolver sees no
        // parse product at all — not the value-spec AST, not TypeExpression,
        // not Multiplicity. Measured true before pinning.
        noClasses()
            .that().resideInAPackage("com.legend.resolver")
            .should().dependOnClassesThat().resideInAPackage("com.legend.protocol..")
            .as("Invariant 6c': the resolver consumes model RECORDS and the"
              + " typed HIR — never any parse product (com.legend.protocol)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * The model is DATA: element records for the compiler. It sits below every
     * phase and may reach only the parse vocabulary ({@code protocol} — the
     * value-spec AST and type/multiplicity records are parse products and live
     * there) and the value vocabulary. Amended 2026-08-04: protocol became the
     * bottom layer (PARSER_DROP_IN_STATUS.md §2.3), so {@code model → protocol}
     * is the sanctioned direction; {@code protocol → model} is banned by 7b.
     */
    @Test
    void modelIsPureData() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAnyPackage("com.legend.model..")
            .should().onlyDependOnClassesThat(
                    com.tngtech.archunit.core.domain.JavaClass.Predicates
                            .resideInAnyPackage("com.legend.model..",
                                    "com.legend.protocol..",
                                    "com.legend.values",
                                    "com.legend.error", "java..")
                            .or(NULLNESS_ANNOTATIONS))
            .as("Invariant 6j: com.legend.model depends only on protocol/values/error"
              + " and the JDK — producers and consumers both sit above it")
            .check(CORE_PROD_CLASSES);
    }

    // ================================================================
    // Invariant 7 — the standalone drop-in (PARSER_DROP_IN_PLAN.md).
    // The extractable parser artifact is {lexer, parser, protocol,
    // values}: a future legend-parser jar must carry NOTHING else.
    // These three rules are the wall that keeps it extractable. They
    // are deliberately allowlists, not blacklists — a new dependency
    // is a failure until it is argued into the rule.
    // ================================================================

    /**
     * <strong>Invariant 7a — the lexer depends on the JDK. Full stop.</strong>
     * No model, no protocol, no values — a token stream is characters in,
     * offsets out. (The nullness annotations are compile-time vocabulary,
     * carried by every layer.)
     */
    @Test
    void lexerDependsOnNothingButTheJdk() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAPackage("com.legend.lexer..")
            .should().onlyDependOnClassesThat(
                    com.tngtech.archunit.core.domain.JavaClass.Predicates
                            .resideInAnyPackage("com.legend.lexer..", "java..")
                            .or(NULLNESS_ANNOTATIONS))
            .as("Invariant 7a: com.legend.lexer depends on the JDK and nothing else")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 7b — protocol is the bottom parse-product layer.</strong>
     * It holds everything the parser produces (elements-for-the-wire, the
     * value-spec AST, TypeExpression, Multiplicity, SourceInfo, Realization)
     * and may reach only {@code com.legend.values} (date/time literal
     * vocabulary — itself JDK-only by 6g), {@code com.legend.json} (the JSON
     * escape table the emitter writes with; amended 2026-09-26 when JSON left
     * core for its own module //json, which depends on nothing but the null
     * annotations) and the JDK. In particular:
     * <b>no model, no parser, no lexer</b>. The wire-shape knowledge stays in
     * {@code ProtocolEmitter}; the model adapter lives on the model side
     * ({@code com.legend.model.FromProtocol}).
     */
    @Test
    void protocolIsTheBottomLayer() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAPackage("com.legend.protocol..")
            .should().onlyDependOnClassesThat(
                    com.tngtech.archunit.core.domain.JavaClass.Predicates
                            .resideInAnyPackage("com.legend.protocol..",
                                    "com.legend.values", "com.legend.json", "java..")
                            .or(NULLNESS_ANNOTATIONS))
            .as("Invariant 7b: com.legend.protocol depends only on values, the JSON"
              + " module and the JDK — it is the bottom layer of the standalone drop-in")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 7c — the parser's dependency surface is pinned.</strong>
     * Endgame ({@code PARSER_DROP_IN_PLAN.md} §2.1): the parser reads tokens
     * and produces protocol records — {@code lexer + protocol + values} and
     * nothing else. {@code model..} left this list 2026-10-21 (the protocol
     * program's leg 8, last step, docs/PROTOCOL_PROGRAM_2026_10_05.md): every
     * element kind is parsed into its record, and a text meets the compiler's
     * model only through {@code door.ModelFromText}, outside the parser.
     * <b>Shrink this list; never grow it.</b>
     */
    @Test
    void parserDependencySurfaceIsPinned() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAPackage("com.legend.parser..")
            .should().onlyDependOnClassesThat(
                    com.tngtech.archunit.core.domain.JavaClass.Predicates
                            .resideInAnyPackage("com.legend.parser..",
                                    "com.legend.lexer..",
                                    "com.legend.protocol..",
                                    "com.legend.values",
                                    "com.legend.error",     // ParseException extends the shared error vocabulary (a JDK-only leaf, 6g)
                                    "com.legend.spi",       // the OVERLAY seam (Phase M): SectionGrammarRegistry routes ### sections through it — a stable JDK-only contract, below the parser by design
                                    "java..")
                            .or(NULLNESS_ANNOTATIONS))
            .as("Invariant 7c: the parser consumes tokens and produces protocol"
              + " records — nothing above it, ever")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * THE OPAQUE CARRIER IS LOCKED. {@code OpaqueElementDefinition} exists for
     * ONE situation: a section owned by an overlay grammar in someone else's
     * jar, which core genuinely cannot open. It is not a hiding place for
     * built-in sections we have not modelled yet — used that way it turns a
     * loud parse failure into a silent hole, because an opaque element is
     * invisible to {@code findConnection}, to the resolver and to every
     * compiler phase. That happened once (###Data, and Measure and the
     * non-relational connections nearly followed), which is why the
     * construction sites are now pinned rather than merely discouraged.
     *
     * <p>{@link com.legend.parser.OverlayElementSink} is the only legitimate
     * producer. {@code ElementParser} WAS a named, temporary exemption for the
     * ###Data crutch; PARSER_COMPLETENESS_PLAN.md §3.1 landed 2026-09-16 —
     * data elements are {@code DataDefinition} now — and the whitelist is
     * empty, as the zero-regex gate's discipline demands.
     *
     * <p>KNOWN BLIND SPOT, verified by deliberately violating the rule: ArchUnit
     * sees constructor calls, field and return types, but NOT pattern-matching
     * switch cases ({@code case OpaqueElementDefinition oe ->} in NameResolver
     * does not trip it). That is acceptable because abuse requires CONSTRUCTING
     * a carrier, and construction is caught — but do not read this gate as
     * proving nothing merely READS the type.
     */
    @Test
    void opaqueCarrierIsLockedToTheOverlaySeam() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses()
            .that().resideOutsideOfPackages("com.legend.model..")
            .and().haveSimpleNameNotContaining("OverlayElementSink")
            .should().dependOnClassesThat()
                    .haveSimpleName("OpaqueElementDefinition")
            .as("Invariant 12: only the OVERLAY seam mints opaque elements —"
              + " a built-in section we cannot model is a LOUD failure, never"
              + " a blob (PARSER_COMPLETENESS_PLAN.md §2)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * Invariant 12's record side (2026-10-10, the protocol program's leg 8: the parser's output is records only, so
     * the overlay seam mints a {@code Protocol.POpaqueElement} and the compiler's door carries it as the model's
     * opaque element): only {@code OverlayElementSink} constructs one; the protocol package names it in its exhaustive
     * switches (the emitter refuses it), the model's door converts it.
     */
    @Test
    void opaqueRecordIsLockedToTheOverlaySeam() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses()
            .that().resideOutsideOfPackages("com.legend.protocol..", "com.legend.model..")
            .and().haveSimpleNameNotContaining("OverlayElementSink")
            .should().dependOnClassesThat()
                    .haveSimpleName("POpaqueElement")
            .as("Invariant 12: only the OVERLAY seam mints opaque records")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The driver has one caller (step C, D73, 2026-10-30; the router between them since the
     * test-is-the-product plan's M5, 2026-11-01, the M5 audit's S5).</strong> {@code BodyDriver} was package-private
     * by design while it shared the root package with the execution door; the driver's machinery is its own package
     * now ({@code com.legend.driver}). The execution door ({@code TestExecution.runProgram}) calls the body router
     * ({@code TestPlanner}), which runs a body of a moved class on the program road and walks every other with the
     * body driver: the walk is reached from the driver package alone, and the router from the door alone.
     */
    @Test
    void theDriverHasOneCaller() {
        // slice 5 (2026-11-09): the driver package is deleted; the body driver's planning environment is the test
        // planner's, its run the test's run's, each entry the door's alone
        noClasses()
            .that().resideOutsideOfPackage("com.legend.testplan")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testplan\\.BodyDriver(\\$.*)?")
            .as("step C, M5: the body driver's planning environment is the test planner's alone")
            .check(CORE_PROD_CLASSES);
        noClasses()
            .that().resideOutsideOfPackage("com.legend.testplan")
            .and().doNotHaveFullyQualifiedName("com.legend.TestExecution")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testplan\\.TestPlanner(\\$.*)?")
            .as("M5: the test planner is the test door's alone (TestExecution.planBody, planProgram)")
            .check(CORE_PROD_CLASSES);
        noClasses()
            .that().resideOutsideOfPackage("com.legend.testexec")
            .and().doNotHaveFullyQualifiedName("com.legend.TestExecution")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.testexec\\.TestRunner(\\$.*)?")
            .as("slice 5: the test's run is the test door's alone (TestExecution.runBody)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The planner is execution-free at the class level (step C, D73, 2026-10-30).</strong> The build says it
     * ({@code //core:planner} depends on neither {@code :driver} nor {@code :exec}); this rule says it where a reach by
     * name would show: the plan machinery ({@code com.legend.planner}) and the root's three plan-side doors
     * ({@code Compiler}, {@code TypedQuery}, {@code HeldModels}) depend on no class of the driver, the runtime or the
     * judge.
     */
    @Test
    void plannerIsExecutionFree() {
        PLANNER_IS_EXECUTION_FREE.check(CORE_PROD_CLASSES);
    }

    /** STEP C (the rule of {@link #plannerIsExecutionFree}). */
    static final com.tngtech.archunit.lang.ArchRule PLANNER_IS_EXECUTION_FREE = noClasses()
            .that().resideInAPackage("com.legend.planner")
            .or().haveFullyQualifiedName("com.legend.Compiler")
            .or().haveFullyQualifiedName("com.legend.TypedQuery")
            .or().haveFullyQualifiedName("com.legend.HeldModels")
            .should().dependOnClassesThat().resideInAnyPackage("com.legend.testplan", "com.legend.exec..",
                    "com.legend.testexec")
            .as("step C: planning never touches the test's planner, the runtime or the test's run");

    /** {@link #plannerIsExecutionFree} fails on a planner class that runs a plan ({@code planner.PlantedPlanRun}, a test
     *  class planted for this alone; C's self-audit, check 6, 2026-11-12: until then the rule had none). */
    @Test
    void thePlannerRuleBitesAPlantedRun() {
        bites(PLANNER_IS_EXECUTION_FREE, com.legend.planner.PlantedPlanRun.class);
    }

    /**
     * <strong>The planner writes no file (E-1 of the total-wall program, the user's ruling of 2026-11-12: the lean-SQL
     * sets' capture OUT of the product).</strong> The planner's library -- its doors, {@code com.legend.planner}, lowering,
     * the compilers, the resolver, the normalizer, the parser and the lexer, the SQL tree and its dialects -- opens no
     * file for writing: no {@code FileOutputStream}, {@code FileWriter} or
     * {@code RandomAccessFile}, and no {@code java.nio.file.Files} write. It compiles to WebAssembly too, where there is
     * no file to write. A capture is a test harness's, installed as a {@code planner.PlanningObserver}
     * ({@code com.legend.leansql.QueryCaptureListener}).
     */
    @Test
    void thePlannerWritesNoFile() {
        PLANNER_WRITES_NO_FILE.check(CORE_PROD_CLASSES);
    }

    /** {@link #thePlannerWritesNoFile} fails on a planner class that writes a file, by EACH of its clauses alone
     *  ({@code planner.PlantedFileWrite.EACH}, test classes in the planner's package, one write each: the file streams,
     *  the print streams over a file or its name, every {@code Files} writer, copy, move, create and channel, a
     *  {@code FileChannel} opened) -- the rule bites (2026-11-15, PR1's review: it had no planted violator; the PR1
     *  re-review's A3, 2026-11-16: one violator per clause, since the rule fails when any one fires). */
    @Test
    void thePlannerFileRuleBitesAPlantedWrite() {
        for (Class<?> planted : com.legend.planner.PlantedFileWrite.EACH) {
            bites(PLANNER_WRITES_NO_FILE, planted);
        }
        org.junit.jupiter.api.Assertions.assertEquals(17, com.legend.planner.PlantedFileWrite.EACH.size(),
                "one planted violator per clause of the rule");
    }

    /** The calls that write a file: {@code java.nio.file.Files}' writers, copies, moves and channels, and a
     *  {@code FileChannel} opened. */
    private static final java.util.Set<String> FILES_WRITES = java.util.Set.of("write", "writeString", "newOutputStream",
            "newBufferedWriter", "copy", "move", "createFile", "createTempFile", "newByteChannel");

    /** The planner's library (its doors, {@code com.legend.planner}, lowering, the compilers, the resolver, the
     *  normalizer, the parser and the lexer, the SQL tree and its dialects, the test planner and the diagnostics
     *  switchboard planning reads) opens no file for writing. */
    private static final com.tngtech.archunit.lang.ArchRule PLANNER_WRITES_NO_FILE = noClasses()
            .that().haveFullyQualifiedName("com.legend.Compiler")
            .or().haveFullyQualifiedName("com.legend.TypedQuery")
            .or().haveFullyQualifiedName("com.legend.HeldModels")
            .or().resideInAnyPackage("com.legend.planner..", "com.legend.lowering..", "com.legend.compiler..",
                    "com.legend.resolver..", "com.legend.normalizer..", "com.legend.parser..", "com.legend.lexer..",
                    "com.legend.sql..", "com.legend.testplan..", "com.legend.diagnostics..")
            .should().dependOnClassesThat().haveFullyQualifiedName("java.io.FileOutputStream")
            .orShould().dependOnClassesThat().haveFullyQualifiedName("java.io.FileWriter")
            .orShould().dependOnClassesThat().haveFullyQualifiedName("java.io.RandomAccessFile")
            .orShould().callConstructorWhere(com.tngtech.archunit.base.DescribedPredicate.describe(
                    "a PrintWriter or PrintStream over a file",
                    (com.tngtech.archunit.core.domain.JavaConstructorCall call) -> {
                        String owner = call.getTargetOwner().getFullName();
                        if (!owner.equals("java.io.PrintWriter") && !owner.equals("java.io.PrintStream")) {
                            return false;
                        }
                        var params = call.getTarget().getRawParameterTypes();
                        return !params.isEmpty() && (params.get(0).getFullName().equals("java.io.File")
                                || params.get(0).getFullName().equals("java.lang.String"));
                    }))
            .orShould().callMethodWhere(com.tngtech.archunit.base.DescribedPredicate.describe(
                    "a java.nio.file.Files write or a FileChannel opened",
                    (com.tngtech.archunit.core.domain.JavaMethodCall call) ->
                            call.getTargetOwner().getFullName().equals("java.nio.file.Files")
                                    && FILES_WRITES.contains(call.getName())
                            || call.getTargetOwner().getFullName().equals("java.nio.channels.FileChannel")
                                    && call.getName().equals("open")))
            .as("E-1: the planner writes no file; a capture is a test harness's observer");

    /**
     * <strong>The test-planning library is the driver's alone (the test-is-the-product plan's B4, brought forward to
     * M3 by R17 C7, 2026-10-31).</strong> The kinds only a test's program holds -- effects, seeds, the eager run,
     * asserts -- are planned by {@code com.legend.testplan} through the planner's extension point
     * ({@code planner.ProgramKinds}); the build keeps it off the plan side ({@code //core:plan_side} carries no
     * {@code :testplan}), and this rule says it at the class level: no class outside the library and the driver
     * depends on it -- not the planner, so the product's query door plans none of a test's kinds, and not the server.
     * The server carries the driver (it runs a test body for its IDE), so its binary holds the library; no server
     * class reaches it. The driver calls it from M5 (R16): until then its callers are its tests.
     */
    @Test
    void theTestPlanningLibraryIsTheDriversAlone() {
        noClasses()
            .that().resideOutsideOfPackages("com.legend.testplan", "com.legend")
            .should().dependOnClassesThat().resideInAPackage("com.legend.testplan")
            .as("B4, R17 C7: the test-planning library is the door's alone (the driver's until slice 5)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The program road's test entry has one caller (the test-is-the-product plan's M3c, 2026-10-31).</strong>
     * {@code PlanMaker.testProgram} plans a body whatever it holds, a test's kinds by the hook it is handed; the
     * product's query door ({@code PlanMaker.plan}) refuses those kinds first (QueryDoor). Only the test-planning
     * library's door calls it.
     */
    @Test
    void theProgramRoadsTestEntryIsTheTestDoors() {
        PROGRAM_ROAD_TEST_ENTRY.check(CORE_PROD_CLASSES);
    }

    /** {@link #theProgramRoadsTestEntryIsTheTestDoors} over the hosts' doors as well (the final audit of 9af16fbe58's J2,
     *  2026-11-14: a class in the boundary's package {@code planner} called PlanMaker.testProgram and had raw SQL
     *  planned, the rule reading core alone). */
    @Test
    void theHostsDoorsReachNotTheProgramRoadsTestEntry() {
        PROGRAM_ROAD_TEST_ENTRY.check(coreAndTheHostsDoors());
    }

    /** The plan handles' scans each ask {@code PlanAllocations.noLineageRows} before answering "no rows" for a
     *  lowering's failure, so the raw-SQL refusal propagates by name (the final audit of 9af16fbe58's J7, 2026-11-14:
     *  the catches swallowed Compiler.lowerResolved's refusal). The predicate is ProductStatementsTest's
     *  theLineageScansLetTheRawSqlRefusalThrough (the refusal told apart by its class, com.legend.error.RawSqlRefusal);
     *  that the refusal is rethrown, BodyRouterParityTest's theColumnLineageScanLetsTheRawSqlRefusalThroughAsItself
     *  (a body's failure is the refusal itself, under both judges; the C4 final fix round's nit, 2026-11-14). */
    @Test
    void thePlanHandlesScansLetTheRawSqlRefusalThrough() {
        com.tngtech.archunit.core.domain.JavaClass allocations = CORE_PROD_CLASSES.get(
                com.legend.planner.PlanAllocations.class);
        for (String scan : java.util.List.of("registerPlanRows", "registerColumnLineageRows")) {
            org.junit.jupiter.api.Assertions.assertTrue(allocations.getMethods().stream()
                    .filter(m -> m.getName().equals(scan))
                    .flatMap(m -> m.getMethodCallsFromSelf().stream())
                    .anyMatch(c -> c.getName().equals("noLineageRows")), scan + " answers no rows without asking");
        }
        // registerLineageRows answers no rows for no failure since C5-J item 4 (2026-11-15, G7): it catches nothing, so
        // every failure -- the raw-SQL refusal among them -- propagates as itself
        org.junit.jupiter.api.Assertions.assertTrue(allocations.getMethods().stream()
                .filter(m -> m.getName().equals("registerLineageRows"))
                .allMatch(m -> m.getTryCatchBlocks().isEmpty()), "registerLineageRows catches a failure");
    }

    /** {@link #PROGRAM_ROAD_TEST_ENTRY} fails on a planted caller outside the test door ({@code server.PlantedTestProgram},
     *  the final audit of 9af16fbe58's J2: until then no planted violator held it). */
    @Test
    void theProgramRoadRuleBitesAPlantedCaller() {
        bites(PROGRAM_ROAD_TEST_ENTRY, com.legend.server.PlantedTestProgram.class);
    }

    /** B12 item 1 (the rule of {@link #theProgramRoadsTestEntryIsTheTestDoors}): a call or a reference
     *  ({@link #invokesWhere}). */
    static final com.tngtech.archunit.lang.ArchRule PROGRAM_ROAD_TEST_ENTRY = noClasses()
            .that().resideOutsideOfPackage("com.legend.testplan")
            .should().accessTargetWhere(invokesWhere("PlanMaker.testProgram",
                    a -> a.getTargetOwner().isEquivalentTo(com.legend.planner.PlanMaker.class)
                            && a.getName().equals("testProgram")))
            .as("B12 item 1: the program road's test entry is the test door's");

    /**
     * <strong>A product statement is prepared by the planners alone (the C4 audit's M5, 2026-11-13).</strong>
     * {@code ProductStatements.prepare} is the first step of the product's road (the inliner, the resolver, the
     * cross-store and raw-SQL guards before the lowering); its plan and lowering steps ({@code planned}, {@code lower},
     * {@code lowerer}) are package-private to the planner. Only the planner's own package and the test planner's call
     * it, by a call or a reference. {@link #thePrepareRuleBitesAPlantedCaller} shows it bites.
     */
    @Test
    void aProductStatementIsPreparedByThePlannersAlone() {
        PREPARE_IS_THE_PLANNERS.check(CORE_PROD_CLASSES);
    }

    /** The rule of {@link #legendEnginesDoorTypesAQueryThroughItsSetting}. */
    static final com.tngtech.archunit.lang.ArchRule ENGINE_DOOR_TYPES_THROUGH_ITS_SETTING = noClasses()
            .that().resideInAPackage("com.legend.edge")
            .and().doNotHaveFullyQualifiedName("com.legend.edge.EngineComparisons")
            // legend-engine's service tests' runner: test machinery (leaving the product with the edition program's
            // step 9), which runs a test's body through the test door, never a request through a route
            .and().doNotHaveFullyQualifiedName("com.legend.edge.ServiceTestRunner")
            .should().accessTargetWhere(invokesWhere("Compiler.query or Compiler.queryResolved",
                    a -> a.getTargetOwner().isEquivalentTo(com.legend.Compiler.class)
                            && (a.getName().equals("query") || a.getName().equals("queryResolved"))))
            .as("the edition program's step 4 (2026-11-26): legend-engine's door types a query through its one"
                    + " admission, EngineComparisons.query, which hands over the door's comparison setting");

    /**
     * <strong>LEGEND-ENGINE'S DOOR TYPES A QUERY THROUGH ITS SETTING (2026-11-26, the audit of the edition program's
     * steps 4 and 5).</strong> A query typed by {@code Compiler.query} alone is typed under lite's comparison setting,
     * the default; a compatibility door hands its own ({@code TypedQuery.comparing}) before anything reads the query's
     * body or a body it reaches. That was a thing each route had to remember, and two did not: the test-data routes
     * typed their query for the door's raw-SQL check, which types the bodies the query reaches, so once lite read
     * bodies (step 4) they refused a legend-engine model whose function compares across types. Now the door has one
     * admission ({@code EngineComparisons.query}) and no other class of the edge may type a query at all.
     */
    @Test
    void legendEnginesDoorTypesAQueryThroughItsSetting() {
        ENGINE_DOOR_TYPES_THROUGH_ITS_SETTING.check(CORE_AND_EDGE_CLASSES);
    }

    /** {@link #aProductStatementIsPreparedByThePlannersAlone} over the hosts' doors as well (the follow-up audit's G1,
     *  2026-11-14): the boundary ({@code //wasm:boundary}, its package {@code planner}, outside the planners'), the
     *  tab's adapter ({@code //wasm:tab}), the engine module's entry ({@code //wasm:edge_tab}, the user's K2 ruling,
     *  2026-11-18) and the native entry ({@code //native:entry}) prepare no product statement either. */
    @Test
    void theHostsDoorsPrepareNoProductStatement() {
        JavaClasses classes = coreAndTheHostsDoors();
        // each host's door is held by the rule: none resides in the planners' packages, which the rule exempts
        for (String door : java.util.List.of("planner.Boundary", "planner.TabExports", "com.legend.edge.wasm.EngineExports",
                "com.legend.nativelib.Compiler")) {
            org.junit.jupiter.api.Assertions.assertFalse(classes.get(door).getPackageName().matches(
                    "com\\.legend\\.(planner|testplan)(\\..*)?"), door + " is exempt from the rule");
        }
        PREPARE_IS_THE_PLANNERS.check(classes);
    }

    /**
     * <strong>A MODEL'S RECORDS ARE READ BY THE CHECKED DOORS ALONE (the final audit of 9af16fbe58's J5,
     * 2026-11-14).</strong> The model's door ({@code model.ModelFromProtocol}: records in, the compiler's parsed model
     * out) is pure data -- its package reaches protocol, values and error alone (invariant 6j, {@link #modelIsPureData})
     * -- so it cannot ask the run's wall itself. Its callers do, and are these alone, default-deny: the parse doors,
     * {@code door.Parse} (whose {@code model} asks first; until C5-J item 1, 2026-11-15, the root's {@code Compiler}
     * called it directly, asking in {@code compileModel(records)}) and {@code door.ModelFromText} (whose {@code parse}
     * and {@code element} ask first). A new caller is named here the day it is written; since C5-J item 1 the wider
     * {@link #everyParseIsReachedThroughADoorThatAsks} holds every parse entry, this door's among them.
     */
    @Test
    void aModelsRecordsAreReadByTheCheckedDoorsAlone() {
        MODEL_RECORDS_BY_THE_CHECKED_DOORS.check(coreAndTheHostsDoors());
    }

    /** {@link #aModelsRecordsAreReadByTheCheckedDoorsAlone} fails on a class that reads a model's records past the
     *  checked doors, by a call and by a reference ({@code server.PlantedModelRead}, planted for this alone). */
    @Test
    void theModelRecordsRuleBitesAPlantedCaller() {
        bites(MODEL_RECORDS_BY_THE_CHECKED_DOORS, com.legend.server.PlantedModelRead.class);
        bites(MODEL_RECORDS_BY_THE_CHECKED_DOORS, com.legend.server.PlantedModelRead.ByReference.class);
    }

    /** The rule of {@link #aModelsRecordsAreReadByTheCheckedDoorsAlone}. */
    static final com.tngtech.archunit.lang.ArchRule MODEL_RECORDS_BY_THE_CHECKED_DOORS = noClasses()
            .that().resideOutsideOfPackage("com.legend.model")
            .and().doNotHaveFullyQualifiedName("com.legend.door.Parse")
            .and().doNotHaveFullyQualifiedName("com.legend.door.ModelFromText")
            .should().accessTargetWhere(invokesWhere("ModelFromProtocol.of or element",
                    a -> a.getTargetOwner().isEquivalentTo(com.legend.model.ModelFromProtocol.class)
                            && (a.getName().equals("of") || a.getName().equals("element"))))
            .as("J5 (2026-11-14): a model's records are read by the doors that ask the run's wall alone");

    /**
     * <strong>EVERY PARSE IS REACHED THROUGH A DOOR THAT ASKS (C5-J item 1, 2026-11-15: a wider Java witness).</strong>
     * The lexer (phase A) is JDK-only (invariant 7a), the parser (the parser half of B, and C) depends on nothing above
     * it (7c), and the model's records door ({@code ModelFromProtocol}) is pure data (6j): none can ask the run's wall.
     * So outside them they are reached through the parse doors alone ({@link #PARSE_DOORS}: {@code door.Parse},
     * {@code door.ModelFromText} and the IDE's {@code ide.DocumentParse}), default-deny, by a call or a reference ({@link #PARSE_BY_THE_DOORS}); and every door
     * method that reaches one asks FIRST ({@link #parseDoorViolations}: a call of {@code RunScope.planning} on an
     * earlier line than its first parse), holds no lambda, makes no reference, and the doors hold no nested class --
     * ArchUnit reads a lambda's calls as its enclosing method's, so a question asked when a callback is MADE would pass
     * for one asked when it RUNS. A parse entry ({@link #isParseEntry}) is a constructor or a method of a lexer or
     * parser class that is not data the parse made or names (an exception, an enum, a record, the token stream), and
     * {@code ModelFromProtocol}'s {@code of} and {@code element}; the IDE's indexer reads a lexed document's tokens with
     * two of the parser's token helpers ({@link #TOKEN_READERS}), named. The embedded languages' readers are entries
     * too (C5-J's last round, A1, 2026-11-15): every method of an island's reader but a word's test it names
     * ({@link #ISLAND_READERS}, {@link #ISLAND_READER_HELPERS}), and a dialect's parse ({@code InputDialect#parse}); they
     * sit in the protocol layer, which cannot ask (7b), so their callers are the readers and dialects themselves
     * ({@link #ISLAND_DIALECTS}) and the door ({@code door.Parse}: {@code sqlIsland}, {@code tsIsland},
     * {@code tsItem}, {@code cypherIsland}), and the translators take the tree. Invariant 6i's sanctioned users of the grammar
     * parsers became the doors with it ({@link #parseMachineryIsUsedOnlyWhereSanctioned}). {@code PhaseEntriesRefusedInsideARunTest} pins
     * each door's refusal by its phase; {@link #theParseRulesBiteAPlantedCaller} shows both halves bite.
     */
    @Test
    void everyParseIsReachedThroughADoorThatAsks() {
        JavaClasses classes = coreAndTheHostsDoors();
        for (String door : PARSE_DOORS) {
            org.junit.jupiter.api.Assertions.assertTrue(classes.contain(door), "the import holds " + door);
        }
        // the SDLC's door to the compiler, which parses a model's text, is read too (the C5-J audit's nit, 2026-11-15)
        org.junit.jupiter.api.Assertions.assertTrue(classes.contain("com.legend.sdlc.grammar.CoreGrammar"),
                "the import holds the SDLC's grammar");
        PARSE_BY_THE_DOORS.check(classes);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), parseDoorViolations(classes, PARSE_DOORS));
    }

    /**
     * <strong>THE BUILD-TIME CODE PARSES THROUGH THE DOORS, OR IS NAMED (C5-J's last round, A2, 2026-11-15).</strong>
     * Code outside the product reads Pure text too: the generators that write the platform's declarations
     * ({@code //spec:generators}), the render census's hand tool ({@code RenderCensus}) and the engine runner's parse
     * probe ({@code perf.LiteParseMain}). Until now the parse rule read the product's jars and the hosts' doors alone,
     * so these were unscanned, silently. They are read now ({@code //core:build_time_jars}), each held to
     * {@link #PARSE_BY_THE_DOORS} -- the census and the probe parse through {@code door.Parse} -- but for the ones named
     * in {@link #BUILD_TIME_READERS}, each with its reason; and each named one is shown to read past the doors still,
     * so a name does not outlive its reason.
     */
    @Test
    void theBuildTimeCodeParsesThroughTheDoorsOrIsNamed() {
        JavaClasses build = buildTimeCode();
        for (String tool : java.util.List.of("com.legend.generators.PreludeGenerator", "RenderCensus",
                "perf.LiteParseMain")) {
            org.junit.jupiter.api.Assertions.assertTrue(build.contain(tool), "the import holds " + tool);
        }
        PARSE_BY_THE_DOORS.check(build.that(com.tngtech.archunit.base.DescribedPredicate.describe(
                "are no named build-time reader", c -> !BUILD_TIME_READERS.containsKey(topLevel(c)))));
        for (String named : BUILD_TIME_READERS.keySet()) {
            JavaClasses one = build.that(com.tngtech.archunit.base.DescribedPredicate.describe(named,
                    c -> topLevel(c).equals(named)));
            org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class, () -> PARSE_BY_THE_DOORS.check(one),
                    named + " is named as reading past the doors, and reads through them: drop its name");
        }
    }

    /** The build-time code that reads Pure text past the parse doors, by class, with its reason
     *  ({@link #theBuildTimeCodeParsesThroughTheDoorsOrIsNamed}). */
    static final java.util.Map<String, String> BUILD_TIME_READERS = java.util.Map.of(
            "com.legend.generators.PreludeGenerator",
            "it writes the platform's declarations (prelude.pure) from upstream's .pure sources as a build action"
                    + " (//spec:gen_prelude, under //:update_generated and its diff test), reading each declaration at"
                    + " its token with the parser's cursor (ElementParser.at over a token stream it lexed): a cursor no"
                    + " door offers, in a process no plan runs in -- never in a query, never in the product");

    /** The build-time code's classes ({@code //core:build_time_jars}): the generators, the render census, the engine
     *  runner. */
    private static JavaClasses buildTimeCode() {
        java.util.List<java.util.jar.JarFile> jars = new java.util.ArrayList<>();
        try {
            for (java.nio.file.Path jar : com.legend.testing.Runfile.listed("legend.build_time.jars")) {
                jars.add(new java.util.jar.JarFile(jar.toFile()));
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars);
    }

    /** {@link #everyParseIsReachedThroughADoorThatAsks} fails on a class that parses past the doors -- by a call, by a
     *  reference, a token stream's range lexed again ({@code lexRange}), and a model's records read
     *  ({@code server.PlantedParse}, {@code server.PlantedModelRead}); an island's text read by each embedded
     *  language's reader, by a dialect, through the dialects' interface and by a reference
     *  ({@code compiler.spec.PlantedIslandParse}, C5-J's last round) -- and on a
     *  door that parses without asking, asks after it parses, or parses in a lambda ({@code door.PlantedUnaskedDoor},
     *  {@code PlantedLateDoor}, {@code PlantedLambdaDoor}): test classes planted for this alone. */
    @Test
    void theParseRulesBiteAPlantedCaller() {
        bites(PARSE_BY_THE_DOORS, com.legend.server.PlantedParse.class);
        bites(PARSE_BY_THE_DOORS, com.legend.server.PlantedParse.ByReference.class);
        bites(PARSE_BY_THE_DOORS, com.legend.server.PlantedParse.LexesARange.class);
        bites(PARSE_BY_THE_DOORS, com.legend.server.PlantedModelRead.class);
        // the embedded languages' readers (C5-J's last round, A1, 2026-11-15): one per reader, through a dialect, the
        // dialects' interface and a reference
        for (Class<?> island : com.legend.compiler.spec.PlantedIslandParse.class.getDeclaredClasses()) {
            bites(PARSE_BY_THE_DOORS, island);
        }
        org.junit.jupiter.api.Assertions.assertEquals(8,
                com.legend.compiler.spec.PlantedIslandParse.class.getDeclaredClasses().length);
        // the last round's re-check (2026-11-15): a model-package class past the doors, and a dialect's parse called on
        // an anonymous subclass, whose compiled owner sits in the caller's package
        bites(PARSE_BY_THE_DOORS, com.legend.model.PlantedModelIslandRead.class);
        bites(PARSE_BY_THE_DOORS, com.legend.sql.dialect.PlantedDialectSubclassParse.class);
        java.util.Map<Class<?>, String> doors = java.util.Map.of(
                com.legend.door.PlantedUnaskedDoor.class, "parses without asking the run's wall",
                com.legend.door.PlantedLateDoor.class, "parses before it asks the run's wall",
                com.legend.door.PlantedLambdaDoor.class, "holds a lambda");
        doors.forEach((door, said) -> {
            java.util.List<String> found = parseDoorViolations(new ClassFileImporter().importClasses(door),
                    java.util.Set.of(door.getName()));
            org.junit.jupiter.api.Assertions.assertTrue(found.stream().anyMatch(f -> f.contains(said)),
                    door.getName() + ": " + found);
        });
    }

    /** The parse doors: each method asks the run's wall, then parses ({@link #everyParseIsReachedThroughADoorThatAsks}). */
    static final java.util.Set<String> PARSE_DOORS = java.util.Set.of("com.legend.door.Parse",
            "com.legend.door.ModelFromText", "com.legend.ide.DocumentParse");

    /** The token stream's readers (C5-J audit's SHOULD 2, 2026-11-15), by name, default-deny: each reads the tokens a
     *  lex made -- a count, a token's type, text, offsets or position, a slice of them, the source, the sections --
     *  and lexes nothing. {@code lexRange} lexes again, so it is a parse entry; a new method is one until it is named
     *  here. */
    static final java.util.Set<String> TOKEN_STREAM_READERS = java.util.Set.of("count", "source", "type", "start", "end",
            "text", "lineOf", "columnOf", "startLine", "startColumn", "endLine", "endColumn", "at", "asList", "slice",
            "sectionHeaders", "skippedSections", "sectionContentLine");

    /** The parser's token helpers the IDE's indexer ({@code ide.ModelIndexer}) reads a lexed document with, by owner and
     *  name (C5-J item 1, 2026-11-15): a lookahead and an error at a token, over tokens the door lexed (its caller,
     *  {@code ide.ModelOrchestrator}, lexes through {@code ide.DocumentParse.tokens}) -- reads, never a parse. */
    static final java.util.Set<String> TOKEN_READERS = java.util.Set.of(
            "com.legend.parser.ElementParser#looksLikeTaggedValueBlock", "com.legend.parser.TokenStreamCursor#throwAt");

    /** Whether {@code a} enters the lexer, the parser or the model's records door ({@link #everyParseIsReachedThroughADoorThatAsks}). */
    static boolean isParseEntry(com.tngtech.archunit.core.domain.JavaCodeUnitAccess<?> a) {
        com.tngtech.archunit.core.domain.JavaClass owner = a.getTargetOwner();
        if (owner.getName().equals("com.legend.model.ModelFromProtocol")) {
            return a.getName().equals("of") || a.getName().equals("element");
        }
        String p = owner.getPackageName();
        // the embedded languages' readers (C5-J's last round, A1, 2026-11-15): every method and constructor of a reader
        // class is an entry, default-deny, but a word's test it names (ISLAND_READER_HELPERS); a dialect's parse
        // (InputDialect#parse, Postgres's and IQ's) is one too -- a nested class of a reader is the data its parse made
        if (ISLAND_READERS.contains(owner.getName())) {
            return !ISLAND_READER_HELPERS.contains(owner.getName() + "#" + a.getName());
        }
        // any dialect's parse, whatever the call's owner -- an anonymous or other subclass of a dialect outside the
        // protocol layer included (the last round's re-check, 2026-11-15: `new <a dialect>(){}.parse(sql)` compiles to an
        // owner in the caller's own package, which a check of the protocol's packages alone let through)
        if (a.getName().equals("parse") && p.startsWith("com.legend.")
                && com.legend.protocol.sql.InputDialect.class.isAssignableFrom(owner.reflect())) {
            return true;
        }
        if (!(p.equals("com.legend.lexer") || p.startsWith("com.legend.lexer.") || p.equals("com.legend.parser")
                || p.startsWith("com.legend.parser."))) {
            return false;
        }
        // data the parse made or names: its error, an enum, a record -- read off the class itself, since an import of
        // the product's jars holds no JDK supertype to read a Throwable by -- and the token stream's READERS by name
        // (the C5-J audit's SHOULD 2, 2026-11-15: the whole stream was exempt, its lexRange, which lexes, with it)
        Class<?> k = owner.reflect();
        if (Throwable.class.isAssignableFrom(k) || k.isEnum() || k.isRecord()) {
            return false;
        }
        if (k == com.legend.lexer.TokenStream.class) {
            return !TOKEN_STREAM_READERS.contains(a.getName());
        }
        return !(TOKEN_READERS.contains(owner.getName() + "#" + a.getName())
                && topLevel(a.getOriginOwner()).equals("com.legend.ide.ModelIndexer"));
    }

    /** The embedded languages' readers (C5-J's last round, A1, 2026-11-15), by class: each reads an island's text --
     *  {@code #SQL}'s Postgres, {@code #IQ}'s SAP IQ (its SET prefix too), {@code #TS} (whose per-point SQL is
     *  Postgres's, read by the SQL reader), {@code #Cypher} -- in the protocol layer, which depends on values and the
     *  JSON module alone (invariant 7b) and so cannot ask the run's wall. Each reaches the others it composes. */
    static final java.util.Set<String> ISLAND_READERS = java.util.Set.of(
            "com.legend.protocol.sql.SqlLexer", "com.legend.protocol.sql.SqlParser",
            "com.legend.protocol.sql.iq.IqLexer", "com.legend.protocol.sql.iq.IqParser",
            "com.legend.protocol.sql.iq.IqSetPrefix",
            "com.legend.protocol.ts.TsParser",
            "com.legend.protocol.cypher.CypherLexer", "com.legend.protocol.cypher.CypherParser");

    /** What the island readers hold that reads no text, by owner and name (C5-J's last round, A1, 2026-11-15): a word's
     *  test (is it reserved, its lower case) and a test of a tree the parse made -- the translators' and the printers'
     *  to ask. A new method of a reader is an entry until it is named here. */
    static final java.util.Set<String> ISLAND_READER_HELPERS = java.util.Set.of(
            "com.legend.protocol.sql.SqlParser#reservedWord",
            "com.legend.protocol.sql.iq.IqLexer#reserved", "com.legend.protocol.sql.iq.IqLexer#lower",
            "com.legend.protocol.sql.iq.IqParser#nullValue", "com.legend.protocol.sql.iq.IqParser#cannotRaise");

    /** The island dialects that read with the readers, by class (C5-J's last round, A1, 2026-11-15): Postgres's and
     *  SAP IQ's parse ({@code InputDialect#parse}, the reading the parse door {@code door.Parse.sqlIsland} calls), and
     *  the IQ dialect's own re-reading of a select item's text, which it keeps as written, for the name SQL Anywhere
     *  gives the item by how it was written ({@code IqDialect}'s bare column, {@code IqNames.name}): inside the
     *  translation of a statement the door read, never a text of its own. */
    static final java.util.Set<String> ISLAND_DIALECTS = java.util.Set.of(
            "com.legend.protocol.sql.PostgresDialect", "com.legend.protocol.sql.iq.IqDialect",
            "com.legend.protocol.sql.iq.IqNames");

    /** The rule of {@link #everyParseIsReachedThroughADoorThatAsks}: no class but the lexer's, the parser's, the model's
     *  records door ({@code ModelFromProtocol}; the whole model package until the last round's re-check, 2026-11-15),
     *  the island readers and dialects ({@link #ISLAND_READERS}, {@link #ISLAND_DIALECTS}) and the parse doors reaches a
     *  parse entry. */
    static final com.tngtech.archunit.lang.ArchRule PARSE_BY_THE_DOORS = noClasses()
            .that().resideOutsideOfPackages("com.legend.lexer..", "com.legend.parser..")
            // the model package's records door alone (the last round's re-check, 2026-11-15): the whole package was
            // exempt, harmless until the island readers it may reach (:protocol) became parse entries
            .and(com.tngtech.archunit.base.DescribedPredicate.describe("are not the model's records door",
                    c -> !topLevel(c).equals("com.legend.model.ModelFromProtocol")))
            .and().doNotHaveFullyQualifiedName("com.legend.door.Parse")
            .and().doNotHaveFullyQualifiedName("com.legend.door.ModelFromText")
            .and().doNotHaveFullyQualifiedName("com.legend.ide.DocumentParse")
            .and(com.tngtech.archunit.base.DescribedPredicate.describe("are no island's reader or dialect",
                    c -> !ISLAND_READERS.contains(topLevel(c)) && !ISLAND_DIALECTS.contains(topLevel(c))))
            .should().accessTargetWhere(reachesCodeUnitWhere("a parse entry (the lexer's, the parser's, the model's"
                    + " records door, or an island's reader)", ArchitectureTest::isParseEntry))
            .as("C5-J item 1 (2026-11-15): the lexer, the parser and the model's records door are reached through the"
                    + " parse doors alone, each asking the run's wall first; and since its last round (A1, 2026-11-15)"
                    + " the embedded languages' readers too");

    /** What a parse door does past asking, then parsing ({@link #everyParseIsReachedThroughADoorThatAsks}): a nested
     *  class, a lambda (read through reflection: ArchUnit folds a lambda's body into its enclosing method), a reference,
     *  a method that parses before it asks or without asking. */
    static java.util.List<String> parseDoorViolations(JavaClasses classes, java.util.Set<String> doors) {
        java.util.List<String> found = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            String top = topLevel(c);
            if (!doors.contains(top)) {
                continue;
            }
            if (!c.getName().equals(top)) {
                found.add("a nested class " + c.getName());
                continue;
            }
            for (java.lang.reflect.Method m : c.reflect().getDeclaredMethods()) {
                if (m.isSynthetic() && m.getName().startsWith("lambda$")) {
                    found.add(c.getName() + " holds a lambda, " + m.getName());
                }
            }
            for (com.tngtech.archunit.core.domain.JavaCodeUnit u : c.getCodeUnits()) {
                if (!u.getMethodReferencesFromSelf().isEmpty() || !u.getConstructorReferencesFromSelf().isEmpty()) {
                    found.add(u.getFullName() + " makes a reference");
                }
                int asks = Integer.MAX_VALUE;
                int parses = Integer.MAX_VALUE;
                for (com.tngtech.archunit.core.domain.JavaCall<?> call : u.getCallsFromSelf()) {
                    if (call.getTargetOwner().getName().equals("com.legend.base.RunScope")
                            && call.getName().equals("planning")) {
                        asks = Math.min(asks, call.getLineNumber());
                    } else if (isParseEntry(call)) {
                        parses = Math.min(parses, call.getLineNumber());
                    }
                }
                if (parses != Integer.MAX_VALUE && asks >= parses) {
                    found.add(u.getFullName() + (asks == Integer.MAX_VALUE ? " parses without asking the run's wall"
                            : " parses before it asks the run's wall"));
                }
            }
        }
        return found;
    }

    /**
     * <strong>THE TEST ROAD'S PLAN ROWS CATCH NAMED CONDITIONS ALONE (C5-J item 4, 2026-11-15, G7).</strong> The plan
     * walk's rows and activities ({@code planner.PlanAllocations}) and the frames ({@code planner.FramePlanner}) caught
     * and continued: any IllegalStateException, TypeInferenceException, MappingResolutionException or
     * LegendCompileException registered nothing and the body went on. Measured over core's suites, PCT's channels and
     * both corpora, the 140 swallows were three named conditions -- a shape not planned yet (NotImplementedException),
     * a reduction a dialect cannot encode (DialectCapability) and a reference the lowering cannot resolve even after
     * isolation ({@code Lowerer.IsolationWall}, named for it, the orchestrator's ruling (A)) -- and every other catch
     * fails by name now. Each try/catch in those classes catches {@link #TEST_ROAD_CATCHES} alone;
     * {@link #theNamedCatchRuleBitesAPlantedCatch} shows it bites.
     */
    @Test
    void theTestRoadsPlanRowsCatchNamedConditionsAlone() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), broadCatches(CORE_PROD_CLASSES,
                java.util.Set.of("com.legend.planner.PlanAllocations", "com.legend.planner.FramePlanner")));
    }

    /** {@link #theTestRoadsPlanRowsCatchNamedConditionsAlone} fails on a catch of an IllegalStateException
     *  ({@code planner.PlantedBroadCatch}, a test class planted for this alone). */
    @Test
    void theNamedCatchRuleBitesAPlantedCatch() {
        org.junit.jupiter.api.Assertions.assertFalse(broadCatches(new ClassFileImporter().importClasses(
                com.legend.planner.PlantedBroadCatch.class), java.util.Set.of("com.legend.planner.PlantedBroadCatch"))
                .isEmpty());
    }

    /** The conditions the test road's plan rows may catch and continue past (C5-J item 4, 2026-11-15). */
    static final java.util.Set<String> TEST_ROAD_CATCHES = java.util.Set.of(
            "com.legend.error.NotImplementedException", "com.legend.sql.DialectCapability",
            "com.legend.lowering.Lowerer$IsolationWall");

    /** Each catch in {@code owners} (and their nested classes) of a type outside {@link #TEST_ROAD_CATCHES}. */
    static java.util.List<String> broadCatches(JavaClasses classes, java.util.Set<String> owners) {
        java.util.List<String> found = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            if (!owners.contains(topLevel(c))) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.JavaCodeUnit u : c.getCodeUnits()) {
                for (com.tngtech.archunit.core.domain.TryCatchBlock b : u.getTryCatchBlocks()) {
                    for (com.tngtech.archunit.core.domain.JavaClass t : b.getCaughtThrowables()) {
                        if (!TEST_ROAD_CATCHES.contains(t.getName())) {
                            found.add(u.getFullName() + " catches " + t.getName());
                        }
                    }
                }
            }
        }
        return found;
    }

    /** The rule of {@link #aProductStatementIsPreparedByThePlannersAlone}. */
    static final com.tngtech.archunit.lang.ArchRule PREPARE_IS_THE_PLANNERS = noClasses()
            .that().resideOutsideOfPackages("com.legend.planner", "com.legend.testplan")
            .should().accessTargetWhere(invokesWhere("ProductStatements.prepare",
                    a -> a.getTargetOwner().isEquivalentTo(com.legend.planner.ProductStatements.class)
                            && a.getName().equals("prepare")))
            .as("M5 (2026-11-13): a product statement is prepared by the planner and the test planner alone");

    /**
     * <strong>THE PLANNER'S ENTRY POINTS, DEFAULT-DENY (the final audit of 9af16fbe58's J1, 2026-11-14; until then
     * LOWERING_IS_THE_PLANNERS listed what was forbidden, and a probe in the server's package reached five public routes
     * it did not name).</strong> Outside the planner, the test planner and the lowering's own packages (each with its
     * subpackages), a class -- core's, the root's {@code Compiler} among them (exempt until the C4 final fix round's T3,
     * 2026-11-14), the boundary's, the tab's adapter's, the native entry's -- reaches a member of those packages (a
     * call, a reference, a constructor, a field: an enum's constant too) ONLY if that member, by its full signature, is
     * listed in {@link #PLANNER_ENTRIES} with the class among its callers. Anything else -- a Lowerer constructed, a
     * lowering static, a frame's chain or CTE, an activity's SQL, a seed's planning, a routine table, a new overload of
     * a listed name, a listed entry from a class not its caller -- is refused, so a new route is named the day it is
     * called. Narrowed first, so no allowlist entry was needed for them: ProductStatements'
     * {@code planned}, {@code lower}, {@code lowerer} and {@code storeWrite}; BodyPlanner's {@code lowerAndPrepare},
     * {@code lowererFor}, {@code prepare} and {@code bare}; {@code PlanMaker.copyInto}; EnginePlans' {@code engineSql},
     * {@code engineTestSql} and {@code planModel}; {@code SidePlanner.prepare} and {@code PlanAllocations.node}. The
     * list moves only with a dated note naming the task. {@link #thePlannerEntriesRuleBitesAPlantedCaller} shows it
     * bites, on ten planted callers ({@code server.PlantedLowering}): the audit's five probes, a Lowerer constructed by
     * a call and by a reference, a view's fetch, a side's staging by its reference and the seedable lets' prefix.
     */
    @Test
    void thePlannersAreReachedByTheirListedEntriesAlone() {
        PLANNER_ENTRIES_ONLY.check(CORE_PROD_CLASSES);
    }

    /** {@link #thePlannersAreReachedByTheirListedEntriesAlone} over the hosts' doors as well (//wasm:boundary,
     *  //wasm:tab, //native:entry). */
    @Test
    void theHostsDoorsReachThePlannersByTheirListedEntriesAlone() {
        PLANNER_ENTRIES_ONLY.check(coreAndTheHostsDoors());
    }

    /** THE PLANNER'S ENTRY POINTS from outside it, each by its owner (its binary name past {@code com.legend.}), its
     *  member and, for a method or a constructor, its parameters ({@link #entryKey}), with the classes that reach it
     *  (each a top-level class's binary name: its nested and anonymous classes are its own), measured over core's
     *  classes and the hosts' doors, 2026-11-14 (the final audit of 9af16fbe58's J1). Since the C4 final fix round's T3
     *  (2026-11-14) an entry is its full signature, so a new overload of a listed name is no entry until it is listed,
     *  and its callers are listed with it, so a listed entry reached from another class is refused; the root's Compiler
     *  is checked as every class is, its own entries listed (QueryDoor's (List, SpecCompiler) overload among them, which
     *  the key by name admitted to every caller). {@link #thePlannerEntriesAreTheMeasuredOnesExactly} pins the list to
     *  what is reached, so an entry no class reaches any more goes. Moves only with a dated note naming the task.
     *  2026-11-15 (C5-J item 6): 70 entries -> 61, still exactly what is measured over core and the hosts' doors;
     *  61 -> 62 (2026-11-15, the merge of #106 into #104: phase D's PlanningOptions#withStyle, the test door's plan
     *  style; D's two re-keyed entries, PlanMaker#plan's and ExecuteOptions' signatures, count the same).
     *  And (2026-11-16, E's PR1 merged into D's stage, W1): E-1's PlanningObserver listed (the capture's hook, reached
     *  from the root's Compiler and TypedQuery). Item 3
     *  took out the resolver's 7 (its reads of the lowering's helpers moved below both); item 2 took out 4 (the PCT
     *  runner's reads of ProgramFacts' seedsInlineCsv, shape and verdicts, and the constructor's entry; effects() keeps
     *  its Compiler caller alone) and added 2, ProgramFacts#of (Compiler) and TestPlanner#facts (the test door). */
    static final java.util.Map<String, java.util.Set<String>> PLANNER_ENTRIES = entries(
            // the query door, from the root's TypedQuery: a query's plan (QueryDoor first), its runtime, its parameters
            // its plan style the fifth parameter (phase D's D1.0: the product's or the edge's; merged 2026-11-15)
            "planner.PlanMaker#plan(com.legend.TypedQuery, java.lang.String, java.util.Set, boolean, "
                    + "com.legend.database.PlanStyle)", "com.legend.TypedQuery",
            "planner.PlanMaker#runtimeOf(com.legend.TypedQuery, java.lang.String)", "com.legend.TypedQuery",
            "planner.QueryParameters$Declared#<init>(java.lang.String, com.legend.compiler.element.type.Type, "
                    + "com.legend.compiler.element.type.Multiplicity)", "com.legend.TypedQuery",
            // the test door, from the root's TestExecution: a test body's plan, and its facts (C5-J item 2, 2026-11-15:
            // the facts a runner reads before a body is planned, the record the body's plan carries)
            "testplan.TestPlanner#plan(com.legend.TypedQuery, java.lang.String, com.legend.testplan.PlanningOptions)",
            "com.legend.TestExecution",
            "testplan.TestPlanner#facts(com.legend.TypedQuery)", "com.legend.TestExecution",
            // W9's judge half, S2c (2026-11-16; the orchestrator's ruling (b), one facade, one row): the engine-text arm
            // is the edge's (edge.SqlTextVerdicts), and every read it makes of the test planner, the planner or the
            // lowering is the facade's (testplan.EngineTextPlanning), each of its members admitted (until 2026-11-17) by one row --
            // S2b's EngineTestText#arm allowance gone with the arm's move (docs/records/e-java-w9-judge-half-2026-11-16.md)
            // C4 (2026-11-17, the orchestrator's ruling (b)): the hook's routing gates moved to the edge's
            // implementation, EdgeEngineTestText, which reads the test planner through the same facade.
            // Its members LISTED, no "#*" (2026-11-17, the GUARD stream's C.4; the edge audit's C.4 and the
            // orchestrator's step-A ruling, "one named facade, members listed, no #*"): a member the edge newly reaches
            // is a row here, by its full signature and callers; OpenClassMembersTest pins the facade's whole member set
            // (active, defer, planSide, scalarRow, both textEquals, verdictBatch and why: the edge's engine-text rows
            // under the database judge, deleted with its appeal path -- A4 of the compatibility program, stage A
            // ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move
            // guards down"))
            "testplan.EngineTextPlanning#appeal(com.legend.testplan.BodyDriver$ExecEnv, "
                    + "java.util.function.IntFunction)",
            "com.legend.edge.SqlTextVerdicts",
            // 11 forwarders gone with train 16 b836ff636f (2026-11-18, re-measured by the GUARD stream): F's J40 census
            // (e92c465d: SqlTextInputs to the edge, boundContext to edge.RuntimeContexts -- boundContext, sqlTextInputs,
            // query, mapping, dialect, runtime) and E-Java's J40 (185d54a494: the referee's ReplayGates computed by the
            // edge -- replayFacts, noReplayGates, extentSubset, ordered, sortKeys)
            "testplan.EngineTextPlanning#appealOn(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            // the replay referee's database (2026-11-30, step 9's S7: database.Databases.REPLAY_REFEREE until then, a
            // product constant outside the planners; the test runner's since, where the referee's copy of a seed is made):
            // the SQL-text arm reads it to name the database its ledger is spelt in -- a NEW reach of the harness's edge
            // class into the test planner (it read the core's database.Databases before), through a constant the test
            // planner owns (the audit of 2026-11-30's nit c)
            "testplan.RefereeCopy#DATABASE", "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#ask(com.legend.compiler.spec.typed.TypedSpec, boolean, boolean, "
                    + "com.legend.testplan.AssertVerdicts$SpliceHook)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#ask(com.legend.compiler.spec.typed.TypedSpec, boolean, boolean, "
                    + "com.legend.testplan.AssertVerdicts$SpliceHook, com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#bare(com.legend.testplan.TextAsk)",
            "com.legend.edge.EdgeEngineTestText com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#calleeFqn(com.legend.compiler.spec.typed.TypedSpec)",
            "com.legend.edge.EdgeEngineTestText com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#check(java.util.List, com.legend.testexecutionplan.HostJudgment)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#collector(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#ctx(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#enumsOf(com.legend.compiler.element.ModelContext, java.lang.String, "
                    + "java.lang.String, com.legend.testexecutionplan.SideShape)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#env(com.legend.testplan.TextAsk)", "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#evalSide(com.legend.compiler.spec.typed.TypedSpec, java.util.List, "
                    + "com.legend.compiler.spec.SpecCompiler, com.legend.testplan.BodyDriver$ExecEnv, boolean, "
                    + "boolean, com.legend.testplan.AssertVerdicts$SpliceHook)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#frame(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#hook(com.legend.testplan.TextAsk)", "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#inZone(java.lang.String, java.lang.String)", "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#isoTimestamp(com.legend.values.PureDateLiteral)",
            "com.legend.edge.SqlTextVerdicts",
            // the appeal asked of the style, never the judging rules (E-Java's c732a61c4, train 18, 2026-11-18: the
            // orchestrator's ruling -- EngineTextPlanning#judgingRules replaced by the facade's style forwarder, its one
            // edge caller SqlTextVerdicts.appeals; the rules deleted whole, 070c4ea3e)
            "testplan.EngineTextPlanning#style(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#judgment(com.legend.testplan.HostSides$Check)",
            "com.legend.edge.EdgeEngineTestText",
            "testplan.EngineTextPlanning#letPrefix(com.legend.testplan.TextAsk)",
            "com.legend.edge.EdgeEngineTestText com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#marking(com.legend.testplan.BodyDriver$ExecEnv, java.lang.String, "
                    + "boolean)",
            "com.legend.edge.SqlTextVerdicts",
            // (EngineTextPlanning#notAConstantError: deleted 2026-11-18 by E-Java's train-17 item 5, 645c3e4464 -- the
            // refusal of a text side that is no constant is the edge collector's, edge.NotAConstant)
            "testplan.EngineTextPlanning#planned(com.legend.testplan.HostSides$Check)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#plannedSide(com.legend.compiler.spec.typed.TypedSpec, java.util.List, "
                    + "com.legend.compiler.spec.SpecCompiler, com.legend.testplan.BodyDriver$ExecEnv, boolean, "
                    + "boolean, com.legend.testplan.AssertVerdicts$SpliceHook)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#restoreMarking(com.legend.testplan.BodyDriver$ExecEnv, java.lang.String)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#shapeOf(com.legend.testplan.JudgePlans$PlannedSide, "
                    + "com.legend.database.PlanStyle)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#side(com.legend.testplan.JudgePlans$PlannedSide)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#specs(com.legend.testplan.TextAsk)",
            "com.legend.edge.EdgeEngineTestText com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#splice(com.legend.testplan.AssertVerdicts$SpliceHook, "
                    + "com.legend.compiler.spec.typed.TypedSpec, java.util.Set)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#tableReplace(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#target(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#unpagedRead(com.legend.compiler.spec.typed.TypedSpec)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#values(com.legend.testplan.JudgePlans$PlannedSide)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#withCollector(com.legend.testplan.BodyDriver$ExecEnv, "
                    + "com.legend.testplan.TextCollector)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#withFrame(com.legend.testplan.BodyDriver$ExecEnv, "
                    + "com.legend.compiler.spec.typed.ExecutionContext)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#withOwnLets(com.legend.testplan.BodyDriver$ExecEnv)",
            "com.legend.edge.SqlTextVerdicts",
            "testplan.EngineTextPlanning#withTableReplace(com.legend.testplan.BodyDriver$ExecEnv, java.util.Map)",
            "com.legend.edge.SqlTextVerdicts",
            // (J41, 2026-11-18: the database judge's gate, DatabaseGate#PLANS, #UNPLANNED and #appealed(boolean), the
            // engine-text hook's answer -- deleted with EngineTestText.gate, A4 of the compatibility program, stage A
            // ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move
            // guards down"))
            // (the closed facet list, testplan.PlanStyleFacets#KINDS, read by the edge's style before it answers a kind
            // (the P2 checkpoint audit's S2, 2026-11-16): no planner entry since step 9's S3, 2026-11-30 -- the list
            // moved to the edge's own package, edge.PlanStyleFacets, so the edge's read of it reaches no planner; a
            // shrink)
            // (B17 of the separation census, lowering.RelationTexts#kindType and #pureToString: gone 2026-11-25 with the
            // facet, stage B's B2b S5c -- a relation's toString and toCSV are lite's own texts, ProductRelationText, and
            // a TDS's csv was refused by name (lite's CSV since the ruling of 2026-11-25, S405); the edge's list text, PureListTexts, reads the same pureToString through
            // the representation's facade below)
            // C5 step A (2026-11-17, the orchestrator's ruling: one facade, each member listed, no #*): legend-pure's
            // representation (toRepresentation, an assert's message) is the edge's (edge.EdgePureOnlyTexts), and the
            // product parts it is built from -- a concatenation, a Pure toString, a date
            // literal's text -- are the facade's (lowering.ReprParts); a date-time's text and the style's date-time
            // facet are the lowering's own readers
            "lowering.ReprParts#cat([Lcom.legend.sql.SqlExpr;)", "com.legend.edge.EdgePureOnlyTexts",
            // + edge.PureListTexts (2026-11-25, stage B's B2b S5c: its mixed list's elements printed by this same
            // pureToString, which it read through lowering.RelationTexts until that facade was deleted)
            "lowering.ReprParts#pureToString(com.legend.lowering.Styled, com.legend.compiler.element.type.Type, "
                    + "com.legend.sql.SqlExpr)", "com.legend.edge.EdgePureOnlyTexts com.legend.edge.PureListTexts",
            // (lowering.ReprParts#heldAsInteger left 2026-11-24, B2a's end design audit: since B2a the product prints
            // every Float by one rule, so the integer-held question is the edge's alone, EdgePureOnlyTexts; a shrink)
            // the styled string entry's parts, asked by the edge's ResultEnvelopes facet (L-B.TypedJsonResult, the
            // orchestrator's ruling (A) of 2026-11-18, E-Java's ef7ee2b69d: the product hands its own parts -- a
            // relation's names, types' simple names and cells, the product's toJSON vocabulary, or a class root's objects
            // -- and the facet writes legend-engine's envelope over them; until then the facet took them as arguments)
            "lowering.EnvelopeParts#relation()", "com.legend.edge.EngineResultEnvelopes",
            "lowering.EnvelopeParts#objects()", "com.legend.edge.EngineResultEnvelopes",
            "lowering.RelationParts#names()", "com.legend.edge.EngineResultEnvelopes",
            "lowering.RelationParts#typeNames()", "com.legend.edge.EngineResultEnvelopes",
            "lowering.RelationParts#cells()", "com.legend.edge.EngineResultEnvelopes",
            "lowering.ReprParts#dateLiteralText(com.legend.compiler.spec.typed.TypedSpec)",
            "com.legend.edge.EdgePureOnlyTexts",
            "lowering.DateTimeTexts#dateTimeText(com.legend.sql.SqlExpr, java.lang.String)",
            "com.legend.edge.EdgePureOnlyTexts",
            // EdgeLoweringForms builds the edge's Styled from the plan style's own date-time texts (2026-11-18, J40, the
            // orchestrator's ruling (7), E-SQL's c0093e9749: one forms source; LoweringShape's entries went with it)
            // EdgeLoweringForms left the callers 2026-11-19 (A2 of the compatibility program, stage A ratified by the
            // user 2026-11-19: legend-engine's statement shape, EngineShape, deleted with its SQL text, CP-4) (a guard
            // moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards down"))
            "lowering.Styled#dateTimes()", "com.legend.edge.EdgePureOnlyTexts",
            // (census J29's legend-pure words of the database judge's failures, the edge's UpstreamVerdictWords, and the
            // product parts it read -- VerdictSql#represented, gone at item 3's S0, and VerdictSql#quoted: gone from this
            // census 2026-11-21, item 3's S3, a shrink, with UpstreamVerdictWords)
            // (VerdictWords$Reads#CANONS until 2026-11-18, then VerdictReads#CANONS -- the enum left the two-form kind
            // for its own type, the GUARD stream's re-cut on train 15 1931d419b1 -- deleted with legend-pure's canon
            // reading in A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the
            // user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the database judge reads no
            // compatibility audience's canons, the host judge being the only judge in compatibility)
            // the test door's options, from the root's ExecuteOptions: planning's half, a record of closed words (its
            // PlanStyle parameter 2026-11-15, phase D's D1.0, merged with main's #101 in ca5c4338f9; dated 2026-11-17 by
            // the GUARD stream's C.13-CI, which found the row changed with no note)
            "testplan.PlanningOptions#<init>(com.legend.testexecutionplan.Edge, com.legend.executionplan.DataStores, "
                    + "java.util.Set, com.legend.testplan.PlanningOptions$JudgeMode, "
                    + "java.util.Set, com.legend.database.PlanStyle)",
            "com.legend.ExecuteOptions",
            // phase D's D1.0 (merged 2026-11-15): the test door's plan style, the product's or the edge's
            "testplan.PlanningOptions#withStyle(com.legend.database.PlanStyle)", "com.legend.ExecuteOptions",
            "testplan.PlanningOptions#edge()", "com.legend.ExecuteOptions",
            "testplan.PlanningOptions#judgeMode()", "com.legend.ExecuteOptions",
            // (testplan.PlanningOptions#judgingRules() gone 2026-11-18, train 17: the judging rules deleted)
            // testplan.PlanningOptions#rules(boolean) from ExecuteOptions gone (2026-11-17, census C1: the edge hook names
            // its run's rules, Edge.rules())
            // (testplan.PlanningOptions#withEngineCompat(boolean) gone 2026-11-17, census C1: the rules are the edge
            // hook's, Edge.rules())
            "testplan.PlanningOptions#withFeatures(java.util.Set)", "com.legend.ExecuteOptions",
            "testplan.PlanningOptions#withJudgeMode(com.legend.testplan.PlanningOptions$JudgeMode)",
            "com.legend.ExecuteOptions",
            "testplan.PlanningOptions#withOptions(java.util.Set)", "com.legend.ExecuteOptions",
            "testplan.PlanningOptions$JudgeMode#HOST", "com.legend.ExecuteOptions",
            // the test-data routes (edge.TestDataRoutes since phase D's D1.0b, merged 2026-11-15 in ca5c4338f9: the
            // callers moved from server.TestDataRoutes; dated 2026-11-17 by C.13-CI): the raw-SQL refusal of a typed
            // query, and the seed's one entry, which refuses
            // (2026-11-26, the edition program's step 2: the seed's entry takes the door's plan style as its third
            // parameter and is reached from edge.PureV1Routes, the module that selects pure/v1's style -- the seed is
            // planned as the door plans every query, its edition's table included, where until then the door rewrote
            // the typed seed and lowered it in the product's style. One entry and one caller before and after: the
            // two-parameter overload is reached from inside the planners alone now, the test planner's generator)
            "planner.ProductStatements#lowerTestDataSeed(com.legend.TypedQuery, java.lang.String, "
                    + "com.legend.database.PlanStyle)",
            "com.legend.edge.PureV1Routes",
            "planner.QueryDoor#refuseRawSql(com.legend.TypedQuery)", "com.legend.edge.TestDataRoutes",
            // the planning observer (E-1's capture hook), from the root's Compiler and TypedQuery: told, never asked
            // (listed 2026-11-15 with the merge of main's #101, c2d5fa3650; dated 2026-11-17 by C.13-CI)
            "planner.PlanningObserver#installed()", "com.legend.Compiler com.legend.TypedQuery",
            "planner.PlanningObserver#modelCompiled(com.legend.compiler.element.ModelContext, java.lang.String)",
            "com.legend.Compiler",
            "planner.PlanningObserver#planned(com.legend.TypedQuery, java.lang.String)", "com.legend.TypedQuery",
            "planner.PlanningObserver#queryTyped(com.legend.TypedQuery, java.lang.String)", "com.legend.Compiler",
            // the root's Compiler, the lowering of a resolved query (lowerResolved): QueryDoor's refusal of a typed
            // body's executeInDb read (its (List, SpecCompiler) overload, the G1 follow-up audit's, 2026-11-14), the
            // cross-store guard, the Lowerer and its object sites, the platform's registrations, and a program's facts
            // (stated by ProgramFacts.of since C5-J item 2, 2026-11-15; the PCT runner reads the test plan's instead);
            // the edge's EnginePlans lowers legend-engine's plan text through the same two (W9's planner half,
            // d4bab2df66, 2026-11-16; its note written 2026-11-18, when the shrink-only check read notes by blame)
            "lowering.Lowerer#<init>(java.util.function.Function, java.util.function.Predicate, "
                    + "com.legend.platform.ImplementationTable)", "com.legend.Compiler com.legend.edge.EnginePlans",
            "lowering.Lowerer#lower(java.util.List)", "com.legend.Compiler com.legend.edge.EnginePlans",
            // the planner's fact that a statement's EXISTS may take the style's join form (the edge audit's J19, 2026-11-17:
            // withExistsAsJoinDistinct renamed, the choice the plan style's forms')
            // EnginePlans asks the Lowerer's own in place of LoweringShape#withExistsJoinable, gone (2026-11-18, J40, the
            // orchestrator's ruling (7), E-SQL's c0093e9749)
            "lowering.Lowerer#withExistsJoinable()", "com.legend.Compiler com.legend.edge.EnginePlans",
            // (lowering.Styled#<init>, legend-engine's statement shape as the edge's Styled since 2026-11-18, J40, left
            // 2026-11-19: A2 of the compatibility program, stage A ratified by the user 2026-11-19: legend-engine's
            // statement shape, EngineShape, deleted with its SQL text, CP-4) (a guard moving down only: approved by the
            // user 2026-11-19 ~20:45 ("Approved to move guards down"))
            // the product's building blocks the edge's forms compose with (2026-11-18, the lens audit's item 1 and the
            // orchestrator's ruling on L6: a two-form kind holds types only, the product hands its statement and sites,
            // never upstream's composition; legend-engine's one-object-bare fold is the edge's own code): the
            // statement's EXISTS sites
            "lowering.ExistsSites#alias()", "com.legend.edge.EdgeLoweringForms",
            // the rules an edition's table may name (2026-11-26, the edition program's step 5): legend-engine's
            // door's table reads each constant it maps a call to -- data, a name of a rule the lowering holds
            // (lowering.NamedRules); anEditionsTableAloneNamesARule keeps every other namer out
            "lowering.NamedRule#CAST_TO_BARE_DECIMAL", "com.legend.edge.EngineTable",
            "lowering.NamedRule#DATE_DIFF_AS_GIVEN", "com.legend.edge.EngineTable",
            // 2026-11-26, the edition program's step 8: a Float's text, and a DateTime's (a literal's too: the user,
            // that day, "match engine for engine"), inside a store query at legend-engine's door, the database's own
            // cast (the user's ruling of that day, "agreed on float/date text for engine")
            "lowering.NamedRule#DATE_TIME_TEXT_BY_CAST", "com.legend.edge.EngineTable",
            // 2026-11-28, the edition program's step 8 (the user's ruling of 2026-11-26, "tdsnull what are downsides if
            // treat as table row? Seems like no brainer ?"): an empty TDS cell's text, legend-engine's word for it,
            // named in ONE class of the edge that both doors' tables read (edge.EmptyCellTexts, as UpstreamTies is
            // read); the edge's SQL pass that wrote it after the lowering is deleted
            "lowering.NamedRule#EMPTY_CELL_TEXT_AS_TDS_NULL", "com.legend.edge.EmptyCellTexts",
            "lowering.NamedRule#FLOAT_TEXT_BY_CAST", "com.legend.edge.EngineTable",
            "lowering.NamedRule#FLOAT_TEXT_BY_CAST_OF_A_DOUBLE", "com.legend.edge.EngineTable",
            "lowering.NamedRule#ROUND_AS_GIVEN", "com.legend.edge.EngineTable",
            "lowering.NamedRule#SPLIT_PART_AS_GIVEN", "com.legend.edge.EngineTable",
            "lowering.NamedRule#SQL_POSITION", "com.legend.edge.EngineTable",
            "lowering.NamedRule#SUBSTRING_AS_GIVEN", "com.legend.edge.EngineTable",
            "lowering.NamedRule#SUBSTR_AS_GIVEN", "com.legend.edge.EngineTable",
            "lowering.NamedRule#TEXT_CAST_TO_FLOAT", "com.legend.edge.EngineTable",
            "lowering.NamedRule#TEXT_CAST_TO_INTEGER", "com.legend.edge.EngineTable",
            "lowering.NamedRule#TEXT_HAS_NO_CASED_LETTER", "com.legend.edge.EngineTable",
            "lowering.NamedRule#TEXT_IS_PLAIN_DECIMAL", "com.legend.edge.EngineTable",
            "lowering.NamedRule#TRUST_ONE", "com.legend.edge.EngineTable",
            // 2026-11-26 (the edition program's step 6, slice 6.2, the user's rulings of 2026-11-26 ~23:10: lite's rule
            // in lite's mode, upstream's in the other two): the two rules that place equal numbers of different types
            // as legend-pure and legend-engine do, named in ONE class of the edge that both compatibility doors' tables
            // read (edge.UpstreamTies; EngineTable and the new PureTable ask it and name no rule of these themselves)
            "lowering.NamedRule#EXTREME_KEEPS_THE_FOLDS_TIE", "com.legend.edge.UpstreamTies",
            // 2026-11-27 (the edition program's step 6; the user's word that day, "great to match engine but only if not
            // too complex and costly"): max and min of an Integer and a Float inside a store query answer the
            // database's type for the two, as legend-engine's own CASE there does -- legend-engine's door alone, and
            // only where it tells inside a store query from outside, so its table names the rule itself
            "lowering.NamedRule#EXTREME_OF_TWO_IN_THE_DATABASES_TYPE", "com.legend.edge.EngineTable",
            // (lowering.NamedRule#THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION from UpstreamTies, the rule under which
            // an Integer, a Float and a Decimal stay three types at both doors, 2026-11-27: gone 2026-11-28 with
            // step 6B's slice 7 -- a compatibility door's comparison is a function of its own, builtin.Comparisons,
            // with its own rule in the lowering, and the doors' tables name no rule for a comparison)
            "lowering.NamedRule#SORT_TIES_AS_WRITTEN", "com.legend.edge.UpstreamTies",
            // ExistsSites#zones() -> #keysWhere() (2026-11-18, F's L10 61e5205d1: the WHERE merges' key-subselect writer in
            // place of the resolver zones, legend-engine's zone order the edge's EngineWhereZones; the same entry, renamed)
            "lowering.ExistsSites#keysWhere()", "com.legend.edge.EdgeLoweringForms",
            // (lowering.SubselectPrune#prune(SqlQuery, boolean) from EdgeLoweringForms: gone 2026-11-25 with the edition
            // program's dead two-form choices -- computedPruning was identical in both forms and is deleted, the
            // product's pruning written in the Lowerer; a shrink)
            // (SubselectPrune#prune(SqlQuery, boolean, String), the engine shape's union-frame pruning since L10,
            // 2026-11-18, and Styled#forms(), #lists() and #pureOnly(), the shape's reads of the plan style's Styled,
            // left 2026-11-19: A2 of the compatibility program, stage A ratified by the user 2026-11-19:
            // legend-engine's statement shape, EngineShape, deleted with its SQL text, CP-4) (a guard moving down only:
            // approved by the user 2026-11-19 ~20:45 ("Approved to move guards down"))
            // Phase 5b (register S20, 2026-11-17, the orchestrator's GO on design (d)): a Float literal is the target's
            // kind, passed to the lowering as data -- the product's for lowerResolved's runtime, the plan environment's
            // for the edge's engine SQL (row 21, legend-engine's DECIMAL, until the user deleted it 2026-11-25: the
            // edge's dialects now say the product's kind); the user, 2026-11-17, approved 5b's landing ('Okay')
            "lowering.Lowerer#withFloatLiteralKind(java.util.function.Supplier)",
            "com.legend.Compiler com.legend.edge.EnginePlans",
            "planner.PlanEnv#floatLiteralKind()", "com.legend.edge.EnginePlans",
            // the audit's K6 (2026-11-17, the orchestrator's ruling (a)): a Lowerer's style is chosen, never an implicit
            // product default -- the product's lowerResolved chooses the product's, the edge's engine SQL its plan
            // environment's (it ran with the implicit product default until then)
            "lowering.Lowerer#withStyled(com.legend.lowering.Styled)", "com.legend.Compiler com.legend.edge.EnginePlans",
            "lowering.Styled#PRODUCT", "com.legend.Compiler",
            "planner.PlanEnv#styled()", "com.legend.edge.EnginePlans",
            "lowering.Lowerer#withInstanceKeys(java.util.function.Function)", "com.legend.Compiler",
            "lowering.Lowerer#withObjectIdentity(java.util.function.Function)", "com.legend.Compiler",
            "lowering.ObjectSites#<init>()", "com.legend.Compiler",
            "lowering.ObjectSites#idOf(java.lang.Object)", "com.legend.Compiler",
            "lowering.PlatformRegistrations#current()", "com.legend.Compiler com.legend.probe.Shadow",
            "planner.CrossStoreGuard#check(java.util.List, com.legend.compiler.element.ModelContext, "
                    + "java.lang.String)", "com.legend.Compiler",
            // (planner.ProgramFacts#of and #effects(), from com.legend.Compiler: gone 2026-11-30, step 9's S9 -- the record
            // is the test planner's, and Compiler.hasStatementEffects asks the compiler's effect scan itself)
            "planner.QueryDoor#refuseRawSql(java.util.List, com.legend.compiler.spec.SpecCompiler)",
            "com.legend.Compiler",
            // (the PCT runner's reads of ProgramFacts -- effects, seedsInlineCsv, shape, verdicts -- went 2026-11-15, C5-J
            // item 2: it reads a test body's facts as data, testexecutionplan.BodyFacts, from the test door and from the
            // body's test plan)
            // the boundary's doors (//wasm:boundary's planner.Boundary, its anonymous classes included): each request
            // door's planner
            // + planner.ZoneMain (2026-11-17, found by the GUARD stream's C.5 when //wasm:zone_main joined the hosts' doors
            // the rules read: the zone probe's main asks the same zone rule as Boundary.zoneProbe)
            "lowering.LiteralSpelling#inZone(java.lang.String, java.lang.String)", "planner.Boundary planner.ZoneMain",
            "planner.Authored#plan(com.legend.sql.dialect.SqlDialect, com.legend.executionplan.DatabaseType, "
                    + "java.lang.String)", "planner.Boundary",
            "planner.ConnectionPlans#type(com.legend.model.ConnectionDefinition$DatabaseType)", "planner.Boundary",
            "planner.LoadPlanner#frameLoad(com.legend.sql.dialect.SqlDialect, com.legend.executionplan.DatabaseType, "
                    + "com.legend.planner.LoadPlanner$FrameLoad)", "planner.Boundary",
            "planner.LoadPlanner#hostFile(com.legend.sql.dialect.SqlDialect, com.legend.executionplan.DatabaseType, "
                    + "com.legend.executionplan.DataRef, com.legend.planner.LoadPlanner$HostFileInto)",
            "planner.Boundary",
            "planner.LoadPlanner#projectData(com.legend.compiler.element.ModelContext, "
                    + "com.legend.sql.dialect.SqlDialect, com.legend.executionplan.DatabaseType)", "planner.Boundary",
            "planner.LoadPlanner#remoteMount(com.legend.sql.dialect.SqlDialect, "
                    + "com.legend.executionplan.DatabaseType, com.legend.planner.LoadPlanner$RemoteMount)",
            "planner.Boundary",
            "planner.LoadPlanner#snapStream(com.legend.sql.dialect.SqlDialect, "
                    + "com.legend.executionplan.DatabaseType, com.legend.planner.LoadPlanner$SnapStream)",
            "planner.Boundary",
            "planner.LoadPlanner$BearerLocation#<init>(java.lang.String, java.lang.String)", "planner.Boundary",
            "planner.LoadPlanner$DeclaredTable#<init>(com.legend.compiler.element.ModelContext, java.lang.String, "
                    + "java.lang.String, java.lang.String)", "planner.Boundary",
            "planner.LoadPlanner$FrameLoad#<init>(java.lang.String, java.lang.String, boolean, java.lang.String, "
                    + "java.lang.String)", "planner.Boundary",
            "planner.LoadPlanner$NewTable#<init>(java.lang.String)", "planner.Boundary",
            "planner.LoadPlanner$PlainLocation#<init>(java.lang.String)", "planner.Boundary",
            "planner.LoadPlanner$RemoteCredentials#<init>(java.lang.String, java.util.List)", "planner.Boundary",
            "planner.LoadPlanner$RemoteMount#<init>(java.lang.String, com.legend.planner.LoadPlanner$RemoteLocation, "
                    + "com.legend.sql.dialect.HostOperation$RemoteFormat, "
                    + "com.legend.planner.LoadPlanner$RemoteCredentials)", "planner.Boundary",
            "planner.LoadPlanner$SnapStream#<init>(java.lang.String, java.lang.String, java.lang.String, "
                    + "java.lang.String)", "planner.Boundary",
            "planner.OutputPlan#make(com.legend.compiler.element.ModelContext, java.lang.String, java.lang.String, "
                    + "com.legend.planner.OutputPlan$Mode, java.lang.String, com.legend.sql.dialect.SqlDialect)",
            "planner.Boundary",
            "planner.OutputPlan#write(com.legend.compiler.element.ModelContext, java.lang.String, java.lang.String, "
                    + "com.legend.planner.OutputPlan$Mode)", "planner.Boundary",
            "planner.OutputPlan$Mode#APPEND", "planner.Boundary",
            "planner.OutputPlan$Mode#CREATE", "planner.Boundary",
            "planner.OutputPlan$Mode#DELETE_APPEND", "planner.Boundary",
            "planner.OutputPlan$Mode#MERGE", "planner.Boundary",
            "planner.OutputPlan$Mode#OVERWRITE", "planner.Boundary",
            "planner.OutputPlan$Mode#makes()", "planner.Boundary",
            "planner.OutputPlan$Mode#named(java.lang.String)", "planner.Boundary",
            "planner.OutputPlan$Mode#ordinal()", "planner.Boundary",
            "planner.OutputPlan$Mode#spelled()", "planner.Boundary",
            "planner.OutputPlan$Mode#values()", "planner.Boundary",
            "planner.SnapCopy#plan(com.legend.TypedQuery, java.lang.String, com.legend.sql.dialect.SqlDialect, "
                    + "com.legend.executionplan.DatabaseType, java.lang.String, java.lang.String)", "planner.Boundary",
            "planner.Synthesize#plan(com.legend.sql.dialect.SqlDialect, com.legend.executionplan.DatabaseType, "
                    + "com.legend.planner.LoadPlanner$DeclaredTable, long, java.util.Map)", "planner.Boundary",
            "planner.Synthesize$Knob$Range#<init>(java.lang.String, java.lang.String, java.lang.Integer)",
            "planner.Boundary",
            "planner.Synthesize$Knob$Values#<init>(java.util.List)", "planner.Boundary",
            // W9's planner half (2026-11-16, docs/records/d-plan-2026-11-16.md): upstream's plan text moved to the edge
            // (edge.EnginePlans, PlanEnvelope, EngineAllocations: the planner's own until then), reached as the style's
            // facet planner.UpstreamPlans; it lowers and renders a query in legend-engine's text through the product's
            // lowering and the plan's environment, so each of those reaches is listed here, by signature and caller
            "lowering.Lowerer#bindPlanParam(com.legend.sql.SqlExpr$PlanParam)", "com.legend.edge.EnginePlans",
            // (Lowerer#withShape, LoweringShape#<init> and #withExistsJoinable: GONE 2026-11-18, J40, the orchestrator's
            // ruling (7) -- one forms source, the plan style's; legend-engine's shape the edge's Styled,
            // EdgeLoweringForms.engineSql, read through the Styled entries below, and the planner's fact the
            // Lowerer's own withExistsJoinable)
            "lowering.Lowerer#withFeatures(java.util.Set)", "com.legend.edge.EnginePlans",
            "lowering.Lowerer#withOptions(java.util.Set)", "com.legend.edge.EnginePlans",
            // its caller edge.EnginePlans -> edge.EngineParams (2026-11-18, the audit's J31: legend-engine's template
            // parameters are the edge's own table, which kinds each slot; one entry, moved); kindOf -> valueTypeOf
            // (2026-11-18, train 18, L-B.PlanParam: E-Java's df50405375 renames it with the component; the same entry)
            "lowering.PlanParams#valueTypeOf(com.legend.compiler.element.type.Type)", "com.legend.edge.EngineParams",
            "lowering.SqlPostProcessors#apply(com.legend.sql.SqlQuery, java.util.Map)", "com.legend.edge.EnginePlans",
            "lowering.SqlPostProcessors#apply(com.legend.sql.SqlQuery, java.util.function.UnaryOperator)",
            "com.legend.edge.EnginePlans",
            "lowering.SqlPostProcessors#applyRecorded(com.legend.sql.SqlQuery, java.util.Map, boolean, boolean)",
            "com.legend.edge.EnginePlans",
            "lowering.SqlPostProcessors#nonExecutable(com.legend.sql.SqlQuery)", "com.legend.edge.EnginePlans",
            // (planner.BodyPlanner#boundContext left 2026-11-18, J40's only-edge-callers census: edge.RuntimeContexts)
            "planner.BodyPlanner#featuresOf(com.legend.planner.PlanEnv, java.util.List)", "com.legend.edge.EnginePlans",
            // (planner.BodyPlanner#pushDownEnums left 2026-11-18, J40: the edge's, EnginePlans.pushDownEnums, over featuresOf)
            // (2026-11-26, the edition program's step 2: the statement resolver's one factory takes a third parameter,
            // the model's and the mappings' code it stamps as outside any store query; the edge's plan text passes
            // none. The same entry and caller, re-keyed by its signature)
            "planner.BodyPlanner#resolver(com.legend.compiler.spec.SpecCompiler, com.legend.planner.PlanEnv, "
                    + "com.legend.resolver.StampedCode)",
            "com.legend.edge.EnginePlans",
            "planner.PlanEnv#ctx()",
            "com.legend.edge.EngineAllocations com.legend.edge.EnginePlans com.legend.edge.PlanEnvelope",
            "planner.PlanEnv#features()", "com.legend.edge.EnginePlans",
            "planner.PlanEnv#generatorPlanText()", "com.legend.edge.EnginePlans",
            "planner.PlanEnv#options()", "com.legend.edge.EnginePlans",
            "planner.PlanEnv#postProcessors()", "com.legend.edge.EnginePlans",
            "planner.PlanEnv#queryLets()", "com.legend.edge.EnginePlans",
            "planner.PlanEnv#runtimeFqn()", "com.legend.edge.EnginePlans",
            // planner.PlanEnv#style() GONE 2026-11-17 (Phase 6's A, the orchestrator's approved method list): the edge
            // reaches its own engine-text printers (edge.PureText), no longer the plan style's engine methods
            "planner.PlanEnv#tableReplace()", "com.legend.edge.EnginePlans",
            "planner.PlanEnv#withFeatures(java.util.Set)", "com.legend.edge.EnginePlans",
            "planner.QueryParameters#of(com.legend.compiler.spec.typed.TypedLambda)", "com.legend.edge.EnginePlans",
            "planner.QueryParameters$Declared#multiplicity()", "com.legend.edge.EnginePlans",
            "planner.QueryParameters$Declared#name()", "com.legend.edge.EnginePlans",
            "planner.QueryParameters$Declared#optional()", "com.legend.edge.EnginePlans",
            // Declared#planParam(String) and #signature() GONE 2026-11-18 (the audit's J31): legend-engine's template
            // parameter is the edge's (edge.EngineParams), which reads the declared multiplicity and optionality
            "planner.QueryParameters$Declared#type()", "com.legend.edge.EnginePlans"
            // (planner.SqlTextInputs's six rows left 2026-11-18, J40's only-edge-callers census: the record moved to
            // the edge, edge.SqlTextInputs)
            // 2026-11-15 (C5-J item 3): the resolver's seven reads of the lowering's helpers left this list -- the
            // reducer table moved to compiler.element.Reducers and the object reference's protocol to model.AsorRef, below
            // both; the resolver reaches the lowering no more (tools/deps/core-layers.txt)
    );

    /** {@link #PLANNER_ENTRIES} from its pairs: an entry, then its callers separated by a space; an entry twice is
     *  refused. */
    private static java.util.Map<String, java.util.Set<String>> entries(String... pairs) {
        java.util.Map<String, java.util.Set<String>> out = new java.util.TreeMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            if (out.put(pairs[i], java.util.Set.of(pairs[i + 1].split(" "))) != null) {
                throw new IllegalStateException("an entry listed twice: " + pairs[i]);
            }
        }
        return java.util.Collections.unmodifiableMap(out);
    }

    /** The class that makes an access, as {@link #PLANNER_ENTRIES} names a caller: its top-level class's binary name. */
    static String callerOf(com.tngtech.archunit.core.domain.JavaAccess<?> a) {
        String name = a.getOriginOwner().getName();
        int nested = name.indexOf('$');
        return nested < 0 ? name : name.substring(0, nested);
    }

    /** Every entry of the planners that a class outside them reaches in {@code classes}, with the classes reaching it. */
    static java.util.Map<String, java.util.Set<String>> reachedEntries(JavaClasses classes) {
        java.util.Map<String, java.util.Set<String>> out = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            if (plannersPackage(c.getPackageName())) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.JavaAccess<?> a : c.getAccessesFromSelf()) {
                if (plannersPackage(a.getTargetOwner().getPackageName())) {
                    out.computeIfAbsent(entryKey(a), k -> new java.util.TreeSet<>()).add(callerOf(a));
                }
            }
        }
        return out;
    }

    /** {@link #PLANNER_ENTRIES} is what core's classes and the hosts' doors reach, exactly: no entry unlisted (as
     *  {@link #thePlannersAreReachedByTheirListedEntriesAlone} holds) and none listed that no class reaches (the C4
     *  final fix round's T3, 2026-11-14), so the list shrinks as the entries go. */
    @Test
    void thePlannerEntriesAreTheMeasuredOnesExactly() {
        org.junit.jupiter.api.Assertions.assertEquals(PLANNER_ENTRIES, reachedEntries(coreAndTheHostsDoors()));
    }

    /** Whether {@code packageName} is the planner's, the test planner's or the lowering's, or a subpackage of one. */
    static boolean plannersPackage(String packageName) {
        return packageName.matches("com\\.legend\\.(planner|testplan|lowering)(\\..*)?");
    }

    // The facades' one-row keys ("owner#*": testplan.EngineTextPlanning, W9's judge half, S2c, 2026-11-16; and
    // lowering.RelationTexts, B17, 2026-11-17) were deleted 2026-11-17 (the GUARD stream's C.4, the edge audit's C.4):
    // a "#*" row admitted any member the facade grew, so each facade's members are rows of PLANNER_ENTRIES now.
    /** An access's entry, as {@link #PLANNER_ENTRIES} lists it: its owner's binary name past {@code com.legend.}, then
     *  {@code #} and the member's name, and for a method or a constructor its parameters' binary names in parentheses --
     *  the full signature, so a new overload of a listed name is no entry until it is listed (the C4 final fix round's
     *  T3, 2026-11-14: until then the key was the owner and the name, admitting every overload). */
    static String entryKey(com.tngtech.archunit.core.domain.JavaAccess<?> a) {
        String entry = a.getTargetOwner().getName().substring("com.legend.".length()) + "#" + a.getName();
        if (a.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget unit) {
            entry += unit.getRawParameterTypes().stream().map(com.tngtech.archunit.core.domain.JavaClass::getName)
                    .collect(java.util.stream.Collectors.joining(", ", "(", ")"));
        }
        return entry;
    }

    /** The rule of {@link #thePlannersAreReachedByTheirListedEntriesAlone}. */
    static final com.tngtech.archunit.lang.ArchRule PLANNER_ENTRIES_ONLY = noClasses()
            .that(com.tngtech.archunit.base.DescribedPredicate.describe("are outside the planners",
                    (com.tngtech.archunit.core.domain.JavaClass c) -> !plannersPackage(c.getPackageName())))
            .should().accessTargetWhere(com.tngtech.archunit.base.DescribedPredicate.describe(
                    "a member of the planner, the test planner or the lowering not listed in PLANNER_ENTRIES for its"
                            + " caller, by its full signature",
                    (com.tngtech.archunit.core.domain.JavaAccess<?> a) -> plannersPackage(a.getTargetOwner().getPackageName())
                            && !PLANNER_ENTRIES.getOrDefault(entryKey(a), java.util.Set.of()).contains(callerOf(a))))
            .as("J1 (2026-11-14), T3 (2026-11-14): the planners are reached from outside by their listed entry points"
                    + " alone, each by its full signature from its listed callers");

    /** {@link #thePlannersAreReachedByTheirListedEntriesAlone} fails on each planted outside caller
     *  ({@code server.PlantedLowering}): a Lowerer constructed by a call and by a reference, the three lowering statics
     *  G1 pinned, and the final audit's five probes (an activity's SQL, a frame's chain and its CTE, the routine table, a
     *  seed's planning). */
    @Test
    void thePlannerEntriesRuleBitesAPlantedCaller() {
        for (Class<?> planted : com.legend.server.PlantedLowering.class.getDeclaredClasses()) {
            if (!planted.isInterface()) {
                bites(PLANNER_ENTRIES_ONLY, planted);
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(10, java.util.Arrays.stream(
                com.legend.server.PlantedLowering.class.getDeclaredClasses()).filter(c -> !c.isInterface()).count());
    }

    /** T3 (the C4 final fix round, 2026-11-14): an entry is its full signature and its callers. The rule fails on an
     *  overload of a listed name that is not listed for its caller ({@code server.PlantedOverload.AnotherOverload}:
     *  QueryDoor's {@code refuseRawSql(List, SpecCompiler)}, which the key by name admitted to every class, the test-data
     *  routes' {@code refuseRawSql(TypedQuery)} being listed), and on a listed entry reached from a class not its caller
     *  ({@code server.PlantedOverload.AnotherCaller}). */
    @Test
    void thePlannerEntriesRuleBitesAnUnlistedOverloadAndAnUnlistedCaller() {
        String byQuery = "planner.QueryDoor#refuseRawSql(com.legend.TypedQuery)";
        String byBody = "planner.QueryDoor#refuseRawSql(java.util.List, com.legend.compiler.spec.SpecCompiler)";
        // the test-data routes may refuse a typed query, never a typed body: the overload is the root Compiler's alone
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Set.of("com.legend.edge.TestDataRoutes"),
                PLANNER_ENTRIES.get(byQuery));
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Set.of("com.legend.Compiler"), PLANNER_ENTRIES.get(byBody));
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Map.of(byBody, java.util.Set.of(
                "com.legend.server.PlantedOverload")), reachedEntries(new ClassFileImporter().importClasses(
                        com.legend.server.PlantedOverload.AnotherOverload.class)));
        bites(PLANNER_ENTRIES_ONLY, com.legend.server.PlantedOverload.AnotherOverload.class);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Map.of(byQuery, java.util.Set.of(
                "com.legend.server.PlantedOverload")), reachedEntries(new ClassFileImporter().importClasses(
                        com.legend.server.PlantedOverload.AnotherCaller.class)));
        bites(PLANNER_ENTRIES_ONLY, com.legend.server.PlantedOverload.AnotherCaller.class);
    }

    /** {@link #aProductStatementIsPreparedByThePlannersAlone} fails on a class that prepares a statement past the
     *  planners, by a call and by a reference ({@code server.PlantedPrepare}, test classes planted for this alone). */
    @Test
    void thePrepareRuleBitesAPlantedCaller() {
        bites(PREPARE_IS_THE_PLANNERS, com.legend.server.PlantedPrepare.class);
        bites(PREPARE_IS_THE_PLANNERS, com.legend.server.PlantedPrepare.ByReference.class);
    }

    @Test
    void execIsABackend() {
        noClasses()
            .that().resideInAPackage("com.legend.exec")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "com.legend.parser..", "com.legend.lexer..",
                    "com.legend.normalizer..", "com.legend.resolver..",
                    "com.legend.lowering..", "com.legend.builtin..")
            .as("Invariant 6d: exec consumes SQL + result shapes, never the"
              + " frontend or middle-end")
            .check(CORE_PROD_CLASSES);
    }

    /** Only the root driver may drive the back half of the pipeline. */
    @Test
    void stageFunnelOnlyTheDriverDrivesResolverLoweringExec() {
        noClasses()
            .that().resideInAnyPackage(
                    "com.legend.parser..", "com.legend.normalizer..",
                    "com.legend.compiler..", "com.legend.builtin..",
                    "com.legend.ide..", "com.legend.sql..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "com.legend.resolver..", "com.legend.lowering..",
                    "com.legend.exec..")
            .as("Invariant 6e: resolver/lowering/exec are driven only by the"
              + " root driver — no phase reaches forward into them")
            .check(CORE_PROD_CLASSES);
    }

    @Test
    void lexerIsPrivateToTheParser() {
        noClasses()
            .that().resideOutsideOfPackages(
                    "com.legend.lexer..", "com.legend.parser..",
                    "com.legend.ide..")
            .should().dependOnClassesThat().resideInAPackage("com.legend.lexer..")
            .as("Invariant 6f: only parser + ide read the token stream")
            .check(CORE_PROD_CLASSES);
    }

    @Test
    void leavesStayLeaves() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAnyPackage(
                    "com.legend.values", "com.legend.error", "com.legend.cache")
            .should().onlyDependOnClassesThat(
                    com.tngtech.archunit.core.domain.JavaClass.Predicates
                            .resideInAnyPackage("com.legend.values",
                                    "com.legend.error", "com.legend.cache",
                                    "java..")
                            .or(NULLNESS_ANNOTATIONS))
            .as("Invariant 6g: values/error/cache import nothing from the pipeline")
            .check(CORE_PROD_CLASSES);
    }

    /** THE UPSTREAM BOUNDARY (batch 7c, 2026-09-11): no class in core — main
     *  OR test — depends on the engine's or pure's Java. The Maven enforcer
     *  bans the artifacts; this bans the imports, so a class that arrives by
     *  any other road (a shaded jar, a transitive test dependency) is caught
     *  at the type level. Measured zero before the rule; the rule keeps it. */
    @Test
    void upstreamJavaNeverEntersCore() {
        // main AND tests: the production import already read, plus core's test jar alone, declared
        // (:core_test_jar; re-importing everything re-parsed every class)
        JavaClasses thisTestTree = importJars("legend.test.jars");
        var rule = noClasses()
            .that().resideInAPackage("com.legend..")
            .should().dependOnClassesThat().resideInAnyPackage(
                    "org.finos.legend..")
            .as("the upstream boundary: core imports no org.finos.legend class"
                    + " (docs/UPSTREAM_BOUNDARY_PROGRAM.md workstream B)");
        rule.check(CORE_PROD_CLASSES);
        rule.check(thisTestTree);
    }

    /** Invariant 5 as an ALLOWLIST: lowering's whole dependency surface. */
    @Test
    void loweringDependencySurfaceIsPinned() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAPackage("com.legend.lowering")
            .should().onlyDependOnClassesThat(
                    com.tngtech.archunit.core.domain.JavaClass.Predicates
                            .resideInAnyPackage("com.legend.lowering",
                                    "com.legend.compiler.spec.typed",
                                    "com.legend.compiler.element",
                                    "com.legend.compiler.element.type",
                                    "com.legend.builtin", "com.legend.sql..",
                                    "com.legend.values",
                                    // the declaration/implementation tables and
                                    // the registration vocabularies (untangle
                                    // step 4a): lowering registers INTO them
                                    "com.legend.platform",
                                    "com.legend.error", "java..")
                            // SourceInfo rides typed nodes (the span
                            // component, Phase 4) — the ONE protocol type
                            // the HIR's surface carries; the parse-product
                            // AST itself stays out
                            .or(com.tngtech.archunit.core.domain.JavaClass
                                    .Predicates.type(
                                            com.legend.protocol.SourceInfo.class))
                            // the declaration IDENTITY the typed call carries
                            // (execution plan step 2, 2026-09-26): every rule
                            // table is keyed by it; it lives beside the
                            // declaration type in model and is a value, not
                            // the parse-product AST
                            .or(com.tngtech.archunit.core.domain.JavaClass
                                    .Predicates.type(
                                            com.legend.model.FunctionId.class))
                            // the runtime wall (2026-11-05, the deep audit): lowering refuses to lower while a plan
                            // runs -- RunScope, JDK-only in base, the scope the runner enters
                            .or(com.tngtech.archunit.core.domain.JavaClass
                                    .Predicates.type(
                                            com.legend.base.RunScope.class))
                            // a rule table is a constant of the process once its class is initialised (2026-11-09,
                            // the user's "fix all of it", mutable static state): Sealed, JDK-only in base, the
                            // registry's seal -- staticStateIsConstantOrRegistered reads a sealed map as constant
                            .or(com.tngtech.archunit.core.domain.JavaClass
                                    .Predicates.belongToAnyOf(
                                            com.legend.base.Sealed.class))
                            // the one measurement label a census line carries (2026-11-09: the stamp census's own
                            // label folded into base's, Attribution, JDK-only), never read by a decision
                            .or(com.tngtech.archunit.core.domain.JavaClass
                                    .Predicates.type(
                                            com.legend.base.Attribution.class))
                            .or(NULLNESS_ANNOTATIONS))
            .as("Invariant 6h: lowering consumes typed HIR + kernel + sql — "
              + "nothing else, ever (plus the SourceInfo span component and the declaration identity)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>F1.3 — the {@code java.sql} funnel (Charter C1/C2
     * boundary).</strong> "Java orchestrates, the DATABASE executes"
     * becomes MECHANICAL: only the chartered JDBC classes may touch JDBC
     * or a driver. Every other allowlist in this file admits {@code java..}
     * (which includes {@code java.sql}) — this rule is the narrow pin
     * that made the tenet enforceable (docs/TENET_CHARTER.md, enforcement
     * map). The audit's proof it matters: round 1's worked example
     * (hashString over rs.getString) survived 691 commits because no
     * rule forbade it.
     *
     * <p>The chartered classes are the JDBC census register's rows ({@code JdbcSurfaceCensusTest.REGISTER}: each
     * file with the acts it may perform -- opens, checks, sends, loads, decodes, transacts, closes), ONE list for
     * the two guards (2026-10-30, the java.sql revamp's step 3, D69). Until then the funnel exempted four packages
     * whole ({@code exec}, {@code server..}, {@code test}, the root), so a class in them could reach a driver and
     * no rule turned red; now a class joins the exemption only by a dated row of the census, and the census
     * measures what the row lets it do. The limit, as F1.3b's javadoc stated before its deletion (D69): an
     * ArchUnit dependency from a call is on the callee's owner, so an unregistered class that only PASSES a
     * connection along was invisible here and to the signature rule below -- a hole D70 closed from the other side:
     * a session's connection is the seam's alone ({@code Sessions.Session.connection()} is package-private), so no
     * class outside {@code exec} has a connection to pass; "who handles a connection" is also
     * {@code theBodyDriverAndTheJudgesHoldNoJdbc}'s pin by name.
     */
    /** java.sql and every JDBC driver's own packages: a driver-native API rides with java.sql (F1.11). Every driver
     *  the product reaches since 2026-10-11 (the dialect program's Phase 0, 2026-10-13: the rules named DuckDB's and
     *  H2's only, blind to the nine drivers added since; docs/DIALECT_LEAK_CENSUS_AND_PLAN_2026_10_12.md). */
    private static final String[] JDBC_AND_DRIVERS = {"java.sql..", "javax.sql..", "org.duckdb..", "org.h2..",
            "org.postgresql..", "org.sqlite..", "org.mariadb..", "com.mysql..", "com.clickhouse..", "io.trino..",
            "net.snowflake..", "com.databricks..", "com.simba..", "com.google.cloud.bigquery..",
            // MongoDB's driver (2026-10-17, docs/MONGODB_PLAN_2026_10_16.md D12): a client library, funnelled as a driver
            "com.mongodb..", "org.bson.."};

    /** A class the census registers (a nested class counted as its top-level class). */
    private static final com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaClass>
            CHARTERED_JDBC_CLASSES = new com.tngtech.archunit.base.DescribedPredicate<>(
                    "the chartered JDBC classes (the census register's rows, JdbcSurfaceCensusTest.REGISTER)") {
                private final java.util.Set<String> names = JdbcSurfaceCensusTest.registeredClasses();

                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaClass c) {
                    String n = c.getName();
                    int nested = n.indexOf('$');
                    return names.contains(nested < 0 ? n : n.substring(0, nested));
                }
            };

    /**
     * NO RESULT WRITER OR PRINTER, AND NOTHING OF THE RESULT LIBRARY OR OF EXEC, DEPENDS ON A PRINT'S TAIL (the edition
     * program's step 8, 2026-11-26; the independent audit of its slice 2, S3, the audit's re-check, R3, and its
     * review). The calls a program makes over a printed text -- a replace, a length, an index, a true or false -- are
     * computed by ONE class, {@code edge.PrintTail} (its closed set pinned by {@code PrintTailTest}; the edge's one
     * registered class that computes a value, {@code JavaEvalLedgerTest}), and applied by the DOOR that lifted the
     * print ({@code edge.PrintedRelations}: {@code Lifted.answer}, {@code Side.answer}) from the text a writer handed
     * it. A writer that reached either class would be computing an answer the plan never typed: so no class that
     * implements the result sink, in any package, none of the edge's writers and printers by name (the files the
     * source scan this replaces read: {@code WriterCarriageGuardTest}, 2026-11-26, one day), and no class of the
     * result library or of exec, depends on the tail's class, on a member of it, or on the door that applies it.
     *
     * <p>What it holds and what it does not: a DIRECT dependency of the compiled class, however the call is spelled
     * and for every sink there is or will be. It does not see a writer that reaches the tail through a helper class
     * of its own, nor one that writes a text's length or a replace itself: the first is the reviewer's to see (the
     * helper would be a new class of the edge), the second is the carriage guard's vocabulary.
     */
    @Test
    void noWriterDependsOnAPrintsTail() {
        noClasses()
            .that().implement(com.legend.result.ResultSink.class)
            .or().resideInAnyPackage("com.legend.result..", "com.legend.exec..")
            .or().haveNameMatching("com\\.legend\\.edge\\.(PureV1Writer|EngineAnswers|Presenter|PureRelationText"
                    + "|PureRelationTextWriter|PureValueText)(\\$.*)?")
            .should().dependOnClassesThat()
            .haveNameMatching("com\\.legend\\.edge\\.(PrintTail|PrintedRelations)(\\$.*)?")
            .as("a print's tail (edge.PrintTail) is applied by the door that lifted the print (edge.PrintedRelations),"
                    + " never by a result writer or printer, the result library or exec: a writer writes")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * THE EDGE'S SQL, EVERY WRITER NAMED (the edition program's step 8, part A, 2026-11-30; the user: "Is there some
     * helpful/useful guard we can have after A to prove no presentation sql?"). The print rule puts every presentation
     * of upstream's text in Java at the edge, on the typed rows the platform's own plan returns; the database computes
     * values and never writes upstream's spelling of one. Since part A the edge has no way to rewrite the product's SQL
     * after it is lowered (the spelling hook, {@code AnsiSqlRenderer.spellingPasses}, went with its last pass,
     * {@code edge.PurePrintForms}: B4). What the edge still writes as SQL is one of the kinds below, each class named
     * with its kind: exact both ways, so a new class of the edge that builds SQL fails here until it is named with a
     * reason, and one that stops is taken off. The kinds:
     * <ul>
     *   <li>PLAN TEXT: legend-engine's plan printed as text, never run;</li>
     *   <li>MEANING: what legend-engine itself sends to the database, a row or a form of the door's (print-rule item 6);</li>
     *   <li>FORMAT THE FUNCTION DEFINES: the text rule of 2026-11-29 (a width, quotes, brackets, a separator: cheap SQL
     *       on every door);</li>
     *   <li>CONSTANT: a text the compiler folds from what is written, no SQL computes it;</li>
     *   <li>DIALECT, SETTINGS, TEST DATA, ROUTE: the edge's own statements, which carry no value's text;</li>
     *   <li>ORDER: legend-engine's H2 scan order on the corpus lanes (a measured step of its own, part B);</li>
     *   <li>OPEN: presentation still composed in SQL, each named with what moves it to Java.</li>
     * </ul>
     * What it holds: a direct dependency of the compiled class on the SQL tree or a dialect. What it does not: that a
     * named class writes only what its kind allows -- that is the reviewer's, and the drift alarm is the register.
     */
    private static final java.util.Map<String, String> EDGE_SQL = java.util.Map.ofEntries(
            java.util.Map.entry("com.legend.edge.EnginePlans", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.PlanText", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.PlanEnvelope", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.PlanVariables", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.PlanEnumForm", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.EngineParams", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.EngineAllocations", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.EngineWhereZones", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.InProtocol", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.EngineSeedText", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.TestDataPlanText", "PLAN TEXT"),
            java.util.Map.entry("com.legend.edge.EdgeLoweringForms", "MEANING"),
            java.util.Map.entry("com.legend.edge.EdgePureOnlyTexts", "FORMAT THE FUNCTION DEFINES"),
            java.util.Map.entry("com.legend.edge.PureListTexts", "FORMAT THE FUNCTION DEFINES"),
            java.util.Map.entry("com.legend.edge.EdgeDateTimeTexts", "CONSTANT"),
            java.util.Map.entry("com.legend.edge.PureText", "DIALECT"),
            // the tests' render target, the edge's dialects with the corpus's two hooks (the edition program's step 9,
            // slice 2, 2026-11-26; named here when slice 2 was re-based onto this rule, step 9 of 2026-11-30)
            java.util.Map.entry("com.legend.edge.HarnessText", "DIALECT"),
            // the closed list of what a style answers: it names a dialect's settings form among the kinds and writes no
            // SQL (step 9's S3, 2026-11-30: moved here from testplan, where this rule did not read it)
            java.util.Map.entry("com.legend.edge.PlanStyleFacets", "FACET LIST: a kind named, no SQL written"),
            java.util.Map.entry("com.legend.edge.EngineDatabaseSettings", "SETTINGS"),
            java.util.Map.entry("com.legend.edge.TestDataRoutes", "TEST DATA"),
            java.util.Map.entry("com.legend.edge.TestDataFetches", "TEST DATA"),
            java.util.Map.entry("com.legend.edge.PureV1Routes", "ROUTE"),
            java.util.Map.entry("com.legend.edge.StableScanOrder", "ORDER"),
            java.util.Map.entry("com.legend.edge.EngineResultEnvelopes", "OPEN: legend-engine's result serializer"
                    + " (executeLegendQuery's JSON) composed by the database and read back by the corpus's tests through"
                    + " parseJSON -- presentation in SQL. The first item of part B (the user, 2026-11-30: \"put JSON and"
                    + " helper reach first in B\"): the JSON printed in Java at the edge from the query's typed rows and"
                    + " walked there by a closed list of steps, the door reading through helpers by the product's own"
                    + " inliner; then this class is deleted"));

    @Test
    void theEdgesSqlWritersAreEachNamedWithTheirKind() {
        java.util.Set<String> writers = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            if (!c.getPackageName().equals("com.legend.edge")) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                com.tngtech.archunit.core.domain.JavaClass t = d.getTargetClass().getBaseComponentType();
                String top = t.getName().split("\\$")[0];
                if (t.getPackageName().equals("com.legend.sql") && top.substring(top.lastIndexOf('.') + 1).startsWith("Sql")
                        || t.getPackageName().equals("com.legend.sql.dialect")) {
                    writers.add(topLevel(c));
                    break;
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(EDGE_SQL.keySet()), writers,
                "the edge's classes that build SQL, each named with its kind (ArchitectureTest.EDGE_SQL): a new one is"
                        + " named with a reason, one that stops is taken off");
    }

    /** A DOOR'S PRINT RECORD IS A TEST PLAN EXTENSION (the edition program's step 8, part A, 2026-11-30; the user's
     *  question that day: "What does 'can't make perfectly pure' mean concretely?"). The door's typed record of a print
     *  crosses THE WALL: the typed tree carries it as the compiler's {@code TypedPrinted.Print}, the test plan holds it
     *  as its {@code Extension}, and neither layer may see the other's type. The test planner, the one layer that sees
     *  both, hands it from one to the other ({@code testplan.JudgePlans.plannedSide}) and refuses one that is not both;
     *  this rule makes that refusal unreachable: every class the compiler's interface is implemented by is a plan
     *  extension too. */
    @Test
    void aDoorsPrintIsAPlanExtension() {
        classes()
            .that().implement(com.legend.compiler.spec.typed.TypedPrinted.Print.class)
            .should().implement(com.legend.testexecutionplan.Extension.class)
            .as("a door's print record is the test plan's extension too (the one seam between the typed tree and the"
                    + " plan, step 8 part A)")
            .allowEmptyShould(false)
            .check(CORE_AND_EDGE_CLASSES);
    }

    /** No class of the edge rewrites the product's SQL after it is lowered (part A of step 8, 2026-11-30: the spelling
     *  hook and its last pass are deleted), but for legend-engine's H2 scan order on the corpus lanes, which orders
     *  rows and writes no text ({@code EDGE_SQL}'s ORDER), and two rewrites of legend-engine's printed plan, which is
     *  never run (PLAN TEXT: the IN protocol's temporary table, a plan variable's placeholder). */
    /** THE EDGE'S DIALECTS OVERRIDE ONLY WHAT IS NAMED HERE, both ways (the top-down audit of step 8's part A,
     *  2026-11-30, finding 3: {@link #noEdgeClassRewritesTheProductsSql} forbids a rewrite pass, but an edge dialect
     *  overriding a render arm -- a Float's text, a cast -- would write presentation SQL with nothing red). Each of
     *  PureText's dialects subclasses the product's dialect for its database; what it declares is SQLite's refusal of
     *  Decimal arithmetic, and the tests' harness's (HarnessText's: the edition program's step 9, slice 2, 2026-11-26,
     *  moved them from PureText's; re-pointed here when slice 2 was re-based onto this rule, 2026-11-30) the raw
     *  statement's spelling (DuckDB, Postgres) and legend-engine's H2 scan order on the corpus lanes (DuckDB,
     *  {@code EDGE_SQL}'s ORDER), and nothing else. A new override is named here with its reason, or it is the
     *  product's. */
    private static final java.util.Map<String, java.util.Set<String>> EDGE_DIALECT_OVERRIDES = java.util.Map.of(
            "com.legend.edge.HarnessText$DuckDb", java.util.Set.of("raw", "scanOrderPasses"),
            "com.legend.edge.HarnessText$Postgres", java.util.Set.of("raw"),
            "com.legend.edge.PureText$SQLite", java.util.Set.of("refusesDecimalArithmetic"));

    @Test
    void theEdgesDialectsOverrideOnlyTheirNamedMethods() {
        java.util.Map<String, java.util.Set<String>> declared = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            if (!c.getPackageName().equals("com.legend.edge")
                    || !c.isAssignableTo(com.legend.sql.dialect.AnsiSqlRenderer.class)) {
                continue;
            }
            java.util.Set<String> methods = new java.util.TreeSet<>();
            for (com.tngtech.archunit.core.domain.JavaMethod m : c.getMethods()) {
                if (!m.getName().startsWith("lambda$")
                        && !m.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.SYNTHETIC)) {
                    methods.add(m.getName());
                }
            }
            if (!methods.isEmpty()) {
                declared.put(c.getFullName(), methods);
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeMap<>(EDGE_DIALECT_OVERRIDES), declared,
                "the methods the edge's dialects declare (ArchitectureTest.EDGE_DIALECT_OVERRIDES): a render arm the"
                        + " edge overrides would write presentation SQL; a new one is named with its reason, one that"
                        + " goes is taken off");
    }

    @Test
    void noEdgeClassRewritesTheProductsSql() {
        noClasses()
            .that().resideInAPackage("com.legend.edge")
            .and().haveNameNotMatching("com\\.legend\\.edge\\.(StableScanOrder|InProtocol|PlanVariables)(\\$.*)?")
            .should().beAssignableTo(com.legend.sql.SqlRewriter.class)
            .as("no class of the edge rewrites the product's SQL after it is lowered (part A of step 8, 2026-11-30)")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * NOTHING IS RUN IN ORDER TO PRINT (AGENTS.md, "the print rule": "Never: run anything in order to print (a
     * pre-read, a query of its own)"; the edition program's step 8, its guard A10 (a), 2026-11-29). Until 2026-11-28
     * the test-body door READ each printed side before the body -- a second program planned and run on the body's own
     * session -- and pasted the text back; it needed a guard for every way that second reading could differ from the
     * body's own, and ran each printed table twice. The door now only rewrites a typed body ({@code edge
     * .UpstreamPrints}), the record it leaves is data ({@code edge.PrintedSides.Print}), and the printers write text from
     * typed rows they are handed ({@code edge.PureRelationText}, {@code PureValueText}, the tail {@code PrintTail}).
     * So none of those classes may depend on anything that plans, lowers, runs or opens a session, nor on a door of
     * the product; and of {@code com.legend.TypedQuery}, which also plans, the door calls only the three methods that
     * read and rebuild a body.
     *
     * <p>What it holds: a direct dependency of the compiled classes. A helper class of the edge that planned for
     * them would be a new class, the reviewer's to see; that a marked body sends no more statements than the body as
     * written is measured where it runs ({@code edge.UpstreamPrintsTest.aMarkedBodySendsNoMoreStatements}).
     */
    @Test
    void thePrintDoorPlansAndRunsNothing() {
        java.util.Set<String> reads = java.util.Set.of("body", "specs", "withBody");
        noClasses()
            .that().haveNameMatching("com\\.legend\\.edge\\.(UpstreamPrints|PrintedSides|PrintTail|PureRelationText"
                    // PrintedRelations, the reader the door delegates to (the audit of 2026-11-30, finding 6)
                    + "|PureValueText|PrintedRelations)(\\$.*)?")
            .should().dependOnClassesThat().resideInAnyPackage("com.legend.exec..", "com.legend.planner..",
                    "com.legend.testplan..", "com.legend.testexec..", "com.legend.lowering..", "com.legend.resolver..",
                    "java.sql..")
            .orShould().dependOnClassesThat()
            // the planner's doors too (the same finding): Compiler and HeldModels plan
            .haveNameMatching("com\\.legend\\.(Execution|TestExecution|ExecuteOptions|Compiler|HeldModels)(\\$.*)?")
            .orShould().callMethodWhere(com.tngtech.archunit.base.DescribedPredicate.describe(
                    "a method of com.legend.TypedQuery other than body, specs and withBody",
                    call -> call.getTargetOwner().getFullName().equals("com.legend.TypedQuery")
                            && !reads.contains(call.getTarget().getName())))
            .as("the door that takes a print off a test body's side, its record and its printers plan nothing and run"
                    + " nothing (AGENTS.md, the print rule): the side's own statement fetches the rows they print")
            .check(CORE_AND_EDGE_CLASSES);
    }

    @Test
    void javaSqlIsFunnelledToTheCharteredSeam() {
        noClasses()
            .that(com.tngtech.archunit.base.DescribedPredicate.not(CHARTERED_JDBC_CLASSES))
            .and().resideInAPackage("com.legend..")
            .should().dependOnClassesThat()
            // F1.11: driver-NATIVE APIs ride with java.sql — importing
            // org.duckdb/org.h2 types was a funnel bypass (the audit
            // framed the boundary as java.sql only)
            .resideInAnyPackage(JDBC_AND_DRIVERS)
            .as("F1.3: java.sql AND the driver-native APIs are funnelled to the chartered JDBC classes, the census"
                    + " register's rows (JdbcSurfaceCensusTest.REGISTER) — Charter clauses C1/C2")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * <strong>No JDBC type in a public signature outside the seam</strong> (2026-10-30, the java.sql revamp's step 3,
     * D69): a public class outside {@code com.legend.exec} declares no public or protected method, constructor or
     * field whose signature involves a {@code java.sql} or driver type -- the return, every parameter, the field,
     * every thrown type, and every type a generic argument or an array component names
     * ({@code getAllInvolvedRawTypes}: an {@code Optional<Connection>} or a {@code Connection[]} offers one too;
     * the D69 audit's finding). The seam's own public API may ({@code Sessions.owned} and {@code borrowed} take a
     * connection in; the openers return sessions since D70): it is where a connection changes hands. The server's
     * resolver and the test runners hold sessions (D68, D70). The funnel above covers the bytecode a class USES;
     * this covers what it OFFERS. Since D70 no registered JDBC class remains outside {@code exec}, so an
     * unregistered class offering a JDBC type depends on it and fails the funnel first; this rule stands for the
     * day one joins. The probe that proved the mechanism (the rule widened over {@code exec} names the seam's
     * public members) is recorded in the decisions log.
     */
    @Test
    void noJdbcTypeInAPublicSignatureOutsideTheSeam() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().arePublic()
            .and().resideInAPackage("com.legend..")
            .and().resideOutsideOfPackage("com.legend.exec")
            .should(new com.tngtech.archunit.lang.ArchCondition<com.tngtech.archunit.core.domain.JavaClass>(
                    "offer no JDBC or driver type in a public or protected signature") {
                @Override
                public void check(com.tngtech.archunit.core.domain.JavaClass c,
                        com.tngtech.archunit.lang.ConditionEvents events) {
                    for (com.tngtech.archunit.core.domain.JavaMethod m : c.getMethods()) {
                        if (exposed(m)) {
                            offered(events, m, m.getReturnType());
                            for (com.tngtech.archunit.core.domain.JavaType t : m.getParameterTypes()) {
                                offered(events, m, t);
                            }
                            for (com.tngtech.archunit.core.domain.ThrowsDeclaration<?> t : m.getThrowsClause()) {
                                offered(events, m, t.getRawType());
                            }
                        }
                    }
                    for (com.tngtech.archunit.core.domain.JavaConstructor k : c.getConstructors()) {
                        if (exposed(k)) {
                            for (com.tngtech.archunit.core.domain.JavaType t : k.getParameterTypes()) {
                                offered(events, k, t);
                            }
                            for (com.tngtech.archunit.core.domain.ThrowsDeclaration<?> t : k.getThrowsClause()) {
                                offered(events, k, t.getRawType());
                            }
                        }
                    }
                    for (com.tngtech.archunit.core.domain.JavaField f : c.getFields()) {
                        if (exposed(f)) {
                            offered(events, f, f.getType());
                        }
                    }
                }
            })
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * <strong>Only the seam makes sessions</strong> (2026-10-30, D70, the seam's step A): no product class outside
     * {@code com.legend.exec} is a {@code Sessions.Session}. The Java access rules already say so -- the class's
     * constructor and its one door to the driver's connection are package-private, so a subclass elsewhere cannot
     * compile -- and this rule says it where the other walls are read. Until D70 the server's resolver and the
     * test backends implemented sessions of their own over raw connections, and a session's state lived in a
     * process-wide map keyed by the connection because of it.
     */
    @Test
    void onlyTheSeamMakesSessions() {
        noClasses()
            .that().resideOutsideOfPackage("com.legend.exec")
            .and().resideInAPackage("com.legend..")
            .should().beAssignableTo(com.legend.exec.Sessions.Session.class)
            .as("D70: a session is made by com.legend.exec (Sessions.owned, borrowed, view, the openers) and nowhere"
                    + " else")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * <strong>The product borrows no connection</strong> (2026-10-30, D70, the audit's finding): a product session OWNS
     * its connection -- {@code Sessions.owned} is the openers' -- and no product class calls {@code Sessions.borrowed},
     * the test side's door ({@code TestSessions}). A connection wrapped twice would be two sessions with two memos,
     * and a declared seed (DROP IF EXISTS, CREATE) re-run on the second would silently drop what the first wrote;
     * this rule is why no refusal registry replaced the connection-keyed map.
     */
    @Test
    void theProductBorrowsNoConnection() {
        PRODUCT_BORROWS_NO_CONNECTION.check(CORE_PROD_CLASSES);
    }

    /** D70 (the rule of {@link #theProductBorrowsNoConnection}): a call or a reference ({@link #invokes}). */
    static final com.tngtech.archunit.lang.ArchRule PRODUCT_BORROWS_NO_CONNECTION = noClasses()
            .that().resideInAPackage("com.legend..")
            .should().accessTargetWhere(invokes(com.legend.exec.Sessions.class, "borrowed", java.sql.Connection.class))
            .as("D70: Sessions.borrowed is the test side's door; a product session owns its connection");

    /** Public or protected: what a class offers beyond its package. */
    private static boolean exposed(com.tngtech.archunit.core.domain.JavaMember m) {
        return m.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.PUBLIC)
                || m.getModifiers().contains(com.tngtech.archunit.core.domain.JavaModifier.PROTECTED);
    }

    /** Whether {@code type} is java.sql's or a driver's ({@link #JDBC_AND_DRIVERS}). */
    private static boolean jdbc(com.tngtech.archunit.core.domain.JavaClass type) {
        String pkg = type.getPackageName();
        for (String p : JDBC_AND_DRIVERS) {
            String prefix = p.substring(0, p.length() - "..".length());
            if (pkg.equals(prefix) || pkg.startsWith(prefix + ".")) {
                return true;
            }
        }
        return false;
    }

    /** Every raw type {@code type} involves (itself, its generic arguments and bounds, an array's component). */
    private static void offered(com.tngtech.archunit.lang.ConditionEvents events,
            com.tngtech.archunit.core.domain.JavaMember m, com.tngtech.archunit.core.domain.JavaType type) {
        for (com.tngtech.archunit.core.domain.JavaClass involved : type.getAllInvolvedRawTypes()) {
            if (jdbc(involved)) {
                events.add(com.tngtech.archunit.lang.SimpleConditionEvent.violated(m, m.getFullName() + " offers "
                        + involved.getName() + " (in " + type.getName()
                        + ") in a public or protected signature outside the seam (com.legend.exec)"));
            }
        }
    }

    /**
     * <strong>E4 final burn — the INTERPRETER performs no JDBC.</strong>
     * The metamodel channel (PlanText, AggAwareActivities — MetamodelWalk
     * and MetamodelSteps were DELETED in batch 55a) evaluates MODEL
     * CONSTANTS only:
     * grid chains COMPILE to SQL at the exec seam
     * ({@code GridReads.tryLower} — its JDBC sites are the chartered
     * grid egress, pinned by the eval ledger and scheduled for deletion
     * by the relation-typed {@code fetchDb} leg). This rule is the
     * ratified adjudication's mechanical guard: a database VALUE can
     * never be produced inside the channel, because the channel cannot
     * reach a connection.
     *
     * <p>The channel left the product for the compatibility edge (2026-11-17: PlanText with J4/K3 of the edge audit,
     * AggAwareActivities with J5), so the rule checks the product's and the edge's classes together: it would fail on an
     * empty set if it read the product's alone, and the channel still must not reach a connection.
     */
    @Test
    void theInterpreterPerformsNoJdbc() {
        noClasses()
            .that().haveNameMatching(".*\\.(PlanText|AggAwareActivities)")
            .should().dependOnClassesThat()
            .resideInAnyPackage(JDBC_AND_DRIVERS)
            .as("E4: the metamodel channel evaluates model constants"
                    + " only — grid chains compile to SQL at the"
                    + " GridReads.tryLower exec seam")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * <strong>The writers are carriage only (2026-10-28, docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md R3; the start
     * page's S1.4 item 3, approved by the user 2026-10-28).</strong> A writer spells the typed value it was handed, by
     * the plan's column facts alone, so swapping one writer for another changes no value: the result package (the
     * batch, the batcher, the collector, the row decode, the cell texts, the three writers, a host's rows) reads the
     * plan's columns ({@code executionplan}), the typed carriers ({@code values}), JSON and the base, and no other
     * layer -- never the compiler, the lowering, the SQL tree or a dialect, the runner or a session ({@code exec}),
     * the resolver, the plan side's setup or the legacy plan, the server. True when written (its Bazel target's deps
     * say the same); the rule keeps it true. What a writer may DO with a value is the source scan's
     * ({@code WriterCarriageGuardTest}).
     */
    @Test
    void writersAreCarriageOnly() {
        noClasses()
            .that().resideInAPackage("com.legend.result..")
            .should().dependOnClassesThat(com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage(
                    "com.legend..")
                    .and(com.tngtech.archunit.base.DescribedPredicate.not(com.tngtech.archunit.core.domain.JavaClass
                            .Predicates.resideInAnyPackage("com.legend.result..", "com.legend.executionplan..",
                                    "com.legend.values..", "com.legend.json..", "com.legend.base..",
                                    "com.legend.error..",
                                    // the Arrow IPC framer (track A, 2026-10-29): bytes in a layout, no value decided
                                    "com.legend.arrowipc.."))))
            .as("the writers are carriage only (R3): com.legend.result reads the plan's column facts and the typed"
                    + " batch -- executionplan, values, json, base, error, the Arrow framer -- and no compiler,"
                    + " lowering, sql, exec, resolver, setup, plan or server class")
            .check(CORE_PROD_CLASSES);
        // the edge's writers are carriage too (the P2 checkpoint audit's S4, 2026-11-16): legend-engine's tokens and
        // envelope over the same typed batch, reading what com.legend.result's writers read, and each other
        noClasses()
            .that().haveNameMatching("com\\.legend\\.edge\\.(PureV1Writer|TdsObjectsWriter|Presenter)(\\$.*)?")
            .should().dependOnClassesThat(com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage(
                    "com.legend..")
                    .and(com.tngtech.archunit.base.DescribedPredicate.not(com.tngtech.archunit.core.domain.JavaClass
                            .Predicates.resideInAnyPackage("com.legend.result..", "com.legend.executionplan..",
                                    "com.legend.values..", "com.legend.json..", "com.legend.base..",
                                    "com.legend.error..", "com.legend.arrowipc..")))
                    .and(com.tngtech.archunit.base.DescribedPredicate.not(com.tngtech.archunit.core.domain.JavaClass
                            .Predicates.belongToAnyOf(com.legend.edge.PureV1Writer.class,
                                    com.legend.edge.TdsObjectsWriter.class, com.legend.edge.Presenter.class))))
            .as("the edge's writers are carriage only (R3, S4): the plan's column facts and the typed batch, no planning"
                    + " or server class")
            .check(CORE_AND_EDGE_CLASSES);
    }

    /**
     * <strong>The runner is model-free (2026-10-09, docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §9, step 3).</strong>
     * What runs is the plan's own statement, reviewed when the plan was made: the runner, its parameter checks, its
     * sessions and the bulk load read the plan records, a connection's definition and {@code java.sql}, never the
     * compiler, the resolver, the lowering, the SQL tree or a dialect, the plan side's setup, or the legacy plan. (Since
     * D72, 2026-10-30, no class of {@code exec} does: {@code execReachesNoPlanning}, the wall.) One call is
     * the SQL typing owner's, and only one (2026-10-09, step 3's audit, S3): a Float value is bound as its literal is
     * typed (the numeric charter's Rule 1, {@code SqlTyping.floatDecimal}, the one owner the dialects spell a Float
     * literal by), which only its value decides, at run time; the SQL layer may depend on nothing outside itself, so
     * the rule's one home is there.
     */
    @Test
    void theRunnerIsModelFree() {
        // RowDecode (2026-10-18, the plan path program's step 6): the runner's typed-row decode, by the plan's columns;
        // since 2026-10-27 (the result boundary program's phase 3) in the plan side's result package, where a host's
        // rows are decoded by the same rule, and held model-free there too
        // BulkLoads went with DuckDB's Appender (A2, 2026-11-10)
        String runner = "com\\.legend\\.(exec\\.(PlanRunner|PlanParameters|PlanSessions)|result\\.RowDecode)"
                + "(\\$.*)?";
        noClasses()
            .that().haveNameMatching(runner)
            .should().dependOnClassesThat(com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage(
                    "com.legend.compiler..", "com.legend.resolver..", "com.legend.lowering..", "com.legend.sql..",
                    "com.legend.setup..", "com.legend.plan..", "com.legend.builtin..", "com.legend.parser..",
                    "com.legend.normalizer..")
                    .and(com.tngtech.archunit.base.DescribedPredicate.not(com.tngtech.archunit.core.domain.JavaClass
                            .Predicates.equivalentTo(com.legend.sql.SqlTyping.class))))
            .as("the plan runner reaches no compiler, lowering, SQL tree, dialect or plan side: it runs the plan's"
                    + " statement as the plan says")
            .check(CORE_PROD_CLASSES);
        runnerTypesNothing(runner).check(CORE_PROD_CLASSES);
    }

    /** The plan runner's one use of the SQL typing owner is a Float's binding, over the classes {@code runner} names:
     *  a call or a reference ({@link #invokesWhere}); {@link #theMethodRulesBiteAReference} names a planted class. */
    static com.tngtech.archunit.lang.ArchRule runnerTypesNothing(String runner) {
        return noClasses()
            .that().haveNameMatching(runner)
            .should().accessTargetWhere(invokesWhere("a SqlTyping method but floatDecimal",
                    a -> a.getTargetOwner().isEquivalentTo(com.legend.sql.SqlTyping.class)
                            && !a.getName().equals("floatDecimal")))
            .orShould().accessFieldWhere(com.tngtech.archunit.core.domain.JavaFieldAccess.Predicates.target(
                    com.tngtech.archunit.core.domain.properties.HasOwner.Predicates.With.owner(
                            com.tngtech.archunit.core.domain.JavaClass.Predicates.equivalentTo(
                                    com.legend.sql.SqlTyping.class))))
            .as("the plan runner's one use of the SQL typing owner is a Float's binding (Rule 1, floatDecimal)");
    }

    /** The packages an exec class may reach inside {@code com.legend}: exactly {@code //core:exec}'s dependency list
     *  (core/BUILD.bazel; tools/deps/core-layers.txt pins it) and exec itself -- the records (the plan, the model, the
     *  SQL tree, the values, the result boundary) and the switchboards (cache, diagnostics, error) beside base and
     *  json. Everything else of {@code com.legend} is planning or the driver side: the compiler, the resolver,
     *  lowering, the dialects ({@code com.legend.sql.dialect} is NOT {@code com.legend.sql}), setup, the plan side's
     *  database facts, the platform, the parser, the normalizer, the root, the judge, the generator, the server. An
     *  allowlist, not a blacklist of planning packages (the D72 audit): the two jars built against the whole of core
     *  ({@code duckdb_load}, {@code postgres_cells}) hold exec classes this rule judges too, and a blacklist left the
     *  root and the judge open to them. The model left the list with exec's model dependency (2026-11-08, the
     *  plan-as-data design's step 7a: exec opens a session from the plan's own connection description; the slice 2
     *  audit closed the class-level half). */
    private static final java.util.Set<String> EXEC_MAY_REACH = java.util.Set.of("com.legend.exec", "com.legend.base",
            "com.legend.json", "com.legend.cache", "com.legend.diagnostics", "com.legend.error",
            "com.legend.executionplan", "com.legend.result", "com.legend.sql", "com.legend.values");

    /* EXEC_PLANNING_REFERENCES, the ratchet of exec's reaches into planning (2026-10-09 to 2026-10-30): sixteen rows at
     * its widest, five after D71 (the judges and the probes out), none after D72 (the seam-and-wall program's B2: the
     * judges' column and row to judge, the driver's decode facts to the connector, the session source and the system
     * database to the driver, the wire table's compiler type a name in the plan's vocabulary). Deleted with the map
     * empty: the rule below is the wall. */

    /** {@code c}'s top-level class's name: a nested class's is its top-level class's, an array's its element's. */
    private static String topLevel(com.tngtech.archunit.core.domain.JavaClass c) {
        String name = c.getBaseComponentType().getName();
        int nested = name.indexOf('$');
        return nested < 0 ? name : name.substring(0, nested);
    }

    /**
     * <strong>THE WALL: the runtime reaches no planning library (D72, 2026-10-30, the seam-and-wall program's B2;
     * a shrink-only ratchet from 2026-10-09, docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §8, until its map emptied).</strong>
     * {@code exec} is a plan and a session to typed rows: every type and spelling fact it reads is the plan's
     * ({@code executionplan}), every driver fact its connector's. No class of it depends on the compiler, the
     * resolver, lowering, a dialect, the plan side's setup or database facts, the platform, the parser or the
     * normalizer; the build says the same (`//core:exec`'s deps, pinned by tools/deps/core-layers.txt), this rule
     * says it at the class level, where a reach through a type name the build would not list still shows.
     */
    /**
     * EXEC'S PLUG-INS ARE EXEC'S OWN (the deep audit, 2026-11-05): {@code ServiceLoader} joins a provider at run time with
     * no build dependency, so a provider outside {@code com.legend.exec} would reach past {@link #execReachesNoPlanning}
     * unseen. Every provider the classpath registers for an exec plug-in interface (a database's connector, its driver's
     * cells, its bulk load) is a class of {@code com.legend.exec}, and the rule above therefore covers it.
     */
    /** The test plan's extension codecs are the edge's (the plan-as-data design's step 8a, 2.7; the slice 2 audit,
     *  2026-11-08): a provider of {@code ExtensionCodec} outside {@code com.legend.edge} would put another library's
     *  records in the test plan. */
    @Test
    void extensionCodecsAreTheEdges() throws Exception {
        java.util.List<String> outside = new java.util.ArrayList<>();
        int providers = 0;
        java.util.Enumeration<java.net.URL> files = ArchitectureTest.class.getClassLoader()
                .getResources("META-INF/services/" + com.legend.testexecutionplan.ExtensionCodec.class.getName());
        while (files.hasMoreElements()) {
            java.net.URL file = files.nextElement();
            try (var in = file.openStream()) {
                for (String line : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split("\n")) {
                    String provider = line.replaceAll("#.*", "").trim();
                    if (provider.isEmpty()) {
                        continue;
                    }
                    providers++;
                    if (!provider.startsWith("com.legend.edge.") || provider.substring(16).contains(".")) {
                        outside.add(provider + " (" + file + ")");
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(providers > 0, "no extension codec on the classpath to check");
        org.junit.jupiter.api.Assertions.assertTrue(outside.isEmpty(),
                "an extension codec outside com.legend.edge (the test plan's extensions are the edge's): " + outside);
    }

    @Test
    void execPluginsAreExecClasses() throws Exception {
        java.util.List<String> outside = new java.util.ArrayList<>();
        int providers = 0;
        // the BulkLoad seam went with DuckDB's Appender (A2, 2026-11-10: the model's data is statements in the plan)
        for (Class<?> spi : java.util.List.of(com.legend.exec.DatabaseConnector.class,
                com.legend.exec.DriverCells.class)) {
            java.util.Enumeration<java.net.URL> files =
                    ArchitectureTest.class.getClassLoader().getResources("META-INF/services/" + spi.getName());
            while (files.hasMoreElements()) {
                java.net.URL file = files.nextElement();
                try (var in = file.openStream()) {
                    for (String line : new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8).split("\n")) {
                        String provider = line.replaceAll("#.*", "").trim();
                        if (provider.isEmpty()) {
                            continue;
                        }
                        providers++;
                        if (!provider.startsWith("com.legend.exec.") || provider.substring(16).contains(".")) {
                            outside.add(spi.getSimpleName() + " <- " + provider + " (" + file + ")");
                        }
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(providers > 0, "no exec plug-in provider on the classpath to check");
        org.junit.jupiter.api.Assertions.assertTrue(outside.isEmpty(),
                "an exec plug-in provider outside com.legend.exec (move it into exec): " + outside);
    }

    /**
     * <strong>THE PLAN/RUN SPLIT, HARD (the plan-as-data design's slice 5, docs/PLAN_AS_DATA_2026_11_07.md section 11,
     * 2026-11-09).</strong> Until slice 5 a report-mode test measured the crossings between the halves and pinned them,
     * shrink-only (278 at its last measure); the package split took them to zero, and these rules keep them there. R1:
     * the test's run ({@code com.legend.testexec}) reaches only the run's libraries and the plan's records -- an
     * allow-list, so a planning library added later is refused too.
     */
    @Test
    void theRunReachesNoPlanning() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes()
            .that().resideInAPackage("com.legend.testexec")
            .should().onlyDependOnClassesThat().resideInAnyPackage("java..", "com.legend.base..",
                    "com.legend.diagnostics", "com.legend.error", "com.legend.exec", "com.legend.executionplan",
                    "com.legend.json..", "com.legend.result..", "com.legend.sql", "com.legend.testexecutionplan",
                    "com.legend.testexec", "com.legend.values..")
            .as("R1, slice 5: the test's run reaches no planning library")
            .check(CORE_PROD_CLASSES);
    }

    /** R2 (slice 5, 2026-11-09): planning -- the test's planner, the product's planner, the generator's planning, the
     *  compiler, the middle end -- reaches no runtime class and not the door. */
    @Test
    void planningReachesNoRun() {
        noClasses()
            .that().resideInAnyPackage("com.legend.testplan..", "com.legend.planner..", "com.legend.testdatagen..",
                    "com.legend.compiler..", "com.legend.lowering..", "com.legend.resolver..")
            .should().dependOnClassesThat().resideInAnyPackage("com.legend.exec..", "com.legend.testexec..")
            .orShould().dependOnClassesThat().belongToAnyOf(com.legend.Execution.class, com.legend.TestExecution.class,
                    com.legend.ExecuteOptions.class)
            .as("R2, slice 5: planning reaches no runtime class and not the door")
            .check(CORE_PROD_CLASSES);
    }

    /** R3 (slice 5, 2026-11-09): only the test door ({@code com.legend.TestExecution}, its own library since the doors'
     *  split the same day) sees both halves -- no other class depends on both the test's planner and the test's run. */
    @Test
    void onlyTheDoorSeesBothHalves() {
        java.util.Set<String> both = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            boolean plans = false;
            boolean runs = false;
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                String pkg = d.getTargetClass().getBaseComponentType().getPackageName();
                plans |= pkg.equals("com.legend.testplan");
                runs |= pkg.equals("com.legend.testexec");
            }
            if (plans && runs && !topLevel(c).equals("com.legend.TestExecution")) {
                both.add(c.getName());
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(both.isEmpty(), "R3: a class other than the door depends on both"
                + " the test's planner and the test's run: " + both);
    }

    /** The planning libraries (R4, below): the compiler, the planners, the middle end, the generator's planning. */
    private static final java.util.List<String> PLANNING_PACKAGES = java.util.List.of("com.legend.compiler",
            "com.legend.planner", "com.legend.testplan", "com.legend.lowering", "com.legend.resolver",
            "com.legend.normalizer", "com.legend.testdatagen",
            // the rest of the plan side's libraries (the full audit, 2026-11-09: a class that renders or fills SQL and
            // runs it was unseen): the dialects, the setup, the databases, the plan's text, the platform, the parser,
            // the lexer, the built-ins, the protocol, the lineage, the validation
            "com.legend.sql.dialect", "com.legend.setup", "com.legend.database", "com.legend.plan",
            "com.legend.platform", "com.legend.parser", "com.legend.lexer", "com.legend.builtin",
            "com.legend.protocol", "com.legend.lineage", "com.legend.validation");

    /** The running libraries (R4): the runtime and the test's run. */
    private static final java.util.List<String> RUNNING_PACKAGES = java.util.List.of("com.legend.exec",
            "com.legend.testexec");

    /** The root's plan-side doors, planning's public entries. */
    private static final java.util.Set<String> PLAN_SIDE_DOORS = java.util.Set.of("com.legend.Compiler",
            "com.legend.TypedQuery", "com.legend.HeldModels");

    /** The two doors (the user's word of 2026-11-09, "split the door"): the product's and the test body's. */
    private static final java.util.Set<String> DOORS = java.util.Set.of("com.legend.Execution",
            "com.legend.TestExecution");

    /** What a caller above the doors may name of planning (R4): its entries -- the plan-side doors -- and the types
     *  they hand out (the compiled model, a program's facts) and take (the test planner's options). */
    private static final java.util.Set<String> PLANNING_API = java.util.Set.of("com.legend.Compiler",
            "com.legend.TypedQuery", "com.legend.HeldModels", "com.legend.compiler.element.ModelContext",
            "com.legend.compiler.element.PureModelContext", "com.legend.testplan.ProgramFacts",
            "com.legend.testplan.PlanningOptions", "com.legend.platform.Feature",
            // lite's own planning options beside the engine's flags (PlanOption: the tests' deterministic as-of), a
            // planning input as Feature is (the timeseries branch's, S156; added at main's merge (#92), 2026-11-09)
            "com.legend.platform.PlanOption");

    /** Planning's INPUT a caller builds and hands the compiler (R4): the parsed program, Pure's protocol values (a test
     *  runner composes a test body's call; the full audit's widening of R4 to every planning library, 2026-11-09). */
    private static final String PLANNING_INPUT_PACKAGE = "com.legend.protocol.";

    /** What a caller above the doors may name of running (R4): a session and where one comes from (the resource the
     *  caller owns and hands a door), and the types a door's run takes from it (the referee; the answer's output is the
     *  result library's, a record type: 2026-11-09). */
    private static final java.util.Set<String> RUN_API = java.util.Set.of("com.legend.exec.Sessions",
            // the run hook in the referee's slot (census C2, 2026-11-17: the referee's slot retyped, the orchestrator's P2)
            "com.legend.exec.SessionSource", "com.legend.testexec.EdgeRun", "com.legend.testexec.NoEdgeRun");

    /**
     * WHAT A RUN TAKES FROM ITS CALLER IS DATA (2026-11-09, the user's question "why do we have any callbacks, esp
     * dangerous ones that can break our tenet?"): every parameter of a run's entry ({@link #RUN_ENTRY_CLASSES}: the
     * product's run and the test's, which every door's run half calls) and every record component inside one, is a
     * value (a record, an enum, a final
     * class, a collection of them) or a SEALED interface whose variants exec interprets (where the run's sessions come
     * from, where its answer goes), or one of the named receivers and resources ({@link #CALLER_INTERFACES}): an
     * output-only receiver of the answer or the verdicts, the edge's referee, the host's connection. No function type
     * crosses: until this day the run called a caller's factory with the plan, and a caller's function to choose each
     * statement's session -- the caller's code deciding inside the run. (Planning's inputs are not a run's: the test
     * door's planning options carry a resource resolver, a function the planner calls for a CSV load's path -- D3,
     * which the user moved into the data-in-the-plan design session, 2026-11-09.)
     */
    @Test
    void aRunTakesDataSealedSourcesAndNamedReceiversAlone() {
        java.util.Set<String> violations = new java.util.TreeSet<>();
        for (Class<?> entry : RUN_ENTRY_CLASSES) {
            for (java.lang.reflect.Method m : entry.getDeclaredMethods()) {
                if (!java.lang.reflect.Modifier.isPublic(m.getModifiers()) || m.isSynthetic()) {
                    continue;
                }
                for (java.lang.reflect.Type t : m.getGenericParameterTypes()) {
                    takesData(t, entry.getSimpleName() + "#" + m.getName(), new java.util.HashSet<>(), violations);
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(violations.isEmpty(),
                "a run takes code from its caller (make it data: a record, or a sealed set exec interprets):\n  "
                        + String.join("\n  ", violations));
    }

    /** The classes whose public methods are a run's entries: the product's run and the test's (each door's run call is
     *  one of them: {@code theDoorsOnlyCompose}). */
    private static final java.util.List<Class<?>> RUN_ENTRY_CLASSES = java.util.List.of(
            com.legend.exec.ProductRun.class, com.legend.testexec.TestRunner.class);

    /** The open types a run may take, each named for what it is: receivers that decide nothing the run does (the
     *  answer's rows, the verdicts: {@code theListenerIsOutputOnly}; the stream an answer is written to), the edge's
     *  extension point, referee and data marker (the compatibility mode's, G5: every {@code Extension} is a record,
     *  {@code PlanTypesAreDataTest}), the host's connection (a resource, as a data source is), and a session, which exec
     *  alone makes ({@code onlyTheSeamMakesSessions}). */
    private static final java.util.Set<Class<?>> CALLER_INTERFACES = java.util.Set.of(
            com.legend.result.ResultSink.class, com.legend.testexecutionplan.AssertListener.class,
            java.io.Writer.class, java.io.OutputStream.class,
            // EdgeRun: the referee's slot retyped (census C2, 2026-11-17: the referee's slot retyped, the orchestrator's P2)
            com.legend.testexecutionplan.Edge.class, com.legend.testexec.EdgeRun.class,
            com.legend.testexecutionplan.Extension.class, com.legend.exec.Sessions.Opener.class,
            com.legend.exec.Sessions.Session.class);

    private static void takesData(java.lang.reflect.Type t, String where, java.util.Set<Class<?>> seen,
            java.util.Set<String> violations) {
        if (t instanceof java.lang.reflect.ParameterizedType p) {
            takesData(p.getRawType(), where, seen, violations);
            for (java.lang.reflect.Type a : p.getActualTypeArguments()) {
                takesData(a, where, seen, violations);
            }
            return;
        }
        if (t instanceof java.lang.reflect.WildcardType w) {
            for (java.lang.reflect.Type b : w.getUpperBounds()) {
                takesData(b, where, seen, violations);
            }
            return;
        }
        if (t instanceof java.lang.reflect.TypeVariable<?> v) {
            violations.add(where + " takes a type variable, " + v.getName() + " (name the type)");
            return;
        }
        if (!(t instanceof Class<?> c) || !seen.add(c)) {
            return;
        }
        if (c.isArray()) {
            takesData(c.getComponentType(), where, seen, violations);
            return;
        }
        // (a file's path is a value, though the JDK declares it an interface; Object is a bound parameter's value; the
        // JDK's numbers and times are values, though BigDecimal and BigInteger are not declared final)
        if (c.isPrimitive() || c.isEnum() || c == String.class || c == Object.class || c == java.nio.file.Path.class
                || c.getName().startsWith("java.math.") || c.getName().startsWith("java.time.")
                || CALLER_INTERFACES.contains(c)) {
            return;
        }
        if (c.getName().startsWith("java.util.function.")) {
            violations.add(where + " takes a function, " + c.getName());
            return;
        }
        if (c == java.util.List.class || c == java.util.Map.class || c == java.util.Set.class
                || c == java.util.Collection.class) {
            return;
        }
        if (c.isInterface() && !c.isSealed()) {
            violations.add(where + " takes an open interface, " + c.getName());
            return;
        }
        if (c.isSealed()) {
            for (Class<?> v : c.getPermittedSubclasses()) {
                takesData(v, where, seen, violations);
            }
            return;
        }
        if (c.isRecord()) {
            for (java.lang.reflect.RecordComponent rc : c.getRecordComponents()) {
                takesData(rc.getGenericType(), where, seen, violations);
            }
            return;
        }
        // a final class (a typed query, a plan) is the product's own value, its fields its own; an open class is the
        // caller's code by subclass (the follow-up audit, 2026-11-09: the guard passed every class until then)
        if (!java.lang.reflect.Modifier.isFinal(c.getModifiers())) {
            violations.add(where + " takes an open class, " + c.getName());
        }
    }

    private static boolean inAnyPackage(String pkg, java.util.List<String> packages) {
        for (String p : packages) {
            if (pkg.equals(p) || pkg.startsWith(p + ".")) {
                return true;
            }
        }
        return false;
    }

    /**
     * R4, ONLY THE DOORS COMPOSE (slice 5, the user's word of 2026-11-09: "callers compile and call a door, nothing
     * else"): a class outside the planning and running libraries that reaches both -- the server, the test runners,
     * the doors' options -- names only planning's public entries and the types they hand out ({@link #PLANNING_API})
     * and only the session it owns and the run's parameter types ({@link #RUN_API}). The work of putting a plan and a
     * run together is a door's ({@link #DOORS}); no third place plans with the planner's machinery and runs with the
     * runtime's. Hard, no register: at its first measure (2026-11-09) three classes reached both, each through these
     * types alone.
     */
    @Test
    void onlyTheDoorsCompose() {
        java.util.Set<String> composers = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            String top = topLevel(c);
            if (inAnyPackage(c.getPackageName(), PLANNING_PACKAGES) || inAnyPackage(c.getPackageName(), RUNNING_PACKAGES)
                    || DOORS.contains(top) || PLAN_SIDE_DOORS.contains(top)) {
                continue;
            }
            java.util.Set<String> plans = new java.util.TreeSet<>();
            java.util.Set<String> runs = new java.util.TreeSet<>();
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                com.tngtech.archunit.core.domain.JavaClass t = d.getTargetClass().getBaseComponentType();
                String target = topLevel(t);
                if (inAnyPackage(t.getPackageName(), PLANNING_PACKAGES) || PLAN_SIDE_DOORS.contains(target)) {
                    plans.add(target);
                }
                if (inAnyPackage(t.getPackageName(), RUNNING_PACKAGES)) {
                    runs.add(target);
                }
            }
            if (plans.isEmpty() || runs.isEmpty()) {
                continue;
            }
            plans.removeAll(PLANNING_API);
            plans.removeIf(t -> t.startsWith(PLANNING_INPUT_PACKAGE));
            runs.removeAll(RUN_API);
            if (!plans.isEmpty() || !runs.isEmpty()) {
                composers.add(top + " reaches planning " + plans + " and running " + runs);
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(composers.isEmpty(), "R4: a class other than the doors plans with"
                + " the planner's machinery and runs with the runtime's (call a door): " + composers);
    }

    /** The calls a door may make (the doors' shape, below): planning's entries, the runs' entries, and the test door's
     *  options' accessors -- {@code stores} since 2026-11-09 (docs/DATA_IN_THE_PLAN_2026_11_09.md L1: the data stores a
     *  run's loads resolve through, a run input as the system connections are; the resolver function planning called
     *  until then is deleted). */
    private static final java.util.Set<String> DOOR_PLANNING_CALLS = java.util.Set.of(
            "com.legend.Compiler#compileModel", "com.legend.Compiler#query", "com.legend.TypedQuery#executionPlan",
            "com.legend.TypedQuery#projectPlan",
            "com.legend.testplan.TestPlanner#plan",
            // a test body's facts, data (C5-J item 2, 2026-11-15): the test door's facts method is one planning call
            // and no run
            "com.legend.testplan.TestPlanner#facts",
            "com.legend.ExecuteOptions#planning", "com.legend.ExecuteOptions#edge",
            // (com.legend.ExecuteOptions#systemConnections gone 2026-11-11, B4: every statement reading the system
            // metamodel store runs on the process's in-process catalog; the host's system connections deleted)
            "com.legend.ExecuteOptions#stores");

    /** The one value a door makes (2026-11-12, the user's ruling "Do the exec id as part of C"; the C4 exec-id item):
     *  its execution's id, minted once per method and passed into the run -- exec makes none
     *  ({@link #execMakesNoValueOfItsOwn}). */
    /** A door's one mint: its run's id (2026-11-12, the user's ruling: one execution id per plan run, a test body's as
     *  a product query's -- the test door's mint of one id per execute(), ExecutionIds.minted, went with it). */
    private static final java.util.Set<String> DOOR_MINT_CALLS = java.util.Set.of("java.util.UUID#randomUUID");

    private static final java.util.Set<String> DOOR_RUN_CALLS = java.util.Set.of("com.legend.exec.ProductRun#run",
            "com.legend.exec.ProductRun#onProjectDatabases", "com.legend.testexec.TestRunner#run",
            "com.legend.testexec.TestRunner#runOpening");

    /**
     * THE DOORS ONLY COMPOSE (the user's question of 2026-11-09: "something that enforces that this should only call
     * one line to call planner and one line to call executor and that's all it can do"): a door holds no state (no
     * field, no nested class) and each of its methods calls only planning's entries ({@link #DOOR_PLANNING_CALLS}),
     * the runs' entries ({@link #DOOR_RUN_CALLS}) and its own overloads; it calls at most one run -- a run entry or an
     * overload. It reads no field but an enum's constant, or a statement label's ({@code exec.StatementOrigin}: a record
     * holding a name, its constants of its own type as an enum's are, since step 9's S8, 2026-11-30, which opened the
     * closed enum it was). Its source is one statement per method, with no branch, loop,
     * lambda or {@code new} ({@code JavaEvalLedgerTest.theDoorsHoldNoLogic}: the bytecode shows neither a branch nor
     * which call comes first in one expression) -- so the run is the statement's outermost call, its plan an argument. A line cap would only measure it; this says what it may do.
     * Since 2026-11-12 (the exec-id item, C4) a method may also mint ONCE ({@link #DOOR_MINT_CALLS}): the run's id --
     * the door is where an execution starts, so its id is made there and nowhere in exec.
     */
    /**
     * THE WALKER'S CALLBACKS ARE THE TEST RUN'S (step 9's S8 audit, F1, 2026-11-30): the program runner is exec's one
     * walker since S8 folded {@code //core:exec_program} into {@code //core:exec}, so the build no longer keeps a product
     * caller off its callback API ({@code ProgramRunner.run}, {@code Callbacks}, {@code Callback}, {@code OpenProgram},
     * {@code ProgramSink}): this rule does. A product plan of several steps reaches the walker through
     * {@code PlanRunner}'s Sequence arm alone (the package-private {@code ProgramRunner.sequence}); only exec and the
     * test's run name it.
     */
    @Test
    void theWalkersCallbacksAreReachedByExecAndTheTestsRunAlone() {
        noClasses()
            .that().resideOutsideOfPackages("com.legend.exec..", "com.legend.testexec..")
            .should().dependOnClassesThat().haveNameMatching("com\\.legend\\.exec\\.ProgramRunner(\\$.*)?")
            .as("THE WALKER'S CALLBACKS: only exec and the test's run (testexec) reach exec.ProgramRunner; a product"
              + " plan of several steps is walked through PlanRunner's Sequence arm")
            .check(CORE_PROD_CLASSES);
    }

    @Test
    void theDoorsOnlyCompose() {
        java.util.List<String> found = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            String top = topLevel(c);
            if (!DOORS.contains(top)) {
                continue;
            }
            if (!c.getName().equals(top)) {
                found.add("a nested class " + c.getName());
                continue;
            }
            for (com.tngtech.archunit.core.domain.JavaField f : c.getFields()) {
                found.add("a field " + f.getFullName());
            }
            for (com.tngtech.archunit.core.domain.JavaCodeUnit u : c.getCodeUnits()) {
                if (u.isConstructor() || u.getName().equals("<clinit>")) {
                    continue;
                }
                int runs = 0;
                int mints = 0;
                for (com.tngtech.archunit.core.domain.JavaCall<?> call : u.getCallsFromSelf()) {
                    String target = call.getTargetOwner().getName() + "#" + call.getName();
                    if (DOOR_RUN_CALLS.contains(target) || call.getTargetOwner().getName().equals(top)) {
                        runs++;
                    } else if (DOOR_MINT_CALLS.contains(target)) {
                        mints++;
                    } else if (!DOOR_PLANNING_CALLS.contains(target)) {
                        found.add(u.getFullName() + " calls " + target);
                    }
                }
                if (runs > 1) {
                    found.add(u.getFullName() + " runs " + runs + " times");
                }
                if (mints > 1) {
                    found.add(u.getFullName() + " mints " + mints + " execution ids: one run, one id");
                }
                if (!u.getMethodReferencesFromSelf().isEmpty() || !u.getConstructorReferencesFromSelf().isEmpty()) {
                    found.add(u.getFullName() + " makes a method reference");
                }
                for (com.tngtech.archunit.core.domain.JavaFieldAccess a : u.getFieldAccesses()) {
                    com.tngtech.archunit.core.domain.JavaClass owner = a.getTarget().getOwner();
                    // a constant of its own type: an enum's, or a statement label's (step 9's S8, 2026-11-30: the
                    // labels' type is a record since, so the doors' two labels, SEED and OTHER, read as its constants)
                    boolean label = owner.getName().equals("com.legend.exec.StatementOrigin")
                            && a.getTarget().resolveMember().map(f -> f.getModifiers().containsAll(java.util.Set.of(
                                    com.tngtech.archunit.core.domain.JavaModifier.STATIC,
                                    com.tngtech.archunit.core.domain.JavaModifier.FINAL))).orElse(false);
                    if (!(owner.isEnum() || label) || !a.getTarget().getRawType().equals(owner)) {
                        found.add(u.getFullName() + " reads " + a.getTarget().getFullName());
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(found.isEmpty(), "a door does more than compose a plan and a run: "
                + found);
    }

    /** No product class reaches the compatibility edge (slice 5's spec, 2026-11-09): the edge depends on the product,
     *  never the reverse (G5); its codecs reach the test plan through the extension point's service file alone. The
     *  build's twin is {@code tools/deps/core-layers.txt} (no product library lists {@code edge}). */
    @Test
    void noProductClassReachesTheEdge() {
        PRODUCT_REACHES_NO_EDGE.check(CORE_PROD_CLASSES);
    }

    /** G5 (rule E2 of docs/GOALS_OF_RECORD_2026_11_07.md §2): the edge depends on the product, never the reverse. */
    private static final com.tngtech.archunit.lang.ArchRule PRODUCT_REACHES_NO_EDGE = noClasses()
            .that().resideOutsideOfPackage("com.legend.edge..")
            .should().dependOnClassesThat().resideInAPackage("com.legend.edge..")
            .as("G5: the edge depends on the product, never the reverse");

    /**
     * THE SPELLING HOOK'S DIALECTS (phase D's D1.0, guard (a), 2026-11-12): a dialect is a class of the product's dialect
     * package or of the edge (its {@code PureText}, the product's dialects subclassed to spell upstream's text) -- no
     * other product class writes SQL as a dialect, so no compatibility spelling hides in one. Held over the hosts' doors
     * as {@link #hostDoorRules}' row {@code dialectsAreTheProductsOrTheEdges}; {@link #theDialectRuleBitesAPlantedDialect}
     * shows it bites.
     */
    static final com.tngtech.archunit.lang.ArchRule DIALECTS_ARE_THE_PRODUCTS_OR_THE_EDGES = classes()
            .that().areAssignableTo(com.legend.sql.dialect.SqlDialect.class)
            .should().resideInAnyPackage("com.legend.sql.dialect..", "com.legend.edge..")
            .as("a dialect is the product's (sql.dialect) or the edge's (PureText)");

    /** The dialect rule fails on a dialect outside both ({@code planner.PlantedDialect}, a test class planted for this
     *  alone): a violation, never the empty selection's failure (the C.5 review's NOTE, 2026-11-17). */
    @Test
    void theDialectRuleBitesAPlantedDialect() {
        bites(DIALECTS_ARE_THE_PRODUCTS_OR_THE_EDGES, com.legend.planner.PlantedDialect.class);
    }

    /**
     * ONLY THE EDGE IMPLEMENTS A STYLE'S FACET (the terminal-hook criteria, the orchestrator's ruling relayed to E-SQL,
     * 2026-11-17): every kind of the closed list ({@code edge.PlanStyleFacets.KINDS}: {@code planner.UpstreamPlans},
     * {@code testplan.EngineTestText}) is a product hook whose types are the product's, which the product's style refuses
     * by name ({@code PlanStyle.PRODUCT.facet}, pinned by {@code EdgeSpellingHookTest}), and which only
     * {@code com.legend.edge} implements -- this rule, held over the hosts' doors as {@link #hostDoorRules}' rows
     * {@code onlyTheEdgeImplementsAStylesFacet <kind>}. {@link #theFacetRuleBitesAPlantedImplementer} shows it bites.
     */
    static com.tngtech.archunit.lang.ArchRule facetImplementersAreTheEdges(Class<?> kind) {
        return classes().that().areAssignableTo(kind).and().areNotInterfaces()
                .should().resideInAnyPackage("com.legend.edge..")
                .as("a plan style's facet " + kind.getSimpleName() + " is implemented by the compatibility edge alone");
    }

    /** The facet rule fails on an implementer outside the edge ({@code planner.PlantedDialect.Facet}, a test class
     *  planted for this alone). */
    @Test
    void theFacetRuleBitesAPlantedImplementer() {
        bites(facetImplementersAreTheEdges(com.legend.planner.UpstreamPlans.class),
                com.legend.planner.PlantedDialect.Facet.class);
    }

    /**
     * ONLY THE EDGE SPELLS A PLAN UPSTREAM'S WAY (phase D's D1.0, guard (b), 2026-11-12): the doors that take a
     * {@link com.legend.database.PlanStyle} -- {@code TypedQuery.executionPlan}/{@code projectPlan},
     * {@code Execution.run}/{@code runOnProjectDatabases}, {@code ExecuteOptions}/{@code PlanningOptions.withDialects}
     * -- are called from the edge alone (the harnesses outside core call them too; they are not product). The product's
     * doors plan with the product's dialects ({@code com.legend.database.PlanStyle.PRODUCT}) and nothing in the product picks another
     * source; {@code ExecuteOptions.withDialects} hands its argument to the planning half's. A lambda passed as a source
     * is a call's argument, never a call of these: the rule pins the callers. Held over the hosts' doors as
     * {@link #hostDoorRules}' row {@code onlyTheEdgeCallsTheSpellingDoors};
     * {@link #theSpellingDoorRuleBitesAPlantedCaller} shows it bites.
     */
    private static final java.util.Set<String> SPELLING_DOOR_OWNERS = java.util.Set.of("com.legend.TypedQuery",
            "com.legend.Execution", "com.legend.ExecuteOptions", "com.legend.testplan.PlanningOptions");

    static final com.tngtech.archunit.lang.ArchRule ONLY_THE_EDGE_CALLS_THE_SPELLING_DOORS = noClasses()
            .that().resideOutsideOfPackage("com.legend.edge..")
            // the doors' own overloads hand the source on, one door to the next (ExecuteOptions to the planning half's)
            .and().doNotHaveFullyQualifiedName("com.legend.ExecuteOptions")
            .and().doNotHaveFullyQualifiedName("com.legend.TypedQuery")
            .and().doNotHaveFullyQualifiedName("com.legend.Execution")
            // (LiteV1Api's exemption, 2026-11-15's M2, went 2026-11-16 with the P2 checkpoint audit's S3: its host plan
            // halves moved to the edge's HostAnswers, so it calls no door taking a style)
            .should().callMethodWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaMethodCall>("a door taking a PlanStyle") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaMethodCall call) {
                    return SPELLING_DOOR_OWNERS.contains(call.getTargetOwner().getFullName())
                            && call.getTarget().getRawParameterTypes().stream().anyMatch(
                                    t -> t.isEquivalentTo(com.legend.database.PlanStyle.class));
                }
            })
            .as("only the edge spells a plan upstream's way: the doors taking a PlanStyle are the edge's to call");

    /** The spelling-door rule fails on a product class calling such a door ({@code planner.PlantedDialect.Spells}, a
     *  test class planted for this alone). */
    @Test
    void theSpellingDoorRuleBitesAPlantedCaller() {
        bites(ONLY_THE_EDGE_CALLS_THE_SPELLING_DOORS, com.legend.planner.PlantedDialect.Spells.class);
    }

    /** {@link #noProductClassReachesTheEdge} fails on a product class that names an edge type
     *  ({@code planner.PlantedEdgeReach}, a test class planted for this alone; phase D step 1, 2026-11-12). */
    @Test
    void theEdgeRuleBitesAPlantedProductClass() {
        bites(PRODUCT_REACHES_NO_EDGE, com.legend.planner.PlantedEdgeReach.class);
    }

    /** No thread-scoped state (the user's ruling of 2026-11-09, "remove all thread local"): every value a step needs is
     *  handed to it. The one exception is base's {@code RunScope}, the run-time proof of the split the goals name
     *  (G4: "proven at run time (RunScope) and at compile time (ArchUnit)") -- a guard, never a channel. */
    @Test
    void noThreadLocalState() {
        // any thread-scoped holder, a subclass of ThreadLocal or a ScopedValue included (the full audit, 2026-11-09:
        // the rule matched ThreadLocal's raw type alone)
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noFields()
            .that().areDeclaredInClassesThat().doNotBelongToAnyOf(com.legend.base.RunScope.class)
            .should().haveRawType(com.tngtech.archunit.core.domain.JavaClass.Predicates.assignableTo(ThreadLocal.class))
            .orShould().haveRawType("java.lang.ScopedValue")
            .as("no thread-local state but the run-time wall's (RunScope)")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>NO COMPILED MODEL REACHES THE RUN (the plan-as-data design's slice 3, docs/PLAN_AS_DATA_2026_11_07.md
     * §11, 2026-11-08; a ratchet, ZERO AT SLICE 4).</strong> The run reads its plan and the database's rows, never the
     * model it was planned over: no code unit the run REACHES ({@link #reachable} from {@link #RUN_ENTRIES}: by calls,
     * a virtual call reaching every override, a lambda's calls its enclosing unit's) takes a {@code ModelContext} or a
     * {@code TypedQuery}, calls a method that takes, returns or belongs to one, or reads a field of either type.
     * Reachability, not a list of run classes (the slice 3 invariant audit, 2026-11-08: the first version scanned named
     * classes and methods and missed the run methods of the classes not yet split). Holes 1, 2 and 7 closed it (slice 4,
     * 2026-11-09): {@link #MODEL_SITES} is empty and the guard hard.
     */
    @Test
    void noCompiledModelReachesTheRun() {
        java.util.Set<String> modelTypes = java.util.Set.of("com.legend.compiler.element.ModelContext",
                "com.legend.TypedQuery");
        java.util.Set<String> sites = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaCodeUnit u : reachable(RUN_ENTRIES)) {
            String at = u.getOwner().getName() + "#" + u.getName();
            for (com.tngtech.archunit.core.domain.JavaClass p : u.getRawParameterTypes()) {
                if (modelTypes.contains(p.getName())) {
                    sites.add("takes " + at + "(" + p.getSimpleName() + ")");
                }
            }
            for (var t : targetsOf(u)) {
                boolean returns = t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodCallTarget m
                        && modelTypes.contains(m.getRawReturnType().getName())
                        || t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodReferenceTarget r
                        && modelTypes.contains(r.getRawReturnType().getName());
                if (returns || modelTypes.contains(t.getOwner().getName()) || t.getRawParameterTypes().stream()
                        .anyMatch(p -> modelTypes.contains(p.getName()))) {
                    sites.add("calls " + at + " -> " + t.getOwner().getName() + "#" + t.getName());
                }
            }
            for (com.tngtech.archunit.core.domain.JavaFieldAccess f : u.getFieldAccesses()) {
                if (modelTypes.contains(f.getTarget().getRawType().getName())) {
                    sites.add("reads " + at + " -> " + f.getTarget().getFullName());
                }
            }
        }
        java.util.Set<String> grew = new java.util.TreeSet<>(sites);
        grew.removeAll(MODEL_SITES);
        java.util.Set<String> gone = new java.util.TreeSet<>(MODEL_SITES);
        gone.removeAll(sites);
        org.junit.jupiter.api.Assertions.assertTrue(grew.isEmpty(), "a compiled model reaches the run at a NEW site"
                + " (carry the fact in the plan's records): " + grew);
        org.junit.jupiter.api.Assertions.assertTrue(gone.isEmpty(), "a site is gone: shrink MODEL_SITES, dated: " + gone);
    }

    /** Where the run begins: the router's run half, the door's, and the session sources a door opens the run's
     *  session from (hole 7: each is handed the model) -- the contract's method and its implementations, the caller's
     *  own session's ({@code Source.given}) and the server's ({@code ConnectionResolver.open}): the contract is
     *  implemented by lambdas and method references, which no call site expands (the slice 3 follow-up audit,
     *  2026-11-08). */
    private static final java.util.Set<String> RUN_ENTRIES = java.util.Set.of("com.legend.testexec.TestRunner#run",
            // slice 5, 2026-11-09: the doors are thin -- the runs' own entries, and the session sources, are the run's
            "com.legend.testexec.TestRunner#runOpening", "com.legend.exec.ProductRun#run",
            "com.legend.exec.ProductRun#onProjectDatabases", "com.legend.exec.SessionSource#open",
            "com.legend.exec.SessionSource#given",
            "com.legend.exec.PlanSessions#projectDatabase");

    /** Where planning begins: the router's planning halves and the doors'. */
    // TestPlanner#planned, #planAhead and TestExecution#planProgram left 2026-11-10 with the on-demand fixtures they
    // planned (census M9)
    // TestExecution#facts joined 2026-11-15 (C5-J item 2): a test body's facts, stated by the test planner
    private static final java.util.Set<String> PLANNING_ENTRIES = java.util.Set.of("com.legend.testplan.TestPlanner#plan",
            "com.legend.TestExecution#planBody", "com.legend.TestExecution#facts");

    /** Every code unit of the product reached from {@code entries} ({@code Class#method}, every overload) by calls and
     *  by method references (a reference is a call made later: the slice 3 follow-up audit, 2026-11-08): a target's
     *  resolved unit, and -- the call being virtual -- every override among the product's classes; a lambda's calls
     *  count as its enclosing unit's (ArchUnit's reading). Only the product's own code is followed. */
    private static java.util.Set<com.tngtech.archunit.core.domain.JavaCodeUnit> reachable(java.util.Set<String> entries) {
        java.util.Map<String, java.util.List<com.tngtech.archunit.core.domain.JavaMethod>> bySignature =
                new java.util.HashMap<>();
        java.util.Set<com.tngtech.archunit.core.domain.JavaCodeUnit> seen = new java.util.LinkedHashSet<>();
        java.util.ArrayDeque<com.tngtech.archunit.core.domain.JavaCodeUnit> todo = new java.util.ArrayDeque<>();
        java.util.Set<String> found = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            for (com.tngtech.archunit.core.domain.JavaMethod m : c.getMethods()) {
                bySignature.computeIfAbsent(signature(m.getName(), m.getRawParameterTypes()),
                        k -> new java.util.ArrayList<>()).add(m);
            }
            for (com.tngtech.archunit.core.domain.JavaCodeUnit u : c.getCodeUnits()) {
                if (entries.contains(c.getName() + "#" + u.getName())) {
                    found.add(c.getName() + "#" + u.getName());
                    if (seen.add(u)) {
                        todo.add(u);
                    }
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(entries), found,
                "an entry the reachability walk was given is no code unit of the product");
        while (!todo.isEmpty()) {
            com.tngtech.archunit.core.domain.JavaCodeUnit u = todo.poll();
            for (var t : targetsOf(u)) {
                if (!t.getOwner().getName().startsWith("com.legend.")
                        && !t.getOwner().getPackageName().equals("com.legend")) {
                    continue;
                }
                java.util.List<com.tngtech.archunit.core.domain.JavaCodeUnit> next = new java.util.ArrayList<>();
                t.resolveMember().ifPresent(next::add);
                if (t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodCallTarget
                        || t instanceof com.tngtech.archunit.core.domain.AccessTarget.MethodReferenceTarget) {
                    for (com.tngtech.archunit.core.domain.JavaMethod m : bySignature.getOrDefault(
                            signature(t.getName(), t.getRawParameterTypes()), java.util.List.of())) {
                        if (m.getOwner().isAssignableTo(t.getOwner().getName())) {
                            next.add(m);
                        }
                    }
                }
                for (com.tngtech.archunit.core.domain.JavaCodeUnit n : next) {
                    if (seen.add(n)) {
                        todo.add(n);
                    }
                }
            }
        }
        return seen;
    }

    /** What {@code u} calls or references (a method reference is a call made later). */
    private static java.util.List<com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget> targetsOf(
            com.tngtech.archunit.core.domain.JavaCodeUnit u) {
        java.util.List<com.tngtech.archunit.core.domain.AccessTarget.CodeUnitAccessTarget> targets =
                new java.util.ArrayList<>();
        u.getCallsFromSelf().forEach(c -> targets.add(c.getTarget()));
        u.getCodeUnitReferencesFromSelf().forEach(r -> targets.add(r.getTarget()));
        return targets;
    }

    private static String signature(String name, java.util.List<com.tngtech.archunit.core.domain.JavaClass> params) {
        StringBuilder b = new StringBuilder(name).append('(');
        for (com.tngtech.archunit.core.domain.JavaClass p : params) {
            b.append(p.getName()).append(',');
        }
        return b.append(')').toString();
    }

    /** {@link #noCompiledModelReachesTheRun}'s sites (the reachability measure, 2026-11-08, the slice 3 invariant
     *  audit's fix): AT ZERO since slice 4, the guard hard -- a new site is a defect, carried as the plan's data. */
    private static final java.util.Set<String> MODEL_SITES = java.util.Set.of(
            // (gone 2026-11-08, hole 7 v1, the user's go: the server's session opened from the plan's target alone --
            // the project database's identity and its Data fill planned into the target (ExecutionPlan.Project), the
            // runner's PlanSessions.projectDatabase finding or making it; ConnectionResolver's keys and fill deleted,
            // and the session contract takes no model: 25 sites)
            // (gone 2026-11-08, slice 4's hole 1: the appeal is decided from the plan's data -- the enumerations the
            // referee decodes planned into Appeal.Rows.enums, the referee's SPI handed them, never the model: decideAppeal
            // and rowsLegNow take no model, and verify and verifyPlan take Appeal.Enums -- nine sites)
            // (gone 2026-11-09, slice 4's hole 2: the system database found by the plan's own target -- its engine and
            // the graph's store key, Database.System.graphKey -- one current session per engine in SystemDatabase,
            // replaced when another graph's key comes; SystemDatabase.of(ctx) deleted, and runBody and com.legend.testexec.TestRunner.run
            // take no model: the last six sites)
            );

    /**
     * <strong>THE RUN RE-READS NO RULE (the plan-as-data design's slice 3, hole 8, 2026-11-08; hard).</strong> The plan
     * carries the rules it was planned under -- each verdict step's judging rules, its judge, its features; nothing the
     * run reaches asks the caller's options for them again ({@code ExecuteOptions}' judging rules, judge mode, features
     * or resources). The slice 3 invariant audit: hole 8's code held, and nothing kept it.
     */
    @Test
    void theRunRereadsNoRule() {
        // engineCompat too: the judging rules are derived from it (the slice 3 follow-up audit, 2026-11-08)
        java.util.Set<String> planningFacts = java.util.Set.of("judgeMode", "features", "resources",
                "engineCompat");
        java.util.Set<String> reads = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaCodeUnit u : reachable(RUN_ENTRIES)) {
            for (var t : targetsOf(u)) {
                if (t.getOwner().getName().equals("com.legend.ExecuteOptions") && planningFacts.contains(t.getName())) {
                    reads.add(u.getOwner().getName() + "#" + u.getName() + " -> ExecuteOptions#" + t.getName());
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(reads.isEmpty(), "the run asks the caller's options for a fact the"
                + " plan carries (read it from the plan): " + reads);
    }

    /**
     * <strong>THE LISTENER IS OUTPUT ONLY, AND PLANNING TELLS NO ONE (the plan-as-data design's slice 3, holes 4 and 5,
     * 2026-11-08; hard).</strong> The run tells the caller's {@code AssertListener} what happened and asks it for
     * nothing: its methods are exactly the four reports, each void, each taking texts and flags alone (a pinned set:
     * the slice 3 invariant audit found the first version would have let the deleted {@code beforeRun} back in). And
     * planning tells no one anything: no code unit planning REACHES ({@link #reachable} from
     * {@link #PLANNING_ENTRIES}) calls the listener, the held appeals' thread-local listener or hold, the engine-text
     * arms' decline reporters, the edge's run half (a ledger written), the referee, or the verdict census's outcome
     * counters (a verdict's outcome is counted at its turn in the run); no planning entry takes a listener or a
     * referee, and no planning environment holds one. FIVE TELLS STAND (measured 2026-11-18, pinned exactly as
     * {@code toldStanding}, counted as the audit's line J39, EdgeAuditOpenTest): planning counts a verdict it decides
     * statically -- {@code VerdictCensus.sqlJudgedInDatabase} from {@code AssertVerdicts#renderedRows} and
     * {@code DatabaseJudge#databaseVerdict}, {@code #databaseTdsEquivalent} and {@code #staticallyDecided} -- and an
     * assert no arm planned, {@code VerdictCensus.sqlFellThrough} from {@code AssertVerdicts#adjudicate}; ruled (b), 2026-11-18:
     * the counts move to the run, at the static verdict's turn (J39, F's); the pin shrinks as each lands. NONE STANDS
     * since train 12 (f2fe8b3e91, 2026-11-18): F's J39 (3a28d39b28..87a61d7fb4) counts a static verdict at its turn in
     * the run (a RootLoop.Judged step) and the fell-through count at the run's assert (testexec.AssertRuns).
     */
    @Test
    void theListenerIsOutputOnly() {
        java.util.Set<String> found = new java.util.TreeSet<>();
        java.util.Set<String> reports = java.util.Set.of(
                "verdict(java.lang.String,boolean,java.lang.String)", "declined(java.lang.String,java.lang.String)",
                "unjudged(java.lang.String,java.lang.String)", "refereed(java.lang.String,java.lang.String)");
        java.util.Set<String> handed = java.util.Set.of("com.legend.testexecutionplan.AssertListener",
                "com.legend.testexec.EdgeRun", "com.legend.testexec.EdgeHearing");
        java.util.Set<String> planningEnvironments = java.util.Set.of("com.legend.testplan.BodyDriver$ExecEnv",
                "com.legend.planner.PlanEnv");
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            if (c.getName().equals("com.legend.testexecutionplan.AssertListener")) {
                java.util.Set<String> methods = new java.util.TreeSet<>();
                for (com.tngtech.archunit.core.domain.JavaMethod m : c.getMethods()) {
                    methods.add(m.getName() + "(" + String.join(",", m.getRawParameterTypes().stream()
                            .map(com.tngtech.archunit.core.domain.JavaClass::getName).toList()) + ")");
                    if (!m.getRawReturnType().getName().equals("void")) {
                        found.add("answers " + m.getFullName());
                    }
                }
                if (!methods.equals(new java.util.TreeSet<>(reports))) {
                    found.add("the listener's methods are " + methods + ", not the four reports");
                }
            }
            if (planningEnvironments.contains(c.getName())) {
                for (com.tngtech.archunit.core.domain.JavaField f : c.getFields()) {
                    if (handed.contains(f.getRawType().getName())) {
                        found.add("planning holds " + f.getFullName());
                    }
                }
            }
        }
        // the run's census calls are VerdictCensus's since 2026-11-09 (moved from CanonicalDivergence, slice 5): named
        // there 2026-11-17 (the edge audit's K16 -- the four rows named members CanonicalDivergence no longer had, so
        // the rule read nothing for them); Appeals#listenerNow, Appeals#hold, SqlTextVerdicts#declinedNow and
        // #declinedTo gone from the product with the referee's move to the edge (census C2, 2026-11-17), their rows with
        // them; VerdictCensus's rows re-pointed, not re-valued, when it left the core's diagnostics for the test plan's
        // library (2026-11-30, step 9)
        java.util.Set<String> told = java.util.Set.of("com.legend.testexecutionplan.AssertListener",
                "com.legend.testexec.EdgeRun", "com.legend.testexec.EdgeHearing",
                "com.legend.testexecutionplan.Edge#seeded", "com.legend.testexecutionplan.Edge#effectRan",
                "com.legend.testexecutionplan.VerdictCensus#sqlUnjudged",
                "com.legend.testexecutionplan.VerdictCensus#sqlRaised",
                "com.legend.testexecutionplan.VerdictCensus#sqlRaisedAt",
                "com.legend.testexecutionplan.VerdictCensus#sqlEnter",
                // the census's other run-time counters (the review of 11de9ae229, 2026-11-18: the K16 repoint renamed
                // the list without re-measuring it -- planning calls these two, which VerdictCensus's own javadoc puts
                // at the run)
                "com.legend.testexecutionplan.VerdictCensus#sqlJudgedInDatabase",
                "com.legend.testexecutionplan.VerdictCensus#sqlFellThrough");
        // THE PLANNING TELLS STANDING (measured 2026-11-18, when the two counters joined the list): each exact, reported
        // to the orchestrator, who ruled (b): the counts move to the run (J39, F's); a new one fails here; counted as the
        // audit's line J39 (EdgeAuditOpenTest). 5 -> 0 on train 12 f2fe8b3e91 (2026-11-18, F's J39, 3a28d39b28..
        // 87a61d7fb4): AssertVerdicts#renderedRows, #adjudicate and DatabaseJudge#databaseVerdict,
        // #databaseTdsEquivalent, #staticallyDecided tell the census nothing; the run counts each at its turn
        java.util.Set<String> toldStanding = java.util.Set.of();
        for (com.tngtech.archunit.core.domain.JavaCodeUnit u : reachable(PLANNING_ENTRIES)) {
            String at = u.getOwner().getName() + "#" + u.getName();
            if (PLANNING_ENTRIES.contains(at)) {
                for (com.tngtech.archunit.core.domain.JavaClass p : u.getRawParameterTypes()) {
                    if (handed.contains(p.getName())) {
                        found.add("planning takes " + u.getFullName());
                    }
                }
            }
            for (var t : targetsOf(u)) {
                String owner = t.getOwner().getName();
                if (told.contains(owner) || told.contains(owner + "#" + t.getName())) {
                    found.add("planning tells: " + at + " -> " + owner + "#" + t.getName());
                }
            }
        }
        // the standing tells are the audit's line J39 while any stands, and the line goes when the last does (the review
        // of dd5deb781f, 2026-11-18, NOTE: the line was tied to nothing)
        org.junit.jupiter.api.Assertions.assertEquals(!toldStanding.isEmpty(), EdgeAuditOpenTest.AUDIT_OPEN.stream()
                .anyMatch(i -> i.id().equals("J39")), "the standing planning tells are counted as the audit's J39, and"
                + " J39 closes with the last of them");
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(toldStanding), new java.util.TreeSet<>(found),
                "the listener answers, or planning tells someone (the run tells, at each verdict's turn; planning tells no"
                + " one but the standing pins, each awaiting its ruling)");
    }

    @Test
    void execReachesNoPlanning() {
        java.util.Map<String, java.util.Set<String>> reached = planningReachedFromExec(CORE_PROD_CLASSES);
        org.junit.jupiter.api.Assertions.assertTrue(reached.isEmpty(), "the runtime reaches planning (the wall, D72):"
                + " move the work to the plan side or the driver, or carry the fact in the plan records -- " + reached);
    }

    /** {@link #execReachesNoPlanning} finds a class of exec's package that reaches the planner
     *  ({@code exec.PlantedPlanningReach}, a test class planted for this alone; the third re-audit, 2026-11-12: until
     *  then the rule had none). */
    @Test
    void theWallRuleFindsAPlantedReach() {
        java.util.Map<String, java.util.Set<String>> reached = planningReachedFromExec(new ClassFileImporter()
                .importClasses(com.legend.exec.PlantedPlanningReach.class));
        org.junit.jupiter.api.Assertions.assertTrue(reached.getOrDefault("PlantedPlanningReach", java.util.Set.of())
                .contains("com.legend.planner.Targets"), "the planner reached: " + reached);
    }

    /** Each class of exec's package (by its simple top-level name) and the classes of a package exec may not reach
     *  ({@link #EXEC_MAY_REACH}) it depends on. */
    private static java.util.Map<String, java.util.Set<String>> planningReachedFromExec(JavaClasses classes) {
        java.util.Map<String, java.util.Set<String>> reached = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            if (!c.getPackageName().equals("com.legend.exec")) {
                continue;
            }
            for (com.tngtech.archunit.core.domain.Dependency d : c.getDirectDependenciesFromSelf()) {
                String pkg = d.getTargetClass().getBaseComponentType().getPackageName();
                if ((pkg.equals("com.legend") || pkg.startsWith("com.legend.")) && !EXEC_MAY_REACH.contains(pkg)) {
                    reached.computeIfAbsent(topLevel(c).substring("com.legend.exec.".length()),
                            k -> new java.util.TreeSet<>()).add(topLevel(d.getTargetClass()));
                }
            }
        }
        return reached;
    }

    /**
     * <strong>No exec class parses data</strong> (docs/DATA_DELIVERY_DESIGN_2026_11_10.md §5; the A checkpoint's tenets
     * audit's 4b, 2026-11-10: the guard the design named was not built). A load's data reaches the database as the
     * plan's statements or as a file its database reads; exec delivers bytes and statements and reads none of the data's
     * cells: no exec class depends on a reader of a load's data -- today's, the CSV reader ({@code setup.CsvSeed}: its
     * blocks, records and cells) and the data payloads' reader ({@code planner.DataSources}), each with its nested
     * classes. Moved 2026-11-12 (the final audit: the rule named {@code base.CsvCells}, deleted in B2b, 2026-11-11, so it
     * could not fail); the wall ({@link #execReachesNoPlanning}) keeps exec from both packages as well, and this names
     * the data readers whatever package they move to. Its one reach until B2b, the size check
     * ({@code DataLoads.stage}), moved to {@code base.DataSize}, which parses nothing.
     * {@link #theDataRuleBitesAPlantedRead} shows it bites.
     */
    @Test
    void execParsesNoData() {
        EXEC_PARSES_NO_DATA.check(CORE_PROD_CLASSES);
    }

    /** No exec class parses data (the rule of {@link #execParsesNoData}). */
    static final com.tngtech.archunit.lang.ArchRule EXEC_PARSES_NO_DATA = noClasses()
            .that().resideInAPackage("com.legend.exec..")
            .should().dependOnClassesThat().haveNameMatching(
                    "com\\.legend\\.(setup\\.CsvSeed|planner\\.DataSources)(\\$.*)?")
            .as("exec parses no data: a load's cells are the database's to read (design §5)");

    /** {@link #execParsesNoData} fails on a class of exec's package that reads a CSV's blocks
     *  ({@code exec.PlantedDataRead}, a test class planted for this alone; the final audit, 2026-11-12). */
    @Test
    void theDataRuleBitesAPlantedRead() {
        bites(EXEC_PARSES_NO_DATA, com.legend.exec.PlantedDataRead.class);
    }

    /**
     * <strong>The pure/v1 API is plan side (2026-10-08, //core:pure_v1; //core:lite_v1 since B7, 2026-11-17).</strong>
     * {@code LiteV1Api} lives in {@code com.legend.server}, which the
     * JDBC funnel above exempts, but it is the plan side's: the compiler's
     * boundary answers with it (Python's engine for DataCube,
     * docs/DATACUBE_PYTHON_SHOW_DESIGN_2026_10_08.md), and its one run is
     * handed in by its host. Bazel keeps the driver and exec out of its
     * library; this rule keeps out what Bazel cannot, the JDK's
     * {@code java.sql}.
     */
    @Test
    void thePureV1ApiReachesNoDatabase() {
        noClasses()
            .that().haveNameMatching("com\\.legend\\.server\\.LiteV1Api(\\$.*)?")
            .should().dependOnClassesThat()
            .resideInAnyPackage(JDBC_AND_DRIVERS)
            .as("the pure/v1 API is plan side: its host runs its queries")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>F1.11 — reflection is BANNED in production (USER
     * 2026-09-15: no pardons).</strong> Reflection is the one mechanism
     * that bypasses every dependency rule in this file (a
     * {@code Class.forName("java.sql...")} carries no bytecode dependency
     * ArchUnit can see), and the one way the product could discover or
     * invoke its own types by name. The two pardoned residues are gone
     * (ScanColumns walks the SQL tree's typed {@code children()};
     * server/Json names the array kinds it serializes); the rule now also
     * closes the reflective doors on {@code Class} itself. A walker uses
     * the typed children contract, a decision names its node kind (the
     * code-shape guardrail keeps {@code getSimpleName()} out of logic),
     * a plugin joins through the documented {@code ServiceLoader} seam.
     * Tests keep reflection (the guardrails themselves need it).
     */
    /**
     * THE COMPILER IS DIALECT-BLIND (single-compiler tenet, guard added
     * 2026-08-18 after a user challenge found it missing): the
     * compile-side layers produce ONE semantic MIR; every backend
     * difference is a dialect rewrite/render rule applied AFTER them.
     * Only the execution layer (exec, root) and the connection-setup writer
     * (setup, since 2026-10-08: it spells DDL through the target's dialect) may see
     * {@code com.legend.sql.dialect} — they must render and normalize.
     * ZERO exceptions (Phase 1 audit: the last breach — Scalars'
     * SUBSTRING TextGoldens branch — moved to DuckDb's SubstringClamp
     * rewrite pass; the frozen carve-out is retired).
     */
    @Test
    void compileSideLayersAreDialectBlind() {
        COMPILE_SIDE_DIALECT_BLIND.check(CORE_PROD_CLASSES);
    }

    // the Scalars exemption removed 2026-11-12 (phase D, the orchestrator's guard addition, the user's "everyone was
    // using dialect in IF statements in the compiler"): Scalars reaches no sql.dialect class any more, so the rule is
    // total, as its javadoc says
    static final com.tngtech.archunit.lang.ArchRule COMPILE_SIDE_DIALECT_BLIND = noClasses()
            .that().resideInAnyPackage("com.legend.parser..",
                    "com.legend.compiler..", "com.legend.lowering..",
                    "com.legend.resolver..", "com.legend.normalizer..",
                    "com.legend.lineage..", "com.legend.plan..",
                    "com.legend.protocol..", "com.legend.model..",
                    "com.legend.door..")
            .should().dependOnClassesThat()
            .resideInAPackage("com.legend.sql.dialect..")
            .as("single-compiler tenet: compile-side layers are"
                    + " DIALECT-BLIND — backend differences are dialect"
                    + " rewrite/render rules, never branches in the"
                    + " compiler (zero exceptions since Phase 1)");

    /** {@link #compileSideLayersAreDialectBlind} fails on a lowering class that asks a dialect
     *  ({@code lowering.PlantedDialectBranch}, a test class planted for this alone; 2026-11-12). */
    @Test
    void theDialectBlindRuleBitesAPlantedBranch() {
        org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class, () -> COMPILE_SIDE_DIALECT_BLIND.check(
                new ClassFileImporter().importClasses(com.legend.lowering.PlantedDialectBranch.class)));
    }

    /**
     * THE RawSql QUARANTINE, at bytecode level (One-Platform Plan
     * Phase 1; companion to RawSqlLedgerTest's source register): only
     * the chartered seam may CONSTRUCT {@code SqlSource.RawSql}.
     * Renderers and rewriters legitimately pattern-match it (that is a
     * dependency), so the rule targets the CONSTRUCTOR CALL — the act
     * of wrapping text as a relation source. Anything else wrapping SQL
     * text in RawSql is smuggling past the compiler.
     */
    @Test
    void rawSqlSourceIsConstructedOnlyAtTheCharteredSeam() {
        RAW_SQL_AT_THE_SEAM.check(CORE_PROD_CLASSES);
    }

    /** The RawSql quarantine (the rule of {@link #rawSqlSourceIsConstructedOnlyAtTheCharteredSeam}): a construction by
     *  a call or by a reference ({@link #constructs}). */
    static final com.tngtech.archunit.lang.ArchRule RAW_SQL_AT_THE_SEAM = noClasses()
            .that().haveNameNotMatching(
                    // sql.AliasPrefix (leg 3.4 step 2): re-aliases an EXISTING RawSql
                    // node — the authored text rides through verbatim (RawSqlAdapt is gone, 2026-10-13: the
                    // renderer translates the text in place, SqlDialect.raw); executionplan.MirJson
                    // (2026-10-18, the plan path program's step 1b (docs/PLAN_PATH_PROGRAM_2026_10_17.md §3)): the plan's typed tree read back from its JSON, exactly as the planner
                    // wrote it -- no text composed
                    // (GridProbe's LIMIT-0 probe deleted 2026-10-30, the planner-driver seam program's S3c: a raw grid's
                    // columns are the ones its result reports, read when the plan runs)
                    "com\\.legend\\.(lowering\\.Lowerer|sql\\.AliasPrefix|executionplan\\.MirJson)(\\$.*)?")
            .should().accessTargetWhere(constructs("com\\.legend\\.sql\\.SqlSource\\$RawSql"))
            .as("Phase 1 quarantine: SqlSource.RawSql is constructed"
                    + " ONLY by the chartered seam (the Lowerer's"
                    + " TypedRawSqlRelation case) — it carries authored text, never"
                    + " platform-composed SQL");

    /** F1.11: a Class method's call or reference ({@link #invokesWhere}); held over core, the hosts' doors and the edge
     *  as {@link #hostDoorRules}' row {@code reflectionIsBannedInProduction}. */
    static final com.tngtech.archunit.lang.ArchRule REFLECTION_BANNED = noClasses()
            // every class outside the edge, not com.legend's alone: the hosts' doors live in planner and nativelib
            // packages (C.5, 2026-11-17)
            .that().resideOutsideOfPackage("com.legend.edge..")
            .should().dependOnClassesThat()
            .resideInAnyPackage("java.lang.reflect..", "java.lang.invoke..")
            // and the reflective doors on Class itself (no java.lang.reflect
            // import needed to open them)
            .orShould().accessTargetWhere(invokesWhere(
                    "a reflective Class method (forName, getRecordComponents, getDeclared*,"
                    + " getMethod*, getField*, getConstructor*, newInstance)",
                    a -> a.getTargetOwner().isEquivalentTo(Class.class)
                            && a.getName().matches(
                                    "forName|getRecordComponents|getDeclared\\w*|getMethods?"
                                    + "|getFields?|getConstructors?|newInstance")))
            .as("F1.11: NO reflection in production — the product never discovers or"
                    + " invokes its own types by name: walk typed children, switch on"
                    + " node kinds, register plugins through the SPI seam");

    /**
     * TeaVM's class library (0.15, the tab's WebAssembly build) answers {@code String.isBlank()} differently: it counts
     * only {@code ' '} as blank (found by //wasm:round_trip_test, the protocol program's leg 5, 2026-10-09; still so,
     * //wasm:conformance-known.tsv's {@code string} row). So lite does not ask it: blank is {@code s.strip().isEmpty()}
     * everywhere -- the JDK's definition of {@code isBlank}, and TeaVM's {@code strip} reads whitespace as the JDK does.
     * (A double's text, which TeaVM also wrote differently until 2026-10-10, needs no rule here any more:
     * //third_party/teavm_classlib makes TeaVM's conversions the JDK's, and //wasm:conformance_test holds them there.)
     */
    @Test
    void textTheTabWritesDifferentlyIsWrittenPortably() {
        TEXT_WRITTEN_PORTABLY.check(CORE_PROD_CLASSES);
    }

    /** The rule of {@link #textTheTabWritesDifferentlyIsWrittenPortably}: a call or a reference ({@link #invokes}). */
    static final com.tngtech.archunit.lang.ArchRule TEXT_WRITTEN_PORTABLY = noClasses()
            .that().resideInAPackage("com.legend..")
            .should().accessTargetWhere(invokes(String.class, "isBlank"))
            .as("String.isBlank() is TeaVM's ' ' only in the tab: write s.strip().isEmpty()");

    // F1.3b, rootJavaSqlSurfaceIsPinned (2026-10-03 to 2026-10-30), DELETED with the java.sql revamp's step 3 (D69,
    // the audit's finding): it pinned the root package's java.sql surface to an enumerated set while the funnel
    // licensed the root as a package; the funnel now exempts the census register's classes only, none of them in the
    // root, so the pin was subsumed -- and its last entry, Execution, had held no java.sql since D67 (a shrink-only
    // pin that had not shrunk). Its javadoc's one standing lesson (a class that only passes a connection along is
    // not a java.sql dependency the way ArchUnit counts it) moved to F1.3's.

    /**
     * <strong>The body driver and the judges hold no JDBC (2026-10-29, the result boundary program's track B, B1b;
     * docs/RESULT_BOUNDARY_START_HERE.md, the track B block).</strong> A test body is a sequence of plans: the driver
     * ({@code BodyDriver}; {@code BodyCompiler} until the walk was deleted, 2026-11-06), the judges and their arms, the seed and error natives and the
     * test-data generator's natives hold a session ({@code Sessions.Session}) and reach the database only through its
     * statements ({@code Statements}), the plan runner and the session's state ({@code SessionState}); none depends
     * on {@code java.sql} or a driver's own API. The funnel above licensed root as a package until 2026-10-30 (D69:
     * it exempts the census register's classes only), when this rule named the classes the funnel would have let
     * through; it stays as the pin by name, readable without the register. The generator itself
     * ({@code TestDataGenerator}) joined 2026-10-29 (the doors): it runs every statement through the plan runner and
     * holds no JDBC (D30's residue closed).
     */
    @Test
    void theBodyDriverAndTheJudgesHoldNoJdbc() {
        noClasses()
            // the whole judge package since 2026-10-30 (D71: the judges out of exec into com.legend.judge), and
            // the probes with them at the root (ColumnProbe, WireProbe and GridProbe deleted 2026-10-30 and
            // DynamicPivot 2026-10-31, the seam program's S3: no probe is left)
            // the whole driver package since 2026-10-30 (D73, step C: the execution side's machinery -- the body driver
            // and compiler, the judges' arms, the seeds, the probes, the system database -- is com.legend.driver)
            // repointed 2026-11-18 (the review of 11de9ae229, MUST-FIX 2: the driver and judge packages were deleted by
            // slice 5, 2026-11-09, so the rule had read the test-data generator's two classes alone): the body's planner
            // and the judges' planning halves are com.legend.testplan, the runner and the judges' run halves
            // com.legend.testexec
            .that().haveNameMatching("com\\.legend\\.(testplan\\.[A-Za-z0-9_]+"
                    + "|testexec\\.[A-Za-z0-9_]+"
                    + "|testdatagen\\.TestDataGenerationNatives|testdatagen\\.TestDataGenerator)"
                    + "(\\$.*)?")
            .should().dependOnClassesThat()
            .resideInAnyPackage(JDBC_AND_DRIVERS)
            .as("B1b: the body driver, the judges, the probes, the generator and its natives hold a session and no JDBC")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>The plan runner is the one caller of a session's statements (the doors, 2026-10-29; docs/RESULT_BOUNDARY_START_HERE.md,
     * "the doors").</strong> {@code Statements} is the session seam (text in; rows, a count, reported columns or text
     * out), and {@code PlanRunner} is the one place a statement meets it: every statement sent is a plan's, checked
     * against its target (the database, the server versions it is written for), given the target's session
     * statements and counted. No schema probe is left (the seam program's S3, 2026-10-31: a dynamic pivot's keys and a
     * raw grid's columns are read by a plan's own first step); the seeds, a program's session
     * statements and the system store's rows are setup steps it runs ({@code setUp}); the transaction bracket is the
     * session's own ({@code Sessions.Session.inTransaction}). The session owners ({@code PlanSessions},
     * {@code Sessions}) and the implementations ({@code JdbcStatements}, MongoDB's) are the seam itself. No other
     * class calls a method of {@code Statements}, and none takes a session's statements
     * ({@code Sessions.Session.statements}).
     */
    @Test
    void theRunnerIsTheOneCallerOfTheSessionsStatements() {
        RUNNER_IS_THE_ONE_CALLER.check(CORE_AND_EDGE_CLASSES);
    }

    /** The seam: the runners, the session owners and the implementations (ProgramRunner since 2026-11-08, the
     *  plan-as-data design's step 3, the user's ruling: the runner's program half, its own target until step 9's S8 folded it into exec -- the program's
     *  transaction bracket and snapshot, as the runner took them before the split). */
    private static final String SESSION_SEAM = "com\\.legend\\.exec\\.(PlanRunner|ProgramRunner|PlanSessions|Sessions"
            + "|JdbcStatements|MongoDbStatements|Statements)(\\$.*)?";

    /** THE DOORS (the rule of {@link #theRunnerIsTheOneCallerOfTheSessionsStatements}). */
    static final com.tngtech.archunit.lang.ArchRule RUNNER_IS_THE_ONE_CALLER = noClasses()
            .that().haveNameNotMatching(SESSION_SEAM)
            .should().accessTargetWhere(invokesWhere("a Statements method",
                    a -> a.getTargetOwner().isAssignableTo(com.legend.exec.Statements.class)))
            // statementsOf: the session's own unguarded form, package-private (THE WALL, 2026-11-06: the final audit --
            // a class of the seam's package calling it would pass the name check alone)
            .orShould().accessTargetWhere(invokesWhere("a session's statements (Sessions.Session.statements)",
                    a -> a.getTargetOwner().isAssignableTo(com.legend.exec.Sessions.Session.class)
                            && (a.getName().equals("statements") || a.getName().equals("statementsOf"))))
            .as("the doors: the plan runner is the one caller of a session's statements (Statements, "
                    + "Sessions.Session.statements)");

    /** {@link #theRunnerIsTheOneCallerOfTheSessionsStatements} fails on a class of exec's package, outside the seam,
     *  that sends through a session's statements and one that takes them from a session ({@code exec.PlantedSessionCaller},
     *  test classes planted for this alone; the third re-audit, 2026-11-12: until then the rule had none). */
    @Test
    void theDoorsRuleBitesAPlantedCaller() {
        bites(RUNNER_IS_THE_ONE_CALLER, com.legend.exec.PlantedSessionCaller.Sends.class);
        bites(RUNNER_IS_THE_ONE_CALLER, com.legend.exec.PlantedSessionCaller.Takes.class);
    }

    /** EXEC MAKES NO VALUE OF ITS OWN (the rule of {@link #execMakesNoValueOfItsOwn}). */
    static final com.tngtech.archunit.lang.ArchRule EXEC_MAKES_NO_VALUE = noClasses()
            // the test's run and the result library since 2026-11-12 (the C final audit's J5: the result's writer minted
            // an id until the exec-id item, unseen by this rule)
            .that().resideInAnyPackage("com.legend.exec..", "com.legend.base..", "com.legend.testexec..",
                    "com.legend.result..")
            // each method by a call or a reference (invokes; the next PR's item 1, 2026-11-13)
            .should().accessTargetWhere(invokes(java.util.UUID.class, "randomUUID"))
            // an id made any other way (the re-audit's note 6, 2026-11-12: the rule caught randomness alone, so an id
            // built from two longs, parsed from text or named from bytes passed it)
            // by a call or a reference (UUID::new; 2026-11-13, the orchestrator's completion B)
            .orShould().accessTargetWhere(constructs("java\\.util\\.UUID"))
            .orShould().accessTargetWhere(invokes(java.util.UUID.class, "fromString", String.class))
            .orShould().accessTargetWhere(invokes(java.util.UUID.class, "nameUUIDFromBytes", byte[].class))
            .orShould().accessTargetWhere(invokes(Math.class, "random"))
            .orShould().accessTargetWhere(invokes(StrictMath.class, "random"))
            // SecureRandom and ThreadLocalRandom are Randoms
            .orShould().dependOnClassesThat().areAssignableTo(java.util.Random.class)
            .as("exec makes no value of its own: an execution's id is its door's (Execution, TestExecution), passed in"
                    + " and bound, never made by exec, the test's run, the result library or the run's scope -- not"
                    + " drawn at random, built, parsed nor named");

    /**
     * EXEC MAKES NO VALUE OF ITS OWN (the user's ruling of 2026-11-12, "Do the exec id as part of C"; earlier, no
     * caller-supplied ids): an execution's id is minted by the DOOR that starts the run ({@code Execution}'s methods,
     * the server's routes through them, {@code TestExecution}'s), one per plan run, and passed into exec explicitly
     * ({@code PlanRunner.stream}, {@code ProgramRunner.run}), which binds it ({@code Sql.stamp}) and names it to the
     * listener ({@code ResultSink.execution}). No class of exec or of base (the run's scope, {@code RunScope}, which
     * minted it until then) calls {@code UUID.randomUUID} or {@code Math.random}, or reaches a {@code Random}
     * ({@code SecureRandom}, {@code ThreadLocalRandom}). {@link #theNoValueRuleBitesAPlantedRandomUuid} shows it bites.
     */
    @Test
    void execMakesNoValueOfItsOwn() {
        EXEC_MAKES_NO_VALUE.check(CORE_PROD_CLASSES);
    }

    /** {@code rule} BITES {@code planted}: it fails on it BY A VIOLATION, never because no class of the import matched
     *  its {@code that()} -- ArchUnit fails an empty rule too, so an {@code AssertionError} alone proves nothing (the C
     *  final audit's J5 revert check, 2026-11-12: the no-value rule narrowed back to exec and base still "bit" the
     *  planted classes of the test's run and of the result library, by its empty-rule failure). */
    private static void bites(com.tngtech.archunit.lang.ArchRule rule, Class<?> planted) {
        AssertionError failed = org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class,
                () -> rule.check(new ClassFileImporter().importClasses(planted)), planted.getName());
        org.junit.jupiter.api.Assertions.assertTrue(failed.getMessage().contains("was violated"),
                planted.getName() + " is not a violation of the rule: " + failed.getMessage());
    }

    /** The planning side for {@link #planningMakesNoValueOfItsOwn} (G10): the planning libraries (R4's
     *  {@link #PLANNING_PACKAGES}) and the records a plan is made of (the MIR, the plan's and the test plan's records,
     *  the model), each with its subpackages. */
    private static final String[] VALUE_FREE_PLANNING = java.util.stream.Stream.concat(PLANNING_PACKAGES.stream(),
            java.util.stream.Stream.of("com.legend.sql", "com.legend.executionplan", "com.legend.testexecutionplan",
                    "com.legend.model")).map(p -> p + "..").toArray(String[]::new);

    /** The plan side's classes in the root package (AGENTS.md: the planner's doors, {@code //core:planner}), each with
     *  its nested classes: the planning no-value rule reads them as it reads the planning packages (the re-audit's note
     *  6, 2026-11-12: until then the root's planning doors were outside it). {@link #theRootsPlanSideClassesExist} pins
     *  that each names a product class. */
    private static final java.util.List<String> PLAN_SIDE_ROOT = java.util.List.of("com.legend.Compiler",
            "com.legend.TypedQuery", "com.legend.HeldModels");

    /** A class of the planning side: in a planning package, or one of {@code roots} or nested in one. */
    private static com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaClass>
            planningSide(java.util.List<String> roots) {
        return new com.tngtech.archunit.base.DescribedPredicate<>("a planning-side class (the planning packages, "
                + roots + ")") {
            @Override
            public boolean test(com.tngtech.archunit.core.domain.JavaClass c) {
                for (String p : VALUE_FREE_PLANNING) {
                    String pkg = p.substring(0, p.length() - 2);
                    if (c.getPackageName().equals(pkg) || c.getPackageName().startsWith(pkg + ".")) {
                        return true;
                    }
                }
                for (String root : roots) {
                    if (c.getName().equals(root) || c.getName().startsWith(root + "$")) {
                        return true;
                    }
                }
                return false;
            }
        };
    }

    /** PLANNING MAKES NO VALUE OF ITS OWN (the rule of {@link #planningMakesNoValueOfItsOwn}). */
    static final com.tngtech.archunit.lang.ArchRule PLANNING_MAKES_NO_VALUE = planningMakesNoValue(PLAN_SIDE_ROOT);

    /** The rule over the planning packages and the root classes {@code roots}: the product's are
     *  {@link #PLAN_SIDE_ROOT}; {@link #theNoValueRuleBitesAPlantedPlanningClock} adds a planted root class. */
    private static com.tngtech.archunit.lang.ArchRule planningMakesNoValue(java.util.List<String> roots) {
        return noClasses()
            .that(planningSide(roots))
            // each method by a call or a reference (invokes; the next PR's item 1, 2026-11-13)
            .should().accessTargetWhere(invokes(java.util.UUID.class, "randomUUID"))
            .orShould().accessTargetWhere(invokes(Math.class, "random"))
            .orShould().accessTargetWhere(invokes(StrictMath.class, "random"))
            .orShould().accessTargetWhere(invokes(System.class, "nanoTime"))
            .orShould().accessTargetWhere(invokes(System.class, "currentTimeMillis"))
            .orShould().accessTargetWhere(invokesWhere("a java.time now()",
                    a -> a.getName().equals("now") && a.getTargetOwner().getPackageName().equals("java.time")))
            // SecureRandom and ThreadLocalRandom are Randoms
            .orShould().dependOnClassesThat().areAssignableTo(java.util.Random.class)
            .as("planning makes no value of its own: the same model and query plan to the same plan, byte for byte");
    }

    /**
     * PLANNING MAKES NO VALUE OF ITS OWN (G10 determinism; the C checkpoint's follow-up, 2026-11-12): the same model and
     * query plan to the same plan, so no planning-side class ({@link #VALUE_FREE_PLANNING}) calls
     * {@code UUID.randomUUID}, {@code Math.random}, {@code System.nanoTime} or {@code currentTimeMillis}, or a
     * {@code java.time} {@code now()}, or reaches a {@code Random} -- a value planning would make is a value the plan
     * would carry. Until then the test planner minted the activity comment of a body's fused statement
     * ({@code testplan.ActivityComments}), so a body planned twice wrote two plans
     * ({@code BodyRouterParityTest.aBodyPlannedTwiceIsTheSamePlan}). An execution's id is the run's door's
     * ({@link #execMakesNoValueOfItsOwn}). {@link #theNoValueRuleBitesAPlantedPlanningClock} shows it bites.
     */
    @Test
    void planningMakesNoValueOfItsOwn() {
        PLANNING_MAKES_NO_VALUE.check(CORE_PROD_CLASSES);
    }

    /** {@link #planningMakesNoValueOfItsOwn} fails on a planning class that mints an id, and on one that reads the
     *  clock ({@code planner.PlantedPlanningValue}, a test class planted for this alone). */
    @Test
    void theNoValueRuleBitesAPlantedPlanningClock() {
        bites(PLANNING_MAKES_NO_VALUE, com.legend.planner.PlantedPlanningValue.class);
        bites(PLANNING_MAKES_NO_VALUE, com.legend.planner.PlantedPlanningValue.Clock.class);
        // the root's arm (the re-audit's note 6, 2026-11-12): the rule as built for the product's root classes, with a
        // planted root class named beside them -- it and its nested class bitten
        java.util.List<String> roots = new java.util.ArrayList<>(PLAN_SIDE_ROOT);
        roots.add(com.legend.PlantedRootPlanningValue.class.getName());
        bites(planningMakesNoValue(roots), com.legend.PlantedRootPlanningValue.class);
        bites(planningMakesNoValue(roots), com.legend.PlantedRootPlanningValue.Nested.class);
    }

    /** Each of {@link #PLAN_SIDE_ROOT} names a product class: a door renamed or moved is a red build here, never a
     *  class the planning no-value rule silently stops reading. */
    @Test
    void theRootsPlanSideClassesExist() {
        for (String root : PLAN_SIDE_ROOT) {
            org.junit.jupiter.api.Assertions.assertTrue(CORE_PROD_CLASSES.contain(root), root);
        }
    }

    /** {@link #execMakesNoValueOfItsOwn} fails on a class of exec's package that mints an id
     *  ({@code exec.PlantedRandomUuid}, a test class planted for this alone), and on one of the test's run's and of the
     *  result library's (2026-11-12, J5: {@code testexec.PlantedRunValue}, {@code result.PlantedWriterValue}). */
    @Test
    void theNoValueRuleBitesAPlantedRandomUuid() {
        for (Class<?> planted : java.util.List.of(com.legend.exec.PlantedRandomUuid.class,
                com.legend.testexec.PlantedRunValue.class, com.legend.result.PlantedWriterValue.class,
                // an id built, parsed or named (the re-audit's note 6, 2026-11-12)
                com.legend.exec.PlantedRandomUuid.Built.class, com.legend.exec.PlantedRandomUuid.Parsed.class,
                com.legend.exec.PlantedRandomUuid.Named.class,
                // an id built by the constructor's reference (2026-11-13, the orchestrator's completion B)
                com.legend.exec.PlantedRandomUuid.BuiltByReference.class)) {
            bites(EXEC_MAKES_NO_VALUE, planted);
        }
    }

    /** The server's door mints (the rule of {@link #theServersMintsAreItsHostDoorsAlone}): its method names, with the
     *  lambdas javac makes of their bodies. */
    private static final String SERVER_DOOR_MINTS = "(jsonPlan|arrowPlan)|lambda\\$(jsonPlan|arrowPlan)\\$\\d+";

    /** THE SERVER'S MINTS (the rule of {@link #theServersMintsAreItsHostDoorsAlone}). */
    static final com.tngtech.archunit.lang.ArchRule SERVER_MINTS_AT_ITS_HOST_DOORS = noClasses()
            .that().resideInAnyPackage("com.legend.server..", "com.legend.edge..")
            .should().accessTargetWhere(invokesWhere("UUID.randomUUID outside HostAnswers' jsonPlan and arrowPlan",
                    a -> a.getTargetOwner().isEquivalentTo(java.util.UUID.class) && a.getName().equals("randomUUID")
                            && !(a.getOriginOwner().getName().equals("com.legend.edge.HostAnswers")
                                    && a.getOrigin().getName().matches(SERVER_DOOR_MINTS))))
            // the host doors moved to the edge with legend-engine's writers (W8 of docs/records/d-plan-2026-11-16.md,
            // 2026-11-16): the server and the edge mint at those two alone
            .as("the server mints an execution's id at its two host doors alone (edge.HostAnswers.jsonPlan, arrowPlan)");

    /**
     * THE SERVER'S MINTS ARE ITS HOST DOORS' (the C final audit's J5, 2026-11-12): {@code LiteV1Api.jsonPlan} and
     * {@code arrowPlan} answer a HOST that runs the plan's statement itself (Python's engine), so no run of the
     * platform's has a door to mint the execution's id: each mints the one id its plan half reports (jsonPlan's, which
     * {@code jsonAnswer} and {@code arrowAnswer} report back with the host's rows; arrowPlan's, in its activities).
     * They were outside every rule; now they are door mints, one call each, and no other class of
     * {@code com.legend.server} calls {@code UUID.randomUUID} -- a route that runs on the platform goes through
     * {@code Execution}, whose methods mint ({@link #theDoorsOnlyCompose}). {@link #theServerMintRuleBitesAPlantedMint}
     * shows it bites.
     */
    @Test
    void theServersMintsAreItsHostDoorsAlone() {
        SERVER_MINTS_AT_ITS_HOST_DOORS.check(CORE_AND_EDGE_CLASSES);
        // and each door mints once
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Map.of("arrowPlan", 1, "jsonPlan", 1),
                doorMints(CORE_AND_EDGE_CLASSES.get("com.legend.edge.HostAnswers")),
                "the server's two host doors, one mint each");
    }

    /** Each method's mints of {@code c} -- a call of {@code UUID.randomUUID} AND a method reference to it (the C4
     *  audit's M3, 2026-11-13: the count read the calls alone, so a door minting twice, once by {@code UUID::randomUUID},
     *  counted one) -- a lambda's counted as its method's. */
    static java.util.Map<String, Integer> doorMints(com.tngtech.archunit.core.domain.JavaClass c) {
        java.util.Map<String, Integer> mints = new java.util.TreeMap<>();
        java.util.List<com.tngtech.archunit.core.domain.JavaCodeUnitAccess<?>> accesses = new java.util.ArrayList<>();
        accesses.addAll(c.getMethodCallsFromSelf());
        accesses.addAll(c.getMethodReferencesFromSelf());
        for (com.tngtech.archunit.core.domain.JavaCodeUnitAccess<?> a : accesses) {
            if (a.getTargetOwner().isEquivalentTo(java.util.UUID.class) && a.getName().equals("randomUUID")) {
                mints.merge(a.getOrigin().getName().replaceAll("^lambda\\$(\\w+)\\$\\d+$", "$1"), 1,
                        Integer::sum);
            }
        }
        return mints;
    }

    /** The one-mint count sees a method reference: {@code server.PlantedDoorMints}'s jsonPlan mints once by a call and
     *  once by {@code UUID::randomUUID}, and is counted twice. */
    @Test
    void theDoorMintCountSeesAMethodReference() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Map.of("jsonPlan", 2), doorMints(
                new com.tngtech.archunit.core.importer.ClassFileImporter().importClass(
                        com.legend.server.PlantedDoorMints.class)));
    }

    /** {@link #theServersMintsAreItsHostDoorsAlone} fails on another class of the server's package that mints an id
     *  ({@code server.PlantedServerMint}, a test class planted for this alone). */
    @Test
    void theServerMintRuleBitesAPlantedMint() {
        bites(SERVER_MINTS_AT_ITS_HOST_DOORS, com.legend.server.PlantedServerMint.class);
    }

    /**
     * THE BRAND'S MINT (the C checkpoint's MUST-FIX 1, 2026-11-12, the user's "are we provably totally separated?"): a
     * {@link com.legend.executionplan.PlannedSql} -- the only text a session's statements take ({@code exec.Statements}:
     * {@link #aSessionsStatementsTakeNoText}) -- is minted where a plan is READ, and nowhere else: by the plan's own
     * records ({@code com.legend.executionplan}: a statement, a target's session statements and error read-back, a
     * load's statements and a file's reading, a script's bracket and abort), by the test plan's
     * ({@code com.legend.testexecutionplan}: a savepoint's), and by the runner's keyed expansion
     * ({@code PlanRunner.expand}: a keyed body's regions once per key, the charter's A3(a), the one sanctioned writing at
     * run). So exec sends a plan's text and nothing else, by type: a runner that writes a statement, or a comment in
     * front of one, must mint it, and this rule names everyone who may. A call and a method reference alike.
     */
    @Test
    void onlyThePlansReadersMintPlannedSql() {
        ONLY_THE_PLANS_READERS_MINT.check(CORE_PROD_CLASSES);
    }

    /** THE BRAND'S MINT (the rule of {@link #onlyThePlansReadersMintPlannedSql}). */
    static final com.tngtech.archunit.lang.ArchRule ONLY_THE_PLANS_READERS_MINT = noClasses()
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("a PlannedSql minted outside the plan's readers"
                    + " (com.legend.executionplan, com.legend.testexecutionplan) and PlanRunner.expand") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    if (!access.getTargetOwner().isEquivalentTo(com.legend.executionplan.PlannedSql.class)
                            || !(access.getName().equals("fromPlan") || access.getName().equals("allFromPlan"))) {
                        return false;
                    }
                    com.tngtech.archunit.core.domain.JavaCodeUnit origin = access.getOrigin();
                    String pkg = origin.getOwner().getPackageName();
                    if (pkg.equals("com.legend.executionplan") || pkg.equals("com.legend.testexecutionplan")) {
                        return false;
                    }
                    return !(origin.getOwner().isEquivalentTo(com.legend.exec.PlanRunner.class)
                            && origin.getName().equals("expand"));
                }
            })
            .as("the brand's mint: a PlannedSql, the one text a session is sent, is minted by the plan's readers and the"
                    + " keyed expansion alone");

    /** {@link #onlyThePlansReadersMintPlannedSql} fails on a class of exec's package that mints a PlannedSql, by a call
     *  and by a method reference ({@code exec.PlantedPlanText}, a test class planted for this alone; the C final
     *  audit's J2, 2026-11-12: until then the rule had no planted violator). */
    @Test
    void theMintRuleBitesAPlantedMint() {
        bites(ONLY_THE_PLANS_READERS_MINT, com.legend.exec.PlantedPlanText.Mints.class);
        bites(ONLY_THE_PLANS_READERS_MINT, com.legend.exec.PlantedPlanText.MintsByReference.class);
    }

    /**
     * AN EDITION'S TABLE ALONE NAMES A RULE (the edition program's step 5, 2026-11-26). A door's table maps a call to
     * another rule of the product's ({@code lowering.NamedRule}); the lowering writes the rule the table names
     * ({@code Scalars.lower}, which is handed the name and passes it on) and chooses none itself. So in the product a
     * {@code NamedRule} constant is named by {@code lowering.NamedRules} alone, the switch that holds each rule; every
     * other namer is a door's table, at the edge. A product class that named one would be the product taking an
     * audience's meaning by itself. In the place of spec's two claim pins (ClaimRegistryTest, "substringAsGiven's one
     * product claimer is Scalars", the user's ruling of 2026-11-19 ~21:10, and its sibling's): they pinned the same
     * fact while the two rules were natives of the language. Read over core, the hosts' doors and the edge, the edge's
     * own classes let through. Named limit: an access is a constant read or a method call; a class literal
     * ({@code EnumSet.allOf(NamedRule.class)}) is not one, and is not seen (the guards catch drift, not adversaries).
     */
    @Test
    void anEditionsTableAloneNamesARule() {
        NAMED_RULES_ARE_THE_TABLES.check(coreAndTheHostsDoors());
    }

    /** The rule of {@link #anEditionsTableAloneNamesARule}. */
    static final com.tngtech.archunit.lang.ArchRule NAMED_RULES_ARE_THE_TABLES = noClasses()
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("a lowering.NamedRule named outside"
                    + " lowering.NamedRules and the edge") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    if (!access.getTargetOwner().isEquivalentTo(com.legend.lowering.NamedRule.class)) {
                        return false;
                    }
                    // the enum itself, NamedRules with the class javac writes for its switch, and the edge's tables
                    com.tngtech.archunit.core.domain.JavaClass owner = access.getOrigin().getOwner();
                    String origin = owner.getName();
                    return !(origin.equals("com.legend.lowering.NamedRule")
                            || origin.equals("com.legend.lowering.NamedRules")
                            || origin.startsWith("com.legend.lowering.NamedRules$")
                            || owner.getPackageName().equals("com.legend.edge"));
                }
            })
            .as("an edition's table alone names a rule: outside the edge a NamedRule constant is named by"
                    + " lowering.NamedRules alone");

    /** {@link #anEditionsTableAloneNamesARule} fails on a class of the lowering's package that names a rule
     *  ({@code lowering.PlantedNamedRule}, a test class planted for this alone). */
    @Test
    void theNamedRuleRuleBitesAPlantedNamer() {
        bites(NAMED_RULES_ARE_THE_TABLES, com.legend.lowering.PlantedNamedRule.class);
    }

    /**
     * THE PLANNER'S READS OF THE DOOR'S EDITION ARE ITS LISTED ONES (the closing batch of the edition program's step 6,
     * 2026-11-27). The user, that day: "We shouldn't land with the planner knowing editions". The comparison of two
     * whole sides ({@code planner.RootComparison}) read which number rule the door's table had named, and stood aside
     * by it; it now reads nothing of the door, and the lowering asks it only for a comparison the door's table named
     * no rule for. What is left are the reads that were there before step 6, each named here: where a door's code is
     * stamped as outside any store query ({@code ProductStatements}, {@code BodyPlanner}, {@code FramePlanner}) and
     * the making of the door's table for the statement's database ({@code PlanEnv}). The user ruled the same day
     * ("2 okay") that they go at the end of the edition program, when only the typer reads the edition (tenet 6 of
     * the six). Until then the list may only SHRINK: an entry is added with the user's word alone, dated here.
     *
     * <p>Read over core, the hosts' doors and the edge: a question asked of {@code planner.Edition}, or of the
     * door's table {@code lowering.EditionTable}, from outside the lowering (whose table it is) and the edge (whose
     * doors make both); and any use at all of the product's own edition and table by name
     * ({@code planner.LiteEdition}, {@code lowering.LiteEditionTable}: a test of "is this lite's?" is a question
     * too) outside {@code PlanEnv}, which hands the product's edition out, and the lowering. Named limits (the final
     * review of the closing batch, S3): an edition passed on unread is no read; a public method of the lowering
     * that answered a fact of the door's table for the planner would not be seen here (none exists:
     * {@code Lowerer} has no method returning one); and the planner's other per-door forms, older than the
     * edition ({@code ActivityTexts}, {@code RoutedQueries}, {@code ExecutedValues}), are step 10's.
     */
    @Test
    void thePlannersReadsOfTheEditionAreItsListedOnes() {
        EDITION_READS_ARE_LISTED.check(coreAndTheHostsDoors());
    }

    /** Each read of the door's edition outside the lowering and the edge: the asking class, and what it asks. */
    static final java.util.Set<String> EDITION_READS = java.util.Set.of(
            "com.legend.planner.BodyPlanner stampsTestBodies",
            "com.legend.planner.FramePlanner stampsTestBodies",
            "com.legend.planner.ProductStatements stampsTestBodies",
            "com.legend.planner.ProductStatements stampsOutsideStore",
            "com.legend.planner.ProductStatements constraintsOutsideStore",
            "com.legend.planner.ProductStatements transformsOutsideStore",
            "com.legend.planner.ProductStatements writtenFlagsRead",
            "com.legend.planner.PlanEnv rowsByDatabase",
            "com.legend.planner.PlanEnv table",
            // + 2026-11-28, step 6B's slice 7 (the user's ruling that day, "Slice 2 yes refuse"): the comparison
            // setting of the door whose style a query is planned in, read to REFUSE a query typed under another's
            // (PlanEnv.refuseAnothersSetting); nothing is chosen by it
            "com.legend.planner.PlanEnv setting");

    /** The rule of {@link #thePlannersReadsOfTheEditionAreItsListedOnes}. */
    static final com.tngtech.archunit.lang.ArchRule EDITION_READS_ARE_LISTED = noClasses()
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("a question asked of the door's edition, or of its"
                    + " table, outside the lowering, the edge and the listed reads") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    boolean edition = access.getTargetOwner().isEquivalentTo(com.legend.planner.Edition.class);
                    boolean table = access.getTargetOwner().isEquivalentTo(com.legend.lowering.EditionTable.class);
                    boolean litesOwn = access.getTargetOwner().isEquivalentTo(com.legend.planner.LiteEdition.class)
                            || access.getTargetOwner().isEquivalentTo(com.legend.lowering.LiteEditionTable.class);
                    if (!edition && !table && !litesOwn) {
                        return false;
                    }
                    com.tngtech.archunit.core.domain.JavaClass owner = access.getOrigin().getOwner();
                    String at = owner.getPackageName();
                    if (litesOwn) {
                        // the two classes themselves, PlanEnv (the product's edition where a door set none) and the
                        // lowering (its own table where a lowerer is made with none)
                        String who = owner.getName().replaceAll("\\$.*", "");
                        return !(who.equals("com.legend.planner.LiteEdition") || who.equals("com.legend.planner.PlanEnv")
                                || at.equals("com.legend.lowering"));
                    }
                    if (at.equals("com.legend.edge") || at.startsWith("com.legend.edge.")
                            || at.equals("com.legend.lowering")) {
                        return false;
                    }
                    // (a lambda's or an inner class's read is its outer class's)
                    String asking = owner.getName().replaceAll("\\$.*", "");
                    return !(edition && EDITION_READS.contains(asking + " " + access.getName()));
                }
            })
            .as("the planner's reads of the door's edition are its listed ones (ArchitectureTest.EDITION_READS)");

    /** {@link #thePlannersReadsOfTheEditionAreItsListedOnes} fails on a class of the planner's package that asks the
     *  edition a question ({@code planner.PlantedEditionReader}, a test class planted for this alone). */
    @Test
    void theEditionReadRuleBitesAPlantedReader() {
        bites(EDITION_READS_ARE_LISTED, com.legend.planner.PlantedEditionReader.class);
    }

    /** Every entry of {@link #EDITION_READS} is still a read the product makes: a read that goes takes its entry
     *  with it, so the list only shrinks. */
    @Test
    void everyListedEditionReadIsStillMade() {
        java.util.Set<String> made = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : coreAndTheHostsDoors()) {
            for (com.tngtech.archunit.core.domain.JavaAccess<?> access : c.getAccessesFromSelf()) {
                if (access.getTargetOwner().isEquivalentTo(com.legend.planner.Edition.class)) {
                    made.add(c.getName().replaceAll("\\$.*", "") + " " + access.getName());
                }
            }
        }
        java.util.Set<String> gone = new java.util.TreeSet<>(EDITION_READS);
        gone.removeAll(made);
        org.junit.jupiter.api.Assertions.assertEquals(java.util.Set.of(), gone,
                "a listed read of the door's edition is no longer made: take its entry off EDITION_READS");
    }

    /** A JDBC member that sends a statement: one made, prepared or called ({@code Connection.createStatement},
     *  {@code prepareStatement}, {@code prepareCall}), or one executed in any form or batched ({@code Statement}'s and its
     *  subtypes' {@code execute*}, {@code addBatch}). */
    private static boolean jdbcSend(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
        com.tngtech.archunit.core.domain.JavaClass owner = access.getTargetOwner();
        String name = access.getName();
        if (owner.isAssignableTo(java.sql.Connection.class)) {
            return name.equals("createStatement") || name.startsWith("prepare");
        }
        return owner.isAssignableTo(java.sql.Statement.class) && (name.startsWith("execute") || name.equals("addBatch"));
    }

    /** THE JDBC CHOKE POINT (the rule of {@link #jdbcSendsAtOneChokePoint}). */
    static final com.tngtech.archunit.lang.ArchRule JDBC_SENDS_AT_ONE_POINT = noClasses()
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("a JDBC statement made, prepared, executed or"
                    + " batched outside JdbcStatements.send") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    return jdbcSend(access)
                            && !(access.getOriginOwner().getName().equals("com.legend.exec.JdbcStatements")
                                    && access.getOrigin().getName().equals("send"));
                }
            })
            .as("JDBC sends from JdbcStatements.send alone, which takes the plan's statement");

    /**
     * JDBC SENDS AT ONE CHOKE POINT (the third re-audit's MUST-FIX 1, 2026-11-12, as MongoDB's
     * {@link #theMongoDbDriverSendsAtOneChokePoint}): every statement made, prepared or called on a JDBC connection, and
     * every execution or batch of one ({@code jdbcSend}), is in {@code JdbcStatements.send} and nowhere else of the
     * product, by a call or a reference; and {@code send} takes the plan's statement ({@code PlannedSql}). Until then
     * each act of {@code JdbcStatements} prepared and executed for itself, so a private helper beside them could run
     * {@code c.createStatement().execute("SET search_path TO x")} -- the version check's shape, on JDBC -- with every
     * guard green: {@link #aSessionsStatementsTakeNoText} reflected over the interface alone, and the census's SENDS
     * act is per file. {@link #theJdbcRuleBitesAPlantedSend} shows it bites.
     */
    @Test
    void jdbcSendsAtOneChokePoint() {
        JDBC_SENDS_AT_ONE_POINT.check(CORE_PROD_CLASSES);
        java.util.List<String> sends = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaMethod m : CORE_PROD_CLASSES.get("com.legend.exec.JdbcStatements")
                .getMethods()) {
            if (m.getName().equals("send")) {
                sends.add(m.getRawParameterTypes().get(1).getName());
                for (com.tngtech.archunit.core.domain.JavaClass p : m.getRawParameterTypes()) {
                    org.junit.jupiter.api.Assertions.assertFalse(p.isAssignableTo(CharSequence.class),
                            "send takes no text: " + m.getFullName());
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("com.legend.executionplan.PlannedSql"), sends,
                "one send, its statement the plan's");
    }

    /** {@link #jdbcSendsAtOneChokePoint} fails on a class of exec's package that sends a statement of its own -- made
     *  and executed, prepared, and by a method reference ({@code exec.PlantedJdbcSend}, test classes planted for this
     *  alone). */
    @Test
    void theJdbcRuleBitesAPlantedSend() {
        for (Class<?> planted : java.util.List.of(com.legend.exec.PlantedJdbcSend.Executes.class,
                com.legend.exec.PlantedJdbcSend.Prepares.class, com.legend.exec.PlantedJdbcSend.ByReference.class)) {
            bites(JDBC_SENDS_AT_ONE_POINT, planted);
        }
    }

    /** Whether {@code access} is made from {@code owner}'s method {@code method}, or from a lambda javac made of its
     *  body. */
    private static boolean madeFrom(com.tngtech.archunit.core.domain.JavaAccess<?> access, String owner, String method) {
        return access.getOriginOwner().getName().equals(owner)
                && access.getOrigin().getName().matches(method + "|lambda\\$" + method + "\\$\\d+");
    }

    /** THE AUTHORED DOOR'S REACH (the rule of {@link #theAuthoredDoorIsReachedFromTheBoundaryAlone}): the planner's
     *  {@code Authored.plan} from {@code planner.Boundary.authored} alone, and that from the tab's export
     *  ({@code TabExports.authoredOrError}) alone: the native entry's door went with the hosts' 23a6882cf (the merge of
     *  2026-11-12 drops its allowance; the import still holds the native entry, so the rule proves it reaches neither). */
    static final com.tngtech.archunit.lang.ArchRule AUTHORED_DOOR = noClasses()
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("the authored door reached past the boundary") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    String target = access.getTargetOwner().getName() + "#" + access.getName();
                    if (target.equals("com.legend.planner.Authored#plan")) {
                        return !madeFrom(access, "planner.Boundary", "authored");
                    }
                    if (target.equals("planner.Boundary#authored")) {
                        // the tab's adapter, planner.TabExports again since the user's K2 ruling (2026-11-18; the
                        // edge's com.legend.edge.wasm.TabExports from F's census line A1, 2026-11-17, until then)
                        return !madeFrom(access, "planner.TabExports", "authoredOrError");
                    }
                    return false;
                }
            })
            .as("a person's own statement is planned through the boundary alone: Authored.plan from Boundary.authored,"
                    + " that from the tab's export alone");

    /**
     * THE AUTHORED DOOR IS REACHED FROM THE BOUNDARY ALONE (the third re-audit's SHOULD-FIX 5, 2026-11-12): a statement
     * a person wrote (Studio's SQL playground) is planned by {@code Authored.plan}, which only
     * {@code planner.Boundary.authored} calls, which only the tab's {@code authoredOrError} calls (the native entry's
     * door deleted, 2026-11-12) --
     * by a call or a reference, read from the classes of core, the boundary, the tab's adapter and the native entry
     * ({@code //core:authored_door_jars}). Until then the pin was a source regex
     * ({@code PlannedSqlTest.AUTHORED_JAVA_REFERENCE}), which {@code Authored::plan} or a static import passed.
     * {@link #theAuthoredDoorRuleBitesAPlantedCaller} shows it bites.
     */
    @Test
    void theAuthoredDoorIsReachedFromTheBoundaryAlone() {
        AUTHORED_DOOR.check(coreAndTheHostsDoors());
    }

    /**
     * THE PURE/V1 STYLE'S CALLERS (B7, the orchestrator's condition (2) on the {@code plainRaises} hook, 2026-11-17):
     * {@code edge.PureText.PURE_V1} -- legend-engine's unchecked raises written plain, the user's ruling "pure/v1
     * matches engine" -- is selected by the pure/v1 routes alone: the route module, the shipped server's runner and the
     * embedded hosts' execute halves. PCT's legend-pure run keeps {@code UPSTREAM}; the corpus and PCT's legend-engine
     * run have their own styles ({@code ENGINE_TESTS}, {@code ENGINE_PCT}: the edition program's step 3,
     * 2026-11-26); a new caller of PURE_V1 is a ruling, not an edit.
     */
    @Test
    void thePureV1StyleIsSelectedByThePureV1RoutesAlone() {
        java.util.Set<String> callers = new java.util.TreeSet<>();
        // the shipped server's runner stands in its own target (//core:edge_server), outside the imported jars: read from
        // the edge's test classpath, which holds it
        java.util.List<com.tngtech.archunit.core.domain.JavaClass> classes = new java.util.ArrayList<>();
        coreAndTheHostsDoors().forEach(classes::add);
        try {
            new ClassFileImporter().importClasses(Class.forName("com.legend.edge.EdgeServer")).forEach(classes::add);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("the shipped server's runner (//core:edge_server) is not on this test's"
                    + " classpath", e);
        }
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            for (com.tngtech.archunit.core.domain.JavaFieldAccess a : c.getFieldAccessesFromSelf()) {
                if (a.getTargetOwner().getName().equals("com.legend.edge.PureText") && a.getName().equals("PURE_V1")
                        && !a.getOriginOwner().getName().startsWith("com.legend.edge.PureText")) {
                    callers.add(a.getOriginOwner().getName().replaceAll("\\$.*$", ""));
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(java.util.Set.of(
                "com.legend.edge.EdgeServer", "com.legend.edge.PureV1Routes", "com.legend.edge.wasm.EdgeBoundary")),
                callers, "PureText.PURE_V1 is selected by the pure/v1 routes alone (B7, 2026-11-17)");
    }

    /**
     * THE PRODUCT HAS ONE GRAMMAR (J21 of the edge audit, 2026-11-17, the user's ruling "yes to the rule"): legend-lite's
     * (the platform's own sources have theirs). Legend-engine's level -- its
     * refusals and its shapes -- is the parser's to define and the edge's to ask for, where the edge parses legend-engine's
     * protocol: no product parse is made at it. (1) Outside the parser and the edge nothing names
     * legend-engine's level. (2) The parsers' level-less text-to-JSON entries, which are legend-engine's
     * ({@code PmcdParser.parseDocument}/{@code parseModel}/{@code parseSections}, {@code SpecParser.parseLambda}/
     * {@code lambdaJson}), are reached outside the parser through the parse door's engine entries alone, and (3) those
     * ({@code door.Parse.engineDocumentJson}/{@code engineLambdaJson}) by the edge alone. A new caller is a ruling.
     */
    @Test
    void legendEnginesGrammarIsTheEdgesAlone() {
        java.util.Set<String> engineEntries = java.util.Set.of(
                "com.legend.parser.PmcdParser.parseDocument(java.lang.String)",
                "com.legend.parser.PmcdParser.parseDocument(java.lang.String, boolean)",
                "com.legend.parser.PmcdParser.parseModel(java.lang.String)",
                "com.legend.parser.PmcdParser.parseSections(java.lang.String)",
                "com.legend.parser.SpecParser.parseLambda(java.lang.String)",
                "com.legend.parser.SpecParser.lambdaJson(java.lang.String, boolean)");
        java.util.Set<String> edgeDoor = java.util.Set.of(
                "com.legend.door.Parse.engineRecords(java.lang.String)",
                "com.legend.door.Parse.engineDocumentJson(java.lang.String)",
                "com.legend.door.Parse.engineLambdaJson(java.lang.String)");
        java.util.List<String> bad = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : coreAndTheHostsDoors()) {
            String origin = c.getName().replaceAll("\\$.*$", "");
            boolean parser = origin.startsWith("com.legend.parser.");
            boolean edge = origin.startsWith("com.legend.edge.");
            for (com.tngtech.archunit.core.domain.JavaFieldAccess a : c.getFieldAccessesFromSelf()) {
                if (!parser && !edge && a.getTargetOwner().getName().equals("com.legend.parser." + "GrammarLevel")
                        && a.getName().equals("LEGEND" + "_ENGINE")) {
                    bad.add(origin + " names legend-engine's grammar level");
                }
            }
            for (com.tngtech.archunit.core.domain.JavaMethodCall call : c.getMethodCallsFromSelf()) {
                String target = call.getTarget().getFullName().replace(",", ", ");
                if (!parser && engineEntries.contains(target)
                        && !(origin.equals("com.legend.door.Parse") && call.getOrigin().getName().startsWith("engine"))) {
                    bad.add(origin + "." + call.getOrigin().getName() + " calls " + target);
                }
                if (!edge && edgeDoor.contains(target)) {
                    bad.add(origin + "." + call.getOrigin().getName() + " calls " + target);
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), bad,
                "legend-engine's grammar is the edge's alone: the product has one grammar (J21, 2026-11-17)");
    }

    /** The classes of core, of the hosts' doors and of the edge ({@code //core:product_jars},
     *  {@code //core:authored_door_jars} -- the boundary, the tab's adapter, the native entry, the JVM's and the zone
     *  probe's mains, the SDLC's grammar, the edge's boundary and tab -- and {@code //core:edge_jars}), the import
     *  checked to hold each door. */
    private static JavaClasses coreAndTheHostsDoors() {
        java.util.List<java.util.jar.JarFile> jars = new java.util.ArrayList<>();
        try {
            // the edge's jar too (phase D's D1.0b, merged with C4's rule 2026-11-15): a caller outside the planners
            for (String property : java.util.List.of("legend.product.jars", "legend.authored.jars", "legend.edge.jars")) {
                for (java.nio.file.Path jar : com.legend.testing.Runfile.listed(property)) {
                    jars.add(new java.util.jar.JarFile(jar.toFile()));
                }
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        JavaClasses classes = new ClassFileImporter().importJars(jars);
        // each door of //core:authored_door_jars (the JVM's and the zone probe's mains and the SDLC's grammar since the C.5
        // review, 2026-11-17: a jar dropped from the list turned nothing red); the tab's adapter planner.TabExports again,
        // the engine module's entry beside it (the user's K2 ruling, 2026-11-18: "Product root, edge opt-in")
        for (String door : java.util.List.of("planner.Boundary", "planner.TabExports",
                "com.legend.edge.wasm.EngineExports", "com.legend.nativelib.Compiler", "planner.JvmMain", "planner.ZoneMain",
                "com.legend.sdlc.grammar.CoreGrammar", "com.legend.edge.wasm.EdgeBoundary")) {
            org.junit.jupiter.api.Assertions.assertTrue(classes.contain(door), "the import holds " + door);
        }
        return classes;
    }

    /** {@link #theAuthoredDoorIsReachedFromTheBoundaryAlone} fails on a class that plans a person's statement past the
     *  boundary, by a call and by a reference ({@code planner.PlantedAuthoredCaller}, test classes planted for this
     *  alone). */
    @Test
    void theAuthoredDoorRuleBitesAPlantedCaller() {
        bites(AUTHORED_DOOR, com.legend.planner.PlantedAuthoredCaller.Calls.class);
        bites(AUTHORED_DOOR, com.legend.planner.PlantedAuthoredCaller.ByReference.class);
    }

    /** The MongoDB driver's types whose methods reach the server (a command, a cursor's opening, a session): the
     *  synchronous driver's and the reactive one's, by name -- the driver is not imported, a call's owner is named.
     *  {@code MongoClient}'s {@code getDatabase} and {@code close} are the connector's opening and closing, pinned in
     *  {@link #MONGODB_DRIVER_REGISTER}. */
    private static final String MONGODB_SENDS = "com\\.mongodb\\.(client|reactivestreams\\.client)\\.(MongoDatabase"
            + "|MongoCollection|MongoCluster|MongoClient|ClientSession|\\w*Iterable|\\w*Publisher)|com\\.mongodb\\.(DB"
            + "|DBCollection)";

    /** THE MONGODB CHOKE POINT (the rule of {@link #theMongoDbDriverSendsAtOneChokePoint}). */
    static final com.tngtech.archunit.lang.ArchRule MONGODB_SENDS_AT_ONE_POINT = noClasses()
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("a MongoDB driver call that reaches the server,"
                    + " outside MongoDbStatements.send") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    String owner = access.getTargetOwner().getName();
                    if (!owner.matches(MONGODB_SENDS)) {
                        return false;
                    }
                    if (owner.endsWith(".MongoClient")
                            && java.util.Set.of("getDatabase", "close").contains(access.getName())) {
                        return false;
                    }
                    return !(access.getOriginOwner().getName().equals("com.legend.exec.MongoDbStatements")
                            && access.getOrigin().getName().equals("send"));
                }
            })
            .as("the MongoDB driver reaches the server from MongoDbStatements.send alone, which takes the plan's"
                    + " statement");

    /**
     * THE MONGODB DRIVER SENDS AT ONE CHOKE POINT (the C final audit's J3, the user's question of 2026-11-12: "how do we
     * stop this from actually being able to be added without loud alarm bells?"): every call of the MongoDB driver that
     * reaches the server -- a database's or a collection's command, aggregate, find, insert, update, delete, bulk write,
     * an iterable's opening, a client's session ({@link #MONGODB_SENDS}) -- is made in {@code MongoDbStatements.send}
     * and nowhere else, by a call or a reference; and {@code send} takes the plan's statement ({@code PlannedSql}),
     * never a document exec built. Until then the session's check sent {@code buildInfo}, a command of its own, and
     * nothing noticed. {@link #theMongoDbDriverIsUsedAsTheRegisterSays} pins every other call into the driver, class by
     * class; {@link #theMongoDbRuleBitesAPlantedCommand} shows this bites.
     */
    @Test
    void theMongoDbDriverSendsAtOneChokePoint() {
        MONGODB_SENDS_AT_ONE_POINT.check(CORE_PROD_CLASSES);
        // the one method takes the plan's statement
        java.util.List<String> sends = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaMethod m : CORE_PROD_CLASSES.get("com.legend.exec.MongoDbStatements")
                .getMethods()) {
            if (m.getName().equals("send")) {
                sends.add(m.getRawParameterTypes().get(0).getName());
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("com.legend.executionplan.PlannedSql"), sends,
                "one send, taking the plan's statement");
    }

    /** {@link #theMongoDbDriverSendsAtOneChokePoint} fails on a class of exec's package that sends a command of its own
     *  ({@code exec.PlantedMongoCommand}: the version check, compiled against the driver in {@code //core:mongodb_planted},
     *  read from this test's classpath by its class file). */
    @Test
    void theMongoDbRuleBitesAPlantedCommand() {
        java.net.URL planted = ArchitectureTest.class.getClassLoader().getResource(
                "com/legend/exec/PlantedMongoCommand.class");
        org.junit.jupiter.api.Assertions.assertNotNull(planted, "the planted class is on the classpath");
        AssertionError failed = org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class,
                () -> MONGODB_SENDS_AT_ONE_POINT.check(new ClassFileImporter().importUrl(planted)));
        org.junit.jupiter.api.Assertions.assertTrue(failed.getMessage().contains("was violated"), failed.getMessage());
    }

    /** Every product class's calls into the MongoDB driver ({@code com.mongodb..}), pinned: the connector opens and
     *  closes a client, the statements send (at {@code send} alone) and read their cursor, the decoder reads nothing of
     *  the driver's. A new call is a new line here, dated -- never an edit in passing. */
    private static final java.util.Map<String, java.util.Set<String>> MONGODB_DRIVER_REGISTER = java.util.Map.of(
            // opens a client on the declared server (its settings, its credential) and closes it
            "com.legend.exec.MongoDbConnector", java.util.Set.of("MongoClientSettings#builder",
                    "MongoClientSettings$Builder#applyToClusterSettings", "MongoClientSettings$Builder#build",
                    "MongoClientSettings$Builder#credential", "MongoCredential#createCredential", "ServerAddress#<init>",
                    "client.MongoClient#close", "client.MongoClient#getDatabase", "client.MongoClients#create",
                    "connection.ClusterSettings$Builder#hosts", "connection.ClusterSettings$Builder#serverSelectionTimeout"),
            // sends the plan's statement (send alone: theMongoDbDriverSendsAtOneChokePoint), closes its cursor, reads a
            // failure's text
            "com.legend.exec.MongoDbStatements", java.util.Set.of("MongoException#getMessage",
                    "client.AggregateIterable#iterator", "client.AggregateIterable#let", "client.MongoCollection#aggregate",
                    "client.MongoCursor#close", "client.MongoDatabase#aggregate", "client.MongoDatabase#getCollection",
                    "client.MongoDatabase#runCommand"));

    /**
     * THE MONGODB DRIVER'S CENSUS (the C final audit's J3, 2026-11-12; as {@code JdbcSurfaceCensusTest} is JDBC's):
     * every call of a product class into {@code com.mongodb..} -- the driver, not BSON's values -- by class, held equal
     * to {@link #MONGODB_DRIVER_REGISTER}.
     */
    @Test
    void theMongoDbDriverIsUsedAsTheRegisterSays() {
        java.util.Map<String, java.util.Set<String>> found = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            for (com.tngtech.archunit.core.domain.JavaAccess<?> a : c.getAccessesFromSelf()) {
                String owner = a.getTargetOwner().getName();
                if (owner.startsWith("com.mongodb.")) {
                    found.computeIfAbsent(c.getName().replaceAll("\\$.*", ""), k -> new java.util.TreeSet<>())
                            .add(owner.substring("com.mongodb.".length()) + "#" + a.getName());
                }
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeMap<>(MONGODB_DRIVER_REGISTER), found,
                "the MongoDB driver's census");
    }

    /**
     * A SESSION'S STATEMENTS TAKE NO TEXT BUT THE PLAN'S (the C checkpoint's MUST-FIX 1, 2026-11-12): every method of
     * {@code exec.Statements} that sends a statement takes a {@link com.legend.executionplan.PlannedSql}, and none takes
     * a {@code String} -- but {@code readsFile}'s second argument, the runner's verified copy's path, which the
     * statement's one {@code ?} binds (a value, never text sent). An overload taking a {@code String} would let a runner
     * send its own text past {@link #onlyThePlansReadersMintPlannedSql}.
     */
    @Test
    void aSessionsStatementsTakeNoText() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), textParameters(com.legend.exec.Statements.class),
                "a session's statements take a PlannedSql, never text");
    }

    /** {@link #aSessionsStatementsTakeNoText} finds a seam whose method takes a {@code String}, and one whose method
     *  takes another text ({@code exec.PlantedTextStatements}, a test interface planted for this alone; the third
     *  re-audit, 2026-11-12: until then the check had none, and read {@code String} alone). The implementations' own
     *  sends are {@link #jdbcSendsAtOneChokePoint}'s and {@link #theMongoDbDriverSendsAtOneChokePoint}'s. */
    @Test
    void theNoTextCheckFindsAPlantedTextParameter() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("execute#0", "executeText#0"),
                textParameters(com.legend.exec.PlantedTextStatements.class));
    }

    /** Each method of {@code seam} and the index of each parameter that is text (a {@code CharSequence}), sorted --
     *  but {@code readsFile}'s second, the runner's verified copy's path, which the statement's one {@code ?} binds (a
     *  value, never text sent). */
    private static java.util.List<String> textParameters(Class<?> seam) {
        java.util.List<String> textual = new java.util.ArrayList<>();
        for (java.lang.reflect.Method m : seam.getMethods()) {
            Class<?>[] ps = m.getParameterTypes();
            for (int i = 0; i < ps.length; i++) {
                if (CharSequence.class.isAssignableFrom(ps[i]) && !(m.getName().equals("readsFile") && i == 1)) {
                    textual.add(m.getName() + "#" + i);
                }
            }
        }
        java.util.Collections.sort(textual);
        return textual;
    }

    /** Grammar cursors and section parsers are parse-time machinery. Since C5-J item 1 (2026-11-15) their users outside
     *  the parser are the parse doors ({@code com.legend.door}, which asks the run's wall) and the IDE (its document door
     *  and its indexer's token readers): the root's driver, the platform's bootstrap parse and the server shell, each a
     *  sanctioned user until then, reach the parser through a door ({@link #everyParseIsReachedThroughADoorThatAsks}). */
    @Test
    void parseMachineryIsUsedOnlyWhereSanctioned() {
        noClasses()
            .that().resideOutsideOfPackages(
                    "com.legend.parser..", "com.legend.ide..",
                    // the parse doors (C5-J item 1, 2026-11-15): until then the root's driver, the platform's
                    // bootstrap parse (builtin) and the server shell, which receives raw Pure text over HTTP, were
                    // sanctioned here; each parses through a door now
                    "com.legend.door")
            .should().dependOnClassesThat().haveNameMatching(
                    // (MappingGrammarParser and RelationalGrammarParser: deleted 2026-08-08, b23f687579 -- their
                    // alternatives named nothing; gone 2026-11-18, the review of 11de9ae229)
                    "com\\.legend\\.parser\\.(ElementParser|SpecParser"
                    + "|TokenStreamCursor)(\\$.*)?")
            .as("Invariant 6i: grammar parsers/cursors live and die at parse"
              + " time (the parse doors and the IDE are the sanctioned users)")
            .check(CORE_PROD_CLASSES);
    }

    @Test
    void cachesAreFunneledToContentAddressedStore() {
        noClasses()
            .that().resideOutsideOfPackage("com.legend.cache")
            .should().haveSimpleNameEndingWith("Cache")
            .orShould().haveSimpleNameEndingWith("Store")
            .as("Invariant 3: caches must be content-addressed — put them in "
              + "com.legend.cache on ContentStore (Hash-keyed). See core/README.md.")
            .check(CORE_PROD_CLASSES);
    }

    /**
     * <strong>Invariant 3, field level (D5).</strong> The class-name rule
     * above is a funnel a FIELD walks straight past: ConnectionResolver's
     * {@code static Map CACHE} was a name-/version-keyed cache with a
     * check-then-act race and no reviewer, invisible to a {@code *Cache}
     * class-name check. A declared-type ArchUnit rule cannot close this
     * either — every field spells {@code Map<...>} whether the value is
     * {@code Map.of(...)} or {@code new ConcurrentHashMap<>()} — so this
     * guard reflects on the RUNTIME VALUES: every static collection field
     * outside {@code com.legend.cache} must hold an immutable collection,
     * or appear in the register below with a written justification.
     *
     * <p>Register discipline (see the corpus ratchets): rows only move
     * with same-commit justification; write-once init tables are burn-down
     * candidates (wrap in {@code Map.copyOf} and delete the row).
     */
    /**
     * <strong>V3 (OPEN_REGISTER) — the host verdict is referee-only.</strong>
     * The ratified dual-verdict design: the DB byte compare is the
     * verdict of record; the host lattice ({@code PureAsserts}) and the
     * canonical instruments ({@code CanonicalForm}/{@code
     * CanonicalDivergence}) exist ONLY at the verdict/referee seam. No
     * other production class may reach them — a new dependent means a
     * product path started making pure-equality decisions in Java,
     * which is the disease the whole verdict program deletes. Tests
     * (the harness IS the referee) are exempt by scope.
     */
    // (THE SNIFF-STOP PIN, spellingDecodeIsLabelDriven -- LiteralText.parse reachable only from the LITERAL slot's
    // decode arms -- left with its subject on 2026-10-29, the result boundary program's track L, L2: the LITERAL
    // spelling carrier, its parser and the decoders' arms are deleted; a mixed value is a tagged value, read in its
    // slot, and no cell is parsed by its text's shape.)

    // (theCompatibilityJsonReaderIsTheJudgesAlone, register S144's rule that no product class read json-simple's
    // grammar, edge.JsonSimpleGrammar: left with its subject 2026-11-24, B3 step 2 of the compatibility program -- the
    // grammar is deleted, the judges read strict JSON on every route, and the two goldens it read past are cleaned at the
    // edge's test-body door before planning)

    /** The rule repointed by the edge audit's K16 (2026-11-17) bites a planted product class that reads a canonical
     *  instrument outside the verdict seam ({@code planner.PlantedVerdictReach}); the failure names the planted class.
     *  (Its twin for S144, json-simple's grammar, left with its subject 2026-11-24, B3 step 2.) */
    @Test
    void theRepointedJudgeRulesBite() {
        JavaClasses planted = new ClassFileImporter().importClasses(com.legend.planner.PlantedVerdictReach.class);
        org.junit.jupiter.api.Assertions.assertEquals(1, planted.size(), "the planted class is imported");
        for (com.tngtech.archunit.lang.ArchRule rule : java.util.List.of(hostVerdictRule())) {
            AssertionError e = org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class,
                    () -> rule.check(planted), rule.getDescription());
            org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("com.legend.planner.PlantedVerdictReach"),
                    rule.getDescription() + ": " + e.getMessage());
        }
    }

    @Test
    void hostVerdictIsReachableOnlyFromTheVerdictSeam() {
        hostVerdictRule().check(CORE_PROD_CLASSES);
    }

    static com.tngtech.archunit.lang.ArchRule hostVerdictRule() {
        return noClasses()
            .that().doNotHaveFullyQualifiedName("com.legend.testplan.AssertVerdicts")
            // task #27 (2026-09-21): the verdict seam's two arms — the host judge
            // (Java compare over database rows) and the database judge (the verdict
            // statement) — split out of the router
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.HostJudge")
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.DatabaseJudge")
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.AssertErrorNative")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.PureAsserts")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.TdsCompare")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.CanonicalForm")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.CanonicalDivergence")
            // the four's own nested classes (CanonicalForm$Result's variants implement it; PureAsserts has none)
            .and().haveNameNotMatching("com\\.legend\\.testexec\\.(CanonicalForm|CanonicalDivergence|Equality)\\$.*")
            // THE SEAM'S RUN HALF (measured 2026-11-17, when the rule was repointed from the deleted judge package -- the
            // edge audit's K16): since slice 5 (2026-11-09) the judges are planned in testplan and run in testexec, and
            // these are the run's judges -- the host judge's judgments, an assert's run, the database judge's verdicts --
            // and the host forms that say how the host judge compares numbers across kinds (a hook, HOOK-RULED)
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.HostJudgments")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.AssertRuns")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.DatabaseVerdicts")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.HostForms")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.LiteHostForms")
            // the host judge's failed asserts as records (census J29's HostWords and LiteHostWords until 2026-11-21, item
            // 3's S2): each a record of a verdict over Equality's typed grids, never deciding one
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.AssertRecords")
            // testdatagen composes seed SOURCE TEXT via the ONE repr
            // owner — spelling, never an equality decision
            .and().doNotHaveFullyQualifiedName("com.legend.testdatagen.TestDataGenerator")
            // (exec.JsonCompare, the one wire-tree walker of P2-4/P2-6, was exempted here until 2026-10-30: the class
            // was deleted long before -- the ledger's Equality row records it gone -- and the D71 audit found the
            // exemption naming nothing; deleted, a dated note)
            // JUDGING_TWO_MODES step 2: the host judge and the service-test
            // judge are the seam's own (Equality decides; the edge's EqualToJson, moved from test.TestAssertions
            // 2026-11-17 with J11's residue, reads its one float bound)
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.Equality")
            .and().doNotHaveFullyQualifiedName("com.legend.edge.EqualToJson")
            // leg 3.4 (2026-09-20): the verdict seam's SENDING arm — the
            // body's deferred verdict statements as one statement; it
            // counts the census rows the arm counted at the assert
            // (raised, unjudged) and decides nothing (the row's judgment
            // is injected from AssertVerdicts)
            .and().doNotHaveFullyQualifiedName("com.legend.testplan.VerdictBatch")
            // the batch's planned half (the test-is-the-product plan's M7, 2026-11-01) is data since the plan-as-data
            // design's step 5 (2026-11-08): its root loop is the plan's and runs in RootLoops, which makes the census
            // calls the planned half made (raised, unjudged); it decides nothing -- the row's judgment is handed in
            // (com.legend.testexec.DatabaseVerdicts.verdictOf), its appeal heard by number
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.RootLoops")
            .and().doNotHaveFullyQualifiedName("com.legend.testexec.RootLoops$Run")
            // (com.legend.testexec.Appeals, a body's held appeals: moved to the edge with the referee, census C2,
            // 2026-11-17 -- its exemption named nothing here, deleted with the K16 repoint)
            // the four live in com.legend.testexec since the judge package's deletion (slice 5, 2026-11-09); the rule
            // read com.legend.judge until 2026-11-17, a package no class is in -- it named nothing (the edge audit's
            // K16, CanonicalDivergence among the four); its exemptions already named them in testexec
            .should().dependOnClassesThat().haveNameMatching(
                "com\\.legend\\.testexec\\.(PureAsserts|CanonicalForm|CanonicalDivergence|Equality)(\\$.*)?")
            .as("V3: host-verdict classes are reachable only from the"
                    + " verdict/referee seam — register a new dependent"
                    + " consciously or route through the DB byte verdict");
    }

    /**
     * Invariant 3 (field level, bytecode): every STATIC field of the product is {@code final}. It replaces the
     * line-based regex {@code CodeShapeGuardrailTest.noStaticMutableState}, which a declaration split over two lines
     * escaped ({@code CanonicalDivergence.CONTEXT_SOURCE}, execution plan W0.2(d)). Its known limit: a final field may
     * still hold a mutable object (a queue, a map, an AtomicReference); collections are held by
     * {@link #staticStateIsConstantOrRegistered} holds the rest (2026-11-09: until then collections alone).
     */
    @Test
    void staticFieldsAreFinal() {
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields()
                .that().areStatic()
                // //testing is the test-support library (testonly), not the product
                .and().areDeclaredInClassesThat().resideOutsideOfPackage("com.legend.testing..")
                .should().beFinal()
                .as("Invariant 3: no assignable static state in the product")
                .check(CORE_PROD_CLASSES);
    }

    /** The kinds of static state the product may hold (the user's ruling of 2026-11-09: "do we want mutable state? fix
     *  all of it"): anything else is a constant -- immutable, or a registry sealed once its class initialised
     *  ({@code base.Sealed}). */
    private enum StaticKind {
        /** The run-time wall's thread-scoped depth (G4: proven at run time), the one thread-local of the product. */
        RUN_GUARD,
        /** A holder of the process's resources: the databases and sessions it keeps, a counter that names them. */
        RESOURCE,
        /** A memo of a pure function of constant inputs (the platform's tables, the boot model): an answer kept is the
         *  answer computed again. */
        CACHE,
        /** Measurement: a census's counters, samples and attribution label -- written by the product, read only by its
         *  own class's reports, never by a decision. */
        MEASUREMENT,
        /** A constant table held as an array for its speed (a digest's constants, a calendar's names): private, never
         *  written after its class initialised. */
        CONSTANT_ARRAY
    }

    /** THE STATIC STATE REGISTER (2026-11-09; until then {@code staticCollectionStateIsImmutableOrRegistered}, which saw
     *  collections alone -- an atomic, an array, a shared dialect, a session store passed it): every static field of the
     *  product holding a mutable object after its class initialised, by kind. Exact in both directions. */
    private static final java.util.Map<String, StaticKind> STATIC_STATE = java.util.Map.ofEntries(
            java.util.Map.entry("com.legend.base.RunScope.DEPTH", StaticKind.RUN_GUARD),
            java.util.Map.entry("com.legend.base.RunScope.PLANNING", StaticKind.RUN_GUARD),
            java.util.Map.entry("com.legend.base.RunScope.JUDGING", StaticKind.RUN_GUARD),
            // 2026-11-12 (C1's second half, the C checkpoint's code audit SHOULD-FIX 4): the running execution's id, set
            // as a run enters and cleared as it closes -- the run scope's own state, beside its depth. Kept the same day
            // (the exec-id item, C4): it now holds the id the run's DOOR minted and passed in (RunScope.enter(id)), read
            // three calls deep by the statements' stamps and the trace; it mints none (execMakesNoValueOfItsOwn)
            java.util.Map.entry("com.legend.base.RunScope.EXECUTION", StaticKind.RUN_GUARD),
            // the databases the process keeps: the server's project databases, the plans' own and named ones
            java.util.Map.entry("com.legend.exec.PlanSessions.SHARED", StaticKind.RESOURCE),
            java.util.Map.entry("com.legend.exec.PlanSessions.NAMED", StaticKind.RESOURCE),
            java.util.Map.entry("com.legend.exec.PlanSessions.PROJECTS", StaticKind.RESOURCE),
            java.util.Map.entry("com.legend.exec.PlanSessions.ATTEMPTS", StaticKind.RESOURCE),
            // the current system database of each engine, leased per run (hole 2)
            java.util.Map.entry("com.legend.exec.SystemDatabase.CURRENT", StaticKind.RESOURCE),
            // a private in-memory database's unique name
            java.util.Map.entry("com.legend.exec.H2Connector.PRIVATE_IDS", StaticKind.RESOURCE),
            // the boot model compiled once; a bare name's referents and a built call's names over the platform's tables
            java.util.Map.entry("com.legend.Compiler.BOOT", StaticKind.CACHE),
            // a library's text compiled once a process, by its content (the timeseries branch's A5, docs/TS_V1_PROGRAM
            // A5; registered at main's merge (#92) into it, 2026-11-09): an answer kept is the answer computed again
            java.util.Map.entry("com.legend.Compiler.LIBRARIES", StaticKind.CACHE),
            java.util.Map.entry("com.legend.compiler.BareNames.REFERENTS", StaticKind.CACHE),
            java.util.Map.entry("com.legend.compiler.NameResolver.BUILT", StaticKind.CACHE),
            java.util.Map.entry("com.legend.diagnostics.Census.COUNTS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.diagnostics.Census.KEYED", StaticKind.MEASUREMENT),
            // (Census.FALLBACK_REASONS and the test runner's counts: TestCensus's since 2026-11-30, step 9, S8's
            // deferral -- re-pointed and one counter array split in two, not new state)
            java.util.Map.entry("com.legend.testexecutionplan.TestCensus.FALLBACK_REASONS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexecutionplan.TestCensus.COUNTS", StaticKind.MEASUREMENT),
            // the Arrow framer's constants (2026-11-09, the follow-up audit: //arrow_ipc joins the product's jars)
            java.util.Map.entry("com.legend.arrowipc.ArrowIpc.END", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.arrowipc.ZstdFrame.MAGIC", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.diagnostics.Census.UNPLANNED_ASSERTS", StaticKind.MEASUREMENT),
            // 2026-11-12 (E-1, the user's ruling: the lean-SQL sets' capture out of the product): the planner's one typed
            // observer, none in the product, a test harness's installed (com.legend.leansql.QueryCaptureListener)
            java.util.Map.entry("com.legend.planner.PlanningObserver$Installed.OBSERVER", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.base.Attribution.LABEL", StaticKind.MEASUREMENT),
            // (VerdictCensus's three, re-pointed 2026-11-30, step 9: the core's diagnostics until then)
            java.util.Map.entry("com.legend.testexecutionplan.VerdictCensus.CURRENT_FAMILY", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexecutionplan.VerdictCensus.SQL_CENSUS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexecutionplan.VerdictCensus.CHANNEL_SEEN", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.SAMPLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.DISAGREE_SAMPLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_FORMS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_DECLINES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_SAMPLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_SIDE_ROWS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.V7_DECLINE_WITNESSES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.testexec.CanonicalDivergence.QUARANTINED_WALL_TESTS",
                    StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.probe.Shadow.SEEN", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.probe.Shadow.TABLES", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.probe.Shadow.ROWS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.edge.StableScanOrder.FIRINGS", StaticKind.MEASUREMENT),
            java.util.Map.entry("com.legend.sql.dialect.SQLite.MONTHS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SQLite.DAYS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SqliteDigests.MD5_K", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SqliteDigests.MD5_S", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.sql.dialect.SqliteDigests.SHA256_K", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.cache.Sha256.K", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.cache.Sha256.H0", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.protocol.sql.iq.IqFunctions.MONTHS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.protocol.sql.iq.IqFunctions.WEEKDAYS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.protocol.sql.iq.IqFunctions.WEEK_STARTS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.lexer.TokenStream.TOKEN_TYPES", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.DATA_TYPE_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.OP_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.PLAN_NODE_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.CONNECTION_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.DATASOURCE_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.VS_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.ACTIVITY_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.builtin.SystemMetamodel.ELEMENT_KINDS", StaticKind.CONSTANT_ARRAY),
            java.util.Map.entry("com.legend.lowering.DateFormats.FORMAT_TOKENS", StaticKind.CONSTANT_ARRAY));

    /**
     * NO STATIC STATE BUT THE REGISTER'S (the user's ruling of 2026-11-09, "do we want mutable state? fix all of it"):
     * every static field of the product is read after its class initialised, and the object it holds is a constant --
     * immutable, a lambda, a record or an enum, or a registry sealed once built ({@code base.Sealed}) -- or a field of
     * {@link #STATIC_STATE}, by kind, and private (no other class reaches it: a census is read through its own reports,
     * never by a decision; a cache or a resource through its class's methods). The register is exact: an entry whose
     * field now holds a constant is stale.
     */
    @Test
    void staticStateIsConstantOrRegistered() throws Exception {
        java.util.List<String> violations = new java.util.ArrayList<>();
        java.util.Set<String> seen = new java.util.TreeSet<>();
        // the edge's classes too (W6, 2026-11-16: StableScanOrder's census moved to com.legend.edge, its own jar)
        for (com.tngtech.archunit.core.domain.JavaClass jc : CORE_AND_EDGE_CLASSES) {
            Class<?> cls = loadedOrFound(jc.getName(), ArchitectureTest.class.getClassLoader(), violations);
            if (cls == null) {
                continue;
            }
            for (java.lang.reflect.Field f : cls.getDeclaredFields()) {
                if (!java.lang.reflect.Modifier.isStatic(f.getModifiers()) || f.isSynthetic()
                        || f.getType().isPrimitive()) {
                    continue;
                }
                String id = cls.getName() + "." + f.getName();
                f.setAccessible(true);
                String mutable = mutableObject(f.get(null), 0);
                StaticKind kind = STATIC_STATE.get(id);
                if (mutable == null) {
                    if (kind != null) {
                        violations.add(id + " is registered as " + kind + " but holds a constant (shrink the register)");
                    }
                    continue;
                }
                seen.add(id);
                if (kind == null) {
                    violations.add(id + " holds mutable state, " + mutable + " (make it constant, or register its kind)");
                } else if (!java.lang.reflect.Modifier.isPrivate(f.getModifiers())) {
                    violations.add(id + " (" + kind + ") is not private: another class could read or write it");
                }
            }
        }
        java.util.Set<String> gone = new java.util.TreeSet<>(STATIC_STATE.keySet());
        gone.removeAll(seen);
        for (String id : gone) {
            if (violations.stream().noneMatch(v -> v.startsWith(id + " "))) {
                violations.add(id + " is registered but no longer exists (shrink the register)");
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(violations.isEmpty(),
                "no static state but the register's (constant, sealed, or registered by kind):\n  "
                        + String.join("\n  ", violations));
    }

    /**
     * The class {@code name} as {@code loader} loads it, or null with the finding added: a class whose initialiser fails,
     * or one the test JVM cannot load at all, is judged by no one, so it is a finding, never a class skipped (the
     * initialiser: the follow-up audit, 2026-11-09; an unloadable class: the review of C.11, S7, 2026-11-18 -- the rule
     * skipped it as "a class whose driver is not on the classpath", which let an imported jar go unjudged; measured
     * that day, no class of the product's and the edge's jars is unloadable on :guardrails_edge's classpath).
     */
    static Class<?> loadedOrFound(String name, ClassLoader loader, java.util.List<String> violations) {
        try {
            return Class.forName(name, true, loader);
        } catch (ExceptionInInitializerError e) {
            violations.add(name + "'s class initialiser fails: " + e.getCause());
        } catch (NoClassDefFoundError | ClassNotFoundException e) {
            violations.add(name + " cannot be loaded on the test's classpath (" + e + "): put its library on the"
                    + " runtime classpath, or its static state is judged by no one");
        }
        return null;
    }

    /** Planted: a class the loader cannot see is a finding, not a class skipped. */
    @Test
    void anUnloadableClassIsAFinding() {
        java.util.List<String> violations = new java.util.ArrayList<>();
        ClassLoader blind = new java.net.URLClassLoader(new java.net.URL[0], ClassLoader.getPlatformClassLoader());
        org.junit.jupiter.api.Assertions.assertNull(loadedOrFound("com.legend.ArchitectureTest", blind, violations));
        org.junit.jupiter.api.Assertions.assertEquals(1, violations.size(), violations.toString());
        org.junit.jupiter.api.Assertions.assertTrue(violations.get(0).startsWith(
                "com.legend.ArchitectureTest cannot be loaded on the test's classpath"), violations.get(0));
        java.util.List<String> none = new java.util.ArrayList<>();
        org.junit.jupiter.api.Assertions.assertEquals(ArchitectureTest.class,
                loadedOrFound("com.legend.ArchitectureTest", ArchitectureTest.class.getClassLoader(), none));
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), none);
    }

    /** Why {@code v} is mutable, or null for a constant. */
    private static @com.legend.base.Nullable String mutableObject(@com.legend.base.Nullable Object v, int depth) {
        // (deep enough for a registry of registries: depth 4, the follow-up audit of 2026-11-09 -- 2 until then)
        if (v == null || depth > 4) {
            return null;
        }
        Class<?> k = v.getClass();
        String n = k.getName();
        if (v instanceof com.legend.base.Sealed.Seal seal) {
            return seal.sealed() ? null : "an unsealed registry " + n;
        }
        if (k.isArray()) {
            return java.lang.reflect.Array.getLength(v) == 0 ? null : "an array " + k.getComponentType().getName();
        }
        // a holder first: an atomic counter is a Number (the guard's own gap, found on its first Bazel run, 2026-11-09)
        if (n.startsWith("java.util.concurrent.atomic.") || v instanceof ThreadLocal<?>
                || v instanceof StringBuilder) {
            return "a holder " + n;
        }
        // the JDK's own mutable values (the follow-up audit, 2026-11-09)
        if (v instanceof java.util.Random || v instanceof java.util.BitSet || v instanceof java.util.Date
                || v instanceof java.util.Calendar) {
            return "a mutable value " + n;
        }
        // a record and a lambda are as constant as what they hold: their fields are looked at below (the follow-up
        // audit, 2026-11-09: a record holding a list, a lambda capturing one, passed until then)
        if (k.isEnum() || v instanceof String || v instanceof Number || v instanceof Boolean
                || v instanceof Character || v instanceof Class) {
            return null;
        }
        if (v instanceof java.util.Collection<?> || v instanceof java.util.Map<?, ?>) {
            return n.startsWith("java.util.ImmutableCollections") || n.startsWith("java.util.Collections$Unmodifiable")
                    || n.startsWith("java.util.Collections$Empty") || n.startsWith("java.util.Collections$Singleton")
                    ? null : "a collection " + n;
        }
        if (n.startsWith("java.") || n.startsWith("javax.") || n.startsWith("jdk.") || n.startsWith("sun.")) {
            return null;
        }
        // the product's own object: mutable if it has a field that is not final, or holds something mutable
        for (Class<?> x = k; x != null && x != Object.class; x = x.getSuperclass()) {
            for (java.lang.reflect.Field f : x.getDeclaredFields()) {
                if (java.lang.reflect.Modifier.isStatic(f.getModifiers())) {
                    continue;
                }
                if (!java.lang.reflect.Modifier.isFinal(f.getModifiers())) {
                    return "an object " + n + " (its field " + f.getName() + " is not final)";
                }
                try {
                    f.setAccessible(true);
                    String inner = mutableObject(f.get(v), depth + 1);
                    if (inner != null) {
                        return "an object " + n + " (its field " + f.getName() + ": " + inner + ")";
                    }
                } catch (ReflectiveOperationException | RuntimeException e) {
                    return "an object " + n + " (its field " + f.getName() + " unreadable: " + e + ")";
                }
            }
        }
        return null;
    }

    /**
     * <strong>Invariant 7 — compiler work lives in the compiler.</strong>
     * Constructing (minting/rewriting) typed-HIR nodes IS compiler work:
     * it decides stamps and tree shape, the facts the whole stamp
     * discipline pins. Only the compiler layers — {@code compiler},
     * {@code resolver}, {@code normalizer}, {@code lowering} — may
     * construct {@code com.legend.compiler.spec.typed.*} nodes. Reading
     * (pattern-matching, dispatch) is fine anywhere: the executor
     * consumes the tree; it must not grow it.
     *
     * <p>ZERO exceptions BY DESIGN (user directive 2026-08-21: no pin
     * list, no mechanism a future change can quietly grow). The
     * original census found four violators, all evicted the same day —
     * the eviction patterns to reuse when execution-bound facts seem to
     * force a mint outside the compiler:
     * <ul>
     *   <li>REWRITE RULES move behind an SPI the executor implements —
     *       splice rules → {@code ResultEnvelopeSplice.Frames}
     *       (frame lookup / JDBC frame builds stay executor-side).</li>
     *   <li>β-machinery joins the one engine — {@code UserCallInliner}
     *       (bindStringParam, callArgumentFrame).</li>
     *   <li>Staged assembly splits pure-prepare / effects / pure-chain —
     *       {@code ExecuteChainAssembly} (the executor interleaves its
     *       execution-bound steps BETWEEN compiler calls).</li>
     *   <li>Misfiled passes just MOVE — {@code resolver.DriverPkAppend}.</li>
     *   <li>LATE BINDING is a plan step, never a compiler input: a raw
     *       grid's columns are a keyed plan's keys, read when it runs
     *       (the planner-driver seam program's S3c, 2026-10-30; until
     *       then {@code resolver.RawGridSchema} took GridProbe's probed
     *       roster through its {@code SchemaReferee}).</li>
     *   <li>Verdict-query synthesis is compiler emission —
     *       {@code VerdictQueries} builds; {@code AssertVerdicts}
     *       fetches and judges, minting nothing.</li>
     * </ul>
     */
    /**
     * T4.1 step 2 — the normalizer READS the one model index and writes
     * nothing into it: Phase E's facts (poisons, mixed unions, key
     * threads, the nullable census, the mapped-class set) ride its
     * products. The index's only mutators are the driver's gate calls
     * ({@code add}, {@code retainLegacySurface}); the five write channels
     * ({@code mappingPoisons}, {@code mixedUnions}, {@code unionKeyThreads},
     * {@code requiredNullableRows()}, {@code registerMappedClass}) no
     * longer exist, and this rule keeps the index free of public state so
     * they cannot come back as fields either.
     */
    @Test
    void normalizerNeverWritesIntoTheModelIndex() {
        NORMALIZER_WRITES_NO_INDEX.check(CORE_PROD_CLASSES);
        com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noFields()
            .that().areDeclaredIn(com.legend.compiler.ModelBuilder.class)
            .should().bePublic()
            .as("T4.1 invariant 5: the model index exposes no field a phase could write")
            .check(CORE_PROD_CLASSES);
    }

    /** T4.1 invariant 5 (the rule of {@link #normalizerNeverWritesIntoTheModelIndex}'s first half): a call or a
     *  reference ({@link #reachesCodeUnitWhere}). */
    static final com.tngtech.archunit.lang.ArchRule NORMALIZER_WRITES_NO_INDEX = noClasses()
            .that().resideInAPackage("com.legend.normalizer..")
            .should().accessTargetWhere(reachesCodeUnitWhere("ModelBuilder's add, retainLegacySurface or"
                    + " registerMappedClass", a -> a.getTargetOwner().getSimpleName().equals("ModelBuilder")
                            && a.getName().matches("add|retainLegacySurface|registerMappedClass")))
            .as("T4.1 invariant 5: the normalizer performs no write into the model index");

    @Test
    void typedNodesAreMintedOnlyByCompilerLayers() {
        TYPED_NODES_MINTED_BY_THE_COMPILER.check(CORE_PROD_CLASSES);
    }

    /** Invariant 7 (the rule of {@link #typedNodesAreMintedOnlyByCompilerLayers}): a typed node's constructor by a
     *  call or a reference ({@link #reachesCodeUnitWhere}; B of the A/B/C PR missed this callCodeUnitWhere rule). */
    static final com.tngtech.archunit.lang.ArchRule TYPED_NODES_MINTED_BY_THE_COMPILER = noClasses()
            .that().resideOutsideOfPackages(
                    "com.legend.compiler..",
                    "com.legend.resolver..",
                    "com.legend.normalizer..",
                    "com.legend.lowering..")
            .should().accessTargetWhere(reachesCodeUnitWhere("a typed node's constructor",
                    a -> a.getName().equals("<init>")
                            && a.getTargetOwner().getPackageName().equals("com.legend.compiler.spec.typed")))
            .as("Invariant 7: typed-HIR nodes are minted only by the compiler"
                    + " layers (compiler/resolver/normalizer/lowering) — the"
                    + " pinned exceptions only shrink; see the rule javadoc");

    /**
     * <strong>THE PROGRAM IS PARSED ONCE.</strong> Protocol nodes
     * ({@code com.legend.protocol..}: value specifications, type expressions,
     * multiplicities) are constructed by the PARSER (text &rarr; protocol), by
     * the NORMALIZER (protocol &rarr; protocol, the pre-typing phase) and by the
     * protocol package's own helpers &mdash; nowhere else. A driver, a judge, a
     * generator or a resolver that spells Pure by hand in AST form injects a
     * program below the parser (user, 2026-09-22: "nothing can create protocol
     * except the one place that is allowed").
     *
     * <p>The compiler-layer desugaring sites that construct protocol today are
     * the MEASURED DEBT in {@link #PROTOCOL_DESUGAR_DEBT} (a typer that rewrites
     * syntax while typing; the driver wrapping parsed statements into a query
     * lambda; the test runners spelling a test call / a parameter let). Each row
     * only shrinks (a shrink is recorded in the same commit); a class absent from
     * the map constructs NONE. Counted from bytecode (every constructor call whose
     * target is a protocol class, lambdas included), never from text.
     */
    private static final java.util.Map<String, Integer> PROTOCOL_DESUGAR_DEBT =
            new java.util.TreeMap<>(java.util.Map.ofEntries(
                    // MEASURED 2026-09-22 (the day the rule was pinned), 34 classes /
                    // 389 constructor calls. The typer and its checkers rewrite syntax
                    // while typing (the bulk); the driver wraps parsed statements into
                    // the query lambda (Compiler 2); the test runners spell the test
                    // call and a parameter let (2 + 2); the lineage and the model
                    // builder carry 2 + 4. Owed: each family moves into the parser or
                    // the normalizer, and its row goes to 0 in that commit. The
                    // driver's own hand-built view accessor (StatementExecutor, 4)
                    // was deleted the day this was pinned — it is not a row.
                    // RE-PINNED 2026-10-10 (L7 "resolve once" step 3): every AppliedFunction construction in
                    // compiler/, validation/ moved into Calls (179 by script, 25 by hand; the design note's
                    // §11); the rows below are the other protocol nodes those classes still build (lambdas,
                    // variables, column specs, collections) at the measured counts, shrink-only as before
                    java.util.Map.entry("com.legend.Compiler", 2),
                    java.util.Map.entry("com.legend.compiler.DerivedProps", 3),
                    java.util.Map.entry("com.legend.compiler.LiteralMapUnroll", 2),
                    java.util.Map.entry("com.legend.compiler.NameResolver", 30),
                    java.util.Map.entry("com.legend.compiler.StatementInline", 5),
                    java.util.Map.entry("com.legend.compiler.element.TypeClassifier", 1),
                    java.util.Map.entry("com.legend.compiler.spec.AlphaRename", 7),
                    java.util.Map.entry("com.legend.compiler.spec.CallShapes", 4),
                    // ADDED 2026-10-28 (PR #77's checks lane: two rows its S112 and S114 commits had grown, never run
                    // locally): a function generic over relations is expanded at each call, its parameters substituted,
                    // so its body's own column names are known only then -- ColumnHygiene renames them (a ColSpec, its
                    // array, a property read: 3; AlphaRename's binder rename at the same moment, the same shape) and
                    // ReadChecker typed `$r->read(~col)` by building the read `$r.col` (1). Neither could move before
                    // the typer while the expansion is the typer's (docs/SEMANTICS_REGISTER.md S112, S114).
                    // SHRUNK 2026-10-28 (the user, the same day: "fix this"): ReadChecker's row went -- it types the
                    // row and reads its column through Typer.rowColumn, the method `$r.col` itself types by, and
                    // builds nothing
                    java.util.Map.entry("com.legend.compiler.spec.ColumnHygiene", 3),
                    java.util.Map.entry("com.legend.compiler.spec.DistinctChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.EvalChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.ExtendChecker", 4),
                    java.util.Map.entry("com.legend.compiler.spec.FoldChecker", 3),
                    java.util.Map.entry("com.legend.compiler.spec.FromChecker", 2),
                    java.util.Map.entry("com.legend.compiler.spec.GroupByChecker", 18),
                    java.util.Map.entry("com.legend.compiler.spec.GroupLambdaAggs", 14),
                    java.util.Map.entry("com.legend.compiler.spec.IfChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.IsDistinctChecker", 3),
                    java.util.Map.entry("com.legend.compiler.spec.JoinChecker", 16),
                    java.util.Map.entry("com.legend.compiler.spec.JsonChecker", 11),
                    java.util.Map.entry("com.legend.compiler.spec.LambdaBodies", 3),
                    java.util.Map.entry("com.legend.compiler.spec.NewChecker", 1),
                    java.util.Map.entry("com.legend.compiler.spec.Overloads", 2),
                    java.util.Map.entry("com.legend.compiler.spec.ProjectChecker", 15),
                    java.util.Map.entry("com.legend.compiler.spec.SortChecker", 8),
                    java.util.Map.entry("com.legend.compiler.spec.SourceSubst", 10),
                    java.util.Map.entry("com.legend.compiler.spec.StaticFold", 12),
                    // 58 -> 55 (2026-11-16, W1 of docs/records/d-plan-2026-11-16.md: D1.3's merge -- a TDS cell's text is
                    // one cellText call, the TDSNull desugar the edge's -- shrinkage, ratcheted down)
                    java.util.Map.entry("com.legend.compiler.spec.TdsDesugars", 55),
                    java.util.Map.entry("com.legend.compiler.spec.TdsNullForms", 1),
                    java.util.Map.entry("com.legend.compiler.spec.TypeAnnotations", 1),
                    java.util.Map.entry("com.legend.compiler.spec.Typer", 17),
                    // 2026-11-01 (docs/TS_LIBRARY_DEFINES_THE_LANGUAGE_2026_10_31.md M3): the #TS model's facts -- a word's
                    // overloads and parameters (TsToPure.Overload, Parameter), records of the model's signatures that
                    // TsToPure reads, no program: the protocol package holds the #TS translator they are the input of
                    java.util.Map.entry("com.legend.compiler.spec.TsIslands", 2),
                    java.util.Map.entry("com.legend.lineage.ScanRelations", 2),
                    java.util.Map.entry("com.legend.model.MappingFromProtocol", 4),
                    java.util.Map.entry("com.legend.test.PureTestRunner", 2),
                    // com.legend.edge.ServiceTestRunner (2): gone from the scan 2026-11-16 (W1's merge of D1.4): the
                    // runner is //core:edge_service_tests, the compatibility edge's own library, outside core's classes
                    java.util.Map.entry("com.legend.validation.ValidateDesugar", 22)
            ));

    /**
     * <strong>P2, one constructor (docs/DATA_IN_THE_PLAN_2026_11_09.md 6; turned on 2026-11-09 after the M1 tenets
     * audit's finding 3).</strong> A plan's {@code ExecutionPlan.Load} is made by {@code planner.LoadPlanner} alone, with
     * its one identity scheme; the plan's JSON reader rebuilds what a writer wrote. (Until L4a, 2026-11-09,
     * {@code planner.SystemRoutes}' system store load was a dated exception, named by a constant; it is the load
     * planner's now, named by its content.) Its steps are guarded by {@link #onlyThePlannersMakersMakeALoadStep}, exec
     * by {@link #execMakesNoLoad}. {@code LoadPlanner.load} is public: the test planner's load makers
     * ({@code testplan.EffectPlanner}, {@code testplan.TestKinds}) call it across the package line; what this guards is
     * that every load takes the one constructor call and the one identity scheme.
     */
    @Test
    void onlyTheLoadPlannerMakesALoad() {
        ONLY_THE_LOAD_PLANNER_MAKES_A_LOAD.check(CORE_PROD_CLASSES);
    }

    /** The classes that make a plan's {@code Load}: the load planner, and the JSON reader that rebuilds one. Each makes
     *  one ({@link #everyLoadMakerOnTheListMakesOne}). */
    private static final java.util.List<String> LOAD_MAKERS = java.util.List.of("com.legend.planner.LoadPlanner",
            "com.legend.executionplan.PlanJson");

    /** The classes that make a load's {@code LoadStep}: every table's rows a blob of statements ({@code setup.LoadSteps},
     *  A2, 2026-11-10), a test body's effects ({@code testplan.EffectPlanner}), and the JSON reader that rebuilds one.
     *  Shrunk 2026-11-12 (the final audit) from nine names, six of which made none; each makes one
     *  ({@link #everyLoadMakerOnTheListMakesOne}). */
    private static final java.util.List<String> LOAD_STEP_MAKERS = java.util.List.of("com.legend.setup.LoadSteps",
            "com.legend.testplan.EffectPlanner", "com.legend.executionplan.PlanJson");

    /** P2, a load (the rule of {@link #onlyTheLoadPlannerMakesALoad}). */
    static final com.tngtech.archunit.lang.ArchRule ONLY_THE_LOAD_PLANNER_MAKES_A_LOAD = noClasses()
            .that().resideInAPackage("com.legend..")
            .and().haveNameNotMatching(makers(LOAD_MAKERS))
            .should().accessTargetWhere(constructs("com\\.legend\\.executionplan\\.ExecutionPlan\\$Load"))
            .as("P2: a plan's load is made by the load planner alone (one identity scheme); the JSON reader rebuilds");

    /** A pattern matching each of {@code classes} and the classes nested in it. */
    private static String makers(java.util.List<String> classes) {
        return "(" + String.join("|", classes.stream().map(java.util.regex.Pattern::quote).toList()) + ")(\\$.*)?";
    }

    /**
     * An access that CONSTRUCTS a class {@code owner} matches: a constructor's call, or its reference ({@code X::new}),
     * which {@code callConstructorWhere} and {@code callConstructor} do not see -- ArchUnit reads a constructor's
     * reference as an access of its own ({@code JavaConstructorReference}), so a maker writing
     * {@code SqlExpr.DateLit::new} passed every constructor rule (2026-11-13, the orchestrator's completion B, found on
     * item 2's fix). Every rule that keeps a constructor to its makers reads its accesses through this, and
     * {@link #theConstructorRulesBiteAReference} plants a reference for each.
     */
    static com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaAccess<?>> constructs(
            String owner) {
        return com.tngtech.archunit.base.DescribedPredicate.describe("construct " + owner + " (by a call or a ::new"
                + " reference)", a -> (a instanceof com.tngtech.archunit.core.domain.JavaConstructorCall
                        || a instanceof com.tngtech.archunit.core.domain.JavaConstructorReference)
                        && a.getTargetOwner().getName().matches(owner));
    }

    /**
     * An access that INVOKES a method {@code which} accepts: its call, or its reference ({@code Type::method}), which
     * {@code callMethod}, {@code callMethodWhere} and {@code callCodeUnitWhere} do not see -- ArchUnit reads a method's
     * reference as an access of its own ({@code JavaMethodReference}), so {@code UUID::randomUUID} as a Supplier passed
     * every method rule (C4's finding, 2026-11-13; the next PR's item 1, "separation made foolproof"). Every method
     * rule reads its accesses through this, and {@link #theMethodRulesBiteAReference} plants a reference per clause.
     */
    static com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaAccess<?>> invokesWhere(
            String description,
            java.util.function.Predicate<com.tngtech.archunit.core.domain.JavaCodeUnitAccess<?>> which) {
        return com.tngtech.archunit.base.DescribedPredicate.describe("invoke " + description
                + " (by a call or a ::reference)", a -> (a instanceof com.tngtech.archunit.core.domain.JavaMethodCall
                        || a instanceof com.tngtech.archunit.core.domain.JavaMethodReference)
                        && which.test((com.tngtech.archunit.core.domain.JavaCodeUnitAccess<?>) a));
    }

    /** {@link #invokesWhere} of one method: {@code owner}'s {@code name} taking exactly {@code parameters}, as
     *  {@code callMethod(owner, name, parameters)} named it. */
    static com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaAccess<?>> invokes(
            Class<?> owner, String name, Class<?>... parameters) {
        java.util.List<String> params = java.util.Arrays.stream(parameters).map(Class::getName).toList();
        return invokesWhere(owner.getName() + "." + name + params, a -> a.getTargetOwner().isEquivalentTo(owner)
                && a.getName().equals(name) && a.getTarget().getRawParameterTypes().stream()
                        .map(com.tngtech.archunit.core.domain.JavaClass::getName).toList().equals(params));
    }

    /** A code unit's call or reference -- a method's or a constructor's -- that {@code which} accepts: the
     *  {@code callCodeUnitWhere} rules', each seeing a reference as a call (the next PR's item 1, 2026-11-13). */
    static com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaAccess<?>> reachesCodeUnitWhere(
            String description,
            java.util.function.Predicate<com.tngtech.archunit.core.domain.JavaCodeUnitAccess<?>> which) {
        return com.tngtech.archunit.base.DescribedPredicate.describe(description + " (by a call or a ::reference)",
                a -> a instanceof com.tngtech.archunit.core.domain.JavaCodeUnitAccess<?> u && which.test(u));
    }

    /** Whether {@code c} constructs a class {@code owner} matches, by a call or a reference ({@link #constructs}). */
    private static boolean constructsAny(com.tngtech.archunit.core.domain.JavaClass c, String owner) {
        com.tngtech.archunit.base.DescribedPredicate<com.tngtech.archunit.core.domain.JavaAccess<?>> made =
                constructs(owner);
        return c.getAccessesFromSelf().stream().anyMatch(made::test);
    }

    /** No name on the makers' lists is dead (the final audit, 2026-11-12: the step makers' list named six classes that
     *  made no step, any of which a new maker could have hidden in): each listed class, or one nested in it, calls a
     *  constructor of what its list makes. */
    @Test
    void everyLoadMakerOnTheListMakesOne() {
        java.util.Map<java.util.List<String>, String> lists = java.util.Map.of(
                LOAD_MAKERS, "com\\.legend\\.executionplan\\.ExecutionPlan\\$Load",
                LOAD_STEP_MAKERS, "com\\.legend\\.executionplan\\.ExecutionPlan\\$LoadStep\\$.*");
        lists.forEach((names, made) -> {
            for (String name : names) {
                boolean makes = false;
                for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
                    if (c.getName().equals(name) || c.getName().startsWith(name + "$")) {
                        makes |= constructsAny(c, made);
                    }
                }
                org.junit.jupiter.api.Assertions.assertTrue(makes, name + " is on the makers' list of " + made
                        + " and makes none");
            }
        });
    }

    /**
     * <strong>A TYPED TEMPORAL LITERAL IS MADE FROM CHECKED TEXT (the final audit, 2026-11-12: the class of the
     * test-data routes' literal, closed).</strong> A {@code DateLit}, {@code TimestampLit} or {@code TimeLit} is written
     * into its statement as its text is ({@code DATE '<text>'}), so it is constructed only where that text is the lexer's,
     * a constant's, a shape checked first, or a plan's own -- the classes of {@link #TEMPORAL_LITERAL_MAKERS}, each with
     * its reason; a text a person typed reaches a statement as an escaped string cast to its type, or is refused by name.
     * {@link #theTemporalLiteralRuleBitesAPlantedMaker} shows it bites; {@link #everyListedMakerMakesOne} that no name on
     * the list is dead.
     */
    @Test
    void onlyCheckedSitesMakeATemporalLiteral() {
        // the edge's jars too (F's catch on J32, 2026-11-18: the engine-text seed moved to the edge, out of a rule that
        // read the product's alone; a literal the edge writes reaches a statement the same way)
        ONLY_CHECKED_SITES_MAKE_A_TEMPORAL_LITERAL.check(CORE_AND_EDGE_CLASSES);
    }

    /** The classes that construct a typed temporal literal, each from text it may write as it is. */
    private static final java.util.List<String> TEMPORAL_LITERAL_MAKERS = java.util.List.of(
            // a Pure date the lexer parsed, in its own spelling (PureDate)
            "com.legend.lowering.MatchFold",
            // the epoch's and the week's constants, a lexer-parsed year or year-month, and a TDS cell's text checked
            // against its ISO shape first (isoCell)
            "com.legend.lowering.Scalars",
            // a model CSV cell matched against its ISO shape first
            "com.legend.setup.RowLoad",
            // (com.legend.edge.EngineSeedText, the engine-text seed, left 2026-11-19 -- A2 of the compatibility
            // program, stage A ratified by the user 2026-11-19: with legend-engine's printer gone, the seed writes a
            // date's and a timestamp's cell as a string the dialect escapes, as legend-engine's text quoted it, and
            // makes no temporal literal; a TIME cell stays refused by name) (a guard moving down only: approved by the
            // user 2026-11-19 ~20:45 ("Approved to move guards down"))
            // a milestoning date: a date literal the lexer parsed (TestDataGenerationNatives.dateField)
            "com.legend.testdatagen.TestDataGenerator",
            // a row identifier's value checked against its column type's ISO shape first (iso: digits, separators and
            // an offset, never a quote), so a TIMESTAMP_NS key keeps its nanoseconds (2026-11-13, the orchestrator's
            // item 2: it was cast to TIMESTAMP, truncated to the microsecond)
            "com.legend.testdatagen.TestDataPlanner",
            // a plan's own literal, read back from the plan's JSON
            "com.legend.executionplan.MirJson",
            // a literal's own text, re-spelled to the millisecond
            "com.legend.sql.dialect.MongoDb");

    /** The temporal literals' records. */
    private static final String TEMPORAL_LITERAL = "com\\.legend\\.sql\\.SqlExpr\\$(DateLit|TimestampLit|TimeLit)";

    /** The rule of {@link #onlyCheckedSitesMakeATemporalLiteral}. */
    static final com.tngtech.archunit.lang.ArchRule ONLY_CHECKED_SITES_MAKE_A_TEMPORAL_LITERAL = noClasses()
            .that().resideInAPackage("com.legend..")
            .and().haveNameNotMatching(makers(TEMPORAL_LITERAL_MAKERS))
            // the records' own constructors, delegating one to another
            .and().haveNameNotMatching(TEMPORAL_LITERAL)
            .should().accessTargetWhere(constructs(TEMPORAL_LITERAL))
            .as("a typed temporal literal is made from checked text: the lexer's, a constant's, a checked shape's or a"
                    + " plan's own (the final audit, 2026-11-12)");

    /** {@link #onlyCheckedSitesMakeATemporalLiteral} fails on a class that makes a date literal of a text it was handed
     *  ({@code lowering.PlantedTemporalLiteral}, a test class planted for this alone; the final audit, 2026-11-12). */
    @Test
    void theTemporalLiteralRuleBitesAPlantedMaker() {
        bites(ONLY_CHECKED_SITES_MAKE_A_TEMPORAL_LITERAL, com.legend.lowering.PlantedTemporalLiteral.class);
    }

    /** No name on the temporal literals' makers' list is dead: each listed class, or one nested in it, makes one. */
    @Test
    void everyListedMakerMakesOne() {
        for (String name : TEMPORAL_LITERAL_MAKERS) {
            assertMakes(name, TEMPORAL_LITERAL, "the temporal literals' makers");
        }
    }

    /** {@code name}, or a class nested in it, calls a constructor of a class {@code made} matches. */
    private static void assertMakes(String name, String made, String list) {
        boolean makes = false;
        // the product's and the edge's (the temporal-literal rule reads both since F's catch on J32, 2026-11-18)
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            if (c.getName().equals(name) || c.getName().startsWith(name + "$")) {
                makes |= constructsAny(c, made);
            }
        }
        org.junit.jupiter.api.Assertions.assertTrue(makes, name + " is on " + list + " list and makes none");
    }

    /** {@link #onlyTheLoadPlannerMakesALoad} and {@link #onlyThePlannersMakersMakeALoadStep} fail on a planner class
     *  that makes a load and one of its steps ({@code planner.PlantedLoadMaker}, a test class planted for this alone; the
     *  final audit, 2026-11-12: until then neither rule had one). */
    @Test
    void theLoadMakersRulesBiteAPlantedMaker() {
        bites(ONLY_THE_LOAD_PLANNER_MAKES_A_LOAD, com.legend.planner.PlantedLoadMaker.class);
        bites(ONLY_THE_PLANNERS_MAKERS_MAKE_A_LOAD_STEP, com.legend.planner.PlantedLoadMaker.class);
    }

    /** Every rule that keeps a constructor to its makers fails on a class that names the constructor BY REFERENCE
     *  ({@code X::new}) and never calls it (2026-11-13, the orchestrator's completion B: {@code callConstructorWhere}
     *  saw calls alone; the planted classes {@code planner.PlantedConstructorReference}, {@code exec.PlantedLoad
     *  .ByReference} and {@code exec.PlantedRandomUuid.BuiltByReference}, test classes planted for this alone). */
    @Test
    void theConstructorRulesBiteAReference() {
        java.util.Map<com.tngtech.archunit.lang.ArchRule, Class<?>> planted = new java.util.LinkedHashMap<>();
        planted.put(ONLY_CHECKED_SITES_MAKE_A_TEMPORAL_LITERAL,
                com.legend.planner.PlantedConstructorReference.TemporalLiteral.class);
        planted.put(ONLY_THE_LOAD_PLANNER_MAKES_A_LOAD, com.legend.planner.PlantedConstructorReference.Load.class);
        planted.put(ONLY_THE_PLANNERS_MAKERS_MAKE_A_LOAD_STEP,
                com.legend.planner.PlantedConstructorReference.LoadStep.class);
        planted.put(EXEC_MAKES_NO_LOAD, com.legend.exec.PlantedLoad.ByReference.class);
        planted.put(RAW_SQL_AT_THE_SEAM, com.legend.planner.PlantedConstructorReference.RawSql.class);
        planted.put(CALLS_BUILT_BY_THE_BUILDER, com.legend.planner.PlantedConstructorReference.Call.class);
        planted.put(EXEC_MAKES_NO_VALUE, com.legend.exec.PlantedRandomUuid.BuiltByReference.class);
        // every rule tried, each that does not bite named
        java.util.List<String> blind = new java.util.ArrayList<>();
        planted.forEach((rule, violator) -> {
            try {
                bites(rule, violator);
            } catch (AssertionError e) {
                blind.add(violator.getName());
            }
        });
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), blind,
                "a constructor rule blind to a ::new reference");
    }

    /** Every method rule fails on a class that names its method BY REFERENCE ({@code Type::method}) and never calls it,
     *  one planted class per clause (the next PR's item 1, "separation made foolproof", 2026-11-13; C4's finding: the
     *  rules read calls alone; {@code planner}, {@code exec}, {@code normalizer}{@code .PlantedMethodReference} and
     *  {@code server.PlantedServerMint.ByReference}, test classes planted for this alone). Every rule is tried and each
     *  that does not bite is named. */
    @Test
    void theMethodRulesBiteAReference() {
        java.util.List<java.util.Map.Entry<com.tngtech.archunit.lang.ArchRule, Class<?>>> planted = java.util.List.of(
                java.util.Map.entry(PROGRAM_ROAD_TEST_ENTRY, com.legend.planner.PlantedMethodReference.TestEntry.class),
                java.util.Map.entry(PRODUCT_BORROWS_NO_CONNECTION, com.legend.exec.PlantedMethodReference.Borrows.class),
                java.util.Map.entry(runnerTypesNothing(java.util.regex.Pattern.quote(
                        com.legend.exec.PlantedMethodReference.RunnerTyping.class.getName())),
                        com.legend.exec.PlantedMethodReference.RunnerTyping.class),
                java.util.Map.entry(REFLECTION_BANNED, com.legend.planner.PlantedMethodReference.Reflects.class),
                java.util.Map.entry(TEXT_WRITTEN_PORTABLY, com.legend.planner.PlantedMethodReference.Blank.class),
                java.util.Map.entry(RUNNER_IS_THE_ONE_CALLER, com.legend.exec.PlantedMethodReference.Sends.class),
                java.util.Map.entry(RUNNER_IS_THE_ONE_CALLER, com.legend.exec.PlantedMethodReference.Takes.class),
                java.util.Map.entry(EXEC_MAKES_NO_VALUE, com.legend.exec.PlantedMethodReference.RandomUuid.class),
                java.util.Map.entry(EXEC_MAKES_NO_VALUE, com.legend.exec.PlantedMethodReference.ParsedUuid.class),
                java.util.Map.entry(EXEC_MAKES_NO_VALUE, com.legend.exec.PlantedMethodReference.NamedUuid.class),
                java.util.Map.entry(EXEC_MAKES_NO_VALUE, com.legend.exec.PlantedMethodReference.MathRandom.class),
                java.util.Map.entry(EXEC_MAKES_NO_VALUE, com.legend.exec.PlantedMethodReference.StrictMathRandom.class),
                java.util.Map.entry(PLANNING_MAKES_NO_VALUE,
                        com.legend.planner.PlantedMethodReference.PlanningRandomUuid.class),
                java.util.Map.entry(PLANNING_MAKES_NO_VALUE,
                        com.legend.planner.PlantedMethodReference.PlanningMathRandom.class),
                java.util.Map.entry(PLANNING_MAKES_NO_VALUE,
                        com.legend.planner.PlantedMethodReference.PlanningStrictMathRandom.class),
                java.util.Map.entry(PLANNING_MAKES_NO_VALUE,
                        com.legend.planner.PlantedMethodReference.PlanningNanoTime.class),
                java.util.Map.entry(PLANNING_MAKES_NO_VALUE,
                        com.legend.planner.PlantedMethodReference.PlanningCurrentTimeMillis.class),
                java.util.Map.entry(PLANNING_MAKES_NO_VALUE, com.legend.planner.PlantedMethodReference.PlanningNow.class),
                java.util.Map.entry(SERVER_MINTS_AT_ITS_HOST_DOORS, com.legend.server.PlantedServerMint.ByReference.class),
                java.util.Map.entry(NORMALIZER_WRITES_NO_INDEX, com.legend.normalizer.PlantedMethodReference.class),
                java.util.Map.entry(TYPED_NODES_MINTED_BY_THE_COMPILER,
                        com.legend.planner.PlantedMethodReference.TypedNode.class),
                java.util.Map.entry(CALLS_BUILT_BY_THE_BUILDER,
                        com.legend.planner.PlantedMethodReference.CallFactory.class));
        java.util.List<String> blind = new java.util.ArrayList<>();
        for (var p : planted) {
            try {
                bites(p.getKey(), p.getValue());
            } catch (AssertionError e) {
                blind.add(p.getValue().getName());
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), blind,
                "a method rule blind to a ::method reference");
    }

    /**
     * <strong>P2, a load's steps (the tenets re-audit's A-5, 2026-11-09: until then named in a javadoc, guarded only
     * inside exec).</strong> A plan's {@code LoadStep} -- a statement, rows, a file and its delivery -- is made by the
     * planner's makers alone: {@code setup.LoadSteps} (2026-11-10, A2: every table's rows a content blob of statements,
     * made in one place) and {@code testplan.EffectPlanner}; the plan's JSON reader rebuilds what a writer wrote. Shrunk
     * 2026-11-12 (the final audit): the allowlist still named {@code setup.CsvSeed}, {@code Ddl}, {@code RowLoad},
     * {@code planner.PlanMaker}, {@code SystemCatalog} and {@code DataSources}, none of which makes a step since A2 --
     * entries that would have let a new maker in unseen. {@link #theLoadMakersRulesBiteAPlantedMaker} shows it bites.
     */
    @Test
    void onlyThePlannersMakersMakeALoadStep() {
        ONLY_THE_PLANNERS_MAKERS_MAKE_A_LOAD_STEP.check(CORE_PROD_CLASSES);
    }

    /** P2, a load's steps (the rule of {@link #onlyThePlannersMakersMakeALoadStep}). */
    static final com.tngtech.archunit.lang.ArchRule ONLY_THE_PLANNERS_MAKERS_MAKE_A_LOAD_STEP = noClasses()
            .that().resideInAPackage("com.legend..")
            .and().haveNameNotMatching(makers(LOAD_STEP_MAKERS))
            .should().accessTargetWhere(constructs("com\\.legend\\.executionplan\\.ExecutionPlan\\$LoadStep\\$.*"))
            .as("P2: a load's steps are made by the planner's makers (LoadSteps, EffectPlanner); the JSON reader rebuilds");

    /** Exec makes no load and no load step: it runs the plan's (the wall's data half; P2, 2026-11-09). */
    @Test
    void execMakesNoLoad() {
        EXEC_MAKES_NO_LOAD.check(CORE_PROD_CLASSES);
    }

    /** P2 (the rule of {@link #execMakesNoLoad}). */
    static final com.tngtech.archunit.lang.ArchRule EXEC_MAKES_NO_LOAD = noClasses()
            .that().resideInAnyPackage("com.legend.exec..", "com.legend.testexec..")
            .should().accessTargetWhere(constructs("com\\.legend\\.executionplan\\.ExecutionPlan\\$(Load|LoadStep\\$.*)"))
            .as("P2: exec runs a plan's loads and makes none");

    /** {@link #execMakesNoLoad} fails on a class of exec's package that makes a load's step ({@code exec.PlantedLoad},
     *  a test class planted for this alone; C's self-audit, check 6, 2026-11-12: until then the rule had none). */
    @Test
    void theLoadRuleBitesAPlantedLoad() {
        bites(EXEC_MAKES_NO_LOAD, com.legend.exec.PlantedLoad.class);
    }

    /** The run side (core-layers' run-side libraries: exec, the test's run, the result library, and the base and
     *  switchboards they stand on), each package with its subpackages. */
    private static final String[] RUN_SIDE = {"com.legend.exec..", "com.legend.testexec..", "com.legend.result..",
            "com.legend.base..", "com.legend.values..", "com.legend.cache..", "com.legend.diagnostics..",
            "com.legend.error.."};

    /** The plan's records that carry statement text: a statement, a target (its session statements), its settings and
     *  error read-back, a keyed node and its regions, an effect's script, a load and its steps, a test plan's
     *  savepoint. */
    private static final String TEXT_CARRYING_RECORD = "com\\.legend\\.(executionplan\\.ExecutionPlan\\$(Sql|Target"
            + "|DatabaseSettings|Setting|RaiseReadBack|Keyed|Region|Effect\\$Script|Load|LoadStep(\\$.*)?)"
            + "|testexecutionplan\\.TestPlan\\$Verdicts\\$Savepoint)";

    /** The plan's text readers: a plan, or one of its records, made from JSON text. */
    private static final String PLAN_TEXT_READER = "com\\.legend\\.(executionplan\\.PlanJson"
            + "|testexecutionplan\\.TestPlanJson)";

    /** What a plan reader makes that carries statement text: a plan, a test plan, or one of their text records. */
    private static final String READ_PLAN_TEXT = "com\\.legend\\.(executionplan\\.ExecutionPlan"
            + "|testexecutionplan\\.TestPlan)|" + TEXT_CARRYING_RECORD;

    /** A plan, a test plan, or one of a plan's nodes: what a static that makes one returns. */
    private static final String PLAN_OR_NODE = "com\\.legend\\.(executionplan\\.ExecutionPlan(\\$(Node|Sequence|TdsResult"
            + "|Keyed|Update|Check|Effect|Load|Constant))?|testexecutionplan\\.TestPlan)";

    /** The statics that make a plan or a node that the run side may call, each with why (the third re-audit's
     *  SHOULD-FIX 3, 2026-11-12). */
    private static final java.util.Map<String, String> PLAN_MAKERS_THE_RUN_SIDE_CALLS = java.util.Map.of(
            "com.legend.executionplan.ExecutionPlan#reading",
            "wraps a node the plan holds -- an appeal's side, read again after the body's run (Appeals.reader) -- as a"
                    + " plan of its own to stream it: no statement made, the node the plan's");

    /** Whether {@code c} is a class of the run side ({@link #RUN_SIDE}): its statics hand back the nodes they were
     *  handed (a side's statement, a run's plan), never make one. */
    private static boolean onTheRunSide(com.tngtech.archunit.core.domain.JavaClass c) {
        for (String p : RUN_SIDE) {
            String pkg = p.substring(0, p.length() - 2);
            if (c.getPackageName().equals(pkg) || c.getPackageName().startsWith(pkg + ".")) {
                return true;
            }
        }
        return false;
    }

    /** {@code m} is its record's accessor of its own component: no parameter, and a field of its name and type. */
    private static boolean isComponentAccessor(com.tngtech.archunit.core.domain.JavaCodeUnit m) {
        return m instanceof com.tngtech.archunit.core.domain.JavaMethod && m.getParameters().isEmpty()
                && m.getOwner().tryGetField(m.getName()).map(f -> f.getRawType().equals(m.getRawReturnType()))
                        .orElse(false);
    }

    /** THE RUN SIDE WRITES NO PLAN TEXT (the rule of {@link #theRunSideMakesNoPlanRecordThatCarriesText}). */
    static final com.tngtech.archunit.lang.ArchRule RUN_SIDE_MAKES_NO_PLAN_TEXT = noClasses()
            .that().resideInAnyPackage(RUN_SIDE)
            .should().accessTargetWhere(new com.tngtech.archunit.base.DescribedPredicate<
                    com.tngtech.archunit.core.domain.JavaAccess<?>>("a constructor or a method of a plan record that"
                    + " carries statement text making another, or a plan read from its JSON") {
                @Override
                public boolean test(com.tngtech.archunit.core.domain.JavaAccess<?> access) {
                    if (!(access.getTarget() instanceof com.tngtech.archunit.core.domain.AccessTarget
                                    .CodeUnitAccessTarget unit)) {
                        return false;
                    }
                    String owner = access.getTargetOwner().getName();
                    // a plan, a test plan or a node made by a static (the third re-audit's SHOULD-FIX 3, 2026-11-12: a
                    // plan the run side made would carry statements it chose) -- a static of the plan's side, but those
                    // the run side may call, named with why; one that cannot be resolved is refused, never passed
                    if (unit.getRawReturnType().getName().matches(PLAN_OR_NODE)
                            && !onTheRunSide(access.getTargetOwner())
                            && unit.resolveMember().map(m -> m.getModifiers().contains(
                                    com.tngtech.archunit.core.domain.JavaModifier.STATIC)).orElse(true)
                            && !PLAN_MAKERS_THE_RUN_SIDE_CALLS.containsKey(owner + "#" + unit.getName())) {
                        return true;
                    }
                    if (owner.matches(PLAN_TEXT_READER)) {
                        // a plan READ from text on the run side (the re-audit's note 7, 2026-11-12): its statements are
                        // text the run made into a plan, the brand minted by the reader; the run side is handed its plan
                        // (a door reads one, the server's), and reads none
                        return unit.getName().startsWith("read") && unit.getRawReturnType().getName()
                                .matches(READ_PLAN_TEXT);
                    }
                    if (!owner.matches(TEXT_CARRYING_RECORD)) {
                        return false;
                    }
                    if (unit.getName().equals(com.tngtech.archunit.core.domain.JavaConstructor.CONSTRUCTOR_NAME)) {
                        return true;
                    }
                    // a method that returns such a record, static or not: a factory (Sql.of), or a record derived from
                    // the plan's (Sql.stamped, Sql.unstamped, Target.bare: none rewrites text today, and the run side
                    // calls none; the re-audit's note 7, 2026-11-12: until then a static factory alone) -- never the
                    // record's accessor of its own component (Keyed.keys, Sql.target), which reads the plan's. One
                    // that cannot be resolved is refused, never passed. (Load.canonical, the text a load's identity
                    // digests, returns a String no session is sent: exec verifies an identity with it.)
                    return unit.getRawReturnType().getName().matches(TEXT_CARRYING_RECORD)
                            && !unit.resolveMember().map(ArchitectureTest::isComponentAccessor).orElse(false);
                }
            })
            .as("the run side makes no plan record that carries statement text: a statement, a target, its settings and"
                    + " read-back, a keyed node, a region, a script, a load and a savepoint are the plan's, read from it"
                    + " -- never built, derived, nor read from the plan's JSON on the run side");

    /**
     * THE RUN SIDE MAKES NO PLAN RECORD THAT CARRIES TEXT (the C final audit's J2, 2026-11-12): the brand
     * ({@link #onlyThePlansReadersMintPlannedSql}) is minted by the plan's records, so a run-side class that built one
     * -- {@code ExecutionPlan.Sql.of}, a {@code Target} with session statements, a {@code DatabaseSettings} with a
     * read-back, a {@code RaiseReadBack} -- would mint a statement through it. No class of exec, the test's run, the
     * result library, base or the switchboards ({@link #RUN_SIDE}) calls a constructor or a static factory of one
     * ({@link #TEXT_CARRYING_RECORD}), by a call or a reference; a load and its steps are {@link #execMakesNoLoad}'s
     * too. Until then {@code PlanSessions.projectKey} built a {@code Target} to write a project database's key (now
     * {@code PlanJson.writeHeldDatabase}). {@link #theRunSideRuleBitesAPlantedPlanText} shows it bites.
     */
    @Test
    void theRunSideMakesNoPlanRecordThatCarriesText() {
        RUN_SIDE_MAKES_NO_PLAN_TEXT.check(CORE_PROD_CLASSES);
    }

    /** {@link #theRunSideMakesNoPlanRecordThatCarriesText} fails on a class of exec's package that builds a statement
     *  by its factory, one that constructs a target, and one that names a read-back's constructor by reference
     *  ({@code exec.PlantedPlanText}, test classes planted for this alone). */
    @Test
    void theRunSideRuleBitesAPlantedPlanText() {
        for (Class<?> planted : java.util.List.of(com.legend.exec.PlantedPlanText.Factory.class,
                com.legend.exec.PlantedPlanText.Constructs.class, com.legend.exec.PlantedPlanText.ByReference.class,
                // the re-audit's note 7, 2026-11-12: a record derived by an instance method, by call and by reference,
                // and a plan and a test plan read from JSON
                com.legend.exec.PlantedPlanText.Derives.class, com.legend.exec.PlantedPlanText.DerivesByReference.class,
                com.legend.exec.PlantedPlanText.ReadsAPlan.class, com.legend.exec.PlantedPlanText.ReadsATestPlan.class,
                // the third re-audit's SHOULD-FIX 3, 2026-11-12: a node read from JSON, and a plan made by a static
                com.legend.exec.PlantedPlanText.ReadsANode.class, com.legend.exec.PlantedPlanText.MakesAPlan.class)) {
            bites(RUN_SIDE_MAKES_NO_PLAN_TEXT, planted);
        }
        // and passes a class that reads the plan's records by their accessors alone
        RUN_SIDE_MAKES_NO_PLAN_TEXT.check(new ClassFileImporter().importClasses(
                com.legend.exec.PlantedPlanText.ReadsOnly.class));
    }

    /**
     * <strong>L7 "resolve once", step 3 (2026-10-10).</strong> A call built after the name resolver is born with
     * its record, so no reader works a name out from a spelling: the typer, its checkers and desugars, the
     * normalizer, validation, lineage and test-data generation construct an {@code AppliedFunction} only through
     * {@code Calls} (the parser and the protocol readers build calls before resolution; the resolver records).
     */
    @Test
    void callsAreBuiltOnlyByTheBuilder() {
        CALLS_BUILT_BY_THE_BUILDER.check(CORE_PROD_CLASSES);
    }

    /** L7 step 3 (the rule of {@link #callsAreBuiltOnlyByTheBuilder}): a call's construction by a call or a reference
     *  ({@link #constructs}). */
    static final com.tngtech.archunit.lang.ArchRule CALLS_BUILT_BY_THE_BUILDER = noClasses()
            .that().resideInAPackage("com.legend..")
            // the parser and the protocol readers build calls before resolution; the test runners spell a test
            // call before resolveQuery; the resolver records; the builder is the one place after the resolver
            .and().resideOutsideOfPackages("com.legend.parser..", "com.legend.protocol..", "com.legend.test..")
            .and().haveNameNotMatching("com\\.legend\\.compiler\\.(spec\\.Calls|NameResolver)(\\$.*)?")
            .should().accessTargetWhere(constructs("com\\.legend\\.protocol\\.spec\\.AppliedFunction"))
            .orShould().accessTargetWhere(invokesWhere("AppliedFunction's parser-side factories",
                    a -> a.getTargetOwner().getName().equals("com.legend.protocol.spec.AppliedFunction")
                            && a.getName().matches("infixRun|list|tableReference")))
            .as("L7 step 3: a call built after the resolver is built by com.legend.compiler.spec.Calls, with its"
                    + " record; no other class constructs an AppliedFunction or calls its parser-side factories"
                    + " (infixRun, list, tableReference), the parser, the protocol readers and the test runners"
                    + " excepted (they build before resolution) and the resolver excepted (it records)");

    @Test
    void protocolNodesAreConstructedOnlyByTheParserAndTheNormalizer() {
        java.util.Map<String, Integer> actual = new java.util.TreeMap<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_PROD_CLASSES) {
            String pkg = c.getPackageName();
            if (pkg.equals("com.legend.parser") || pkg.startsWith("com.legend.parser.")
                    || pkg.equals("com.legend.normalizer") || pkg.startsWith("com.legend.normalizer.")
                    || pkg.equals("com.legend.protocol") || pkg.startsWith("com.legend.protocol.")
                    // the one builder of calls after the resolver (L7 "resolve once" step 3, 2026-10-10;
                    // callsAreBuiltOnlyByTheBuilder keeps every other constructor call of a call out)
                    || c.getName().equals("com.legend.compiler.spec.Calls")) {
                continue;
            }
            int n = 0;
            // a construction by a call or a reference (constructs; 2026-11-13, the orchestrator's completion B: no
            // protocol node is named by ::new outside these packages, so the pins did not move)
            for (com.tngtech.archunit.core.domain.JavaAccess<?> access : c.getAccessesFromSelf()) {
                String target = access.getTargetOwner().getPackageName();
                if (constructs(".*").test(access)
                        && (target.equals("com.legend.protocol") || target.startsWith("com.legend.protocol."))) {
                    n++;
                }
            }
            if (n > 0) {
                // nested and anonymous classes count against their top-level class
                actual.merge(c.getName().split("\\$")[0], n, Integer::sum);
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(PROTOCOL_DESUGAR_DEBT, actual,
                "protocol-node construction outside the parser / normalizer / protocol"
                + " packages drifted: GROWTH is a new program spelled by hand below the"
                + " parser — build it in the parser or the normalizer instead; SHRINKAGE"
                + " means a desugaring site went home — ratchet the row down in the same"
                + " commit");
    }

    /**
     * ONE HOOK, ITS UPSTREAM SIDE THE EDGE'S (D's hook fold, 2026-11-16, agreed by D and E-Java: CompatForms, a second
     * road with a default, deleted; {@link com.legend.database.PlanStyle} the one hook): a class that implements the
     * plan style (or, until A2 of 2026-11-19 deleted it, printed legend-engine's text, EngineTextDialect), is the
     * compatibility edge's ({@code com.legend.edge}) -- the product's own style, {@code PlanStyle.PRODUCT}, is the one
     * other, and it refuses every upstream form by name. A product class that spelled upstream's forms would be a mode.
     */
    static java.util.List<String> upstreamSidesOutsideTheEdge(JavaClasses classes) {
        java.util.List<String> out = new java.util.ArrayList<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : classes) {
            // and each test-planning facet's implementer (W9's judge half, 2026-11-16: the facets are the edge's)
            boolean facet = FACET_KINDS.stream().anyMatch(c::isAssignableTo);
            // (its EngineTextDialect clause went 2026-11-19 with the interface: A2 of the compatibility program, stage
            // A ratified by the user 2026-11-19, CP-4) (a guard moving down only: approved by the user 2026-11-19
            // ~20:45 ("Approved to move guards down"))
            if (c.isInterface() || !(c.isAssignableTo(com.legend.database.PlanStyle.class) || facet)) {
                continue;
            }
            // the product's own style, exactly its class (the P2 checkpoint audit's S2, 2026-11-16: until then any
            // PlanStyle$* class, so a second style nested in PlanStyle passed as the product's)
            boolean product = c.getName().equals(com.legend.database.PlanStyle.PRODUCT.getClass().getName());
            if (!product && !c.getPackageName().equals("com.legend.edge")) {
                out.add(c.getName());
            }
        }
        java.util.Collections.sort(out);
        return out;
    }

    /** THE STYLES THE FACET TESTS HOLD ARE EVERY STYLE (the P2 checkpoint audit's S2, 2026-11-16):
     *  {@code PlanStyleFacetsTest.STYLES} names a class for each concrete {@link com.legend.database.PlanStyle}
     *  implementer in the product's and the edge's jars, so a new style is held to the closed facet list. */
    @Test
    void theFacetTestsHoldEveryStyle() {
        java.util.Set<String> implementers = new java.util.TreeSet<>();
        for (com.tngtech.archunit.core.domain.JavaClass c : CORE_AND_EDGE_CLASSES) {
            if (!c.isInterface() && c.isAssignableTo(com.legend.database.PlanStyle.class)) {
                implementers.add(c.getName());
            }
        }
        java.util.Set<String> held = new java.util.TreeSet<>();
        PlanStyleFacetsTest.STYLES.forEach(s -> held.add(s.getClass().getName()));
        org.junit.jupiter.api.Assertions.assertEquals(implementers, held,
                "a plan style the facet tests do not hold: add it to PlanStyleFacetsTest.STYLES");
    }

    /** The rule bites a planted plan style outside the edge ({@link PlantedUpstreamStyle}, a test class planted for
     *  this alone). */
    /** The rule bites a planted test-planning facet outside the edge ({@link PlantedEngineTestText}). */
    @Test
    void theHookRuleBitesAPlantedFacet() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(PlantedEngineTestText.class.getName()),
                upstreamSidesOutsideTheEdge(new ClassFileImporter().importClasses(PlantedEngineTestText.class)));
    }

    /** A rule held over core, the hosts' doors and the edge: its name (the test it was, which the docs cite), its check
     *  over an import, and the class planted in a host's package that it bites. */
    record HostDoorRule(String name, java.util.function.Consumer<JavaClasses> check, Class<?> planted) {
    }

    /** EVERY FACET A STYLE ANSWERS, the rules' list: the shipped edge's ({@code edge.PlanStyleFacets.KINDS}) and the
     *  tests' harness's SQL-text assert arm, {@code testplan.EngineTestText} -- which left KINDS with step 9's S3
     *  (2026-11-30: the shipped edge's styles judge no legend-engine SQL text; the harness's styles answer it,
     *  {@code PureText.withDialects}) and is still a facet only the edge's package may implement. */
    static final java.util.List<Class<?>> FACET_KINDS = java.util.stream.Stream.concat(
            com.legend.edge.PlanStyleFacets.KINDS.stream(), java.util.stream.Stream.of(com.legend.testplan.EngineTestText.class))
            .toList();

    /** The test-planning facets' planted host implementers, one per kind of {@link #FACET_KINDS} (the relation
     *  text's gone 2026-11-25 with its facet, stage B's B2b S5c; a shrink). */
    private static final java.util.Map<Class<?>, Class<?>> FACET_PLANTS = java.util.Map.of(
            com.legend.planner.UpstreamPlans.class, planner.PlantedHostDoors.Facet.class,
            com.legend.testplan.EngineTestText.class, planner.PlantedHostDoors.TestText.class,
            com.legend.lowering.PureOnlyTexts.class, planner.PlantedHostDoors.PureOnlyText.class,
            com.legend.lowering.ResultEnvelopes.class, planner.PlantedHostDoors.ResultEnvelope.class);

    /**
     * THE RULES OVER THE HOSTS' DOORS (the GUARD stream's C.5, 2026-11-17; one table since the C.5 review's MUST-FIX
     * the same day: five tests each held its rule over its own import, and reverting one import turned nothing red):
     * each row holds over core, the hosts' authored doors and the edge ({@link #theHostDoorRulesHold}, one import) and
     * bites its planted host-package class ({@link #theWidenedRulesBiteAPlantedHostDoor}, which pins the rows' names).
     * A row out of the import is out of the bite.
     */
    static java.util.List<HostDoorRule> hostDoorRules() {
        java.util.List<HostDoorRule> out = new java.util.ArrayList<>();
        // G5 at the hosts' doors: the edge is the edge's to call (the boundary's D-1 exception went 2026-11-17, the
        // GUARD stream's C.5: its pure/v1 halves moved to the edge's EdgeBoundary with the census's A1; the native query
        // store and the query-store page went to the edge with A2 and A3)
        out.add(new HostDoorRule("theHostsDoorsReachNoEdge", PRODUCT_REACHES_NO_EDGE::check,
                planner.PlantedHostEdgeReach.class));
        out.add(new HostDoorRule("dialectsAreTheProductsOrTheEdges", DIALECTS_ARE_THE_PRODUCTS_OR_THE_EDGES::check,
                planner.PlantedHostDoors.Dialect.class));
        for (Class<?> kind : FACET_KINDS) {
            Class<?> planted = FACET_PLANTS.get(kind);
            if (planted == null) {
                throw new IllegalStateException("a facet kind with no planted host implementer: " + kind.getName());
            }
            out.add(new HostDoorRule("onlyTheEdgeImplementsAStylesFacet " + kind.getSimpleName(),
                    facetImplementersAreTheEdges(kind)::check, planted));
        }
        out.add(new HostDoorRule("onlyTheEdgeCallsTheSpellingDoors", ONLY_THE_EDGE_CALLS_THE_SPELLING_DOORS::check,
                planner.PlantedHostDoors.Spells.class));
        out.add(new HostDoorRule("reflectionIsBannedInProduction", REFLECTION_BANNED::check,
                planner.PlantedHostDoors.Reflects.class));
        out.add(new HostDoorRule("onlyTheEdgeImplementsTheHooksUpstreamSide", classes -> org.junit.jupiter.api.Assertions
                .assertEquals(java.util.List.of(), upstreamSidesOutsideTheEdge(classes), "a plan style or an engine-text"
                        + " printer outside com.legend.edge: upstream's forms are the edge's"),
                planner.PlantedHostDoors.Style.class));
        return out;
    }

    /** Every rule of {@link #hostDoorRules} holds over core, the hosts' doors and the edge, read once. */
    @Test
    void theHostDoorRulesHold() {
        JavaClasses classes = coreAndTheHostsDoors();
        // the rules read the hosts' doors, not core alone (where every row would pass unseen)
        for (String door : java.util.List.of("planner.Boundary", "planner.JvmMain", "planner.ZoneMain",
                "com.legend.nativelib.Compiler")) {
            org.junit.jupiter.api.Assertions.assertTrue(classes.contain(door), "the rules read " + door);
        }
        java.util.List<String> failed = new java.util.ArrayList<>();
        for (HostDoorRule rule : hostDoorRules()) {
            try {
                rule.check().accept(classes);
            } catch (AssertionError e) {
                failed.add(rule.name() + ": " + e.getMessage());
            }
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(), failed);
    }

    /** Each rule of {@link #hostDoorRules} bites its planted class, which is in a host's package ({@code planner}): a
     *  failure naming the class, never the empty selection's (ArchUnit fails a rule that checks no class, so a selector
     *  that missed the host's package would pass a bare assertThrows -- found by C.5's own mutation run). The rows are
     *  pinned by name: one dropped is a rule out of the import. */
    @Test
    void theWidenedRulesBiteAPlantedHostDoor() {
        java.util.Set<String> names = new java.util.TreeSet<>();
        for (HostDoorRule rule : hostDoorRules()) {
            names.add(rule.name());
            org.junit.jupiter.api.Assertions.assertTrue(rule.planted().getName().startsWith("planner."),
                    rule.name() + "'s planted class is in a host's package: " + rule.planted().getName());
            AssertionError failed = org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class,
                    () -> rule.check().accept(new ClassFileImporter().importClasses(rule.planted())), rule.name());
            org.junit.jupiter.api.Assertions.assertTrue(failed.getMessage().contains(rule.planted().getName()),
                    rule.name() + " does not name its planted " + rule.planted().getName() + ": " + failed.getMessage());
        }
        org.junit.jupiter.api.Assertions.assertEquals(new java.util.TreeSet<>(java.util.Set.of(
                "theHostsDoorsReachNoEdge", "dialectsAreTheProductsOrTheEdges",
                "onlyTheEdgeImplementsAStylesFacet UpstreamPlans", "onlyTheEdgeImplementsAStylesFacet EngineTestText",
                "onlyTheEdgeImplementsAStylesFacet PureOnlyTexts",
                "onlyTheEdgeImplementsAStylesFacet ResultEnvelopes",
                "onlyTheEdgeCallsTheSpellingDoors", "reflectionIsBannedInProduction",
                "onlyTheEdgeImplementsTheHooksUpstreamSide")), names, "the rules over the hosts' doors");
    }

    @Test
    void theHookRuleBitesAPlantedStyle() {
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(PlantedUpstreamStyle.class.getName()),
                upstreamSidesOutsideTheEdge(new ClassFileImporter().importClasses(PlantedUpstreamStyle.class)));
    }

    /**
     * R1 OF ITEM 3 (docs/records/compat-assert-records-2026-11-21.md section 6, S5, 2026-11-23): THE DATABASE JUDGE IS
     * LITE'S FLOW'S ALONE. Its classes -- the verdict statements' builder, the judge's planners, its batch, its run's
     * reader and the root loops -- reach no class of the compatibility edge and no style's two-form table: the host
     * judge is the only judge in compatibility (rule 4 of the compatibility program's rules of record, the user's words
     * of 2026-11-19), so nothing the database judge plans or reads may depend on an audience. HostOnlyCompatibilityTest
     * holds the run half (a compatibility style refuses the database judge by name); this holds the code half.
     */
    @Test
    void theDatabaseJudgeReachesNoEdge() {
        // the database judge's classes, by name (their nested classes with them); a literal, so GuardNamesExistTest
        // reads it (S6's round, 2026-11-23: a name handed in went unread)
        theDatabaseJudgeReachesNoEdgeRule(noClasses().that().haveNameMatching("com\\.legend\\.(lowering\\.VerdictSql|"
                + "testplan\\.(DatabaseJudge|DatabaseAsserts|VerdictBatch)|testexec\\.(DatabaseVerdicts|RootLoops))(\\$.*)?"))
                .check(CORE_PROD_CLASSES);
    }

    static com.tngtech.archunit.lang.ArchRule theDatabaseJudgeReachesNoEdgeRule(
            com.tngtech.archunit.lang.syntax.elements.GivenClassesConjunction judge) {
        // transitively, and the plan style's audience channel itself -- asking a style for a facet or a two-form table
        // (the audit of 8477c703: the rule read direct dependencies alone, and named no call)
        return judge
            .should().transitivelyDependOnClassesThat().resideInAPackage("com.legend.edge..")
            .orShould().transitivelyDependOnClassesThat().haveFullyQualifiedName("com.legend.edge.PlanStyleFacets")
            .orShould().callMethodWhere(com.tngtech.archunit.base.DescribedPredicate.describe(
                    "a plan style asked for a facet or a two-form table",
                    (com.tngtech.archunit.core.domain.JavaMethodCall call) ->
                            call.getTargetOwner().isAssignableTo(com.legend.database.PlanStyle.class)
                                    && (call.getName().equals("facet") || call.getName().equals("twoForm"))))
            .because("the database judge is lite's flow's alone: the host judge is the only judge in compatibility"
                    + " (item 3's R1)");
    }

    /** R1 bites: a planted class matched as a judge class that names a style's two-form table is caught. */
    @Test
    void theDatabaseJudgeRuleBitesAPlantedReach() {
        var planted = new ClassFileImporter().importClasses(PlantedStyleReach.class);
        org.junit.jupiter.api.Assertions.assertThrows(AssertionError.class, () -> theDatabaseJudgeReachesNoEdgeRule(
                noClasses().that().belongToAnyOf(PlantedStyleReach.class)).check(planted));
    }

    // (onlyTheHostJudgeReadsAVariantDocument and its bite test, 2026-11-23 -> deleted the same day with the class it
    // guarded: testexec.JsonDocument went when register S401 was ruled by the user, 2026-11-23, "Okay" -- two whole
    // Variants are refused by name at planning, so neither judge compares two Variant documents)

    /** A class that names a style's two-form table, as a database judge class must not. */
    static final class PlantedStyleReach {
        static Class<?> styles() {
            return com.legend.edge.PlanStyleFacets.class;
        }
    }
}
