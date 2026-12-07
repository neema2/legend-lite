// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.rcorpus;

import com.legend.test.PureTestRunner;
import com.legend.test.PureTests;
import com.legend.test.TestObserver;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.model.FunctionDefinition;
import com.legend.model.ImportScope;
import com.legend.model.PackageableElement;
import com.legend.model.ParsedModel;
import com.legend.model.StereotypeApplication;
import com.legend.protocol.spec.AppliedFunction;
import com.legend.protocol.spec.CBoolean;
import com.legend.protocol.spec.NewInstance;
import com.legend.protocol.spec.ValueSpecification;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * THE MINIMAL CORPUS HARNESS (docs/HARNESS_FROM_SCRATCH_AUDIT_2026_09_06.md,
 * rebuilt from the spec in its §1): six pieces and nothing else.
 *
 * <ol>
 * <li><b>find</b> — the engine's {@code core_relational} sources, parsed by
 *     the platform; a test is a {@code <<test.Test>>} function, a setup a
 *     {@code <<test.BeforePackage>>} function; the engine's own exclusion
 *     stereotypes ({@code ToFix}, {@code Ignore}, {@code ExcludeAlloy})
 *     are honoured;</li>
 * <li><b>assemble</b> — ONE model through {@link Compiler#parseSources} /
 *     {@link Compiler#buildModule}, every corpus database bound to one
 *     in-memory connection by an execution overlay;</li>
 * <li><b>seed + session</b> — one database workspace per test PACKAGE
 *     (the engine's grouping), the package's setups run THROUGH THE
 *     PLATFORM once per session, every raw SQL a body executes recorded
 *     for the referee (the platform's raw-SQL
 *     ledger, {@code com.legend.compat.RawLedger}); a test that carries
 *     its own inline data runs on a private workspace;</li>
 * <li><b>run + judge</b> — the PRODUCT's test runner ({@link PureTestRunner},
 *     upstream boundary batch 7a): sessions, setups, the body through the ONE
 *     production entry with the platform's {@link com.legend.testexecutionplan.AssertListener};
 *     every assert is the platform's verdict; the harness attaches its referee
 *     and its census through {@link TestObserver} and owns no judgment;</li>
 * <li><b>referee</b> — {@link com.legend.harness.ReplayReferee#INSTANCE}
 *     (golden SQL and plan text brought to rows on the engine's own H2);</li>
 * <li><b>score</b> — PASS / FAIL per test with the failure's reason; the
 *     rosters are the deliverable.</li>
 * </ol>
 *
 * <p>There is no second executor, no recognized "test forms", no census.
 * A body the platform cannot run is a FAIL with the platform's own
 * message as its reason.
 */
public final class MinimalCorpus {

    /** The door the corpus runs at (the one-edition program's L8, 2026-12-02): the harness's one setting, read for the
     *  corpus's harness ({@code compat.Harness.CORPUS}: legend-engine's door by default, the lanes' and their pins';
     *  legend-pure's a measurement with no pins of its own yet). The corpus asks it for its parts and never which door
     *  it is. */
    private static final com.legend.compat.HarnessDoor DOOR = com.legend.compat.HarnessDoor.current(
            com.legend.compat.Harness.CORPUS);


    /** A test's outcome. SKIPPED (Phase 0.3): the body ran without a
     * failure but adjudicated NO verdict and the platform states the
     * program reaches no verdict function — such a test proves nothing
     * and is never counted as a pass. */
    /** ACCEPTED = a DECIDED divergence (USER, 2026-09-08): the test fails,
     * the failure carries the register's witness, and the trace bucket says
     * why the engine's golden is not the spec; never a pass, never hidden. */
    /** UNWITNESSED (the honest-verdicts build's part 4, T3, 2026-12-05; the user's ruling of that day, "reported as
     * unwitnessed, apart from passes, in the harness's own score"): the body passed, and every assert that judged it
     * was a rows leg the referee matched EMPTY AGAINST EMPTY -- true, but it witnesses only that our SQL ran. The
     * harness's own score, never the test runner's status. */
    public enum Status { PASS, FAIL, SKIPPED, ACCEPTED, UNWITNESSED }

    /** What a PASS proves (Phase 0.7, audit §3's ladder), derived from the
     * verdict log the runner reports for the test — never from reading its
     * body: DIFFERENTIAL = the referee matched a rows leg against the
     * engine's golden (the strongest witness; whether a literal assert
     * also held is a second census); LITERAL = a value assert was judged
     * with no referee involved; CARDINALITY = only size / emptiness /
     * boolean asserts; SPELLING = every verdict was decided by text
     * (declined); NONE = no verdict (never a pass since batch 128). */
    public enum Strength { DIFFERENTIAL, LITERAL, CARDINALITY, SPELLING, NONE }

    /** One outcome with its reason. {@code verdicts} = assert verdicts
     * the platform reported. */
    public record Result(String fqn, Status status, int verdicts, String reason,
            Strength strength, boolean literalToo) {
        public Result(String fqn, Status status, int verdicts, String reason) {
            this(fqn, status, verdicts, reason, Strength.NONE, false);
        }

        public boolean pass() {
            return status == Status.PASS;
        }
    }

    /** The asserts that pin a COUNT or a boolean, not a value (the catalog's
     * assert family by exact FQN). */
    private static final Set<String> CARDINALITY_ASSERTS = Set.of(
            "meta::pure::functions::asserts::assert",
            "meta::pure::functions::asserts::assertFalse",
            "meta::pure::functions::asserts::assertSize",
            "meta::pure::functions::asserts::assertEmpty",
            "meta::pure::functions::asserts::assertNotEmpty");

    static final String RUNTIME = "rcorpus::Rt";
    private static final String CONNECTION = "rcorpus::Conn";
    /** The referee's runtime and connection (H2), on a lane not on H2 (the referee spike of 2026-12-07). */
    private static final String REFEREE_RUNTIME = "rcorpus::RefereeRt";
    private static final String REFEREE_CONNECTION = "rcorpus::RefereeConn";
    /** Corpus files that are the ENGINE'S IMPLEMENTATION of a platform-owned
     * function family, not test input: loaded, they would redefine the
     * family as user Pure and every test would resolve to the engine's
     * implementation instead of the platform's (measured, batch 134: with
     * this file admitted the 49 {@code lineage::scanRelations} tests inline
     * the engine's {@code scanRelations} and wall on {@code
     * openVariableValues}). The reference checkout is spec, never runtime
     * (user ruling 2026-08-28). Skipped BY NAME and reported — the file
     * defines no test (0 {@code <<test.Test>>}). */
    private static final Map<String, String> ENGINE_IMPLEMENTATION_FILES = Map.of(
            "lineage/scanRelations/scanRelations.pure",
            "the engine's implementation of the platform-owned meta::pure::lineage::scanRelations family");
    /** The exclusion keys, RELATIONAL-relative — for the upstream path manifest
     *  ({@code UpstreamPathManifestTest}): a key that names no file admits the
     *  engine's implementation silently, which is exactly what it must not do. */
    public static java.util.Set<String> engineImplementationFileKeys() {
        return ENGINE_IMPLEMENTATION_FILES.keySet();
    }
    /** The graphFetch domain model (engine-core), an optional LIBRARY input
     *  beside {@link Corpus#M2M_TESTS}. ENGINE_ROOT-relative. */
    public static final String GRAPH_FETCH_DOMAIN =
            "legend-engine-core/legend-engine-core-pure/"
            + "legend-engine-pure-code-compiled-core/"
            + "src/main/resources/core/pure/graphFetch/domain";
    /** The engine-implementation files skipped, with their reason (reported). */
    private final List<String> engineImplementationSkips = new ArrayList<>();
    /** Upstream inputs this run could NOT find — a named SHAPE/LIBRARY file, a
     *  library directory, or an exclusion key that matched no file. LOUD: the
     *  corpus test fails on a non-empty list (upstream boundary program batch
     *  2, 2026-09-10 — until then each of these was a silent {@code continue},
     *  and a starved input passes green: batch 155 traded the prelude's parity
     *  guard for exactly this class of silence). */
    private final List<String> missingInputs = new ArrayList<>();

    public List<String> missingInputs() {
        return List.copyOf(missingInputs);
    }

    public List<String> engineImplementationSkips() {
        return List.copyOf(engineImplementationSkips);
    }

    private final ModelContext ctx;

    /** The corpus's ONE compiled world (libraries, shapes, every corpus
     * file) — the eager-compile probe types every body in it
     * (COMPILE_EVERYTHING_HOMEWORK, P3: "everything compiles when needed"). */
    public ModelContext context() {
        return ctx;
    }

    private final Map<String, String> elementSources;
    private final List<Compiler.ModelSource> sources;

    /** Every source unit the corpus world was parsed from (the eager-compile
     * probe rebuilds the world with more files to measure what they close). */
    public List<Compiler.ModelSource> sources() {
        return sources;
    }

    /** Element FQN → the source unit it was parsed from (the eager-compile
     * probe attributes failures by file). */
    public Map<String, String> elementSources() {
        return elementSources;
    }
    /** Zero-arg functions of the SHARED fixture sources (the corpus-wide
     * setup — relationalSetUp.pure's createTablesAndFillDb family). */
    private final List<String> sharedSetups = new ArrayList<>();
    private final Map<String, ValueSpecification> sharedSetupPrograms = new LinkedHashMap<>();
    /** Library files skipped because they do not parse (reported). */
    private final List<String> libraryWalls = new ArrayList<>();
    /** Elements defined by library sources (model only, never tests). */
    private final Set<String> libraryElements = new LinkedHashSet<>();
    /** The classes and enums admitted from {@link Corpus#SHAPE_FILES}. */
    private final Set<String> shapeElements = new LinkedHashSet<>();

    public List<String> libraryWalls() {
        return List.copyOf(libraryWalls);
    }

    /** The referee's mirrors, named apart ({@code c2Mirror<N>}). */
    private static final java.util.concurrent.atomic.AtomicInteger MIRROR_IDS =
            new java.util.concurrent.atomic.AtomicInteger();

    /** The product's discovery over the corpus world, and its runner. */
    private final PureTests.Discovery discovery;
    private final PureTestRunner runner;
    /** The harness's per-test machinery: the referee, its ledger and its reports (the referee spike of 2026-12-07). */
    private final CorpusObserver observer;

    // ---- FIND + ASSEMBLE --------------------------------------------------

    public MinimalCorpus() throws IOException {
        List<Compiler.ModelSource> shared = sharedSources();
        List<Compiler.ModelSource> all = new ArrayList<>(shared);
        Set<String> seen = new LinkedHashSet<>();
        for (Compiler.ModelSource s : shared) {
            seen.add(s.text());
        }
        java.util.Set<String> matchedExclusionKeys = new java.util.HashSet<>();
        for (Path f : corpusFiles()) {
            // '/' ALWAYS: the keys above are forward-slash relative paths, and
            // Path.toString uses the PLATFORM separator — on Windows nothing
            // matched, so the engine's scanRelations implementation was
            // admitted as user Pure and inlined over the platform's, failing
            // exactly the 49 lineage tests this map exists to protect
            // (Windows CI gate 4, 2026-09-09 — the count matched the batch-134
            // measurement in the comment above to the test).
            String rel = Corpus.RELATIONAL.relativize(f).toString()
                    .replace(java.io.File.separatorChar, '/');
            if (ENGINE_IMPLEMENTATION_FILES.containsKey(rel)) {
                engineImplementationSkips.add(rel + " — " + ENGINE_IMPLEMENTATION_FILES.get(rel));
                matchedExclusionKeys.add(rel);
                continue;
            }
            String text = Files.readString(f);
            if (seen.add(text)) {
                all.add(new Compiler.ModelSource(
                        Corpus.RELATIONAL.relativize(f).toString()
                                .replace(java.io.File.separatorChar, '/'), text));
            }
        }
        // an exclusion key that matched NO file: the engine's implementation
        // it names would have been admitted as user Pure (Windows CI 2026-09-09
        // found this by the separator; a moved upstream file finds it the same
        // way) — reported, never silent
        for (String key : ENGINE_IMPLEMENTATION_FILES.keySet()) {
            if (!matchedExclusionKeys.contains(key)) {
                missingInputs.add("ENGINE_IMPLEMENTATION_FILES key matched no corpus file: "
                        + key + " (under " + Corpus.RELATIONAL + ")");
            }
        }
        // LIBRARY sources are optional inputs (the platform's own M2M test
        // models, the graphFetch domain, two named engine files): one that
        // does not parse is skipped BY NAME — reported, never silent
        for (Path f : libraryFiles()) {
            String text = Files.readString(f);
            if (!seen.add(text)) {
                continue;
            }
            Compiler.ModelSource src = new Compiler.ModelSource(
                    "library/" + f.getFileName(), text);
            List<String> walls = new ArrayList<>();
            Compiler.parseSources(List.of(src), (name, err) -> walls.add(err),
                    com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
            if (walls.isEmpty()) {
                // library sources contribute MODEL only: their own test
                // functions (the platform's M2M suites) are not this corpus
                Compiler.ParsedModule one = Compiler.parseSources(List.of(src),
                        (name, err) -> { }, com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
                refusePlatformNamespace(one.model().elements());
                all.add(src);
                for (PackageableElement el : one.model().elements()) {
                    libraryElements.add(el.qualifiedName());
                }
            } else {
                libraryWalls.add(f.getFileName() + " => " + walls.get(0));
            }
        }
        List<String> parseWalls = new ArrayList<>();
        Compiler.ParsedModule parsed = Compiler.parseSources(all,
                (name, err) -> parseWalls.add(name + " => " + err),
                com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
        // EVERY source (the corpus's own files included) is under the
        // platform-namespace guard: nothing the harness loads may define
        // the platform's stdlib
        refusePlatformNamespace(parsed.model().elements());
        if (!parseWalls.isEmpty()) {
            throw new IllegalStateException("corpus parse walls: " + parseWalls);
        }
        if (!parsed.duplicateElements().isEmpty()) {
            throw new IllegalStateException("corpus duplicate elements: "
                    + parsed.duplicateElements());
        }
        // SHAPE files (Corpus.SHAPE_FILES, batch 155): each named engine
        // file's CLASSES AND ENUMS join the graph — its functions do not.
        // A shape the corpus tree already declares keeps the corpus's own
        // (first definition wins, as parseSources does); a shape the prelude
        // declares yields to the prelude later (Compiler.withoutPreludeShadows,
        // the T4 receipt list). Each element keeps its section's imports.
        parsed = withShapes(parsed);
        // SPIKE (the referee spike of 2026-12-07): a lane not on the referee's database plans each program a second time
        // for the referee's H2, with the product's own planner, so the referee reads its ledger from that plan's steps
        parsed = withRefereeRuntime(parsed);
        Compiler.BuiltModule built = Compiler.buildModule(parsed.model());
        Map<String, String> dbBindings = new LinkedHashMap<>();
        for (PackageableElement el : parsed.model().elements()) {
            if (el instanceof com.legend.model.DatabaseDefinition db) {
                dbBindings.put(db.qualifiedName(), CONNECTION);
            }
        }
        ctx = ((com.legend.compiler.element.PureModelContext) built.context())
                .withExecutionOverlay(
                        new com.legend.model.RuntimeDefinition(RUNTIME, List.of(),
                                dbBindings, List.of()),
                        new com.legend.model.ConnectionDefinition(CONNECTION, null, BACKEND.type(),
                                new com.legend.model.ConnectionSpecification.InMemory(),
                                new com.legend.model.AuthenticationSpec.NoAuth()));
        discovery = PureTests.discover(parsed.model(), libraryElements);
        elementSources = Map.copyOf(parsed.model().elementSources());
        sources = List.copyOf(all);
        // the shared fixture's own zero-arg functions (parsed apart so
        // their FQNs are known without an element→source index)
        Compiler.ParsedModule sharedParsed = Compiler.parseSources(shared,
                (name, err) -> { }, com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
        for (PackageableElement el : sharedParsed.model().elements()) {
            // a TEST is never a setup, whatever its effects; a zero-arg
            // fixture function is a setup only when the PLATFORM says its
            // body has statement effects (Phase 0.8 — the arity rule alone
            // nominated testRuntime(), the type-inference maps, … as
            // "inert setups"; the fact decides, not the arity)
            if (el instanceof FunctionDefinition f && f.parameters().isEmpty()
                    && f.stereotypes().stream().noneMatch(st ->
                            st.stereotypeName().equals("Test"))) {
                ValueSpecification resolved = Compiler.resolveQuery(
                        List.of(new AppliedFunction(f.qualifiedName(), List.of())),
                        new ImportScope(List.of()), ctx);
                // read in the corpus's door's edition, as the door admits a body (B1a, 2026-12-06: until then with no
                // edition's reading); a helper that does not type there is kept as a setup, so that running it names
                // it in each test's failure, rather than failing the corpus's construction (B1a's audit, N3)
                boolean effects;
                try {
                    effects = com.legend.testdoor.TestExecution.statementEffects(
                            DOOR.admittedBody(Compiler.queryResolved(ctx, resolved), com.legend.compat.Harness.CORPUS));
                } catch (RuntimeException typingFails) {
                    effects = true;
                }
                if (effects) {
                    sharedSetups.add(f.qualifiedName());
                    sharedSetupPrograms.put(f.qualifiedName(), resolved);
                }
            }
        }
        // the corpus is ONE model every body reads: its catalog made once, before any body, with the model's rows, and
        // every body planned over it -- none registers them again (2026-12-01,
        // docs/records/corpus-catalog-preload-2026-12-01.md; until then each body that read the catalog inserted the
        // model's 8 MB of rows and rolled them back)
        com.legend.testdoor.TestExecution.preloadCatalog(ctx, RUNTIME);
        observer = new CorpusObserver();
        runner = new PureTestRunner(ctx, RUNTIME, MinimalCorpus::openWorkspace, sharedSetups,
                discovery.setupsByPackage(), observer,
                // the judge mode alone: the style is the audience's (B3 step 2b, 2026-11-24 -- a style set here was
                // dropped by judgedAs, which keeps the judge mode alone: the review of step 2's M1); and the preloaded
                // catalog, which every body is planned over
                // (the judge: the host's, the corpus being a compatibility audience (rule 4 of the rules of record); the
                // -Dlegend.judge.mode property that named it, whose one accepted value was host, deleted 2026-12-02, the
                // one-edition program's L8, the census's H05)
                com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(DOOR.judge(null)).withCatalogPreloaded());
        sharedSetupPrograms.forEach(runner::registerSetup);
    }

    /** {@code parsed} plus the classes and enums of every SHAPE file. */
    private Compiler.ParsedModule withShapes(Compiler.ParsedModule parsed) throws IOException {
        Set<String> declared = new LinkedHashSet<>();
        for (PackageableElement el : parsed.model().elements()) {
            declared.add(el.qualifiedName());
        }
        List<PackageableElement> elements = new ArrayList<>(parsed.model().elements());
        Map<String, Integer> offsets = new LinkedHashMap<>(parsed.model().elementOffsets());
        Map<String, ImportScope> imports = new LinkedHashMap<>(parsed.model().elementImports());
        Map<String, String> sources = new LinkedHashMap<>(parsed.model().elementSources());
        for (Path f : Corpus.SHAPE_FILES) {
            if (!Files.isRegularFile(f)) {
                missingInputs.add("SHAPE_FILES entry is not a file: " + f);
                continue;
            }
            String name = "shape/" + f.getFileName();
            List<String> walls = new ArrayList<>();
            Compiler.ParsedModule one = Compiler.parseSources(
                    List.of(new Compiler.ModelSource(name, Files.readString(f))),
                    (n, err) -> walls.add(err), com.legend.parser.GrammarLevel.LEGEND_PLATFORM);
            if (!walls.isEmpty()) {
                libraryWalls.add(f.getFileName() + " => " + walls.get(0));
                continue;
            }
            for (PackageableElement el : one.model().elements()) {
                boolean shape = el instanceof com.legend.model.ClassDefinition
                        || el instanceof com.legend.model.EnumDefinition;
                if (!shape || !declared.add(el.qualifiedName())) {
                    continue;
                }
                elements.add(el);
                Integer off = one.model().elementOffsets().get(el.qualifiedName());
                if (off != null) {
                    offsets.put(el.qualifiedName(), off);
                }
                ImportScope scope = one.model().elementImports().get(el.qualifiedName());
                if (scope != null) {
                    imports.put(el.qualifiedName(), scope);
                }
                sources.put(el.qualifiedName(), name);
                shapeElements.add(el.qualifiedName());
            }
        }
        Map<String, String> texts = new LinkedHashMap<>(parsed.sourceTexts());
        return new Compiler.ParsedModule(
                new com.legend.model.ParsedModel(elements, parsed.model().imports(), null,
                        offsets, imports, sources, parsed.model().unclaimedSections()),
                parsed.duplicateElements(), texts);
    }

    /** The referee's runtime (the referee spike of 2026-12-07): every database the model declares on one H2
     *  connection, as {@link #RUNTIME} binds them on the lane's, for the twin a lane not on H2 plans of each program
     *  ({@code compat.PlanLedger}); a lane on H2 reads its own plans and declares none. */
    private static Compiler.ParsedModule withRefereeRuntime(Compiler.ParsedModule parsed) {
        if (BACKEND.type() == com.legend.model.ConnectionDefinition.DatabaseType.H2) {
            return parsed;
        }
        Map<String, String> bindings = new LinkedHashMap<>();
        for (PackageableElement el : parsed.model().elements()) {
            if (el instanceof com.legend.model.DatabaseDefinition db) {
                bindings.put(db.qualifiedName(), REFEREE_CONNECTION);
            }
        }
        List<PackageableElement> elements = new ArrayList<>(parsed.model().elements());
        elements.add(new com.legend.model.RuntimeDefinition(REFEREE_RUNTIME, List.of(), bindings, List.of()));
        elements.add(new com.legend.model.ConnectionDefinition(REFEREE_CONNECTION, null,
                com.legend.model.ConnectionDefinition.DatabaseType.H2,
                new com.legend.model.ConnectionSpecification.InMemory(),
                new com.legend.model.AuthenticationSpec.NoAuth()));
        return new Compiler.ParsedModule(
                new com.legend.model.ParsedModel(elements, parsed.model().imports(), null,
                        parsed.model().elementOffsets(), parsed.model().elementImports(),
                        parsed.model().elementSources(), parsed.model().unclaimedSections()),
                parsed.duplicateElements(), parsed.sourceTexts());
    }

    private static List<Compiler.ModelSource> sharedSources() throws IOException {
        List<Compiler.ModelSource> out = new ArrayList<>();
        int i = 0;
        for (String rel : List.of("tests/testModel/simpleTestModel.pure",
                "tests/testModel/inheritanceTestModel.pure",
                "tests/relationalSetUp.pure", "relationalExtension.pure")) {
            out.add(new Compiler.ModelSource("shared-" + i++ + ".pure", Corpus.read(rel)));
        }
        return out;
    }

    /** A platform-independent ordering key: the path with '/' separators.
     *  Sorting Paths directly is CASE-INSENSITIVE on Windows and case-
     *  sensitive on POSIX, which reorders the whole corpus. */
    private static String sortKey(Path p) {
        return p.toString().replace(java.io.File.separatorChar, '/');
    }

    private static List<Path> corpusFiles() throws IOException {
        try (Stream<Path> walk = Files.walk(Corpus.RELATIONAL)) {
            return walk.filter(f -> f.toString().endsWith(".pure") && Files.isRegularFile(f))
                    // ORDER BY THE ID, not the Path: Windows's Path.compareTo
                    // is CASE-INSENSITIVE, so a Path sort gives a DIFFERENT
                    // corpus order there — and this order decides the model
                    // assembly and the dedup below (Windows CI, 2026-09-09)
                    .sorted(java.util.Comparator.comparing(MinimalCorpus::sortKey))
                    .toList();
        }
    }

    private List<Path> libraryFiles() throws IOException {
        List<Path> out = new ArrayList<>();
        Path gfDomain = Corpus.ENGINE_ROOT.resolve(GRAPH_FETCH_DOMAIN);
        for (Path dir : List.of(Corpus.M2M_TESTS, gfDomain)) {
            if (Files.isDirectory(dir)) {
                try (Stream<Path> s = Files.walk(dir)) {
                    out.addAll(s.filter(f -> f.toString().endsWith(".pure"))
                            .sorted(java.util.Comparator.comparing(MinimalCorpus::sortKey))
                            .toList());
                }
            } else {
                missingInputs.add("library directory is not a directory: " + dir);
            }
        }
        for (Path lib : Corpus.LIBRARY_FILES) {
            if (Files.isRegularFile(lib)) {
                out.add(lib);
            } else {
                missingInputs.add("LIBRARY_FILES entry is not a file: " + lib);
            }
        }
        return out;
    }

    /** The runnable tests: every {@code <<test.Test>>} the engine's own
     *  marks do not exclude, in the engine suite's order. */
    public List<PureTests.TestCase> tests() {
        return discovery.runnable();
    }

    /** The DENOMINATOR, re-derived from the model every run (Phase 0.8):
     * {@code declared} = every {@code <<test.Test>>} function the corpus
     * defines, {@code excluded} = those the engine's own stereotypes take
     * out (ToFix / ExcludeAlloy), {@code discovered} = the runnable rest.
     * The run prints the triple and pins it against a comment-stripped
     * text scan of the corpus tree, so a bigger or smaller corpus, or a
     * discovery rule that drops a test, is loud. */
    public record Census(int declared, int excluded, int discovered) {
    }

    public Census census() {
        int declared = discovery.tests().size();
        int runnable = discovery.runnable().size();
        return new Census(declared, declared - runnable, runnable);
    }

    // ---- SESSION (the harness's connection kinds) ---------------------------

    /** {@code -Drcorpus.backend}: the lane's database, its test backend by name ({@code TestBackends.named}): the
     *  platform's own (the default, and the reference lane), the referee's (the PORTABILITY lane: every session a
     *  fresh referee session, the golden run on the session itself, the platform's dialect following the connection),
     *  or a lane on another database or on the warehouse (2026-10-12, docs/CLOUD_BACKENDS_PCT_2026_10_11.md §20). Each
     *  session is a workspace of the backend's ({@code TestBackend.openWorkspace}); a backend with none is refused by
     *  name at the first. */
    static final TestBackend BACKEND = backend();

    private static TestBackend backend() {
        String lane = System.getProperty("rcorpus.backend", "").trim().toLowerCase(java.util.Locale.ROOT);
        return lane.isEmpty() ? TestBackends.platform() : TestBackends.named(lane);
    }

    // (refereeLane, whether the lane's session was the referee's own, so that its golden ran on the session itself
    // and no mirror replayed beside it: no lane since 2026-11-05 -- the referee is legend-engine's H2 (2.1.214), loaded
    // apart from lite's, so every lane's goldens replay on a mirror. Always false, deleted 2026-12-02, the one-edition
    // program's L2, census H11.)

    public void endSession() {
        runner.endSession();
    }

    /** Verdicts DECIDED BY TEXT, as the platform reported them (Phase 0.6):
     * {@code reason + ' ' + test} → count; the run prints and pins them. */
    private final Map<String, Integer> textDecided = new LinkedHashMap<>();

    public Map<String, Integer> textDecided() {
        return java.util.Collections.unmodifiableMap(textDecided);
    }

    /** Setups the platform derived as INERT (no statement effects) and so
     * never ran — counted and pinned by the run (Phase 0.2). */
    public Set<String> inertSetups() {
        return runner.inertSetups();
    }

    // ---- THE HARNESS'S INSTRUMENTS, attached through the product's seam -----

    /** A workspace of the lane's backend as a session the runner owns (D68, 2026-10-30): closing it detaches and
     *  closes the workspace, as the backend's connection did. */
    private static com.legend.exec.Sessions.Session openWorkspace() {
        try {
            // the corpus runs on the edge's database (the audit's J22, 2026-11-17)
            return com.legend.testbackend.TestSessions.owning(BACKEND.openWorkspace(com.legend.edge.PureText.ENGINE_CONNECTION_DATA));
        } catch (SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
    }

    /** The referee (the replay referee with its H2 mirror), the raw-SQL
     * recorder with the session's seed ledger, and the text-decided census —
     * everything the harness adds to a run, and nothing it judges. */
    private final class CorpusObserver implements TestObserver {
        private @com.legend.base.Nullable Connection mirrorConn;
        /** The session's non-query statements so far — the referee's seed
         * ledger prefix for every later test of the session. */
        private final List<com.legend.compat.RawLedger.Raw> seedLedger = new ArrayList<>();
        private @com.legend.base.Nullable com.legend.compat.RawLedger.Recorder recorder;
        private @com.legend.base.Nullable com.legend.harness.ReplayReferee referee;
        /** The test's ledger, read from the plans the referee's hearing is opened with (the referee spike). */
        private @com.legend.base.Nullable com.legend.compat.PlanLedger ledger;
        /** The referee's reports for the upcoming verdict, then each verdict's, in order, and whether it matched at any
         *  point of the test (the harness's own, the referee spike of 2026-12-07: the runner's verdicts until then). */
        private @com.legend.base.Nullable String declinedAhead;
        private @com.legend.base.Nullable String refereedAhead;
        private final List<String[]> reportsByVerdict = new ArrayList<>();
        private boolean refereeMatched;
        private com.legend.compat.RawLedger.Recorder.@com.legend.base.Nullable Mark mark;
        private @com.legend.base.Nullable String currentTest;

        @Override
        public void testStarted(PureTests.TestCase t) {
            // the referee's declines and verdict roster name the test they
            // belong to (display attribution only, no verdict flows through it)
            currentTest = t.fqn();
            declinedAhead = null;
            refereedAhead = null;
            reportsByVerdict.clear();
            refereeMatched = false;
            com.legend.harness.RefereeVerify.CURRENT_TEST.set(t.fqn());
            // the measurement's one attribution label: the censuses' samples name the running test (leg 3.0: database
            // mode's bug list); 2026-11-09, one label where each census held a hook of its own
            com.legend.base.Attribution.to(t.fqn());
            if (com.legend.diagnostics.Diagnostics.on("progress")) {
                System.err.println("[corpus2] > " + t.fqn());
            }
        }

        @Override
        public void sessionBegan(String pkg, com.legend.exec.Sessions.Session conn) {
            // the referee's mirror replays goldens beside the session (every lane's: none is the referee's own)
            if (com.legend.harness.RefereeVerify.ready()) {
                try {
                    mirrorConn = com.legend.testbackend.RefereeBackend.instance().openReferee("c2Mirror" + MIRROR_IDS.getAndIncrement());
                } catch (SQLException e) {
                    throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
                }
                com.legend.harness.ReplayReferee.mirrorBegin(mirrorConn);
            }
            seedLedger.clear();
        }

        @Override
        public void sessionEnding() {
            com.legend.harness.ReplayReferee.mirrorEnd();
            if (mirrorConn != null) {
                try {
                    mirrorConn.close();
                } catch (SQLException ignored) {
                    // a mirror that fails to close cannot poison the next
                }
            }
            mirrorConn = null;
        }

        @Override
        public void privateWorkspace(boolean on) {
            com.legend.harness.ReplayReferee.mirrorSuspend(on);
        }

        /** legend-engine's audience for {@code t} (B3 step 2b, 2026-11-24: its options, its run hook and its door
         *  together, so none is chosen apart from the others), built by the doors' one definition (census C30, the
         *  one-edition program's L8, 2026-12-02; the user's word to option A: written here until then): the door's options,
         *  style and SQL-text arm for the corpus, its appeals heard at the edge, and its test-body reader. The corpus hands
         *  in its own per-test machinery alone: the raw-SQL ledger of THIS test (Phase 2b: the session's seed prefix, then
         *  everything the setups and the body execute; the executor appends through the options, the referee reads it)
         *  and its replay referee over that ledger, both kept here for the corpus's own reads; and the test resources as
         *  a store (data: docs/DATA_IN_THE_PLAN_2026_11_09.md L1, 2026-11-09: a CSV load's plan names its file by
         *  reference and digest, the run reads it from here; the referee's copy of a CSV load reads the bytes the plan's
         *  load read, B2b). */
        @Override
        public com.legend.test.Audience audience(PureTests.TestCase t) {
            com.legend.executionplan.DataStores stores =
                    com.legend.executionplan.DataStores.resources(Corpus.RELATIONAL.getParent().getParent());
            // the referee spike (2026-12-07): the ledger is read from the plans the hearing hears, through their H2 twin
            // on a lane not on H2 -- the same admitted program planned by the product's planner for the referee's H2
            com.legend.testdoor.ExecuteOptions twinOptions = DOOR.options(com.legend.compat.Harness.CORPUS, stores)
                    .withCatalogPreloaded();
            ledger = new com.legend.compat.PlanLedger(stores,
                    BACKEND.type() == com.legend.model.ConnectionDefinition.DatabaseType.H2 ? null
                            : q -> com.legend.testdoor.TestExecution.planBody(q, REFEREE_RUNTIME, twinOptions));
            return DOOR.audience(com.legend.compat.Harness.CORPUS,
                    shared -> {
                        com.legend.compat.RawLedger.Recorder made = new com.legend.compat.RawLedger.Recorder(
                                shared ? seedLedger : List.of());
                        recorder = made;
                        referee = new com.legend.harness.ReplayReferee(made, this::refereeDeclined,
                                this::refereeOutcome);
                        return made;
                    },
                    () -> java.util.Objects.requireNonNull(referee, "the test's referee, made with its options"),
                    ledger, stores);
        }

        @Override
        public void bodyStarting(com.legend.exec.Sessions.Session conn, boolean effectful) {
            // the setups ran through: their plans recorded whole, before the attempt's mark (the referee spike)
            java.util.Objects.requireNonNull(ledger).complete();
            // the harness's own referee brackets the attempt on the driver's connection: the session's, asked for it
            try {
                mark = effectful ? java.util.Objects.requireNonNull(referee).beginAttempt(com.legend.testbackend.TestSessions.connectionOf(conn)) : null;
            } catch (SQLException e) {
                throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
            }
        }

        @Override
        public void bodyPassed(com.legend.exec.Sessions.Session conn, boolean effectful) {
            // the session state the body produced is what the engine's run
            // leaves too — kept whether or not the body adjudicated anything
            java.util.Objects.requireNonNull(ledger).complete();
            if (effectful) {
                try {
                    com.legend.harness.ReplayReferee.commitAttempt(com.legend.testbackend.TestSessions.connectionOf(conn));
                } catch (SQLException e) {
                    throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
                }
                mark = null;
            }
        }

        @Override
        public void bodyFailed(com.legend.exec.Sessions.Session conn, boolean effectful) {
            java.util.Objects.requireNonNull(ledger).abandon();
            if (effectful && mark != null) {
                try {
                    java.util.Objects.requireNonNull(referee).rollbackAttempt(com.legend.testbackend.TestSessions.connectionOf(conn), mark);
                } catch (SQLException e) {
                    throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
                }
                mark = null;
            }
        }

        @Override
        public void bodyFinished(PureTests.TestCase t, boolean shared, com.legend.testdoor.ExecuteOptions options) {
            // a setup that failed: its plan not recorded past what an assert read (none: a setup asserts nothing)
            if (ledger != null) {
                ledger.abandon();
            }
            if (shared && recorder != null) {
                seedLedger.clear();
                for (var stmt : recorder.entries()) {
                    if (!stmt.query()) {
                        seedLedger.add(stmt);
                    }
                }
            }
            com.legend.harness.RefereeVerify.CURRENT_TEST.remove();
        }

        /** The referee declined an assert's rows leg (Phase 0.6): a text-decided verdict, named by the arm; its reason
         *  marks the upcoming verdict. The referee's own report (the referee spike of 2026-12-07). */
        private void refereeDeclined(String name, String reason) {
            declinedAhead = reason;
            textDecided.merge(reason + " " + currentTest, 1, Integer::sum);
        }

        /** The referee judged an assert's rows leg: its outcome marks the upcoming verdict; a MATCH witnesses the test. */
        private void refereeOutcome(String name, String outcome) {
            refereedAhead = outcome;
            if ("MATCH".equals(outcome)) {
                refereeMatched = true;
            }
        }

        @Override
        public void verdict(String assertName, boolean pass, @com.legend.base.Nullable String detail) {
            reportsByVerdict.add(new String[] {declinedAhead, refereedAhead});
            declinedAhead = null;
            refereedAhead = null;
        }
    }

    // ---- RUN + SCORE -----------------------------------------------------------

    /** Run one test through the product's runner and score it for the rosters
     *  (the strength ladder is read off the runner's verdict log). */
    /** The body's shape letters ({@link com.legend.testplan.ProgramFacts#shape()}) of a test this
     * corpus ran — the block-compiler homework's census. */
    public @com.legend.base.Nullable String bodyShape(String fqn) {
        return runner.bodyShape(fqn);
    }

    public Result run(PureTests.TestCase t) {
        long emptyBefore = com.legend.harness.ReplayReferee.EMPTY_MATCHES.sum();
        PureTestRunner.Result r = runner.run(t);
        JudgeLedger.record(t.fqn(), r);   // leg 3.3: the per-assert ledger, when configured
        // the tests whose every refereed rows leg matched EMPTY AGAINST EMPTY (the one-seam program's build 1,
        // 2026-12-04, the orchestrator's done-when): counted by the harness's own referee where it compares (its
        // audit, the same day: no label the test runner reads), listed by test with its status and whether another
        // kind of verdict judged it too -- a weak witness, never counted apart in the strength ladder yet
        List<String[]> reports = List.copyOf(observer.reportsByVerdict);
        long refereed = reports.stream().filter(v -> v[1] != null).count();
        long empty = com.legend.harness.ReplayReferee.EMPTY_MATCHES.sum() - emptyBefore;
        if (refereed > 0 && empty == refereed) {
            boolean other = reports.stream().anyMatch(v -> v[1] == null);
            System.out.println("[corpus2] empty-match-only " + t.fqn() + " " + r.status() + " refereed=" + refereed
                    + (other ? " +other-verdicts" : ""));
            if (!other && r.status() == PureTestRunner.Status.PASS) {
                // no verdict but empty rows matched empty: a pass that witnesses nothing, its own count (T3)
                return new Result(t.fqn(), Status.UNWITNESSED, r.verdictCount(),
                        "every rows leg matched empty against empty (" + refereed + ")");
            }
        }
        return switch (r.status()) {
            case FAIL -> new Result(t.fqn(), Status.FAIL, r.verdictCount(), r.reason());
            case SKIPPED -> new Result(t.fqn(), Status.SKIPPED, 0, r.reason());
            case PASS -> {
                // the strength ladder (Phase 0.7): counts of what judged the asserts
                // a text-decided assert is the one whose decline preceded its
                // verdict; a refereed one was judged by the referee's rows, not
                // a literal; the rest the platform judged by value or count
                int textDecidedCount = 0;
                int cardinality = 0;
                int literal = 0;
                for (int i = 0; i < r.verdicts().size(); i++) {
                    PureTestRunner.Verdict v = r.verdicts().get(i);
                    String[] rep = i < reports.size() ? reports.get(i) : new String[2];
                    if (rep[0] != null) {
                        textDecidedCount++;
                    } else if (rep[1] != null) {
                        continue;
                    } else if (CARDINALITY_ASSERTS.contains(v.assertName())) {
                        cardinality++;
                    } else {
                        literal++;
                    }
                }
                Strength strength = observer.refereeMatched ? Strength.DIFFERENTIAL
                        : literal > 0 ? Strength.LITERAL
                        : cardinality > 0 ? Strength.CARDINALITY
                        : Strength.SPELLING;
                yield new Result(t.fqn(), Status.PASS, r.verdictCount(),
                        r.verdictCount() + " verdict(s) " + strength, strength,
                        literal > 0 || cardinality > 0);
            }
        };
    }

    // ---- small structural helpers ------------------------------------------

    static void refusePlatformNamespace(List<? extends PackageableElement> elements) {
        for (PackageableElement el : elements) {
            // the stdlib is FUNCTIONS; a class/enum/association under the
            // package (meta::pure::functions::tests::model::Person — the PCT
            // fixture model) is a fixture, the thing under test (batch 145)
            if (el.qualifiedName().startsWith(PLATFORM_STDLIB_PACKAGE)
                    && (el instanceof FunctionDefinition
                            || el instanceof com.legend.model.NativeFunctionDefinition)) {
                throw new IllegalStateException("platform-namespace library element "
                        + el.qualifiedName() + ": reference checkouts are spec, never runtime");
            }
        }
    }

    private static final String PLATFORM_STDLIB_PACKAGE = "meta::pure::functions::";


    /** The platform's message, WHOLE, on one line ({@link PureTestRunner#whole}). */
    static String whole(@com.legend.base.Nullable String s) {
        return PureTestRunner.whole(s);
    }
}
