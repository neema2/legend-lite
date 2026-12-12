package com.legend;

import com.legend.planner.CrossStoreGuard;

import com.legend.compiler.KnowledgeLayer;
import com.legend.compiler.ModelBuilder;
import com.legend.compiler.NameResolver;
import com.legend.compiler.element.PureModelContext;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.normalizer.ModelNormalizer;
import com.legend.model.NormalizedModel;
import com.legend.door.ModelFromText;
import com.legend.model.ParsedModel;

import java.util.List;
import java.util.Objects;

/**
 * THE PLANNER (C2a, docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md): model text to a compiled model, a
 * query to its typed tree, its SQL tree and its SQL — the pipeline's steps A&rarr;J listed in
 * {@code package-info.java}, none of which needs a database. Running a planned query on a session (step K) is
 * {@link Execution}'s, which reaches the planner only through its public API ({@link #compileModel},
 * {@link #resolveQuery}, {@link #executesOn}, {@link #lower}). This class lives in {@code //core:planner}, whose
 * build has no execution library: a plan-only consumer (the WebAssembly planner) carries no database and no driver.
 */
public final class Compiler {

    private Compiler() {}

    /** Parse a model at the PRODUCT level (LEGEND_LITE) — the front door
     *  for product endpoints (the HTTP server), so they never touch the
     *  parser package directly. The Compiler is the product's provenance
     *  router: which level users get is decided HERE. */
    public static ParsedModel parseModel(String source) {
        return ModelFromText.parse(source,
                com.legend.parser.GrammarLevel.LEGEND_LITE);
    }

    /** Parse one query/expression at the PRODUCT level. */
    public static com.legend.protocol.spec.ValueSpecification
            parseQuery(String query) {
        // through the parse door, which asks the run's wall (C5-J item 1, 2026-11-15)
        return com.legend.door.Parse.query(query, com.legend.parser.GrammarLevel.LEGEND_LITE);
    }

    /** A query's text as its lambda's protocol JSON at the PRODUCT level, without source information: text with no
     *  leading {@code |} reads as a lambda of no parameters. Lite's API v1 {@code query/parse} (2026-11-17: lite's own
     *  grammar, its islands included -- {@code #Cypher{...}#}, {@code #SQL}, {@code #TS}; legend-engine's grammarToJson,
     *  the edge's, reads legend-engine's). Through the parse door's product entry, which reads legend-lite's one grammar
     *  (J21 of the edge audit, 2026-11-17). */
    public static String parseQueryJson(String query) {
        return com.legend.door.Parse.lambdaJson(query, false);
    }


    /**
     * Frontend pipeline: Pure model source &rarr; typed {@link ModelContext}.
     *
     * <p>Drives steps 1&ndash;6 (the steps implemented in {@code core/} today;
     * the query/spec and backend steps land later):
     * <ol>
     *   <li><b>parse</b> &mdash; {@link com.legend.door.ModelFromText#parse} (the one parser's records, through the compiler's door).</li>
     *   <li><b>resolve-names</b> &mdash; {@link NameResolver#resolve(ParsedModel)}
     *       rewrites simple names to FQNs against the user imports + platform
     *       prelude (the prelude is owned by the resolver, not this driver).</li>
     *   <li><b>normalize</b> (Phase E) &mdash; {@link ModelNormalizer#normalize}
     *       externalizes body sites into synthesized functions.</li>
     *   <li><b>element-compile</b> (Phase F) &mdash; {@link PureModelContext#from}
     *       builds the typed model; synth functions flatten into
     *       {@code findFunction} uniformly with user functions.</li>
     * </ol>
     *
     * <p>This is the single orchestration point: it owns step <em>ordering</em>.
     * Each step is the same method its own unit tests exercise &mdash; there is
     * no orchestrator-only code path.
     *
     * @param model Pure model source (classes, enums, associations, databases,
     *              mappings, services, runtimes, ...).
     * @return the populated, queryable {@link ModelContext}.
     */
    public static ModelContext compileModel(@com.legend.base.Nullable String model) {
        return compileModel(model, com.legend.parser.GrammarLevel.LEGEND_LITE);
    }

    /** {@link #compileModel(String)} with {@code model} read in {@code grammar}: a door whose code is written in a
     *  grammar of its own names it (F02 of the one-edition census, 2026-12-03, the user's "8 okay": legend-engine's
     *  routes read a model's text in legend-engine's grammar, lite's less its declared extensions, so a text that grammar
     *  accepts is the model lite's reads, and an extension is refused in legend-engine's words). */
    public static ModelContext compileModel(@com.legend.base.Nullable String model,
            com.legend.parser.GrammarLevel grammar) {
        Objects.requireNonNull(model, "model");
        ModelContext ctx = buildPositioned(ModelFromText.parse(model, Objects.requireNonNull(grammar, "grammar")));
        com.legend.planner.PlanningObserver seen = com.legend.planner.PlanningObserver.installed();
        if (seen != null) {
            seen.modelCompiled(ctx, model);   // the planner's observer (E-1): the server's query log, when named
        }
        return ctx;
    }

    /**
     * {@code model} compiled over a LIBRARY it depends on -- a project's text, such as the timeseries library
     * ({@code projects/timeseries/model.pure}) -- held as a layer of its own: the library's elements parsed,
     * name-resolved, normalized and checked ONCE per process, content-addressed by the hash of its text as the boot
     * layer is, and entered into the model's index as the boot layer's elements are. The answer is
     * {@code compileModel(model + "\n" + library)}'s, its time aside -- a model's compile pays for its own elements
     * alone (docs/TS_V1_PROGRAM_2026_11_01.md A5, the user's option (c), 2026-11-06: "on the wire but compiled once
     * and held") -- and for one thing more exact: a place in the library (a refusal it raises names where) is its line
     * in the library's own text, where the one text counts the model's lines before it. An element of {@code model} that the library defines too is refused, as the one text refuses it:
     * "Duplicated element", or a signature repeated (the integrity check over a held layer, ModelIntegrity.check), or
     * a platform function both declare. What the layer cannot answer as the one text would is refused by name: an
     * association of a library class (the one text adds its properties to that class).
     */
    public static ModelContext compileModel(String model, String library) {
        Objects.requireNonNull(model, "model");
        Library lib = library(Objects.requireNonNull(library, "library"));
        ParsedModel parsed = ModelFromText.parse(model, com.legend.parser.GrammarLevel.LEGEND_LITE);
        try {
            ParsedModel resolved = NameResolver.resolveAlongside(parsed,
                    com.legend.compiler.NameUniverse.union(bootFqns(), lib.names()), null);
            refuseAssociationsOfTheLibrary(resolved, lib);
            Layer layer = normalizeWithSystem(resolved, null, lib);
            for (com.legend.model.FunctionId id : layer.adopted()) {
                if (lib.adopted().contains(id)) {
                    // the one text holds both declarations of the platform's function: refused as it refuses them
                    // (the third review's finding 3, 2026-11-07)
                    throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.MODEL,
                            "function '" + id.qualified() + "' is defined more than once: in the model and in the"
                                    + " library it is compiled over", id.qualified());
                }
            }
            ModelContext ctx = PureModelContext.from(layer.model(), layer.index(), null,
                    lib.checked().without(layer.adopted()), com.legend.lowering.PlatformRegistrations.current());
            com.legend.planner.PlanningObserver seen = com.legend.planner.PlanningObserver.installed();
            if (seen != null) {
                // the one text this model is (above), so a logged query replays over the same model (the audit of step
                // 9's S11, 2026-11-30, S3(d): a model held over a library was never told)
                seen.modelCompiled(ctx, model + "\n" + library);
            }
            return ctx;
        } catch (com.legend.error.ModelException e) {
            java.util.Optional<String> where = e.element() == null ? java.util.Optional.empty()
                    : parsed.position(e.element());
            if (where.isEmpty()) {
                throw e;
            }
            throw com.legend.error.ModelException.placed(e, where.get());
        }
    }

    /** The libraries held (a process holds the few it is given: one, the timeseries library, in practice). */
    private static final com.legend.cache.ContentStore LIBRARIES = new com.legend.cache.ContentStore(4);

    /**
     * A LIBRARY LAYER: its own elements as Phase E left them, the integrity of the library and the boot layer under
     * it (checked once, the library against the boot layer), and the names a model over it may use.
     */
    private record Library(NormalizedModel model, PureModelContext.CheckedLayer checked,
            com.legend.compiler.NameUniverse names,
            java.util.Set<com.legend.model.FunctionId> adopted, java.util.Set<String> classes) {
    }

    /**
     * An association of a model over a library with a library class at an end is refused by name: the one text adds
     * its properties to that class, and the library's class is the layer's, held for every model over it (the second
     * review's finding 6, 2026-11-06). The fix: the association in the library, or the one text.
     */
    private static void refuseAssociationsOfTheLibrary(ParsedModel resolved, Library lib) {
        for (com.legend.model.PackageableElement el : resolved.elements()) {
            if (el instanceof com.legend.model.AssociationDefinition ad) {
                for (com.legend.model.AssociationDefinition.AssociationEndDefinition end
                        : List.of(ad.property1(), ad.property2())) {
                    String target = end.targetClass() instanceof com.legend.protocol.TypeExpression.NameRef n ? n.name()
                            : end.targetClass() instanceof com.legend.protocol.TypeExpression.Generic g ? g.name() : null;
                    if (target != null && lib.classes().contains(target)) {
                        throw new com.legend.error.ModelException(com.legend.error.LegendCompileException.Phase.MODEL,
                                "association '" + ad.qualifiedName() + "' names the library's class '" + target
                                        + "': a model compiled over a library adds no property to the library's"
                                        + " classes -- declare the association in the library, or compile the one text",
                                ad.qualifiedName());
                    }
                }
            }
        }
    }

    private static Library library(String text) {
        return LIBRARIES.getOrCompute(com.legend.cache.Hash.ofUtf8(text), () -> {
            ParsedModel parsed = ModelFromText.parse(text, com.legend.parser.GrammarLevel.LEGEND_LITE);
            // the library alone over the boot layer, checked strictly (a library that does not compile is refused
            // whole, as compileModel refuses a model): the layer's own elements, then the boot layer's
            Layer layer;
            PureModelContext checked;
            try {
                layer = normalizeWithSystem(NameResolver.resolveAlongside(parsed, bootFqns(), null), null, null);
                checked = PureModelContext.from(layer.model(), layer.index(), null,
                        boot().checked().without(layer.adopted()), com.legend.lowering.PlatformRegistrations.current());
            } catch (com.legend.error.ModelException e) {
                // placed in the library's text, as compileModel places a model's (the second review, 2026-11-06)
                java.util.Optional<String> where = e.element() == null ? java.util.Optional.empty()
                        : parsed.position(e.element());
                if (where.isEmpty()) {
                    throw e;
                }
                throw com.legend.error.ModelException.placed(e, where.get());
            }
            NormalizedModel own = new NormalizedModel(List.copyOf(layer.model().elements().subList(0, layer.own())),
                    layer.model().imports(), layer.model().legacySurfaces());
            java.util.Set<String> names = new java.util.LinkedHashSet<>();
            java.util.Set<String> classes = new java.util.LinkedHashSet<>();
            for (com.legend.model.PackageableElement el : parsed.elements()) {
                if (el instanceof com.legend.model.ClassDefinition) {
                    classes.add(el.qualifiedName());
                }
                // a model over the library names its elements as NameResolver knows a graph's own: by path, and a
                // function also by its signature's id
                names.add(el.qualifiedName());
                if (el instanceof com.legend.model.FunctionDefinition fd) {
                    names.add(com.legend.model.SignatureMangle.mangle(fd));
                }
            }
            return new Library(own, PureModelContext.layerOf(checked),
                    com.legend.compiler.NameUniverse.indexed(java.util.Collections.unmodifiableSet(names)),
                    java.util.Collections.unmodifiableSet(layer.adopted()), java.util.Collections.unmodifiableSet(classes));
        });
    }

    /**
     * A model given as protocol records -- read from its JSON ({@code ModelReader}), as a client sends a
     * {@code PureModelContextData} -- compiled as {@link #compileModel(String)} compiles a text: the records go into the
     * compiler's model through the one door ({@code ModelFromProtocol}, the converters the parser uses), never printed
     * and parsed again (docs/PROTOCOL_PROGRAM_2026_10_05.md, leg 8). An element's error carries {@code [line:col]} when
     * its record carries source information.
     */
    public static ModelContext compileModel(com.legend.protocol.Protocol.PureModelContextData model) {
        // the model's door is pure data (invariant 6j: com.legend.model reaches no RunScope), so it is reached through
        // the doors that ask the run's wall: door.Parse.model here, ModelFromText's for a text (the final audit of
        // 9af16fbe58's J5; through the door since C5-J item 1, 2026-11-15: ArchitectureTest.PARSE_BY_THE_DOORS)
        ParsedModel parsed;
        try {
            parsed = com.legend.door.Parse.model(Objects.requireNonNull(model, "model"));
        } catch (com.legend.model.ModelFromProtocol.Unrepresentable u) {
            // a shape the compiler's model cannot represent: a construct legend-lite does not compile. With its
            // record's position it is the text door's error, word for word and at the same place (2026-10-21, the
            // independent audit: the position was dropped and the kind changed); without one, refused unplaced
            if (u.at() != null) {
                throw new com.legend.parser.ParseException(u.reason(), u.at().line(), u.at().column());
            }
            throw new com.legend.error.NotImplementedException(String.valueOf(u.getMessage()));
        }
        return buildPositioned(parsed);
    }

    /** {@link #buildModel}, an element's error decorated with where the element starts ({@code ParsedModel.position}:
     *  read on the model as given, where the elements written in it are -- the driver is where the source meets the
     *  failure). */
    private static ModelContext buildPositioned(ParsedModel parsed) {
        try {
            return buildModel(parsed);
        } catch (com.legend.error.ModelException e) {
            java.util.Optional<String> where = e.element() == null ? java.util.Optional.empty()
                    : parsed.position(e.element());
            if (where.isEmpty()) {
                throw e;
            }
            throw com.legend.error.ModelException.placed(e, where.get());
        }
    }

    /** One named source unit of a multi-file model (a MODULE member). */
    public record ModelSource(String name, String text) {
        public ModelSource {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(text, "text");
        }
    }

    /**
     * A parsed multi-source MODULE: the merged {@link ParsedModel} plus the
     * duplicate elements that were dropped (first definition wins; each
     * loser is reported as {@code kind fqn (source, kept source)} so the
     * caller can wall it) and the per-unit texts for error decoration.
     */
    public record ParsedModule(ParsedModel model, List<String> duplicateElements,
                               java.util.Map<String, String> sourceTexts) {
        public ParsedModule {
            duplicateElements = List.copyOf(duplicateElements);
            sourceTexts = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(sourceTexts));
        }
    }

    /**
     * Parse each source as its OWN unit — per-file import sections, per-file
     * positions — and merge into one model: the MODULE compile every real
     * legend project needs (the engine compiles a repository's files
     * together; cross-file references are normal). Imports never leak
     * across units: each element resolves against its own section's scope,
     * and the merged model's GLOBAL scope is empty (per-element scopes are
     * total, so the fallback never widens).
     */
    public static ParsedModule parseSources(List<ModelSource> sources) {
        return parseSources(sources, null);
    }

    /**
     * {@link #parseSources(List)} with an optional PER-FILE parse wall
     * sink (source name &rarr; first error line): an unparseable file is
     * reported and EXCLUDED instead of failing the whole batch — and the
     * parse result is REUSED for the merge, so callers never pre-parse
     * for validation and re-parse for assembly (the corpus runner's
     * throwaway-parse pattern). Null = strict (first parse error throws).
     */
    public static ParsedModule parseSources(List<ModelSource> sources,
            java.util.function.@com.legend.base.Nullable BiConsumer<String, String> parseWallSink) {
        return parseSources(sources, parseWallSink,
                com.legend.parser.GrammarLevel.LEGEND_LITE);
    }

    /** As above, DIALECT-EXPLICIT: the caller declares its sources'
     *  provenance level (the corpus runner's m2 corpus is
     *  LEGEND_PLATFORM; user batches are LEGEND_LITE). */
    public static ParsedModule parseSources(List<ModelSource> sources,
            java.util.function.@com.legend.base.Nullable BiConsumer<String, String> parseWallSink,
            com.legend.parser.GrammarLevel dialect) {
        Objects.requireNonNull(sources, "sources");
        List<com.legend.model.PackageableElement> elements = new java.util.ArrayList<>();
        java.util.Map<String, Integer> offsets = new java.util.HashMap<>();
        java.util.Map<String, com.legend.model.ImportScope> elementImports =
                new java.util.HashMap<>();
        java.util.Map<String, String> elementSources = new java.util.HashMap<>();
        java.util.Map<String, String> sourceTexts = new java.util.LinkedHashMap<>();
        java.util.Map<String, String> seen = new java.util.HashMap<>();   // key -> source
        List<String> duplicates = new java.util.ArrayList<>();
        List<ParsedModel.UnclaimedSection> unclaimed = new java.util.ArrayList<>();
        for (ModelSource src : sources) {
            sourceTexts.put(src.name(), src.text());
            ParsedModel unit;
            try {
                unit = ModelFromText.parse(src.text(), dialect);
            } catch (com.legend.error.LegendCompileException e) {
                if (parseWallSink == null) {
                    throw e;
                }
                parseWallSink.accept(src.name(),
                        String.valueOf(e.getMessage()).split("\n")[0]);
                continue;
            }
            // a section no grammar claims, reported from every file as from one (the merge dropped them: the
            // NameResolver drops, 2); its offsets are into its own file's text
            unclaimed.addAll(unit.unclaimedSections());
            for (com.legend.model.PackageableElement el : unit.elements()) {
                // FUNCTIONS overload: same FQN with different signatures is
                // NOT a duplicate — the dedup key carries the parameter
                // shape (dropping overloads silently lost the corpus's own
                // executeInDb wrappers)
                // (NATIVE overloads too: keying natives by name alone collapsed
                // legend-pure's six date(...) declarations to one — batch 5's
                // signature generator caught it)
                String key = el instanceof com.legend.model.Function fn
                        ? el.getClass().getSimpleName() + "::" + fn.qualifiedName() + "("
                                + fn.parameters().stream().map(pd -> String.valueOf(pd.type())
                                        + String.valueOf(pd.multiplicity()))
                                .reduce("", (x, y) -> x + "," + y) + ")"
                        : el.getClass().getSimpleName() + "::" + el.qualifiedName();
                String prior = seen.putIfAbsent(key, src.name());
                if (prior != null) {
                    // FIRST definition wins (the corpus carries alternative
                    // models in parent directories); the drop is REPORTED,
                    // never silent
                    duplicates.add(key + " (" + src.name()
                            + ", kept " + prior + ")");
                    continue;
                }
                elements.add(el);
                // per ELEMENT (ParsedModel.keyOf): an overload's section,
                // position and file are its own — keyed by name, the last
                // file read set every overload's import scope (Phase 3b, 5b)
                String elementKey = ParsedModel.keyOf(el);
                Integer off = unit.elementOffsets().get(elementKey);
                if (off != null) {
                    offsets.put(elementKey, off);
                }
                com.legend.model.ImportScope own = unit.elementImports().get(elementKey);
                if (own != null) {
                    elementImports.put(elementKey, own);
                }
                elementSources.put(elementKey, src.name());
            }
        }
        return new ParsedModule(
                new ParsedModel(elements, com.legend.model.ImportScope.empty(),
                        null, offsets, elementImports, elementSources, unclaimed,
                        // no spans: a model parsed from text has offsets into its text, never both
                        java.util.Map.of()),
                duplicates, sourceTexts);
    }

    /**
     * The back half of {@link #compileModel(String)} over an
     * already-parsed model: resolve names, normalize, build the context.
     * Multi-source callers decorate errors themselves (they hold the
     * per-unit texts).
     */
    public static ModelContext buildModel(ParsedModel parsed) {
        // the system metamodel store rides EVERY build (charter §4: one
        // owner, parsed elements, no parallel lane)
        Layer layer = normalizeWithSystem(NameResolver.resolveAlongside(parsed,
                bootFqns(), null), null);
        return PureModelContext.from(layer.model(), layer.index(), null, boot().checked().without(layer.adopted()),
                com.legend.lowering.PlatformRegistrations.current());
    }

    /** A normalized layer with THE index its Phase E read (T4.1 step 2):
     * the gate adds the layer's products to that same index; {@code adopted}
     * are the boot ids this graph declares itself with the platform's body
     * (the platform's own Pure, Phase 3b item 1b: empty for a bare layer). */
    private record Layer(NormalizedModel model, ModelBuilder index, java.util.Set<com.legend.model.FunctionId> adopted,
            int own) {
        Layer(NormalizedModel model, ModelBuilder index) {
            this(model, index, java.util.Set.of(), model.elements().size());
        }
    }

    /**
     * name-resolved elements &rarr; F1 knowledge (association qualified
     * properties adopt into their owners) &rarr; THE ONE INDEX &rarr; Phase E
     * over it. The only {@code ModelBuilder.from} in the compile path: both
     * layers (boot, graph) enter here.
     */
    private static Layer normalizeLayer(ParsedModel resolved,
            java.util.@com.legend.base.Nullable Map<String, String> walls) {
        return normalizeLayer(resolved, walls, List.of());
    }

    /** {@link #normalizeLayer(ParsedModel, Map)}, Phase E seeing {@code below} too: the prepared elements of a library
     *  the model is compiled over, indexed after the model's own names are checked and before its mappings are
     *  normalized -- a mapping of the model's reads them as the one text's does (#81's final review, item 14k (1),
     *  2026-11-10: a relation mapping's {@code ~func} of the library's function resolved to none). The same objects
     *  the E-to-F gate indexes after, so nothing is indexed twice. */
    private static Layer normalizeLayer(ParsedModel resolved,
            java.util.@com.legend.base.Nullable Map<String, String> walls,
            List<com.legend.model.PackageableElement> below) {
        ParsedModel adopted = KnowledgeLayer.adoptAssociationQualifiedProperties(resolved, walls);
        ModelBuilder index = ModelBuilder.from(adopted);
        // a name defined twice is refused before Phase E reads the index (the
        // engine's order; D6b's "element-identity first", 2026-10-11)
        PureModelContext.refuseDuplicates(index, walls);
        if (!below.isEmpty()) {
            index.add(below);
        }
        return new Layer(ModelNormalizer.normalize(adopted, index, walls), index);
    }

    /**
     * THE BOOT LAYER (user ruling 2026-09-02): the system metamodel's
     * elements are name-resolved and normalized ONCE per process,
     * content-addressed by the hash of their Pure source (Invariant 3 —
     * the artifact persists across compiles), and entered into every
     * graph's index exactly like the graph's own elements. Re-normalizing
     * them per graph compile was 5.7ms of an 8ms compile (docs/GATES.md,
     * 2026-09-02 budget entry); per graph what remains is indexing 78
     * prepared elements. One graph per process outside the test JVM.
     */
    private static final com.legend.cache.ContentStore BOOT =
            new com.legend.cache.ContentStore(4);

    /** The boot layer and its integrity: checked ON ITS OWN when it is
     * built, so a graph's check covers only the graph (and what spans the
     * two) instead of re-checking the whole platform per compile. */
    private record Boot(NormalizedModel model, PureModelContext.CheckedLayer checked,
            java.util.Map<com.legend.model.FunctionId, com.legend.model.FunctionDefinition> functionsById) {
    }

    private static Boot boot() {
        // the system metamodel AND the generated prelude module
        // (SYSTEM_PRELUDE_DESIGN §10): one boot source, its hash the cache
        // key; the prelude's elements keep their section imports (a
        // derived body resolves through them), the system metamodel's
        // resolve in the empty scope as before
        return BOOT.getOrCompute(BootKey.HASH, () -> {
            ParsedModel pre = com.legend.builtin.SystemMetamodel.requireNoSystemElementRedefined(
                    com.legend.builtin.Prelude.parsedModel());
            List<com.legend.model.PackageableElement> elements = new java.util.ArrayList<>(
                    com.legend.builtin.SystemMetamodel.elements());
            elements.addAll(pre.elements());
            ParsedModel boot = new ParsedModel(elements, com.legend.model.ImportScope.empty(), null,
                    pre.elementOffsets(), pre.elementImports(), pre.elementSources(), pre.unclaimedSections(),
                    pre.elementSpans());
            ParsedModel resolved = NameResolver.resolve(boot);
            // THE PLATFORM'S OWN PURE (Phase 3b, item 1b), merged AFTER resolution as
            // a graph is (normalizeWithSystem): a prelude function with a system
            // version's id keeps its declaration (upstream's, generated) and takes
            // the system version's body, resolved in the system's own empty scope
            // above; the system's own declaration serves only the ids no prelude
            // function declares (its meta::lite functions, and upstream names
            // outside the prelude's modules)
            java.util.Map<com.legend.model.FunctionId, com.legend.model.FunctionDefinition> own =
                    new java.util.HashMap<>();
            java.util.Set<com.legend.model.FunctionId> adopted = new java.util.HashSet<>();
            int systemCount = com.legend.builtin.SystemMetamodel.elements().size();
            for (int i = 0; i < systemCount; i++) {
                if (resolved.elements().get(i) instanceof com.legend.model.FunctionDefinition fd) {
                    own.put(com.legend.model.FunctionId.of(fd), fd);
                }
            }
            List<com.legend.model.PackageableElement> merged = new java.util.ArrayList<>(resolved.elements().size());
            for (int i = systemCount; i < resolved.elements().size(); i++) {
                com.legend.model.PackageableElement el = resolved.elements().get(i);
                if (el instanceof com.legend.model.FunctionDefinition fd) {
                    com.legend.model.FunctionDefinition version = own.get(com.legend.model.FunctionId.of(fd));
                    if (version != null) {
                        merged.add(com.legend.platform.PlatformPure.adopt(fd, version));
                        adopted.add(com.legend.model.FunctionId.of(fd));
                        continue;
                    }
                }
                merged.add(el);
            }
            List<com.legend.model.PackageableElement> all = new java.util.ArrayList<>(resolved.elements().size());
            for (int i = 0; i < systemCount; i++) {
                com.legend.model.PackageableElement el = resolved.elements().get(i);
                if (!(el instanceof com.legend.model.FunctionDefinition fd
                        && adopted.contains(com.legend.model.FunctionId.of(fd)))) {
                    all.add(el);
                }
            }
            all.addAll(merged);
            // the boot layer's own index is checked and then discarded: its
            // prepared elements enter every graph's index at that graph's gate
            Layer layer = normalizeLayer(new ParsedModel(all, resolved.imports(), resolved.source(),
                    resolved.elementOffsets(), resolved.elementImports(), resolved.elementSources(),
                    resolved.unclaimedSections(), resolved.elementSpans()), null);
            java.util.Map<com.legend.model.FunctionId, com.legend.model.FunctionDefinition> byId =
                    new java.util.LinkedHashMap<>();
            for (com.legend.model.PackageableElement el : layer.model().elements()) {
                if (el instanceof com.legend.model.FunctionDefinition fd) {
                    byId.put(com.legend.model.FunctionId.of(fd), fd);
                }
            }
            return new Boot(layer.model(),
                    PureModelContext.checkLayer(layer.model(), layer.index(),
                            com.legend.lowering.PlatformRegistrations.current()),
                    java.util.Collections.unmodifiableMap(byId));
        });
    }

    /** The boot source's content address: both sources are constants of
     * the process, so their hash is too — computed once, not per compile
     * (it hashed ~330 KB on every call to find the one cached layer). */
    private static final class BootKey {
        static final com.legend.cache.Hash HASH = com.legend.cache.Hash.ofUtf8(
                com.legend.builtin.SystemMetamodel.source() + "\n"
                        + com.legend.builtin.Prelude.source());
    }

    /** The boot layer's FQNs — what a graph's own elements may name by import (indexed once per process). */
    private static com.legend.compiler.NameUniverse bootFqns() {
        return BootFqns.ALL;
    }

    private static final class BootFqns {
        static final com.legend.compiler.NameUniverse ALL = union();

        private static com.legend.compiler.NameUniverse union() {
            java.util.Set<String> out = new java.util.HashSet<>(
                    com.legend.builtin.SystemMetamodel.elementFqns());
            out.addAll(com.legend.builtin.Prelude.elementFqns());
            return com.legend.compiler.NameUniverse.indexed(
                    java.util.Collections.unmodifiableSet(new java.util.LinkedHashSet<>(out)));
        }
    }

    /**
     * T4 (PRELUDE_MODULE_HOMEWORK §2): a graph class or enum redefining a
     * PRELUDE shape is a modeling error; transitionally the prelude wins
     * and the graph's copy is dropped — what the catalog-first lookup did
     * silently before §10 (the corpus tree's copies of platform classes,
     * the census's spec files). The receipt list is at the foot of
     * prelude.pure and burns to zero in phase 3.
     */
    private static ParsedModel withoutPreludeShadows(ParsedModel parsed) {
        List<com.legend.model.PackageableElement> kept = new java.util.ArrayList<>();
        for (com.legend.model.PackageableElement el : parsed.elements()) {
            boolean shadow = (el instanceof com.legend.model.ClassDefinition
                    && com.legend.builtin.Prelude.classFqns().contains(el.qualifiedName()))
                    || (el instanceof com.legend.model.EnumDefinition
                    && com.legend.builtin.Prelude.enumFqns().contains(el.qualifiedName()))
                    // the platform's PROFILES too (2026-10-21: the prelude declares them, so a graph
                    // copy -- the platform tree's doc, PCT, ... -- yields to the prelude's, as a class does)
                    || (el instanceof com.legend.model.ProfileDefinition
                    && com.legend.builtin.Prelude.profileFqns().contains(el.qualifiedName()))
                    // the platform library's FUNCTIONS too (batch 169): a graph copy
                    // of a legend-pure function (the census's sources, a corpus
                    // tree's twin) yields to the module's — by function id (build
                    // rebuild Phase 3): another version under the same name is its
                    // own function and stays
                    || (el instanceof com.legend.model.FunctionDefinition fd
                    && com.legend.builtin.Prelude.functionIds().contains(com.legend.model.FunctionId.of(fd)));
            if (!shadow) {
                kept.add(el);
            }
        }
        return kept.size() == parsed.elements().size() ? parsed
                : new ParsedModel(kept, parsed.imports(), parsed.source(),
                        parsed.elementOffsets(), parsed.elementImports(),
                        parsed.elementSources(), parsed.unclaimedSections(), parsed.elementSpans());
    }

    /**
     * Phase E over the graph's OWN elements (name-resolved first), then the
     * boot layer's prepared elements join the normalized model. A graph
     * function with a boot version's id is THE PLATFORM'S OWN PURE (Phase 3b,
     * item 1b): it keeps its declaration (upstream's, as the graph loaded it)
     * and takes the boot version's body, and the boot's element for that id
     * stays out of this graph; its other versions under the name are their
     * own functions, decided by the implementation table. A graph element
     * redefining a system element is an error
     * (SystemMetamodel.requireNoSystemElementRedefined).
     */
    private static Layer normalizeWithSystem(ParsedModel resolved,
            java.util.@com.legend.base.Nullable Map<String, String> walls) {
        return normalizeWithSystem(resolved, walls, null);
    }

    /** {@link #normalizeWithSystem(ParsedModel, Map)} over a library's prepared elements too ({@link Library}): they
     *  join the normalized model after the graph's own and before the boot layer's, as a library's text after a model's
     *  would -- the boot functions the library adopted kept out as the graph's are, and its legacy surfaces joined. */
    private static Layer normalizeWithSystem(ParsedModel resolved,
            java.util.@com.legend.base.Nullable Map<String, String> walls,
            @com.legend.base.Nullable Library lib) {
        List<com.legend.model.PackageableElement> library = lib == null ? List.of() : lib.model().elements();
        Boot boot = boot();
        ParsedModel graph = com.legend.builtin.SystemMetamodel.requireNoSystemElementRedefined(
                withoutPreludeShadows(resolved));
        java.util.Set<com.legend.model.FunctionId> adopted = new java.util.HashSet<>();
        List<com.legend.model.PackageableElement> own = new java.util.ArrayList<>(graph.elements().size());
        for (com.legend.model.PackageableElement el : graph.elements()) {
            if (el instanceof com.legend.model.FunctionDefinition fd) {
                com.legend.model.FunctionId id = com.legend.model.FunctionId.of(fd);
                com.legend.model.FunctionDefinition version = boot.functionsById().get(id);
                if (version != null) {
                    try {
                        own.add(com.legend.platform.PlatformPure.adopt(fd, version));
                        adopted.add(id);
                        continue;
                    } catch (com.legend.error.ModelException e) {
                        if (walls == null) {
                            throw e;
                        }
                        // POISON-NOT-DROP: the declaration stays as loaded, walled
                        // (the duplicate-signature check names it again under the
                        // same key, which the first reason keeps)
                        walls.putIfAbsent(id.qualified(), String.valueOf(e.getMessage()).split("\n")[0]);
                    }
                }
            }
            own.add(el);
        }
        Layer user = normalizeLayer(adopted.isEmpty() ? graph
                : new ParsedModel(own, graph.imports(), graph.source(), graph.elementOffsets(),
                        graph.elementImports(), graph.elementSources(), graph.unclaimedSections(),
                        graph.elementSpans()), walls, library);
        NormalizedModel sys = boot.model();
        List<com.legend.model.PackageableElement> elements = new java.util.ArrayList<>(
                user.model().elements().size() + library.size() + sys.elements().size());
        elements.addAll(user.model().elements());
        int graphs = elements.size();
        elements.addAll(library);
        for (com.legend.model.PackageableElement el : sys.elements()) {
            if (!(el instanceof com.legend.model.FunctionDefinition fd
                    && (adopted.contains(com.legend.model.FunctionId.of(fd))
                            || lib != null && lib.adopted().contains(com.legend.model.FunctionId.of(fd))))) {
                elements.add(el);
            }
        }
        // the compiled mappings carry their own facts (poisons, unions, the
        // nullable census) — the layer union has nothing else to merge
        return new Layer(new NormalizedModel(elements, user.model().imports(),
                union(user.model().legacySurfaces(), lib == null ? sys.legacySurfaces()
                        : union(lib.model().legacySurfaces(), sys.legacySurfaces()))), user.index(), adopted, graphs);
    }

    private static <V> java.util.Map<String, V> union(
            java.util.Map<String, V> a, java.util.Map<String, V> b) {
        if (b.isEmpty()) {
            return a;
        }
        java.util.Map<String, V> out = new java.util.LinkedHashMap<>(a);
        out.putAll(b);
        return out;
    }

    /** A module built TOLERANTLY: the context over every element that
     * compiles, plus the walls (element FQN => first error line) for every
     * element that does not — the engine-parity behavior for compiling a
     * repository (compile what compiles, report the rest). */
    public record BuiltModule(ModelContext context,
                              java.util.Map<String, String> walls) {
        public BuiltModule {
            walls = java.util.Collections.unmodifiableMap(
                    new java.util.LinkedHashMap<>(walls));
        }
    }

    /**
     * Tolerant module build — POISON, DON'T DROP: every element stays in
     * the model; the walls map records each broken element's FIRST failure
     * reason (eager DIAGNOSIS over the whole module). A broken element
     * harms nothing that merely references it — the failure fires at USE
     * time (compiling the function on call, materializing the binding),
     * loudly, when something actually enters the quarantine. Dropping
     * instead cascaded: removing a walled helper failed every element
     * referencing it, and every test touching THOSE — 182 corpus tests
     * died in the blast radius of functions they never called.
     * One exception: a mapping that fails to NORMALIZE has no canonical
     * form to keep and is excluded (its absence is walled; the legacy
     * per-family harness behaved identically). Unattributed failures
     * still throw — a genuine bug must fail the build.
     */
    public static BuiltModule buildModule(ParsedModel parsed) {
        java.util.Map<String, String> walls = new java.util.LinkedHashMap<>();
        Layer layer = normalizeWithSystem(NameResolver.resolveAlongside(parsed,
                bootFqns(), walls), walls);
        PureModelContext ctx = PureModelContext.from(layer.model(), layer.index(), walls,
                boot().checked().without(layer.adopted()), com.legend.lowering.PlatformRegistrations.current());
        return new BuiltModule(ctx, walls);
    }

    /**
     * Compile a multi-source MODULE. Errors carry the offending element's
     * SOURCE NAME and [line:col] within that source.
     */
    public static ModelContext compileModel(List<ModelSource> sources) {
        ParsedModule module = parseSources(sources);
        try {
            return buildModel(module.model());
        } catch (com.legend.error.ModelException e) {
            String fqn = e.element();
            String srcName = fqn == null ? null
                    : module.model().elementSources().get(fqn);
            Integer off = fqn == null ? null
                    : module.model().elementOffsets().get(fqn);
            if (srcName == null || off == null) {
                throw e;
            }
            throw com.legend.error.ModelException.placed(e, srcName + " " + ParsedModel.positionIn(
                    java.util.Objects.requireNonNull(module.sourceTexts().get(srcName)), off));
        }
    }

    /** A query lowered for a runtime: its SQL tree, its typed (resolved) root, and the compiled model it was planned
     *  against — what execution renders with the session's dialect and runs ({@code Execution}). */
    public record LoweredQuery(com.legend.sql.SqlQuery plan, TypedSpec root, ModelContext ctx) {
    }

    /**
     * The execution target a query names, as the COMPILER reads it (U3, the plan's
     * connection): the database its {@code #>{db...}#} accessor reads -- null for a class
     * query, whose store its mapping chooses. Read off the typed tree by node type, never by a
     * call's name. The runtime is {@link TypedQuery#runtime}'s (the checkpoint tenets audit's 1,
     * 2026-11-10: until then this record carried the first from()'s, which one door ran every
     * statement on).
     */
    public record Target(@com.legend.base.Nullable String store) {
    }

    /**
     * THE QUERY STEP of the compile-once API (C2b, docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md):
     * {@code query}'s text against the compiled model {@code ctx} — parsed at the product level, its names resolved,
     * typed once. Its type, its named target, its plan and its lowering all come off the one {@link TypedQuery}; the
     * model is compiled once ({@link #compileModel}) and never again per question.
     */
    public static TypedQuery query(ModelContext ctx, String query) {
        TypedQuery typed = query(ctx, parseQuery(query));
        com.legend.planner.PlanningObserver seen = com.legend.planner.PlanningObserver.installed();
        if (seen != null) {
            seen.queryTyped(typed, query);   // the planner's observer (E-1): the server's query log, when named
        }
        return typed;
    }

    /** {@link #query(ModelContext, String)} for a query that arrives ALREADY PARSED — an upstream {@code pure/v1}
     *  request's lambda (docs/UPSTREAM_ENDPOINTS_DESIGN_2026_09_27.md, U2): nothing is re-spelled as text. */
    public static TypedQuery query(ModelContext ctx, com.legend.protocol.spec.ValueSpecification query) {
        return new TypedQuery(ctx, NameResolver.resolveQuery(query));
    }

    /** {@link #query(ModelContext, ValueSpecification)} for a query that is ALREADY RESOLVED, the output of
     *  {@link #resolveQuery}: nothing is resolved twice. The path a measurement takes when it must count the
     *  resolution once (W1.0b's compile-only latency); the executor's own entry is {@link Execution}. */
    public static TypedQuery queryResolved(ModelContext ctx, com.legend.protocol.spec.ValueSpecification resolved) {
        return new TypedQuery(ctx, resolved);
    }

    /** THE dialect of a query planned without a session: the database its runtime executes on. */
    static com.legend.sql.dialect.SqlDialect dialectOf(ModelContext ctx,
            @com.legend.base.Nullable String runtimeFqn) {
        return com.legend.database.Databases.dialect(executesOn(ctx, runtimeFqn).type());
    }

    /** A query given no runtime: where it executes is undeclared. */
    public static final String NO_RUNTIME = "a query executes on its runtime's declared connection, and none was given:"
            + " add ->from(mapping, runtime) or supply a runtime";

    /**
     * THE database a query executes on -- declared, never inferred:
     * <ul>
     * <li>the database its runtime's connections declare (every relational connection the runtime
     * binds names the same {@code DatabaseType}); data the runtime binds from no database (a
     * {@code ModelStore}'s JSON or instances) travels inline in that database's SQL;</li>
     * <li>a runtime binding ONLY such data -- no database at all -- executes on the platform's
     * in-process DuckDB: legend-lite's counterpart of legend-engine's in-memory model-to-model
     * execution (docs/SEMANTICS_REGISTER.md, S27).</li>
     * </ul>
     * No runtime, an undefined runtime, a runtime binding no connection at all, and a runtime mixing
     * databases are refused, by name.
     */
    public static com.legend.database.Target executesOn(ModelContext ctx,
            @com.legend.base.Nullable String runtimeFqn) {
        if (runtimeFqn == null) {
            throw new com.legend.error.MappingResolutionException(NO_RUNTIME);
        }
        var rt = ctx.findRuntime(runtimeFqn).orElseThrow(() -> new com.legend.error.MappingResolutionException(
                "runtime '" + runtimeFqn + "' is not defined", runtimeFqn));
        // EVERY binding is inspected, in sorted (deterministic) order -- connection bindings are an
        // unordered map, and first-match-wins was nondeterministic (audit)
        var connections = new java.util.TreeMap<String, com.legend.model.ConnectionDefinition>();
        // a ModelStore's inline JsonModelConnections are model data too: the parser keeps them on the runtime
        // (jsonConnections), not among its connection bindings (C3b: a JSON-only runtime was refused as
        // "binds no connection")
        boolean modelData = !rt.jsonConnections().isEmpty();
        var bound = new java.util.TreeSet<String>();
        rt.connectionBindings().values().forEach(bound::addAll);
        for (String connFqn : bound) {
            var conn = ctx.findConnection(connFqn);
            if (conn.isPresent()) {
                connections.put(connFqn, conn.get());
            } else if (ctx.isModelConnection(connFqn)) {
                modelData = true;
            } else {
                throw new com.legend.error.MappingResolutionException(
                        "connection '" + connFqn + "' of runtime '" + runtimeFqn + "' is not defined", runtimeFqn);
            }
        }
        for (var c : connections.entrySet()) {
            if (!c.getValue().rowMappers().isEmpty()) {
                // upstream maps the tables a query on it reads (postprocessor.pure: tableMapperPostProcessor,
                // relationalMapperPostProcessor); lite applies a connection element's mappers not yet, and reading
                // the tables as written would answer other rows -- refused, never ignored (AGENTS.md invariant 4;
                // the third review, 2026-11-07; docs/TS_DECISIONS_2026_11_07.md)
                throw new com.legend.error.NotImplementedException("connection '" + c.getKey() + "' of runtime '"
                        + runtimeFqn + "' declares post-processors that map its tables (" + String.join(", ",
                        c.getValue().rowMappers()) + "), which lite does not apply yet: a query on it would read the"
                        + " tables as written, not as they map them");
            }
        }
        var types = new java.util.TreeMap<String, com.legend.model.ConnectionDefinition.DatabaseType>();
        connections.forEach((f, c) -> types.put(f, c.databaseType()));
        var distinct = new java.util.TreeSet<>(types.values());
        if (distinct.size() > 1) {
            throw new com.legend.error.NotImplementedException("runtime '" + runtimeFqn + "' mixes databases "
                    + types + " — one database per query is supported");
        }
        if (!distinct.isEmpty()) {
            return new com.legend.database.Target.Declared(distinct.first(),
                    java.util.List.copyOf(connections.values()));
        }
        if (modelData) {
            return new com.legend.database.Target.Platform();
        }
        throw new com.legend.error.NotImplementedException("runtime '" + runtimeFqn
                + "' binds no connection: a query executes on a runtime's declared connection");
    }

    /** A body's statements with their names resolved and nothing else: no call inlined, no desugar (the first pass of
     *  {@link #resolveQuery}; the test runner reads which setups a body calls itself, 2026-11-06). */
    public static java.util.List<com.legend.protocol.spec.ValueSpecification> resolveNames(
            java.util.List<com.legend.protocol.spec.ValueSpecification> statements,
            com.legend.model.ImportScope imports, ModelContext ctx) {
        return ((com.legend.protocol.spec.LambdaFunction) com.legend.compiler.NameResolver.resolveQueryIn(
                new com.legend.protocol.spec.LambdaFunction(java.util.List.of(), statements), imports,
                ctx.resolutionUniverse())).body();
    }

    /** THE query front door: raw-space desugars (the relational
     * {@code validate(...)} call → its synthesized execute; the engine's
     * own generateValidationQuery synthesis over the parsed AST, feature
     * #45), then name resolution. Every executor — the harness's flip
     * included — resolves through here, so a platform feature never
     * depends on a harness preamble to fire. */
    public static com.legend.protocol.spec.ValueSpecification resolveQuery(
            java.util.List<com.legend.protocol.spec.ValueSpecification> statements,
            com.legend.model.ImportScope imports, ModelContext ctx) {
        // ONE name resolution, first (the resolver's own scope rules: imports,
        // own package, prelude; candidates on a bare call) — every pass
        // below consumes the resolver's names (ResolvedNames) and constructs
        // only bare natives and lets, which need no further resolution
        statements = resolveNames(statements, imports, ctx);
        // a call the platform implements (validate: a Form row) is never inlined
        // as the user's body — StatementInline asks the implementation table, so
        // the two passes may run in either order
        statements = com.legend.compiler.StatementInline.rewrite(statements, imports, ctx);
        java.util.List<com.legend.protocol.spec.ValueSpecification> desugared =
                new java.util.ArrayList<>(statements.size());
        for (com.legend.protocol.spec.ValueSpecification st : statements) {
            desugared.add(com.legend.validation.ValidateDesugar
                    .rewrite(st, ctx, imports.wildcards()));
        }
        // a statement-root map over spelled bound names unrolls to its
        // element statements (batch 72a — the element asserts become
        // statement-root verdicts)
        desugared = com.legend.compiler.LiteralMapUnroll.rewrite(desugared);
        return new com.legend.protocol.spec.LambdaFunction(java.util.List.of(), desugared);
    }







    // (hasStatementEffects, whether a program's statements carry effects: the test planner's since step 9's S9
    // (2026-11-30), TestExecution.statementEffects, over testplan.ProgramFacts.statementEffects -- its callers were the test runner's, the service test
    // runner's and the corpus's; a core tool asks the compiler's effect scan, StatementEffects, itself)





    /**
     * Phases G&frac12;&rarr;I for an already NAME-RESOLVED query AST — the
     * SQL PLAN without execution (the {@code toSQLString} surface: the
     * caller renders with a dialect of its choosing and compares text).
     * {@code specs}: the spec compiler of the code the query belongs to -- a nested query's, its enclosing query's -- so
     * it is typed in that code's edition (B1a of the one-edition program, 2026-12-06: until then the model, typed with
     * {@code SpecCompiler.unchecked}, lite's functions with no cross-type check whatever the code's edition; the
     * three-argument form, lite's code in lite's edition, deleted with it: the product called it nowhere, and typing in
     * an edition here reached the edition rows from outside the type-checker). {@code explicitMappingFqn}: class
     * fetches resolve against THIS mapping — the caller's API surface named one (scanColumns(tree, m): lineage lowering
     * must dispatch under the call's own mapping, never the ambient runtime candidates). (Its
     * {@code relationalRootForm} flag, legend-engine's flat relational SELECT of a bare class root, which every caller
     * passed false, went with legend-engine's SQL text: A2 of the compatibility program, 2026-11-19, CP-4.)
     */
    public static com.legend.sql.SqlQuery lowerResolved(
            com.legend.protocol.spec.ValueSpecification resolved, SpecCompiler specs,
            String runtimeFqn,
            @com.legend.base.Nullable String explicitMappingFqn) {
        ModelContext ctx = specs.ctx();
        java.util.List<TypedSpec> body = specs.typeQueryBody(resolved);
        // a statement's own SQL text (an executeInDb's read) refused by name first, as every product door and the
        // seed's one entry refuse it: this lowers on its own (the follow-up audit's G1, 2026-11-14)
        com.legend.planner.QueryDoor.refuseRawSql(body, specs);
        body = new com.legend.compiler.spec.UserCallInliner(specs).inlineBody(body);
        body = new com.legend.resolver.StoreResolver(ctx, specs)
                .resolve(body, runtimeFqn, explicitMappingFqn);
        CrossStoreGuard.check(body, ctx, runtimeFqn);
        // D91: equal() over keyed instances is the key relation on every lane
        // every object carries its identity and its class (docs/OBJECT_IDENTITY_2026_10_20.md §3.1)
        com.legend.lowering.Lowerer lw = new com.legend.lowering.Lowerer(
                t -> com.legend.compiler.element.ClassLayouts.objectLayoutOf(ctx, t),
                f -> ctx.findClass(f).isPresent(), ctx.implementations())
                .withInstanceKeys(t -> com.legend.compiler.element.EqualityKeys.resolve(ctx, t))
                .withObjectIdentity(new com.legend.lowering.ObjectSites()::idOf)
                // the query's connection's data: the name its object references give it (register S362; census C12d;
                // the connection's own since 2026-12-06)
                .withObjectReferenceConnection(() -> executesOn(ctx, runtimeFqn).objectReferenceName())
                // a Float literal as the runtime's database computes it (register S20, Phase 5b)
                .withFloatLiteralKind(() -> runtimeFqn == null ? null
                        : com.legend.database.Databases.dialect(executesOn(ctx, runtimeFqn)).floatLiteralKind());
        return lw.lower(body);
    }



    /**
     * EAGER G — the compileAll mode: type-check every user function BODY
     * in the module UP FRONT (the default path compiles lazily at call
     * sites, so a function nobody calls never surfaces its type errors).
     * Failures come back as a wall map keyed by overload signature, never
     * thrown — corpus-wide diagnostics for the construct taxonomy. Bodiless
     * (native) overloads are skipped; an FQN whose whole overload set is
     * signature-broken walls under the plain FQN.
     */
    public static java.util.Map<String, String> compileAllBodies(ModelContext ctx) {
        java.util.Map<String, String> walls = new java.util.LinkedHashMap<>();
        bodyFailures(ctx, com.legend.compiler.spec.edition.Edition.LITE)
                .forEach((where, e) -> walls.put(where, String.valueOf(e.getMessage())));
        return walls;
    }

    /** {@link #compileAllBodies(ModelContext)}'s errors themselves, typed in {@code edition}: a door words them
     *  (lite's error record is its typed output; the edge words upstream's sentence from it, tenet 3 of the six --
     *  the one-edition program's L7, C38, 2026-12-03: until then a door handed the core its words). */
    private static java.util.Map<String, RuntimeException> bodyFailures(ModelContext ctx,
            com.legend.compiler.spec.edition.Edition edition) {
        // a compile check is the door's: each body typed in the edition the door admits it in (lite's refuses a
        // comparison across types in a body; a compatibility edition accepts it)
        SpecCompiler specs = new SpecCompiler(ctx, edition);
        java.util.Map<String, RuntimeException> walls = new java.util.LinkedHashMap<>();
        // the MODULE's own bodies: the boot layer's (the system metamodel's
        // functions, the prelude's lifted derived properties and constraints)
        // are compiled once per process and typed by the spec census
        // (SpecBodyCensusTest) — its failures are the census's rows, never a
        // user module's walls (PRELUDE_MODULE_HOMEWORK §9.4)
        // the boot layer's bodies are checked once at boot: skipped by ID (a
        // graph's other version at a boot name is the graph's, typed here;
        // Phase 3b item 1b — by name, every version at those names was skipped)
        java.util.Set<com.legend.model.FunctionId> bootIds = boot().functionsById().keySet();
        for (String fqn : new java.util.TreeSet<>(ctx.functionFqns())) {
            java.util.List<com.legend.compiler.element.TypedFunction> overloads;
            try {
                overloads = ctx.findFunction(fqn);
            } catch (RuntimeException e) {
                walls.put(fqn, e);
                continue;
            }
            for (com.legend.compiler.element.TypedFunction tf : overloads) {
                // a function generic over relations is typed at each call, over that call's tables
                // (RelationGenerics, docs/SEMANTICS_REGISTER.md S112): its body has no check of its own
                if (tf.body().isEmpty() || bootIds.contains(tf.id())
                        || com.legend.compiler.spec.RelationGenerics.of(tf)) {
                    continue;
                }
                try {
                    specs.compile(tf);
                } catch (RuntimeException e) {
                    walls.put(tf.id().qualified(), e);
                }
            }
        }
        return walls;
    }

    /**
     * A WHOLE MODEL compiled, and every error in it (docs/PROTOCOL_PROGRAM_2026_10_05.md, leg 6): its elements
     * ({@link #compileModel}, which stops at the first element error), then every body in it
     * ({@link #compileAllBodies}, which collects them all). The messages: the first element error alone, else every
     * body's, in {@code compileAllBodies}' order; empty when the model compiles. Both {@code compilation/compile}
     * routes answer from it -- legend-engine's with the first error, legend-lite's with all of them -- and the SDLC
     * checks a tree with it. A failure that is not the model's (a malformed argument, a compiler bug) is thrown, not
     * listed as one of its errors.
     */
    public static java.util.List<String> compileErrors(String model) {
        return messages(compileFailures(model, com.legend.compiler.spec.edition.Edition.LITE));
    }

    /** {@link #compileErrors(String)} for a model given as protocol records ({@link
     *  #compileModel(com.legend.protocol.Protocol.PureModelContextData)}, leg 8 step 3: a client's
     *  {@code PureModelContextData}). */
    public static java.util.List<String> compileErrors(com.legend.protocol.Protocol.PureModelContextData model) {
        return messages(compileFailures(model, com.legend.compiler.spec.edition.Edition.LITE));
    }

    /** {@link #compileErrors(String)}'s errors themselves, in the edition a door admits the model in: each door words
     *  them (lite's route as its refusal record, the compatibility edge's as legend-engine does, {@code
     *  edge.PureMessages.compile}), and a compatibility door's check types a model as its audience does, so a
     *  comparison across types in a function's body is no error there (the edition program's step 4, 2026-11-26).
     *  The core takes no words (the one-edition program's L7, C38, 2026-12-03: until then each door handed it a
     *  {@code Function<Throwable, String>}). */
    public static java.util.List<RuntimeException> compileFailures(String model,
            com.legend.compiler.spec.edition.Edition edition) {
        return compileFailures(model, com.legend.parser.GrammarLevel.LEGEND_LITE, edition);
    }

    /** {@link #compileFailures(String, com.legend.compiler.spec.edition.Edition)} with {@code model} read in
     *  {@code grammar} ({@link #compileModel(String, com.legend.parser.GrammarLevel)}): a text the grammar refuses is
     *  the model's one failure, as any first element error is (F02, 2026-12-03). */
    public static java.util.List<RuntimeException> compileFailures(String model,
            com.legend.parser.GrammarLevel grammar, com.legend.compiler.spec.edition.Edition edition) {
        return failuresOf(() -> compileModel(model, grammar), edition);
    }

    /** {@link #compileFailures(String, com.legend.compiler.spec.edition.Edition)} for a model given as protocol
     *  records. */
    public static java.util.List<RuntimeException> compileFailures(com.legend.protocol.Protocol.PureModelContextData model,
            com.legend.compiler.spec.edition.Edition edition) {
        return failuresOf(() -> compileModel(model), edition);
    }

    private static java.util.List<RuntimeException> failuresOf(java.util.function.Supplier<ModelContext> model,
            com.legend.compiler.spec.edition.Edition edition) {
        ModelContext ctx;
        try {
            ctx = model.get();
        } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException e) {
            return java.util.List.of(e);
        }
        return java.util.List.copyOf(bodyFailures(ctx, edition).values());
    }

    private static java.util.List<String> messages(java.util.List<RuntimeException> failures) {
        return failures.stream().map(e -> String.valueOf(e.getMessage())).toList();
    }

}
