package com.legend.equivalence;

import org.finos.legend.engine.language.pure.grammar.from.PureGrammarParser;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE MIRROR CORPUS (deep audit): the same Java-literal extractor that
 * harvests Pure from the ENGINE'S tests, run over OUR OWN test sources —
 * every Pure snippet legend-lite's core/spec/pct tests embed goes to
 * the REAL engine referee. A refusal must classify exactly like a corpus
 * leniency row (the dialect constructs our tests deliberately exercise);
 * an UNCLASSIFIED refusal means our own test surface bakes in grammar
 * that is neither engine nor named pure-dialect — a lite-only invention,
 * and a build failure here.
 */
class OwnCorpusConformanceTest {

    static List<Corpus.Source> ownSnippets() {
        List<Corpus.Source> ours = new ArrayList<>();
        // a test file's path, as its snippets' ids name it, is one module's (2026-12-09: the measured counts are pinned
        // by that path, ratchets.tsv's own_corpus.*:<file>, so two modules' files at one path would share a line)
        java.util.Map<String, String> owner = new java.util.HashMap<>();
        for (String module : new String[]{"core", "spec", "pct"}) {
            for (Corpus.Source src : InlineSnippets.extract(module, "lite-" + module, InlineSnippets.OWN_DECL)) {
                String was = owner.putIfAbsent(OwnCorpusLedgerDraft.fileOf(src.id()), module);
                if (was != null && !was.equals(module)) {
                    throw new IllegalStateException(OwnCorpusLedgerDraft.fileOf(src.id()) + " is a test file of both "
                            + was + " and " + module + ": rename one (the parser counts are pinned by its path)");
                }
                ours.add(src);
            }
        }
        return ours;
    }

    /**
     * SECTIONS-NORMALIZATION RATCHET: no test snippet declares a non-Pure
     * element (Database/Mapping/Runtime/Connection/Service/...) without its
     * {@code ###Section} header. The check is TOTAL (every extracted
     * snippet, referee not consulted) and mechanical: a non-empty
     * {@link Sectionize} plan IS the violation — the engine binds element
     * kinds to sections, so a headerless one is a lite-only convenience
     * the strict flip would have to refuse. Normalized 2026-08-11 by
     * a one-off header-inserting rewrite, since deleted (579 snippets, 1170 headers, two
     * passes: PURE_DECL then the widened OWN_DECL population) plus hand
     * edits for the formatted/generated models (union probes, stress
     * generators); this pin keeps the population at ZERO.
     */
    @Test
    void noSectionlessSnippets() {
        List<String> violations = new ArrayList<>();
        for (Corpus.Source src : ownSnippets()) {
            List<Sectionize.Insertion> plan = Sectionize.plan(src.text());
            if (plan != null && !plan.isEmpty()) {
                violations.add(src.id() + " :: needs "
                        + plan.stream().map(Sectionize.Insertion::section)
                                .toList());
            }
        }
        assertTrue(violations.isEmpty(),
                () -> "SECTIONLESS test snippets (write the ###Section"
                        + " headers — ZSectionNormalizeRewrite mechanizes"
                        + " it):\n  " + String.join("\n  ",
                                violations.subList(0,
                                        Math.min(25, violations.size()))));
    }

    /**
     * DELIBERATE lite design surfaces our own tests exercise — the short,
     * explicit exceptions list (never grown casually; every entry names
     * the design that wants it). The engine's own message is the evidence
     * the construct was hit.
     */
    private static @com.legend.base.Nullable String liteDesign(Throwable root,
            String text) {
        String msg = String.valueOf(root.getMessage());
        if (text.contains("#IQ{") || text.contains("#IQ:")) {
            // IQ island, 2026-10-14 (REVIEWED): the #IQ{...}# island, SAP IQ
            // SQL as a Relation expression (docs/IQ_SQL_STUDY_2026_10_13.md)
            // — an island upstream's grammar has no parser for, by design
            return "LITE-DESIGN-iq-island";
        }
        if (msg.contains("No parser for AssociationMapping")) {
            // clean-sheet inline association predicate:
            //   Assoc: AssociationMapping { {p, f | ...} }
            // (MAPPING_CLEAN_SHEET; MappingNormalizerTest M5) — engine has
            // no such mapping-element parser, by design on our side
            return "LITE-DESIGN-inline-association";
        }
        if (text.contains("###Lakehouse") || text.contains("###DataProduct")) {
            // the desk's data products, 2026-10-29 (REVIEWED): Legend's
            // ###Lakehouse Ingest, whose grammar is closed, read by lite's
            // own (OWN_CORPUS_DECISIONS §16) -- a section the engine's
            // public grammar has no parser for; since 2026-11-15 (REVIEWED)
            // also Legend's ###DataProduct, lite's grammar for Studio's
            // dataProduct (data-product-shape), which the pinned engine has none for
            return "LITE-DESIGN-lakehouse";
        }
        if (msg.contains("Unknown database type 'Kafka'")) {
            // lite's own Kafka connection, outside a ###Lakehouse text,
            // 2026-12-10 (main 8348b1f9 merged into the Deephaven branch,
            // found by PR #204's parser_parity run: the merge moved
            // PureV1ApiTest's Kafka connection there from
            // KafkaConnectionTest) -- declared with the ingests that read
            // topics (OWN_CORPUS_DECISIONS §16), a connection type the
            // engine's DatabaseType enum lacks
            return "LITE-DESIGN-lakehouse";
        }
        if (msg.contains("Unknown database type 'Deephaven'")) {
            // a Deephaven server as a database of lite's, 2026-10-22
            // (OWN_CORPUS_DECISIONS §15) -- a connection type the engine's
            // DatabaseType enum lacks, as SQLite's
            return "LITE-DESIGN-deephaven-backend";
        }
        if (msg.contains("Unknown database type 'SQLite'")) {
            // the SQLite execution backend (BACKEND_PORTABILITY) — a lite
            // connection type the engine's DatabaseType enum lacks
            return "LITE-DESIGN-sqlite-backend";
        }
        if (msg.contains("Unsupported column data type 'TIMESTAMP_NS'")) {
            // the TIMESTAMP_NS column type (2026-11-13, REVIEWED, the final
            // audit's item 2; docs/SEMANTICS_REGISTER.md S64): a lite
            // ###Relational grammar extension the engine's column types
            // lack -- a nanosecond key's test needs one
            // (TestDataRoutesTest.aNanosecondKeyFindsItsOwnRow)
            return "LITE-DESIGN-timestamp-ns";
        }
        // mappings-as-functions (the standing design exception): a
        // CLEAN-SHEET mapping body parses to MappingDefinition (function
        // form) — the engine's grammar has no arm for it. Also covers the
        // function-REF service query (query: my::fn; not query: |...).
        try {
            for (var e : Surfaces.platform(text)
                    .elements()) {
                if (e instanceof com.legend.model.CleanSheetMappingDefinition) {
                    return "LITE-DESIGN-mapping-as-function";
                }
            }
        } catch (Throwable ignored) {
            // lenient parse failed — not a design row
        }
        if (text.matches("(?s).*query:\\s*[\\w$]+(::[\\w$]+)+\\s*;.*")) {
            return "LITE-DESIGN-mapping-as-function";
        }
        // legend-pure m2 diagram spelling (geometry attrs) — pure-dialect,
        // not engine grammar (DiagramAntlrParser.g4 widthFirst/heightFirst)
        if (text.contains("Diagram ") && text.contains("(width=")) {
            return "PURE-DIALECT-diagram";
        }
        // the RELATION-CONTRACT signature dialect, ported verbatim from
        // legend-pure (.pure relation contracts; see
        // verify-signatures-against-real-legend-pure): column-set algebra
        // (T+R / T-Z+V), subset constraints (⊆), spec column forms — plus
        // `native function` declarations, pure-dialect by definition
        if (text.contains("native function") || text.contains("⊆")
                || text.matches("(?s).*Relation<\\w+[+-].*")
                || text.contains("AggColSpec<{")
                || text.contains("FuncColSpec<{")) {
            return "PURE-DIALECT-signatures";
        }
        // the section-registry machinery fixture: a deliberately UNKNOWN
        // element kind ('Whatever my::D;') proving foreign-section routing
        if (text.contains("Whatever my::")) {
            return "TEST-MACHINERY-fixture";
        }
        // XStore missing-comma tolerance: CORPUS-PROVEN pure-dialect —
        // legend-pure's compiler completes the rule and drops the rest
        // (testMappingCrossStore.pure:238); the fixture pins exactly that
        // (see ElementParserTest's XStore comment: the engine parser
        // rejects, the pure compiler tolerates, the golden encodes it)
        if (text.contains(": XStore {")) {
            return "PURE-DIALECT-xstore-tolerance";
        }
        return null;
    }

    /** A required-field row is acceptable ONLY as a deliberate
     *  lenient-tier fixture: our STRICT surface must refuse it with the
     *  same required-field story (ElementParserTest pins the lenient
     *  default; the drop-in surface stays engine-parity). Strict
     *  accepting it would be a genuine leniency — unclassified. */
    private static @com.legend.base.Nullable String lenientTierFixture(
            Throwable root, String text) {
        String msg = String.valueOf(root.getMessage());
        if (!(msg.contains("Field '") && msg.contains("' is required"))) {
            return null;
        }
        try {
            Surfaces.engine(text);
        } catch (Throwable strict) {
            if (String.valueOf(strict.getMessage()).contains("is required")) {
                return "LENIENT-TIER-fixture";
            }
        }
        return null;
    }

    @Test
    void ourOwnTestPureIsRealLegend() throws Exception {
        PureGrammarParser referee = PureGrammarParser.newInstance();
        List<Corpus.Source> ours = ownSnippets();
        Map<String, Integer> byClass = new TreeMap<>();
        List<String> unclassified = new ArrayList<>();
        int accepted = 0;
        int bothRefuse = 0;
        StringBuilder report = new StringBuilder();
        for (Corpus.Source src : ours) {
            Throwable refusal;
            try {
                referee.parseModel(src.text());
                accepted++;
                continue;
            } catch (Throwable t) {
                refusal = t;
            }
            try {
                Surfaces.platform(src.text());
            } catch (Throwable oursToo) {
                bothRefuse++;
                continue;       // we refuse it too — a negative fixture
            }
            Throwable root = refusal;
            while (root.getCause() != null && root.getCause() != root) {
                root = root.getCause();
            }
            String cls = liteDesign(root, src.text());
            if (cls == null) {
                cls = lenientTierFixture(root, src.text());
            }
            if (cls == null) {
                cls = CorpusSweepTest.classify(root, src.text());
            }
            String msg = String.valueOf(root.getMessage())
                    .replaceAll("\\s+", " ");
            if (cls == null) {
                unclassified.add(src.id() + " :: " + msg);
                cls = "UNCLASSIFIED";
            }
            byClass.merge(cls, 1, Integer::sum);
            report.append(cls).append('\t').append(src.id()).append('\t')
                    .append(msg, 0, Math.min(160, msg.length()))
                    .append('\n');
        }
        java.nio.file.Files.createDirectories(com.legend.testing.TestOutputs.dir());
        java.nio.file.Files.writeString(
                com.legend.testing.TestOutputs.file("own-corpus-conformance.txt"),
                report.toString());
        System.out.println("own-corpus: " + ours.size() + " snippets, "
                + accepted + " oracle-accepted, " + bothRefuse
                + " both-refuse, refusal classes: " + byClass);
        // THE RATCHET (invention census COMPLETE, 2026-08-11): 758/949
        // oracle-accepted (OWN_DECL population), 75 classified leniency
        // rows — and ZERO unresolved: every class below is a NAMED,
        // deliberate classification (pure-dialect constructs our tests
        // exercise, the explicit lite design surfaces, and two named
        // fixtures). The invention families are DEAD on both surfaces:
        // specific imports, mid-file import groups (ImportScope is
        // wildcards-only) and mapping-list trailing commas (entryComma —
        // both references spell lists `x (COMMA x)*`). Every class is
        // PINNED — a new row in any class (or a new class) fails the
        // build, so own-corpus leniency can only shrink.
        // 74 rows after the 2026-08-11 decision review
        // (docs/OWN_CORPUS_DECISIONS.md): the LENIENT-TIER service
        // pattern-default was CONFORMED away (required on both surfaces);
        // every remaining class is DECIDED-KEEP or proposed-KEEP there.
        Map<String, Integer> pins = new TreeMap<>(Map.ofEntries(
                // 13 -> 15 (2026-08-21, REVIEWED): the D4 variance pins
                // (VarianceD4Test, extension host declared in
                // OwnDialectCensusTest) — the contravariance spec cannot
                // be written without Function<{...}> parameter signatures
                // 15 -> 16 (2026-08-28, REVIEWED): charter §4V lambda-
                // classifier witness — the negative case (Function<{...}>-
                // typed variable must NOT conform to FunctionDefinition<Any>)
                // requires a function-type parameter spelling
                // 16 -> 18 (2026-08-28, REVIEWED): §4W audit fix-slice —
                // the two verbatim-signature NEGATIVES (router execute,
                // concatenateTemporalTdsQueries) spell Function<{...}>
                // parameters to witness the nominal gate's reject direction
                // 18 -> 19 (2026-10-09, REVIEWED): the build rebuild's Phase 3
                // audit fix B1 (CompileFunctionTest.fromOverAFunctionTypedParameter
                // RunsTheFunction): a FunctionDefinition<{->Integer[*]}> parameter
                // is the only way to write "a function value meets from(...)",
                // the overload rank the fix corrects
                // 19 -> 20 (2026-10-28, REVIEWED, the enumeration round's second review): UserFunctionIntegrationTest
                // $FoldOfABody.aFunctionPassedOnWhole, test::applyTo(s, f: Function<{String[1]->String[1]}>[1]) -- a
                // function a helper is given and evaluates whole, the static fold's write-back of a function reference,
                // cannot be written without a function-typed parameter (its other tests are in the reference dialect)
                Map.entry("PURE-DIALECT-function-types", 20),
                // 7 -> 6 (batch 115, 2026-09-06): one generics row rode a
                // test file deleted with the old corpus harness
                // 6 -> 7 (2026-10-21, REVIEWED, the reference checks): ReferenceIntegrityTest's generic class, the
                // wrong-arity cases' subject -- legend-pure's arity rule, which only lite's dialect (generics, a
                // declared extension) can reach; the engine's grammar has no class type parameters
                // 7 -> 8 (the same day, the independent audit): its `Class a::B<T> extends T`, the crash it guards
                // 8 -> 9 (2026-10-26, REVIEWED, docs/SEMANTICS_REGISTER.md S112, the user's "Still A"): functions
                // generic over relations, which only lite's dialect admits (legend-engine refuses a user function's
                // type parameters) -- UserFunctionIntegrationTest$RelationGeneric's recursion witness (test::loop<T>);
                // its columns-by-name library reads ⊆, so it is a signatures row (below)
                // 9 -> 10 (2026-10-27, REVIEWED, S112's return check, the A4 review's 3): test::notATable<T>, a
                // function declared to answer a table whose body answers a number, refused by name
                // (UserFunctionIntegrationTest.aBodyOfNoTableIsRefused)
                // 10 -> 12 (2026-11-03, REVIEWED, docs/SEMANTICS_REGISTER.md S146, the user's 2a: overloads by a relation's
                // column type, lite's dialect, ruled): RelationGeneric's aColumnsTypePicksTheOverload (test::pick<K> beside
                // test::pick of key:All) and SignatureMangleTest's fixture of the same two
                // 12 -> 15 (2026-11-26, REVIEWED, register S112 again): three models, each with a function generic
                // over relations, whose body is typed into its call -- where the equality rule must keep a query-written
                // comparison's answer (CrossTypeComparisonsTest, on the branch since B3 step 5a's review of 2026-11-25
                // and unpinned until now; CrossTypeRuleTest and PureComparisonsTest, the edition program's step 2b)
                // 15 -> 14 (2026-11-26, the edition program's step 4, a move between two classes, the total unchanged:
                // CrossTypeRuleTest's model gained a function generic over a relation's columns, x::same<T,P,Q>(r:
                // Relation<T>[1], a: ColSpec<P⊆T>[1], ...), to hold lite's rule in a body typed into its call; the
                // subset constraint classes the model's one snippet under the signature dialect, below)
                // 14 -> 17 (2026-12-02, the one-edition proof, proof only; the user's standing word of 2026-11-24,
                // "parser bumps are always okay"): EditionMixingTest's three models, each a library generic over
                // relations (lib::keep<T>, lib::ones<T>, app::withText<T>) called from a query of another edition
                // 17 -> 18 (2026-12-10, heavy failures A1's follow-up; the user's standing word of 2026-11-24, "parser
                // bumps are always okay"): ComparisonProvenanceTest's model of functions generic over relations
                // (x::twos<T>, x::keep<T>), where a generic body's comparison and a body's lambda typed into one must
                // name the function they were written in
                Map.entry("PURE-DIALECT-generics", 18),
                Map.entry("DIALECT-milestoning-range", 1),
                Map.entry("ENGINE-TEST-SCOPED-section", 1),
                Map.entry("LITE-DESIGN-inline-association", 2),
                // 0 -> 1 (IQ island, 2026-10-14, REVIEWED): the model whose
                // function is an #IQ{...}# island (IqIslandRoundTripTest)
                Map.entry("LITE-DESIGN-iq-island", 1),
                // 0 -> 2 (the desk's data products, 2026-10-29, REVIEWED):
                // LakehouseIngestTest's two models, Legend's ###Lakehouse
                // form and the desk's shapes (OWN_CORPUS_DECISIONS §16)
                // 2 -> 8 (2026-11-15, REVIEWED, the deployment program, found
                // by the gate's parser_parity run): DeploymentPlannerTest's
                // four models (its stores, the delivered files', the data
                // product's, the in-tab deployment's), IngestTopicsTest's and
                // DuckDbIngestPlansTest's stores (since B1 and C0: this lane
                // had not run since); the data product's model is a
                // ###DataProduct, classed here since the same day
                // 8 -> 9 (2026-12-10, main 8348b1f9 merged into the
                // Deephaven branch, found by PR #204's parser_parity run):
                // PureV1ApiTest's Kafka connection, moved there by the merge
                // from KafkaConnectionTest (OWN_CORPUS_DECISIONS §16)
                Map.entry("LITE-DESIGN-lakehouse", 9),
                // 0 -> 1 (2026-10-29, REVIEWED, found by the branch's first
                // census run): PureV1ApiTest's Deephaven connection, lite's
                // own JSON read where the engine's routes refuse it
                // (docs/ONE_CONNECTION_DESK_2026_10_28.md D1, 2026-10-28;
                // OWN_CORPUS_DECISIONS §15)
                Map.entry("LITE-DESIGN-deephaven-backend", 1),
                // 20 -> 21 (2026-09-13, REVIEWED, composition step 1): the
                // routed-navigate witness is a function-form mapping by design
                Map.entry("LITE-DESIGN-mapping-as-function", 21),
                Map.entry("LITE-DESIGN-sqlite-backend", 2),
                // 0 -> 1 (2026-11-13, REVIEWED, the final audit's item 2; S64): the TIMESTAMP_NS column of
                // TestDataRoutesTest.aNanosecondKeyFindsItsOwnRow, lite's grammar extension
                Map.entry("LITE-DESIGN-timestamp-ns", 1),
                Map.entry("PURE-DIALECT-diagram", 1),
                // 16 -> 17 (2026-10-26, REVIEWED, docs/SEMANTICS_REGISTER.md S112): UserFunctionIntegrationTest
                // $RelationGeneric's columns-by-name library (test::mean<T,X,Z,V,O>, ColSpec<X⊆T>: DataCube's
                // timeseries form), a function generic over relations
                // 17 -> 18 (2026-10-27, REVIEWED, docs/SEMANTICS_REGISTER.md S113): RelationGeneric's
                // dropsItsWorkingColumns (test::fromMean<T,X,V,O>, ColSpec<X⊆T>), a generic function that drops the
                // working column it made with without
                // 18 -> 19 (2026-10-27, REVIEWED, S112's hygiene, the user's "yes take all your suggestions"):
                // RelationGeneric's aDeclaredColumnKeepsItsName (test::counted<T>, Relation<T+(n:Integer)>), a declared
                // literal column leaving under its own name
                // 19 -> 20 (2026-10-27, REVIEWED, S114): RelationGeneric's aWholeWindowAndARead (test::meanOf<T,V,O>,
                // ColSpec<V⊆T>, its window whole and its column read with read)
                // 20 -> 21 (2026-10-27, REVIEWED, S112's hygiene of a nested call): RelationGeneric's
                // aNestedCallsColumnIsTheBodys (test::offItsMean<T,L,V,O> over test::meanOf), the column a body has
                // another generic function write for it renamed as the body's own
                // 21 -> 23 (2026-10-28, REVIEWED, the user's "compile time checks the parameters", docs/TIMESERIES_REVIEW_2026_10_25.md
                // §20): RelationGeneric's anOptionAnEnumeration (test::statOf<T,V,O>, an option typed by an enumeration,
                // the if on it folded) and anEnumerationPassedOnWhole (test::digestsOf<T,O,P>, the enumeration's value a
                // helper and an unrolled map pass on whole -- the corpus's testExtendDigest_Relational regression)
                // 23 -> 24 (2026-10-28, REVIEWED, the user's "enums that have mappings like in the database its 'A'"):
                // RelationGeneric's anEnumerationMappedToTheDatabasesCodes (test::ofFamily<T,F>, ColSpec<F⊆T>), an
                // enumeration's value a generic body compares a mapped column to, read as the database's code
                // 24 -> 25 (2026-11-03, REVIEWED, S146, the user's 2a): RelationGeneric's
                // aColumnSpecificationsColumnTypePicksTheOverload (ColSpec<(?:All)⊆T> beside ColSpec<L⊆T>)
                // 25 -> 26 (2026-11-26, the edition program's step 4): CrossTypeRuleTest's model, moved here from the
                // generics class above by its new function's subset constraint (ColSpec<P⊆T>); no new snippet
                // 26 -> 27 (2026-11-27, the edition program's step 6): UserFunctionIntegrationTest's
                // comparesTheCallersColumns (test::sameCols<T,A,B>, ColSpec<A⊆T>), a body that compares two of its
                // caller's columns -- the call's compile error where their types differ
                Map.entry("PURE-DIALECT-signatures", 27),
                Map.entry("PURE-DIALECT-xstore-tolerance", 1),
                Map.entry("TEST-MACHINERY-fixture", 1)));
        // F3.7: EXACT accounting, both directions (the FixtureCorpusParity
        // shape) — overflow-only let a class shrink or vanish while its
        // pin sat stale, leaving silent headroom for new rows
        org.junit.jupiter.api.Assertions.assertEquals(pins,
                new TreeMap<>(byClass),
                "own-corpus leniency ledger drifted — GROWTH means conform"
                        + " the new test text to the oracle (or re-pin with"
                        + " review); SHRINKAGE means the pin is stale —"
                        + " ratchet it down in the same commit");
        assertTrue(unclassified.isEmpty(),
                () -> "OUR OWN test Pure contains grammar that is neither"
                        + " engine nor named pure-dialect (lite-only"
                        + " inventions — fix the tests or the parser):\n  "
                        + String.join("\n  ", unclassified.subList(0,
                                Math.min(25, unclassified.size()))));
    }
}
