// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.architecture;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TWO rules guard the parser boundary (user contract 2026-08-12):
 *
 * <ol>
 *   <li><b>The compiler layer never touches the parser.</b>
 *       {@code com.legend.compiler.**} (checkers, typer, resolver,
 *       inliners) may not reference {@code com.legend.parser} AT ALL —
 *       which subsumes {@code Dialect}. NO allowlist, NO exceptions,
 *       ever: the one violation that existed (a speculative quoted-code
 *       fold in SourceSubst, with zero callers) was deleted rather than
 *       sanctioned.</li>
 *   <li><b>{@code Dialect} is confined by an explicit CLASS list.</b>
 *       Outside {@code com.legend.parser.**}, only the classes below may
 *       name a dialect — and the list STRUCTURALLY refuses entries under
 *       the compiler layer (adding one fails this test before it fails
 *       review). Shrink-only.</li>
 * </ol>
 */
@Tag("census")
class ParserBoundaryArchTest {

    /** Classes (path suffixes) allowed to reference {@code Dialect}
     *  outside the parser package — each a door or regime definition:
     *  the Compiler DRIVER (product policy + facades), the bootstrap
     *  loader, the two corpus quote/eval implementations, the ide
     *  product surface, the two test-regime fixtures, the corpus
     *  runner's provenance, and the parity harness's surface fixture. */
    private static final Set<String> DIALECT_CLASSES = Set.of(
            "com/legend/Compiler.java",
            // the text's door (leg 8's last step, 2026-10-21): it passes the dialect its caller names to the one
            // parser, and names none itself
            "com/legend/door/ModelFromText.java",
            // and its test (2026-10-21): the door takes the dialect its caller names, so its test names one
            "com/legend/door/ModelFromTextTest.java",
            // the parse doors (C5-J item 1, 2026-11-15): each asks the run's wall, then passes the dialect its caller
            // names to the one parser, naming none itself -- door.Parse, and the IDE's own (a token stream is the
            // parser's and the IDE's alone); and the test that pins each door's refusal, which names one to call them
            "com/legend/door/Parse.java",
            "com/legend/ide/DocumentParse.java",
            // legend-engine's door's model input (2026-12-03, the one-edition program's F02): legend-engine's routes read
            // a model in legend-engine's grammar, a lite extension refused in its words, so the door names that grammar
            // to the compiler's entry, as the text's door passes its caller's
            "com/legend/edge/ModelInput.java",
            "com/legend/PhaseEntriesRefusedInsideARunTest.java",
            "com/legend/builtin/Pure.java",
            // metamodel-store leg (2026-08-28): the system store/mapping
            // are fixed Pure SOURCE parsed once at class load — the same
            // bootstrap-loader regime as Pure itself
            "com/legend/builtin/SystemMetamodel.java",
            // the prelude MODULE (SYSTEM_PRELUDE_DESIGN §10, 2026-09-08):
            // generated spec declarations, fixed Pure SOURCE parsed once at
            // class load — the same regime as the system metamodel
            "com/legend/builtin/Prelude.java",
            "com/legend/harness/HarnessSubstitution.java",
            "com/legend/ide/ModelOrchestrator.java",
            "com/legend/testing/Own.java",
            "com/legend/testing/Engine.java",
            "com/legend/testing/Platform.java",
            // the minimal harness parses the engine's corpus sources in the
            // PLATFORM dialect (their provenance); its namespace-guard test
            // parses a platform-dialect fixture the same way
            "com/legend/rcorpus/MinimalCorpus.java",
            // the parser ledger harvester parses every fixture under BOTH
            // dialects to classify each divergence (LEGEND vs LEGEND_LITE)
            "com/legend/equivalence/FixtureAdjudicationTest.java",
            // the JSON door's oracle (leg 8, rule A, docs/SEMANTICS_REGISTER.md S89, 2026-10-21): where the engine's
            // records and lite's text door differ, it reads the text at lite's dialect too, to show the difference is
            // only what the engine's parser drops -- the two dialects' readings are its subject
            "com/legend/equivalence/JsonModelDoorTest.java",
            // and rule A's cases, one of each kind (the same date and row): each reads one text at both dialects
            "com/legend/protocol/EngineDropsTest.java",
            "com/legend/rcorpus/LibraryPlatformNamespaceGuardTest.java",
            // the prelude GENERATOR parses the spec's declaration files in
            // the platform dialect (WORLD_MAP rule 2, 2026-09-04)
            "com/legend/generators/PreludeGeneratorTest.java",
            // the same generator's code, MOVED out of the test into a program
            // (Bazel: generators are build actions, 2026-09-22) — the dialect
            // decision is unchanged, only its file
            "com/legend/generators/PreludeGenerator.java",
            // the SIGNATURE generator reads the same declaration files (upstream
            // boundary batch 5): Pure.java's text is upstream's, parsed as such
            "com/legend/generators/NativeSignatureGeneratorTest.java",
            // its generation code, MOVED into a program (Bazel: generators are
            // build actions, 2026-09-22) — the same dialect decision, its file
            "com/legend/generators/NativesGenerator.java",
            // the typing CENSUS parses legend-pure's platform packages —
            // the spec's own declaration files, the same provenance as the
            // generator (SYSTEM_PRELUDE_DESIGN §6, 2026-09-08)
            "com/legend/generators/SpecBodyCensusTest.java",
            // EagerCorpusCompileProbe left 2026-10-06 (the build rebuild's Phase 1): its second world, the one parse in
            // the platform dialect, was deleted with //spec:eager_corpus_compile_world2
            "com/legend/equivalence/Surfaces.java",
            // Phase 4 entry gate: channel B's front door IS a dialect
            // decision — the PCT sources are the M3 surface, parsed at
            // LEGEND_PLATFORM (the census names that fact deliberately)
            "com/legend/equivalence/PctParseCensusTest.java",
            // Phase 4: channel B parses the PCT M3 sources — the same
            // front-door dialect decision the census names
            "org/finos/legend/lite/pct/channelb/ChannelB.java",
            // the one-edition program's L1 (2026-12-02): the door's inputs' registry names the grammar level as its
            // second registered input (the user's ruling that day: a door input, not the edition), the finish line names
            // it as the census's row C23, and the registry's bite plants a planning class reading it
            "com/legend/DoorInputsRegistryTest.java",
            "com/legend/OneEditionFinishLineTest.java",
            "com/legend/planner/PlantedDoorInputReader.java");

    @Test
    void theCompilerLayerNeverTouchesTheParser() throws IOException {
        List<String> violations = new ArrayList<>();
        for (String root : roots()) {
            try (var walk = SourceFiles.underWithMoved(root).stream()) {
                for (Path f : walk.filter(p -> p.toString().endsWith(".java"))
                        .toList()) {
                    String rel = rel(root, f);
                    if (!rel.contains("com/legend/compiler/")) {
                        continue;
                    }
                    int line = firstHit(f, "com.legend." + "parser");
                    if (line > 0) {
                        violations.add(rel + ":" + line);
                    }
                }
            }
        }
        assertTrue(violations.isEmpty(),
                () -> "the COMPILER LAYER references the parser — there are"
                        + " no exceptions to this rule; move the code to a"
                        + " door (parser/harness) or delete it:\n  "
                        + String.join("\n  ", violations));
    }

    @Test
    void dialectIsConfinedToTheNamedClasses() throws IOException {
        // the list itself may never sanction the compiler layer
        for (String entry : DIALECT_CLASSES) {
            assertTrue(!entry.contains("com/legend/compiler/"),
                    () -> "DIALECT_CLASSES may not include compiler-layer"
                            + " classes: " + entry);
        }
        List<String> violations = new ArrayList<>();
        for (String root : roots()) {
            try (var walk = SourceFiles.underWithMoved(root).stream()) {
                for (Path f : walk.filter(p -> p.toString().endsWith(".java"))
                        .toList()) {
                    String rel = rel(root, f);
                    if (rel.startsWith("com/legend/parser/")
                            || DIALECT_CLASSES.contains(rel)) {
                        continue;
                    }
                    // the grammar level's names (renamed from Dialect by C5-J, 2026-11-15: the old names matched nothing
                    // after it, the rule toothless; fixed in #104's merge of main, 2026-11-15)
                    int line = firstHit(f, "GrammarLevel.LEGEND" + "_");
                    if (line < 0) {
                        line = firstHit(f, "com.legend.parser." + "GrammarLevel");
                    }
                    if (line > 0) {
                        violations.add(rel + ":" + line);
                    }
                }
            }
        }
        assertTrue(violations.isEmpty(),
                () -> "Dialect referenced outside the parser package and the"
                        + " named classes — name the class here (WITH its"
                        + " reason) or route through a door:\n  "
                        + String.join("\n  ", violations));
    }

    private static List<String> roots() {
        List<String> roots = new ArrayList<>();
        roots.add("core/src/main/java");
        roots.add("core/src/main/duckdb");
        roots.add("core/src/test/java");
        // every root this guard claims to cover must be there: a missing one fails, naming it, instead of
        // shrinking the scan silently (Bazel workplan P3-14; the long-gone "server/src" sat here as a no-op)
        for (String sibling : new String[] {"pct/src", "parser-equivalence/src"}) {
            if (SourceFiles.underWithMoved(sibling).isEmpty()) {
                throw new IllegalStateException("ParserBoundaryArchTest's root " + sibling
                        + " is not among its inputs: declare it, or drop it from the guard with a reason");
            }
            roots.add(sibling);
        }
        return roots;
    }

    private static String rel(String root, Path f) {
        String s = SourceFiles.relWithMoved(root, f).substring(1);
        int i = s.indexOf("java/");
        return i >= 0 ? s.substring(i + 5) : s;
    }

    /** First non-comment line containing {@code token}, or -1. */
    private static int firstHit(Path f, String token) throws IOException {
        List<String> lines = Files.readAllLines(f);
        boolean inBlockComment = false;
        for (int i = 0; i < lines.size(); i++) {
            String t = lines.get(i).trim();
            if (inBlockComment) {
                if (t.contains("*/")) {
                    inBlockComment = false;
                }
                continue;
            }
            if (t.startsWith("//") || t.startsWith("*")) {
                continue;
            }
            if (t.startsWith("/*")) {
                if (!t.contains("*/")) {
                    inBlockComment = true;
                }
                continue;
            }
            if (t.contains(token)) {
                return i + 1;
            }
        }
        return -1;
    }
}
