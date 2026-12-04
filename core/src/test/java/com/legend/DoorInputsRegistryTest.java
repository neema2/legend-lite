// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.tngtech.archunit.core.domain.Dependency;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE DOOR'S INPUTS: ONE CLOSED REGISTRY WITH A CEILING (the switch rule, the user, 2026-11-19 ~20:35, "Agree with the
 * decision 2 and 3", docs/records/compat-rules-of-record-2026-11-19.md; amended 2026-11-25 for the edition; the grammar
 * level registered 2026-12-02, the user: "Okay that makes sense agree on your suggestion for grammar"; the one-edition
 * program's L1).
 *
 * <p>Everything that changes how a request is read or what its code means, by who is asking, is a door input: read where
 * the request comes in, by its registered reader alone, and never after. The registry is a closed list, each entry with
 * its values, default, owner, reader, reason and removal date; its size is held under a ceiling of 5, moved only on the
 * user's word with a dated note. Each entry's type is touched outside its reader only by the doors pinned here (the
 * classes that hand the input in); a new class touching it fails, one that stops is unpinned in its change.
 * {@code SystemDoorInputsRegistryTest} adds the test runner's and compatibility's doors. Its measure is keyed on the
 * registered types: a new input carried by a type of its own (an enum or a flag a door hands past the type-checker) is
 * the review's to catch, not this test's (the independent review of L1, 2026-12-02); {@code EditionReadsLedgerTest} and
 * {@code OneEditionFinishLineTest} hold the census's named carriers.
 */
@Tag("guardrail")
class DoorInputsRegistryTest {

    /** A door input: its name, its type, its values and default, its owner, the package prefixes of its one reader, why
     *  it exists, and when it goes ("none" for a permanent input, with the ruling). */
    record Input(String name, String type, String values, String byDefault, String owner, List<String> readers,
            String why, String removal) {
    }

    /** The registry. Two entries of a ceiling of 5. */
    static final List<Input> REGISTRY = List.of(
            new Input("edition", "com.legend.compiler.spec.edition.Edition", "lite, pure, engine", "lite",
                    "the compatibility program", List.of("com.legend.compiler.spec.edition."),
                    "what code means: a property of the code (per package), read by the type-checker alone, which turns"
                            + " each edition-dependent construct into ordinary typed calls",
                    "none: permanent (the user, 2026-11-25: \"Edition seems best of all options\")"),
            new Input("grammar level", "com.legend.parser.GrammarLevel", "LEGEND_PLATFORM, LEGEND_LITE, LEGEND_ENGINE",
                    "LEGEND_LITE", "the parser", List.of("com.legend.parser.", "com.legend.lexer."),
                    "which text is legal: read once, by the parser, at the door; nothing after the parser sees it",
                    "none: permanent (the user, 2026-12-02: \"Okay that makes sense agree on your suggestion for"
                            + " grammar\")"));

    /** The switch rule's ceiling (2026-11-19). */
    static final int CEILING = 5;

    /** Each input's type -> the classes outside its reader that touch it (the doors handing it in), measured 2026-12-02
     *  (L1) on claude/jolly-dirac-z7trsb. */
    private static final Map<String, Set<String>> CORE_DOORS = Map.of(
            // the doors naming their code's edition (E-2, 2026-12-01) and the typed query's own; the typer's classes
            // outside the edition's package (SpecCompiler, Typer: the design moves their reads into it, L3); the
            // planner's interim check of the style's edition (planner.Edition and LiteEdition, C16a: deleted, L9); the
            // edition rows' providers, each naming the edition its rows are for (EngineEditionRows, PureEditionRows: L3,
            // 2026-12-02, the type-checker's choices read from the rows the edge provides); edge.EngineTable and
            // PureTable renamed EngineEdition and PureEdition 2026-12-02 (the one-edition program's L4: the doors' tables
            // deleted, what is left of each the door's planner edition; a rename); lite's model/check route
            // (server.LiteV1Planning) names lite's edition 2026-12-03 (the one-edition program's L7, census C38: the
            // compiler returns a model's errors typed, in the edition the door names, and each door words them -- a door
            // naming its code's edition, the kind E-2 pinned). build 4 of the one-edition program, 2026-12-04: the planner's edition and its check (C16a), and
            // the doors' planner editions (edge.EngineEdition, PureEdition) deleted -- the edition the type-checker's
            // alone, the style connection data; four readers fewer, a down move
            "com.legend.compiler.spec.edition.Edition", Set.of("com.legend.Compiler", "com.legend.TypedQuery", "com.legend.compiler.spec.SpecCompiler", "com.legend.compiler.spec.Typer", "com.legend.edge.EngineComparisons", "com.legend.edge.EngineEditionRows", "com.legend.edge.ModelInput", "com.legend.edge.PureComparisons", "com.legend.edge.PureEditionRows", "com.legend.server.LiteV1Planning"),
            // the doors that read text: the compiler's entries, the platform's own sources (the prelude, the catalog,
            // the system metamodel: legend-pure's grammar), the model and query doors, and the editor's; and
            // legend-engine's model input, which reads a model in legend-engine's grammar (+ 2026-12-03, the one-edition
            // program's F02: a lite extension refused in its words where until then its routes read lite's grammar)
            "com.legend.parser.GrammarLevel", Set.of("com.legend.Compiler", "com.legend.builtin.Prelude", "com.legend.builtin.Pure", "com.legend.builtin.SystemMetamodel", "com.legend.door.ModelFromText", "com.legend.door.Parse", "com.legend.edge.ModelInput", "com.legend.ide.DocumentParse", "com.legend.ide.ModelOrchestrator"));

    /** The doors pinned. */
    protected Map<String, Set<String>> doors() {
        return CORE_DOORS;
    }

    protected JavaClasses imported() {
        return OneEditionFinishLineTest.imported();
    }

    @Test
    void theRegistryIsUnderItsCeiling() {
        assertTrue(REGISTRY.size() <= CEILING, "the door's inputs passed their ceiling of " + CEILING + ": a new input"
                + " needs the user's word and a dated note moving the ceiling (the switch rule, 2026-11-19)");
        for (Input input : REGISTRY) {
            assertTrue(!input.why().isBlank() && !input.removal().isBlank() && !input.readers().isEmpty(),
                    input.name() + ": every entry says why it exists, when it goes, and who reads it");
        }
    }

    /** The top-level classes outside {@code input}'s readers (and outside its own type) that touch it. */
    static Set<String> touching(JavaClasses classes, Input input) {
        Set<String> found = new TreeSet<>();
        for (JavaClass c : classes) {
            String top = top(c.getName());
            if (top.equals(input.type()) || input.readers().stream().anyMatch(top::startsWith)) {
                continue;
            }
            for (Dependency d : c.getDirectDependenciesFromSelf()) {
                if (top(d.getTargetClass().getName()).equals(input.type())) {
                    found.add(top);
                    break;
                }
            }
        }
        return found;
    }

    private static String top(String name) {
        int nested = name.indexOf('$');
        return nested < 0 ? name : name.substring(0, nested);
    }

    /** Each entry's values are its type's constants (the review of L1, S5: a new constant is a new value of a door
     *  input, the user's word). */
    @Test
    void eachInputsValuesAreItsTypesConstants() throws ClassNotFoundException {
        for (Input input : REGISTRY) {
            Object[] constants = Class.forName(input.type()).getEnumConstants();
            List<String> named = java.util.Arrays.stream(input.values().split(","))
                    .map(v -> v.trim().toUpperCase(java.util.Locale.ROOT)).toList();
            List<String> declared = java.util.Arrays.stream(constants).map(c -> ((Enum<?>) c).name()).toList();
            assertEquals(declared, named, input.name() + ": the registry's values are its type's constants, in order");
        }
    }

    @Test
    void eachInputIsHandedInByItsPinnedDoorsAlone() {
        JavaClasses classes = imported();
        Map<String, Set<String>> measured = new TreeMap<>();
        StringBuilder asPinned = new StringBuilder();
        for (Input input : REGISTRY) {
            Set<String> found = touching(classes, input);
            measured.put(input.type(), found);
            asPinned.append("            Map.entry(\"").append(input.type()).append("\", Set.of(")
                    .append(String.join(", ", found.stream().map(s -> "\"" + s + "\"").toList())).append(")),\n");
        }
        assertEquals(new TreeMap<>(doors()), measured, "a door input is touched by a class that is not its reader or a"
                + " pinned door: an input is read where the request comes in, by its reader alone (the switch rule); a"
                + " door that stopped handing it in is unpinned in its change. The measure:\n" + asPinned);
    }

    /** The registry sees a planted reader: a planning class touching the grammar level. */
    @Test
    void theRegistrySeesAPlantedReader() {
        JavaClasses planted = new ClassFileImporter().importClasses(com.legend.planner.PlantedDoorInputReader.class);
        assertEquals(Set.of("com.legend.planner.PlantedDoorInputReader"), touching(planted, REGISTRY.get(1)));
    }
}
