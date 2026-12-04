// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE LOWERING'S READS OF THE DOOR FOR A COMPARISON ONLY SHRINK (step 6B, 2026-11-28; the user: "I thought part of
 * this was fixing the doors to be passed in and nothing knowing or guessing about which mode/door was?"). When this
 * guard was written the code that turns a comparison into SQL asked the door's table which rule a comparison takes
 * ({@code Scalars.doorsRule}), asked it whether an empty side is false ({@code EditionTable.emptySideIsFalse}), and
 * carried one "two families or three types" argument it branched on ({@code NumberFamilies}). Step 6B's slice 7
 * removes all three: a door's comparison becomes its own function, chosen before the lowering, and the lowering has
 * one rule per function (T2 and T3, 2026-11-28: what is left is the table's lookup for functions that are no
 * comparison). These counts are a ceiling: a new read fails here, a removed one asks for the pin to be tightened. A pin moves UP only with a dated note naming the task (AGENTS.md, "Guard files are
 * load-bearing").
 */
@Tag("guardrail")
class ComparisonDoorReadsRatchetTest {

    /** Pattern, counted over the sources after the type-checker (lowering, planner, test planning, SQL), and its
     *  ceiling: the count on 2026-11-28, slices 5 and 6 of step 6B. */
    private static final Map<String, Integer> PINS = pins();

    private static Map<String, Integer> pins() {
        Map<String, Integer> pins = new LinkedHashMap<>();
        // the lookup's declaration and its one use in Scalars.lower: what is left of the door's table, which names
        // rules for functions that are no comparison (a sort's ties, the extremes, legend-engine's own substitutes)
        // 6 -> 2, 2026-11-28, step 6B's slice 7 (T2): a door's comparison is a function of its own, so the four
        // reads in Lowerer (==, a membership's rows, the two whole-side entries) are gone -- its lite-only steps ask
        // whether the call is a door's function (builtin.Comparisons.aDoors), which reads the call and no table
        // 2 -> 3 -> 2, 2026-11-30, the edition program's step 8, part A: B4 (an empty TDS cell's text a row of the
        // doors' tables) first asked the table a second time, from Lowerer.rowCellsJoined; the top-down audit found it
        // (finding 6) and the user ruled "we have to fix this Properly": a row's cells joined take their rule at
        // Scalars.lower like every call (Scalars.rowCellTexts), and the second read is gone
        // 2 -> 0, 2026-12-02, the one-edition program's L4: the doors' tables are deleted, and with them the lookup --
        // every function a door means its own way is one the type-checker writes, lowered by its own rule (a shrink)
        pins.put("doorsRule\\(", 0);
        // 1 -> 0, the same slice: legend-engine's equality is its own function (Pure.Lite.EQUAL_AS_WRITTEN_IN_PLACE)
        // and Lowerer.written reads the function and the call's stamp; EditionTable.emptySideIsFalse is deleted
        pins.put("\\.emptySideIsFalse\\(", 0);
        // 22 -> 0, 2026-11-28, step 6B's slice 7 (T3): the flag is deleted. Each comparison is a whole rule (lite's in
        // Equalities and Scalars; a compatibility door's in lowering.AsWritten, calling the steps it shares by name),
        // and what the tagged-list code needed of the flag, "which kinds can be equal", is a relation each rule
        // passes (lowering.KindFamilies)
        pins.put("NumberFamilies\\.(TWO_FAMILIES|THREE_TYPES)", 0);
        // ... and nothing asks which relation it was handed (the flag's nine branches were that question)
        pins.put("[!=]=\\s*KindFamilies\\.|KindFamilies\\.\\w+\\s*[!=]=", 0);
        // THE STAMP (the planner's "this call runs outside any store query", TypedNativeCall.outsideStore), read
        // after the type-checker in two places and no more: Lowerer.written, for legend-engine's own equality (its
        // empty side is answered by where the call runs), and DateShifts, which carries it onto a call it rebuilds.
        // Pinned 2026-11-28 with slice 7 (the user: "Why is outside any store stamp okay and not part of this
        // plan?"): legend-engine answers two ways by position, so the stamp stays, and its readers are counted
        // 2026-12-02 (P6 of the one-edition proof): 2 -> 1, Lowerer.written no longer reads it -- legend-engine's
        // in-place equality outside a store query is settled into legend-pure's "as written" one where the planner
        // learns where it runs (compiler.spec.edition.OutsideAStoreQuery); DateShifts carries it still (a shrink)
        // 1 -> 0, 2026-12-02, the one-edition program's L4 (census C19): the stamp is deleted -- nothing after the
        // type-checker reads where a call runs; the planner gives Pure's own function to code outside any store query
        // (OutsideAStoreQuery) and DateShifts has nothing to carry (a shrink)
        pins.put("\\.outsideStore\\(\\)", 0);
        pins.put("Comparisons\\.emptySideByPlace\\(", 1);
        return pins;
    }

    /** THE LAYERING (step 6B's slice 7, 2026-11-28; the user: "Why does scalars have any compatibility code in it at
     *  all? Feels like we don't have the proper guards and we don't have the right design/architecture layering?"):
     *  the compatibility doors' comparison rules are ONE file, {@code lowering/AsWritten.java}, and nothing else
     *  after the type-checker names a door's function, asks whether a call is one, or names the doors' relation of
     *  kinds. Each pattern counted over every other file: zero, and not a ceiling to raise. */
    private static final java.util.List<String> ONLY_IN_THE_DOORS_FILE = java.util.List.of(
            "KindFamilies\\.EACH_TYPE",
            "Comparisons\\.(doors|lites|aDoors|asWritten|asWrittenInPlace|readByADoor)\\(",
            "builtToTheHourOrMinute\\(",
            // the doors' tie rules (where equal numbers of different types land in a sort and an extreme): lite's
            // own rules are handed a tie rule and name none of upstream's
            "TiePick\\.(FIRST|LAST)_WRITTEN", "Ties\\.AS_WRITTEN", "TaggedLists\\.Ties\\.LAST_WRITTEN_FIRST",
            // a door's function named by its catalogue id or its declaration (the third audit of slice 7,
            // 2026-11-28: the shortest way round this guard was `Pure.AT_LEGEND_LITE_EQUAL_AS_WRITTEN.contains(id)`)
            "AT_LEGEND_LITE_\\w*AS_WRITTEN", "Pure\\.\\w+_AS_WRITTEN(_IN_PLACE)?__");
    // SAID PLAINLY (the same audit): this holds drift, not an adversary. A relation of kinds written as its own
    // lambda (`KindFamilies x = MixedEncoding::family`) says the doors' three types without naming them, and no
    // pattern here reads it.
    // ONE SUCH RELATION IS LITE'S OWN, and is named so (2026-11-29, EqSame.SAME_TYPE): lite's eq is the same type
    // and the same value by the user's ruling of that day ("eq(1, 1D): Pure says false, lite says true. I recommend
    // Pure's" -- "Yes to all decision"). It is the product's rule for eq; it names no door's function and asks
    // nothing of one.

    private static final String THE_DOORS_FILE = "lowering/AsWritten.java";

    /** The trees after the type-checker, as this run reads them: the core's (compatibility's guard target adds the test
     *  planner, which plans an assert's sides after it: SystemComparisonDoorReadsRatchetTest, step 9's S6, count 8,
     *  2026-11-30). */
    java.util.List<String> afterTheTypeChecker() {
        return AFTER_THE_TYPE_CHECKER;
    }

    /** {@link #afterTheTypeChecker} and the store resolver. */
    java.util.List<String> andTheResolver() {
        return java.util.stream.Stream.concat(afterTheTypeChecker().stream(),
                java.util.stream.Stream.of("core/src/main/java/com/legend/resolver")).toList();
    }

    @Test
    void theDoorsComparisonRulesAreOneFile() throws IOException {
        boolean found = false;
        for (String pattern : ONLY_IN_THE_DOORS_FILE) {
            Pattern p = Pattern.compile(pattern);
            for (String root : andTheResolver()) {
                for (Path f : SourceFiles.underWithMoved(root)) {
                    String at = f.toString().replace('\\', '/');
                    if (!at.endsWith(".java")) {
                        continue;
                    }
                    if (at.endsWith(THE_DOORS_FILE)) {
                        found = true;
                        continue;
                    }
                    assertTrue(!p.matcher(Files.readString(f)).find(), at + " names what only the compatibility"
                            + " doors' rules may (" + pattern + "): a door's rule is whole in " + THE_DOORS_FILE
                            + ", and lite's own rules hold no step for a door");
                }
            }
        }
        assertTrue(found, "the guard did not find " + THE_DOORS_FILE + ": it is not looking at the tree");
    }

    private static final java.util.List<String> AFTER_THE_TYPE_CHECKER = java.util.List.of(
            "core/src/main/java/com/legend/lowering", "core/src/main/java/com/legend/planner",
            "core/src/main/java/com/legend/sql");

    // (AND_THE_RESOLVER, the doors' file's rule's trees -- the store resolver too, the third audit of slice 7,
    // 2026-11-28: it runs after the type-checker and was not scanned; the pins do not read it, since the resolver CARRIES
    // the planner's stamp from node to node and reads it for no comparison -- andTheResolver() since step 9's S6)

    @Test
    void theLoweringsReadsOfTheDoorForAComparisonOnlyShrink() throws IOException {
        for (Map.Entry<String, Integer> pin : PINS.entrySet()) {
            Pattern p = Pattern.compile(pin.getKey());
            int n = 0;
            int files = 0;
            for (String root : afterTheTypeChecker()) {
                for (Path f : SourceFiles.underWithMoved(root)) {
                    if (!f.toString().endsWith(".java")) {
                        continue;
                    }
                    files++;
                    Matcher m = p.matcher(Files.readString(f));
                    while (m.find()) {
                        n++;
                    }
                }
            }
            assertTrue(files > 100, "the guard read " + files + " source files: it is not looking at the tree");
            assertTrue(n <= pin.getValue(), "'" + pin.getKey() + "' is read " + n + " times after the type-checker"
                    + " (ceiling " + pin.getValue() + "): the lowering may not learn a new way to ask the door about a"
                    + " comparison -- step 6B's slice 7 removes these reads; give the door's meaning its own function"
                    + " instead");
            // (headroom is not a pin: a read removed moves the pin down in the same change, as the ledger asks)
            assertTrue(n == pin.getValue(), "'" + pin.getKey() + "' shrank to " + n + " (pin " + pin.getValue()
                    + "): tighten the pin to " + n);
        }
    }
}
