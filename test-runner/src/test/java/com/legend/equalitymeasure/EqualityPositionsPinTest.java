// Copyright 2026 Legend Lite Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.equalitymeasure;

import com.legend.testing.Runfile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * THE POSITION MATRIX, PINNED (step 6B's slice 2, 2026-11-28; docs/records/edition-homework/step-6b's plan of
 * record, "the measure is the acceptance instrument"). The matrix asks one comparison in every place a comparison
 * can stand, on every in-process database, and {@link PositionReport} says which comparisons are not right
 * everywhere. This test runs it and requires its result to EQUAL {@code
 * tools/equality-measure/positions-baseline.tsv}, line for line: a comparison that gets worse fails here, and one
 * that gets better fails too until the baseline is regenerated in the same commit, so every move of the measure is a
 * line of a reviewed diff. The baseline is a guard file: a line that says a comparison got worse moves only with a
 * dated reason in the commit that moves it.
 *
 * <p>To regenerate: {@code bazel run //core:equality_measure -- --positions <out dir>}, then copy {@code <out
 * dir>/positions-kinds.tsv} over the baseline; {@code <out dir>/positions.md} says, place by place, why each line
 * is there.
 */
class EqualityPositionsPinTest {

    @Test
    void theMatrixIsAsPinned(@TempDir Path out) throws Exception {
        List<String> run = EqualityMeasure.positions(out, Runfile.property("equality.positions.model"),
                Runfile.property("equality.positions.store_model"), null);
        List<String> pinned = Files.readAllLines(Runfile.property("equality.positions.baseline"),
                StandardCharsets.UTF_8);
        if (run.equals(pinned)) {
            return;
        }
        List<String> gone = new ArrayList<>(pinned);
        gone.removeAll(run);
        List<String> come = new ArrayList<>(run);
        come.removeAll(pinned);
        fail("the position matrix's result is not the pinned one (tools/equality-measure/positions-baseline.tsv)."
                + "\nPinned and no longer so (" + gone.size() + "):\n  " + String.join("\n  ", gone)
                + "\nNot pinned (" + come.size() + "):\n  " + String.join("\n  ", come)
                + (gone.isEmpty() && come.isEmpty() ? "\n(the same lines in another order)" : "")
                + "\nIf every line is a comparison that got better, regenerate the baseline in the same commit (this"
                + " class's javadoc says how). The run's report, place by place:\n\n"
                + Files.readString(out.resolve("positions.md"), StandardCharsets.UTF_8));
    }

    /**
     * THE BURN-DOWN (the user, 2026-11-29: "Need to burn this all down to zero"): by database, counted from the
     * pinned baseline -- the comparisons that are not right in every place, the lines that are a WRONG ANSWER, and
     * the comparisons whose places CONTRADICT one another. Each number only goes down: the test is exact, so a fix
     * lowers its number in the same commit, and a number goes UP on the user's own word alone, quoted beside it. The
     * finish line of every one is zero; {@code docs/records/edition-homework/step-6b/ONE-EQUALITY-BURNDOWN.md} says
     * what each is made of. First set 2026-11-29 at {@code e8112783a}: on H2 the first number is 589 more than on
     * the landed code (1,178 -> 1,767 minus what got better: the whole-side forms' deletion left H2, whose dialect
     * has no list encoding, refusing what they answered -- the list's entry H1, the user's order "DuckDB first").
     *
     * <p><b>Moved 2026-11-29, the plan's phase 0</b> (the user, to the plan whose phase 0 puts "the two features that
     * broke the real suites back to their landed behaviour": "Go"). No comparison pinned before answers worse but
     * the twelve of the reverted feature. DuckDB 141 -> 167: fourteen are seven comparisons the grid did not ask
     * before, each counted among the values and among the functions (a table's Decimal column, four; a List inside
     * a mixed list, two; a day cast to Number beside an Integer), and twelve are an object, or a Pair, inside a
     * mixed list, refused by name again where the reverted feature answered (the landed code answered false for
     * every one; phase 4 builds it without changing the carrier). The wrong lines 12 -> 15 and the contradictions
     * 8 -> 10 are all in the new comparisons, and all older than this branch: a table literal's Decimal column read
     * with no decimal places by the host checker, and a comparison that answers where the cast beside it raises.
     * H2 1,767 -> 1,777 and 39 -> 40: the same new comparisons. SQLite left the measure (the user, 2026-11-29: "we
     * can skip sqllite for this whole thing"): it has no number here and no baseline lines.
     *
     * <p><b>Moved 2026-11-29, the plan's phase 1</b> (the user, to the plan whose phase 1 is "Widen the grid on
     * DuckDB and H2 (test code only) ... each measured and ratcheted": "Go"; and the same day, "What about phase 1?
     * Shouldn't that be an easy one to stack on 0 and get done"). The numbers rise because the grid ASKS MORE, not
     * because an answer moved: every one of the 58,476 outcomes pinned before is the same, on both databases, and
     * 21,648 outcomes are new on each. The new questions: ten more places for every comparison of two single
     * values ({@code eq}, {@code distinct}, {@code removeDuplicatesBy}, {@code removeDuplicates} by a function,
     * {@code union}, a map's key found and two equal keys, {@code assertEq}, {@code assertNotEq}, {@code
     * assertNotContains}); 67 ordering rows; a time of day and a type as a value; the sized column types and mapped
     * enumerations; the table operations over two columns; a mapping's joins and filters. DuckDB 167 -> 1,259, wrong
     * lines 15 -> 144, contradictions 10 -> 118; H2 1,777 -> 2,303, 40 -> 97, 29 -> 54. What each is made of:
     * {@code ONE-EQUALITY-BURNDOWN.md}, "PHASE 1".
     */
    private static final java.util.Map<String, int[]> BURN_DOWN = java.util.Map.of(
            // {not right in every place, wrong-answer lines, contradicting comparisons}
            // DuckDB {1,259, 144, 118} -> {1,228, 44, 21} (2026-11-29, the one-equality plan's phase 4): a map's keys
            // compared by equal, upcast literals read as what they are in a mixed list, distinct and
            // removeDuplicatesBy-by-itself as removeDuplicates' one rule, dates built at two precisions by their
            // forms under the dedup functions, a failing cast keeping its raise, the map lookup's fold held to the
            // fold rule, assertNotContains asking the product's membership where assertContains does. No place newly
            // wrong; 242 wrong places gone (365 -> 123)
            // DuckDB {1,228, 44, 21} -> {1,228, 43, 20} (2026-12-02, the one-edition program's L3, F2): an enumeration
            // against the String of its name through Any is never equal, as legend-engine 4.145.0 answers it; the
            // host judge's places go wrong -> right, one wrong line and one contradiction fewer. A shrink
            // DuckDB {1,228, 43, 20} -> {1,228, 41, 18} (2026-12-06, piece 2A, a host judge's sides written as product
            // statements; regenerated on the orchestrator's go): "a table's Decimal column, the same value", in the
            // values and the functions matrices, goes wrong -> right in its 6 host places (assertEquals, assertNotEquals,
            // assertEq, assertSameElements, assertContains, assertNotContains): the side is the product's Decimal now,
            // compared by its number. Two wrong lines and two contradictions fewer. A shrink
            "DuckDB", new int[] {1_228, 41, 18},
            // H2 {2,303, 97, 54} -> {2,303, 57, 37} (2026-11-29): the expected answer under eq follows legend-pure's
            // definition, read from its pinned sources that day -- eq is IDENTITY for an instance, so two keyed
            // objects written apart are not eq, which is what lite answers (PositionReport.expectedOf). No answer
            // moved. On DuckDB the same comparisons stay wrong in the other places of their lines
            // (removeDuplicatesBy, a map's keys), which must compare by keys and do not yet
            // H2 {2,303, 57, 37} -> {2,304, 49, 29} (2026-11-29, the same step). The wrong lines and the
            // contradictions fall. THE FIRST NUMBER RISES BY ONE, on the user's word (2026-11-29, to this pin put to
            // them with its reason: "Yes to all decision"): a written map's lookup by a Float key
            // of another written value ("float differ", "Float and Float, written, another") was answered by the
            // compiler comparing the two written tokens, which the fold rule forbids for a Float; it is the
            // database's lookup now, and H2 refuses a map's lookup by name (its lists and maps are deferred: the
            // user, 2026-11-29, "Defer h2 arrays, focus on big ticket items first to close out this program" --
            // H2's target for this program is no wrong answer, no contradiction, every non-answer a refusal by name)
            // H2 {2,304, 49, 29} -> {2,304, 48, 28} (2026-12-02, L3's F2, as on DuckDB). A shrink
            // H2 {2,304, 48, 28} unchanged (2026-12-06, piece 2A, the same regeneration): places move inside their lines,
            // no line's status. Refused (DialectCapability) -> right in 46 host places (assert's 18 T and 23 F, and one
            // each of assertEq, assertEquals, assertNotEq, assertNotEquals, assertSameElements): the side is planned
            // whole as the product plans it, which H2's dialect writes. Refused -> DataError in 6 host places (assert,
            // "grid: object keyed by a date-time" in a Pair's first, a Pair's second, a Pair in a Pair, the same and
            // another): the product's own places in those lines fail with the same DataError already, and the host's
            // assert answers as the product does now (BUILD.md's follow-up 15: short of H2's target, a refusal by name)
            "H2", new int[] {2_304, 48, 28});

    @Test
    void theBurnDownOnlyGoesDown() throws Exception {
        List<String> pinned = Files.readAllLines(Runfile.property("equality.positions.baseline"),
                StandardCharsets.UTF_8);
        for (java.util.Map.Entry<String, int[]> database : BURN_DOWN.entrySet()) {
            java.util.Set<String> notRight = new java.util.HashSet<>();
            int wrong = 0;
            int contradicts = 0;
            for (String line : pinned) {
                String[] cells = line.split("\t", -1);
                if (cells.length < 4 || !cells[0].equals(database.getKey())) {
                    continue;
                }
                notRight.add(cells[1] + "\t" + cells[2]);
                wrong += cells[3].contains("[wrong]") ? 1 : 0;
                contradicts += cells[3].contains("CONTRADICTS") ? 1 : 0;
            }
            assertEquals(java.util.Arrays.toString(database.getValue()), java.util.Arrays.toString(new int[] {
                    notRight.size(), wrong, contradicts}), database.getKey() + ": {comparisons not right in every"
                    + " place, wrong-answer lines, contradicting comparisons} in the pinned baseline. Lower the"
                    + " pin where a number went down; a number that went up is a comparison that got worse.");
        }
    }
}
