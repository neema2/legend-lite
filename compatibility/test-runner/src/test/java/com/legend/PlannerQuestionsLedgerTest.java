// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.testing.SourceFiles;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * THE PLANNER'S QUESTIONS OF A PROGRAM (piece 2(b)'s second spike, 2026-12-06; SCRATCH ONLY until ruled): what
 * {@code OneSeamLedgerTest} cannot see, because its hooks are the types the edge, compatibility or the harness implement
 * and {@code ProgramKinds} is the test runner's. Counted from the main sources of every module, comments stripped, and
 * pinned EXACTLY: a new read or caller fails the build, and a shrink is pinned down in its change.
 *
 * <ul>
 *   <li>the planner's reads of the program's kinds ({@code kinds.<method>(} in {@code PlanMaker});</li>
 *   <li>{@code ProgramKinds}' methods, and its "what am I" methods (no parameter, a boolean answer);</li>
 *   <li>the callers of the test door's own entries into the planner, {@code PlanMaker.program} and
 *       {@code PlanMaker.answer};</li>
 *   <li>the inliner's test-verdict mode: {@code verdictSource}'s reads, and the callers of {@code forVerdictSource};</li>
 *   <li>the names of the deleted test-body question ({@code answersAsATest}, {@code asATestAnswers},
 *       {@code ofATestBody}, {@code ofTestBody}, {@code testBody}) in code: zero.</li>
 * </ul>
 */
class PlannerQuestionsLedgerTest {

    /** The pins, at the second spike's numbers (2026-12-06). */
    static final Map<String, Integer> PINS = Map.of(
            "PlanMaker reads of kinds", 9,
            "ProgramKinds methods", 5,
            "ProgramKinds what-am-I methods", 2,
            "callers of PlanMaker.program", 1,
            "callers of PlanMaker.answer", 1,
            "UserCallInliner reads of verdictSource", 1,
            "callers of UserCallInliner.forVerdictSource", 1,
            "the deleted test-body question's names in code", 0);

    private static final List<String> MAIN = List.of("core/src/main/java", "test-runner/src/main/java",
            "compatibility/test-runner/src/main/java", "compatibility/test-harness/src/main/java");

    @Test
    void thePlannersQuestionsOfAProgramAreThePinnedOnes() throws IOException {
        Map<String, Integer> measured = new LinkedHashMap<>();
        String planMaker = code(SourceFiles.file("core/src/main/java/com/legend/planner/PlanMaker.java"));
        String programKinds = code(SourceFiles.file("core/src/main/java/com/legend/planner/ProgramKinds.java"));
        String inliner = code(SourceFiles.file("core/src/main/java/com/legend/compiler/spec/UserCallInliner.java"));
        measured.put("PlanMaker reads of kinds", count(planMaker, "\\bkinds\\.\\w+\\("));
        measured.put("ProgramKinds methods", count(programKinds,
                "(?m)^\\s+(?:default\\s+)?[\\w.<>@ ]+\\s+\\w+\\([^)]*\\)\\s*[{;]"));
        measured.put("ProgramKinds what-am-I methods", count(programKinds,
                "(?m)^\\s+default\\s+boolean\\s+\\w+\\(\\)"));
        List<String> all = new ArrayList<>();
        for (Path f : SourceFiles.under(MAIN.get(0), MAIN.subList(1, MAIN.size()).toArray(String[]::new))) {
            if (f.toString().endsWith(".java")) {
                all.add(code(f));
            }
        }
        measured.put("callers of PlanMaker.program", countAll(all, "\\bPlanMaker\\.program\\("));
        measured.put("callers of PlanMaker.answer", countAll(all, "\\bPlanMaker\\.answer\\("));
        measured.put("UserCallInliner reads of verdictSource",
                count(inliner, "\\bverdictSource\\b") - count(inliner, "\\bboolean verdictSource\\b")
                        - count(inliner, "this\\.verdictSource\\s*=") - count(inliner, "=\\s*verdictSource;"));
        measured.put("callers of UserCallInliner.forVerdictSource",
                countAll(all, "\\bUserCallInliner\\.forVerdictSource\\("));
        measured.put("the deleted test-body question's names in code",
                countAll(all, "\\b(answersAsATest|asATestAnswers|ofATestBody|ofTestBody|testBody)\\b"));
        Map<String, Integer> pinned = new LinkedHashMap<>();
        measured.keySet().forEach(k -> pinned.put(k, PINS.get(k)));
        assertEquals(pinned, measured, "the planner's questions of a program moved: a new read or caller is refused,"
                + " a shrink is pinned down in its change");
    }

    /** {@code f}'s text, its comments and string literals blanked. */
    private static String code(Path f) throws IOException {
        String s = Files.readString(f);
        s = s.replaceAll("(?s)\"\"\".*?\"\"\"", "\"\"");
        s = s.replaceAll("\"(?:\\\\.|[^\"\\\\\n])*\"", "\"\"");
        s = s.replaceAll("(?s)/\\*.*?\\*/", " ");
        return s.replaceAll("(?m)//.*$", " ");
    }

    private static int count(String s, String regex) {
        Matcher m = Pattern.compile(regex).matcher(s);
        int n = 0;
        while (m.find()) {
            n++;
        }
        return n;
    }

    private static int countAll(List<String> files, String regex) {
        int n = 0;
        for (String f : files) {
            n += count(f, regex);
        }
        return n;
    }
}
