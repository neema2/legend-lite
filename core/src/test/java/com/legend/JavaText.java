// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

/** A Java source's code as the source guards read it (step 9's S6, count 8, 2026-11-30: OpenLineMarkedTest's helper
 *  until that guard moved to compatibility/test-runner; the core's EdgePackageBoundaryTest reads it too). */
final class JavaText {

    private JavaText() {
    }

    /**
     * The source with comments removed, every string, text block and char literal kept as it stands, and -- in
     * {@code blanked} -- each literal's content replaced by spaces of the same length (so a mark inside a string is no
     * mark, and positions agree between the two).
     */
    static String[] code(String s) {
        StringBuilder kept = new StringBuilder(s.length());
        StringBuilder blanked = new StringBuilder(s.length());
        int i = 0;
        int n = s.length();
        while (i < n) {
            if (s.startsWith("/*", i)) {
                int end = s.indexOf("*/", i + 2);
                int stop = end < 0 ? n : end + 2;
                pad(kept, blanked, s.substring(i, stop), true);
                i = stop;
            } else if (s.startsWith("//", i)) {
                int end = s.indexOf('\n', i);
                int stop = end < 0 ? n : end;
                pad(kept, blanked, s.substring(i, stop), true);
                i = stop;
            } else if (s.startsWith("\"\"\"", i)) {
                int end = s.indexOf("\"\"\"", i + 3);
                while (end > 0 && s.charAt(end - 1) == '\\') {
                    end = s.indexOf("\"\"\"", end + 1);
                }
                int stop = end < 0 ? n : end + 3;
                kept.append(s, i, stop);
                pad(null, blanked, s.substring(i, stop), false);
                i = stop;
            } else if (s.charAt(i) == '"' || s.charAt(i) == '\'') {
                char q = s.charAt(i);
                int j = i + 1;
                while (j < n && s.charAt(j) != q && s.charAt(j) != '\n') {
                    j += s.charAt(j) == '\\' ? 2 : 1;
                }
                int stop = Math.min(j + 1, n);
                kept.append(s, i, stop);
                pad(null, blanked, s.substring(i, stop), false);
                i = stop;
            } else {
                kept.append(s.charAt(i));
                blanked.append(s.charAt(i));
                i++;
            }
        }
        return new String[] {kept.toString(), blanked.toString()};
    }

    /** Spaces for {@code text} (its line breaks kept) into {@code blanked}, and into {@code kept} when {@code both}. */
    private static void pad(StringBuilder kept, StringBuilder blanked, String text, boolean both) {
        for (char c : text.toCharArray()) {
            char p = c == '\n' || c == '\r' ? c : ' ';
            blanked.append(p);
            if (both && kept != null) {
                kept.append(p);
            }
        }
    }
}
