// Copyright 2026 Legend Lite Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.equalitymeasure;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * THE POSITION MATRIX'S REPORT (tools/equality-measure/README.md; step 6B's slice 2, 2026-11-28: it was
 * {@code positions.py}, moved here so a test can pin it). Reads a run's {@code positions.tsv} and
 * {@code positions-store.tsv} and says, for each comparison and database, whether every place the comparison was
 * asked gave the answer the equality rule gives it. It writes {@code positions.md} (the comparisons that are not
 * right everywhere, place by place), {@code positions-counts.tsv} (a count per kind) and {@code
 * positions-kinds.tsv}, the form the pin holds ({@code tools/equality-measure/positions-baseline.tsv}, {@link
 * EqualityPositionsPinTest}): the places asked; every comparison with its expected answer and its two sides; per
 * database, the places left out, and for each comparison that is not right everywhere its kind and then EVERY
 * outcome it gave with the places that gave it -- so a comparison that gets worse inside its kind (one more place
 * failing, a refusal turned into an error) moves a line, as does an expectation edited to fit an answer (the review
 * of step 6B's slice 2, findings 1 and 4).
 *
 * <p>A comparison's expected answer: {@code T} or {@code F} (values); the ids of the rows it is true for (a store's
 * rows); {@code N}, never true: a compile error ({@code ModelException}) where the two types are written, and false
 * where they are known only when the query runs (a function whose parameters are {@code Any}); {@code a@b}: {@code
 * a} where the comparison is written, {@code b} inside such a function; {@code x;moved=R}: {@code x}, but a compile
 * error where a written literal is read through a let, a filter or a computed list; {@code x;generic=R}: {@code x}, but a
 * compile error inside a function over one type variable whose call gives it two types; {@code ?}, not plain from
 * the rule: any one answer, for the user to rule; {@code E}: a side raises when the query runs, and so must the
 * comparison in every place.
 */
final class PositionReport {
    static final List<String> KINDS = List.of("right everywhere", "refused by name everywhere",
            "ANSWERED ONLY IN SOME PLACES", "FAILS SOMEWHERE", "A WRONG ANSWER SOMEWHERE", "CONTRADICTS");
    private static final String LEFT_OUT = "places left out";
    /** A refusal that names what is not supported, or a compile error; anything else that is no answer is a
     *  failure. */
    private static final Set<String> BY_NAME = Set.of("refused ModelException", "refused DialectCapability",
            "refused NotImplementedException", "refused TypeInferenceException", "unjudged");
    // (a deduplication and a distinctness test are over ONE written list: two kinds in it make a mixed list, no
    // comparison of two written types, so the rule answers there as it does where types are known at run time)
    // (phase 1, 2026-11-29: the other functions over one written list, or over two lists or a map's keys whose one
    // type variable takes both types -- the rule answers there when the query runs, as it does for the two above)
    private static final Set<String> RUN_TIME_PLACES = Set.of("function-any", "filter-function-any",
            "removeDuplicates", "isDistinct", "distinct", "removeDuplicatesBy", "removeDuplicates-by-a-function",
            "union", "map-key-found", "map-keys-are-one",
            // (the table operations over two columns united into one: the column's type is the two kinds' common
            // one, so the rule answers when the query runs)
            "table-group-key", "table-distinct", "table-partition", "table-rank-tie", "table-dense-rank-tie");
    /** A membership of one column's value in another's table: true for the rows an equality is true for, less the
     *  rows where both hold nothing ({@code x;member=y}). */
    private static final Set<String> MEMBER_PLACES = Set.of("table-in", "table-equalAny", "table-tdsContains");
    private static final Set<Integer> ALL_ROWS = Set.of(1, 2, 3, 4, 5);
    /** The exact shapes of an answer (the JSON rows a run writes): one row of one Boolean; rows of an id; rows of an
     *  id and a two-valued "same". */
    private static final Pattern ONE_BOOLEAN = Pattern.compile("\\[\\{\"(?:value|same)\":(true|false)\\}\\]");
    private static final Pattern KEPT_ROWS = Pattern.compile("\\[(?:\\{\"id\":\\d+\\}(?:,\\{\"id\":\\d+\\})*)?\\]");
    private static final Pattern KEPT_VALUES = Pattern.compile(
            "\\[\\{\"id\":\\d+,\"same\":(?:true|false)\\}(?:,\\{\"id\":\\d+,\"same\":(?:true|false)\\})*\\]");
    private static final Pattern ID_AND_SAME = Pattern.compile("\"id\":(\\d+),\"same\":(true|false)");
    private static final Pattern ID = Pattern.compile("\"id\":(\\d+)");
    private static final Pattern IDS = Pattern.compile("[\\d,]*");

    private PositionReport() {
    }

    /** One run of the matrix: a line of {@code positions.tsv} or {@code positions-store.tsv}. */
    private record Run(String comparison, String expected, String left, String right, String position,
            boolean negated, String database, String judge, String outcome, String answer) {
    }

    /** One comparison's sides and expected answer: the matrix's row. */
    private record Asked(String name, String expected, String left, String right) {
    }

    /** One database's part of a matrix: the places it cannot answer even for the simplest comparison (each with
     *  why), its count per kind, and its pin lines. */
    private record PerDatabase(Map<String, String> gaps, Map<String, Integer> counts, List<String> pinned) {
    }

    /** One matrix classified: each database's part, the report's lines, the comparisons put to the user, how many
     *  comparisons, and the pin's lines of what was asked (the places, then each comparison with its expected
     *  answer and its sides). */
    private record Classified(Map<String, PerDatabase> databases, List<String> lines, List<String> toRule,
            int comparisons, List<String> asked) {
    }

    /** The report of the run in {@code out}; the pin's lines ({@code positions-kinds.tsv}'s, header included). */
    static List<String> write(Path out) throws IOException {
        StringBuilder md = new StringBuilder("# The position matrix: one comparison asked in every place\n\n");
        Map<String, Map<String, Integer>> totals = new TreeMap<>();
        List<String> kinds = new ArrayList<>();
        kinds.add("database\tmatrix\tcomparison\twhat");
        section(md, totals, kinds, "values", "Values: literals and computed values", read(out.resolve("positions.tsv")),
                false);
        if (Files.exists(out.resolve("positions-functions.tsv"))) {
            section(md, totals, kinds, "functions", "The other comparing functions: in, contains, indexOf over two"
                    + " single values", read(out.resolve("positions-functions.tsv")), false);
        }
        if (Files.exists(out.resolve("positions-store.tsv"))) {
            section(md, totals, kinds, "store", "A store's rows: a comparison that reads the row it stands in",
                    read(out.resolve("positions-store.tsv")), true);
        }
        if (Files.exists(out.resolve("positions-tables.tsv"))) {
            section(md, totals, kinds, "tables", "Table operations: two columns compared by a join, a membership, a"
                    + " group, a distinct, a partition or a rank", read(out.resolve("positions-tables.tsv")), true);
        }
        if (Files.exists(out.resolve("positions-mapped.tsv"))) {
            section(md, totals, kinds, "mapped", "The comparisons a mapping writes: a join's and a filter's over two"
                    + " columns", read(out.resolve("positions-mapped.tsv")), true);
        }
        Files.writeString(out.resolve("positions.md"), md, StandardCharsets.UTF_8);
        // the counts, for a status line: 'right everywhere' should only rise, every other column only fall
        List<String> columns = new ArrayList<>(KINDS);
        columns.add(LEFT_OUT);
        StringBuilder counts = new StringBuilder("database\t" + String.join("\t", columns) + "\n");
        totals.forEach((d, c) -> {
            counts.append(d);
            columns.forEach(k -> counts.append('\t').append(c.getOrDefault(k, 0)));
            counts.append('\n');
        });
        Files.writeString(out.resolve("positions-counts.tsv"), counts, StandardCharsets.UTF_8);
        Files.writeString(out.resolve("positions-kinds.tsv"), String.join("\n", kinds) + "\n", StandardCharsets.UTF_8);
        System.out.println(counts);
        return kinds;
    }

    private static void section(StringBuilder md, Map<String, Map<String, Integer>> totals, List<String> kinds,
            String matrix, String title, List<Run> runs, boolean store) {
        Classified c = classify(runs, matrix, store);
        md.append("## ").append(title).append("\n\n").append(c.comparisons()).append(" comparisons, ")
                .append(runs.size()).append(" runs.\n\n");
        md.append("| database | ").append(String.join(" | ", KINDS)).append(" | places left out |\n|---|")
                .append("---|".repeat(KINDS.size() + 1)).append('\n');
        c.databases().forEach((d, of) -> {
            md.append("| ").append(d);
            KINDS.forEach(k -> md.append(" | ").append(of.counts().getOrDefault(k, 0)));
            md.append(" | ").append(of.gaps().size()).append(" |\n");
            Map<String, Integer> total = totals.computeIfAbsent(d, x -> new LinkedHashMap<>());
            KINDS.forEach(k -> total.merge(k, of.counts().getOrDefault(k, 0), Integer::sum));
            total.merge(LEFT_OUT, of.gaps().size(), Integer::sum);
        });
        md.append("\nPlaces a database cannot answer even for the simplest comparison (left out of the counts):\n");
        c.databases().forEach((d, of) -> {
            List<String> each = new ArrayList<>();
            of.gaps().forEach((p, v) -> each.add(p + " (" + v + ")"));
            md.append("- ").append(d).append(": ").append(each.isEmpty() ? "none" : String.join(", ", each)).append('\n');
        });
        if (!c.toRule().isEmpty()) {
            md.append("\nNot plain from the equality rule, for the user (any one answer counts as right):\n")
                    .append(String.join("\n", c.toRule())).append('\n');
        }
        md.append("\n### Comparisons that are not right everywhere\n\n")
                .append(c.lines().isEmpty() ? "none" : String.join("\n", c.lines())).append("\n\n");
        kinds.addAll(c.asked());
        c.databases().values().forEach(of -> kinds.addAll(of.pinned()));
    }

    private static Classified classify(List<Run> runs, String matrix, boolean store) {
        Map<Asked, Map<String, Map<String, String>>> by = new LinkedHashMap<>();
        Set<String> names = new TreeSet<>();
        Set<String> places = new LinkedHashSet<>();
        for (Run r : runs) {
            String place = r.position() + (r.judge().equals("-") ? "" : " (" + r.judge().toLowerCase(Locale.ROOT) + ")");
            by.computeIfAbsent(new Asked(r.comparison(), r.expected(), r.left(), r.right()), x -> new LinkedHashMap<>())
                    .computeIfAbsent(r.database(), x -> new LinkedHashMap<>())
                    .put(place, store ? kept(r) : value(r));
            names.add(r.database());
            places.add(place);
        }
        // a place the database cannot answer even for the first, simplest comparison is that database's own gap; such
        // places are pinned with the rest, so they cannot grow quietly
        Map<String, Map<String, String>> simplest = by.isEmpty() ? Map.of() : by.values().iterator().next();
        Map<String, PerDatabase> databases = new LinkedHashMap<>();
        for (String d : names) {
            Map<String, String> gaps = new LinkedHashMap<>();
            List<String> pinned = new ArrayList<>();
            simplest.getOrDefault(d, Map.of()).forEach((p, v) -> {
                if (!isAnswer(v, store)) {
                    gaps.put(p, v);
                    pinned.add(d + "\t" + matrix + "\t(a place left out)\t" + p + ": " + v);
                }
            });
            databases.put(d, new PerDatabase(gaps, new LinkedHashMap<>(), pinned));
        }
        List<String> lines = new ArrayList<>();
        List<String> toRule = new ArrayList<>();
        List<String> asked = new ArrayList<>();
        asked.add("*\t" + matrix + "\t(places)\t" + String.join(", ", places));
        by.forEach((a, perDb) -> {
            asked.add("*\t" + matrix + "\t" + a.name() + "\texpected " + a.expected() + ": " + a.left() + " == "
                    + a.right());
            List<String> entry = new ArrayList<>();
            databases.forEach((d, of) -> {
                Map<String, String> all = perDb.getOrDefault(d, Map.of());
                // each place's outcome and what it is against the expected answer, the left-out places apart
                Map<String, List<String>> groups = new LinkedHashMap<>();
                Set<String> verdicts = new LinkedHashSet<>();
                // the answers given, per answer the rule gives the place: two places contradict one another only
                // where the rule gives them ONE answer (a@b: a literal reads as its column's type where it is
                // written against the column and not inside a function of Any, so the two answers differ by rule)
                Map<String, Set<String>> answers = new LinkedHashMap<>();
                all.forEach((p, v) -> {
                    if (of.gaps().containsKey(p) && !isAnswer(v, store)) {
                        // left out: the database gives no answer in this place even for the simplest comparison.
                        // An ANSWER there is judged like any other (the review of slice 2, finding 3: a wrong
                        // answer in a left-out place was read by nobody)
                        return;
                    }
                    String verdict = judge(v, expectedOf(a, p), p, store);
                    verdicts.add(verdict);
                    if (isAnswer(v, store)) {
                        answers.computeIfAbsent(expectedAt(expectedOf(a, p), p), x -> new LinkedHashSet<>()).add(v);
                    }
                    groups.computeIfAbsent((v.isEmpty() ? "no row" : v) + " [" + verdict + "]", x -> new ArrayList<>())
                            .add(p);
                });
                List<String> absent = places.stream().filter(p -> !all.containsKey(p)).toList();
                String kind;
                if (!a.expected().equals("N") && answers.values().stream().anyMatch(given -> given.size() > 1)) {
                    kind = "CONTRADICTS";
                } else if (verdicts.contains("wrong")) {
                    kind = "A WRONG ANSWER SOMEWHERE";
                } else if (verdicts.contains("failed") || !absent.isEmpty()) {
                    kind = "FAILS SOMEWHERE";
                } else if (verdicts.contains("refused")) {
                    kind = verdicts.contains("right") ? "ANSWERED ONLY IN SOME PLACES" : "refused by name everywhere";
                } else {
                    kind = "right everywhere";
                }
                of.counts().merge(kind, 1, Integer::sum);
                if (kind.equals("right everywhere")) {
                    return;
                }
                of.pinned().add(d + "\t" + matrix + "\t" + a.name() + "\t" + kind);
                entry.add("  - **" + d + ": " + kind + "**");
                groups.forEach((v, ps) -> {
                    of.pinned().add(d + "\t" + matrix + "\t" + a.name() + "\t  " + v + ": " + String.join(", ", ps));
                    entry.add("    - `" + v + "`: " + (ps.size() <= 6 ? String.join(", ", ps)
                            : ps.size() + " places (" + String.join(", ", ps.subList(0, 2)) + ", ...)"));
                });
                if (!absent.isEmpty()) {
                    of.pinned().add(d + "\t" + matrix + "\t" + a.name() + "\t  never run: " + String.join(", ", absent));
                    entry.add("    - never run: " + String.join(", ", absent));
                }
            });
            String sides = "`" + a.left().replace("\\n", " ") + "` == `" + a.right().replace("\\n", " ") + "`";
            if (a.expected().equals("?")) {
                toRule.add("- **" + a.name() + "**: " + sides);
            }
            if (!entry.isEmpty()) {
                lines.add("- **" + a.name() + "** (expected `" + a.expected() + "`): " + sides);
                lines.addAll(entry);
            }
        });
        return new Classified(databases, lines, toRule, by.size(), asked);
    }

    /** The answer the rule gives {@code place} of a comparison whose expected answer is written {@code expectedOf}:
     *  {@code R} for a compile error ({@code x;generic=R} inside a function over one type variable); of {@code a@b},
     *  {@code a} where the comparison is written and {@code b} inside a function whose parameters are
     *  {@code Any}; else as written. */
    private static final java.util.Set<String> MOVED_PLACES = java.util.Set.of("lets", "reads-element",
            "contains-computed");

    private static String expectedAt(String expectedOf, String place) {
        String expected = expectedOf;
        if (expected.contains(";moved=R")) {
            // a number literal reads as the type of the value it is WRITTEN against; read through a let, a filter
            // or a computed list it is a value of its own type, and the comparison a compile error (the user,
            // 2026-11-28: "Okay to literal recommend" -- a literal read through a let stays a compile error)
            if (MOVED_PLACES.contains(place.split(" ")[0])) {
                return "R";
            }
            expected = expected.replace(";moved=R", "");
        }
        if (expected.contains(";generic=R")) {
            if (place.split(" ")[0].equals("function-generic")) {
                return "R";
            }
            expected = expected.replace(";generic=R", "");
        }
        int member = expected.indexOf(";member=");
        if (member >= 0) {
            if (MEMBER_PLACES.contains(place.split(" ")[0])) {
                return expected.substring(member + ";member=".length());
            }
            expected = expected.substring(0, member);
        }
        int at = expected.indexOf('@');
        if (at >= 0) {
            return RUN_TIME_PLACES.contains(place.split(" ")[0]) ? expected.substring(at + 1)
                    : expected.substring(0, at);
        }
        return expected;
    }

    /** {@code a}'s expected answer in {@code place}. It is the comparison's own but under {@code eq} and its assert,
     *  {@code assertEq}, which is the same TYPE and the same value, and IDENTITY for an instance (legend-pure's
     *  definition, read from its pinned sources 2026-11-29:
     *  {@code docs/records/edition-homework/step-6b/pure-equality-definitions-2026-11-29.md}; the user's rulings of
     *  that day, "Yes to all decision"): two instances of a class written apart are never {@code eq}, whatever their
     *  keys, and neither are an Integer and a Decimal, which {@code ==} compares by value. A Pair, a List or a map
     *  built apart is compared by its values in lite, as under {@code ==} (register S436). */
    private static String expectedOf(Asked a, String place) {
        String asked = place.split(" ")[0];
        if ((asked.equals("eq") || asked.equals("assertEq"))
                && (a.expected().startsWith("T") || a.expected().startsWith("F"))) {
            if ((a.left() + " " + a.right()).contains("^t::") || twoExactTypes(a.left(), a.right())) {
                return "F";
            }
        }
        return a.expected();
    }

    private static final Pattern WHOLE = Pattern.compile("-?\\d+");
    private static final Pattern DECIMAL = Pattern.compile("-?\\d+(\\.\\d+)?D");

    /** Whether the two sides, as the grid writes them, are an Integer and a Decimal that {@code eq} reads as two
     *  types: each a literal, a literal under an upcast, or a computed value of one ({@code [1]->filter(z | true)
     *  ->toOne()}) -- but for a whole-number literal against a computed Decimal, which reads as a Decimal (the
     *  literal rule). */
    private static boolean twoExactTypes(String left, String right) {
        String[] l = numberOf(left);
        String[] r = numberOf(right);
        if (l == null || r == null || l[0].equals(r[0])) {
            return false;
        }
        String[] whole = l[0].equals("Integer") ? l : r;
        String[] decimal = l[0].equals("Integer") ? r : l;
        return !(whole[1].equals("written") && decimal[1].equals("computed"));
    }

    /** {type, written or computed} of a side that is one number as the grid writes it; null for any other side. */
    private static String @com.legend.base.Nullable [] numberOf(String side) {
        String s = side.strip();
        boolean computed = s.startsWith("[") && s.endsWith("]->filter(z | true)->toOne()");
        String value = computed ? s.substring(1, s.length() - "]->filter(z | true)->toOne()".length())
                : s.replaceFirst("->cast\\(@\\w+\\)$", "");
        return WHOLE.matcher(value).matches() ? new String[] {"Integer", computed ? "computed" : "written"}
                : DECIMAL.matcher(value).matches() ? new String[] {"Decimal", computed ? "computed" : "written"} : null;
    }

    /** What one place's outcome is against the expected answer: right, wrong, refused (by name) or failed. */
    private static String judge(String v, String expectedOf, String place, boolean store) {
        boolean atRunTime = RUN_TIME_PLACES.contains(place.split(" ")[0]);
        String expected = expectedAt(expectedOf, place);
        if (expected.equals("R")) {
            // a compile error inside a function over one type variable whose call gives it two types (two tables
            // of two column lists: the type variable has no one type, the type-checker's own error)
            return v.equals("refused ModelException") || v.equals("refused TypeInferenceException") ? "right"
                    : isAnswer(v, store) ? "wrong" : "failed";
        }
        if (expected.equals("C")) {
            // a compile error wherever it stands (an ordering of two kinds that have no order between them)
            return v.equals("refused ModelException") || v.equals("refused TypeInferenceException") ? "right"
                    : isAnswer(v, store) ? "wrong" : "failed";
        }
        if (expected.equals("E")) {
            // a side raises when the query runs, and so must the comparison, wherever it stands: an answer, or a
            // refusal when the query is planned, hides the error
            return v.equals("error DataError") ? "right" : isAnswer(v, store) ? "wrong" : "failed";
        }
        if (expected.equals("N")) {
            if (atRunTime) {
                // (a refusal by name is a refusal there too: two kinds in one list under isDistinct)
                return v.equals(store ? "" : "F") ? "right" : isAnswer(v, store) ? "wrong"
                        : BY_NAME.contains(v) ? "refused" : "failed";
            }
            return v.equals("refused ModelException") ? "right" : isAnswer(v, store) ? "wrong" : "failed";
        }
        if (isAnswer(v, store)) {
            return expected.equals("?") || v.equals(expected) ? "right" : "wrong";
        }
        return BY_NAME.contains(v) ? "refused" : "failed";
    }

    private static boolean isAnswer(String v, boolean store) {
        return store ? IDS.matcher(v).matches() : v.equals("T") || v.equals("F");
    }

    /** A short name of why a run gave no answer. */
    private static String noAnswer(Run run) {
        if (run.outcome().equals("UNJUDGED")) {
            return "unjudged";
        }
        if (run.outcome().equals("TIMEOUT")) {
            return "timeout";   // (its limit is the run's setting, no part of the outcome)
        }
        String name = run.answer().split(":", 2)[0].strip();
        return run.outcome().toLowerCase(Locale.ROOT) + " " + (name.isEmpty() ? run.outcome() : name);
    }

    /** One outcome of the value matrix as {@code T}, {@code F}, or a short name of why there is no answer. An answer
     *  is read only in the exact shape its place gives -- one row holding one Boolean; for a table's filter, the
     *  one-row table kept or no row -- and anything else is {@code other answer} (the review of slice 2, finding 6:
     *  read by what the text contained, two rows or a text 'true' would have passed). */
    private static String value(Run run) {
        boolean v;
        switch (run.outcome()) {
            case "PASS" -> v = true;
            case "FAIL" -> v = false;
            case "ANSWER" -> {
                if (run.position().equals("table-filter")) {
                    if (!run.answer().equals("[]") && !run.answer().equals("[{\"id\":1}]")) {
                        return "other answer";
                    }
                    v = !run.answer().equals("[]");
                } else {
                    Matcher one = ONE_BOOLEAN.matcher(run.answer());
                    if (!one.matches()) {
                        return "other answer";
                    }
                    v = one.group(1).equals("true");
                }
            }
            default -> {
                return noAnswer(run);
            }
        }
        return v != run.negated() ? "T" : "F";
    }

    /** One outcome of the store matrix as the ids of the rows the comparison is true for ({@code 1,5}; empty for
     *  none), or a short name of why there is no answer. Read only in the exact shape its place gives: for a filter,
     *  rows of an id, no id twice; for a kept value, each of the five rows once with its Boolean. A kept value that
     *  is neither true nor false (a NULL) is no answer: the rule's comparison is two-valued. */
    private static String kept(Run run) {
        if (!run.outcome().equals("ANSWER")) {
            return noAnswer(run);
        }
        boolean valued = run.position().startsWith("value");
        if (!(valued ? KEPT_VALUES : KEPT_ROWS).matcher(run.answer()).matches()) {
            return "other answer";
        }
        Set<Integer> ids = new TreeSet<>();
        Set<Integer> seen = new TreeSet<>();
        Matcher m = (valued ? ID_AND_SAME : ID).matcher(run.answer());
        while (m.find()) {
            Integer id = Integer.valueOf(m.group(1));
            if (!seen.add(id) || !ALL_ROWS.contains(id)) {
                return "other answer";   // a row twice, or a row the store does not hold
            }
            if (!valued || m.group(2).equals("true")) {
                ids.add(id);
            }
        }
        if (valued && !seen.equals(ALL_ROWS)) {
            return "other answer";
        }
        if (run.negated()) {
            Set<Integer> rest = new TreeSet<>(ALL_ROWS);
            rest.removeAll(ids);
            ids = rest;
        }
        return String.join(",", ids.stream().map(String::valueOf).toList());
    }

    private static List<Run> read(Path path) throws IOException {
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        List<String> header = List.of(lines.get(0).split("\t", -1));
        List<Run> runs = new ArrayList<>();
        for (String line : lines.subList(1, lines.size())) {
            String[] cells = line.split("\t", -1);
            runs.add(new Run(cell(header, cells, "comparison"), cell(header, cells, "expected"),
                    cell(header, cells, "left"), cell(header, cells, "right"), cell(header, cells, "position"),
                    cell(header, cells, "negated").equals("true"), cell(header, cells, "database"),
                    header.contains("judge") ? cell(header, cells, "judge") : "-", cell(header, cells, "outcome"),
                    cell(header, cells, "answer")));
        }
        return runs;
    }

    private static String cell(List<String> header, String[] cells, String column) {
        int at = header.indexOf(column);
        if (at < 0 || at >= cells.length) {
            throw new IllegalStateException("no column " + column + " in a line of " + cells.length + " cells");
        }
        return cells[at];
    }
}
