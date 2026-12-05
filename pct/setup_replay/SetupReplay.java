// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.SqlDdl;
import com.legend.sql.SqlDml;
import com.legend.sql.dialect.SqlDialect;
import com.legend.testbackend.TestBackends;

import java.io.PrintWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * A MEASUREMENT, NOT PRODUCT CODE (the setup-SQL build, 2026-12-05, part 4; docs/records/build-setup-sql-2026-12-05):
 * the relational corpus's captured setup statements replayed, in capture order, on a database as the build's test
 * planner writes them ({@link ForeignSql}: as written where the text is the database's own, read and written by its
 * dialect where it is H2's, refused by name otherwise), in lockstep with H2 (lite's, on legend-engine's settings)
 * running the original text. The product's own DDL and rows the capture holds in H2's spelling are written by the
 * database's dialect from the same tree. After EVERY test's statements -- whether or not some failed -- every table
 * they made, filled or emptied is read on both sides and compared by typed value ("handled" means "stored the same",
 * the spike audit's M3). Lives in the test planner's package to reach {@link ForeignSql}; never on a product road.
 *
 * <p>{@code setup_replay <capture.tsv> <out dir> <database> [max tests]}
 */
public final class SetupReplay {

    private SetupReplay() {
    }

    record Line(String test, String site, String writtenFor, String sql) {
    }

    enum Outcome { OK, OK_REF_FAILED, REFUSED, FAILED }

    private static final Map<String, SqlDdl.CreateTable> DECLS = new LinkedHashMap<>();
    private static final Map<String, String> WRITTEN_NAME = new LinkedHashMap<>();
    private static final Set<String> NOW_FILLED = new LinkedHashSet<>();

    public static void main(String[] args) throws Exception {
        Path capture = Path.of(args[0]);
        Path out = Path.of(args[1]);
        DatabaseType type = DatabaseType.valueOf(args[2]);
        com.legend.executionplan.DatabaseType planType = com.legend.executionplan.DatabaseType.valueOf(type.name());
        int maxTests = args.length > 3 ? Integer.parseInt(args[3]) : Integer.MAX_VALUE;
        // the meaning the capture's statements are read under: the corpus is legend-engine's code, whose executeInDb is
        // its own (ruling 7); -Dreplay.meaning=EVERY_DIGIT reads them as lite's and legend-pure's
        ForeignSql.Meaning meaning = ForeignSql.Meaning.valueOf(
                System.getProperty("replay.meaning", ForeignSql.Meaning.AS_THE_DATABASE_HOLDS.name()));
        Files.createDirectories(out);
        Map<String, List<Line>> byTest = new LinkedHashMap<>();
        for (String l : Files.readAllLines(capture, StandardCharsets.UTF_8)) {
            String[] p = l.split("\t", 4);
            if (p.length == 4) {
                byTest.computeIfAbsent(p[0], k -> new ArrayList<>()).add(new Line(p[0], p[1], p[2], unescape(p[3])));
            }
        }
        SqlDialect dialect = com.legend.database.Databases.dialect(type);
        long t0 = System.nanoTime();
        Connection ref = TestBackends.of(DatabaseType.H2).open(com.legend.edge.PureText.EDGE_CONNECTION);
        Connection db = type == DatabaseType.H2 ? TestBackends.of(DatabaseType.H2).open(
                com.legend.edge.PureText.EDGE_CONNECTION) : TestBackends.of(type).open();
        List<String> session = new ArrayList<>(dialect.sessionSetup());
        session.addAll(TestBackends.of(type).sessionSetUp());
        for (String s : session) {
            try (Statement st = db.createStatement()) {
                st.execute(s);
            }
        }
        Map<String, Outcome> outcome = new LinkedHashMap<>();
        Map<String, String> why = new LinkedHashMap<>();
        Map<String, String> written = new LinkedHashMap<>();
        Map<String, Integer> kinds = new TreeMap<>();
        Map<String, String> kindExample = new LinkedHashMap<>();
        Map<String, Integer> tableVerdicts = new TreeMap<>();
        List<String> testRows = new ArrayList<>();
        List<String> tableRows = new ArrayList<>();
        int sends = 0;
        int refused = 0;
        int failed = 0;
        int refFailed = 0;
        int productFailed = 0;
        int tests = 0;
        int testsClean = 0;
        int testsSetupOk = 0;
        for (Map.Entry<String, List<Line>> e : byTest.entrySet()) {
            if (tests >= maxTests) {
                break;
            }
            tests++;
            String firstFailure = null;
            Set<String> touched = new LinkedHashSet<>();
            ForeignSql.Body body = new ForeignSql.Body(planType, dialect);
            for (Line l : e.getValue()) {
                boolean product = l.site().startsWith("product");
                boolean refOk = execute(ref, l.sql());
                if (!refOk && !product) {
                    refFailed++;
                }
                Object tree = null;
                try {
                    tree = switch (SetupTextReader.read(l.sql())) {
                        case SetupTextReader.Read.Ddl(SqlDdl d) -> d;
                        case SetupTextReader.Read.Insert(SqlDml.InsertValues v) -> v;
                        case SetupTextReader.Read.Delete(SqlDml.DeleteAll d) -> d;
                    };
                } catch (RuntimeException unread) {
                    // a statement the reader does not read touches no table this replay can name
                }
                touch(tree, l.sql(), touched);
                String text;
                Outcome o;
                String reason = "";
                try {
                    if (product) {
                        if (tree == null) {
                            throw new IllegalStateException("the product's own statement, unread by the replay");
                        }
                        text = tree instanceof SqlDdl d ? dialect.render(d) : dialect.render((SqlDml) tree);
                    } else {
                        text = body.sent(l.sql(), l.writtenFor(), meaning);
                    }
                } catch (RuntimeException r) {
                    text = null;
                    reason = kindOf(r.getMessage());
                }
                if (text == null) {
                    o = Outcome.REFUSED;
                } else {
                    if (!product) {
                        sends++;
                        written.putIfAbsent(l.sql(), text);
                    }
                    String err = executeOrError(db, text);
                    if (err == null) {
                        o = refOk ? Outcome.OK : Outcome.OK_REF_FAILED;
                        remember(tree, text);
                    } else {
                        o = Outcome.FAILED;
                        reason = (refOk ? "" : "[H2 failed too] ") + kindOf(err);
                    }
                }
                if (product) {
                    if (o == Outcome.FAILED || o == Outcome.REFUSED) {
                        productFailed++;
                        kinds.merge("[product] " + reason, 1, Integer::sum);
                        kindExample.putIfAbsent("[product] " + reason, l.sql());
                    }
                    continue;
                }
                if (o == Outcome.REFUSED) {
                    refused++;
                } else if (o == Outcome.FAILED) {
                    failed++;
                }
                if (o == Outcome.REFUSED || o == Outcome.FAILED) {
                    String k = (o == Outcome.REFUSED ? "refused: " : "failed: ") + reason;
                    kinds.merge(k, 1, Integer::sum);
                    kindExample.putIfAbsent(k, l.sql() + "\n    written: " + (text == null ? "(nothing sent)" : text));
                    if (firstFailure == null && (refOk || o == Outcome.REFUSED)) {
                        firstFailure = k;
                    }
                }
                // the worst outcome a distinct statement had, any send
                Outcome before = outcome.get(l.sql());
                if (before == null || o.ordinal() > before.ordinal()) {
                    outcome.put(l.sql(), o);
                    why.put(l.sql(), reason);
                }
            }
            // every table the test touched, whatever failed
            List<String> diffs = new ArrayList<>();
            for (String key : touched) {
                String verdict = compare(ref, db, dialect, key);
                tableVerdicts.merge(verdict.split(":", 2)[0], 1, Integer::sum);
                tableRows.add(e.getKey() + "\t" + key + "\t" + verdict);
                if (!verdict.equals("equal") && !verdict.equals("gone on both")) {
                    diffs.add(key + ": " + verdict);
                }
            }
            boolean setupOk = firstFailure == null;
            if (setupOk) {
                testsSetupOk++;
            }
            if (setupOk && diffs.isEmpty()) {
                testsClean++;
            }
            testRows.add(e.getKey() + "\t" + (setupOk && diffs.isEmpty() ? "ok" : !setupOk ? "setup-failed\t"
                    + firstFailure + (diffs.isEmpty() ? "" : "\t" + String.join(" | ", diffs))
                    : "rows-differ\t" + String.join(" | ", diffs)));
        }
        long ms = (System.nanoTime() - t0) / 1_000_000;
        Map<Outcome, Integer> distinct = new TreeMap<>();
        outcome.values().forEach(o -> distinct.merge(o, 1, Integer::sum));
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("summary.txt")))) {
            w.printf(Locale.ROOT, "database %s, the build's test planner (ForeignSql)%n", type);
            w.printf(Locale.ROOT, "tests %d: setup ran clean %d, and every touched table stored as H2 stores it %d%n",
                    tests, testsSetupOk, testsClean);
            w.printf(Locale.ROOT, "raw sends %d: refused by name %d, failed %d (H2 failed %d)%n", sends + refused,
                    refused, failed, refFailed);
            w.printf(Locale.ROOT, "distinct raw statements %d (worst outcome over every send): %s%n", outcome.size(),
                    distinct);
            w.printf(Locale.ROOT, "the product's own statements refused or failed: %d%n", productFailed);
            w.printf(Locale.ROOT, "tables compared (per test): %s%n", tableVerdicts);
            w.printf(Locale.ROOT, "elapsed %d ms%n", ms);
            // what this comparison cannot see (the audit of the setup-SQL build, its S7): named in every summary
            w.printf(Locale.ROOT, "blind spots: a table a now() call filled (%s) is compared by its row count alone;"
                    + " a REAL is compared as a Java float (its floatValue), so two databases' REALs that differ past"
                    + " a float's digits read as equal%n%n", String.join(", ", NOW_FILLED));
            w.println("refusals and failures by kind (count of sends):");
            kinds.entrySet().stream().sorted((a, b) -> b.getValue() - a.getValue())
                    .forEach(f -> w.printf(Locale.ROOT, "%6d  %s%n        e.g. %s%n", f.getValue(), f.getKey(),
                            kindExample.get(f.getKey()).replace("\n", "\n        ")));
        }
        Files.write(out.resolve("tests.tsv"), testRows);
        Files.write(out.resolve("tables.tsv"), tableRows);
        List<String> st = new ArrayList<>();
        outcome.forEach((k, v) -> st.add(v + "\t" + why.get(k) + "\t" + escape(k) + "\t"
                + escape(written.getOrDefault(k, ""))));
        Files.write(out.resolve("statements.tsv"), st);
        System.out.println(Files.readString(out.resolve("summary.txt")).lines().limit(8)
                .reduce("", (a, b) -> a + b + "\n"));
        System.exit(0);
    }

    private static boolean execute(Connection c, String sql) {
        return executeOrError(c, sql) == null;
    }

    private static String executeOrError(Connection c, String sql) {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
            return null;
        } catch (Exception ex) {
            return String.valueOf(ex.getMessage());
        }
    }

    /** The tables {@code tree} makes, fills or empties, by H2's identity of their names. */
    private static void touch(Object tree, String sql, Set<String> touched) {
        switch (tree) {
            case SqlDdl.CreateTable ct -> {
                String k = key(ct.schema(), ct.table(), ct.quoting().table());
                DECLS.put(k, ct);
                NOW_FILLED.remove(k);
                touched.add(k);
            }
            case SqlDml.InsertValues iv -> {
                String k = key(iv.schema(), iv.table(), iv.quoting().table());
                touched.add(k);
                if (sql.toUpperCase(Locale.ROOT).contains("CURRENT_TIMESTAMP")) {
                    NOW_FILLED.add(k);
                }
            }
            case SqlDml.DeleteAll d -> touched.add(key(d.schema(), d.table(), d.quoting().table()));
            case null, default -> {
            }
        }
    }

    /** The name a CREATE wrote its table under, on this database (SQLite writes schema.table as one name). */
    private static void remember(Object tree, String text) {
        if (tree instanceof SqlDdl.CreateTable made) {
            java.util.regex.Matcher m = java.util.regex.Pattern.compile(
                    "(?is)^\\s*create\\s+(?:temporary\\s+)?table\\s+(?:if\\s+not\\s+exists\\s+)?(.+?)\\s*\\(")
                    .matcher(text);
            if (m.find()) {
                WRITTEN_NAME.put(key(made.schema(), made.table(), made.quoting().table()), m.group(1).trim());
            }
        }
    }

    private static String key(String schema, String table, boolean quoted) {
        String t = quoted ? "\"" + table + "\"" : table.toUpperCase(Locale.ROOT);
        return (schema == null || schema.isEmpty() ? "" : schema.toUpperCase(Locale.ROOT) + ".") + t;
    }

    static String kindOf(String m) {
        if (m == null) {
            return "null";
        }
        String s = m.split("\n")[0];
        s = s.replaceAll("'[^']*'", "'…'").replaceAll("\"[^\"]*\"", "\"…\"").replaceAll("\\(queryId=.*", "")
                .replaceAll("[0-9a-f]{8}-[0-9a-f-]{27}", "UUID").replaceAll("\\d+", "N");
        return s.length() > 160 ? s.substring(0, 160) : s;
    }

    /** One table on both sides: "equal", "gone on both", "missing here", "gone on H2", "now-filled, N rows", or
     *  "differs: ..." with the rows only one side holds. */
    private static String compare(Connection ref, Connection db, SqlDialect dialect, String key) {
        SqlDdl.CreateTable decl = DECLS.get(key);
        if (decl == null) {
            return "no declaration seen";
        }
        String refName = (decl.schema() == null ? "" : (decl.quoting().schema() ? "\"" + decl.schema() + "\""
                : decl.schema()) + ".") + (decl.quoting().table() ? "\"" + decl.table() + "\"" : decl.table());
        String dbName = WRITTEN_NAME.getOrDefault(key, (decl.schema() == null ? ""
                : dialect.storedName(decl.schema(), decl.quoting().schema()) + ".")
                + dialect.storedName(decl.table(), decl.quoting().table()));
        List<String> a;
        List<String> b;
        try {
            a = rows(ref, "SELECT * FROM " + refName, decl);
        } catch (Exception gone) {
            a = null;
        }
        try {
            b = rows(db, "SELECT * FROM " + dbName, decl);
        } catch (Exception gone) {
            b = null;
        }
        if (a == null && b == null) {
            return "gone on both";
        }
        if (a == null) {
            return "gone on H2, still here";
        }
        if (b == null) {
            return "missing here";
        }
        if (NOW_FILLED.contains(key)) {
            return a.size() == b.size() ? "equal" : "differs: now-filled, " + a.size() + " vs " + b.size() + " rows";
        }
        if (a.equals(b)) {
            return "equal";
        }
        List<String> onlyA = new ArrayList<>(a);
        b.forEach(onlyA::remove);
        List<String> onlyB = new ArrayList<>(b);
        a.forEach(onlyB::remove);
        return "differs: " + a.size() + " vs " + b.size() + " rows; H2 only " + head(onlyA) + "; here only "
                + head(onlyB);
    }

    private static String head(List<String> l) {
        return l.isEmpty() ? "[]" : l.subList(0, Math.min(2, l.size())).toString();
    }

    private static List<String> rows(Connection c, String sql, SqlDdl.CreateTable decl) throws Exception {
        List<String> out = new ArrayList<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                StringBuilder row = new StringBuilder();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    SqlDdl.ColumnType t = i <= decl.columns().size() ? decl.columns().get(i - 1).type() : null;
                    row.append(i == 1 ? "" : ", ").append(typed(rs, i, t));
                }
                out.add(row.toString());
            }
        }
        out.sort(null);
        return out;
    }

    /** A cell as its declared column type means it: a number by its value, a bit a boolean, a date and a date-time by
     *  their whole ISO value (a date's time of day kept, where a database stored one), text exactly. */
    private static String typed(ResultSet rs, int i, SqlDdl.ColumnType t) throws Exception {
        Object o = rs.getObject(i);
        if (o == null) {
            return "null";
        }
        if (t instanceof SqlDdl.ColumnType.Plain p) {
            switch (p.kind()) {
                case BIGINT, SMALLINT, TINYINT, INTEGER -> {
                    return "i:" + number(o);
                }
                case FLOAT, DOUBLE -> {
                    return "f:" + (o instanceof Number n ? n.doubleValue() : Double.parseDouble(o.toString()));
                }
                case REAL -> {
                    return "f:" + (o instanceof Number n ? n.floatValue() : Float.parseFloat(o.toString()));
                }
                case BIT -> {
                    String s = o.toString().toLowerCase(Locale.ROOT);
                    return "b:" + (s.equals("true") || s.equals("1") || s.equals("t"));
                }
                case DATE -> {
                    String iso = iso(o);
                    return "d:" + (iso.endsWith("T00:00") || iso.endsWith("T00:00:00") ? iso.substring(0, 10) : iso);
                }
                case TIMESTAMP, TIMESTAMP_NS -> {
                    return "t:" + normTs(iso(o));
                }
                default -> {
                    return "s:" + o;
                }
            }
        }
        if (t instanceof SqlDdl.ColumnType.Scaled) {
            return "n:" + number(o);
        }
        if (t instanceof SqlDdl.ColumnType.Sized z && z.kind().equalsIgnoreCase("CHAR")) {
            return "s:" + o.toString().stripTrailing();
        }
        return "s:" + o;
    }

    private static String number(Object o) {
        return new BigDecimal(o.toString()).stripTrailingZeros().toPlainString();
    }

    private static String iso(Object o) {
        if (o instanceof java.sql.Timestamp ts) {
            return ts.toLocalDateTime().toString();
        }
        if (o instanceof java.sql.Date d) {
            return d.toLocalDate().toString();
        }
        if (o instanceof java.time.OffsetDateTime odt) {
            return odt.toLocalDateTime().toString();
        }
        return o.toString().replace(' ', 'T');
    }

    private static String normTs(String s) {
        String t = s.replace(' ', 'T');
        if (t.length() == 16) {
            t = t + ":00";
        }
        int dot = t.indexOf('.');
        if (dot >= 0) {
            String frac = t.substring(dot + 1).replaceAll("0+$", "");
            t = t.substring(0, dot) + (frac.isEmpty() ? "" : "." + frac);
        }
        return t;
    }

    private static String unescape(String s) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' && i + 1 < s.length()) {
                char d = s.charAt(++i);
                b.append(switch (d) {
                    case 'n' -> '\n';
                    case 'r' -> '\r';
                    case 't' -> '\t';
                    default -> d;
                });
            } else {
                b.append(c);
            }
        }
        return b.substring(0);
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\n", "\\n").replace("\t", "\\t");
    }
}
