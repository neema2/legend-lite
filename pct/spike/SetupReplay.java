// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package spike;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.SqlDdl;
import com.legend.sql.SqlDml;
import com.legend.sql.dialect.H2Reader;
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
 * SPIKE ONLY (claude/spike-setup-sql-f4703r; never lands): the corpus's captured setup statements replayed on a
 * database, in capture order, written by design A (the harness's adaptation of H2 text, which build 8 moved unchanged
 * into the product's DuckDB and Postgres; every other database as written) or design B (the statement read into the
 * product's DDL/DML tree, H2Reader, and written by the database's own dialect), in lockstep with H2 running the
 * original text on legend-engine's settings. After each test's statements, every table they made or filled is read
 * on both sides and compared by typed value (each cell read as its declared column type means it).
 *
 * <p>{@code setup_replay <capture.tsv> <out dir> <database> <A|B|B-H2> [max tests]}
 */
public final class SetupReplay {

    record Line(String test, String site, String writtenFor, String sql) {
    }

    public static void main(String[] args) throws Exception {
        Path capture = Path.of(args[0]);
        Path out = Path.of(args[1]);
        DatabaseType type = DatabaseType.valueOf(args[2]);
        String design = args[3];
        int maxTests = args.length > 4 ? Integer.parseInt(args[4]) : Integer.MAX_VALUE;
        Files.createDirectories(out);
        List<Line> lines = new ArrayList<>();
        for (String l : Files.readAllLines(capture, StandardCharsets.UTF_8)) {
            String[] p = l.split("\t", 4);
            if (p.length < 4) {
                continue;
            }
            lines.add(new Line(p[0], p[1], p[2], unescape(p[3])));
        }
        // the tests in capture order, each its statements (a test's lines need not be contiguous: kept in order)
        Map<String, List<Line>> byTest = new LinkedHashMap<>();
        for (Line l : lines) {
            byTest.computeIfAbsent(l.test(), k -> new ArrayList<>()).add(l);
        }
        SqlDialect dialect = com.legend.database.Databases.dialect(type);
        SqlDialect harness = com.legend.compat.HarnessText.HARNESS_CONNECTION.dialect(type);
        long t0 = System.nanoTime();
        Connection ref = TestBackends.of(DatabaseType.H2).open(com.legend.edge.PureText.EDGE_CONNECTION);
        Connection db = type == DatabaseType.H2 ? TestBackends.of(DatabaseType.H2).open(
                com.legend.edge.PureText.EDGE_CONNECTION) : TestBackends.of(type).open();
        for (String s : TestBackends.of(type).sessionSetUp()) {
            try (Statement st = db.createStatement()) {
                st.execute(s);
            }
        }
        // per distinct statement: its outcome on this database (first seen wins), and the errors by kind
        Map<String, String> stmtOutcome = new LinkedHashMap<>();
        Map<String, String> stmtWritten = new LinkedHashMap<>();
        Map<String, Integer> failureKinds = new TreeMap<>();
        Map<String, String> failureExample = new LinkedHashMap<>();
        List<String> testRows = new ArrayList<>();
        int testsOk = 0;
        int testsRan = 0;
        int sent = 0;
        int sentFailed = 0;
        int refFailed = 0;
        int unreadSent = 0;
        for (Map.Entry<String, List<Line>> e : byTest.entrySet()) {
            if (testsRan >= maxTests) {
                break;
            }
            testsRan++;
            boolean ok = true;
            String firstFailure = "";
            Map<String, SqlDdl.CreateTable> touched = new LinkedHashMap<>();
            for (Line l : e.getValue()) {
                String sql = l.sql();
                boolean h2Text = "H2".equals(l.writtenFor());
                // the reference: H2 runs the text as written
                boolean refOk = true;
                try (Statement st = ref.createStatement()) {
                    st.execute(sql);
                } catch (Exception ex) {
                    refOk = false;
                    if (!l.site().startsWith("product")) {
                        refFailed++;
                    }
                }
                Object tree = null;
                String readError = null;
                try {
                    tree = H2Reader.read(sql);
                } catch (H2Reader.Unread u) {
                    readError = u.getMessage();
                } catch (RuntimeException u) {
                    readError = "reader: " + u;
                }
                if (tree instanceof SqlDdl.CreateTable ct) {
                    touched.put(key(ct.schema(), ct.table(), ct.quoting().table()), ct);
                } else if (tree instanceof SqlDml.InsertValues iv) {
                    touched.putIfAbsent(key(iv.schema(), iv.table(), iv.quoting().table()), null);
                }
                String written;
                String kind;
                try {
                    if (l.site().startsWith("product")) {
                        // the product's own DDL and rows (both designs): its tree written by this database's dialect,
                        // read back from the H2 text the capture holds
                        if (tree == null) {
                            throw new IllegalStateException("PRODUCT-UNREAD: " + readError);
                        }
                        written = type == DatabaseType.H2 && design.equals("A") ? sql
                                : tree instanceof SqlDdl d ? dialect.render(d) : dialect.render((SqlDml) tree);
                    } else if (!h2Text) {
                        written = sql;
                    } else if (design.equals("A")) {
                        written = harness.raw(sql, l.writtenFor());
                    } else if (design.equals("B") && type == DatabaseType.H2) {
                        written = sql; // text written for H2 on H2: as written
                    } else if (design.equals("B") || design.equals("B-H2")) {
                        if (tree == null) {
                            unreadSent++;
                            throw new IllegalStateException("UNREAD: " + readError);
                        }
                        written = tree instanceof SqlDdl d ? dialect.render(d) : dialect.render((SqlDml) tree);
                    } else {
                        throw new IllegalArgumentException(design);
                    }
                } catch (RuntimeException ex) {
                    String k = (l.site().startsWith("product") ? "[product] " : "") + "write: " + kindOf(ex.getMessage());
                    if (!l.site().startsWith("product")) {
                        record(stmtOutcome, sql, k);
                    }
                    failureKinds.merge(k, 1, Integer::sum);
                    failureExample.putIfAbsent(k, sql + "\n    -> " + ex.getMessage());
                    if (ok) {
                        firstFailure = k;
                    }
                    ok = false;
                    continue;
                }
                boolean product = l.site().startsWith("product");
                if (!product) {
                    stmtWritten.putIfAbsent(sql, written);
                    sent++;
                }
                try {
                    for (String one : com.legend.sql.RawSql.splitStatements(written)) {
                        try (Statement st = db.createStatement()) {
                            st.execute(one);
                        }
                    }
                    if (!product) {
                        record(stmtOutcome, sql, refOk ? "ok" : "ok(ref failed)");
                    }
                } catch (Exception ex) {
                    if (!product) {
                        sentFailed++;
                    }
                    String k = (product ? "[product] " : "") + (refOk ? "" : "[ref failed too] ")
                            + kindOf(String.valueOf(ex.getMessage()));
                    if (!product) {
                        record(stmtOutcome, sql, "fail: " + k);
                    }
                    failureKinds.merge(k, 1, Integer::sum);
                    failureExample.putIfAbsent(k, sql + "\n    written: " + written + "\n    -> " + ex.getMessage());
                    if (refOk) {
                        if (ok) {
                            firstFailure = k;
                        }
                        ok = false;
                    }
                }
            }
            // the tables this test made or filled, compared by typed value
            List<String> diffs = new ArrayList<>();
            if (ok) {
                for (Map.Entry<String, SqlDdl.CreateTable> t : touched.entrySet()) {
                    String d = compare(ref, db, dialect, t.getKey(), t.getValue(), touchedDecl(t.getKey(), t.getValue()));
                    if (d != null) {
                        diffs.add(d);
                    }
                }
            }
            boolean testOk = ok && diffs.isEmpty();
            if (testOk) {
                testsOk++;
            }
            testRows.add(e.getKey() + "\t" + (testOk ? "ok" : !ok ? "setup-failed\t" + firstFailure
                    : "rows-differ\t" + String.join(" | ", diffs)));
        }
        long ms = (System.nanoTime() - t0) / 1_000_000;
        int distinct = stmtOutcome.size();
        long distinctOk = stmtOutcome.values().stream().filter(v -> v.startsWith("ok")).count();
        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("summary.txt")))) {
            w.printf(Locale.ROOT, "database %s design %s%n", type, design);
            w.printf(Locale.ROOT, "tests %d, setup ok and tables equal %d%n", testsRan, testsOk);
            w.printf(Locale.ROOT, "statements sent %d, failed %d (reference H2 failed %d), unread by B %d%n", sent, sentFailed,
                    refFailed, unreadSent);
            w.printf(Locale.ROOT, "distinct statements %d, ok %d%n", distinct, distinctOk);
            w.printf(Locale.ROOT, "elapsed %d ms%n", ms);
            w.println();
            w.println("failures by kind (count of sends):");
            failureKinds.entrySet().stream().sorted((a, b) -> b.getValue() - a.getValue())
                    .forEach(f -> w.printf(Locale.ROOT, "%6d  %s%n        e.g. %s%n", f.getValue(), f.getKey(),
                            failureExample.get(f.getKey()).replace("\n", "\n        ")));
        }
        Files.write(out.resolve("tests.tsv"), testRows);
        List<String> st = new ArrayList<>();
        stmtOutcome.forEach((k, v) -> st.add(v + "\t" + escape(k) + "\t" + escape(stmtWritten.getOrDefault(k, ""))));
        Files.write(out.resolve("statements.tsv"), st);
        System.out.println(Files.readString(out.resolve("summary.txt")));
        System.exit(0);
    }

    private static final Map<String, SqlDdl.CreateTable> DECLS = new LinkedHashMap<>();

    /** The table's last declaration seen (a CREATE earlier in the capture), for an insert into it. */
    private static SqlDdl.CreateTable touchedDecl(String key, SqlDdl.CreateTable ct) {
        if (ct != null) {
            DECLS.put(key, ct);
            return ct;
        }
        return DECLS.get(key);
    }

    private static void record(Map<String, String> outcome, String sql, String v) {
        outcome.merge(sql, v, (old, nu) -> old.startsWith("ok") ? old : old);
    }

    private static String key(String schema, String table, boolean quoted) {
        String t = quoted ? "\"" + table + "\"" : table.toUpperCase(Locale.ROOT);
        return (schema == null || schema.isEmpty() ? "" : schema.toUpperCase(Locale.ROOT) + ".") + t;
    }

    /** A failure's message reduced to its kind: names, numbers and quoted text taken out. */
    static String kindOf(String m) {
        if (m == null) {
            return "null";
        }
        String s = m.split("\n")[0];
        s = s.replaceAll("'[^']*'", "'…'").replaceAll("\"[^\"]*\"", "\"…\"").replaceAll("\\d+", "N");
        return s.length() > 160 ? s.substring(0, 160) : s;
    }

    /** The table on both sides, its rows as typed values (each cell as its declared type means it), as multisets. */
    private static String compare(Connection ref, Connection db, SqlDialect dialect, String key,
            SqlDdl.CreateTable ignored, SqlDdl.CreateTable decl) {
        if (decl == null) {
            return null; // a table made by the product's own DDL (not a raw statement): not this spike's
        }
        String refName = (decl.schema() == null ? "" : (decl.quoting().schema() ? "\"" + decl.schema() + "\""
                : decl.schema()) + ".") + (decl.quoting().table() ? "\"" + decl.table() + "\"" : decl.table());
        String dbName = (decl.schema() == null ? "" : dialect.storedName(decl.schema(), decl.quoting().schema()) + ".")
                + dialect.storedName(decl.table(), decl.quoting().table());
        try {
            List<String> a = rows(ref, "SELECT * FROM " + refName, decl);
            List<String> b = rows(db, "SELECT * FROM " + dbName, decl);
            if (a.equals(b)) {
                return null;
            }
            List<String> onlyA = new ArrayList<>(a);
            b.forEach(onlyA::remove);
            List<String> onlyB = new ArrayList<>(b);
            a.forEach(onlyB::remove);
            return key + ": " + a.size() + " vs " + b.size() + " rows; H2 only " + head(onlyA) + "; here only "
                    + head(onlyB);
        } catch (Exception ex) {
            return key + ": read failed: " + kindOf(String.valueOf(ex.getMessage()));
        }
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

    /** One cell as its declared column type means it: an integer's, a float's and a decimal's value by number, a bit
     *  a boolean, a date and a date-time by their ISO value, text its text. */
    private static String typed(ResultSet rs, int i, SqlDdl.ColumnType t) throws Exception {
        Object o = rs.getObject(i);
        if (o == null) {
            return "null";
        }
        if (t instanceof SqlDdl.ColumnType.Plain p) {
            switch (p.kind()) {
                case BIGINT, SMALLINT, TINYINT, INTEGER -> {
                    return "i:" + new BigDecimal(o.toString()).stripTrailingZeros().toPlainString();
                }
                case FLOAT, DOUBLE, REAL -> {
                    double d = o instanceof Number n ? n.doubleValue() : Double.parseDouble(o.toString());
                    if (p.kind() == SqlDdl.ColumnType.Kind.REAL) {
                        return "f:" + (float) d;
                    }
                    return "f:" + d;
                }
                case BIT -> {
                    String s = o.toString().toLowerCase(Locale.ROOT);
                    return "b:" + (s.equals("true") || s.equals("1") || s.equals("t"));
                }
                case DATE -> {
                    return "d:" + iso(o).substring(0, Math.min(10, iso(o).length()));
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
            return "n:" + new BigDecimal(o.toString()).stripTrailingZeros().toPlainString();
        }
        if (t instanceof SqlDdl.ColumnType.Sized z && z.kind().equalsIgnoreCase("CHAR")) {
            return "s:" + o.toString().stripTrailing();
        }
        return "s:" + o;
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

    /** A date-time's ISO text, seconds and fraction always written, trailing zeros of the fraction dropped. */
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
        return b.toString();
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\n", "\\n").replace("\t", "\\t");
    }

    private SetupReplay() {
    }

    @SuppressWarnings("unused")
    private static Set<String> unused() {
        return new LinkedHashSet<>();
    }
}
