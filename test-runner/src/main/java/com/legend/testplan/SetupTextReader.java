// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.sql.NameQuoting;
import com.legend.sql.SqlDdl;
import com.legend.sql.SqlDml;
import com.legend.sql.SqlExpr;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * TEXT WRITTEN FOR H2, READ INTO THE PRODUCT'S DDL AND DML TREE (the setup-SQL build, 2026-12-05; piece 3 of the
 * one-edition close-out, the user's "okay" to "declared by executeInDb and by a connection's setup SQL, adapted by the
 * target database's SQL writer, the planner only carrying"). legend-engine's tests write their data setup for the H2
 * their connections declare; where a body's plan runs on another database, each statement is read here into
 * {@link SqlDdl} or {@link SqlDml} and the target's own dialect writes it ({@link ForeignSql}), with the rules it writes
 * the product's own DDL by: its names, its keywords, its types. No text is rewritten.
 *
 * <p>The subset legend-engine's setups use (measured over the relational corpus, docs/records/spike-setup-sql-2026-12-05):
 * CREATE TABLE, DROP TABLE IF EXISTS, CREATE SCHEMA, DROP SCHEMA IF EXISTS ... CASCADE, INSERT INTO ... VALUES of
 * literals, and the product's own DELETE FROM and CREATE TEMPORARY TABLE. Anything else, and anything the tree cannot
 * say as written (a DROP without IF EXISTS, a DROP SCHEMA that does not cascade, a TIME column, a TIMESTAMP coarser than
 * microseconds, a column option), is refused by name ({@link Unread}), never sent as written and never widened.
 *
 * <p>WHERE IT LIVES, AND WHY NOT IN THE CORE (the audit's SHOULD-KNOW 1a and 1b): it is reached from the test planner
 * alone, through {@link ForeignSql}, which {@code EffectPlanner} (an {@code executeInDb}'s statements, 119,709 of the
 * corpus's 119,847) and {@code TestKinds.seed} (a connection's setup SQL, the other 138) call. No product path needs
 * it: a product door refuses raw SQL (register S307), and a product plan runs a connection's setup SQL on the database
 * the connection declares, as written (Phase 6's B4 (ii)); only a test body whose lane runs elsewhere than its
 * connection declares meets text written for another database. So it is no second SQL parser of the product beside
 * the SQL island's ({@code protocol.sql.SqlParser}): the core cannot reach it (the test runner depends on the core,
 * never the reverse), {@code TestRunnerArchitectureTest.theReaderOfSetupTextIsTheTestPlannersAlone} holds its callers to
 * {@link ForeignSql}, and it asks the run's wall before it reads, as the parse doors do. The core's parse guard
 * ({@code ArchitectureTest.isParseEntry}) judges the core's jars, which do not hold it.
 */
final class SetupTextReader {

    private SetupTextReader() {
    }

    /** A statement this reader does not read, and why. */
    static final class Unread extends com.legend.error.NotImplementedException {
        Unread(String reason) {
            super(reason);
        }
    }

    /** What a value H2's text holds means where the target keeps fewer of its digits (ruling 7, the user, 2026-12-05:
     *  "the upstream compatibility editions can cut if that's what pure/engine do, we should not cut timestamps in lite
     *  though"): the meaning of the call whose text is read, given by the call's own function, never by an edition, a
     *  door or a mode. */
    enum Meaning {
        /** {@code executeInDb}, lite's and legend-pure's: every digit is the value's, so a column H2 declares finer
         *  than a microsecond is the product's nanosecond column, which a database that keeps fewer refuses by name
         *  (S181: refused, never cut). */
        EVERY_DIGIT,
        /** legend-engine's {@code executeInDb} ({@code Pure.Lite.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS}): the text is
         *  sent whole and the database holds each value as it does, so that column is the database's finest date-time
         *  ({@code TIMESTAMP_FINEST}), a finer value rounded or cut by the database. */
        AS_THE_DATABASE_HOLDS
    }

    /** The statement read, under {@code meaning}: a {@link SqlDdl} or a {@link SqlDml}. Planning work: it asks the
     *  run's wall first, as the parse doors do (a run reads no text). */
    static Object read(String statement, Meaning meaning) {
        com.legend.base.RunScope.planning("read a statement written for H2");
        return new Parser(tokens(statement), meaning).statement();
    }

    // ------------------------------------------------------------------ tokens

    enum Kind { WORD, QUOTED, STRING, NUMBER, PUNCT, END }

    record Tok(Kind kind, String text) {
        boolean word(String w) {
            return kind == Kind.WORD && text.equalsIgnoreCase(w);
        }

        boolean punct(String p) {
            return kind == Kind.PUNCT && text.equals(p);
        }
    }

    static List<Tok> tokens(String s) {
        List<Tok> out = new ArrayList<>();
        int i = 0;
        int n = s.length();
        while (i < n) {
            char c = s.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
            } else if (c == '-' && i + 1 < n && s.charAt(i + 1) == '-') {
                while (i < n && s.charAt(i) != '\n') {
                    i++;
                }
            } else if (c == '/' && i + 1 < n && s.charAt(i + 1) == '*') {
                int e = s.indexOf("*/", i + 2);
                i = e < 0 ? n : e + 2;
            } else if (c == '\'') {
                StringBuilder b = new StringBuilder();
                i++;
                while (true) {
                    if (i >= n) {
                        throw new Unread("an unterminated string");
                    }
                    char d = s.charAt(i);
                    if (d == '\'') {
                        if (i + 1 < n && s.charAt(i + 1) == '\'') {
                            b.append('\'');
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    b.append(d);
                    i++;
                }
                out.add(new Tok(Kind.STRING, b.substring(0)));
            } else if (c == '"') {
                StringBuilder b = new StringBuilder();
                i++;
                while (true) {
                    if (i >= n) {
                        throw new Unread("an unterminated quoted name");
                    }
                    char d = s.charAt(i);
                    if (d == '"') {
                        if (i + 1 < n && s.charAt(i + 1) == '"') {
                            b.append('"');
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    b.append(d);
                    i++;
                }
                out.add(new Tok(Kind.QUOTED, b.substring(0)));
            } else if (Character.isDigit(c) || (c == '.' && i + 1 < n && Character.isDigit(s.charAt(i + 1)))) {
                int st = i;
                while (i < n && (Character.isDigit(s.charAt(i)) || s.charAt(i) == '.')) {
                    i++;
                }
                if (i < n && (s.charAt(i) == 'e' || s.charAt(i) == 'E')) {
                    int j = i + 1;
                    if (j < n && (s.charAt(j) == '+' || s.charAt(j) == '-')) {
                        j++;
                    }
                    if (j < n && Character.isDigit(s.charAt(j))) {
                        i = j;
                        while (i < n && Character.isDigit(s.charAt(i))) {
                            i++;
                        }
                    }
                }
                out.add(new Tok(Kind.NUMBER, s.substring(st, i)));
            } else if (Character.isLetter(c) || c == '_') {
                int st = i;
                while (i < n && (Character.isLetterOrDigit(s.charAt(i)) || s.charAt(i) == '_' || s.charAt(i) == '$')) {
                    i++;
                }
                out.add(new Tok(Kind.WORD, s.substring(st, i)));
            } else {
                out.add(new Tok(Kind.PUNCT, s.substring(i, i + 1)));
                i++;
            }
        }
        out.add(new Tok(Kind.END, ""));
        return out;
    }

    // ------------------------------------------------------------------ the statements

    /** A name as written: its text and whether it was quoted. */
    record Name(String text, boolean quoted) {
    }

    /** {@code [schema.]table}. */
    record Qualified(@com.legend.base.Nullable Name schema, Name table) {
        @com.legend.base.Nullable String schemaText() {
            return schema == null ? null : schema.text();
        }

        NameQuoting quoting() {
            return new NameQuoting(schema != null && schema.quoted(), table.quoted());
        }
    }

    static final class Parser {
        private final List<Tok> toks;
        private final Meaning meaning;
        private int at;

        Parser(List<Tok> toks, Meaning meaning) {
            this.toks = toks;
            this.meaning = meaning;
        }

        Tok peek() {
            return toks.get(at);
        }

        Tok peek(int k) {
            return toks.get(Math.min(at + k, toks.size() - 1));
        }

        Tok next() {
            return toks.get(at++);
        }

        boolean accept(String word) {
            if (peek().word(word)) {
                at++;
                return true;
            }
            return false;
        }

        boolean acceptPunct(String p) {
            if (peek().punct(p)) {
                at++;
                return true;
            }
            return false;
        }

        /** {@link #expect} as a condition: true once {@code word} is read. */
        boolean expectThen(String word) {
            expect(word);
            return true;
        }

        void expect(String word) {
            if (!accept(word)) {
                throw new Unread("expected " + word + " at '" + peek().text() + "'");
            }
        }

        void expectPunct(String p) {
            if (!acceptPunct(p)) {
                throw new Unread("expected '" + p + "' at '" + peek().text() + "'");
            }
        }

        void end() {
            acceptPunct(";");
            if (peek().kind() != Kind.END) {
                throw new Unread("text after the statement: '" + peek().text() + "'");
            }
        }

        Name name() {
            Tok t = next();
            return switch (t.kind()) {
                case WORD -> new Name(t.text(), false);
                case QUOTED -> new Name(t.text(), true);
                default -> throw new Unread("expected a name at '" + t.text() + "'");
            };
        }

        Qualified qualified() {
            Name first = name();
            if (acceptPunct(".")) {
                Name second = name();
                if (peek().punct(".")) {
                    throw new Unread("a three-part name");
                }
                return new Qualified(first, second);
            }
            return new Qualified(null, first);
        }

        Object statement() {
            Tok head = peek();
            if (head.word("create")) {
                next();
                if (accept("table")) {
                    return createTable(false);
                }
                if ((peek().word("temporary") || peek().word("local") || peek().word("global"))) {
                    while (accept("local") || accept("global") || accept("temporary")) {
                        // H2's CREATE [LOCAL|GLOBAL] TEMPORARY TABLE
                    }
                    expect("table");
                    return createTable(true);
                }
                if (accept("schema")) {
                    boolean ifNotExists = false;
                    if (accept("if")) {
                        expect("not");
                        expect("exists");
                        ifNotExists = true;
                    }
                    Name s = name();
                    end();
                    return new SqlDdl.CreateSchema(s.text(), s.quoted(), ifNotExists);
                }
                throw new Unread("CREATE " + peek().text().toUpperCase(Locale.ROOT));
            }
            if (head.word("drop")) {
                next();
                if (accept("table")) {
                    boolean ifExists = accept("if") && expectThen("exists");
                    Qualified q = qualified();
                    if (accept("if")) {
                        expect("exists");
                        ifExists = true;
                    }
                    if (!ifExists) {
                        throw new Unread("DROP TABLE without IF EXISTS (the tree's drop is IF EXISTS)");
                    }
                    if (peek().word("cascade") || peek().word("restrict")) {
                        throw new Unread("DROP TABLE ... " + peek().text().toUpperCase(Locale.ROOT));
                    }
                    end();
                    return new SqlDdl.DropTable(q.schemaText(), q.table().text(), q.quoting());
                }
                if (accept("schema")) {
                    // IF EXISTS before the name, or after it as H2 also reads it
                    boolean ifExists = accept("if") && expectThen("exists");
                    Name s = name();
                    if (accept("if")) {
                        expect("exists");
                        ifExists = true;
                    }
                    if (!ifExists || !accept("cascade")) {
                        throw new Unread("DROP SCHEMA without IF EXISTS ... CASCADE (the tree's drop is IF EXISTS and"
                                + " CASCADE)");
                    }
                    end();
                    return new SqlDdl.DropSchema(s.text(), s.quoted());
                }
                throw new Unread("DROP " + peek().text().toUpperCase(Locale.ROOT));
            }
            if (head.word("delete")) {
                next();
                expect("from");
                Qualified q = qualified();
                if (peek().word("where")) {
                    throw new Unread("DELETE ... WHERE");
                }
                end();
                return new SqlDml.DeleteAll(q.schemaText(), q.table().text(), q.quoting());
            }
            if (head.word("insert")) {
                next();
                expect("into");
                return insert();
            }
            throw new Unread(head.text().toUpperCase(Locale.ROOT) + " (not a setup statement this reader reads)");
        }

        Object createTable(boolean temporary) {
            if (accept("if")) {
                expect("not");
                expect("exists");
                throw new Unread("CREATE TABLE IF NOT EXISTS (the tree's create has no such form)");
            }
            Qualified q = qualified();
            expectPunct("(");
            List<SqlDdl.Column> cols = new ArrayList<>();
            List<Name> keys = new ArrayList<>();
            do {
                if (peek().word("primary")) {
                    next();
                    expect("key");
                    keys.addAll(nameList());
                } else if (peek().word("constraint") || peek().word("foreign") || peek().word("unique")
                        || peek().word("check")) {
                    throw new Unread("a table constraint: " + peek().text().toUpperCase(Locale.ROOT));
                } else {
                    cols.add(column());
                }
            } while (acceptPunct(","));
            expectPunct(")");
            end();
            if (!keys.isEmpty()) {
                List<SqlDdl.Column> keyed = new ArrayList<>();
                for (SqlDdl.Column c : cols) {
                    boolean key = keys.stream().anyMatch(k -> sameName(k, c));
                    keyed.add(key ? new SqlDdl.Column(c.name(), c.declaredQuoted(), c.type(), c.notNull(), true) : c);
                }
                for (Name k : keys) {
                    if (cols.stream().noneMatch(c -> sameName(k, c))) {
                        throw new Unread("a key column no column declares: " + k.text());
                    }
                }
                cols = keyed;
            }
            return new SqlDdl.CreateTable(q.schemaText(), q.table().text(), q.quoting(), cols, temporary);
        }

        /** H2's rule: a quoted name is its text, a bare one its text in upper case. */
        static boolean sameName(Name k, SqlDdl.Column c) {
            String a = k.quoted() ? k.text() : k.text().toUpperCase(Locale.ROOT);
            String b = c.declaredQuoted() ? c.name() : c.name().toUpperCase(Locale.ROOT);
            return a.equals(b);
        }

        List<Name> nameList() {
            expectPunct("(");
            List<Name> out = new ArrayList<>();
            do {
                out.add(name());
            } while (acceptPunct(","));
            expectPunct(")");
            return out;
        }

        SqlDdl.Column column() {
            Name n = name();
            SqlDdl.ColumnType type = type();
            boolean notNull = false;
            boolean key = false;
            while (true) {
                if (accept("not")) {
                    expect("null");
                    notNull = true;
                } else if (accept("null")) {
                    // nullable, as written
                } else if (accept("primary")) {
                    expect("key");
                    key = true;
                } else if (peek().word("default") || peek().word("auto_increment") || peek().word("identity")
                        || peek().word("generated") || peek().word("references") || peek().word("unique")) {
                    throw new Unread("a column option: " + peek().text().toUpperCase(Locale.ROOT));
                } else {
                    break;
                }
            }
            return new SqlDdl.Column(n.text(), n.quoted(), type, notNull, key);
        }

        int intArg() {
            Tok t = next();
            if (t.kind() != Kind.NUMBER) {
                throw new Unread("expected a size at '" + t.text() + "'");
            }
            return Integer.parseInt(t.text());
        }

        /** H2's column types as the store's declared vocabulary means them. */
        SqlDdl.ColumnType type() {
            Tok t = next();
            if (t.kind() != Kind.WORD) {
                throw new Unread("expected a type at '" + t.text() + "'");
            }
            String w = t.text().toUpperCase(Locale.ROOT);
            switch (w) {
                case "INT", "INTEGER", "INT4", "MEDIUMINT", "SIGNED" -> {
                    return plain(SqlDdl.ColumnType.Kind.INTEGER);
                }
                case "BIGINT", "INT8" -> {
                    return plain(SqlDdl.ColumnType.Kind.BIGINT);
                }
                case "SMALLINT", "INT2" -> {
                    return plain(SqlDdl.ColumnType.Kind.SMALLINT);
                }
                case "TINYINT" -> {
                    return plain(SqlDdl.ColumnType.Kind.TINYINT);
                }
                case "FLOAT", "FLOAT8", "DOUBLE" -> {
                    // H2's FLOAT is an 8-byte double; FLOAT(n) a REAL to 24 bits
                    if (w.equals("DOUBLE")) {
                        accept("precision");
                    }
                    if (w.equals("FLOAT") && acceptPunct("(")) {
                        int bits = intArg();
                        expectPunct(")");
                        return plain(bits <= 24 ? SqlDdl.ColumnType.Kind.REAL : SqlDdl.ColumnType.Kind.DOUBLE);
                    }
                    return plain(SqlDdl.ColumnType.Kind.DOUBLE);
                }
                case "REAL", "FLOAT4" -> {
                    return plain(SqlDdl.ColumnType.Kind.REAL);
                }
                case "BIT", "BOOLEAN", "BOOL" -> {
                    return plain(SqlDdl.ColumnType.Kind.BIT);
                }
                case "DATE" -> {
                    return plain(SqlDdl.ColumnType.Kind.DATE);
                }
                case "TIME" -> throw new Unread("a TIME column (the tree's TIME keeps a fraction H2's TIME does not)");
                case "TIMESTAMP", "DATETIME" -> {
                    SqlDdl.ColumnType.Kind kind = SqlDdl.ColumnType.Kind.TIMESTAMP;
                    if (acceptPunct("(")) {
                        int p = intArg();
                        expectPunct(")");
                        if (p > 6) {
                            // H2 keeps the nanoseconds. Every digit the value's (lite's and legend-pure's): the
                            // product's nanosecond column, which a database that keeps microseconds refuses by name
                            // (register S181: refused, never cut). As the database holds it (legend-engine's, ruling 7):
                            // the database's finest date-time, a finer value the database's to round or cut
                            kind = switch (meaning) {
                                case EVERY_DIGIT -> SqlDdl.ColumnType.Kind.TIMESTAMP_NS;
                                case AS_THE_DATABASE_HOLDS -> SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST;
                            };
                        } else if (p < 6) {
                            throw new Unread("TIMESTAMP(" + p + ") (the tree's TIMESTAMP keeps microseconds)");
                        }
                    }
                    if (peek().word("with") || peek().word("without")) {
                        throw new Unread("TIMESTAMP " + peek().text().toUpperCase(Locale.ROOT) + " TIME ZONE");
                    }
                    return plain(kind);
                }
                case "VARCHAR", "CHAR", "CHARACTER", "NVARCHAR", "VARCHAR2", "LONGVARCHAR", "VARBINARY", "BINARY" -> {
                    String kind = switch (w) {
                        case "CHAR", "CHARACTER" -> "CHAR";
                        case "VARBINARY", "BINARY" -> w;
                        default -> "VARCHAR";
                    };
                    if (w.equals("CHARACTER") && accept("varying")) {
                        kind = "VARCHAR";
                    }
                    if (acceptPunct("(")) {
                        int size = intArg();
                        expectPunct(")");
                        return new SqlDdl.ColumnType.Sized(kind, size);
                    }
                    if (kind.equals("VARCHAR")) {
                        return plain(SqlDdl.ColumnType.Kind.VARCHAR);
                    }
                    if (kind.equals("CHAR")) {
                        return new SqlDdl.ColumnType.Sized("CHAR", 1);
                    }
                    throw new Unread("an unsized " + kind);
                }
                case "CLOB", "TEXT" -> {
                    return plain(SqlDdl.ColumnType.Kind.VARCHAR);
                }
                case "DECIMAL", "NUMERIC", "NUMBER", "DEC" -> {
                    String kind = w.equals("NUMERIC") ? "NUMERIC" : "DECIMAL";
                    if (acceptPunct("(")) {
                        int p = intArg();
                        int s = 0;
                        if (acceptPunct(",")) {
                            s = intArg();
                        }
                        expectPunct(")");
                        return new SqlDdl.ColumnType.Scaled(kind, p, s);
                    }
                    throw new Unread("an unscaled " + kind);
                }
                case "JSON" -> {
                    return plain(SqlDdl.ColumnType.Kind.JSON);
                }
                default -> throw new Unread("the column type " + w);
            }
        }

        Object insert() {
            Qualified q = qualified();
            List<String> cols = new ArrayList<>();
            Set<String> quotedCols = new LinkedHashSet<>();
            if (peek().punct("(")) {
                for (Name n : nameList()) {
                    cols.add(n.text());
                    if (n.quoted()) {
                        quotedCols.add(n.text());
                    }
                }
            }
            if (peek().word("select")) {
                throw new Unread("INSERT ... SELECT");
            }
            expect("values");
            List<List<SqlExpr>> rows = new ArrayList<>();
            do {
                expectPunct("(");
                List<SqlExpr> row = new ArrayList<>();
                do {
                    row.add(value());
                } while (acceptPunct(","));
                expectPunct(")");
                if (!cols.isEmpty() && row.size() != cols.size()) {
                    throw new Unread("a row of " + row.size() + " values for " + cols.size() + " columns");
                }
                rows.add(row);
            } while (acceptPunct(","));
            end();
            return new SqlDml.InsertValues(q.schemaText(), q.table().text(), q.quoting(), cols, quotedCols, rows);
        }

        /** A value of a row: a literal as written, its type its own token's (the database casts it into the column,
         *  as H2 does). */
        SqlExpr value() {
            Tok t = next();
            boolean negative = false;
            if (t.punct("-") || t.punct("+")) {
                negative = t.punct("-");
                t = next();
                if (t.kind() != Kind.NUMBER) {
                    throw new Unread("a sign before '" + t.text() + "'");
                }
            }
            switch (t.kind()) {
                case NUMBER -> {
                    String digits = (negative ? "-" : "") + t.text();
                    if (digits.indexOf('e') >= 0 || digits.indexOf('E') >= 0) {
                        return new SqlExpr.Cast(new SqlExpr.StringLit(digits), com.legend.sql.SqlType.Scalar.DOUBLE,
                                SqlExpr.Reason.DECLARED);
                    }
                    BigDecimal n = new BigDecimal(digits);
                    if (digits.indexOf('.') < 0 && n.compareTo(BigDecimal.valueOf(Long.MIN_VALUE)) >= 0
                            && n.compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) <= 0) {
                        return new SqlExpr.IntLit(n.longValueExact());
                    }
                    return new SqlExpr.DecimalLit(n);
                }
                case STRING -> {
                    return new SqlExpr.StringLit(t.text());
                }
                case WORD -> {
                    String w = t.text().toUpperCase(Locale.ROOT);
                    switch (w) {
                        case "NULL" -> {
                            return new SqlExpr.NullLit();
                        }
                        case "TRUE" -> {
                            return new SqlExpr.BoolLit(true);
                        }
                        case "FALSE" -> {
                            return new SqlExpr.BoolLit(false);
                        }
                        case "DATE", "TIMESTAMP" -> {
                            // a typed literal's text, as a person wrote it: an escaped string the database casts to its
                            // type (never a typed literal made from unchecked text: ArchitectureTest's temporal rule)
                            if (peek().kind() == Kind.STRING) {
                                return new SqlExpr.Cast(new SqlExpr.StringLit(next().text()), w.equals("DATE")
                                        ? com.legend.sql.SqlType.Scalar.DATE : com.legend.sql.SqlType.Scalar.TIMESTAMP,
                                        SqlExpr.Reason.DECLARED);
                            }
                            throw new Unread("the function or name " + w + " in a row");
                        }
                        case "TIME" -> throw new Unread("a TIME literal (the tree's TIME keeps a fraction H2's does not)");
                        case "CURRENT_TIMESTAMP", "NOW", "LOCALTIMESTAMP" -> {
                            if (acceptPunct("(")) {
                                expectPunct(")");
                            }
                            return SqlExpr.Call.of(com.legend.sql.SqlFn.NOW);
                        }
                        case "CAST" -> {
                            expectPunct("(");
                            SqlExpr v = value();
                            expect("as");
                            Tok ty = next();
                            String tn = ty.text().toUpperCase(Locale.ROOT);
                            com.legend.sql.SqlType.Scalar target = switch (tn) {
                                case "DOUBLE", "FLOAT" -> com.legend.sql.SqlType.Scalar.DOUBLE;
                                case "DATE" -> com.legend.sql.SqlType.Scalar.DATE;
                                case "TIMESTAMP" -> com.legend.sql.SqlType.Scalar.TIMESTAMP;
                                case "TIME" -> com.legend.sql.SqlType.Scalar.TIME;
                                case "JSON" -> com.legend.sql.SqlType.Scalar.JSON;
                                case "VARCHAR" -> com.legend.sql.SqlType.Scalar.VARCHAR;
                                case "INTEGER", "INT" -> com.legend.sql.SqlType.Scalar.INTEGER;
                                case "BIGINT" -> com.legend.sql.SqlType.Scalar.BIGINT;
                                case "BOOLEAN" -> com.legend.sql.SqlType.Scalar.BOOLEAN;
                                default -> throw new Unread("a CAST to " + tn);
                            };
                            if (acceptPunct("(")) {
                                // a precision on the cast's type: the scalar's own
                                intArg();
                                expectPunct(")");
                            }
                            expectPunct(")");
                            return new SqlExpr.Cast(v, target, SqlExpr.Reason.DECLARED);
                        }
                        default -> throw new Unread("the function or name " + w + " in a row");
                    }
                }
                default -> throw new Unread("'" + t.text() + "' in a row");
            }
        }
    }

    private static SqlDdl.ColumnType plain(SqlDdl.ColumnType.Kind k) {
        return new SqlDdl.ColumnType.Plain(k);
    }
}
