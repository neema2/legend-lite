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

    /** A statement read: a DDL statement, a row insertion or a deletion of every row, each the product's own node
     *  (sealed, so its readers switch over it with no default). */
    sealed interface Read permits Read.Ddl, Read.Insert, Read.Delete {
        /** A table's or a schema's creation or drop; the table it creates ({@code created}) or drops
         *  ({@code dropped}, a table's key or a schema's, {@code "S."}), as the reader read them. */
        record Ddl(SqlDdl ddl, @com.legend.base.Nullable Table created, @com.legend.base.Nullable String dropped)
                implements Read {
        }

        /** Rows inserted by value, with what the reader read of them: the table's key, the columns as named (none: the
         *  table's own, in order) and each value's text where it was written as a string, else null. */
        record Insert(SqlDml.InsertValues insert, String table, List<String> columns,
                List<List<@com.legend.base.Nullable String>> texts) implements Read {
        }

        /** Every row of a table deleted. */
        record Delete(SqlDml.DeleteAll delete) implements Read {
        }
    }

    /** A table as created: its key (H2's identity: a quoted name as written, a bare one in upper case) and its columns'
     *  date-time kinds, each null for a column of another kind. */
    record Table(String key, List<Column> columns) {
    }

    /** A created column: its name (H2's identity) and its date-time kind, or null. */
    record Column(String name, SqlDdl.ColumnType.@com.legend.base.Nullable Kind dateTime) {
    }

    /** The statement read. Planning work: it asks the run's wall first, as the parse doors do (a run reads no text).
     *  One reading whatever the call's meaning: what a value means where the target keeps fewer of its digits is the
     *  test planner's to decide, by the call's own function ({@code ForeignSql.Meaning}, ruling 7). */
    static Read read(String statement) {
        com.legend.base.RunScope.planning("read a statement written for H2");
        return new Parser(tokens(statement)).statement();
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
        /** H2's identity of the name: a quoted name as written, a bare one in upper case. */
        String identity() {
            return quoted ? text : text.toUpperCase(Locale.ROOT);
        }
    }

    /** {@code [schema.]table}. */
    record Qualified(@com.legend.base.Nullable Name schema, Name table) {
        @com.legend.base.Nullable String schemaText() {
            return schema == null ? null : schema.text();
        }

        NameQuoting quoting() {
            return new NameQuoting(schema != null && schema.quoted(), table.quoted());
        }

        /** H2's identity of the table: {@code SCHEMA.TABLE}. */
        String key() {
            return (schema == null ? "" : schema.identity() + ".") + table.identity();
        }
    }

    static final class Parser {
        private final List<Tok> toks;
        private int at;

        Parser(List<Tok> toks) {
            this.toks = toks;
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

        Read statement() {
            Tok head = peek();
            if (head.word("create")) {
                next();
                if (accept("table")) {
                    return createTable(false);
                }
                if (peek().word("global")) {
                    // a GLOBAL temporary table is every session's; the tree's temporary table is the session's own
                    throw new Unread("CREATE GLOBAL TEMPORARY TABLE (the tree's temporary table is the session's own)");
                }
                if (peek().word("temporary")) {
                    // H2 makes a bare CREATE TEMPORARY TABLE a GLOBAL one (H2 2.5.252's parser; H2.java agrees): every
                    // session's, where the tree's temporary table is the session's own (the confirming audit)
                    throw new Unread("CREATE TEMPORARY TABLE, which H2 makes GLOBAL (the tree's temporary table is the"
                            + " session's own: write CREATE LOCAL TEMPORARY TABLE)");
                }
                if (accept("local")) {
                    // H2's CREATE LOCAL TEMPORARY TABLE: the session's own
                    expect("temporary");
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
                    return new Read.Ddl(new SqlDdl.CreateSchema(s.text(), s.quoted(), ifNotExists), null, null);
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
                    return new Read.Ddl(new SqlDdl.DropTable(q.schemaText(), q.table().text(), q.quoting()), null, q.key());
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
                    return new Read.Ddl(new SqlDdl.DropSchema(s.text(), s.quoted()), null, s.identity() + ".");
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
                return new Read.Delete(new SqlDml.DeleteAll(q.schemaText(), q.table().text(), q.quoting()));
            }
            if (head.word("insert")) {
                next();
                expect("into");
                return insert();
            }
            throw new Unread(head.text().toUpperCase(Locale.ROOT) + " (not a setup statement this reader reads)");
        }

        Read.Ddl createTable(boolean temporary) {
            if (accept("if")) {
                expect("not");
                expect("exists");
                throw new Unread("CREATE TABLE IF NOT EXISTS (the tree's create has no such form)");
            }
            Qualified q = qualified();
            expectPunct("(");
            List<Col> cols = new ArrayList<>();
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
            for (Name k : keys) {
                if (cols.stream().noneMatch(c -> sameName(k, c.name()))) {
                    throw new Unread("a key column no column declares: " + k.text());
                }
            }
            // each column built once, its key known: a key the table's PRIMARY KEY names, or its own
            List<SqlDdl.Column> built = new ArrayList<>();
            List<Column> read = new ArrayList<>();
            for (Col c : cols) {
                boolean key = c.key() || keys.stream().anyMatch(k -> sameName(k, c.name()));
                built.add(new SqlDdl.Column(c.name().text(), c.name().quoted(), c.type(), c.notNull(), key));
                read.add(new Column(c.name().identity(), c.dateTime()));
            }
            return new Read.Ddl(new SqlDdl.CreateTable(q.schemaText(), q.table().text(), q.quoting(), built, temporary),
                    new Table(q.key(), read), null);
        }

        /** A column as written, before the table's key is known. */
        record Col(Name name, SqlDdl.ColumnType type, SqlDdl.ColumnType.@com.legend.base.Nullable Kind dateTime,
                boolean notNull, boolean key) {
        }

        /** H2's rule: a quoted name is its text, a bare one its text in upper case. */
        static boolean sameName(Name k, Name c) {
            return k.identity().equals(c.identity());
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

        Col column() {
            Name n = name();
            // the column's date-time kind, the reader's own fact (never read back off the product's column): read off
            // the type's tokens before type() takes them, as type() reads them
            SqlDdl.ColumnType.@com.legend.base.Nullable Kind dateTime = dateTimeAhead();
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
            return new Col(n, type, dateTime, notNull, key);
        }

        int intArg() {
            Tok t = next();
            if (t.kind() != Kind.NUMBER) {
                throw new Unread("expected a size at '" + t.text() + "'");
            }
            try {
                return Integer.parseInt(t.text());
            } catch (NumberFormatException e) {
                throw new Unread("a size that is no whole number in range: '" + t.text() + "'");
            }
        }

        /** H2's column types as the store's declared vocabulary means them. */
        /** The date-time kind of the type the next tokens spell, as {@link #type} reads it, or null: a TIMESTAMP (or
         *  DATETIME) of six digits or none is the tree's TIMESTAMP, of nine the database's finest. */
        SqlDdl.ColumnType.@com.legend.base.Nullable Kind dateTimeAhead() {
            String w = peek().text().toUpperCase(Locale.ROOT);
            if (peek().kind() == Kind.WORD && w.equals("DATE")) {
                // a day's column: its cells checked for the ISO day's shape (the final audit, 2026-12-06)
                return SqlDdl.ColumnType.Kind.DATE;
            }
            if (peek().kind() != Kind.WORD || !(w.equals("TIMESTAMP") || w.equals("DATETIME"))) {
                return null;
            }
            boolean nine = at + 2 < toks.size() && toks.get(at + 1).punct("(") && toks.get(at + 2).text().equals("9");
            return nine ? SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST : SqlDdl.ColumnType.Kind.TIMESTAMP;
        }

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
                        if (p == 9) {
                            // H2 keeps the nanoseconds: the database's finest date-time, never a declaration a database
                            // refuses (S181 rules on values: ruling 7, the audit's M1); a value finer than the target
                            // keeps is the test planner's to refuse (lite's, legend-pure's) or to send whole
                            // (legend-engine's), by the call's own function (ForeignSql.Meaning)
                            kind = SqlDdl.ColumnType.Kind.TIMESTAMP_FINEST;
                        } else if (p != 6) {
                            // fewer than six, or seven or eight: no column of the tree keeps exactly those digits
                            throw new Unread("TIMESTAMP(" + p + ") (the tree keeps six digits of a second, or the"
                                    + " database's finest for nine)");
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

        Read.Insert insert() {
            Qualified q = qualified();
            List<String> named = new ArrayList<>();
            List<String> cols = new ArrayList<>();
            Set<String> quotedCols = new LinkedHashSet<>();
            if (peek().punct("(")) {
                for (Name n : nameList()) {
                    named.add(n.identity());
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
            List<List<@com.legend.base.Nullable String>> texts = new ArrayList<>();
            do {
                expectPunct("(");
                List<SqlExpr> row = new ArrayList<>();
                List<@com.legend.base.Nullable String> text = new ArrayList<>();
                do {
                    // a value written as a string: its text, which the test planner checks against its column
                    text.add(peek().kind() == Kind.STRING ? peek().text() : null);
                    row.add(sum());
                } while (acceptPunct(","));
                texts.add(text);
                expectPunct(")");
                if (!cols.isEmpty() && row.size() != cols.size()) {
                    throw new Unread("a row of " + row.size() + " values for " + cols.size() + " columns");
                }
                rows.add(row);
            } while (acceptPunct(","));
            end();
            return new Read.Insert(new SqlDml.InsertValues(q.schemaText(), q.table().text(), q.quoting(), cols, quotedCols,
                    rows), q.key(), named, texts);
        }

        /** A row's value with H2's {@code +}, {@code -} and {@code *} between numbers, {@code *} binding tighter: the
         *  database computes it (an executeInDb's text may carry {@code 41 + 1}; ExecuteInDbDuckDbTest). Only these
         *  three, which mean the same on every database; {@code /} is refused by name, as H2 divides two whole numbers
         *  whole where DuckDB does not (the gate of the confirming audit's fixes, 2026-12-06). */
        SqlExpr sum() {
            SqlExpr left = product();
            while (peek().punct("+") || peek().punct("-")) {
                com.legend.sql.SqlFn op = next().punct("+") ? com.legend.sql.SqlFn.PLUS : com.legend.sql.SqlFn.MINUS;
                left = SqlExpr.Call.of(op, number(left), number(product()));
            }
            if (peek().punct("/")) {
                throw new Unread("'/' in a value (H2 divides two whole numbers whole, other databases do not)");
            }
            return left;
        }

        private SqlExpr product() {
            SqlExpr left = value();
            while (acceptPunct("*")) {
                left = SqlExpr.Call.of(com.legend.sql.SqlFn.TIMES, number(left), number(value()));
            }
            return left;
        }

        /** {@code e}, an operand of arithmetic, if it is a number or arithmetic of numbers; else refused by name. */
        private static SqlExpr number(SqlExpr e) {
            if (e instanceof SqlExpr.IntLit || e instanceof SqlExpr.DecimalLit
                    || e instanceof SqlExpr.Call c && (c.fn() == com.legend.sql.SqlFn.PLUS
                            || c.fn() == com.legend.sql.SqlFn.MINUS || c.fn() == com.legend.sql.SqlFn.TIMES)) {
                return e;
            }
            throw new Unread("arithmetic on a value that is not a number");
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
                    BigDecimal n;
                    try {
                        n = new BigDecimal(digits);
                    } catch (NumberFormatException e) {
                        throw new Unread("a number that is not one: '" + digits + "'");
                    }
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
                                // a TIMESTAMP's text of more than six digits of a second: the cast would cut it (S181)
                                refuseFinerThanMicroseconds(peek().text(), "a TIMESTAMP literal");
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
                                case "TIME" -> throw new Unread("a CAST to TIME (the tree's TIME keeps a fraction H2's"
                                        + " does not)");
                                case "JSON" -> com.legend.sql.SqlType.Scalar.JSON;
                                case "VARCHAR" -> com.legend.sql.SqlType.Scalar.VARCHAR;
                                case "INTEGER", "INT" -> com.legend.sql.SqlType.Scalar.INTEGER;
                                case "BIGINT" -> com.legend.sql.SqlType.Scalar.BIGINT;
                                case "BOOLEAN" -> com.legend.sql.SqlType.Scalar.BOOLEAN;
                                default -> throw new Unread("a CAST to " + tn);
                            };
                            if (peek().punct("(")) {
                                // a precision on the cast's type, which the tree's cast does not carry
                                throw new Unread("a CAST to " + tn + " with a precision (the tree's cast has none)");
                            }
                            if (target == com.legend.sql.SqlType.Scalar.TIMESTAMP
                                    && v instanceof SqlExpr.StringLit text) {
                                refuseFinerThanMicroseconds(text.value(), "a CAST to TIMESTAMP");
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

    /** {@code text}, a date-time cast to the tree's TIMESTAMP, refused by name where it carries a digit of a second past
     *  the sixth: the cast keeps microseconds and would cut it (S181; the audit's S1). Zeros past the last other digit
     *  are no digit. */
    private static void refuseFinerThanMicroseconds(String text, String what) {
        int dot = text.lastIndexOf('.');
        if (dot < 0) {
            return;
        }
        int end = text.length();
        while (end > dot + 1 && !Character.isDigit(text.charAt(end - 1))) {
            end--;
        }
        while (end > dot + 1 && text.charAt(end - 1) == '0') {
            end--;
        }
        if (end - dot - 1 > 6) {
            throw new Unread(what + " of " + (end - dot - 1) + " digits of a second, '" + text + "' (the tree's"
                    + " TIMESTAMP keeps six)");
        }
    }

    private static SqlDdl.ColumnType plain(SqlDdl.ColumnType.Kind k) {
        return new SqlDdl.ColumnType.Plain(k);
    }
}
