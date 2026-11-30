// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;

import com.legend.sql.DialectCapability;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlFn;
import com.legend.sql.SqlSelect;
import com.legend.sql.SqlSource;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pure's {@code regexpReplace} replacement, one convention on every database (G12 of step 8's burn-down,
 * 2026-11-30; register S458). Pure's replacement is Java's: legend-engine's native is
 * {@code Pattern.compile(regexp).matcher(string).replaceAll(replacement)} (or {@code replaceFirst}), so the expected
 * values here are Java's own answers. The MIR carries that replacement and each dialect writes it in its database's
 * syntax ({@link RegexpReplacement}): run here on DuckDB, H2 and SQLite through the whole product, and its text read
 * on the others, whose lanes run them.
 */
class RegexpReplacementTest {

    private static final String MODEL = """
            ###Relational
            Database local::DB ( Table t ( id INTEGER ) )
            ###Connection
            RelationalDatabaseConnection local::Conn
            { type: TYPE; specification: SPEC { }; auth: AUTH; }
            ###Runtime
            Runtime local::RT
            { mappings: []; connections: [ local::DB: [ c1: local::Conn ] ]; }
            """;

    /** A database lite runs in process: its connection's type, specification and authentication, and its URL. */
    private record Database(String type, String spec, String auth, String url) {
        String model() {
            return MODEL.replace("TYPE", type).replace("SPEC", spec).replace("AUTH", auth);
        }
    }

    private static List<Database> databases() {
        return List.of(
                new Database("DuckDB", "DuckDB", "Test", "jdbc:duckdb:"),
                new Database("H2", "LocalH2", "DefaultH2", "jdbc:h2:mem:regexp" + System.nanoTime()
                        + com.legend.testbackend.TestBackends.h2UrlSettings()),
                new Database("SQLite", "SQLite", "Test", "jdbc:sqlite::memory:"));
    }

    /** {@code s} as a Pure string literal. */
    private static String pure(String s) {
        return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'";
    }

    private static Object run(Database db, String subject, String pattern, String replacement, boolean all)
            throws Exception {
        try (Connection c = DriverManager.getConnection(db.url())) {
            String query = "|" + pure(subject) + "->regexpReplace(" + pure(pattern) + ", " + pure(replacement) + ", "
                    + all + ")";
            return Lean.run(db.model(), query, "local::RT", c).rows().get(0).get(0);
        }
    }

    /** Java's answer, which is Pure's. */
    private static String java(String subject, String pattern, String replacement, boolean all) {
        var m = Pattern.compile(pattern).matcher(subject);
        return all ? m.replaceAll(replacement) : m.replaceFirst(replacement);
    }

    /** A subject, a pattern and a replacement in Java's convention. */
    private record Case(String subject, String pattern, String replacement) {
    }

    private static final List<Case> CASES = List.of(
            // groups, every match and the first
            new Case("ab-cd ef-gh", "(\\w+)-(\\w+)", "$2-$1"),
            // the whole match
            new Case("abcb", "b", "[$0]"),
            // a dollar, escaped: itself
            new Case("abcb", "b", "\\$"),
            // a backslash, escaped: itself
            new Case("abcb", "b", "x\\\\y"),
            // any other character escaped: itself (a digit after a group joins no group's number)
            new Case("abcb", "(b)", "$1\\0\\q"),
            // a group's digits taken while they name a group: group 1, then 0
            new Case("abcb", "(b)", "$10"),
            // a group that took no part: nothing
            new Case("abcb", "(x)?b", "[$1]"),
            // a replacement that begins with a digit, after eight groups (the first-match forms name a prefix)
            new Case("abcdefghXabcdefghX", "(a)(b)(c)(d)(e)(f)(g)(h)", "0$8"),
            // RE2's and Postgres's spellings are Pure's text
            new Case("abcb", "(b)", "\\\\1&"));

    @Test
    void eachCaseAnswersAsJavaOnDuckDbH2AndSQLite() throws Exception {
        for (Database db : databases()) {
            for (Case k : CASES) {
                for (boolean all : new boolean[] {false, true}) {
                    String expected = java(k.subject(), k.pattern(), k.replacement(), all);
                    assertEquals(expected, run(db, k.subject(), k.pattern(), k.replacement(), all),
                            db.type() + ": " + k + (all ? " every match" : " the first"));
                }
            }
        }
    }

    /** A group the pattern does not have: Java raises where the pattern matches (DuckDB's RE2 would answer the
     *  subject unchanged); refused by name where the replacement is read, and H2, which is Java, raises. */
    @Test
    void aGroupThePatternDoesNotHaveIsRefused() {
        for (Database db : databases()) {
            for (boolean all : new boolean[] {false, true}) {
                RuntimeException e = assertThrows(RuntimeException.class, () -> run(db, "abc", "(b)", "$2", all),
                        db.type());
                if (!(db.type().equals("H2") && all)) {
                    assertTrue(String.valueOf(e.getMessage()).contains("names group 2, and its pattern has 1"),
                            db.type() + ": " + e);
                }
            }
        }
    }

    private static SqlSelect replace(SqlExpr replacement, boolean all) {
        return SqlSelect.starOf(new SqlSource.Dual()).withProjections(List.of(new SqlSelect.Projection(
                SqlExpr.Call.of(SqlFn.REGEXP_REPLACE, new SqlExpr.StringLit("abcb"), new SqlExpr.StringLit("(b)"),
                        replacement, new SqlExpr.StringLit(all ? "g" : "")), "v", null)));
    }

    /** Each database's spelling of {@code [$1|$0|\$|\\]} (group 1, the match, a dollar, a backslash), every match:
     *  read in each database's documentation (2026-11-30), for its lane to run. */
    @Test
    void eachDatabaseSpellsTheReplacementInItsOwnSyntax() {
        String replacement = "[$1|$0|\\$|\\\\]";
        Map<SqlDialect, String> spelled = Map.ofEntries(
                Map.entry(new DuckDb(), "'[\\1|\\0|$|\\\\]'"),
                Map.entry(new Postgres(), "'[\\1|\\&|$|\\\\]'"),
                Map.entry(new MariaDb(), "'[\\1|\\0|$|\\\\]'"),
                Map.entry(new ClickHouse(), "'[\\\\1|\\\\0|$|\\\\\\\\]'"),
                Map.entry(new BigQuery(), "'[\\\\1|\\\\0|$|\\\\\\\\]'"),
                Map.entry(new Snowflake(), "'[\\\\1|\\\\0|$|\\\\\\\\]'"),
                Map.entry(new MySql(), "CONCAT('', '[$1|$0|', CHAR(92 USING utf8mb4), '$|', CHAR(92 USING utf8mb4),"
                        + " CHAR(92 USING utf8mb4), ']')"),
                Map.entry(new Trino(), "'[$1|$0|\\$|\\\\]'"),
                Map.entry(new Databricks(), "'[$1|$0|\\\\$|\\\\\\\\]'"),
                Map.entry(new H2(), "'[$1|$0|\\$|\\\\]'"));
        spelled.forEach((dialect, text) -> {
            String sql = dialect.render(replace(new SqlExpr.StringLit(replacement), true));
            assertTrue(sql.contains(text), dialect.getClass().getSimpleName() + ": " + sql);
        });
    }

    /** A named group is its number where the database's replacement names no group (its pattern is Java's: DuckDB's
     *  RE2 reads no {@code (?<name>}, a pattern difference this item does not touch). */
    @Test
    void aNamedGroupIsItsNumber() {
        SqlSelect named = SqlSelect.starOf(new SqlSource.Dual()).withProjections(List.of(new SqlSelect.Projection(
                SqlExpr.Call.of(SqlFn.REGEXP_REPLACE, new SqlExpr.StringLit("abcb"),
                        new SqlExpr.StringLit("(a)(?<mid>b)"), new SqlExpr.StringLit("<${mid}>"),
                        new SqlExpr.StringLit("g")), "v", null)));
        String sql = new DuckDb().render(named);
        assertTrue(sql.contains("'<\\2>'"), sql);
    }

    /** The first match alone, where the database replaces every match: the pattern after the shortest prefix, the
     *  replacement's groups moved past the groups that adds, the match a group of its own where it is read. */
    @Test
    void theFirstMatchMovesTheGroups() {
        String replacement = "[$1|$0]";
        Map<SqlDialect, String> spelled = Map.ofEntries(
                Map.entry(new MariaDb(), "'\\1[\\3|\\2]'"),
                Map.entry(new BigQuery(), "'\\\\1[\\\\3|\\\\2]'"),
                Map.entry(new Trino(), "'$1[$3|$2]'"),
                Map.entry(new Databricks(), "'$1[$3|$2]'"),
                Map.entry(new H2(), "'$1[$3|$2]'"));
        spelled.forEach((dialect, text) -> {
            String sql = dialect.render(replace(new SqlExpr.StringLit(replacement), false));
            assertTrue(sql.contains(text), dialect.getClass().getSimpleName() + ": " + sql);
        });
        // the match is no group of its own where the replacement does not read it (the SQL as it was)
        String sql = new Trino().render(replace(new SqlExpr.StringLit("[$1]"), false));
        assertTrue(sql.contains("'^(?s:(.*?))(?:(b))', '$1[$2]'"), sql);
    }

    private static final String MONGO = """
            ###MongoDB
            Database test::Store
            (
              Collection people
              (
                jsonSchema: {
                  "bsonType": "object",
                  "properties": { "name": { "bsonType": "string" } },
                  "required": ["name"]
                };
              )
            )
            ###Connection
            MongoDBConnection test::Conn
            {
              database: db;
              store: test::Store;
              serverURLs: [localhost:27017];
              authentication: # UserPassword {
                username: 'legend';
                password: SystemPropertiesSecret { systemPropertyName: 'legend.mongodb.password'; };
              }#;
            }
            ###Runtime
            Runtime test::RT
            { mappings: []; connections: [ test::Store: [ session: test::Conn ] ]; }
            """;

    /** MongoDB has no replacement syntax: the parts are composed, the text under {@code $literal} (the plan made,
     *  never run). */
    @Test
    void mongoDbComposesTheParts() {
        String pipeline = com.legend.Compiler.query(com.legend.Compiler.compileModel(MONGO),
                "#>{test::Store.people}#->extend(~r: x | $x.name->regexpReplace('(b)', '[$1|\\\\$]', true))"
                        + "->select(~[r])").executionPlan("test::RT").answerSql().statement();
        assertTrue(pipeline.contains("{\"$concat\": [{\"$literal\": \"[\"}, {\"$ifNull\": [{\"$arrayElemAt\":"
                + " [\"$$this.captures\", 0]}, \"\"]}, {\"$literal\": \"|$]\"}]}"), pipeline);
    }

    /** A replacement that is no literal cannot be read: refused by name where the database's syntax is not Java's;
     *  H2's every match, which is Java's, writes it as it is. */
    @Test
    void aReplacementThatIsNoLiteralIsRefusedWhereTheSyntaxIsNotJavas() {
        SqlExpr computed = SqlExpr.Call.of(SqlFn.CONCAT, new SqlExpr.StringLit("$"), new SqlExpr.StringLit("1"));
        for (SqlDialect dialect : List.of(new DuckDb(), new Postgres(), new SQLite(), new MariaDb(), new MySql(),
                new ClickHouse(), new BigQuery(), new Snowflake())) {
            DialectCapability refusal = assertThrows(DialectCapability.class,
                    () -> dialect.render(replace(computed, true)), dialect.getClass().getSimpleName());
            assertTrue(refusal.getMessage().contains("literal"), refusal.getMessage());
        }
        assertTrue(new H2().render(replace(computed, true)).contains("REGEXP_REPLACE('abcb', '(b)', "),
                "H2 writes it as it is");
    }

    /** A replacement Java's matcher refuses is refused by name. */
    @Test
    void aReplacementJavasMatcherRefusesIsRefusedByName() {
        for (String bad : List.of("a\\", "a$", "$x", "${1a}")) {
            DialectCapability refusal = assertThrows(DialectCapability.class,
                    () -> new DuckDb().render(replace(new SqlExpr.StringLit(bad), true)), bad);
            assertTrue(refusal.getMessage().contains("Pure reads a replacement as Java's matcher does"),
                    refusal.getMessage());
        }
    }
}
