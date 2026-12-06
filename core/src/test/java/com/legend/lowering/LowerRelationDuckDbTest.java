package com.legend.lowering;

import com.legend.Compiler;
import com.legend.sql.SqlQuery;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * M2 end-to-end: Pure query text → Phase G typed HIR → {@link Lowerer} →
 * {@link DuckDb} → EXECUTED against real DuckDB. Every test asserts BOTH
 * dimensions: the SQL's shape (exact golden or flatness count — the lean
 * tenet) and its results (the semantics).
 */
class LowerRelationDuckDbTest {

    /** DuckDB, whose rendering these goldens pin (its JSON reads, UNNEST, its array and struct DDL) and whose
     *  session runs them (named for it by the dialect program's Phase 6, 2026-10-17: it was the platform's engine). */
    private static final TestBackend DUCKDB = TestBackends.of(DatabaseType.DuckDB);
    /** DuckDB's toMany(@Variant) of a stored Variant column (DuckDb.variantElements, 2026-10-12): JSON's null elements
     *  kept, a value that is not an array toMany's error; the wildcard's list cast to JSON[] (2026-10-17: a constant
     *  NULL input binds the wildcard as JSON, not a list). A column is read in each of the check's places (the
     *  independent audit of lean SQL on DuckDB, S1, 2026-12-05: a computed value is written once, read by a lambda's
     *  name, and a column's read costs nothing to repeat). */
    private static final java.util.function.Function<String, String> ELEMENTS = col -> "(CASE WHEN json_type(CAST(t0."
            + col + " AS JSON)) = 'ARRAY' THEN CAST(json_extract(CAST(t0." + col + " AS JSON), '$[*]') AS JSON[]) WHEN"
            + " CAST(t0." + col + " AS JSON) IS NULL OR json_type(CAST(t0." + col + " AS JSON)) = 'NULL' THEN NULL ELSE"
            + " error('Expect variant that contains an ''ARRAY'', but got ''' || json_type(CAST(t0." + col
            + " AS JSON)) || '''') END)";


    private static final String MODEL = """
            ###Mapping
            Mapping test::M ( )
            ###Runtime
            Runtime test::RT { mappings: [test::M]; }
            ###Relational
            Database test::DB
            (
              Table T_PERSON (NAME VARCHAR(100) NOT NULL, AGE INTEGER NOT NULL,
                              FIRM VARCHAR(50))
              Table T_FIRM (F_NAME VARCHAR(50) NOT NULL, CITY VARCHAR(50) NOT NULL)
              Table T_EVENTS (E_NAME VARCHAR(50) NOT NULL, E_TS TIMESTAMP NOT NULL)
              Table T_QUOTES (Q_NAME VARCHAR(50) NOT NULL, Q_TS TIMESTAMP NOT NULL,
                              PRICE INTEGER NOT NULL)
            )
            """;

    // one connection per method: nothing a test writes reaches the next (Bazel workplan P3-04)
    private Connection conn;

    @org.junit.jupiter.api.BeforeEach
    void setUp() throws SQLException {
        conn = DUCKDB.open();
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE T_PERSON (NAME VARCHAR NOT NULL, AGE INTEGER NOT NULL,"
                    + " FIRM VARCHAR)");
            st.execute("INSERT INTO T_PERSON VALUES ('Ann', 25, 'ACME'),"
                    + " ('Bob', 35, 'ACME'), ('Cat', 45, 'Widget'), ('Dan', 55, NULL)");
            st.execute("CREATE TABLE T_FIRM (F_NAME VARCHAR NOT NULL, CITY VARCHAR NOT NULL)");
            st.execute("INSERT INTO T_FIRM VALUES ('ACME', 'NYC'), ('Widget', 'SF')");
            st.execute("CREATE TABLE T_EVENTS (E_NAME VARCHAR NOT NULL, E_TS TIMESTAMP NOT NULL)");
            st.execute("INSERT INTO T_EVENTS VALUES"
                    + " ('A', TIMESTAMP '2024-01-01 10:30:00'),"
                    + " ('A', TIMESTAMP '2024-01-01 11:30:00')");
            st.execute("CREATE TABLE T_QUOTES (Q_NAME VARCHAR NOT NULL, Q_TS TIMESTAMP NOT NULL,"
                    + " PRICE INTEGER NOT NULL)");
            st.execute("INSERT INTO T_QUOTES VALUES"
                    + " ('A', TIMESTAMP '2024-01-01 10:00:00', 100),"
                    + " ('A', TIMESTAMP '2024-01-01 11:00:00', 110)");
        }
    }

    @org.junit.jupiter.api.AfterEach
    void tearDown() throws SQLException {
        conn.close();
    }

    private String sqlOf(String query) {
        SqlQuery q = new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable()).lower(Compiler.query(Compiler.compileModel(MODEL), query).expression());
        return DUCKDB.dialect().render(q);
    }

    /** The statement-sequence path (query-level lets). */
    private String sqlOfBody(String query) {
        var ctx = Compiler.compileModel(MODEL);
        var body = new com.legend.compiler.spec.SpecCompiler(ctx).typeQueryBody(
                com.legend.compiler.NameResolver.resolveQuery(
                        com.legend.testing.Own.spec(query)));
        return DUCKDB.dialect().render(new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable()).lower(body));
    }

    /** {@link #exec}'s rows sorted: for a relation queried with no ORDER BY, whose row order is the database's
     *  (Bazel workplan P3-11). A collection keeps its order: use {@link #exec}. */
    private List<String> execUnordered(String sql) throws SQLException {
        List<String> rows = new ArrayList<>(exec(sql));
        rows.sort(null);
        return rows;
    }

    /** Execute; return rows as "cell|cell" strings. */
    private List<String> exec(String sql) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            int n = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder b = new StringBuilder();
                for (int i = 1; i <= n; i++) {
                    if (i > 1) {
                        b.append("|");
                    }
                    b.append(rs.getObject(i));
                }
                rows.add(b.toString());
            }
        }
        return rows;
    }

    private int count(String sql, String kw) {
        int c = 0;
        for (int i = sql.indexOf(kw); i >= 0; i = sql.indexOf(kw, i + kw.length())) c++;
        return c;
    }

    @Test
    @DisplayName("from(runtime) is a pass-through — zero SQL footprint")
    void fromPassThrough() throws SQLException {
        // upstream's from(T[m], PackageableRuntime[1]) (batch 5): a RUNTIME element
        String withFrom = sqlOf("#>{test::DB.T_PERSON}#->filter(x|$x.AGE > 50)"
                + "->from(test::RT)");
        String without = sqlOf("#>{test::DB.T_PERSON}#->filter(x|$x.AGE > 50)");
        assertEquals(without, withFrom, "from() adds nothing to the SQL");
        assertEquals(List.of("Dan|55|null"), exec(withFrom));
    }

    @Test
    @DisplayName("recurse(base, r | step): the database's recursive CTE, the step over the previous round's rows")
    void aRecursionWalksUntilItsStepYieldsNoRow() throws SQLException {
        // meta::legend::lite::recurse (the Cypher island's unbounded variable-length patterns, 2026-10-17): the
        // base's rows and, repeatedly, the step's over the previous round's, until a round yields none; the step
        // reads the expression by its own name, and the database stops the recursion
        String sql = sqlOf("#TDS{n\n1\n}#->meta::legend::lite::recurse(r|$r->filter(x|$x.n < 5)"
                + "->project(~[n:x|$x.n + 1]))->sort(~n->ascending())");
        assertTrue(sql.contains("WITH RECURSIVE __walk0 AS ("), sql);
        assertTrue(sql.contains("UNION ALL"), sql);
        assertEquals(List.of("1", "2", "3", "4", "5"), exec(sql), sql);
    }

    @Test
    @DisplayName("sort by a column whose name another's differs from only by case: the rows in the sorted column's order")
    void aSortByANameAnotherDiffersFromOnlyByCaseOrdersByItsOwnColumn() throws SQLException {
        // the independent audit of lean SQL on DuckDB, M2 (2026-12-05): DuckDB matches an ORDER BY name to a select's
        // aliases without regard to case and takes the last of two silently, so ORDER BY name ordered by Name (B, C,
        // a); the key keeps its expression where its name is not the select's one label of that name
        String sql = sqlOf("#TDS{Name\nB\na\nC\n}#->project(~[name: x|$x.Name->toLower(), Name: x|$x.Name])"
                + "->sort(~name->ascending())");
        assertEquals(List.of("a|a", "b|B", "c|C"), exec(sql), sql);
        String desc = sqlOf("#TDS{Name\nB\na\nC\n}#->project(~[name: x|$x.Name->toLower(), Name: x|$x.Name])"
                + "->sort(~name->descending())");
        assertEquals(List.of("c|C", "b|B", "a|a"), exec(desc), desc);
        // no other label of that name: by the name, the value written once
        String alone = sqlOf("#TDS{Name\nB\na\nC\n}#->project(~[low: x|$x.Name->toLower(), Name: x|$x.Name])"
                + "->sort(~low->ascending())");
        assertEquals(List.of("a|a", "b|B", "c|C"), exec(alone), alone);
        assertEquals(1, count(alone, "lower("), alone);
    }

    @Test
    @DisplayName("THE tenet: filter→select→sort→limit folds into ONE flat SELECT")
    void wholeChainOneSelect() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->filter(x|$x.AGE > 30)"
                + "->select(~[NAME, AGE])"
                + "->sort(~AGE->descending())"
                + "->limit(2)");
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.NAME AS NAME, t0.AGE AS AGE
                FROM T_PERSON AS t0
                WHERE t0.AGE > 30
                ORDER BY t0.AGE DESC NULLS FIRST
                LIMIT 2""", sql);
        assertEquals(List.of("Dan|55", "Cat|45"), exec(sql));
    }

    @Test
    @DisplayName("filter AND-merges with filter; select-then-filter still folds (plain columns)")
    void filterMergesAndSubstitutes() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->filter(x|$x.AGE > 30)"
                + "->select(~[NAME, AGE])"
                + "->filter(x|$x.AGE < 50)");
        assertEquals(1, count(sql, "SELECT"), "still one SELECT: " + sql);
        String where = sql.lines().filter(l -> l.startsWith("WHERE")).findFirst().orElseThrow();
        assertEquals("WHERE t0.AGE > 30 AND t0.AGE < 50", where, "both predicates AND-merged");
        assertEquals(List.of("Bob|35", "Cat|45"), exec(sql), "full result equality");
    }

    @Test
    @DisplayName("filter after limit ISOLATES — filtering does not commute with truncation")
    void filterAfterLimitIsolates() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->sort(~AGE->ascending())->limit(2)"
                + "->filter(x|$x.AGE > 30)");
        assertEquals(2, count(sql, "SELECT"), "boundary: exactly 2 SELECTs: " + sql);
        assertEquals(List.of("Bob|35|ACME"), exec(sql));
    }

    @Test
    @DisplayName("rename lowers to a flat explicit projection, renamed column IN PLACE")
    void renameFlat() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->rename(~NAME, ~FULL_NAME)");
        // Column ORDER pins position preservation: T-Z+V is SET arithmetic
        // (no order); the engine renders the renamed column where it stood
        // (corpus row-data pin: restrict(['lastName','averageAge'])
        // ->renameColumns(lastName->name) keeps name FIRST) — SQL and typed
        // schema must agree, since executors read columns by index.
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.NAME AS FULL_NAME, t0.AGE AS AGE, t0.FIRM AS FIRM
                FROM T_PERSON AS t0""", sql);
        assertEquals(List.of("Ann|25|ACME", "Bob|35|ACME", "Cat|45|Widget", "Dan|55|null"),
                execUnordered(sql));
    }

    @Test
    @DisplayName("rename→filter-on-new-name folds via substitution: one SELECT")
    void renameThenFilterSubstitutes() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->rename(~AGE, ~YEARS)"
                + "->filter(x|$x.YEARS > 50)");
        assertEquals(1, count(sql, "SELECT"), "substitution keeps it flat: " + sql);
        assertEquals(List.of("Dan|55|null"), exec(sql));
    }

    @Test
    @DisplayName("distinct folds; distinct-then-sort folds; sort-then-distinct isolates")
    void distinctBoundaries() throws SQLException {
        String flat = sqlOf("#>{test::DB.T_PERSON}#->select(~FIRM)->distinct()"
                + "->sort(~FIRM->ascending())");
        assertEquals(1, count(flat, "SELECT"), "distinct before sort is flat: " + flat);
        // PURE-lane sort (colspec API, the null-largest stamp — §7 two-spec
        // split, 2026-09-01): null-largest, ASC NULLS LAST spelled
        // explicitly; the ENGINE lane's bare keys render nulls-low at
        // the execution dialect instead
        assertEquals(List.of("ACME", "Widget", "null"), exec(flat), "deduped AND sorted values");

        // Full-row dedup COMMUTES with sort — G desugars distinct() to all
        // columns, so this stays FLAT (leaner than master, still correct).
        String stillFlat = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->ascending())->distinct()");
        assertEquals(1, count(stillFlat, "SELECT"), "whole-row distinct commutes with sort: " + stillFlat);
        assertEquals(4, exec(stillFlat).size());

        // NARROWING dedup after sort would drop the ORDER BY column under
        // DISTINCT (invalid SQL) — must isolate.
        String nested = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->ascending())->distinct(~[FIRM])");
        assertEquals(2, count(nested, "SELECT"), "narrowing distinct after sort isolates: " + nested);
        assertEquals(List.of("ACME", "Widget", "null"),
                exec(nested).stream().sorted(java.util.Comparator.nullsLast(
                        java.util.Comparator.naturalOrder())).toList(),
                "exactly the three distinct firms");
    }

    @Test
    @DisplayName("a deduplicating union keeps every column: a column read by no one still distinguishes its rows (L10)")
    void dedupUnionKeepsUnreadColumns() throws SQLException {
        // the four persons, concatenated with themselves and deduplicated over the whole row: four rows; FIRM alone is
        // read after, so pruning the union's unread columns would deduplicate over FIRM and answer three (L10,
        // 2026-11-18: until then only legend-engine's union frame name kept this union whole; the rule is the product's)
        SqlQuery lowered = new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable())
                .lower(Compiler.query(Compiler.compileModel(MODEL),
                        "#>{test::DB.T_PERSON}#->select(~[NAME, FIRM])"
                                + "->concatenate(#>{test::DB.T_PERSON}#->select(~[NAME, FIRM]))->distinct()->select(~FIRM)")
                        .expression());
        // the product's pruning, as its planner applies it (ProductLoweringForms.computedPruning)
        String sql = DUCKDB.dialect().render(SubselectPrune.prune(lowered, true));
        assertEquals(4, exec(sql).size(), "four persons, each its row: " + sql);
    }

    @Test
    @DisplayName("slice/drop map to LIMIT/OFFSET; second slicing isolates")
    void slicing() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->ascending())->slice(1, 3)");
        assertEquals(1, count(sql, "SELECT"));
        assertEquals(List.of("Bob|35|ACME", "Cat|45|Widget"), exec(sql));

        String nested = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->ascending())"
                + "->drop(1)->drop(1)");
        assertEquals(2, count(nested, "SELECT"), "drop-of-drop isolates: " + nested);
        assertEquals(List.of("Cat|45|Widget", "Dan|55|null"), exec(nested));
    }

    @Test
    @DisplayName("scalar semantics ride through: isEmpty→IS NULL, string plus→concat")
    void scalarSemantics() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->filter(x|$x.FIRM->isEmpty())");
        assertEquals(List.of("Dan|55|null"), exec(sql));

        String concat = sqlOf("#>{test::DB.T_PERSON}#"
                + "->filter(x|($x.NAME + '!') == 'Ann!')");
        assertEquals(List.of("Ann|25|ACME"), exec(concat));
    }

    @Test
    @DisplayName("empty TDS keeps its schema with ZERO rows (WHERE 1=0 gate)")
    void emptyTds() throws SQLException {
        String sql = sqlOf("#TDS\n  id, name\n#->select(~[id, name])");
        assertEquals(List.of(), exec(sql), "no rows survive the 1=0 gate");
        try (var st = conn.createStatement(); var rs = st.executeQuery(sql)) {
            assertEquals("id", rs.getMetaData().getColumnName(1), "schema survives");
            assertEquals("name", rs.getMetaData().getColumnName(2));
        }
    }

    @Test
    @DisplayName("unregistered scalar overload fails LOUDLY naming the signature")
    void unregisteredOverloadThrows() {
        // removeAllOptimized LEFT Pure.java (upstream boundary batch 4): the
        // prelude carries upstream's native declaration respelled, so the
        // call resolves and type-checks and fails at lowering as NOT
        // IMPLEMENTED, naming the function — the catalog registration bug
        // (IllegalState) is PipelineStageFailureTest.unregisteredScalar's
        com.legend.error.NotImplementedException ex = org.junit.jupiter.api.Assertions.assertThrows(
                com.legend.error.NotImplementedException.class,
                () -> sqlOf("#>{test::DB.T_PERSON}#->filter(x|"
                        + "['a','b']->removeAllOptimized(['a'])->size() > 1)"));
        org.junit.jupiter.api.Assertions.assertTrue(
                String.valueOf(ex.getMessage()).contains("removeAllOptimized"),
                "error names the overload; got: " + ex.getMessage());
    }

    @Test
    @DisplayName("groupBy folds: keys+aggs replace projections, ONE SELECT")
    void groupByFlat() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->filter(x|$x.AGE > 20)"
                + "->groupBy(~FIRM, ~total : x|$x.AGE : y|$y->sum())");
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.FIRM AS FIRM, SUM(t0.AGE) AS total
                FROM T_PERSON AS t0
                WHERE t0.AGE > 20
                GROUP BY t0.FIRM
                """.strip(), sql);
        assertEquals(List.of("ACME|60", "Widget|45", "null|55"),
                exec(sql + "\nORDER BY t0.FIRM"), "grouped sums");
    }

    @Test
    @DisplayName("HAVING goes live: filter after groupBy folds as HAVING with the agg expr")
    void filterAfterGroupByIsHaving() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->groupBy(~FIRM, ~total : x|$x.AGE : y|$y->sum())"
                + "->filter(x|$x.total > 50)");
        assertEquals(1, count(sql, "SELECT"), "HAVING keeps it flat: " + sql);
        String having = sql.lines().filter(l -> l.startsWith("HAVING")).findFirst().orElseThrow();
        assertEquals("HAVING SUM(t0.AGE) > 50", having,
                "the aggregate EXPRESSION substitutes into HAVING");
        assertEquals(List.of("ACME|60", "null|55"),
                exec(sql + "\nORDER BY 1"), "only groups above 50");
    }

    @Test
    @DisplayName("filter on a group KEY also folds to HAVING (standard SQL)")
    void filterOnGroupKeyIsHaving() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->groupBy(~FIRM, ~n : x|$x : y|$y->count())"
                + "->filter(x|$x.FIRM == 'ACME')");
        assertEquals(1, count(sql, "SELECT"));
        assertEquals(List.of("ACME|2"), exec(sql));
    }

    @Test
    @DisplayName("aggregate collapses to one row, no GROUP BY clause")
    void aggregateOneRow() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->aggregate(~avgAge : x|$x.AGE : y|$y->average())");
        assertEquals("""
                SELECT AVG(1.0 * t0.AGE) AS avgAge
                FROM T_PERSON AS t0""", sql);
        assertEquals(List.of("40.0"), exec(sql));
    }

    @Test
    @DisplayName("extend after LIMIT is computed for the kept rows: nested, the order carried out")
    void extendAfterLimitIsComputedForTheKeptRows() throws SQLException {
        // IQ island, 2026-10-16 (the user's decision; this pin moved from "extend commutes with LIMIT -- appends stay
        // flat"): an extend commutes with a limit in its values, not in its errors. Flat, the database computed it for
        // every row before its top-N, so a column that raises for a dropped row raised
        String sql = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->ascending())->limit(2)"
                + "->extend(~doubled : x|$x.AGE * 2)");
        assertEquals(2, count(sql, "SELECT"), "the extend over the truncated subselect: " + sql);
        assertEquals(2, count(sql, "ORDER BY"), "the subselect's order carried onto the select over it: " + sql);
        assertEquals(List.of("Ann|25|ACME|50", "Bob|35|ACME|70"), exec(sql));
        String raising = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->ascending())->limit(2)"
                + "->extend(~n : x|if($x.AGE > 40, |$x.NAME->parseInteger(), |$x.AGE))");
        assertEquals(List.of("Ann|25|ACME|25", "Bob|35|ACME|35"), exec(raising),
                "Cat's and Dan's names are no integers: computed only for the rows the limit keeps");
    }

    @Test
    @DisplayName("extend after LIMIT folds where isolating would lose the order or the names")
    void extendAfterLimitFoldsWhereIsolationLoses() throws SQLException {
        // 2026-10-16 (the IQ landing's review): two names apart only in case (DuckDB binds a read of either to the
        // first), and an order whose key the select no longer shows: isolated, the subselect lost one or the other
        String cased = sqlOf("#>{test::DB.T_PERSON}#->extend(~age : x|$x.AGE + 1)->sort(~AGE->ascending())"
                + "->limit(2)->extend(~d : x|$x.age * 2)");
        assertEquals(1, count(cased, "SELECT"), cased);
        assertEquals(List.of("Ann|25|ACME|26|52", "Bob|35|ACME|36|72"), exec(cased));
        String projected = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->descending())->select(~[NAME])->limit(2)"
                + "->extend(~n : x|$x.NAME + '!')");
        assertEquals(1, count(projected, "SELECT"), projected);
        assertEquals(List.of("Dan|Dan!", "Cat|Cat!"), exec(projected));
    }

    @Test
    @DisplayName("extend-on-extend chains flat; computed ref inlines the scalar")
    void extendChains() throws SQLException {
        String flat = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(~a : x|$x.AGE + 1)->extend(~b : x|$x.AGE + 2)");
        assertEquals(1, count(flat, "SELECT"), "independent extends fold: " + flat);

        String nested = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(~a : x|$x.AGE + 1)->extend(~b : x|$x.a * 2)");
        assertEquals(1, count(nested, "SELECT"),
                "ref to a computed column INLINES the scalar expression"
                        + " (engine one-flat-select; the enum decode"
                        + " inversion pins the policy): " + nested);
        assertEquals(List.of("Ann|25|ACME|26|52"),
                exec(nested + "\nLIMIT 1"));
    }

    @Test
    @DisplayName("project replaces columns with computed ones")
    void projectComputed() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->project(~[who : x|$x.NAME, older : x|$x.AGE + 10])");
        assertEquals("""
                SELECT t0.NAME AS who, t0.AGE + 10 AS older
                FROM T_PERSON AS t0""", sql);
        assertEquals(List.of("Ann|35", "Bob|45", "Cat|55", "Dan|65"), execUnordered(sql));
    }

    @Test
    @DisplayName("concatenate: bare UNION ALL, zero wrapper SELECTs; folds under later ops")
    void concatenateShapes() throws SQLException {
        String bare = sqlOf("#>{test::DB.T_PERSON}#->concatenate(#>{test::DB.T_PERSON}#)");
        assertEquals(2, count(bare, "SELECT"), "two branches, NO wrapper: " + bare);
        assertEquals(8, exec(bare).size());

        String filtered = sqlOf("#>{test::DB.T_PERSON}#"
                + "->concatenate(#>{test::DB.T_PERSON}#)"
                + "->filter(x|$x.AGE > 50)");
        assertEquals(3, count(filtered, "SELECT"), "union wraps once, filter folds on top: " + filtered);
        assertEquals(List.of("Dan|55|null", "Dan|55|null"), exec(filtered));
    }

    // ---- windows: extend(over(...)) — the QUALIFY slot's end-to-end debut ----

    @Test
    @DisplayName("window extend folds: ROW_NUMBER with partition+order, ONE SELECT")
    void windowExtendFlat() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(over(~FIRM, ~AGE->descending()), ~rn : {p, w, r | $p->rowNumber($r)})");
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.NAME AS NAME, t0.AGE AS AGE, t0.FIRM AS FIRM, ROW_NUMBER() OVER (PARTITION BY t0.FIRM ORDER BY t0.AGE DESC NULLS FIRST) AS rn
                FROM T_PERSON AS t0""", sql);
        assertEquals(List.of("Bob|35|ACME|1", "Ann|25|ACME|2", "Cat|45|Widget|1", "Dan|55|null|1"),
                exec(sql + "\nORDER BY t0.FIRM NULLS LAST, rn"));
    }

    @Test
    @DisplayName("QUALIFY goes live: filter on a window column folds, no subquery")
    void filterOnWindowColumnIsQualify() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(over(~FIRM, ~AGE->descending()), ~rn : {p, w, r | $p->rowNumber($r)})"
                + "->filter(x|$x.rn == 1)");
        assertEquals(1, count(sql, "SELECT"), "QUALIFY keeps it flat: " + sql);
        String qualify = sql.lines().filter(l -> l.startsWith("QUALIFY")).findFirst().orElseThrow();
        assertEquals("QUALIFY ROW_NUMBER() OVER (PARTITION BY t0.FIRM"
                        + " ORDER BY t0.AGE DESC NULLS FIRST) = 1", qualify,
                "the window EXPRESSION substitutes into QUALIFY");
        assertEquals(List.of("Bob|35|ACME|1", "Cat|45|Widget|1", "Dan|55|null|1"),
                exec(sql + "\nORDER BY t0.AGE"), "oldest per firm");
    }

    @Test
    @DisplayName("windowed aggregate with a running frame executes correctly")
    void windowedAggWithFrame() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(over(~FIRM, [ascending(~AGE)], rows(unbounded(), 0)),"
                + " ~running : {p, w, r | $r.AGE} : y|$y->sum())");
        assertEquals(1, count(sql, "SELECT"));
        assertTrue(sql.contains("SUM(t0.AGE) OVER (PARTITION BY t0.FIRM ORDER BY t0.AGE NULLS LAST"
                        + " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"),
                "frame renders: " + sql);
        assertEquals(List.of("Ann|25|ACME|25", "Bob|35|ACME|60", "Cat|45|Widget|45", "Dan|55|null|55"),
                exec(sql + "\nORDER BY t0.AGE"), "running total per firm");
    }

    @Test
    @DisplayName("an operator run over a NULLABLE store column is the SQL chain (engine semantics, StoreLane)")
    void operatorRunOverStoreColumnIsTheChain() throws SQLException {
        // FIRM is nullable ([0..1]): `FIRM + '!'` is refused (as on engine), and with
        // ->toOne() the run is the SQL chain: the database's concat decides the empty row
        // (docs/MULTIPLICITY_AUDIT_2026_08_20.md §4)
        String sql = sqlOf("#>{test::DB.T_PERSON}#->extend(~tag : r|$r.FIRM->toOne() + '!')");
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        // (the toOne() its check, COALESCE(value, raise): Dan has no firm, so Pure's error is raised for his row --
        // 2026-12-05, the product fixes' round 4; until then the NULL flowed and concat answered '!')
        assertEquals("""
                SELECT t0.NAME AS NAME, t0.AGE AS AGE, t0.FIRM AS FIRM, concat(coalesce(t0.FIRM, \
                error(chr(31) || ('\034LG#1') || chr(31))), '!') AS tag
                FROM T_PERSON AS t0""", sql);
        Exception dan = assertThrows(Exception.class, () -> exec(sql));
        assertTrue(String.valueOf(dan.getMessage()).contains("\034LG#1"), "Dan's toOne() check raised: " + dan.getMessage());
    }

    @Test
    @DisplayName("an operator run is its shape: plus([a, b]) and [a, b]->plus() are a + b, as one call to the engine")
    void anOperatorRunIsItsShape() throws SQLException {
        // legend-engine's and legend-pure's parsers build `a + b` as plus([a, b]), and a model given as JSON carries no
        // spelling, so the compiler reads none (leg 8, step 2): the written call and the arrow over a literal are the
        // same run, the same SQL
        String infix = sqlOf("#>{test::DB.T_PERSON}#->extend(~tag : r|$r.FIRM->toOne() + '!')");
        assertEquals(infix, sqlOf("#>{test::DB.T_PERSON}#->extend(~tag : r|plus([$r.FIRM->toOne(), '!']))"));
        assertEquals(infix, sqlOf("#>{test::DB.T_PERSON}#->extend(~tag : r|[$r.FIRM->toOne(), '!']->plus())"));
    }

    @Test
    @DisplayName("an operator run over a possibly-empty value is refused, as legend-engine and legend-pure refuse it")
    void operatorRunOverPossiblyEmptyIsRefused() {
        // plus([[]->first(), 1]): a literal of more than one value takes each element [1]
        Exception e = org.junit.jupiter.api.Assertions.assertThrows(Exception.class,
                () -> sqlOf("#>{test::DB.T_PERSON}#->extend(~n : r|[]->first() + 1)"));
        assertTrue(e.getMessage().contains("Collection element must have a multiplicity [1]"), e.getMessage());
        e = org.junit.jupiter.api.Assertions.assertThrows(Exception.class,
                () -> sqlOf("#>{test::DB.T_PERSON}#->extend(~tag : r|$r.FIRM + '!')"));
        assertTrue(e.getMessage().contains("found [0..1]"), e.getMessage());
    }

    @Test
    @DisplayName("lag with property access + toOne wrapper lowers through scalar composition")
    void lagComposesInScalars() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(over([ascending(~AGE)]),"
                + " ~delta : {p, w, r | $r.AGE - $p->lag($r).AGE->toOne()})");
        assertEquals(1, count(sql, "SELECT"));
        // (the toOne() its check, COALESCE(value, raise), the LAG read once: 2026-12-05, the product fixes' round 4)
        assertTrue(sql.contains("t0.AGE - coalesce(LAG(t0.AGE) OVER (ORDER BY t0.AGE NULLS LAST), error("),
                "lag column from the property access, its toOne() checked: " + sql);
        // Ann, the first, has no row before: her lag's toOne() raises Pure's error (until 2026-12-05 it flowed NULL)
        Exception ann = assertThrows(Exception.class, () -> exec(sql + "\nORDER BY t0.AGE"), "the first row's lag is empty");
        assertTrue(String.valueOf(ann.getMessage()).contains("\034LG#1"), "Ann's lag's toOne() check raised: " + ann.getMessage());
    }

    @Test
    @DisplayName("whole-relation agg extend: SUM(x) OVER (), flat")
    void extendAggOverAll() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(~total : x|$x.AGE : y|$y->sum())");
        assertEquals(1, count(sql, "SELECT"));
        assertTrue(sql.contains("SUM(t0.AGE) OVER ()"), sql);
        assertEquals(List.of("Ann|25|ACME|160"), exec(sql + "\nORDER BY t0.AGE\nLIMIT 1"));
    }

    @Test
    @DisplayName("MATRIX: every over() form renders its OVER clause and executes")
    void overFormMatrix() throws SQLException {
        String[][] cases = {
            // over form fragment                      expected OVER text
            {"over(~FIRM)",
             "OVER (PARTITION BY t0.FIRM)"},
            {"over(~FIRM, [ascending(~AGE)])",
             "OVER (PARTITION BY t0.FIRM ORDER BY t0.AGE NULLS LAST)"},
            {"over(~[FIRM, NAME])",
             "OVER (PARTITION BY t0.FIRM, t0.NAME)"},
            {"over(~[FIRM, NAME], [descending(~AGE)])",
             "OVER (PARTITION BY t0.FIRM, t0.NAME ORDER BY t0.AGE DESC NULLS FIRST)"},
            {"over([descending(~AGE)])",
             "OVER (ORDER BY t0.AGE DESC NULLS FIRST)"},
            {"over([ascending(~NAME), descending(~AGE)])",
             "OVER (ORDER BY t0.NAME NULLS LAST, t0.AGE DESC NULLS FIRST)"},
        };
        for (String[] c : cases) {
            String sql = sqlOf("#>{test::DB.T_PERSON}#->extend(" + c[0]
                    + ", ~n : {p, w, r | $p->rowNumber($r)})");
            assertTrue(sql.contains(c[1]), () -> c[0] + " must render " + c[1] + "; got: " + sql);
            assertEquals(4, exec(sql).size(), () -> c[0] + " must execute");
        }
    }

    @Test
    @DisplayName("MATRIX: every frame bound combination renders and executes")
    void frameBoundMatrix() throws SQLException {
        String[][] cases = {
            {"rows(-1, 0)", "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"},
            {"rows(-2, -1)", "ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING"},
            {"rows(0, 1)", "ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING"},
            {"rows(1, 2)", "ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING"},
            {"rows(-1, 1)", "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"},
            {"rows(unbounded(), 0)", "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"},
            {"rows(0, unbounded())", "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING"},
            {"rows(unbounded(), unbounded())",
             "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"},
            {"_range(-2, 0)", "RANGE BETWEEN 2 PRECEDING AND CURRENT ROW"},
        };
        for (String[] c : cases) {
            String sql = sqlOf("#>{test::DB.T_PERSON}#->extend(over(~FIRM, [ascending(~AGE)], " + c[0]
                    + "), ~s : {p, w, r | $r.AGE} : y|$y->sum())");
            assertTrue(sql.contains(c[1]), () -> c[0] + " must render " + c[1] + "; got: " + sql);
            assertEquals(4, exec(sql).size(), () -> c[0] + " must execute on DuckDB");
        }
    }

    @Test
    @DisplayName("frame SEMANTICS: forward-looking frame sums the remaining rows")
    void forwardFrameSemantics() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(over(~FIRM, [ascending(~AGE)], rows(0, unbounded())),"
                + " ~remaining : {p, w, r | $r.AGE} : y|$y->sum())");
        assertEquals(List.of("Ann|25|ACME|60", "Bob|35|ACME|35", "Cat|45|Widget|45", "Dan|55|null|55"),
                exec(sql + "\nORDER BY t0.AGE"),
                "each row sums itself + everything AFTER it in its partition");
    }

    @Test
    @DisplayName("window after limit ISOLATES — the window must see the truncated set")
    void windowAfterLimitIsolates() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->sort(~AGE->ascending())->limit(2)"
                + "->extend(over(~FIRM), ~n : {p, w, r | $p->rowNumber($r)})");
        assertEquals(2, count(sql, "SELECT"), "boundary: " + sql);
        assertEquals(2, exec(sql).size(), "window ran over the 2 surviving rows");
    }

    // ---- joins: structural JoinTree source, per-side variable binding ----

    @Test
    @DisplayName("join: tables join DIRECTLY — one SELECT, inline ON, no side wrapping")
    void joinFlat() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->join(#>{test::DB.T_FIRM}#,"
                + " JoinKind.INNER, {p, f | $p.FIRM == $f.F_NAME})");
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.NAME AS NAME, t0.AGE AS AGE, t0.FIRM AS FIRM, t1.F_NAME AS F_NAME, t1.CITY AS CITY
                FROM T_PERSON AS t0
                JOIN T_FIRM AS t1 ON t0.FIRM = t1.F_NAME""", sql);
        assertEquals(List.of("Ann|25|ACME|ACME|NYC", "Bob|35|ACME|ACME|NYC",
                "Cat|45|Widget|Widget|SF"), exec(sql + "\nORDER BY t0.AGE"));
    }

    @Test
    @DisplayName("LEFT join keeps unmatched rows (Dan, null firm)")
    void leftJoinKeepsUnmatched() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->join(#>{test::DB.T_FIRM}#,"
                + " JoinKind.LEFT, {p, f | $p.FIRM == $f.F_NAME})");
        assertTrue(sql.contains("LEFT OUTER JOIN"), sql);
        assertEquals(List.of("Dan|55|null|null|null"),
                exec(sql + "\nORDER BY t0.AGE").subList(3, 4));
    }

    @Test
    @DisplayName("prefix join renames EVERY right column explicitly")
    void prefixJoinRenames() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->join(#>{test::DB.T_FIRM}#,"
                + " JoinKind.INNER, {p, f | $p.FIRM == $f.F_NAME}, 'f_')");
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.NAME AS NAME, t0.AGE AS AGE, t0.FIRM AS FIRM, t1.F_NAME AS f_F_NAME, t1.CITY AS f_CITY
                FROM T_PERSON AS t0
                JOIN T_FIRM AS t1 ON t0.FIRM = t1.F_NAME""", sql);
        assertEquals(3, exec(sql).size());
    }

    @Test
    @DisplayName("filter after join FOLDS: WHERE resolves to the correct SIDE alias")
    void joinThenFilterFolds() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->join(#>{test::DB.T_FIRM}#,"
                + " JoinKind.INNER, {p, f | $p.FIRM == $f.F_NAME})"
                + "->filter(x|$x.CITY == 'NYC')");
        assertEquals(1, count(sql, "SELECT"), "folds onto the join select: " + sql);
        assertTrue(sql.contains("WHERE t1.CITY = 'NYC'"),
                "the ref resolves to the RIGHT side's alias: " + sql);
        assertEquals(List.of("Ann|25|ACME|ACME|NYC", "Bob|35|ACME|ACME|NYC"),
                exec(sql + "\nORDER BY t0.AGE"));
    }

    @Test
    @DisplayName("a filtered side wraps ONCE; the plain side joins directly")
    void filteredSideWrapsOnce() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->filter(x|$x.AGE > 30)"
                + "->join(#>{test::DB.T_FIRM}#, JoinKind.INNER, {p, f | $p.FIRM == $f.F_NAME})");
        assertEquals(2, count(sql, "SELECT"), "left wraps (it has a WHERE), right does not: " + sql);
        assertTrue(sql.contains("JOIN T_FIRM AS"), "right side joins directly: " + sql);
        assertEquals(List.of("Bob|35|ACME|ACME|NYC", "Cat|45|Widget|Widget|SF"),
                exec(sql + "\nORDER BY AGE"));
    }

    @Test
    @DisplayName("asOfJoin: ASOF LEFT JOIN picks the latest quote at-or-before each event")
    void asOfJoinExecutes() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_EVENTS}#->asOfJoin(#>{test::DB.T_QUOTES}#,"
                + " {e, q | $e.E_TS >= $q.Q_TS})");
        assertTrue(sql.contains("ASOF LEFT JOIN T_QUOTES AS t1 ON t0.E_TS >= t1.Q_TS"), sql);
        assertEquals(List.of(
                "A|2024-01-01 10:30:00.0|A|2024-01-01 10:00:00.0|100",
                "A|2024-01-01 11:30:00.0|A|2024-01-01 11:00:00.0|110"),
                exec(sql + "\nORDER BY t0.E_TS"), "each event gets its latest prior quote");
    }

    // ---- scalar roots, from(), flatten ----

    @Test
    @DisplayName("REAL pure 4-arg window aggregate: average(p, w, r, ~col) -> AVG(col) OVER (...)")
    void fourArgWindowAverage() throws SQLException {
        // Verbatim real-pure signature (core_functions_standard/math/
        // aggregator/average.pure) — the engine-lite 3-arg row-returning
        // forms were made up and are gone.
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->extend(over(~FIRM), ~avgAge:{p,w,r|$p->average($w, $r, ~AGE)})");
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("SELECT t0.NAME AS NAME, t0.AGE AS AGE, t0.FIRM AS FIRM, AVG(t0.AGE) OVER (PARTITION BY t0.FIRM) AS avgAge\n"
                + "FROM T_PERSON AS t0", sql);
        assertEquals(4, exec(sql).size());
    }

    @Test
    @DisplayName("multi-statement lambda query: let-chains bind forward, last statement is the value")
    void letChainQuery() throws SQLException {
        String sql = sqlOfBody("|let first = 'John'; let last = 'Smith';"
                + " let full = $first + ' ' + $last; $full;");
        assertEquals("SELECT concat('John', ' ', 'Smith') AS value", sql,
                "lets substitute through; ONE flat scalar select");
        assertEquals(List.of("John Smith"), exec(sql));
    }

    @Test
    @DisplayName("SCALAR result shape: bare scalar query is a FROM-less SELECT")
    void scalarRoot() throws SQLException {
        String sql = sqlOf("1 + 1");
        assertEquals("SELECT 1 + 1 AS value", sql);
        assertEquals(List.of("2"), exec(sql));
        assertEquals(List.of("7"), exec(sqlOf("1 + 2 * 3")),
                "REAL Pure precedence: * binds tighter (engine-lite's flat grammar gave 9)");
        assertEquals(List.of("true"), exec(sqlOf("true || true && false")),
                "&& binds tighter than || (flat grammar gives false)");
    }

    @Test
    @DisplayName("flatten explodes a variant column via UNNEST; other columns ride along")
    void flattenVariant() throws SQLException {
        try (var st = conn.createStatement()) {
            st.execute("CREATE TABLE T_ORDERS (ID INTEGER NOT NULL, ITEMS VARCHAR)");
            st.execute("INSERT INTO T_ORDERS VALUES (1, '[10, 20]'), (2, '[30]'), (3, NULL)");
        }
        String model = """
                ###Relational
                Database test::DB
                (
                  Table T_ORDERS (ID INTEGER NOT NULL, ITEMS SEMISTRUCTURED)
                )
                """;
        SqlQuery q = new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable()).lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB.T_ORDERS}#->flatten(~ITEMS)").expression());
        String sql = DUCKDB.dialect().render(q);
        assertEquals(1, count(sql, "SELECT"), "flatten folds: " + sql);
        // the elements keep JSON's null (a JSON[] cast made it SQL's NULL), and a non-array is toMany's error
        assertTrue(sql.contains("UNNEST(" + ELEMENTS.apply("ITEMS") + ") AS ITEMS"), sql);
        assertEquals(List.of("1|10", "1|20", "2|30"), exec(sql + "\nORDER BY ID, ITEMS"),
                "rows explode per element; NULL list yields no rows");
    }

    @Test
    @DisplayName("fold strategies: concat, same-type reduce, map-reduce — executed")
    void foldStrategies() throws SQLException {
        // SameType: running sum with init.
        assertEquals(List.of("7"), exec(sqlOf("[1, 2, 4]->fold({e, a | $e + $a}, 0)")));
        // CollectionBuild (G can't decompose the mixed-type body): sum of lengths.
        assertEquals(List.of("6"), exec(sqlOf(
                "['ab', 'cdef']->fold({e, a | $e->length() + $a}, 0)")));
        // Concatenation: accumulate the source onto init. The fold's shared
        // multiplicity variable WIDENS covariantly (init [1], body [*] -> [*],
        // real pure) — the result is a COLLECTION, one row per element.
        assertEquals(List.of("9", "1", "2"), exec(sqlOf(
                "[1, 2]->fold({e, a | $a->add($e)}, [9])")));
    }

    @Test
    @DisplayName("pivot: DuckDB native PIVOT ... ON ... USING, executed")
    void pivotNative() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#"
                + "->pivot(~FIRM, ~total : x|$x.AGE : y|$y->sum())");
        // The USING alias carries '_|__total' so DuckDB's value_alias
        // naming yields real pure's value__|__total pivot columns.
        // ON columns quote unconditionally (corpus-pinned emission).
        assertTrue(sql.contains("PIVOT") && sql.contains("ON \"FIRM\"")
                && sql.contains("USING SUM(AGE) AS \"_|__total\""), sql);
        // Columns: NAME + one per firm value (ACME, Widget, NULL bucket).
        List<String> rows = exec(sql + "\nORDER BY NAME");
        assertEquals(4, rows.size(), "one row per person name: " + rows);
    }

    // ---- variant navigation: get / to(@T) / toMany(@T) ----

    @Test
    @DisplayName("variant get chain + to(@T): -> hops, ->> under the scalar cast")
    void variantGetChain() throws SQLException {
        try (var st = conn.createStatement()) {
            st.execute("CREATE TABLE T_DOCS (ID INTEGER NOT NULL, PAYLOAD VARCHAR)");
            st.execute("INSERT INTO T_DOCS VALUES"
                    + " (1, '{\"items\": [{\"sku\": \"A-7\"}], \"qty\": 3}'),"
                    + " (2, '{\"items\": [{\"sku\": \"B-2\"}], \"qty\": 5}')");
        }
        String model = """
                ###Relational
                Database test::DB
                (
                  Table T_DOCS (ID INTEGER NOT NULL, PAYLOAD SEMISTRUCTURED)
                )
                """;
        SqlQuery q = new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable()).lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB.T_DOCS}#->extend(~sku : x |"
                        + " $x.PAYLOAD->get('items')->get(0)->get('sku')->to(@String))").expression());
        String sql = DUCKDB.dialect().render(q);
        // -> hops parenthesize (the JSON arrow collides with DuckDB's lambda
        // arrow inside list lambdas); an INTEGER key takes the arrow too, never a
        // subscript (a native LIST's subscript is 1-based: VARIANT_STORAGE_CENSUS D1).
        assertTrue(sql.contains(
                "CAST((((t0.PAYLOAD -> 'items') -> 0) ->> 'sku') AS VARCHAR) AS sku"),
                "-> hops, arrow index, ->> at the conversion: " + sql);
        assertEquals(List.of("1|A-7", "2|B-2"),
                exec("SELECT ID, sku FROM (" + sql + ")\nORDER BY ID"));

        // the same Pure over the same data stored NATIVELY (a STRUCT holding a LIST of
        // STRUCTs), declared SEMISTRUCTURED alike: the same rows
        try (var st = conn.createStatement()) {
            st.execute("CREATE TABLE T_DOCS_N AS SELECT ID, CAST(PAYLOAD AS"
                    + " STRUCT(items STRUCT(sku VARCHAR)[], qty INTEGER)) AS PAYLOAD FROM T_DOCS");
        }
        String nativeSql = DUCKDB.dialect().render(new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable())
                .lower(Compiler.query(Compiler.compileModel(model.replace("T_DOCS", "T_DOCS_N")), "#>{test::DB.T_DOCS_N}#->extend(~sku : x |"
                                + " $x.PAYLOAD->get('items')->get(0)->get('sku')->to(@String))").expression()));
        assertEquals(List.of("1|A-7", "2|B-2"),
                exec("SELECT ID, sku FROM (" + nativeSql + ")\nORDER BY ID"), "native storage: " + nativeSql);
    }

    @Test
    @DisplayName("a whole stored Variant reads as JSON whatever the storage: VARCHAR text, JSON, a native STRUCT")
    void wholeVariantReadsAsJsonInEveryStorage() throws SQLException {
        createVariantStorages();
        List<List<String>> answers = new ArrayList<>();
        for (String table : List.of("T_VS", "T_VJ", "T_VN")) {
            String model = "###Relational\nDatabase test::DB ( Table " + table
                    + " (ID INTEGER NOT NULL, V SEMISTRUCTURED) )\n";
            String projected = DUCKDB.dialect().render(new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable())
                    .lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB." + table + "}#->select(~[ID, V])").expression()));
            // the whole value is read as JSON, under its own name; navigation is not
            assertTrue(projected.contains("CAST(t0.V AS JSON) AS V"), projected);
            String grouped = DUCKDB.dialect().render(new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable())
                    .lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB." + table + "}#->groupBy(~[V], ~[n : x | $x.ID : y | $y->count()])").expression()));
            List<String> rows = new ArrayList<>(exec("SELECT ID, CAST(V AS VARCHAR) FROM (" + projected + ") ORDER BY ID"));
            rows.addAll(exec("SELECT CAST(V AS VARCHAR), n FROM (" + grouped + ") ORDER BY n DESC"));
            answers.add(rows);
        }
        assertEquals(List.of("1|{\"a\":1,\"b\":\"x\"}", "2|{\"a\":1,\"b\":\"x\"}", "3|{\"a\":2,\"b\":null}",
                "{\"a\":1,\"b\":\"x\"}|2", "{\"a\":2,\"b\":null}|1"), answers.get(0));
        assertEquals(answers.get(0), answers.get(1), "JSON storage");
        assertEquals(answers.get(0), answers.get(2), "native STRUCT storage");
    }

    /** One Variant column held three ways: JSON text in a VARCHAR, DuckDB JSON, a native STRUCT. */
    private void createVariantStorages() throws SQLException {
        try (var st = conn.createStatement()) {
            st.execute("CREATE TABLE T_VS (ID INTEGER NOT NULL, V VARCHAR)");
            st.execute("INSERT INTO T_VS VALUES (1, '{\"a\":1,\"b\":\"x\"}'), (2, '{\"a\":1,\"b\":\"x\"}'),"
                    + " (3, '{\"a\":2,\"b\":null}')");
            st.execute("CREATE TABLE T_VJ AS SELECT ID, CAST(V AS JSON) AS V FROM T_VS");
            st.execute("CREATE TABLE T_VN AS SELECT ID, CAST(V AS STRUCT(a INTEGER, b VARCHAR)) AS V FROM T_VS");
        }
    }

    /** The type the database itself reports for {@code column} of {@code sql}'s result: what a result decoder sees. */
    private String columnTypeName(String sql, String column) throws SQLException {
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery("SELECT * FROM (" + sql + ") AS q LIMIT 0")) {
            var md = rs.getMetaData();
            for (int i = 1; i <= md.getColumnCount(); i++) {
                if (md.getColumnLabel(i).equals(column)) {
                    return md.getColumnTypeName(i);
                }
            }
            throw new AssertionError("no column " + column + " in: " + sql);
        }
    }

    @Test
    @DisplayName("a whole stored Variant reads as JSON whatever the shape of the query: bare, limit, filter, sort,"
            + " distinct, select, extend, join, a sorted join, concatenate")
    void wholeVariantReadsAsJsonInEveryShape() throws SQLException {
        createVariantStorages();
        // the shapes the DataCube line probed (2026-10-12; docs/VARIANT_STORAGE_CENSUS_2026_09_27.md, the addendum)
        // and the audit's: a star frame kept to the statement's end (bare, limit, filter, sort, distinct), a listing
        // select, extend's star projection, a join's star over two sides (plain and sorted), a UNION of star frames
        List<String> shapes = List.of("", "->sort(~ID->ascending())->limit(2)", "->filter(x | $x.ID > 1)",
                "->sort(~ID->descending())", "->distinct()", "->select(~[ID, V])", "->extend(~X : x | 1)",
                "->join(#>{test::DB.T_PERSON}#, JoinKind.INNER, {a, p | $a.ID <= $p.AGE})",
                "->join(#>{test::DB.T_PERSON}#, JoinKind.INNER, {a, p | $a.ID <= $p.AGE})->sort(~ID->ascending())",
                "->concatenate(#>{test::DB." + "%s" + "}#)");
        List<List<List<String>>> answers = new ArrayList<>();
        for (String table : List.of("T_VS", "T_VJ", "T_VN")) {
            String model = "###Relational\nDatabase test::DB ( Table " + table + " (ID INTEGER NOT NULL, V SEMISTRUCTURED)"
                    + " Table T_PERSON (NAME VARCHAR(100) NOT NULL, AGE INTEGER NOT NULL, FIRM VARCHAR(50)) )\n";
            List<List<String>> byShape = new ArrayList<>();
            for (String shapeOf : shapes) {
                String shape = shapeOf.formatted(table);
                boolean join = shape.startsWith("->join");
                String sql = DUCKDB.dialect().render(new Lowerer(PlatformRegistrations.catalogTable())
                        .lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB." + table + "}#" + shape)
                                .expression()));
                // the whole value is read as JSON under its own name, in every shape; a UNION's in each branch
                assertTrue(sql.contains("CAST(t0.V AS JSON) AS V"), table + shape + ": " + sql);
                if (shape.startsWith("->concatenate")) {
                    assertTrue(sql.contains("CAST(t1.V AS JSON) AS V"), table + shape + ": " + sql);
                }
                // and the statement's own column type agrees with the read, whatever the storage
                assertEquals("JSON", columnTypeName(sql, "V"), table + shape + ": " + sql);
                byShape.add(exec("SELECT ID, CAST(V AS VARCHAR) FROM (" + sql + ") AS q ORDER BY ID"
                        + (join ? ", NAME" : "")));
            }
            answers.add(byShape);
        }
        assertEquals(List.of("1|{\"a\":1,\"b\":\"x\"}", "2|{\"a\":1,\"b\":\"x\"}", "3|{\"a\":2,\"b\":null}"),
                answers.get(0).get(0), "bare");
        assertEquals(List.of("1|{\"a\":1,\"b\":\"x\"}", "2|{\"a\":1,\"b\":\"x\"}"), answers.get(0).get(1),
                "limit");
        assertEquals(answers.get(0), answers.get(1), "JSON storage");
        assertEquals(answers.get(0), answers.get(2), "native STRUCT storage");
    }

    @Test
    @DisplayName("toMany(@Variant)->map->fold: the engine aggregation idiom, executed")
    void variantToManyMapFold() throws SQLException {
        try (var st = conn.createStatement()) {
            st.execute("CREATE TABLE T_CARTS (ID INTEGER NOT NULL, NUMS VARCHAR)");
            st.execute("INSERT INTO T_CARTS VALUES (1, '[1, 2, 3]'), (2, '[10]')");
        }
        String model = """
                ###Relational
                Database test::DB
                (
                  Table T_CARTS (ID INTEGER NOT NULL, NUMS SEMISTRUCTURED)
                )
                """;
        SqlQuery q = new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable()).lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB.T_CARTS}#->extend(~total : x | $x.NUMS->toMany(@Variant)"
                        + "->map(i | $i->to(@Integer)->toOne())"
                        + "->fold({e, a | $e + $a}, 0))").expression());
        String sql = DUCKDB.dialect().render(q);
        // The composition's SHAPE is pinned, not just its results: elements
        // via toMany's elements, per-element CAST inside list_transform, reduced
        // with the swapped (acc, elem) lambda — all in ONE flat SELECT.
        assertEquals(1, count(sql, "SELECT"), sql);
        // the NULL-list guard (fold over empty = init) wraps the source
        assertTrue(sql.contains("list_reduce(coalesce(list_transform("
                        + ELEMENTS.apply("NUMS") + ", i -> coalesce(CAST(i AS BIGINT), error(chr(31) || ('\034LG#1')"
                        + " || chr(31)))), []), "),
                "composition shape: " + sql);
        assertEquals(List.of("1|6", "2|10"),
                exec("SELECT ID, total FROM (" + sql + ")\nORDER BY ID"),
                "sum of each row's JSON array");

        // toMany(@Integer): the TYPED-array cast branch.
        String typed = DUCKDB.dialect().render(new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable()).lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB.T_CARTS}#->extend(~first : x |"
                        + " $x.NUMS->toMany(@Integer)->fold({e, a | $e + $a}, 0))").expression()));
        assertTrue(typed.contains("CAST(t0.NUMS AS BIGINT[])"),
                "typed array cast: " + typed);
        assertEquals(List.of("1|6", "2|10"),
                exec("SELECT ID, first FROM (" + typed + ")\nORDER BY ID"));

        // the same two over a NATIVE LIST column declared SEMISTRUCTURED: the same rows (a
        // cast and the JSON[] elements read either storage as it is)
        try (var st = conn.createStatement()) {
            st.execute("CREATE TABLE T_CARTS_N AS SELECT ID, CAST(NUMS AS INTEGER[]) AS NUMS FROM T_CARTS");
        }
        String nativeModel = model.replace("T_CARTS", "T_CARTS_N");
        for (String body : List.of("$x.NUMS->toMany(@Variant)->map(i | $i->to(@Integer)->toOne())->fold({e, a | $e + $a}, 0)",
                "$x.NUMS->toMany(@Integer)->fold({e, a | $e + $a}, 0)")) {
            String nativeSql = DUCKDB.dialect().render(new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable())
                    .lower(Compiler.query(Compiler.compileModel(nativeModel), "#>{test::DB.T_CARTS_N}#->extend(~total : x | " + body + ")").expression()));
            assertEquals(List.of("1|6", "2|10"),
                    exec("SELECT ID, total FROM (" + nativeSql + ")\nORDER BY ID"), "native storage: " + nativeSql);
        }

        // to(@String) on a BARE variant column extracts the root value's
        // TEXT, as a get(...) access does. Moved 2026-09-26 (datacube
        // Variant work): this pinned a plain CAST, which keeps a JSON
        // string's quotes -- '"abc"', where variant/convert/to.pure
        // testToString says 'abc'. The same cast inside a map lambda made
        // map(t|$t->to(@String))->contains('gift') false on every row.
        String bare = DUCKDB.dialect().render(new Lowerer(com.legend.lowering.PlatformRegistrations.catalogTable()).lower(Compiler.query(Compiler.compileModel(model), "#>{test::DB.T_CARTS}#->extend(~txt : x | $x.NUMS->to(@String))").expression()));
        assertTrue(bare.contains("CAST((t0.NUMS ->> '$') AS VARCHAR) AS txt"), bare);
        // An array's text is now DuckDB's compact JSON, not the stored
        // spelling -- upstream's own JSON text is compact too
        // (toJson.pure: '{"Hello":["World","!"]}'; composition.pure '[2,3,4]').
        assertEquals(List.of("1|[1,2,3]", "2|[10]"),
                exec("SELECT ID, txt FROM (" + bare + ")\nORDER BY ID"),
                "whole-value text rendering");
    }

    @Test
    @DisplayName("cast erases on non-variant scalars; relation cast is a pass-through")
    void castErasure() throws SQLException {
        assertEquals(List.of("42"), exec(sqlOf("42->cast(@Number)")), "identity");
        String relCast = sqlOf("#>{test::DB.T_PERSON}#"
                + "->cast(@Relation<(NAME:String, AGE:Integer, FIRM:String)>)");
        assertEquals(sqlOf("#>{test::DB.T_PERSON}#"), relCast,
                "schema re-typing has zero SQL footprint");
    }

    @Test
    @DisplayName("TDS literal → VALUES; filter folds onto it")
    void tdsLiterals() throws SQLException {
        String sql = sqlOf("#TDS\n  id, name\n  1, a\n  2, b\n#->filter(x|$x.id > 1)");
        assertEquals(1, count(sql, "SELECT"), "VALUES + WHERE folds: " + sql);
        assertEquals(List.of("2|b"), exec(sql));
    }

    @Test
    @DisplayName("audit 20c H1: .rows over a relation is identity on the G-direct path (marker floor)")
    void rowsMarkerErasesOnGDirectPath() throws SQLException {
        // the Typer keeps `.rows` as a MARKER node (the K result frame's
        // row-index/envelope disambiguator); this G→Lowerer path bypasses
        // the resolver, so the lowerer's floor arm must erase it — the leak
        // regressed this exact spelling (audit 20c).
        String sql = sqlOf("#TDS\n  id, name\n  1, a\n  2, b\n#.rows->size()");
        assertEquals(List.of("2"), exec(sql));
    }

    // ---- audit pins (H3b): the sort/limit ordering guard ----

    @Test
    @DisplayName("audit: limit THEN sort isolates — folding would sort before limiting")
    void limitThenSortIsolates() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->limit(2)->sort(ascending(~AGE))");
        assertEquals(2, count(sql, "SELECT"),
                "ORDER BY into a limited select would reorder before LIMIT: " + sql);
        assertEquals(2, exec(sql).size());
    }

    @Test
    @DisplayName("audit: sortBy over a COMPUTED projection isolates once and sorts the output column")
    void sortByComputedProjectionIsolates() throws SQLException {
        String sql = sqlOf("#>{test::DB.T_PERSON}#->project(~[older: x|$x.AGE + 10])->sort(~older->ascending())");
        assertEquals(List.of("35", "45", "55", "65"), exec(sql));
    }

    @Test
    void anEmptyTypedAsTheVariantIsTheTypedNull() {
        // []->cast(@Variant), folded into the literal's own type before lowering, lowers to the TYPED null, inline
        // under a later read too: Postgres's jsonb operators over an untyped NULL are ambiguous (2026-10-17, the
        // Cypher island's arm of a class lacking a property typed two ways, docs/CYPHER_STUDY_2026_10_15.md §12.62)
        String sql = sqlOf("#>{test::DB.T_PERSON}#->project(~[v: x|[]->cast(@meta::pure::metamodel::variant::Variant)])"
                + "->extend(~[k: r|$r.v->meta::legend::lite::trustOne()->toString()])");
        assertTrue(sql.contains("CAST(NULL AS JSON) AS v"), sql);
        assertFalse(sql.contains("to_json(NULL)"), sql);
    }
}
