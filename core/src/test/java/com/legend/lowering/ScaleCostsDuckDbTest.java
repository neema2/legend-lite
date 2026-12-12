// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.lowering;

import com.legend.testing.Lean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.sql.OutputCol;
import com.legend.sql.SqlExpr;
import com.legend.sql.SqlQuery;
import com.legend.sql.SqlSource;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.testbackend.TestBackend;
import com.legend.testbackend.TestBackends;
import com.legend.testcases.SqlIslandCases;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The two costs the tenth line's scale suite measured in the compiler's files (2026-10-14), pinned as work, not
 * seconds. A join's delivered columns are computed once, when the join is made: every reader had the list built
 * again down to the leaves, so a chain of N joins built N levels at each column lookup. A fold writes a computed
 * projection in a read's place within a budget ({@link Fold.Budget}, Calcite's bloat of 100 nodes a pass): a column
 * read twice doubled at every level of nesting: the tenth line's suite measured 20 nested derived tables at 53 MB
 * of SQL; the chain here, reading the level below twice, gave 7 MB at 10 levels and ran out of memory at 15.
 */
class ScaleCostsDuckDbTest {

    /** DuckDB, whose rendering the read counts pin and whose session gives the answer (named for it by the dialect
     *  program's Phase 6, 2026-10-17: it was the platform's engine). */
    private static final TestBackend DUCKDB = TestBackends.of(DatabaseType.DuckDB);

    private static final String MODEL =
            SqlIslandCases.model(DUCKDB.connectionBody());
    private static final String EMP = SqlIslandCases.SOURCE;
    private static ModelContext ctx;
    private static Connection session;

    @BeforeAll
    static void seed() throws SQLException {
        ctx = Compiler.compileModel(MODEL);
        session = DUCKDB.open();
        try (Statement s = session.createStatement()) {
            s.execute(SqlIslandCases.table(DUCKDB));
            s.execute("INSERT INTO EMP VALUES " + SqlIslandCases.ROWS);
        }
    }

    @AfterAll
    static void close() throws SQLException {
        session.close();
    }

    @Test
    @DisplayName("a join's delivered columns are one list, computed when the join is made")
    void joinOutputsAreComputedOnce() {
        OutputCol id = new OutputCol("ID", com.legend.sql.SqlType.Scalar.INTEGER, false);
        OutputCol name = new OutputCol("NAME", com.legend.sql.SqlType.Scalar.VARCHAR, false);
        SqlSource.Table left = table("t1", id);
        SqlSource.Table right = table("t2", name);
        SqlSource.Join join = new SqlSource.Join(left, right, SqlSource.Join.Kind.LEFT,
                new SqlExpr.BoolLit(true));
        assertSame(join.outputs(), join.outputs(), "the same list on every read");
        // the pad truth is stamped at the source, as before: a LEFT join's right side is nullable
        assertEquals(List.of("ID", "NAME"), join.outputs().stream().map(OutputCol::name).toList());
        assertFalse(join.outputs().get(0).nullable());
        assertTrue(join.outputs().get(1).nullable());
        // a chain reuses the lower join's list rather than walking it again
        SqlSource.Join chain = new SqlSource.Join(join, table("t3", id),
                SqlSource.Join.Kind.INNER, new SqlExpr.BoolLit(true));
        assertEquals(3, chain.outputs().size());
        assertSame(chain.outputs(), chain.outputs());
    }

    @Test
    @DisplayName("a chain of a hundred joins lowers")
    void aLongJoinChainLowers() {
        StringBuilder sql = new StringBuilder("SELECT t1.ID AS k FROM " + EMP + " t1");
        for (int i = 2; i <= 100; i++) {
            sql.append(" JOIN ").append(EMP).append(" t").append(i).append(" ON t").append(i).append(".ID = t")
                    .append(i - 1).append(".ID");
        }
        String rendered = render(sql.toString());
        assertEquals(99, Pattern.compile("\\bJOIN\\b").matcher(rendered).results().count(),
                rendered.substring(0, Math.min(200, rendered.length())));
    }

    @Test
    @DisplayName("a computed column read twice at every level of nesting stays linear in the SQL")
    void aDoublingChainStaysLinear() throws SQLException {
        // level k reads level k-1's x twice: without the budget each level doubled the text (2^k reads of age)
        String twelve = render(nest(12));
        int reads = count(twelve, "age");
        // x + x is NULL where x is, with no guard written (NullGuards, the lean SQL, 2026-12-12; a null-safe CASE of
        // four reads until then): two reads of x a level, the budget folding and isolating as before, and the base
        // column read by the first level alone, twice (4 with the guard, 4^11 before the budget)
        assertEquals(2, reads, "reads of the base column in 12 levels");
        assertTrue(twelve.length() < 6_000, "chars: " + twelve.length());
        // the answer is DuckDB's own, across the isolation the budget forces
        assertEquals(direct(nest(9)), island(nest(9)));
    }

    @Test
    @DisplayName("a small computed column read twice still folds into one select")
    void aSmallComputedColumnReadTwiceStillFolds() {
        String rendered = render("SELECT q.x AS a, q.x AS b FROM (SELECT salary * 2 AS x FROM " + EMP + ") q");
        assertEquals(2, count(rendered, "* 2"), rendered);
        assertEquals(0, count(rendered, "FROM ("), rendered);
    }

    /** A band of the employees' ages, 1 to 7: a seven-level if, as a volatility's periods a year is of its gaps. */
    private static final String BAND;

    static {
        String age = "$r.age->toOne()";
        BAND = "if(" + age + " < 26, |1, |if(" + age + " < 28, |2, |if(" + age + " < 30, |3, |if(" + age
                + " < 32, |4, |if(" + age + " < 34, |5, |if(" + age + " < 36, |6, |7))))))";
    }

    /** The employees with an age. */
    private static final String AGED = "|#>{store::HR.EMP}#->filter(r|$r.age->isNotEmpty())";

    /** (ID, age): (1, 30), (2, 40), (3, 25), (5, 35), (6, 30) -- bands 4, 7, 1, 6, 4; depts eng, eng, ops, none, eng. */
    private static final List<Integer> BANDS = List.of(4, 7, 1, 6, 4);

    @Test
    @DisplayName("a computed column a rule writes again and again stays in the select below, read by name")
    void aRuleCopiedArgumentIsReadByName() throws SQLException {
        // sqrt's domain guard writes its argument three times here (its test, its message's print, its value), and
        // the budget charged each read once (2026-10-30: a 63-day volatility read its periods-a-year CASE under two
        // sqrts, its warm-up's count and its deviation, and wrote it 59 times, 74% of its SQL); the copies are counted
        // as written (Fold.overCopied), and past the budget the column stays in the select below, read by name. An
        // extend, as the timeseries library writes one (a SQL island writes a subquery's column into its reader itself)
        // (x - 0): a value not non-negative by its construction, whose root writes its check (the band's own root
        // writes none, NonNegative: aRootNonNegativeByConstructionWritesNoCheck)
        String query = AGED + "->extend(~x: r|" + BAND + ")"
                + "->extend(~[s: r|($r.x - 0)->sqrt(), t: r|($r.x - 0)->sqrt() + 1])->select(~[ID, s, t])"
                + "->sort(~ID->ascending())";
        String rendered = renderQuery(query);
        assertEquals(1, count(rendered, "< 26"), rendered);
        List<List<Double>> expected = new ArrayList<>();
        for (int b : BANDS) {
            expected.add(List.of(Math.sqrt(b), Math.sqrt(b) + 1));
        }
        assertEquals(expected, doubles(query, 1, 2));
    }

    @Test
    @DisplayName("the root of a value non-negative by its construction writes no check")
    void aRootNonNegativeByConstructionWritesNoCheck() throws SQLException {
        // the band's arms are 1 to 7: its root can never raise, so sqrt writes no CASE WHEN x < 0 THEN <raise> check,
        // which read x a second time (NonNegative, the lean SQL, 2026-12-12); a square and a clamp are so too
        String query = AGED + "->extend(~[s: r|" + BAND + "->sqrt(),"
                + " q: r|($r.age->toOne() * $r.age->toOne())->sqrt(),"
                + " c: r|if(($r.age->toOne() - 30) < 0, |0, |$r.age->toOne() - 30)->sqrt()])->select(~[ID, s, q, c])"
                + "->sort(~ID->ascending())";
        String rendered = renderQuery(query);
        assertEquals(0, count(rendered, "LG#"), rendered);
        List<List<Double>> expected = new ArrayList<>();
        int[] ages = {30, 40, 25, 35, 30};
        for (int i = 0; i < BANDS.size(); i++) {
            expected.add(List.of(Math.sqrt(BANDS.get(i)), (double) ages[i], Math.sqrt(Math.max(ages[i] - 30, 0))));
        }
        assertEquals(expected, doubles(query, 1, 2, 3));
    }

    @Test
    @DisplayName("the root of a column non-negative by its definition below writes no check")
    void aRootOfAColumnNonNegativeBelowWritesNoCheck() throws SQLException {
        // x, the band (1 to 7), stays a column of the select below, read by name by both roots: its definition there
        // can never be negative, so neither root writes its check (NonNegative.uncheckedRoots, the review of the SQL's
        // guards, 2026-12-12: a volatility's periods a year, read so, was checked at every root)
        // (read by six columns, x stays in the select below: the budget charges each copy)
        String query = AGED + "->extend(~x: r|" + BAND + ")"
                + "->extend(~[s: r|$r.x->sqrt(), t: r|$r.x->sqrt() + 1, u: r|$r.x->sqrt() + 2, v: r|$r.x->sqrt() + 3,"
                + " w: r|$r.x->sqrt() + 4, y: r|$r.x->sqrt() + 5])->select(~[ID, s, y])->sort(~ID->ascending())";
        String rendered = renderQuery(query);
        assertEquals(1, count(rendered, "< 26"), rendered);
        assertEquals(0, count(rendered, "LG#"), rendered);
        List<List<Double>> expected = new ArrayList<>();
        for (int b : BANDS) {
            expected.add(List.of(Math.sqrt(b), Math.sqrt(b) + 5));
        }
        assertEquals(expected, doubles(query, 1, 2));
    }

    @Test
    @DisplayName("a Float division by zero and a log of 0 raise, as legend-pure does; a guarded division writes no check")
    void aFloatDivisionByZeroAndALogOfZeroRaise() throws SQLException {
        // legend-pure raises for a zero divisor of every number and for a log at or below 0, where DuckDB answers inf
        // and -inf (S487, the user's "yes check add", 2026-12-12); ages 30, 40, 25, 35 and 30: age - 30 is 0 for IDs 1, 6
        String divided = AGED + "->extend(~q: r|$r.age->toOne() / ($r.age->toOne() - 30.0))->select(~[ID, q])";
        org.junit.jupiter.api.Assertions.assertThrows(Exception.class,
                () -> Lean.run(MODEL, divided, SqlIslandCases.RUNTIME, session));
        String logged = AGED + "->extend(~l: r|log($r.age->toOne() - 30))->select(~[ID, l])";
        org.junit.jupiter.api.Assertions.assertThrows(Exception.class,
                () -> Lean.run(MODEL, logged, SqlIslandCases.RUNTIME, session));
        // the program's own guard answers NULL where the divisor is 0: the division's check can never fire there, and
        // the division is written x / NULLIF(d, 0), as before (NullGuards.lean, unguarded)
        String guarded = AGED + "->extend(~q: r|if(($r.age->toOne() - 30) == 0, |[], |$r.age->toOne() / ($r.age->toOne()"
                + " - 30)))->select(~[ID, q])->sort(~ID->ascending())";
        assertEquals(0, count(renderQuery(guarded), "LG#"), renderQuery(guarded));
        List<Object> qs = new ArrayList<>();
        for (List<Object> row : Lean.run(MODEL, guarded, SqlIslandCases.RUNTIME, session).rows()) {
            qs.add(row.get(1) == null ? null : ((Number) row.get(1)).doubleValue());
        }
        assertEquals(java.util.Arrays.asList(null, 4.0, -5.0, 7.0, null), qs);
    }

    @Test
    @DisplayName("an unread column that moves a date is dropped")
    void anUnreadColumnThatMovesADateIsDropped() throws SQLException {
        // a date moved by a period raises only where the database cannot hold the answer (SQLite and MariaDB past
        // 9999), a value Pure computes without a raise: a column nobody reads is dropped (SqlExpr.droppableUnread,
        // the review of the SQL's guards, the user's "yes to D", 2026-12-12)
        // (t is read twice, so it is written once, a common table expression, which keeps what it wrote until pruned)
        String query = "|let t = #>{store::HR.EMP}#->filter(r|$r.hired->isNotEmpty())"
                + "->extend(~[later: r|$r.hired->toOne()->adjust(3, meta::pure::functions::date::DurationUnit.MONTHS),"
                + " twice: r|$r.ID * 2]);"
                + " $t->select(~[ID, twice])->concatenate($t->select(~[ID, twice]))->sort(~ID->ascending());";
        String rendered = renderQuery(query);
        assertEquals(0, count(rendered, "later"), rendered);
        assertEquals(List.of(List.of(1.0, 2.0), List.of(1.0, 2.0), List.of(2.0, 4.0), List.of(2.0, 4.0),
                List.of(3.0, 6.0), List.of(3.0, 6.0), List.of(5.0, 10.0), List.of(5.0, 10.0), List.of(6.0, 12.0),
                List.of(6.0, 12.0)), doubles(query, 0, 1));
    }

    @Test
    @DisplayName("a window's columns that write a computed column again and again read it by name too")
    void aWindowsCopiedArgumentIsReadByName() throws SQLException {
        // the window's pass (Lowerer.extendWindow), the shape of the 63-day volatility itself: two aggregates of the
        // band's square root over each department
        String query = AGED + "->extend(~x: r|" + BAND + ")"
                + "->extend(over(~dept), ~[s: {p,w,r|($r.x - 0)->sqrt()}:y|$y->sum(), t: {p,w,r|($r.x - 0)->sqrt()}:y|$y->max()])"
                + "->select(~[ID, s, t])->sort(~ID->ascending())";
        String rendered = renderQuery(query);
        assertEquals(1, count(rendered, "< 26"), rendered);
        assertEquals(byDepartment(), doubles(query, 1, 2));
    }

    @Test
    @DisplayName("a fold that copies too much stays folded over two names alike without regard to case")
    void aCopiedFoldStaysOverNamesAlikeWithoutCase() throws SQLException {
        // PR #81's review, 2026-10-30 (Fold.isolatesAsItReads): isolated, DuckDB bound the subselect's x to X, and every
        // s was 10. It stays folded: its copies written, its answer as before
        String clash = AGED + "->extend(~X: r|100)->extend(~x: r|" + BAND + ")"
                + "->extend(~[s: r|$r.x->sqrt(), t: r|$r.x->sqrt() + 1])->select(~[ID, s, t])->sort(~ID->ascending())";
        List<List<Double>> roots = new ArrayList<>();
        for (int b : BANDS) {
            roots.add(List.of(Math.sqrt(b), Math.sqrt(b) + 1));
        }
        assertEquals(roots, doubles(clash, 1, 2));
    }

    @Test
    @DisplayName("a fold that copies too much stays folded over an order a window reads after it")
    void aCopiedFoldStaysOverAnOrder() throws SQLException {
        // PR #81's review, 2026-10-30 (Fold.isolatesAsItReads): isolated, the window computed outside the subselect and
        // the sort's order was lost (3, 6, 2, 1, 5). It stays folded: its copies written, its order as before
        String ordered = AGED + "->extend(~x: r|" + BAND + ")->sort(~ID->descending())"
                + "->extend(over(~dept), ~[s: {p,w,r|$r.x->sqrt()}:y|$y->sum(), t: {p,w,r|$r.x->sqrt()}:y|$y->max()])"
                + "->select(~[ID, s, t])";
        List<Object> ids = new ArrayList<>();
        for (List<Object> row : Lean.run(MODEL, ordered, SqlIslandCases.RUNTIME, session).rows()) {
            ids.add(((Number) row.get(0)).intValue());
        }
        assertEquals(List.of(6, 5, 3, 2, 1), ids, "the sort's order, kept through the window");
        List<List<Double>> descending = new ArrayList<>(byDepartment());
        java.util.Collections.reverse(descending);
        assertEquals(descending, doubles(ordered, 1, 2));
    }

    /** Each aged employee's department's sum and largest of the bands' square roots, by ID. */
    private static List<List<Double>> byDepartment() {
        String[] depts = {"eng", "eng", "ops", null, "eng"};
        List<List<Double>> out = new ArrayList<>();
        for (int i = 0; i < BANDS.size(); i++) {
            double sum = 0;
            double max = Double.NEGATIVE_INFINITY;
            for (int j = 0; j < BANDS.size(); j++) {
                if (java.util.Objects.equals(depts[i], depts[j])) {
                    sum += Math.sqrt(BANDS.get(j));
                    max = Math.max(max, Math.sqrt(BANDS.get(j)));
                }
            }
            out.add(List.of(sum, max));
        }
        return out;
    }

    /** {@code query}'s rows on DuckDB, each its columns {@code columns} as doubles. */
    private static List<List<Double>> doubles(String query, int... columns) throws SQLException {
        List<List<Double>> out = new ArrayList<>();
        for (List<Object> row : Lean.run(MODEL, query, SqlIslandCases.RUNTIME, session).rows()) {
            List<Double> cells = new ArrayList<>();
            for (int c : columns) {
                cells.add(((Number) row.get(c)).doubleValue());
            }
            out.add(cells);
        }
        return out;
    }

    @Test
    @DisplayName("an integer division by a written literal other than 0 carries no zero guard")
    void aLiteralDivisorNeedsNoGuard() throws SQLException {
        // the literal's token is compared, nothing computed (2026-10-30: Wilder's (w - 1) / w was guarded at each
        // of RSI's 64 terms); a divisor of 0, or one read from a row, keeps the guard that raises Pure's error. Pure's
        // Integer / Integer (a SQL island's integer division is SQL's, not this rule)
        // the guard counted by its raise's kind (phase D's D1.1, merged with main's #81 2026-11-14: the product writes
        // DIVIDE_BY_ZERO; until then Pure's sentence, "Division by zero", which the edge still writes)
        String rows = "|#>{store::HR.EMP}#->filter(r|$r.age->isNotEmpty())";
        String byTwo = rows + "->extend(~h: r|$r.age->toOne() / 2)->select(~[ID, h])->sort(~ID->ascending())";
        assertEquals(0, count(renderQuery(byTwo), "LG#"), renderQuery(byTwo));
        List<Double> halves = new ArrayList<>();
        for (List<Object> row : Lean.run(MODEL, byTwo, SqlIslandCases.RUNTIME, session).rows()) {
            halves.add(((Number) row.get(1)).doubleValue());
        }
        // the ages 30, 40, 25, 35 and 30 halved: a Float, as Pure divides two integers
        assertEquals(List.of(15.0, 20.0, 12.5, 17.5, 15.0), halves);
        assertEquals(1, count(renderQuery(rows + "->extend(~h: r|$r.age->toOne() / 0)"), "LG#"));
        assertEquals(1, count(renderQuery(rows + "->extend(~h: r|$r.age->toOne() / $r.ID)"), "LG#"));
    }

    @Test
    @DisplayName("a condition's not-null test that its comparison makes is not written; a value's is")
    void aConditionsNotNullTestItsComparisonMakesIsNotWritten() throws SQLException {
        // where age is NULL, age > 30 is NULL, which a WHEN or a WHERE does not take, as it does not take FALSE: the
        // test only read age again (Conditions, the lean SQL, 2026-12-12); a value keeps it, where FALSE and NULL differ
        String rows = "|#>{store::HR.EMP}#";
        String inCase = rows + "->extend(~b: r|if($r.age->isNotEmpty() && ($r.age->toOne() > 30), |1, |0))"
                + "->select(~[ID, b])->sort(~ID->ascending())";
        assertEquals(0, nullTests(renderQuery(inCase)), renderQuery(inCase));
        // the ages 30, 40, 25, none, 35 and 30
        assertEquals(List.of(List.of(0.0), List.of(1.0), List.of(0.0), List.of(0.0), List.of(1.0), List.of(0.0)),
                doubles(inCase, 1));
        String inWhere = rows + "->filter(r|$r.age->isNotEmpty() && ($r.age->toOne() > 30))->select(~[ID])"
                + "->sort(~ID->ascending())";
        assertEquals(0, nullTests(renderQuery(inWhere)), renderQuery(inWhere));
        assertEquals(List.of(List.of(2.0), List.of(5.0)), doubles(inWhere, 0));
        String inValue = rows + "->extend(~v: r|$r.age->isNotEmpty() && ($r.age->toOne() > 30))->select(~[ID, v])"
                + "->sort(~ID->ascending())";
        assertEquals(1, nullTests(renderQuery(inValue)), renderQuery(inValue));
        List<Object> values = new ArrayList<>();
        for (List<Object> row : Lean.run(MODEL, inValue, SqlIslandCases.RUNTIME, session).rows()) {
            values.add(row.get(1));
        }
        assertEquals(List.of(false, true, false, false, true, false), values);
        // a conjunct after the comparison that may raise keeps the test: Pure's && stops at the missing age, and a
        // database that evaluates the AND in order stops at FALSE but not at NULL -- without the test H2 went on to
        // the division and raised it for ID 4, which has no age (the audit of #260)
        String raisingAfter = rows + "->filter(r|$r.age->isNotEmpty() && ($r.age->toOne() > 2)"
                + " && ((100 / ($r.ID - 4)) > 1))->select(~[ID])->sort(~ID->ascending())";
        assertEquals(1, nullTests(renderQuery(raisingAfter)), renderQuery(raisingAfter));
        assertEquals(List.of(List.of(5.0), List.of(6.0)), doubles(raisingAfter, 0));
        // an x that may raise, a conjunct between the test and the comparison: the test evaluates x on every row that
        // reaches it, and Pure raises the parse of 'Lee' on ID 1; left out, ID = 4 is FALSE for that row and x was never
        // evaluated -- the error answered 0 on DuckDB (the audit of #260, its second round)
        String parsed = "if($r.LAST_NAME->isEmpty(), |[], |$r.LAST_NAME->toOne()->parseInteger())";
        String raisingX = rows + "->extend(~b: r|if(" + parsed + "->isNotEmpty() && ($r.ID == 4) && (" + parsed
                + "->toOne() > 2), |1, |0))->select(~[ID, b])->sort(~ID->ascending())";
        assertTrue(nullTests(renderQuery(raisingX)) >= 1, renderQuery(raisingX));
        org.junit.jupiter.api.Assertions.assertThrows(Exception.class,
                () -> Lean.run(MODEL, raisingX, SqlIslandCases.RUNTIME, session));
    }

    @Test
    @DisplayName("a shared relation's column nobody reads is not written, through a filter's star")
    void aSharedRelationsUnreadColumnIsNotWritten() throws SQLException {
        // t is read twice, so it is written once, a common table expression; its y is read by neither read, through
        // the filter's SELECT * (SubselectPrune, the lean SQL, 2026-12-12: a CTE kept every column it wrote)
        String query = "|let t = #>{store::HR.EMP}#->filter(r|$r.age->isNotEmpty())"
                + "->extend(~[x: r|$r.age->toOne() * 2, y: r|$r.age->toOne() * 7]);"
                + " let u = $t->filter(r|$r.x > 55);"
                + " $u->select(~[ID, x])->concatenate($u->select(~[ID, x]))->sort(~ID->ascending());";
        String rendered = renderQuery(query);
        assertEquals(0, count(rendered, "* 7"), rendered);
        // x is twice the age, 30, 40, 25, 35 and 30: above 55 for the IDs 1, 2, 5 and 6, each read twice
        assertEquals(List.of(List.of(1.0, 60.0), List.of(1.0, 60.0), List.of(2.0, 80.0), List.of(2.0, 80.0),
                List.of(5.0, 70.0), List.of(5.0, 70.0), List.of(6.0, 60.0), List.of(6.0, 60.0)), doubles(query, 0, 1));
    }

    /** The NULL tests {@code sql} writes ({@code IS NULL}, {@code IS NOT NULL}). */
    private static int nullTests(String sql) {
        return count(sql, "IS NULL") + count(sql, "IS NOT NULL");
    }

    private static SqlSource.Table table(String alias, OutputCol column) {
        return new SqlSource.Table("EMP", alias, List.of(column), false, java.util.Map.of(),
                com.legend.sql.NameQuoting.BARE);
    }

    @Test
    @DisplayName("an extend chain whose each column adds the two before it stays linear in the SQL")
    void anExtendChainStaysLinear() throws SQLException {
        // every level keeps its columns (an extend) and adds one: the kept computed columns are the budget's first
        // writes, so a new column's read of one costs, and the pass isolates once the level's growth passes 100
        // nodes; without that the sizes grew as Fibonacci's numbers (the audit's find)
        String twenty = render(fib(20));
        int reads = count(twenty, "age");
        // each sum reads its operands once, no guard written (NullGuards, 2026-12-12: the null-safe sum read each twice
        // and the count was 44), so each level is smaller and the budget folds more of them before one's growth passes
        // 100 nodes and it isolates; every later block reads the aliases below it (Fibonacci's growth before)
        assertEquals(54, reads, "reads of the base column in 20 levels");
        assertTrue(twenty.length() < 12_000, "chars: " + twenty.length());
        assertEquals(direct(fib(9)), island(fib(9)));
    }

    /** {@code n} levels of {@code SELECT *, c(k-2) + c(k-1) AS ck FROM (...) qk} over two copies of the age. */
    private static String fib(int n) {
        String sql = "SELECT age AS c0, age AS c1 FROM " + EMP;
        for (int k = 2; k <= n + 1; k++) {
            sql = "SELECT *, c" + (k - 2) + " + c" + (k - 1) + " AS c" + k + " FROM (" + sql + ") q" + k;
        }
        return sql + " ORDER BY c0";
    }

    /** {@code n} levels of {@code SELECT x + x AS x FROM (...) qk} over the employees' ages. */
    private static String nest(int n) {
        String sql = "SELECT age AS x FROM " + EMP;
        for (int i = 1; i <= n; i++) {
            sql = "SELECT x + x AS x FROM (" + sql + ") q" + i;
        }
        return sql + " ORDER BY x";
    }

    private static String render(String sql) {
        return renderQuery("|#SQL{" + sql + "}#");
    }

    /** {@code query}, a Pure lambda's text, as DuckDB's SQL. */
    private static String renderQuery(String query) {
        // parsed through the suite's door (Own), as every test parses query text
        var parsed = com.legend.testing.Own.spec(query);
        List<com.legend.protocol.spec.ValueSpecification> statements =
                parsed instanceof com.legend.protocol.spec.LambdaFunction lf && lf.parameters().isEmpty()
                        ? lf.body() : List.of(parsed);
        var resolved = Compiler.resolveQuery(statements, new com.legend.model.ImportScope(List.of()), ctx);
        SqlQuery q = Compiler.lowerResolved(resolved, new com.legend.compiler.spec.SpecCompiler(ctx), SqlIslandCases.RUNTIME, null);
        return DUCKDB.dialect().render(q);
    }

    private static int count(String text, String needle) {
        Matcher m = Pattern.compile(Pattern.quote(needle)).matcher(text);
        int n = 0;
        while (m.find()) {
            n++;
        }
        return n;
    }

    private static List<List<String>> island(String sql) throws SQLException {
        Lean.Result result = Lean.run(MODEL, "|#SQL{" + sql + "}#", SqlIslandCases.RUNTIME,
                session);
        List<List<String>> rows = new ArrayList<>();
        for (var row : result.rows()) {
            List<String> cells = new ArrayList<>();
            for (Object value : row) {
                cells.add(SqlIslandCases.cell(value));
            }
            rows.add(cells);
        }
        return rows;
    }

    private static List<List<String>> direct(String sql) throws SQLException {
        List<List<String>> rows = new ArrayList<>();
        try (Statement s = session.createStatement(); ResultSet rs = s.executeQuery(sql.replace(EMP, "EMP"))) {
            int n = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                List<String> cells = new ArrayList<>();
                for (int i = 1; i <= n; i++) {
                    cells.add(SqlIslandCases.cell(rs.getObject(i)));
                }
                rows.add(cells);
            }
        }
        return rows;
    }
}
