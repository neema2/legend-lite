// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.sql.dialect;


import com.legend.Compiler;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The Postgres dialect's plans, pinned as text (2026-10-01 W5.5/P1 Postgres dialect). A
 * runtime whose connection declares {@code type: Postgres} plans Postgres SQL — the
 * browser planner's path, {@code Compiler.dialectOf(ctx, runtime)}. Every snapshot below
 * was executed on PostgreSQL 17 and, through DuckDB's {@code postgres_query} (the
 * product path), compared row for row with the DuckDB plan of the same query.
 */
class PostgresDialectTest {

    private static final String MODEL = """
            ###Relational
            Database pg::DB ( Table trades (id BIGINT PRIMARY KEY, sym VARCHAR(16), px DECIMAL(18,6),
                qty INTEGER, big BIGINT, ok BIT, d DATE, ts TIMESTAMP, f8 DOUBLE) )
            ###Connection
            RelationalDatabaseConnection pg::Conn { store: pg::DB; type: Postgres;
              specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime pg::RT { mappings: []; connections: [ pg::DB: [ c1: pg::Conn ] ]; }
            """;

    private static String plan(String query) {
        String sql = Compiler.query(Compiler.compileModel(MODEL), "#>{pg::DB.trades}#" + query).plan("pg::RT").sql();
        // the product splices the plan into COPY (SELECT … FROM (<sql>) sub): one statement
        assertFalse(sql.strip().endsWith(";"), "a plan must not end in ';': " + sql);
        return sql;
    }

    @Test
    void identifiersAreQuotedAndSortsSpellTheirNulls() {
        assertEquals("""
                SELECT "t0".id AS "id", "t0".sym AS "sym", "t0".px AS "px"
                FROM trades AS "t0"
                WHERE ("t0".qty IS NOT NULL AND "t0".qty > 10)
                ORDER BY "t0".id DESC NULLS FIRST
                LIMIT 5""", plan("->filter(r|$r.qty > 10)->select(~[id, sym, px])"
                + "->sort(~id->descending())->limit(5)"));
    }

    @Test
    void aConditionThatRaisesIsABooleanThere() {
        // a filter whose condition IS fail(...) (the timeseries library's refusals): Postgres's raise is text, which a
        // WHERE refuses ("argument of WHERE must be type boolean", B1 2026-11-06); there it is raised as a boolean
        String sql = plan("->filter(r|fail('no'))");
        assertTrue(sql.contains("AS VARCHAR) AS BOOLEAN)"), sql);
        // and an operand of AND, which Postgres requires to be boolean as well ("argument of AND must be type boolean")
        String and = plan("->filter(r|($r.qty > 1) && fail('no'))");
        assertTrue(and.contains("AS VARCHAR) AS BOOLEAN)"), and);
        // NOT's operand and a CASE's condition too (the third review's finding 7, 2026-11-07)
        String not = plan("->filter(r|!fail('no'))");
        assertTrue(not.contains("NOT CAST(") && not.contains("AS VARCHAR) AS BOOLEAN)"), not);
        String when = plan("->extend(~k: r|if(fail('no'), |1, |2))");
        assertTrue(when.contains("WHEN CAST(") && when.contains("AS VARCHAR) AS BOOLEAN)"), when);
    }

    @Test
    void aggregatesDeliverTheirDeclaredKinds() {
        // avg(int) is numeric on Postgres: cast to the platform's DOUBLE; median and
        // mode are ordered-set aggregates
        assertEquals("""
                SELECT "t0".sym AS "sym", COUNT("t0".id) AS "n", CAST(AVG(1.0 * "t0".qty) AS DOUBLE PRECISION) AS "a", \
                percentile_cont(0.5) WITHIN GROUP (ORDER BY "t0".f8) AS "med", mode() WITHIN GROUP (ORDER BY "t0".qty) AS "md"
                FROM trades AS "t0"
                GROUP BY "t0".sym\
                """, plan("->groupBy(~[sym], ~[n: r|$r.id : y|$y->count(),"
                + " a: r|$r.qty : y|$y->average(), med: r|$r.f8 : y|$y->median(),"
                + " md: r|$r.qty : y|$y->mode()])"));
    }

    @Test
    void aBooleanGroupsOneValueThroughBoolOr() {
        // DataCube's "the group's one value" over a boolean column: Postgres has no
        // max(boolean) (found driving DataCube against Postgres, 2026-10-02)
        String sql = plan("->groupBy(~[sym], ~[u: r|$r.ok : y|$y->uniqueValueOnly()])");
        assertTrue(sql.contains("bool_or(\"t0\".ok)"), sql);
        assertFalse(sql.contains("MAX(\"t0\".ok)"), sql);
    }

    @Test
    void aJsonColumnGroupsOneValueInJsonbsOwnOrder() {
        // DataCube's "the group's one value" over a Variant column, read as jsonb: Postgres has no
        // max(jsonb), though jsonb is ordered (found driving DataCube Live on Postgres, 2026-10-02)
        String model = MODEL.replace("f8 DOUBLE)", "f8 DOUBLE, doc SEMISTRUCTURED)");
        String sql = Compiler.query(Compiler.compileModel(model), "#>{pg::DB.trades}#->groupBy(~[sym], ~[u: r|$r.doc : y|$y->uniqueValueOnly()])").plan("pg::RT").sql();
        assertTrue(sql.contains("(array_agg(CAST(\"t0\".doc AS JSONB) ORDER BY CAST(\"t0\".doc AS JSONB) DESC NULLS LAST))[1]"), sql);
        assertFalse(sql.contains("MAX(CAST("), sql);
    }

    @Test
    void aOneValuedSideOfInstancesIsReadByItsDeclaredFields() {
        // an instance (a struct) is held as jsonb, which has no MIN: a side of at most one value read as its least
        // value (SideEqualities.single, the judges' comparison of two instances) was "function min(jsonb) does not
        // exist" -- first::testFirstComplex, find::testFindInstance, find::testFindUsingVarForFunction and
        // head::testHeadComplex at lite's door (follow-up 5c3, docs/records/build-postgres-b-2026-12-07/BUILD.md)
        com.legend.sql.SqlType person = new com.legend.sql.SqlType.Struct(java.util.List.of(
                new com.legend.sql.SqlType.Struct.Field("name", com.legend.sql.SqlType.Scalar.VARCHAR)));
        com.legend.sql.OutputCol o = new com.legend.sql.OutputCol(com.legend.lowering.SideEqualities.O, person, true);
        com.legend.sql.SqlQuery rows = new com.legend.sql.SqlSelect(java.util.List.of(new com.legend.sql.SqlSelect
                .Projection(new com.legend.sql.SqlExpr.NullLit(), o.name(), o)), false,
                new com.legend.sql.SqlSource.Dual(), null, java.util.List.of(), null, null, java.util.List.of(), null,
                null, java.util.List.of(o));
        String sql = new Postgres().render(com.legend.lowering.SideEqualities.single("__a", rows));
        // by its declared fields, as DuckDB orders a struct (never jsonb's own order: the audit of PR #160), NULL last
        assertTrue(sql.contains("(array_agg(\"__a\".\"__o\" ORDER BY \"__a\".\"__o\" IS NULL, CAST(((\"__a\".\"__o\""
                + " -> 'name') #>> '{}') AS VARCHAR) ASC))[1]"), sql);
        assertFalse(sql.contains("MIN("), sql);
    }

    @Test
    void aWindowedLeastOfAnInstanceIsRefusedByName() {
        // the least of a value held as jsonb is an ordered array_agg's first element, which takes no OVER clause: a
        // windowed one is refused by name, never written as a syntax error (the audit of PR #160)
        com.legend.sql.SqlType person = new com.legend.sql.SqlType.Struct(java.util.List.of(
                new com.legend.sql.SqlType.Struct.Field("name", com.legend.sql.SqlType.Scalar.VARCHAR)));
        com.legend.sql.OutputCol p = new com.legend.sql.OutputCol("p", person, true);
        com.legend.sql.SqlExpr windowed = new com.legend.sql.SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.MIN, java.util.List.of(com.legend.sql.SqlExpr.Column.of("r", p)), false,
                java.util.List.of()), java.util.List.of(), java.util.List.of(), null);
        com.legend.sql.SqlQuery q = new com.legend.sql.SqlSelect(java.util.List.of(new com.legend.sql.SqlSelect
                .Projection(windowed, "m", p)), false, new com.legend.sql.SqlSource.Table("r", "r",
                java.util.List.of(p), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE), null, java.util.List.of(), null, null, java.util.List.of(), null, null,
                java.util.List.of(p));
        com.legend.sql.DialectCapability refused = org.junit.jupiter.api.Assertions.assertThrows(
                com.legend.sql.DialectCapability.class,
                () -> new Postgres().render(q));
        assertTrue(refused.getMessage().contains("over a window of a value held as jsonb"), refused.getMessage());
    }

    @Test
    void aWindowedGreatestOfAVariantIsRefusedByName() {
        // the windowed refusal's other branch: a Variant (JSON), whose least or greatest is the same ordered
        // array_agg's first element (the audit of 93d3c020)
        com.legend.sql.OutputCol v = new com.legend.sql.OutputCol("v", com.legend.sql.SqlType.Scalar.JSON, true);
        com.legend.sql.SqlExpr windowed = new com.legend.sql.SqlExpr.WindowCall(new com.legend.sql.SqlAgg.Reducer(
                com.legend.sql.SqlAgg.Fn.MAX, java.util.List.of(com.legend.sql.SqlExpr.Column.of("r", v)), false,
                java.util.List.of()), java.util.List.of(), java.util.List.of(), null);
        com.legend.sql.SqlQuery q = new com.legend.sql.SqlSelect(java.util.List.of(new com.legend.sql.SqlSelect
                .Projection(windowed, "m", v)), false, new com.legend.sql.SqlSource.Table("r", "r",
                java.util.List.of(v), false, java.util.Map.of(), com.legend.sql.NameQuoting.BARE), null, java.util.List.of(), null, null, java.util.List.of(), null, null,
                java.util.List.of(v));
        com.legend.sql.DialectCapability refused = org.junit.jupiter.api.Assertions.assertThrows(
                com.legend.sql.DialectCapability.class, () -> new Postgres().render(q));
        assertTrue(refused.getMessage().contains("MAX over a window of a value held as jsonb"), refused.getMessage());
    }

    @Test
    void aListSlotWithNoTypeOfItsOwnIsTheSlotsType() {
        // a verdict batch's member that held writes its list slot as a CASE of NULLs, which Postgres types as text;
        // in a UNION with another member's typed list that was "UNION types text and character varying[] cannot be
        // matched" -- hashCode::testHashCode and parseDate::testParseDateTypes at lite's door (follow-up 5c4)
        com.legend.sql.OutputCol list = new com.legend.sql.OutputCol("__s1",
                new com.legend.sql.SqlType.Array(com.legend.sql.SqlType.Scalar.VARCHAR), true);
        com.legend.sql.SqlExpr held = new com.legend.sql.SqlExpr.Case(java.util.List.of(
                new com.legend.sql.SqlExpr.Case.When(new com.legend.sql.SqlExpr.BoolLit(true),
                        new com.legend.sql.SqlExpr.NullLit())), new com.legend.sql.SqlExpr.NullLit(),
                com.legend.sql.SqlExpr.Reason.OPERATOR);
        com.legend.sql.SqlQuery q = new com.legend.sql.SqlSelect(java.util.List.of(new com.legend.sql.SqlSelect
                .Projection(held, list.name(), list)), false, new com.legend.sql.SqlSource.Dual(), null,
                java.util.List.of(), null, null, java.util.List.of(), null, null, java.util.List.of(list));
        String sql = new Postgres().render(q);
        assertTrue(sql.contains("CAST(CASE WHEN TRUE THEN NULL ELSE NULL END AS VARCHAR[]) AS \"__s1\""), sql);
        // a list of instances is a JSONB[] (each element its carrier), a list of Decimals keeps its precision and scale
        assertTrue(listSlot(new com.legend.sql.SqlType.Struct(java.util.List.of(new com.legend.sql.SqlType.Struct.Field(
                "name", com.legend.sql.SqlType.Scalar.VARCHAR)))).contains("AS JSONB[]) AS \"__s1\""));
        assertTrue(listSlot(new com.legend.sql.SqlType.Decimal(18, 6)).contains("AS DECIMAL(18, 6)[]) AS \"__s1\""));
    }

    /** A projection of a CASE of NULLs into a list slot of {@code element}s, rendered by Postgres. */
    private static String listSlot(com.legend.sql.SqlType element) {
        com.legend.sql.OutputCol list = new com.legend.sql.OutputCol("__s1", new com.legend.sql.SqlType.Array(element),
                true);
        com.legend.sql.SqlExpr held = new com.legend.sql.SqlExpr.Case(java.util.List.of(
                new com.legend.sql.SqlExpr.Case.When(new com.legend.sql.SqlExpr.BoolLit(true),
                        new com.legend.sql.SqlExpr.NullLit())), new com.legend.sql.SqlExpr.NullLit(),
                com.legend.sql.SqlExpr.Reason.OPERATOR);
        String sql = new Postgres().render(new com.legend.sql.SqlSelect(java.util.List.of(new com.legend.sql.SqlSelect
                .Projection(held, list.name(), list)), false, new com.legend.sql.SqlSource.Dual(), null,
                java.util.List.of(), null, null, java.util.List.of(), null, null, java.util.List.of(list)));
        assertTrue(sql.contains("CAST(CASE WHEN TRUE THEN NULL ELSE NULL END AS "), sql);
        return sql;
    }

    @Test
    void aConstantKeyIsATypedExpression() {
        // DataCube's root row groups by the constant '[ROOT]': Postgres refuses a bare
        // non-integer constant in GROUP BY and reads an integer as a position (found driving
        // DataCube Live on Postgres, 2026-10-02)
        assertEquals("""
                SELECT '[ROOT]' AS "root", COUNT("t0".id) AS "n"
                FROM trades AS "t0"
                GROUP BY CAST('[ROOT]' AS VARCHAR)""", plan("->extend(~root: r|'[ROOT]')->groupBy(~[root], ~[n: r|$r.id : y|$y->count()])"));
        // a bare 7 would be "the seventh output"
        assertEquals("""
                SELECT 7 AS "k", COUNT("t0".id) AS "n"
                FROM trades AS "t0"
                GROUP BY CAST(7 AS BIGINT)""", plan("->extend(~k: r|7)->groupBy(~[k], ~[n: r|$r.id : y|$y->count()])"));
        // ORDER BY reads a constant the same way (no Pure query of today sorts on one, so
        // the plan is built by hand)
        var k = new com.legend.sql.SqlExpr.StringLit("x");
        var q = new com.legend.sql.SqlSelect(
                java.util.List.of(new com.legend.sql.SqlSelect.Projection(k, "k", null)), false,
                new com.legend.sql.SqlSource.Dual(), null, java.util.List.of(), null, null,
                java.util.List.of(com.legend.sql.SqlSelect.SortKey.asc(k)), null, null,
                java.util.List.of(new com.legend.sql.OutputCol("k", com.legend.sql.SqlType.Scalar.VARCHAR, false)));
        assertEquals("""
                SELECT 'x' AS "k"
                ORDER BY CAST('x' AS VARCHAR) NULLS LAST""", new Postgres().render(q));
    }

    @Test
    void aTextLiteralUnderACastIsSpelledAsATextFirst() {
        // Postgres reads a bare literal under a cast as a constant of the cast's type when it PARSES the statement,
        // before any CASE around it is weighed: CAST('x' AS BIGINT) under a guard is the parse's error, not NULL.
        // A typed text's cast is the planner's, which drops a CASE arm whose test is false before folding it
        // (measured 2026-10-16 on Postgres 16: the Cypher island's toInteger of a text)
        assertEquals("SELECT CASE WHEN ('x' ~ '(?p)^(?:^[0-9]+$)$') THEN (CASE WHEN 'x' IS NULL THEN NULL WHEN"
                + " CAST('x' AS VARCHAR) ~ '^[+-]?[0-9]+$' THEN CAST(CAST('x' AS VARCHAR) AS BIGINT) ELSE"
                + " CAST(CAST(CAST(chr(31) || ('\u001cLG#1') || chr(31) || left(CAST('x' AS VARCHAR), 0) AS TIMESTAMPTZ)"
                + " AS VARCHAR) AS BIGINT)"
                + " END) ELSE NULL END AS \"n\"\nFROM trades AS \"t0\"",
                plan("->project(~[n: r|if('x'->matches('^[0-9]+$'), |parseInteger('x'), |[])])"));
        // parseFloat is guarded by legend-pure's grammar (Phase 8): the literal reaches the cast through the f strip, text
        assertEquals("SELECT (CASE WHEN '1.5' IS NULL THEN NULL WHEN '1.5' ~ '^[[:space:]]*[+-]?(NaN|Infinity|([0-9]+[.]?"
                + "[0-9]*|[.][0-9]+)([eE][+-]?[0-9]+)?[fF]?)[[:space:]]*$' THEN CAST(regexp_replace('1.5', '[fF][[:space:]]*$',"
                + " '') AS DOUBLE PRECISION) ELSE CAST(CAST(CAST(chr(31) || ('\u001cLG#1') || chr(31) || left(CAST('1.5' AS VARCHAR), 0) AS TIMESTAMPTZ)"
                + " AS VARCHAR) AS DOUBLE PRECISION) END) AS \"f\"\nFROM trades AS \"t0\"",
                plan("->project(~[f: r|parseFloat('1.5')])"));
        // to a text it is the literal's own type: the one cast stays
        assertTrue(plan("->project(~[s: r|7->toString()])").contains("CAST(7 AS VARCHAR)"));
    }

    @Test
    void qualifyWrapsAndReadsThroughOutputs() {
        // no QUALIFY on Postgres: the window the filter reads is a hidden inner column,
        // the outer select lists the declared outputs, and the sort and limit run
        // AFTER the filter
        assertEquals("""
                SELECT "qualify_src"."sym" AS "sym", "qualify_src"."id" AS "id"
                FROM (
                  SELECT "t0".sym AS "sym", "t0".id AS "id", ROW_NUMBER() OVER (PARTITION BY "t0".sym ORDER BY "t0".id DESC NULLS FIRST) AS "__qualify0"
                  FROM trades AS "t0"
                ) AS "qualify_src"
                WHERE "qualify_src"."__qualify0" = 1
                ORDER BY "qualify_src"."sym" NULLS LAST
                LIMIT 3""", plan("->extend(over(~sym, ~id->descending()), ~[rn:{p,w,r|$p->rowNumber($r)}])"
                + "->filter(r|$r.rn == 1)->select(~[sym, id])->sort(~sym->ascending())->limit(3)"));
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT "qualify_src"."id" AS "id", "qualify_src"."sym" AS "sym", "qualify_src"."rn" AS "rn"
                FROM (
                  SELECT "t0".id AS "id", "t0".sym AS "sym", ROW_NUMBER() OVER (PARTITION BY "t0".sym ORDER BY "t0".id NULLS LAST) AS "rn"
                  FROM trades AS "t0"
                ) AS "qualify_src"
                WHERE "qualify_src"."rn" <= 2
                ORDER BY "qualify_src"."id" NULLS LAST
                LIMIT 4""", plan("->extend(over(~sym, ~id->ascending()), ~[rn:{p,w,r|$p->rowNumber($r)}])"
                + "->filter(r|$r.rn <= 2)->select(~[id, sym, rn])->sort(~id->ascending())->limit(4)"));
    }

    @Test
    void fullOuterJoinStaysNative() {
        String sql = plan("->filter(r|$r.id < 5)->join(#>{pg::DB.trades}#->select(~[id])->rename(~id, ~id2),"
                + " JoinKind.FULL, {a,b|$a.id == $b.id2})->select(~[id, id2])");
        assertTrue(sql.contains("FULL OUTER JOIN") && !sql.contains("UNION ALL"), sql);
    }

    @Test
    void temporalFunctionsAvoidTheSessionZone() {
        // a DATE is cast to a naive TIMESTAMP before date_trunc/to_char (whose date
        // argument would otherwise resolve to timestamptz); date arithmetic is amount
        // times a one-unit interval; date_diff counts boundaries, never age()
        assertEquals("""
                SELECT CAST(date_trunc('month', CAST("t0".d AS TIMESTAMP)) AS DATE) AS "fm", \
                "t0".ts + -90 * INTERVAL '1 minute' AS "plus", \
                CAST((extract(year FROM DATE '2026-03-01') - extract(year FROM "t0".d)) * 12 \
                + (extract(month FROM DATE '2026-03-01') - extract(month FROM "t0".d)) AS BIGINT) AS "mm", \
                to_char(CAST("t0".d AS TIMESTAMP), 'FMDay') AS "wd"
                FROM trades AS "t0"\
                """, plan("->extend(~[fm: r|$r.d->toOne()->firstDayOfMonth(),"
                + " plus: r|$r.ts->toOne()->adjust(-90, DurationUnit.MINUTES),"
                + " mm: r|dateDiff($r.d->toOne(), %2026-03-01, DurationUnit.MONTHS),"
                + " wd: r|$r.d->toOne()->dayOfWeek()])->select(~[fm, plus, mm, wd])"));
    }

    @Test
    void silentWrongAnswersAreSpelledAway() {
        // matches() anchors (~ is a PARTIAL match here); no ends_with; error() raises
        // lazily in the CASE's own type; a shift widens to BIGINT first (an INTEGER
        // shift is masked to 32 bits); a literal of sub-microsecond digits is refused, never
        // cut (S181, A7, 2026-11-10: Postgres would ROUND 9999-12-31 23:59:59.999999999 into
        // year 10000; until A7 the dialect cut it to .999999)
        assertEquals("""
                SELECT ("t0".sym ~ '(?p)^(?:S1.*)$') AS "m", (right("t0".sym, length('1')) = '1') AS "ew", \
                CASE WHEN "t0".qty - 1 = 0 THEN CAST(CAST(CAST(chr(31) || ('\034LG#1') || chr(31) AS TIMESTAMPTZ) \
                AS VARCHAR) AS DOUBLE PRECISION) ELSE (CAST("t0".qty AS DOUBLE PRECISION) / CAST("t0".qty - 1 AS DOUBLE PRECISION)) \
                END AS "dv", (CAST(CAST("t0".id AS BIGINT) AS BIGINT) << CAST(40 AS INTEGER)) AS "sh"
                FROM trades AS "t0"
                WHERE "t0".ts < TIMESTAMP '9999-12-31T23:59:59.999999'""",
                plan("->filter(r|$r.ts->toOne() < %9999-12-31T23:59:59.999999000)"
                        + "->extend(~[m: r|$r.sym->toOne()->matches('S1.*'), ew: r|$r.sym->toOne()->endsWith('1'),"
                        + " dv: r|$r.qty->toOne() / ($r.qty->toOne() - 1),"
                        + " sh: r|$r.id->toOne()->bitShiftLeft(40)])->select(~[m, ew, dv, sh])"));
        var refused = org.junit.jupiter.api.Assertions.assertThrows(com.legend.sql.DialectCapability.class,
                () -> plan("->filter(r|$r.ts->toOne() < %9999-12-31T23:59:59.999999999)->select(~[id])"));
        org.junit.jupiter.api.Assertions.assertTrue(refused.getMessage().contains(
                "the date-time 9999-12-31T23:59:59.999999999 has 9 fraction digits; Postgres keeps 6"),
                refused.getMessage());
    }

    @Test
    void aRaiseInARangesArgumentIsNoPlannersToEvaluate() {
        // Postgres estimates generate_series's rows from its arguments when it plans, so a raise written as a constant
        // there fires before any row asks for it: within those arguments it carries a volatile piece, as a raise an
        // unnest reads does (2026-10-17, docs/CYPHER_STUDY_2026_10_15.md §12.73)
        String sql = plan("->extend(~[l: r|range(if($r.qty->isEmpty(), {|fail('no start'); 0;}, |$r.qty->toOne()), 3)"
                + "->toVariant()])->select(~[id, l])");
        assertTrue(sql.contains("('no start') || chr(31) || left(CAST(random() AS VARCHAR), 0) AS TIMESTAMPTZ)"), sql);
    }

    @Test
    void intervalFramesAreQuotedSingulars() {
        assertTrue(plan("->extend(over(~ok, ~ts->ascending(), _range(-2, DurationUnit.WEEKS, 3, DurationUnit.HOURS)),"
                + " ~[run:{p,w,r|$r.qty}:y|$y->plus()])->select(~[id, run])")
                .contains("RANGE BETWEEN INTERVAL '14' DAY PRECEDING AND INTERVAL '3' HOUR FOLLOWING"));
    }

    @Test
    void whatPostgresCannotSayIsAWall() {
        // a wall is honest; a guessed spelling is a silent wrong answer. Pure's hashCode is spelled (2026-10-12):
        // the first 64 bits of the MD5 of the values' JSON text, read signed (MariaDB's construction)
        assertTrue(plan("->extend(~[h: r|$r.sym->toOne()->hashCode()])->select(~[id, h])")
                .contains("CAST(CAST('x' || left(md5(CAST(json_build_array("));
        // round(double precision, int) does not exist: a Float to a scale is scaled, rounded half-even
        // (round(double precision) is rint) and scaled back, as DuckDB's ROUND_EVEN(x, s)
        assertTrue(plan("->extend(~[r: r|$r.f8->toOne()->round(2)])->select(~[id, r])").contains(
                "(round(CAST(\"t0\".f8 AS DOUBLE PRECISION) * power(CAST(10 AS DOUBLE PRECISION), CAST(2 AS INTEGER)))"
                        + " / power(CAST(10 AS DOUBLE PRECISION), CAST(2 AS INTEGER)))"));
        // a dynamic pivot's key-discovery round trip is its plan's keys statement, read before its body (B3,
        // 2026-11-11: the text plan is the execution plan's keyed result; until then the one-statement text refused it
        // here as a capability Postgres lacks): a plan whose text does not run alone
        com.legend.plan.QueryPlan pivot = Compiler.query(Compiler.compileModel(MODEL),
                "#>{pg::DB.trades}#->pivot(~[ok], ~[t: r|$r.qty : y|$y->sum()])").plan("pg::RT");
        assertTrue(pivot.plan().root() instanceof com.legend.executionplan.ExecutionPlan.Keyed, pivot.sql());
        assertFalse(pivot.textAlone(), pivot.sql());
        // a DateTime's text, the product's (D1.2, 2026-11-15; the user's ruling of 2026-11-10): to_char's six fraction
        // digits and Z, one call (legend-pure's trimmed form, to_char's US and three written zeros, is the edge's and
        // the judges')
        String toString = plan("->extend(~[s: r|$r.ts->toOne()->toString()])->select(~[id, s])");
        assertTrue(toString.contains("to_char(\"t0\".ts, 'YYYY\"-\"MM\"-\"DD\"T\"HH24\":\"MI\":\"SS\".\"US\"000\"\"Z\"')"),
                toString);
    }

    @Test
    void theOtherDialectsAreUntouched() {
        // the same query on a DuckDB runtime: bare identifiers, DuckDB's ROUND_EVEN
        String duck = Compiler.query(Compiler.compileModel(MODEL.replace("type: Postgres", "type: DuckDB")), "#>{pg::DB.trades}#->extend(~[r: r|$r.f8->toOne()->round()])->select(~[id, r])").plan("pg::RT").sql();
        // 2026-11-12 (the total wall's B): the root's columns labeled (AnsiSqlRenderer#labeled)
        assertEquals("""
                SELECT t0.id AS id, CAST(ROUND_EVEN(t0.f8, 0) AS BIGINT) AS r
                FROM trades AS t0""", duck);
        assertEquals("""
                SELECT "t0".id AS "id", CAST(round(CAST("t0".f8 AS DOUBLE PRECISION)) AS BIGINT) AS "r"
                FROM trades AS "t0"\
                """, plan("->extend(~[r: r|$r.f8->toOne()->round()])->select(~[id, r])"));
    }

    @Test
    void everyUnnestHoldsItsArgumentBehindAScalarSubquery() {
        // Postgres estimates unnest's rows while planning, evaluating the argument's constant
        // sub-expressions (a toOne guard's raise among them) after pulling simple subqueries
        // up, so the argument holds by then the expression of every column it reads; a scalar
        // subquery reaches the estimate as a parameter it does not open (measured on 16.15,
        // 2026-10-17: the Cypher island's UNWIND of a CASE whose guard raises)
        // a list the database computes (a literal list's filter and size unroll to one CASE per element since the
        // plan path branch's merge, 2026-10-22, and reach no unnest): the column's text split, then filtered
        String sql = plan("->extend(~n: r | $r.sym->toOne()->split(',')->filter(e | $e != 'a')->size())"
                + "->select(~[id, n])");
        assertTrue(sql.contains("unnest((SELECT "), sql);
        assertFalse(sql.matches("(?s).*unnest\\((?!\\(SELECT ).*"), "an unnest whose argument is not held: " + sql);
    }

    @Test
    void aPartialDateInDateArithmeticHasAYearOfFourDigits() {
        // Postgres reads a leading field of fewer than three digits as no year ('5-01-01' is 2001-05-01, measured
        // 2026-10-18): the year 5 padded to the first of its period is written 0005 (the independent review)
        String sql = plan("->extend(~[y: r|%5->dateDiff(%6-03, meta::pure::functions::date::DurationUnit.MONTHS)])"
                + "->select(~[id, y])");
        assertTrue(sql.contains("DATE '0005-01-01'") && sql.contains("DATE '0006-03-01'"), sql);
    }
}
