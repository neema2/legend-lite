// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.builtin.Pure;
import com.legend.compiler.spec.CrossTypeRule;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.edition.EditionRows;
import com.legend.model.FunctionId;

import java.util.Map;

/**
 * P3 (the one-edition program's proof, 2026-12-02): LEGEND-ENGINE'S EDITION, AS ROWS the compatibility edge contributes
 * and the core finds as a service (the user, 2026-12-01: "the 'engine' edition is ONE edition that means engine answers
 * from database and pure answers outside"). Each row names one of the core's functions, each meaning "as the database":
 * where the planner finds the code outside any store query it becomes Pure's own, and where its answer also depends on
 * the database, the planner settles it for the statement's database from the rows here.
 */
public final class EngineEditionRows implements EditionRows {

    /** A service's provider: found by the core, never made by hand. */
    public EngineEditionRows() {
    }

    @Override
    public Edition edition() {
        return Edition.ENGINE;
    }

    /** A comparison sent to the database as written: {@code 1 == 1.0} is the database's {@code 1 = 1.0}. */
    @Override
    public CrossTypeRule crossTypes() {
        return EngineCrossTypes.RULE;
    }

    /** As written, and an equality's empty side the database's inside a store query (step 6B's slice 7). */
    @Override
    public FunctionId comparisonFunction(FunctionId lites) {
        return com.legend.builtin.Comparisons.asWrittenInPlace(lites);
    }

    private static final Map<FunctionId, FunctionId> CALLED = called();

    /** Each function legend-engine sends to the database as it has it inside a store query, to the core's function
     *  that means so: the one-argument and the two-argument overloads in their declared order (builtin.Pure). */
    private static Map<FunctionId, FunctionId> called() {
        Map<FunctionId, FunctionId> m = new java.util.LinkedHashMap<>();
        m.put(FunctionId.of(Pure.SUBSTRING__STRING_1__INTEGER_1),
                FunctionId.of(Pure.SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1));
        m.put(FunctionId.of(Pure.SUBSTRING__STRING_1__INTEGER_1__INTEGER_1),
                FunctionId.of(Pure.SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1));
        m.put(FunctionId.of(Pure.TRIM__STRING_1), FunctionId.of(Pure.TRIM_AS_THE_DATABASE__STRING_1));
        m.put(FunctionId.of(Pure.DIVIDE__NUMBER_1__NUMBER_1), FunctionId.of(Pure.DIVIDE_AS_THE_DATABASE__NUMBER_1__NUMBER_1));
        m.put(FunctionId.of(Pure.DIVIDE__DECIMAL_1__DECIMAL_1__INTEGER_1),
                FunctionId.of(Pure.DIVIDE_AS_THE_DATABASE__DECIMAL_1__DECIMAL_1__INTEGER_1));
        // L4 (2026-12-02): the rest of legend-engine's table, each its own function (EngineTable's rows until then)
        pairs(m, Pure.AT_STRING_SUBSTR, Pure.AT_LEGEND_LITE_SUBSTR_AS_THE_DATABASE);
        m.put(FunctionId.of(Pure.INDEX_OF__STRING_1__STRING_1), Pure.AT_LEGEND_LITE_INDEX_OF_AS_THE_DATABASE.get(0));
        pairs(m, Pure.AT_MATH_ROUND, Pure.AT_LEGEND_LITE_ROUND_AS_THE_DATABASE);
        pairs(m, Pure.AT_DATE_DATE_DIFF, Pure.AT_LEGEND_LITE_DATE_DIFF_AS_THE_DATABASE);
        pairs(m, Pure.AT_LEGEND_LITE_IS_NUMERIC, Pure.AT_LEGEND_LITE_IS_NUMERIC_AS_THE_DATABASE);
        pairs(m, Pure.AT_STRING_SPLIT_PART, Pure.AT_LEGEND_LITE_SPLIT_PART_AS_THE_DATABASE);
        pairs(m, Pure.AT_MATH_TO_DECIMAL, Pure.AT_LEGEND_LITE_TO_DECIMAL_AS_THE_DATABASE);
        // ruling 7 (the user, 2026-12-05): legend-engine sends executeInDb's text whole and the database holds each value
        // as it does (S181's row: Postgres rounds, MariaDB cuts); lite's and legend-pure's refuse what it cannot hold
        m.put(FunctionId.of(Pure.EXECUTE_IN_DB__STRING_1__CONN_1__INTEGER_1__INTEGER_1),
                FunctionId.of(Pure.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1__INTEGER_1__INTEGER_1));
        m.put(FunctionId.of(Pure.EXECUTE_IN_DB__STRING_1__CONN_1),
                FunctionId.of(Pure.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1));
        m.put(FunctionId.of(Pure.EXECUTE_IN_DB__STRING_1__CONNECTION_STORE_1),
                FunctionId.of(Pure.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONNECTION_STORE_1));
        pairs(m, Pure.AT_STRING_PARSE_INTEGER, Pure.AT_LEGEND_LITE_PARSE_INTEGER_AS_THE_DATABASE);
        pairs(m, Pure.AT_STRING_PARSE_FLOAT, Pure.AT_LEGEND_LITE_PARSE_FLOAT_AS_THE_DATABASE);
        // the functions legend-engine's SQL writes no check for inside a store query (its census class A,
        // docs/records/pure-v1-engine-census-2026-11-17.md; L4, 2026-12-02: the door's table's checks until then): a zero divisor, a negative
        // square root, an inverse sine or cosine outside [-1, 1], a shift out of range, a zero step, a list's slice of
        // inverted bounds -- the database's own answer, the operation alone
        pairs(m, Pure.AT_MATH_REM, Pure.AT_LEGEND_LITE_REM_AS_THE_DATABASE);
        pairs(m, Pure.AT_LEGEND_LITE_QUOTIENT, Pure.AT_LEGEND_LITE_QUOTIENT_AS_THE_DATABASE);
        pairs(m, Pure.AT_MATH_SQRT, Pure.AT_LEGEND_LITE_SQRT_AS_THE_DATABASE);
        pairs(m, Pure.AT_MATH_ASIN, Pure.AT_LEGEND_LITE_ASIN_AS_THE_DATABASE);
        pairs(m, Pure.AT_MATH_ACOS, Pure.AT_LEGEND_LITE_ACOS_AS_THE_DATABASE);
        pairs(m, Pure.AT_MATH_BIT_SHIFT_LEFT, Pure.AT_LEGEND_LITE_BIT_SHIFT_LEFT_AS_THE_DATABASE);
        pairs(m, Pure.AT_MATH_BIT_SHIFT_RIGHT, Pure.AT_LEGEND_LITE_BIT_SHIFT_RIGHT_AS_THE_DATABASE);
        m.put(FunctionId.of(Pure.RANGE__INTEGER_1__INTEGER_1__INTEGER_1), Pure.AT_LEGEND_LITE_RANGE_AS_THE_DATABASE.get(0));
        m.put(FunctionId.of(Pure.SLICE__T_MANY__INTEGER_1__INTEGER_1), Pure.AT_LEGEND_LITE_SLICE_AS_THE_DATABASE.get(0));
        // a String property mapped to a column of another kind (the honest-verdicts build's part 2, M1, 2026-12-05; the
        // user's ruling of that day, each edition answers as its upstream does; the orchestrator's option A):
        // legend-engine types the value String, casts it where the value is consumed (inside an expression, on a
        // database that does not coerce) and leaves the raw cell at a projection's root (an integer over an INT
        // column: tree.pure's [11, ...], testUnionForSQLQueryMerging.pure's 2222) -- the WIRE cast, the generic
        // castAsDeclared; lite's and legend-pure's keep castAsDeclared(value), a real cast to the text the property holds
        m.put(FunctionId.of(Pure.CAST_AS_DECLARED__ANY_01), FunctionId.of(Pure.CAST_AS_DECLARED__ANY_01__T_1));
        // a String property read through a JOIN from a column of another kind (the confirming audit's S4, 2026-12-05;
        // RULINGS item 17): legend-engine's own SQL reads the column bare there (testUnionForSQLQueryMerging.pure's
        // golden) -- the generic typeAsDeclared, the type alone; lite's and legend-pure's keep typeAsDeclared(value), a
        // real cast to the text the property holds
        m.put(FunctionId.of(Pure.TYPE_AS_DECLARED__ANY_01), FunctionId.of(Pure.TYPE_AS_DECLARED__ANY_01__T_1));
        return java.util.Collections.unmodifiableMap(m);
    }

    /** Each overload of {@code from} to the overload at its place in {@code to} (both in their declared order). */
    private static void pairs(Map<FunctionId, FunctionId> m, java.util.List<FunctionId> from,
            java.util.List<FunctionId> to) {
        if (from.size() != to.size()) {
            throw new IllegalStateException("legend-engine's rows pair each overload: " + from + " and " + to);
        }
        for (int i = 0; i < from.size(); i++) {
            m.put(from.get(i), to.get(i));
        }
    }

    /** {@code substring} (the database's SUBSTRING over the arguments as given), {@code trim} (its one-argument TRIM),
     *  {@code divide} (no zero check), and since L4 {@code substr}, the String {@code indexOf}, {@code round},
     *  {@code dateDiff}, {@code isNumeric}, {@code splitPart}, {@code toDecimal} and the plain parses: the database's
     *  inside a store query. */
    @Override
    public Map<FunctionId, FunctionId> calledFunctions() {
        return CALLED;
    }

    /** legend-engine's processCast of a scalar is the value itself (pureToSQLQuery.pure:3160-3183). */
    @Override
    public boolean impossibleCastIsTheDatabases() {
        return true;
    }

    /** legend-engine's test-data CSV writes a timestamp to the second ({@code toCSVString}'s {@code SimpleDateTimeFormat},
     *  helperFunctions.pure:214-243): the generator's text in this edition's code (C13, L7, 2026-12-03; the door's
     *  two-form printing until then). */
    @Override
    public java.util.List<com.legend.sql.DateFmt> generatedTimestampText() {
        return com.legend.sql.DateFmt.SECONDS;
    }

    /** legend-engine's trace comment around the execution's id (its executor's, RelationalExecutor.java:332; D1.4,
     *  2026-11-15): an activity's comment read in this edition's code (C05, L7, 2026-12-03; the plan style's trace
     *  cell, written at lowering, until then). */
    @Override
    public TraceWords traceWords() {
        return TRACE_WORDS;
    }

    static final TraceWords TRACE_WORDS = new TraceWords("-- \"executionTraceID\" : \"", "\"");

    private static final Map<FunctionId, DatabaseRow> DATABASES = databases();

    private static Map<FunctionId, DatabaseRow> databases() {
        Map<FunctionId, DatabaseRow> m = new java.util.LinkedHashMap<>();
        m.put(Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(0), new DatabaseRow(PureText.ENGINE_FUNCTIONS_READ,
                Pure.AT_LEGEND_LITE_SUBSTRING_OF_THE_DATABASE.get(0), null, "substring/2"));
        m.put(Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(1), new DatabaseRow(PureText.ENGINE_FUNCTIONS_READ,
                Pure.AT_LEGEND_LITE_SUBSTRING_OF_THE_DATABASE.get(1), null, "substring/3"));
        m.put(Pure.AT_LEGEND_LITE_TRIM_AS_THE_DATABASE.get(0), new DatabaseRow(PureText.ENGINE_DATABASES,
                Pure.AT_LEGEND_LITE_TRIM_OF_THE_DATABASE.get(0), Pure.AT_STRING_TRIM.get(0), "trim/1"));
        // L4 (2026-12-02), from legend-engine's table (EngineTable until then; its registers S130, S134, S370, S383,
        // S384, S423, S425, S426): read and run on the databases of each set, refused elsewhere where no Pure's own is
        // named
        // substr: always corrected (legend-engine's processSubstr: SUBSTRING over start + 1 and end - start)
        each(m, Pure.AT_LEGEND_LITE_SUBSTR_AS_THE_DATABASE, PureText.ENGINE_FUNCTIONS_READ,
                Pure.AT_LEGEND_LITE_SUBSTR_OF_THE_DATABASE, null, "substr/2", "substr/3");
        // the two-argument String indexOf: the database's position
        each(m, Pure.AT_LEGEND_LITE_INDEX_OF_AS_THE_DATABASE, PureText.ENGINE_FUNCTIONS_READ,
                Pure.AT_LEGEND_LITE_POSITION_OF_THE_DATABASE, null, "indexOf/2");
        // round: the database's own ROUND, a half away from zero on DuckDB and H2 (transformRoundForDuckDB, H2's round)
        each(m, Pure.AT_LEGEND_LITE_ROUND_AS_THE_DATABASE, PureText.ENGINE_FUNCTIONS_READ,
                Pure.AT_LEGEND_LITE_ROUND_OF_THE_DATABASE, null, "round/2", "round/2", "round/1");
        // dateDiff: the database's own date difference for every unit (duckdbExtension.pure:213,
        // toPostgresModel.pure:397; ruled 2026-11-26, "Yes all units")
        each(m, Pure.AT_LEGEND_LITE_DATE_DIFF_AS_THE_DATABASE, PureText.ENGINE_FUNCTIONS_READ,
                Pure.AT_LEGEND_LITE_DATE_DIFF_OF_THE_DATABASE, null, "dateDiff/3", "dateDiff/3");
        // isNumeric: legend-engine's own form on each database (toPostgresModel.pure:367 through
        // sqlDialectDefaults.pure:894-897, 966-970: a plain decimal's text; duckdbExtension.pure:238: lower = upper),
        // refused on any other
        m.put(Pure.AT_LEGEND_LITE_IS_NUMERIC_AS_THE_DATABASE.get(0), new DatabaseRow(java.util.List.of(
                new Of(PureText.ENGINE_IS_NUMERIC_BY_PATTERN, Pure.AT_LEGEND_LITE_TEXT_IS_PLAIN_DECIMAL.get(0)),
                new Of(PureText.ENGINE_IS_NUMERIC_BY_CASE, Pure.AT_LEGEND_LITE_TEXT_HAS_NO_CASED_LETTER.get(0))),
                null, "isNumeric/1"));
        // splitPart: the database's own split_part over the index plus one (pureToSQLQuery.pure:3197-3204,
        // duckdbExtension.pure:276; "Yes match split fully"), and Pure's where legend-engine computes it in its own
        // Java (H2's legend_h2_extension_split_part, which drops empty parts as Pure does)
        each(m, Pure.AT_LEGEND_LITE_SPLIT_PART_AS_THE_DATABASE, PureText.ENGINE_SPLIT_PART_READ,
                Pure.AT_LEGEND_LITE_SPLIT_PART_OF_THE_DATABASE, Pure.AT_STRING_SPLIT_PART, "splitPart/3");
        // toDecimal: the bare DECIMAL where it answers (no fraction digit on H2: toDecimal(3.8) is 4), Pure's elsewhere
        each(m, Pure.AT_LEGEND_LITE_TO_DECIMAL_AS_THE_DATABASE, PureText.ENGINE_BARE_DECIMAL_READ,
                Pure.AT_LEGEND_LITE_BARE_DECIMAL_OF_THE_DATABASE, Pure.AT_MATH_TO_DECIMAL, "toDecimal/1");
        // the plain parses: the database's own cast on every database legend-engine has; the checked parse on any
        // other, where a cast can answer a value for a text that is no number (SQLite's CAST('abc' AS INTEGER) is 0)
        each(m, Pure.AT_LEGEND_LITE_PARSE_INTEGER_AS_THE_DATABASE, PureText.ENGINE_DATABASES,
                Pure.AT_LEGEND_LITE_INTEGER_CAST_OF_THE_DATABASE, Pure.AT_STRING_PARSE_INTEGER, "parseInteger/1");
        each(m, Pure.AT_LEGEND_LITE_PARSE_FLOAT_AS_THE_DATABASE, PureText.ENGINE_DATABASES,
                Pure.AT_LEGEND_LITE_FLOAT_CAST_OF_THE_DATABASE, Pure.AT_STRING_PARSE_FLOAT, "parseFloat/1");
        // a Float's text: the database's own cast to text on every database legend-engine has (cast(%s as varchar),
        // each lane's reading: docs/records/edition-homework/lanes/engine-templates-2026-11-26.md), read as a double
        // first where its literal processor casts a Float literal so; Pure's text on any other. The user's ruling of
        // 2026-11-26, "agreed on float/date text for engine"
        m.put(Pure.AT_LEGEND_LITE_FLOAT_TEXT_AS_THE_DATABASE.get(0), new DatabaseRow(java.util.List.of(
                new Of(PureText.ENGINE_FLOAT_LITERAL_AS_DOUBLE,
                        Pure.AT_LEGEND_LITE_FLOAT_TEXT_OF_THE_DATABASES_DOUBLE.get(0)),
                new Of(PureText.ENGINE_DATABASES, Pure.AT_LEGEND_LITE_FLOAT_TEXT_OF_THE_DATABASE.get(0))),
                FunctionId.of(Pure.TO_STRING__ANY_1), "toString(Float)"));
        // a DateTime's text, a literal's too: the database's own (legend-engine casts every type to varchar; "datetime
        // for engine should use engines database form", "match engine for engine"), Pure's text on any other (a
        // written one's legend-pure's, dateTimeTextAsPure: census C11, 2026-12-03, lite's toString until then, whose
        // literal's text the door's style answered legend-pure's way)
        m.put(Pure.AT_LEGEND_LITE_DATE_TIME_TEXT_AS_THE_DATABASE.get(0), new DatabaseRow(PureText.ENGINE_DATABASES,
                Pure.AT_LEGEND_LITE_DATE_TIME_TEXT_OF_THE_DATABASE.get(0),
                Pure.AT_LEGEND_LITE_DATE_TIME_TEXT_AS_PURE.get(0), "toString(DateTime)"));
        // toOne of an operand that is always empty: no check, the operand's SQL null (legend-engine's processNoOp)
        m.put(Pure.AT_LEGEND_LITE_TO_ONE_OF_EMPTY_AS_THE_DATABASE.get(0), new DatabaseRow(PureText.ENGINE_FUNCTIONS_READ,
                Pure.AT_LEGEND_LITE_TRUST_ONE.get(0), null, "toOne(empty)"));
        return java.util.Collections.unmodifiableMap(m);
    }

    /** Each overload of {@code asTheDatabase} the database's own {@code of} (the overload at its place) on {@code on},
     *  and elsewhere Pure's own {@code pures} (the overload at its place) or, with {@code pures} null, refused,
     *  named by the name at its place. */
    private static void each(Map<FunctionId, DatabaseRow> m, java.util.List<FunctionId> asTheDatabase,
            java.util.Set<com.legend.model.ConnectionDefinition.DatabaseType> on, java.util.List<FunctionId> of,
            @com.legend.base.Nullable java.util.List<FunctionId> pures, String... names) {
        if (asTheDatabase.size() != of.size() || asTheDatabase.size() != names.length
                || pures != null && pures.size() != of.size()) {
            throw new IllegalStateException("legend-engine's database rows name each overload: " + asTheDatabase);
        }
        for (int i = 0; i < of.size(); i++) {
            m.put(asTheDatabase.get(i), new DatabaseRow(on, of.get(i), pures == null ? null : pures.get(i), names[i]));
        }
    }

    /** {@code substring} (the database's SUBSTRING over the arguments as given): read and run on the databases of
     *  {@code PureText.ENGINE_FUNCTIONS_READ}, refused elsewhere; {@code trim}: the database's own on every database
     *  legend-engine has, Pure's elsewhere; and the rows L4 moved here from legend-engine's table, each with its
     *  databases. */
    @Override
    public Map<FunctionId, DatabaseRow> databaseRows() {
        return DATABASES;
    }

    private static final Map<FunctionId, java.util.List<WhenTyped>> TYPED = typed();

    /** legend-engine's functions chosen by a fact of the call's types (L4, 2026-12-02; EngineTable's rows until then):
     *  where equal numbers of different types land and which a sort, {@code max}, {@code min}, {@code greatest} and
     *  {@code least} keep ({@link UpstreamTies}); an empty TDS cell's text ({@link EmptyCellTexts}); and inside a store
     *  query the database's own text of a Float and of a DateTime, a {@code toOne} of an operand that is always empty
     *  unchecked (legend-engine's processNoOp), and {@code max} and {@code min} of two numbers as the database's CASE
     *  over the two, so an Integer and a Float answer a Float whichever wins (legend-engine's
     *  {@code max.pure:27-30}, {@code min.pure:27-30}; the user, 2026-11-27: "great to match engine but only if not
     *  too complex and costly"). */
    private static Map<FunctionId, java.util.List<WhenTyped>> typed() {
        Map<FunctionId, java.util.List<WhenTyped>> m = new java.util.LinkedHashMap<>(UpstreamTies.TYPED);
        m.putAll(EmptyCellTexts.TYPED);
        // legend-pure's parseJSON, which legend-engine's tests run (PureEditionRows.LENIENT_JSON)
        m.putAll(PureEditionRows.LENIENT_JSON);
        // legend-pure's format of a written DateTime (PureEditionRows.FORMAT_AS_PURE; census C11, 2026-12-03)
        m.putAll(PureEditionRows.FORMAT_AS_PURE);
        m.put(FunctionId.of(Pure.TO_STRING__ANY_1), java.util.List.of(
                new WhenTyped(Fact.FIRST_OPERAND_A_FLOAT, Pure.AT_LEGEND_LITE_FLOAT_TEXT_AS_THE_DATABASE.get(0)),
                new WhenTyped(Fact.FIRST_OPERAND_A_DATE_TIME, Pure.AT_LEGEND_LITE_DATE_TIME_TEXT_AS_THE_DATABASE.get(0))));
        // toOne: of an operand that is always empty, the operand's SQL null; of any other, no check inside a store
        // query (legend-engine's processNoOp, registered for toOne_T_MANY__T_1_, the one-argument form alone, by
        // function, whatever the operand's multiplicity: pureToSQLQuery.pure:10793; its census class A,
        // SIZE_NOT_MULTIPLICITY: EditionTable.checks until L4). Every operand, not only one typed [0..1] (spike theme E, 2026-12-06, S482): the store resolver makes a
        // [*] or [1] operand a [0..1] read after the type-checker (a filtered to-many, a milestoned navigation, a
        // LEFT OUTER JOIN's column), which a fact of the typed operand cannot see. Outside a store query it is Pure's own
        // toOne (OUTSIDE, below).
        m.put(FunctionId.of(Pure.TO_ONE__T_MANY), java.util.List.of(
                new WhenTyped(Fact.FIRST_OPERAND_ALWAYS_EMPTY, Pure.AT_LEGEND_LITE_TO_ONE_OF_EMPTY_AS_THE_DATABASE.get(0)),
                new WhenTyped(Fact.ALWAYS, Pure.AT_LEGEND_LITE_TO_ONE_AS_THE_DATABASE.get(0))));
        // (the message form, toOne(values, message), has no row: it is Pure's toOne for every operand, an empty one
        // raising. It raises Pure's size text, not the caller's message, which legend-pure raises: lite's store lowering
        // drops the message argument, a known gap and a follow-up (docs/records/build-audit-backfill-2026-12-07/BUILD.md,
        // section 5; the backfill fixes, 2026-12-07). legend-engine maps only toOne_T_MANY__T_1_ to processNoOp and has no SQL translation for
        // the message form, "No SQL translation exists" (pureToSQLQuery.pure:2892); legend-pure raises the message
        // (CompiledSupport.toOneWithMessage). Its [0..1] operand answered the database's NULL until the backfill audit
        // of 2026-12-07, a NULL where Pure raises)
        // max and min of two numbers: the database's CASE, never the tie's row of the same overload
        m.put(FunctionId.of(Pure.MAX__NUMBER_1__NUMBER_1), java.util.List.of(
                new WhenTyped(Fact.ALWAYS, Pure.AT_LEGEND_LITE_MAX_OF_TWO_AS_THE_DATABASE.get(0))));
        m.put(FunctionId.of(Pure.MIN__NUMBER_1__NUMBER_1), java.util.List.of(
                new WhenTyped(Fact.ALWAYS, Pure.AT_LEGEND_LITE_MIN_OF_TWO_AS_THE_DATABASE.get(0))));
        return java.util.Collections.unmodifiableMap(m);
    }

    @Override
    public Map<FunctionId, java.util.List<WhenTyped>> typedFunctions() {
        return TYPED;
    }

    private static final Map<FunctionId, FunctionId> OUTSIDE = Map.of(
            Pure.AT_LEGEND_LITE_FLOAT_TEXT_AS_THE_DATABASE.get(0), FunctionId.of(Pure.TO_STRING__ANY_1),
            // a written DateTime's text legend-pure's (census C11, 2026-12-03)
            Pure.AT_LEGEND_LITE_DATE_TIME_TEXT_AS_THE_DATABASE.get(0), Pure.AT_LEGEND_LITE_DATE_TIME_TEXT_AS_PURE.get(0),
            Pure.AT_LEGEND_LITE_TO_ONE_OF_EMPTY_AS_THE_DATABASE.get(0), FunctionId.of(Pure.TO_ONE__T_MANY),
            Pure.AT_LEGEND_LITE_TO_ONE_AS_THE_DATABASE.get(0), FunctionId.of(Pure.TO_ONE__T_MANY),
            // outside a store query legend-engine's own Java keeps the winner's own element, as legend-pure does
            Pure.AT_LEGEND_LITE_MAX_OF_TWO_AS_THE_DATABASE.get(0), FunctionId.of(Pure.MAX_KEEPING_TIES__T_1__T_1),
            Pure.AT_LEGEND_LITE_MIN_OF_TWO_AS_THE_DATABASE.get(0), FunctionId.of(Pure.MIN_AS_A_FOLD__T_1__T_1),
            // ruling 7 (2026-12-05): legend-engine's executeInDb means the same wherever it is called -- it is never in a
            // store query, and outside one it is still the database's to hold each value
            Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(0), Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(0),
            Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(1), Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(1),
            Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(2), Pure.AT_LEGEND_LITE_EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS.get(2));

    /** Outside a store query: Pure's own text and {@code toOne}, and {@code max} and {@code min} of two keeping a tie's
     *  own element (legend-pure's answer, {@link UpstreamTies}); legend-engine's {@code executeInDb} itself. */
    @Override
    public Map<FunctionId, FunctionId> outsideFunctions() {
        return OUTSIDE;
    }
}
