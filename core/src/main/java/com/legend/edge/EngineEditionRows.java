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
        return CrossTypeRule.AS_WRITTEN;
    }

    /** As written, and an equality's empty side the database's inside a store query (step 6B's slice 7). */
    @Override
    public FunctionId comparisonFunction(FunctionId lites) {
        return com.legend.builtin.Comparisons.asWrittenInPlace(lites);
    }

    private static final Map<FunctionId, FunctionId> CALLED = Map.of(
            FunctionId.of(Pure.SUBSTRING__STRING_1__INTEGER_1),
            FunctionId.of(Pure.SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1),
            FunctionId.of(Pure.SUBSTRING__STRING_1__INTEGER_1__INTEGER_1),
            FunctionId.of(Pure.SUBSTRING_AS_THE_DATABASE__STRING_1__INTEGER_1__INTEGER_1),
            FunctionId.of(Pure.TRIM__STRING_1), FunctionId.of(Pure.TRIM_AS_THE_DATABASE__STRING_1),
            FunctionId.of(Pure.DIVIDE__NUMBER_1__NUMBER_1), FunctionId.of(Pure.DIVIDE_AS_THE_DATABASE__NUMBER_1__NUMBER_1),
            FunctionId.of(Pure.DIVIDE__DECIMAL_1__DECIMAL_1__INTEGER_1),
            FunctionId.of(Pure.DIVIDE_AS_THE_DATABASE__DECIMAL_1__DECIMAL_1__INTEGER_1),
            FunctionId.of(Pure.PARSE_DECIMAL__STRING_1), FunctionId.of(Pure.PARSE_DECIMAL_AS_THE_DATABASE__STRING_1));

    /** {@code substring} (the database's SUBSTRING over the arguments as given), {@code trim} (its one-argument TRIM)
     *  and {@code divide} (no zero check): the database's inside a store query. */
    @Override
    public Map<FunctionId, FunctionId> calledFunctions() {
        return CALLED;
    }

    /** A plain sort keeps a tie of value in the order written, as legend-pure's (UpstreamTies; P5, 2026-12-02). */
    @Override
    public Map<FunctionId, FunctionId> tieFunctions() {
        return UpstreamTies.FUNCTIONS;
    }

    /** legend-engine's processCast of a scalar is the value itself (pureToSQLQuery.pure:3160-3183). */
    @Override
    public boolean impossibleCastIsTheDatabases() {
        return true;
    }

    private static final Map<FunctionId, DatabaseRow> DATABASES = Map.of(
            Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(0), DatabaseRow.same(PureText.ENGINE_FUNCTIONS_READ,
                    Pure.AT_LEGEND_LITE_SUBSTRING_OF_THE_DATABASE.get(0), null, "substring/2"),
            Pure.AT_LEGEND_LITE_SUBSTRING_AS_THE_DATABASE.get(1), DatabaseRow.same(PureText.ENGINE_FUNCTIONS_READ,
                    Pure.AT_LEGEND_LITE_SUBSTRING_OF_THE_DATABASE.get(1), null, "substring/3"),
            Pure.AT_LEGEND_LITE_TRIM_AS_THE_DATABASE.get(0), DatabaseRow.same(PureText.ENGINE_DATABASES,
                    Pure.AT_LEGEND_LITE_TRIM_OF_THE_DATABASE.get(0), Pure.AT_STRING_TRIM.get(0), "trim/1"),
            Pure.AT_LEGEND_LITE_PARSE_DECIMAL_AS_THE_DATABASE.get(0), parseDecimal());

    /** legend-engine's one-argument parseDecimal (the parseDecimal spike, 2026-12-02; read in the pinned sources):
     *  {@code cast(%s as decimal(5, 2))} on H2 (h2Extension2_1_214.pure transformParseDecimalH2), {@code cast(%s as
     *  decimal)} -- the database's own DECIMAL -- on every other database legend-engine has (extensionDefaults.pure
     *  transformParseDecimal; ClickHouse's {@code Decimal} the same), Pure's own where legend-engine has none. */
    private static DatabaseRow parseDecimal() {
        java.util.Map<com.legend.model.ConnectionDefinition.DatabaseType, FunctionId> on =
                new java.util.EnumMap<>(com.legend.model.ConnectionDefinition.DatabaseType.class);
        for (var d : PureText.ENGINE_DATABASES) {
            on.put(d, d == com.legend.model.ConnectionDefinition.DatabaseType.H2
                    ? Pure.AT_LEGEND_LITE_PARSE_DECIMAL_AS_DECIMAL_5_2.get(0)
                    : Pure.AT_LEGEND_LITE_PARSE_DECIMAL_OF_THE_DATABASE.get(0));
        }
        return new DatabaseRow(on, FunctionId.of(Pure.PARSE_DECIMAL__STRING_1), "parseDecimal/1");
    }

    /** {@code substring}: read and run on the databases of {@code PureText.ENGINE_FUNCTIONS_READ}, refused elsewhere;
     *  {@code trim}: the database's own on every database legend-engine has, Pure's elsewhere. */
    @Override
    public Map<FunctionId, DatabaseRow> databaseRows() {
        return DATABASES;
    }
}
