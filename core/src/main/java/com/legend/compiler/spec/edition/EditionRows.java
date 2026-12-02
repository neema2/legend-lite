// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.compiler.spec.CrossTypeRule;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.FunctionId;

import java.util.Map;
import java.util.Set;

/**
 * P3 (the one-edition program's proof, 2026-12-02): AN EDITION'S ROWS, AS DATA. The core owns the mechanism and lite's
 * edition (its defaults); the compatibility edge contributes legend-pure's and legend-engine's editions as an
 * implementation of this, registered as a service, which the core finds ({@link EditionRules}). Every row names one of
 * the core's own functions or rules, each named by what it does: the edge writes no lowering and no SQL, and the core
 * depends on nothing of the edge. A build without the edge has lite's edition alone.
 */
public interface EditionRows {

    /** The edition these rows are: legend-pure's or legend-engine's (lite's is the core's, never a provider's). */
    Edition edition();

    /** What a comparison across types is in this edition. */
    CrossTypeRule crossTypes();

    /** The function a call of one of lite's comparison families is in this edition. */
    FunctionId comparisonFunction(FunctionId lites);

    /** Each function whose meaning is this edition's own, to the core's function it becomes. */
    Map<FunctionId, FunctionId> calledFunctions();

    /** P5: each function whose meaning is this edition's own only where its list can hold numbers of different types
     *  (a tie between {@code 3} and {@code 3.0}), to the core's function it becomes there: a fact of the list's type,
     *  decided where the call is typed; a list of one type keeps the call's own function. */
    Map<FunctionId, FunctionId> tieFunctions();

    /** Whether a cast that can never succeed is the core's cast-as-the-database in this edition. */
    boolean impossibleCastIsTheDatabases();

    /** For a function that means "as the database" and whose answer depends on the database: where. */
    Map<FunctionId, DatabaseRow> databaseRows();

    /** What an "as the database" function is on each database where legend-engine's answer was read ({@code on}: the
     *  core's plain function per database, the spike of 2026-12-02 letting one function answer differently on two),
     *  and what it is elsewhere: Pure's own ({@code pures}) or, with {@code pures} null, a refusal naming the user's
     *  call. */
    record DatabaseRow(Map<DatabaseType, FunctionId> on, @Nullable FunctionId pures, String named) {

        public DatabaseRow {
            on = java.util.Collections.unmodifiableMap(new java.util.EnumMap<>(on));
        }

        /** One plain function on every database of {@code databases}. */
        public static DatabaseRow same(Set<DatabaseType> databases, FunctionId function, @Nullable FunctionId pures,
                String named) {
            Map<DatabaseType, FunctionId> on = new java.util.EnumMap<>(DatabaseType.class);
            databases.forEach(d -> on.put(d, function));
            return new DatabaseRow(on, pures, named);
        }
    }
}
