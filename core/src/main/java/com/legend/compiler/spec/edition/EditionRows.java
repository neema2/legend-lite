// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import com.legend.base.Nullable;
import com.legend.compiler.spec.CrossTypeRule;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.model.FunctionId;

import java.util.List;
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

    /** Whether a cast that can never succeed is the core's cast-as-the-database in this edition. */
    boolean impossibleCastIsTheDatabases();

    /** The format a test-data generator's text writes a timestamp in, in this edition (legend-engine's test-data CSV's,
     *  {@code yyyy-MM-dd HH:mm:ss}, {@code DateFmt.SECONDS}: C13 of the one-edition census, 2026-12-03), where lite's
     *  writes the product's text of a date-time ({@code DateFmt.ISO_NANO_Z}). Data the type-checker writes on the
     *  generator's node ({@code TypedTestDataGen#timestampText}), which the planner uses as it is (a boolean that
     *  every reader branched on until the one-edition program's audit of 2026-12-03). */
    java.util.List<com.legend.sql.DateFmt> generatedTimestampText();

    /** The words around an execution's id in an activity's comment in this edition, or null for none: the comment
     *  legend-engine writes ({@code -- "executionTraceID" : "<id>"}; C05 of the one-edition census, 2026-12-03). The
     *  type-checker writes them around a read of the comment, an ordinary string join the database computes
     *  ({@code TraceComments}); until then the plan style's trace cell, written at lowering. */
    @Nullable TraceWords traceWords();

    /** The text before and after an execution's id in an activity's comment. */
    record TraceWords(String before, String after) {
        public TraceWords {
            java.util.Objects.requireNonNull(before, "before");
            java.util.Objects.requireNonNull(after, "after");
        }
    }

    /** For a function that means "as the database" and whose answer depends on the database: where. */
    Map<FunctionId, DatabaseRow> databaseRows();

    /** Where an "as the database" function is the database's own, and what it is elsewhere: on the databases of the
     *  first of {@code ofs} that names the statement's, that one's function; on any other, Pure's own ({@code pures})
     *  or, with {@code pures} null, a refusal naming the user's call. */
    record DatabaseRow(List<Of> ofs, @Nullable FunctionId pures, String named) {
        public DatabaseRow {
            ofs = List.copyOf(ofs);
            if (ofs.isEmpty()) {
                throw new IllegalArgumentException("a database row names the databases where it is the database's own");
            }
        }

        /** One database function, on {@code on}. */
        public DatabaseRow(Set<DatabaseType> on, FunctionId databases, @Nullable FunctionId pures, String named) {
            this(List.of(new Of(on, databases)), pures, named);
        }
    }

    /** The function an "as the database" function is on the databases {@code on}. */
    record Of(Set<DatabaseType> on, FunctionId databases) {
    }

    /** L4 of the one-edition program (2026-12-02): each function whose meaning is this edition's own where a fact of
     *  its call's types holds, to the core's function it becomes there, the first row whose fact holds winning. A fact
     *  is fixed by the program ({@link Fact}), decided where the call is typed. */
    Map<FunctionId, List<WhenTyped>> typedFunctions();

    /** A call becomes {@code becomes} where {@code fact} holds; {@code lastArgument}, where not null, is written after
     *  the call's own arguments (an edition's word, a text constant of its own). */
    record WhenTyped(Fact fact, FunctionId becomes, @Nullable String lastArgument) {
        public WhenTyped(Fact fact, FunctionId becomes) {
            this(fact, becomes, null);
        }
    }

    /** The facts a row may be chosen by: each a fact of the program's types, never a value. */
    enum Fact {
        /** Every call. */
        ALWAYS,
        /** The first operand is declared a Float. */
        FIRST_OPERAND_A_FLOAT,
        /** The first operand is declared a DateTime. */
        FIRST_OPERAND_A_DATE_TIME,
        /** The first operand is always empty (its multiplicity {@code [0]}). */
        FIRST_OPERAND_ALWAYS_EMPTY,
        /** The first operand holds no value or one (its multiplicity {@code [0..1]}). */
        FIRST_OPERAND_ZERO_OR_ONE,
        /** The first operand is a row's cells ({@code $r.values}). */
        FIRST_OPERAND_A_ROWS_CELLS,
        /** The call's value can hold two equal values of different types (a Number, an abstract Date, Any, a type
         *  variable). */
        A_TIE_CAN_STAND
    }

    /** L4: each "as the database" function {@link #typedFunctions} chooses, to the function it is outside any store
     *  query, where legend-engine's own Java runs the code with Pure's meaning ({@code OutsideAStoreQuery}): Pure's
     *  own, or a core function of the edition's that is the same inside a store query and outside one (legend-engine's
     *  {@code max} of two numbers keeps a tie's own element there). A function {@link #calledFunctions} chooses is
     *  the function it was chosen for, and is not listed. */
    Map<FunctionId, FunctionId> outsideFunctions();
}
