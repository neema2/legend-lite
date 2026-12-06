// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.result;

import com.legend.executionplan.ExecutionPlan;

import java.util.List;

/**
 * PURE'S WHOLE RESULT AS AN ANSWER (piece 2(b), the user's decision 2, 2026-12-06): an object holding a table -- an
 * {@code execute(...)}'s rows and its activities, one object whose JSON the database built (the plan's one column, of
 * the type {@code meta::pure::mapping::Result}). The JSON writer writes its structure; a format that cannot hold an
 * object holding a table refuses it by name, saying what to read instead.
 */
public final class WholeResults {

    /** The type of Pure's Result, as an answer's column spells it (the platform's own type, by its short name, with its
     *  type arguments: {@code Result<Relation<(name:String[1])>>}). */
    public static final String RESULT = "Result";

    private WholeResults() {
    }

    /** Whether {@code columns} are an answer of Pure's whole Result. */
    public static boolean isOne(List<ExecutionPlan.Column> columns) {
        String type = columns.size() == 1 ? columns.get(0).type() : "";
        return type.equals(RESULT) || type.startsWith(RESULT + "<")
                || type.equals("meta::pure::mapping::" + RESULT) || type.startsWith("meta::pure::mapping::" + RESULT + "<");
    }

    /** The refusal of a whole Result in {@code format}, which cannot hold an object holding a table. */
    public static com.legend.error.NotImplementedException refused(String format) {
        return new com.legend.error.NotImplementedException("an execute(...)'s whole Result (an object holding a"
                + " table) has no " + format + " form: answer its .values or its .activities instead");
    }
}
