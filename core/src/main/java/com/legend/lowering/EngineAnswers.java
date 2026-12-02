// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.spec.typed.TypedNativeCall;

/**
 * SPIKE 4 (the one-edition program, 2026-12-01): WHETHER ONE OF LEGEND-ENGINE'S OWN FUNCTIONS ANSWERS AS THE DATABASE a
 * statement runs on. The type-checker chose the function (the engine edition's own, {@code EditionRules.calledFunction});
 * the database is the planner's to know, so the planner hands the lowering this answer for the statement's database.
 * A fact of the function and the database, never of who is asking: a lite or legend-pure query holds none of these
 * functions and never asks.
 */
@FunctionalInterface
public interface EngineAnswers {

    /** Whether {@code call}, inside a store query, is the database's own function here: true, the database's; false,
     *  Pure's; a refusal by name where legend-engine's answer on this database was never checked (never guessed).
     *  {@code corrected}: under legend-engine's corrected-substring flag, as a refusal names it. */
    boolean asTheDatabase(TypedNativeCall call, boolean corrected);

    /** The product's: it holds no engine function, and is never asked. */
    EngineAnswers NONE = (call, corrected) -> {
        throw new IllegalStateException("legend-engine's own function " + call.callee().id()
                + " reached a statement with no database answers");
    };
}
