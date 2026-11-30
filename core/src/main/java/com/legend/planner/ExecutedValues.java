// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedSpec;

/**
 * THE STRING ENTRY'S VALUE, A TWO-FORM KIND (train 17 item 2, the orchestrator's ruling of 2026-11-18: until then
 * the compiler minted legend-engine's envelopes as TypedJsonResult's VALUES, TDS and CLASS kinds, and the planner
 * rendered the activity's SQL eagerly for every string entry): the product refuses it by name
 * ({@link RefusedExecutedValues}), the edge writes legend-engine's json-builder envelope around a serialized root's
 * text. (A relation's and a class root's envelopes, with the activity's SQL: gone 2026-11-30, part B's B8a -- a
 * compatibility door prints a relation's at the edge where a test reads it, and the planner refuses any other reading
 * of either by name.) Signatures only (HookRulingTest).
 */
public interface ExecutedValues {

    /** The string entry's value over {@code chain}, a serialize under its from() envelopes: one String, typed. */
    TypedSpec values(TypedSpec chain, ModelContext model);
}
