// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.compiler.spec.typed.TypedSpec;

/**
 * A statement's body PREPARED (the planner-driver seam program's S2, the shared preparation, 2026-10-31; the body
 * driver's prelude did it all until then): framed by the execute call it runs under and ready to plan, or the kind
 * of answer it is given with no plan -- decided with no session ({@link BodyPlanner#prepare}). The driver runs what
 * runs: an effect's registered arm, a store write, an effectful map's elements; the other kinds are values written at
 * planning (D30's plan-time DDL text) or no value at all (an orchestration handle).
 */
public sealed interface Prepared {

    /** A body to plan: its statements after the frame's appends (the driver table's keys, the import-data-flow
     *  threads), its root under the execution contexts, the declared type of the outermost {@code from} (a
     *  primitive-many declared root over a relation-shaped source is a value collection), and the frame's
     *  planning half. */
    record Planned(java.util.List<TypedSpec> body, TypedSpec root,
            com.legend.compiler.element.type.@com.legend.base.Nullable ExprType declaredInfo, PlanEnv env)
            implements Prepared {
    }

    /** An effect native (the catalog's EFFECT rows): its registered arm runs it. */
    record Effect(java.util.List<TypedSpec> body, com.legend.compiler.spec.typed.TypedNativeCall call, PlanEnv env)
            implements Prepared {
    }

    /** A write into a store table (write, delete, update, merge): the database runs it, its update count the value. */
    record StoreWrite(java.util.List<TypedSpec> body, TypedSpec write, PlanEnv env) implements Prepared {
    }

    // (DdlText and DdlTexts, a toDDL string generator's text and a collection of them, written at planning from the plan
    // style's facet: gone 2026-12-03, census C07b of the one-edition program -- a DDL text is a function whose value the
    // core does not compute, answered as a String literal by the step after inlining its program installed, or refused
    // by name, AfterInlining)

    /** An orchestration handle (a connection, a runtime, a connection store): no rows, never lowered. */
    record Handle(com.legend.compiler.element.type.Type type) implements Prepared {
    }

    /** A map over an effectful lambda ({@code $sqls->map(sql|executeInDb(...))}): its source evaluated, then the
     *  lambda's body run per element with the parameter bound. */
    record EffectfulMap(java.util.List<TypedSpec> body, com.legend.compiler.spec.typed.TypedMap map, PlanEnv env)
            implements Prepared {

        /** The elements the map runs its effect over, as the planner prepared them -- each a call whose value the core
         *  does not compute answered by the step after inlining in its place (a DDL text generator's text) -- where its
         *  source is a written collection; null otherwise (the one-seam program's build B, 2026-12-04: the test door
         *  reads them here, where it handed each generator to the step a second time, alone). */
        public java.util.@com.legend.base.Nullable List<TypedSpec> writtenElements() {
            return map.source() instanceof com.legend.compiler.spec.typed.TypedCollection c ? c.elements() : null;
        }
    }
}
