// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.builtin.NativeFn;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * LEGEND-ENGINE'S DEPRECATED {@code toDDL} TEXTS, WRITTEN AT A COMPATIBILITY DOOR'S INPUT (build 3 of the one-edition
 * program, 2026-12-04, the orchestrator's commit Z on the user's ruling "Okay we can delete the second PlanGen"): each
 * call of a deprecated {@code toDDL} generator in a body ({@code createTableStatement}, {@code dropTableStatement},
 * {@code createSchemaStatement}, {@code dropSchemaStatement}) is replaced by its text, a String literal, before the
 * body is planned -- program to program, beside the print rule's marks. The text is legend-engine's H2 DDL in lite's
 * own words, written from the compiled store ({@code edge.EnginePlans.ddlText}); a call whose arguments are not
 * written literally is refused by name here. Every call of one is written in a body a door admits: legend-engine's
 * own tests write them in their test bodies and a package's set-up, and their helpers ({@code dropAndCreate*InDb})
 * are lite's natives, never inlined. Until this commit the planner's step after inlining answered them
 * ({@code planner.AfterInlining}, deleted with it); lite's own door refuses them by name (register S427).
 */
public final class UpstreamDdlTexts {

    private UpstreamDdlTexts() {
    }

    /** {@code typed} with each deprecated {@code toDDL} generator's call replaced by its text. */
    public static TypedQuery answered(TypedQuery typed) {
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>(body.size());
        boolean changed = false;
        for (TypedSpec statement : body) {
            TypedSpec r = answered(statement, typed.context());
            changed |= r != statement;
            out.add(r);
        }
        return changed ? typed.withBody(out) : typed;
    }

    /** {@code n} with each generator's call in it replaced by its text, a String literal of the call's type; a call
     *  that owns its arguments' evaluation context (assertError's catch) is left whole, as the planner's refusal
     *  leaves it. */
    private static TypedSpec answered(TypedSpec n, ModelContext ctx) {
        if (n instanceof TypedNativeCall co && NativeFn.ContextOwner.of(co.callee().id()).isPresent()) {
            return n;
        }
        TypedSpec mapped = n.mapChildren(c -> answered(c, ctx));
        if (mapped instanceof TypedNativeCall ds && NativeFn.DdlStatement.of(ds.callee().id()).isPresent()) {
            return new TypedCString(com.legend.edge.EnginePlans.ddlText(ds, ctx), ds.info());
        }
        return mapped;
    }
}
