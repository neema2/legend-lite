// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.rcorpus;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.model.ImportScope;
import com.legend.protocol.spec.AppliedFunction;
import com.legend.protocol.spec.ValueSpecification;

import java.util.List;

/** A MEASUREMENT of the element-consumption analysis over corpus bodies (the test-is-the-product plan's M10c item 7b/7c):
 *  each named test body of the corpus typed, and the test planner's reading of it printed by the test runner's own
 *  probe ({@code testplan.BodyProbe}). Deciding nothing. {@code bazel run //spec:consumption_probe -- <test fqn>...}
 *  In spec's own package since step 9's S11, 2026-11-30 (the test planner's package until then, from spec's tree: a
 *  package split across two modules, which the lock closes). */
public final class ConsumptionProbe {

    private ConsumptionProbe() {
    }

    public static void main(String[] args) throws Exception {
        MinimalCorpus corpus = new MinimalCorpus();
        ModelContext ctx = corpus.context();
        String runtime = "rcorpus::Rt";
        for (String fqn : args) {
            ValueSpecification resolved = Compiler.resolveQuery(List.of(new AppliedFunction(fqn, List.of())),
                    new ImportScope(List.of()), ctx);
            TypedQuery q = Compiler.queryResolved(ctx, resolved);
            com.legend.testplan.BodyProbe.print(fqn, q, ctx, runtime, System.out);
        }
    }
}
