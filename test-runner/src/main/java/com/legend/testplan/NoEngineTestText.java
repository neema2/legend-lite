// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE PRODUCT'S ANSWER TO THE ENGINE-TEXT HOOK ({@link EngineTestText}; the one-edition program's audit of 2026-12-03:
 * an absent arm, checked in each of the gates that read it, was a decision by who is asking in every one -- as {@code
 * testexec.NoEdgeRun.NONE} answers the run hook). It claims no assert: no helper is a root arm's, no equality reaches
 * upstream's text, no assert is planned by it, so an engine-text assert takes the ordinary path and its upstream text
 * native is refused by name at lowering. Every other implementation is the tests' harness's ({@code
 * compat.EdgeEngineTestText}).
 */
public final class NoEngineTestText implements EngineTestText {

    /** Lite's runs, and every harness's whose tests assert no SQL text of legend-engine's. */
    public static final NoEngineTestText NONE = new NoEngineTestText();

    private NoEngineTestText() {
    }

    @Override
    public @com.legend.base.Nullable TextPlanned plan(TextAsk ask) {
        return null;
    }

    @Override
    public boolean isRoot(String fqn) {
        return false;
    }

    @Override
    public boolean reachesUpstreamText(String name, boolean wantEqual, List<TypedSpec> args, List<TypedSpec> letPrefix,
            SpecCompiler specs) {
        return false;
    }

    @Override
    public boolean notAConstant(HostSides.@com.legend.base.Nullable Check check) {
        return false;
    }

    @Override
    public String why(HostSides.@com.legend.base.Nullable Check check) {
        throw new IllegalStateException("a not-a-constant answer from an arm that claims no assert");
    }
}
