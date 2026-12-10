// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;

import java.util.List;

/**
 * {@code generateTestData(...)} — the checked CARRIER (TDG lane S2, the
 * {@link TypedCsvCensus} sibling): unlike the census this is a RUNTIME
 * operation (the generator executes fetches through the database), so
 * the checker captures the call's PROTOCOL parameter list and the
 * orchestrator runs the extraction at statement position and splices
 * the result as instance literals. Never reaches lowering; a stray is
 * a loud wall.
 */
public record TypedTestDataGen(
        List<com.legend.protocol.spec.ValueSpecification> params,
        String flavor,
        List<com.legend.sql.DateFmt> timestampText,
        ExprType info) implements TypedSpec {

    /** {@code "generate"} (TestDataGenResult) | {@code "seedString"}
     * (String[1]) — the orchestrator's fold dispatch. {@code timestampText}: the format the generator's text writes a
     * timestamp in, as the code's edition means (C13, the one-edition program's L7, 2026-12-03: written by the
     * type-checker from {@code EditionRules.generatedTimestampText}; the door's printing until then, then a boolean
     * every reader branched on until the program's audit the same day). */

    public TypedTestDataGen {
        params = List.copyOf(params);
        timestampText = List.copyOf(timestampText);
    }

    @Override
    public List<TypedSpec> children() {
        return List.of();
    }

    @Override
    public TypedSpec withChildren(List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, 0, "TypedTestDataGen");
        return this;
    }
    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedTestDataGen(params, flavor, timestampText, info);
    }
}
