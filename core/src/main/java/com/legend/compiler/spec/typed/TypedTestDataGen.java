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
        Flavor flavor,
        List<com.legend.sql.DateFmt> timestampText,
        ExprType info) implements TypedSpec {

    /** Which generator was called, written by the type-checker from the function it typed
     *  ({@code GenerateTestDataChecker}): the orchestrator's fold dispatch. A typed variant since the audit of build 3 of
     *  the one-edition program, 2026-12-04 (a String, {@code "generate"}, {@code "plan"} or {@code "seedString"}, every
     *  reader comparing its text, until then). */
    public enum Flavor {
        /** {@code generateTestData(...)}: a TestDataGenResult, its rows spliced as instance literals. */
        GENERATE,
        /** {@code planTestDataGeneration(...)}: legend-engine's plan of the generation, typed ExecutionPlan[1], which
         *  has no value of the core's (register S427). */
        PLAN,
        /** {@code generateSeedDataString(...)}: the seed data as one String. */
        SEED_STRING
    }

    /** {@code flavor}: which generator was called ({@link Flavor}). {@code timestampText}: the format the generator's text writes a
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
