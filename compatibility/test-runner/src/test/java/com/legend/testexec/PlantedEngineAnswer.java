// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

/**
 * A PLANTED VIOLATOR for {@code SystemArchitectureTest.theEngineAnswerRuleBitesAPlantedMaker} (the one-edition program's
 * L7, census C35, 2026-12-03): a class of the test run's package that makes legend-engine's answer, which no test body's
 * run may be handed. Test sources only; never in a product jar.
 */
public final class PlantedEngineAnswer {

    private PlantedEngineAnswer() {
    }

    static Object make() {
        return com.legend.edge.EngineAnswers.engine(new java.io.StringWriter(), null);
    }
}
