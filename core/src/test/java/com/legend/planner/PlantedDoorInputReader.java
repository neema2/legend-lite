// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * A class PLANTED in the planner's package that reads a door input after the door, for one test alone:
 * {@code DoorInputsRegistryTest.theRegistrySeesAPlantedReader} shows the registry's check sees it. A test class: the
 * check's real measure reads the product's classes, never this.
 */
public final class PlantedDoorInputReader {

    private PlantedDoorInputReader() {
    }

    /** The defect the registry refuses: a planning class deciding by the grammar a request's text was read in. */
    public static boolean decidesByTheGrammar(com.legend.parser.GrammarLevel level) {
        return level == com.legend.parser.GrammarLevel.LEGEND_ENGINE;
    }
}
