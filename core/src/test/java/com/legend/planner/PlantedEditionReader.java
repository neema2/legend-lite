// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * A class PLANTED in the planner's package that asks the code's edition a question, for the guards that must see one:
 * {@code EditionReadsLedgerTest.theLedgerSeesAPlantedReader} (a read of the edition after the type-checker) and
 * {@code OneEditionFinishLineTest.theFinishLineSeesAPlantedAnchor} (a present class). A test class: the guards' real
 * checks read the product's classes, never this. (Build 4 of the one-edition program, 2026-12-04: until then it asked
 * the planner's edition, planner.Edition, deleted; and it was ArchitectureTest.theEditionReadRuleBitesAPlantedReader's
 * plant, a rule deleted with its subject.)
 */
public final class PlantedEditionReader {

    private PlantedEditionReader() {
    }

    /** The defect the guards refuse: a planning class deciding by the code's edition. */
    public static boolean decidesByTheDoor(com.legend.compiler.spec.edition.Edition edition) {
        return edition == com.legend.compiler.spec.edition.Edition.ENGINE;
    }
}
