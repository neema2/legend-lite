// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

/**
 * A class PLANTED in the store resolver's package that calls a method taking the code's edition, handing it no value
 * of its own (a null): the bite of {@code NoEditionAfterTheTypeCheckerTest.theGuardBitesAPlantedCall}, which must see
 * the call by the method's signature alone. A test class: the guard's real check reads the product's classes, never
 * this (the placement-pass build, 2026-12-07).
 */
public final class PlantedEditionCall {

    private PlantedEditionCall() {
    }

    /** The defect the guard refuses: a resolving class asking the edition's rules a question keyed by an edition. */
    public static Object asksByEdition() {
        return com.legend.compiler.spec.edition.EditionRules.crossTypes(null);
    }

    /** The same one call away: a method that takes no edition and reads one for its caller (the audit of the
     *  placement-pass build, 2026-12-07: {@code EditionRules.puresCrossTypes} read {@code Edition.PURE} on the pass's
     *  behalf, and the guard looked at the call's signature alone; that method deleted by the build's option (b), the
     *  same day, the read is planted). */
    public static Object asksOneCallAway() {
        return com.legend.compiler.spec.edition.PlantedEditionRead.pures();
    }
}
