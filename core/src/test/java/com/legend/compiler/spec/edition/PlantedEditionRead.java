// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

/**
 * A class PLANTED beside the edition's rules: a method that takes and returns no edition and reads one for its caller,
 * the read {@code NoEditionAfterTheTypeCheckerTest.theGuardBitesAReadOneCallAway} must see one call away
 * ({@code resolver.PlantedEditionCall.asksOneCallAway} calls it). A test class: the guard's real check reads the
 * product's classes, never this (the placement-pass build's option (b), 2026-12-07: until then the bite called
 * {@code EditionRules.puresCrossTypes}, deleted by it).
 */
public final class PlantedEditionRead {

    private PlantedEditionRead() {
    }

    /** Legend-pure's edition, read on the caller's behalf, handed back as no edition. */
    public static Object pures() {
        return Edition.PURE.toString();
    }
}
