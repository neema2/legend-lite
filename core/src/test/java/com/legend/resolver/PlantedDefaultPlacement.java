// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

/**
 * A class PLANTED in the store resolver's package that makes a call and a slice through the constructors that default
 * their placement: the bite of {@code NoDefaultPlacementTest.theGuardBitesAPlantedDefault}. A test class: the guard's
 * real check reads the product's classes, never this (the placement-pass build, 2026-12-07).
 */
public final class PlantedDefaultPlacement {

    private PlantedDefaultPlacement() {
    }

    /** The defect the guard refuses: a rebuild that drops where the call was placed. */
    public static Object rebuilt(com.legend.compiler.spec.typed.TypedNativeCall c,
            com.legend.compiler.spec.typed.TypedSlice s) {
        return java.util.List.of(new com.legend.compiler.spec.typed.TypedNativeCall(c.callee(), c.args(), c.info()),
                new com.legend.compiler.spec.typed.TypedSlice(s.source(), s.start(), s.stop(), s.info(), s.function()));
    }
}
