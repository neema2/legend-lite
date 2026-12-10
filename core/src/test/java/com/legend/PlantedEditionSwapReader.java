// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.compiler.spec.typed.TypedNativeCall;

/**
 * Planted for {@code ArchitectureTest.theSwapRuleBitesAPlantedReader} (2026-12-03): a class that decides by what an
 * edition swapped -- the accessor, and the record's own -- which {@code nothingDecidesByWhatAnEditionSwapped} must
 * refuse. Read as bytecode alone; never called by a test.
 */
@SuppressWarnings("unused")
final class PlantedEditionSwapReader {

    private PlantedEditionSwapReader() {
    }

    static boolean swapped(TypedNativeCall c) {
        return c.written() != null && c.written().callee() != c.callee();
    }
}
