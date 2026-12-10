// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.compiler.spec.typed.TypedNativeCall;

/**
 * Planted for {@code ArchitectureTest.theProvenanceRuleBitesAPlantedReader} alone: a class that decides by a
 * comparison's provenance itself, instead of asking {@code TypedNativeCall.theQuerysOwn()}. Never used.
 */
@SuppressWarnings("unused")
final class PlantedProvenanceReader {

    private PlantedProvenanceReader() {
    }

    static boolean inABody(TypedNativeCall c) {
        return c.bodyOf() != null;
    }
}
