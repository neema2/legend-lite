// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * A class PLANTED in the planner's package that reaches the edge, for one test alone:
 * {@code ArchitectureTest.theEdgeRuleBitesAPlantedProductClass} shows {@code ArchitectureTest.noProductClassReachesTheEdge}
 * (G5) fails on it. A test class: the rule's real check reads the product's classes, never this.
 */
public final class PlantedEdgeReach {

    private PlantedEdgeReach() {
    }

    /** The defect the rule refuses: a product class naming an edge type (the core's edge's dialect registry since step
     *  9's S6, count 8, 2026-11-30: the harness's CompatEdge until then, a class the core's tests no longer reach -- the
     *  rule refuses any class of com.legend.edge alike). */
    public static Class<?> reach() {
        return com.legend.edge.PureText.class;
    }
}
