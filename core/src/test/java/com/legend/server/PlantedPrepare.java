// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.TypedQuery;
import com.legend.planner.ProductStatements;

/**
 * A class PLANTED in the server's package to prepare a product statement past the planners, for one test alone (the C4
 * audit's M5, 2026-11-13): {@code ArchitectureTest.PREPARE_IS_THE_PLANNERS} fails on it, by a call and by a
 * reference. A test class: the rule's real check reads the product's classes, never this one.
 */
public final class PlantedPrepare {

    private PlantedPrepare() {
    }

    /** A statement prepared outside the planners: the defect the rule refuses. */
    public static ProductStatements.Statement prepared(TypedQuery query) {
        return ProductStatements.prepare(query, query.body(), null, null,
                com.legend.database.PlanStyle.PRODUCT);
    }

    /** The same, by the method's reference, never called. */
    public static final class ByReference {
        private ByReference() {
        }

        /** {@code prepare}'s five-argument form as a function (its plan style the fifth, phase D, 2026-11-15; its
         *  feature flags deleted 2026-12-06, B1b of the one-edition program). */
        public interface Preparing {
            ProductStatements.Statement prepare(TypedQuery query, java.util.List<com.legend.compiler.spec.typed.TypedSpec> body,
                    String runtime, Integer mark,
                    com.legend.database.PlanStyle style);
        }

        public static Preparing preparing() {
            return ProductStatements::prepare;
        }
    }
}
