// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.sql.SqlExpr;
import com.legend.sql.SqlSelect;


/**
 * THE EDGE'S FORMS OF THE LOWERING'S TWO-FORM CHOICES ({@link com.legend.lowering.LoweringForms}, the audit's K5,
 * 2026-11-17): legend-engine's choices, held here so the product branches on none of them. (The raises a door writes
 * as the plain operation, B7, were a set held here until the edition program's step 3, 2026-11-26: the door's
 * edition's type-checker writes its own unchecked functions, L4; its table's {@code checks} until then.)
 *
 * <p>legend-engine's statement shape for its SQL text ({@code EngineShape}, J40) went with that text (A2 of the
 * compatibility program, 2026-11-19, CP-4): the edge's SQL text is lite's own statement.
 */
final class EdgeLoweringForms implements com.legend.lowering.LoweringForms {

    /** The compatibility doors' forms, PCT's, the corpus's and pure/v1's alike: which checks a door's audience writes
     *  is its edition's table's since the edition program's step 3 (2026-11-26; until then a set of raise kinds here
     *  set pure/v1's apart). */
    static final EdgeLoweringForms INSTANCE = new EdgeLoweringForms();

    private EdgeLoweringForms() {
    }

    /** legend-engine's protocol connection segment for its test database (H2's, as the goldens pin it), which its
     *  object references carry whatever the database (moved from model.AsorRef, the audit's J12, 2026-11-17). */
    static final String ENGINE_TEST_CONNECTION =
            "{\"_type\":\"RelationalDatabaseConnection\","
            + "\"authenticationStrategy\":{\"_type\":\"h2Default\"},"
            + "\"datasourceSpecification\":{\"_type\":\"h2Local\"},"
            + "\"element\":\"\",\"postProcessorWithParameter\":[],"
            + "\"postProcessors\":[],\"timeZone\":\"GMT\","
            + "\"type\":\"H2\"}";

    @Override
    public String objectReferenceConnection() {
        return ENGINE_TEST_CONNECTION;
    }

    // (executeValues and oneBare, legend-engine's JsonBuilder cardinality rule -- exactly one object bare, zero or
    // several as the array; the audit's J3, 2026-11-17, and the orchestrator's ruling on L6, 2026-11-18 -- written in
    // SQL as a CASE over the array's count: deleted 2026-12-03, census C12c (the user's "One object - okay"). A format difference is the
    // door's presenter's, in Java at the edge after the run: compat.PrintedSides.oneBare, where a test's assert reads an
    // execute's values (the print rule); the lowering writes lite's array on every door)




    

    // (existsJoin and whereZones, legend-engine's "second exists emission" and its conjunct zones on every edge style:
    // deleted 2026-12-02, the one-edition program's L2, census C12e and C12f -- every door writes the EXISTS as lowered,
    // register S367 amended by the user's word, "Exists - yes")
}
