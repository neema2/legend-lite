// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A DATE-TIME THE RESOLVER READS CARRIES ITS PRECISION FACT (the date-precision spike's round-3 audit, S1 and S5,
 * 2026-12-05): the resolver splices a mapped property's expression in after the type-checker's pass, so the pass runs
 * again at the resolver's exit ({@code StoreResolver}), and a mixed selection over the read (a day against a mapped
 * DateTime) is planned -- never refused as a lost fact -- and answered with the read's digits: an unknown candidate's
 * slot is nine digits wide, so nothing is cut and the reader's cut refusal (register S479) has nothing to refuse. The
 * rows are the model's own (a relation function's {@code #TDS}), so the test writes nothing through JDBC.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class DatePrecisionStoredTest {

    private static final String MODEL = """
            ###Pure
            Class x::E { dt: DateTime[1]; name: String[1]; }
            function x::rows(): meta::pure::metamodel::relation::Relation<(dt:DateTime, name:String)>[1]
            {
              #TDS{
                dt:DateTime, name:String
                2016-01-02T03:04:05.678, a
              }#
            }
            ###Mapping
            Mapping x::M
            (
              *x::E: Relation
              {
                ~func x::rows():Relation<Any>[1]
                dt: dt,
                name: name
              }
            )
            ###Runtime
            Runtime x::RT { mappings: [x::M]; connections: [ storeless::Store: [ session: storeless::Connection ] ]; }
            """;

    @Test
    void aMappedDateTimeInAMixedSelectionIsPlannedAndKeepsItsDigits() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime(MODEL);
        try (Connection c = backend.open()) {
            String answer = Lean.run(model, "|[%2015-01-01, x::E.all()->toOne().dt]->greatest()", "x::RT", c).text();
            assertTrue(answer.contains("2016-01-02T03:04:05.678"), backend.name() + ": " + answer);
            // now(): its digits unknown, its slot nine digits wide, so neither cut nor refused on any database (S5)
            String now = Lean.run(model, "|[%2015-01-01, now()]->greatest()", "x::RT", c).text();
            assertTrue(now.contains("T"), backend.name() + ": " + now);
        }
    }
}
