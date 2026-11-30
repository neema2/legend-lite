// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.database.Databases;
import com.legend.executionplan.ExecutionPlan;
import com.legend.plan.QueryPlan;
import com.legend.testbackend.TestBackends;
import com.legend.testcases.PlanRoundTrip;
import com.legend.values.PureDateLiteral;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Connection;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A mixed selection's winner as a tag plus typed slots (docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a, 2026-10-23):
 * the plan's column is {@code TAGGED<kind slot, ...>}, the statement projects the tag and one column per slot and
 * spells no value, the typed seam reads the winner in its own kind, and the text outputs print it as that kind.
 * On the platform's own engine.
 */
class TaggedSelectionTest {

    private static final String MODEL = """
            ###Relational
            Database s::DB ( Table T ( ID INTEGER PRIMARY KEY ) )
            ###Connection
            RelationalDatabaseConnection s::Conn
            {
                store: s::DB;
                type: %s;
                specification: LocalH2 { };
                auth: DefaultH2;
            }
            ###Runtime
            Runtime s::RT { mappings: []; connections: [ s::DB: [ c1: s::Conn ] ]; }
            """.formatted(Databases.PLATFORM.name());

    private static TypedQuery query(String q) {
        return Compiler.query(Compiler.compileModel(MODEL), q);
    }

    private static Object value(Connection c, String q) throws Exception {
        QueryPlan plan = query(q).plan("s::RT");
        Object cell = JdbcDecodeCases.row(c, Databases.PLATFORM, plan.sql(), plan.columns()).get(0);
        // the decoder hands a tagged column's cell with its tag (TaggedCell; track F, 2026-10-29): the carrier here
        return cell instanceof com.legend.result.TaggedCell t ? t.value() : cell;
    }

    /** {@code q}'s one tagged cell as the decoder hands it: its slot and its carrier. */
    private static com.legend.result.TaggedCell tagged(Connection c, String q) throws Exception {
        QueryPlan plan = query(q).plan("s::RT");
        return (com.legend.result.TaggedCell) JdbcDecodeCases.row(c, Databases.PLATFORM, plan.sql(), plan.columns())
                .get(0);
    }

    /** {@code q}'s one typed cell through its plan, run on {@code c}. */
    private static Object planned(Connection c, String q) throws Exception {
        ExecutionPlan plan = query(q).executionPlan("s::RT");
        PlanRoundTrip.assertRoundTrips(plan, q);
        return com.legend.testing.PlanRows.of(plan, java.util.Map.of(), (plan.sendsTheAnswer() ? PlanSessions.acquired(com.legend.testbackend.TestSessions.over(c),
                plan.answerSql().target()) : PlanSessions.of(com.legend.testbackend.TestSessions.over(c))), java.util.UUID.randomUUID()).rows()
                .get(0).get(0);
    }

    @Test
    void thePlanCarriesTheTagAndItsSlots_andSpellsNoValue() {
        QueryPlan plan = query("|[1, 2.5, 3.0D]->max()").plan("s::RT");
        assertEquals(1, plan.columns().size(), plan.sql());
        ExecutionPlan.Column value = plan.columns().get(0);
        assertEquals("Number", value.type());
        // the slots in the order the elements are searched for the winner: a greatest's the later family first, so a
        // tie of equal numbers keeps the Float, then an exact number, the Integer and the Decimal in the order the
        // list holds them (the user's ruling of 2026-11-27: two families; from slice 6.2 until then Decimal, Float,
        // Integer; the written order before that)
        assertEquals("TAGGED<Float DOUBLE, Integer BIGINT, Decimal DECIMAL(2,1)>", value.slot());
        String sql = plan.sql();
        for (String column : List.of("value__0", "value__1", "value__2")) {
            assertTrue(sql.contains(column), sql);
        }
        // the spelling carrier's machinery is gone: no text of a candidate, no literal cast
        assertFalse(sql.contains("regexp"), sql);
        assertFalse(sql.contains("VARCHAR"), sql);
        assertTrue(sql.length() < 700, sql.length() + " characters: " + sql);
    }

    @Test
    void theWinnerIsReadInItsOwnKind() throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            assertEquals(new BigDecimal("3.0"), value(c, "|[1, 2.5, 3.0D]->max()"));
            // the tag names the winner's slot (the last of a greatest's: Decimal DECIMAL(2,1)), read with the carrier
            assertEquals(new com.legend.result.TaggedCell(2, new BigDecimal("3.0")), tagged(c, "|[1, 2.5, 3.0D]->max()"));
            assertEquals(2.5d, value(c, "|[1, 2.5]->max()"));
            assertEquals(3L, value(c, "|[1, 2.5, 3]->max()"));
            assertEquals(1L, value(c, "|[1, 2.5]->min()"));
            assertEquals(2.5d, value(c, "|greatest([1, 2.5])"));
            assertEquals(1L, value(c, "|least([1, 2.5])"));
            // mode keeps the last of the winning run, as Pure's does
            assertEquals(2.5d, value(c, "|[1, 2, 2.5, 2.5]->mode()"));
            // a tie of two numbers of the two families, lite's own rule: an exact number, then a Float, wherever
            // they are written -- the greatest is the Float, the least the Integer (slice 6.2 of
            // the edition program's step 6; until it lite kept the FIRST written, under a note that called it Pure's
            // rule: legend-pure and legend-engine keep the LAST of a list's tie, run 2026-11-26, and answer so at
            // their own doors, NamedRule.EXTREME_KEEPS_THE_FOLDS_TIE)
            assertEquals(3.0d, value(c, "|[3.0, 3]->max()"));
            assertEquals(3.0d, value(c, "|[3, 3.0]->max()"));
            assertEquals(3L, value(c, "|[3.0, 3]->min()"));
            assertEquals(3L, value(c, "|[3, 3.0]->min()"));
            assertEquals(3.0d, value(c, "|[3, 3.0, 1]->greatest()"));
            assertEquals(3L, value(c, "|[3.0, 3, 5]->least()"));
            // no SQL is added for it: the elements are searched in the order the types fix
            assertEquals(query("|[3.0, 3]->max()").plan("s::RT").sql().length(),
                    query("|[3, 3.0]->max()").plan("s::RT").sql().length());
        }
    }

    /** A date winner among mixed date kinds (a StrictDate beside a DateTime: the Date LUB, tagged) keeps the
     *  precision it was written with: a TIMESTAMP slot answers nine digits, and the slot's kind carries the written
     *  precision the reader presents it at -- the second, or a subsecond literal's digits (the Snowflake lane's five
     *  date winners read back at nine digits, 2026-10-23). A StrictDate winner is a day. A list of one date kind is
     *  not tagged: its native carrier answers. */
    @Test
    void aDateWinnerKeepsItsWrittenPrecision() throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            assertEquals("TAGGED<StrictDate DATE, DateTime TIMESTAMP>",
                    query("|[%2025-01-10, %2025-02-10T20:10:20]->max()").plan("s::RT").columns().get(0).slot());
            assertEquals(PureDateLiteral.parse("2025-02-10T20:10:20"),
                    value(c, "|[%2025-01-10, %2025-02-10T20:10:20]->max()"));
            assertEquals(PureDateLiteral.parse("2025-01-10"), value(c, "|[%2025-01-10, %2025-02-10T20:10:20]->min()"));
            assertEquals("TAGGED<StrictDate DATE, DateTime(2) TIMESTAMP>",
                    query("|[%2025-01-10, %2025-02-10T20:10:20.50]->max()").plan("s::RT").columns().get(0).slot());
            assertEquals(PureDateLiteral.parse("2025-02-10T20:10:20.50"),
                    value(c, "|[%2025-01-10, %2025-02-10T20:10:20.50]->max()"));
            assertEquals(PureDateLiteral.parse("2025-02-10T20:10:20.123"),
                    value(c, "|[%2025-03-10, %2025-02-10T20:10:20.123]->min()"));
            assertEquals("TIMESTAMP",
                    query("|[%2025-01-10T15:25:30, %2025-02-10T20:10:20]->max()").plan("s::RT").columns().get(0).slot());
        }
    }

    @Test
    void thePlansTypedRowsAnswerTheWinnerAsItsKind() throws Exception {
        try (Connection c = TestBackends.platform().open()) {
            assertEquals(new java.math.BigDecimal("3.0"), planned(c, "|[1, 2.5, 3.0D]->max()"));
            assertEquals(2.5, planned(c, "|[1, 2.5]->max()"));
            assertEquals(3L, planned(c, "|[1, 2.5, 3]->max()"));
            // its text is its kind's
            assertEquals("3", planned(c, "|[1, 2.5, 3]->max()->toString()"));
            assertEquals("2.5", planned(c, "|[1, 2.5]->max()->toString()"));
            assertEquals("3.0D", planned(c, "|[1, 2.5, 3.0D]->max()->toString()"));
            // compared on its comparable channel
            assertEquals(true, planned(c, "|[1, 2.5]->max() < 3"));
            assertEquals(true, planned(c, "|[1, 2.5]->max() == 2.5"));
        }
    }
}
