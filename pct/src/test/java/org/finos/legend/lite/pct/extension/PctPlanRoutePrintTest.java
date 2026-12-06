// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package org.finos.legend.lite.pct.extension;

import com.legend.executionplan.ExecutionPlan;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Channel A's lifted print, end to end (stage B's B2b S2, 2026-11-24): at legend-pure's door (the default audience) a
 * case whose last step prints a relation runs the relation and answers legend-pure's text, printed in Java from its typed
 * rows ({@code edge.PrintedRelations}, {@code edge.PureRelationTextWriter}), as one String value. No PCT case ends in a
 * print today (measured 2026-11-24: no channel A answer on any edge-net lane is a printed table), so this test is the
 * branch's one run.
 */
class PctPlanRoutePrintTest {

    @Test
    void aFinalToStringAnswersLegendPuresTextOfTheRows() throws Exception {
        PctPlanRoute.Answer answer = PctPlanRoute.execute("",
                "|#TDS\n  i:Integer, d:Date\n  1, 2014-01-02\n  2, 2020-02-29\n#->sort(~i->ascending())->toString()");
        assertEquals(ExecutionPlan.TdsResult.Shape.VALUE, answer.shape());
        // each day as legend-pure prints it: the edge's SQL text wrote a midnight date-time
        // (PureRelationTextParityTest.whereTheEdgesSqlTextIsWrongTheJavaPrinterWritesLegendPures)
        assertEquals(List.of(List.of("#TDS\n   i,d\n   1,2014-01-02\n   2,2020-02-29\n#")), answer.rows().rows());
    }

    @Test
    void theHelpersToCsvAndItsLiteralReplacesAreApplied() throws Exception {
        // a Float of 1e23: legend-pure prints 99999999999999990000000.0, the edge's SQL text on DuckDB
        // 99999999999999991611392.0 (PureRelationTextParityTest), so the text proves the lifted branch ran
        PctPlanRoute.Answer answer = PctPlanRoute.execute("",
                "|#TDS\n  i:Integer, f:Float\n  1, 1.0E23\n  2, \n#->sort(~i->ascending())"
                        + "->meta::relational::tests::csv::toCSV(true)->replace('\\n', ';')");
        assertEquals(ExecutionPlan.TdsResult.Shape.VALUE, answer.shape());
        assertEquals(List.of(List.of("i,f;1,99999999999999990000000.0;2,TDSNull;")), answer.rows().rows());
    }

    /** A last step's value print and a print's tail (the edition program's step 8, 2026-11-26; tenet 1 as the user
     *  amended it on 2026-11-25): at legend-pure's door a Float's {@code toString} answers legend-pure's print of the
     *  value, written in Java from the double the database computed ({@code edge.PureValueText}) -- a computed
     *  {@code 1.0E-5}, which a database's cast writes with an exponent, is {@code 0.00001} -- and the calls of the
     *  tail's closed set after a print ({@code edge.PrintTail}) are Java's too, the answer an Integer or a Boolean. */
    @Test
    void aFinalFloatToStringAnswersLegendPuresPrint_andATailItsOwnType() throws Exception {
        PctPlanRoute.Answer answer = PctPlanRoute.execute("", "|1.3421e-8->toString()");
        assertEquals(ExecutionPlan.TdsResult.Shape.VALUE, answer.shape());
        assertEquals(List.of(List.of("0.000000013421")), answer.rows().rows());
        assertEquals(List.of(List.of("134210000.0")), PctPlanRoute.execute("", "|1.3421e8->toString()").rows().rows());
        assertEquals(List.of(List.of("0.00001")), PctPlanRoute.execute("", "|(1.0E-5 * 1.0)->toString()").rows().rows());
        // a Float's toRepresentation is its toString in legend-pure (the outside audit of slices 3 and 4, B2 (a))
        assertEquals(List.of(List.of("0.30000000000000004")),
                PctPlanRoute.execute("", "|toRepresentation(0.1 + 0.2)").rows().rows());
        PctPlanRoute.Answer length = PctPlanRoute.execute("", "|(1.0E-5 * 1.0)->toString()->length()");
        assertEquals(List.of(List.<Object>of(7L)), length.rows().rows());
        assertEquals("Integer", length.rows().columns().get(0).type());
        // a database's own cast writes this value with an exponent (1e-05, 1.0E-5): true only of legend-pure's text
        assertEquals(List.of(List.<Object>of(true)),
                PctPlanRoute.execute("", "|(1.0E-5 * 1.0)->toString()->startsWith('0.0')").rows().rows());
        assertEquals(List.of(List.<Object>of(true)), PctPlanRoute.execute("",
                "|#TDS\n  i:Integer\n  1\n#->toString()->replace('\\n', ';')->startsWith('#TDS;')").rows().rows());
    }

    /** A LITERAL'S PRINT WRITTEN AT THE DOOR RUNS NOTHING, SO NOTHING BEFORE IT MAY BE LEFT UNRUN THAT A RUN WOULD
     *  HAVE RUN (the audit's re-check of slice 2, 2026-11-26, its N1). Measured that day: lite's run computes a let
     *  where it is read, so a let that would raise if computed ({@code 'x'->parseInteger()}) raises neither beside a
     *  print the door writes nor beside one the database computes -- each answers the print. That is the product's
     *  own behaviour and older than the door (legend-pure computes every let: reported to the orchestrator, no row);
     *  what this holds is that the door changes nothing: each body twice, its last step a literal's print and the same
     *  value computed, the same outcome. Behind an earlier statement that is no let the door writes nothing
     *  ({@code PrintedRelations.lift}), so both are the run's. */
    @Test
    void aBodysEarlierStatementAnswersAlike_whetherItsLastPrintIsWrittenOrRun() {
        List<String> earlier = List.of("let y = 1 / 0;", "let y = [1, 2]->at(5);", "let y = 'x'->parseInteger();",
                "let y = 2;", "assert(1 == 2, 'boom');");
        java.util.Map<String, String> outcomes = new java.util.LinkedHashMap<>();
        for (String statement : earlier) {
            for (String last : List.of("1.5->toString()", "(1.5 * 1.0)->toString()")) {
                String outcome;
                try {
                    outcome = String.valueOf(PctPlanRoute.execute("", "|" + statement + " " + last + ";").rows().rows());
                } catch (Exception | AssertionError e) {
                    outcome = "RAISED " + e.getClass().getSimpleName() + ": " + e.getMessage();
                }
                outcomes.put(statement + " " + last, outcome);
            }
        }
        for (String statement : earlier) {
            assertEquals(outcomes.get(statement + " (1.5 * 1.0)->toString()"), outcomes.get(statement + " 1.5->toString()"),
                    statement + ": " + outcomes);
        }
        // the measured fact the door rests on: a let nothing reads is not computed by the run
        assertEquals("[[1.5]]", outcomes.get("let y = 'x'->parseInteger(); (1.5 * 1.0)->toString()"), outcomes.toString());
    }

    /** A DateTime that is no literal, printed at a last step at legend-pure's door (the edition program's step 8,
     *  2026-11-26): its seconds, the fraction without its trailing zeros (none: no point), and {@code +0000} -- the
     *  text the edge's SQL composition wrote ({@code edge.PureDateTimePrint}, deleted the same day; these answers
     *  were first run against that SQL, before the lift, then held to the Java print, {@code edge.PureValueText}). A literal is its written
     *  text, at its written precision, as legend-pure prints it, where it stands, through a let, and through a
     *  function that returns it (the planner inlines the call: the door leaves every such operand to the run). */
    @Test
    void aFinalDateTimeToStringThatIsNoLiteralIsItsSecondsAndTrimmedFraction() throws Exception {
        java.util.Map<String, String> answers = new java.util.LinkedHashMap<>();
        answers.put("|%2014-01-01T00:00:00.000+0000->toString()", "2014-01-01T00:00:00.000+0000");
        answers.put("|%2014-01-01T00:00:00.000+0000->adjust(1, meta::pure::functions::date::DurationUnit.DAYS)->cast(@DateTime)"
                + "->toString()", "2014-01-02T00:00:00.000+0000");   // (the datetime-precision spike, round 3: adjust keeps
        // its input's digits, legend-pure's print; trimmed to the second until then, S118)
        answers.put("|%2014-01-01T10:20:30.250+0000->adjust(1, meta::pure::functions::date::DurationUnit.HOURS)->cast(@DateTime)"
                + "->toString()", "2014-01-01T11:20:30.250+0000");
        answers.put("|%2014-01-01T10:20:30.123456+0000->adjust(2, meta::pure::functions::date::DurationUnit.SECONDS)->cast(@DateTime)"
                + "->toString()", "2014-01-01T10:20:32.123456+0000");
        answers.put("|%2014-01-01T10:20:30.123+0000->adjust(1, meta::pure::functions::date::DurationUnit.DAYS)->cast(@DateTime)"
                + "->toString()->length()", "28");
        answers.put("{|let d = %2014-01-01T00:00:00.000+0000; $d->toString();}", "2014-01-01T00:00:00.000+0000");
        // date() with a written second, as legend-pure's newDate reads it (CoreHelper.newDate:383-405): a Decimal its
        // written digits, a Float the double's own (the date-precision spike's round-3 audit, S4, 2026-12-05)
        answers.put("|date(2015, 4, 16, 14, 51, 59.990D)->toString()", "2015-04-16T14:51:59.990+0000");
        answers.put("|date(2015, 4, 16, 14, 51, 59.990)->toString()", "2015-04-16T14:51:59.99+0000");
        // legend-pure's edition's check of an adjust by an unwritten amount (RULINGS.md item 18): a zero amount answers
        // the date at its own digits (the round-4 audit's F2: the check's raise states none) and its print is lifted (F11:
        // the door reads the check's if by its branches; lite's ...11.200000000Z before)
        answers.put("|%2015-04-15T13:11:11.20+0000->adjust(1 - 1, meta::pure::functions::date::DurationUnit.MILLISECONDS)"
                + "->cast(@DateTime)->toString()", "2015-04-15T13:11:11.20+0000");
        // a literal under a call or a cast that hands it on: the lowering reads the literal and writes its written
        // text, legend-pure's own; the door does not lift it (it lifted these until the outside audit of slices 3
        // and 4, 2026-11-26, and printed the instant, its written zeros trimmed)
        answers.put("|[%2014-01-01T00:00:00.00]->toOne()->toString()", "2014-01-01T00:00:00.00+0000");
        answers.put("|%2014-01-01T00:00:00.00->cast(@DateTime)->toString()", "2014-01-01T00:00:00.00+0000");
        answers.put("|[%2014-01-01T00:00:00.00, %2015-01-01T00:00:00.00]->at(0)->toString()",
                "2014-01-01T00:00:00.00+0000");
        java.util.Map<String, String> got = new java.util.LinkedHashMap<>();
        for (String query : answers.keySet()) {
            got.put(query, String.valueOf(PctPlanRoute.execute("", query).rows().rows().get(0).get(0)));
        }
        assertEquals(answers, got);
        // a literal a function returns: the planner inlines the call, the lowering writes the literal's written
        // text, and the door, which sees a call it cannot read through, leaves it to the run (the independent review
        // of 2026-11-26)
        assertEquals(List.of(List.of("2014-01-01T00:00:00.000+0000")), PctPlanRoute.execute(
                "function f::d(): DateTime[1] { %2014-01-01T00:00:00.000+0000 }", "|f::d()->toString()").rows().rows());
    }

    /** A MIXED SELECTION IN A COLUMN (the review of 6fc717f9f, 2026-11-24, asked whether the door lifts a print the
     *  edge's SQL text answered): a relation whose column holds a mixed max is refused by name on both roads today --
     *  the lifted print (the relation run alone) and a print the door does not lift (the edge's SQL text, here a
     *  print followed by a call outside the tail's closed set; until the edition program's step 8, 2026-11-26, the
     *  example was length(), which the tail now lifts) -- since a tagged value reaches the renderer only at a value's root. The
     *  printer's own refusal of a tagged column (PureRelationText.requirePrintable) waits for the day a relation's
     *  column can be one. */
    @Test
    void aMixedSelectionInAColumnIsRefusedOnBothRoads() {
        String relation = "|#TDS\n  i:Integer\n  1\n#->extend(~m:x|[1, 2.5]->max())";
        // the lifted print (the relation run alone) and a print the door does not lift (lite's own text, computed by the
        // database since stage B's B2b S5a, 2026-11-24), each refused by name in its own words
        java.util.Map<String, String> words = java.util.Map.of("->toString()", "a tagged value reached the renderer",
                "->toString()->toUpper()", "a relation's toString over a mixed column: its cells' kinds differ by row");
        for (var tail : words.entrySet()) {
            Exception refused = org.junit.jupiter.api.Assertions.assertThrows(Exception.class,
                    () -> PctPlanRoute.execute("", relation + tail.getKey()), tail.getKey());
            String chain = "";
            for (Throwable t = refused; t != null; t = t.getCause()) {
                chain += t.getMessage() + " | ";
            }
            org.junit.jupiter.api.Assertions.assertTrue(chain.contains(tail.getValue()), tail.getKey() + ": " + chain);
        }
    }
}
