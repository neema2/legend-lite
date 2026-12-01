// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The door's lift of a program whose last step prints a relation ({@link PrintedRelations}; stage B's B2, B2b S2,
 * 2026-11-24): what is lifted, what is left to the run, and the program that remains. (B2b S6a's lift of a last step's
 * Float at legend-pure's door, and its test, are held with the edge's value passes: the design audit of 2026-11-25.)
 */
class PrintedRelationsTest {

    private static final String REL = "#TDS\n  a:Integer, b:String\n  1, x\n#";

    private static final String CSV = "->meta::relational::tests::csv::toCSV";

    private static com.legend.TypedQuery typed(String query) {
        return com.legend.Compiler.query(com.legend.Compiler.compileModel(""), query);
    }

    private static PureRelationTextWriter.Form form(String query) {
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed(query));
        assertNotNull(lifted, query);
        return lifted.form();
    }

    @Test
    void aFinalToStringIsLiftedAndTheRelationRemains() {
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed("|" + REL + "->toString()"));
        assertNotNull(lifted);
        assertEquals(PureRelationTextWriter.Form.TO_STRING, lifted.form());
        assertEquals(List.of(), lifted.tail());
        // the program that remains computes the relation: its result is the relation's, no longer a String
        assertEquals(typed("|" + REL).resultType(), lifted.relation().resultType());
    }

    @Test
    void literalReplacesAfterThePrintAreLiftedInTheProgramsOrder() {
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed("|" + REL
                + "->toString()->replace('\\n', ',')->replace('x', 'y')"));
        assertNotNull(lifted);
        assertEquals(List.of(new PrintTail.Replace("\n", ","), new PrintTail.Replace("x", "y")),
                lifted.tail());
    }

    @Test
    void whatTheDoorDoesNotLiftIsTheRunsAsBefore() {
        // a replace whose target, or whose replacement, is no literal
        assertNull(PrintedRelations.lift(typed("|let s = 'q'; " + REL + "->toString()->replace($s, ',');")));
        assertNull(PrintedRelations.lift(typed("|let s = 'q'; " + REL + "->toString()->replace(',', $s);")));
        // toString(rel, true): its header would not be legend-pure's (PureRelationText)
        assertNull(PrintedRelations.lift(typed("|" + REL + "->toString(true)")));
        // no print at the root
        assertNull(PrintedRelations.lift(typed("|" + REL + "->filter(r|$r.a == 1)")));
        // a print followed by a call outside the tail's closed set (PrintTail), or by one of the set whose argument is
        // no literal
        assertNull(PrintedRelations.lift(typed("|" + REL + "->toString()->toUpper()"), true));
        assertNull(PrintedRelations.lift(typed("|let s = 'q'; " + REL + "->toString()->contains($s);"), true));
        // a step of the set above one that answers no String: only a String is read further
        assertNull(PrintedRelations.lift(typed("|" + REL + "->toString()->length()->toString()"), true));
    }

    /** The tail (the edition program's step 8, 2026-11-26): at legend-pure's door the calls of the closed set after a
     *  print are lifted with it, in the program's order, and the answer's type is the last step's. */
    @Test
    void theTailAfterAPrintIsLiftedWithItAtLegendPuresDoor() {
        PrintedRelations.Lifted length = PrintedRelations.lift(typed("|" + REL
                + "->toString()->replace('\\n', ',')->trim()->length()"), true);
        assertNotNull(length);
        assertEquals(List.of(new PrintTail.Replace("\n", ","), new PrintTail.Trim(), new PrintTail.Length()),
                length.tail());
        assertEquals("Integer", length.answers());
        PrintedRelations.Lifted contains = PrintedRelations.lift(typed("|" + REL + CSV + "()->contains('x')"), true);
        assertNotNull(contains);
        assertEquals(List.of(new PrintTail.Contains("x")), contains.tail());
        assertEquals("Boolean", contains.answers());
        PrintedRelations.Lifted index = PrintedRelations.lift(typed("|" + REL + "->toString()->indexOf('a', 2)"),
                true);
        assertNotNull(index);
        assertEquals(List.of(new PrintTail.IndexOf("a", 2L)), index.tail());
        assertEquals("String", PrintedRelations.lift(typed("|" + REL + "->toString()")).answers());
        // the door applies the tail to the text the writer hands it
        assertEquals(2L, index.answer("xyaza"));
        assertEquals(true, contains.answer("axb"));
    }

    /** LEGEND-ENGINE'S DOOR LIFTS A RELATION'S PRINT WITH ITS REPLACES ALONE (the independent audit of slice 2,
     *  2026-11-26): a print followed by another call of the set is left to the run there, as before the set grew --
     *  the door's own rule answers {@code indexOf} (the database's position, register S134) -- since what
     *  legend-engine itself answers for such a call after a relation's print has not been asked of it. */
    @Test
    void legendEnginesDoorLiftsThePrintWithItsReplacesAlone() {
        assertNotNull(PrintedRelations.lift(typed("|" + REL + "->toString()->replace('x', 'y')")));
        for (String tail : List.of("->indexOf('a')", "->length()", "->trim()", "->startsWith('#')", "->endsWith('#')",
                "->contains('a')", "->replace('x', 'y')->length()")) {
            assertNull(PrintedRelations.lift(typed("|" + REL + "->toString()" + tail)), tail);
            assertNotNull(PrintedRelations.lift(typed("|" + REL + "->toString()" + tail), true), tail);
        }
    }

    /** A value's print (the edition program's step 8, 2026-11-26): at legend-pure's doors ({@code values}) a Float's
     *  toString is lifted, with its tail, and the program that remains computes the Float; legend-engine's door's rule
     *  lifts no value, and no other type's print is lifted. */
    @Test
    void aFloatsToStringIsLiftedAtLegendPuresDoorsAlone() {
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed("|(1.5 * 2.0)->toString()->length()"), true);
        assertNotNull(lifted);
        assertEquals(PureRelationTextWriter.Form.VALUE, lifted.form());
        assertEquals(List.of(new PrintTail.Length()), lifted.tail());
        assertEquals(typed("|1.5 * 2.0").resultType(), lifted.relation().resultType());
        // a computed value is the run's to answer: nothing is written at the door
        assertNull(lifted.written());
        // a LITERAL's print is written at the door from the typed literal, where it stands or through its let: no
        // database parses the literal and hands a double back for it (the independent audit of slice 2, 2026-11-26)
        assertEquals("0.000000013421", PrintedRelations.lift(typed("|1.3421e-8->toString()"), true).written());
        assertEquals("134210000.0", PrintedRelations.lift(typed("|1.3421e8->toString()"), true).written());
        // a negative literal, which Pure writes as minus(literal), is a literal too
        assertEquals("-0.000000013421", PrintedRelations.lift(typed("|(-1.3421e-8)->toString()"), true).written());
        assertEquals("0.0", PrintedRelations.lift(typed("|(-0.0)->toString()"), true).written());
        PrintedRelations.Lifted bound = PrintedRelations.lift(typed("{|let x = 1.3421e-8; $x->toString()->length();}"),
                true);
        assertEquals("0.000000013421", bound.written());
        assertEquals(14L, bound.answer(bound.written()));
        assertNull(PrintedRelations.lift(typed("{|let x = 1.3421e-8 * 1.0; $x->toString();}"), true).written());
        // behind an earlier statement that is no let, the literal's print is the run's: writing it at the door would
        // run nothing, that statement included (the audit's re-check of slice 2, N1)
        PrintedRelations.Lifted behind = PrintedRelations.lift(typed("{|assert(1 == 1, 'ok'); 1.3421e-8->toString();}"),
                true);
        assertNotNull(behind);
        assertNull(behind.written());
        // a Float's toRepresentation is its toString in legend-pure (toRepresentation.pure): lifted alike, a literal's
        // written; a Decimal's and a text's are other texts, and legend-engine's door lifts no value (the outside
        // audit of slices 3 and 4, B2 (a))
        PrintedRelations.Lifted represented = PrintedRelations.lift(typed("|toRepresentation(0.1 + 0.2)"), true);
        assertNotNull(represented);
        assertEquals(PureRelationTextWriter.Form.VALUE, represented.form());
        assertNull(represented.written());
        assertEquals("0.000000013421", PrintedRelations.lift(typed("|1.3421e-8->toRepresentation()"), true).written());
        assertNull(PrintedRelations.lift(typed("|toRepresentation(1.5D * 2)"), true));
        assertNull(PrintedRelations.lift(typed("|toRepresentation('a')"), true));
        assertNull(PrintedRelations.lift(typed("|toRepresentation(0.1 + 0.2)")));
        assertNull(PrintedRelations.lift(typed("|(1.5 * 2.0)->toString()")));
        assertNull(PrintedRelations.lift(typed("|1->toString()"), true));
        assertNull(PrintedRelations.lift(typed("|'a'->toString()->length()"), true));
    }

    /** A Decimal's print (G5 of step 8's burn-down, 2026-11-30): at legend-pure's doors a Decimal's toString is
     *  lifted, printed as legend-pure prints a Decimal (BigDecimal.toPlainString, at the value's own scale), a
     *  literal's written at the door from the typed literal; its toRepresentation is another text and is not lifted;
     *  legend-engine's door lifts no value. */
    @Test
    void aDecimalsToStringIsLiftedAtLegendPuresDoorsAlone() {
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed("|(1.5D * 2)->toString()->length()"), true);
        assertNotNull(lifted);
        assertEquals(PureRelationTextWriter.Form.VALUE, lifted.form());
        assertEquals(List.of(new PrintTail.Length()), lifted.tail());
        assertNull(lifted.written());
        assertEquals("1.50", PrintedRelations.lift(typed("|1.50D->toString()"), true).written());
        assertEquals("-1.50", PrintedRelations.lift(typed("|(-1.50D)->toString()"), true).written());
        assertEquals("0.000010", PrintedRelations.lift(typed("{|let d = 0.000010D; $d->toString();}"), true).written());
        assertNull(PrintedRelations.lift(typed("|(1.5D * 2)->toString()")));
        assertNull(PrintedRelations.lift(typed("|toRepresentation(1.50D)"), true));
        // the run's decimal printed at its own scale, as legend-pure prints one
        com.legend.executionplan.ExecutionPlan.Column decimal = new com.legend.executionplan.ExecutionPlan.Column("v",
                "Decimal", new com.legend.executionplan.ExecutionPlan.Multiplicity(1, 1), "DECIMAL(4,2)", null, null);
        assertEquals("3.00", PureValueText.value(new java.math.BigDecimal("3.00"), decimal));
        assertEquals("0.0000001", PureValueText.value(new java.math.BigDecimal("1E-7"), decimal));
    }

    /** A DateTime's print (the edition program's step 8, 2026-11-26): at legend-pure's doors the toString of a
     *  DateTime that is no literal is lifted, the program that remains computing the instant. A literal's is not,
     *  where it stands or through the let it is bound to: legend-pure prints it at its written precision, which the
     *  lowering writes as a constant. A value whose declared type is the abstract Date is not a DateTime. */
    @Test
    void aDateTimesToStringIsLifted_aLiteralsWrittenAtTheDoor() {
        String computed = "%2014-01-01T10:20:30.250+0000->adjust(1, meta::pure::functions::date::DurationUnit.HOURS)"
                + "->cast(@DateTime)";
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed("|" + computed + "->toString()->length()"), true);
        assertNotNull(lifted);
        assertEquals(PureRelationTextWriter.Form.VALUE, lifted.form());
        assertEquals(List.of(new PrintTail.Length()), lifted.tail());
        assertEquals(typed("|" + computed).resultType(), lifted.relation().resultType());
        // through a let that binds a computed value: lifted; a literal's print is WRITTEN at the door, legend-pure's
        // text of the literal (step 8's round 2, R1 (c), 2026-12-01: until then left to the lowering, which wrote it as
        // a constant in SQL, edge.EdgeDateTimeTexts)
        assertNotNull(PrintedRelations.lift(typed("{|let d = " + computed + "; $d->toString();}"), true));
        assertEquals("2014-01-01T00:00:00.000+0000", PrintedRelations.lift(
                typed("{|let d = %2014-01-01T00:00:00.000+0000; $d->toString();}"), true).written());
        assertEquals("2014-01-01T00:00:00.000+0000", PrintedRelations.lift(
                typed("|%2014-01-01T00:00:00.000+0000->toString()"), true).written());
        // a zone-carrying literal: its instant in GMT, as legend-pure's parser shifts it
        assertEquals("2014-01-02T01:54:27.352+0000", PrintedRelations.lift(
                typed("|%2014-01-01T20:54:27.352-0500->toString()"), true).written());
        // an operand the planner may yet turn into a literal (a function's call, which it inlines) is left to the run:
        // only a computation whose root stays one -- a native's call, a cast -- is lifted
        com.legend.compiler.element.ModelContext returning = com.legend.Compiler.compileModel(
                "function f::d(): DateTime[1] { %2014-01-01T00:00:00.000+0000 }");
        assertNull(PrintedRelations.lift(com.legend.Compiler.query(returning, "|f::d()->toString()"), true));
        assertNull(PrintedRelations.lift(com.legend.Compiler.query(returning, "{|let d = f::d(); $d->toString();}"),
                true));
        // a literal UNDER a call or a cast that hands a value on is the literal when the lowering reads it (the
        // compiler rearranges literal structure: probed 2026-11-26, the outside audit of slices 3 and 4), and the
        // lowering writes its written text: such an operand is left to the run -- where a spelled date may be the
        // value, the door does not lift. A function over the literal that computes (adjust) is lifted, above
        String literal = "%2014-01-01T00:00:00.00";
        // ...a literal picked from a spelled list the compiler folds (PrintedRelations.picked, as a Float's) is the
        // literal: its print written at the door, at its written precision (R1 (c))
        for (String picked : List.of("|[" + literal + "]->toOne()->toString()",
                "|" + literal + "->toOne()->toString()",
                "|[" + literal + ", %2015-01-01T00:00:00.00]->at(0)->toString()",
                "{|let d = [" + literal + "]->toOne(); $d->toString();}",
                "|[" + literal + ", " + computed + "]->at(0)->toString()")) {
            assertEquals("2014-01-01T00:00:00.00+0000", PrintedRelations.lift(typed(picked), true).written(), picked);
        }
        // ...an hour-only DateTime prints with no zone, as legend-pure's DateFormat writes the zone after a minute alone
        assertEquals("2014-01-01T10", PrintedRelations.lift(typed("|%2014-01-01T10->toString()"), true).written());
        // ...and a pick past an element that may hold none or several values is no literal's position: left to the run
        // (Pure flattens the list; the round-2 audit, S1)
        assertNull(PrintedRelations.lift(typed("{|let xs = [" + literal + ", %2015-01-01T00:00:00.00]; [$xs, "
                + "%2016-01-01T00:00:00.00]->at(1)->toString();}"), true));
        // ...under a cast, or a pick the compiler does not fold, it is left to the run
        for (String handedOn : List.of("|" + literal + "->cast(@DateTime)->toString()")) {
            assertNull(PrintedRelations.lift(typed(handedOn), true), handedOn);
        }
        // a user function's call and a class's property declared Any hand on whatever their body holds, under a cast
        // too: the planner inlines the body and the lowering may read the spelled date (the second independent review
        // of slices 3 and 4, its finding 2: such a node only had its children walked, and the print was lifted)
        com.legend.compiler.element.ModelContext any = com.legend.Compiler.compileModel(
                "function f::a(): Any[1] { " + literal + " }\n"
                        + "function f::n(): Integer[1] { 1 }\n"
                        + "Class f::Box { d() { " + literal + " }: Any[1]; }");
        for (String handedOn : List.of("|f::a()->cast(@DateTime)->toString()",
                "{|let d = f::a()->cast(@DateTime); $d->toString();}",
                "{|let a = f::a(); $a->cast(@DateTime)->toString();}",
                "|^f::Box().d->cast(@DateTime)->toString()")) {
            assertNull(PrintedRelations.lift(com.legend.Compiler.query(any, handedOn), true), handedOn);
        }
        // ...and a function of a primitive type that is no date hands no date on: a computation over it is lifted
        assertNotNull(PrintedRelations.lift(com.legend.Compiler.query(any, "|[" + literal + "->adjust(f::n(),"
                + " meta::pure::functions::date::DurationUnit.HOURS)->cast(@DateTime)]->at(f::n() - 1)->toString()"),
                true));
        // legend-engine's door's rule lifts no value; the abstract Date and a StrictDate are not lifted
        assertNull(PrintedRelations.lift(typed("|" + computed + "->toString()")));
        assertNull(PrintedRelations.lift(typed("|%2014-01-01T10:20:30+0000->adjust(1,"
                + " meta::pure::functions::date::DurationUnit.HOURS)->toString()"), true));
        assertNull(PrintedRelations.lift(typed("|%2014-01-01->toString()"), true));
    }

    /** A relation's column named csv is that column's cells, never the TDS's csv (the review of d6e94cdfe, 2026-11-25:
     *  the TDS class's csv is String[1], a column read [*]; PlatformTypes.isTdsCsvRead): not lifted. */
    @Test
    void aColumnNamedCsvIsNotATdsCsv() {
        assertNull(PrintedRelations.lift(typed("|#TDS\n  csv:String, a:Integer\n  x, 1\n#->filter(r|$r.a > 0).csv")));
        assertEquals(PureRelationTextWriter.Form.TDS_CSV, form("|" + REL + ".csv"));
    }

    /** The one rule, read off one expression (B3's test-body lift reads it too): a print and its literal replaces, or
     *  null. */
    @Test
    void theRuleReadsOneExpression() {
        com.legend.compiler.spec.typed.TypedSpec printed =
                typed("|" + REL + "->toString()->replace('x', 'y')").body().get(0);
        PrintedRelations.Side side = PrintedRelations.side(printed);
        assertNotNull(side);
        assertEquals(PureRelationTextWriter.Form.TO_STRING, side.form());
        assertEquals(List.of(new PrintTail.Replace("x", "y")), side.tail());
        assertEquals(((com.legend.compiler.spec.typed.TypedNativeCall) ((com.legend.compiler.spec.typed.TypedNativeCall)
                printed).args().get(0)).args().get(0), side.relation());
        assertNull(PrintedRelations.side(typed("|" + REL + "->filter(r|$r.a == 1)").body().get(0)));
    }

    @Test
    void toStringFalseIsToString() {
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed("|" + REL + "->toString(false)"));
        assertNotNull(lifted);
        assertEquals(PureRelationTextWriter.Form.TO_STRING, lifted.form());
    }

    @Test
    void theStatementsBeforeTheLastAreKept() {
        PrintedRelations.Lifted lifted = PrintedRelations.lift(typed("|let n = 1; " + REL
                + "->filter(r|$r.a == $n)->toString();"));
        assertNotNull(lifted);
        com.legend.TypedQuery original = typed("|let n = 1; " + REL + "->filter(r|$r.a == $n)->toString();");
        assertEquals(2, lifted.relation().body().size());
        // the let as it was, and the printed relation, the print's own argument, in the print's place
        assertEquals(original.body().get(0), lifted.relation().body().get(0));
        assertEquals(((com.legend.compiler.spec.typed.TypedNativeCall) original.body().get(1)).args().get(0),
                lifted.relation().body().get(1));
    }

    @Test
    void theHelpersToCsvIsLiftedInEachOfItsForms() {
        assertEquals(PureRelationTextWriter.Form.TO_CSV, form("|" + REL + CSV + "()"));
        assertEquals(PureRelationTextWriter.Form.TO_CSV, form("|" + REL + CSV + "(false)"));
        assertEquals(PureRelationTextWriter.Form.TO_CSV_TDS_NULL, form("|" + REL + CSV + "(true)"));
        // the default formats are the two-argument form's own (helperFunctions.pure:203-206: SimpleDateTimeFormat()
        // and ISO8601DateFormat(), dateExtension.pure:384-392, which return these two texts), as the lowering reads them
        assertEquals(PureRelationTextWriter.Form.TO_CSV_TDS_NULL,
                form("|" + REL + CSV + "('%t{yyyy-MM-dd HH:mm:ss}', '%t{yyyy-MM-dd}', true)"));
        assertEquals(PureRelationTextWriter.Form.TO_CSV,
                form("|" + REL + CSV + "('%t{yyyy-MM-dd HH:mm:ss}', '%t{yyyy-MM-dd}', false)"));
        // any other formats are the run's
        assertNull(PrintedRelations.lift(typed("|" + REL + CSV + "('yyyy', 'yyyy-MM-dd', false)")));
    }

    @Test
    void aTdsCsvPropertyOverARelationOrACastToATdsIsLifted() {
        assertEquals(PureRelationTextWriter.Form.TDS_CSV, form("|" + REL + ".csv"));
        // the read over a cast to a TDS class: the door peels the type-level casts as the resolver does
        // (ResultEnvelopeSplice.peelTdsCasts) and lifts it (stage B's B2b S5c, 2026-11-25: until then the edge's SQL
        // composed it, edge.RelationTextLowering, and the door left it to the run)
        assertEquals(PureRelationTextWriter.Form.TDS_CSV,
                form("|" + REL + "->cast(@meta::pure::metamodel::relation::TDS<Any>).csv"));
    }

    @Test
    void aRelationWhoseColumnsTheDatabaseNamesIsTheRuns() {
        // a dynamic pivot whose columns nothing names: the lowering refuses its text by name
        // (DynamicPivotTextRefusalTest), and the door leaves it to the run
        String pivot = "|#TDS\nYR,CITY,TREES\n2000,NYC,1\n2000,SF,2\n#->pivot(~CITY, ~total : x|$x.TREES : y|$y->sum())";
        assertNull(PrintedRelations.lift(typed(pivot + "->toString()")));
        assertNull(PrintedRelations.lift(typed(pivot + CSV + "()")));
        // a pivot whose columns a cast names is an ordinary relation: its columns the compiler's, lifted
        assertEquals(PureRelationTextWriter.Form.TO_STRING, form(pivot + "->cast(@meta::pure::metamodel::relation"
                + "::Relation<(YR:Integer, 'NYC__|__total':Integer, 'SF__|__total':Integer)>)->toString()"));
    }

    @Test
    void theLiftedQueryKeepsTheQuerysOptions() {
        com.legend.TypedQuery query = typed("|" + REL + "->toString()")
                .withOptions(java.util.Set.of(com.legend.platform.PlanOption.DETERMINISTIC_AS_OF));
        PrintedRelations.Lifted lifted = PrintedRelations.lift(query);
        assertNotNull(lifted);
        assertEquals(query.options(), lifted.relation().options());
    }
}
