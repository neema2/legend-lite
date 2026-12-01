// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPropertyAccess;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.ArrayList;
import java.util.List;

/**
 * A PROGRAM WHOSE LAST STEP PRINTS A RELATION, LIFTED AT LEGEND-PURE'S AND LEGEND-ENGINE'S DOORS (stage B's B2, B2b S2,
 * 2026-11-24; the plan of record's B2: "at legend-engine's or legend-pure's door, the edge removes a final
 * toString()/toCSV() from the query and hands the run a table printer as its output receiver"; the user's rulings of
 * 2026-11-19 ~18:12, "Yes record it", and 2026-11-24, "also do the replace in java too"; E0 = A, 2026-11-20, "E0 - yes":
 * compatibility changes a program only at the public type-check-to-plan boundary, by removing whole calls). The door
 * reads the typed query once and, where its last statement is a relation's {@code toString}, legend-engine's
 * relational test helper's {@code meta::relational::tests::csv::toCSV} of a TDS (helperFunctions.pure:198-232, a
 * native in lite: {@code PlatformTypes.TO_CSV}) or a TDS's {@code csv}, over a relation whose columns the compiler
 * knows, followed by a tail of calls of one closed set with literal arguments ({@link PrintTail}: {@code replace} since
 * 2026-11-24, the rest since the edition program's step 8, 2026-11-26), answers the query that computes the
 * relation and the print the run's receiver performs ({@link PureRelationTextWriter}). At legend-pure's doors a
 * value's print is lifted too ({@code values}): a Float's {@code toString}, and that of a DateTime that is a
 * computation (never a literal's), printed in Java ({@link PureValueText#value}) with the same tail -- tenet 1 as the user amended it on 2026-11-25, a print at a last
 * step is Java's. (B2b S6a lifted it and was held, 2026-11-25: alone it left a print used further to the edge's SQL
 * passes, two printers at one door. Since step 8 a print used further is lite's own text, register S437.) At legend-engine's door a
 * value's print inside a store query is legend-engine's own answer, a row of its table, and is not lifted; and after
 * a RELATION's print that door lifts the literal {@code replace}s alone, as before the tail's set grew ({@link #lift}:
 * what legend-engine itself answers for another call of the set there has not been asked of it). Anything else is not
 * lifted: the
 * query is the door's as it was, and a print the door leaves is lite's own text, computed by the database
 * ({@code lowering.ProductRelationText}, B2b S5a and S5b; until S6 its Float and DateTime cells the edge's value texts,
 * the progress record's S5a window), and a TDS's {@code csv} the door does not lift lite's CSV, as {@code toCSV(t)}
 * writes it (the user's ruling of 2026-11-25, S405; refused by name from B2b S5c until then). It
 * plans nothing; the run computes the rows, the printer spells them and hands back the text, and the tail's steps
 * are applied to that text here, at the door ({@link Lifted#answer}, {@link Side#answer}; {@link PrintTail}), never
 * by the run's receiver.
 */
public final class PrintedRelations {

    private PrintedRelations() {
    }

    /** The lifted program: {@code relation} computes the rows (its last statement the printed relation, or under
     *  {@link PureRelationTextWriter.Form#VALUE} the printed value), {@code form} is the print the receiver performs
     *  on them, and {@code tail} the steps the DOOR applies to the receiver's text ({@link #answer}). */
    public record Lifted(com.legend.TypedQuery relation, PureRelationTextWriter.Form form, List<PrintTail> tail,
            @com.legend.base.Nullable String written) {
        public Lifted {
            tail = List.copyOf(tail);
        }

        /** The receiver that prints this program's rows and hands the text to {@code receiver}. */
        public PureRelationTextWriter writer(java.util.function.Consumer<String> receiver) {
            return new PureRelationTextWriter(form, receiver);
        }

        /** The door's answer from the printed {@code text}: the tail applied, here at the door ({@link PrintTail}) --
         *  a String, or what the tail's last step answers ({@link #answers}). */
        public Object answer(String text) {
            return PrintTail.applied(text, tail);
        }

        /** The Pure type of the answer: {@code String}, or {@code Integer} or {@code Boolean} by the tail's last step. */
        public String answers() {
            return PrintTail.answers(tail);
        }

        /**
         * THE ONE COMPOSITION OF A LIFTED PRINT (step 8's part B, item 8, 2026-11-30: the server's legend-engine door and
         * PCT's route compose it alike, where each wrote its own until then): the print's answer -- written at the door
         * where the print is a literal's ({@link #written}: nothing is run), else the rows of {@link #relation} printed
         * by {@link #writer} and the tail applied here ({@link #answer}). The CALLER runs the relation: {@code run} is
         * handed the one receiver and runs {@link #relation} into it, once, by its own runner (the run stays in the
         * caller: this edge plans nothing and runs nothing, {@code ArchitectureTest.thePrintDoorPlansAndRunsNothing}).
         * What the run said of itself rides beside the answer for a door that reports it: the statement that answered
         * and the execution that ran it, both null where nothing ran.
         */
        public Answered printed(Run run) throws java.io.IOException {
            if (written != null) {
                return new Answered(answer(written), answers(), null, null);
            }
            List<String> text = new ArrayList<>(1);
            Witnessed sink = new Witnessed(writer(text::add));
            run.into(sink);
            if (text.size() != 1) {
                throw new IllegalStateException("a lifted print answers one value; got " + text.size());
            }
            return new Answered(answer(text.get(0)), answers(), sink.statement, sink.execution);
        }
    }

    /** The caller's run of a lifted print's relation into the receiver {@link Lifted#printed} hands it: its own runner,
     *  once. */
    @FunctionalInterface
    public interface Run {
        void into(com.legend.result.ResultSink receiver) throws java.io.IOException;
    }

    /** A lifted print's answer ({@link Lifted#printed}): the value (the print's text with the tail applied: a String, or
     *  the Integer or Boolean the tail's last step answers), its Pure {@code type}, and the statement that answered the
     *  relation and the execution that ran it (null where the door wrote the print and nothing ran). */
    public record Answered(Object value, String type, @com.legend.base.Nullable String statement,
            java.util.@com.legend.base.Nullable UUID execution) {
        public Answered {
            java.util.Objects.requireNonNull(value, "value");
            java.util.Objects.requireNonNull(type, "type");
        }
    }

    /** The printer's receiver, passed every call, noting what the run tells it of itself: the plan's answering statement
     *  and the execution's id. It writes nothing. */
    private static final class Witnessed implements com.legend.result.ResultSink {
        private final com.legend.result.ResultSink printer;
        private @com.legend.base.Nullable String statement;
        private java.util.@com.legend.base.Nullable UUID execution;

        Witnessed(com.legend.result.ResultSink printer) {
            this.printer = printer;
        }

        @Override
        public void answers(com.legend.executionplan.ExecutionPlan.TdsResult.Shape shape) {
            printer.answers(shape);
        }

        @Override
        public void execution(java.util.UUID id) {
            execution = id;
            printer.execution(id);
        }

        @Override
        public void planned(com.legend.executionplan.ExecutionPlan plan) {
            if (plan.sendsTheAnswer()) {
                statement = plan.answerSql().statement();
            }
            printer.planned(plan);
        }

        @Override
        public boolean needsAPlan() {
            return printer.needsAPlan();
        }

        @Override
        public void columns(List<com.legend.executionplan.ExecutionPlan.Column> columns) throws java.io.IOException {
            printer.columns(columns);
        }

        @Override
        public void batch(com.legend.result.Batch batch) throws java.io.IOException {
            printer.batch(batch);
        }

        @Override
        public void end() throws java.io.IOException {
            printer.end();
        }
    }

    /** One expression read as a print: the relation (or the value), the print, and the tail after it, in the program's
     *  order. */
    public record Side(TypedSpec relation, PureRelationTextWriter.Form form, List<PrintTail> tail,
            @com.legend.base.Nullable String written, List<PureRelationText.RowPart> row,
            @com.legend.base.Nullable String rowsJoinedBy, boolean sorted, List<JsonWalk.Step> walk,
            JsonWalk.@com.legend.base.Nullable Envelope envelope) {
        public Side {
            tail = List.copyOf(tail);
            row = List.copyOf(row);
            walk = List.copyOf(walk);
        }

        /** A side with nothing written at the door: its print is of what the run answers. */
        public Side(TypedSpec relation, PureRelationTextWriter.Form form, List<PrintTail> tail) {
            this(relation, form, tail, null, List.of(), null, false, List.of(), null);
        }

        /** The Pure type the side answers: its tail's ({@link PrintTail#answers}); the rows' texts that nothing
         *  joins are a list ({@link PrintTail#STRINGS}), and legend-engine's result JSON what its walk's steps answer
         *  (a text, a list of them, or a count), or the whole text. */
        public String answers() {
            if (form == PureRelationTextWriter.Form.ENGINE_RESULT) {
                return JsonWalk.answersACount(walk) ? "Integer"
                        : JsonWalk.answers(walk) == JsonWalk.Answers.MANY ? PrintTail.STRINGS : "String";
            }
            return form == PureRelationTextWriter.Form.ROW_TEXTS && rowsJoinedBy == null ? PrintTail.STRINGS
                    : PrintTail.answers(tail);
        }

        /** The door's answer from the printed {@code text}: the tail applied, here at the door. */
        public Object answer(String text) {
            return PrintTail.applied(text, tail);
        }
    }

    /** {@code e} read as a print of a relation this edge prints, or null ({@link #side(TypedSpec, boolean)}, a
     *  relation's print alone: legend-engine's door's rule). */
    public static @com.legend.base.Nullable Side side(TypedSpec e) {
        return side(e, false);
    }

    /** {@code e} read as a print this edge writes, or null: THE ONE RULE for a printed expression, which the door's
     *  lift of a final statement ({@link #lift}) and B3's lift of a test body's printed side read alike (G1; the
     *  orchestrator's request of 2026-11-24). The tail is read first, outermost call first ({@link PrintTail#beneath}):
     *  a call outside the closed set, or one of it with an argument that is no literal, ends the tail, and what is
     *  beneath must be a print -- a relation's, or with {@code values} (legend-pure's doors) a value's -- else null. */
    public static @com.legend.base.Nullable Side side(TypedSpec e, boolean values) {
        return side(e, values, List.of());
    }

    /** {@link #side(TypedSpec, boolean)} where {@code e} stands after {@code lets}, the statements before it: a value
     *  that is a literal through the let it is bound to is a literal ({@link #printed}). */
    public static @com.legend.base.Nullable Side side(TypedSpec e, boolean values, List<TypedSpec> lets) {
        List<PrintTail> tail = new ArrayList<>();
        if (values && plainSortOf(e) instanceof TypedSpec list) {
            // a plain sort() of a printed list -- the rows' texts, a split's pieces -- is the list's one function
            // (PLAIN_SORT, below): the list is sorted where it is printed
            Side printed = side(list, true, lets);
            return printed != null && printed.answers().equals(PrintTail.STRINGS) && !printed.sorted()
                    && printed.written() == null && printed.form() != PureRelationTextWriter.Form.ENGINE_RESULT
                    && printed.form() != PureRelationTextWriter.Form.GRAPH_VALUES
                    ? new Side(printed.relation(), printed.form(), printed.tail(), null, printed.row(),
                            printed.rowsJoinedBy(), true, List.of(), null) : null;
        }
        Printed printed = printed(PrintTail.beneath(e, tail), values, lets);
        if (printed == null || (printed.form() == PureRelationTextWriter.Form.ROW_TEXTS
                && printed.rowsJoinedBy() == null && !tail.isEmpty())
                // (a JSON walk ends the print: the closed list's string functions are not read after it; nor after a
                // serialize's values, a JSON text the test compares whole)
                || ((printed.form() == PureRelationTextWriter.Form.ENGINE_RESULT
                        || printed.form() == PureRelationTextWriter.Form.GRAPH_VALUES) && !tail.isEmpty())) {
            // (the rows' texts that nothing joins are a list: no string function reads one)
            return null;
        }
        return new Side(printed.relation(), printed.form(), tail, printed.written(), printed.row(),
                printed.rowsJoinedBy(), printed.sorted(), printed.walk(), printed.envelope());
    }

    /** {@code query} lifted, or null where its last statement is no print of a relation this door lifts ({@link #side}). */
    public static @com.legend.base.Nullable Lifted lift(com.legend.TypedQuery query) {
        return lift(query, false);
    }

    /** {@code query} lifted, or null where its last statement is no print this door lifts
     *  ({@link #side(TypedSpec, boolean)}). {@code values}: legend-pure's door, which lifts a value's print and the
     *  whole tail. legend-engine's door ({@code values} false) lifts a relation's print with its {@code replace}s
     *  alone (the user's ruling of 2026-11-24, "also do the replace in java too"): a print followed by another call
     *  of the set is left to the run there, as before the tail, where {@code indexOf} is the door's own rule (the
     *  database's position, register S134) -- what legend-engine itself answers for such a call after a relation's
     *  print has not been asked of it, so the door's answer does not move (the independent audit of step 8's slice
     *  2, 2026-11-26). */
    public static @com.legend.base.Nullable Lifted lift(com.legend.TypedQuery query, boolean values) {
        List<TypedSpec> body = query.body();
        if (body.isEmpty()) {
            return null;
        }
        // a print bound to its runtime outside it (`rel->toString()->from(rt)`) is the program `rel->from(rt)
        // ->toString()`: the from is kept over what the door hands the run (step 8's part B, item 8, 2026-11-30;
        // legend-engine answers the two alike, ASKED: the pure/v1 net's print.toString and print.toStringInside)
        TypedSpec last = body.get(body.size() - 1);
        com.legend.compiler.spec.typed.TypedFrom from = last instanceof com.legend.compiler.spec.typed.TypedFrom f
                && !f.executedExtent() ? f : null;
        Side side = side(from != null ? from.source() : last, values, body.subList(0, body.size() - 1));
        if (side == null) {
            return null;
        }
        if (!values && !side.tail().stream().allMatch(step -> step instanceof PrintTail.Replace)) {
            return null;
        }
        if (side.answers().equals(PrintTail.STRINGS) || side.form() == PureRelationTextWriter.Form.ROW_TEXTS
                || side.form() == PureRelationTextWriter.Form.ENGINE_RESULT
                || side.form() == PureRelationTextWriter.Form.GRAPH_VALUES) {
            // a tail that ends in split answers a list: a query's door answers one value from the text, and no
            // recorded query ends so; a test body's side is the place a list is judged (UpstreamPrints). And a row's
            // text, and legend-engine's result JSON, are a test body's side's alone: no recorded query ends in one
            return null;
        }
        List<TypedSpec> lifted = new ArrayList<>(body.subList(0, body.size() - 1));
        lifted.add(from != null ? from.withSource(side.relation(), side.relation().info()) : side.relation());
        // a literal's print is written at the door, and then NOTHING is run: so only where nothing before it would
        // have run. A let is computed where it is read, and a literal's print reads none that computes (measured:
        // PctPlanRoutePrintTest, a let that would raise beside a written and a run print); behind any other earlier
        // statement the print is the run's to answer, with that statement (the audit's re-check of slice 2, N1)
        boolean letsAlone = lifted.subList(0, lifted.size() - 1).stream()
                .allMatch(com.legend.compiler.spec.typed.TypedLet.class::isInstance);
        // withBody keeps the query's model, options and parameters: only the body changes
        return new Lifted(query.withBody(lifted), side.form(), side.tail(), letsAlone ? side.written() : null);
    }

    /**
     * Why {@code query} is refused at legend-engine's door, or null (the independent audit of step 8's part B, items 8
     * and 9, 2026-11-30, its should-fix 4): its last statement ends in a relation's PRINT -- a relation's
     * {@code toString} of either arity, a TDS's {@code toCSV} of any arity or its {@code csv}, under the calls of the
     * closed tail's set and a {@code ->from()} at any place among them -- that this door does not lift
     * ({@link #lift}, {@code values} false: {@code toString(rel, true)}, a relation whose columns the compiler does not
     * know, a tail step past {@code replace}, a {@code from} inside the tail). Left to the run, such a print would answer
     * lite's own text of the relation, which the product's SQL composes, where legend-engine's answer is its own: lite's
     * text for upstream's print never reaches legend-engine's door unrecorded, so it is refused by name.
     */
    public static @com.legend.base.Nullable String unliftedPrint(com.legend.TypedQuery query) {
        List<TypedSpec> body = query.body();
        if (body.isEmpty() || lift(query) != null) {
            return null;
        }
        TypedSpec e = body.get(body.size() - 1);
        while (true) {
            TypedSpec next = e instanceof com.legend.compiler.spec.typed.TypedFrom f ? f.source()
                    : PrintTail.beneath(e, new ArrayList<>());
            if (next == e) {
                break;
            }
            e = next;
        }
        boolean print = e instanceof TypedNativeCall c && !c.args().isEmpty()
                && (c.callee().qualifiedName().equals(RELATION_TO_STRING)
                        || c.callee().qualifiedName().equals(PlatformTypes.TO_CSV))
                || e instanceof TypedPropertyAccess p
                        && PlatformTypes.isTdsCsvRead(p.property(), p.source().info().type(), p.info());
        return print ? "execute: this query ends in a relation's print that legend-engine's door does not lift"
                + " (toString(rel, true), a relation whose columns the compiler does not know, a tail step past replace,"
                + " or a from() inside the tail): lite's own text of a relation is not legend-engine's print, and is not"
                + " answered there" : null;
    }

    /** The double a Float literal is, or null: the literal itself, or the literal under a unary minus (Pure writes
     *  {@code -1.5} as {@code minus(1.5)}), where {@code e} stands or as it is picked from a spelled list
     *  ({@link #picked}). */
    private static @com.legend.base.Nullable Double floatLiteral(TypedSpec e, List<TypedSpec> lets) {
        TypedSpec n = picked(e, lets);
        if (n instanceof com.legend.compiler.spec.typed.TypedCFloat literal) {
            return literal.value();
        }
        if (n instanceof TypedNativeCall minus && com.legend.builtin.Pure.AT_MATH_MINUS.contains(minus.callee().id())
                && minus.args().size() == 1
                && picked(minus.args().get(0), lets) instanceof com.legend.compiler.spec.typed.TypedCFloat literal) {
            return -literal.value();
        }
        return null;
    }

    /** The decimal a Decimal literal is, or null: the literal itself, or the literal under a unary minus, where
     *  {@code e} stands or as it is picked from a spelled list ({@link #picked}). */
    private static java.math.@com.legend.base.Nullable BigDecimal decimalLiteral(TypedSpec e, List<TypedSpec> lets) {
        TypedSpec n = picked(e, lets);
        if (n instanceof com.legend.compiler.spec.typed.TypedCDecimal literal) {
            return literal.value();
        }
        if (n instanceof TypedNativeCall minus && com.legend.builtin.Pure.AT_MATH_MINUS.contains(minus.callee().id())
                && minus.args().size() == 1
                && picked(minus.args().get(0), lets) instanceof com.legend.compiler.spec.typed.TypedCDecimal literal) {
            return literal.value().negate();
        }
        return null;
    }

    /** {@code e} where it stands, or the element it picks from a list the program SPELLED: through the lets it is bound
     *  to, a list of one, and {@code toOne}, {@code first}, {@code last} or {@code at} with a written position over a
     *  spelled list (a value is a list of one) -- the picks the compiler folds before the lowering reads them
     *  ({@code compiler.spec.LiteralUnroll}, "list shape over a spelled list"), each handing an element on as it is.
     *  So a literal's print reached through one ({@code [1.5]->toOne()->toString()}) is written at the door, where it
     *  was marked as a printed side whose operand the planner then found folded to the literal, nothing to fetch (the
     *  burn-down list of step 8, G6). Nothing is computed: a pick the compiler does not fold is {@code e} itself. */
    private static TypedSpec picked(TypedSpec e, List<TypedSpec> lets) {
        TypedSpec n = com.legend.compiler.spec.typed.Lets.bound(e, lets);
        if (n instanceof com.legend.compiler.spec.typed.TypedCollection list) {
            return list.elements().size() == 1 ? picked(list.elements().get(0), lets) : n;
        }
        if (!(n instanceof TypedNativeCall c) || c.args().isEmpty()) {
            return n;
        }
        TypedSpec source = com.legend.compiler.spec.typed.Lets.bound(c.args().get(0), lets);
        List<TypedSpec> elements = source instanceof com.legend.compiler.spec.typed.TypedCollection list
                ? list.elements() : List.of(source);
        if (elements.isEmpty() || elements.stream().anyMatch(com.legend.compiler.spec.typed.TypedCollection.class::isInstance)) {
            // (a nested list flattens: its positions are not its elements')
            return n;
        }
        com.legend.model.FunctionId id = c.callee().id();
        if (com.legend.builtin.Pure.AT_MULTIPLICITY_TO_ONE.contains(id) && elements.size() == 1
                || com.legend.builtin.Pure.AT_COLLECTION_FIRST.contains(id) && c.args().size() == 1) {
            return picked(elements.get(0), lets);
        }
        if (com.legend.builtin.Pure.AT_COLLECTION_LAST.contains(id) && c.args().size() == 1) {
            return picked(elements.get(elements.size() - 1), lets);
        }
        if (com.legend.builtin.Pure.AT_COLLECTION_AT.contains(id) && c.args().size() == 2
                && c.args().get(1) instanceof com.legend.compiler.spec.typed.TypedCInteger k
                && k.big().signum() >= 0 && k.big().compareTo(java.math.BigInteger.valueOf(elements.size())) < 0) {
            return picked(elements.get(k.big().intValue()), lets);
        }
        return n;
    }

    /** Whether a date the program SPELLED may be {@code e}'s value when the lowering reads it. The compiler folds
     *  literal structure and nothing else (a pick from a spelled list, a cast of a literal, a spelled instance's
     *  field: {@code compiler.spec.LiteralUnroll}, "no fold produces a new value"), so a spelled date reaches
     *  {@code e}'s place only through nodes that hand a value on. It errs to yes: a node is taken to hand a date on
     *  unless it cannot -- its own value is of a type that is no date; it is {@code adjust}, which computes a new
     *  instant; it is a relation's column or a lambda's own parameter, whose values are data or are read at their
     *  source. A date-typed node this door does not know (a user function's call, a class's property, an
     *  {@code if}) is taken to be one, and so is a user function's call or a class's property of any type that is no
     *  primitive ({@code Any}, a class): the print is then the run's. */
    private static boolean mayBeASpelledDate(TypedSpec e, List<TypedSpec> lets, java.util.Set<TypedSpec> seen) {
        TypedSpec n = com.legend.compiler.spec.typed.Lets.bound(e, lets);
        if (!seen.add(n)) {
            return false;
        }
        com.legend.compiler.element.type.Type type = n.info().type();
        boolean date = type == com.legend.compiler.element.type.Type.Primitive.DATE
                || type == com.legend.compiler.element.type.Type.Primitive.DATE_TIME
                || type == com.legend.compiler.element.type.Type.Primitive.STRICT_DATE;
        if (type instanceof com.legend.compiler.element.type.Type.Primitive && !date) {
            return false;
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedVariable) {
            return false;
        }
        if (n instanceof TypedNativeCall c && com.legend.builtin.Pure.AT_DATE_ADJUST.contains(c.callee().id())) {
            return false;
        }
        if (n instanceof com.legend.compiler.spec.typed.TypedPropertyAccess column
                && (column.source().info().type() instanceof com.legend.compiler.element.type.Type.RelationType
                        || com.legend.compiler.element.type.Type.isRelation(column.source().info().type()))) {
            return false;
        }
        // a user function's call (a derived property's read is one) and a class's property hand on whatever their
        // body or their mapping holds, which is not in sight here, whatever type they declare: an Any-typed function
        // that returns a spelled date, under a cast, is that date when the lowering reads it (the second independent
        // review of step 8's slices 3 and 4, 2026-11-26, its finding 2; applied 2026-11-29: a node that was no date
        // and no primitive only had its children walked)
        if (!(type instanceof com.legend.compiler.element.type.Type.Primitive)
                && (n instanceof com.legend.compiler.spec.typed.TypedUserCall || n instanceof TypedPropertyAccess)) {
            return true;
        }
        boolean handsOn = !date || n instanceof TypedNativeCall || n instanceof com.legend.compiler.spec.typed.TypedCast
                || n instanceof com.legend.compiler.spec.typed.TypedCollection;
        if (!handsOn) {
            return true;
        }
        for (TypedSpec child : n.children()) {
            if (mayBeASpelledDate(child, lets, seen)) {
                return true;
            }
        }
        return false;
    }

    /** legend-engine's relation functions' {@code toString} (toString.pure), the name the lowering matches too. */
    private static final String RELATION_TO_STRING = "meta::pure::functions::relation::toString";

    /** {@code written}: the print itself where the door writes it from the program's own text (a literal's), null
     *  where it is of what the run answers. */
    private record Printed(TypedSpec relation, PureRelationTextWriter.Form form, @com.legend.base.Nullable String written,
            List<PureRelationText.RowPart> row, @com.legend.base.Nullable String rowsJoinedBy, boolean sorted,
            List<JsonWalk.Step> walk, JsonWalk.@com.legend.base.Nullable Envelope envelope) {
        Printed(TypedSpec relation, PureRelationTextWriter.Form form) {
            this(relation, form, null, List.of(), null, false, List.of(), null);
        }

        Printed(TypedSpec relation, PureRelationTextWriter.Form form, @com.legend.base.Nullable String written) {
            this(relation, form, written, List.of(), null, false, List.of(), null);
        }
    }

    /**
     * THE ONE FUNCTION OF A PRINTED LIST: A PLAIN {@code sort()} (the user, 2026-11-29, of the corpus's
     * {@code rows->map(r | $r.values->makeString(','))->sort()}: "Let's apply our tenet/rule for the sort case - what
     * comes before the sort?"). What comes before it, in every one of the corpus's cases, is the print: the rows'
     * texts. So the sort is a function AFTER a print at the end of a chain, the print rule's item 4, and it meets that
     * list's test: with no key and no comparator it is a function of the printed texts alone, legend-pure's own Java
     * for it is {@code String.compareTo} over each pair (legend-pure 5.99.0, READ 2026-11-29: sort.pure:60-63,
     * {@code sort($col, [], [])}; {@code CompiledSupport.toSorted}:907-919 with {@code compareInt}:550-587, which for
     * two values of one {@code Comparable} class is {@code left.compareTo(right)}), it has no error case and depends
     * on nothing of the machine. Left to the database it would sort LITE's texts, and the order itself would follow
     * the spelling (a row that starts {@code TDSNull} sorts elsewhere than one that starts with nothing): 18 sides of
     * the corpus, 12 of them over a column that may be empty
     * (docs/records/edition-homework/step8/print-census-2026-11-29.md). A sort with a key or a comparator runs a
     * lambda and is no member.
     */
    private static final com.legend.model.FunctionId PLAIN_SORT =
            com.legend.model.FunctionId.of(com.legend.builtin.Pure.SORT__T_m);

    /** The list {@code e} sorts, where {@code e} is a plain {@code sort()} ({@link #PLAIN_SORT}); else null. */
    private static @com.legend.base.Nullable TypedSpec plainSortOf(TypedSpec e) {
        return e instanceof TypedNativeCall c && c.args().size() == 1 && c.callee().id().equals(PLAIN_SORT)
                ? c.args().get(0) : null;
    }

    // ---- EACH ROW PRINTED BY THE TEXT THE TEST WROTE FOR IT (the edition program's step 8, 2026-11-29; the user that
    // ---- day, of rows->map(r | $r.values->makeString(',')): "measure it, seems better in java"). Measured in the
    // ---- relational corpus: 314 sides print each row's values, 154 of them over a column that may be empty (the
    // ---- TDSNull word) and 22 over a Float or a Number; 46 more write the row's text from single cells and literals.
    // ---- Each cell's text is a value's own spelling, the edge's to write where the print is at the end (the text
    // ---- rule); the literals and the order are the program's.

    /** Whether a row's text may print a cell of type {@code t} by a rule read from upstream
     *  ({@link PureValueText#cell}): text, numbers, a Boolean, an enumeration's value, a day. A date-time is not among
     *  them: what a legacy TDS's date-time prints as depends on the precision legend-engine read it at, which the
     *  corpus's goldens do not show (none holds one), so a row's text over such a column is left as written. */
    private static boolean rowTextPrints(com.legend.compiler.element.type.Type t) {
        return t == com.legend.compiler.element.type.Type.Primitive.STRING
                || t == com.legend.compiler.element.type.Type.Primitive.INTEGER
                || t == com.legend.compiler.element.type.Type.Primitive.FLOAT
                || t == com.legend.compiler.element.type.Type.Primitive.DECIMAL
                || t == com.legend.compiler.element.type.Type.Primitive.NUMBER
                || t == com.legend.compiler.element.type.Type.Primitive.BOOLEAN
                || t == com.legend.compiler.element.type.Type.Primitive.STRICT_DATE
                || t instanceof com.legend.compiler.element.type.Type.PrecisionDecimal
                || t instanceof com.legend.compiler.element.type.Type.EnumType;
    }

    /** {@code e} under the type-checker's one-value read wrap, if it stands under one. */
    private static TypedSpec unwrapped(TypedSpec e) {
        return e instanceof TypedNativeCall one && one.args().size() == 1
                && one.callee().qualifiedName().equals(com.legend.builtin.Pure.Lite.TRUST_ONE) ? one.args().get(0) : e;
    }

    /** {@code e} read as the cell of a column of the row {@code row}, or null: {@code $row.<column>}, where it
     *  stands or under the one-value read wrap, the column one this printer has a rule for. */
    private static @com.legend.base.Nullable String cellOf(TypedSpec e, String row,
            com.legend.compiler.element.type.Type.RelationType schema) {
        if (!(unwrapped(e) instanceof TypedPropertyAccess cell)
                || !(cell.source() instanceof com.legend.compiler.spec.typed.TypedVariable v) || !v.name().equals(row)) {
            return null;
        }
        for (com.legend.compiler.element.type.Type.RelationType.Column c : schema.columns()) {
            if (c.name().equals(cell.property())) {
                return rowTextPrints(c.type()) ? c.name() : null;
            }
        }
        return null;
    }

    /** The parts of {@code e}, a text built for one row, added to {@code parts}; false where {@code e} is no such
     *  text. A literal; a cell's {@code toString()} -- of a value of any type ({@code $r.get('c')->toString()}, the
     *  type-checker's cell text: {@code TDSNull} where empty) or of a typed getter's; a String cell itself; a
     *  {@code +} of these; or the row's values joined ({@code $r.values->makeString(sep)}, with a prefix and a suffix
     *  where the call gives them). */
    private static boolean rowParts(TypedSpec e, String row, com.legend.compiler.element.type.Type.RelationType schema,
            List<PureRelationText.RowPart> parts, CellRead bare) {
        if (e instanceof TypedCString literal) {
            parts.add(new PureRelationText.RowPart.Literal(literal.value()));
            return true;
        }
        TypedSpec s = unwrapped(e);
        if (s instanceof TypedNativeCall c) {
            String name = c.callee().qualifiedName();
            if (name.equals(com.legend.builtin.Pure.Lite.CELL_TEXT) && c.args().size() == 1
                    && c.args().get(0) instanceof TypedNativeCall text && text.args().size() == 1
                    && text.callee().qualifiedName().equals(PlatformTypes.TO_STRING)
                    && cellOf(text.args().get(0), row, schema) instanceof String column) {
                parts.add(new PureRelationText.RowPart.Cell(column, true));
                return true;
            }
            if (name.equals(PlatformTypes.TO_STRING) && c.args().size() == 1
                    && cellOf(c.args().get(0), row, schema) instanceof String column) {
                parts.add(new PureRelationText.RowPart.Cell(column, false));
                return true;
            }
            if (com.legend.builtin.Pure.AT_STRING_PLUS.contains(c.callee().id()) && c.args().size() == 1
                    && c.args().get(0) instanceof com.legend.compiler.spec.typed.TypedCollection run) {
                for (TypedSpec element : run.elements()) {
                    if (!rowParts(element, row, schema, parts, CellRead.IN_A_RUN)) {
                        return false;
                    }
                }
                return !run.elements().isEmpty();
            }
            boolean makeString = com.legend.builtin.Pure.AT_STRING_MAKE_STRING.contains(c.callee().id());
            boolean joinStrings = com.legend.builtin.Pure.AT_STRING_JOIN_STRINGS.contains(c.callee().id());
            if ((makeString || joinStrings) && !c.args().isEmpty()
                    && c.args().get(0) instanceof com.legend.compiler.spec.typed.TypedCollection cells
                    && cells.rowCells() && c.args().subList(1, c.args().size()).stream()
                            .allMatch(TypedCString.class::isInstance)) {
                List<String> words = c.args().subList(1, c.args().size()).stream()
                        .map(a -> ((TypedCString) a).value()).toList();
                // makeString(), (separator), (prefix, separator, suffix): legend-pure's three forms
                if (words.size() == 2 || words.size() > 3 || (joinStrings && words.size() == 0)) {
                    return false;
                }
                String separator = words.isEmpty() ? "" : words.get(words.size() == 3 ? 1 : 0);
                if (words.size() == 3) {
                    parts.add(new PureRelationText.RowPart.Literal(words.get(0)));
                }
                for (int i = 0; i < cells.elements().size(); i++) {
                    if (!(cellOf(cells.elements().get(i), row, schema) instanceof String column)) {
                        return false;
                    }
                    if (i > 0 && !separator.isEmpty()) {
                        parts.add(new PureRelationText.RowPart.Literal(separator));
                    }
                    parts.add(new PureRelationText.RowPart.Cell(column, true));
                }
                if (words.size() == 3) {
                    parts.add(new PureRelationText.RowPart.Literal(words.get(2)));
                }
                return !cells.elements().isEmpty();
            }
            return false;
        }
        // a cell with no print of its own is a VALUE, and a text only where the test goes on to print it:
        if (bare == CellRead.NO_PRINT || !(cellOf(e, row, schema) instanceof String column)) {
            return false;
        }
        if (bare == CellRead.JOINED) {
            // the join prints each value by its toString, an empty cell the TDSNull a TDS holds there
            // ($tds->columnValues('gsn')->makeString(',') is '987123,TDSNull', testEnumerationMapping). The
            // type-checker writes get, getString and columnValues' read as one node, so a typed getter's cell is
            // read so too: upstream's cast of an empty one fails, and no golden holds what it would print
            parts.add(new PureRelationText.RowPart.Cell(column, true));
            return true;
        }
        // one part of a + run: a String a getter read is its own text; an empty one is refused where it is printed
        // (upstream's cast of it fails)
        if (e != s && e.info().type() == com.legend.compiler.element.type.Type.Primitive.STRING) {
            parts.add(new PureRelationText.RowPart.Cell(column, false));
            return true;
        }
        return false;
    }

    /** Where a cell with no print of its own stands in a row's text: the whole text of rows nothing joins (a list of
     *  VALUES, no print: {@code rows->map(r | $r.getNullableString('c'))} drops its empty cells, and is the
     *  database's), the whole text of rows a join prints, or one part of a {@code +} run. */
    private enum CellRead { NO_PRINT, JOINED, IN_A_RUN }

    /** {@code e} read as {@code <table>.rows->map(r | <a text built for r>)}: the table and the text's parts
     *  ({@link #rowParts}), or null. */
    private static @com.legend.base.Nullable Printed rowTexts(TypedSpec e0, @com.legend.base.Nullable String joinedBy) {
        // the rows' texts sorted before they are joined (rows->map(...)->sort()->makeString(sep)): the printed list's
        // one function (PLAIN_SORT); a sort of the list itself is read where the side is (side)
        boolean sorted = joinedBy != null && plainSortOf(e0) != null;
        TypedSpec e = sorted ? java.util.Objects.requireNonNull(plainSortOf(e0)) : e0;
        if (!(e instanceof com.legend.compiler.spec.typed.TypedMap map)
                || map.mapper().parameters().size() != 1 || map.mapper().body().size() != 1) {
            return null;
        }
        TypedSpec source = map.source();
        TypedSpec table = source instanceof TypedPropertyAccess rows && rows.property().equals("rows")
                ? rows.source() : source;
        if (!knownColumns(table) || !(com.legend.compiler.element.type.Type.relationSchema(table.info().type())
                instanceof com.legend.compiler.element.type.Type.RelationType schema)) {
            return null;
        }
        List<PureRelationText.RowPart> parts = new ArrayList<>();
        if (!rowParts(map.mapper().body().get(0), map.mapper().parameters().get(0), schema, parts,
                joinedBy == null ? CellRead.NO_PRINT : CellRead.JOINED)
                || parts.stream().noneMatch(PureRelationText.RowPart.Cell.class::isInstance)) {
            return null;
        }
        return new Printed(table, PureRelationTextWriter.Form.ROW_TEXTS, null, parts, joinedBy, sorted, List.of(), null);
    }

    /** {@code e} read as a table's rows each printed by a text the test wrote ({@link #rowTexts}): the rows' texts, a
     *  list; or those joined by a literal separator ({@code ->makeString(sep)}, {@code ->joinStrings(sep)},
     *  {@code ->makeString()}), one text. Null for anything else. */
    private static @com.legend.base.Nullable Printed rowTextsOrJoined(TypedSpec e) {
        Printed rows = rowTexts(e, null);
        if (rows != null) {
            return rows;
        }
        if (unwrapped(e) instanceof TypedNativeCall j && !j.args().isEmpty()) {
            boolean makeString = com.legend.builtin.Pure.AT_STRING_MAKE_STRING.contains(j.callee().id());
            boolean joinStrings = com.legend.builtin.Pure.AT_STRING_JOIN_STRINGS.contains(j.callee().id());
            if (makeString && j.args().size() == 1) {
                return rowTexts(j.args().get(0), "");
            }
            if ((makeString || joinStrings) && j.args().size() == 2 && j.args().get(1) instanceof TypedCString sep) {
                return rowTexts(j.args().get(0), sep.value());
            }
        }
        return null;
    }

    /** {@code e} as a print the printer writes, or null: a relation's, or with {@code values} the {@code toString}
     *  of a Float (its {@code toRepresentation} too, the same text), of a Decimal (G5, 2026-11-30) or of a DateTime
     *  (a literal's written at the door, R1 (c), 2026-12-01). Only a relation whose columns the compiler knows is lifted
     *  ({@link #knownColumns}); the lowering's own special shapes stay the run's. */
    private static @com.legend.base.Nullable Printed printed(TypedSpec e, boolean values, List<TypedSpec> lets) {
        if (values && rowTextsOrJoined(e) instanceof Printed rows) {
            return rows;
        }
        if (values && engineResult(e, lets) instanceof Printed json) {
            return json;
        }
        if (values && graphValues(e)) {
            // the values of an execute(...) of a serialize: legend-engine's JsonBuilder writes one root bare, which the
            // edge writes in Java from the product's array (R1 (a) of step 8's round 2)
            return new Printed(e, PureRelationTextWriter.Form.GRAPH_VALUES);
        }
        if (e instanceof TypedNativeCall c) {
            String name = c.callee().qualifiedName();
            // a value's toString at legend-pure's doors (the edition program's step 8, 2026-11-26): a Float's, printed
            // by legend-pure's rule in Java from the double the database computed (PureValueText.value)
            // ...and a Float's toRepresentation, which legend-pure defines as its toString (toRepresentation.pure:
            // n:Number[1] | $n->toString(); a Decimal's, a date's and a text's are other texts and are not lifted):
            // the outside audit of slices 3 and 4, 2026-11-26, its B2 (a)
            boolean representation = c.args().size() == 1
                    && com.legend.builtin.Pure.AT_STRING_TO_REPRESENTATION.contains(c.callee().id())
                    && c.args().get(0).info().type() == com.legend.compiler.element.type.Type.Primitive.FLOAT;
            if (values && (name.equals(PlatformTypes.TO_STRING) && c.args().size() == 1 || representation)) {
                TypedSpec operand = c.args().get(0);
                com.legend.compiler.element.type.Type type = operand.info().type();
                if (type == com.legend.compiler.element.type.Type.Primitive.FLOAT) {
                    // a LITERAL's print is a fact of the program: written here from the typed literal, where it
                    // stands or through the let it is bound to, so no database parses the literal and hands a double
                    // back for it (the independent audit of slice 2, 2026-11-26: a lane's one-digit-off parse of a
                    // literal reached the text; a computed value is the database's to compute)
                    Double literal = floatLiteral(operand, lets);
                    return new Printed(operand, PureRelationTextWriter.Form.VALUE,
                            literal == null ? null : PureValueText.pureFloat(literal));
                }
                // a Decimal's too (G5 of step 8's burn-down, 2026-11-30: the text rule names a Decimal's scale as
                // upstream's Java spelling): legend-pure prints a Decimal as BigDecimal.toPlainString (READ: compiled
                // CompiledSupport.primitiveToString(BigDecimal), interpreted SimpleDecimalCoreInstance.getName), at the
                // scale its value carries -- printed in Java from the decimal the database computed
                // (PureValueText.value), a literal's from the typed literal, as a Float's is. Not its toRepresentation,
                // which is another text (1.50D)
                if (!representation && (type == com.legend.compiler.element.type.Type.Primitive.DECIMAL
                        || type instanceof com.legend.compiler.element.type.Type.PrecisionDecimal)) {
                    java.math.BigDecimal literal = decimalLiteral(operand, lets);
                    return new Printed(operand, PureRelationTextWriter.Form.VALUE,
                            literal == null ? null : PureValueText.pureDecimal(literal));
                }
                // a DateTime's too, from the instant the database computed -- where the lowering can never read the
                // operand as a LITERAL. legend-pure prints a literal at its WRITTEN precision
                // (%2014-01-01T00:00:00.00 prints '.00'), which no instant carries, so a literal's text stays the
                // constant the lowering writes (edge.EdgeDateTimeTexts); and the lowering reads the operand after the
                // planner has inlined it, where a variable, a user function's call, a derived or a mapped property
                // may each have become a literal the door cannot see (the independent review of 2026-11-26). So only
                // a computation whose root stays a computation is lifted: a native's call or a cast, where it stands
                // or through the let it is bound to. Anything else is left to the run, as before.
                // ...and only where no SPELLED literal can be that computation's value: the compiler rearranges
                // literal structure before the lowering reads it ([lit]->toOne(), lit->cast(@DateTime),
                // [a, b]->at(0) are each the literal there: probed 2026-11-26, the outside audit of slices 3 and 4),
                // and the lowering then writes the literal's written text, which is legend-pure's own
                if (type == com.legend.compiler.element.type.Type.Primitive.DATE_TIME) {
                    // a LITERAL's print is a fact of the program, as a Float's is: legend-pure's text of the literal,
                    // its written text (the parser already shifted a zone-carrying literal to GMT) and +0000, written
                    // here from the typed literal where it stands, through the let it is bound to or picked from a
                    // spelled list (step 8's round 2, R1 (c), 2026-12-01: until then the constant the lowering wrote in
                    // SQL, edge.EdgeDateTimeTexts, the two-door proof's form:DateTimeTexts)
                    if (picked(operand, lets) instanceof com.legend.compiler.spec.typed.TypedCDate date) {
                        return new Printed(operand, PureRelationTextWriter.Form.VALUE,
                                date.value().canonicalText() + "+0000");
                    }
                    TypedSpec bound = com.legend.compiler.spec.typed.Lets.bound(operand, lets);
                    if ((bound instanceof TypedNativeCall || bound instanceof com.legend.compiler.spec.typed.TypedCast)
                            && !mayBeASpelledDate(bound, lets, java.util.Collections.newSetFromMap(
                                    new java.util.IdentityHashMap<>()))) {
                        return new Printed(operand, PureRelationTextWriter.Form.VALUE);
                    }
                }
            }
            if (c.args().isEmpty() || !knownColumns(c.args().get(0))) {
                return null;
            }
            if (name.equals(RELATION_TO_STRING)) {
                // toString(rel, true) is not lifted (PureRelationText: its header would not be legend-pure's); the run
                // answers it as it does today
                if (c.args().size() == 1 || c.args().size() == 2 && c.args().get(1) instanceof TypedCBoolean typed
                        && !typed.value()) {
                    return new Printed(c.args().get(0), PureRelationTextWriter.Form.TO_STRING);
                }
                return null;
            }
            if (name.equals(PlatformTypes.TO_CSV)) {
                if (c.args().size() == 1) {
                    return new Printed(c.args().get(0), PureRelationTextWriter.Form.TO_CSV);
                }
                // toCSV(t, renderTdsNull), and toCSV(t, dateTimeFormat, dateFormat, renderTdsNull) with the default
                // formats, which the helper's two-argument form passes (helperFunctions.pure:203-206): the door reads
                // them as that form (the zero-argument format functions are not in lite's catalog, so their text is
                // the one form that reaches it); other formats are not lifted, and the product refuses every
                // four-argument form by name (ProductRelationText, the orchestrator's Q-A of 2026-11-25)
                boolean defaultFormats = c.args().size() == 4
                        && c.args().get(1) instanceof TypedCString dt && dt.value().equals("%t{yyyy-MM-dd HH:mm:ss}")
                        && c.args().get(2) instanceof TypedCString d && d.value().equals("%t{yyyy-MM-dd}");
                if ((c.args().size() == 2 || defaultFormats)
                        && c.args().get(c.args().size() - 1) instanceof TypedCBoolean renderTdsNull) {
                    return new Printed(c.args().get(0), renderTdsNull.value()
                            ? PureRelationTextWriter.Form.TO_CSV_TDS_NULL : PureRelationTextWriter.Form.TO_CSV);
                }
                return null;
            }
            return null;
        }
        // a TDS's csv over a relation, as the lowering reads it (Render.csvOverRelation), and over a type-level cast to a
        // TDS class, peeled as the resolver peels it (ResultEnvelopeSplice.peelTdsCasts, Anchors.tdsCsvRead; stage B's
        // B2b S5c, 2026-11-25, the orchestrator's agreement: the door lifts the one the relational tests write,
        // testEnumInRelation's, to legend-engine's text; the product writes lite's CSV, toCSV(t)'s, S405)
        if (e instanceof TypedPropertyAccess p
                && PlatformTypes.isTdsCsvRead(p.property(), p.source().info().type(), p.info())) {
            TypedSpec relation = com.legend.compiler.spec.ResultEnvelopeSplice.peelTdsCasts(p.source());
            if (knownColumns(relation)) {
                return new Printed(relation, PureRelationTextWriter.Form.TDS_CSV);
            }
        }
        return null;
    }

    /** Whether {@code e} is the values of an {@code execute(...)} whose query is a {@code serialize}: the serialize the
     *  splice marked read through them ({@code ResultEnvelopeSplice.readThroughExecuteValues}, the one place the fact
     *  is set), under its {@code from()} envelopes. Read where it stands (the door's caller reads a variable through
     *  the let it is bound to). */
    private static boolean graphValues(TypedSpec e) {
        TypedSpec chain = e;
        while (chain instanceof com.legend.compiler.spec.typed.TypedFrom f) {
            chain = f.source();
        }
        return chain instanceof com.legend.compiler.spec.typed.TypedSerialize s && s.readThroughExecuteValues();
    }

    // ---- LEGEND-ENGINE'S RESULT JSON READ BY A WALK (the edition program's step 8, part B's B8, 2026-11-30;
    // ---- docs/records/edition-homework/step8/B8-design-2026-11-30.md). meta::legend::executeLegendQuery answers
    // ---- legend-engine's result JSON, a text its server's serializer writes: a print. A test reads it with
    // ---- legend-pure's JSON functions; the walk, read here as a closed list of steps (JsonWalk), is applied at the
    // ---- edge to the JSON the edge writes from the query's typed rows, and the query is planned as lite plans it.

    /** {@code e} read as a walk over the result JSON of a query, or null: from {@code parseJSON} of an
     *  {@code executeLegendQuery} call (where it stands or through the lets it is bound to, the lets before each), each
     *  step of {@link JsonWalk}'s closed list -- reading the document's {@code result} first -- to a text, one or a
     *  list as the type-checker typed it. The side's {@code relation} is the call, its query and its variables read
     *  through the lets they are bound to. */
    private static @com.legend.base.Nullable Printed engineResult(TypedSpec e, List<TypedSpec> lets) {
        List<JsonWalk.Step> backwards = new ArrayList<>();
        TypedSpec cur = e;
        List<TypedSpec> scope = lets;
        while (true) {
            if (cur instanceof com.legend.compiler.spec.typed.TypedVariable v) {
                int at = bindingOf(v.name(), scope);
                if (at < 0) {
                    return null;
                }
                cur = ((com.legend.compiler.spec.typed.TypedLet) scope.get(at)).value();
                scope = scope.subList(0, at);
                continue;
            }
            Stepped s = stepped(cur);
            if (s != null) {
                backwards.add(s.step());
                cur = s.source();
                continue;
            }
            if (cur instanceof com.legend.compiler.spec.typed.TypedMap map) {
                // a step over many values, each mapped (the type-checker's map over a many receiver): the steps the
                // lambda takes over its parameter, toOne() and size() excepted (one of each value, or its count, is
                // not the list's)
                List<JsonWalk.Step> each = mapped(map);
                if (each == null || each.stream().anyMatch(step -> step instanceof JsonWalk.ToOne
                        || step instanceof JsonWalk.Size)) {
                    return null;
                }
                for (int i = each.size() - 1; i >= 0; i--) {
                    backwards.add(each.get(i));
                }
                cur = map.source();
                continue;
            }
            break;
        }
        TypedNativeCall query;
        if (cur instanceof TypedNativeCall parse && parse.args().size() == 1
                && com.legend.builtin.Pure.AT_JSON_PARSE_JSON.contains(parse.callee().id())) {
            query = legendQuery(parse.args().get(0), scope, lets);
        } else if (backwards.isEmpty()) {
            // the whole text, with no walk: a serialized root's alone (a relation's carries legend-engine's SQL)
            query = legendQuery(cur, scope, lets);
        } else {
            return null;
        }
        List<JsonWalk.Step> steps = new ArrayList<>(backwards);
        java.util.Collections.reverse(steps);
        if (query == null) {
            return null;
        }
        JsonWalk.Envelope envelope = envelopeOf(query);
        boolean count = JsonWalk.answersACount(steps);
        if (envelope == null || !(steps.isEmpty() ? envelope == JsonWalk.Envelope.JSON
                        : JsonWalk.answersText(steps) || count)
                || envelope == JsonWalk.Envelope.TDS && !JsonWalk.readsTheResult(steps)
                || e.info().type() != (count ? com.legend.compiler.element.type.Type.Primitive.INTEGER
                        : com.legend.compiler.element.type.Type.Primitive.STRING)) {
            return null;
        }
        JsonWalk.Answers answers = JsonWalk.answers(steps);
        boolean many = e.info().multiplicity().isMany();
        if (answers == JsonWalk.Answers.ZERO_OR_ONE || many != (answers == JsonWalk.Answers.MANY)) {
            return null;
        }
        return new Printed(query, PureRelationTextWriter.Form.ENGINE_RESULT, null, List.of(), null, false, steps,
                envelope);
    }

    /** Which of legend-engine's result envelopes {@code query}'s answer is, by its query lambda's last statement as
     *  written: a relation's ({@code tdsBuilder}), a serialize's (the json builder); null for any other (a class's
     *  objects, legend-engine's classBuilder with its SQL; a value, lite's own text; a query that is no lambda written
     *  in place). */
    private static JsonWalk.@com.legend.base.Nullable Envelope envelopeOf(TypedNativeCall query) {
        if (!(query.args().get(0) instanceof com.legend.compiler.spec.typed.TypedLambda lambda)
                || lambda.body().isEmpty()) {
            return null;
        }
        TypedSpec last = com.legend.compiler.spec.typed.Lets.bare(lambda.body().get(lambda.body().size() - 1));
        return com.legend.compiler.spec.ExecuteChainAssembly.serializedRoot(last) ? JsonWalk.Envelope.JSON
                : com.legend.compiler.element.type.Type.isRelation(last.info().type()) ? JsonWalk.Envelope.TDS
                : null;
    }

    /** The lets a side read as a walk over legend-engine's result JSON passes through, from {@code e} to its
     *  {@code executeLegendQuery} call, each read with the lets before it, as {@link #engineResult} reads them: the
     *  statements whose value is the result text or a step of the walk over it, which nothing reads once the door has
     *  taken the walk off (UpstreamPrints drops each that nothing else reads). Public since 2026-12-01, the merge of step 9
     *  into part B: its one caller, the test-body door, is compatibility's ({@code compat.UpstreamPrints}) since step 9. */
    public static List<com.legend.compiler.spec.typed.TypedLet> spineLets(TypedSpec e, List<TypedSpec> lets) {
        List<com.legend.compiler.spec.typed.TypedLet> out = new ArrayList<>();
        TypedSpec cur = e;
        List<TypedSpec> scope = lets;
        while (true) {
            if (cur instanceof com.legend.compiler.spec.typed.TypedVariable v) {
                int at = bindingOf(v.name(), scope);
                if (at < 0) {
                    return out;
                }
                com.legend.compiler.spec.typed.TypedLet let = (com.legend.compiler.spec.typed.TypedLet) scope.get(at);
                out.add(let);
                cur = let.value();
                scope = scope.subList(0, at);
            } else if (stepped(cur) instanceof Stepped s) {
                cur = s.source();
            } else if (cur instanceof com.legend.compiler.spec.typed.TypedMap map) {
                cur = map.source();
            } else if (cur instanceof TypedNativeCall parse && parse.args().size() == 1
                    && com.legend.builtin.Pure.AT_JSON_PARSE_JSON.contains(parse.callee().id())) {
                cur = parse.args().get(0);
            } else {
                return out;
            }
        }
    }

    /** One step of a walk and the expression it is taken over. */
    private record Stepped(TypedSpec source, JsonWalk.Step step) {
    }

    /** {@code e} read as one step of {@link JsonWalk}'s closed list, or null: {@code toCompactJSONString()},
     *  {@code toOne()}, a cast to a JSON kind, and the type-checker's reads of an object's member by a literal key, its
     *  members, a member's value, an array's elements and a string's text. */
    private static @com.legend.base.Nullable Stepped stepped(TypedSpec e) {
        if (e instanceof TypedNativeCall c && c.args().size() == 1) {
            if (com.legend.builtin.Pure.AT_JSON_TO_COMPACT_JSONSTRING.contains(c.callee().id())) {
                return new Stepped(c.args().get(0), new JsonWalk.Compact());
            }
            if (c.callee().id().equals(com.legend.model.FunctionId.of(com.legend.builtin.Pure.TO_ONE__T_MANY))) {
                return new Stepped(c.args().get(0), new JsonWalk.ToOne());
            }
            if (c.callee().id().equals(com.legend.model.FunctionId.of(com.legend.builtin.Pure.SIZE__ANY_MANY))) {
                return new Stepped(c.args().get(0), new JsonWalk.Size());
            }
            return null;
        }
        if (e instanceof com.legend.compiler.spec.typed.TypedCast cast && !cast.wire()
                && cast.target() instanceof com.legend.compiler.element.type.Type.ClassType k) {
            JsonWalk.Kind kind = switch (k.fqn()) {
                case PlatformTypes.JSON_OBJECT -> JsonWalk.Kind.OBJECT;
                case PlatformTypes.JSON_ARRAY -> JsonWalk.Kind.ARRAY;
                case PlatformTypes.JSON_STRING -> JsonWalk.Kind.STRING;
                default -> null;
            };
            return kind == null ? null : new Stepped(cast.source(), new JsonWalk.Cast(kind));
        }
        if (e instanceof com.legend.compiler.spec.typed.TypedJsonAccess j) {
            JsonWalk.Step step = switch (j.op()) {
                case MEMBER -> j.key() instanceof TypedCString key ? new JsonWalk.Member(key.value()) : null;
                case MEMBERS -> new JsonWalk.Members();
                case IDENTITY -> new JsonWalk.Value();
                case ELEMENTS -> new JsonWalk.Elements();
                case TEXT -> new JsonWalk.Text();
                case NUMBER, BOOLEAN -> null;
            };
            return step == null ? null : new Stepped(j.source(), step);
        }
        return null;
    }

    /** The steps {@code map}'s lambda takes over its one parameter, in order, or null where its body is no walk of
     *  the closed list from that parameter. */
    private static @com.legend.base.Nullable List<JsonWalk.Step> mapped(com.legend.compiler.spec.typed.TypedMap map) {
        if (map.mapper().parameters().size() != 1 || map.mapper().body().size() != 1) {
            return null;
        }
        String parameter = map.mapper().parameters().get(0);
        List<JsonWalk.Step> backwards = new ArrayList<>();
        TypedSpec cur = map.mapper().body().get(0);
        while (!(cur instanceof com.legend.compiler.spec.typed.TypedVariable v && v.name().equals(parameter))) {
            Stepped s = stepped(cur);
            if (s != null) {
                backwards.add(s.step());
                cur = s.source();
            } else if (cur instanceof com.legend.compiler.spec.typed.TypedMap inner && mapped(inner) instanceof List<JsonWalk.Step> each) {
                for (int i = each.size() - 1; i >= 0; i--) {
                    backwards.add(each.get(i));
                }
                cur = inner.source();
            } else {
                return null;
            }
        }
        java.util.Collections.reverse(backwards);
        return backwards;
    }

    /** {@code e}, read with the lets {@code scope}, as an {@code executeLegendQuery} call whose query and variables
     *  are read through the lets they are bound to, or null. Null too where a name the call then reads is bound again
     *  between {@code scope} and the end of {@code lets}: the side's operand is read where the side stands. */
    private static @com.legend.base.Nullable TypedNativeCall legendQuery(TypedSpec e, List<TypedSpec> scope,
            List<TypedSpec> lets) {
        TypedSpec cur = e;
        List<TypedSpec> callScope = scope;
        while (cur instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            int at = bindingOf(v.name(), callScope);
            if (at < 0) {
                return null;
            }
            cur = ((com.legend.compiler.spec.typed.TypedLet) callScope.get(at)).value();
            callScope = callScope.subList(0, at);
        }
        if (!(cur instanceof TypedNativeCall call) || call.args().size() < 2
                || com.legend.builtin.NativeFn.Handle.of(call.callee().id()).orElse(null)
                        != com.legend.builtin.NativeFn.Handle.EXECUTE_LEGEND_QUERY) {
            return null;
        }
        List<TypedSpec> args = new ArrayList<>(call.args());
        args.set(0, com.legend.compiler.spec.typed.Lets.bound(args.get(0), callScope));
        args.set(1, com.legend.compiler.spec.typed.Lets.bound(args.get(1), callScope));
        TypedNativeCall read = (TypedNativeCall) call.withChildren(args);
        // (callScope is a prefix of lets: a let's place is the same in both)
        for (String name : com.legend.compiler.spec.typed.FreeVars.of(read)) {
            if (bindingOf(name, callScope) != bindingOf(name, lets)) {
                return null;
            }
        }
        return read;
    }

    /** The place in {@code lets} of the last let that binds {@code name}, or -1. */
    private static int bindingOf(String name, List<TypedSpec> lets) {
        for (int i = lets.size() - 1; i >= 0; i--) {
            if (lets.get(i) instanceof com.legend.compiler.spec.typed.TypedLet let && let.name().equals(name)) {
                return i;
            }
        }
        return -1;
    }

    /** Whether {@code relation} is a relation whose columns the compiler knows: a relation type with at least one
     *  column and no column the database names when the plan runs. A raw grid ({@code executeInDb}, late bound), a
     *  dynamic pivot whose columns nothing names and a relation of no columns are not: the lowering answers each by its
     *  own rule (a raw grid's toCSV from the grid's report, a refusal by name otherwise; lowering.ProductRelationText),
     *  and the door leaves them to it. */
    private static boolean knownColumns(TypedSpec relation) {
        return com.legend.compiler.element.type.Type.relationSchema(relation.info().type())
                instanceof com.legend.compiler.element.type.Type.RelationType schema
                && !schema.columns().isEmpty() && schema.dynamicColumns().isEmpty();
    }
}
