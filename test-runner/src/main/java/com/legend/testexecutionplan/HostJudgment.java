// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.testexecutionplan;

import com.legend.base.Nullable;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * THE HOST JUDGMENT AS DATA (the test-is-the-product plan's M8a; the user's ruling of 2026-11-01, the plan's §6 "B3 as
 * settled", design 2): a host arm's verdict step carries its sides and ONE NAME for the comparison -- one record here
 * per comparison, a closed list -- with the few facts the comparison needs that the sides' rows do not carry, every
 * one computed when the assert is PLANNED from the typed arguments and the model: the order view of a side, whether a
 * {@code $r.values} read is the envelope's, the subtype closure an {@code assertInstanceOf} accepts, the key trees a
 * keyed pair restricts to, the byte verdict's static gates. {@code com.legend.testexec.HostJudgments.judge} switches on the record and runs
 * that one Java function over the rows and the facts. Part of a test body's plan (the plan-as-data design's step 4,
 * 2026-11-08: docs/PLAN_AS_DATA_2026_11_07.md 2.2): data alone -- no compiler object, no typed tree, no model, no
 * closure; an edge-judged comparison's APPEAL is named by its number ({@link EdgeJudged}), the plan's own record by verdict
 * ({@code TestPlan.extensionsByVerdict}, step 8b).
 */
public sealed interface HostJudgment permits HostJudgment.AllRows, HostJudgment.Rows, HostJudgment.Unrolled, HostJudgment.TdsEquivalent, HostJudgment.GridPair, HostJudgment.Size,
        HostJudgment.Contains, HostJudgment.Tolerance, HostJudgment.Condition, HostJudgment.Subset,
        HostJudgment.Empty, HostJudgment.Eq, HostJudgment.InstanceOf, HostJudgment.Is, HostJudgment.Decided,
        HostJudgment.SameElements, HostJudgment.Equals, HostJudgment.Json,
        HostJudgment.Raise, HostJudgment.EdgeJudged, HostJudgment.AssertError, HostJudgment.Messaged,
        HostJudgment.Negated {

    /** The static facts of one side's typed argument the equality arms read: the keyed class it declares (null for a
     *  non-class side), its kind class, whether it is Any-stamped, Nil-typed, a map carrier; its type's name for the
     *  census, and the declared type's name its values are judged by. */
    record SideFacts(@Nullable String classFqn, @Nullable KindClass kind, boolean anyStamped, boolean nil,
            boolean mapCarrier, String typeName, String declared) {
    }

    /**
     * The keyed-class facts a pair's equality restricts by (X5: the engine's own relation for keyed classes, non-key
     * fields outside it): each side's declared class's keys, resolved exactly where the walk resolved them once the
     * wire said which class the pair is (the expected side's where the classes agree or it is the narrower, the
     * actual side's where it is the narrower); the subtype relation between the two declared classes (a side declared
     * a supertype takes the other's keys when every value on its wire is of that class); and, where a key slot
     * declares no keyed class, the keys of every keyed class a value in that slot may carry as its own
     * ({@code __type}): the slot's declared class and its subtree -- every class in the model for a slot declared Any
     * -- and, transitively, the same for the slots of those classes' keys; read once at planning. Null keys where a
     * side declares no class.
     */
    record Keys(@Nullable KeyTree e, @Nullable KeyTree a, boolean eSubA, boolean aSubE,
            Map<String, KeyTree> byClass) {
        public Keys {
            byClass = Collections.unmodifiableMap(new LinkedHashMap<>(byClass));
        }
    }

    /** The flat-cells verdict's typed-shape facts: each side a bare {@code TDSRow.values} read, each a wrapped
     *  relation stamp. */
    record FlatFacts(boolean bareRowStampE, boolean bareRowStampA, boolean wrappedRelationStampE,
            boolean wrappedRelationStampA) {
    }

    /** {@code assertTdsEquivalent(one, two, delta[, timeDelta])}. */
    record TdsEquivalent(boolean hasTimeDelta) implements HostJudgment {
    }

    /** The grid pair ({@code assertEquals}/{@code assertNotEquals} over two relation-stamped sides, D3);
     *  {@code sortedOrder} whether the actual side's order view is SORTED (rows compared in order). */
    record GridPair(String name, boolean wantEqual, boolean sortedOrder) implements HostJudgment {
    }

    /** {@code assertSize(coll, n)}: whether the collection is the Result envelope's {@code values}. */
    record Size(boolean envelopeValuesRead) implements HostJudgment {
    }

    /** {@code collection} and {@code value}: the two sides' static facts, an instance's {@code instanceOf} half in the
     *  failure message (2026-11-05, the assert bar: a list of pairs printed {@code instanceOf ?}); {@code keys} the
     *  keyed-class facts membership restricts by, as the equality's ({@link Equals#keys}: upstream's {@code contains}
     *  is its {@code equal}, a keyed class by its keys, any other instance by its identity; the audit of 946d16f2). */
    record Contains(SideFacts collection, SideFacts value, Keys keys) implements HostJudgment {
    }

    record Tolerance() implements HostJudgment {
    }

    /** A quantified assert's VECTOR judgment (the test-is-the-product plan's M10c item 5): the one side is the
     *  predicate vector the database computes over the source's elements; the assert holds when every row is
     *  {@code wantTrue}, else it fails with {@code failure}, decided at planning: the caller's own message as the
     *  program wrote it ({@code AssertKind.MESSAGE}), or with none the condition's ({@code TRUE}, {@code FALSE}) --
     *  a record of the one catalog (item 3, 2026-11-21: until then the default's sentence, planned in the plan's
     *  audience's words). */
    record AllRows(String name, boolean wantTrue, com.legend.error.ErrorRecord failure) implements HostJudgment {
        public AllRows {
            assertsRecord(failure);
        }
    }

    /** A quantified {@code assertEquals} / {@code assertEqWithinTolerance} over a source's ROWS, judged row by row as
     *  the element arm judges a pair ({@code testexec.PureAsserts}: the same decision, the same message, the
     *  first failing row's): the sides are the zip's arms ({@code pairing}: their pairing by position, stopped at the
     *  shorter, zip's own rule) or one relation source ({@code pairing} null: its rows as records by column name); each
     *  argument a row's field, the row itself, or a literal, decided at planning (2026-11-04, the core program: until
     *  then the walk's alone, HostJudge.quantifiedRows). */
    record Rows(String name, boolean tolerance, List<RowArg> args, @Nullable String expectedClass,
            @Nullable String actualClass, @Nullable Pairing pairing) implements HostJudgment {
        public Rows {
            args = List.copyOf(args);
        }
    }

    /** A row assert's argument: the row, one of its fields, or a literal. */
    sealed interface RowArg permits RowArg.Whole, RowArg.Field, RowArg.Literal {
        record Whole() implements RowArg {
        }

        record Field(String name) implements RowArg {
        }

        /** A literal argument: the Java carrier the compiler typed it as ({@code String}, {@code Boolean},
         *  {@code Double}, {@code Long}, {@code Integer}, {@code BigInteger}) and its text, read back to the same value
         *  at the step (a double's {@code Double.toString} reads back exactly). */
        record Literal(String carrier, String text) implements RowArg {
        }
    }

    /** The zip's shape over its arms, left to right: an arm by its index among the sides, or a zip of two. */
    sealed interface Pairing permits Pairing.Arm, Pairing.Zip {
        record Arm(int index) implements Pairing {
        }

        record Zip(Pairing left, Pairing right) implements Pairing {
        }
    }

    /** An UNROLLED quantified assert's judgment (M10c item 5): the elements' planned asserts in order, each judged over
     *  its own slice of the sides (each part's {@code asks}), each counted as the walk counts it (entered, its
     *  family); the statement's one verdict is the last element's, the first failure raising -- exactly the walk's
     *  unroll, which adjudicates each element and reports the statement once. */
    record Unrolled(List<Part> parts) implements HostJudgment {
        public Unrolled {
            parts = List.copyOf(parts);
        }
    }

    /** One element's planned assert inside an unrolled quantifier, or the assert inside an {@code assertError}: its
     *  facts, its judgment, and how many of the step's sides it reads; {@code message}, its caller's message where it
     *  READS -- a side the runner never reads on its own, read through the run's reader only where this part fails
     *  (item 3's S4 step 3, the user's decision 4: upstream evaluates an element's message only where that element
     *  fails), shaped by {@code messageShape}. */
    record Part(Assertion assertion, HostJudgment judgment, int asks, TestPlan.@Nullable Side message,
            @Nullable SideShape messageShape) {
        public Part {
            if ((message == null) != (messageShape == null)) {
                throw new IllegalArgumentException("a part's message and its shape come together");
            }
        }

        /** A part whose caller's message, if any, is one of its asks. */
        public Part(Assertion assertion, HostJudgment judgment, int asks) {
            this(assertion, judgment, asks, null, null);
        }
    }

    /** {@code assert(cond)} / {@code assertFalse(cond)} on the identity lane. */
    record Condition(String name, boolean wantTrue) implements HostJudgment {
    }

    /** The forAll-contains subset fold of a condition. */
    record Subset(String name, boolean wantTrue) implements HostJudgment {
    }

    record Empty(boolean wantEmpty) implements HostJudgment {
    }

    /** {@code assertEq}: the identity rule over primitives (a class pair is the loud wall, at judging). */
    record Eq(SideFacts e, SideFacts a, Keys keys) implements HostJudgment {
    }

    /** {@code assertInstanceOf(v, type)}: the type's name and the classes it accepts -- itself and its subtree,
     *  the model's subtype relation read at planning; a null name where the type argument is no reference (the
     *  judgment declines the side it read: the walk's generic path); {@code valueClass} the value's static class, the
     *  class of an instance whose data names none (a layout of one class: the audit of 946d16f2), null for any other. */
    record InstanceOf(@Nullable String typeName, java.util.Set<String> acceptedTypes, @Nullable String valueClass)
            implements HostJudgment {
        public InstanceOf {
            acceptedTypes = Collections.unmodifiableSet(new java.util.LinkedHashSet<>(acceptedTypes));
        }
    }

    /** {@code assertIs} over two tracked elements: the identity condition's one boolean side. */
    record Is(String name) implements HostJudgment {
    }

    /** A verdict decided at planning with no side (two type identities, the same let-bound instance): its failure a
     *  record of the one catalog where it does not hold (item 3, 2026-11-21: until then its sentence). */
    record Decided(boolean held, com.legend.error.@Nullable ErrorRecord failure) implements HostJudgment {
        public Decided {
            if (held != (failure == null)) {
                throw new IllegalArgumentException("a decided verdict carries its failure exactly where it fails");
            }
            if (failure != null) {
                assertsRecord(failure);
            }
        }
    }

    record SameElements(SideFacts e, SideFacts a, boolean gridPair, Keys keys) implements HostJudgment {
    }

    // (incidental, the actual side's order SQL arrival order compared as a multiset: deleted 2026-11-24, B3 step 4 --
    // an assertEquals of a side with no defined order is refused by the product's planner (OrderedAsserts) and made
    // an explicit assertSameElements at the compatibility door, compat.UpstreamTestBodies.rowsOrderFree)
    record Equals(String name, boolean wantEqual, boolean gridPair, SideFacts e, SideFacts a,
            Keys keys, FlatFacts flat) implements HostJudgment {
    }

    /** {@code assertJsonStringsEqual(golden, actual)}: whether the actual root's order is incidental. */
    record Json(boolean incidentalRoot) implements HostJudgment {
    }

    /** {@code j} with its wrapper taken off ({@link Messaged}: a caller's message, which does not change what the
     *  judgment IS): the judgment the planners ask about -- a planned raise, an engine-text arm, an unrolled
     *  quantifier. (2026-11-04: the wrappers hid those from the gate: 61 DuckDB corpus bodies. The run's mode is no
     *  wrapper: a Float's tolerance and a Decimal's scale are the two-form kinds', the style's and the run hook's.) */
    static HostJudgment core(HostJudgment j) {
        HostJudgment c = j;
        while (c instanceof Messaged m) {
            c = m.inner();
        }
        return c;
    }

    /** A caller's failure message (the asserts-as-plan-nodes program, step 2, 2026-11-04;
     *  {@code compiler.spec.AssertMessages}): {@code inner} judges the first {@code innerSides} sides, the family's
     *  check over the base overload; the side after them is the message, a String the plan read -- a failure of
     *  {@code inner} raises its text, as upstream's {@code assert(condition, | message)} does. {@code unplanned}: the
     *  message is no side -- computing it raises an error upstream raises at run, found while planning, and that
     *  error is raised in place of the assert's failure where {@code inner} fails, and only there: upstream evaluates
     *  the message only where the assert fails (2026-11-04, the assert bar). A record, never a sentence (item 3,
     *  2026-11-21, the user's ruling: the message lazy, its error the outcome; until then lite's sentence around the
     *  error's, {@code AssertMessages.unevaluated}). */
    record Messaged(HostJudgment inner, int innerSides, @Nullable Failure unplanned) implements HostJudgment {
        /** The message a side the plan reads. */
        public Messaged(HostJudgment inner, int innerSides) {
            this(inner, innerSides, null);
        }
    }

    /** A DEFAULT-MESSAGE assert (#28, the orchestrator's go of 2026-11-17: {@code assertNotEq}, {@code assertIsNot},
     *  {@code assertNotContains}, {@code assertNotSize}): its positive family's judgment over the same sides,
     *  negated -- it holds where {@code inner} fails, and fails where {@code inner} holds, worded as {@code kind}
     *  ({@code NOT_EQ}, {@code IS_NOT}, {@code NOT_CONTAINS}, {@code NOT_SIZE}) by the run's rules: lite's sentence,
     *  or legend-pure's words. */
    record Negated(HostJudgment inner, String kind) implements HostJudgment {
    }

    /** A planned RAISE at the assert's turn (R14): the planning raised {@code failure} inside the arm or before it --
     *  data (the plan-as-data design's 2.4), raised as its class with its message at the turn. */
    record Raise(Failure failure) implements HostJudgment {
    }

    /** {@code assertError(f, expected[, line, column])} (the walker-deletion program, 2026-11-03): an ordinary verdict
     *  whose answer is an error -- its function's whole body is the step's sub-plan (ruling N3): each let that does
     *  work and the last statement are the step's sides, read in the body's order, and the first error reading them
     *  raises is judged at the step by the arm's own rule ({@code com.legend.testexec.AssertErrorRuns.judge}), counted and reported as
     *  any assert is; {@code caught} the error {@code f} raised while it was PLANNED (a deferred guard's, as the walk's arm
     *  catches it where its lowering is the evaluation), else null. A side that raises nothing fails the assert: "No
     *  error was thrown". */
    record AssertError(String expected, @Nullable Long line, @Nullable Long column, @Nullable Failure caught,
            @Nullable Part inner) implements HostJudgment {
        /** What {@code assertError}'s function hands its matcher where it raised nothing: legend-pure's native throws
         *  this message and catches it (interpreted {@code AssertError.java:62}, compiled {@code CoreGen.java:350},
         *  matched by {@code assertError.pure:74}), so an assertError that expects it passes. Pure's semantics, the text
         *  the matcher reads, not a word (item 3's S8; Q-B, the user's ruling of 2026-11-22, "Q-S8 okay"). */
        private static final String UNRAISED = "No error was thrown";

        /** Whether {@code message} is {@link #UNRAISED}: read through here, never as a constant another class inlines
         *  into its own pool (CompatConstantPoolTest). */
        public static boolean expectsUnraised(String message) {
            return UNRAISED.equals(message);
        }

        /** f's body a value: the error a side raises is the answer. */
        public AssertError(String expected, @Nullable Long line, @Nullable Long column, @Nullable Failure caught) {
            this(expected, line, column, caught, null);
        }
    }

    /** A comparison the COMPATIBILITY EDGE judges (census C3, 2026-11-17, the orchestrator's ruling: its facts the
     *  edge's own record, opaque here, {@code judgment}, written by the edge's codec under its own tag): its two sides
     *  are the step's; its APPEAL named by its number in the body ({@code appeal}): the plan's record by verdict, heard
     *  at the step and decided after the run (step 8b, 2.7); the statement origin a side the step runs is read under
     *  ({@code sideOrigin}: an exec origin's name, or null); whether its answer is counted on the census's routed line
     *  ({@code counted}). The product runs none: its run refuses it by name ({@code NoEdgeRun}). */
    record EdgeJudged(Extension judgment, int appeal, @Nullable String sideOrigin, boolean counted,
            java.util.List<TestPlan.Side> demand, java.util.List<DemandRead> reads,
            com.legend.executionplan.ExecutionPlan.@Nullable Target on) implements HostJudgment {
        // SPIKE D (2026-12-03, throwaway): {@code demand}, the sides the edge's judgment may read AT ITS STEP, on
        // demand, through the run's own reader (as a verdict's caller's message is read): declared by the verdict's
        // step (TestPlan.statements), never read by the runner on its own
        // SPIKE E (2026-12-04, throwaway): {@code reads}, for an assert a door handed its edge (TypedJudgedAtEdge),
        // each of the node's demand sides as the planner planned it -- its index in {@code demand} and its shape, or
        // the failure its planning raised; {@code on}, the target the demand reads. The planner's facts about sides it
        // plans for any assert, handed over; the edge's record is {@code judgment}, made at the door
        public EdgeJudged {
            demand = java.util.List.copyOf(demand);
            reads = java.util.List.copyOf(reads);
        }

        /** An edge-judged comparison planned by the edge's own arm: no node's reads. */
        public EdgeJudged(Extension judgment, int appeal, @Nullable String sideOrigin, boolean counted,
                java.util.List<TestPlan.Side> demand) {
            this(judgment, appeal, sideOrigin, counted, demand, java.util.List.of(), null);
        }

        /** An edge-judged comparison that reads no side on demand. */
        public EdgeJudged(Extension judgment, int appeal, @Nullable String sideOrigin, boolean counted) {
            this(judgment, appeal, sideOrigin, counted, java.util.List.of());
        }
    }

    /** SPIKE E: one carried side of a door's edge-judged assert as the planner planned it: its index among the verdict's
     *  sides (E2: the rows are ordinary sides, read always; until then among the judgment's {@code demand}, with its
     *  shape); or the failure its planning raised, on the closed list ({@code failure}) or off it
     *  (its class's simple name and its message); or none (the side was not planned: the compared sides were one
     *  constant). */
    record DemandRead(@Nullable Integer demand, com.legend.testexecutionplan.@Nullable SideShape shape,
            @Nullable Failure failure, @Nullable String unlistedClass, @Nullable String unlistedMessage) {
    }

    /** A planned assert failure's record is an assert's code: refused by name as the plan is made or read, never first
     *  where the assert fails (the S2+S3 audit's LOW, 2026-11-21). */
    private static void assertsRecord(com.legend.error.ErrorRecord failure) {
        if (!(failure.code() instanceof com.legend.error.AssertKind)) {
            throw new IllegalArgumentException("a planned assert failure's record is an assert's code: "
                    + failure.code().qualified());
        }
    }
}
