// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import com.legend.base.Nullable;
import com.legend.executionplan.ExecutionPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * WHAT A PRINTED SIDE ANSWERS, TYPED (AGENTS.md, "the print rule"; the one-seam program's build C, 2026-12-04): the
 * edge prints a side a door took a print off ({@link TestPlan.Side.Printed}) from its operand's typed rows and answers
 * one of these -- the text, its lines (or the pieces a final {@code split} cuts it into), or the Integer or the Boolean
 * the string functions after the print answer -- which the plan states for the side ({@link TestPlan.Side.Printed.Answers}).
 * Typed in and out (the user, 2026-11-29, of this answer's hook: "make it all strongly typed both ways in and out").
 * Each variant gives its own value rows, one column named {@code value} of its type, so the run hands the side's rows
 * to the edge once and takes this back with no switch of its own, and the edge makes no column facts. A one-value
 * answer that is null is the print of an operand that holds no value: the side is then empty where one value is
 * declared, and the host judge answers it as it answers any.
 */
public sealed interface PrintedAnswer
        permits PrintedAnswer.Text, PrintedAnswer.Lines, PrintedAnswer.IntegerValue, PrintedAnswer.BooleanValue {

    /** The side's one column, {@code value}, of this answer's type. */
    List<ExecutionPlan.Column> columns();

    /** The side's rows: one cell each. */
    List<List<Object>> rows();

    /** The side's text, or null where the printed operand held no value. */
    record Text(@Nullable String text) implements PrintedAnswer {
        @Override
        public List<ExecutionPlan.Column> columns() {
            return one("String");
        }

        @Override
        public List<List<Object>> rows() {
            return cell(text);
        }
    }

    /** The side's text as its lines, or the pieces a final {@code split} cuts it into. */
    record Lines(List<String> lines) implements PrintedAnswer {
        public Lines {
            lines = List.copyOf(lines);
        }

        @Override
        public List<ExecutionPlan.Column> columns() {
            return List.of(new ExecutionPlan.Column("value", "String", new ExecutionPlan.Multiplicity(0, null), null,
                    null, null));
        }

        @Override
        public List<List<Object>> rows() {
            List<List<Object>> out = new ArrayList<>(lines.size());
            for (String line : lines) {
                out.add(List.of(line));
            }
            return out;
        }
    }

    /** The Integer the string functions after the print answer (a length, an index), or null where the printed
     *  operand held no value. */
    record IntegerValue(@Nullable Long value) implements PrintedAnswer {
        @Override
        public List<ExecutionPlan.Column> columns() {
            return one("Integer");
        }

        @Override
        public List<List<Object>> rows() {
            return cell(value);
        }
    }

    /** The Boolean the string functions after the print answer, or null where the printed operand held no value. */
    record BooleanValue(@Nullable Boolean value) implements PrintedAnswer {
        @Override
        public List<ExecutionPlan.Column> columns() {
            return one("Boolean");
        }

        @Override
        public List<List<Object>> rows() {
            return cell(value);
        }
    }

    /** One value's column of {@code type}. */
    private static List<ExecutionPlan.Column> one(String type) {
        return List.of(new ExecutionPlan.Column("value", Objects.requireNonNull(type, "type"),
                new ExecutionPlan.Multiplicity(1, Integer.valueOf(1)), null, null, null));
    }

    /** One value's rows: none where it is null. */
    private static List<List<Object>> cell(@Nullable Object value) {
        return value == null ? List.of() : List.of(List.of(value));
    }
}
