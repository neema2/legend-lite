// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import com.legend.base.Nullable;
import com.legend.executionplan.ExecutionPlan;

import java.util.List;
import java.util.Objects;

/**
 * HOW A SIDE'S ROWS ARE SHAPED ONCE READ, AS THE PLAN CARRIES IT (docs/PLAN_AS_DATA_2026_11_07.md 2.3, the design's
 * step 4, 2026-11-08): the facts the host judge's shaping reads, decided at planning from the side's declared type --
 * replacing the planned side's compiler types, its wrapped side and the constant's pre-answered value.
 *
 * @param kind             the five forms a side's rows are shaped as
 * @param typeName         the side's declared type, in the plan's spelling
 * @param columns          a grid's declared columns (a TABULAR side's, empty for a raw grid read by its reported
 *                         columns; a KEYED side's fixed columns); empty for the other kinds
 * @param templates        a KEYED side's per-key aggregate templates: a column whose name ends with the pivot separator
 *                         and a template's name takes that template's type; empty for the other kinds
 * @param oneCarrier       the side is ONE carrier in the engine's {@code Result.values} (a relation's or a TDS's type)
 * @param scalar           a VALUES side shaped as one value (else a collection); a CONSTANT side's value one value
 * @param lower            a VALUES side's declared lower bound
 * @param multiplicity     a VALUES side's declared multiplicity, as the compiler spells it in its messages
 * @param tdsNullRoot      a VALUES side whose type is the TDS null cell's class
 * @param nullableRoot     a VALUES side whose type admits a null element (Any, a variant, the TDS null class)
 * @param listCarrier      a VALUES side whose type is a list carrier (a List instance holds its list as one value)
 *                         (its refusal of no rows under a required bound is the run's record, worded by each audience
 *                         after the run: stage B's B1, 2026-11-20, errors as records; until then {@code sizeWords}, worded at planning)
 * @param printed          the side is one a compatibility door took a print off (AGENTS.md, "the print rule",
 *                         2026-11-28): what the print answers and the edge's own note of it ({@link Print}); the run
 *                         hands the side's rows and the note to its edge before the rows are shaped, and the side
 *                         the judge is handed is of the type the print answers. Null for every other side, and
 *                         always under lite's own rules
 */
public record SideShape(Kind kind, String typeName, List<Column> columns, List<Column> templates, boolean oneCarrier,
        boolean scalar, long lower, String multiplicity, boolean tdsNullRoot, boolean nullableRoot,
        boolean listCarrier, @Nullable Print printed) {

    /** A side that is no print. */
    public SideShape(Kind kind, String typeName, List<Column> columns, List<Column> templates, boolean oneCarrier,
            boolean scalar, long lower, String multiplicity, boolean tdsNullRoot, boolean nullableRoot,
            boolean listCarrier) {
        this(kind, typeName, columns, templates, oneCarrier, scalar, lower, multiplicity, tdsNullRoot, nullableRoot,
                listCarrier, null);
    }

    public SideShape {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(typeName, "typeName");
        Objects.requireNonNull(multiplicity, "multiplicity");
        columns = List.copyOf(columns);
        templates = List.copyOf(templates);
    }

    /** A print a door took off a side: what it answers -- the door's marker function says, one per answer
     *  ({@code builtin.NativeFn.DoorsPrint}) -- and the edge's own note of which print it was, a code and the literal
     *  arguments of the string functions the program wrote after it, made and read by the edge alone
     *  ({@code edge.PrintedSides}). Typed both ways (the user, 2026-11-29: "at least make it all strongly typed both
     *  ways in and out"): the plan states the answer's type, and the run asks its edge for exactly that
     *  ({@code testexec.EdgeHearing}'s four members). */
    public record Print(Answers answers, String note) {
        public Print {
            Objects.requireNonNull(answers, "answers");
            Objects.requireNonNull(note, "note");
        }

        /** What a printed side answers: the text, the text's lines or pieces, or the Integer or Boolean the string
         *  functions after the print answer. */
        public enum Answers { TEXT, LINES, INTEGER, BOOLEAN }
    }

    /** The five forms a side's rows are shaped as. */
    public enum Kind { CONSTANT, GRAPH, TABULAR, KEYED, VALUES }

    /** A declared column: its name, its type in the plan's spelling, its multiplicity where the type declares one. */
    public record Column(String name, String type, ExecutionPlan.@Nullable Multiplicity multiplicity) {
        public Column {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(type, "type");
        }
    }
}
