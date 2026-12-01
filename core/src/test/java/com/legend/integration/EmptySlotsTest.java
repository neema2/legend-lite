// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

import com.legend.database.PlanStyle;
import com.legend.testbackend.StorelessRuntime;
import com.legend.testbackend.TestBackend;
import com.legend.testing.LaneFloor;
import com.legend.testing.Lean;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * AN EMPTY SLOT IS NO ELEMENT (step 8's round 2, item 4, 2026-12-01): a map whose function answers nothing for an
 * element leaves no element in the Pure list. Lowered, such a list carries a NULL slot there
 * ({@code CollectionLanes.buildsEmptySlots}); a join and a cut read the list with those slots dropped, through a sort, a
 * reverse, a deduplication, a cut or a concatenation. Until then {@code take(2)} counted the slot on every door
 * ({@code a} where Pure answers {@code a,c}), and every compatibility door's {@code makeString} wrote legend-engine's
 * word for an empty TDS CELL, {@code TDSNull}, for it. A TDS cell that is empty keeps that word at the doors.
 */
@org.junit.jupiter.api.extension.ExtendWith(LaneFloor.class)
class EmptySlotsTest {

    private static final String SLOTS = "['a', 'b', 'c']->map(s | if($s == 'b', |[], |$s))";

    private static final PlanStyle[] DOORS = {com.legend.edge.PureText.UPSTREAM, com.legend.edge.PureText.PURE_V1,
            com.legend.edge.PureText.ENGINE_PCT};

    @Test
    void aJoinAndACutReadNoEmptySlot_onEveryDoor() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        String[][] cases = {
                {SLOTS + "->makeString(',')", "a,c"},
                {SLOTS + "->makeString('[', ',', ']')", "[a,c]"},
                {SLOTS + "->sort()->makeString(',')", "a,c"},
                {SLOTS + "->reverse()->makeString(',')", "c,a"},
                {SLOTS + "->removeDuplicates()->makeString(',')", "a,c"},
                {SLOTS + "->concatenate(['d'])->makeString(',')", "a,c,d"},
                {SLOTS + "->take(2)->makeString(',')", "a,c"},
                {SLOTS + "->drop(1)->makeString(',')", "c"},
                {SLOTS + "->slice(0, 2)->makeString(',')", "a,c"},
                {"[1, 2, 3]->map(i | if($i == 2, |[], |$i))->makeString(',')", "1,3"},
                // through a cast, a sortBy, a limit, a distinct, a concatenation with the slots on the right (the
                // round-2 audit, S4 and its missing tests)
                {SLOTS + "->reverse()->cast(@String)->take(2)->makeString(',')", "c,a"},
                {SLOTS + "->sortBy(s | $s)->makeString(',')", "a,c"},
                {SLOTS + "->limit(2)->makeString(',')", "a,c"},
                {SLOTS + "->distinct()->makeString(',')", "a,c"},
                {"['d']->concatenate(" + SLOTS + ")->makeString(',')", "d,a,c"},
                // a map over such a list, and its emptiness
                {SLOTS + "->sort()->map(s | $s + '!')->makeString(',')", "a!,c!"},
                {"['b']->map(s | if($s == 'b', |[], |$s))->sort()->isEmpty()->toString()", "true"},
        };
        try (Connection c = backend.open()) {
            for (String[] k : cases) {
                assertEquals(k[1], one(Lean.run(model, "|" + k[0], StorelessRuntime.RUNTIME, c)),
                        backend.name() + " lite: " + k[0]);
            }
        }
        for (PlanStyle door : DOORS) {
            for (String[] k : cases) {
                assertEquals(k[1], one(Lean.runInStyle(model, "|" + k[0], StorelessRuntime.RUNTIME, backend, door)),
                        backend.name() + " " + door + ": " + k[0]);
            }
        }
    }

    @Test
    void anEmptyTdsCellKeepsTdsNullAtTheDoors() throws Exception {
        TestBackend backend = LaneFloor.backend();
        String model = backend.withStorelessRuntime("");
        String rows = "#TDS\nx:Integer, y:String\n1, a\n2, null\n#";
        String query = "|" + rows + "->extend(~t: r|$r.values->makeString(','))->select(~t)";
        for (PlanStyle door : DOORS) {
            assertEquals(List.of("1,a", "2,TDSNull"), column(Lean.runInStyle(model, query, StorelessRuntime.RUNTIME,
                    backend, door)), backend.name() + " " + door);
        }
    }

    private static String one(Lean.Result r) {
        return String.valueOf(r.rows().get(0).get(0));
    }

    private static List<String> column(Lean.Result r) {
        List<String> out = new ArrayList<>();
        for (List<Object> row : r.rows()) {
            out.add(String.valueOf(row.get(0)));
        }
        return out;
    }
}
