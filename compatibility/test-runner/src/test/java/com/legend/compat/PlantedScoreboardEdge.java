// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.testplan.PlantedScoreboardSeam;

/** PLANTED (OneSeamScoreboardTest's bites, 2026-12-04): the edge's side of the planted seam -- it implements the hook,
 *  fills the function doors, hands the flags over and makes the edge-only type. */
public final class PlantedScoreboardEdge implements PlantedScoreboardSeam.Hook {

    @Override
    public boolean isTheEdges() {
        return true;
    }

    @Override
    public void act() {
    }

    /** M5: a method's function parameter, a field and a record component, each filled by the edge. */
    static Object fill(PlantedScoreboardSeam.FunctionDoor door) {
        PlantedScoreboardSeam.FunctionDoor.take(s -> s + "!");
        door.supplier = () -> "the edge's";
        return new PlantedScoreboardSeam.FunctionDoor.Carried(() -> { });
    }

    /** M6: a boolean and an enumeration handed over, and a record's Boolean component set. */
    static Object hand() {
        PlantedScoreboardSeam.FlagDoor.take(true, PlantedScoreboardSeam.FlagDoor.Mode.ENGINE);
        return new PlantedScoreboardSeam.FlagDoor.Carried(Boolean.TRUE);
    }

    /** M3: the edge's own way into the planted place. */
    void enter() {
        PlantedScoreboardSeam.Step.step(this);
    }

    /** M6: the edition handed over with a flag beside it. */
    static void typed() {
        PlantedScoreboardSeam.FlagDoor.typed(com.legend.compiler.spec.edition.Edition.values()[0], true);
    }

    /** M1: the edge's subclass of the product's concrete writer, overriding one method. */
    public static final class Writer extends PlantedScoreboardSeam.Writer {

        @Override
        public String raw(String s) {
            return "the edge's " + s;
        }
    }

    /** M7: the edge-only type, made here alone. */
    static Object make() {
        return new PlantedScoreboardSeam.EdgeOnly.Made("the edge's");
    }
}
