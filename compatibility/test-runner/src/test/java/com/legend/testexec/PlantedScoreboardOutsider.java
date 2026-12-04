// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;

import com.legend.testplan.PlantedScoreboardSeam;

/** PLANTED (OneSeamScoreboardTest's bites, 2026-12-04): the test runner reaching the planted seam from outside its
 *  place -- a second call into the hook (M2), two ways into its point (M3), and the edge-only type tested by an
 *  instanceof and a pattern switch (M7). */
public final class PlantedScoreboardOutsider {

    private PlantedScoreboardOutsider() {
    }

    /** M2: a call into the hook from outside its place; M3: a way into the place. */
    static void once(PlantedScoreboardSeam.Hook hook) {
        hook.act();
        PlantedScoreboardSeam.Step.step(hook);
    }

    /** M2: a static wrapper's caller, its wrapper's wrapper's caller, an instance wrapper's caller, a call through the
     *  hook's sub-interface (reaching the product's decorator by dispatch), a method reference to the hook, and the product's concrete writer called twice: once its
     *  overridden method, once a method the edge does not override. */
    static Object through(PlantedScoreboardSeam.Hook hook, PlantedScoreboardSeam.SubHook sub,
            PlantedScoreboardSeam.Writer writer) {
        boolean a = PlantedScoreboardSeam.Gate.isTheEdges(hook);
        boolean b = com.legend.testplan.PlantedScoreboardGate.isTheEdges(hook);
        new PlantedScoreboardSeam.Holder(hook).act();
        sub.act();
        Runnable later = hook::act;
        return a + " " + b + " " + later + writer.raw("y") + writer.render();
    }

    /** M7: the hook's class tested, the product's named object compared by identity, and a standalone cast of the
     *  edge-only type. */
    static Object identity(PlantedScoreboardSeam.Hook hook, Object answer) {
        if (hook.getClass() != PlantedScoreboardSeam.Product.class || hook == PlantedScoreboardSeam.NONE) {
            return ((PlantedScoreboardSeam.EdgeOnly) answer).toString();
        }
        return null;
    }

    /** M6: the product handing the planted flag door a value of its own (so the door is no edge's alone). */
    static void flags() {
        PlantedScoreboardSeam.FlagDoor.take(false, PlantedScoreboardSeam.FlagDoor.Mode.LITE);
    }

    /** M3: a way into the place through its constructor. */
    static Object make(PlantedScoreboardSeam.Hook hook) {
        return new PlantedScoreboardSeam.Step(hook);
    }

    /** M2: a caller of a caller of a wrapper that answers nothing: NOT counted, the chain ends before it. */
    static void stop(PlantedScoreboardSeam.Hook hook) {
        com.legend.testplan.PlantedScoreboardGate.relay(hook);
    }

    /** M3: a second way into the place. */
    static void again(PlantedScoreboardSeam.Hook hook) {
        PlantedScoreboardSeam.Step.step(hook);
    }

    /** M7: an instanceof of the edge-only variant, and a pattern switch labelled by the edge-only type. */
    static String read(Object answer) {
        if (answer instanceof PlantedScoreboardSeam.EdgeOnly.Made made) {
            return made.text();
        }
        return switch (answer) {
            case PlantedScoreboardSeam.EdgeOnly e -> "the edge's";
            default -> "the product's";
        };
    }
}
