// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

/** PLANTED (OneSeamScoreboardTest's bites, the one-edition program's build 5, 2026-12-04): a seam outside the edge with
 *  everything the scoreboard must see when the edge reaches through it. Never on a main classpath. */
public final class PlantedScoreboardSeam {

    private PlantedScoreboardSeam() {
    }

    /** A hook the edge implements, with a "what am I" method (M1, M4). */
    public interface Hook {

        /** The planted flag. */
        boolean isTheEdges();

        /** The planted behaviour. */
        void act();
    }

    /** The hook's place, a POINT: its one method calls the hook (M2's call at the place; M3's ways in). */
    public static final class Step {

        private Step() {
        }

        public static void step(Hook hook) {
            hook.act();
        }
    }

    /** A function door (M5): a method, a field and a record component typed as a JDK function. */
    public static final class FunctionDoor {

        /** A field the edge fills. */
        public java.util.function.Supplier<String> supplier;

        public static String take(java.util.function.UnaryOperator<String> f) {
            return f.apply("x");
        }

        /** A record whose component the edge fills. */
        public record Carried(Runnable action) {
        }
    }

    /** A flag door (M6): a method with a boolean and an enumeration parameter, and a record with a Boolean component. */
    public static final class FlagDoor {

        private FlagDoor() {
        }

        /** The enumeration a door hands over. */
        public enum Mode { LITE, ENGINE }

        public static void take(boolean asEngine, Mode mode) {
        }

        /** A record whose component the edge sets. */
        public record Carried(Boolean flag) {
        }
    }

    /** A type the edge alone makes (M7): its one variant is made by the planted edge class alone. */
    public sealed interface EdgeOnly permits EdgeOnly.Made {

        /** The variant. */
        record Made(String text) implements EdgeOnly {
        }
    }
}
