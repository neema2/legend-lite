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

    /** A sub-interface of the hook, named by no edge class: a call through its static type is a call into the hook
     *  (M2, the audit's F2 and F10). */
    public interface SubHook extends Hook {
    }

    /** The product's own do-nothing object of the hook, chosen by name (the audit's F11). */
    public static final Hook NONE = new Product();

    /** The product's implementation of the hook. */
    public static final class Product implements Hook {

        @Override
        public boolean isTheEdges() {
            return false;
        }

        @Override
        public void act() {
        }
    }

    /** A STATIC wrapper that hands on the hook's answer (a forwarder), its public method reaching the hook through a
     *  private helper: the helper's caller in the class is the class's own code, so the public method's callers count
     *  (M2's fixed point within a class, the audit's F8). */
    public static final class Gate {

        private Gate() {
        }

        public static boolean isTheEdges(Hook hook) {
            return answer(hook);
        }

        private static boolean answer(Hook hook) {
            return hook.isTheEdges();
        }
    }

    /** A product implementation of the hook's sub-interface that forwards to a held hook: a decorator. A call written
     *  on the sub-interface reaches its method BY DISPATCH (M2, the audit's F21). */
    public static final class Relay implements SubHook {

        private final Hook inner;

        public Relay(Hook inner) {
            this.inner = inner;
        }

        @Override
        public boolean isTheEdges() {
            return inner.isTheEdges();
        }

        @Override
        public void act() {
            inner.act();
        }
    }

    /** An INSTANCE wrapper: it holds the hook and acts through it (M2). */
    public static final class Holder {

        private final Hook hook;

        public Holder(Hook hook) {
            this.hook = hook;
        }

        public void act() {
            hook.act();
        }
    }

    /** A CONCRETE writer the edge subclasses, overriding one method (M1's concrete-superclass path; M2's method level:
     *  the hook is the method the edge overrides, {@code raw}, and the capability question it never overrides,
     *  {@code quick}, is no flag at the method level). */
    public static class Writer {

        public String raw(String s) {
            return s;
        }

        public String render() {
            return raw("x");
        }

        public boolean quick() {
            return true;
        }
    }

    /** The hook's place, a POINT: its method and its constructor call the hook (M2's calls at the place; M3's ways
     *  in, a constructor's call among them). */
    public static final class Step {

        /** A way in through a constructor (M3): the place made, the hook called. */
        public Step(Hook hook) {
            hook.act();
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

        /** A door with the code's edition AND a flag beside it (M6's per-parameter check). */
        public static void typed(com.legend.compiler.spec.edition.Edition edition, boolean asEngine) {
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
