// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;


/**
 * THE NATIVE-CALL STAMP GUARD OVER THE WHOLE SYSTEM (step 9's S6, count 8, 2026-11-30): the core's {@link NativeCallStampGuardTest} reads the core alone
 * (its target declares the core's sources and jars), and its rows that named a class or file of the test runner or of
 * compatibility moved here with their dated notes -- a path move, no row re-valued. This subclass adds them and
 * inherits every check, run by compatibility's guard target over the system's sources (the core's, the test runner's
 * and compatibility's), so nothing is read less than before the move.
 */
class SystemNativeCallStampGuardTest extends NativeCallStampGuardTest {

    /** Compatibility's rows of the core's {@code NEW_CALLS} ({@value #MOVED}). */
    private static final java.util.Map<String, Integer> NEW_CALLS = java.util.Map.ofEntries(
            java.util.Map.entry("compat/EngineSubstitutes.java", 1));

    private static final String MOVED = "moved from the core's NativeCallStampGuardTest by step 9's S6, count 8, 2026-11-30: a path move";

    @Override
    java.util.Map<String, Integer> newCalls() {
        java.util.Map<String, Integer> all = new java.util.HashMap<>(super.newCalls());
        all.putAll(NEW_CALLS);
        return all;
    }
}
