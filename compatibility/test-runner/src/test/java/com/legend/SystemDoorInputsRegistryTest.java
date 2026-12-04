// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * THE DOOR'S INPUTS OVER THE WHOLE SYSTEM (the one-edition program's L1, 2026-12-02): the core's
 * {@link DoorInputsRegistryTest} reads the core's and its edge's jars; this subclass runs in compatibility's guard
 * target, whose jars are every module's, and adds the test runner's and compatibility's doors. It inherits every check.
 */
class SystemDoorInputsRegistryTest extends DoorInputsRegistryTest {

    /** The test runner's and compatibility's doors of each input, measured 2026-12-02 (L1). */
    private static final Map<String, Set<String>> SYSTEM_DOORS = Map.of();

    @Override
    protected Map<String, Set<String>> doors() {
        Map<String, Set<String>> all = new TreeMap<>();
        super.doors().forEach((k, v) -> all.put(k, new TreeSet<>(v)));
        SYSTEM_DOORS.forEach((k, v) -> all.computeIfAbsent(k, x -> new TreeSet<>()).addAll(v));
        return all;
    }
}
