// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * The index answers exactly what building {@code pkg + "::" + name} and asking the set answers (the resolver's tiers
 * before 2026-12-11): every lookup of an indexed universe, a probed one and a mix, over awkward names (colons at the
 * separator, a qualified name, a package ending in a colon, a name in two layers), against that naive answer.
 */
class NameUniverseTest {

    private static final List<String> PACKAGES = List.of(
            "meta::pure::functions::collection", "meta::pure::functions::relation", "meta::pure::metamodel::type",
            "my::app", "my::app::model", "a", "a:", "", "my", CoreImports.SEQUENCE.get(0),
            CoreImports.SEQUENCE.get(CoreImports.SEQUENCE.size() - 1));
    private static final List<String> NAMES = List.of(
            "map", "filter", "Person", "x", ":x", "::x", "x:", "b::x", "app::x", "", ":", "Integer");

    /** The resolver's tiers as they were: one built candidate per package, asked of the set. */
    private static List<String> naiveSpelled(Set<String> set, List<String> pkgs, String name) {
        List<String> out = new ArrayList<>();
        for (String pkg : pkgs) {
            String c = pkg + "::" + name;
            if (set.contains(c) && !out.contains(c)) {
                out.add(c);
            }
        }
        return out;
    }

    private static Set<String> members(long seed) {
        Random r = new Random(seed);
        Set<String> out = new LinkedHashSet<>();
        for (String pkg : PACKAGES) {
            for (String name : NAMES) {
                if (r.nextInt(3) == 0) {
                    out.add(pkg + "::" + name);
                }
            }
        }
        // names with no package, and names some package spelling could never reach
        out.add("map");
        out.add("Person");
        out.add("a:::x");
        return out;
    }

    private static void sameAsNaive(NameUniverse u, Set<String> all) {
        List<String> wildcards = List.of("my::app", "a:", "meta::pure::functions::relation", "my::app");
        for (String name : NAMES) {
            for (String pkg : PACKAGES) {
                String naive = all.contains(pkg + "::" + name) ? pkg + "::" + name : null;
                assertEquals(naive, u.spelled(pkg, name), pkg + " / " + name);
            }
            List<String> out = new ArrayList<>();
            u.addSpelled(out, wildcards, name);
            assertEquals(naiveSpelled(all, wildcards, name), out, "wildcards / " + name);
            List<String> naiveCore = naiveSpelled(all, CoreImports.SEQUENCE, name);
            List<String> core = new ArrayList<>();
            u.addCore(core, name);
            assertEquals(naiveCore, core, "core / " + name);
            assertEquals(naiveCore.isEmpty() ? null : naiveCore.get(0), u.firstCore(name), "first core / " + name);
            List<String> naiveAll = naiveSpelled(all, PACKAGES, name);
            assertEquals(naiveAll.isEmpty() ? null : naiveAll.get(0), u.firstSpelled(PACKAGES, name),
                    "first / " + name);
            // what out already holds is not added twice
            List<String> held = new ArrayList<>(naiveCore);
            u.addCore(held, name);
            assertEquals(naiveCore, held, "core again / " + name);
        }
        for (String m : all) {
            assertTrue(u.contains(m), m);
        }
        assertFalse(u.contains("no::such::name"));
        assertEquals(all, Set.copyOf(u));
    }

    @Test
    void anIndexedUniverseAnswersAsTheNaiveProbe() {
        for (long seed = 0; seed < 20; seed++) {
            Set<String> all = members(seed);
            sameAsNaive(NameUniverse.indexed(all), all);
        }
    }

    @Test
    void aProbedAndAMixedUniverseAnswerAsTheNaiveProbe() {
        for (long seed = 0; seed < 20; seed++) {
            Set<String> left = members(seed);
            Set<String> right = members(seed + 100);
            Set<String> all = new LinkedHashSet<>(left);
            all.addAll(right);
            sameAsNaive(NameUniverse.of(all), all);
            sameAsNaive(NameUniverse.union(NameUniverse.indexed(left), NameUniverse.indexed(right)), all);
            sameAsNaive(NameUniverse.union(NameUniverse.indexed(left), NameUniverse.of(right)), all);
        }
    }

    @Test
    void aUniverseIsKeptAndASetHeldByTheCallerStaysLive() {
        NameUniverse u = NameUniverse.indexed(Set.of("my::app::x"));
        assertSame(u, NameUniverse.of(u));
        Set<String> live = new LinkedHashSet<>();
        NameUniverse view = NameUniverse.of(live);
        assertEquals(null, view.spelled("my::app", "x"));
        live.add("my::app::x");
        assertEquals("my::app::x", view.spelled("my::app", "x"));
        assertTrue(NameUniverse.EMPTY.isEmpty());
        assertEquals(null, NameUniverse.EMPTY.firstCore("map"));
    }
}
