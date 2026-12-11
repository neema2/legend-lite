// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.legend.base.Nullable;

/**
 * The names a resolution may find, filed by the segment after their last {@code ::}: a bare name's tiers (the file's
 * wildcards, the element's own package, the core import group) ask which member is spelled {@code pkg::name}, and the
 * index answers from the few members whose last segment is {@code name}, each filed with its package and that
 * package's place in the core import group, instead of building and hashing one candidate string per package (the
 * core group alone is 32; the WebAssembly planner spent about a third of a large model's check there,
 * docs/records/compile-all-benchmark-2026-12-11).
 *
 * <p>A universe is LAYERS, each a set of names: an indexed layer is built once from a set nothing changes after (the
 * platform's names once per process, a model's elements once per resolution), and a universe made of several shares
 * its layers, so no per-statement scope builds anything. A set the caller holds (a model context's live view, a
 * test's set) joins as a PROBED layer, asked {@code contains(pkg + "::" + name)} as before: the same answer, by the
 * old cost. Every answer is exact: a member is found when, and only when, it equals {@code pkg + "::" + name}.
 *
 * <p>A universe is a value, not a collection: nothing adds to one after it is made, and what it holds is unmodifiable
 * (a static one, the platform's, is constant state, {@code SystemArchitectureTest.staticStateIsConstantOrRegistered}).
 * It answers membership and the spellings above; the one caller that needs the names themselves keeps the set it
 * indexed.
 */
public final class NameUniverse {

    /** The universe with no names. */
    public static final NameUniverse EMPTY = new NameUniverse(List.of());

    /** Each core-import package's place in the group ({@link CoreImports#SEQUENCE}). */
    private static final Map<String, Integer> CORE_RANK = coreRank();

    /** A member filed under its last segment: its package (the text before its last {@code ::}) and that package's
     *  place in the core import group, -1 when it is not in the group. */
    private record Entry(String fqn, String pkg, int core) {
    }

    /** One layer: its names, and (an indexed layer) its names filed by last segment. A probed layer has no index. */
    private record Layer(Set<String> names, @Nullable Map<String, List<Entry>> byLast) {
    }

    private final List<Layer> layers;
    /** whether a layer is probed: then a lookup asks every package's spelling, as before the index */
    private final boolean probed;

    private NameUniverse(List<Layer> layers) {
        this.layers = layers;
        boolean p = false;
        for (Layer l : layers) {
            p |= l.byLast() == null;
        }
        this.probed = p;
    }

    private static Map<String, Integer> coreRank() {
        Map<String, Integer> rank = new HashMap<>();
        for (int i = 0; i < CoreImports.SEQUENCE.size(); i++) {
            rank.putIfAbsent(CoreImports.SEQUENCE.get(i), i);
        }
        return Collections.unmodifiableMap(rank);
    }

    /** {@code names} indexed: the caller hands over an unmodifiable set nothing changes afterwards. */
    public static NameUniverse indexed(Set<String> names) {
        Map<String, List<Entry>> byLast = new HashMap<>();
        for (String n : names) {
            int cut = n.lastIndexOf("::");
            if (cut < 0) {
                // a name with no package is never spelled pkg::name
                continue;
            }
            String pkg = n.substring(0, cut);
            Entry e = new Entry(n, pkg, CORE_RANK.getOrDefault(pkg, -1));
            String last = n.substring(cut + 2);
            List<Entry> at = byLast.get(last);
            if (at == null) {
                byLast.put(last, List.of(e));
            } else {
                // a last segment is shared by a handful of members at most
                Entry[] grown = at.toArray(new Entry[at.size() + 1]);
                grown[at.size()] = e;
                byLast.put(last, List.of(grown));
            }
        }
        return new NameUniverse(List.of(new Layer(names, Collections.unmodifiableMap(byLast))));
    }

    /** {@code names} as a universe: a probed layer over the caller's set (a live view stays live; nothing is
     *  copied). */
    public static NameUniverse of(Set<String> names) {
        return new NameUniverse(List.of(new Layer(names, null)));
    }

    /** The union of {@code parts}, sharing their layers. */
    public static NameUniverse union(NameUniverse... parts) {
        List<Layer> all = new ArrayList<>();
        for (NameUniverse p : parts) {
            all.addAll(p.layers);
        }
        return new NameUniverse(List.copyOf(all));
    }

    /** Whether {@code name} is a member. */
    public boolean contains(String name) {
        for (int i = 0; i < layers.size(); i++) {
            if (layers.get(i).names().contains(name)) {
                return true;
            }
        }
        return false;
    }

    /** The member spelled {@code pkg::name}, or null when there is none. */
    public @Nullable String spelled(String pkg, String name) {
        if (indexedOnly(name)) {
            List<Entry> hits = hits(name);
            for (int i = 0; i < hits.size(); i++) {
                Entry e = hits.get(i);
                if (e.pkg().equals(pkg)) {
                    return e.fqn();
                }
            }
            return null;
        }
        return probe(pkg, name);
    }

    /** Adds to {@code out}, in {@code pkgs}' order, each member spelled {@code pkg::name} that {@code out} does not
     *  hold yet. */
    public void addSpelled(List<String> out, List<String> pkgs, String name) {
        if (indexedOnly(name)) {
            List<Entry> hits = hits(name);
            if (hits.isEmpty()) {
                return;
            }
            for (String pkg : pkgs) {
                for (int i = 0; i < hits.size(); i++) {
                    Entry e = hits.get(i);
                    if (e.pkg().equals(pkg) && !out.contains(e.fqn())) {
                        out.add(e.fqn());
                    }
                }
            }
            return;
        }
        for (String pkg : pkgs) {
            String hit = probe(pkg, name);
            if (hit != null && !out.contains(hit)) {
                out.add(hit);
            }
        }
    }

    /** Adds to {@code out}, in the core import group's order, each member spelled {@code pkg::name} for a package
     *  of the group that {@code out} does not hold yet ({@code addSpelled(out, CoreImports.SEQUENCE, name)}, read
     *  off the entries' places in the group). */
    public void addCore(List<String> out, String name) {
        if (!indexedOnly(name)) {
            addSpelled(out, CoreImports.SEQUENCE, name);
            return;
        }
        List<Entry> hits = hits(name);
        if (hits.isEmpty()) {
            return;
        }
        Entry[] inGroup = new Entry[hits.size()];
        int n = 0;
        for (int i = 0; i < hits.size(); i++) {
            Entry e = hits.get(i);
            if (e.core() >= 0) {
                // insertion by place: a handful at most
                int at = n++;
                while (at > 0 && inGroup[at - 1].core() > e.core()) {
                    inGroup[at] = inGroup[at - 1];
                    at--;
                }
                inGroup[at] = e;
            }
        }
        for (int i = 0; i < n; i++) {
            if (!out.contains(inGroup[i].fqn())) {
                out.add(inGroup[i].fqn());
            }
        }
    }

    /** The member spelled {@code pkg::name} for the FIRST package of the core import group that has one, or null. */
    public @Nullable String firstCore(String name) {
        if (!indexedOnly(name)) {
            for (String pkg : CoreImports.SEQUENCE) {
                String hit = probe(pkg, name);
                if (hit != null) {
                    return hit;
                }
            }
            return null;
        }
        Entry first = null;
        List<Entry> hits = hits(name);
        for (int i = 0; i < hits.size(); i++) {
            Entry e = hits.get(i);
            if (e.core() >= 0 && (first == null || e.core() < first.core())) {
                first = e;
            }
        }
        return first == null ? null : first.fqn();
    }

    /** The member spelled {@code pkg::name} for the FIRST package of {@code pkgs} that has one, or null. */
    public @Nullable String firstSpelled(List<String> pkgs, String name) {
        if (indexedOnly(name)) {
            List<Entry> hits = hits(name);
            if (hits.isEmpty()) {
                return null;
            }
            for (String pkg : pkgs) {
                for (int i = 0; i < hits.size(); i++) {
                    Entry e = hits.get(i);
                    if (e.pkg().equals(pkg)) {
                        return e.fqn();
                    }
                }
            }
            return null;
        }
        for (String pkg : pkgs) {
            String hit = probe(pkg, name);
            if (hit != null) {
                return hit;
            }
        }
        return null;
    }

    /** Whether the index alone answers for {@code name}: every layer is indexed, and {@code name} holds no colon, so
     *  {@code pkg::name} is a member exactly when an entry filed under {@code name} has the package {@code pkg} (a
     *  name with a colon joins it to the separator, and is asked the old way). */
    private boolean indexedOnly(String name) {
        return !probed && name.indexOf(':') < 0;
    }

    /** The entries filed under {@code name}, every layer's (a layer's own list when one layer has any). Only called
     *  when every layer is indexed. */
    private List<Entry> hits(String name) {
        List<Entry> out = List.of();
        for (int i = 0; i < layers.size(); i++) {
            Map<String, List<Entry>> byLast = layers.get(i).byLast();
            List<Entry> at = byLast == null ? null : byLast.get(name);
            if (at == null) {
                continue;
            }
            if (out.isEmpty()) {
                out = at;
            } else {
                List<Entry> both = new ArrayList<>(out.size() + at.size());
                both.addAll(out);
                both.addAll(at);
                out = both;
            }
        }
        return out;
    }

    /** The member {@code pkg + "::" + name}, asked of every layer, or null. */
    private @Nullable String probe(String pkg, String name) {
        String candidate = pkg + "::" + name;
        return contains(candidate) ? candidate : null;
    }
}
