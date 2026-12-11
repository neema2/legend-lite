// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler;

import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.legend.base.Nullable;

/**
 * The names a resolution may find, as a set, and filed by the segment after their last {@code ::}: a bare name's
 * tiers (the file's wildcards, the element's own package, the core import group) ask which member is spelled
 * {@code pkg::name}, and the index answers from the few members whose last segment is {@code name}, each filed with
 * its package and that package's place in the core import group, instead of building and hashing one candidate
 * string per package (the core group alone is 32; the WebAssembly planner spent about a third of a large model's check
 * there, docs/records/compile-all-benchmark-2026-12-11).
 *
 * <p>A universe is LAYERS, each a set of names: an indexed layer is built once from a set nothing changes after (the
 * platform's names once per process, a model's elements once per resolution), and a universe made of several shares
 * its layers, so no per-statement scope builds anything. A set the caller holds (a model context's live view, a
 * test's set) joins as a PROBED layer, asked {@code contains(pkg + "::" + name)} as before: the same answer, by the
 * old cost. Every answer is exact: a member is found when, and only when, it equals {@code pkg + "::" + name}.
 */
public final class NameUniverse extends AbstractSet<String> {

    /** The universe with no names. */
    public static final NameUniverse EMPTY = new NameUniverse(new Layer[0]);

    /** Each core-import package's place in the group ({@link CoreImports#SEQUENCE}). */
    private static final Map<String, Integer> CORE_RANK = coreRank();

    /** A member filed under its last segment: its package (the text before its last {@code ::}) and that package's
     *  place in the core import group, -1 when it is not in the group. */
    private record Entry(String fqn, String pkg, int core) {
    }

    /** One layer: its names, and (an indexed layer) its names filed by last segment. A probed layer has no index. */
    private record Layer(Set<String> names, @Nullable Map<String, Entry[]> byLast) {
    }

    private static final Entry[] NONE = new Entry[0];

    private final Layer[] layers;
    /** whether a layer is probed: then a lookup asks every package's spelling, as before the index */
    private final boolean probed;

    private NameUniverse(Layer[] layers) {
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
        return rank;
    }

    /** {@code names} indexed: the caller hands over a set nothing changes afterwards. */
    public static NameUniverse indexed(Set<String> names) {
        Map<String, Entry[]> byLast = new HashMap<>();
        for (String n : names) {
            int cut = n.lastIndexOf("::");
            if (cut < 0) {
                // a name with no package is never spelled pkg::name
                continue;
            }
            String pkg = n.substring(0, cut);
            Entry e = new Entry(n, pkg, CORE_RANK.getOrDefault(pkg, -1));
            String last = n.substring(cut + 2);
            Entry[] at = byLast.get(last);
            if (at == null) {
                byLast.put(last, new Entry[] {e});
            } else {
                Entry[] grown = java.util.Arrays.copyOf(at, at.length + 1);
                grown[at.length] = e;
                byLast.put(last, grown);
            }
        }
        return new NameUniverse(new Layer[] {new Layer(names, byLast)});
    }

    /** {@code names} as a universe: itself when it is one, else a probed layer over the caller's set (a live view
     *  stays live; nothing is copied). */
    public static NameUniverse of(Set<String> names) {
        if (names instanceof NameUniverse u) {
            return u;
        }
        return new NameUniverse(new Layer[] {new Layer(names, null)});
    }

    /** The union of {@code parts}, sharing their layers. */
    public static NameUniverse union(NameUniverse... parts) {
        List<Layer> all = new ArrayList<>();
        for (NameUniverse p : parts) {
            java.util.Collections.addAll(all, p.layers);
        }
        return new NameUniverse(all.toArray(new Layer[0]));
    }

    @Override
    public boolean contains(Object o) {
        for (Layer l : layers) {
            if (l.names().contains(o)) {
                return true;
            }
        }
        return false;
    }

    /** The member spelled {@code pkg::name}, or null when there is none. */
    public @Nullable String spelled(String pkg, String name) {
        if (indexedOnly(name)) {
            for (Entry e : hits(name)) {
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
            Entry[] hits = hits(name);
            if (hits.length == 0) {
                return;
            }
            for (String pkg : pkgs) {
                for (Entry e : hits) {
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
        Entry[] hits = hits(name);
        if (hits.length == 0) {
            return;
        }
        Entry[] inGroup = new Entry[hits.length];
        int n = 0;
        for (Entry e : hits) {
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
        for (Entry e : hits(name)) {
            if (e.core() >= 0 && (first == null || e.core() < first.core())) {
                first = e;
            }
        }
        return first == null ? null : first.fqn();
    }

    /** The member spelled {@code pkg::name} for the FIRST package of {@code pkgs} that has one, or null. */
    public @Nullable String firstSpelled(List<String> pkgs, String name) {
        if (indexedOnly(name)) {
            Entry[] hits = hits(name);
            if (hits.length == 0) {
                return null;
            }
            for (String pkg : pkgs) {
                for (Entry e : hits) {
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

    /** The entries filed under {@code name}, every layer's (a layer's own array when one layer has any). */
    private Entry[] hits(String name) {
        Entry[] out = NONE;
        for (Layer l : layers) {
            Map<String, Entry[]> byLast = l.byLast();
            Entry[] at = byLast == null ? null : byLast.get(name);
            if (at == null) {
                continue;
            }
            if (out.length == 0) {
                out = at;
            } else {
                Entry[] both = java.util.Arrays.copyOf(out, out.length + at.length);
                System.arraycopy(at, 0, both, out.length, at.length);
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

    /** Every member, once (materialized: no resolution iterates a universe). */
    @Override
    public Iterator<String> iterator() {
        return distinct().iterator();
    }

    @Override
    public int size() {
        return distinct().size();
    }

    private Set<String> distinct() {
        if (layers.length == 1) {
            return java.util.Collections.unmodifiableSet(layers[0].names());
        }
        Set<String> all = new LinkedHashSet<>();
        for (Layer l : layers) {
            all.addAll(l.names());
        }
        return java.util.Collections.unmodifiableSet(all);
    }
}
