// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * THE ONE LET-BINDING LOOKUP (cleanup move 4, 2026-09-22). A body's let prefix is a
 * list of statements; the let IN SCOPE for a name is the last one that binds it — a
 * call frame's parameter let shadows the caller's same-named let. Every reader of a
 * prefix asks here; none walks the list itself.
 */
public final class Lets {

    private Lets() {
    }

    /** The let in scope for {@code name}, or null when the prefix does not bind it. */
    public static @com.legend.base.Nullable TypedLet binding(List<TypedSpec> prefix, String name) {
        for (int i = prefix.size() - 1; i >= 0; i--) {
            if (prefix.get(i) instanceof TypedLet let && let.name().equals(name)) {
                return let;
            }
        }
        return null;
    }

    /** Whether the prefix binds {@code name}. */
    public static boolean binds(List<TypedSpec> prefix, String name) {
        return binding(prefix, name) != null;
    }

    /** {@code e} chased through the lets it is bound to: a variable becomes the value
     * of its let in scope, and a value that is itself a variable chases on DOWN the
     * prefix — below the binding met, never through it (lexical scope: a let's value
     * can only name what came before it). A non-variable, or an unbound variable, is
     * returned as is. */
    public static TypedSpec bound(TypedSpec e, List<TypedSpec> prefix) {
        TypedSpec cur = e;
        int from = prefix.size() - 1;
        while (cur instanceof TypedVariable v) {
            TypedSpec next = null;
            for (int i = from; i >= 0; i--) {
                if (prefix.get(i) instanceof TypedLet let && let.name().equals(v.name())) {
                    next = let.value();
                    from = i - 1;
                    break;
                }
            }
            if (next == null) {
                break;
            }
            cur = next;
        }
        return cur;
    }

    /**
     * A body's lets BY NAME, each with its statement's place: {@link #bound(TypedSpec, List)} over any prefix of the
     * body, for a reader that asks about every variable of every statement ({@code ProgramFacts.of}: until
     * 2026-11-29 each one it met scanned back through all the statements before it). The same answers; a name is
     * looked up, never searched for.
     */
    public static Index index(List<TypedSpec> body) {
        Map<String, List<Integer>> places = new java.util.HashMap<>();
        for (int i = 0; i < body.size(); i++) {
            if (body.get(i) instanceof TypedLet let) {
                places.computeIfAbsent(let.name(), k -> new java.util.ArrayList<>()).add(i);
            }
        }
        return new Index(body, places);
    }

    /** {@link #index}'s answer: the body, and for each let's name the places of the statements that bind it, in
     *  the body's order. */
    public static final class Index {
        private final List<TypedSpec> body;
        private final Map<String, List<Integer>> places;

        private Index(List<TypedSpec> body, Map<String, List<Integer>> places) {
            this.body = body;
            this.places = places;
        }

        /** {@link Lets#bound(TypedSpec, List)} over the body's first {@code prefix} statements: the let in scope
         *  for a name is the last that binds it before {@code prefix}, and its value chases on below itself. */
        public TypedSpec bound(TypedSpec e, int prefix) {
            TypedSpec cur = e;
            int below = prefix;
            while (cur instanceof TypedVariable v) {
                List<Integer> binds = places.get(v.name());
                if (binds == null) {
                    break;
                }
                // the last place before `below`: the entry just under where `below` would be inserted
                int found = java.util.Collections.binarySearch(binds, below);
                int under = (found >= 0 ? found : -found - 1) - 1;
                if (under < 0) {
                    break;
                }
                below = binds.get(under);
                cur = ((TypedLet) body.get(below)).value();
            }
            return cur;
        }
    }

    /** A statement's value: a let's value, else the statement itself (a trailing let
     * IS its value, real pure). */
    public static TypedSpec bare(TypedSpec stmt) {
        return stmt instanceof TypedLet let ? let.value() : stmt;
    }

    /** Every binding of the prefix by name, the let in scope winning. */
    public static Map<String, TypedSpec> byName(List<TypedSpec> prefix) {
        Map<String, TypedSpec> out = new LinkedHashMap<>();
        for (TypedSpec s : prefix) {
            if (s instanceof TypedLet let) {
                out.put(let.name(), let.value());
            }
        }
        return out;
    }
}
