// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler;

import com.legend.builtin.EngineHandlers;
import com.legend.builtin.Pure;
import com.legend.model.NativeFunctionDefinition;
import com.legend.platform.CoreFn;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * THE ONE RULE for a call spelled BARE that the resolver could not qualify
 * (untangle 4b.2, study §14). The resolver's own tiers (the file's imports, its
 * package, the core import group) run first and leave their candidates on the
 * node; what reaches the typer bare is served by exactly three tiers, in this
 * order, each a declaration the platform can point at:
 * <ol>
 *   <li>the ENGINE SURFACE — the bare names legend-engine's {@code Handlers.java}
 *       registers, each resolved to the FQNs the platform declares
 *       ({@link EngineHandlers}, generated from the pinned checkout);</li>
 *   <li>the CORE GROUP — the packages real pure imports implicitly
 *       ({@link CoreImports#SEQUENCE}, generated from the engine's
 *       {@code CompileContext}), the name spelled under each that the platform
 *       declares a function at (a catalog native or a prelude function: what a
 *       tier's FQN can find; an undeclared spelling finds nothing);</li>
 *   <li>the FORM's OWNED FQNs — a language form the typer implements dispatches
 *       by the declarations it owns ({@link CoreFn#ownedFqns()}).</li>
 * </ol>
 * The catalog's bare-name index ({@code FN_BY_BARE}: every native by short name,
 * from any package, unverified) served this until 2026-09-25; it is gone from
 * resolution. What stays bare after this rule is a property probe or a name the
 * platform does not declare, and the typer says so.
 *
 * <p>The lite partition holds here as it did in the index: a lite-package FQN is
 * reachable from user text only when its bare name is on the product surface
 * ({@link Pure#userResolvableFunctionFqns()}).
 */
public final class BareNames {

    private BareNames() {
    }

    /** One tier's answer for a bare name: the tier's name (ENGINE, CORE, FORM)
     *  and an FQN it spells. The same FQN may come from several tiers (a core
     *  package's function the engine also registers a handler for): the probe
     *  counts each, so a name served by ONE tier alone is visible. */
    public record TierFqn(String tier, String fqn) {
    }

    /** Every (tier, FQN) a bare {@code name} may denote, in tier order, before
     *  de-duplication across tiers; the lite partition applied. */
    public static List<TierFqn> tiered(String name) {
        List<TierFqn> out = new ArrayList<>();
        for (String fqn : EngineHandlers.fqnsOf(name)) {
            out.add(new TierFqn("ENGINE", fqn));
        }
        // the core group's packages in their order, each where the platform declares the name: the index answers
        // from the declarations ending in the name (it built 32 spellings a call until 2026-12-11, nearly all
        // declaring nothing)
        List<String> core = new ArrayList<>(2);
        Declared.FUNCTIONS.addCore(core, name);
        for (String fqn : core) {
            out.add(new TierFqn("CORE", fqn));
        }
        for (String fqn : Forms.SPELLED.getOrDefault(name, List.of())) {
            out.add(new TierFqn("FORM", fqn));
        }
        // the lite partition: a lite-package declaration is reachable from a
        // bare spelling only on the product surface (a form may own a
        // lite-internal FQN — joinSlot — that user text must never reach)
        var userResolvable = Pure.userResolvableFunctionFqns();
        out.removeIf(t -> t.fqn().startsWith(Pure.Lite.PKG) && !userResolvable.contains(t.fqn()));
        return out;
    }

    /** The FQNs a bare {@code name} may denote, in tier order, distinct
     *  ({@code name} is bare: a qualified spelling is its own declaration and
     *  never asks). */
    public static List<String> fqns(String name) {
        LinkedHashSet<String> out = new LinkedHashSet<>();
        for (TierFqn t : tiered(name)) {
            out.add(t.fqn());
        }
        return List.copyOf(out);
    }

    /** The catalog natives at each (tier, FQN) of {@link #tiered} — the
     *  resolver's prelude merge reads this so the probe can name the tier that
     *  supplied each native (execution plan step 3 homework, 2026-09-26). */
    public static List<Map.Entry<TierFqn, List<NativeFunctionDefinition>>> catalogTiered(String name) {
        List<TierFqn> tiers = tiered(name);
        List<Map.Entry<TierFqn, List<NativeFunctionDefinition>>> out = new ArrayList<>(tiers.size());
        for (TierFqn t : tiers) {
            out.add(Map.entry(t, Pure.nativeFunctionsAt(t.fqn())));
        }
        return out;
    }

    /** THE RULE'S ANSWER FOR A CALL (L7 "resolve once"; the ledger's PARK-5): the full names a bare {@code name}
     *  may denote at {@code arity} — the catalog natives at each tier FQN with that many parameters — in tier
     *  order, distinct. The resolver records it on a parsed call the program declares nothing for, and
     *  {@link com.legend.compiler.spec.Calls} on a call built after the resolver: the same list, so a built call
     *  means what the same call parsed would. One table per process, filled on demand: every input (the engine
     *  surface, the core import group, the forms' declarations, the catalog) is a static table. */
    public static List<String> referents(String name, int arity) {
        List<String> hit = REFERENTS.get(name + '/' + arity);
        if (hit != null) {
            return hit;
        }
        List<String> out = new ArrayList<>();
        for (var tier : catalogTiered(name)) {
            String fqn = tier.getKey().fqn();
            boolean declared = false;
            for (NativeFunctionDefinition nf : tier.getValue()) {
                if (nf.parameters().size() == arity) {
                    declared = true;
                    break;
                }
            }
            // the platform's own Pure (the prelude: tableReference(db, schema, table) and its kin) declares
            // functions the catalog has no native for; the typer finds them at the FQN as it finds a native
            if (!declared) {
                declared = PreludeArities.AT.getOrDefault(fqn, java.util.Set.of()).contains(arity);
            }
            if (declared && !out.contains(fqn)) {
                out.add(fqn);
            }
        }
        List<String> made = List.copyOf(out);
        if (!made.isEmpty()) {
            // an empty answer is not kept: a misspelled or undeclared name typed into a long-lived process would
            // otherwise grow the table without bound
            REFERENTS.putIfAbsent(name + '/' + arity, made);
        }
        return made;
    }

    /** The prelude's functions by FQN, each with the arities it declares (built once, on first use). */
    private static final class PreludeArities {
        static final Map<String, java.util.Set<Integer>> AT = build();

        private static Map<String, java.util.Set<Integer>> build() {
            Map<String, java.util.Set<Integer>> at = new java.util.LinkedHashMap<>();
            for (com.legend.model.PackageableElement el : com.legend.builtin.Prelude.elements()) {
                if (el instanceof com.legend.model.Function f) {
                    at.computeIfAbsent(f.qualifiedName(), k -> new java.util.LinkedHashSet<>()).add(f.parameters().size());
                }
            }
            Map<String, java.util.Set<Integer>> frozen = new java.util.LinkedHashMap<>();
            at.forEach((k, v) -> frozen.put(k, java.util.Collections.unmodifiableSet(v)));
            return java.util.Collections.unmodifiableMap(frozen);
        }
    }

    /** The FQNs a CORE tier entry can find something at: every catalog native's and every prelude function's,
     *  indexed by last segment (built once, on first use). */
    private static final class Declared {
        static final NameUniverse FUNCTIONS = build();

        private static NameUniverse build() {
            java.util.Set<String> fqns = new LinkedHashSet<>();
            for (NativeFunctionDefinition nf : Pure.all()) {
                fqns.add(nf.qualifiedName());
            }
            fqns.addAll(PreludeArities.AT.keySet());
            return NameUniverse.indexed(java.util.Collections.unmodifiableSet(fqns));
        }
    }

    /** Each form's parse name with the declarations the form owns SPELLED LIKE IT, sorted (a form owning select
     *  and newTDSRelationAccessor dispatches both; a call spelled select denotes only the former). Built once from
     *  the forms' static tables. */
    private static final class Forms {
        static final Map<String, List<String>> SPELLED = build();

        private static Map<String, List<String>> build() {
            Map<String, List<String>> at = new java.util.HashMap<>();
            for (var e : CoreFn.parseNames().entrySet()) {
                String name = e.getKey();
                List<String> spelled = new ArrayList<>();
                for (String fqn : new java.util.TreeSet<>(e.getValue().ownedFqns())) {
                    if (fqn.substring(fqn.lastIndexOf("::") + 2).equals(name)) {
                        spelled.add(fqn);
                    }
                }
                at.put(name, List.copyOf(spelled));
            }
            return java.util.Collections.unmodifiableMap(at);
        }
    }

    private static final java.util.concurrent.ConcurrentHashMap<String, List<String>> REFERENTS =
            new java.util.concurrent.ConcurrentHashMap<>();

}
