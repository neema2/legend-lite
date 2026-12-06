// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0
package com.legend.testplan;

import com.legend.compiler.spec.SpecCompiler;

import com.legend.error.TypeInferenceException;

import com.legend.builtin.Subsumed;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * The STORES a typed program seeds, transitively through user calls — a
 * fact the platform states about a program (beside
 * {@code BodyDriver.containsEffect}, the same walk), read by the
 * corpus runner's fixture-on-demand: the engine's suite runs a package's
 * BeforePackage setups only for that package's tests, so a golden whose
 * mapping reads another package's store was judged by text; with this
 * fact the runner finds the setup that seeds the store and the rows leg
 * judges rows (corpus-zero program, 2026-09-12).
 *
 * <p>A store is named ONLY by a typed element reference the program
 * passes to a K-native: the Database argument of
 * {@code dropAndCreateTableInDb} ({@link
 * PlatformTypes#DROP_AND_CREATE_TABLE_IN_DB}) and the store argument of
 * {@code connectionByElement} ({@link PlatformTypes#CONNECTION_BY_ELEMENT}
 * — the connection the fixture's inserts run over). No SQL text and no
 * table name is read: the mapping/store metamodel names the store, and
 * a program that reaches the store only through a computed value states
 * no fact.
 */
// the compiler's (com.legend.compiler.spec) until step 9's S9, 2026-11-30: the test planner's alone
public final class SeededStores {

    private SeededStores() {
    }

    /** The store FQNs {@code node} seeds; memoized per callee signature,
     * a cycle scores the in-progress callee empty. */
    public static Set<String> of(TypedSpec node, SpecCompiler specs,
            Map<com.legend.model.FunctionId, Set<String>> memo) {
        Set<String> out = new LinkedHashSet<>();
        collect(node, specs, memo, out, new java.util.HashMap<>());
        return out;
    }

    /** {@code lets}: the store references a body's earlier {@code let}s
     * bound by name ({@code let db = meta::relational::tests::db; ...
     * connectionByElement($db)} — the corpus's shared fixture names its
     * store exactly so); a typed element reference behind a variable is
     * still a typed element reference, not a computed value. */
    private static void collect(TypedSpec node, SpecCompiler specs,
            Map<com.legend.model.FunctionId, Set<String>> memo, Set<String> out,
            Map<String, TypedPackageableRef> lets) {
        if (node instanceof TypedNativeCall nc) {
            String fqn = nc.callee().qualifiedName();
            int storeArg = PlatformTypes.DROP_AND_CREATE_TABLE_IN_DB.equals(fqn) ? 0
                    : PlatformTypes.CONNECTION_BY_ELEMENT.equals(fqn) ? 1 : -1;
            if (storeArg >= 0 && nc.args().size() > storeArg) {
                TypedSpec arg = nc.args().get(storeArg);
                TypedPackageableRef store = arg instanceof TypedPackageableRef r ? r
                        : arg instanceof com.legend.compiler.spec.typed.TypedVariable v
                                ? lets.get(v.name()) : null;
                if (store != null) {
                    out.add(store.fullPath());
                }
            }
        }
        if (node instanceof TypedUserCall uc
                && Subsumed.of(uc.callee().qualifiedName()).isEmpty()) {
            com.legend.model.FunctionId key = uc.callee().id();
            Set<String> known = memo.get(key);
            if (known == null) {
                memo.put(key, Set.of());   // in-progress: cycles score empty
                Set<String> seeded = new LinkedHashSet<>();
                try {
                    Map<String, TypedPackageableRef> bodyLets = new java.util.HashMap<>();
                    for (TypedSpec stmt : specs.compile(uc.callee()).body()) {
                        if (stmt instanceof com.legend.compiler.spec.typed.TypedLet tl
                                && tl.value() instanceof TypedPackageableRef ref) {
                            bodyLets.put(tl.name(), ref);
                        }
                        collect(stmt, specs, memo, seeded, bodyLets);
                    }
                } catch (TypeInferenceException e) {
                    // an un-typeable callee: refused by name (census F9b, 2026-12-06: until then it scored "seeds
                    // nothing"). Its in-progress row is dropped, so no later read of the memo takes the default either
                    memo.remove(key);
                    throw new com.legend.error.NotImplementedException("the test planner's scan (which stores a body seeds) reached "
                            + "the callee " + uc.callee().qualifiedName() + ", which does not type: refused by name, never scored as if it "
                            + "ran nothing (AGENTS.md invariant 4; census F9, 2026-12-06): " + e.getMessage());
                }
                memo.put(key, seeded);
                known = seeded;
            }
            out.addAll(known);
        }
        for (TypedSpec c : node.children()) {
            collect(c, specs, memo, out, lets);
        }
    }
}
