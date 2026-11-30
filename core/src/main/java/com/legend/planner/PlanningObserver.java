// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;

/**
 * A TYPED OBSERVER of the planner's text doors (E-1 of the total-wall program, the user's ruling of 2026-11-12: the
 * lean-SQL sets' capture OUT of the product; the planner keeps at most a typed observer hook, no file I/O, no
 * diagnostics switch). The planner tells an installed observer what it made from text -- a model context from a
 * model's text, a typed query from a query's text -- and each query it planned, with the runtime's NAME; it reads
 * nothing back, so an observer changes no plan. The product's one is the server's query log
 * ({@code server.QueryLog}, {@code --query-log FILE}; step 9's S11, 2026-11-30, the user: "for Observer what is the
 * cheapest useful thing we can do to use it in product"), installed only when the command line names the file; the
 * core's test suites install the same class for the lean-SQL sets' capture ({@code leansql.QueryCaptureListener}).
 */
public interface PlanningObserver {

    /** {@code model} was compiled from {@code text}. */
    void modelCompiled(ModelContext model, String text);

    /** {@code query} was typed from {@code text}. */
    void queryTyped(TypedQuery query, String text);

    /** {@code query} was planned for the runtime named {@code runtime}. */
    void planned(TypedQuery query, @com.legend.base.Nullable String runtime);

    /** Installs {@code observer} (the server's query log, or the core's tests' capture); null uninstalls. An observer
     *  is told on the planning thread, so it does no I/O there (the server's log hands each line to its own writer). */
    static void install(@com.legend.base.Nullable PlanningObserver observer) {
        Installed.set(observer);
    }

    /** The installed observer, or null. */
    static @com.legend.base.Nullable PlanningObserver installed() {
        return Installed.get();
    }

    /** The observer the planner tells; none (null) unless the server's command line names a query log. */
    final class Installed {

        private static final java.util.concurrent.atomic.AtomicReference<@com.legend.base.Nullable PlanningObserver>
                OBSERVER = new java.util.concurrent.atomic.AtomicReference<>();

        private Installed() {
        }

        static void set(@com.legend.base.Nullable PlanningObserver observer) {
            OBSERVER.set(observer);
        }

        static @com.legend.base.Nullable PlanningObserver get() {
            return OBSERVER.get();
        }
    }
}
