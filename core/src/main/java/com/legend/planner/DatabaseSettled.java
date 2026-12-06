// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.NotImplementedException;
import com.legend.model.ConnectionDefinition.DatabaseType;

/**
 * WHICH DATABASE, SETTLED (B1b of the one-edition program, 2026-12-06; P2 of its proof until then, in
 * {@code compiler.spec.edition.OfTheDatabase}). A call whose answer inside a store query depends on the database carries
 * its answers by database, written by the type-checker ({@link TypedNativeCall#byDatabase}); here, once the statement's
 * database is known, the planner picks: the database's own function on the databases a row names (the first that names
 * it), Pure's own elsewhere, or a refusal by name where the answer was never checked. The planner reads the typed call,
 * never the edition's rows. The database is asked only where such a call stands: lite's code has none, and a runtime the
 * planner cannot place on one database must not fail lite's planning here (the audit of the proof, B7).
 */
final class DatabaseSettled {

    private DatabaseSettled() {
    }

    /** {@code n} with each call whose answer depends on the database settled for {@code database} (null: no single
     *  database). */
    static TypedSpec settle(TypedSpec n, java.util.function.Supplier<@Nullable DatabaseType> database) {
        TypedSpec kids = n.mapChildren(k -> settle(k, database));
        if (!(kids instanceof TypedNativeCall c) || c.byDatabase() == null) {
            return kids;
        }
        TypedNativeCall.ByDatabase by = java.util.Objects.requireNonNull(c.byDatabase());
        DatabaseType on = database.get();
        for (TypedNativeCall.ByDatabase.On of : by.ons()) {
            if (on != null && of.on().contains(on)) {
                return c.calling(of.function());
            }
        }
        if (by.pures() != null) {
            return c.calling(by.pures());
        }
        throw new NotImplementedException("legend-engine's answer for " + by.named()
                + (c.pos() == null ? "" : " at " + c.pos().startLine() + ":" + c.pos().startColumn())
                + " is not yet checked on " + (on == null ? "a runtime with no single database" : on.name())
                + ", so this query is refused");
    }
}
