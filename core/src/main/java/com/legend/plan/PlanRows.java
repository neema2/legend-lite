// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.plan;

import com.legend.compiler.spec.typed.TypedNativeCall;

/**
 * A HANDLE'S ROWS' SCOPE (harness burn-down, group Q -- metamodel-as-relations homework section 2e): the rows a handle
 * native's value is read as -- an execute's result and its activities, a lineage scan's relations or columns -- are
 * inline relations under the handle's scope, keyed by the call site; the system database is never written for them
 * (user ruling 2026-09-02). Until build 3 of the one-edition program (2026-12-04, the user's ruling "Okay we can
 * delete the second PlanGen") a plan handle's nodes were such rows too; no plan handle is answered now.
 */
public final class PlanRows {

    private PlanRows() {
    }

    /** A handle's SCOPE id -- a content id of the typed call (the
     * same node the resolver meets as the chain root, rebuilt or not). */
    public static String scopeId(TypedNativeCall handleCall) {
        // the CALL SITE identifies the plan: its source span survives every
        // rebuild (the inliner's substitutions, α-renamed binders inside
        // the query lambda change the node's text, never its position);
        // a synthesized call without a span keys on its text
        var pos = handleCall.pos();
        if (pos != null) {
            return "plan:" + pos.sourceId() + ":" + pos.startLine() + ":" + pos.startColumn();
        }
        String text = handleCall.toString();
        return "plan:" + Integer.toHexString(text.hashCode()) + ":" + text.length();
    }
}
