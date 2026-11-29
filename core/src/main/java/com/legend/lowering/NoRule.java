// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.builtin.DecisionProbe;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.error.NotImplementedException;
import com.legend.platform.Implementation;
import com.legend.platform.ImplementationTable;

/**
 * WHY THE SCALAR FUNNEL HAS NO RULE for a resolved call: the implementation
 * table's row says (untangle step 4a) — a refused native names its wall; an
 * upstream native the platform does not implement is named as such, never
 * "unknown function"; a family-implemented native reaching the funnel is the
 * wrong site; anything else is the registration bug.
 */
final class NoRule {

    private NoRule() {
    }

    static RuntimeException explain(TypedNativeCall call, ImplementationTable implementations) {
        // (a compatibility door's function is named as the function it stands for: no query can write its own name)
        String fqn = com.legend.builtin.Comparisons.name(call.callee().qualifiedName());
        if (com.legend.builtin.NativeFn.DoorsPrint.of(call.callee().id()).isPresent()) {
            // (the edition program's step 8, "the print rule": the host judge's planner plans a marker's operand in
            // its place; here it stood where no judge's side stands)
            return new NotImplementedException("a side a compatibility door took a print off (" + fqn + ") is judged"
                    + " by the host judge from its typed rows and is never lowered: it stands only as an assert's own"
                    + " argument, under the compatibility rules");
        }
        Implementation row = call.callee().definition() == null ? null
                : implementations.rowOf(call.callee().definition());
        return switch (row) {
            case Implementation.Refused refused -> {
                DecisionProbe.pick(call.callee().definition(), "WALLED-NATIVE");
                yield new NotImplementedException("walled native '" + fqn + "': " + refused.why());
            }
            case Implementation.Unimplemented unimplemented -> {
                DecisionProbe.pick(call.callee().definition(), "UNIMPLEMENTED");
                yield new NotImplementedException("upstream native '" + fqn
                        + "' is declared by the spec and not implemented by the platform");
            }
            case Implementation.Intrinsic in when in.positions().isEmpty() -> {
                DecisionProbe.pick(call.callee().definition(), "FAMILY");
                yield new IllegalStateException("no scalar lowering registered for resolved overload '"
                        + fqn + "': implemented by "
                        + in.families().stream().map(Class::getSimpleName).toList() + ", not as a scalar");
            }
            case null, default -> {
                DecisionProbe.pick(call.callee().definition(), "UNREGISTERED");
                yield new IllegalStateException("no scalar lowering registered for resolved overload '"
                        + fqn + "' with " + call.callee().parameters().size() + " parameter(s)");
            }
        };
    }
}
