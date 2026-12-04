// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;

import java.util.List;
import java.util.Objects;

/**
 * AN ASSERT A COMPATIBILITY DOOR HANDS TO ITS EDGE TO JUDGE (the one-seam program's build 1, 2026-12-04; spikes E and
 * E4): written by the door in a test body's place of an assert it recognised, before the body is planned, as the print
 * rule's {@link TypedPrinted} is. The planners plan it generically and know nothing of what the edge judges:
 * <ul>
 * <li>{@code compared}: the sides the statement compares, each planned as any assert's side; the node's children;</li>
 * <li>{@code carried}: further sides the edge reads at the verdict, each planned as any side after the statement's lets
 *     and {@code carriedLets} (lets the door writes for these sides alone), and read always. CARRIED, never walked: a
 *     scan of the statement (its kinds, its class, its effects) sees what the assert compares, as it saw the assert the
 *     door replaced (spike E's stage 3c: with these among the children, a query the assert's rows read beside it read
 *     as the statement's own, and 21 bodies' class changed);</li>
 * <li>{@code message}: the caller's failure message, or none: what any assert may state, planned as any assert's
 *     message is (read only where the assert fails); a child after the compared sides;</li>
 * <li>{@code context}: the execution context every side is planned under, or none: a frame, nothing of why;</li>
 * <li>{@code judgment}: the door's typed record, which the compiler and the planners carry and never read.</li>
 * </ul>
 * {@code name} is the name the assert is reported under. Only a compatibility door writes one; nothing lowers it.
 * (The census labels the door wrote on it -- a verdict family, a statement origin, whether the verdict was counted --
 * went with the build's audit, 2026-12-04: the test runner branched on them.)
 */
public record TypedJudgedAtEdge(String name, List<TypedSpec> compared, List<TypedSpec> carried,
        List<TypedSpec> carriedLets, @com.legend.base.Nullable TypedSpec message,
        @com.legend.base.Nullable ExecutionContext context, Judgment judgment, ExprType info) implements TypedSpec {

    /** The door's record of the assert: the edge's, opaque to everything between the door and the edge. */
    public interface Judgment {
    }

    public TypedJudgedAtEdge {
        Objects.requireNonNull(name, "name");
        compared = List.copyOf(compared);
        carried = List.copyOf(carried);
        carriedLets = List.copyOf(carriedLets);
        Objects.requireNonNull(judgment, "judgment");
        Objects.requireNonNull(info, "info");
    }

    /** The compared sides, then the caller's message where there is one: the carried sides are read by the edge at the
     *  verdict, never by the statement. */
    @Override
    public List<TypedSpec> children() {
        if (message == null) {
            return compared;
        }
        List<TypedSpec> kids = new java.util.ArrayList<>(compared);
        kids.add(message);
        return List.copyOf(kids);
    }

    @Override
    public TypedSpec withChildren(List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, compared.size() + (message == null ? 0 : 1), "TypedJudgedAtEdge");
        return new TypedJudgedAtEdge(name, kids.subList(0, compared.size()), carried, carriedLets,
                message == null ? null : kids.get(compared.size()), context, judgment, info);
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedJudgedAtEdge(name, compared, carried, carriedLets, message, context, judgment, info);
    }
}
