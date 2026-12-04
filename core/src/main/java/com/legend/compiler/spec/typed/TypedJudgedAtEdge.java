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
 * <li>{@code context}: the execution context every side is planned under, or none: a frame, nothing of why;</li>
 * <li>{@code origin}: the statement origin the verdict step's sides are counted under, or none; {@code counted}:
 *     whether the verdict is counted on the census's routed line -- census labels the door writes and the planners
 *     carry;</li>
 * <li>{@code judgment}: the door's typed record, which the compiler and the planners carry and never read.</li>
 * </ul>
 * {@code name} is the name the assert is reported under; {@code family} the verdict family it is counted under, or
 * none. Only a compatibility door writes one; nothing lowers it.
 */
public record TypedJudgedAtEdge(String name, @com.legend.base.Nullable String family, List<TypedSpec> compared,
        List<TypedSpec> carried, List<TypedSpec> carriedLets, @com.legend.base.Nullable ExecutionContext context,
        @com.legend.base.Nullable String origin, boolean counted, Judgment judgment, ExprType info)
        implements TypedSpec {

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

    /** The compared sides alone: the carried sides are read by the edge at the verdict, never by the statement. */
    @Override
    public List<TypedSpec> children() {
        return compared;
    }

    @Override
    public TypedSpec withChildren(List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, compared.size(), "TypedJudgedAtEdge");
        return new TypedJudgedAtEdge(name, family, kids, carried, carriedLets, context, origin, counted, judgment, info);
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedJudgedAtEdge(name, family, compared, carried, carriedLets, context, origin, counted, judgment,
                info);
    }
}
