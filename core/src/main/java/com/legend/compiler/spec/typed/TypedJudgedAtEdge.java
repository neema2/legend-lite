// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.typed;

import com.legend.compiler.element.type.ExprType;

import java.util.List;
import java.util.Objects;

/**
 * SPIKE E (throwaway): AN ASSERT A COMPATIBILITY DOOR HANDS TO ITS EDGE TO JUDGE, written by the door in a test body's
 * place of the assert it recognised, before the body is planned (in the manner of {@link TypedPrinted}). The planners
 * plan it generically: {@code compared}, the sides the edge compares, each planned as any assert's side; {@code demand},
 * the sides the edge may read at its verdict, each planned as any side and read only on the edge's request, and only
 * where the compared sides are not one constant, after the statement's own lets and {@code demandLets} (lets the door
 * writes for the demand alone); {@code judgment}, the door's typed record, which the compiler and the planners carry and
 * never read. {@code name} is the name the assert is reported under; {@code family} the verdict
 * family it is counted under, or none. Only a compatibility door writes one; nothing lowers it.
 */
public record TypedJudgedAtEdge(String name, @com.legend.base.Nullable String family, List<TypedSpec> compared,
        List<TypedSpec> demand, List<TypedSpec> demandLets, Judgment judgment, ExprType info) implements TypedSpec {

    /** The door's record of the assert: the edge's, opaque to everything between the door and the edge. */
    public interface Judgment {
    }

    public TypedJudgedAtEdge {
        Objects.requireNonNull(name, "name");
        compared = List.copyOf(compared);
        demand = List.copyOf(demand);
        demandLets = List.copyOf(demandLets);
        Objects.requireNonNull(judgment, "judgment");
        Objects.requireNonNull(info, "info");
    }

    /** The compared sides alone: the demand is read on the edge's request at the verdict, never by the statement, so a
     *  scan of the statement (its kinds, its class, its effects) sees what the assert compares, as it saw the assert
     *  the door replaced, whose rows the edge read beside it (stage 3c: with the demand among the children, a plan
     *  text's query read as the statement's own and its body's class changed). */
    @Override
    public List<TypedSpec> children() {
        return compared;
    }

    @Override
    public TypedSpec withChildren(List<TypedSpec> kids) {
        TypedSpec.expectChildren(kids, compared.size(), "TypedJudgedAtEdge");
        return new TypedJudgedAtEdge(name, family, kids, demand, demandLets, judgment, info);
    }

    @Override
    public TypedSpec withInfo(ExprType info) {
        return new TypedJudgedAtEdge(name, family, compared, demand, demandLets, judgment, info);
    }
}
