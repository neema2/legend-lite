// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.type.Multiplicity;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.element.type.Type;
import com.legend.sql.SqlType;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * SQL type of a pure VALUE, seeing through class layouts (structs)
 * before {@link PureSql} — the {@link Lowerer}'s layout-typing arm,
 * carrying its own recursion state: a CYCLE of stored properties
 * (Schema.database &lt;-&gt; Database.schemas in the store metamodel)
 * cannot spell a fixed-shape struct, so a revisited class rides
 * variant JSON like a heterogeneous LUB.
 */
final class LayoutTypes {

    /** The CANONICAL class-value layout resolver (ClassLayouts, supplied
     * by the driver); empty when no model rides along — class values
     * then keep hitting the loud walls. */
    private final Function<Type, Optional<List<Type.Column>>> classLayout;

    /** Whether a class FQN exists in the driving model (layoutless-LUB
     * detection). */
    private final Predicate<String> classExists;

    /** In-progress layout walk — the recursion cycle guard. */
    private final Set<String> walk = new HashSet<>();

    /** The classes already unfolded WHOLE (asked with no walk in progress), each with its type or the refusal that
     *  it has none: the model's own table for this lowering's layout ({@link ClassSqlTypes}), or this lowering's alone
     *  where it was given none. A type met inside another's unfolding is never read from it or put in it: there a
     *  class already on the walk is JSON, so its type depends on where it is met. */
    private final ClassSqlTypes.Table whole;

    LayoutTypes(Function<Type, Optional<List<Type.Column>>> classLayout,
            Predicate<String> classExists, ClassSqlTypes.Table whole) {
        this.classLayout = classLayout;
        this.classExists = classExists;
        this.whole = whole;
    }

    SqlType sqlTypeOf(Type t) {
        // Platform CARRIER types own their SQL shape (List = bare array,
        // Pair = struct, Map = MAP) — List's declared `values` property is
        // its pure-side surface, never a struct layout at the SQL boundary.
        if (PlatformTypes.isListCarrier(t)
                || PlatformTypes.isPairCarrier(t)
                || PlatformTypes.isMapCarrier(t)) {
            return PureSql.type(t);
        }
        String walkKey = t instanceof Type.ClassType ct9 ? ct9.fqn()
                : t instanceof Type.GenericType g9 ? g9.rawFqn() : null;
        // a class asked for whole: unfolded once for the model, not once for every lowering that asks
        boolean asWhole = walkKey != null && walk.isEmpty();
        if (asWhole) {
            SqlType held = whole.held(t);
            if (held != null) {
                return held;
            }
        }
        if (walkKey != null && !walk.add(walkKey)) {
            return SqlType.Scalar.JSON;
        }
        try {
            SqlType unfolded = sqlTypeOfUnguarded(t);
            if (asWhole) {
                whole.hold(t, unfolded);
            }
            return unfolded;
        } catch (IllegalStateException none) {
            // no SQL type: a class inside it has none (PureSql.type's wall, a layout's own refusal). As much a fact
            // of the model as a type, and found only at the end of the walk
            if (asWhole) {
                whole.holdRefused(t, none);
            }
            throw none;
        } finally {
            if (walkKey != null) {
                walk.remove(walkKey);
            }
        }
    }

    private SqlType sqlTypeOfUnguarded(Type t) {
        return classLayout.apply(t)
                .<SqlType>map(cols -> new SqlType.Struct(
                        cols.stream().map(c -> {
                            SqlType ft = sqlTypeOf(c.type());
                            boolean many = c.multiplicity() instanceof
                                    Multiplicity.Bounded b && b.isMany();
                            return new SqlType.Struct.Field(c.name(),
                                    many ? new SqlType.Array(ft) : ft);
                        }).toList()))
                .orElseGet(() -> {
                    // A MODEL class with no layoutable properties reaching a
                    // VALUE boundary is a heterogeneous LUB (mixed instance
                    // kinds meeting at an abstract ancestor) — it travels as
                    // variant JSON, like Any. Non-model classes keep
                    // PureSql's loud wall.
                    if (t instanceof Type.ClassType ct
                            && !PlatformTypes.isVariant(ct)
                            && !PlatformTypes.isNil(ct)
                            && !PlatformTypes.isAny(ct)
                            && classExists.test(ct.fqn())) {
                        return SqlType.Scalar.JSON;
                    }
                    return PureSql.type(t);
                });
    }
}
