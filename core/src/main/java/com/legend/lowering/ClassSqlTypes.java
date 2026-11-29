// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.Type;
import com.legend.sql.SqlType;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * THE SQL TYPES OF A MODEL'S CLASS VALUES, held with the model ({@link ModelContext#derived}: a fact of the compiled
 * graph, with its lifetime, beside the class layouts it is built from, {@code ClassLayouts}' own memo). A class
 * value's SQL type is its layout's struct, each class-typed property unfolded in turn ({@link LayoutTypes}): a pure
 * function of the model, the layout asked for and the type. It was unfolded again for every lowering that asked (a
 * statement's root asks once, for its answer's label), and the store metamodel's classes unfold far: measured on the
 * relational corpus, 2026-11-29, {@code Database} is 25,024 nodes and was built 751 times, {@code Schema} 4,792 and
 * 2,303, {@code Mapping} 3,566 and 1,375 -- 37.6 million nodes a run, 3 s of it
 * (docs/records/corpus-speed-2026-11-29.md).
 *
 * <p>One table per layout, because the same class has three: the plain one, the object layout (its identity and its
 * class beside its properties) and the verdict lanes' identity layout. A lowering is handed the table of the layout
 * function it is built with, at the one place both are chosen.
 */
public final class ClassSqlTypes {

    private final Map<Type, SqlType> plain = new ConcurrentHashMap<>();
    private final Map<Type, SqlType> object = new ConcurrentHashMap<>();
    private final Map<Type, SqlType> identity = new ConcurrentHashMap<>();

    private ClassSqlTypes() {
    }

    /** The model's tables. */
    public static ClassSqlTypes of(ModelContext ctx) {
        return ctx.derived(ClassSqlTypes.class, c -> new ClassSqlTypes());
    }

    /** For a lowering over {@code ClassLayouts.layoutOf(ctx, t)}. */
    public Map<Type, SqlType> plain() {
        return plain;
    }

    /** For a lowering over {@code ClassLayouts.objectLayoutOf(ctx, t)}. */
    public Map<Type, SqlType> object() {
        return object;
    }

    /** For a lowering over {@code ClassLayouts.layoutOf(ctx, t, true)}. */
    public Map<Type, SqlType> identity() {
        return identity;
    }
}
