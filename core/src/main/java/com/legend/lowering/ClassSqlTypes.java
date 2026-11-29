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
 * function of the model, the layout asked for and the type. It was unfolded again for every lowering that asked, and
 * the store metamodel's classes unfold far: measured on the relational corpus, 2026-11-29, 37.6 million nodes a run,
 * 3 s of it (docs/records/corpus-speed-2026-11-29.md).
 *
 * <p>A class can have NO SQL type: somewhere inside it stands a class the lowering has no type for
 * ({@code PureSql.type}'s wall). That is as much a fact of the model, and the costly one: {@code Database} walks
 * 25,024 nodes before it meets {@code TableAlias} and is refused, {@code Schema} 4,792, and the corpus asked 3,100
 * times (each a trial lowering asking whether a let can seed, {@code SeedableLets}, which reads the refusal as "no").
 * So a table holds, for each class asked for whole, its type or the refusal, and the refusal is raised again as it
 * was.
 *
 * <p>One table per layout, because the same class has three: the plain one, the object layout (its identity and its
 * class beside its properties) and the verdict lanes' identity layout. A lowering is handed the table of the layout
 * function it is built with, at the one place both are chosen.
 */
public final class ClassSqlTypes {

    /** One layout's table: for each class asked for whole, its unfolded type, or why it has none. */
    public static final class Table {
        private final Map<Type, SqlType> types = new ConcurrentHashMap<>();
        private final Map<Type, IllegalStateException> refused = new ConcurrentHashMap<>();

        /** A lowering's own table, where it was given none of a model's. */
        public Table() {
        }

        /** The type held for {@code t}; null where none is; the refusal raised again where {@code t} has no type. */
        @com.legend.base.Nullable SqlType held(Type t) {
            SqlType type = types.get(t);
            if (type == null) {
                IllegalStateException none = refused.get(t);
                if (none != null) {
                    // the refusal as it was first raised: its message names the class that has no type
                    throw none;
                }
            }
            return type;
        }

        void hold(Type t, SqlType unfolded) {
            types.putIfAbsent(t, unfolded);
        }

        void holdRefused(Type t, IllegalStateException none) {
            refused.putIfAbsent(t, none);
        }

        /** The classes held, with a type or without. */
        java.util.Set<Type> asked() {
            java.util.Set<Type> all = new java.util.LinkedHashSet<>(types.keySet());
            all.addAll(refused.keySet());
            return all;
        }
    }

    private final Table plain = new Table();
    private final Table object = new Table();
    private final Table identity = new Table();

    private ClassSqlTypes() {
    }

    /** The model's tables. */
    public static ClassSqlTypes of(ModelContext ctx) {
        return ctx.derived(ClassSqlTypes.class, c -> new ClassSqlTypes());
    }

    /** For a lowering over {@code ClassLayouts.layoutOf(ctx, t)}. */
    public Table plain() {
        return plain;
    }

    /** For a lowering over {@code ClassLayouts.objectLayoutOf(ctx, t)}. */
    public Table object() {
        return object;
    }

    /** For a lowering over {@code ClassLayouts.layoutOf(ctx, t, true)}. */
    public Table identity() {
        return identity;
    }
}
