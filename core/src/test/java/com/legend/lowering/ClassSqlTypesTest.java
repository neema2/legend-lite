// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

import com.legend.Compiler;
import com.legend.compiler.element.ClassLayouts;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.Type;
import com.legend.sql.SqlType;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A CLASS VALUE'S SQL TYPE IS UNFOLDED ONCE FOR THE MODEL ({@link ClassSqlTypes}, 2026-11-29), and is the type a
 * lowering with no table unfolds for itself. The model below has the case that makes the table's rule matter: two
 * classes that hold each other, where a class met again on the walk is JSON, so a class's type depends on whether it
 * is asked for whole or met inside another's.
 */
class ClassSqlTypesTest {

    private static final ModelContext CTX = Compiler.compileModel("""
            Class x::A { n: Integer[1]; b: x::B[0..1]; }
            Class x::B { s: String[1]; a: x::A[0..1]; }
            """);

    private static final Type A = new Type.ClassType("x::A");
    private static final Type B = new Type.ClassType("x::B");

    /** A lowering over the plain layout with its own table: what every lowering unfolded before the model held any. */
    private static Lowerer alone() {
        return new Lowerer(t -> ClassLayouts.layoutOf(CTX, t), f -> CTX.findClass(f).isPresent(),
                CTX.implementations());
    }

    private static Lowerer over(Map<Type, SqlType> table) {
        return new Lowerer(t -> ClassLayouts.layoutOf(CTX, t), f -> CTX.findClass(f).isPresent(),
                CTX.implementations(), table);
    }

    @Test
    void aClassIsUnfoldedOnce_andEveryLoweringOverTheModelReadsThatOne() {
        Map<Type, SqlType> table = ClassSqlTypes.of(CTX).plain();
        SqlType first = over(table).sqlTypeOf(A);
        assertTrue(first instanceof SqlType.Struct, String.valueOf(first));
        // another lowering, the same model: the very type, not one unfolded again
        assertSame(first, over(table).sqlTypeOf(A));
        assertSame(table, ClassSqlTypes.of(CTX).plain());
        // and it is the type a lowering unfolds for itself
        SqlType own = alone().sqlTypeOf(A);
        assertEquals(own, first);
        assertNotSame(own, first);
    }

    @Test
    void aClassMetInsideAnothersUnfoldingIsNeverTheHeldWholeOne() {
        Map<Type, SqlType> table = new java.util.HashMap<>();
        Lowerer lowerer = over(table);
        // B whole first: inside it A is unfolded, and inside that A, B is JSON
        SqlType wholeB = lowerer.sqlTypeOf(B);
        assertEquals(alone().sqlTypeOf(B), wholeB);
        // A whole now: the B inside it has A on its walk, so its `a` is JSON -- not the whole B held above, whose
        // `a` is A's struct
        SqlType wholeA = lowerer.sqlTypeOf(A);
        assertEquals(alone().sqlTypeOf(A), wholeA);
        SqlType bInsideA = field(wholeA, "b");
        assertNotEquals(wholeB, bInsideA);
        assertEquals(SqlType.Scalar.JSON, field(bInsideA, "a"));
        assertTrue(field(wholeB, "a") instanceof SqlType.Struct);
        // only what was asked for whole is held
        assertEquals(java.util.Set.of(A, B), table.keySet());
    }

    @Test
    void eachLayoutHasItsOwnTable() {
        ClassSqlTypes held = ClassSqlTypes.of(CTX);
        SqlType plain = over(held.plain()).sqlTypeOf(A);
        SqlType object = new Lowerer(t -> ClassLayouts.objectLayoutOf(CTX, t), f -> CTX.findClass(f).isPresent(),
                CTX.implementations(), held.object()).sqlTypeOf(A);
        // the object layout carries the object's identity and class beside its properties
        assertNotEquals(plain, object);
        assertSame(object, new Lowerer(t -> ClassLayouts.objectLayoutOf(CTX, t), f -> CTX.findClass(f).isPresent(),
                CTX.implementations(), held.object()).sqlTypeOf(A));
        assertSame(plain, over(held.plain()).sqlTypeOf(A));
    }

    private static SqlType field(SqlType struct, String name) {
        for (SqlType.Struct.Field f : ((SqlType.Struct) struct).fields()) {
            if (f.name().equals(name)) {
                return f.type();
            }
        }
        throw new AssertionError("no field " + name + " in " + struct);
    }
}
