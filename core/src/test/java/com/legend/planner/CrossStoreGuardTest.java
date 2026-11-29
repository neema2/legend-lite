// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.Compiler;
import com.legend.builtin.SystemMetamodel;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedTableReference;
import com.legend.error.NotImplementedException;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * THE CROSS-STORE CHECK ({@link CrossStoreGuard#check}), pinned when it was turned to read the statement first
 * (2026-11-29: until then every call walked the includes of every store the runtime binds before it looked at the
 * statement). What it holds: a statement that reads no table passes; a store the runtime binds by name is read from
 * its own binding; a store a bound database INCLUDES, at any depth, is read through that binding; a store the runtime
 * binds nowhere is refused by name; stores bound to different connections are refused; the platform's own metamodel
 * store is no runtime's to bind.
 */
class CrossStoreGuardTest {

    private static final ModelContext CTX = Compiler.compileModel("""
            ###Relational
            Database x::Leaf ( Table l ( n INTEGER ) )
            ###Relational
            Database x::Mid ( include x::Leaf Table m ( n INTEGER ) )
            ###Relational
            Database x::Top ( include x::Mid Table t ( n INTEGER ) )
            ###Relational
            Database x::Other ( Table o ( n INTEGER ) )
            ###Relational
            Database x::Unbound ( Table u ( n INTEGER ) )
            ###Connection
            RelationalDatabaseConnection x::C1 { type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Connection
            RelationalDatabaseConnection x::C2 { type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime x::One { mappings: []; connections: [ x::Top: [ c: x::C1 ], x::Other: [ c: x::C1 ] ]; }
            ###Runtime
            Runtime x::Two { mappings: []; connections: [ x::Top: [ c: x::C1 ], x::Other: [ c: x::C2 ] ]; }
            """);

    private static final ExprType INT = ExprType.one(Type.Primitive.INTEGER);

    private static TypedSpec reads(String... stores) {
        java.util.List<TypedSpec> tables = new java.util.ArrayList<>();
        for (String store : stores) {
            tables.add(new TypedTableReference(store, "t", INT));
        }
        return new TypedCollection(tables, INT);
    }

    private static void check(String runtime, TypedSpec... body) {
        CrossStoreGuard.check(List.of(body), CTX, runtime);
    }

    @Test
    void aStatementThatReadsNoTablePasses() {
        assertDoesNotThrow(() -> check("x::One", new TypedCInteger(1L, INT)));
        assertDoesNotThrow(() -> check("x::Two", new TypedCInteger(1L, INT)));
    }

    @Test
    void storesBoundToOneConnectionPass_byNameOrThroughAnInclude() {
        assertDoesNotThrow(() -> check("x::One", reads("x::Top", "x::Other")));
        // x::Mid and x::Leaf are bound nowhere by name: x::Top includes x::Mid, which includes x::Leaf
        assertDoesNotThrow(() -> check("x::One", reads("x::Mid")));
        assertDoesNotThrow(() -> check("x::One", reads("x::Leaf"), reads("x::Other")));
    }

    @Test
    void aStoreTheRuntimeBindsNowhereIsRefusedByName() {
        NotImplementedException e = assertThrows(NotImplementedException.class,
                () -> check("x::One", reads("x::Unbound", "x::Top", "x::AlsoUnbound")));
        assertEquals("the query reads [x::AlsoUnbound, x::Unbound], which runtime 'x::One' does not bind to a"
                + " connection", e.getMessage());
    }

    @Test
    void storesBoundToDifferentConnectionsAreRefused_anIncludedOneToo() {
        NotImplementedException direct = assertThrows(NotImplementedException.class,
                () -> check("x::Two", reads("x::Top", "x::Other")));
        assertEquals("query touches stores bound to DIFFERENT connections {x::Other=x::C2, x::Top=x::C1} under"
                + " runtime 'x::Two' — multi-connection execution is not modeled (one session connection per query)",
                direct.getMessage());
        NotImplementedException included = assertThrows(NotImplementedException.class,
                () -> check("x::Two", reads("x::Leaf"), reads("x::Other")));
        assertEquals("query touches stores bound to DIFFERENT connections {x::Leaf=x::C1, x::Other=x::C2} under"
                + " runtime 'x::Two' — multi-connection execution is not modeled (one session connection per query)",
                included.getMessage());
        // one of the two alone is one connection's
        assertDoesNotThrow(() -> check("x::Two", reads("x::Other")));
    }

    @Test
    void thePlatformsOwnStoreIsNoRuntimesToBind() {
        assertDoesNotThrow(() -> check("x::One", reads(SystemMetamodel.STORE_FQN)));
        assertDoesNotThrow(() -> check("x::One", reads(SystemMetamodel.STORE_FQN, "x::Top")));
    }

    @Test
    void noRuntimeAndAnUndefinedOneAreTheCallersToRefuseFirst() {
        assertThrows(IllegalStateException.class, () -> check(null, new TypedCInteger(1L, INT)));
        assertThrows(IllegalStateException.class, () -> check("x::NoSuchRuntime", new TypedCInteger(1L, INT)));
    }
}
