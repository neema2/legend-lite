// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCInteger;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.NotImplementedException;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A JSON source URL's template parameter, {@code ${name}}, is the let of that name in scope where the query runs
 * (legend-engine binds a URL's parameters from the query's lets). The one-seam program's build 2 (2026-12-04): a name
 * no let binds, or one bound to no String literal, is refused by name; until then it stayed in the URL as written,
 * silently (the corpus's {@code testSourcingJsonResultToQueryWithParametersInUrl} sent {@code ${firmName}} as a firm's
 * name on the statement road, where the scan did not see the read).
 */
class JsonSourceUrlTemplateTest {

    private static final String URL = "data:application/json,[{\"name\":\"${firmName}\"}]";

    @Test
    void aBoundNameIsTheLetsText() {
        Map<String, TypedSpec> lets = Map.of("firmName",
                new TypedCString("Apple", ExprType.one(Type.Primitive.STRING)));
        assertEquals(Map.of("k", "data:application/json,[{\"name\":\"Apple\"}]"),
                JsonSourceFrame.substituteUrlParams(Map.of("k", URL), lets));
    }

    @Test
    void anUnboundNameIsRefusedByName() {
        var e = assertThrows(NotImplementedException.class,
                () -> JsonSourceFrame.substituteUrlParams(Map.of("k", URL), Map.of()));
        assertTrue(e.getMessage().contains("${firmName}") && e.getMessage().contains("no let of that name"),
                e.getMessage());
    }

    @Test
    void aNameBoundToNoStringLiteralIsRefusedByName() {
        Map<String, TypedSpec> lets = Map.of("firmName", new TypedCInteger(1L, ExprType.one(Type.Primitive.INTEGER)));
        var e = assertThrows(NotImplementedException.class,
                () -> JsonSourceFrame.substituteUrlParams(Map.of("k", URL), lets));
        assertTrue(e.getMessage().contains("no String literal"), e.getMessage());
    }
}
