// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.resolver;

import com.legend.compiler.element.type.ExprType;
import com.legend.compiler.element.type.Type;
import com.legend.compiler.spec.typed.TypedCBoolean;
import com.legend.compiler.spec.typed.TypedCFloat;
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
 * A JSON source URL's template, read where the query is planned as legend-engine reads it where the query runs
 * (FreeMarker over the whole URL, a {@code data:} URL's payload included: {@code StoreStreamReadingExecutionNodeContext
 * .createUrl}, legend-engine 4.145.0). Each {@code ${name}} is the query's own let of that name, written in as a String's
 * text or an Integer's digits; refused by name, never sent as written: a name no let binds, a let bound to anything else,
 * and every template that is not a plain name. The one-seam program's build 2 and its audit (2026-12-04): until then a
 * name no let bound, and every other template, stayed in the URL as written, silently (the corpus's
 * {@code testSourcingJsonResultToQueryWithParametersInUrl} sent {@code ${firmName}} as a firm's name on the statement
 * road, where the scan did not see the read).
 */
class JsonSourceUrlTemplateTest {

    private static final String URL = "data:application/json,[{\"name\":\"${firmName}\"}]";

    private static Map<String, TypedSpec> let(TypedSpec value) {
        return Map.of("firmName", value);
    }

    private static final TypedSpec APPLE = new TypedCString("Apple", ExprType.one(Type.Primitive.STRING));

    private static String substituted(String url, Map<String, TypedSpec> lets) {
        return JsonSourceFrame.substituteUrlParams(Map.of("k", url), lets).get("k");
    }

    private static String refused(String url, Map<String, TypedSpec> lets) {
        return assertThrows(NotImplementedException.class, () -> substituted(url, lets)).getMessage();
    }

    @Test
    void aBoundNameIsTheLetsText() {
        assertEquals("data:application/json,[{\"name\":\"Apple\"}]", substituted(URL, let(APPLE)));
    }

    /** An Integer's digits, as legend-engine writes a whole number (a Long's own text, no grouping). */
    @Test
    void anIntegerIsItsDigits() {
        assertEquals("data:application/json,[{\"name\":\"12345\"}]",
                substituted(URL, let(new TypedCInteger(12345L, ExprType.one(Type.Primitive.INTEGER)))));
    }

    /** Spaces about the name are FreeMarker's too: the same name. */
    @Test
    void spacesAboutTheNameAreTheName() {
        assertEquals("data:application/json,[{\"name\":\"Apple\"}]",
                substituted("data:application/json,[{\"name\":\"${ firmName }\"}]", let(APPLE)));
    }

    /** A {@code $} that opens no {@code ${} is text, as it is to FreeMarker; {@code $${n}} is a {@code $} then the
     *  value. */
    @Test
    void aDollarThatOpensNoTemplateIsText() {
        assertEquals("data:application/json,[{\"name\":\"$5 $Apple\"}]",
                substituted("data:application/json,[{\"name\":\"$5 $${firmName}\"}]", let(APPLE)));
    }

    /** A payload's own {@code ${word}} is a template too (legend-engine runs the whole URL through FreeMarker): the
     *  let's value where a let binds it, refused by name where none does. */
    @Test
    void aPayloadsOwnTemplateIsATemplate() {
        assertEquals("data:application/json,[{\"note\":\"Apple\"}]",
                substituted("data:application/json,[{\"note\":\"${firmName}\"}]", let(APPLE)));
        assertTrue(refused("data:application/json,[{\"note\":\"${word}\"}]", let(APPLE)).contains("${word}"));
    }

    @Test
    void anUnboundNameIsRefusedByName() {
        String m = refused(URL, Map.of());
        assertTrue(m.contains("${firmName}") && m.contains("no let of that name"), m);
    }

    /** A Boolean (legend-engine raises too: FreeMarker writes no Boolean under its legacy boolean_format) and a Float
     *  (legend-engine writes Java's DecimalFormat of it where the query runs): refused by name. */
    @Test
    void aNameBoundToNoStringOrIntegerLiteralIsRefusedByName() {
        for (TypedSpec value : java.util.List.of(new TypedCBoolean(true, ExprType.one(Type.Primitive.BOOLEAN)),
                new TypedCFloat(1.5, null, ExprType.one(Type.Primitive.FLOAT)))) {
            String m = refused(URL, let(value));
            assertTrue(m.contains("no String or Integer literal"), m);
        }
    }

    /** Every template that is not a plain name: refused by name, never sent as written. */
    @Test
    void everyOtherTemplateIsRefusedByName() {
        for (String template : java.util.List.of("${firmName.size}", "${firmName!'d'}", "${firmName",
                "#{firmName}", "<#if true>x</#if>", "<@m/>")) {
            String m = refused("data:application/json,[{\"name\":\"" + template + "\"}]", let(APPLE));
            assertTrue(m.contains("never sent as written") || m.contains("never sends a template as written"), m);
        }
    }
}
