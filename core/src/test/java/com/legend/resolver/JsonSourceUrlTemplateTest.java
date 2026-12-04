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
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A JSON source URL's template where the query is planned, as the base writes it (the one-seam program's build 2,
 * 2026-12-04, changes none of it): {@code ${name}} (the pattern {@code TypedFrom.URL_PARAMETER}, no spaces about the
 * name) bound by a let to a String literal is the String's text; everything else stays in the URL as written -- a name
 * no let binds, a let bound to anything else, and every template that is not {@code ${name}}. Each case is pinned here
 * so that the URL template rule (a commit of its own, waiting for the user's word on its register row) shows exactly
 * what it moves.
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

    private static String payload(String name) {
        return "data:application/json,[{\"name\":\"" + name + "\"}]";
    }

    @Test
    void aNameBoundToAStringIsTheLetsText() {
        assertEquals(payload("Apple"), substituted(URL, let(APPLE)));
    }

    /** A {@code $} that opens no {@code ${} is text; {@code $${n}} is a {@code $} then the value. */
    @Test
    void aDollarThatOpensNoTemplateIsText() {
        assertEquals(payload("$5 $Apple"), substituted(payload("$5 $${firmName}"), let(APPLE)));
    }

    /** A payload's own {@code ${word}} is a template too: the let's value where a let binds it. */
    @Test
    void aPayloadsOwnTemplateIsATemplate() {
        assertEquals("data:application/json,[{\"note\":\"Apple\"}]",
                substituted("data:application/json,[{\"note\":\"${firmName}\"}]", let(APPLE)));
    }

    /** As the base writes them: a name no let binds, a let bound to an Integer, a Boolean or a Float, stay as written. */
    @Test
    void anUnboundNameAndANameBoundToNoStringStayAsWritten() {
        assertEquals(URL, substituted(URL, Map.of()));
        for (TypedSpec value : java.util.List.of(new TypedCInteger(12345L, ExprType.one(Type.Primitive.INTEGER)),
                new TypedCBoolean(true, ExprType.one(Type.Primitive.BOOLEAN)),
                new TypedCFloat(1.5, null, ExprType.one(Type.Primitive.FLOAT)))) {
            assertEquals(URL, substituted(URL, let(value)));
        }
    }

    /** As the base writes them: every template that is not {@code ${name}} stays as written, spaces about a name
     *  included. */
    @Test
    void everyOtherTemplateStaysAsWritten() {
        for (String template : java.util.List.of("${ firmName }", "${firmName.size}", "${firmName!'d'}", "${firmName",
                "#{firmName}", "<#if true>x</#if>", "<@m/>")) {
            assertEquals(payload(template), substituted(payload(template), let(APPLE)));
        }
    }
}
