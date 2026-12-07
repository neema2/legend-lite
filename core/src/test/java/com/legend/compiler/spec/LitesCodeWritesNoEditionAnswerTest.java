// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * LITE'S OWN CODE CARRIES NO EDITION'S ANSWER (B1b's audit, 2026-12-06, its first cheap check): the type-checker writes
 * an answer outside a store query ({@link TypedNativeCall#outsideAnswer}) and answers by database
 * ({@link TypedNativeCall#byDatabase}) only on a call an edition chose; lite's edition chooses none, so typing lite's
 * programs -- the shapes the core's own tests type, and the bodies of the functions they reach -- writes neither on any
 * call.
 */
class LitesCodeWritesNoEditionAnswerTest {

    private static final String MODEL = String.join("\n",
            "###Relational",
            "Database t::DB ( Table PERSON ( ID INTEGER PRIMARY KEY, NAME VARCHAR(32), AGE INTEGER, SCORE FLOAT ) )",
            "###Pure",
            "Class t::Person { name: String[1]; age: Integer[0..1]; score: Float[1];",
            "  short() { $this.name->substring(0, 1) }: String[1]; }",
            "function t::same(a: Integer[1], b: Integer[1]): Boolean[1] { $a == $b }",
            "function t::firstThree(s: String[1]): String[1] { $s->substring(0, 3) }",
            "###Mapping",
            "Mapping t::M ( t::Person: Relational { ~mainTable [t::DB]PERSON name: [t::DB]PERSON.NAME,"
                    + " age: [t::DB]PERSON.AGE, score: [t::DB]PERSON.SCORE } )",
            "###Connection",
            "RelationalDatabaseConnection t::Conn { store: t::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }",
            "###Runtime",
            "Runtime t::RT { mappings: [t::M]; connections: [ t::DB: [ c1: t::Conn ] ]; }",
            "");

    private static final List<String> QUERIES = List.of(
            "|1 + 2 * 3",
            "|'abcdef'->substring(1, 3) + 'x'->toUpper()",
            "|'xoxo'->indexOf('o')",
            "|[1, 2, 3]->filter(x|$x > 1)->map(x|$x * 2)->max()",
            "|max(3, 4)",
            "|[3, 1, 2]->sort()",
            "|1->toString() + 2.5->toString()",
            "|%2024-01-01T10:00:00->toString()",
            "|[]->cast(@Integer)->first()",
            "|t::same(1, 2) && ('a' == 'b')",
            "|t::firstThree('abcdef')",
            "|t::Person.all()->filter(p|$p.name->startsWith('a') && ($p.age->toOne() > 3))"
                    + "->project([p|$p.name, p|$p.short(), p|$p.score->toString()], ['n', 's', 'f'])->from(t::M, t::RT)",
            "|#>{t::DB.PERSON}#->filter(r|$r.NAME->toOne()->indexOf('o') > 0)->extend(~[l: r|$r.NAME->toOne()"
                    + "->substring(0, 2)])->select(~[l])->from(t::RT)");

    @Test
    void typingLitesProgramsWritesNoOutsideAnswerAndNoAnswerByDatabase() {
        ModelContext ctx = Compiler.compileModel(MODEL);
        List<String> found = new ArrayList<>();
        for (String query : QUERIES) {
            com.legend.TypedQuery q = Compiler.query(ctx, query);
            for (TypedSpec s : q.body()) {
                walk(s, query, found);
            }
            for (String fn : List.of("t::same_Integer_1__Integer_1__Boolean_1_",
                    "t::firstThree_String_1__String_1_")) {
                for (var f : ctx.findFunctionById(fn)) {
                    for (TypedSpec s : q.specs().compile(f).body()) {
                        walk(s, fn, found);
                    }
                }
            }
        }
        assertEquals(List.of(), found);
    }

    private static void walk(TypedSpec n, String where, List<String> found) {
        if (n instanceof TypedNativeCall c && (c.outsideAnswer() != null || c.byDatabase() != null)) {
            found.add(where + ": " + c.callee().qualifiedName() + " outside " + c.outsideAnswer() + ", by database "
                    + c.byDatabase());
        }
        for (TypedSpec k : n.children()) {
            walk(k, where, found);
        }
    }
}
