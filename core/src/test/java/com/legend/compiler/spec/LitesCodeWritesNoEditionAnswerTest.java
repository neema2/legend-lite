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
 * LITE'S OWN CODE CARRIES NO PLACEMENT-DEPENDENT CALL (B1b's audit, 2026-12-06, its first cheap check; ported to the
 * venue spike, 2026-12-07): the type-checker writes a function whose meaning depends on where it runs (an edition's "as
 * the database" function, which the one pass after store resolution decides, {@code compiler.spec.edition.EditionPass})
 * only where an edition chose one; lite's edition chooses none, so typing lite's programs -- the shapes the core's own
 * tests type, and the bodies of the functions they reach -- writes none, and the pass changes nothing in them; and no
 * call leaves the type-checker placed (where code runs is the planner's mark, never the type-checker's).
 */
class LitesCodeWritesNoEditionAnswerTest {

    // a text block, so the parser corpus reads the model as one sectioned program (B1a's 2eeb4f90, for
    // EngineToOneOfNothingTest; the audit of the placement-pass build, 2026-12-07: four snippets, each refused)
    private static final String MODEL = """
            ###Relational
            Database t::DB ( Table PERSON ( ID INTEGER PRIMARY KEY, NAME VARCHAR(32), AGE INTEGER, SCORE FLOAT ) )
            ###Pure
            Class t::Person { name: String[1]; age: Integer[0..1]; score: Float[1];
              short() { $this.name->substring(0, 1) }: String[1]; }
            function t::same(a: Integer[1], b: Integer[1]): Boolean[1] { $a == $b }
            function t::firstThree(s: String[1]): String[1] { $s->substring(0, 3) }
            ###Mapping
            Mapping t::M ( t::Person: Relational { ~mainTable [t::DB]PERSON name: [t::DB]PERSON.NAME,\
             age: [t::DB]PERSON.AGE, score: [t::DB]PERSON.SCORE } )
            ###Connection
            RelationalDatabaseConnection t::Conn { store: t::DB; type: DuckDB; specification: DuckDB { }; auth: Test; }
            ###Runtime
            Runtime t::RT { mappings: [t::M]; connections: [ t::DB: [ c1: t::Conn ] ]; }
            """;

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
    void typingLitesProgramsWritesNoPlacementDependentCall() {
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
        if (n instanceof TypedNativeCall c && (c.outside()
                || com.legend.compiler.spec.edition.EditionRules.puresOwn(c.callee().id()) != null)) {
            found.add(where + ": " + c.callee().qualifiedName() + (c.outside() ? " placed outside" : " placement-dependent"));
        }
        for (TypedSpec k : n.children()) {
            walk(k, where, found);
        }
    }
}
