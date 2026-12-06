// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.Compiler;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.edition.Editions;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

/** SPIKE PROBE (theme E, 2026-12-06; measure only, not for landing): where a toOne() in model code is typed. */
class ModelCodeEditionProbeTest {

    static final String MODEL = String.join("\n",
            "###Relational\nDatabase t::DB ( Table PERSON ( ID INTEGER PRIMARY KEY, NAME VARCHAR(32), NICK VARCHAR(8) )",
            "  Table EVT ( ID INTEGER PRIMARY KEY, PID INTEGER, KIND VARCHAR(8) )",
            "  Join PE(PERSON.ID = EVT.PID) )",
            "###Pure",
            "Class t::Event { kind: String[1]; }",
            "Association t::PersonEvent { owner: t::Person[1]; events: t::Event[*]; }",
            "Class t::Person",
            "[ hasNick: $this.nick->toOne()->length() > 0 ]",
            "{",
            "    name: String[1];",
            "    nick: String[0..1];",
            "    nickOne() { $this.nick->toOne() }: String[1];",
            "    nickLen() { $this.nick->toOne()->length() }: Integer[1];",
            "    kindA() { $this.events->filter(e|$e.kind == 'a').kind->toOne() }: String[1];",
            "}",
            "###Mapping\nMapping t::M ( t::Person: Relational { ~mainTable [t::DB]PERSON name: [t::DB]PERSON.NAME,"
                    + " nick: [t::DB]PERSON.NICK, events: [t::DB]@PE }",
            "  t::Event: Relational { ~mainTable [t::DB]EVT kind: [t::DB]EVT.KIND } )",
            "###Connection\nRelationalDatabaseConnection t::Conn { store: t::DB; type: H2; specification: LocalH2 { };"
                    + " auth: DefaultH2; }",
            "###Runtime\nRuntime t::RT { mappings: [t::M]; connections: [ t::DB: [ c1: t::Conn ] ]; }",
            "");

    static final Map<String, String> QUERIES = new LinkedHashMap<>();

    static {
        QUERIES.put("query's own toOne of [0..1], project",
                "|t::Person.all()->project([p|$p.nick->toOne()], ['a'])->from(t::M, t::RT)");
        QUERIES.put("qualified property toOne of [0..1], project",
                "|t::Person.all()->project([p|$p.nickOne()], ['a'])->from(t::M, t::RT)");
        QUERIES.put("qualified property toOne of [0..1], filter",
                "|t::Person.all()->filter(p|$p.nickLen() > 1)->project([p|$p.name], ['a'])->from(t::M, t::RT)");
        QUERIES.put("query's own toOne of a filtered to-many [*], project",
                "|t::Person.all()->project([p|$p.events->filter(e|$e.kind == 'a').kind->toOne()], ['a'])"
                        + "->from(t::M, t::RT)");
        QUERIES.put("qualified property toOne of a filtered to-many [*], project",
                "|t::Person.all()->project([p|$p.kindA()], ['a'])->from(t::M, t::RT)");
        QUERIES.put("qualified property, graph fetch",
                "|t::Person.all()->graphFetch(#{t::Person{name,nickOne}}#)->serialize(#{t::Person{name,nickOne}}#)"
                        + "->from(t::M, t::RT)");
    }

    @Test
    void probe() {
        ModelContext ctx = Compiler.compileModel(MODEL);
        StringBuilder out = new StringBuilder("\n=== PROBE ===\n");
        for (var e : QUERIES.entrySet()) {
            for (Edition ed : new Edition[] {Edition.LITE, Edition.ENGINE}) {
                String sql;
                try {
                    sql = Compiler.query(ctx, e.getValue()).inEditions(Editions.all(ed))
                            .plan("t::RT", PureText.EDGE_CONNECTION).sql();
                } catch (RuntimeException x) {
                    sql = "REFUSED: " + x;
                }
                out.append(e.getKey()).append(" [").append(ed).append("]\n  ").append(sql).append('\n');
            }
        }
        System.out.println(out);
    }
}
