// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.exec;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.legend.testbackend.TestBackends;
import com.legend.testing.Lean;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

/**
 * A DATED EMBEDDED PROPERTY READS THE VERSION OF ITS DATE (2026-12-05; found by the honest-verdicts spike, which seeded
 * data into {@code aggregationAware testRewriteWithMilestonedDescriptionPropertyAccess}: lite joined every version of
 * the description, where legend-engine's SQL and Pure take the one valid on the date). {@code productDescription} is
 * an EMBEDDED block of the Product set, {@code productDescription(description: @PDJ | PD.DESCR)}, whose class is
 * business-temporal and whose table is milestoned; {@code $p.productDescription(%2021-01-01)} is the version valid on
 * that day ({@code from_z <= d < thru_z}): for 901, {@code Widget v2} alone.
 *
 * <p>The join slot the block reads took no date when the class it hangs off is not temporal: at the root, the
 * resolver's temporal pass returned before it looked at the head's own date ({@code TemporalFrame
 * .applyJoinTemporalFilters}); one navigation deep ({@code $s.product.productDescription(d)}), the target's slots were
 * stamped by the hop's context alone, none for an undated hop ({@code TemporalFrame.stampDatedEmbeddedHeads}).
 *
 * <p>Measured before (2026-12-05, DuckDB): every case below answered {@code Widget v1} beside {@code Widget v2}.
 */
class DatedEmbeddedPropertyTest {

    private static final String MODEL = """
            ###Pure
            Class p::S { id: Integer[1]; product: p::P[0..1]; }
            Class p::P { productId: Integer[1]; productDescription: p::D[0..1]; }
            Class <<temporal.businesstemporal>> p::D { description: String[1]; }
            ###Relational
            Database p::DB (
              Table ST (ID INTEGER PRIMARY KEY, PID INTEGER)
              Table PT (PROD_ID INTEGER PRIMARY KEY)
              Table PD (
                milestoning(business(BUS_FROM=from_z, BUS_THRU=thru_z))
                from_z TIMESTAMP PRIMARY KEY, thru_z TIMESTAMP, PROD_ID INTEGER PRIMARY KEY, DESCR VARCHAR(200))
              Join SP (ST.PID = PT.PROD_ID)
              Join PDJ (PT.PROD_ID = PD.PROD_ID)
            )
            ###Mapping
            Mapping p::M (
              p::S: Relational { ~mainTable [p::DB] ST id: ST.ID, product: [p::DB]@SP }
              p::P: Relational { ~mainTable [p::DB] PT productId: PT.PROD_ID,
                  productDescription ( description: [p::DB]@PDJ | PD.DESCR ) }
            )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nST\\nID,PID\\n1,901\\n2,902\\n3,903\\n---\\ndefault\\nPT\\nPROD_ID\\n901\\n902\\n903\\n---\\ndefault\\nPD\\nfrom_z,thru_z,PROD_ID,DESCR\\n2020-01-01 00:00:00,9999-12-31 00:00:00,901,Widget v2\\n2015-01-01 00:00:00,2020-01-01 00:00:00,901,Widget v1\\n2015-01-01 00:00:00,9999-12-31 00:00:00,902,Gadget\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    /** The same, the product business-temporal too: the hop {@code product(%d1)} has a date of its own. */
    private static final String DATED_HOP_MODEL = MODEL
            .replace("Class p::P {", "Class <<temporal.businesstemporal>> p::P {")
            .replace("Table PT (PROD_ID INTEGER PRIMARY KEY)",
                    "Table PT (milestoning(business(BUS_FROM=p_from, BUS_THRU=p_thru))"
                    + " PROD_ID INTEGER PRIMARY KEY, p_from TIMESTAMP, p_thru TIMESTAMP)")
            .replace("PT\\nPROD_ID\\n901\\n902\\n903\\n",
                    "PT\\nPROD_ID,p_from,p_thru\\n901,2000-01-01 00:00:00,9999-12-31 00:00:00\\n"
                    + "902,2000-01-01 00:00:00,9999-12-31 00:00:00\\n903,2000-01-01 00:00:00,9999-12-31 00:00:00\\n");

    @Test
    void theHeadsDateSelectsTheVersionAtTheRootAndOneNavigationDeep() throws Exception {
        List<Object> onTheDay = new ArrayList<>();
        onTheDay.add(List.of(1L, "Widget v2"));
        onTheDay.add(List.of(2L, "Gadget"));
        onTheDay.add(java.util.Arrays.asList(3L, null));
        Map<String, Object> cases = new LinkedHashMap<>();
        cases.put("|p::P.all()->project(~[id: p|$p.productId - 900, d: p|$p.productDescription(%2021-01-01).description])"
                + "->sort(~id->ascending())", onTheDay);
        cases.put("|p::S.all()->project(~[id: s|$s.id, d: s|$s.product.productDescription(%2021-01-01).description])"
                + "->sort(~id->ascending())", onTheDay);
        cases.put("|let date = %2021-01-01; p::S.all()->project(~[id: s|$s.id,"
                + " d: s|$s.product.productDescription($date).description])->sort(~id->ascending());", onTheDay);
        // an earlier day reads the earlier version
        List<Object> earlier = new ArrayList<>();
        earlier.add(List.of(1L, "Widget v1"));
        earlier.add(List.of(2L, "Gadget"));
        earlier.add(java.util.Arrays.asList(3L, null));
        cases.put("|p::S.all()->project(~[id: s|$s.id, d: s|$s.product.productDescription(%2016-06-01).description])"
                + "->sort(~id->ascending())", earlier);
        // grouped by it, as the aggregation-aware test groups
        cases.put("|p::S.all()->groupBy([x|$x.product.productId, x|$x.product.productDescription(%2021-01-01)"
                + ".description], [agg(x|$x.id, y|$y->count())], ['pid', 'd', 'c'])->sort('pid')",
                List.of(List.of(901L, "Widget v2", 1L), List.of(902L, "Gadget", 1L),
                        java.util.Arrays.asList(903L, null, 1L)));
        // the description read through the embedded block may be empty (903 has none): under a negation that product
        // is kept (the audit of 2026-12-05, S1). (A toOne() of it raises, in Pure and, since the same day, in lite on
        // its own door and legend-pure's: ToOneOverAPathTest, register row S384)
        String ids = "->project(~[id: s|$s.id])->sort(~id->ascending())";
        cases.put("|p::S.all()->filter(s|!($s.product.productDescription(%2021-01-01).description->startsWith('W')))"
                + ids, List.of(List.of(2L), List.of(3L)));
        cases.put("|p::P.all()->filter(p|!($p.productDescription(%2021-01-01).description->startsWith('W')))"
                + "->project(~[id: p|$p.productId - 900])->sort(~id->ascending())", List.of(List.of(2L), List.of(3L)));
        // every version: the head's allVersions() keeps them all (main's answer, and Pure's)
        cases.put("|p::P.all()->project(~[id: p|$p.productId - 900, d: p|$p.productDescriptionAllVersions().description])"
                + "->sort([~id->ascending(), ~d->ascending()])", List.of(List.of(1L, "Widget v1"),
                        List.of(1L, "Widget v2"), List.of(2L, "Gadget"), java.util.Arrays.asList(3L, null)));
        assertEquals(List.of(), wrongOf(MODEL, cases), "every case on every database");
    }

    @Test
    void theHeadsOwnDateWinsOverTheHopsDate() throws Exception {
        // the audit of 2026-12-05, S3: Pure's generated qualified property filters by its own argument alone
        // (legend-pure MilestoningStereotypeEnum.java:223, prop(td){$this.propAllVersions->filter(v|$v.businessDate
        // ->eq($td))}), whatever date the hop was read at; lite stamped the head's join by the hop's date
        Map<String, Object> cases = new LinkedHashMap<>();
        List<Object> earlier = new ArrayList<>();
        earlier.add(List.of(1L, "Widget v1"));
        earlier.add(List.of(2L, "Gadget"));
        earlier.add(java.util.Arrays.asList(3L, null));
        cases.put("|p::S.all()->project(~[id: s|$s.id,"
                + " d: s|$s.product(%2021-01-01).productDescription(%2016-06-01).description])->sort(~id->ascending())",
                earlier);
        List<Object> later = new ArrayList<>();
        later.add(List.of(1L, "Widget v2"));
        later.add(List.of(2L, "Gadget"));
        later.add(java.util.Arrays.asList(3L, null));
        cases.put("|p::S.all()->project(~[id: s|$s.id,"
                + " d: s|$s.product(%2016-06-01).productDescription(%2021-01-01).description])->sort(~id->ascending())",
                later);
        assertEquals(List.of(), wrongOf(DATED_HOP_MODEL, cases), "every case on every database");
    }

    /** The routes a navigation to a dated embedded head takes (the re-audit of 2026-12-05, S3): a temporal root and
     *  a propagated hop, an association, an exists over a to-many, a graph fetch's child. */
    private static final String ROUTES_MODEL = """
            ###Pure
            Class p::Q { qid: Integer[1]; products: p::P[*]; }
            Class p::R { rid: Integer[1]; sale: p::S[0..1]; }
            Class <<temporal.businesstemporal>> p::S { id: Integer[1]; product: p::P[0..1]; }
            Class <<temporal.businesstemporal>> p::P { productId: Integer[1]; productDescription: p::D[0..1]; }
            Class <<temporal.businesstemporal>> p::D { description: String[1]; }
            Class p::A { aid: Integer[1]; }
            Association p::A_P { a: p::A[0..1]; aProducts: p::P[*]; }
            ###Relational
            Database p::DB (
              Table RT (RID INTEGER PRIMARY KEY, SID INTEGER)
              Table ST (milestoning(business(BUS_FROM=s_from, BUS_THRU=s_thru)) ID INTEGER PRIMARY KEY, PID INTEGER, s_from TIMESTAMP, s_thru TIMESTAMP)
              Table PT (milestoning(business(BUS_FROM=p_from, BUS_THRU=p_thru)) PROD_ID INTEGER PRIMARY KEY, QID INTEGER, p_from TIMESTAMP, p_thru TIMESTAMP)
              Table QT (QID INTEGER PRIMARY KEY)
              Table AT (AID INTEGER PRIMARY KEY)
              Table PD (
                milestoning(business(BUS_FROM=from_z, BUS_THRU=thru_z))
                from_z TIMESTAMP PRIMARY KEY, thru_z TIMESTAMP, PROD_ID INTEGER PRIMARY KEY, DESCR VARCHAR(200))
              Join RS (RT.SID = ST.ID)
              Join SP (ST.PID = PT.PROD_ID)
              Join QP (QT.QID = PT.QID)
              Join AP (AT.AID = PT.QID)
              Join PDJ (PT.PROD_ID = PD.PROD_ID)
            )
            ###Mapping
            Mapping p::M (
              p::R: Relational { ~mainTable [p::DB] RT rid: RT.RID, sale: [p::DB]@RS }
              p::S: Relational { ~mainTable [p::DB] ST id: ST.ID, product: [p::DB]@SP }
              p::Q: Relational { ~mainTable [p::DB] QT qid: QT.QID, products: [p::DB]@QP }
              p::A: Relational { ~mainTable [p::DB] AT aid: AT.AID }
              p::P: Relational { ~mainTable [p::DB] PT productId: PT.PROD_ID,
                  productDescription ( description: [p::DB]@PDJ | PD.DESCR ) }
              p::A_P: Relational { AssociationMapping ( a: [p::DB]@AP, aProducts: [p::DB]@AP ) }
            )
            ###Connection
            RelationalDatabaseConnection p::C { store: p::DB; type: %s;
                specification: LocalH2 { testDataSetupCSV: 'default\\nRT\\nRID,SID\\n1,1\\n2,2\\n---\\ndefault\\nST\\nID,PID,s_from,s_thru\\n1,901,2000-01-01 00:00:00,9999-12-31 00:00:00\\n2,902,2000-01-01 00:00:00,9999-12-31 00:00:00\\n---\\ndefault\\nQT\\nQID\\n1\\n2\\n---\\ndefault\\nAT\\nAID\\n1\\n2\\n---\\ndefault\\nPT\\nPROD_ID,QID,p_from,p_thru\\n901,1,2000-01-01 00:00:00,9999-12-31 00:00:00\\n902,1,2000-01-01 00:00:00,9999-12-31 00:00:00\\n903,2,2000-01-01 00:00:00,9999-12-31 00:00:00\\n---\\ndefault\\nPD\\nfrom_z,thru_z,PROD_ID,DESCR\\n2020-01-01 00:00:00,9999-12-31 00:00:00,901,Widget v2\\n2015-01-01 00:00:00,2020-01-01 00:00:00,901,Widget v1\\n2015-01-01 00:00:00,9999-12-31 00:00:00,902,Gadget\\n'; };
                auth: DefaultH2; }
            ###Runtime
            Runtime p::RT { mappings: [p::M]; connections: [ p::DB: [ c0: p::C ] ]; }
            """;

    @Test
    void theHeadsOwnDateOnEveryRoute() throws Exception {
        // %2021 reads Widget v2 for 901, %2016 Widget v1; 902 is Gadget on both days, 903 has no description. Each of
        // these answered Widget v2 (or every version) on main where the head's %2016 means Widget v1
        Map<String, Object> cases = new LinkedHashMap<>();
        // (b) a temporal ROOT over the head, at the root and through a hop the root's date propagates to
        cases.put("|p::P.all(%2021-01-01)->project(~[id: p|$p.productId, d: p|$p.productDescription(%2016-06-01)"
                + ".description])->sort(~id->ascending())", List.of(List.of(901L, "Widget v1"), List.of(902L, "Gadget"),
                        java.util.Arrays.asList(903L, null)));
        cases.put("|p::S.all(%2021-01-01)->project(~[id: s|$s.id, d: s|$s.product.productDescription(%2016-06-01)"
                + ".description])->sort(~id->ascending())", List.of(List.of(1L, "Widget v1"), List.of(2L, "Gadget")));
        // (d) the association route, and an exists over a to-many: the head's version alone
        cases.put("|p::A.all()->project(~[id: a|$a.aid, d: a|$a.aProducts(%2021-01-01).productDescription(%2016-06-01)"
                + ".description])->sort([~id->ascending(), ~d->ascending()])", List.of(List.of(1L, "Gadget"),
                        List.of(1L, "Widget v1"), java.util.Arrays.asList(2L, null)));
        cases.put("|p::Q.all()->filter(q|$q.products(%2021-01-01)->exists(p|$p.productDescription(%2016-06-01)"
                + ".description == 'Widget v1'))->project(~[id: q|$q.qid])", List.of(List.of(1L)));
        cases.put("|p::Q.all()->filter(q|$q.products(%2021-01-01)->exists(p|$p.productDescription(%2016-06-01)"
                + ".description == 'Widget v2'))->project(~[id: q|$q.qid])", List.of());
        // (b) a temporal root over an EXTRA identity of a dated hop (the same hop read at two dates): the second
        // identity's head was stamped by its own date and again by the root's, and answered null (the round-3 audit, S2)
        cases.put("|p::S.all(%2021-01-01)->project(~[id: s|$s.id,"
                + " a: s|$s.product(%2021-01-01).productDescription(%2016-06-01).description,"
                + " b: s|$s.product(%2016-06-01).productDescription(%2016-06-01).description])->sort(~id->ascending())",
                List.of(List.of(1L, "Widget v1", "Widget v1"), List.of(2L, "Gadget", "Gadget")));
        List<String> wrong = wrongOf(ROUTES_MODEL, cases);
        // (c) a graph fetch's child: the head under the hop product (dated %2021 by the root) reads its own %2016
        String tree = "#{p::S{id, product{productId, productDescription(%2016-06-01){description}}}}#";
        for (var backend : TestBackends.inProcess()) {
            try (Connection connection = backend.open()) {
                String rows = String.valueOf(Lean.established(ROUTES_MODEL.formatted(backend.type()),
                        "|p::S.all(%2021-01-01)->graphFetch(" + tree + ")->serialize(" + tree + ")", "p::RT",
                        connection).rows());
                if (!rows.contains("\"description\":\"Widget v1\"") || rows.contains("Widget v2")) {
                    wrong.add(backend.type() + ": graph fetch -> " + rows);
                }
            }
        }
        // (a) two dated hops and a dotted membership over a to-many are refused by name, before and after: neither can
        // carry a dated head today
        Map<String, String> refused = new LinkedHashMap<>();
        refused.put("|p::R.all()->project(~[id: r|$r.rid,"
                + " d: r|$r.sale(%2021-01-01).product(%2021-01-01).productDescription(%2016-06-01).description])",
                "through an embedded/slot head is not supported yet");
        refused.put("|p::Q.all()->filter(q|$q.products(%2021-01-01).productDescription(%2016-06-01).description"
                + "->contains('Widget v1'))->project(~[id: q|$q.qid])", "set membership over the multi-hop to-many");
        for (var backend : TestBackends.inProcess()) {
            for (Map.Entry<String, String> r : refused.entrySet()) {
                try (Connection connection = backend.open()) {
                    wrong.add(backend.type() + ": " + r.getKey() + " answered "
                            + Lean.established(ROUTES_MODEL.formatted(backend.type()), r.getKey(), "p::RT", connection)
                                    .rows());
                } catch (com.legend.error.NotImplementedException e) {
                    if (!String.valueOf(e.getMessage()).contains(r.getValue())) {
                        wrong.add(backend.type() + ": " + r.getKey() + " refused otherwise: " + e.getMessage());
                    }
                }
            }
        }
        assertEquals(List.of(), wrong, "every case on every database");
    }

    private static List<String> wrongOf(String modelTemplate, Map<String, Object> cases) throws Exception {
        List<String> wrong = new ArrayList<>();
        for (var backend : TestBackends.inProcess()) {
            String model = modelTemplate.formatted(backend.type());
            for (Map.Entry<String, Object> c : cases.entrySet()) {
                try (Connection connection = backend.open()) {
                    Lean.Result r = Lean.established(model, c.getKey(), "p::RT", connection);
                    if (!c.getValue().equals(r.rows())) {
                        wrong.add(backend.type() + ": " + c.getKey() + " -> " + r.rows());
                    }
                } catch (RuntimeException e) {
                    wrong.add(backend.type() + ": " + c.getKey() + " -> " + e.getClass().getSimpleName() + ": "
                            + String.valueOf(e.getMessage()).lines().findFirst().orElse(""));
                }
            }
        }
        return wrong;
    }
}
