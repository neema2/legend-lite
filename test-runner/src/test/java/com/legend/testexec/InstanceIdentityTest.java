// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexec;


import com.legend.testing.Lean;
import com.legend.testing.Program;
import com.legend.database.Databases;
import com.legend.testbackend.TestBackends;
import com.legend.testbackend.StorelessRuntime;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * F13 — SYNTHETIC INSTANCE IDENTITY (OPEN_REGISTER): a KEYLESS class
 * (no {@code <<equality.Key>>} tree) has ENGINE equality = instance
 * identity. Identity travels as DATA: the verdict lane's identity
 * layout adds a {@code __id} field minted deterministically per
 * CONSTRUCTION SITE (node), never per evaluation — a let-bound
 * instance equals itself, two textually distinct constructors never
 * equal, a copy is a NEW instance. Both channels carry the same rule:
 * the byte canon renders {@code {_type,_id}}, the host lattice
 * compares wire maps that include the id (content fabrication dead).
 */
// reads process-wide counters (CanonicalDivergence, Census) that every query bumps: runs alone if JUnit ever runs
// classes in parallel, so no other test's calls land between its reset and its assert (Bazel workplan P3-04, A9)
@org.junit.jupiter.api.parallel.Isolated
class InstanceIdentityTest {

    private static final String MODEL = """
            Class m::P
            {
              name: String[1];
            }
            Class m::K
            {
              <<equality.Key>> id: Integer[1];
              other: String[1];
            }
            Class m::KD
            {
              <<equality.Key>> d: Decimal[1];
            }
            Class m::KT
            {
              <<equality.Key>> at: DateTime[1];
            }
            Class m::Side
            {
              <<equality.Key>> sid: String[1];
            }
            Class m::Top
            {
              <<equality.Key>> name: String[1];
              <<equality.Key>> sides: m::Side[*];
              nick: String[0..1];
            }
            Class m::Sub extends m::Top
            {
              sides: m::Side[*];
              <<equality.Key>> n: Integer[1];
            }
            function meta::pure::functions::asserts::assertEquals(expected:Any[*], actual:Any[*]):Boolean[1]
            {
                assert(equal($expected, $actual), 'assert failed');
            }
            function meta::pure::functions::asserts::assertNotEquals(expected:Any[*], actual:Any[*]):Boolean[1]
            {
                assert(!equal($expected, $actual), 'assertNotEquals: both sides are equal');
            }
            function meta::pure::functions::asserts::assertEq(expected:Any[1], actual:Any[1]):Boolean[1]
            {
                assert(eq($expected, $actual), 'assert failed');
            }
            function meta::pure::functions::asserts::assert(condition:Boolean[1], message:String[1]):Boolean[1]
            {
                assert($condition, | $message);
            }
            """;

    private static Connection conn;

    @BeforeAll
    static void setUp() throws SQLException {
        conn = TestBackends.platform().open();
    }

    @AfterAll
    static void tearDown() throws SQLException {
        conn.close();
    }

    private static Lean.Result run(String query) throws SQLException {
        return Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM), query, StorelessRuntime.RUNTIME, conn);
    }

    @Test
    @DisplayName("a let-bound keyless instance equals ITSELF (identity)")
    void sameInstanceEqual() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let p = ^m::P(name='a'); assertEquals($p, $p);}")
                .value());
    }

    @Test
    @DisplayName("two constructor sites are DISTINCT instances even when"
            + " content-equal (the engine-FALSE the content fabrication hid)")
    void distinctSitesNotEqual() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|assertNotEquals(^m::P(name='a'), ^m::P(name='a'))}")
                .value());
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::P(name='a'); let b = ^m::P(name='a');"
                        + " assertNotEquals($a, $b);}").one());
    }

    @Test
    @DisplayName("a COPY is a NEW instance — its identity mints at the"
            + " copy site")
    void copyMintsNewIdentity() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let p = ^m::P(name='a'); let q = ^$p(name='a');"
                        + " assertNotEquals($p, $q);}").one());
    }

    @Test
    @DisplayName("eq() over keyless instances: identity is observable now"
            + " — the wire carries __id")
    void eqIdentity() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let p = ^m::P(name='a'); assertEq($p, $p);}").one());
        Exception e = assertThrows(Exception.class, () -> run(
                "{|let a = ^m::P(name='a'); let b = ^m::P(name='a');"
                        + " assertEq($a, $b);}"));
        // upstream's words under either judge (2026-11-04, the core parity program): '\nexpected: %r\nactual:   %r'
        // lite's own sentence: an identity assert names each instance by its class and identity (2026-11-17)
        assertTrue(e.getMessage().matches("expected: m::P \\(instance \\w+\\), actual: m::P \\(instance \\w+\\)"),
                e.getMessage());
    }

    @Test
    @DisplayName("KEYED classes are untouched: key-property equality,"
            + " no identity field")
    void keyedClassesKeyEquality() throws Exception {
        // same key, different non-key content: equal (engine rule)
        assertEquals(Boolean.TRUE, run(
                "{|assertEquals(^m::K(id=1, other='x'),"
                        + " ^m::K(id=1, other='y'))}").one());
        // the failing keyed compare fails LOUDLY (the byte verdict is
        // FALSE; the failure-message repr of instance maps is its own
        // pre-existing loud wall — either way, never a silent pass)
        Exception e = assertThrows(Exception.class, () -> run(
                "{|assertEquals(^m::K(id=1, other='x'),"
                        + " ^m::K(id=2, other='x'))}"));
        assertNotNull(e.getMessage());
    }

    @Test
    @DisplayName("a keyless ctor under a LAMBDA: each judge judges the pair (the host referee; the database judge's"
            + " identity canon)")
    void lambdaCtorDeclines() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let l = [1,2]->map(x|^m::P(name=$x->toString()));"
                        + " assertEquals($l, $l);}").one());
        // the database judge's identity canon carries each element's own identity (`<i2#1 ...>`, `<i2#2 ...>`) --
        // both judges answer `assertEquals($l->at(0), $l->at(1))` as distinct (measured 2026-11-04, the core parity
        // program). (2026-11-07, P1: the host judge's byte channel, whose decline this test counted, is deleted.)
    }

    @Test
    @DisplayName("F13c: eq inside a CONDITION is identity — content-equal"
            + " keyed instances are distinct objects")
    void eqInCondition() throws Exception {
        // mirrors PCT testEqNonPrimitive: side1/side2 content-identical
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::K(id=1, other='x');"
                        + " let b = ^m::K(id=1, other='x');"
                        + " assert(eq($a, $a) && !eq($a, $b));}").one());
    }

    @Test
    @DisplayName("a key is compared by its value inside a condition too: a Decimal by its number, a date-time by its"
            + " instant (the one equality, the edition program's step 6)")
    void aKeyIsComparedByItsValueInACondition() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::KD(d=1.0D);"
                        + " let b = ^m::KD(d=1.00D);"
                        + " assert(equal($a, $b) && ($a == $b));}").one());
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::KD(d=1.0D);"
                        + " let c = ^m::KD(d=1.5D);"
                        + " assert(!equal($a, $c) && ($a != $c));}").one());
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::KT(at=%2020-01-01T10:00:00.5);"
                        + " let b = ^m::KT(at=%2020-01-01T10:00:00.500);"
                        + " assert(equal($a, $b) && ($a == $b));}").one());
    }

    @Test
    @DisplayName("F13c: equal inside a CONDITION is the KEY relation —"
            + " non-key content is outside it, cross-class is false")
    void equalInCondition() throws Exception {
        // mirrors PCT testEqualNonPrimitive: right11 == right12 differ
        // ONLY in a non-key property
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::K(id=1, other='x');"
                        + " let b = ^m::K(id=1, other='y');"
                        + " assert(equal($a, $b) && ($a == $b));}").one());
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::K(id=1, other='x');"
                        + " let c = ^m::K(id=2, other='x');"
                        + " assert(!equal($a, $c) && ($a != $c));}").one());
        // cross-class: two unrelated classes are two types, so the comparison is a compile error (B3 step 5, the one
        // equality; the user's ruling of 2026-11-24 -- until then never equal by the engine's classifier rule)
        com.legend.error.ModelException refused = org.junit.jupiter.api.Assertions.assertThrows(
                com.legend.error.ModelException.class, () -> run(
                "{|let a = ^m::K(id=1, other='x');"
                        + " let p = ^m::P(name='x');"
                        + " assert(!equal($a, $p));}"));
        org.junit.jupiter.api.Assertions.assertTrue(refused.getMessage().contains("two values are equal only when"),
                refused.getMessage());
    }

    @Test
    @DisplayName("F13c: keyless equal/eq in a CONDITION are both identity")
    void keylessConditionIdentity() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::P(name='x'); let b = ^m::P(name='x');"
                        + " assert(equal($a, $a) && !equal($a, $b)"
                        + " && eq($a, $a) && !eq($a, $b));}").one());
    }

    @Test
    @DisplayName("F13c: nested to-many keys + the un-keyed redeclaration"
            + " SHADOW (engine _Class: simple properties filtered by"
            + " stereotype)")
    void keyShadowAndNestedKeys() throws Exception {
        // Top's keys = name + sides (class-typed to-many): key-equal
        // sides through KEY-equal (not identical) elements
        assertEquals(Boolean.TRUE, run(
                "{|let s1 = ^m::Side(sid='a'); let s2 = ^m::Side(sid='a');"
                        + " let t1 = ^m::Top(name='t', sides=[$s1]);"
                        + " let t2 = ^m::Top(name='t', sides=[$s2]);"
                        + " assert(equal($t1, $t2));}").one());
        // Sub REDECLARES sides WITHOUT the key stereotype: it stops
        // being a key — Subs differing only in sides stay equal, and n
        // (Sub's own key) still separates
        assertEquals(Boolean.TRUE, run(
                "{|let s1 = ^m::Side(sid='a'); let s3 = ^m::Side(sid='b');"
                        + " let u1 = ^m::Sub(name='t', n=1, sides=[$s1]);"
                        + " let u2 = ^m::Sub(name='t', n=1, sides=[$s3]);"
                        + " let u3 = ^m::Sub(name='t', n=2, sides=[$s1]);"
                        + " assert(equal($u1, $u2) && !equal($u1, $u3));}")
                .value());
    }

    @Test
    @DisplayName("F13c: contains/in over keyed instances is equal() per"
            + " element — a fresh key-matching instance IS contained")
    void containsIsKeyedEquality() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::K(id=1, other='x'); let b = ^m::K(id=2, other='y');"
                        + " assert([$a, $b]->contains(^m::K(id=1, other='z'))"
                        + " && !([$a, $b]->contains(^m::K(id=3, other='x'))));}")
                .value());
    }

    @Test
    @DisplayName("Pair-of-Pairs: substitution-aware key trees — a nested"
            + " Pair key leaf renders, never declines")
    void pairOfPairsKeys() throws Exception {
        // 2026-10-18 (step 6): the byte channel that rode the side query is retired; under the agreement gate the
        // database judge JUDGES the nested Pair pair (its key tree renders), never names it unjudged
        long judged = com.legend.testexecutionplan.VerdictCensus.sqlJudgedInDatabaseCount();
        long unjudged = com.legend.testexecutionplan.VerdictCensus.sqlUnjudgedCount();
        assertEquals(Boolean.TRUE, runBoth(
                "{|assert(equal(pair(pair(1, 'a'), 2),"
                        + " pair(pair(1, 'a'), 2)));}").one());
        assertEquals(Boolean.TRUE, runBoth(
                "{|assert(!equal(pair(pair(1, 'a'), 2),"
                        + " pair(pair(1, 'b'), 2)));}").one());
        // and through the VERDICT wrap (the zip family's shape):
        assertEquals(Boolean.TRUE, runBoth(
                "{|assertEquals(pair(pair(1, 'a'), 2),"
                        + " pair(pair(1, 'a'), 2))}").one());
        assertEquals(judged + 3, com.legend.testexecutionplan.VerdictCensus.sqlJudgedInDatabaseCount(),
                "Pair-of-Pairs must be JUDGED by the database judge: " + CanonicalDivergence.summary());
        assertEquals(unjudged, com.legend.testexecutionplan.VerdictCensus.sqlUnjudgedCount(),
                "Pair-of-Pairs must CLAIM, not decline: "
                        + CanonicalDivergence.summary());
    }

    /** Under the agreement gate (both judges; the plan path program's step 6, 2026-10-18). */
    private static Lean.Result runBoth(String query) throws SQLException {
        return Program.last(StorelessRuntime.with(MODEL, Databases.PLATFORM), query, StorelessRuntime.RUNTIME, conn,
                com.legend.testdoor.ExecuteOptions.NONE.withJudgeMode(
                        com.legend.testplan.PlanningOptions.JudgeMode.BOTH));
    }

    @Test
    @DisplayName("plain (rider-less) value reads keep the PLAIN layout —"
            + " no __id leaks into ordinary wire maps")
    void plainLaneUnperturbed() throws Exception {
        Object v = run(
                "{|^m::P(name='a')}").one();
        assertTrue(v instanceof java.util.Map<?, ?> m
                        && !m.containsKey("__id")
                        && "a".equals(m.get("name")),
                "plain-lane instance wire changed: " + v);
    }

    @Test
    @DisplayName("D91: equal over KEYED instances in VALUE position (the"
            + " execute path, no rider) is the KEY relation — non-key"
            + " content is outside it; the structural fallback that read"
            + " every field is gone")
    void keyedEqualInValuePosition() throws Exception {
        // same key, different non-key content: TRUE (the engine rule);
        // the old structural lowering compared 'other' and said FALSE
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::K(id=1, other='x');"
                        + " let b = ^m::K(id=1, other='y');"
                        + " equal($a, $b);}").one());
        // different key: FALSE
        assertEquals(Boolean.FALSE, run(
                "{|let a = ^m::K(id=1, other='x');"
                        + " let c = ^m::K(id=2, other='x');"
                        + " equal($a, $c);}").one());
    }

    @Test
    @DisplayName("D91: keyed membership in VALUE position rides the same"
            + " key canon")
    void keyedMembershipInValuePosition() throws Exception {
        assertEquals(Boolean.TRUE, run(
                "{|let a = ^m::K(id=1, other='x');"
                        + " [^m::K(id=1, other='y'), ^m::K(id=3, other='z')]"
                        + "->contains($a);}").one());
        assertEquals(Boolean.FALSE, run(
                "{|let a = ^m::K(id=9, other='x');"
                        + " [^m::K(id=1, other='y'), ^m::K(id=3, other='z')]"
                        + "->contains($a);}").one());
    }
}
