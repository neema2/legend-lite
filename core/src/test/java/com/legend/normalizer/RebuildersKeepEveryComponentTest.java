package com.legend.normalizer;

import com.legend.protocol.SourceInfo;
import com.legend.protocol.spec.AppliedProperty;
import com.legend.protocol.spec.CInteger;
import com.legend.protocol.spec.ColSpec;
import com.legend.protocol.spec.ColSpecArray;
import com.legend.protocol.spec.LambdaFunction;
import com.legend.protocol.spec.NewInstance;
import com.legend.protocol.spec.PureCollection;
import com.legend.protocol.spec.ValueSpecification;
import com.legend.protocol.spec.Variable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The rebuilders outside the name resolver keep every component (the NameResolver drops, 2, 2026-12-10).
 * RebuildGuardTest holds their constructor calls; these hold what no bytecode check sees (a literal {@code null} span
 * in a canonical call) and each rebuild's behaviour (a substituted embedded key, a module's unclaimed sections).
 */
class RebuildersKeepEveryComponentTest {

    private static final SourceInfo AT = new SourceInfo("t.pure", 1, 2, 3, 4);

    private static Variable x() {
        return new Variable("x", null, null);
    }

    // (ValueSpecification.withChildren's are WithChildrenFieldPreservationTest's, its W1.2 known defects fixed)

    // ---- SourceSubst: a body with its parameters substituted ----

    private static ValueSpecification subst(ValueSpecification v) {
        return com.legend.compiler.spec.SourceSubst.substitute(v, Map.of("x", new CInteger(7)));
    }

    @Test
    void substitutionKeepsAPropertyAccessesSpanAndOwner() {
        var r = (AppliedProperty) subst(new AppliedProperty(x(), "name", AT, "my::P"));
        assertEquals(new CInteger(7), r.receiver());
        assertEquals(AT, r.pos(), "the span: a literal null before");
        assertEquals("my::P", r.ownerClass());
    }

    @Test
    void substitutionKeepsANewInstancesMultiplicityArguments() {
        var ni = new NewInstance("my::P", List.of(), List.of("m"), List.of(new NewInstance.KeyBinding("k",
                new com.legend.protocol.spec.KeyExpression(x(), false, false))));
        assertEquals(List.of("m"), ((NewInstance) subst(ni)).typeMultiplicityArguments());
    }

    @Test
    void substitutionKeepsCollectionLambdaAndColumnArraySpans() {
        assertEquals(AT, ((PureCollection) subst(new PureCollection(List.of(x()), AT))).pos());
        var lf = new LambdaFunction(List.of(new Variable("y", null, null)), List.of(x()), AT);
        assertEquals(AT, ((LambdaFunction) subst(lf)).pos());
        var cs = new ColSpec("c", new LambdaFunction(List.of(), List.of(x()), AT), null, null, List.of(), false,
                AT, null, null, List.of(), List.of());
        assertEquals(AT, ((ColSpecArray) subst(new ColSpecArray(List.of(cs), AT))).pos());
    }

    // ---- Compiler.parseSources: a module of several files ----

    /** A section no grammar claims, in one file of several, is reported by the module (the merge dropped them). */
    @Test
    void aModuleReportsAFilesUnclaimedSection() {
        var module = com.legend.Compiler.parseSources(List.of(
                new com.legend.Compiler.ModelSource("a.pure", "###Pure\nClass my::A {}\n"),
                new com.legend.Compiler.ModelSource("b.pure", "###Pure\nClass my::B {}\n###NoSuchSection\nwhatever\n")),
                null, com.legend.testing.Platform.SUITE);
        assertEquals(List.of("NoSuchSection"),
                module.model().unclaimedSections().stream().map(u -> u.name()).toList());
    }

    // ---- StoreSubstitutionRewrite: an included mapping with its stores substituted ----

    /** An embedded block's {@code ~primaryKey} survives a store-substituting include, its store substituted with the
     *  rest: the two-argument rebuild dropped it. (No answer moved: the key is read after this only by a view's
     *  frame, and a substitution's new store includes the old, so a key the included mapping's own normalization
     *  accepts is accepted here too.) */
    @Test
    void aStoreSubstitutionKeepsAnEmbeddedKeySubstituted() {
        var emb = new com.legend.model.PropertyMapping.Embedded("firm",
                List.of(new com.legend.model.PropertyMapping.Column("name", "v::db1", "T", "fname")),
                List.of(new com.legend.model.RelationalOperation.ColumnRef("v::db1", "T", "fid")));
        var cm = new com.legend.model.ClassMapping.Relational("v::P", "p", null, true,
                new com.legend.model.LegacyMappingDefinition.TableReference("v::db1", "T"),
                null, false, List.of(), List.of(), List.of(emb), null, Map.of(), null);
        var r = (com.legend.model.ClassMapping.Relational) StoreSubstitutionRewrite.applyWith(cm,
                Map.of("v::db1", "v::db2"));
        var rEmb = (com.legend.model.PropertyMapping.Embedded) r.propertyMappings().get(0);
        assertEquals(List.of(new com.legend.model.RelationalOperation.ColumnRef("v::db2", "T", "fid")),
                rEmb.primaryKey());
        assertEquals("v::db2", ((com.legend.model.PropertyMapping.Column) rEmb.propertyMappings().get(0)).database());
    }
}
