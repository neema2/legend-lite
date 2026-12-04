// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.error.NotImplementedException;
import com.legend.platform.Feature;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE PLANNER'S ONE PREPARATION OF AN ASSERT'S SIDE ({@link BodyPlanner#side}, {@link BodyPlanner#resolvedSide}; the
 * one-seam program's build 2 and its audit, 2026-12-04), at the planner's own entries: what it keeps for the resolver
 * and where a side's feature flags are settled.
 */
class OnePreparationTest {

    private static final String MODEL = "Class x::Firm { name: String[1]; }";

    private static TypedQuery typed(String body) {
        ModelContext ctx = Compiler.compileModel(MODEL);
        return Compiler.query(ctx, body);
    }

    private static PlanEnv env(TypedQuery q) {
        return ProductStatements.env(q.context(), null, Set.of(), Map.of(), com.legend.database.PlanStyle.PRODUCT);
    }

    /** A JSON source over a class the query maps from, its runtime built in the query. */
    private static final String JSON = """
            Class meta::external::store::model::ModelStore { }
            Class m::Raw { name: String[1]; }
            Class m::P { name: String[1]; }
            ###Mapping
            Mapping m::MM ( *m::P: Pure { ~src m::Raw name: $src.name } )
            """;

    /** ONE scope rule for a JSON source URL's template, the scan's and the substitution's: {@code ${n}} reads the
     *  query's own top-level let {@code n}, whatever lambda the template stands in -- a lambda's parameter named
     *  {@code n} does not hide it, as legend-engine's run gives a URL's template the query's top-level lets and never a
     *  lambda's parameter. So the scan reads it, and a side keeps the let for the resolver to write in. */
    @Test
    void aUrlTemplateReadsTheQuerysTopLevelLetWhateverLambdaItStandsIn() {
        TypedQuery q = Compiler.query(Compiler.compileModel(JSON), "{| let n = 'b'; ['a']->map(n | m::P.all()->from("
                + "m::MM, ^meta::core::runtime::Runtime(connectionStores = ^meta::core::runtime::ConnectionStore("
                + "element = ^meta::external::store::model::ModelStore(), connection ="
                + " ^meta::external::store::model::JsonModelConnection(class = m::Raw,"
                + " url = 'data:application/json,[{\"name\":\"${n}\"}]'))))->size());}");
        List<TypedSpec> body = q.body();
        assertTrue(com.legend.compiler.spec.typed.FreeVars.ofBodyReadingTrees(body.subList(1, 2)).contains("n"),
                "the template reads the top-level let");
        PlanEnv env = env(q);
        BodyPlanner.side(body.get(1), body.subList(0, 1), q.specs(), env, null);
        assertTrue(env.queryLets().containsKey("n"), env.queryLets().toString());
    }

    /** A side's flags are the flags its statements carry as written, settled where the side is resolved and only
     *  there: preparing a side whose let carries a flag nothing consumes refuses nothing (a side that folds, or a helper's
     *  root, is prepared and never resolved), and resolving it refuses the flag by name. */
    @Test
    void aSidesFlagsAreSettledWhereItIsResolvedAndOnlyThere() {
        TypedQuery q = typed("{| let t = 'x'->meta::pure::executionPlan::featureFlag::withFeatureFlags("
                + "meta::pure::executionPlan::features::Feature.VARIANT_TYPE_AS_INPUT); 'a' + 'b';}");
        List<TypedSpec> body = q.body();
        BodyPlanner.Inlined side = BodyPlanner.side(body.get(1), body.subList(0, 1), q.specs(), env(q), null);
        assertEquals(Set.of(Feature.VARIANT_TYPE_AS_INPUT), side.flags());
        NotImplementedException e = assertThrows(NotImplementedException.class,
                () -> BodyPlanner.resolvedSide(side, q.specs()));
        assertTrue(e.getMessage().contains("VARIANT_TYPE_AS_INPUT"), e.getMessage());
    }

    /** A side's own flag (a {@code withFeatureFlags} in the side itself) applies where the side is resolved, as a
     *  statement's own flag applies to the statement: the side carries it, and resolving it settles it (here a flag with
     *  no consumer, refused by name; until build 2 a side read no flag of its own). */
    @Test
    void aSidesOwnFlagAppliesWhereItIsResolved() {
        TypedQuery q = typed("{| ['a']->meta::pure::executionPlan::featureFlag::withFeatureFlags("
                + "meta::pure::executionPlan::features::Feature.VARIANT_TYPE_AS_INPUT)->size();}");
        List<TypedSpec> body = q.body();
        BodyPlanner.Inlined side = BodyPlanner.side(body.get(0), List.of(), q.specs(), env(q), null);
        assertEquals(Set.of(Feature.VARIANT_TYPE_AS_INPUT), side.flags());
        NotImplementedException e = assertThrows(NotImplementedException.class,
                () -> BodyPlanner.resolvedSide(side, q.specs()));
        assertTrue(e.getMessage().contains("VARIANT_TYPE_AS_INPUT"), e.getMessage());
    }

    /** The let rule, the half a side did not hold before build 2: a let the inlined side no longer reads free is not
     *  put in the environment -- bound in the resolver it would rename a lambda parameter of its name, seeded it would
     *  spend alias numbers -- here a let named like the filter's parameter, which the lambda shadows. (The other half, a
     *  let read only through a graph tree's argument or a JSON source URL's template still kept, is
     *  BodyRouterParityTest's graphFramePrograms and its JSON source URL template test.) */
    @Test
    void aLetTheSideNoLongerReadsIsNotKeptForTheResolver() {
        TypedQuery q = typed("{| let f = 'Bolt'; ['Acme', 'Bolt']->filter(f|$f == 'Acme')->size();}");
        List<TypedSpec> body = q.body();
        PlanEnv env = env(q);
        BodyPlanner.side(body.get(1), body.subList(0, 1), q.specs(), env, null);
        assertFalse(env.queryLets().containsKey("f"), env.queryLets().toString());
    }
}
