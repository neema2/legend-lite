// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.compiler.spec.SpecCompiler;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.List;

/**
 * THE TEST PLANNER'S QUESTIONS TO THE ENGINE-TEXT HOOK (census C4, the orchestrator's ruling of 2026-11-17): each asks
 * the run's options for the {@link EngineTestText} arm the tests' harness installed ({@link PlanningOptions#sqlTextArm};
 * the one-edition program's L8, 2026-12-02: until then the plan style was asked whether it answered the facet,
 * {@code PlanStyle.answers}, census C09). The product's arm ({@link NoEngineTestText#NONE}, every run's but the harness's
 * that asserts legend-engine's SQL text) answers "no" to each, so an engine-text assert takes the ordinary path and its
 * upstream text native is refused by name at lowering (an absent arm checked in each gate until the one-edition program's
 * audit, 2026-12-03). No knowledge of upstream's text here --
 * the gates themselves (which helpers are roots, what reaches upstream's text) are the arm's answers.
 */
final class EngineTextGates {

    private EngineTextGates() {
    }

    /** The engine-text arm the run's options carry: the harness's, or the product's, which claims nothing. */
    static EngineTestText facet(BodyDriver.ExecEnv env) {
        return env.options().sqlTextArm();
    }

    /** Whether {@code fqn} is an engine-text ROOT arm's helper. */
    static boolean isRoot(BodyDriver.ExecEnv env, @com.legend.base.Nullable String fqn) {
        return fqn != null && facet(env).isRoot(fqn);
    }

    /** Whether an equality's sides reach upstream's text. */
    static boolean reachesUpstreamText(BodyDriver.ExecEnv env, String name, boolean wantEqual, List<TypedSpec> args,
            List<TypedSpec> letPrefix, SpecCompiler specs) {
        return facet(env).reachesUpstreamText(name, wantEqual, args, letPrefix, specs);
    }

    /** The engine-text arm's check for {@code bare}: null where it judges none or does not claim it. */
    static HostSides.@com.legend.base.Nullable Check armFor(TypedSpec bare, List<TypedSpec> letPrefix,
            SpecCompiler specs, BodyDriver.ExecEnv env, AssertVerdicts.@com.legend.base.Nullable SpliceHook hook) {
        TextPlanned p = facet(env).plan(new TextAsk(bare, letPrefix, specs, env, hook));
        return p == null ? null : p.check;
    }

    /** Whether {@code check} is the arm's not-a-constant answer. */
    static boolean notAConstant(BodyDriver.ExecEnv env, HostSides.@com.legend.base.Nullable Check check) {
        return facet(env).notAConstant(check);
    }

    /** The side a not-a-constant check names (asked only where {@link #notAConstant} holds). */
    static String why(BodyDriver.ExecEnv env, HostSides.@com.legend.base.Nullable Check check) {
        return facet(env).why(check);
    }

    /** The statement origin put in force on {@code env}'s text collector: what was in force before, to restore; none
     *  where the environment carries no collector (no engine-text arm is planning). */
    static @com.legend.base.Nullable String marking(BodyDriver.ExecEnv env, String origin, boolean ifUnmarked) {
        TextCollector c = env.engineText();
        return c == null ? null : c.marking(origin, ifUnmarked);
    }

    /** The origin in force on {@code env}'s text collector restored to {@code prior}. */
    static void restoreMarking(BodyDriver.ExecEnv env, @com.legend.base.Nullable String prior) {
        TextCollector c = env.engineText();
        if (c != null) {
            c.restoreMarking(prior);
        }
    }

    // (planningCall and siteWords, a test body's recorder of its raise sites' words and the door's read of it:
    // deleted 2026-11-20 with stage B's B1 -- a body is planned in its style itself)

    // (sizeWords, a required side's refusal of no rows in the style's words: deleted with stage B's B1, 2026-11-20, errors as records --
    // the run raises the refusal as its record, worded by each audience after the run)
}
