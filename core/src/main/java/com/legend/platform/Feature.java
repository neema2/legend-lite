// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.platform;

/**
 * The engine's execution FEATURE FLAGS — {@code meta::pure::executionPlan::features::Feature}
 * (executionPlanFeature.pure), one closed enum, mirrored here member for member
 * (spec's {@code FeatureFlagParityTest} holds the two equal).
 *
 * <p>A flag is a COMPILE-TIME fact of one query's code: it rides an
 * {@code ExecutionOptionContext}'s {@code FeatureFlagOption} on the execute /
 * executionPlan call, or a {@code withFeatureFlags} call in the query, or a
 * runner's defaults ({@code ExecuteOptions.features}). The PLANNER reads it as a
 * fact of the program and settles a flagged statement's calls into the functions
 * the flag makes of them ({@code compiler.spec.edition.OfTheDatabase}; L4 of the
 * one-edition program, 2026-12-03, census C16c and C25): no flag reaches the
 * lowering. Every member states its consumer; a flag with none is LOUD when set
 * ({@link #answered}), never ignored.
 */
public enum Feature {
    /** The engine transforms enum values in SQL (on) or in Java after the
     *  query (off). EXECUTION only ever transforms in SQL ("Java orchestrates,
     *  the database executes"). Consumer: the PLAN-TEXT channel — off, the
     *  plan reads the raw column and the TDS tuple names the enumeration
     *  mapping (PlanEnumForm, PlanText); on, the decode stays in the SQL and
     *  the tuple carries no id. The engine's mapping-less executionPlan
     *  overload (a ->from query) sets it before routing. */
    PUSH_DOWN_ENUM_TRANSFORM,
    /** Variant-typed inputs to externalize / internalize (engine-internal
     *  programs; no corpus test sets it). No consumer: loud when set. */
    VARIANT_TYPE_AS_INPUT,
    /** Pre-#4900 equality: plain {@code =} where the platform emits
     *  IS NOT DISTINCT FROM. Consumer: the planner, which settles legend-engine's
     *  equality inside a store query into the database's plain {@code =}
     *  ({@code equalOfTheDatabase}); lite's and legend-pure's equality are Pure's,
     *  for which withFeatureFlags is the identity. The plan-template selector half
     *  of the engine's legacy behaviour is not carried. */
    LEGACY_SQL_NULL_UNSAFE_EQUALS,
    /** Pure's 0-based, end-exclusive substring indexes become SQL's 1-based
     *  start and length (the engine's processSubstr: literals folded,
     *  computed indexes as plus/minus). Consumer: the planner, which settles
     *  legend-engine's substring inside a store query into its substr, always
     *  corrected; lite's and legend-pure's substring are Pure's already. Off by
     *  default — "correcting substring unconditionally would change the results
     *  of existing queries" (the engine's own words). */
    CORRECT_SQL_SUBSTRING_INDEXING,
    /** Implicit sorts drop the NULLS clause and ride the database's native
     *  placement. Its only corpus witnesses are printer tests the platform
     *  walls, so no claim: loud when set. */
    USE_DB_NATIVE_IMPLICIT_NULL_ORDERING;

    /** The engine enum's fully qualified name. */
    public static final String FQN = "meta::pure::executionPlan::features::Feature";

    /** The flags the platform answers: substring's and equality's, settled by the planner, and the enum push-down, a
     *  no-op for execution. */
    private static final java.util.Set<Feature> ANSWERED = java.util.EnumSet.of(PUSH_DOWN_ENUM_TRANSFORM,
            LEGACY_SQL_NULL_UNSAFE_EQUALS, CORRECT_SQL_SUBSTRING_INDEXING);

    /** {@code flags}, refused by name where one has no consumer (a flag legend-engine honours and the platform
     *  silently ignored would be a false pass). */
    public static java.util.Set<Feature> answered(java.util.Set<Feature> flags) {
        for (Feature f : flags) {
            if (!ANSWERED.contains(f)) {
                throw new com.legend.error.NotImplementedException("feature flag " + f
                        + " is not implemented by the platform (nothing consumes it)");
            }
        }
        return flags;
    }
}
