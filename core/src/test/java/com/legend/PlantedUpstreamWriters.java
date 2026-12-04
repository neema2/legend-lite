// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.database.PlanStyle;
import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;

/**
 * A PLANTED VIOLATOR, a test class for {@code SystemArchitectureTest.theHookRuleBitesAPlantedStyle} alone: the plan
 * style's one hook, its writers, implemented outside {@code com.legend.edge} and {@code com.legend.compat}, which the hook
 * rule ({@code onlyTheEdgeImplementsTheHooksUpstreamSide}) names. Never used. (Build 4 of the one-edition program,
 * 2026-12-04: until then {@code PlantedUpstreamStyle}, a plan style implemented outside the edge; the style is a record
 * since, and its writers the one part a class can implement.)
 */
final class PlantedUpstreamWriters implements PlanStyle.Writers {

    @Override
    public SqlDialect of(DatabaseType type, java.util.List<SqlDialect.Setting> settings) {
        throw new UnsupportedOperationException("planted");
    }
}
