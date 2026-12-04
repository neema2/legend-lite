// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.planner;

/**
 * A class PLANTED in the planner's package that extends the product's DuckDB, for one test alone:
 * {@code ArchitectureTest.theDialectRuleBitesAPlantedSubclass} shows {@code noDialectIsExtendedOutsideItsPackage} fails
 * on it (the one-edition program's raw-SQL build, 2026-12-04). A test class: the rule's real check reads the product's
 * classes, never this.
 */
public final class PlantedDialectSubclass extends com.legend.sql.dialect.DuckDb {
}
