// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.database.Databases;
import com.legend.database.Target;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * THE PRODUCT'S SESSION SETTINGS ARE ONE VALUE, NAMED (2026-12-06, the independent audit of the PlanStyle build, 4a):
 * the settings a declared connection carries ({@link ConnectionData#PRODUCT_SESSION_SETTINGS}) are H2's product settings
 * ({@code sql.dialect.H2.PRODUCT_SETTINGS}, which the SQL layer declares for itself, standalone), and a connection's data
 * that declares none is refused by name: no empty list stands for the product's.
 */
class ProductSettingsTest {

    @Test
    void theProductsSettingsAreH2sProductSettings() {
        assertEquals(Databases.PRODUCT_SETTINGS, Databases.settings(ConnectionData.PRODUCT_SESSION_SETTINGS));
        assertEquals(ConnectionData.PRODUCT_SESSION_SETTINGS, ConnectionData.declared("store::Conn").sessionSettings());
        assertEquals(ConnectionData.PRODUCT_SESSION_SETTINGS, new Target.Platform().sessionSettings());
    }

    @Test
    void noSettingsIsRefusedByName() {
        IllegalArgumentException data = assertThrows(IllegalArgumentException.class,
                () -> new ConnectionData(List.of(), "store::Conn"));
        assertTrue(data.getMessage().contains("PRODUCT_SESSION_SETTINGS"), data.getMessage());
        IllegalArgumentException settings = assertThrows(IllegalArgumentException.class,
                () -> Databases.settings(List.of()));
        assertTrue(settings.getMessage().contains("PRODUCT_SESSION_SETTINGS"), settings.getMessage());
    }
}
