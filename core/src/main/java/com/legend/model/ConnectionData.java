// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.model;

import java.util.List;
import java.util.Objects;

/**
 * A CONNECTION'S DATA beyond its address (2026-12-06, the user: "yes put settings on the connection"; it replaces the
 * planner's PlanStyle parameter, docs/records/build-planstyle-delete-2026-12-06/PLAN.md): the session settings of its
 * database, which that database's dialect reads and the plan's target declares (legend-engine's H2 declares
 * {@code MODE=LEGACY} and {@code DEFAULT_NULL_ORDERING=HIGH}), and the name an object reference gives the connection
 * (2026-12-06, the user: "why dont we have a cheap version of that in the product too": a connection the model declares
 * is named by its model name, {@code ConnectionDefinition.modelName}, never its details). Pure's connection grammar
 * declares no settings, so a declared connection has none of its own; a door's connection data enters as an overlay of
 * its model's connections, made where the door makes its model ({@code PureModelContext.withConnectionData}), never
 * through the planner.
 *
 * @param sessionSettings      the session settings, in order: never none -- the product's are a named value,
 *                             {@link #PRODUCT_SESSION_SETTINGS}, so an overlay that declares none is refused by name (the
 *                             independent audit of 2026-12-06, 4a: no empty-means-the-product's)
 * @param objectReferenceName  the connection's name in an object reference; null where it has none a project resolves
 *                             (a reference over it is refused by name)
 */
public record ConnectionData(List<SessionSetting> sessionSettings, @com.legend.base.Nullable String objectReferenceName) {

    /** One session setting of a connection's database, by name. */
    public record SessionSetting(String name, String value) {
        public SessionSetting {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(value, "value");
        }
    }

    public ConnectionData {
        if (sessionSettings.isEmpty()) {
            throw new IllegalArgumentException("a connection's data declares no session settings: the product's are"
                    + " ConnectionData.PRODUCT_SESSION_SETTINGS, named, never none");
        }
        sessionSettings = List.copyOf(sessionSettings);
    }

    /** THE PRODUCT'S SESSION SETTINGS, the ones every connection the model declares carries (H2's own defaults,
     *  declared: {@code MODE=REGULAR}, {@code DEFAULT_NULL_ORDERING=LOW}, the audit's J22, ruled by the user
     *  2026-11-17; read by H2's dialect alone, the same values as {@code sql.dialect.H2.PRODUCT_SETTINGS}, which the
     *  SQL layer declares for itself -- held equal by {@code model.ProductSettingsTest}). */
    public static final List<SessionSetting> PRODUCT_SESSION_SETTINGS = List.of(new SessionSetting("MODE", "REGULAR"),
            new SessionSetting("DEFAULT_NULL_ORDERING", "LOW"));

    /** The product's session settings and no name: the session lite opens on a database no connection declares (a
     *  test's backend opens its sessions on it); never a declared connection's, which is named by its model name. */
    public static final ConnectionData PRODUCT = new ConnectionData(PRODUCT_SESSION_SETTINGS, null);

    /** A connection the model declares, as the model declares it: the product's session settings, and its model name
     *  as an object reference names it ({@code name}: an element's path, or where a runtime writes it,
     *  {@link ConnectionDefinition#inRuntime}). */
    public static ConnectionData declared(String name) {
        return new ConnectionData(PRODUCT_SESSION_SETTINGS, Objects.requireNonNull(name, "name"));
    }
}
