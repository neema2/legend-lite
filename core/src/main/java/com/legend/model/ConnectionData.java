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
 * @param sessionSettings      the session settings, in order; empty: the database's own as lite opens it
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
        sessionSettings = List.copyOf(sessionSettings);
    }

    /** No session settings of its own and no name: the product's session as lite opens one (a test's backend opens
     *  its sessions on it); never a declared connection's, which is named by its model name. */
    public static final ConnectionData DECLARED = new ConnectionData(List.of(), null);
}
