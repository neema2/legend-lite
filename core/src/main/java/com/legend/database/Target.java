// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.database;

import com.legend.model.ConnectionDefinition;
import com.legend.model.ConnectionDefinition.DatabaseType;

import java.util.List;

/**
 * WHERE a query executes, as the compiler decides it from the compiled model ({@code Compiler.executesOn}) — the
 * decision upstream makes in plan generation ({@code connectionByElement}) before its executor opens a connection
 * (docs/PLAN_EXECUTION_SPLIT_AND_DATABASE_OWNER_2026_10_03.md C3b). The execution side opens what this names
 * ({@code com.legend.exec.Sessions}); a caller that hands its own session has it checked against {@link #type()}.
 */
public sealed interface Target {

    /** The database the query's SQL is written for and its session must be. */
    DatabaseType type();

    /** The session settings of the connection the query runs on (its connection's data, 2026-12-06): the
     *  connections' own, the platform's the product's ({@code ConnectionData.PRODUCT_SESSION_SETTINGS}, named). */
    List<com.legend.model.ConnectionData.SessionSetting> sessionSettings();

    /** The name an object reference read through this target gives its connection (its connection's data,
     *  2026-12-06): the connection's model name, or a door's name for it; refused by name where there is no one
     *  connection to name. */
    String objectReferenceName();

    /** The database the runtime's connections declare, with those connection definitions (distinct, sorted by name):
     *  every relational connection the runtime binds declares the same {@code type}. */
    record Declared(DatabaseType type, List<ConnectionDefinition> connections) implements Target {
        public Declared {
            connections = List.copyOf(connections);
            if (connections.isEmpty()) {
                throw new IllegalArgumentException("a declared target names at least one connection");
            }
            java.util.Set<List<com.legend.model.ConnectionData.SessionSetting>> settings = new java.util.LinkedHashSet<>();
            connections.forEach(c -> settings.add(c.data().sessionSettings()));
            if (settings.size() > 1) {
                throw new com.legend.error.NotImplementedException("the connections of one query declare different"
                        + " session settings " + settings + ": a query's statements are written for one session's");
            }
        }

        @Override
        public List<com.legend.model.ConnectionData.SessionSetting> sessionSettings() {
            return connections.get(0).data().sessionSettings();
        }

        @Override
        public String objectReferenceName() {
            java.util.Set<String> names = new java.util.TreeSet<>();
            for (ConnectionDefinition c : connections) {
                String name = c.data().objectReferenceName();
                if (name == null) {
                    throw new com.legend.error.NotImplementedException("an object reference names the connection it was"
                            + " read from by its model name, and the connection " + c.qualifiedName() + " has none a"
                            + " project resolves");
                }
                names.add(name);
            }
            if (names.size() != 1) {
                throw new com.legend.error.NotImplementedException("an object reference names the connection it was read"
                        + " from, and this query's runtime binds connections of " + names.size() + " names " + names
                        + ": which one a reference names is not decided yet");
            }
            return names.iterator().next();
        }
    }

    /** No database at all — the runtime binds only model data: the platform's own engine ({@link Databases#PLATFORM},
     *  SEMANTICS_REGISTER S27). */
    record Platform() implements Target {
        @Override
        public DatabaseType type() {
            return Databases.PLATFORM;
        }

        @Override
        public List<com.legend.model.ConnectionData.SessionSetting> sessionSettings() {
            return com.legend.model.ConnectionData.PRODUCT_SESSION_SETTINGS;
        }

        @Override
        public String objectReferenceName() {
            throw new com.legend.error.NotImplementedException("an object reference names the connection it was read"
                    + " from, and this query reads model data, no connection");
        }
    }
}
