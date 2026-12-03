// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.integration;

/**
 * A SESSION FOR A SERVICE'S TEST: the database legend-engine's style declares. A service's test is a legend-engine
 * project's test (defect F09 of the one-edition program's census, fixed in its L4, 2026-12-03), so its plan declares
 * legend-engine's H2 settings ({@code MODE=LEGACY} and the rest, its connection's data since L6), and exec refuses a
 * session that has others ({@code JdbcStatements.verifySettings}). A backend whose database is the same under every
 * style opens its one. Until 2026-12-03 the stress corpus and two service tests opened the product's H2 here, and every
 * test of the stress corpus's H2 lane was refused (PR #148's CI).
 */
final class ServiceSessions {

    private ServiceSessions() {
    }

    /** A session on {@code backend} as a service's test runs on it, owned by the runner. */
    static com.legend.exec.Sessions.Session of(com.legend.testbackend.TestBackend backend) {
        try {
            return com.legend.testbackend.TestSessions.owning(
                    backend.open(com.legend.compat.EngineProjectAudience.BODY_STYLE));
        } catch (java.sql.SQLException e) {
            throw new com.legend.error.DataError(String.valueOf(e.getMessage()), e);
        }
    }
}
