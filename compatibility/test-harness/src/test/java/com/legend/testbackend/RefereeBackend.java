// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testbackend;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * The database the SQL-text replay referee runs on ({@code testplan.RefereeCopy.DATABASE}; {@link #instance}):
 * legend-engine's golden SQL is its text, run on sessions with the engine's own settings and extension functions, beside
 * a corpus session on any database. Its duties beyond a backend's: the referee's own sessions, and a mirror's replay of
 * a fixture the corpus set aside. Compatibility's test machinery since step 9's S7 (2026-11-30): until then a file of
 * the core's test backends, reached as {@code TestBackends.referee()}; only the harnesses under the compatibility rules
 * (the corpus, the core's edge tests) reach it now.
 */
public interface RefereeBackend extends TestBackend {

    /** The referee's database: legend-engine's own H2, 2.1.214, loaded apart from lite's (2.5.252) -- the referee
     *  stands in for the engine's database (the user, 2026-11-05; {@link EngineH2Referee}). */
    static RefereeBackend instance() {
        return EngineH2Referee.INSTANCE;
    }

    /** Whether its driver is on this classpath; without it the referee declines every replay, by name. */
    boolean available();

    /** A NEW referee session: a private in-memory instance named {@code name} (each mirror and replay names its own,
     *  so that none sees another's tables), with the engine's session settings and extension functions. */
    Connection openReferee(String name) throws SQLException;
}
