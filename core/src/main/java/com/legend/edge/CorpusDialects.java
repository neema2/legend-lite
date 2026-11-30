// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.edge;

import com.legend.model.ConnectionDefinition.DatabaseType;

/**
 * THE EDGE'S DUCKDB AND POSTGRES WITH THE CORPUS'S HOOKS (step 9's S11, 2026-11-30): what {@link PureText#withCorpusHooks}
 * hands the tests' harness for the two databases legend-engine's corpus is replayed on. Each is the edge's dialect of
 * the same name, its two spelling arms -- a raw statement's text, DuckDB's scan-order passes -- asked of the harness's
 * {@link CorpusHooks}, and nothing else; the edge's own dialects ({@link PureText#dialect}) run a raw statement as
 * written and order nothing. Until this slice the harness subclassed the edge's two dialects itself, which sharing
 * this package allowed; their constructors are this package's, and these two are the only subclasses
 * ({@code HookRulingTest}).
 */
final class CorpusDialects {

    private CorpusDialects() {
    }

    /** The edge's DuckDB, its raw statements and scan order the corpus's hooks'. */
    static final class DuckDb extends PureText.DuckDb {

        /** The harness's hooks, configuration handed once: no decision of a plan reads it. */
        private final CorpusHooks hooks;

        DuckDb(CorpusHooks hooks) {
            this.hooks = hooks;
        }

        @Override
        public String raw(String statement, @com.legend.base.Nullable String writtenFor) {
            return hooks.raw(DatabaseType.DuckDB, statement, writtenFor);
        }

        @Override
        protected java.util.List<com.legend.sql.SqlRewriter> scanOrderPasses() {
            return hooks.scanOrderPasses();
        }
    }

    /** The edge's Postgres, its raw statements the corpus's hooks'. */
    static final class Postgres extends PureText.Postgres {

        /** The harness's hooks, configuration handed once: no decision of a plan reads it. */
        private final CorpusHooks hooks;

        Postgres(CorpusHooks hooks) {
            this.hooks = hooks;
        }

        @Override
        public String raw(String statement, @com.legend.base.Nullable String writtenFor) {
            return hooks.raw(DatabaseType.Postgres, statement, writtenFor);
        }
    }
}
