// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.json.Json;
import com.legend.planner.PlanningObserver;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Collections;
import java.util.Map;
import java.util.WeakHashMap;

/**
 * THE SERVER'S QUERY LOG ({@code legend-lite server --query-log FILE}; step 9's S11, 2026-11-30, the user: "for Observer
 * what is the cheapest useful thing we can do to use it in product"): every query the server plans from a model's text
 * and a query's text is appended to FILE as one JSON line, {@code {"model", "query", "runtime"}} -- the model as the
 * caller wrote it (a connection's credential by its name, never anything a vault resolves), the query's text, the
 * runtime's NAME. Off unless the command line names the file.
 *
 * <p>The planner's one typed hook ({@link PlanningObserver}, E-1 of the total-wall program, the user's ruling of
 * 2026-11-12: the planner keeps at most a typed observer, no file I/O, no diagnostics switch) is heard here, in the
 * server, which owns the file; the planner reads nothing back, so the log changes no plan. The lean-SQL sets' capture
 * in the core's tests writes its file through this same class (one writer of the line, the tests' and the product's),
 * so a log taken from a running server feeds the same measurements.
 */
public final class QueryLog implements PlanningObserver {

    private final Path file;

    /** Each model's and query's source text, by identity, held weakly: a line names them when the query is planned. */
    private final Map<Object, String> sources = Collections.synchronizedMap(new WeakHashMap<>());

    public QueryLog(Path file) {
        this.file = file;
    }

    @Override
    public void modelCompiled(ModelContext model, String text) {
        sources.put(model, text);
    }

    @Override
    public void queryTyped(TypedQuery query, String text) {
        sources.put(query, text);
    }

    /** One line, where the query and its model were both made from text here; a query made from another form (a
     *  protocol document, a typed tree) has no text to log and writes none. */
    @Override
    public void planned(TypedQuery query, @com.legend.base.Nullable String runtime) {
        String model = sources.get(query.context());
        String text = sources.get(query);
        if (model == null || text == null) {
            return;
        }
        String line = "{\"model\":\"" + Json.escape(model) + "\",\"query\":\"" + Json.escape(text) + "\",\"runtime\":\""
                + Json.escape(runtime == null ? "" : runtime) + "\"}\n";
        synchronized (this) {
            try {
                Files.writeString(file, line, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
