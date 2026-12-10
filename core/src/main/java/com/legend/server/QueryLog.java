// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.server;

import com.legend.TypedQuery;
import com.legend.compiler.element.ModelContext;
import com.legend.json.Json;
import com.legend.planner.PlanningObserver;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Collections;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * THE SERVER'S QUERY LOG ({@code legend-lite server --query-log FILE}; step 9's S11, 2026-11-30, the user: "for Observer
 * what is the cheapest useful thing we can do to use it in product"): every query the server plans from a model's text
 * and a query's text is appended to FILE as one JSON line, {@code {"model", "query", "runtime"}} -- the model as the
 * caller wrote it (a connection's credential by its name, never anything a vault resolves; but a credential the caller
 * wrote into the model's text is in that text, so a file the log makes is readable by its owner alone where the file
 * system says who may read), the query's text, the runtime's NAME. A model compiled over a library is logged as the one
 * text it is ({@code Compiler.compileModel(model, library)}). Off unless the command line names the file.
 *
 * <p>The planner's one typed hook ({@link PlanningObserver}, E-1 of the total-wall program, the user's ruling of
 * 2026-11-12: the planner keeps at most a typed observer, no file I/O, no diagnostics switch) is heard here, in the
 * server, which owns the file; the planner reads nothing back, so the log changes no plan. The planning thread only
 * hands a line over: one writer thread of the log's own appends it (the audit of step 9's S11, 2026-11-30, S3: a write
 * on the planning thread put file I/O inside planning, and a full disk failed every query). The file is opened when the
 * log is made, so a FILE that cannot be written refuses the server's start by name; a write that fails later is said
 * once on the standard error and stops the log, never a query. The lean-SQL sets' capture in the core's tests writes its
 * file through this same class (one writer of the line, the tests' and the product's), so a log taken from a running
 * server feeds the same measurements.
 */
public final class QueryLog implements PlanningObserver, AutoCloseable {

    /** The item that tells the writer to finish. */
    private static final Object END = new Object();

    /** An item that the writer answers once every line handed over before it is written and flushed. */
    private record Synced(java.util.concurrent.CountDownLatch done) {
    }

    private final Path file;

    private final Writer out;

    private final LinkedBlockingQueue<Object> lines = new LinkedBlockingQueue<>();

    private final Thread writer;

    /** Set by the writer when a write fails: the log has stopped, and planning hands it nothing more. */
    private final java.util.concurrent.atomic.AtomicBoolean stopped = new java.util.concurrent.atomic.AtomicBoolean();

    /** Each model's and query's source text, by identity, held weakly: a line names them when the query is planned. */
    private final Map<Object, String> sources = Collections.synchronizedMap(new WeakHashMap<>());

    /** The log of {@code file}, opened now for appending (made owner-only where the file system is POSIX's, if absent). */
    public QueryLog(Path file) {
        this.file = file;
        try {
            if (file.getFileSystem().supportedFileAttributeViews().contains("posix")) {
                try {
                    Files.createFile(file,
                            PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                } catch (FileAlreadyExistsException kept) {
                    // an existing file is appended to, as its owner left it
                }
            }
            this.out = Files.newBufferedWriter(file, StandardCharsets.UTF_8, StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException("the query log " + file + " cannot be written", e);
        }
        this.writer = new Thread(this::write, "legend-query-log");
        this.writer.setDaemon(true);
        this.writer.start();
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
     *  protocol document, a typed tree) has no text to log and writes none. Handed to the writer: nothing is written on
     *  the planning thread. */
    @Override
    public void planned(TypedQuery query, @com.legend.base.Nullable String runtime) {
        String model = sources.get(query.context());
        String text = sources.get(query);
        if (model == null || text == null || stopped.get()) {
            return;
        }
        lines.add("{\"model\":\"" + Json.escape(model) + "\",\"query\":\"" + Json.escape(text) + "\",\"runtime\":\""
                + Json.escape(runtime == null ? "" : runtime) + "\"}\n");
    }

    /** The writer: each line appended in the order planned, flushed whenever none waits. */
    private void write() {
        try {
            while (true) {
                Object item = lines.take();
                if (item == END) {
                    break;
                }
                if (item instanceof Synced synced) {
                    out.flush();
                    synced.done().countDown();
                    continue;
                }
                out.write((String) item);
                if (lines.isEmpty()) {
                    out.flush();
                }
            }
            out.close();
        } catch (IOException e) {
            stopped.set(true);
            // a reader waiting in sync() is answered now, never left to its minute (the final audit of step 9, 2026-12-01)
            for (Object item : lines) {
                if (item instanceof Synced synced) {
                    synced.done().countDown();
                }
            }
            lines.clear();
            try {
                out.close();
            } catch (IOException closing) {
                e.addSuppressed(closing);
            }
            System.err.println("legend-lite: the query log " + file + " stopped: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Returns once every line handed over so far is written and flushed (a reader of the file, the capture's test,
     *  reads after it); a log that has stopped or closed has nothing to write. */
    public void sync() {
        if (stopped.get() || !writer.isAlive()) {
            return;
        }
        Synced synced = new Synced(new java.util.concurrent.CountDownLatch(1));
        lines.add(synced);
        try {
            if (!synced.done().await(1, java.util.concurrent.TimeUnit.MINUTES) && !stopped.get()) {
                throw new IllegalStateException("the query log " + file + " did not write its lines in a minute");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Writes every line handed over so far and closes the file. */
    @Override
    public void close() {
        lines.add(END);
        try {
            writer.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
