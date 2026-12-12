// Step 8a's scratch probe (the serving path, 2026-12-12): DuckDB's C API through java.lang.foreign, the JDK alone.
// Run: java --enable-native-access=ALL-UNNAMED CProbe.java <libduckdb_java.so_...> <mode> [args]
// Every signature below is read from duckdb.h at the library's tag (v1.5.6 / v1.5.5). Not product code.

import static java.lang.foreign.ValueLayout.*;

import java.lang.foreign.*;
import java.lang.invoke.MethodHandle;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;

public class CProbe {
    static final Linker L = Linker.nativeLinker();
    static SymbolLookup lib;
    static final StructLayout RESULT = MemoryLayout.structLayout(JAVA_LONG, JAVA_LONG, JAVA_LONG, ADDRESS, ADDRESS, ADDRESS);
    static final long SCHEMA_SIZE = 72, ARRAY_SIZE = 80;

    static MethodHandle fn(String name, FunctionDescriptor d) {
        return L.downcallHandle(lib.find(name).orElseThrow(() -> new IllegalStateException("no " + name)), d);
    }

    static MethodHandle openExt, close, connect, disconnect, query, destroyResult, resultError, prepare, prepareError,
            destroyPrepare, executePrepared, executePreparedStreaming, fetchChunk, destroyChunk, arrowOptions,
            destroyArrowOptions, chunkToArrow, toArrowSchema, errorHas, errorMessage, destroyError, columnCount,
            columnName, columnLogicalType, destroyLogicalType, libraryVersion, release, typeId, bindValue, bindNull,
            createInt64, createDecimal, createDate, createTimestamp, createVarchar, createListValue, createLogicalType,
            destroyValue, bindInt64, resultIsStreaming, interrupt, rowsChanged, nparams, createDecimalType,
            paramType;

    static void load(Path p) {
        lib = SymbolLookup.libraryLookup(p, Arena.global());
        openExt = fn("duckdb_open_ext", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS, ADDRESS));
        close = fn("duckdb_close", FunctionDescriptor.ofVoid(ADDRESS));
        connect = fn("duckdb_connect", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS));
        disconnect = fn("duckdb_disconnect", FunctionDescriptor.ofVoid(ADDRESS));
        query = fn("duckdb_query", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS));
        destroyResult = fn("duckdb_destroy_result", FunctionDescriptor.ofVoid(ADDRESS));
        resultError = fn("duckdb_result_error", FunctionDescriptor.of(ADDRESS, ADDRESS));
        prepare = fn("duckdb_prepare", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS, ADDRESS));
        prepareError = fn("duckdb_prepare_error", FunctionDescriptor.of(ADDRESS, ADDRESS));
        destroyPrepare = fn("duckdb_destroy_prepare", FunctionDescriptor.ofVoid(ADDRESS));
        executePrepared = fn("duckdb_execute_prepared", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS));
        executePreparedStreaming = fn("duckdb_execute_prepared_streaming", FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS));
        fetchChunk = fn("duckdb_fetch_chunk", FunctionDescriptor.of(ADDRESS, RESULT));
        destroyChunk = fn("duckdb_destroy_data_chunk", FunctionDescriptor.ofVoid(ADDRESS));
        arrowOptions = fn("duckdb_connection_get_arrow_options", FunctionDescriptor.ofVoid(ADDRESS, ADDRESS));
        destroyArrowOptions = fn("duckdb_destroy_arrow_options", FunctionDescriptor.ofVoid(ADDRESS));
        chunkToArrow = fn("duckdb_data_chunk_to_arrow", FunctionDescriptor.of(ADDRESS, ADDRESS, ADDRESS, ADDRESS));
        toArrowSchema = fn("duckdb_to_arrow_schema", FunctionDescriptor.of(ADDRESS, ADDRESS, ADDRESS, ADDRESS, JAVA_LONG, ADDRESS));
        errorHas = fn("duckdb_error_data_has_error", FunctionDescriptor.of(JAVA_BOOLEAN, ADDRESS));
        errorMessage = fn("duckdb_error_data_message", FunctionDescriptor.of(ADDRESS, ADDRESS));
        destroyError = fn("duckdb_destroy_error_data", FunctionDescriptor.ofVoid(ADDRESS));
        columnCount = fn("duckdb_column_count", FunctionDescriptor.of(JAVA_LONG, ADDRESS));
        columnName = fn("duckdb_column_name", FunctionDescriptor.of(ADDRESS, ADDRESS, JAVA_LONG));
        columnLogicalType = fn("duckdb_column_logical_type", FunctionDescriptor.of(ADDRESS, ADDRESS, JAVA_LONG));
        destroyLogicalType = fn("duckdb_destroy_logical_type", FunctionDescriptor.ofVoid(ADDRESS));
        libraryVersion = fn("duckdb_library_version", FunctionDescriptor.of(ADDRESS));
        release = L.downcallHandle(FunctionDescriptor.ofVoid(ADDRESS));
        typeId = fn("duckdb_get_type_id", FunctionDescriptor.of(JAVA_INT, ADDRESS));
        bindValue = fn("duckdb_bind_value", FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG, ADDRESS));
        bindNull = fn("duckdb_bind_null", FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG));
        bindInt64 = fn("duckdb_bind_int64", FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG, JAVA_LONG));
        createInt64 = fn("duckdb_create_int64", FunctionDescriptor.of(ADDRESS, JAVA_LONG));
        createDecimal = fn("duckdb_create_decimal", FunctionDescriptor.of(ADDRESS,
                MemoryLayout.structLayout(JAVA_BYTE, JAVA_BYTE, MemoryLayout.paddingLayout(6), JAVA_LONG, JAVA_LONG)));
        createDate = fn("duckdb_create_date", FunctionDescriptor.of(ADDRESS, MemoryLayout.structLayout(JAVA_INT)));
        createTimestamp = fn("duckdb_create_timestamp", FunctionDescriptor.of(ADDRESS, MemoryLayout.structLayout(JAVA_LONG)));
        createVarchar = fn("duckdb_create_varchar_length", FunctionDescriptor.of(ADDRESS, ADDRESS, JAVA_LONG));
        createListValue = fn("duckdb_create_list_value", FunctionDescriptor.of(ADDRESS, ADDRESS, ADDRESS, JAVA_LONG));
        createLogicalType = fn("duckdb_create_logical_type", FunctionDescriptor.of(ADDRESS, JAVA_INT));
        createDecimalType = fn("duckdb_create_decimal_type", FunctionDescriptor.of(ADDRESS, JAVA_BYTE, JAVA_BYTE));
        destroyValue = fn("duckdb_destroy_value", FunctionDescriptor.ofVoid(ADDRESS));
        resultIsStreaming = fn("duckdb_result_is_streaming", FunctionDescriptor.of(JAVA_BOOLEAN, RESULT));
        interrupt = fn("duckdb_interrupt", FunctionDescriptor.ofVoid(ADDRESS));
        rowsChanged = fn("duckdb_rows_changed", FunctionDescriptor.of(JAVA_LONG, ADDRESS));
        nparams = fn("duckdb_nparams", FunctionDescriptor.of(JAVA_LONG, ADDRESS));
        paramType = fn("duckdb_param_type", FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_LONG));
    }

    static String text(MemorySegment s) {
        return s.equals(MemorySegment.NULL) ? null : s.reinterpret(Long.MAX_VALUE).getString(0);
    }

    // ---- database / connection -------------------------------------------------------------
    record Db(MemorySegment db) {}

    static MemorySegment open(String path) throws Throwable {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(ADDRESS), err = a.allocate(ADDRESS);
            MemorySegment pathC = path == null ? MemorySegment.NULL : a.allocateFrom(path);
            int st = (int) openExt.invokeExact(pathC, out, MemorySegment.NULL, err);
            if (st != 0) throw new IllegalStateException("open " + path + ": " + text(err.get(ADDRESS, 0)));
            return out.get(ADDRESS, 0);
        }
    }

    static MemorySegment conn(MemorySegment db) throws Throwable {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment out = a.allocate(ADDRESS);
            if ((int) connect.invokeExact(db, out) != 0) throw new IllegalStateException("connect");
            return out.get(ADDRESS, 0);
        }
    }

    static void closeDb(MemorySegment db) throws Throwable {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment p = a.allocate(ADDRESS);
            p.set(ADDRESS, 0, db);
            close.invokeExact(p);
        }
    }

    static void disconnectC(MemorySegment c) throws Throwable {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment p = a.allocate(ADDRESS);
            p.set(ADDRESS, 0, c);
            disconnect.invokeExact(p);
        }
    }

    static void exec(MemorySegment c, String sql) throws Throwable {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment res = a.allocate(RESULT);
            int st = (int) query.invokeExact(c, a.allocateFrom(sql), res);
            String e = st != 0 ? text((MemorySegment) resultError.invokeExact(res)) : null;
            destroyResult.invokeExact(res);
            if (st != 0) throw new IllegalStateException(sql + ": " + e);
        }
    }

    /** One text cell from a query (the first column of the first row), through the chunk API and Arrow. */
    static String scalarText(MemorySegment c, String sql) throws Throwable {
        List<String> out = new ArrayList<>();
        run(c, sql, false, (arr, n, fmt) -> {
            MemorySegment col = child(arr, 0);
            MemorySegment bufs = col.get(ADDRESS, 40).reinterpret(24);
            int[] offs = bufs.get(ADDRESS, 8).reinterpret(8).toArray(JAVA_INT);
            byte[] data = bufs.get(ADDRESS, 16).reinterpret(offs[1]).toArray(JAVA_BYTE);
            out.add(new String(data, java.nio.charset.StandardCharsets.UTF_8));
        });
        return out.isEmpty() ? null : out.get(0);
    }

    interface Chunk {
        void accept(MemorySegment array, long rows, List<String> formats) throws Throwable;
    }

    static MemorySegment opts(MemorySegment c, Arena a) throws Throwable {
        MemorySegment o = a.allocate(ADDRESS);
        arrowOptions.invokeExact(c, o);
        return o.get(ADDRESS, 0);
    }

    static void freeOpts(MemorySegment o) throws Throwable {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment p = a.allocate(ADDRESS);
            p.set(ADDRESS, 0, o);
            destroyArrowOptions.invokeExact(p);
        }
    }

    static void checkErr(MemorySegment err, String what) throws Throwable {
        if (err.equals(MemorySegment.NULL)) return;
        boolean has = (boolean) errorHas.invokeExact(err);
        String m = has ? text((MemorySegment) errorMessage.invokeExact(err)) : null;
        try (Arena a = Arena.ofConfined()) {
            MemorySegment p = a.allocate(ADDRESS);
            p.set(ADDRESS, 0, err);
            destroyError.invokeExact(p);
        }
        if (has) throw new IllegalStateException(what + ": " + m);
    }

    static MemorySegment child(MemorySegment arr, int i) {
        MemorySegment a = arr.reinterpret(ARRAY_SIZE);
        long n = a.get(JAVA_LONG, 32);
        return a.get(ADDRESS, 48).reinterpret(8 * n).getAtIndex(ADDRESS, i).reinterpret(ARRAY_SIZE);
    }

    /** Runs {@code sql} (prepared; streaming or materialized), each chunk as an Arrow array; the schema's formats. */
    static List<String> run(MemorySegment c, String sql, boolean streaming, Chunk sink) throws Throwable {
        try (Arena a = Arena.ofConfined()) {
            MemorySegment psOut = a.allocate(ADDRESS);
            int st = (int) prepare.invokeExact(c, a.allocateFrom(sql), psOut);
            MemorySegment ps = psOut.get(ADDRESS, 0);
            if (st != 0) throw new IllegalStateException(sql + ": " + text((MemorySegment) prepareError.invokeExact(ps)));
            try {
                return runPrepared(c, ps, streaming, sink, a);
            } finally {
                MemorySegment p = a.allocate(ADDRESS);
                p.set(ADDRESS, 0, ps);
                destroyPrepare.invokeExact(p);
            }
        }
    }

    static List<String> runPrepared(MemorySegment c, MemorySegment ps, boolean streaming, Chunk sink, Arena a) throws Throwable {
        MemorySegment res = a.allocate(RESULT);
        int st = streaming ? (int) executePreparedStreaming.invokeExact(ps, res) : (int) executePrepared.invokeExact(ps, res);
        if (st != 0) {
            String e = text((MemorySegment) resultError.invokeExact(res));
            destroyResult.invokeExact(res);
            throw new IllegalStateException("execute: " + e);
        }
        MemorySegment o = opts(c, a);
        try {
            long n = (long) columnCount.invokeExact(res);
            MemorySegment types = a.allocate(ADDRESS, n), names = a.allocate(ADDRESS, n);
            for (long i = 0; i < n; i++) {
                types.setAtIndex(ADDRESS, i, (MemorySegment) columnLogicalType.invokeExact(res, i));
                names.setAtIndex(ADDRESS, i, (MemorySegment) columnName.invokeExact(res, i));
            }
            MemorySegment schema = a.allocate(SCHEMA_SIZE, 8);
            checkErr((MemorySegment) toArrowSchema.invokeExact(o, types, names, n, schema), "to_arrow_schema");
            List<String> formats = new ArrayList<>();
            MemorySegment kids = schema.get(ADDRESS, 40).reinterpret(8 * n);
            for (int i = 0; i < n; i++) {
                MemorySegment k = kids.getAtIndex(ADDRESS, i).reinterpret(SCHEMA_SIZE);
                formats.add(text(k.get(ADDRESS, 8)) + "=" + text(k.get(ADDRESS, 0)) + formatKids(k));
            }
            MemorySegment rel = schema.get(ADDRESS, 56);
            if (!rel.equals(MemorySegment.NULL)) release.invokeExact(rel, schema);
            MemorySegment p = a.allocate(ADDRESS);
            for (long i = 0; i < n; i++) {
                p.set(ADDRESS, 0, types.getAtIndex(ADDRESS, i));
                destroyLogicalType.invokeExact(p);
            }
            MemorySegment array = a.allocate(ARRAY_SIZE, 8);
            while (true) {
                MemorySegment chunk = (MemorySegment) fetchChunk.invokeExact(res);
                if (chunk.equals(MemorySegment.NULL)) break;
                try {
                    checkErr((MemorySegment) chunkToArrow.invokeExact(o, chunk, array), "chunk_to_arrow");
                    try {
                        sink.accept(array, array.get(JAVA_LONG, 0), formats);
                    } finally {
                        MemorySegment r = array.get(ADDRESS, 64);
                        if (!r.equals(MemorySegment.NULL)) release.invokeExact(r, array);
                    }
                } finally {
                    p.set(ADDRESS, 0, chunk);
                    destroyChunk.invokeExact(p);
                }
            }
            return formats;
        } finally {
            freeOpts(o);
            destroyResult.invokeExact(res);
        }
    }

    static String formatKids(MemorySegment s) {
        long n = s.get(JAVA_LONG, 32);
        if (n == 0) return "";
        MemorySegment kids = s.get(ADDRESS, 40).reinterpret(8 * n);
        StringBuilder b = new StringBuilder("<");
        for (int i = 0; i < n; i++) {
            MemorySegment k = kids.getAtIndex(ADDRESS, i).reinterpret(SCHEMA_SIZE);
            if (i > 0) b.append(",");
            b.append(text(k.get(ADDRESS, 0))).append(formatKids(k));
        }
        return b.append(">").toString();
    }

    // ---- modes --------------------------------------------------------------------------------
    public static void main(String[] args) throws Throwable {
        load(Path.of(args[0]));
        System.out.println("library " + text((MemorySegment) libraryVersion.invokeExact()));
        switch (args[1]) {
            case "version" -> { }
            case "types" -> types();
            case "cost" -> cost(Long.parseLong(args[2]));
            case "nulls" -> nulls();
            case "gen" -> gen(args[2], Long.parseLong(args[3]));
            case "mem" -> mem(args[2], args[3].equals("streaming"));
            case "bind" -> bind();
            case "trap" -> trap(args[2]);
            case "txn" -> txn();
            case "nulltype" -> nullType();
            case "cancel" -> cancel();
            default -> throw new IllegalArgumentException(args[1]);
        }
    }

    /** The Arrow format of every column type lite's DuckDB answers carry, default options and lossless. */
    static void types() throws Throwable {
        MemorySegment db = open(null), c = conn(db);
        String sql = "SELECT TIMESTAMP '2024-01-01 00:00:00.123456' AS ts, TIMESTAMP_NS '2024-01-01 00:00:00.123456789' AS tns,"
                + " TIMESTAMPTZ '2024-01-01 00:00:00.123456+00' AS tstz, TIMESTAMP_S '2024-01-01 00:00:01' AS tss,"
                + " TIMESTAMP_MS '2024-01-01 00:00:00.123' AS tsms, DATE '2024-01-01' AS d, TIME '12:34:56.123456' AS t,"
                + " 1::TINYINT AS i8, 1::SMALLINT AS i16, 1::INTEGER AS i32, 1::BIGINT AS i64, 1::HUGEINT AS i128, 1::UBIGINT AS u64,"
                + " 1.5::FLOAT AS f32, 1.5::DOUBLE AS f64, 1.25::DECIMAL(18,2) AS dec18, 1.25::DECIMAL(38,10) AS dec38, 1.25::DECIMAL(4,2) AS dec4,"
                + " 'x' AS s, true AS b, '{\"a\":1}'::JSON AS j, gen_random_uuid() AS u, [1,2] AS l, {'a': 1} AS st, MAP {'k': 1} AS m,"
                + " 'ab'::BLOB AS bl, INTERVAL 1 DAY AS iv, [1,2]::INTEGER[2] AS arr, 1::UHUGEINT AS u128";
        System.out.println("default options:");
        for (String f : run(c, sql, false, (a, n, f2) -> { })) System.out.println("  " + f);
        exec(c, "SET arrow_lossless_conversion = true");
        System.out.println("arrow_lossless_conversion = true:");
        for (String f : run(c, sql, false, (a, n, f2) -> { })) System.out.println("  " + f);
        exec(c, "SET arrow_lossless_conversion = false");
        exec(c, "SET produce_arrow_string_view = true");
        System.out.println("produce_arrow_string_view = true:");
        for (String f : run(c, "SELECT 'x' AS s, 'ab'::BLOB AS bl", false, (a, n, f2) -> { })) System.out.println("  " + f);
        exec(c, "SET produce_arrow_string_view = false");
        exec(c, "SET arrow_large_buffer_size = true");
        System.out.println("arrow_large_buffer_size = true:");
        for (String f : run(c, "SELECT 'x' AS s, [1] AS l", false, (a, n, f2) -> { })) System.out.println("  " + f);
        exec(c, "SET arrow_large_buffer_size = false");
        // settings DuckDB reports for the Arrow export
        System.out.println("settings:");
        run(c, "SELECT name || '=' || value FROM duckdb_settings() WHERE name LIKE 'arrow%' OR name LIKE 'produce_arrow%' ORDER BY name", false, (arr, n, f) -> {
            MemorySegment col = child(arr, 0);
            MemorySegment bufs = col.get(ADDRESS, 40).reinterpret(24);
            int[] offs = bufs.get(ADDRESS, 8).reinterpret(4L * (n + 1)).toArray(JAVA_INT);
            byte[] data = bufs.get(ADDRESS, 16).reinterpret(offs[(int) n]).toArray(JAVA_BYTE);
            for (int i = 0; i < n; i++) System.out.println("  " + new String(data, offs[i], offs[i + 1] - offs[i]));
        });
        // a TIMESTAMP's buffer: microseconds; a TIMESTAMP_NS's: nanoseconds
        run(c, "SELECT TIMESTAMP '2024-01-01 00:00:00.123456' AS ts, TIMESTAMP_NS '2024-01-01 00:00:00.123456789' AS tns,"
                + " TIMESTAMPTZ '2024-01-01 00:00:00.123456+00' AS tstz", false, (arr, n, f) -> {
            for (int i = 0; i < 3; i++) {
                long v = child(arr, i).get(ADDRESS, 40).reinterpret(16).get(ADDRESS, 8).reinterpret(8).get(JAVA_LONG, 0);
                System.out.println("  value of " + f.get(i) + " = " + v);
            }
        });
        disconnectC(c);
        closeDb(db);
    }

    /** D20: each way of answering a TIMESTAMP column, on {@code rows} rows, the median of five runs each. */
    static void cost(long rows) throws Throwable {
        MemorySegment db = open(null), c = conn(db);
        exec(c, "SET TimeZone='UTC'");
        exec(c, "CREATE TABLE t AS SELECT TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (i % 86400) SECOND"
                + " + INTERVAL (i % 1000) MICROSECOND AS ts FROM range(" + rows + ") r(i)");
        long[] sink = {0};
        // (a) the unit follows the column: the chunk's microseconds read as they are (summed, so nothing is optimized away)
        Chunk follow = (arr, n, f) -> {
            MemorySegment v = child(arr, 0).get(ADDRESS, 40).reinterpret(16).get(ADDRESS, 8).reinterpret(8 * n);
            long s = 0;
            for (long i = 0; i < n; i++) s += v.getAtIndex(JAVA_LONG, i);
            sink[0] += s;
        };
        // (b) converted in bulk to nanoseconds into a heap long[] (a batch's column), refused outside the 64-bit range
        long[] heap = new long[4096];
        Chunk bulk = (arr, n, f) -> {
            MemorySegment v = child(arr, 0).get(ADDRESS, 40).reinterpret(16).get(ADDRESS, 8).reinterpret(8 * n);
            for (int i = 0; i < n; i++) heap[i] = Math.multiplyExact(v.getAtIndex(JAVA_LONG, i), 1000L);
            sink[0] += heap[(int) n - 1];
        };
        // (b') the same, the copy alone (no conversion): what a heap batch costs anyway
        Chunk copyOnly = (arr, n, f) -> {
            MemorySegment v = child(arr, 0).get(ADDRESS, 40).reinterpret(16).get(ADDRESS, 8).reinterpret(8 * n);
            MemorySegment.copy(v, JAVA_LONG, 0, heap, 0, (int) n);
            sink[0] += heap[(int) n - 1];
        };
        String[] names = {"a follow (TIMESTAMP, tsu as is)", "b' copy only", "b bulk x1000 multiplyExact", "c cast in SQL ::TIMESTAMP_NS"};
        long[][] ms = new long[4][7];
        for (int r = 0; r < 7; r++) {
            ms[0][r] = time(() -> run(c, "SELECT ts FROM t", false, follow));
            ms[1][r] = time(() -> run(c, "SELECT ts FROM t", false, copyOnly));
            ms[2][r] = time(() -> run(c, "SELECT ts FROM t", false, bulk));
            ms[3][r] = time(() -> run(c, "SELECT ts::TIMESTAMP_NS AS ts FROM t", false, follow));
        }
        System.out.println("rows " + rows + " (7 runs each, the first 2 dropped as warm-up; ms, median [min..max])");
        for (int k = 0; k < 4; k++) {
            long[] w = Arrays.copyOfRange(ms[k], 2, 7);
            long[] s = w.clone();
            Arrays.sort(s);
            System.out.println("  " + names[k] + ": " + s[2] + " [" + s[0] + ".." + s[4] + "]  runs " + Arrays.toString(w));
        }
        // the conversion alone, timed outside DuckDB: 10M multiplyExact over a heap long[]
        long[] big = new long[(int) Math.min(rows, 10_000_000L)];
        for (int i = 0; i < big.length; i++) big[i] = 1_704_067_200_000_000L + i;
        long[] alone = new long[7];
        for (int r = 0; r < 7; r++) {
            long t0 = System.nanoTime();
            long s = 0;
            for (int i = 0; i < big.length; i++) s += Math.multiplyExact(big[i], 1000L);
            alone[r] = (System.nanoTime() - t0) / 1_000_000;
            sink[0] += s;
        }
        System.out.println("  conversion alone over " + big.length + " longs in the heap: " + Arrays.toString(alone) + " ms");
        System.out.println("  (checksum " + sink[0] + ")");
        disconnectC(c);
        closeDb(db);
    }

    interface Timed {
        void run() throws Throwable;
    }

    static long time(Timed t) throws Throwable {
        long t0 = System.nanoTime();
        t.run();
        return (System.nanoTime() - t0) / 1_000_000;
    }

    /** Whether the bytes under a null slot change from run to run: each buffer of each chunk hashed, whole and with
     *  null slots masked, over three runs on fresh databases. */
    static void nulls() throws Throwable {
        List<String> runs = new ArrayList<>(), masked = new ArrayList<>(), under = new ArrayList<>(), chunkSizes = new ArrayList<>();
        for (int r = 0; r < 3; r++) {
            MemorySegment db = open(null), c = conn(db);
            MessageDigest whole = MessageDigest.getInstance("SHA-256"), valid = MessageDigest.getInstance("SHA-256"),
                    nullBytes = MessageDigest.getInstance("SHA-256");
            StringBuilder sizes = new StringBuilder();
            // the scorecard's NULL column, a decimal and a text column with NULLs; computed (not stored) so the vectors
            // are fresh buffers each run
            run(c, "SELECT CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(i % 1000 AS INTEGER) END AS bucket,"
                    + " CASE WHEN i % 7 = 0 THEN NULL ELSE CAST(i AS DECIMAL(18,2)) / 7 END AS amount,"
                    + " CASE WHEN i % 5 = 0 THEN NULL ELSE 'name' || i END AS name,"
                    + " CASE WHEN i % 3 = 0 THEN NULL ELSE TIMESTAMP '2024-01-01' + INTERVAL (i) SECOND END AS ts"
                    + " FROM range(100000) t(i) ORDER BY i", false, (arr, n, f) -> {
                sizes.append(n).append(' ');
                if (sizes.length() < 6) System.out.println("formats " + f);
                for (int col = 0; col < 4; col++) {
                    MemorySegment k = child(arr, col);
                    long nb = k.get(JAVA_LONG, 24);
                    MemorySegment bufs = k.get(ADDRESS, 40).reinterpret(8 * nb);
                    MemorySegment vbuf = bufs.get(ADDRESS, 0);
                    byte[] validity = vbuf.equals(MemorySegment.NULL) ? null : vbuf.reinterpret((n + 7) / 8).toArray(JAVA_BYTE);
                    if (col == 2) {   // text: offsets then bytes
                        int[] offs = bufs.get(ADDRESS, 8).reinterpret(4 * (n + 1)).toArray(JAVA_INT);
                        byte[] data = bufs.get(ADDRESS, 16).reinterpret(offs[(int) n]).toArray(JAVA_BYTE);
                        for (int o : offs) whole.update((byte) o);
                        whole.update(data);
                        for (int i = 0; i < n; i++) {
                            boolean present = validity == null || (validity[i >> 3] >> (i & 7) & 1) == 1;
                            valid.update((byte) (present ? 1 : 0));
                            if (present) valid.update(data, offs[i], offs[i + 1] - offs[i]);
                        }
                    } else {
                        int w = f.get(col).endsWith("=i") ? 4 : f.get(col).contains("=d:") ? 16 : 8;
                        byte[] data = bufs.get(ADDRESS, 8).reinterpret(w * n).toArray(JAVA_BYTE);
                        whole.update(data);
                        for (int i = 0; i < n; i++) {
                            boolean present = validity == null || (validity[i >> 3] >> (i & 7) & 1) == 1;
                            valid.update((byte) (present ? 1 : 0));
                            if (present) valid.update(data, i * w, w);
                            else nullBytes.update(data, i * w, w);
                        }
                    }
                    if (validity != null) whole.update(validity);
                }
            });
            runs.add(HexFormat.of().formatHex(whole.digest()).substring(0, 16));
            masked.add(HexFormat.of().formatHex(valid.digest()).substring(0, 16));
            under.add(HexFormat.of().formatHex(nullBytes.digest()).substring(0, 16));
            chunkSizes.add(Integer.toHexString(sizes.toString().hashCode()));
            disconnectC(c);
            closeDb(db);
        }
        System.out.println("whole buffers, three runs: " + runs);
        System.out.println("null slots masked, three runs: " + masked);
        System.out.println("bytes under null slots (fixed-width columns), three runs: " + under);
        System.out.println("chunk sizes' signature, three runs: " + chunkSizes);
        // the bytes under null slots of the INTEGER column, first chunk, as DuckDB leaves them
        MemorySegment db = open(null), c = conn(db);
        boolean[] once = {false};
        run(c, "SELECT CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(i % 1000 AS INTEGER) END AS bucket FROM range(100) t(i)", false, (arr, n, f) -> {
            if (once[0]) return;
            once[0] = true;
            MemorySegment bufs = child(arr, 0).get(ADDRESS, 40).reinterpret(16);
            int[] v = bufs.get(ADDRESS, 8).reinterpret(4 * n).toArray(JAVA_INT);
            System.out.println("INTEGER values under null slots 0,10,20,...: " + v[0] + "," + v[10] + "," + v[20] + "," + v[30]);
        });
        disconnectC(c);
        closeDb(db);
    }

    /** The scorecard's relation, {@code rows} rows, in a DuckDB file. */
    static void gen(String file, long rows) throws Throwable {
        MemorySegment db = open(file), c = conn(db);
        exec(c, "CREATE TABLE BENCH AS SELECT CAST(i AS BIGINT) AS ID, 'name' || CAST(i AS VARCHAR) AS NAME,"
                + " CAST(CAST(i AS DECIMAL(18,2)) / 7 AS DECIMAL(18,2)) AS AMOUNT,"
                + " TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (i % 86400) SECOND AS TS,"
                + " CASE WHEN i % 10 = 0 THEN NULL ELSE CAST(i % 1000 AS INTEGER) END AS BUCKET"
                + " FROM range(" + rows + ") t(i)");
        disconnectC(c);
        closeDb(db);
    }

    /** Every row of the file's relation read as Arrow chunks, materialized or streamed; times printed. Run under
     *  /usr/bin/time -l for the process's peak resident memory. */
    static void mem(String file, boolean streaming) throws Throwable {
        MemorySegment db = open(file), c = conn(db);
        long t0 = System.nanoTime();
        long[] rows = {0}, first = {-1};
        boolean[] isStreaming = {false};
        try (Arena a = Arena.ofConfined()) {
            MemorySegment psOut = a.allocate(ADDRESS);
            int st = (int) prepare.invokeExact(c, a.allocateFrom("SELECT * FROM BENCH"), psOut);
            if (st != 0) throw new IllegalStateException("prepare");
            runPrepared(c, psOut.get(ADDRESS, 0), streaming, (arr, n, f) -> {
                if (first[0] < 0) first[0] = (System.nanoTime() - t0) / 1_000_000;
                rows[0] += n;
            }, a);
        }
        System.out.println((streaming ? "streaming" : "materialized") + ": rows " + rows[0] + ", first chunk " + first[0]
                + " ms, all " + (System.nanoTime() - t0) / 1_000_000 + " ms");
        disconnectC(c);
        closeDb(db);
    }

    /** Binding the slot kinds the warehouse's binding lacks, through duckdb_bind_value. */
    static void bind() throws Throwable {
        MemorySegment db = open(null), c = conn(db);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment psOut = a.allocate(ADDRESS);
            String sql = "SELECT ?::VARCHAR AS dec_text, typeof(?) AS dec_type, ?::VARCHAR AS d, ?::VARCHAR AS ts,"
                    + " ?::VARCHAR AS lst, typeof(?) AS lst_type, len(?) AS empty_len, typeof(?) AS empty_type,"
                    + " ?::INTEGER IS NULL AS typed_null, ? = ANY([1,2,3]) AS any_bound";
            int st = (int) prepare.invokeExact(c, a.allocateFrom(sql), psOut);
            MemorySegment ps = psOut.get(ADDRESS, 0);
            if (st != 0) throw new IllegalStateException(text((MemorySegment) prepareError.invokeExact(ps)));
            System.out.println("nparams " + (long) nparams.invokeExact(ps) + "; param 1's type id " + (int) paramType.invokeExact(ps, 1L));
            // decimal 12.34 as DECIMAL(18,2): width, scale, hugeint (lower, upper)
            MemorySegment dec = a.allocate(MemoryLayout.structLayout(JAVA_BYTE, JAVA_BYTE, MemoryLayout.paddingLayout(6), JAVA_LONG, JAVA_LONG));
            dec.set(JAVA_BYTE, 0, (byte) 18);
            dec.set(JAVA_BYTE, 1, (byte) 2);
            dec.set(JAVA_LONG, 8, 1234L);
            dec.set(JAVA_LONG, 16, 0L);
            MemorySegment decV = (MemorySegment) createDecimal.invokeExact(dec);
            MemorySegment date = a.allocate(JAVA_INT);
            date.set(JAVA_INT, 0, 19723);   // 2024-01-01
            MemorySegment dateV = (MemorySegment) createDate.invokeExact(date);
            MemorySegment ts = a.allocate(JAVA_LONG);
            ts.set(JAVA_LONG, 0, 1_704_067_200_123_456L);
            MemorySegment tsV = (MemorySegment) createTimestamp.invokeExact(ts);
            MemorySegment bigint = (MemorySegment) createLogicalType.invokeExact(5);   // DUCKDB_TYPE_BIGINT
            MemorySegment items = a.allocate(ADDRESS, 3);
            for (int i = 0; i < 3; i++) items.setAtIndex(ADDRESS, i, (MemorySegment) createInt64.invokeExact((long) (i + 1)));
            MemorySegment listV = (MemorySegment) createListValue.invokeExact(bigint, items, 3L);
            MemorySegment none = a.allocate(ADDRESS);
            MemorySegment emptyV = (MemorySegment) createListValue.invokeExact(bigint, none, 0L);
            System.out.println("values dec=" + decV + " date=" + dateV + " ts=" + tsV + " list=" + listV + " empty=" + emptyV);
            int[] s = new int[10];
            s[0] = (int) bindValue.invokeExact(ps, 1L, decV);
            System.out.println("bound 1");
            s[1] = (int) bindValue.invokeExact(ps, 2L, decV);
            s[2] = (int) bindValue.invokeExact(ps, 3L, dateV);
            s[3] = (int) bindValue.invokeExact(ps, 4L, tsV);
            s[4] = (int) bindValue.invokeExact(ps, 5L, listV);
            s[5] = (int) bindValue.invokeExact(ps, 6L, listV);
            s[6] = (int) bindValue.invokeExact(ps, 7L, emptyV);
            s[7] = (int) bindValue.invokeExact(ps, 8L, emptyV);
            s[8] = (int) bindNull.invokeExact(ps, 9L);
            s[9] = (int) bindInt64.invokeExact(ps, 10L, 2L);
            System.out.println("bind states " + Arrays.toString(s));
            List<String> cells = new ArrayList<>();
            List<String> f = runPrepared(c, ps, false, (arr, n, fm) -> {
                for (int col = 0; col < fm.size(); col++) {
                    MemorySegment k = child(arr, col);
                    String fmt = fm.get(col);
                    MemorySegment bufs = k.get(ADDRESS, 40).reinterpret(8 * k.get(JAVA_LONG, 24));
                    if (fmt.endsWith("=u")) {
                        int[] offs = bufs.get(ADDRESS, 8).reinterpret(8).toArray(JAVA_INT);
                        cells.add(new String(bufs.get(ADDRESS, 16).reinterpret(offs[1]).toArray(JAVA_BYTE)));
                    } else if (fmt.endsWith("=b")) {
                        cells.add(String.valueOf((bufs.get(ADDRESS, 8).reinterpret(1).get(JAVA_BYTE, 0) & 1) == 1));
                    } else {
                        cells.add(fmt + ":" + bufs.get(ADDRESS, 8).reinterpret(8).get(JAVA_LONG, 0));
                    }
                }
            }, a);
            System.out.println("columns " + f);
            System.out.println("cells   " + cells);
        }
        disconnectC(c);
        closeDb(db);
    }

    /** The trap within ONE copy of the library: two in-memory opens, and one file opened twice. */
    static void trap(String file) throws Throwable {
        MemorySegment a = open(null), b = open(null);
        MemorySegment ca = conn(a), cb = conn(b);
        exec(ca, "CREATE TABLE seen AS SELECT 1 AS x");
        try {
            exec(cb, "SELECT * FROM seen");
            System.out.println("in-memory: the second open SEES the first's table");
        } catch (IllegalStateException e) {
            System.out.println("in-memory: the second open does not see the first's table (" + e.getMessage().lines().findFirst().orElse("") + ")");
        }
        // a second connection on the SAME database handle sees it
        MemorySegment ca2 = conn(a);
        exec(ca2, "SELECT * FROM seen");
        System.out.println("in-memory: a second connection on the same database handle sees it");
        MemorySegment f1 = open(file);
        try {
            MemorySegment f2 = open(file);
            System.out.println("file: a second open of the same file in this process SUCCEEDED (two engines on one file)");
            closeDb(f2);
        } catch (IllegalStateException e) {
            System.out.println("file: a second open of the same file in this process is refused: " + e.getMessage().lines().findFirst().orElse(""));
        }
        closeDb(f1);
    }

    /** The C type of a bare NULL column and of a column of a statement with a ? whose type waits on its value. */
    static void nullType() throws Throwable {
        MemorySegment db = open(null), c = conn(db);
        try (Arena a = Arena.ofConfined()) {
            MemorySegment res = a.allocate(RESULT);
            int st = (int) query.invokeExact(c, a.allocateFrom("SELECT NULL AS nul, NULL::INTEGER AS typed"), res);
            for (long i = 0; i < 2; i++) {
                MemorySegment t = (MemorySegment) columnLogicalType.invokeExact(res, i);
                System.out.println("column " + i + " type id " + (int) typeId.invokeExact(t));
            }
            destroyResult.invokeExact(res);
        }
        List<String> f = run(c, "SELECT NULL AS nul", false, (arr, n, fm) -> { });
        System.out.println("arrow " + f);
        disconnectC(c);
        closeDb(db);
    }

    /** Transactions: no C call; BEGIN/COMMIT/ROLLBACK as statements, and what an aborted transaction answers. */
    static void txn() throws Throwable {
        MemorySegment db = open(null), c = conn(db);
        exec(c, "CREATE TABLE t (x INTEGER)");
        exec(c, "BEGIN TRANSACTION");
        exec(c, "INSERT INTO t VALUES (1)");
        try {
            exec(c, "SELECT 1/0::INTEGER, error('boom')");
        } catch (IllegalStateException e) {
            System.out.println("failed in a transaction: " + e.getMessage().lines().findFirst().orElse(""));
        }
        try {
            exec(c, "SELECT 1");
            System.out.println("after a failure the transaction still runs statements");
        } catch (IllegalStateException e) {
            System.out.println("after a failure: " + e.getMessage().lines().findFirst().orElse(""));
        }
        exec(c, "ROLLBACK");
        System.out.println("rows after rollback: " + scalarText(c, "SELECT count(*)::VARCHAR FROM t"));
        disconnectC(c);
        closeDb(db);
    }

    /** duckdb_interrupt from a second thread: a long query stopped, how fast, with what error; then the connection again. */
    static void cancel() throws Throwable {
        MemorySegment db = open(null), c = conn(db);
        for (boolean streaming : new boolean[] {false, true}) {
            long[] t = new long[2];
            String[] err = new String[1];
            Thread runner = new Thread(() -> {
                t[0] = System.nanoTime();
                try {
                    run(c, "SELECT count(*) FROM range(20000000000) a", streaming, (arr, n, fmt) -> { });
                    err[0] = "(finished, no error)";
                } catch (Throwable e) {
                    err[0] = String.valueOf(e.getMessage()).lines().findFirst().orElse("");
                }
                t[1] = System.nanoTime();
            });
            runner.start();
            Thread.sleep(500);
            long at = System.nanoTime();
            interrupt.invokeExact(c);
            runner.join();
            System.out.printf("streaming=%s: ran %d ms before the interrupt; stopped %d ms after it; error: %s%n", streaming,
                    (at - t[0]) / 1_000_000, (t[1] - at) / 1_000_000, err[0]);
            System.out.println("  the connection afterwards: " + scalarText(c, "SELECT 'ok'"));
        }
        // a streamed result interrupted between chunks: the next fetch
        disconnectC(c);
        closeDb(db);
    }
}
