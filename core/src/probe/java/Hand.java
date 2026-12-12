// RECORD (2026-12-11): DuckDB's Arrow stream read with the JDK alone, no Arrow jar (HOMEWORK.md, section 3): the
//   Arrow C stream's three structs through java.lang.foreign, every buffer copied out as a socket write would. A
//   sketch: five formats, no checks of its own, and it reaches the driver's internal method by reflection. Scratch,
//   not built by Bazel, run after Spike made FILE:
//   java --enable-native-access=ALL-UNNAMED -cp <DuckDB's driver + this> Hand FILE RUNS [SQL]
//   Since 2026-12-12 the read is one method, read(connection, sql), that keeps nothing between calls, so the serving
//   path's baseline calls it on several threads at once (ServingBaselineProbeTest, HOMEWORK.md section 13).
import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_BYTE;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemorySegment;
import java.lang.invoke.MethodHandle;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import org.duckdb.DuckDBResultSet;

public class Hand {
    static final Linker LINKER = Linker.nativeLinker();
    static final FunctionDescriptor PULL = FunctionDescriptor.of(JAVA_INT, ADDRESS, ADDRESS);
    static final FunctionDescriptor RELEASE = FunctionDescriptor.ofVoid(ADDRESS);
    static final String ROWS = "SELECT ID, NAME, AMOUNT, TS, BUCKET FROM BENCH";

    /** Copies a native buffer out through {@code chunk}, as a socket write would: the bytes copied. */
    static long write(MemorySegment pointer, long bytes, byte[] chunk) {
        if (bytes == 0 || pointer.address() == 0) {
            return 0;
        }
        MemorySegment buffer = pointer.reinterpret(bytes);
        for (long at = 0; at < bytes; at += chunk.length) {
            int n = (int) Math.min(chunk.length, bytes - at);
            MemorySegment.copy(buffer, JAVA_BYTE, at, chunk, 0, n);
        }
        return bytes;
    }

    static long streamAddress(ResultSet rs, long batch) throws Exception {
        Field ref = DuckDBResultSet.class.getDeclaredField("resultRef");
        ref.setAccessible(true);
        Method stream = Class.forName("org.duckdb.DuckDBNative")
                .getDeclaredMethod("duckdb_jdbc_arrow_stream", ByteBuffer.class, long.class);
        stream.setAccessible(true);
        return (long) stream.invoke(null, ref.get(rs.unwrap(DuckDBResultSet.class)), batch);
    }

    /** Runs {@code sql} on {@code c} and reads its answer as DuckDB's Arrow stream, every buffer copied out:
     *  {rows, buffer bytes copied out}. {@code formats}, when given, takes the columns' Arrow format strings. */
    public static long[] read(Connection c, String sql, StringBuilder formats) throws Throwable {
        byte[] chunk = new byte[1 << 16];
        long rows = 0;
        long written = 0;
        try (Statement s = c.createStatement();
                ResultSet rs = s.executeQuery(sql);
                Arena arena = Arena.ofConfined()) {
            MemorySegment stream = MemorySegment.ofAddress(streamAddress(rs, 65536)).reinterpret(40);
            MethodHandle getSchema = LINKER.downcallHandle(stream.get(ADDRESS, 0), PULL);
            MethodHandle getNext = LINKER.downcallHandle(stream.get(ADDRESS, 8), PULL);
            // the schema: one format string a column
            MemorySegment schema = arena.allocate(72, 8);
            if ((int) getSchema.invokeExact(stream, schema) != 0) {
                throw new IllegalStateException("get_schema failed");
            }
            int columns = (int) schema.get(JAVA_LONG, 32);
            MemorySegment fields = schema.get(ADDRESS, 40).reinterpret(columns * 8L);
            String[] format = new String[columns];
            for (int i = 0; i < columns; i++) {
                MemorySegment field = fields.getAtIndex(ADDRESS, i).reinterpret(72);
                format[i] = field.get(ADDRESS, 0).reinterpret(64).getString(0);
            }
            LINKER.downcallHandle(schema.get(ADDRESS, 56), RELEASE).invokeExact(schema);
            if (formats != null) {
                formats.append(String.join(" ", format));
            }
            // the batches: each column's buffers, their lengths worked out from its format
            MemorySegment array = arena.allocate(80, 8);
            MethodHandle release = null;
            while (true) {
                if ((int) getNext.invokeExact(stream, array) != 0) {
                    throw new IllegalStateException("get_next failed");
                }
                MemorySegment releaser = array.get(ADDRESS, 64);
                if (releaser.address() == 0) {
                    break;
                }
                long n = array.get(JAVA_LONG, 0);
                MemorySegment cols = array.get(ADDRESS, 48).reinterpret(columns * 8L);
                for (int i = 0; i < columns; i++) {
                    MemorySegment col = cols.getAtIndex(ADDRESS, i).reinterpret(80);
                    if (col.get(JAVA_LONG, 16) != 0 || col.get(JAVA_LONG, 0) != n) {
                        throw new IllegalStateException("an offset or a length this sketch does not handle");
                    }
                    MemorySegment buffers = col.get(ADDRESS, 40).reinterpret(col.get(JAVA_LONG, 24) * 8);
                    written += write(buffers.getAtIndex(ADDRESS, 0), (n + 7) / 8, chunk);
                    String f = format[i];
                    if (f.equals("u")) {
                        MemorySegment offsets = buffers.getAtIndex(ADDRESS, 1).reinterpret((n + 1) * 4);
                        written += write(offsets, (n + 1) * 4, chunk);
                        written += write(buffers.getAtIndex(ADDRESS, 2), offsets.get(JAVA_INT, n * 4), chunk);
                    } else {
                        int width = f.equals("i") ? 4 : f.startsWith("d:") ? 16
                                : f.equals("l") || f.startsWith("ts") ? 8 : -1;
                        if (width < 0) {
                            throw new IllegalStateException("a format this sketch does not handle: " + f);
                        }
                        written += write(buffers.getAtIndex(ADDRESS, 1), n * width, chunk);
                    }
                }
                rows += n;
                if (release == null) {
                    release = LINKER.downcallHandle(releaser, RELEASE);
                }
                release.invokeExact(array);
            }
            LINKER.downcallHandle(stream.get(ADDRESS, 24), RELEASE).invokeExact(stream);
        }
        return new long[] {rows, written};
    }

    public static void main(String[] a) throws Throwable {
        int reps = Integer.parseInt(a[1]);
        String sql = a.length > 2 ? a[2] : ROWS;
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:" + a[0])) {
            for (int r = 0; r < reps; r++) {
                long t0 = System.nanoTime();
                StringBuilder formats = r == 0 ? new StringBuilder() : null;
                long[] read = read(c, sql, formats);
                if (formats != null) {
                    System.out.println("  formats: " + formats);
                }
                System.out.println("  by hand run " + r + ": " + read[0] + " rows in "
                        + (System.nanoTime() - t0) / 1_000_000 + " ms, " + read[1] + " buffer bytes copied out");
            }
        }
    }
}
