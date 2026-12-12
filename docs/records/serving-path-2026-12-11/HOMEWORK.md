# The serving path's homework: Jetty's jars, Arrow's jars, and DuckDB's Arrow stream read by hand (2026-12-11)

**Question** (the user, 2026-12-11): "we should LOOK at the arrow jars and see how helpful they actually are - I would
prefer if it was one single jar for jetty with zero transitive dependencies and one single stand alone arrow jar - we
have to do the homework on both".

**Answer.** Jetty 12's core is four jars and the slf4j API, nothing else, and its idle timeout does what
`WriteStall.java` does. Arrow's Java library is ten jars at the least, three of them Jackson, with a JVM flag, a native
library and JDK internals the JDK says it will remove; and it is not needed: DuckDB's Arrow stream read with the JDK
alone, in 117 lines, is as fast. The gain is DuckDB's export, about 10 times the JDBC read, whoever reads it.

The evidence for `docs/designs/2026-12-11-serving-path.md`; the plan of work is `PLAN.md` beside this. One cloud
session's measurements, each run listed; nothing here is a gate, and no test reads this folder. The three programs are
in `probes/`, as run.

## Where and with what

- A Linux x86-64 container, 4 cores, 15 GB, no other job running; the build's own JDK 25 (`remotejdk_25`).
- DuckDB's JDBC driver 1.5.6.0, the product's pinned jar. From Maven Central: Arrow Java 20.0.0, Jetty 12.1.16,
  slf4j-api 2.0.20, flatbuffers-java 25.2.10, Jackson 2.23.0 (its annotations jar is 2.23).
- The table is the Arrow scorecard's (`ArrowScorecardTest.generate`): 10,000,000 rows of `BIGINT`, `VARCHAR`,
  `DECIMAL(18,2)`, `TIMESTAMP` and an `INTEGER` with NULLs, in a DuckDB file. Each program reads it four times in one
  JVM.

## 1. Reading 10,000,000 rows by 5 columns

| How the rows are read | ms, the four runs | Jars beyond the driver |
|---|---|---|
| JDBC, a getter per cell (`Spike jdbc`) | 3922, 3698, 3694, 3688 | none |
| DuckDB's `arrowExportStream` into Arrow's library, batches counted (`Spike arrow-read`) | 620, 309, 310, 304 | 10 |
| The same, written as an IPC stream by Arrow's `ArrowStreamWriter`, 515,194,376 bytes (`Spike arrow-ipc`) | 830, 371, 357, 343 | 10 |
| DuckDB's stream by hand, every buffer copied out in 64 KiB pieces, 515,139,502 bytes (`Hand`) | 391, 284, 280, 275 | none |

Not measured here: lite's own path (the runner, the batches, `ArrowWriter`), HTTP, or a socket. The plan's figures for
those, on the contributor's machine, are 4.6 to 4.95 s for the raw JDBC read and 7.0 to 7.1 s through the runner and
`ArrowWriter` (`docs/ARROW_DATA_PATH_PLAN_2026_12_06.md`).

## 2. Arrow's Java library, 20.0.0, as run

**The jars the read and the IPC write need (10, 4,473 KB):** `arrow-c-data` 121 KB, `arrow-vector` 1,585,
`arrow-memory-core` 116, `arrow-memory-unsafe` 10, `arrow-format` 118, `flatbuffers-java` 108, `slf4j-api` 68,
`jackson-core` 589, `jackson-databind` 1,676, `jackson-annotations` 82.

- Each of `slf4j-api`, `flatbuffers-java`, `arrow-format` and `arrow-memory-unsafe`, taken away alone, fails the run
  (`NoClassDefFoundError` for the first three, `ExceptionInInitializerError` for the last).
- With `jackson-annotations` missing, the run fails reading the stream's schema: `Schema.<clinit>` builds a Jackson
  `ObjectMapper`, so Jackson loads with the first schema, whatever is asked of it. Of the classes loaded for the read
  and the write, Jackson's are 569 of 1,028 (`jackson-databind` 434, `jackson-core` 79, `jackson-annotations` 56;
  `arrow-vector` 287, `arrow-memory-core` 45, `arrow-format` 33, `arrow-c-data` 24, `flatbuffers-java` 10,
  `arrow-memory-unsafe` 3; the driver 33, `slf4j-api` 24).
- `commons-codec` and `jackson-datatype-jsr310`, which `arrow-vector` also declares, can go: the run passes without.
- Without `--add-opens=java.base/java.nio=ALL-UNNAMED` the import fails: `UnsupportedOperationException: sun.misc.Unsafe
  or java.nio.DirectByteBuffer.<init>(long, int) not available`.
- With it, JDK 25 prints: `WARNING: A terminally deprecated method in sun.misc.Unsafe has been called` ...
  `sun.misc.Unsafe::arrayBaseOffset has been called by org.apache.arrow.memory.util.MemoryUtil` ...
  `will be removed in a future release`.
- `arrow-c-data` carries a JNI library for four platforms: Linux x86-64 and arm64, macOS arm64, Windows x86-64. There
  is none for macOS x86-64.

## 3. DuckDB's Arrow stream read by hand (`probes/Hand.java`)

The driver's native method returns the address of an Arrow C stream (`ArrowArrayStream`: three C structs the Arrow
project publishes as a stable interface, for consumers without its library). `Hand` reads them through
`java.lang.foreign`: the schema once (a format string a column: `l u d:18,2,128 tsu: i` here), then each batch's
buffers, their lengths worked out from the format and the row count, copied out, and released. 117 lines of code, the
JDK and the driver's jar alone; it needs `--enable-native-access=ALL-UNNAMED`, which the driver's own JNI loading
already asks for (JDK 25, with the driver alone: `WARNING: Restricted methods will be blocked in a future release
unless native access is enabled`).

What the sketch does not settle:

- **Getting the stream out of the driver.** The driver's public `arrowExportStream(Object, long)` refuses anything but
  Arrow's own allocator: its bytecode looks up `org.apache.arrow.memory.BufferAllocator`,
  `org.apache.arrow.c.ArrowArrayStream` and `org.apache.arrow.c.Data` by name. The sketch reaches past it by
  reflection, to the private field `DuckDBResultSet.resultRef` and the package-private
  `DuckDBNative.duckdb_jdbc_arrow_stream(ByteBuffer, long)`.
- **The types.** Five formats, no nested type, no dictionary, a zero offset only.
- **The lengths.** It works them out itself, with no check beyond the JDK's own bounds on each segment.

The design takes neither way out of the JDBC driver. The warehouse server already reads DuckDB through its C library
(`warehouse/src/main/java/com/legend/warehouse/server/duck/`: "no JDBC, no reflection, no library beyond DuckDB's
own"), a chunk becoming Arrow buffers in one call, and the design gives core's DuckDB connector sessions on that
binding. What this sketch shows stands: the speed is DuckDB's export, and the JDK alone reads it.

## 4. Jetty 12.1.16's core, as run (`probes/JettySpike.java`)

**The jars (5, 2,324 KB):** `jetty-server` 690 KB, `jetty-http` 472, `jetty-io` 377, `jetty-util` 717, and `slf4j-api`
68. Their published dependencies are each other and `slf4j-api`; `jetty-jmx` is optional. Jetty publishes no single
jar. The probe ran on exactly these five, on Jetty's virtual-thread pool:

- A whole download: 524,288,099 bytes in 408 ms, the first byte at 97 ms, in a JVM just started.
- A reader that reads 1 KiB and stops, with the idle timeout set to 5 s: the server's write failed at 5,009 ms
  (`TimeoutException: Idle timeout expired: 5000/5000 ms`), and `/health` on other connections took 3 ms at worst
  meanwhile.
- With no slf4j backend it prints three lines (`No SLF4J providers were found` ...) and logs nothing.
- Classes loaded: 347 of the four jars' 1,222.
- In the four jars, by `javap`: `SslConnectionFactory`, `QoSHandler` (a limit on running requests, a bounded wait, a
  refusal status), `ThreadLimitHandler`, `ConnectionLimit`, `GracefulHandler`, `StatisticsHandler`, `SizeLimitHandler`,
  `GzipHandler`, `ForwardedRequestCustomizer`, `CustomRequestLog`, `VirtualThreadPool`;
  `HttpConfiguration.setIdleTimeout`, `setMinResponseDataRate`, `setMinRequestDataRate`, `setOutputBufferSize`.

Not run: TLS, the minimum data rate, `QoSHandler` under load, lite's own routes. HTTP/2 is not in these jars. For
comparison, not run: Tomcat's `tomcat-embed-core` 11.0.30 is one jar of 3,639 KB with the servlet API inside.

## 5. What the pinned cloud drivers hold (read from the jars, not run)

- **Snowflake 4.4.0** carries a shaded copy of Arrow's library (778 classes under
  `net/snowflake/client/jdbc/internal/apache/arrow/vector`); no class outside the shaded packages has Arrow in its name.
- **Databricks 3.4.3** carries 998 Arrow classes and reads its results as Arrow chunks
  (`com/databricks/jdbc/api/impl/arrow/ArrowResultChunk`); its public `IDatabricksResultSet` and `IDatabricksStatement`
  show no Arrow method.
- **BigQuery 1.6.0** has `BigQueryArrowResultSet`.
- **ClickHouse 0.10.0** has `ClickHouseFormat.ArrowStream` and `QueryResponse.getInputStream()`: the answer's bytes as
  the server sent them.

So three of them can receive an answer as Arrow and unpack it into an object a cell for JDBC; whether any hands the
batches over is not found in their public interfaces, and none was run.
