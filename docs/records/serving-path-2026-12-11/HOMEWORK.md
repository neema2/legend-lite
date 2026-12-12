# The serving path's homework: Jetty's jars, Arrow's jars, and DuckDB's Arrow stream read by hand (2026-12-11)

**Question** (the user, 2026-12-11): "we should LOOK at the arrow jars and see how helpful they actually are - I would
prefer if it was one single jar for jetty with zero transitive dependencies and one single stand alone arrow jar - we
have to do the homework on both".

**Answer.** Jetty 12's core is four jars and the slf4j API, nothing else, and its idle timeout does what
`WriteStall.java` does. Arrow's Java library is ten jars at the least, three of them Jackson, with a JVM flag, a native
library and JDK internals the JDK says it will remove; and it is not needed: DuckDB's Arrow stream read with the JDK
alone, in 117 lines, is as fast. The gain is DuckDB's export, about 10 times the JDBC read, whoever reads it.

The evidence for `docs/designs/2026-12-11-serving-path.md`; the plan of work is `PLAN.md` beside this. Two cloud
sessions' measurements (sections 1 to 5 on 2026-12-11; sections 6 to 12, the clean-sheet review's spikes, on
2026-12-12), each run listed; nothing here is a gate, and no test reads this folder. The programs are in `probes/`,
as run.

**What the review's spikes added** (sections 6 to 10). A DuckDB answer read through JDBC is built whole in native
memory before its first row, outside the heap the scorecard caps; one connection property makes it a cursor, and the
server's and exec's tests pass with it on. Jetty does not tell a handler that its client left while the query runs; a
watch of the connection does, and a cancel stopped DuckDB in 2 ms. Jetty's idle timeout fires while a handler is still
computing, so it is not `WriteStall`'s equal as it stands. And the tests hold DuckDB as a JDBC connection at several
hundred call sites, which is the size of the step that takes JDBC away.

**What sections 11 and 12 added.** Jetty limits the data routes alone by a setting, and a request that waits its turn
holds no thread. Its minimum response rate cannot tell a slow reader from a slow query, so a reader that is slow but
never stops is bounded by the run's deadline, not by Jetty. Over HTTP/2 Jetty itself reports a client that leaves;
HTTP/1.1, where it does not, stays the protocol every client has.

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

Not run: TLS, lite's own routes (the minimum data rate and `QoSHandler` under load were run later: section 11).
HTTP/2 is not in these jars (three more hold it: section 12). For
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

## 6. Where a DuckDB answer lives while JDBC reads it (`probes/MemProbe.java`, 2026-12-12)

The same table (section 1's five columns, 10,000,000 rows, a DuckDB file), read through the pinned JDBC driver with a
getter per cell, one JVM a run, the heap capped at 256 MB (`-Xmx256m`), so resident memory beyond the heap is DuckDB's
own. Resident memory is `VmRSS` and its peak `VmHWM`, from `/proc/self/status`; before the query each run stood at 92
MB. `stream` is the driver's connection property `jdbc_stream_results=true`.

| Mode | `executeQuery` returned | First row | Last row | Resident after `executeQuery` | Peak resident |
|---|---|---|---|---|---|
| default | 122, 129 ms | 130, 138 ms | 5,287, 4,912 ms | 588, 588 MB | 718, 719 MB |
| stream | 2, 2 ms | 12, 11 ms | 5,682, 5,075 ms | 98, 97 MB | 293, 294 MB |
| default, `ORDER BY ID` | 301, 314 ms | 309, 323 ms | 5,052, 5,136 ms | 1,094, 1,095 MB | 1,204, 1,214 MB |
| stream, `ORDER BY ID` | 187, 184 ms | 195, 192 ms | 5,488, 5,203 ms | 667, 667 MB | 800, 801 MB |

Two runs a mode are listed; three earlier runs that day read the same within a few MB (default 717 to 725 MB at peak
and 214 to 415 ms to `executeQuery`'s return, stream 296 MB, the sorted reads 1,184 and 802 MB).

- By default the driver has the whole answer in DuckDB's memory when `executeQuery` returns: about 500 MB for this
  answer, none of it in the JVM's heap. The scorecard's capped-heap test (`ArrowScorecardHeapTest`, 10M rows in a 256 MB
  heap) cannot see it.
- With streamed results the first row comes at 11 to 12 ms and the peak is 294 MB (DuckDB's buffers for the scan, not
  the answer).
- A sort holds its input whatever the mode: that is the engine's own memory, bounded by the engine's `memory_limit`
  (the plan's step 6), not by the read.
- The read's time is the same in every mode: the cost is JDBC's getter per cell (section 1).

## 7. DuckDB's streamed results under lite's own tests (`probes/stream-results.diff`, 2026-12-12)

The property of section 6 switched on for every DuckDB connection core opens (the diff in `probes/`: two hunks, eight
added lines, on main at `3df813cd`, never committed), then:

- `bazel test //core:arrow_scorecard_test //core:arrow_scorecard_heap_test //core:core_tests_server
  //core:core_tests_exec`: 4 of 4 targets pass.
- `bazel test //core:arrow_scorecard_timing_test`, alone, one run: passes; first byte 9, speed 177, concurrent 38,
  run-ahead 12 (without the property, the same day: 8, 206, 27, 11; speed's and concurrency's spread between runs is
  wider than these differences, `PLAN.md` section 6).

Not run: PCT, the corpus, the test runner, compatibility (a draft PR's CI runs those). A streamed result lives on its
connection until it is read or closed, so a second statement sent on that connection meanwhile would end it: these four
targets did not show one, and the step that turns the property on must show there is none.

## 8. A client that leaves while its query runs (`probes/CancelSpike.java`, 2026-12-12)

Jetty 12.1.16's four core jars, `slf4j-api` and the pinned DuckDB JDBC driver. A handler runs a query DuckDB works on
for minutes before its one row (`SELECT sum(hash(i) % 7) FROM range(400000000000) t(i)`); the client sends its request
over HTTP/1.1, waits 2 s with nothing answered, and closes its connection. Three modes, one JVM each:

| Mode | The client closed at | Jetty's failure listener | Our watch of the channel | The query |
|---|---|---|---|---|
| nothing done | 2,004 ms | never fired (20 s) | not set | still running 20 s later; `/health` 13 ms meanwhile |
| `Statement.cancel()` from Jetty's failure listener (`Request.addFailureListener`) | 2,003 ms | never fired (20 s) | not set | still running 20 s later; `/health` 15 ms meanwhile |
| `Statement.cancel()` from a watch of the connection's channel | 2,003 ms | never fired | fired at 2,003 ms | ended at 2,005 ms: `SQLTimeoutException: INTERRUPT Error: Interrupted!` |

- Over HTTP/1.1 Jetty reads nothing from a connection while its handler has not asked for more, so it does not learn
  that the client left until the handler writes. Today's JDK server is the same.
- The watch: the connection's `SocketChannel` (`SocketChannelEndPoint.getChannel()`) registered for `OP_READ` with a
  selector of our own while the answer is owed; readable then means the client closed, half-closed, or sent a second
  request before its answer (pipelining, which no client of ours does). The transport module owns it; nothing of it
  reaches core but "the client is gone".
- DuckDB stopped 2 ms after `Statement.cancel()`, from another thread, in the middle of a scan.
- Not run: TLS (a readable channel there may be a TLS record, not a close), a client that half-closes and still
  reads, the other drivers' `cancel`. HTTP/2, where Jetty is told itself: section 12.

## 9. Jetty's idle timeout while a handler computes (`probes/IdleSpike.java`, 2026-12-12)

The design's first draft set Jetty's idle timeout in `WriteStall`'s place. `WriteStall` times socket writes alone; an
idle timeout counts every quiet period. The connector's idle timeout at 3 s, a handler that computes for 8 s (nothing
read, nothing written) and then answers; one request, one JVM a mode:

| The handler registers | What Jetty did at 3 s | The answer |
|---|---|---|
| nothing | nothing the handler or the client saw | 200, whole, at 8,064 ms |
| a failure listener | called it at 3,063 ms with `TimeoutException: Idle timeout expired: 3000/3000 ms` | 200, whole, at 8,072 ms |
| an idle-timeout listener answering false (`Request.addIdleTimeoutListener`) | called it at 3,050 and 6,050 ms | 200, whole, at 8,062 ms |

**The same between two writes** (the PR's audit asked, 2026-12-12; `IdleSpike <mode> gap`): the handler writes and
flushes a first batch, computes 8 s, then writes the rest.

| The handler registers | What Jetty did in the gap | The answer |
|---|---|---|
| nothing | nothing the handler or the client saw | first byte at 74 ms; 200, whole, at 8,080 ms |
| a failure listener | called it at 3,073 ms with `TimeoutException: Idle timeout expired: 3000/3000 ms` | whole at 8,073 ms |
| an idle-timeout listener answering false | called it at 3,103 and 6,103 ms | whole at 8,105 ms |
| an idle-timeout listener answering false before the first write and true after it ("strict") | called it at 3,077 and 6,077 ms; the failure listener at 3,079 ms with the `TimeoutException` | whole at 8,079 ms |

- So the idle timeout fires for a request that is only computing, before its first write and between two writes
  alike, and reports it as a failure to a listener that asks for failures. In every run the answer still went out
  whole. Section 4's run stands: a write that makes no progress for the idle timeout fails.
- For the adapter: a quiet period is not a failure whenever no write is pending (the idle-timeout listener answers
  false then, before the first write and between batches); a failure listener must not take a `TimeoutException` of
  this kind for a client that left, and must not cancel a run on it (the plan's step 3); what bounds the computing is
  the run's deadline, not the idle timeout.
- A failure listener is called once. Where nothing failed before, it was called after the answer with `EofException`
  when the client closed its connection (the two listener modes): not a failure of the answer either.
- Not run: `setMinResponseDataRate` (a reader that reads slowly but never stops), which the idle timeout does not
  bound and `WriteStall` did not either.

## 10. What stands between core and "no JDBC for DuckDB" (read and counted, 2026-12-12, main at `9db5e751`)

- **The product** names `jdbc:duckdb` in one class (`exec/DuckDbConnector.java`: a file's URL, and the in-memory
  database's open).
- **The tests** hold the platform's DuckDB as a `java.sql.Connection`: `TestBackends.platform()` and `platformFile` at
  332 call sites (core's tests 232, compatibility's 52, the test runner's 42, `spec` 4, `pct` 2), and
  `TestSessions.over(Connection)` at 112 (core 82, compatibility 20, the test runner 7, `pct` 3); 25 test files name
  `jdbc:duckdb` themselves (`git grep -l "jdbc:duckdb" 9db5e751 -- '*/src/test/*'`); the driver's own classes
  (`org.duckdb`) are used by the product's `DuckDbCells` (the side module `core/src/main/duckdb`) and by three test
  classes (`DuckDbBackend`, `CypherValues`, `SqlParity`). A session on the C binding has no `Connection` to hand them.
- **Two copies.** The JDBC driver loads its native library from a copy it unpacks to a temporary file
  (`DuckDBNative`: `createTempFile`, then a load by path); the C binding loads the path it is given. Two paths are two
  copies of DuckDB in one process: an in-memory database exists in one of them only, and one file opened by both is
  two engines on one file.
- **The library has what the binding needs.** `libduckdb_java.so_linux_amd64`, taken out of the pinned driver jar,
  exports 541 `duckdb_*` symbols of the C API beside its JNI ones, among them `duckdb_execute_prepared_streaming`,
  `duckdb_pending_prepared_streaming`, `duckdb_stream_fetch_chunk`, `duckdb_fetch_chunk`, `duckdb_data_chunk_to_arrow`,
  `duckdb_interrupt`, `duckdb_query_progress`, `duckdb_appender_create`, `duckdb_bind_decimal`, `duckdb_bind_date`,
  `duckdb_bind_timestamp`, `duckdb_bind_hugeint`, `duckdb_bind_blob`, `duckdb_create_instance_cache`. The warehouse's
  binding (`Duck.java`) binds `duckdb_execute_prepared` and `duckdb_fetch_chunk`, not the streaming calls, and binds
  varchar, int64, double, boolean and null alone.
- **One lookup by name in the binding.** The folder's calls into C are `java.lang.foreign` downcalls. One class is
  more: `AuthenticatedUser.java` (172 lines) gives DuckDB three callbacks for the warehouse's
  `system.main.authenticated_user()`, and finds them by name:
  `MethodHandles.lookup().findStatic(AuthenticatedUser.class, u.method(), ...)` (:60 to :63) over the strings
  `"onBind"`, `"onExecute"`, `"onCopy"`, three `private static` methods of its own (its comment: "bound once through
  `MethodHandles.Lookup`: no reflection"). `Database.java` registers it for every database (:30), binds a
  principal a connection (:73), names it in each connection's `current_user()` and `session_user()` macros (:75 to
  :76) and forgets it at close (:175); `Conn.java` unbinds (:259). It is the only such site in `warehouse/src/main/java`
  (`grep` for `findStatic`, `MethodHandles.lookup`, `Class.forName`, `setAccessible`, `getDeclared`). Core gives
  DuckDB no Java callback today (nothing in `core/src/main` registers one), so its sessions need none (to confirm in
  the plan's 8a).
- **The product opens no cloud database today.** `Sessions.openingFor` refuses a connection that carries a credential,
  and the Snowflake, Databricks, BigQuery and ClickHouse connectors answer `notOpened`: the server reads in-memory
  DuckDB, H2 and SQLite, DuckDB and SQLite files, and PostgreSQL, MariaDB and Trino by a URL with no credential.
- **Exec sets no fetch size and no timeout, and cancels nothing:** no `setFetchSize`, `setQueryTimeout` or
  `Statement.cancel()` in `core/src/main/java`.

## 11. Step 2's limits on Jetty (`probes/LimitsSpike.java`, 2026-12-12)

The four spikes the plan's step 2 names, run before the design's sign-off so its limits table rests on runs. Jetty
12.1.16's four core jars and `slf4j-api` 2.0.20, JDK 25, this container (4 cores), one JVM a run.

**(a) A limit on the data routes alone (`QoSHandler`).** A pool of 8 threads (1 acceptor, 1 selector), the handler
wrapped in a `QoSHandler` with `includePath("/data/*")` and `setMaxRequestCount(2)`, no bound on the wait. Twenty data
requests of 1 s each sent at once, `/health` asked every 100 ms meanwhile:

- all twenty answered, the first at 1,085 ms and the last at 10,093 ms; never more than 2 ran at once; 18 waited;
  none was refused or expired;
- the pool's busy threads were at most 5 of 8 with 18 requests waiting: a waiting request holds no thread;
- `/health` answered in 80 ms at worst with every data slot taken.

**(b) A reader that is slow but never stops.** A minimum response rate of 256 KiB/s, set two ways:
`HttpConfiguration.setMinResponseDataRate`, which 12.1.16 marks deprecated for removal, and its replacement,
`MinimumDataRateHandler(0, 256 KiB/s)`. Three clients: a trickle (4 KiB every 100 ms, about 40 KiB/s, of a 16 MiB
body), a steady reader (640 KiB/s, 8 MiB), and a fast reader of a handler that pauses 1 s after each 64 KiB (a query
computing between batches, 1 MiB).

| | The trickle, 40 KiB/s | The steady reader, 640 KiB/s | A fast reader, the handler pausing 1 s a batch |
|---|---|---|---|
| The setting (deprecated) | not cut: all 16 MiB written by 324,668 ms, read by 425,320 ms | whole, 17,623 ms | whole, 16,087 ms |
| `MinimumDataRateHandler` | cut at 36,126 ms after 4,096 KiB, "write rate is too low"; the client got 4,160 KiB and no terminal chunk | whole, 17,627 ms | **cut at 1,072 ms after 64 KiB, "write rate is too low"** |

- The setting cut nothing here. The handler measures bytes over the time since the request began, so it cannot tell
  a slow reader from a query that is slow to produce: it cut an honest answer after its first batch. Neither is
  usable for a server whose answers are computed as they are written.
- So a reader that is slow but never stops is not bounded by a Jetty setting. What bounds it is the run's deadline
  (the plan's step 3), which runs to the answer's last byte.

**(c) The threads Jetty takes for itself.** A default `ServerConnector` on a `QueuedThreadPool` of P0's handler count,
`max(8, 2 x cores)`, at four core counts (`-XX:ActiveProcessorCount`):

| Cores | The pool | Acceptors | Selectors | Leased from the pool | The pool's reserved threads, at most |
|---|---|---|---|---|---|
| 2 | 8 | 1 | 1 | 2 | 1 |
| 4 | 8 | 1 | 1 | 2 | 1 |
| 16 | 32 | 1 | 2 | 3 | 4 |
| 64 | 128 | 1 | 8 | 9 | 16 |

- Jetty leases its acceptor and selectors from the same pool as the handlers: 2 to 9 threads here, the selectors
  growing with the pool's size. A pool of 3 is refused at start ("Insufficient configured threads: required=3 <
  max=3"); 4 starts.
- So the pool is P0's handler count plus what Jetty leases, or P0's handlers lose that many threads.

**(d) A logging provider of our own, with no service file.** With no provider slf4j prints three warnings ("No SLF4J
providers were found", ...) and Jetty logs nothing. With `System.setProperty("slf4j.provider", <our class>)` as the
first statement of `main`, Jetty's five start and stop lines reached our logger and the three warnings went; slf4j
printed one line of its own on stderr (`SLF4J(I): Attempting to load provider ... specified via "slf4j.provider"
system property`). The provider is about 60 lines over `slf4j-api`'s own helper classes. slf4j loads the class the
property names by its name (`loadExplicitlySpecified`); the other route, a `META-INF/services` file read by the JDK's
`ServiceLoader`, was not run.

## 12. HTTP/2 on the same server (`probes/H2Spike.java`, 2026-12-12)

**Question** (the user, 2026-12-12): "Does http2 help?  Does everything support that".

Jetty 12.1.16's four core jars and `slf4j-api`, and three more jars for HTTP/2 without TLS: `jetty-http2-server`
(50 KB), `jetty-http2-common` (219 KB) and `jetty-http2-hpack` (39 KB), 309 KB together, as section 4 counts;
`jetty-http2-server`'s POM names `jetty-server`, `jetty-http2-common` and `slf4j-api`, nothing else. One connector
with an `HttpConnectionFactory` and an `HTTP2CServerConnectionFactory`, so one port answers both protocols. JDK 25,
this container.

**(a) A client that gives up 2 s into a computation of 8 s,** before any byte of the answer (section 8's case):

| The client | Protocol | Jetty's failure listener | The handler |
|---|---|---|---|
| closes its connection | HTTP/1.1 | never called | computed all 8 s and wrote its answer |
| closes its connection | HTTP/2 | called at 2,008 ms (`EofException`) | stopped at 2,019 ms |
| resets its stream (a raw `RST_STREAM`) | HTTP/2 | called at 2,042 ms (`EofException: Reset cancel_stream_error`) | stopped at 2,046 ms |
| the JDK's `HttpClient` cancels its request | HTTP/2 | called at 2,003 ms (the same) | stopped at 2,011 ms |

After its cancel the JDK's client asked `/health` on the same connection and was answered in 2 ms.

**(b) A client that stops taking a 4 MiB answer,** idle timeout 3 s (section 4's case):

| The client | Protocol | The handler's write |
|---|---|---|
| reads nothing | HTTP/1.1 | failed at 3,013 ms (`TimeoutException: Idle timeout expired: 3000/3000 ms`), 3,392 KiB into the socket's buffers |
| reads its connection but never opens its window | HTTP/2 | failed at 3,008 ms (`TimeoutException: Idle timeout 3000 ms elapsed`); the client held 65,535 bytes and was sent `RST_STREAM` (code 8) at 3,007 ms |

- **What HTTP/2 gives:** Jetty reads an HTTP/2 connection all the time, so it learns that a client closed or
  cancelled while the handler still computes, and tells the handler's failure listener within 50 ms. Section 8's
  watch of the connection is HTTP/1.1's substitute for that. A cancel also costs the client no connection.
- **What it does not give:** anything for a slow reader. A reader that stops is cut by the same idle timeout on both.
  A reader that is slow but never stops was not run over HTTP/2; flow control paces the writer to the reader and cuts
  nothing, so section 11 (b)'s finding stands and the run's deadline is still what bounds it.
- **Who speaks it** (the JDK's client as run here; the others by their own documentation, not run): the JDK's
  `HttpClient` asks for HTTP/2 by default and had it without TLS from its first request. curl speaks HTTP/2 without
  TLS only when told to (`--http2`, `--http2-prior-knowledge`). Browsers speak HTTP/2 over TLS only. Python's
  `requests` speaks HTTP/1.1 only (`httpx` has HTTP/2 as an option). A proxy in front of a server commonly speaks
  HTTP/1.1 to it, whatever its own clients speak.
- **So** HTTP/1.1 stays the protocol every client has, and the watch stays with it. HTTP/2 would be a second
  protocol beside it, for the clients that have it: three jars, and every limit of step 2 and every ending of steps
  3 and 7 proven a second time (over HTTP/2 a cut answer is a reset stream, not a body without its last chunk).
- Not run: HTTP/2 over TLS (two more jars, `jetty-alpn-server` and `jetty-alpn-java-server`, 15 KB together), a big
  answer's speed under HTTP/2's windows, many streams on one connection against step 2's limit on data routes.

## 13. Step 8a: DuckDB through its C library (2026-12-12)

Step 8a's homework and spike are recorded in their own folder, being longer than a section here:
`docs/records/serving-path-8a-2026-12-12/RECORD.md`, with its probes, the guards' objections and the 446 test call
sites sorted. The spike's branch is `claude/serving-8a-duckdb-c-spike` on the fork `rafaelbey/legend-lite`, never
merged.
- With a `java.sql` facade over a copy of the warehouse's binding, the main test targets of core, the test runner,
  compatibility, `spec` and `pct` ran with DuckDB's connector on the C binding: 9,854 tests, 50 of the 314 lane tests
  that carry DuckDB's jar. All pass but two of core's, which are the tests' own JDBC reads, and the scorecard's two
  allocation pins (the facade boxes every cell). PCT's five DuckDB suites give the same verdicts on both roads. The
  record lists the DuckDB lanes not run, the corpus among them.
- Core gives DuckDB no callback (section 10's "to confirm in the plan's 8a"). So, PROPOSED (D17), `AuthenticatedUser`
  stays in the warehouse.
- Its D16 is PROPOSED GO, on six conditions, two of them choices the design leaves open: what lies under a null slot
  as the writer frames it, and the tests' `java.sql` facade.
