# The serving path's homework: Jetty's jars, Arrow's jars, and DuckDB's Arrow stream read by hand (2026-12-11)

**Question** (the user, 2026-12-11): "we should LOOK at the arrow jars and see how helpful they actually are - I would
prefer if it was one single jar for jetty with zero transitive dependencies and one single stand alone arrow jar - we
have to do the homework on both".

**Answer.** Jetty 12's core is four jars and the slf4j API, nothing else, and its idle timeout does what
`WriteStall.java` does. Arrow's Java library is ten jars at the least, three of them Jackson, with a JVM flag, a native
library and JDK internals the JDK says it will remove; and it is not needed: DuckDB's Arrow stream read with the JDK
alone, in 117 lines, is as fast. The gain is DuckDB's export, about 10 times the JDBC read, whoever reads it.

The evidence for `docs/designs/2026-12-11-serving-path.md`; the plan of work is `PLAN.md` beside this. Two cloud
sessions' measurements (sections 1 to 5 on 2026-12-11; sections 6 to 12, the clean-sheet review's spikes, section 13,
the baseline, section 14, the server choice revalidated, and section 15, the knee, on 2026-12-12), each run listed;
nothing here is a gate,
and no test reads this folder. The programs are in `probes/`, as run (but `Hand.java`, reshaped since for section 13:
section 3 says how).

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

**What section 13 added: the baseline.** Every measure of this path taken beside its floor, before any step, in a
4-core container and on GitHub's runner. A request of 1,000,000 rows is 11 to 12 times DuckDB's own Arrow export of
them, and nine tenths of it is Java work a cell at a time; the server and its socket cost nothing measurable. The
scorecard's concurrency number is the machine's cores (GitHub's runner has 2 under its 4 processors, and the raw JDBC
read with no server reads the same 50 there), and it should rise as the read gets cheaper. An answer in flight holds
twice its size outside the heap, `/health` waits seconds behind data requests, and JSON sends nothing until all of it
is built.

**What section 14 added: the server choice revalidated.** Sections 4, 9, 11 and 12 ran Jetty alone. Four servers under
the same checks, each limit set with classes the server ships: Jetty is the only one that passes every check but one,
the client that leaves while its route computes, which none of the four passes; and it is the smallest of the four by
bytes (Tomcat is fewer jars). Undertow comes closest, on eleven jars. Tomcat has no wait that holds no thread and no
limit on a body. Helidon never cuts a stalled reader, and its virtual threads are held by native calls, which is what
a DuckDB query is.

**What section 15 added: the knee.** How many queries at once are worth admitting, measured on step 2's server at the
user's question: on 4 processors nothing is finished faster with more than 4 inside, 8 take twice the memory and
time for the same bytes a second, and 16 exports at once ended the process. And a defect of today's server, the JDK's
as Jetty's: where short queries on one DuckDB file overlap, about 1 to 5 in 100 are refused with a 500, and none
with a connection to the file held open.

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
unless native access is enabled`). (The file in `probes/` is no longer the one this section ran: on 2026-12-12 it was
reshaped for section 13, the same reads as one method that keeps nothing between calls, the SQL an argument; 130 lines
with its header before, 144 after.)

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

## 12. HTTP/2 on the same server (`probes/Http2Spike.java`, 2026-12-12)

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

## 13. The baseline: each serving measure beside its floor (`probes/ServingBaselineProbeTest.java`, 2026-12-12)

**Question** (the user, 2026-12-12, asked what the scorecard's concurrency row means, and before any step was
started): "Should we actually measure that as part of this work at understand the number and what we want it to be in
our new version?  Same with speed and the others too?  Before we start".

**What ran.** The scorecard's own bench (`ArrowScorecardTest.generate`: 1,000,000 rows of the five columns of "Where
and with what", in a DuckDB file) and its own request (every row in id order, as Arrow: about 55 MB, from (g)'s
553,656,128 bytes at ten times the rows), the same rows taken five ways in one JVM:

| Path | What it is |
|---|---|
| over HTTP | `query/run` on the server, through a socket: the product, as the timing card measures it |
| the route in process | the same route called on the test's thread, its answer written to a counter: no socket, no HTTP |
| the raw JDBC read | the request's SQL sent through DuckDB's JDBC driver, a getter a cell: the card's reference for speed, and what the read costs before lite touches a row |
| DuckDB's Arrow export | the same SQL's answer taken as DuckDB's Arrow stream, every buffer copied out (`Hand.java`, section 3): the read with no getter and no Java object a cell, the floor step 8 reads at |
| the engine alone | the same SQL's rows made into a temporary table inside DuckDB, none read out |

Each is taken once (the median of 7) and at 1, 2, 4 and 8 at once (the median of 5), with the process's CPU time
beside each wall time ("cores busy" is the one over the other). Then the same with DuckDB held to one thread, the
card's first byte and run-ahead, memory, lite's JSON, and `/health` under load. The probe asserts nothing about a time.

**Where.** Three runs in this session's container (Linux x86-64, an Intel Xeon at 2.3 GHz, 4 processors on 4 cores, 15
GB, nothing else running) and two on GitHub's `ubuntu-24.04` runner, the machine that judges the timing card (an AMD
EPYC 7763 the first time and an Intel Xeon Platinum 8573C the second, each **4 processors on 2 cores**:
`/proc/cpuinfo`'s `siblings` 4, `cpu cores` 2). JDK 25, DuckDB's JDBC driver
1.5.6.0, the server's pool at 8 threads, on both. The runs on GitHub were dispatches of the perf lane (`gate.yml`,
`gates=perf`) on a scratch branch that builds the probe as the probe's header says
(`claude/serving-path-baseline-probe-2f1ffk`, never merged): runs 48985110820 and 48985809445, the second with one
more printed line so that the cache held no answer for it. The container's first run
was an earlier form of the probe, with no Arrow path and no JSON, and its memory was taken in the one JVM, so its
memory figures are not used. Every run's printed lines are in `baseline/`.

### (a) One request

Milliseconds, the median of 7:

| Path | Container, run 1 | run 2 | run 3 | GitHub, run 1 | run 2 | Cores busy |
|---|---|---|---|---|---|---|
| over HTTP | 931 | 861 | 879 | 1,014 | 764 | 1.2 to 1.3 |
| the route in process | 846 | 871 | 852 | 979 | 699 | 1.2 to 1.8 |
| the raw JDBC read | 546 | 504 | 508 | 593 | 432 | 1.2 to 1.3 |
| DuckDB's Arrow export | | 79 | 76 | 87 | 64 | 2.2 to 2.6 |
| the engine alone | 61 | 59 | 62 | 86 | 59 | 3.1 to 3.4 |
| speed, as the card has it (HTTP over the JDBC read, times 100) | 170 | 170 | 172 | 171 | 176 | |
| HTTP over DuckDB's Arrow export, times 100 | | 1,090 | 1,146 | 1,159 | 1,176 | |

- **Where a request's time goes** (the container's three runs; GitHub's two in brackets): the engine, about 60 ms,
  7% (86 and 59 ms, 8%); reading the rows out a getter a cell, 445 to 485 ms more, about half (507 and 373 ms, half);
  lite's own work on those rows, the batch filled a row at a time and the writer reading it back a cell at a time,
  300 to 367 ms more, a third to two fifths (386 and 267 ms, 38% and 35%); the server and its socket, 85, -10 and 27
  ms, inside the spread between runs (35 and 65 ms).
- **A request is one thread's work:** it keeps 1.2 to 1.3 of the machine's 4 processors busy.
- **The floor:** DuckDB's own export of the same rows, copied out, is 64 to 87 ms. The request is 11 to 12 times
  that, in each of the four runs that took it. (`Hand` alone in a JVM of its own, on one connection, in the
  container, `Hand bench.duckdb 5` with the request's SQL: 154 ms the first read, then 56, 55, 55 and 55 ms,
  50,513,954 buffer bytes copied out each time. Here each read opens its connection.)
- **Speed as the card has it** read 170, 170, 172, 171 and 176: the steadiest number here, on every machine.

### (b) Several at once

Four at once, the card's case: the time for all four in ms; the card's ratio (that time over four singles, times 100:
100 is one at a time, 25 is free); millions of rows a second.

| Path | Container, run 1 | run 2 | run 3 | GitHub, run 1 | run 2 |
|---|---|---|---|---|---|
| over HTTP | 1,198; 32; 3.3 | 1,167; 33; 3.4 | 1,169; 33; 3.4 | 2,057; 50; 1.9 | 1,624; 53; 2.5 |
| the route in process | 1,081; 31; 3.7 | 1,068; 30; 3.7 | 1,075; 31; 3.7 | 1,929; 49; 2.1 | 1,542; 55; 2.6 |
| the raw JDBC read | 651; 29; 6.1 | 636; 31; 6.3 | 662; 32; 6.0 | 1,257; 52; 3.2 | 1,010; 58; 4.0 |
| DuckDB's Arrow export | | 185; 58; 21.6 | 194; 63; 20.5 | 242; 69; 16.5 | 195; 75; 20.5 |
| the engine alone | 204; 83; 19.6 | 203; 86; 19.6 | 203; 81; 19.7 | 288; 83; 13.9 | 214; 90; 18.7 |

The ratio at two and at eight at once (the container's three runs; GitHub's):

| Path | Two at once | Eight at once |
|---|---|---|
| over HTTP | 55, 55, 54; 56, 55 | 30, 31, 32; 50, 53 |
| the raw JDBC read | 50, 66, 56; 56, 56 | 28, 32, 31; 51, 58 |
| DuckDB's Arrow export | 83, 81; 83, 82 | 59, 57; 66, 71 |
| the engine alone | 98, 99, 94; 91, 93 | 77, 81, 79; 77, 86 |

With DuckDB held to one thread (`SET threads TO 1` on a connection kept open; another connection read `threads` as
1): one request, and all of four at once, in ms.

| Path | One: container's runs; GitHub's | Four at once: container's runs; GitHub's |
|---|---|---|
| over HTTP | 905, 906, 937; 1,018, 775 | 1,070, 1,031, 1,102; 1,953, 1,555 |
| the raw JDBC read | 562, 554, 587; 645, 482 | 604, 588, 659; 1,204, 986 |
| DuckDB's Arrow export | 134, 139; 138, 112 | 156, 169; 217, 176 |
| the engine alone | 159, 157, 166; 155, 121 | 154, 161, 164; 267, 198 |

- **The server adds nothing to what the machine allows.** At four at once the product reads 32 to 33 in the
  container and 50 and 53 on GitHub's runner; the raw JDBC read alone, with no server, reads 29 to 32 and 52 and 58.
  Nothing in the server makes requests wait on one another.
- **GitHub's 50 is its cores.** Its 4 processors are 2 cores' two threads each. A request is one Java thread's work,
  so four at once get about two cores' worth (two threads on a core do a little more than one's work), and every
  path that is one thread's work reads about 50 there: 49 to 58 at four at once across the product, the route in
  process and the raw JDBC read, and 46 to 51 with DuckDB held to one thread. The card pins the row at 50 and fails
  it above 57 (50 to 56 in the card's own five runs in this repository, 44 to 50 in the fork's four: step A's entry
  in `docs/gates/log/`), so on the runner that judges, the gate sits on what the machine allows: in the second run
  here the raw JDBC read, with no server at all, read 58. Step A's audit found the same from the other side: held to
  2 processors, the container read 58 to 67.
- **The row is low today because a request is slow in a way that overlaps.** Most of a request is one Java thread
  reading and writing cells, and four such threads share four processors well. DuckDB's Arrow export reads 58 to 63 in
  the container and 69 and 75 on GitHub, and the engine alone 81 to 86 and 83 and 90, because DuckDB already uses
  every processor for one request. Yet at four at once the export moves 20.5 to 21.6 million rows a second against the
  product's 3.3 to 3.4 (GitHub: 16.5 and 20.5 against 1.9 and 2.5). **So when step 8 takes the getter read away, this
  ratio should rise toward the export's own while the product becomes several times faster**: a gate on it would then
  fail the step it is meant to reward. What says "faster under load" is rows a second at four at once, beside the
  floor's in the same run.
- **DuckDB's threads are not what a request waits on.** Held to one thread, one request over HTTP takes the same
  (905 to 937 ms against 861 to 931) and four at once take less, not more (1,031 to 1,102 ms against 1,167 to
  1,198; on GitHub 1,953 and 1,555 against 2,057 and 1,624): at four at once DuckDB's threads and the requests' own
  compete for the same processors.
- Eight at once read as four do, on both machines: the pool is 8 threads, so none waited.

### (c) The first byte and the run-ahead

The first byte came at 68, 56 and 73 ms, 7%, 6% and 7% of the request (GitHub: 72 and 61 ms, 7% and 8%). The
run-ahead, the share of the answer's work done while a client that read 1 MB waits: 10%, 9%, 10% (GitHub: 7%, 7%).
The card pins them at 10 and 25.

### (d) Memory outside the heap

One JVM a case, its heap fixed at 512 MB and touched at its start (`-Xms512m -Xmx512m -XX:+AlwaysPreTouch`), so the
whole heap is resident throughout and what is resident beyond it is outside the heap: the JVM's own and DuckDB's. One
request to warm, the resident memory then ("at rest"), and its peak while N run at once, sampled every 5 ms
(`VmRSS`). The growth from rest to peak, in MB, at one, four and eight at once:

| Path | Container, run 2 | run 3 | GitHub, run 1 | run 2 |
|---|---|---|---|---|
| over HTTP | 121, 377, 663 | 120, 398, 688 | 122, 334, 722 | 122, 390, 722 |
| the raw JDBC read | 112, 372, 680 | 113, 342, 727 | 114, 361, 710 | 114, 381, 710 |
| the raw JDBC read, results streamed | 74, 258, 502 | 73, 260, 502 | 74, 259, 502 | 74, 260, 501 |
| DuckDB's Arrow export | 115, 365, 721 | 115, 392, 692 | 114, 354, 734 | 114, 390, 725 |

At rest the process held 612 to 619 MB without the server and 653 to 673 MB with it, 512 MB of it the heap.

- **An answer in flight holds about twice its size outside the heap,** and it is DuckDB's: about 115 MB for this 55
  MB answer, 83 to 100 MB each at four and eight at once, the same whether the server, the raw JDBC read or the Arrow
  export takes it. The driver builds the answer whole before its first row (section 6). Eight of these at once are
  0.7 GB that no heap limit sees and nothing bounds.
- **Streamed results** (`jdbc_stream_results`, the plan's step 4) lower it by a third here, to 74 MB, because this
  request sorts and a sort holds its input in the engine either way (section 6, where an unsorted read of 10,000,000
  rows fell from 718 MB to 294 MB).
- These figures repeat: within 2 MB at one at once across the four runs that took them, on three machines.

### (e) Lite's JSON

The same request with `"format": "json"`, the median of 5: 1,662 ms in the container's third run, and 1,898 and
1,507 ms on GitHub; 188, 187 and 197 against the Arrow request's 100; 70,001,216 bytes; **its first byte at 99%, 98%
and 98% of the request**, 1,647, 1,873 and 1,483 ms in. The answer is built whole and then sent (the plan's step 5).

### (f) `/health` while data requests fill the pool

Alone, `/health` answers in 0 ms at the median and 1 to 2 ms at worst (20 calls a run). With 16 data requests sent
at once to the pool of 8 threads, asked again every 20 ms until they end:

| | Container, run 1 | run 2 | run 3 | GitHub, run 1 | run 2 |
|---|---|---|---|---|---|
| `/health` at worst | 2,704 ms | 4,089 ms | 2,502 ms | 8,523 ms | 7,065 ms |
| all 16 answered whole in | 4,555 ms | 4,256 ms | 4,978 ms | 9,162 ms | 7,550 ms |

`/health` waits for a thread in the same line as the data requests, and the second eight wait for the first: nothing
is refused and no wait is bounded. (PR #165's live probe found 24 s with slow readers on the eight threads:
`PLAN.md`, section 6.)

### (g) The scorecard's own cards, the same day, in the container

`bazel test //core:arrow_scorecard_test //core:arrow_scorecard_heap_test //core:arrow_scorecard_timing_test
--cache_test_results=no`, 3 of 3 passed: 1,397 bytes of heap allocated a row (pinned 1,398) and 2,570 for every 100
bytes of the answer (pinned 2,573); 10,000,000 rows, 553,656,128 bytes, whole in a 256 MB heap; the timing card's
first byte 7, speed 178, concurrent 37, run-ahead 14.

### What the baseline says

- **Speed is step 8's.** Nine tenths of a request is Java work a cell at a time, in the driver's getters and in
  lite's batch and writer, over an engine that needs 60 ms. The floor, DuckDB's own export copied out, is 11 times
  faster. The HTTP server and the socket cost nothing that can be measured here, so the transport's step (Jetty) is
  about safety and should move no time: the server's share (HTTP over the route in process) read 110, 98 and 103 in
  the container and 103 and 109 on GitHub, and is what step 2 must not move.
- **The concurrency row measures the machine.** It reads the runner's cores today, and it should rise as the read
  gets cheaper (the export's own ratio is 58 to 75). What it was pinned for, a server gone back to one request at a
  time, is a yes-or-no a test can ask without a clock: a second request finishes while the first is held.
- **Memory outside the heap is unmeasured by the card and unbounded:** twice the answer, an answer in flight.
- **`/health` waits seconds behind data requests,** and a request beyond the pool waits with no bound and no answer.
- **JSON sends nothing until all of it is built.**

Not run: any database but DuckDB; a wider or a longer answer on these paths (sections 1 and 6 have 10,000,000 rows on
the JDBC read alone); a slow reader (PR #165's live probe); a client that leaves (section 8); macOS, Windows, arm64.

## 14. The server choice revalidated: four servers under the same checks (`probes/Bake.java`, 2026-12-12)

**Question** (the user, 2026-12-12): "Can we revalidate our server choice? Should we compare some of most minimal but
battle tested product java servers? I wonder if there are better choices?", and then: "Why not helidon".

**Why it was owed.** Until here Jetty was the only server run (sections 4, 9, 11, 12); Tomcat's jar was named once,
"not run". The choice had never been set beside another.

### (a) What each one is, as published

Each candidate's newest release on Maven Central on 2026-12-12, resolved with Maven (`dependency:copy-dependencies`,
the runtime scope) into a folder of its own: the jars a server needs as run. `servers/closures.txt` lists every jar
with its size, and each closure's class files' level, read from the jars, at that file's end.

| Server | Release | Jars as run | Size | Class files, the closure's highest | What it is |
|---|---|---|---|---|---|
| Jetty's core (`jetty-server`) | 12.1.16 | 5 | 2.4 MB | Java 17 | a server with handlers of its own, no servlet API; `slf4j-api` is the fifth jar |
| Undertow's core (`undertow-core`) | 2.4.4.Final | 11 | 3.7 MB | Java 17 | a server with handlers of its own; XNIO (2 jars), `jboss-logging`, `jboss-threads`, `wildfly-common`, `wildfly-client-config`, four `smallrye-common` jars |
| Tomcat embedded (`tomcat-embed-core`) | 11.0.30 | 2 | 3.7 MB | Java 17 | a servlet container; the servlet API is inside the jar; the second jar is 13 KB of annotations |
| Helidon SE's server (`helidon-webserver`) | 4.5.7 | 34 | 2.9 MB | Java 21 | a server on virtual threads, a request a thread |
| the same | 27.0.2 | 33 | 3.1 MB | **Java 27** | its current line: does not load on the build's JDK 25 |
| Netty's HTTP codec (`netty-codec-http`) | 4.2.22.Final | 9 | 3.6 MB | Java 11 (its own jar 8) | a toolkit: channels, an HTTP codec, handlers to compose; no server |
| Apache HttpCore (`httpcore5`) | 5.5.1 | 1 | 1.0 MB | Java 8 | a toolkit under Apache's HTTP client, with a server bootstrap; no other jar, no logging API |
| Grizzly (`grizzly-http-server`) | 5.0.3 | 3 | 1.5 MB | Java 21 | GlassFish's server |
| Vert.x (`vertx-core`) | 5.2.4 | 23 | 10.5 MB | Java 17 (its own jar 11; Jackson's are 17) | an event loop on Netty, with Jackson |
| the JDK's own (`jdk.httpserver`) | the JDK's | 0 | | | today's: its pool and `WriteStall` are ours (P0) |

### (b) Which were run, and why those

Four were run: Jetty, Undertow, Tomcat and Helidon 4.5.7 (the line that loads on JDK 25). Each is a whole server
whose limits are settings. The others, read from their jars and not run:

- **Netty and HttpCore are toolkits.** Netty ships a write timeout, an idle state and a bound on a body
  (`WriteTimeoutHandler`, `IdleStateHandler`, `HttpObjectAggregator`), and HttpCore a server bootstrap and timeouts on
  reads; neither has routes, a blocking stream over its channel, a limit on some paths, or a stop that waits. Those
  would be ours to write and to test, which is what this step exists to stop doing.
- **The JDK's own** is what the product has: section 13's `/health` at 2.5 to 8.5 s behind data requests, and
  `WriteStall` and the pool, are it.
- **Grizzly** has an idle timeout, a suspend and a graceful stop (`IdleTimeoutFilter`, `SuspendContext`,
  `GracefulShutdownRunner`); it was left out, by judgement and not by any measurement here, as the least used of the
  whole servers outside the application server it comes from. **Vert.x** is 23 jars and an event loop a blocking
  database read does not belong on.

### (c) The checks

One program (`probes/Bake.java`): seven routes written against a small exchange (a request's method, path, query and
body; an answer's status, length and stream: step 0's contract in small), and a client on raw sockets. Each server has
an adapter (`probes/JettySut.java`, `UndertowSut.java`, `TomcatSut.java`, `HelidonSut.java`: 104, 93, 111 and 80
lines) that sets each limit with classes that server ships; what an adapter had to write itself is said under the
table. One JVM a check, the build's JDK 25, a 4-processor container, loopback. The settings: 8 threads, 2 requests at
once on the data routes (`/data/*`), 3 s for a client that takes no bytes, 1 MiB for a body, 10 s to stop. Every line
printed is in `servers/runs.txt`.

| Check | Jetty 12.1.16 | Undertow 2.4.4 | Tomcat 11.0.30 | Helidon 4.5.7 |
|---|---|---|---|---|
| A reader takes 1 KiB and stops; the limit is 3 s | the route's write failed at 3,011 ms | at 3,076 ms with the socket's write timeout; **not in 8 s with its idle timeout alone** | at 3,010 ms | **not in 8 s: no setting bounds a write** (its socket options are a connect and a read timeout) |
| `/health` meanwhile, at worst | 7 ms | 4 ms | 3 ms | 6 ms |
| A route computes 8 s before its first byte, the limit 3 s | whole, 200 | whole, 200 | whole, 200 | whole, 200 |
| A route computes 8 s between two writes | whole | whole | whole | whole |
| 20 requests at a data route that admits 2, on 8 threads: inside at once | 2 | 2 | 2 | 2 |
| `/health` meanwhile | 6 ms at worst | 7 ms | **no answer in 3 s**: the 18 that wait each hold a thread | 2 ms (the 18 wait on virtual threads) |
| the same on 200 threads | | | 2 ms | |
| A body of 2 MiB, its length stated, the limit 1 MiB | 413 | 413 | **200: read whole** | 413 |
| the same in chunks | 413 | **the connection closed, no answer** (the route's read throws) | **200: read whole** | 413 |
| A header of 64 KiB | 431 | 200 (its default is 1 MiB; a setting) | 400 | 400 |
| Stop with a request in flight | the request whole, then refused; 1.7 s | the same | the same | the same |
| 8 requests inside native code for 5 s, 4 processors, 16 threads: `/health` | 3 ms at worst | 6 ms | 3 ms | **no answer in 3 s** |
| those 8 answered in | 5.1 s | 5.1 s | 5.1 s | **10.0 s**: four at a time |
| the same with the JVM's virtual-thread scheduler given 32 threads | | | | 3 ms; 5.0 s |
| A client leaves while its route computes: the route is told | no (section 8's watch of the channel is how) | no | no, and a servlet has no listener for it | no, and no listener for it |
| 524 MB streamed, three times | 274, 248, 142 ms | 302, 260, 272 ms | 525, 516, 456 ms | 571, 424, 411 ms |
| Start to the first answer | 430 to 470 ms | 310 to 440 ms | 560 to 690 ms | 510 to 640 ms |
| Classes loaded, the JDK's and the probe's among them | about 2,700 | about 2,500 | about 3,000 | about 3,250 |

How each limit was set:

- **Jetty:** the connector's idle timeout with an idle listener that answers "not idle" (section 9); `QoSHandler` on
  `/data/*`; `SizeLimitHandler`; `GracefulHandler` and the server's stop timeout.
- **Undertow:** the socket option `WRITE_TIMEOUT` (XNIO's); `RequestLimitingHandler` under a path prefix;
  `UndertowOptions.MAX_ENTITY_SIZE`; `GracefulShutdownHandler`. On JDK 25 it printed, once: "sun.misc.Unsafe::
  invokeCleaner has been called by io.undertow.server.DirectByteBufferDeallocator ... will be removed in a future
  release".
- **Tomcat:** the connector's `connectionTimeout`; `SemaphoreValve`, subclassed to choose the paths (its
  `controlConcurrency` is there for that), which waits on the request's own thread; `maxPostSize`, which bounds a
  form's parameters and not a body a servlet reads; the service's graceful stop.
- **Helidon:** `maxPayloadSize`; `shutdownGracePeriod`; its limit is a whole listener's (`concurrencyLimit`), so the
  adapter holds a `FixedLimit` around the data routes itself. It runs every request on a virtual thread and offers no
  other. A virtual thread inside native code cannot be parked, so it holds one of the scheduler's threads, as many as
  the machine has processors by default: the native check is that, and a query in DuckDB's driver is a native call.

### (d) What it says

- **Jetty is the only one that passes every check but the client that leaves, which none of the four passes.** Its
  limits are classes it ships, with one line of ours: the idle listener that tells a reader that stopped from a route
  that computes (section 9). It is the smallest of the four whole servers by bytes (5 jars, 2.4 MB); Tomcat is fewer
  jars.
- **Undertow is the nearest.** It has the same kinds of setting (a limit that queues without a thread, a body's
  bound, a stop that waits) and HTTP/2 inside its core jar. Against it: eleven jars under seven project names (Undertow,
  XNIO, JBoss Logging, JBoss Threads, WildFly Common, WildFly Client Config, SmallRye Common); a body over
  the limit sent in chunks is a dropped connection, not a 413, unless the route catches the read's failure; its idle
  timeout is not the setting that cuts a stalled reader; and it calls a JDK internal the JDK says it will remove.
- **Tomcat is the fewest jars** (one, with 13 KB of annotations) and the same cut of a stalled reader with no
  listener to write. Against it: the servlet API and its container; the only wait it ships holds a thread, so
  "control routes always answer" becomes a matter of how many threads (true at 200 until 198 requests wait); no bound
  on a body; and its one jar is larger than Jetty's five.
- **Helidon does not fit this workload.** A stalled reader holds its request, and its database, for as long as it
  likes. Its requests are virtual threads, and eight of them inside native code on four processors stopped `/health`
  and ran four at a time; the cure is a JVM-wide flag that makes the scheduler a pool of platform threads again. Its
  current line needs Java 27, and either line is 33 or 34 jars.
- **None of the four tells a route that its client left while it computes.** Section 8's watch of the connection's
  channel is the answer for Jetty, which hands the channel over; whether the other three do was not looked for.
- **Speed is not what chooses.** The slowest moved 524 MB in half a second; section 13 found the server's share of a
  request too small to measure.

**Answer: Jetty's core stands.** What would change it: a wish for one jar above all (Tomcat, and then the wait and
the body's bound are ours), or HTTP/2 without three more jars (Undertow).

Not run: TLS and HTTP/2 on any but Jetty (section 12); many connections at once (this is a check of behaviour, not a
load test); each server's request log; Netty, HttpCore, Grizzly and Vert.x (read from their jars, above); how long
each project has been run in production, which nothing here measures.

## 15. The knee: how many queries at once (`probes/KneeProbeTest.java`, 2026-12-12)

**Question** (the user, 2026-12-12, of step 2's limits): "what is the expert way to do this".

**Why it was owed.** Step 2 was built admitting `max(8, 2 x processors)` queries at once: a number chosen, not
measured. Section 13 (b) ran 1, 2, 4 and 8 exports at once on main, for their time; nothing had measured where what
the server finishes a second stops rising, what a level costs in memory, or a short query.

**What was run** (`knee/runs.txt` holds every line). One DuckDB file of 10M rows, through `query/run` on Jetty over a
socket, on PR #270's branch, in the session's container (4 processors, 15 GB). Two requests: a group-by over every
row (100 groups back, JSON, 73 ms alone: the database is the work) and the scorecard's export (every row, sorted,
Arrow, 553 MB, 12 s alone: the answer is the work). Each client sends its request again as soon as it is answered,
20 s a level. First with the transport's own limit out of the way, so the number of clients is the number inside;
then 16 clients with the limit at the processors.

### (a) The numbers

No limit (as many inside as clients):

| At once | Group-by: a second | a request | Export: MB a second | a request | resident, peak |
|---|---|---|---|---|---|
| 1 | 13.7 | 73 ms | 46 | 11.9 s | 1.7 GB |
| 2 | 23.0 | 87 ms | 90 | 12.2 s | 2.6 GB |
| 4 | 32.4 | 123 ms | 140 | 15.8 s | 4.4 GB |
| 8 | 38.3 | 209 ms | 134 | 33.0 s | 8.5 GB |
| 16 | 38.5 | 416 ms | the process killed for memory at 12.7 GB resident | | |

(Run 2; run 1's exports read 42, 85, 149 and 143 MB a second and 1.5, 2.5, 4.1 and 7.7 GB. The group-by's resident
memory stayed under 0.8 GB at every level.)

Sixteen clients, at most 4 inside (the processors), the rest waiting outside the database:

| Request | A second | a request, as its client saw it | resident, peak |
|---|---|---|---|
| Group-by | 39.8 and 39.2 (two runs) | 402 and 409 ms | 1.2 GB |
| Export | 147 and 170 MB | 60 and 52 s | 4.5 GB |

### (b) What it says

- **Nothing is finished faster with more than the processors inside.** The export stops rising at 4 and is no faster
  at 8. The group-by seemed to rise to 8 (38.3 a second against 32.4 at four clients), but with 16 clients and four
  inside it finishes 39 to 40 a second: the rise was the four clients' own turnaround leaving a place empty, not the
  database doing more.
- **What more inside costs is memory, and time.** A running export holds about 1 GB outside the heap: twice its
  answer's size, as section 13 (d) found of a smaller one (the driver builds the answer whole before its first row,
  until step 4's cursors). Eight at once took twice the memory and twice the time of four for the same bytes a
  second; sixteen ended the process. With four inside, sixteen clients were all answered, at the best rate measured,
  inside 4.5 GB.
- **So the limit's default is the processors**, not `max(8, 2 x processors)`: on this machine the built default (8)
  is the row that doubles memory and time for nothing. This is for a database that computes in this process
  (DuckDB). A query that waits on a database elsewhere (Postgres, Snowflake, BigQuery) uses none of this machine's
  processors while it waits, and its right number is that database's; step 6's kept databases, one bound a
  database, is where that is set. Until then the one limit is a setting, so a deployment in front of a warehouse can
  raise it.
- **What a waiting client sees** is its turn's wait: 52 to 60 s a request with sixteen exports and four inside. The
  wait is not bounded until step 6's "busy".
- **The limit is what bounds memory today**: the number inside times twice an answer's size, and an answer's size
  is the client's to choose. Step 4's cursors take the answer's size out of it.

### (c) A defect it found: a short query on a DuckDB file can fail when requests overlap

- **What was seen.** At 4 at once the group-by was refused 29 times of about 650 (run 2), and 11, 11 and 8 times in
  three more levels (run 5); with 16 clients and at most 4 inside, 6 and 41 times of about 790. Never at 1, 2, 8 or
  16 inside. Each is a 500 from where the server opens the file (`exec/Sessions.open`, the driver's
  `getConnection`): `Binder Error: Unique file handle conflict: Cannot attach "bench" - the database file "..." is
  already attached by database "bench"`.
- **It is not Jetty's.** The JDK's server, on step 0's branch with main merged, refused 7 of about 570 at 4 at once
  and none at 1, 2, 8 or 16 (run 4).
- **Its trigger is the file opened and closed once a request** (step 6's "today": "a file or server database is
  opened anew for every request"). With one connection to the file held open in the process beside the requests,
  three levels at 4 at once had no refusal, and finished 40 to 41 requests a second against 30 to 36 (run 5).
- **Its cause was not found.** The driver alone, N threads each opening the same 10M-row file, running the query and
  closing, refused nothing at 1 to 16 threads (`probes/AttachRace.java`), so what in the server's path makes the
  difference is not known. That the database is closed while another request opens it fits every run (no refusal
  while some connection always holds the file: one held on purpose, or 8 or 16 requests always inside) and is
  unproven.
- **What follows.** Step 6 as planned keeps in-memory databases and leaves a file's database as today. Today is wrong
  where requests overlap: a file's database wants keeping too, at least across overlapping requests. It is a
  decision for the user (D27).

Not run: a database elsewhere (Postgres or a warehouse), where a query's wait uses none of this machine's
processors; another machine (every number is this container's, one run or two a level); H2; lite's JSON for a large
answer; requests of mixed kinds at once.

## 16. The limits as flags and the provider by its service file, run on the shipped binary (2026-12-12)

What section 15 recommended, as built on the user's answers of that day (`PLAN.md` section 3: "should it all be
configurable based on server size and connection pool config"; "For logs your pick"), and section 11's two runs left
"for the step's code": the request's line through the provider, and the provider found by a service file. Run on the
machine of section 15 (4 processors), with `bazel-bin/core/server 18473 --max-queries 3 --max-body 8`.

- **The limits in force, said at the start** (standard output): `Limits: 3 queries at once (--max-queries), 4 other
  requests (--max-control), a body of 8 MiB at most (--max-body), a stop that waits 10 s (--stop-wait); 4
  processors`. With no flag the first number is 4, the processors.
- **The provider by its service file** (standard error, whole, the JVM's own two "Picked up" lines and the server's
  note on `--sources` aside): slf4j prints nothing of its own, neither section 11's three warnings nor the one line
  the property cost; Jetty's lines and each request's line arrive on the JDK's logger, one line each.

  ```
  2026-12-12T19:36:43.126+0000 INFO org.eclipse.jetty.server.Server: jetty-12.1.16; built: 2026-12-02T05:03:45.067Z; git: dce2fbc10abcc2da9f2bbbe3cebbc319102b21a8; jvm 25.0.4+7-LTS
  2026-12-12T19:36:43.170+0000 INFO org.eclipse.jetty.server.AbstractConnector: Started oejs.ServerConnector@6b26e945{HTTP/1.1, (http/1.1)}{127.0.0.1:18473}
  2026-12-12T19:36:43.171+0000 INFO org.eclipse.jetty.server.Server: Started oejs.Server@318ba8c8{STARTING}[12.1.16,sto=10000] @47ms
  2026-12-12T19:36:43.769+0000 INFO com.legend.server.request: GET /health 200 0 15 32
  2026-12-12T19:36:43.777+0000 INFO com.legend.server.request: POST /health 200 0 15 1
  2026-12-12T19:36:43.807+0000 INFO com.legend.server.request: POST /api/lite/v1/model/check 413 0 474 13
  ```

  The last line is a body of 9 MB against `--max-body 8`: refused, a 413, by the transport.
- **A value out of its range refuses the start by name**, exit code 2 each: `--max-queries 0` ("--max-queries must
  be from 1 to 10000, not 0"), `--max-control lots` ("--max-control takes a whole number from 1 to 10000, not
  lots"), `--max-body 4096` ("--max-body must be from 1 to 2047, not 4096"), `--stop-wait -3` ("--stop-wait takes a
  whole number from 0 to 3600, not -3").
- **Both limits full, `/health` answers:** `TransportLimitsTest`, at 2 and 2: two queries inside and six waiting, two
  of another route inside and four waiting, and twenty health checks each answered at once; the queries then let go
  all run while the other routes' line still stands.
- **Section 15's probe** (`probes/KneeProbeTest.java`) names the limits as they were when it ran
  (`JettyTransport.Limits`, `JettyTransport.maker`); they are core's `Transport.Limits` since, carried in
  `Transport.Listen`. Its rows "limit of 4 inside" are this build's default on that machine.
