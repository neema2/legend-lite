# The guards on the spike (variant B, `38b8796bdc`): every objection

One run, `--keep_going`, of `//core:guardrails //core:census //core:guardrails_edge //compatibility/test-runner:guardrails`,
with the spike's copy of the binding and its `java.sql` facade inside `com.legend.exec`. All four targets failed. Each
objection is given with its message (up to 700 characters) and up to 30 of its detail lines (up to 240 characters
each). Paths outside the repository are cut. Compatibility's targets repeat several of core's guards as their
`System` subclasses.

## //core:census

### `DialectLeakRatchetTest:noDatabaseIsNamedOutsideItsOwners()`

```
org.opentest4j.AssertionFailedError: a database named outside its owners (DatabaseOwners: a dialect, a connector, a test backend, an input language, the registries) -- move the decision into its owner: [core/src/main/java/com/legend/exec/DuckCConn.java	product-name	2, core/src/main/java/com/legend/exec/DuckCJdbc.java	jdbc-url	3, core/src/main/java/com/legend/exec/DuckCJdbc.java	product-call	1, core/src/main/java/com/legend/exec/DuckCJdbc.java	product-name	1, core/src/main/java/com/legend/exec/DuckCStubs.java	product-call	1, core/src/main/java/com/legend/exec/Sessions.java	jdbc-url	1] (the whole table is the run's dialect-leaks.tsv) ==> expected: <true> but was: <false>
```

### `HarnessDisciplineTest:resultReorderingIsEnumeratedComparisonPolicyOnly()`

```
org.opentest4j.AssertionFailedError: harness sort/distinct sites moved — a NEW site must be two-sided comparison policy, gated on a compile-time fact, and listed here with its reason (Charter C2.3); a removed site shrinks the list ==> expected: <{CrossStoreGuard.java=5, DataSources.java=1, DuckDbWorkspaces.java=1, EagerCorpusCompileProbe.java=8, MetamodelSeeds.java=2, MinimalCorpus.java=2, MinimalCorpusTest.java=2, PlanMaker.java=1, RefereeVerify.java=10}> but was: <{CrossStoreGuard.java=5, DataSources.java=1, DuckCJdbc.java=3, DuckDbWorkspaces.java=1, EagerCorpusCompileProbe.java=8, MetamodelSeeds.java=2, MinimalCorpus.java=2, MinimalCorpusTest.java=2, PlanMaker.java=1, RefereeVerify.java=10}>
```

### `JdbcSurfaceCensusTest:jdbcSurfaceIsRegistered()`

```
org.opentest4j.AssertionFailedError: JDBC surface census drift (tenet #1 — Java orchestrates, the DATABASE executes; audit 2026-08-18 items 6+7):
NEW JDBC surface in src/main: core/src/main/java/com/legend/exec/DuckCJdbc.java — register it CONSCIOUSLY (a row with its acts and the tenet argument) or route through an existing seam
NEW JDBC surface in src/main: core/src/main/java/com/legend/exec/DuckCStubs.java — register it CONSCIOUSLY (a row with its acts and the tenet argument) or route through an existing seam ==> expected: <true> but was: <false>
```

### `JdbcSurfaceCensusTest:eachRegisteredFileDoesItsActsAndNoOther()`

```
org.opentest4j.AssertionFailedError: JDBC acts drift (the java.sql revamp's step 3, D69: each registered class does what its row says):
core/src/main/java/com/legend/exec/DuckDbConnector.java: its row declares [OPENS], its source spells [OPENS, DECODES] — an act it performs and does not declare is drift (move it to a seam that may, or declare it with a dated justification);
```

### `JavaEvalLedgerTest:theFunnelPackagesAreClosedRegisters()`

```
org.opentest4j.AssertionFailedError: funnel class-register drift (Tier-2 audit):
NEW class in core/src/main/java/com/legend/exec: DuckC.java — a new funnel-package surface registers consciously with its tenet argument
NEW class in core/src/main/java/com/legend/exec: DuckCConn.java — a new funnel-package surface registers consciously with its tenet argument
NEW class in core/src/main/java/com/legend/exec: DuckCDatabase.java — a new funnel-package surface registers consciously with its tenet argument
NEW class in core/src/main/java/com/legend/exec: DuckCException.java — a new funnel-package surface registers consciously with its tenet argument
NEW class in core/src/main/java/com/legend/exec: DuckCJdbc.java — a new funnel-package surface registers consciously with its tenet argument
NEW class in core/src/main/java/com/legend/exec: DuckCResult.java — a new funnel-package surface registers consciously with its tenet argument
NEW class in core/src/main/java/com/legend/exec: DuckCStubs.java — a new funnel-package surface registers consciously with its tenet argument
NEW class in core/src/main/java/com/legend/exec: DuckCTypeNames.java — a new funnel-package surface registers consciously with its tenet argument ==> expected: <true> but was: <false>
```

## //core:guardrails

### `ObservabilityGuardrailTest:noNewDebugEnvFlags()`

```
org.opentest4j.AssertionFailedError: new debug env flag(s) [RUNFILES_DIR, TEST_SRCDIR] — extend the Trace switchboard instead of adding ad-hoc getenv reads ==> expected: <true> but was: <false>
```

### `TenetRatchetTest:resultSetConsumptionOnlyShrinks()`

```
org.opentest4j.AssertionFailedError: JDBC value-accessor sites grew to 12 (pinned at 9): [DuckCJdbc.java, DuckCJdbc.java, DuckDbConnector.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcStatements.java, JdbcStatements.java] — the tenet's number goes DOWN (Charter C1.2: carriage only; computation belongs to the database) ==> expected: <true> but was: <false>
```

### `NoSaltedIterationOrderTest:noSaltedCopiesWhereOrderReachesTextOrIds()`

```
org.opentest4j.AssertionFailedError: Map.copyOf / Set.copyOf / toUnmodifiableMap / toUnmodifiableSet iterate in a JVM-salted order; where the order can reach SQL text or an id, build a LinkedHashMap / LinkedHashSet (unmodifiable) in declaration order instead; Map.of / Set.of with several entries are a lookup table only ==> expected: <[]> but was: <[core/guardrails.runfiles/_main/core/src/main/java/com/legend/exec/DuckCDatabase.java:157]>
```

### `ErrorShapeGuardrailTest:noReturnOrThrowInsideFinally()`

```
org.opentest4j.AssertionFailedError: finally block contains return/throw (swallows in-flight exceptions) — restructure: [DuckCResult.java:178] ==> expected: <true> but was: <false>
```

### `ErrorShapeGuardrailTest:broadCatchCountsPinnedPerFile()`

```
org.opentest4j.AssertionFailedError: broad catches grew — catch the specific exception, or review + document the site and re-pin: [DuckCConn.java has 10 broad catches (pinned at 0) at lines [30, 84, 128, 172, 216, 237, 247, 257, 267, 280], DuckCResult.java has 8 broad catches (pinned at 0) at lines [101, 124, 134, 155, 174, 176, 182, 204], DuckCJdbc.java has 4 broad catches (pinned at 0) at lines [549, 603, 614, 1231], DuckC.java has 2 broad catches (pinned at 0) at lines [345, 361], DuckCDatabase.java has 5 broad catches (pinned at 0) at lines [49, 122, 132, 154, 168], DuckCTypeNames.java has 1 broad catches (pinned at 0) at lines [81]] ==> expected: <true> but was: <false>
```

### `DialectBoundaryTest:eachDatabaseDecisionHasOneOwner()`

```
org.opentest4j.AssertionFailedError: a JDBC URL outside a database's connector (exec/<Db>Connector.java) — it opens that database's sessions ==> expected: <{}> but was: <{DuckCJdbc.java=3, Sessions.java=1}>
```

### `CodeShapeGuardrailTest:mutableInstanceStateIsExplicit()`

```
org.opentest4j.AssertionFailedError: DuckCConn.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCDatabase.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.autoCommit is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.isolation is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.updateCount is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.current is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.rows is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.at is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.done is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.wasNull is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason ==> expected: <true> but was: <false>
```

### `WriterCarriageGuardTest:theWritersCarryAndDecideNothing()`

```
org.opentest4j.AssertionFailedError: the writers are carriage only (R3) -- drift:
DuckCJdbc.java: BigDecimal.valueOf x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: Math. x18 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: atOffset x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: bitLength x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: contains("") x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: doubleValue x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: longValue x5 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: new BigDecimal x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: new BigInteger x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: scale x4 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: setScale x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: startsWith("") x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: withOffsetSameInstant x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
Sessions.java: startsWith("") x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason ==> expected: <true> but was: <false>
```

### `SqlTextRatchetTest:sqlTextOutsideTheDialectLayerOnlyShrinks()`

```
org.opentest4j.AssertionFailedError: shadow-SQL-producer drift (AGENTS.md invariants 2/3/3a; audit 2026-08-18 §8):
NEW shadow SQL producer: exec/DuckCDatabase.java (1 sites) — route through the compiler (Lowerer -> MIR -> dialect.render) or register with a justification ==> expected: <true> but was: <false>
```

## //core:guardrails_edge

### `ArchitectureTest:javaSqlIsFunnelledToTheCharteredSeam()`

```
java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'F1.3: java.sql AND the driver-native APIs are funnelled to the chartered JDBC classes, the census register's rows (JdbcSurfaceCensusTest.REGISTER) — Charter clauses C1/C2' was violated (1445 times):
Class <com.legend.exec.DuckCStubs$StubArray> extends class <java.sql.Array> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubConnection> extends class <java.sql.Connection> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubDatabaseMetaData> extends class <java.sql.DatabaseMetaData> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubParameterMetaData> extends class <java.sql.ParameterMetaData> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubPreparedStatement> extends class <java.sql.PreparedStatement> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubResultSet> extends class <java.sql.ResultSet> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubResultSetMetaData> extends class <java.sql.ResultSetMetaData> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubStatement> extends class <java.sql.Statement> in (DuckCStubs.java:0)
Constructor <com.legend.exec.DuckCJdbc$FPrepared.<init>(com.legend.exec.DuckCJdbc$FConnection, java.lang.String)> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:431)
Constructor <com.legend.exec.DuckCJdbc$FPrepared.<init>(com.legend.exec.DuckCJdbc$FConnection, java.lang.String)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Constructor <com.legend.exec.DuckCJdbc$FResultSet.<init>(com.legend.exec.DuckCConn, com.legend.exec.DuckCResult)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Field <com.legend.exec.DuckCJdbc$FStatement.current> has type <java.sql.ResultSet> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.commit()> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:239)
Method <com.legend.exec.DuckCJdbc$FConnection.commit()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createArrayOf(java.lang.String, [Ljava.lang.Object;)> has return type <java.sql.Array> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createArrayOf(java.lang.String, [Ljava.lang.Object;)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createStatement()> has return type <java.sql.Statement> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createStatement()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.exec(java.lang.String)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getAutoCommit()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getMetaData()> has return type <java.sql.DatabaseMetaData> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getMetaData()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getTransactionIsolation()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getWarnings()> has return type <java.sql.SQLWarning> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.open()> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:300)
Method <com.legend.exec.DuckCJdbc$FConnection.open()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.prepareStatement(java.lang.String)> has return type <java.sql.PreparedStatement> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.prepareStatement(java.lang.String)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.rollback()> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:247)
Method <com.legend.exec.DuckCJdbc$FConnection.rollback()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
```

### `ArchitectureTest:staticFieldsAreFinal()`

```
java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'Invariant 3: no assignable static state in the product' was violated (2 times):
Field <com.legend.exec.DuckC.loaded> does not have modifier FINAL in (DuckC.java:0)
Field <com.legend.exec.DuckCJdbc.api> does not have modifier FINAL in (DuckCJdbc.java:0)
```

## //compatibility/test-runner:guardrails, shard 1 of 2

### `ArchitectureTest:staticFieldsAreFinal()`

```
java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'Invariant 3: no assignable static state in the product' was violated (2 times):
Field <com.legend.exec.DuckC.loaded> does not have modifier FINAL in (DuckC.java:0)
Field <com.legend.exec.DuckCJdbc.api> does not have modifier FINAL in (DuckCJdbc.java:0)
```

### `SystemArchitectureTest:execMakesNoValueOfItsOwn()`

```
java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'exec makes no value of its own: an execution's id is its door's (Execution, TestExecution), passed in and bound, never made by exec, the test's run, the result library or the run's scope -- not drawn at random, built, parsed nor named' was violated (1 times):
Method <com.legend.exec.DuckCJdbc$Bytes.read(java.lang.foreign.MemorySegment, long)> calls method <java.util.UUID.fromString(java.lang.String)> in (DuckCJdbc.java:1075)
```

### `SystemArchitectureTest:staticStateIsConstantOrRegistered()`

```
org.opentest4j.AssertionFailedError: no static state but the register's (constant, sealed, or registered by kind):
com.legend.exec.DuckCJdbc.COUNTS holds mutable state, a collection java.util.concurrent.ConcurrentHashMap (make it constant, or register its kind)
com.legend.exec.DuckCJdbc.FILES holds mutable state, a collection java.util.HashMap (make it constant, or register its kind) ==> expected: <true> but was: <false>
```

### `SystemCodeShapeGuardrailTest:mutableInstanceStateIsExplicit()`

```
org.opentest4j.AssertionFailedError: DuckCConn.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCDatabase.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.autoCommit is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.isolation is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.updateCount is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.current is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.rows is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.at is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.done is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.wasNull is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
DuckCJdbc.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason ==> expected: <true> but was: <false>
```

### `SystemDialectLeakRatchetTest:noDatabaseIsNamedOutsideItsOwners()`

```
org.opentest4j.AssertionFailedError: a database named outside its owners (DatabaseOwners: a dialect, a connector, a test backend, an input language, the registries) -- move the decision into its owner: [core/src/main/java/com/legend/exec/DuckCConn.java	product-name	2, core/src/main/java/com/legend/exec/DuckCJdbc.java	jdbc-url	3, core/src/main/java/com/legend/exec/DuckCJdbc.java	product-call	1, core/src/main/java/com/legend/exec/DuckCJdbc.java	product-name	1, core/src/main/java/com/legend/exec/DuckCStubs.java	product-call	1, core/src/main/java/com/legend/exec/Sessions.java	jdbc-url	1] (the whole table is the run's dialect-leaks.tsv) ==> expected: <true> but was: <false>
```

### `SystemDialectBoundaryTest:eachDatabaseDecisionHasOneOwner()`

```
org.opentest4j.AssertionFailedError: a JDBC URL outside a database's connector (exec/<Db>Connector.java) — it opens that database's sessions ==> expected: <{}> but was: <{DuckCJdbc.java=3, Sessions.java=1}>
```

### `SystemOneEditionFinishLineTest:everyHarnessPropertyIsPinned()`

```
org.opentest4j.AssertionFailedError: the harness's properties moved: a new one is a switch by another road (the one-edition finish line, L1; L8 puts the harness behind one setting naming the door); one that went is unpinned in its change. Each name -> its occurrences:
Map.entry("EQUALITY_DATABASES", 2),
Map.entry("LEGENDLITE_PCT_BACKEND", 1),
Map.entry("LEGENDLITE_PCT_CLOUD_PROPERTIES", 1),
Map.entry("LEGENDLITE_PROBE_CLOUD", 1),
Map.entry("LEGENDLITE_PROBE_DATABASE", 1),
Map.entry("LEGEND_A2_RECORD", 1),
Map.entry("LEGEND_LITE_ALLOWED_ORIGINS", 2),
Map.entry("LEGEND_LITE_BIND", 2),
Map.entry("LEGEND_LITE_CARRY_TRACE", 2),
Map.entry("LEGEND_LITE_CMP_DEBUG", 1),
Map.entry("LEGEND_LITE_DUMP_SQL", 3),
Map.entry("LEGEND_LITE_NAVDATE_TRACE", 3),
Map.entry("LEGEND_LITE_SOURCE_DIRS", 2),
Map.entry("LEGEND_LITE_SPLIT_TRACE", 3),
Map.entry("LEGEND_LITE_STACKS", 5),
Map.entry("LEGEND_LITE_STAMP_TRACE", 2),
Map.entry("LL_DUMP_RESOLVED", 1),
Map.entry("LL_FNLR_DEBUG", 1),
Map.entry("LL_LINEAGE_DEBUG", 3),
Map.entry("LL_ORD_COUNT", 2),
Map.entry("LL_SHADOW", 3),
Map.entry("LL_SQLTEXT_DEBUG", 1),
Map.entry("LL_STAMP_COUNT", 2),
Map.entry("LL_TDG_DEBUG", 3),
Map.entry("LL_TMP_DEBUG", 3),
Map.entry("LL_TMP_SQL", 1),
Map.entry("LL_TOL_COUNT", 2),
Map.entry("MODEL_COMPOSER_DUMP", 1),
Map.entry("MODEL_READER_DUMP", 1),
Map.entry("PORT", 1),
```

### `SystemErrorShapeGuardrailTest:noReturnOrThrowInsideFinally()`

```
org.opentest4j.AssertionFailedError: finally block contains return/throw (swallows in-flight exceptions) — restructure: [DuckCResult.java:178] ==> expected: <true> but was: <false>
```

### `JdbcSurfaceCensusTest:jdbcSurfaceIsRegistered()`

```
org.opentest4j.AssertionFailedError: JDBC surface census drift (tenet #1 — Java orchestrates, the DATABASE executes; audit 2026-08-18 items 6+7):
NEW JDBC surface in src/main: core/src/main/java/com/legend/exec/DuckCJdbc.java — register it CONSCIOUSLY (a row with its acts and the tenet argument) or route through an existing seam
NEW JDBC surface in src/main: core/src/main/java/com/legend/exec/DuckCStubs.java — register it CONSCIOUSLY (a row with its acts and the tenet argument) or route through an existing seam ==> expected: <true> but was: <false>
```

### `ObservabilityGuardrailTest:noNewDebugEnvFlags()`

```
org.opentest4j.AssertionFailedError: new debug env flag(s) [RUNFILES_DIR, TEST_SRCDIR] — extend the Trace switchboard instead of adding ad-hoc getenv reads ==> expected: <true> but was: <false>
```

### `TenetRatchetTest:resultSetConsumptionOnlyShrinks()`

```
org.opentest4j.AssertionFailedError: JDBC value-accessor sites grew to 12 (pinned at 9): [DuckCJdbc.java, DuckCJdbc.java, DuckDbConnector.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcStatements.java, JdbcStatements.java] — the tenet's number goes DOWN (Charter C1.2: carriage only; computation belongs to the database) ==> expected: <true> but was: <false>
```

### `NoSaltedIterationOrderTest:noSaltedCopiesWhereOrderReachesTextOrIds()`

```
org.opentest4j.AssertionFailedError: Map.copyOf / Set.copyOf / toUnmodifiableMap / toUnmodifiableSet iterate in a JVM-salted order; where the order can reach SQL text or an id, build a LinkedHashMap / LinkedHashSet (unmodifiable) in declaration order instead; Map.of / Set.of with several entries are a lookup table only ==> expected: <[]> but was: <[compatibility/test-runner/guardrails.runfiles/_main/core/src/main/java/com/legend/exec/DuckCDatabase.java:157]>
```

## //compatibility/test-runner:guardrails, shard 2 of 2

### `ArchitectureTest:javaSqlIsFunnelledToTheCharteredSeam()`

```
java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'F1.3: java.sql AND the driver-native APIs are funnelled to the chartered JDBC classes, the census register's rows (JdbcSurfaceCensusTest.REGISTER) — Charter clauses C1/C2' was violated (1445 times):
Class <com.legend.exec.DuckCStubs$StubArray> extends class <java.sql.Array> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubConnection> extends class <java.sql.Connection> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubDatabaseMetaData> extends class <java.sql.DatabaseMetaData> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubParameterMetaData> extends class <java.sql.ParameterMetaData> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubPreparedStatement> extends class <java.sql.PreparedStatement> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubResultSet> extends class <java.sql.ResultSet> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubResultSetMetaData> extends class <java.sql.ResultSetMetaData> in (DuckCStubs.java:0)
Class <com.legend.exec.DuckCStubs$StubStatement> extends class <java.sql.Statement> in (DuckCStubs.java:0)
Constructor <com.legend.exec.DuckCJdbc$FPrepared.<init>(com.legend.exec.DuckCJdbc$FConnection, java.lang.String)> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:431)
Constructor <com.legend.exec.DuckCJdbc$FPrepared.<init>(com.legend.exec.DuckCJdbc$FConnection, java.lang.String)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Constructor <com.legend.exec.DuckCJdbc$FResultSet.<init>(com.legend.exec.DuckCConn, com.legend.exec.DuckCResult)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Field <com.legend.exec.DuckCJdbc$FStatement.current> has type <java.sql.ResultSet> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.commit()> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:239)
Method <com.legend.exec.DuckCJdbc$FConnection.commit()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createArrayOf(java.lang.String, [Ljava.lang.Object;)> has return type <java.sql.Array> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createArrayOf(java.lang.String, [Ljava.lang.Object;)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createStatement()> has return type <java.sql.Statement> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.createStatement()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.exec(java.lang.String)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getAutoCommit()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getMetaData()> has return type <java.sql.DatabaseMetaData> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getMetaData()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getTransactionIsolation()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.getWarnings()> has return type <java.sql.SQLWarning> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.open()> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:300)
Method <com.legend.exec.DuckCJdbc$FConnection.open()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.prepareStatement(java.lang.String)> has return type <java.sql.PreparedStatement> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.prepareStatement(java.lang.String)> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
Method <com.legend.exec.DuckCJdbc$FConnection.rollback()> calls constructor <java.sql.SQLException.<init>(java.lang.String)> in (DuckCJdbc.java:247)
Method <com.legend.exec.DuckCJdbc$FConnection.rollback()> throws type <java.sql.SQLException> in (DuckCJdbc.java:0)
```

### `SystemArchitectureTest:theHostDoorRulesHold()`

Inside `theHostDoorRulesHold`: `reflectionIsBannedInProduction` (F1.11), 217 violations, summarized at the end.

### `SystemErrorShapeGuardrailTest:broadCatchCountsPinnedPerFile()`

```
org.opentest4j.AssertionFailedError: broad catches grew — catch the specific exception, or review + document the site and re-pin: [DuckCConn.java has 10 broad catches (pinned at 0) at lines [30, 84, 128, 172, 216, 237, 247, 257, 267, 280], DuckCResult.java has 8 broad catches (pinned at 0) at lines [101, 124, 134, 155, 174, 176, 182, 204], DuckCJdbc.java has 4 broad catches (pinned at 0) at lines [549, 603, 614, 1231], DuckC.java has 2 broad catches (pinned at 0) at lines [345, 361], DuckCDatabase.java has 5 broad catches (pinned at 0) at lines [49, 122, 132, 154, 168], DuckCTypeNames.java has 1 broad catches (pinned at 0) at lines [81]] ==> expected: <true> but was: <false>
```

### `SystemErrorShapeGuardrailTest:defaultLiteralFallbacksOnlyShrink()`

```
org.opentest4j.AssertionFailedError: type-losing default->literal sites grew to 6 (pinned at 5) — an unmatched kind must THROW, never become a plausible literal (Charter C2.4) ==> expected: <true> but was: <false>
```

### `SystemHarnessDisciplineTest:resultReorderingIsEnumeratedComparisonPolicyOnly()`

```
org.opentest4j.AssertionFailedError: harness sort/distinct sites moved — a NEW site must be two-sided comparison policy, gated on a compile-time fact, and listed here with its reason (Charter C2.3); a removed site shrinks the list ==> expected: <{BodyDriver.java=1, BodyKinds.java=1, CanonicalDivergence.java=5, CrossStoreGuard.java=5, DataSources.java=1, DuckDbWorkspaces.java=1, EagerCorpusCompileProbe.java=8, Equality.java=3, FrameCtePlanner.java=1, HostSideBatch.java=1, JsonKeyOrder.java=2, LiteWords.java=1, MetamodelSeeds.java=2, MinimalCorpus.java=2, MinimalCorpusTest.java=2, PlanMaker.java=1, RefereeVerify.java=10}> but was: <{BodyDriver.java=1, BodyKinds.java=1, CanonicalDivergence.java=5,
```

### `SystemSqlTextRatchetTest:sqlTextOutsideTheDialectLayerOnlyShrinks()`

```
org.opentest4j.AssertionFailedError: shadow-SQL-producer drift (AGENTS.md invariants 2/3/3a; audit 2026-08-18 §8):
NEW shadow SQL producer: exec/DuckCDatabase.java (1 sites) — route through the compiler (Lowerer -> MIR -> dialect.render) or register with a justification ==> expected: <true> but was: <false>
```

### `SystemWriterCarriageGuardTest:theWritersCarryAndDecideNothing()`

```
org.opentest4j.AssertionFailedError: the writers are carriage only (R3) -- drift:
DuckCJdbc.java: BigDecimal.valueOf x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: Math. x18 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: atOffset x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: bitLength x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: contains("") x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: doubleValue x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: longValue x5 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: new BigDecimal x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: new BigInteger x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: scale x4 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: setScale x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: startsWith("") x2 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
DuckCJdbc.java: withOffsetSameInstant x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason
Sessions.java: startsWith("") x1 -- a writer deciding a value (R3): route it to the database or to a fact of the plan; a representation operation registers by name, with its reason ==> expected: <true> but was: <false>
```

### `JdbcSurfaceCensusTest:eachRegisteredFileDoesItsActsAndNoOther()`

```
org.opentest4j.AssertionFailedError: JDBC acts drift (the java.sql revamp's step 3, D69: each registered class does what its row says):
core/src/main/java/com/legend/exec/DuckDbConnector.java: its row declares [OPENS], its source spells [OPENS, DECODES] — an act it performs and does not declare is drift (move it to a seam that may, or declare it with a dated justification);
```

## The reflection rule's 217 violations

All are `java.lang.invoke.MethodHandle`; no other `java.lang.invoke` or `java.lang.reflect` member is named.

- 117 calls of `MethodHandle.invokeExact`, by class: `DuckCJdbc` 39 (with its nested classes), `DuckCConn` 31,
  `DuckCResult` 22, `DuckCTypeNames` 15, `DuckCDatabase` 8, `DuckC` 2.
- 99 fields of type `MethodHandle` (the downcall table, `DuckC`), and 1 method returning one (`DuckC.fn`).
