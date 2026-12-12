# The guards on the spike (variant B, `38b8796bdc`): every objection, its first line

One run of `//core:guardrails //core:census //core:guardrails_edge //compatibility/test-runner:guardrails`,
`--keep_going`. All four failed. Paths outside the repository are cut.

## //core:census

- `DialectLeakRatchetTest:noDatabaseIsNamedOutsideItsOwners()`: org.opentest4j.AssertionFailedError: a database named outside its owners (DatabaseOwners: a dialect, a connector, a test backend, an input language, the registries) -- move the decision into its owner: [core/src/main/java/com/legend/exec/DuckCConn.java	product-name	2, core/src/main/java/com/legend/exec/DuckCJdbc.java	jdbc-url	3,
- `HarnessDisciplineTest:resultReorderingIsEnumeratedComparisonPolicyOnly()`: org.opentest4j.AssertionFailedError: harness sort/distinct sites moved — a NEW site must be two-sided comparison policy, gated on a compile-time fact, and listed here with its reason (Charter C2.3); a removed site shrinks the list =expected: <{CrossStoreGuard.java=5, DataSources.java=1, DuckDbWorkspaces.java=1, EagerCorpusCompil
- `JdbcSurfaceCensusTest:jdbcSurfaceIsRegistered()`: org.opentest4j.AssertionFailedError: JDBC surface census drift (tenet #1 — Java orchestrates, the DATABASE executes; audit 2026-08-18 items 6+7):
- `JdbcSurfaceCensusTest:eachRegisteredFileDoesItsActsAndNoOther()`: org.opentest4j.AssertionFailedError: JDBC acts drift (the java.sql revamp's step 3, D69: each registered class does what its row says):
- `JavaEvalLedgerTest:theFunnelPackagesAreClosedRegisters()`: org.opentest4j.AssertionFailedError: funnel class-register drift (Tier-2 audit):

## //core:guardrails

- `ObservabilityGuardrailTest:noNewDebugEnvFlags()`: org.opentest4j.AssertionFailedError: new debug env flag(s) [RUNFILES_DIR, TEST_SRCDIR] — extend the Trace switchboard instead of adding ad-hoc getenv reads =expected: <true> but was: <false>
- `TenetRatchetTest:resultSetConsumptionOnlyShrinks()`: org.opentest4j.AssertionFailedError: JDBC value-accessor sites grew to 12 (pinned at 9): [DuckCJdbc.java, DuckCJdbc.java, DuckDbConnector.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcStatements.java, JdbcStatements.java] — the tenet's number goes
- `NoSaltedIterationOrderTest:noSaltedCopiesWhereOrderReachesTextOrIds()`: org.opentest4j.AssertionFailedError: Map.copyOf / Set.copyOf / toUnmodifiableMap / toUnmodifiableSet iterate in a JVM-salted order; where the order can reach SQL text or an id, build a LinkedHashMap / LinkedHashSet (unmodifiable) in declaration order instead; Map.of / Set.of with several entries are a lookup table only =expected
- `ErrorShapeGuardrailTest:noReturnOrThrowInsideFinally()`: org.opentest4j.AssertionFailedError: finally block contains return/throw (swallows in-flight exceptions) — restructure: [DuckCResult.java:178] =expected: <true> but was: <false>
- `ErrorShapeGuardrailTest:broadCatchCountsPinnedPerFile()`: org.opentest4j.AssertionFailedError: broad catches grew — catch the specific exception, or review + document the site and re-pin: [DuckCConn.java has 10 broad catches (pinned at 0) at lines [30, 84, 128, 172, 216, 237, 247, 257, 267, 280], DuckCResult.java has 8 broad catches (pinned at 0) at lines [101, 124, 134, 155, 174, 176,
- `DialectBoundaryTest:eachDatabaseDecisionHasOneOwner()`: org.opentest4j.AssertionFailedError: a JDBC URL outside a database's connector (exec/<Db>Connector.java) — it opens that database's sessions =expected: <{}> but was: <{DuckCJdbc.java=3, Sessions.java=1}>
- `CodeShapeGuardrailTest:mutableInstanceStateIsExplicit()`: org.opentest4j.AssertionFailedError: DuckCConn.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
- `WriterCarriageGuardTest:theWritersCarryAndDecideNothing()`: org.opentest4j.AssertionFailedError: the writers are carriage only (R3) -- drift:
- `SqlTextRatchetTest:sqlTextOutsideTheDialectLayerOnlyShrinks()`: org.opentest4j.AssertionFailedError: shadow-SQL-producer drift (AGENTS.md invariants 2/3/3a; audit 2026-08-18 §8):

## //core:guardrails_edge

- `ArchitectureTest:javaSqlIsFunnelledToTheCharteredSeam()`: java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'F1.3: java.sql AND the driver-native APIs are funnelled to the chartered JDBC classes, the census register's rows (JdbcSurfaceCensusTest.REGISTER) — Charter clauses C1/C2' was violated (1445 times):
- `ArchitectureTest:staticFieldsAreFinal()`: java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'Invariant 3: no assignable static state in the product' was violated (2 times):

## //compatibility/test-runner:guardrails, shard 1

- `ArchitectureTest:staticFieldsAreFinal()`: java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'Invariant 3: no assignable static state in the product' was violated (2 times):
- `SystemArchitectureTest:execMakesNoValueOfItsOwn()`: java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'exec makes no value of its own: an execution's id is its door's (Execution, TestExecution), passed in and bound, never made by exec, the test's run, the result library or the run's scope -- not drawn at random, built, parsed nor named' was violated (1 ti
- `SystemArchitectureTest:staticStateIsConstantOrRegistered()`: org.opentest4j.AssertionFailedError: no static state but the register's (constant, sealed, or registered by kind):
- `SystemCodeShapeGuardrailTest:mutableInstanceStateIsExplicit()`: org.opentest4j.AssertionFailedError: DuckCConn.closed is a mutable instance field — make it final, move it into an explicit frame object, or allowlist it WITH the reason
- `SystemDialectLeakRatchetTest:noDatabaseIsNamedOutsideItsOwners()`: org.opentest4j.AssertionFailedError: a database named outside its owners (DatabaseOwners: a dialect, a connector, a test backend, an input language, the registries) -- move the decision into its owner: [core/src/main/java/com/legend/exec/DuckCConn.java	product-name	2, core/src/main/java/com/legend/exec/DuckCJdbc.java	jdbc-url	3,
- `SystemDialectBoundaryTest:eachDatabaseDecisionHasOneOwner()`: org.opentest4j.AssertionFailedError: a JDBC URL outside a database's connector (exec/<Db>Connector.java) — it opens that database's sessions =expected: <{}> but was: <{DuckCJdbc.java=3, Sessions.java=1}>
- `SystemOneEditionFinishLineTest:everyHarnessPropertyIsPinned()`: org.opentest4j.AssertionFailedError: the harness's properties moved: a new one is a switch by another road (the one-edition finish line, L1; L8 puts the harness behind one setting naming the door); one that went is unpinned in its change. Each name -> its occurrences:
- `SystemErrorShapeGuardrailTest:noReturnOrThrowInsideFinally()`: org.opentest4j.AssertionFailedError: finally block contains return/throw (swallows in-flight exceptions) — restructure: [DuckCResult.java:178] =expected: <true> but was: <false>
- `JdbcSurfaceCensusTest:jdbcSurfaceIsRegistered()`: org.opentest4j.AssertionFailedError: JDBC surface census drift (tenet #1 — Java orchestrates, the DATABASE executes; audit 2026-08-18 items 6+7):
- `ObservabilityGuardrailTest:noNewDebugEnvFlags()`: org.opentest4j.AssertionFailedError: new debug env flag(s) [RUNFILES_DIR, TEST_SRCDIR] — extend the Trace switchboard instead of adding ad-hoc getenv reads =expected: <true> but was: <false>
- `TenetRatchetTest:resultSetConsumptionOnlyShrinks()`: org.opentest4j.AssertionFailedError: JDBC value-accessor sites grew to 12 (pinned at 9): [DuckCJdbc.java, DuckCJdbc.java, DuckDbConnector.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcDecode.java, JdbcStatements.java, JdbcStatements.java] — the tenet's number goes
- `NoSaltedIterationOrderTest:noSaltedCopiesWhereOrderReachesTextOrIds()`: org.opentest4j.AssertionFailedError: Map.copyOf / Set.copyOf / toUnmodifiableMap / toUnmodifiableSet iterate in a JVM-salted order; where the order can reach SQL text or an id, build a LinkedHashMap / LinkedHashSet (unmodifiable) in declaration order instead; Map.of / Set.of with several entries are a lookup table only =expected

## //compatibility/test-runner:guardrails, shard 2

- `ArchitectureTest:javaSqlIsFunnelledToTheCharteredSeam()`: java.lang.AssertionError: Architecture Violation [Priority: MEDIUM] - Rule 'F1.3: java.sql AND the driver-native APIs are funnelled to the chartered JDBC classes, the census register's rows (JdbcSurfaceCensusTest.REGISTER) — Charter clauses C1/C2' was violated (1445 times):
- `SystemArchitectureTest:theHostDoorRulesHold()`: org.opentest4j.AssertionFailedError: expected: <[]> but was: <[reflectionIsBannedInProduction: Architecture Violation [Priority: MEDIUM] - Rule 'F1.11: NO reflection in production — the product never discovers or invokes its own types by name: walk typed children, switch on node kinds, register plugins through the SPI seam' was 
- `SystemErrorShapeGuardrailTest:broadCatchCountsPinnedPerFile()`: org.opentest4j.AssertionFailedError: broad catches grew — catch the specific exception, or review + document the site and re-pin: [DuckCConn.java has 10 broad catches (pinned at 0) at lines [30, 84, 128, 172, 216, 237, 247, 257, 267, 280], DuckCResult.java has 8 broad catches (pinned at 0) at lines [101, 124, 134, 155, 174, 176,
- `SystemErrorShapeGuardrailTest:defaultLiteralFallbacksOnlyShrink()`: org.opentest4j.AssertionFailedError: type-losing default->literal sites grew to 6 (pinned at 5) — an unmatched kind must THROW, never become a plausible literal (Charter C2.4) =expected: <true> but was: <false>
- `SystemHarnessDisciplineTest:resultReorderingIsEnumeratedComparisonPolicyOnly()`: org.opentest4j.AssertionFailedError: harness sort/distinct sites moved — a NEW site must be two-sided comparison policy, gated on a compile-time fact, and listed here with its reason (Charter C2.3); a removed site shrinks the list =expected: <{BodyDriver.java=1, BodyKinds.java=1, CanonicalDivergence.java=5, CrossStoreGuard.java=
- `SystemSqlTextRatchetTest:sqlTextOutsideTheDialectLayerOnlyShrinks()`: org.opentest4j.AssertionFailedError: shadow-SQL-producer drift (AGENTS.md invariants 2/3/3a; audit 2026-08-18 §8):
- `SystemWriterCarriageGuardTest:theWritersCarryAndDecideNothing()`: org.opentest4j.AssertionFailedError: the writers are carriage only (R3) -- drift:
- `JdbcSurfaceCensusTest:eachRegisteredFileDoesItsActsAndNoOther()`: org.opentest4j.AssertionFailedError: JDBC acts drift (the java.sql revamp's step 3, D69: each registered class does what its row says):

## The reflection rule's 217 violations

117 name `MethodHandle.invokeExact`; the rest name a field or a method signature of type `java.lang.invoke.MethodHandle`.
By class: DuckCConn 30, DuckCJdbc 20 (+ its Reader 10, FPrepared 6, Col 3), DuckCResult 17, DuckCTypeNames 15, DuckCDatabase 8,
DuckC 3 call sites, and the `MethodHandle` fields of the downcall table (`DuckC`). No other `java.lang.invoke` or `java.lang.reflect` use.
