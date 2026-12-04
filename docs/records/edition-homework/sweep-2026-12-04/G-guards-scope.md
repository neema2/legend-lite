# Sweep G: what the guards' class scope leaves unread (2026-12-04)

*From the guard's session (build 5), a read-only survey at `8a18d58`, spot-checked by it on four guards. No guard's
scope was changed.*

**The key fact.** For a guard that reads compiled classes, what it sees is decided first by which jar lists it
imports, then by its own filter. The WebAssembly module's product package (`planner.*`: `Boundary`, `TabExports` and
five more), its edge (`com.legend.edge.wasm`) and the native library (`com.legend.nativelib`) reach such a guard only
through one list (`//core:authored_door_jars`); most rules read the product's and the edge's jars alone.

**Blind to those packages:** most of `ArchitectureTest`'s rules and all 28 generic rules compatibility re-runs (static
fields final, no thread-local state, no product class reaches the edge, ...); `EdgeOnlyMembersTest` (subjects filtered
to `com.legend.`); `HookRulingTest`; `ModeBranchCensusTest`; `OpenClassMembersTest`; `PlanTypesAreDataTest`;
`NoEagerTypeReferencesTest`; `OnePlanGuardTest`; `GuardNamesExistTest` (a `planner.X` written in a guard row is never
checked to exist); the split-package rule (wasm's packages not checked). Seen only partly: the core contract's ledger,
`EdgeOnlyDataTest`, `OneSeamLedgerTest`.

**Source scans:** about 45 guards read the core's, the test runner's and compatibility's trees alone.

**Main code read by NO guard at all:** `wasm/src/main/java/conformance` (9 classes); `native/src/edge/java` (2, source
scans only); `tools/engine-runner`'s plan oracle (8); the warehouse, the SDLC and depot servers, the query store's
Java (census guards at most); most TypeScript and Python clients outside the planner-surface checks.

**A quirk:** `EditionReadsLedgerTest` prints `planner.X` of the WebAssembly module and `com.legend.planner.X` under the
same key.
