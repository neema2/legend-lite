/**
 * Legend Lite Compiler — clean reimplementation, Strangler Fig sibling
 * to {@code engine/}. See {@code core/README.md} for the full
 * specification.
 *
 * <h2>The wall</h2>
 * Nothing under {@code com.legend.*} may import anything under
 * {@code com.gs.legend.*} (other than JDK + JUnit + JDBC drivers +
 * ArchUnit in tests). Enforced by
 * {@code com.legend.ArchitectureTest}.
 *
 * <h2>Pipeline</h2>
 * {@link com.legend.Compiler} (the planner: {@code compileModel}, then {@code query(...)}, then the
 * {@link com.legend.TypedQuery}'s {@code plan}) drives steps 1&ndash;10; {@link com.legend.Execution} runs step 11:
 * <ol>
 *   <li>{@code lexer/}      — text → tokens</li>
 *   <li>{@code parser/}     — tokens → {@code parser.element.PackageableElement} (ElementParser)</li>
 *   <li>{@code parser/}     — tokens → {@code parser.spec.ValueSpecification} (SpecParser)</li>
 *   <li>{@code compiler/}   — simple name → FQN (NameResolver)</li>
 *   <li>{@code normalizer/} — {@code LegacyMappingDefinition} → binding-table {@code MappingDefinition} + lifted {@code FunctionDefinition}</li>
 *   <li>{@code compiler/}   — {@code PackageableElement} → {@code compiler.element.TypedElement} (ElementCompiler)</li>
 *   <li>{@code compiler/}   — {@code ValueSpecification} → {@code compiler.spec.TypedSpec} (SpecCompiler)</li>
 *   <li>{@code resolver/}   — logical {@code TypedSpec} → physical {@code TypedSpec} (StoreResolver, phase H)</li>
 *   <li>{@code lowering/}   — {@code TypedSpec} → {@code sql.SqlQuery} (Lowerer, phase I)</li>
 *   <li>{@code sql/dialect/} — {@code SqlQuery} → SQL string (phase J)</li>
 *   <li>{@code exec/}       — a plan + a session → typed rows (PlanRunner, phase K)</li>
 *   <li>{@code planner/}    — the plan machinery behind the three plan-side doors (step C, D73, 2026-10-30)</li>
 *   <li>{@code testplan/}   — a test body planned whole into a test plan (slice 5, 2026-11-09: the driver's and the judges' planning)</li>
 *   <li>{@code testexec/}   — a test plan run and judged (slice 5: the driver's and the judges' runs; the judge package's verdict layer)</li>
 * </ol>
 * This package holds the doors alone: {@link com.legend.Compiler}, {@link com.legend.TypedQuery},
 * {@link com.legend.HeldModels} (the plan side, {@code //core:planner}) and {@link com.legend.Execution} (the product's
 * door, {@code //core:execution}). The test body's door, {@code TestExecution} and {@code ExecuteOptions}, is the test
 * runner's ({@code //test-runner:test_execution}, test-runner/ since step 9's S5, 2026-11-30; the two doors split in
 * slice 5, 2026-11-09).
 *
 * <h2>Invariants</h2>
 * See {@code core/README.md §Strong invariants} for the authoritative
 * list (12 numbered rules). Highlights:
 * <ul>
 *   <li>Pure-data records for all IR nodes; sealed roots for all variant families.</li>
 *   <li>No {@code FunctionCall(String name, args)}; every native is its own typed record.</li>
 *   <li>Sealed exhaustiveness over {@code default ->}: switches over sealed
 *       roots list every variant (javac then flags new ones). The sanctioned
 *       exceptions: guarded-pattern switches need a coverage default (make it
 *       THROW), and best-effort rewrite walkers may pass unknown nodes
 *       through ONLY where a downstream loud wall is guaranteed.</li>
 *   <li>No {@code util/} package anywhere.</li>
 *   <li>F (compile elements) MUST NOT trigger G (compile specs) — function bodies stay as
 *       {@code ValueSpecification} inside {@code TypedFunction}, type-checked on demand.</li>
 *   <li>{@code TypedGetAll} and {@code TypedUserCall} MUST NOT survive {@code resolver/}.</li>
 *   <li>{@code compiler/element/Typed*} hold FQN strings, not live refs, for cross-element references.</li>
 *   <li>{@code sql/} is closed pure data — no {@code toSql()}, no dialect coupling.</li>
 * </ul>
 */
package com.legend;
