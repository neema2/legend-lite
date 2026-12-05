# Fresh-eyes review: do the tests test the product, and where is the edition still tangled? (2026-12-05)

Read from the code at `987bd963` (main after PR #148), not from the documentation. The comments and records were
treated as claims to check. Four passes: my own reading, plus three independent read-only sweeps (the corpus path;
the test planner against the product planner; a census of everything that depends on who is asking). Every finding
below names its file and line. **V** means I read the code myself. **A** means a sweep found it and I spot-checked
it. Nothing was built or run. The counts come from the pinned constants and roster files, not from a fresh run.

The brief was "clean sheet": no ruling or current design is taken as given. Where a recommendation contradicts a
recorded ruling, it says so (section 4).

---

## 0. The answer on one screen

**Question 1: do the tests test the product?** Mostly no, for the big suites. After the type-checker there are two
roads, and the corpus, PCT channel B and the core test bodies take the second one.

- **The product's road:** `TypedQuery.executionPlan` / `projectPlan` → `PlanMaker.plan` → the product's lowerer →
  `ProductRun` → a result writer.
- **The test road:**
  - its own entry, `PlanMaker.program`, through a hook only the test runner implements;
  - a second lowerer configuration;
  - seven SQL rewrites applied only in tests;
  - a planning option the product never sets;
  - an edition other than lite's;
  - H2 session settings other than the product's;
  - a Java judge;
  - and, in the corpus, a lenient row replay of legend-engine's SQL.

A green corpus or PCT run proves that the test road works. It is weak evidence that a user's query on lite's door works.

**Question 2: is the edition untangled?** The `Edition` value itself is well contained: only the type-checker and the
doors read it. But the meaning it selects is spread through the core:

- **Functions:** 72 compatibility-only functions in the core catalogue (103 of 1,020 native overloads).
- **Lowering:** about 30 compatibility lowering rules.
- **SQL tree and dialects:** five SQL-tree operations, written only for legend-engine's meaning, that 12–13 dialects
  must render.
- **Later passes:** placement passes at the inliner (G½), the store resolver (H) and the planner.
- **Function identity used as a flag:** checks of the form "is this legend-engine's function?" in the lowering, and
  22 sites that map a swapped function back to lite's name.
- **Hooks:** the project's own guard pins **25 hook types and 216 call sites**, against a target of 4 and 4.

The ifs became function identities and interfaces; they did not go away.

**The clean-sheet direction, in six moves:**

1. **A test is a client of the product.**
   - A test body is a product program, and an assert is a product native.
   - The test runner calls only the public compile → plan → run entries and reads through a real writer.
   - The second road, the second lowerer and the test-only rewrites are deleted.
2. **Run every suite in lite's edition first.** Run compatibility editions as second lanes. The per-test difference
   between the two lanes *is* the semantics register, measured instead of curated.
3. **One rule for order and determinism.** The product defines it, or the tests compare without order. Never "the
   tests make it deterministic and the product doesn't" (deterministic as-of, `ScanOrder`).
4. **Two editions, not three.** Lite is legend-pure's meaning plus recorded departures. Legend-engine is the
   compatibility edition. The pure edition today is mostly a flavour of the test harness.
5. **Compatibility meaning as ordinary, self-contained functions, contributed by the edge.** Each has one settle pass
   after store resolution. No code anywhere asks "is this legend-engine's function?".
6. **Keep test and compatibility carriers out of the core's typed tree.** Rewrite upstream's idioms into ordinary
   programs before planning.

---

## 1. The two roads, side by side

| Step | The product (`/api/lite/v1/query/run`, `Execution.run`, `runOnProjectDatabases`) | A test body (corpus, PCT channel B, core test bodies) |
|---|---|---|
| Edition | LITE (`SpecCompiler.java:53-55`) | corpus: ENGINE, or PURE; LITE is not allowed (`compat/Harness.java`, `CORPUS(... EnumSet.of(ENGINE, PURE))`) **V**. Default PCT: PURE **V** |
| Admission | the query door refuses test-only constructs (`planner/QueryDoor.java:40-58`: EFFECT, INLINE_SEEDS, RUNTIME_SEEDS, LET_EXECUTE, ASSERT_ERROR, ASSERT, RAW_SQL) **V** | the body is rewritten by the door (`UpstreamTestBodies`, `UpstreamDdlTexts`, `UpstreamPrints`, `SqlTextAtTheDoor`) **A** |
| Plan entry | `PlanMaker.plan` (`PlanMaker.java:91-195`) **A** | `PlanMaker.program` through `ProgramKinds`, whose only implementation is `testplan/TestKinds` **V** |
| Lowerer | `ProductStatements.configured` (`:440-455`): object identity, and `withStreamingGraphRoot` **V** | `BodyPlanner.lowererFor` (`:150-185`): `withInstanceIds`, or `withObjectIdentity(...).withDeclaredEgress()`, wrapped by `RootComparison.asking`; all three are called only there **V** |
| After lowering | the SQL is sent as written | `ScanOrder.stabilize`, `SideOrdinal.inBranchOrder`, `CanonWrapSql`, `JsonKeyOrder.sort`, `SharedRelationsInPlace`, fusion of sides into `UNION ALL` batches (`HostSideBatch`, `VerdictBatch`) **V/A** |
| Planning options | none set by any product entry **V** | `DETERMINISTIC_AS_OF` on every test road (`testing/Lean.java` TEST_OPTIONS, `TestPlanner.lifted`, `PctPlanRoute`, `ChannelB`) **V** |
| H2 session | `MODE=REGULAR`, `DEFAULT_NULL_ORDERING=LOW` (`sql/dialect/H2.java:57`) **V** | compatibility doors: `MODE=LEGACY`, `DEFAULT_NULL_ORDERING=HIGH` (`edge/PureText.java`, `EDGE_CONNECTION`), the pure door included **V** |
| Runtime | the user's own (`Compiler.executesOn`), and the project's databases on the server | the corpus forces `rcorpus::Rt`; the catalog is preloaded once, so `SystemCatalog.forQuery` is not exercised **A** |
| Answer | `ProductRun` → `PlanRunner.stream` → a JSON, CSV or Arrow writer | `ProgramRunner` with judge callbacks → `testexec/Collector` (no writer) **A** |
| Graph fetch | one object per row (the streaming root) **V** | one cell holding the whole JSON array (`JudgePlans.objectsPlan`) **V** |
| Verdict | (none) | compatibility doors: the Java host judge alone (`HarnessDoor` PURE/ENGINE: `EnumSet.of(JudgeMode.HOST)`) **V**. Lite door: both judges, the database judge's SQL written by `VerdictSql` and `CanonWrapSql` **A** |

What is right today and should be kept:
- The product door refuses the test-only constructs by name.
- No allowlist marks a test passed without running it.
- A referee that declines or faults makes the assert fail.
- When the two judges disagree, the test fails (`JudgesDisagree`).
- Known failures are explicit and matched by message (`LaneFloor`, `KnownDefect`, the rosters).

---

## 2. Question 1, findings ranked

### T1. HIGH: a second planning road, and a second lowerer, inside the core (V)

- `planner/ProgramKinds` is a hook interface. Its one implementation is `testplan/TestKinds`.
- `PlanMaker.program` has one main-code caller, `TestDoor.planned` (`TestDoor.java:139`).
- The sides of an assert are lowered by `BodyPlanner.lowererFor`, a lowerer configured differently from the product's:
  - The identity lane uses `ClassLayouts.layoutOf(ctx, t, true)`, which adds the canon rider columns.
  - The product uses `objectLayoutOf`.
  - The value lane adds `withDeclaredEgress`. `RootComparison.asking` wraps the lowerer.
  - None of these three is called by the product.
  - The product's `withStreamingGraphRoot` is never called by a test.
- `CoreContractLedgerTest` pins **1,368 core members** that the outer modules call directly, and **253 test-only
  doors** (`:192`, `:255`). Each is a branch inside the code under test that the product never takes.
- **What it can hide:** bugs in product object identity, the streaming graph root, enum value tables, ClickHouse
  shared staging (`stagedShared`), and the product's answer typing. None of them is on the path a passing assert
  goes through.

### T2. HIGH: test-only rewrites of the product's SQL remove nondeterminism and type mistakes (V/A)

- **`ScanOrder.stabilize`** (`testplan/ScanOrder.java`, called at `JudgePlans.java:422` and `CanonWrapSql.java:395`):
  - adds an `ORDER BY` of physical row order to joins with no order, including under a `LIMIT`/`OFFSET`;
  - the product never orders this way: its one `RowOrder` is a dialect rewrite (`LateralExplodeToUnion`);
  - effect: a `take(2)` with no sort returns fixed rows in a test and arbitrary rows for a user.
- **`SideOrdinal.inBranchOrder`** forces the order of a union's branches. **`CanonWrapSql`** adds canonical columns,
  a canonical order, and an egress that decodes temporals by their run-time type. The product's egress lanes are
  different (`Lowerer.java:1153, 1178`).
- **Batch fusion** casts each side into typed slots of one `UNION ALL`. That this hides a side's wrongly typed column
  is inferred, not shown.
- **What it can hide:** order bugs, and type and temporal egress bugs, in the product's own SQL.

### T3. HIGH: deterministic as-of runs only in tests (V)

- `PlanOption.DETERMINISTIC_AS_OF` is read at `lowering/Lowerer.java:234` and `:3291`. It keeps one right row per
  as-of match, by `ROW_NUMBER`.
- It is set by every test road:
  - every core lean test (`Lean.TEST_OPTIONS`);
  - every test body (`TestPlanner.lifted`);
  - PCT channel A (`PctPlanRoute`) and channel B.
- No product entry sets it, and the server has no way to ask for it.
- Every `asOfJoin` assertion therefore checks SQL that lite does not ship. A user can get a tied right row the tests
  never saw.

### T4. HIGH: the big suites mostly do not run lite's own meaning (V)

- **Corpus:** ENGINE edition by default; PURE also allowed; LITE refused (`Harness.CORPUS`).
- **PCT channel A per push** (`pct_duckdb`, `pct_h2`, `pct_postgres`): no door is set, so `Harness.PCT_CASES`'s
  default applies, the **PURE** door. That means the pure edition, the host judge alone, and legend-engine's H2
  settings.
- **Lite-edition PCT channel A** (`pct_duckdb_lite_*`) is manual, in `//gates:heavy`.
- **Lite-edition channel B** runs per push on DuckDB only.
- **What is never exercised:** the ENGINE rows (`edge/EngineEditionRows.java`) swap about 25 natives for unchecked
  "as the database" forms and relax comparisons (`CrossTypeRule.AS_WRITTEN`). So the corpus never runs:
  - lite's zero-divisor, negative-square-root and `toOne` checks;
  - lite's strict equality;
  - lite's compile-time refusals.

  These are exactly the lite-only code paths.

### T5. MEDIUM-HIGH: the product's own comparison never decides a corpus test or a default PCT test (V)

- Compatibility doors allow only the host judge.
- The equality used is the edition's Java mirror (`HostEquality.AS_WRITTEN_IN_PLACE`).
- The product's equality lowering (`lowering.Equalities`, `RootComparison`) is untested by those suites.
- A smaller arithmetic leak: `TdsCompare.tdsEquivalent` compares Decimals through `double` (`TdsCompare.java:128`).

### T6. MEDIUM-HIGH: the corpus's SQL-text asserts become a lenient row replay (A, two leniencies V)

- **How it works:** an assert on legend-engine's SQL text is replaced by "replay legend-engine's golden SQL on its H2
  2.1.214, then compare rows". At least 990 DuckDB passes and 944 H2 passes rest on this (`MinimalCorpusTest.java:584,
  617`).
- **Leniencies in the compare** (`spec/.../harness/RefereeVerify.java`):
  - **Number types are ignored.** `norm()` writes every number as stripped decimal text, so Integer 1, Float 1.0 and
    Decimal 1.00 compare equal (`:1333-1356`, **V**).
  - **Column names are not compared**, only the column count (`:767`).
  - **A golden row is skipped** when its only column is all null (`:756`, **V**).
  - **Rows compare as a multiset** when the chain has no sort.
  - **An ordered query falls back to a multiset** when its sort keys are not in the output.
  - **Floats** match within 2 ULP, and times are floored to the microsecond.
  - **Empty against empty counts as a pass.** It is counted (`ReplayReferee.EMPTY_MATCHES`) but still scored as a
    pass, so a query that wrongly answers nothing passes whenever the fixture has no rows.
- **Net:** a good check of row content, but blind to result types and column names. A product type bug passes.

### T7. MEDIUM: the corpus asserts on something other than what the product returns (A)

- **`let r = execute(...)`** is a test-only kind (`QueryDoor.TestOnly.LET_EXECUTE`, **V**). It runs as an eager
  check and its rows are dropped. What gets compared is a new statement the test planner builds from the frame's
  chain (`FrameCtePlanner`, `JudgePlans.plannedSide`).
- **Code between the queries** of a test body is placed as test code (`ProgramFrames`, `answersAsATest`), not by the
  product's rule.
- **`countedAsOne`** (`UpstreamTestBodies.java:409, 537-575`, **V**): in `assertSize`/`assertNotEmpty` of a relation,
  the relation is replaced by the literal `1`.
  - That matches upstream's "a relation is one value" meaning.
  - But a relation written inline is then never run, so a query that errors passes. Upstream would have evaluated it.
- **`PrintedSides.tiesAsTheGolden`** reorders tied actual rows into the golden's order before comparing.
- These are honest adaptations of upstream's meaning, but each one moves the assert further from the product's
  answer.

### T8. MEDIUM: H2 under the compatibility doors is not the product's H2 (V)

- `PctBackend.connect` and `executionSource` open the backend with `PureText.EDGE_CONNECTION`: `MODE=LEGACY`,
  `DEFAULT_NULL_ORDERING=HIGH`.
- The product's H2 is `REGULAR` and `LOW`.
- Per-push PCT on H2 therefore never runs the product's H2 configuration. Even legend-pure's door, which models no
  database, borrows legend-engine's.

### T9. MEDIUM-LOW: seeding and raw SQL go through a hook in the product's dialect (V)

- Fixtures written in legend-engine's H2 SQL are translated by regular expressions in harness subclasses of the
  product's DuckDB and Postgres dialects. They override `SqlDialect.raw(statement, writtenFor)` (`compat/HarnessText.java`).
- The product's `PlanStyle.Writers` hook exists for this one implementation. It has seven call sites.
- Seeding is inherent to any harness, but its translation does not belong inside the product's dialect.

### T10. LOW: other second paths

- **`Compiler.lowerResolved`** is a third lowerer configuration:
  - it uses the unchecked type-checker (`SpecCompiler.unchecked`);
  - the core stress tests use it, so they measure a path the product does not take;
  - in main code, `PlanAllocations` uses it for column lineage (`:344`);
  - in that lineage use, a `NotImplementedException` becomes "no rows" (`:349-356`).
- **`builtin/DecisionProbe`** is a test-only observer with 32 call sites in the type-checker, the inliner and the
  lowering. It is not counted by the seam guard, because its implementation is test code.

---

## 3. Question 2, the edition: what is clean, and where the meaning leaks

### 3.1 Clean (V)

- The `Edition` value is read only by the type-checker (`Typer.doorsOwn`, `EditionRules`) and set only by doors
  (`TypedQuery.inEdition`, `EngineComparisons`, `PureComparisons`, `ModelInput`, `LiteV1Planning`).
- The product server does not branch per request. The legend-engine module is mounted at start-up (`--engine`,
  `LegendHttpServer.configured`), and `LiteV1Api` has no switch on who is asking.
- `GrammarLevel` is read only inside the parser.
- No boolean named for an audience (such as `isEngine`, `forPure` or `legacy*`) survives in the core outside the edge.
- `PlanStyle` is now mostly data.

### 3.2 Where compatibility meaning lives after the type-checker

| # | Mechanism | Where | What it does |
|---|---|---|---|
| L1 | 72 compatibility-only functions in the core catalogue: 28 `*AsTheDatabase`, 16 `*OfTheDatabase`, 17 `*AsWritten`/`*AsWrittenInPlace`, 6 tie functions, `formatAsPure`, `dateTimeTextAsPure`, `parseJsonLeniently` and others | `builtin/Pure.java` (about 440 lines), `builtin/Comparisons.java`, `lowering/AsWritten.java` (276), `lowering/PureTexts.java` (110), about 30 rules in `Scalars` and its helpers **A** | legend-engine's and legend-pure's meaning, implemented in the core's lowering |
| L2 | SQL-tree operations written only for legend-engine's meaning: `SqlFn.CAST_INT`, `CAST_FLOAT`, `SUBSTRING_AS_GIVEN`, `ROUND_RAW`, `DECIMAL_RAW`, and `SqlExpr.Reason.DATABASE_TEXT` | written at `Scalars:1339, 1377, 1381, 1384, 2825` and `DecimalKindRules:38`; rendered in 12–13 dialects **V** | every dialect carries arms that only legend-engine's edition reaches |
| L3 | Placement after the type-checker: `OutsideAStoreQuery` | the inliner (`UserCallInliner:211, 295, 361`), the resolver (`ClassSources:245, 247`, `StoreResolver:3112`); it hard-codes `crossTypes(Edition.PURE)` **V** | answers an "as the database" function as legend-pure would, outside a store query |
| L4 | Settling by database and by legend-engine's feature flags: `OfTheDatabase.settle` | `planner/BodyPlanner.java:75`; it reads `CORRECT_SQL_SUBSTRING_INDEXING` and `LEGACY_SQL_NULL_UNSAFE_EQUALS` **V** | chooses a function per target database and per flag, at planning |
| L5 | Function identity used as a flag | `Scalars.ENGINES_UNCHECKED_INSIDE` (`:2808`, reached from about 9 sites); `Comparisons.emptySideByPlace` (`Lowerer:421`); the slice bounds check is turned off by function identity (`Lowerer:4661`, **V**); `HeldKinds` reads only lite's comparison functions and uses `call.pos() != null` to mean "the query's author wrote this" **V** | "is this legend-engine's function?" asked in the lowering |
| L6 | The cost of swapping functions | `Comparisons.name(...)` at 22 sites (**V** count); the `writtenId`/`writtenName` look-through in the resolver (`ChainDispatch`, `ChainNormalizer`, `AggregationAwareRouting`, `Anchors`) and the planner **A** | every structural matcher has to look through the swap |
| L7 | Carriers for tests and compatibility in the core's sealed typed tree | `TypedPrinted` and `TypedJudgedAtEdge` (`TypedSpec.java:72`); `OrderView.java:149` treats a print as defined order **V** | nodes only a compatibility door writes, read by the core |
| L8 | legend-engine's connection text in product SQL | `PureText.EDGE_CONNECTION` → `PlanEnv` → lowering writes the connection JSON into an object reference **A** | presentation written as SQL |
| L9 | Hooks | the project's own `OneSeamLedgerTest`: **25 hook types, 216 call sites, 18 "what am I" methods** (**V**, summed from its pins); target 4 and 4, or zero calls from outside a hook's place | the seams are not consolidated |
| L10 | Mixed editions with no user | `Editions.byPackage` and the `Typer`'s per-function edition switching (`inEditionOf`, lambda `Author.edition`); no main code builds a non-empty map (**V**) | complexity in the type-checker for a case nothing exercises |
| L11 | The pure edition is partly legend-engine's | `PureEditionRows` uses legend-engine's trace words (`EngineEditionRows.TRACE_WORDS`) and its test-data timestamp format (`DateFmt.SECONDS`); legend-pure's door uses legend-engine's H2 settings **V** | "pure" is a flavour of the test harness, not legend-pure's meaning |
| L12 | The test runner's audience switches | `test.Audience`, `EdgeRun`/`EdgeHearing`, `testexecutionplan.Edge` (`records()` branched at 4 sites), `UpstreamPlans`, `ExtensionCodec`; `HarnessDoor` bundles 10 behaviours per door; `Harness` has 4 kinds with their own sending, style and marks **V** | edition (meaning) and upstream's test idioms (input) are bundled, which is why the corpus cannot run in lite's edition |
| L13 | Parser defaults | `SpecParser.parseLambda(String)` and `PmcdParser.LEVEL` default to `LEGEND_ENGINE`; `GrammarLevel` changes the parse result in four places, not only refusals **A** | input-side, low risk |

Rough size, inferred: about 2.7K lines of core outside `com.legend.edge` serve meaning other than lite's (±20%).
Another 300–500 lines are planning for legend-engine's plan handle. The edge package adds 8.3K lines.

### 3.3 Why converting ifs to function identity did not finish the job

Swapping a call for "legend-engine's divide" at the type-checker is a clean idea: an edition becomes a different
binding of names to functions. It stays clean only if two things hold:
- the swapped function is self-contained, so its own lowering rule fully determines its SQL;
- nothing downstream needs to know it was swapped.

Neither holds today:
- Shared lowering helpers ask "is this one of legend-engine's?" (L5).
- Structural matchers map the swap back to lite's name (L6).
- Meaning that depends on context (inside or outside a store query, which database) is settled in three places (L3, L4).

---

## 4. The clean-sheet design

### 4.1 Testing: a test is a client of the product

1. **A test body is a product program.**
   - `assert(cond, msg)` is a product native that raises. `assertEquals(e, a)` is `assert(e == a, ...)` with the
     edition's `==`.
   - The body is planned by `PlanMaker.plan`, the road `/query/run` takes.
   - The test runner becomes discovery, fixtures, "run the function", and record pass or fail.
   - Users get the same thing: a product route that runs a user's own tests.
   - This contradicts the ruling that "asserts are a product feature *executed by the test runner*": the product
     should execute them.
2. **Delete the second road:**
   - `ProgramKinds` and `TestKinds`;
   - `PlanMaker.program`;
   - `BodyPlanner`'s side entries, `SidePlanner`, `RootComparison.asking`, `withInstanceIds`, `withDeclaredEgress`;
   - `ScanOrder`; the union-branch order; `CanonWrapSql`; `VerdictSql`;
   - most of the 253 test-only doors.

   What a judge needs beyond the answer (identity, canonical form) is computed by a separate product query over the
   answer, never by changing the answer's own SQL.
3. **The host judge is an oracle lane, not a second verdict path.** It reads each assert's sides through the product's
   writer and compares in Java. A disagreement fails the test. Run it everywhere, compatibility included. This
   contradicts "compatibility uses the host judge alone": with one road, both judges are cheap.
4. **One rule for order.** Where a query's order is undefined, the product leaves it undefined and the test compares
   without order (a take with no sort: membership and size). Lite's edition could go further and refuse a
   `take`/`limit` with no sort, which is a better outcome for users. Where lite decides an order *is* defined, the
   product implements it. No test-only order.
5. **Deterministic as-of is the product's default**, with an opt-out if the cost ever matters. This contradicts the
   ruling of 2026-11-07 ("an option… our tests should use the option"). That ruling produces tests of a configuration
   lite does not ship.
6. **Fixtures:**
   - use the product's loads (Data, CSV, a runtime's test data) wherever the suite allows;
   - legend-engine's raw-SQL fixtures are run by the harness directly on the session, as set-up, outside the program
     under test;
   - their translation lives in the harness, not in a dialect hook (`SqlDialect.raw(..., writtenFor)` and
     `PlanStyle.Writers` go).
7. **Every suite runs in lite's edition first.**
   - The corpus and PCT run at lite's door as the primary per-push lane; the compatibility editions run as second
     lanes.
   - The per-test difference between the lanes is a mechanical semantics register: each test whose answer moves is
     a row, with no hand curation.
   - This needs the HarnessDoor split in two independent settings: **edition** (meaning) and **upstream's test idioms**
     (prints, SQL-text asserts, DDL texts: an input adapter chosen by the suite's source).
8. **SQL-text asserts are resolved before planning.**
   - The harness replays upstream's SQL to get the expected rows, then rewrites the assert as an ordinary
     `assertEquals(<rows literal>, actual)`.
   - The compare is strict: types, column names, order where defined. Empty against empty is reported as weak and
     is not a pass.
   - `TypedJudgedAtEdge` leaves the core.
9. **At least one lane per suite reads through a real writer** (JSON/Arrow), the streaming graph root included.
10. **H2:** lite's lanes use the product's settings. legend-engine's settings are used only at legend-engine's door.

### 4.2 Editions: where each kind of difference lives

An edition's differences fall into five kinds, and each gets exactly one home:

| Kind | Example | Its one home |
|---|---|---|
| Typing rules | lite refuses `1 == 1.0` | the type-checker, through one rule interface (`CrossTypeRule` today) |
| Name binding | `divide` means "the database's divide" in legend-engine's edition | a prelude: the edition maps names to functions, which are ordinary and self-contained |
| Meaning that depends on context | legend-engine answers as the database inside a store query and as Pure outside one | ONE settle pass after store resolution, where placement and the target database are known; the rule is data on the function |
| Presentation | upstream's TDS text, error sentences, envelopes, the connection JSON in an object reference | the door's presenter |
| Input idioms | grammar level, a print at the end, SQL-text asserts | the door's admit step (and, for tests, the harness's input adapter) |

Recommendations:

- **E1. Two editions, not three.**
  - Retire the pure edition. Lite *is* legend-pure's meaning plus recorded departures.
  - No user brings legend-pure code. Today's pure edition is a flavour of the PCT harness (L11), about ten rows
    (`PureEditionRows`).
  - For each row, either lite adopts Pure's answer where it is no worse for users (`format`'s `%r`, `toRepresentation`
    are Pure functions lite now refuses), or the row becomes a ledger entry of a departure.
  - Effect: a third of the edition matrix goes, along with the `AsWritten` / `AsWrittenInPlace` pairs. PCT then
    measures the product directly.
  - This contradicts the three-edition design of 2026-11-25.
- **E2. Compatibility functions come from the edge, as functions plus lowering rules registered through an extension
  point** (the core already has `platform/Registrations` and `ImplementationTable`).
  - The core's catalogue then holds no `meta::legend::lite::*AsTheDatabase`.
  - General database primitives stay in the SQL tree, named by what they do ("cast as the database casts",
    "substring at the given positions"). A dialect that lacks one refuses legend-engine's edition on that database
    by name.
- **E3. Self-contained variants.**
  - Lite's rule writes "check, then operation"; legend-engine's writes "operation".
  - Delete `ENGINES_UNCHECKED_INSIDE`, the slice flag, the `emptySideByPlace` branches and `HeldKinds`' list of lite's
    functions.
  - Where a structural matcher needs to know "this is an equality" or "this is a substring", read a family declared on
    the function. That replaces `Comparisons.name` at 22 sites and the written-call look-through.
- **E4. One settle pass**, replacing `OutsideAStoreQuery`'s six call sites and `OfTheDatabase`.
  - It runs after the store resolver.
  - Legend-engine's feature flags become inputs to that pass alone, or a rewrite at admission, since they are written
    in the program.
- **E5. No test or compatibility nodes in the core's typed tree.** Print notes live beside the program, owned by the
  door. SQL-text asserts are rewritten into ordinary asserts before planning (4.1, item 8).
- **E6. The object reference's connection JSON is presentation.** The product returns the key and the class; the
  legend-engine presenter wraps them.
- **E7. Delete the unused mixed-edition generality** from the type-checker, until a project actually declares an
  edition.
- **E8. Parser:** default to lite's grammar, and turn the four parse-result differences into refusals plus a rewrite at
  admission.
- **E9. A finish line the code proves:**
  - (a) no reference to a compatibility function's id in core code outside the settle pass;
  - (b) no compatibility-only function in the core catalogue;
  - (c) for Question 1, a witness that every statement a test sends equals byte for byte what
    `TypedQuery.executionPlan` writes for that program.

  The three are simpler to state and to guard than hook and call-site counts.

---

## 5. Suggested order (each step measured by the real suites before it lands)

**Quick, and each one tells us something:**
1. Turn deterministic as-of on in the product (T3). Run once; any change is an as-of tie the product answered
   differently.
2. Make the referee strict: types, column names, and empty against empty not a pass (T6). The tests that turn red are
   real hidden type and naming differences.
3. A lite-edition PCT channel A lane per push on DuckDB, and H2 on the product's settings (T4, T8). The pure door
   stops borrowing legend-engine's H2 settings.
4. A lite-edition corpus measurement lane, not gating at first. Split `HarnessDoor` into edition and idioms (L12). Its
   per-test difference against the legend-engine lane is the first measured semantics register.
5. Delete `ScanOrder` (T2). What turns red is real nondeterminism a user can see.

**Medium:**
6. Plan each assert's sides with `TypedQuery.executionPlan`, unchanged (T1). This deletes the second lowerer.
7. Self-contained compatibility variants (E3), and one settle pass (E4).

**Large:**
8. Test bodies as product programs, asserts as product natives, the test runner as a thin client (4.1, items 1–3).
9. Two editions (E1); the compatibility functions move to the edge (E2).

---

## 6. Not verified

- How many corpus bodies call a swapped legend-engine function, or bind `execute()` with a let (only inferred: most do).
- How many tests would change verdict at lite's door. Step 4 of section 5 measures it.
- Whether the slot casts of batch fusion actually hide a mistyped side (inferred).
- The roughly 2.7K-line size estimate (counted partly by hand).
- Bazel was not run. The pass counts come from the roster files and the pinned floors (corpus: 2,613 tests found;
  about 2,282 DuckDB and 2,153 H2 pass).
