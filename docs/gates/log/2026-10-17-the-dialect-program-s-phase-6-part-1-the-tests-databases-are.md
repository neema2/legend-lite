# 2026-10-17 — The dialect program's Phase 6, part 1: the tests' databases are test backends (the ninth line)

Branch `claude/gracious-edison-jcsvzm`, from main 6f2a0f8 (#51); PR neema2/legend-lite#52. Commits:
- 29acb386, the backends and core's tests;
- 53cebdfc, PCT's census ceilings per lane and the record;
- e6800ae0, the independent review's findings;
- c5c73749, the layering guard's line;
- the ceilings measured, below.

The record: `docs/DIALECT_LEAK_CENSUS_AND_PLAN_2026_10_12.md` (Phase 6, "Done in two parts"). Test code only, plus
`Databases.implemented()` in main. No product behaviour change is intended, and none was measured.
- **What moved:**
  - Each database is a test backend (`core/src/test/java/com/legend/testbackend`, `//core:test_backends`), and
    `TestBackends` is the registry.
  - PCT's lanes look up their backend by name. `CloudLane` is gone, and a cloud backend holds one session per cloud.
  - Core's tests open the platform's backend, every in-process backend, or the database they are about. One
    database's assertions moved into a test named for it.
  - `AbstractDatabaseTest` takes a `backend()`, which fixes the plan's defect 6.
  - The stress harness takes a backend. H2's floor is `StressServiceSuitesH2Test.MIN_PASS`, the same 4676.
  - The dialect-leak ledger loses about 440 test rows. Core's test rows left are in files open in #43 and #50
    (part 2).
- **Found on the way (defect 11):** `PlanMakerTest` now runs on SQLite too, and SQLite's plan path answers
  differently from today's path in 31 cases.
  - 24 cases: a list parameter's plan is refused by name ("binds no array").
  - 7 cases: a Decimal comes back `2.500000000000000000` in CSV and `"2.50"` in JSON, and a Date or DateTime with
    nine fraction digits.
  - No lane runs SQLite's plans. Each case is pinned exactly in `plan-maker/differences.tsv`, at most 31 rows.
- **Guards:**
  - DatabaseOwners NAMED_TEST: a test source named for a database owns it, held to it in its code and its strings.
    Four crossings are registered, each with its reason.
  - The vocabulary's own tests are vocabulary owners, and `ArchitectureTest` is a guard owner.
  - `PctCensusGate` holds a per-lane table and refuses a lane with none. Each lane's ceilings are now what it
    measured: duckdb's int-null-empty 20/20/4 and postgres's diverge 14/6, as before; every other lane's are zero,
    where seven lanes had carried the platform lane's numbers.
  - `//core:test_backends` is named among core's non-layers.
  - parser-equivalence `own_corpus.matched` went 2862 → 2847: four literal test models became
    backend-parameterised.
- **The independent review of 53cebdfc**, by an agent that wrote none of it. Its findings were fixed in e6800ae0.
  - Blocking: `PlanOnJavaBase` had lost Postgres's checks; every dialect is now held to its own read of the table
    and its QUALIFY. A test named for a database had not been held in its strings.
  - Should-fix:
    - two output file names a rename changed;
    - the SQLite register matched a substring, and now matches the exact answer, with a ceiling;
    - the shared cloud session;
    - a loop that could check nothing;
    - LocalH2's runner coverage;
    - the record's omissions.
- **Proof:**
  - `bazel test //core:all //spec:corpus_h2 //spec:corpus_duckdb` (root container): 84 of 84 on 53cebdfc.
  - `bazel build //...` (`--jobs=2`): green on 53cebdfc.
  - `bazel test //gates:local`, less the four targets the container cannot run: 369 of 369 on c5c73749.
- **The measurement round, 6f2a0f8 (main) against e6800ae0, every target with `dump-sql`:** nothing moved on any
  database, and the baseline equals Phase 5's 01cf198 on every lane.
  - Snowflake, Databricks and BigQuery (10 targets each): all pass on both commits. Digests, census lines and
    channel B are byte-identical, and the sessions open through `CloudBackend` from the same properties file.
  - DuckDB, SQLite, MariaDB, MySQL, ClickHouse and Postgres (60 lanes): all pass, and the 60 digests, the census
    lines and the 25 channel B lines are identical. Every one of the 60 test logs is line-for-line identical after
    normalization, so the server lanes' session URLs, storeless runtimes, system connections and raise texts are
    unchanged.
  - Trino, H2 and the corpus (12 + 12): all pass with identical digests and channel B. The rosters and registers
    are byte-identical, and the judge logs' failures agree test by test (host H2 359, host DuckDB 108, database H2
    353, database DuckDB 108).
  - Stress: `//core:stress_suites` 4705 and `//core:stress_suites_h2` 4676 on both commits, with identical fail
    buckets and the same ledger names.
  - Each lane's per-suite census counts on the head are the ceilings above.
