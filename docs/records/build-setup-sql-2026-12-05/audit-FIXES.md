# Setup SQL (step 2b): the confirming audit of the fixes

2026-12-05. Auditor: an independent subagent given the diff and the rules. It read the code; it ran no Bazel, so
"will fail" means "worked out from the files".
Subject: `origin/claude/build-setup-sql-f4703r`, `b8279aec..b68fc349`, with the record at `c0ddac2e`.

**Verdict: land after fixes.**
- The code answers every finding of the first audit (`audit-BUILD.md`).
- Two pinned or generated files were not brought along with the three new natives, so `//gates:local` is red as
  committed.
- Snowflake's lanes are owed: ruling 3 makes them a condition of landing.

## The first audit's findings, checked in the code

- **M1, ruling 7.**
  - The edition rows alone swap the three `executeInDb` overloads for
    `meta::legend::lite::executeInDbAsTheDatabaseHolds` (`EngineEditionRows.java:66-73`). A row maps the function to
    itself outside a store query (`:280-283`).
  - Only the type-checker's reader reads them. The new function is compiler-own, so a user cannot call it by name
    (`Pure.java:886, 967`). Downstream, code reads the called function's id, never a door, a style or the edition
    (`ForeignSql.java:58-61`).
  - TIMESTAMP(9) is each database's finest type in every edition (`SetupTextReader.java:491-498, 546-551`), and no
    declaration is refused.
  - A value finer than its column is refused only under `executeInDb`'s meaning, which is lite's and legend-pure's
    editions (`ForeignSql.java:194-196, 204-231`).
  - Gaps, none reached by the corpus:
    - **Held silently in lite's and legend-pure's editions:** a value into a table this body's raw text did not create
      (`ForeignSql.java:206-208`).
    - **Refused in legend-engine's edition, where the ruling says send whole:** a TIMESTAMP literal or CAST of more
      than 6 digits (`SetupTextReader.java:700, 737-740`); a connection's setup SQL, which always uses lite's meaning
      (`ForeignSql.java:143-147, 162`).
  - No product answer changes. The product catalog grows by 3 overloads (`Pure.java:1414-1416, 1500-1502`).
- **M2.**
  - Snowflake labels in `SelectMerge` and `SelectLayers` are upper case, and a label keeps its written case
    (`Snowflake.java:237-238`).
  - A CTE name keeps its written case (`:368`).
  - `CteReadsAsCtes` is sound for the WITH body. Inside a CTE's own query it is wider than SQL: every CTE's name applies
    to every CTE's query (`CteReadsAsCtes.java:31-33, 45`).
  - EXCLUDE names are spelled per the store's declaration (`Snowflake.java:232`).
- **S1.** Every case named is refused by name: a CAST's precision, a CAST to TIME, a literal or CAST of more than 6
  digits, TIMESTAMP(7|8), GLOBAL TEMPORARY. One case remains: H2 reads a bare `CREATE TEMPORARY TABLE` as GLOBAL
  (checked in H2 2.5.252's parser; the repository's `H2.java:345-348` agrees), and the reader reads it as local
  (`SetupTextReader.java:315-320`).
- **S2.** Fixed: the referee gets the author's steps (`TestKinds.java:445-450`).
- **The notes.** All fixed: the sealed results with no `default ->`, the raw read refused by language, and the
  NumberFormatException refused by name.

## Against AGENTS.md, and the contract

- **A new default.** `SqlDialect.finestTimestampDigits()` returns 9 by default (`SqlDialect.java:65-67`), while its
  sibling `timestampColumnDigits()` is abstract (invariant 4).
- **Nothing else new.** No hook, flag, render `default ->` or SQL in lowering. `ForeignSql.Meaning` is derived from the
  called function's id alone.
- **Guards.** `SystemJavaEvalLedgerTest` goes 225 -> 221, a dated shrink. `TestRunnerArchitectureTest.java:95` widens
  an exemption to ForeignSql's nested classes with no dated comment.
- **The contract: +30 members and +2 doors.**
  - In detail: 37 members and 3 doors added, 7 members and 1 door removed.
  - Only two could honestly go: `Kind.TIMESTAMP_FINEST` and `SqlDialect#finestTimestampDigits()`, if the recorded
    follow-up (create a store's TIMESTAMP_NS at the database's finest type) is ruled.
  - The rest is inherent to the test runner building the core's tree.
- **S478.**
  - Its claims are read, not guessed.
  - The pinned source's SELECT is `testDdlGeneration.pure:56`, not `:54`; the label reads are `:58` and `:62`.
  - The DuckDB label `count_star()` is not shown by the cited error: probe it or cite it.
  - Add Postgres's move to the evidence.

## MUST-FIX

1. `native-claims.tsv` is stale: 181 lite rows, where `Pure.java` now has 184. `//:generated` will fail. Run
   `bazel run //:update_generated`.
2. `CatalogUpstreamDiffTest`'s `NOT_UPSTREAM_MAX = 181` (`:322`) will fail at 184. The ceiling moves only on the user's
   word, with a dated note citing ruling 7.
3. Run the full local gate on the final commit.
4. Run the Snowflake lanes on the final commit.
5. Take three things to the user: the contract pins, S478 and its roster line, and the catalog's +3.

## SHOULD-FIX

- Make `finestTimestampDigits()` abstract, each dialect stating its own.
- `RowLoad`'s `TIMESTAMP_FINEST` arm skips `refuseFinerThanKept` (`RowLoad.java:196-199, 219-221`). Make it refuse by
  name.
- Refuse H2's bare `CREATE TEMPORARY TABLE` (`SetupTextReader.java:315-320`).
- `CteReadsAsCtes`: apply only earlier CTEs' names to each CTE's query, unless the WITH is recursive.
- Lite's edition still holds a too-fine value as the database does when the table was created outside the body's raw
  text (`ForeignSql.java:206-208`). That is an exception to ruling 7, not only a follow-up.

## NOTE

- `BodyDriver.java:640` finds the arm by `writtenName()`. Key it by `NativeFn.Effect.of`, or list the function in
  `Pure.WRITTEN_IN_PLACE_OF_A_CALL`.
- The fraction digits are counted three times (`ForeignSql`, `SetupTextReader`, `RowLoad`).
- `dateTimeAhead` and `type()` disagree on `TIMESTAMP(09)`; the effect is an over-refusal only.
- Stale javadocs say Snowflake labels as written: `SelectMerge.java:56-58, 240-243` and `SelectLayers.java:59-61`.
- `SetupReplay` picks a `Meaning` from a system property and reaches the reader from `//pct`.
- The product's own temporary table is written `Create Temporary Table` on H2 (`AnsiSqlRenderer.java:2603`), which H2
  makes global. This predates the branch.
- Small gaps not in the corpus:
  - a TIMESTAMP literal with a UTC offset is not refused;
  - exponent literals are read as DOUBLE where H2 reads DECFLOAT;
  - a raw read of unknown language is now refused at planning, not at run.

## What the orchestrator did with it

- **The worker fixes:**
  - MUST-FIX 1 and 3;
  - every SHOULD-FIX, closing the lite exception by refusal (below);
  - the notes on `BodyDriver`, the javadocs, the guard exemption's dated comment and S478's evidence.
- **The lite exception is closed, not told.** In lite's and legend-pure's editions, a value with more fraction digits
  than the target's TIMESTAMP keeps, written into a column whose declaration the body does not hold, is refused by
  name. Lite never cuts what it cannot see.
- **MUST-FIX 4:** the Snowflake lane session is already running, on main and on the build.
- **MUST-FIX 2 and 5 go to the user:**
  - the catalog's +3;
  - the contract's +30/+2;
  - S478.
