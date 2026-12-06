# Step 2B's follow-ups (the setup-SQL build), in one list

Branch `claude/build-setup-sql-f4703r`, head `af86577c`; its record is `docs/records/build-setup-sql-2026-12-05/BUILD.md`
there. Nothing here starts before 2B lands (the freeze of 2026-12-06). An item leaves this list by being done or by the
user's word.

## 1. Delete `PlanStyle` whole (the user, 2026-12-06: "Let's have a follow up to completely delete plan style now that we fixed the hard part?")

What is left of it after 2B (measured on `af86577c`):

- A record of two fields, no behaviour: `settings` (a database's session settings; legend-engine's H2 declares
  `MODE=LEGACY` and `DEFAULT_NULL_ORDERING=HIGH`) and `objectReferenceConnection` (the connection an object reference
  names, S362; the product names none).
- Two instances in main code: `PlanStyle.PRODUCT` and `edge.PureText.EDGE_CONNECTION`.
- It is no hook (no door implements it), so the one-seam guard does not count it. But it is still a thing a door hands
  the planner beside the program, threaded through 14 core main files (`PlanMaker` 14 mentions, `ProductStatements` 8,
  `TypedQuery` 7, `PlanEnv`, `ProgramState`, `SystemRoutes`, `SystemCatalog`, `PlanAllocations`, `OutputPlan`,
  `Lowerer`, `AsorRef`, `Compiler`, `Execution`, the edge's `PureText`, `HostAnswers`, `Presenter`), 6 test-runner main
  files (`TestDoor`, `PlanningOptions`, `GeneratedTestData`, `ExecuteOptions`, `UpstreamPlans`, `AssertErrorNative`),
  one harness file (`HarnessDoor`) and about 60 test files, most of them guards that name it.

The shape of the deletion (to be proven by a spike first, the user's way of working):

- **The settings ride on the connection.** They are connection data (AGENTS.md: "Connection data (which database, its
  settings) is data the dialect reads, not a hook"). The edge's runtime declares its H2 connection with them; the
  planner asks `Databases.dialect` for the connection the runtime names, and the seven askers of `style.dialect(...)`
  read the connection instead. The plan's target already carries its settings to exec (`target.settings()`).
- **The object reference's connection goes to the presenter.** How an object reference is written for legend-engine
  is format, and format follows the door (the presenter row of the one-seam table), not a value the planner carries.
- **Done means:** `PlanStyle` is gone from every main file, the door hands the planner a program and nothing else,
  and no verdict, roster or golden moves.

## 2. Raw SQL translation in the product: the user's question, parked (2026-12-06: "Now that this is not regex and can be start of raw query translation should we move it properly into product or no?")

Facts, read on `af86577c`:

- The product refuses a raw SQL read on every product door: S307, the user's ruling of 2026-11-12, "no planner door
  takes SQL except the named playground".
- The product already has one SQL parser: `protocol.sql.SqlParser` (1,776 lines), Postgres's SQL, one SELECT, for the
  SQL island and the playground. 2B's reader (`testplan.SetupTextReader`, 815 lines) reads H2's DDL and DML only.
  Their scopes do not overlap.

The orchestrator's recommendation: not now, and not by moving the reader as it is. Moving it would put a second SQL
parser in the product. If the user rules raw SQL a product feature, it is built as ONE SQL front end: the product's
parser grows DDL and DML, each input language a declared dialect of it, and the test planner's reader becomes a use of
it. That is a new product feature, a ruling of its own (it reverses part of S307), after the landing queue.

## 3. Named in 2B's record, not built

- **Exec binds a date-time on SQLite as `java.time`** (`JdbcStatements.bindable`), which sqlite-jdbc stores as
  `2024-01-02T10:00`; the ISO check now refuses it. The binding should write the product's text.
- **legend-engine's edition over-refuses:** a TIMESTAMP literal or CAST of 7 to 9 digits in raw setup text, and a
  connection's setup SQL is read with lite's meaning. None is in the corpus.
- **Whether lite creates a store's `TIMESTAMP_NS` at microseconds** on Postgres, MariaDB and MySQL and refuses only the
  values: the user's to rule.
- **The marked-tables form** (a refused statement marks only the tables it writes): lite's and legend-pure's raw setup
  text only, none in the corpus.
- **A query literal or parameter of 7 to 9 digits in legend-engine's edition** (item 3): 5 Postgres corpus tests,
  the same on main.
- **Snowflake's fold upper-cases hostile names declared bare** (`a"b`, `first name`, `Äb`) in `PreQuotedNamesTest`'s
  golden, which no Snowflake bare identifier could be.
- **The fraction digits are counted in three places** (`ForeignSql`, `SetupTextReader`, `RowLoad`).
- **The product's own temporary table is written `Create Temporary Table` on H2**, which H2 makes GLOBAL (predates 2B).
- **The pre-existing Postgres overflow** of two `debugPrint` tests (on main too).

## 4. From the user's rulings of 2026-12-06 (RULINGS items 23-26)

- **Trim the setup text's growth.** H2's setup text written by DuckDB's dialect names every column with an explicit `NULL`: 264 columns and +1,320 characters in `forced::milestoning` alone. Values are joined with `, `. The growth was re-pinned on the user's word (item 26). The trim brings it back under main.
