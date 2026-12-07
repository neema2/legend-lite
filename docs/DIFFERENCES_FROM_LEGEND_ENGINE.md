# Differences from legend-engine

*Written 2026-11-19 by the compatibility program, from `docs/SEMANTICS_REGISTER.md` and the rows the program adds (its
plan: `docs/records/compat-final-plan-2026-11-19.md`). Each entry is marked **measured** (with where) or **read** (from
the pinned sources), and names its register rows. The register is the record; this page is its reading for a team
moving a project. A register id marked provisional is settled when the program's batch lands.*

**Who this is for:** a team bringing a legend-engine project to legend-lite.

**The one rule behind every entry** is the goal the user ruled on 2026-11-19 (~13:25, "Okay agree with all"), now
AGENTS.md's upstream-fidelity tenet: lite follows Pure; legend-engine's formats are matched, and its answers where they
agree with Pure; the rest is recorded. Where they do not agree, the difference is listed here, with what to write if
you need legend-engine's answer.

**When:**
- **today:** lite behaved this way before the compatibility program;
- **stage A:** lands with this page, the compatibility program's first batch;
- **stage B:** after stage A, once the user ratifies it.

## Where your answers can change

### 1. `substring` and `indexOf` count from 0, as Pure does
- **Which meaning you get depends on the door your request comes through, never on a setting:** lite's own route
  always answers Pure's; legend-engine's door answers legend-engine's, reading legend-engine's corrected-substring
  option exactly as legend-engine does.
- **You write**, in a query sent to the database: `$p.name->substring(1, 3)` and `$p.name->indexOf('b')` inside a
  `project`, over names `'abcdef'` and `'abc'`.
- **legend-engine** (on H2 and DuckDB) answers `'abc'` and `2`: the database's 1-based meaning, and 0 when the text is
  not found. Its corrected-substring option fixes `substring` only, never `indexOf`.
- **At legend-engine's door, lite answers legend-engine's** `'abc'` and `2`, on H2 and DuckDB, with no setting (the
  user's ruling of 2026-11-20 ~07:55, "Delete the settings, make engine only mode for engine for everything"):
  - each `substring` and 2-argument `indexOf` in a query sent to the database is sent as the database's own SUBSTRING
    over the arguments as given, and its own position function;
  - `substr`, and `substring` under legend-engine's corrected option, are sent as the database's SUBSTRING over
    `start + 1` and `end - start`, as legend-engine's processSubstr writes them;
  - so out of range the answer is the database's too, cut short as legend-engine's is (`'FX'->substr(1, 3)` is `'X'`);
  - on any other database such a request is refused by name until legend-engine's answer is checked there;
  - a host-side `let`, which legend-engine computes before the query, keeps Pure's meaning;
  - an M2M chain's transforms, a `~func` mapping and a graph fetch tree's qualified property are refused by name: the
    door cannot reach them to rewrite them;
  - legend-engine refuses the 3-argument `indexOf`; lite answers it Pure's way (item 10).
- **On lite's own route**, lite answers `'bc'` and `1`, and `-1` when the text is not found, with or without that option.
- **Why:** Pure defines both 0-based, with `substring`'s end excluded (legend-pure
  `essential/string/slice/substring.pure:53`, `essential/string/index/indexOf.pure:39`).
- **Out of range, lite's own route raises Pure's error** in the database, where legend-engine passes the positions to SQL
  unchecked (H2 clamps past the end):
  - a start below 0;
  - an end past the length;
  - an end before the start.
- **To get legend-engine's answer on lite's own route**, in range only (a start of 1 or more, and an end within the
  text): `substring($a - 1, $a - 1 + $b)` for legend-engine's `substring($a, $b)`, and `substring($a - 1)` for its
  `substring($a)`. At a start of 0, H2 reads position 1 while the rewrite starts at -1 and raises Pure's error; past the
  end, H2 clamps while Pure raises. For `indexOf`, `indexOf(...) + 1`, which also turns Pure's -1 into legend-engine's
  0.

### 2. The SQL you are shown is lite's own
- **You write:** `toSQLString(...)`, `planToString(...)`, a `toDDL` function, or read an execute result's
  `activities[].sql`.
- **legend-engine** prints its own SQL spelling.
- **lite prints** the SQL it actually runs, on all 12 databases it has a dialect for. Before stage A it printed only
  H2's, DB2's and Composite's legend-engine text.
- **For a database lite has no dialect for** (DB2, Composite, Oracle, SQL Server and others), lite refuses by name:
  "SQL dialect for database type 'DB2' is not implemented yet".
- **Why:** SQL text is never promised. A test that checks SQL text is still judged, by running legend-engine's
  expected SQL and comparing answers.
- **To get legend-engine's answer:** compare results, not SQL strings.
- **When:** stage A.
- **Measured:** of legend-engine's 2,761 corpus tests, 145 on H2 and 149 on DuckDB stop passing, as the merged batch's
  lanes measured before item 1 joined it: H2's fail roster goes 276 to 421, DuckDB's 108 to 257. Their kinds
  (`A2-roster.tsv`):
  - **text only:** 139 on H2 and 143 on DuckDB check only the SQL text;
  - **plan structure:** 6 on each check legend-engine's plan structure (a `supportsStream` flag on its plan's
    parameter-validation node);
  - **answers the text had hidden** (items 12 and 13) are not among them. The user ruled them legend-engine defects
    before (2026-09-05 and 2026-09-08), so they are accepted divergences again (the user, 2026-11-19 ~20:35). Four
    of batch 144's rows go back on the accepted rosters, and two H2 rows are new. The accepted rosters go H2 41 to
    44 and DuckDB 46 to 49. Each of those rows left its fail roster on the merged batch, so each witness matched.
- **With item 1 in the same batch**, each fail roster gains its 7 more. Three of them are SQL-text tests that the old
  `indexOf` hid, and four are item 1's answers. The expected totals are H2 276 to 428 (+152) and DuckDB 108 to 264
  (+156). The figure of record is the judges' measurement on the batch's final head, still pending.
- Every other SQL-text test passes by its answer.
- Studio's "generate plan" for an ordinary query answers byte for byte as before.
- Evidence: A2's corpus rosters, exact against `A2-roster.tsv`, and `server/PureV1SqlTextTest`.
- **Register:** S380 (provisional), which supersedes S4.

### 3. Maths legend-engine leaves unchecked raises Pure's error

legend-engine writes no check for these, so the database answers. Lite raises Pure's error.

| You write | legend-engine answers | lite answers | To get legend-engine's answer |
|---|---|---|---|
| `[1,2,3,4,5]->slice(3, 2)` (DuckDB) | `[]` | Pure's error | `if($lo > $hi, \|[], \|$x->slice($lo, $hi))` |
| `5->rem(0)` (DuckDB) | `null` | Pure's error | `if($d == 0, \|[], \|$x->rem($d))` |
| `range(0, 5, 0)` (DuckDB) | `[]` | Pure's error | `if($step == 0, \|[], \|range(...))` |
| `1->bitShiftRight(63)` (DuckDB) | `0` | Pure's error | `if($n > 62, \|0, \|$x->bitShiftRight($n))`; `-1` for a negative `$x` |
| `sqrt(-2.0)` (H2, through the legend-engine server) | `null` | Pure's error | `if($x < 0, \|[], \|sqrt($x))` |
| `x / 0` (DuckDB, through the legend-engine server) | `null` | Pure's error | `if($d == 0, \|[], \|$x / $d)` |
| `acos(2.0)`, `asin(2.0)` (any value outside -1 to 1; H2) | `null` (the database's NaN) | Pure's error, `Unable to compute acos of 2.0` | `if(abs($x) > 1, \|[], \|acos($x))` |

- **The rewrites are per database.** On H2, `x / 0` already raises under legend-engine, so the guard would be wrong
  there. On DuckDB, `sqrt(-2.0)` already raises, likewise.
- **Why:** Pure defines these operations to raise. PCT, legend-pure's own suite, expects the error for the first five
  rows and the last.
- **For `x / 0`** PCT has no test, and legend-pure 5.99.0 raises for every zero divisor. Compiled legend-pure, the
  mode legend-engine runs Pure in and the one compatibility follows (S127), raises "Cannot divide 0 by zero"
  (`CompiledSupport.java:1481-1486`). The interpreter has no check of its own and fails on Java's arithmetic instead:
  with a Float or Decimal operand, `BigDecimal` raises "Division by zero" (`NumericAccumulator.java:893-896`); an
  Integer over the Integer 0 gives `Infinity` (`:1562-1565`, then `:1156-1161`), which `Divide.java:56` cannot make a
  Pure Float (a `NumberFormatException`, `ModelRepository.java:547-550`). lite raises its own division-by-zero error.
- **When:** stage B.
- **Measured:** H8 (j), (j.3), (j.4). legend-engine's DuckDB divide answer is its own (B1-R's oracle); lite's DuckDB
  server route was not run. DuckDB 1.5.6 answers the unchecked divide with `Infinity`, so only the guard matches
  legend-engine there.
- **Register:** a row comes with stage B's step that removes the shortcuts (B4, the user's D2).

### 4. Float literals are floating point, not exact decimals
- **You write:** `1.1 + 0.6`.
- **legend-engine on DuckDB** answers `1.7`: it writes the literal bare, and DuckDB computes it as a decimal. It
  writes the literal bare on Postgres, Databricks and Trino too, which also read it as a decimal, so the same answer is
  expected there (read from legend-engine's code; not measured on those three). On H2, legend-engine's literal
  processor writes `CAST(x AS FLOAT)`, a double, so H2 answers as lite does.
- **lite answers** `1.7000000000000002` on DuckDB, H2, Postgres, Databricks, Trino, SQLite, MariaDB and MySQL, at every
  door: a Float is a double, compiled Pure's answer. On ClickHouse, BigQuery and Snowflake lite still writes a Float
  literal as a decimal, at every door, until each is measured with the double (register S20), and answers `1.7`.
- **Why:** Pure's Float is floating point.
- **One measured consequence on Postgres:** `[3.14, 6.28, 9.42]->stdDevSample()` is `3.1399999999999997` in lite and
  `3.14` in legend-engine. Postgres's own `stddev_samp` over doubles is one unit in the last place low; over
  legend-engine's NUMERIC literals it is exact (register S421, ruled 2026-11-26: recorded, not rewritten). That is
  Postgres built for x86-64; built for arm64 it answers `3.14` in lite too (measured on macOS; arm64 Linux is not
  measured).
- **To get legend-engine's DuckDB answer:** write Decimal literals, `1.1D + 0.6D`, or use `toDecimal()`.
- **When:** since 2026-11-25 (the user's ruling, "yes delete the float decimal thing"; the compatibility doors no longer
  write legend-engine's bare DECIMAL literal).
- **Measured** (R1's M1, `docs/records/edition-homework/m1-float-literal.md`): PCT on DuckDB, 2 answers move toward
  compiled Pure, still within PCT's tolerance; the corpus on H2, 2 tests start passing; the corpus on DuckDB, pure/v1's
  answers and the engine lanes, no move.
- **Register:** S20, S9.

### 5. `toOne()` of an empty collection raises on lite's own doors
- **legend-engine** answers `null`: it writes no check (its `processNoOp`), and an empty collection is SQL's `null`.
- **lite raises an error** on its own doors, as Pure defines, in lite's own sentence ("collection size does not match
  the multiplicity: [1]"). At legend-pure's and legend-engine's doors it reads legend-pure's sentence ("Cannot cast a
  collection of size 0 to multiplicity [1]"), worded from the raise's record after the run (stage B's B1,
  2026-11-20); a size only the database counted prints `<computed>` there (register S389).
- **At legend-engine's door** (the user, 2026-11-20 ~13:10, "toOne yes needs to be fixed for engine"), a database-side
  `toOne()` of a value that is always empty (`[]`, `[]->cast(@Integer)`) answers legend-engine's `null` on H2 and
  DuckDB; on a database where legend-engine's answer is not yet checked, the request is refused by name. A `toOne()` of
  a value read from a row already answers `null` on both doors (lite lets a row's value through unchecked, as
  legend-engine does). Two cases keep lite's raise at that door:
  - a literal list of two or more, which legend-engine refuses at planning with Pure's sentence;
  - a value computed in the query that is empty at run time but not always empty. legend-engine's answer for it is not
    yet asked.
- **To get legend-engine's answer on lite's own doors:** `$x->first()`.
- **When:** today.
- **Measured:** the pure/v1 net's `raise.toOneOfEmpty`, against legend-engine's own answer (B1-R's oracle): at
  legend-engine's door both answer `null`.
- **Register:** S384 (provisional).

### 6. `isNumeric`, `parseDecimal`, `parseJson` on unusual input
- **legend-engine:**
  - `isNumeric` on DuckDB is "has no cased letter", so `' 1 '`, `''` and `'+3'` count as numeric; on H2 it is a
    plain decimal's text (an optional minus, digits, an optional point and digits), so `'+3'`, `'1e5'` and `''` do
    not. At legend-engine's door lite answers each database's own (corrected 2026-11-26: until then lite's door
    answered DuckDB's form on H2 too);
  - `parseDecimal` cuts: to `DECIMAL(5,2)` on H2, so `'123.450021'` becomes `123.45` and 1000 or more is an error; to the database's own bare `DECIMAL` elsewhere (DuckDB keeps three places, `123.450`);
  - `parseJson` patches concatenated objects.
- **lite** answers each Pure's way: numeric text by its full form, an exact decimal, a JSON parse.
- **When:** stage B.
- **Measured:** corpus: `isNumeric` 0 tests, `parseDecimal` 2 per database, `parseJson` 1 lost on DuckDB and 1 gained
  on H2. Evidence: H5 task 0.
- **Register:** S370, S365 (`parseDecimal` re-ruled by the user 2026-12-02, "Agree with fixing parseDecimal in engine mode using option A": Pure's exact parse at legend-engine's door too); `parseJson`'s row comes with stage B.

### 7. H2 runs in its regular mode
- **legend-engine** opens H2 with `MODE=LEGACY`, which allows comparing a yes/no column with a number.
- **lite** opens H2 with H2's own defaults. Lite writes every null ordering explicitly, so no ordering changes.
- **To keep the comparison working:** compare with `true` and `false`, not with 1 and 0.
- **When:** stage B.
- **Measured:** 1 corpus test (a mapping filter `active = 1` on a `BIT` column). Evidence: H8 (h).
- **Register:** S368.

### 8. legend-engine's feature flags
- **The corrected-substring flag** is read at legend-engine's door only, as legend-engine reads it: without it,
  `substring` is sent with its positions as given; with it, as legend-engine's corrected form (item 1). Lite's own
  route ignores it: `substring` is Pure's there. **When:** stage A.
- **The legacy null-equality flag** is refused by name. **When:** stage B.
- **The enum push-down flag** is accepted and changes nothing, since lite always transforms enums in SQL. **When:**
  stage B.
- **The two flags lite has never implemented** stay refused by name, as today.
- **Read:** H8 (a.3). 7 corpus tests set a flag, and 1 needs the legacy flag; it checks SQL text only.
- **Register:** S130 (rewritten); the other flags' row comes with stage B's flag step (B5).

### 9. Error messages
- **legend-engine's message** is often its database's own error over legend-engine's SQL.
- **lite gives,** in legend-engine's error envelope and with the same status, wherever lite answers legend-engine's
  API (lite's server, and the Python host's `pure/v1` execute):
  - for an error lite raises at run (division by zero, `toOne` on the wrong size, a bad date, ...) and for a kinded
    compile error, legend-pure's sentence, worded from the error's record after the run (stage B's B1, 2026-11-20). A
    value only the database held prints `<computed>` ("Cannot divide <computed> by zero" where the dividend is a
    column; register S389);
  - for any other compile error, lite's own sentence; for a database's own error, the database's words.
  - Neither side points into your code (legend-engine's can carry a position in legend-engine's own Pure).
  - lite's own screens (the browser tab, lite's own API, the Python library) give lite's own sentence, as they do for
    every error, including where the tab runs a plan it asked a legend-engine server for.
  - A query's accessor over a database the model does not hold reads "Can't find database", legend-engine's words for
    a mapping's reference, where legend-engine says "The store … can't be found." (register S391, proposed).
- **When:** stage B's B1.
- **Measured:** the pure/v1 net (for example divide by zero: 500 on both, different words); legend-engine wraps a
  check its Pure plans fail as a `PureAssertFailException` with the assert's location, and refuses some at planning in
  its own words (`%2017->hour()`: "Ensure the target system understands Year or Year-month semantic.").
- **Register:** S390 (proposed), S389 (`<computed>`), S391 (proposed).

### 10. lite answers where legend-engine refuses
- **legend-engine** refuses some functions at planning ("No SQL translation exists ..." and the like).
- **lite answers them**, and checks those answers against PCT's expected values.
- **What it means for you:** a query written against lite may not run back on legend-engine.
- **When:** today.
- **Measured:** on DuckDB, 99 of legend-engine's 110 refused PCT tests answered and 109 failures fixed; on H2,
  28 of 36. Evidence: B1-R's lane, H7.
- **Measured on the corpus:** no runnable verdict moves (census B2's H8 (k)).
- **A close case, where legend-engine accepts the query but computes no value:** a `graphFetch` whose `serialize`
  tree names a qualified property the fetch tree lacks.
  - legend-engine writes that property as `null`, or fails partway through the response.
  - lite computes the property from its definition, as for any qualified property.
  - This is on main today; A3 found it.
  - Ruled by the user on 2026-11-19 (~23:20, "Yes to A"): recorded as a difference, not refused.
  - Register: S388 (provisional id).
- **Register:** S385 (provisional).

### 11. The last digit of some maths on Windows and macOS
- **What happens:** DuckDB and SQLite compute their maths functions with the operating system's maths library. On
  Windows and on macOS, the last digit or two of a Double can differ from Linux, legend-engine's own platform for its
  results:
  - **Windows:** `sinh`, `cosh` and `tanh` (the same values on DuckDB and SQLite), `cbrt` and `pow`;
  - **macOS:** `acos`, `asin` and `cot` (DuckDB and SQLite), `cbrt` (DuckDB), `sinh` and `cosh` (DuckDB and SQLite),
    and in the relational corpus `atan2` and `tan` (DuckDB), each exactly one unit in the last place.
- **H2** matched on both: it computes in Java.
- **Why:** this is the database's own platform, not lite's choice. Lite does not recompute the database's answer.
- **To avoid it:** compare such results with a tolerance.
- **When:** today.
- **Measured:** the edge golden net on each operating system. On Windows, 30 lines (17 named facts,
  `pct/src/test/resources/edge/overlay_windows.tsv`); on macOS, 31 lines (16 named facts, `overlay_macos.tsv`). No
  order, locale, path or line ending moved on either. Evidence: PR #123's runs on both, its overlays.
- **In the relational corpus** (measured 2026-11-26 on PR #141's macOS run 45788970603): on macOS, five DuckDB tests
  that compare an answer with a value written in the test fail, because that value is Linux's. They are
  `sqlFunction::acos::testProject`, `asin::testProject`, `atan2::testProject`, `tan::testFilter` and
  `tan::testProject`. H2's corpus and Windows' corpus did not move. The corpus lanes name each such test in their own
  overlay, `spec/src/test/resources/rcorpus/overlay_macos.tsv`: the test, the lanes, the function, the Linux value and
  the macOS value.
  - On macOS a row is applied only when the test fails exactly that way: its first assert, naming both values once.
  - On every other OS the row's test must pass.
  - So a stale row fails, and so does any other difference. The user approved the overlay on 2026-11-26.
- **Register:** S382 (provisional).

### 12. `joinStrings` with a separator joins with it, as Pure does
- **You write**, in a query sent to the database: `[$r.firstName, ' ', $r.lastName]->joinStrings('|')`, or with a
  prefix, separator and suffix, `->joinStrings('[', ',', ']')`.
- **legend-engine's SQL** concatenates the separator, and the prefix and suffix, as further elements:
  `concat(first, ' ', last, '|')`. It answers `'Anthony Allen|'`, and `'Anthony Allen[,]'` for the 3-part form.
- **lite answers** Pure's: `'Anthony| |Allen'` and `'[Anthony, ,Allen]'`.
- **A hash over such a join differs with it** (`->joinStrings('|')->hash(HashType.MD5)`).
- **Why:** Pure's `joinStrings` puts the separator only between the strings (legend-pure
  `essential/string/toString/joinStrings.pure:18-21`).
- **To get legend-engine's answer:** concatenate yourself, for example `$first + ' ' + $last + '|'`.
- **Ruled:** by the user on 2026-09-05, as a legend-engine defect ("quarantine/bucket those as engine bugs"), and the
  accepted divergence confirmed on 2026-09-08 (`docs/GATES.md`, batches 67b and 144).
- **When:** today. From 2026-09-21 until A2 the corpus test passed on its SQL text alone. Since A2 its rows are
  compared again.
- **Measured:** the corpus's `testToSQLStringForTDSStringJoin` and `testHashFunctions`, on H2 and DuckDB (class b of
  `A2-roster.tsv`). With this batch they are accepted divergences, on the accepted rosters (item 2).
- **Register:** S386 (provisional).

### 13. `firstDayOfWeek` is the Monday on every database, as Pure defines it
- **Pure defines it** as the most recent Monday (legend-engine's own `core/pure/corefunctions/dateExtension.pure:202`,
  `mostRecentDayOfWeek(DayOfWeek.Monday)`).
- **legend-engine on H2 answers the first day of the week in the Java locale H2 runs under.** It writes
  `date_trunc('week', ...)`, and H2 starts that week on the locale's first day.
  - Under `en_US` that is the Sunday: `2014-11-30` for Thursday `2014-12-04`.
  - Under `en_GB` or `fr_FR` it is the Monday, `2014-12-01`.
- **legend-engine on DuckDB answers the Monday**, as lite does.
- **lite answers the Monday** on every database, whatever the locale.
- **Ruled:** by the user on 2026-09-05, as a legend-engine defect ("quarantine/bucket those as engine bugs"), and the
  accepted divergence confirmed on 2026-09-08 (`docs/GATES.md`, batches 67b and 144).
- **When:** with this batch (A5's H2 fix in #127; before it lite's H2 followed the locale too). From 2026-09-21 until
  A2 the corpus test passed on its SQL text alone; since A2 its rows are compared again.
- **Measured:**
  - The corpus's `testToSqlGenerationFirstDayOfWeek` on DuckDB (class b of `A2-roster.tsv`). Its rows were appealed
    against legend-engine's H2 under `en_US`: `2014-11-30` there, `2014-12-01` from lite.
  - With this batch it is an accepted divergence on both databases (item 2). On H2 the merged batch's lane accepts
    it with legend-engine's answer as the witness, `2014-11-30`. That lane ran before item 1 joined; item 1 does not
    touch this test. The judges' measurement on the final head is the figure of record, still pending.
  - Both databases were asked directly under `en_US`, `en_GB` and `fr_FR`
    (`docs/records/compat-homework/A3-piece4/first-day-of-week-probe.md`, on `claude/census-b2`).
- **Register:** S387 (provisional).

### 14. A table's text used inside a query (stage B)
- **You write** a relation's `toString()` or `toCSV()`.
- **Where that text is the program's last step** (an assert's side; every PCT test), compatibility prints legend-pure's
  text from lite's rows, as legend-pure itself does, for a relation whose columns the compiler knows. A raw grid
  (`executeInDb`) is not lifted: its `toCSV` is lite's own text at every door, so an empty grid's CSV is its header
  line alone where legend-engine writes a second newline (posted to the user, 2026-11-25). The text of a pivot whose
  columns nothing names is refused by name at every door.
- **Where the text is used further** inside the query (`->toString()->length()`), the database computes lite's own
  text:
  - a whole Float prints `2.0`;
  - a date with a time prints `2000-10-25T06:30:00.000000000Z`, where legend-pure prints `+0000`;
  - an empty cell prints `null`.
- **`toCSV` too:** lite's route prints a relation's `toCSV` in the database, the helper's layout with lite's own value
  texts: a null is an empty field and an empty String `""`, and under `toCSV(t, true)` a null is the word `null` and
  every String is quoted, where legend-engine writes `TDSNull` and an empty String as nothing (register S420). Every
  row ends with its own newline, so a relation with no rows is the header line alone, where legend-engine's helper
  writes a second newline (and a one-column relation's one null row reads the same as none there). Under
  `toCSV(t, true)` an enumeration's value named `null` is written `null`, as a null is: a known collision (an
  enumeration's cell is quoted only where its name holds a comma, a quote or a line break). A Float cell is the
  database's own full-precision text of the double, its own cast or format function and never a text composed in SQL,
  in lite's product and in a `toCSV` used further in a query at every door (`1e-05` on DuckDB, `1.0E-5` on H2,
  `1.0e-05` on SQLite, each read back as the very double; NaN and the infinities each database's spelling; the user's
  ruling of 2026-11-25, "okay make exact"; Snowflake, BigQuery and Databricks not yet measured), where the helper
  writes legend-pure's print (`0.00001`), as a last step's `toCSV` at legend-engine's and legend-pure's doors does
  (printed in Java, above); each other cell is lite's text of its value,
  as `toString` writes it. Lite keeps the `toCSV` name.
- **A TDS's `.csv`** is the same as `toCSV()` in lite's product (the user's ruling of 2026-11-25, ".csv in product, yes
  same as toCSV"), where legend-engine joins the names with `", "`, writes an empty cell `TDSNull` and ends with no
  newline; at legend-engine's and legend-pure's doors a last step's `.csv` is legend-engine's text (register S405).
- **Until B2b's S6**, a text used further at legend-engine's door writes its Float and DateTime cells as that door
  writes a value's text (legend-engine's in-query cast for a Float, legend-pure's `+0000` for a DateTime), except
  `toCSV`'s Float cell, the database's own full-precision text there since 2026-11-25; a last step whose relation the door
  lifts is legend-pure's or legend-engine's own text (above).
- **Ruled:** by the user on 2026-11-19: ~18:05, "Agree with all four table printing recommendations"; ~18:12, "Yes
  record it, and count the nested cases"; ~18:36, "Null is good"; ~20:05, "toCSV yes toString or another easy
  database sql that makes sense"; and on 2026-11-25, "For csv we can do empty cell for null and "" or '' empty string
  and the toCSV(true) do null for null and quoted strings?" and "Okay to both csv ones" (no rows, and the enumeration
  value named `null`).
- **When:** stage B (B2b S5a and S5b, 2026-11-24 and 2026-11-25; the no-rows rule and the enumeration named `null`
  with the user's ruling of 2026-11-25, after S5c).
- **Measured:** no PCT or corpus case prints a table used further; channel B's lite lane prints 423 tables, of which
  390 are legend-pure's text and 33 differ only by an abstract Date's text (docs/records/compat-b2-progress.md, S5a).
- **Register:** S312 and S316 as amended for S5a and S5b (docs/records/d-register-rows-2026-11-16.md), S402, S420.

### 15. Two date-times at the same instant are equal, whatever their written precision (item 3, stage B)
- **You write** `assertEquals(%2020-01-01T10:00:00.000, %2020-01-01T10:00:00)`, or compare a literal written to the
  second with a timestamp column's value.
- **legend-pure** says not equal: a date's written precision is part of its value (`AbstractPureDate.equals`).
  **legend-engine** reads every timestamp back at nine subsecond digits, so a literal written to the second fails
  against its own column (73 expected failures in its relational PCT manifests). **read**
- **Lite's product** compares a date by its kind and its instant, as the database does: equal. A day is never a
  date-time, and a year never a year-month, as in Pure. **measured** (`AssertBarTest`)
- **The other face:** `assertNotEquals(%2020-01-01T10:00:00.000, %2020-01-01T10:00:00)` fails in lite's product,
  where legend-pure passes it; so do `assertNotEq` and `assertNotContains` of such a pair.
- **Every subsecond digit a value carries is compared**, up to nine. A date-time literal with a nonzero tenth digit is
  refused when the query is planned (register S181); lite never cuts or rounds a digit.
- **A test's own setup text** (`executeInDb`'s SQL, written for H2): in legend-engine's edition it is sent whole, and
  each database holds a date-time's digits as it does -- Postgres and MySQL round `.123456789` to `.123457`, MariaDB
  cuts it to `.123456` -- as legend-engine sends it (register S181, amended by edition 2026-12-05). In lite's and
  legend-pure's editions such a value is refused by name where the column keeps fewer digits. **read**
- **On DuckDB**, an assert whose values have nanoseconds compares them in DuckDB's nanosecond timestamp, which holds
  the days 1677-09-22 to 2262-04-10; a value outside them in such an assert is refused by name. Any other date-time
  assert compares to the microsecond, in every year, and refuses by name a value with a digit past the sixth.
- **A year and a year-month** compare by their numbers, and a Date's kind (year, year-month, day, date-time) is read
  from how it is built, in every year.
- **On legend-engine's and legend-pure's doors** the same rule since 2026-11-24 (one rulebook for the judge; until then
  Pure's answer, the host judge's compatibility forms; no compatibility test's verdict moved).
- Register S399.

### 16. Two whole Variants are not compared (item 3)
- **You write** `fromJson('{"a": 1}') == fromJson('{"a":1}')`, `assertEquals` over two Variants, or `contains`, `in`,
  `indexOf`, `removeDuplicates`, `distinct`, `union` or `isDistinct` over a list holding Variants.
- **legend-pure** compares two Variants by identity: two documents built apart are never equal, whatever they hold.
  A Variant is never equal to a number or a String. **read** **asked** (legend-pure's compiled runtime)
  **legend-engine** compares a Variant column with its database's own `=`, and refuses `fromJson` when it plans. **read**
- **Lite** refuses the comparison by name: a database cannot compute identity. Compare a path (`get`), a typed value
  (`to(@T)`), or the JSON text (`toString()`, a Variant's JSON text in lite: lite has no `toJson` over a Variant) instead. A Variant against a value of another type is not equal, as in
  Pure, read through every expression typed `Any` to where its values come from (a cast, a list, an `if`, `first`,
  `filter`, `map`, ...); a Variant inside a list of other values, or held in a `Pair`, a `List` or a `Map` (in a member
  declared `Any` too), or in a key declared Variant, compared by equality is refused too. The one difference from legend-pure: the same Variant compared with itself, which Pure
  answers true and lite refuses. Not yet refused: a relation's `distinct`, `groupBy` or join over a Variant column,
  and a value typed `Any` that comes from a variable or a stored property, which use the database's own equality. **measured** (`AssertBarTest`)
- Register S401.

### 17. A failed assert's words: legend-pure's sentences, lite's value forms (B3 step 3, 2026-11-24)
- **You write** an assert that fails: `assertEquals(1, 2)`, `assertContains([1, 2], 3)`, `assert(false)`.
- **legend-pure** says `expected: 1` and `actual:   2` on two lines, `[1, 2] does not contain 3`, "Assert failed";
  legend-engine's runs print the same. **read**
- **Lite** says legend-pure's sentence where it has one -- `expected: 1, actual: 2` on one line,
  `[1, 2] does not contain 3`, "Assert failed", "Execution error message mismatch. ..." -- with lite's own forms of the
  values in it (a Float, a date, a list as lite prints them); six kinds legend-pure has no sentence for keep lite's own
  (the same elements, the same instance, an instance of, a TDS's equivalence, a tolerance, an error with no position).
  One catalog, written from the values both judges compared, on every route. Whether a test passes or fails is
  unchanged on every lane. **measured**
- **When:** item 3 (lite's own words), B3 step 3 (legend-pure's sentences, the user's ruling of 2026-11-24: "keep errors
  close to pure when cheap/fast so don't have to reword everything on compatibility").
- Register S398.

### 18. `round` sends a half to the even neighbour, as Pure does (the edition program, 2026-11-26)
- **Which meaning you get depends on the door,** as in item 1.
- **You write**, in a query sent to the database: `$t.price->round()` over the values `16.5` and `-16.5`.
- **legend-engine** (on DuckDB and H2) answers `17` and `-17`: it sends the database's own `round`, which sends a half
  away from zero. Its own test manifests record these two answers as known failures against Pure.
- **At legend-engine's door, lite answers legend-engine's** `17` and `-17` on DuckDB and H2, with no setting. A `round`
  in a host-side `let`, which legend-engine computes before the query, keeps Pure's meaning. On any other database
  such a request is refused by name until legend-engine's answer is checked there.
- **On lite's own route**, lite answers `16` and `-16` on every database.
- **Why:** Pure defines `round` as half to even (legend-pure's own tests, `round::testPositiveFloatRoundHalfEvenDown`
  and `testNegativeFloatRoundHalfEvenUp`).
- **Register:** S422.

### 19. `toDecimal` keeps the value's digits, as Pure does (the edition program, 2026-11-26)
- **Which meaning you get depends on the door,** as in item 1.
- **You write**, in a query sent to the database: `$t.price->toDecimal()` over the value `3.8`.
- **legend-engine** casts to the database's DECIMAL with no precision written, and each database gives that its own
  size: three fraction digits on DuckDB (the database holds `3.800`), none on H2 (`4`; legend-engine's own H2 test
  record says "expected: 3.8D, actual: 4D").
  - On DuckDB that type holds 15 digits before the point, so a value of 10^15 or more raises there.
- **At legend-engine's door, lite answers legend-engine's on H2**, with no setting. In a host-side `let` it keeps
  Pure's meaning.
  - **On DuckDB lite keeps Pure's `3.8` for now:** legend-engine's value there is the same number printed two ways
    (`3.8D` by legend-engine, `3.800D` by lite), and it rounds past the third fraction digit where lite does not.
    Not yet matched.
  - On any other database lite keeps Pure's `3.8` too, and does not refuse the request (legend-engine writes
    another form on each: Postgres keeps `3.8`, Snowflake and ClickHouse name a precision, Trino and BigQuery have
    none). Not yet matched there.
- **On lite's own route**, lite answers `3.8` on every database.
- **Why:** Pure's `toDecimal` changes the type and keeps the number. Dropping or padding digits by the database's
  default is legend-engine's SQL, not Pure's meaning.
- **Register:** S423.

### 20. A text parsed to a number keeps Pure's width (the edition program, 2026-11-26)
- **You write**, in a query sent to the database: `$t.text->parseInteger()` or `$t.text->parseFloat()`.
- **legend-engine** casts the text to the type its SQL names for each database:
  - a 32-bit `integer` on H2, Postgres, Trino and ClickHouse, so `'3000000000'` raises there;
  - a single-precision `float` on DuckDB and ClickHouse, so `'3.14'` becomes `3.140000104904175` once it meets a
    double, and `'16777217'` becomes `16777216`.
- **lite** casts to Pure's Integer and Float on every database: 64 bits and a double. `'3000000000'` parses, and
  `'3.14'` is the double `3.14`.
- **The same in both:** inside a store query at legend-engine's door there is no grammar check, and a text that is no
  number is refused by the database's own conversion error. In a host-side `let`, on lite's own route, and on a
  database legend-engine does not have (SQLite, MariaDB, MySQL, MongoDB), lite checks the text first and raises its
  own error.
- **Why:** Pure's `parseInteger` and `parseFloat` have no 32-bit or single-precision limit. The narrower types are
  legend-engine's choice of SQL type, not Pure's meaning.
- **Register:** S424.

### 21. `dateDiff` counts as Pure does; `splitPart` splits as Pure does (the edition program, 2026-11-26)
- **Which meaning you get depends on the door,** as in item 1.
- **You write**, in a query sent to the database: `dateDiff($t.start, $t.end, DurationUnit.WEEKS)`, or
  `$t.text->splitPart(',', 2)`.
- **legend-engine** sends the database's own function, and the databases disagree:
  - a week from Saturday to Sunday is `0` on DuckDB (seven elapsed days) and `1` on H2 (a week boundary crossed);
  - from 10:59:59 to 11:00:01 is `1` hour on both (a boundary crossed);
  - DuckDB's `split_part('a,b,,c', ',', 3)` is `''`: it keeps the empty part.
- **At legend-engine's door, lite answers legend-engine's**, with no setting: `dateDiff` on DuckDB and H2, `splitPart`
  on DuckDB. In a host-side `let` both keep Pure's meaning.
- **On lite's own route**, on every database: a week is a Sunday boundary crossed (Saturday to Sunday is `1`); hours,
  minutes and seconds are whole units elapsed (10:59:59 to 11:00:01 is `0` hours); `splitPart` drops empty parts
  (`'a,b,,c'` part 2 is `'c'`) and an index past the parts is an error.
- **Why:** Pure defines both; one query should answer the same on every database.
- **Register:** S425, S426.

### 22. Comparing two different types is a compile error on lite's own route (the equality rule, 2026-11-24 and 2026-11-26)
- **Which meaning you get depends on the door,** as in item 1: at legend-engine's door a comparison is sent to the
  database as written, legend-engine's answer, with no setting.
- **You write**, on lite's own route: `$x.kind == 'CITY'` where `kind` is an enumeration, `$x.day == $x.stamp` (a day
  against a date-time), `$x.count == $x.ratio` (an Integer against a Float).
  - **An Integer against a Decimal is not a mistake** (the user's ruling of 2026-11-27): the two are exact numbers,
    compared by value, so `$x.count == $x.amount` compiles and `1 == 1D` is true. Numbers are of two families,
    exact (Integer, Decimal) and approximate (Float); only a comparison across the two is refused.
- **legend-engine** sends the comparison to the database, which converts one side by its own rules.
- **lite** refuses to compile it and names the two types and the fix: write both sides in one type (an enumeration's
  own value, `toFloat()`, `toString()`). Two values are equal only when they have the same type and the same value.
  - The rule holds everywhere Pure is written: the query, a function, a derived property, a constraint, a mapping.
    - A function whose body is typed afresh for each call (generic over a relation's columns, or taking a table
      with no declared columns) is checked at the call: two different types the call gives are that call's
      compile error, naming the function. A parameter its author declared `Number`, `Any` or `Date` is compared
      when the query runs instead (two types are then never equal).
    - A property declared `Number`, `Any` or `Date` takes the type of the column it reads. A comparison the query
      writes between two such that can never be equal (a whole-number column against a floating-point one; a day
      against a date-time), an ordering included, is refused when the query is planned.
    - lite's own SDLC uses the same check, so a tree holding such a comparison in a function does not land there.
      A way for a project to be taken with legend-engine's meaning instead is planned, not built.
  - **A number literal is not a mistake:** written against a number of another type it reads as that type when it
    is exact there. `$x.qty > 0` over a Float is `> 0.0`; `$x.salary < 50000` over a Decimal is `< 50000D`. Only a
    literal that cannot be that type (`1.5` against an Integer), two literals (`1 == 1.0`) and a Decimal literal
    (`1.5D`) are refused. So is a computed value: `$x.ratio > 1 + 1` over a Float is still a mistake, because
    `1 + 1` is no longer a literal.
  - A value whose type is known only when the query runs (`Any`, `Number`) is compared when it runs: equal means the
    same type and the same value.
- **Why:** a comparison across types usually hides a mistake, and each database converts differently, so the same
  query would answer differently on two databases. Refusing it when the code is compiled is the one answer that is
  the same everywhere.
- **Register:** S127 (as amended 2026-11-25, 2026-11-26 and 2026-11-27).

### 23. Equal numbers of different types: where a sort puts them, which one `max` and `min` keep (the edition program, 2026-11-26)
- **Which meaning you get depends on the door,** as in item 1.
- **You write** a list that holds the same number in two types: `[3.0, 3, 1]->sort()`, `[3, 3.0]->max()`,
  `[3, 3.0]->least()`.
- **legend-engine and legend-pure** compare by value, so `3` and `3.0` tie, and the answer follows the order they
  were written in:
  - a sort keeps a tie as written: `[3.0, 3, 1]->sort()` is `[1, 3.0, 3]`, `[3, 3.0, 1]->sort()` is `[1, 3, 3.0]`;
  - a number list's `max` and `min` keep the last written of a tie: `[3, 3.0]->max()` is the Float `3.0`,
    `[3.0, 3]->max()` the Integer `3`;
  - `max(3, 3.0)` and `min(3, 3.0)` keep the left one;
  - `greatest` keeps the last written, `least` the first.
- **At legend-engine's door and at legend-pure's, lite answers the same,** on every database.
  - Inside a query sent to a database, legend-engine lets the database choose the result's type, so `max` of an
    Integer column and a Float column comes back a Float even when the Integer was kept (`3.0`). At legend-engine's
    door lite answers the same for `max` and `min` of an Integer and a Float (since 2026-11-27).
  - One difference stays there: for any other pair of types (an Integer against a Decimal) and for a list's `max`
    over columns, lite keeps the winner in its own type. The number is the same; its type may not be.
- **On lite's own route** numbers are of two families, exact (Integer, Decimal) and approximate (Float), and a tie
  of value is placed by family: an exact number, then a Float. `[3.0, 3, 1]->sort()` is `[1, 3, 3.0]` however it
  was written; `max` and `greatest` of a tie keep the Float, `min` and `least` the exact number. An Integer and a
  Decimal of one value are equal, so they keep the order they were written in (`[3D, 3.0, 3]->sort()` is
  `[3D, 3, 3.0]`). `max(3, 3.0)` written with two values of the two families is a compile error (item 22). (The
  user's ruling of 2026-11-27; until then the order was Integer, Float, Decimal.)
- **Why:** one set of values should give one answer, whatever order they happened to be written or read in.
- **Register:** S428.

### 24. A Float literal written into a Decimal's arithmetic is read as a Decimal (the edition program, 2026-11-27)
- **You write** arithmetic that mixes a Decimal with a written Float: `$p.amount * 0.1`, `$p.amount + 0.2`, where
  `amount` is a Decimal.
- **legend-pure** computes it as a Decimal, exactly: `0.10D * 0.1` is `0.010`.
- **legend-engine** sends it to the database with the literal as its extension for that database writes it, so the
  answer depends on the database: exact where the literal is written bare (DuckDB, Postgres, Databricks, Trino), a
  double's where it is written as a float (H2, SQLite, MariaDB, MySQL), for example `0.010000000000000002`.
  (Read from its literal processors; not run.)
- **Lite answers Pure's way on every database and at every door:** a Float literal in a sum, a difference or a
  product whose other operands are exact numbers, one of them a Decimal, is read as the Decimal its digits write.
- **Not covered:** a Float column (not a literal) in such arithmetic is still computed by the database as a double;
  a division is a Float whatever its operands, as in Pure; SQLite has no exact decimal and refuses a Decimal's
  arithmetic by name.
- Register row S429.

### 25. `==` on two tables is strict; `hasSameElements` compares in any order (the edition program, 2026-11-27)
- **You write** a comparison of two tables as a query's answer: `|$a == $b`.
- **legend-pure** compares two tables by identity (run on interpreted and compiled legend-pure, 2026-11-27): two
  written tables with the same columns and rows are NOT equal, and a table equals only itself (`$a == $a`). An
  `assertEquals` of two identical written tables fails there. Rows in any order are compared only inside a test, by
  `assertSameElements`.
- **legend-engine** never compares two tables: the query is refused by name, inside a store query and outside one
  (run the same day).
- **Lite, on its own route:** two tables are equal when their columns have the same names in the same order and
  their rows are the same in order, each cell by its column's type. A table whose order the query does not define
  (rows read with no sort, or past a grouping, a join or a union) is refused when the query is compiled, naming the
  two fixes: sort both sides, or use `hasSameElements`.
- **`hasSameElements(a, b)` is lite's own function** (upstream has none): two lists' elements, or two tables' rows under
  the same column names, the same in any order. Duplicates count: `[1, 1, 2]` and `[1, 2, 2]` are not the same.
- **The same wherever the comparison stands:** as the query's answer, inside an `if`, under `&&`, `||` or `!`, in
  a test's `assert(...)`. A list whose order the query does not define (a store's rows mapped to values) is refused
  under `==` as a table is.
- **Not covered:** a comparison of lists that reads the row it stands in (a filter comparing each row's list) is
  still the database's own list comparison, and `hasSameElements` there is refused by name. At legend-pure's and
  legend-engine's doors a `==` of two tables is the comparison it was, by the tables' values: two identical written
  tables are equal there, where legend-pure says they are not.
- Register row S430.

### 30. A Float's text used further in a program is lite's own (the edition program's step 8, 2026-11-26)
- **You write** a Float's `toString()`, or `format` with `%s`, `%f` or `%r`, or `toRepresentation()`, and go on
  computing with the text (join it, put it in a list, compare it).
- **legend-pure and legend-engine's own Java write** every digit of the double: `0.30000000000000004` for
  `0.1 + 0.2`, `0.000000013421` for `1.3421e-8`.
- **lite writes** its own text, computed by the database: six decimals, trailing zeros trimmed, a whole value
  keeping one (`0.3`, `0.0`).
- **Unchanged:**
  - a `toString` that is the program's last step, or is followed only by `replace`, `length`, `trim`, `startsWith`,
    `endsWith`, `contains`, `indexOf` or `split` with literal arguments, or by a `+` with literal texts, is
    legend-pure's text at legend-pure's door (PCT, the corpus's test code), written in Java from the value. In a
    test, the last step is an assert's own side (2026-11-29: where it stands, through the `let` it is bound to, or
    under an `assert` of `==`), and each cell of a row's text a test writes for a table
    (`$r.values->makeString(',')`) is printed the same way;
  - not that: `format`'s `%s` and `%r` of a computed Float, even as a last step, is lite's text (the user's ruling
    of 2026-11-29, "drop the format lift and record it");
  - a `toString` inside a query sent to the database at legend-engine's door is the database's cast, as legend-engine
    writes it, on every database legend-engine has.
- **At legend-engine's door, also lite's text:**
  - a Float's `toString` in code outside a query sent to the database (it is always used further there: that door
    answers no scalar today);
  - inside such a query, `format`'s `%s` and `%f` of a Float (legend-engine has no `format` there), and the
    `toString` of a Float held in a Number or an Any, where legend-engine writes the database's cast (open: the
    edition program's step 6).
- **Ruled:** by the user on 2026-11-26: "yes that's right but remember we have a list of chained functions that are
  okay after that you came up with"; "agreed on float/date text for engine".
- **Measured:** no recorded PCT, corpus, pure/v1 or edge-case answer moves on DuckDB, H2 or SQLite
  (`docs/records/edition-homework/step8/slice3-float-text-deletion.md`).
- **Register:** S437.

### 31. A date-time's text: the database's at legend-engine's door, lite's own in the middle of a program (the edition program's step 8, 2026-11-26)
- **You write** a DateTime's `toString()`.
- **Inside a query sent to the database, at legend-engine's door,** lite answers legend-engine's: the database's own
  cast of the timestamp, `2014-01-01 10:20:30.25` on DuckDB and H2 (a space, the fraction the value holds, no zone),
  a literal's too, on every database legend-engine has. legend-pure's text of the same value is
  `2014-01-01T10:20:30.250+0000`; legend-engine itself fails PCT's three `toString` tests of a DateTime, and so does
  lite at that door, since 2026-11-26.
- **At legend-pure's door** (PCT, the corpus's test code):
  - a literal's text is its written text and `+0000`, as legend-pure prints it;
  - a computed DateTime's `toString` at a last step, where the door can read it as a computation (a built-in
    function's call or a cast, directly or through a `let`), is written in Java: its seconds, the fraction without
    its trailing zeros, `+0000`. legend-pure keeps the precision the value carries (`.250+0000` where lite writes
    `.25+0000`): an instant from a database carries none;
  - every other text of a computed DateTime is lite's own, ISO 8601 with nine fraction digits and `Z`
    (`2014-01-01T10:20:30.250000000Z`): a `toString` the program goes on computing with, `format`'s `%s` and `%r`,
    `toRepresentation`, a `joinStrings` or a table's text used further, and a last-step `toString` of a value the
    door cannot read as a computation (your own function's result, a property).
- **`format`'s `%s` and `%r` of a DateTime literal** keep its written text at both doors.
- **Ruled:** by the user on 2026-11-26: "agreed on float/date text for engine"; "match engine for engine";
  "datetime for engine should use engines database form, datetime for pure is there a cheap format in database we can
  use or no? If there is a cheap standard format we can use maybe we should use everywhere for pure - if not go with
  lite in the middle".
- **Measured:** every recorded answer that depended on the edge's date-time text was a literal's
  (`docs/records/edition-homework/step8/moves-if-date-text-is-lites.md`); run on DuckDB, H2 and SQLite. Not measured:
  the cast's text on Postgres, Trino, Snowflake, ClickHouse, Databricks and BigQuery beside legend-engine's.
- **Register:** S438.

### 32. Where legend-engine computes in its own Java, lite answers as Pure does (the one-edition program, 2026-12-02)
- **Read, not run** (register S456 to S460). legend-engine runs most of a program in the database; what its store
  cannot take (a function with no SQL over a store query's rows, a lambda with no store at all) it runs in Java it
  generates. That Java agrees with legend-pure's in all but five places the research of 2026-12-02 found, and in those
  five lite answers Pure's way (the user, 2026-12-02: "yes pure's answer"); a sixth, found 2026-12-03, waits on the
  user's ruling (an Integer and a Float of one value each, which legend-engine's Java compares with Java's `==`, so
  `1 == 1.0` is true there; Pure's answer, and lite's since L4, is false):
  - **a Decimal `divide`:** legend-engine keeps the left operand's scale, so `1D / 3D` is `0.0`; Pure divides at sixteen
    places, `0.3333333333333333` (S456);
  - **`parseDecimal(s, precision, scale)`:** legend-engine rounds to `precision` significant digits and never raises,
    so `parseDecimal('12345.678', 5, 2)` is `12346.00`; Pure rounds to the scale and raises when the value needs more
    digits than the precision (S457);
  - **a Decimal's text:** legend-engine may write an exponent, `1E-7`; Pure and lite write `0.0000001` (S458);
  - **`dateDiff` in microseconds or nanoseconds:** legend-engine raises "Unsupported duration unit"; Pure counts (S459);
  - **`eq`:** legend-engine runs it as `equal`; Pure's `eq` is the same type and the same value, so `eq(1, 1D)` is false
    (S460).
- **If you need legend-engine's answer:** divide at the scale you want (`round`), parse with the precision your value
  fits, and compare with `==` where you meant `equal`.
- **When:** lite's answer to each is measured, and made Pure's where it is not, with its family in the program's step L4.

### 38. A table's lines from the test-data routes come in lite's row order (the one-edition program's batch A, 2026-12-03; ruled by the user, register S468)
- **You call** legend-engine's test-data routes, `generateTestData_WithSeed` or `generateTestData_WithDefaultSeed`
  (`pure/v1/execution`'s `TestDataGenerationAPI`), for a query: each table's name, its header and its rows, as text.
- **legend-engine** lays out each table's rows in the route's column order. Whether it orders a table's lines is not
  read: its Java is not in the pinned sources, and none of the records says it sorts them.
- **lite answers the same tables, headers and cells.** Within a table the lines come in the product's row order (by
  the cells in lite's column order); each line's cells in the route's column order.
- **What to do:** read a table's lines as a set, or sort them, where a client depends on their order.

### 39. Seven of legend-engine's own test answers lite does not give, each Pure's way (the honest-verdicts build, 2026-12-05; register S471 to S477, provisional, ruled by the user: "Yes on the 7")
- **What these are.** Seven tests of legend-engine's relational suite whose expected answers are not Pure's meaning of
  the query: two come from SQL legend-engine generates wrongly, one from another test's data (legend-engine itself
  answers as lite does there), three from legend-engine's Pure test client reading the server's answer back, one from a
  limitation legend-engine marks to fix. Lite answers each as Pure does and imitates none. Read from the pinned sources; lite's answers measured by the relational corpus
  (`docs/records/honest-verdicts-2026-12-05/round3/m4-casesheet.md`).
- **A filtered instance projected in a column** (S471, read): legend-engine's SQL projects the row's id whatever the
  filter keeps; lite's cell is empty where the filter keeps nothing (`[null, 2]`, where legend-engine gives `[1, 2]`).
- **A test whose rows come from another test's data** (S472, asked of legend-engine itself): `testDateTimeInclusiveRangeQuery`
  expects a row its own data does not hold. legend-engine, lite and Pure all answer its data's one row: not a difference
  of meaning, listed because lite's corpus accepts the test's failure.
- **A filter's parameter inside a projected column** (S473, inferred from legend-engine's rows): legend-engine reads
  `$e.age` on the outer row; lite reads it on each employee.
- **An empty text read back as null** (S474, S475, read): legend-engine's Pure test client rebuilds a relation through
  CSV, where an empty text becomes null; lite's answer is the empty text, which is not null.
- **`adjust` over a day** (S476, read): legend-engine's test client parses the `Date`-typed column as a date-time and
  prints midnight; lite keeps the day, as `adjust` keeps its input's granularity.
- **`isDistinct` in a checked graph fetch's constraint** (S477, read): legend-engine reports the constraint as "data
  not available", a limitation its own test marks to fix; lite evaluates it and reports no defect.
- **If you need legend-engine's answer:** none of these is a meaning a query of yours should depend on: each is a
  defect or a test client's reading of the answer. Where a client of yours reads an empty text as null, it reads lite's
  answer the same way.

### 40. A String property mapped to a number column holds the text on lite's own route (the honest-verdicts build, 2026-12-05 and 2026-12-06; register S484, final for legend-engine's edition; ruled by the user: RULINGS items 1, 8 and 17, and on 2026-12-06 the referee's question 2, "A - that's in engine compatibility mode right? If so then I'm good with that")
- **You write** a class with a `String` property and map it to a column of another kind, directly
  (`number: [DB] ACCOUNT.ID` over an `INT` column) or through a join (`code: [DB]@J | FIRM.NUM`).
- **legend-engine** reads the value bare: the cell is the integer, the column typed String. At legend-engine's door lite
  answers the same (its edition's rows; read, and measured by the relational corpus).
- **lite's own route and legend-pure's door** read the text, as Pure means a String property: `'11'`, not `11`, by a cast
  in the SQL. A `BIT` column reads `'true'` or `'false'`. A binary column is refused by name when the code is compiled
  (the user's ruling, 2026-12-06: "Refuse binary okay").
- **What to do:** where a client of yours reads the number, declare the property as the column's type (`Integer`), or
  read the text it now holds.

### 41. A Boolean property legend-engine's SQL writes as text (the referee build, 2026-12-06; register S485, ruled by the user: "B - that's in each one's own compatibility mode right? Then it's good")
- **You write** a Boolean property mapped through `case(equal(col, 'Y'), 'true', 'false')`, as legend-engine's own
  test models do.
- **legend-engine** answers a Boolean (asked of its runner, 2026-12-06), though its SQL writes the text `'true'` and
  `'false'`.
- **lite** answers the same Boolean. Only legend-engine's SQL text differs, which lite does not promise.
- **What to do:** nothing.

### 42. An `execute(...)` answered whole (piece 2(b), 2026-12-06; register S486, ruled by the user: "Yes whole result")
- **You write** a program whose last statement is a bare `execute(...)` of a query rooted at a relation.
- **legend-engine** refuses it at pure/v1's execute: its compiler has no handler for `meta::pure::router::execute`
  (read in the pinned sources).
- **lite** answers Pure's whole Result, `{"values": [...], "activities": [{"sql": ..., "comment": ...}]}`, with no
  timing, and the activity is the SQL lite runs. Refused by name:
  - a CSV or Arrow answer;
  - a query rooted at a class;
  - a relation whose columns are not known when the query is planned, such as a pivot whose columns nothing names
    (2026-12-07).
- **What to do:** read `.values` or `.activities` where you need one of them alone.

### 43. `toOne(values, message)` of nothing inside a query sent to the database, in legend-engine's edition (the audit backfill build, 2026-12-07; register S487, ruled by the user: "Okay so throw on message form in engine mode? I'm okay with that")
- **You write** `toOne($x.maybe, 'none')` inside a query sent to the database, over an operand that may hold no value.
- **legend-engine** refuses the call when it builds the plan: "No SQL translation exists for the PURE function
  'toOne'" (read in the pinned sources, not run).
- **legend-pure** raises your message.
- **lite** raises when the query runs, as Pure does. It raises Pure's size text, "Cannot cast a collection of size 0 to
  multiplicity [1]", not your message: a known gap, a follow-up.
- **The no-message `toOne()` is unchanged:** inside a query sent to the database it answers legend-engine's NULL
  (S384).
- **What to do:** use `first()` where you want the database's NULL.

### 44. A test body's own `->from(mapping, runtime)` (the audit backfill build, 2026-12-07; register S488, ruled by the user: "From() okay")
- **You write** a test body whose top-level code reads a query with its own `->from(...)`:
  `assert(m::P.all()->filter(...)->from(m::M, m::RT.runtimeValue)->toOne().id == 1.0)`.
- **legend-engine and legend-pure** raise "Cannot cast a collection of size 0 to multiplicity [1]". Their test runners
  call the test function's compiled Java directly, with no router or plan generation
  (`PureTestHelperFramework.java:341-357`, `PureTestBuilderCompiled.java:126-150`). So `from` runs its Pure body, which
  returns its argument, and `P.all()` finds no instance. This was read in the pinned sources, not run.
- **lite** runs it as a query against the store, so the body passes. This is shown at legend-engine's door and on the
  product's road. It is not tested at legend-pure's door.
- **Why:** upstream's raise comes from its test runner, not from what `from` means.
- **What to do:** nothing, unless a test of yours expects the raise.

## Gaps lite has today (not differences by design)

- **H2 functions lite does not write yet** are refused by name, never answered wrongly: `greatest`, `least`, `mode`,
  max and min of dates, the bit operations, splitting a string into rows, cube root, reverse, and list positions
  (`at`, `toOne` over a list).
  - These are 33 PCT tests on H2 in the pinned suites (Essential 6, Standard 27); Unclassified, measured once, adds 10.
    The product track is adding them.
  - H2 also answers `sqrt(-1.0)` with NaN and wraps a 63-bit shift. Pure has no NaN, so no query can reproduce that,
    and lite does not write shifts on H2 at all.
  - **Measured:** B1-R's lane; H8 (j.4).
  - A `toString()` of an `Any`-typed value that holds a list, in the middle of a chain, is refused by name on H2
    (register S469): Pure's bracketed list needs a list joined to text, which lite's H2 dialect does not write yet
    (H2 itself can). Every other database answers it.
- **`weekOfYear` and `dateDiff(..., DurationUnit.WEEKS)` on H2 follow the Java locale.** lite writes H2's
  `extract(WEEK ...)` and `DATEDIFF(WEEK, ...)`, and H2 starts their week on the locale's first day: Sunday
  2014-11-30 is week 49 under `en_US` and week 48 under `en_GB`.
  - lite's tests pin `en_US` (`tools/junit/defs.bzl:52-54`). The product server (`//core:server`) pins no locale, so
    it answers by its machine's.
  - A defect, for the product track. Measured: `first-day-of-week-probe.md` (item 13).
- **A model whose function calls a plan-text function compiles.** legend-engine's `toSQLString`, `planToString`,
  `executionPlan` and their neighbours are not a user's to call: legend-engine refuses a query or a model that calls
  one when it compiles it ("Function does not exist"). lite's legend-engine route refuses a QUERY that calls one, in
  the same error envelope with lite's own sentence, but its compile route still accepts a MODEL whose function calls
  one; the function is refused when a query calls it.
  - Register S427. Measured: `docs/records/edition-homework/r3/measured-plan-text-reachability.md`.
  - A legend-engine test that reads legend-engine's plan or SQL text, or prints it in an assert's message, is not
    offered: refused by name when the test is planned, nothing sent (register S467; eight of legend-engine's own
    relational tests).
- **Not supported yet:**
  - legend-engine's mapping test suites and service tests;
  - cross-store queries;
  - external formats;
  - databases lite has no dialect for;
  - handing plans to legend-engine, or taking plans from it (deferred).
- **A JSON document of a relation whose columns nothing names** (2026-12-07; S486) is refused by name. This covers a pivot
  whose generated columns no cast names, and a grid whose columns only the database names, under the whole Result,
  `toJSON` or `tdsToJSONKeyValueObjectString`. Pure answers it; until then lite's answer lost the generated columns. To
  read such a relation as JSON, name its columns with a cast first.
- **A join over such a relation, where the join's result would not carry its columns** (2026-12-07), is refused by name:
  - a pivot on the right of a join;
  - a pivot on the left of a prefix join or a legacy TDS join;
  - a pivot on the right of an asOfJoin, or on either side of a prefixed one.

  A plain join with the pivot on its left answers. Until then each of these answered without the generated columns.
- **Two tables compared with `==` where a side is a pivot whose columns nothing names** may compare its group columns
  alone: measured on DuckDB 2026-12-07, two pivots whose generated columns differ compared `true`. Not fixed yet.

## What is the same

- **Your project** loads, compiles and runs as on legend-engine: models, mappings, stores, runtimes, connections.
- **The database computes every answer.** After stage B, only the output's formatting happens in Java:
  legend-engine's printed tables, envelopes and error sentences, written from lite's typed values. Today a printed table
  is still built in SQL, and an error reads lite's own code (item 5).
- **The legend-engine server routes Studio uses** answer in legend-engine's own result envelopes (the pure/v1 golden
  net).
- **A printed table** whose text is the program's last step matches legend-pure's byte for byte in stage B's
  prototype: 431 of 431 tables on DuckDB, 342 of 342 on H2. A table's text used further is item 14.
- **Studio's "generate plan" for an ordinary query** uses none of the code these changes remove (checked in the
  compiled code; none of the 15 recorded requests is affected). Only a query that itself asks for SQL text is
  affected, and that is item 2.
- **Tests that check SQL text** are still judged, by their answers, on legend-engine's own H2.
- **A Float value read from the database is a double**, as in legend-engine (a Float literal is item 4). A 20-digit
  Float literal loses digits in both (only legend-pure's interpreter keeps them; S120).
- **On legend-engine's own function suite (PCT)**, measured before stage A, lite's legend-engine route passes more
  tests than legend-engine on DuckDB, H2 relation, H2 essential and H2 grammar, and fewer on H2 standard and H2
  unclassified:

  | | lite | legend-engine |
  |---|---:|---:|
  | DuckDB | 1,212 | 1,005 |
  | H2 relation | 448 | 411 |
  | H2 essential | 252 | 131 |
  | H2 standard | 113 | 134 |
  | H2 grammar (measured once, not pinned) | 119 | 77 |
  | H2 unclassified (measured once, not pinned) | 73 | 82 |

  H2 standard and unclassified are behind by the gaps above. Item 1 moves 12 more PCT tests to PCT's answer: 7 on DuckDB
  and 5 on H2.

### 26. Where lite cannot tell that a side's order is fixed, it refuses an ordered comparison (the edition program, 2026-11-27)
- **You write** `==` or `assertEquals` over two lists or two tables, one of them rows read from a database with no
  sort, also after such rows have passed through a function (`removeDuplicates`, `reverse`, `tail`, an `if` of two
  reads).
- **legend-pure and legend-engine** compare in order, in whatever order the rows arrived; legend-engine's own tests
  encode the order its H2 returns.
- **Lite, on its own route,** refuses when the query is compiled, naming the two fixes: sort both sides, or use
  `hasSameElements` (`assertSameElements` in a test). Where lite does not know a function, it does not assume
  "ordered": the function's result is as ordered as what it was applied to. A written list or a sorted one is
  compared as before.
- **At the compatibility doors' tests:** such an `assertEquals`, and an `assert(a == b)`, is checked in any order. A
  `==` in an ordinary query at legend-engine's door keeps legend-engine's ordered meaning.
- **Two limits, recorded:** a sort on a key that is not unique leaves its ties in arrival order; a to-many property
  read from one object picked out of a sorted read is treated as sorted. In both the fix is your own sort.
- Register S431.

### 27. The type of `max` and `min` of two number columns at legend-engine's door (the edition program, 2026-11-27; for the user's ruling)
- **You write** `max` or `min` of two columns inside a query sent to the database, at legend-engine's door.
- **legend-engine on H2** answers in the type H2 promotes the two columns to (run 2026-11-27): an Integer and a
  Float column a Float; an Integer and a Decimal column a Decimal of scale 2 (the Integer 3 is printed `3.00`); a
  Decimal and a Float column H2's decimal float.
- **Lite at that door** matches the first. For an Integer against a Decimal column, and a Decimal against a Float
  column, it keeps the winner's own type: the number is the same, its printed scale may not be.
- Register S433.

### 28. An equality with an empty side answers as Pure does, wherever it stands (the edition program, 2026-11-27)
- **You write** `$x.nick == 'a'` where `nick` may hold no value, as a column, as a query's answer, inside another
  expression, under `!`, in a `forAll`.
- **legend-pure, and legend-engine's own Java** (outside any query sent to the database): false where one side is
  empty, true where both are (run 2026-11-27).
- **legend-engine inside a query sent to the database** writes the database's comparison: two plain nullable columns
  are compared null-safe; with a computed side `==` gives no value for an empty side, and its negation is null-safe.
- **Lite, on its own route and at legend-pure's door:** Pure's answer in every position. As a filter's, a join's or
  an `if`'s condition the statement is as it was (there "no value" already means "no"); everywhere else the
  comparison answers false for its empty side, and two empty sides are equal.
- **Lite at legend-engine's door** answers as legend-engine does in each of its two places: no difference.
- **What changed for lite's own answers:** a comparison kept as a value (a column, an operand, a window's column, a
  counted value, a list lambda's result) no longer answers "no value"; `filter(r | !($r.nick == 'a' || $r.id == 7))`
  keeps the row whose `nick` is empty; a `forAll` over rows no longer passes a row whose comparison had no value.

### 29. A date to the hour, compared with a date-time inside a query sent to the database (step 6B's slice 7, 2026-11-28)
- **You write** a date to the hour or the minute where a query sent to the database compares it with a date-time
  column: as a milestoned class's snapshot date (`Prod.all($d)`), or sought among the values of a to-many property
  or of a table (`$p.events.at->contains(...)`, `in`, `tdsContains`).
- **legend-engine** (run 2026-11-28 on 4.145.0 over H2) writes such a date without its hour, a literal
  (`%2015-04-16T14`) and one built by `date(2015, 4, 16, 14)` and held in a variable alike: the column is compared
  with midnight of that day. `date(2015, 4, 16, 14)` written directly inside `contains` is refused: it has no SQL
  translation. The midnight is a defect of how legend-engine prints a date into SQL, read in its source: its one
  format covers "day, second, and sub-second precision", and for a date to the hour the time part is dropped.
- **Lite, on its own route,** reads a date to the hour as that hour (as Pure does): the comparison is by the
  instant.
- **Lite at the compatibility doors:** a literal is compared by the instant too (register S432), and so is a
  snapshot date. Where `date(2015, 4, 16, 14)` itself stands as the value sought in a `contains`, `in` or
  `tdsContains`, the doors answer "never equal", the meaning they give that comparison outside a query: a built
  date's written precision is part of its value. None of these is legend-engine's midnight.
- **What to do:** write the date-time in full (`%2015-04-16T14:00:00`); every door and legend-engine then agree.
- Register S434 (the snapshot) and S435 (the memberships).

### 30. `eq` of two Pairs or Lists built apart (the one-equality plan, 2026-11-29)
- **You write** `eq(pair(1, 'a'), pair(1, 'a'))`, or `eq` of two Lists or two maps, each side built on its own.
- **legend-pure** (read in its sources) answers false: `eq` is identity for an instance, and a Pair or a List is one.
- **Lite** answers by the two values, as `==` does: true here. It holds no identity for a written container.
- **The same in both:** `eq` of two objects of a class written apart is false, whatever their keys; `eq` of two
  primitives needs the same type and the same value, so `eq(1, 1D)` is false where `1 == 1D` is true.
- **What to do:** use `==` where you mean "the same value"; nothing in lite answers "the same Pair instance".
- Register S436.

### 32. `trim` strips white space as Pure does (the edition program's step 8, B6, 2026-11-30)
- **You write** `$p.name->trim()` over a text that begins or ends with a tab or a line break.
- **legend-pure** (read in its sources) strips every character up to a space at both ends: Java's `String.trim`.
- **legend-engine** sends the database's own `trim(%s)` inside a query sent to the database: spaces alone on most
  databases, so the tab and the line break stay. Its own Java, outside such a query, answers as legend-pure does.
- **Lite** strips the six white-space characters (a tab, the line breaks, a vertical tab, a form feed, a space) on
  every database, on its own route and at legend-pure's door; a control character that is no white space stays
  (register S443). At legend-engine's door, inside a query sent to the database, it sends the database's own trim, as
  legend-engine does, on every database legend-engine has; on one it does not have, Pure's (register S445).
- **The SQL front-ends** (Postgres and IQ) mean SQL's `trim`, the spaces: they call lite's `sqlTrim`, never Pure's.
- **Not changed:** `ltrim` and `rtrim` are the database's own, spaces alone on most; legend-pure strips Java's white
  space there (register S444).
- **What to do:** nothing for text whose ends are spaces. Where a store's text ends with a tab or a line break, lite's
  route trims it and legend-engine's database does not.

### 33. A text joined over a group, in an order the query does not give (the edition program's step 8, B9, 2026-11-30)
- **You write** `->groupBy(..., agg(x|$x.name, y|$y->joinStrings('*')), ...)` with no sort before the join.
- **legend-engine** sends the database's `group_concat` with no order: on H2 the rows' insertion order, which upstream's
  test goldens record.
- **Lite** sends the same, with no order it was not asked for: the database's own. On DuckDB the pieces can come in
  another order than H2's (`GS-Mod-S2*GS-Mod-S1` where the golden says `GS-Mod-S1*GS-Mod-S2`).
- **What to do:** sort the group's values before joining them where the order matters. Register S446.

### 34. One value, or a print at the end of a query, from `pure/v1`'s execute (the edition program's step 8, part B, items 8 and 9, 2026-11-30; ruled by the user 2026-11-30, register S447-S454)
- **You send** `pure/v1/execution/execute` a query whose answer is one value or a list of values (`->size()`, a
  comparison, a `toString()` of a number, a written date-time, a `map` over a relation), or a query that ends in a
  relation's `toString()`. Until 2026-11-30 lite refused every such query by name ("a SCALAR result's serialization is
  unprobed").
- **legend-engine** (asked of 4.145.0 on H2 and DuckDB) answers a value its store query computes in its relational
  result of a `dataTypeBuilder`: `{"builder":{"_type":"dataTypeBuilder","type":"Integer"},"activities":[...],"result":
  {"columns":["COUNT(*)"],"rows":[{"values":[128]}]}}`, its column labelled by its own SQL (`COUNT(*)` on H2,
  `count_star()` on DuckDB).
- **Lite** answers the same frame, builder and values, its column labelled `value`, the name its own statement gives
  it (register S447). Arrow still refuses a value by name.
- **A String or a Boolean you wrote** (`'abc'->from(rt)`): legend-engine sends `select 'abc'` and answers the frame
  above; lite sends nothing and answers the bare value, `"abc"`, as legend-engine itself answers a constant plan
  (S449).
- **A relation's `toString()` at the end**: legend-engine casts the relation's first column to text, one value a row,
  on H2, and fails on DuckDB; lite prints the table as Pure does (`#TDS\n   year,region\n   2023,AMER\n ...#`), in
  Java from the relation's rows, the `replace`s after it applied in Java too, and answers it as one String in the same
  frame; generatePlan answers the relation's plan, what runs. A print lite does not print this way
  (`toString(rel, true)`, a relation whose columns are not known when it is compiled, another call after the print
  than `replace`) is refused by name (S448).
- **A `map` over a relation**: legend-engine refuses it at compile ("Can't find property 'region' in class
  'meta::pure::store::RelationStoreAccessor'"); lite answers the values (S450).
- **A query with no store** (`|1 + 1`): legend-engine runs it in Java it generates and answers `2`; lite refuses it
  by name, "no runtime" (S451).
- **A Float division on H2**: legend-engine answers a DECFLOAT's digits (`42.666666666666666666667`); lite the double
  (`42.666666666666664`), as legend-engine does on DuckDB (S452).
- **A call to a function that does not exist** (`rel->toCSV()` over a relation): both refuse it when they compile it,
  500 COMPILATION; the sentence is lite's own (S453).
- **The relational type a TDS builder gives a computed column**: legend-engine says `VARCHAR(8192)` for a computed
  String and `BIGINT` for a computed Integer; lite says `VARCHAR(1024)` and `INTEGER`, as for a stored one. The cells
  are the same (S454).
- **The trace comment**: legend-engine sends none on a statement that reads no table (`select TIMESTAMP'...'`); lite
  sends it on every statement (S455).
- **What to do:** read a value's answer by its rows, never by its column's label. A client that parses the relational
  frame for a written String or Boolean under `->from` reads a bare value from lite.

### 35. The SQL an execute's activity reports (the one-edition program's C14, 2026-12-03; ruled by the user, register S461)
- **You read** the SQL in an execute's activity (`RelationalActivity.sql`, a test's `$result->sqlRemoveFormatting()`).
- **legend-engine** reports the SQL it generated, in its own spelling (H2's quoted aliases, `as "tradeDateEventType"`).
- **Lite** reports the SQL it ran, for the database it ran on, at every door: on DuckDB the alias is bare,
  `AS tradeDateEventType`. A test that edits the reported text looking for legend-engine's spelling (a `replace` of
  `'"tradeDateEventType"'`) finds nothing: `testQualifierFunctionConsistencyWithDataTypeProperty` fails on DuckDB.
- **What to do:** never compare or edit the activity's SQL text; compare the rows. The activity says what ran.

### 36. An Integer compared with a Float outside a query sent to the database (the one-edition program, 2026-12-03; ruled by the user, register S462)
- **You write** `1 == 1.0`, or an Integer value and a Float value of one number, where legend-engine runs the code in
  its own Java: a lambda with no store, or the part of a plan its store cannot take.
- **legend-engine** answers true when both values are required, and false when either may be missing.
- **Lite** answers false, as legend-pure does: different types are never equal. Inside a query sent to the database
  nothing changes: both answer the database's comparison, true.
- **What to do:** compare numbers of one type (`1.0 == 1.0`, or `toFloat()` first).

### 37. A graph fetch's key for a property called with arguments (the one-edition program's C06, 2026-12-03; ruled by the user, register S465)
- **You write** a graph fetch tree that calls a property with arguments and no alias: `synonyms(%2023-10-15T00:00:00)`,
  `byName('Smith')`, `classification($bd)`.
- **legend-engine** keys the JSON by the call with each argument as its printer prints it:
  `synonyms(2023-10-15T00:00:00+0000)`, `byName('Smith')`, `classification($bd)`.
- **At legend-engine's door, lite answers legend-engine's keys.** On lite's own route the key is the call as Pure writes
  it: `synonyms(%2023-10-15T00:00:00)`, a date at the precision it was written. The values are the same.
- **Refused on lite's own route and at legend-engine's door:** a Float, a Decimal or any other non-literal argument
  without an alias (legend-engine keys a Decimal `rate(Decimal 1.50)`).
- **What to do:** give the property an alias (`'syn': synonyms(%2023-10-15T00:00:00)`) when a client reads the key by
  name; an alias is the key on every door.
