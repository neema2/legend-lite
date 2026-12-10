# 2026-10-11 — `#SQL{...}#`: a Postgres SELECT inside any Pure query, judged against Postgres 16 (the seventh line)

Announced in `docs/IN_FLIGHT.md` the same day (2aa74a8). Branch `claude/loving-euler-gjta59`; the study and the plan,
`docs/LEGEND_SQL_STUDY_2026_10_11.md` (§9 and §9.1 hold the numbers below).

1. **What lands.** A Postgres `SELECT` written as `#SQL{...}#` in a Pure query becomes an ordinary Relation expression.
   - **The reader and the translator:** a new package, `protocol/sql/`.
   - **The seam:** `compiler/spec/SqlIslands`, typed once by the Typer's island arm.
   - **What it reads:**
     - joins of every kind (ON, USING, NATURAL);
     - FROM subqueries and WITH; UNION, INTERSECT and EXCEPT;
     - subqueries in expressions, correlated to any level (IN, EXISTS, ANY/ALL, scalar);
     - window functions with ROWS and RANGE frames, and named windows;
     - a catalog of Postgres's scalar functions, the statistical aggregates, and casts.
   - **Semantics:** Postgres's three-valued logic is spelled out in the Pure itself (register S44). What has no
     faithful Pure spelling is refused by name, never approximated.
   - **Registered:** S43 to S47 in `docs/SEMANTICS_REGISTER.md`.
2. **Four lowering fixes in `lowering/Lowerer.java`.** The island's cases found them in plain Pure; each has a test
   that fails without its fix (`ConcatenateFlattenCheckerTest`, `CorrelatedRelationCheckerTest`):
   - A concatenate whose branch sorts or limits rendered `... LIMIT 2 UNION ALL ...`. Such a branch is now a
     subselect.
   - `exists` over a sliced relation (limit, offset, qualify) merged its predicate into the slice's WHERE, so it ran
     before the LIMIT. That was a silent wrong answer: `[1, 2]` for `[2]`. Such a relation is now isolated first.
   - A join condition read any variable but the left side's as the right side, so an enclosing row's `$p.id` became
     the right side's own `id`. An enclosing row now resolves through the enclosing scopes.
   - A relation `map` read as a value (`map->toOne`) did not push the enclosing row's scope, so a correlated one
     could not resolve. It now pushes it, as the `exists` and `size` arms do. The independent review found that
     this let a row's own column that a filter cannot fold in place (a window column) resolve to the enclosing
     row's same-named column, or fail at the query's root; a row's own variable is now never looked up among the
     enclosing rows (`scopedResolver`, two more tests).
3. **The parity corpus.** legend-engine 4.145.0's 1,703 `parity-tests` cases, plus 177 of legend-lite's own
   (`core/src/test/resources/sql-parity/lite/`), run as islands.
   - **Two lanes:** `//core:sql_parity_test` (DuckDB) and `//core:sql_parity_postgres_test` (Postgres 16), both in
     `//gates:core`.
   - **The judge:** Postgres 16's own answers, snapped. The Postgres lane checks each snapped answer against
     Postgres itself on every run.
   - **The ratchet:** each case's status is held by `ledger.tsv`.
   - **The result, identical in both lanes:**

     | | upstream's 1,703 | own 177 |
     |---|---|---|
     | PASS | 951 | 144 |
     | FAIL (wrong answer) | 0 | 0 |
     | BUG (answers what Postgres rejects) | 0 | 0 |
     | ERROR (errs where Postgres answers) | 0 | 0 |
     | REFUSED by name | 623 | 18 |
     | BOTH_ERROR | 61 | 15 |
     | SKIP | 68 | 0 |

   - **Against upstream:** upstream legend-engine passes 1,026 of its 1,703, with 36 wrong answers and 61 accepted
     invalid queries.
4. **Judges.**
   - **The local gate:** `bazel test --lockfile_mode=error //gates:local` on the branch merged with main e56d802: 332 targets, 316 pass. The 16 that fail are this root container's. 13 are browser and timeout targets that fail the same way on main's tree before this work (11283c8): a WebAssembly signature trap in three DataCube and Query harnesses, `//site:verify_test`'s selector wait, six tests that time out even alone, and a download from `extensions.duckdb.org`. The other 3 are the Postgres targets, which `initdb` refuses as root.
   - **The Postgres targets in a root container:** `//core:sql_parity_postgres_test`, `//core:sql_island_postgres_test`
     and `//core:postgres_arm_test` pass through the unprivileged wrapper (`tools/postgres/as_unprivileged.sh`,
     7c21e6d on `claude/great-wright-p6t5s1`).
   - **The six corpus passes,** rerun against a baseline built from main 8c8b92d the same day: 22 result files
     identical, 0 differing (`compare_judges.py`; both builds executed every pass, 31 sandboxed processes each,
     about 16 minutes). Rerun on 2026-10-12 with the review's `scopedResolver` fix: 0 differing again
     (the six passes executed, about 20 minutes).
   - **The full CI run:** the pull request's (neema2/legend-lite#28). It landed 2026-10-12 as ebc419f, merging d312dfd
     over main d2eefc5 with `[skip ci]`:
     - gates run 38198865199, green on every job (52 checks) after one re-run of windows / warehouse;
     - diagnostics run 38198865034, green.

     The re-run's failure was `//datacube:python_engine_test`'s teardown race, which this change does not touch: answers
     to a taken-down widget view were still in flight when the browser closed. Its first two runs failed only in the
     core lanes, in `//core:sql_parity_postgres_test`'s check that the snapped answers are Postgres's:
     - **Linux, macOS and Windows** (38194644588): the two `AGE(x)` answers drifted a day after their snap. `AGE(x)` is
       measured from today, and so is `CURRENT_DATE - INTERVAL '365 days'`: the three are now volatile, not snapped
       (SKIP; they were refused).
     - **macOS and Windows** (both runs): 13 `bytea` answers had been snapped as the JVM's identity hash of a byte
       array (`[B@2abf4075`), which repeats from run to run on Linux only; they are Postgres's `\x` hex now. And 15
       answers of Postgres's float functions (`cbrt`, `atan`, `log`, `cosh`, ...) differ in the last digit, because
       each platform's C library computes them: the check now lets two doubles differ by 1e-12 of the larger (the
       judge's own tolerance is 1e-6).
5. **Not done, recorded in the study** (§9.1, "Refused by name" and "Next steps"):
   - `round(x, n)`: Pure's round is half to even, Postgres's numeric round half away from zero.
   - `strpos`: Pure's `indexOf` is lowered one too high; PCT pins it.
   - `parseDecimal` lowers to a fixed `DECIMAL(5, 2)`.
   - LATERAL, intervals, arrays, JSON operators, regular expressions.
