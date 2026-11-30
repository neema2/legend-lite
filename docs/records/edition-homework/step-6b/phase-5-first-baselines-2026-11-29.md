# Phase 5 first baselines: the widened grid (80d865a20) on the other databases, measured by the lanes 2026-11-29

## Postgres (lane session_0195rQEmd4GDkfENoyGc68Vo; out dir in its scratchpad: positions/g1pg/)
Full grid, values + functions (store, table, mapped sections are in-process only): 80,124 outcomes in 167 s.
Outcomes: ANSWER 33,250, REFUSED 29,318, FAIL 7,792, PASS 6,914, ERROR 2,814, UNJUDGED 36.
right everywhere 1,547 | refused by name everywhere 51 | answered only in some places 560 | fails somewhere 1,028 | a wrong answer somewhere 22 | contradicts 104 | places left out 1 (map-keys-are-one: DataError)
Top no-answer causes:
- 7,307 REFUSED DialectCapability: LIST_ZIP reached Postgres: collections over the jsonb carrier are leg P4
- 1,666 REFUSED TypeInferenceException: no overload of lessThan structurally matches (the ordering rows' compile errors)
- 1,291 REFUSED DialectCapability: hasSameElements over values of the row or element it stands in
- 886 REFUSED DialectCapability: LIST_LENGTH over Unknown[] (a list of unknown element type)
- 827 + 586 REFUSED NotImplemented: the program road does not plan this body (database / host judge's planner)
- 811 REFUSED DialectCapability: a tagged list reached the renderer (a mixed list returned, sorted, deduplicated)
- 574 REFUSED DialectCapability: a tagged value reached the renderer (a mixed max, min, greatest, least, mode)
- 441 ERROR function min(jsonb) does not exist
- 427 ERROR function array_position(jsonb[], jsonb[]) does not exist
Wrong or contradicting: 126 comparisons (730 lines); mostly the same comparisons DuckDB has (reads-element over tables,
eq / map keys over keyed objects, a time against a String under the dedup functions), plus Postgres's own:
"int and decimal": removeDuplicatesBy answers F; "optional one and value": list-filter answers F.

## Trino (same lane; out dir positions/g3trino/) -- SINGLE VALUES ONLY (filter '^(int|float|string|boolean|enum|decimal|time|type|order)')
The full grid did not finish in 45 minutes on Trino (Postgres: 167 s). Filtered: 24,909 outcomes in 265 s.
right everywhere 601 | refused by name everywhere 0 | answered only in some places 94 | fails somewhere 310 | wrong 0 | contradicts 12 | places left out 1 (map-keys-are-one)
Top no-answer causes: 1,666 the ordering rows' compile errors; 296 + 265 a tagged value / list reached the renderer;
114 an UNNEST in a select list (Trino explodes only in FROM); 76 a date-precision predicate over the abstract Date.
Contradictions (12): removeDuplicatesBy / distinct / union call an Integer and a Decimal of one value two elements;
a date-time under `in` when typed Date; a time or date-time as a map's key; the host's enum-against-its-name leniency.

## TWO DEFECTS OF THE MEASURE ITSELF (found by the Trino run)
1. //core:equality_measure does not carry the Trino JDBC driver (pct_trino does): every run ended "No suitable
   driver". The lane worked around it with --main_advice_classpath=<trino-jdbc jar>; the target needs the jar.
2. With every run failing, the report said "Trino 3312 right everywhere, 49 places left out": when the simplest
   comparison fails in EVERY place, every place is "left out" and every comparison is vacuously right. A database
   whose places are all left out must be reported as not measured, never as right.

## MariaDB, MySQL, ClickHouse (lane session_0195rQEigyKL3ACNcgNh4dMG; out dirs in its scratchpad: grid/mariadb, grid/mysql_bigpool, grid/clickhouse)
Full grid on each (40,920 + 39,204 runs; values and functions). Columns: right everywhere | refused by name
everywhere | answered only in some places | fails somewhere | a wrong answer somewhere | contradicts.

| Database | Counts | Time | What is its own (not also wrong on DuckDB in the same places) |
|---|---|---|---|
| MariaDB | 1,740 / 6 / 781 / 272 / 35 / 478 | 425 s | 448 of 513 flagged: a Decimal or a Pair nested in a Pair or a map's value reads false where the host says true (20 places each); a map's key holding an object reads true for "another" (22 places each); a String with a trailing space equal under the database checker |
| MySQL | 1,844 / 6 / 753 / 378 / 17 / 314 | 221 s | 250 of 331: trailing spaces equal (PAD SPACE) in the database checker and in list functions; lists of keyed instances and of pairs false in 17-18 places; `reads-element` misreads table and list comparisons |
| ClickHouse | 1,574 / 9 / 149 / 1,111 / 31 / 438 | 286 s | 374 of 469: `0.1 + 0.2 == 0.3` TRUE in every place (float sum exact there); date-times built to the hour; empty sides (2,266 runs fail "Cannot convert NULL to a non-nullable type", 1,519 "tupleElement must be Tuple"); `map-keys-are-one` false for every same-value comparison |

Top no-answer causes shared by MariaDB and MySQL: the ordering rows' compile errors (1,666); hasSameElements where
it stands (1,268); the program road refusing an assert (827); a tagged list (811) and a tagged value (688) reaching
the renderer.

## TWO MORE DEFECTS OF THE HARNESS (found by this lane)
3. The same vacuous "right everywhere" as on Trino when no server root or driver is given (every run errors, every
   place is left out, the counts read like a pass).
4. The embedded MySQL starts with a 64M InnoDB buffer pool (`EmbeddedMySql.java:160`): with 4 threads the pool runs
   out about 5,600 runs into the function matrix and every later connect is refused (22,069 of 39,204 runs). The
   lane reran with the pool raised to 1G at run time (no code change): clean. Raise the pool, or find what fills it.
