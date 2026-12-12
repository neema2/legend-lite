# The review of the SQL's guards (2026-12-12)

The user, 2026-12-12: "do a holistic review of all of these sql guards". These are the scripts that measured each guard
in the #TS words' Snowflake SQL. The numbers in `docs/designs/2026-12-12-ts-checks-once.md` were taken with them at
#260's b76ff107fa. Each script reads the Snowflake statements given as its arguments, one `.sql` file per statement,
and prints its counts.

- `guards.py`: every raise, and the library checks (D8, D1) by count and bytes
- `dup.py`: repeated (statement, condition) raises
- `unread.py`: unread columns held by a raise (`-v` lists them)
- `conds.py`, `redundant.py`: the zero-divisor guards and their divisors
- `sqrtcol.py`: the root checks whose operand is a column defined at a lower level
- `projs.py`: projections holding a raise
- `edges.py <duckdb|sqlite|snowflake>`: what each database answers natively at the edges the guards cover (a date past
  9999, division by zero, sqrt/ln/asin domains, a bad parse, integer overflow); Snowflake reads its coordinates and
  credentials from `~/.legendlite/cloud-pct.properties`, as `tools/cloud-lane-credentials.sh` writes it

Measured on 2026-12-12:

| case | DuckDB | H2 | Snowflake | SQLite |
|---|---|---|---|---|
| a date past 9999 | a date (raises past about year 290,000) | a date | a date (wraps past about 300 million years) | NULL |
| integer / 0 | inf | raises | raises | NULL |
| float / 0 | inf | raises | raises | NULL |
| sqrt(-1) | NaN | NaN | raises | NULL |
| ln(0) | -inf | raises | raises | NULL |
| asin(2) | NaN | raises | raises | NULL |
| parse 'x' as a number | raises | raises | raises | 0 |
