# The total wall's M1 fixes and M2 (P4, the type hole deleted), 2026-11-09 (branch `claude/total-wall`, 732b25e1)

What landed: the M1 audits' findings (`8c75dcba`, `06b06728`: a project database keyed by its whole target with its
loads' identities; the seed forms back on the effect script; upstream's exact too-large text; `CsvCells` registered in
the ledger by name; the Postgres arm pinning a Date parameter's upstream outcome) and P4 (a placeholder typed by its
declared Pure type at planning, per database; `TypeHole` and the runner's statement rewriting deleted;
`TypeHoleDeletedTest`). Merged with main at `732b25e1` (register rows renumbered S171-S174). Measured:

- `bazel test --lockfile_mode=error //gates:local` at `8c75dcba`: 488 pass; the 10 that refuse root re-run
  unprivileged: 10 pass after `06b06728` (the Postgres arm's Date case, fixed in its test).
- At `732b25e1`, one lane at a time: `//core:census`, `//core:guardrails`; `//gates:pct_duckdb`, `//gates:pct_h2`,
  `//gates:pct_channel_b`; `//spec:corpus_duckdb`, `//spec:corpus_h2` (the rosters' verdicts hold);
  `//core:stress_suites`, `//core:stress_suites_h2`: all green.
- Open, for the user: R1/R2 -- lite's H2 placeholder casts a Float to `FLOAT` (upstream's own `CAST(%s AS FLOAT)`), and a
  Decimal and a Number to `DECFLOAT`, where upstream writes both bare; the Decimal and Number arms are PENDING THE USER'S
  RULING (row S175 drafted). Corrected 2026-11-09 by the re-audit's B-7: this line said until then that the Float
  parameter was `DECFLOAT`, which the code never wrote.
