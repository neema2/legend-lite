# The baseline's SQL digests on `4be6626b`

Taken 2026-11-28 by the slice 7 research (`slice-7-PLAN-2026-11-28.md`, sections 4 and 10.7) on
`claude/step-6b-next` at `4be6626b` with the SQL recorder (`exec/S7Sql`, commit `5eb918dc`): one row a test (or a
target, where a suite runs as one test), the statements it sent, their total length and a SHA-256 of their texts in
order. Four files: the relational corpus on DuckDB and on H2 (`bazel run //spec:corpus_one -- <db> host`), PCT with
the edge tests (the targets of `run_spike.sh`), and the edge net with the engine lane.

Use: take your own run of the same commands with the recorder and compare (`cmp_digests.py` reads the recorder's own
files; these four are the same rows gathered and sorted). If your run on `4be6626b` gives these digests, your setup
writes the same SQL as the research container did, and a later run can be compared with either.

Caution: a suite that runs as ONE test (PCT channel A: one row a target) digests every statement in the order it
was sent, and that order was seen to differ once between two runs of the same tree (the plan's section 4,
`//pct:pct_duckdb_essential`): the count and the length matched and the digest did not. A per-test row is stable.
