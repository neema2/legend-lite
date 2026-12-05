# The spike's run logs (piece 2A, 2026-12-05)

Kept from the session's scratchpad, curated (the full corpus logs echo the referee's SQL and the router's per-body
lines; they are summarised here). Runs, in order:

| Prefix | What | Commit |
|---|---|---|
| `base-*` | `main` 837c14a5 plus the verdict measure (the measure's commits only) | tag `spike2a-base` (not pushed) |
| `br7-*` | round 1's final head | bb86bbb9 |
| `r2b-*` | round 2, items 1-7 | see SPIKE.md, round 2 |
| `r2so-*` | round 2 with `LEGEND_SPIKE_NO_SCANORDER=1` (ScanOrder retired for both judges, item 8) | the same |

Files per run and lane (`duckdb`, `h2`), from `bazel run //spec:corpus_one -- <lane>` with `LEGEND_SPIKE_VERDICTS` set:
- `*.verdicts.tsv`: one row per test body -- fqn, status, verdicts reported, verdicts the plan holds, root asserts (the
  shape's A and X), `assert*` calls in the test's own body, the same through the user functions it calls, the shape;
- `*.fail-list.txt`: the corpus's own failing list with reasons (`corpus2-fail.txt`);
- `*.corpus-summary.txt`: the pass's `[corpus2]` lines (the router's per-body lines left out);
- `*.sides-count.txt`: host sides per planning, written or kept and why (`SpikeUnwritten`); `mixed`: an assert whose
  verdict step declares more statements than its written reads (round 2's measure for item 4);
- `*.sides-kept.tsv`: every kept side, by test and assert.

`*-unit.summary.txt`, `br7-pct.summary.txt`: the `bazel test` summaries (`flip-unit`: round 1's measurement build with the
test body's rules on every program; `r2so-unit`: PCT A and B, core, the test runner and compatibility with ScanOrder
retired).
