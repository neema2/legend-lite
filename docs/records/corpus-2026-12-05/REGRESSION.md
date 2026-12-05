# Did piece 1 or the lean-SQL slice move the corpus's time? (2026-12-05)

Measure only. Each lane was run alone, its host pass forced to run again (its outputs deleted, the disk cache off), the
program built first and untimed, and two runs a commit. The commits:
- `f9d7c7c5`: main just before piece 1, the merge of PR #146;
- `987bd963`: piece 1 on main;
- `648c4341`: the lean-SQL slice, piece 1 plus `DuckDb.variantElements` and `ORDER BY` by name.

The `648c4341` row also carries the first measurement of the day (`README.md`: 124 s and 75 s).

| Commit | Lane | Run | Bazel wall | JUnit | Test loop | Pass / fail |
|---|---|---|---|---|---|---|
| f9d7c7c5 | DuckDB | 1 | 119 s | 115 s | 104 s | 2,279 / 277 |
| f9d7c7c5 | DuckDB | 2 | 118 s | 115 s | 105 s | 2,279 / 277 |
| f9d7c7c5 | H2 | 1 | 79 s | 75 s | 68 s | 2,150 / 412 |
| f9d7c7c5 | H2 | 2 | 74 s | 71 s | 63 s | 2,150 / 412 |
| 987bd963 | DuckDB | 1 | 115 s | 112 s | 102 s | 2,282 / 276 |
| 987bd963 | DuckDB | 2 | 114 s | 111 s | 102 s | 2,282 / 276 |
| 987bd963 | H2 | 1 | 71 s | 68 s | 61 s | 2,153 / 411 |
| 987bd963 | H2 | 2 | 76 s | 73 s | 66 s | 2,153 / 411 |
| 648c4341 | DuckDB | 1 | 121 s | 117 s | 107 s | 2,282 / 276 |
| 648c4341 | DuckDB | 2 | 111 s | 107 s | 98 s | 2,282 / 276 |
| 648c4341 | DuckDB | (earlier) | 124 s | 121 s | 110 s | 2,282 / 276 |
| 648c4341 | H2 | 1 | 80 s | 76 s | 69 s | 2,153 / 411 |
| 648c4341 | H2 | 2 | 82 s | 78 s | 69 s | 2,153 / 411 |
| 648c4341 | H2 | (earlier) | 75 s | 72 s | 64 s | 2,153 / 411 |

## Reading

**Piece 1 did not slow the corpus.**
- **DuckDB** went 118.5 s on average before piece 1 to 114.5 s with it.
- **H2** went 76.5 s to 73.5 s.
- Both moved down slightly, within the spread one commit shows between its own runs (up to 5 s here, 10 s on
  `648c4341`'s DuckDB). Piece 1 also fixed three DuckDB tests and three H2 tests (fail 277 to 276, 412 to 411).

**The lean slice did not move it either, beyond noise.**
- **DuckDB:** 111 to 124 s over three runs, against piece 1's 114 to 115 s.
- **H2:** 75 to 82 s, against 71 to 76 s.
- **H2 cannot be the slice's doing:** its two changes are DuckDB's alone. `variantElements` is DuckDB's dialect, and
  ordering by name is off in every dialect but DuckDB's, so H2's SQL is unchanged. Its spread is this container's.

**The 115 to 124 s and 71 to 82 s were already there before piece 1.** PR #146, which ends at `f9d7c7c5`, is titled
"the relational corpus in about 90 s". On this container the same commit takes 118 s (a 105 s loop), so the 90 s was
measured on another machine, or with another part of the lane left out.

**No phase grew, so no profile was taken for a regression.** `README.md` has the profile of where the time goes, and
`SEEDS.md` the largest lever.
