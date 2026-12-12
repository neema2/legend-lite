# The #TS library's checks of a line's rows, written once and checked once a statement (2026-12-12)

**Signed off:** the user, 2026-12-12: "Yes audit, yes design, yes check add"

## The problem

The review of the SQL's guards (2026-12-12, the user: "do a holistic review of all of these sql guards") measured
what each check costs in the #TS words' Snowflake SQL: the gallery's 215 statements (G), the documents' 29 (D) and the
island's 443 (I). The product's own guards are small: a divisor's zero check, a root's sign check, a date's range
(B, C and D of the review, in hand). The largest by far are the library's own checks, written as Pure's `fail`:

- **D8**, `timeseries::lines::once` (`projects/timeseries/model.pure`): a word that reads its line in order refuses a
  line with several rows on one date (register S149; the user, 2026-11-06). Called in 56 places in the library.
- **D1**, `timeseries::lines::single`: two lines meet where both have several rows on one date (the time model's D1,
  R6). Called in 16 places.

Each word counts its line's rows on each date (`lines::perPeriod`: `COUNT(*) OVER (PARTITION BY line, date)`) and wraps
its value in `CASE WHEN CASE WHEN n > 1 THEN <raise> ELSE TRUE END THEN v ELSE NULL END`. Measured at b76ff107fa:

| | G | D | I |
|---|---|---|---|
| raises of a library check | 477 | 241 | 1,311 |
| of them distinct (statement, condition) | 234 | 65 | 561 |
| their bytes, and share of all SQL | 140 KB, 19.7% | 82 KB, 20.9% | 428 KB, 20.2% |
| two-key count windows `PARTITION BY a, b` | 267 | 69 | 816 |
| projections holding a check | 249 | 93 | 661 |

Two costs follow. Half the copies are the same check pasted into each expression that reads the checked value. And a
projection that holds a raise is one no pass may drop unread, merge, or move (`SqlExpr.raisesNothing`): 371, 121 and
957 projections are held so. On Snowflake, which compiles each column written out in full through every level below,
both are compile time.

## The rulings it rests on

- The checks stay what they are: the same queries refused, with the same words (S149, D1). A refusal is an answer
  (`docs/decisions/upstream-fidelity-tenet.md`: never "a NULL where Pure raises"); nothing here answers where today it
  refuses, or refuses where today it answers.
- Pure's `extend` computes each column eagerly and `&&` stops at its first false operand: a check runs on the rows its
  word reads (the lean SQL design, `docs/designs/2026-12-12-ts-lean-sql.md`; S129).
- The lean SQL design's "What it will not do": no branching of the lowering by database, no level staged in a temporary
  table.

## The approach

Two steps, each its own PR, each with every answer and every refusal unchanged.

**A1. A checked value is written once, then read by name.** The lowering's fold (`Fold`) copies a small column into
each expression that reads it; a column that holds a raise is copied with its raise. Where a column holds a check, it
stays at its level and its readers read it by name, as a column a rule copies too often already does
(`Fold.overCopied`). The check is evaluated on the same rows (the column's), once. Measured target: the distinct count,
234 / 65 / 561 raises where 477 / 241 / 1,311 are written.

**A2. One check a line a statement.** A word's check reads the line's own rows, which every word of the statement over
that line reads alike. So the line's count and its check are computed once, where the line's rows are fixed (after the
statement's FILTER and its period, so each check sees exactly the rows its words read), and only where a word of the
statement reads that line in order (a statement with no such word refuses nothing today and refuses nothing then). The
words read the checked line and write no check of their own: the library's words take the check as already made in
that place, a variant chosen by the #TS translator (`protocol/ts`: `TsToPure`, `TsLines`), which knows which words
read which line in order.
D1 likewise: once a pair of lines, where they meet. The raise's words are the same; its position (`line:col` of the
library's `fail`) is the shared check's, where today it is each word's.

Why not a check statement of its own in the plan, ahead of the answer: a second statement is a second round trip and a
second scan on every database, and its verdict would reach Java to raise, which the execution tenet keeps in the
database. The check inside the statement is the database's, as today.

## What it will not do

- Change which data is refused, or the refusal's words.
- Touch the product's own guards (division, root, date range: the review's B, C and D, separate PRs).
- Remove a check from a word used outside the #TS translator: a Pure program calling a library word keeps its check.

## The proof

- The answers and the refusals: `//core:ts_documents_test`, `ts_island_test`, `ts_adversarial_test`,
  `ts_gsquant_parity_test`, `timeseries_library_test`, the replay's targets and the corpus stay green; the refusal tests
  (D8, D1) keep their words; Snowflake by `run-cloud` on each PR's final commit.
- The sizes: the counts above re-measured (the review's scripts), and the lean SQL pins move down only.
- The target: Snowflake's compile of the gallery, the documents and the island, before and after each step.

## Tier and landing

Tier 2 (`core/`, the library). Two PRs, A1 then A2, each audited at an effort proportional to it, with `run-cloud` on
its final commit.
