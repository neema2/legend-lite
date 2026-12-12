# The #TS library's checks of a line's rows, written once and checked once a statement (2026-12-12)

**Signed off:** the user, 2026-12-12: "Yes audit, yes design, yes check add" (the first draft). Revised after its audit
the same day -- A2's check placed before FILTER, and the checked line chosen by Pure's types, not by the translator --
and that revision awaits the user's word.

## The problem

The review of the SQL's guards (2026-12-12, the user: "do a holistic review of all of these sql guards") measured
what each check costs in the #TS words' Snowflake SQL, taken at #260's b76ff107fa (an open PR; the scripts are in
`docs/records/ts-guards-review-2026-12-12/`): the gallery's 215 statements (Gal), the documents' 29 (Doc) and the
island's 443 captured statements (Isl). The product's own guards are small: a divisor's zero check, a root's sign
check, a date's range (the review's items B, C and D, separate PRs). The largest by far are the library's own checks,
written as Pure's `fail`:

- **D8**, `timeseries::lines::once` (`projects/timeseries/model.pure`): a word that reads its line in order refuses a
  line with several rows on one date (register S149; the user, 2026-11-06). Called in 55 places in the library.
- **D1**, `timeseries::lines::single`: two lines meet where both have several rows on one date (the time model's D1,
  R6). Called 21 times, on 15 lines of the library.

Each word counts its line's rows on each date (`lines::perPeriod`: `COUNT(*) OVER (PARTITION BY line, date)`) and wraps
its value in `CASE WHEN CASE WHEN n > 1 THEN <raise> ELSE TRUE END THEN v ELSE NULL END`:

| | Gal | Doc | Isl |
|---|---|---|---|
| raises of a library check | 477 | 241 | 1,311 |
| of them distinct (statement, condition) | 234 | 65 | 561 |
| their bytes, and share of all SQL | 140 KB, 19.7% | 82 KB, 20.9% | 428 KB, 20.2% |
| two-key count windows `PARTITION BY a, b` | 267 | 69 | 816 |
| projections holding a library check | 249 | 93 | 661 |

Two costs follow. Half or more of the raises are repeats (243 of 477, 176 of 241, 750 of 1,311): the same check pasted
into each expression that reads the checked value. And a projection that holds a raise is one no pass may drop unread,
merge, or move (`SqlExpr.raisesNothing`): 371, 121 and 957 projections hold one (the product's own guards included).
On Snowflake, which compiles each column written out in full through every level below, both are compile time.

## The rulings it rests on

- The checks stay what they are: the same queries refused, with the same words (S149, D1). A refusal is an answer
  (`docs/decisions/upstream-fidelity-tenet.md`: never "a NULL where Pure raises"); nothing here answers where today it
  refuses, or refuses where today it answers.
- The #TS language's R8 (`docs/TIMESERIES_LANGUAGE_2026_10_29.md`): FILTER removes rows after everything is computed --
  a word reads rows FILTER drops, and its check sees them.
- The second tenet (`docs/TENETS.md`, the user, 2026-11-03: "Java parses and binds; Pure decides"): what is refused is
  Pure's to decide; the translator may not pick a meaning or refuse one by a derived fact, and a fact reaches the
  library as data or a type, never as a choice Java made for it (`TsTranslatorGuardrailTest`).
- The lean SQL design's "What it will not do": no branching of the lowering by database, no level staged in a temporary
  table.

## The approach

Two steps, each its own PR, each with every answer and every refusal unchanged.

**A1. A checked value is written once, then read by name.** The lowering's fold (`Fold`) copies a small column into
each expression that reads it; a column that holds a raise is copied with its raise. Where a column holds a check, it
stays at its level and its readers read it by name, as a column a rule copies too often already does
(`Fold.overCopied`). The check is evaluated on the same rows (the column's), once. Its target: one raise for each
checked column, measured before and after; two words of one statement that check one line keep a raise each until A2.

**A2. One check a line a statement, chosen by Pure's types.** A word's check reads the line's own rows, which every
word of the statement over that line reads alike. So the line's count and its check are computed once, where the
line's rows are fixed: after the source's WHERE and a subscript's condition (and, under SAMPLE BY, its period), before
FILTER, which removes rows only after the words are computed (R8). The library gains one function that takes a line
and returns it checked (it calls `once`, and `single` for a pair), typed so that the words' overloads on a checked
line write no check of their own; the type-checker picks those overloads, as it picks the broadcast of 2a, and a Pure
program reaches them only through that function, which checks. The translator always reads a line through it and
chooses nothing. Where no word of a statement reads that line in order, the check refuses nothing today and need not
be written: what the function writes for such a line is the type-checker's choice too, never the translator's. The
exact type (a marker in the line's columns, or a type of its own) is settled in A2's PR, with its auditor. The raise's
words and position are `once`'s and `single`'s, as today.

Why not a check statement of its own in the plan, ahead of the answer: a second statement is a second round trip and a
second scan on every database, and its verdict would reach Java to raise, which the execution tenet keeps in the
database. The check inside the statement is the database's, as today.

## What it will not do

- Change which data is refused, or the refusal's words.
- Touch the product's own guards (division, root, date range: the review's items B to E, separate PRs).
- Let a Pure program reach a word's unchecked form without the check.
- Let the translator choose between a checked and an unchecked word.

## The proof

- The answers and the refusals: `//core:ts_documents_test`, `ts_island_test`, `ts_adversarial_test`,
  `ts_gsquant_parity_test`, `timeseries_library_test`, the replay's targets and the corpus stay green; the refusal tests
  (D8, D1) keep their words, with a new one whose tie sits only in rows FILTER drops (refused today, and after);
  `TsTranslatorGuardrailTest` stays green; Snowflake by `run-cloud` on each PR's final commit.
- The sizes: the counts above re-measured with the scripts in `docs/records/ts-guards-review-2026-12-12/`, and the lean
  SQL pins move down only.
- The target: Snowflake's compile of the gallery, the documents and the island, before and after each step.

## Tier and landing

Tier 2 (`core/`, the library). Two PRs, A1 then A2, each audited at an effort proportional to it, with `run-cloud` on
its final commit.
