# The referee rebuild: research, homework and spike (2026-12-04)

Asked by the user ("kick off the research and homework and spike piece of referee rebuild so we get a deep
understanding and real spike code that proves it out"); the queue of record's row 3
(`one-edition-CLOSE-OUT-PLAN-2026-12-04.md` section 6). Branch `claude/spike-referee-f4703r` (from `ceaeacbdc`); nothing
merged anywhere; no pin moved on any other branch. Round 1's headline (88% / 93%) was withdrawn by its independent audit
(`builds-2026-12-04/audit-referee-spike.md` on `claude/c07-wip-z7trsb`); round 2 answers it by measurement.

| File | What |
|---|---|
| `4-ROUND2.md` | **round 2: the audit answered by measurement; where it differs from 2 and 3, it holds** |
| `round2/count.py`, `round2/spike-{duckdb,h2}.txt` | the counting script and the extracted log lines: every number of round 2 reproduces from them |
| `round2/PROBES.md` | the constructs the program form needs, each run through the product; the runtime-override finding |
| `1-HOMEWORK.md` | the referee today, class by class and measured over the corpus per lane (the audit found no wrong claim) |
| `2-DESIGN.md` | the program the door writes; setup; the H2 mode; declines; forks; deletions; the checklist (round 1; corrected by 4) |
| `3-SPIKE.md` | round 1's steps and numbers (superseded by 4 where they differ) |
| `appendix-A-classes.md`, `-B-compare-and-db.md`, `-C-product.md` | the research, with file:line citations |

## The verdict (round 2)

**The numbers.** Of today's 1,610 matches on DuckDB (1,571 on H2), the design's form -- legend-engine's golden read by
the product as a raw grid on legend-engine's own H2 2.1.214 (the harness hands exec the session), judged by the host
judge under legend-engine's equality -- keeps **897 strictly (55.7%; H2 877, 55.8%)** and **973 with the product's own
per-column cast (60.4%; H2 951, 60.5%)**. Declined by name: 74 computed goldens, 12 plan texts, 45 paged chains, 44 that
need the referee's in-list temp tables, 20 whose enum decode changed a cell, 2 multi-node plans. **392 graph fetches
(24%) are not measured**; if every one survived, the ceiling is 85%. Of the measured, 124 diverge strictly: 52 a golden
Decimal against our Float (the cast recovers them), 40 against our `Number` (it does not, and should not), 27 the order
of tied rows, 2 row counts, 3 other.

**Is the ordinary-program form viable?** Not as a replacement of today's referee, at today's cost. It keeps about 60% of
today's matches for certain and at most 85%, and reaching even the 60% needs: the product placing a raw read on a
second database in one program (exec's one-session rule and the host judge's one-target rule loosened), the declared
types reaching the cast, a tie rule for the ordered asserts, and the reference as a declared connection the harness
gives. The 85% needs, on top, a graph-fetch rewrite that has not been tried. The two-programs branch keeps a data copy
(the mechanism the rebuild deletes); the one-target branch judges our adaptation of legend-engine's SQL, not legend-
engine.

**The smallest honest improvement of today's referee instead** (each measured or built in this spike, each a slice):
1. **its comparison replaced by the product's**: the referee's rows compared by the host judge (`testexec.Equality`,
   legend-engine's equality), not `RefereeVerify`'s 1,417 lines. Measured here on every flat match: 1,077 of 1,177 on
   DuckDB still match (unordered); with the product's cast to our declared types, 1,128. The 100 (49 with the cast) that
   move are named by their column (4.5): what the referee's own comparison let pass;
2. **its golden read by the product**: an ordinary raw read planned by the test planner, run by exec on the session the
   harness opens on 2.1.214 -- done here for every flat golden, its 2 refusals named. `ReplayReferee`'s JDBC replay of
   the golden goes; its seeding stays until the setup is planned for the reference;
3. **its data copy**: unchanged until a second target exists. The ledger (`RawLedger`, `RefereeCopy`) stays, and says so;
4. **its record**: the door's 15-field `Judged` shrinks by what 1 and 2 no longer read (the spellings, enum decode and
   plan bindings stay only for the declines named above).

**Product findings, independent of the referee:** a raw grid's column was written bare and failed on H2 for any
mixed-case label (fixed on this branch, one line, `lowering.Fold`; core's raw-grid targets green); `cast(@Boolean)` of a
late-bound String column is a relabel that exec then refuses; and a runtime given by the caller silently overrides a
`->from()` naming a different runtime on the product's planning entry (`PlanMaker.runtimeOf`).

**Timings, each corpus pass alone:** base DuckDB 87 s, H2 55 s; round 2's measuring pass 97 s and 72 s (it reads every
flat golden twice more after the body; not the program form's cost).

## The user's questions (one line each)

1. Replace the referee's comparison and golden read by the product's (the improvement above), and stop there for now?
2. The reference H2: legend-engine's 2.1.214 opened by the harness and handed to exec (measured here), or lite's 2.5.252?
3. Ordered asserts: compare in order with ties free (a rule to build), or unordered (the order check dropped)?
4. A golden Decimal against our `Number` column (40): diverge and record?
5. Graph fetches (392): spike the projection before any rebuild decision, or decline them?
6. A given runtime against a different `from()` runtime: refuse it?

## Corrections by round 2's independent audit (`builds-2026-12-04/audit-referee-spike-round2.md`, 047d32b6 on `claude/c07-wip-z7trsb`)

The audit reproduced every number above exactly and kept the verdict (not viable at today's cost, on the plumbing
evidence). It corrects this record's own text in five places; where they differ, the audit holds:
1. **Strict is 924 (DuckDB) / 904 (H2), 57%, not 897 / 877.** The spike's Java sort of the golden ignores a sort key's
   `desc`, so the 27 "tie" losses of 4.3 are the measurement's, not the form's.
2. **"The product's own cast" is not a database cast.** For a late-bound column no SQL `CAST` is written; the conversion
   is exec's Java decoder, with no register row, and it breaks 5 asserts (4.4's "product construct" overclaims).
3. **"The smallest honest improvement" is not yet defined.** Its verdict would move after the body, a new call of the
   referee's hook; the graph path keeps most of `RefereeVerify`; and two of its 49 moves are a real loss (the golden
   NULL-row drop).
4. **Product finding (c), a given runtime overriding a `from()` runtime, is register row S187**, ruled by the user on
   2026-11-10: not new.
5. **The `lowering.Fold` change (a raw grid's column written delimited) is unmeasured on three dialects**: it moves
   answers on H2, Postgres and Snowflake. It is spike code on this branch only and must not land anywhere as it is.

The decision (the orchestrator, 2026-12-04): the ordinary-program referee waits for a product that can run one program
over two databases. The spike is parked.
