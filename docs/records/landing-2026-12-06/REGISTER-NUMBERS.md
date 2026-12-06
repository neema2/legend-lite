# Register numbers held by the branches in flight (2026-12-06)

Kept by the orchestrator, so no two branches take the same row of `docs/SEMANTICS_REGISTER.md`. Main ends at S470.
A number is taken here before a branch writes it.

| Row | Branch | What |
|---|---|---|
| S471-S477 | `claude/honest-verdicts-build-f4703r` (step 1; rule 3's branch carries them too, built on it) | step 1's rows |
| S478 | `claude/build-setup-sql-f4703r` (2B) | a raw `executeInDb` read's column labels are the database's own (`ddl::dropAndCreateTable`) |
| S479 | `claude/spike-datetime-precision-f4703r` | R-a: a read never cuts a date-time's digits (RULINGS item 12) |
| S480 | `claude/spike-datetime-precision-f4703r` | adjust by a unit smaller than the date holds (RULINGS items 13, 18) |
| S481 | `claude/honest-verdicts-build-f4703r` (step 1; CLOSED by the fold if it lands: the gap is fixed and the row deleted) | a String property read through a JOIN from a column of another kind (the join-path gap, RULINGS item 17); was written as S478 on 0a98e994, renumbered 2026-12-06 |
| S482 | `claude/product-fixes-f4703r` | KNOWN gap: a toOne in model code (qualifier bodies, constraints, a milestoning filter, tdsContains) raises at legend-engine's door, where legend-engine would read it as a no-op; no corpus verdict moved |
| S483 | `claude/product-fixes-f4703r` | MariaDB: a toOne() check in an untaken if-branch inside a window query raises (its raise's subquery is evaluated outside the branch); a pass on main, a MariaDB expected failure (PCT relation testExtendLeadAdjustDerivedOffset) |
| S484 | `claude/honest-verdicts-build-f4703r` (step 1) | ruling 1's split (RULINGS items 8 and 17): a String property mapped to a column of another kind, plain or through a join, reads the text in lite's and legend-pure's editions (a cast; a BIT as `true`/`false`; a binary column refused by name) where legend-engine reads the value bare; found missing by PR #151's final audit |
| S129 (amended, no new row) | `claude/fix-let-order-f4703r` | a read let around a database effect: one value at the let's turn, the rest refused by name |

| S485 | `claude/build-referee-f4703r` (A3, ON MAIN as 99f02ac7) | the referee's text Booleans in each edition's own compatibility mode (the user: "B - that's in each one's own compatibility mode right? Then it's good") |
| S486 | `claude/build-piece2b-f4703r` (A2, PR #157) | a last bare `execute(...)` answers Pure's whole Result (decision 2), its activity's SQL and where it can differ from what runs |

Next free: S487.
