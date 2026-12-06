# The product fixes PR: the user's rulings (2026-12-06), verbatim

Asked in plain English (the orchestrator's page of seven decisions, after the final audit `audit-FINAL.md`).

| # | Decision | The user's words | Ruled |
|---|---|---|---|
| 1 | S483: MariaDB's `testExtendLeadAdjustDerivedOffset` passes on main, fails on the branch (the raise reached in an untaken branch) | "1 accept" | Accepted as MariaDB's expected failure; the fix attempt is a follow-up |
| 2 | S482: at legend-engine's door a `toOne()` in model code (qualifiers, constraints, milestoning filters, `tdsContains`) raises where legend-engine answers NULL | "2 wait why? Don't we create typed functions for mappings? ...", then "How complex/expensive is it to fix the model with the door in this PR?" | Not in this PR; MUST be fixed as the next build ("Okay but we do have to actually fix it later or backwards compatible projects will break"); the row says "KNOWN, to be fixed", never accepted |
| 3 | Lean SQL grows: core 132 values, corpus 16 DuckDB + 17 H2 | "3 yes accept" | Raised |
| 4 | `OneEqualityLedgerTest` 13,857 -> 13,862 | "4 - yes, but why is sharing not deleting something else somewhere else then?", then "Party on sharing pin" | Raised, after the worker checks whether the old guard (`NullSemantics.optionalOperandGuards`) can now be deleted; the pin is the final count, at most 13,862 |
| 5 | Channel B relation judge chars 1,162,880 -> 1,163,400 | "5 yes" | Raised |
| 6 | Four DataCube bundle budgets over by 0.4%-1.1% | "6 yes but why do we need a helper please teach", then "Datacube okay" | Raised |
| 7 | `ts_island_test` memory 512 -> 1024 MB | "7 is there a way to give more memory only to h2? ...", then "H2 okay" (option (a)) | Split the test by database: H2's run its own target at 1024 MB, the rest at 512; the real fix (smaller SQL for H2's parser) a follow-up |
| 8 | Channel B relation judge plan JSON 21,320,443 -> 21,327,502 (+7,059; the same `toOne()` check as 5, hidden until the chars pin passed: the suite stops at the first pin that fails) | "Raise it" (2026-12-06, asked after the quick check) | Raised |
