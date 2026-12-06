# Step 2B: the final audit (2026-12-06)

The range: `origin/claude/build-setup-sql-f4703r` at `c40e5302`, the merge of 2B's `af86577c` with 2A's `6a2f5b4c`, diffed against `6a2f5b4c`. The auditor was an independent subagent at xhigh, read-only, given the diff and the rules, never the author's conclusions. It ran no Bazel. Verdict: **LAND AFTER FIXES.**

## MUST-FIX and where each stands

1. **Rulings 23-26's pins, roster and lean baseline were not applied on `c40e5302`.**
   - Applied on `4c5226ff` (the worker, the same morning): `NOT_UPSTREAM_MAX` 186, `CONTRACT_MEMBERS` 1,400, `dropAndCreateTable` in DuckDB's fail roster, the lean growth re-pinned.
   - The doors measured 255, not item 24's "unchanged". Ruled the same day as item 27 of `RULINGS.md` (the user: "Okay").
   - The Postgres corpus measure's copy of S478 is checked in the fix batch.
2. **Register.** S478 is in on `4c5226ff`. S181 still read "refused, never cut" in every edition. Ruling 7 splits it by edition, so S181 and its DIFFERENCES line are in the fix batch.
3. **Snowflake's two PCT lanes (ruling 3).** Owed. They run on the final commit with every other lane.
4. **The full gate and corpora on the merged tree.** The worker's full round on `4c5226ff`, then a focused check on the fix commit.

## Notes folded into the fix batch (the orchestrator's disposition: each closes a silent pass, a silent cut or a guard hole)

- **`OrderedAsserts.readsARawGrid` (~:293) matches `executeInDb` by name.** In legend-engine's edition the typed body calls `executeInDbAsTheDatabaseHolds`, so the exemption is missed. The fix keys it by `NativeFn.Effect` `EXECUTE_IN_DB`, with a unit test in that edition.
- **`ForeignSql`'s ISO check (:264-265) skips any cell outside its pattern.** The database is then free to cut or NULL the value silently in lite's and legend-pure's editions (SQLite's `date('2015-8-15')` is NULL and passes the GLOB CHECK). The fix refuses, by name, any string cell in a date or date-time column that is not the strict ISO shape.
- **`theReaderOfSetupTextIsTheTestPlannersAlone`'s second rule names `ForeignSql` alone.** It is widened to the nested classes.

## Left as follow-ups (`docs/records/landing-2026-12-06/FOLLOW-UPS-ALL.md`)

- **`ForeignSql`'s drop** forgets `T2`'s declaration when `T` is dropped. It over-refuses, loudly.
- **`SetupTextReader.dateTimeAhead`** refuses `TIMESTAMP(09)`.
- **SQLite's ISO CHECK** refuses date-only and no-seconds cells. That was the orchestrator's ruling, not the user's.
- **`SystemSqlTextRatchetTest`'s new row** (`SetupTextReader.java = 3`): the user accepted it as item 27.

## Verified by the audit

- **The reader** (`SetupTextReader`, 815 lines, read in full) reads H2's DDL and DML into `SqlDdl` and `SqlDml`, refuses by name what it does not read, and has no regex rewrite and no SQL emission.
- **Routing** (`ForeignSql.placed`): text written for the target is sent as written, H2's text is read into the tree, and anything else is refused by name. No rendered SQL is edited anywhere.
- **Ruling 7:** only `EngineEditionRows` swaps the three overloads, and `ForeignSql.Meaning` comes from the called function's id alone.
- **`PlanStyle`** is a record of two fields. Its writers, `withWriters`, `HarnessText`, `RawSqlBoundary` and `SqlDialect.raw` are deleted, with no dangling references.
- **The one-seam and System ledgers** all move down, with no new hook or flag.
- **The merge `c40e5302`** is clean by remerge-diff. Only the generated `native-claims.tsv` and `ratchets.tsv` conflicted, and both were regenerated.
- **The earlier audits' MUST-FIXes** are all in the code.
