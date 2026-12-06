# Step 2B: the audit of the final audit's fix batch (2026-12-06)

The range: `4c5226ff..dfa07c8a` (`claude/build-setup-sql-fixes-f4703r`). The auditor was an independent subagent, read-only, given the diff and the rules, never the author's conclusions. It ran no Bazel, but did read the recorded corpus capture. Verdict: **LAND AFTER FIXES.**

## MUST-FIX

**M1. The strict ISO-shape refusal (item 3) turns 5 passing DuckDB corpus tests into refusals.**
- A connection's setup SQL is always read with lite's meaning (`ForeignSql.java:162`). The new check (`:226-234`) refuses `'2015-8-15 00:00:00'` in the `from_z` and `thru_z` columns. 60 cells are refused, in 5 `m2m2r::milestoning` tests:
  - `milestonedSourceToMilestonedTargetProperty::testWithHardcodedDate`
  - `milestonedSourceToNonMilestonedTargetProperty::testFlatten_ViaAllVersionsMapping`
  - `milestonedSourceToNonMilestonedTargetProperty::testFlatten_ViaHardcodedDateMapping`
  - `milestonedSourceToNonMilestonedTargetProperty::test_ViaAllVersionsMapping`
  - `nonMilestonedSourceToMilestonedTargetProperty::testWithHardcodedDate`
- All 5 pass on DuckDB today. Two are PASS rows of `corpus_duckdb_host_judge-host.tsv` (:95, :99).
- So CI goes red, and ruling 7 breaks for legend-engine's edition.

**M2. The refusal has no register row, and S181 says the opposite:** "a cell in a non-ISO shape is the database's to parse".
- It is a departure from legend-pure, which runs such text on H2.
- It does not cover the SQLite hazard it was meant for: a typed literal or a CAST escapes it (`SetupTextReader.java:643`, `:738-786`).

**The cause:** the orchestrator. It turned the previous audit's note into a MUST-FIX ("refuse unrecognised shapes") without having the corpus measured first.

**The disposition:** revert item 3 in full, so the behaviour for shapes is `4c5226ff`'s again, and confirm the 5 tests pass. The SQLite path that writes `date(value)` is to be located exactly and goes to the follow-ups.

## Notes

1. **`OrderedAsserts.readsARawGrid` keyed by effect changes nothing.**
   - A literal single-SELECT `executeInDb` becomes `TypedRawSqlRelation` before `Typer.doorsOwn` swaps the function (`Overloads.rawGridOrSelf`).
   - A non-literal one is DEFINED in `OrderView`, never refused or rewritten.
   - So the previous audit's "gap" did not exist, and the new test does not bite on the old code.
   - Disposition: keep the code, since it is consistent with `BodyDriver`, `Overloads` and `BodyPlanner`, and correct the test's comment and BUILD.md.
2. **The shape check could be escaped** by typed literals, CASTs, number cells and undeclared tables, and it over-refused valid values (a date-only cell, `HH:MM`, years past 9999). This is moot after the revert.
3. **Stale text:** `ForeignSql.java:143-146`'s claim about the corpus's 138 statements, and `SetupTextReader.java:493-495`'s duplicate javadoc.

## Verified

- **The S181 amendment** matches ruling 7, and the DIFFERENCES line is present.
- **The meaning** is read only from the called function's id.
- **The architecture rule** covers `ForeignSql`'s nested classes.
- **Item 27:** `TEST_ONLY_DOORS` 254 -> 255, and the `SetupTextReader` row annotated. No other pin moved, and `CONTRACT_MEMBERS` is unmoved.
- **No new hook, flag, call site, fallback or default.**
