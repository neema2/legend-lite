# Slice 7: the audit of the plan by its builder (2026-11-28)

*The report of an independent reviewer who read the plan as the engineer who must build from it (a subagent, read-only). Findings are leads; the plan's section 11 says what was done about them.*

## Audit of slice-7-PLAN-2026-11-28.md (§10 handover), from the point of view of the builder

I only read. I ran nothing, edited nothing and committed nothing. The checks were `git show`, `git diff`, `git grep`, plus `grep` in /home/user/ll-e3.

### Findings, most serious first

**1. T1 and T2 cannot land under the other account's ledger as the plan describes them, and the plan leaves that decision to the builder (HIGH).**
- **Where:** §10.9 says "So T1 and T2 as the reference writes them do not pass that guard … This research did not design that." §10.4 then lists T2's "Tests and pins that move" without mentioning `OneEqualityLedgerTest`.
- **What the ledger does:** on `origin/claude/one-equality`, `OneEqualityLedgerTest` holds the comparison code at exactly 13,470 lines (`assertEquals`, so it cannot drift in either direction). The pin goes up only on the user's own quoted word, never by a dated note.
- **The arithmetic is right:** I counted the 16 files at 13,470 on 4be6626b and 13,473 on 75acc7e4. All +3 lines are in `VerdictQueries.assertAsPredicate`.
- **The open question:** does the new `builtin/Comparisons` (143 lines) count as "a file that compares"? If yes, T1 fails the ledger on its own. If no, T1 passes and T2 is still +3.
- **Why §10.1 does not cover it:** "Catalog pins are fine" covers the catalogue pins only, not the ledger.
- **What I need:** a ruling on whether `Comparisons` joins `COMPARISON_CODE`, and either the user's quoted word for T2's +3 lines or the 3 lines T2 deletes to offset them.

**2. Section 10's order and its idea of "done" conflict with the finish-line record (HIGH).**
- **What the finish line says:** "2. The doors (the research's T1, T2, T3), its audit's seven findings settled in the slices." It reads door pins "6 + 1 + 22 → 2 + 0 + 0 after the doors". It justifies the order by T3: the flag must leave lite's equality before the single values collapse.
- **What §10.4 says:**
  - T3 is "Independent; before or after", without saying before or after what.
  - R comes between T2 and T3, and R does not appear in the finish line at all.
  - Audit finding 1 (comparisons the resolver derives) is deferred to R.
  - Finding 2 (a query typed under one setting and planned in another's style) stays open: "nothing refuses the mismatch".
- **Consequence:** by the finish line's rule ("a step is done when its deletion is done and its independent audit is in"), the doors cannot be reported done after T1+T2+T3.
- **Known answer change with no record:** §10.5 says that after T2, at legend-engine's door, a resolver-built equality whose two sides may both be empty becomes null-safe where it was a plain `=`. That is an answer change: a missing needle matches a missing value (9.9 finding 1). It has no register row, no test, and no ruling from the user. §8.1 Q15's "needs a register row" condition did not survive into §10. "No run produced it" is all that stands behind it.
- **"Part 2":** §10.1/§10.5 say R comes "before part 2 resumes". On one-equality, part 2 is parked and replaced by "deletions, one kind at a time", so "part 2 resumes" has no anchor there.
- **What I need:** one order, agreed by both records. T3 placed relative to R. A statement that the R-gap corner is accepted for the time between T2 and R, with its register row.

**3. T1 is not specified well enough to build without guessing (HIGH).**
- **No file list.** §10.4 gives none; it points to "the 59 lines of 9.1" and `family_step.py`.
- **The script does not match "the 59 lines":**
  - It does not touch `Lowerer` (`countPositive`, the empty-side test in `written`, the `staticallyDisjoint` arm), which 9.1 lists and the reference changes by hand.
  - It does perform the four `EqualityClasses` `Comparisons.lites(...)` swaps, which §10.4 assigns to T2.
  - It cannot run on T1 as described: it calls `Comparisons.lites`, which exists only once the doors' functions exist.
- **No defined shape for T1's `Comparisons`.** The reference's `name()`, `lites()` and `aDoors()` are meaningless without door functions, and the plan does not say what T1's version holds.
- **A guard trips at T1, not T2.** `LiteralUnrollLedgerTest#foldSetIsCompareOnly` reads `is(c, Pure.AT_…)` in `LiteralUnroll`'s source. T1's swap to `Comparisons.X` makes it fail. §10.4 lists that test under T2 and says of T1 "Nothing can move".
- **The guard was dropped without a word.** 9.8's T1 guard ("no class outside builtin tests a callee against a comparison's id list or name") is absent from 10.4. Without it, a future recogniser that uses `Pure.AT_BOOLEAN_EQUAL` silently misses the doors' functions.
- **"Done" is ambiguous.** It is only "digests equal to the baseline, row for row" (10.7). But 10.4 says T1 "Can start at once" while 10.7 says the baseline comes first and "is not optional".

**4. The reference was never run where its expected movement is stated (HIGH/MED).**
- §10.6 says 75acc7e4 was not run on the corpus, PCT, the edge suites, the edge net or the guards (`//core:guardrails`, `guardrails_edge`, `census`).
  - `core_tests` excludes the `guardrail` tag, so "25 of 28" says nothing about the guards, `OneEqualityLedgerTest` included.
- The "expected movement" in 9.8/10.7 (iqrClassify's aliases and 19 content ids) was measured on 7a7934c4.
- 75acc7e4 adds things never measured:
  - the assert-condition swap in `VerdictQueries`, which can reach PCT;
  - the renamed `equalAsWrittenInPlace`;
  - the COMPILER_OWN entries;
  - the `PurePrint` and `redispatch` changes.
- The new grid (`equality_positions_pin_test`, 1,648 rows) was never run on the reference (10.9).
- **What I need:** treat the movement list as a hypothesis, or have someone measure 75acc7e4 once.

**5. The reference spike carries leftovers the plan does not mention (MED).** I read the whole `4be6626b..75acc7e4` diff.
- **The dropped pass after the resolver:** `SpecCompiler.asThisQueryCompares` keeps a javadoc describing "a comparison built AFTER the type-checker (the store resolver's own: a join's key, a milestoning range, a membership rewritten to EXISTS…)". That is the dropped design.
  - That javadoc is inserted between `comparedAsInAQuery`'s javadoc and its method. `comparedAsInAQuery` loses its doc, and `asThisQueryCompares` ends up with two.
  - Its one caller is `VerdictQueries.assertAsPredicate`, which only swaps the callee (`Typer.doorsOwn`) and does not pass the hook.
  - 9.9 finding 7 says to pass the hook (`comparedAsInAQuery`) "as three of VerdictQueries' five already do". The plan never resolves which; the two differ in behaviour (refusals and markers).
- **"EmptyByPlace" naming survives:** `Pure.AS_WRITTEN_EMPTY_BY_PLACE_EQUAL__ANY_MANY__ANY_MANY`, `Pure.AT_BOOLEAN_EQUAL_AS_WRITTEN_EMPTY_BY_PLACE`, `Comparisons.emptySideByPlace`, `Comparisons.asWrittenEmptySideByPlace`, `CrossTypeRule.Comparing.AS_WRITTEN_EMPTY_SIDE_BY_PLACE`. Meanwhile §10.2 and the Pure name say `…InPlace`.
  - `gen_twins.py` in the scripts file still writes `equalAsWrittenEmptyByPlace`.
  - The generator would name the list `AT_LEGEND_LITE_EQUAL_AS_WRITTEN_IN_PLACE`.
- **Orphaned docs:**
  - `EditionTable` and `EngineTable` keep the javadoc of the deleted `emptySideIsFalse` with no method under it.
  - `Scalars` (~2341), `Lowerer` (~434) and `Equalities` (~72) still point at `EditionTable#emptySideIsFalse`.
  - One-equality's AGENTS.md names `EditionTable.emptySideIsFalse` in the empty-side bullet. "Last: the words" says only "Tenet 6 holds as written".
- **Noise from the mechanical edit:** `Comparisons.name(...)` wraps names that are not comparisons — `and`/`or` and `count`/`size` in `CorrelatedSubselects`, `size` in `NormalizeFolds`.
- **Misleading name:** `readByADoor` means "lite's overload with a door twin".
- **The ten reference files** under "SPIKE" comments.

**6. Stale text in sections 0 to 9 a reader could act on (MED-HIGH).** §10 says it supersedes §§0, 3, 5 and 9.8, and that "sections 1, 2, 4 and 6 to 8" stand.
- **Header:**
  - Line 12 ("IF YOU ARE BUILDING SLICE 7, READ SECTION 10 FIRST") is right.
  - It is followed by "READ SECTION 9 FIRST" (line 15), which says §§1, 2, 4, 6–8 "stand … as written".
  - Then "IF YOU ARE HERE TO MAKE THE CALL… question 0 first" (stale: decided).
  - Then STATUS "Nothing here is decided".
  - Then "THE PROGRAM BRANCH HAS MOVED", about 824ab6f6, slices A1/A2, "Recount A2's pin target" (A2 is dead).
  - Then "The spike is the branch `claude/slice7-research-spike`": the mark spike, not the reference.
  - None of these says the base is now `claude/one-equality` or mentions the ledger.
- **Traps that are not flagged:**
  - **§2:** "One the resolver derives or rebuilds from a comparison the program wrote carries that comparison's choice". This directly contradicts §10.2 item 5 and §10.5 (the store's own, lite's function), and §10 says §2 stands.
  - **§8.1:** Q2 recommends "Carry it" and Q15 recommends "The four functions" (ruled a "very bad hack"). Q1/Q6/Q10 assume the mark. §8.1 is not listed as superseded.
  - **§5 "If SQL moves":** "stop … fall back to (b)", which is the pass after the resolver the user called a hack. §10.7 says an unexpected movement "is a finding" but gives no procedure.
  - **§5's A1 = T3, "unchanged":** its "Proves it" uses "the probe's difference column (the same 69 and 67 calls differ)". After T2 the doors' tables have no comparison rows, so that column is meaningless (Appendix A item 6 says so for the mark).
  - **Appendix A items 6–7** still talk about `ComparisonReading` and the mark.
- **Clearly flagged:** §0/§3's mark recommendation and §5 part B (by §9's banner and §10); acceptance rule changed (§9, §10.1); A1/A2/B1–B4 names (§9.8, §10.4). Pin numbers in §10 are consistent with each other.

**7. The baseline is taken on a different base from the one the build is on (MED).**
- §10.7 says to take the baseline "on 4be6626b"; §10.3 says to build on b0e5a5e6.
- They differ in `core/BUILD.bazel` (the grid's `-Dmeasure.threads=4`, `-Dmeasure.reuse=true`) and the grid files, so the `equality_positions_pin_test` digest row will differ for reasons that are not the change. §10.9 even calls it "the one exception".
- The baseline-digests branch's TSVs have 5 columns (folder, test, n, chars, sha). `cmp_digests.py` reads 4-column `s7probe-sql-*.tsv` files, so the cross-check needs a converter that is not provided.
- **What I need:** "baseline = b0e5a5e6 + cherry-pick 5eb918dc", and the exact command.

**8. The tool scripts are container-bound and destructive (MED).**
- **Hard-coded paths:** `measure_at.sh`, `core_tests_at.sh` and `run_spike.sh` hard-code `/home/user/legend-lite` and the research scratchpad. `measure_at.sh` runs `bash $SP/tools/run_spike.sh`, a location that does not exist anywhere.
- **They change the build tree:**
  - `measure_at.sh` and `core_tests_at.sh` `git checkout` the build tree and end by checking out `claude/slice7-research-twins`.
  - `diag19.sh` runs `git checkout -- core && git clean -fdq core`.
  - `HEADBASE` uses `origin/claude/step-6b-next`, which is now 7c19ea97, not the measured head.
- **What the plan warns about:** the scripts file says only "Paths … are the research container's; change them to yours". It does not warn that they switch or clean the builder's tree.

**9. T2 leaves decisions to me that should have been made (MED).**
- Whether the assert's condition goes through the hook (see 5).
- Whether island and planner-own (`UNREAD`) code under a door's setting gets the door's function. The reference swaps in every state; §10.2 item 2 lists only query, body, generic body and mapping.
- The name and ceiling of the new named set in `Pure`/`NativeCatalogGovernanceTest`.
- Where the 15 declarations go. They must sit before the generator's `GROUP_MARKER`; the reference puts them after it.
- `COMPILER_OWN_IDS` is a `Map.of` of id → name and would go from 3 to 18 entries. `Map.of` takes at most 10, so it must become `Map.ofEntries`.
- Error messages at a door will name `meta::legend::lite::equalAsWritten` (9.7; e.g. `Lowerer`'s "… over objects of …"). Only `PurePrint` is fixed.
- No positive test that each place (query, body, generic body, mapping, named as a value, assert condition) yields the door's function. §5 B2's test idea was dropped and nothing replaced it.
- AGENTS.md text naming `EditionTable.emptySideIsFalse` (see 5).
- "the spec's ratchets regenerated": which ones?

**10. R is a research item, not a slice (MED).** §10.5 says check (1) is "half done", and "What decides that was not found". The function's name and meaning are "for the user to confirm". "About a day" is an estimate. That is fine as labelled, but §10.4 presents R in the build sequence beside T1–T3.

**11. Two guards the finish line expects have no home in §10 (LOW-MED).**
- "the guard of slice 7's T4": 9.8's "a door's table names no rule for a function of the ten families". §10.4's "Last: the words" no longer names it.
- "Classes that write the comparison of two values (a guard, to be written with step 1)", where step 1 in the first list is the doors.

**12. Database lanes (LOW-MED).** AGENTS.md says "Every database lane, every major change". §10.6 says servers and clouds were "never run", and §10 never tells the builder to run them.

**13. Stale facts (LOW).**
- §10.3: `claude/slice7-research-functions-measured` says "rebuild it: cherry-pick e66aff1d". The branch already exists at f3048d69 with an identical diff.
- §10.8: `step-6b-next` "at 3b890704" is now 7c19ea97.
- "the landed `bc114f81e`" is not on `origin/main`.
- The finish line's table header says "19 files"; the ledger has 16.
- 9.6 promises "the result is added below when done"; it never was.
- One-equality carries a copy of the plan without §10. §10.9 flags it, but a builder on that branch reads the stale copy in-tree.

### Facts checked

| Claim | Verdict |
|---|---|
| Branch `origin/claude/one-equality` at b0e5a5e6 | CONFIRMED |
| `origin/claude/slice7-research-functions` at 75acc7e4 | CONFIRMED |
| 4be6626b, b0e5a5e6, bc114f81e, 5eb918dc, e66aff1d, 00d88de8, 7a7934c4, 58326d46, 93b80001, 0348da22, 926827f2, 8d3c3d3b, f086aab0, 2d596fe6 exist | CONFIRMED (all commits) |
| No product source differs, 4be6626b vs one-equality (`core/src/main spec pct`) | CONFIRMED (0 files; BUILD.bazel and test sources differ) |
| Reference diff applies cleanly at b0e5a5e6 | CONFIRMED by reasoning (it touches only `core/src/main`, identical there) |
| `bc114f81e` is "landed" | WRONG if read as on `main`: not on `origin/main`; it is an ancestor of 4be6626b |
| `slice7-research-functions-measured` must be rebuilt | WRONG: it exists (f3048d69, e66aff1d's diff on 75acc7e4) |
| `5eb918dc` is one file plus one line | CONFIRMED (`S7Sql.java` + `JdbcStatements` +1) |
| Baseline branch: four files, 10,956 rows, a README | CONFIRMED (10,960 lines incl. headers) |
| 15 declarations with the §10.2 names | CONFIRMED (Pure name `equalAsWrittenInPlace`; Java constants still `EMPTY_BY_PLACE`) |
| 74 lite ids, 64 of them orderings | CONFIRMED (16×4 + 1+1+2+2+1+3) |
| Shortcut: id lists hand-written in the generated block | CONFIRMED (and the declarations sit after `GROUP_MARKER`) |
| Shortcut: `Comparisons` uses literal names and cuts a bare name | CONFIRMED |
| Shortcut: in `COMPILER_OWN` by name, not in `COMPILER_OWN_IDS` | CONFIRMED |
| Shortcut: `NamedRule.THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION` left unused | CONFIRMED (`NamedRule:135`, `NamedRules:45` arm) |
| Shortcut: `NumberFamilies` still threaded | CONFIRMED (22) |
| `ComparisonDoorReadsRatchetTest` pins 6/1/22 on the base | CONFIRMED |
| Reference reads 2/0/22 ("6 to 2, 1 to 0") | CONFIRMED |
| `PLANNER_ENTRIES` holds the named rule, reached by `UpstreamTies` | CONFIRMED (`ArchitectureTest` ~1448) |
| `UpstreamTiesTest#everyFunctionTheProductsRefusalReadsHasARowAtTheDoors`; `HeldKinds.READ` covers only the ten families | CONFIRMED |
| `LiteralUnrollLedgerTest` moves in T2 | WRONG: it trips in T1 (reads `Pure.AT_` in `LiteralUnroll`) |
| `NativeCatalogGovernanceTest` ceilings 40/12/10 | CONFIRMED |
| `InternalNativeCallTest#everyCompilerOwnNativeIsRefusedByItsOverloadsIds` | CONFIRMED (`Map.of` limit applies) |
| `NOT_UPSTREAM_MAX` 77, going to 92 | CONFIRMED |
| `native-claims.tsv` is generated | CONFIRMED (`//spec:gen_claims`) |
| `NativesGenerator.withOverloadGroups` / `groupName` | CONFIRMED |
| `NameResolver.refuseCompilersOwn` | CONFIRMED |
| `Typer.compared`, `Typer.classReference`, `VerdictQueries.assertAsPredicate` swap the callee | CONFIRMED (the last without the hook) |
| `UserCallInliner.redispatch` and `PurePrint.simpleName` use the family name | CONFIRMED |
| Four `doorsRule` tests deleted in `Lowerer`; `wholeSides` asks `aDoors` | CONFIRMED |
| Both `emptySideIsFalse` deleted | CONFIRMED (javadoc orphaned) |
| 253 pattern lines in 37 files (plus 2 registries) | CONFIRMED |
| `family_step.py` does "the 59 lines" | WRONG (no `Lowerer` sites; includes T2's `EqualityClasses` edits) |
| Ledger: 16 files, 13,470 → 13,473, all +3 in `VerdictQueries`; `Comparisons` 143 lines | CONFIRMED |
| Finish line: "6 + 1 + 22 → 2 + 0 + 0" | CONFIRMED |
| `//core:core_tests` = 28 targets | CONFIRMED (26 packages + root + edge) |
| `core_tests` excludes guardrails | CONFIRMED (so the reference's guard status is unknown) |
| §10.5 and table 1.3a DuckDB sum to 11,217 | CONFIRMED |
| §9.4 character differences 108 and 116; 9.5's 358 − 347 = 11 | CONFIRMED |
| `step-6b-next` at 3b890704 | STALE (now 7c19ea97) |
| One-equality's copy of the plan has no §10 | CONFIRMED |
| Run results (25/28, 1,067/1,068, digests, 20/19 moved tests, 5 tests under the pass) | CANNOT CHECK FROM THE REPOSITORY (f086aab0's message corroborates the five tests) |

### 6. What the plan refers to that is not in the repository

| Item | Does the plan say what to do? |
|---|---|
| Research container paths (`$SP`, `/tmp/s7probe/*`, `$SP/tools/run_spike.sh`, `$SP/logs`) | Only "change them to yours" |
| Raw probe outputs and full SQL diffs (iqrClassify, testAutoInferPK, the five 0348da22 tests) | Prose and the tables file only |
| `core_tests` and guard logs | No |
| The 9.9 auditor's full report | Only its table |
| The step-8 session's message | Said to be not checked |
| The user's rulings | Quoted in the plan only |
| "The other account says they will roll back" | Relayed, never verified (the account did not roll back `step-6b-next`) |
| Upstream checkouts needed by `//spec:gen_natives` | Not mentioned |
| Cloud credentials for the lanes | Not mentioned |
| Baseline digests | On a temporary branch, in a format the compare script does not read |

### 7. Unverified claims presented as settled

**Ones I would be relying on:**
- T1 "Nothing can move": T1 alone was never built.
- The reference "complete" (§10.3): never run on the suites or the guards.
- T2's expected movement: measured on 7a7934c4, not the reference.
- "No run produced" the R-gap corner: an answer change by reading.
- §10.6's 22,659 mapping-code door functions: measured on 0348da22, the dropped pass.
- The grid on the reference: not run.

**Others:**
- 9.1's 59-line census ("cannot see a recogniser spelled another way").
- Value folds "fire at a door exactly as today; whether each fold is right … was not examined".
- 17 of the 19 moved tests not diffed.
- 9.9 findings 2, 6 and 7 "not checked".
- R's "about 16 sites / about a day".
- The 45-minute baseline.
- The `pct_duckdb_essential` digest flake left unexplained.

### What I would insist on before starting tomorrow

1. A ruling written into both records on the ledger: does `builtin/Comparisons` count, and where do T2's +3 lines come from or which quoted user word allows them. Without it, neither T1 nor T2 can land on `claude/one-equality`.
2. One slice order and one definition of "done" agreed by §10 and ONE-EQUALITY-FINISH-LINE.md: where T3 and R go, which of the audit's seven findings each slice settles, and an explicit register row and decision for the null-safe corner at legend-engine's door between T2 and R.
3. A real T1 spec with a clean starting point:
   - an enumerated file and line list;
   - a corrected `family_step.py` (Lowerer included, `EqualityClasses` excluded);
   - T1's `Comparisons` API;
   - `LiteralUnrollLedgerTest` moved to T1, and the dropped recogniser guard restored or explicitly waived;
   - the baseline re-specified as b0e5a5e6 + 5eb918dc, with safe scripts.

   Alongside it, the leftovers cleaned from the reference (`asThisQueryCompares`, the `EmptyByPlace` names, the orphaned javadocs), and the stale header and §2/§5/§8.1/Appendix A text either deleted or banner-marked as superseded.
