# Honest verdicts (step 1): the confirming audit of the audit fixes

2026-12-05. Auditor: an independent subagent at the highest effort, given the diff and the rules, not the author's
conclusion. It read the code only (and the pinned upstream sources); nothing was built or run.
Subject: `837c14a5..bc6de52f` on `claude/honest-verdicts-build-f4703r`, the fixes being `4a6ac4e0..bc6de52f` (8
commits), against the first audit (`audit-BUILD.md`, e2fe509e) and RULINGS.md items 1-11.

**Verdict: land after fixes.** One MUST-FIX: the new channel A builder breaks the engine lane, which turns two per-push
CI gates red. The rest are SHOULD-FIX.

## MUST-FIX

**M1. The engine lane can no longer build its suites (read; the red gates inferred).**
- `WholeFailures.lane()` (`pct/src/test/java/org/finos/legend/lite/pct/WholeFailures.java:56-60`) asks for the door of
  `Harness.PCT_BODIES`, channel B's harness. Channel A's is `PCT_CASES`.
- `PCT_BODIES` runs only at the PURE and LITE doors (`compatibility/test-harness/.../compat/Harness.java:30`);
  `HarnessDoor.named` refuses any other (`HarnessDoor.java:138-140`).
- `Test_LegendLite_Engine_PCT` runs with `-Dlegend.harness.door=engine` (`pct/BUILD.bazel:1093`) and builds through
  `WholeFailures.buildPCTTestSuite` (`Test_LegendLite_Engine_PCT.java:65`). `lane()` is its first call, so every
  engine-lane suite throws while being built; legend-engine's `wrapSuite` rethrows.
- So `//pct:engine_lane_duckdb_test` and `//pct:engine_lane_h2_test` go red. They are in `//gates:pct_duckdb` and
  `//gates:pct_h2` (`gates/BUILD.bazel:287, 298`), CI lanes (`:483-484`). The focused round ran `//pct:pct_duckdb` and
  `//pct:pct_h2`, not the `//gates:` suites.
- Fix: `Harness.PCT_CASES` in `lane()`. The engine lane becomes `duckdb-engine`, with no expected failures.

## SHOULD-FIX

- **S1. 21 of channel A's H2 whole pins hold lite's own SQL text (read).** H2's message carries the statement
  (`...; SQL statement:<NL>SELECT map_concat(CAST(...` and `[90022-252]`): `whole-failures.tsv` lines 131, 133, 136,
  168-174, 222, 231, 242, 275-276, 278-280, 283-284, 290. Any change to lite's H2 SQL for those tests needs a re-pin, the
  churn S5 removed from the corpus. BUILD.md:236's "No SQL text of ours is pinned" holds for the corpus only. Fix: cut
  H2's `; SQL statement:…[nnnnn-nnn]` tail in `WholeFailures.pinned`, or pin up to it.
- **S2. A dead branch adds a second reach to the edition's cast rule, hidden behind a wrapper (read).**
  `CastChecker.declaredText` (`CastChecker.java:104`) calls `editionsOwnCast` (`:121-130`), which reads
  `EditionRules.castIsItsOwnFunction`. That is true only in legend-engine's edition (`EngineEditionRows.java:113`;
  `PureEditionRows.java:47` false; `EditionRules.java:146-152` LITE false), and legend-engine's edition never reaches
  line 104: its row maps `castAsDeclared(value)` to the generic overload (`EngineEditionRows.java:87`), the wire cast,
  which returns at `:101`. The private wrapper keeps `EditionReadsLedgerTest`'s row `CastChecker -> castIsItsOwnFunction
  = 1` (`:269`); AGENTS.md counts a call through a wrapper as a call site, so the real count went 1 to 2. The javadoc at
  `:86-90` claims a behaviour that cannot happen. Fix: delete the branch and the wrapper.
- **S3. `NotPinnedYet` is held by its size only (read).** `ChannelBLedgerTest.java:83` asserts `LANES.size() == 9`;
  swapping a lane passes. BUILD.md:243 says "pinned exactly". Fix: pin the contents.
- **S4. 7f leaves ruling 1 unapplied to join paths in lite's and legend-pure's editions (read).**
  `DeclaredCoercions.declaredAssertion` (`:98-104`) is main's type-only form again in every edition, so a String property
  over a join's INT column holds the integer, not the text, in lite's own edition. Recorded only as a follow-up
  (BUILD.md:270), on no register or burndown list.
- **S5. Stale javadoc and records (read).** `RefereeVerify.java:1209` (`pageMembership`: "All three sides render through
  the same norm"; the page and the population now use `ours`). BUILD.md:277 names the fourth guard "a second call into
  the edition rows"; commit 33664f11 names it "the parser ratchet's comments live in PeRatchets".
- **S6. Stale whole pins are never caught (read).** `WholeFailures.pins` reads a row only when its test's expected
  failure fires; a row whose expected failure was removed stays silently. Channel B checks the opposite direction;
  channel A has nothing equivalent.

## Answers

**1. The first audit's findings** (verified in code):

| Finding | Status |
|---|---|
| M1 (the overload's form) | Ruled: RULINGS item 8 (9fc5e836); cited at `CatalogUpstreamDiffTest.java:322-329` |
| S1 / 7a (String over BIT or binary) | Fixed: `CastChecker.declaredText` (`:94-116`); a Boolean becomes `toString`, lowered to the per-dialect Boolean-text function (`Scalars.java:2662-2666`); binary refused by name (`:113`); tests in `RelationalMappingIntegrationTest`. Carries S2's dead branch |
| S2 / 1a (the paged path) | Fixed: `RefereeVerify.java:890-905`, the population spelled by `ours` with one `held` array. A new decline, "population arity differs" (`:894`), is not looser: a declined replay fails the assert (`SqlTextAtTheDoor.java:35-36`) |
| S3 (the parser floor's dated note) | Fixed: `parser-equivalence/.../ratchets.tsv:70-71`, `PeRatchets.java:275-283` |
| S4 / 1d (truncated witnesses) | Fixed: `RefereeVerify.head` (`:1252`) adds a count and a digest |
| S5 / 7b (S193 SQL text) | Fixed: `MinimalCorpusTest.java:959-973`; 19 rows a lane end in the placeholder |
| 1e (whitespace) | Fixed: `pinnedMessage` (`MinimalCorpusTest.java` ~946-951); tested in `AcceptedWitnessTest` |
| 1g (fragment pins) | Fixed: `WholeFailures` in all 66 suite classes, `ChannelBLedger.java:105`, `IdentityPins` on H2 (6) and SQLite (8); the named residue is `NotPinnedYet` (9 lanes) |
| 3 (the boolean worked out from the swap) | Fixed: `TypedCast.function` (`TypedCast.java:26`); `wire()` reads it (`:43`) |
| 4 (S472, the differences page, the UNSURE notes) | Fixed: answer 4; S474-S476 carry the UNSURE; DIFFERENCES entry 39 |
| 5 (the to-one chain's multiplicity) | Pinned by `GraphAnswerTypeTest.aChainThatEndsInOneObjectDeclaresItsMultiplicity`; the note's other half (`[1]`/`[0..1]` with `arrayWrap` true) is untested |
| 7c (stale comments) | Fixed: `Pure.java:2056-2063`, `DeclaredCoercions.java:176-182` |
| 7d (the unbounded list) | Fixed: `ReturnedInstances` start/stop; `IdentityPins.ByValue.run` |
| 7e (seeding) | Open with a reason: parked in BUILD.md Part 4; answered by RULINGS items 2 and 9 on another branch |
| 7f (the join-path read) | Reverted to main's form in all editions: answer 6 and S4 |
| 1b, 1c (`transcriptRows`, `:1378`), 1f (`MinimalCorpus.java:731`), Part 5's tie note | Open as NOTEs; only 1b has a recorded reason (BUILD.md Part 1) |

**2. The declared-String cast.** Integer, number, date and text columns match items 1 and 8: the one-argument
`castAsDeclared(value):String[0..1]` (`Pure.java:2064`), written by the normalizer for a plain String column; lite's and
legend-pure's editions get a real cast (`TypedCast`, function = that overload); legend-engine's edition is mapped to the
generic overload, the wire cast. A Boolean column takes `toString`, one native function per value (item 1 said "a
cast"). A binary column is refused by name, a case item 1 does not cover. No hook: `TypedCast` swaps main's
`boolean wire` for a `FunctionId`, as `TypedSlice` carries its own. No new flag: the same ~15 wire readers as main, and a
wire cast also comes from lite's own edition. Edition reads: the same sites as main, plus one `doorsOwn` call in
`Typer.java:1138` inside the type-checker, plus S2's wrapper.

**3. Whole pins, `NotPinnedYet`, the digest.** 324 channel-A pins (duckdb 22, duckdb-lite 44, h2 224, sqlite 34).
Channel B: main's 234 rows, texts made whole (duckdb 4, duckdb-lite 47); none holds SQL text. Channel A: 21 H2 rows hold
lite's SQL (S1). `NotPinnedYet` held by size only (S3). The digest catches a changed, a missing and a duplicated row (the
count and the SHA-256 sum change); it covers the differing rows only; the five readable rows are in database order, so
the pin can flake if that order moves (inferred). It never passes a wrong row.

**4. S472.** `core/src/test/resources/upstream-api/s472-datetime-inclusive-range.txt` holds legend-engine 4.145.0's
answer on H2 2.2.224: bound `.123456789`, one row (`2014-12-04T21:00:00…`); bound `.123`, two rows. The register row
(`SEMANTICS_REGISTER.md:331`) matches. The probe's seed rows 6-8 match the pinned `relationMappingSetup.pure:1341-1343`.
The row was ruled as a departure and now reads "not a departure": tell the user.

**5. S193.** No verdict is decided by SQL text equality. These tests fail on upstream's own text assert (S193, the
user's ruling); the witness pins upstream's expected text and checks only that our actual starts `WITH` or `SELECT`
(`MinimalCorpusTest.java:964-973`).

**6. 7f.** Not a revert of a ruling about joins (item 1 does not mention joins), but it leaves lite's and legend-pure's
editions short of item 1's meaning on join paths. Against main no answer moves; against `4a6ac4e0` only lite and pure
edition join reads change, and the corpus has none (its one such property, `A.p3`, runs at legend-engine's door).

**7. Guards touched.**

| File | Change | Direction, justification |
|---|---|---|
| `CatalogUpstreamDiffTest.java:322-329` | `NOT_UPSTREAM_MAX` 181 -> 182 | Up; dated, cites RULINGS items 1 and 8 |
| `spec/.../generators/ratchets.tsv` | `implementation.kinds.Form` 228 -> 229 | Generated measurement |
| `parser-equivalence/.../ratchets.tsv:70-73`, `PeRatchets.java` | `own_corpus.matched` 3416 -> 3426 | Floor up; dated; under the standing word of 2026-11-24 ("parser bumps are always okay") |
| `ChannelBLedgerTest.java:83` | `NotPinnedYet` size = 9 | New |
| `channelb/ledger.tsv` | 51 texts made whole | Same 234 rows |
| `whole-failures.tsv` | 324 pins | New |
| Accepted rosters | Re-pinned whole | Same 50 and 44 tests as main |
| Unwitnessed rosters | Measured | Wired in `spec/BUILD.bazel` and `corpus.bzl` |
| `native-claims.tsv` | Regenerated | Generated |

No file under `core/src/test` or `compatibility/test-runner/src/test` changed apart from three product tests;
CoreContract, JavaEval, OneEquality and EditionReads are untouched. The four guards the first round caught:
(1) CastChecker's double read was "fixed" by the wrapper (S2); (2) the sort in the digest was replaced by a sum, a real
fix; (3) AssertConditions' two wrapped lines were rejoined into lines of 148 and 142 characters, so OneEquality's line
count did not rise (`:638`, `:647`): a rename, `false` to `PURE_CAST`, harmless, but the ledger counts physical lines;
(4) BUILD.md's wording matches nothing in the diff (S5).

**8. New problems.** The engine lane (M1); `declaredText:104` dead and its javadoc overclaims (S2);
`ChannelBLedger.judge(...)` with three arguments defaults to whole (`:70`), so the reference lane's four suites bypass
`NotPinnedYet`, erring strict; the `pageMembership` javadoc (S5); the whole pins were captured on Linux only while the
channel A gates run on every OS in CI (inferred risk, unmeasured). No fallback and no test-only input in the product.
