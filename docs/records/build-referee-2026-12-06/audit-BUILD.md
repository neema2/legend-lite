# Audit: the referee build (piece 3(b)), origin/claude/build-referee-f4703r @ 1204c52b vs origin/main @ e515db55

Read-only audit. No Bazel was run, so the measured counts (97/95, 2/2, 45 page verdicts, 0 moves) are taken from the
build and could not be re-measured here. No logs were committed. Line numbers are on the branch head.

**Verdict: BLOCKERS 0, NOTES 13.**

I found no change that makes a current verdict wrong, turns CI red, or breaks a written rule outright. Every new check
is stricter than or equal to main's. Three latent holes in L9 (N1-N3) should go to the user before more pages arrive.

---

## Q1. L4: the golden's number in our declared type (`RefereeVerify.golden`, RefereeVerify.java:518-549)

How each conversion behaves:
- **Integer:** exact, or refused.
  - A golden of 1.5 under an Integer column becomes the mismatch spelling `<golden: '1.5' is no whole number...>`
    (:546-547). `cellEquals2Ulp` cannot parse that spelling (:1140), so it cannot be paired. Refused, not truncated.
  - A golden of 1E20 (DECIMAL or DOUBLE) is whole and is spelled `100000000000000000000`. That is exact, and it fails
    against a Long.
  - A golden DOUBLE of `2.9999999999999996` under Integer passed on main through 2-ULP pairing. It is now refused, so
    this is stricter.
- **Decimal:** `new BigDecimal(v.toString())`. This is what `norm` did on main, so nothing changes.
  - A DOUBLE golden becomes its shortest decimal (0.1 becomes 0.1, not 0.1000000000000000055...).
  - Float against Decimal(10,2): a golden DOUBLE of 0.1 against our 0.10D gives "0.1" on both sides, as on main.
- **Float:** `d.doubleValue()` (:545) **rounds** to the nearest double. So it is not "exact or refused", although that is
  what reading a value as a Float means.
  - The set of passes is equal to main's norm plus 2-ULP, because rounding is within 0.5 ULP. That is why L2 now fires
    on fewer tests (DuckDB 17 -> 14, H2 5 -> 1).
  - One corner widens: see N4.
- **Number and Any:** read in the kind `ours` recorded in `held`.
  - `held` is filled from our page and our population before `goldenCells` runs: :941-945 and :968-981. In the
    non-page path it comes from our rows only.
  - With a Number column holding Integer, a golden of 2.5 is refused.
  - With `held` null (our column has no non-null cell), the golden is spelled by value. Any non-null golden then
    diverges from our `<null>`, so the effect is harmless.
- **Defaulting (invariant 4).** `default -> ... null` (:534) sends every non-number declared type to `norm(v)`. That is
  main's behaviour, so it is not a new default. It is asymmetric with `ours`, which throws on an unknown type (N8).

Can L4 hide a real difference that main caught? Not on the tabular path, except the N4 corner. The graph path does not
use `golden` (:742, `norm`), which the build states.

## Q2. L4n: S484 final and S485 drafted

- **S484 FINAL** (SEMANTICS_REGISTER row, DIFFERENCES section 40).
  - The user's "A" was conditional: "that's in engine compatibility mode right?".
  - The row is per edition: legend-engine's reads the value bare, while lite's and legend-pure's cast to text. So the
    condition holds.
  - The referee is legend-engine's door only, so `ours` taking the golden's kind for a String column (:463-464) stays
    inside that door.
- **S485, the Boolean read (:520-525).**
  - It fires only when **our column is declared Boolean** and the golden cell is exactly the String `"true"` or
    `"false"`. A text column of ours holding 'true' does not take this branch.
  - In a Boolean column, `ours` requires a Java Boolean (:468).
  - It is not confined to `case()`-mapped properties: any VARCHAR 'true'/'false' golden under a Boolean column takes
    it. The ceiling of 2 a lane bounds this.
  - It decides nothing new. On main `norm("true")` already equalled `norm(Boolean.TRUE)`, so the build only counts it.
- **The engine-probe evidence is present and says what is claimed.**
  - In `docs/records/build-referee-2026-12-06/engine-probe/answers.txt`, legend-engine 4.145.0 answers:
    - a TDS column `"type":"Boolean","relationalType":"VARCHAR(5)"`, with rows `[4,false]` and `[5,true]` (JSON
      Booleans);
    - the graph answer `"active":false`.
  - I checked the cited upstream source in the pinned legend-engine archive:
    - `testIn.pure:194-202` asserts `assertSameElements([false, '4'], ...)`;
    - `relationalSetUp.pure:842` is `zeroPnl:case(...,'true','false')`;
    - `relationalSetUp.pure:881` and `:891` are `active : case(equal(...,'Y'),'true','false')`.
  - The runner target was not committed, as the build says.

## Q3. L9: the page verdict (`pageVerdict`, :1312-1371)

**Correct per print rule 3 where keys are known.**
- Both pages have one size.
- Our page is a sub-multiset of our population (:1319-1329).
- The golden page is in the population, with 2-ULP pairing.
- Where the chain's output keys map, the key sequences are equal (:1338).
- A whole page is a multiset equality.
- A sorted page:
  - holds the same rows per key;
  - a tie held whole is equal (:1366);
  - a tie it cuts is free.
- Direction (asc/desc) is enforced through the golden's key counts.
- The unit tests cover a cut tie, a wrong key, a wrong page of the right size, a foreign row and a wrong whole page.

**Can a page whose rows differ beyond the tie freedom pass?** Not when the page is whole or its sort keys are known.
It can on the membership routes; see N1-N3.

**Membership (28).** By the spike's corrected table (`round2/l9-table.txt` with SPIKES.md round 2, section 2):
- the 45 verdicts reconcile as:
  - 12 whole;
  - 4 sorted (DropAfterLimit, FilterAfterLimit, OptionalLimit_WithValue, SliceAfterLimit);
  - 1 unmappable;
  - 28 that are exactly the pages over an undefined input (the 22 "No" tests).
- So no page whose contents are currently defined is judged by membership.
- For an unsorted input, membership plus "our own rows of the page's size" is what the user ruled.

## Q4. `Judged.pageKeys`

- **Where it lives:** compatibility only.
  - `compatibility/test-harness/.../SqlTextAtTheDoor.java:114` (the door's record, a test-plan Extension, coded by
    `EdgeCodec`).
  - `SqlReplayReferee.ReplayFacts` (test-harness).
  - `ReplayGates` (`compatibility/test-runner/src/main`).
  - `PlanTypesAreDataTest` FACTS.
- **Nothing in `core/src/main` or `test-runner/src/main` changed.** The only core files touched are two guard tests
  (`FixtureWriteCensusTest`, `HarnessDisciplineTest`), and both move down. I found no bleed into the product.
- **Not a hook or flag in the one-seam sense:**
  - no interface, abstract type or function-typed field;
  - the value does not differ by who is asking;
  - it is a fact of the program's shape, like `sortKeys`.
  - The `overSort` boolean parameter is local to the referee.

## Q5. The deletions

- I searched every module on main for `tdgChainedReplay`, `goldenWithTemps`, `TDG_SESSION`, `multisetCompare`,
  `transcriptRows`, `rawRows`, `nameOrder`, `header` and `firstDiff`.
  - They have no callers outside their own files.
  - Inside the files, the only chain is `tdgChainedReplay -> goldenWithTemps -> rawRows` and `multisetCompare -> firstDiff`.
  - All of it is dead. No caller lost coverage.
- **L3:** `norm` now keeps nine sub-second digits on both sides. This is strictly stricter. It agrees with the spike's
  evidence that both sides carry nanoseconds.
- Nothing now passes that failed before.

## Q6. Pins and guards

- **Down:**
  - `HarnessDisciplineTest` RefereeVerify 11 -> 10;
  - `FixtureWriteCensusTest` ReplayReferee 7 -> row removed;
  - the `micro-floor` ceilings 7 -> deleted.
- **New:**
  - `golden-number-in-our-type` 97 (DuckDB) and 95 (H2), MinimalCorpusTest.java:823-824 and :828/:838;
  - `golden-boolean-text` 2/2;
  - FACTS `Judged.pageKeys`.
  - Each has a dated note naming the ruling.
  - No existing pin moved up.
  - The values could not be re-measured here.
- **No guard is weakened** by an edit, but `float-2ulp` was left with slack (N6).

## Q7. Other rule checks

No other written rule is broken. The notes below are the residue.

---

## Notes

**N1 (latent L9 hole, highest priority).** A page over a **sorted input whose keys cannot be derived** is judged by
membership, and is counted as `page-membership`, the unsorted label.
- `ReplayGates.of` sets `pageKeys = sortKeys(pageInput, ...)` (ReplayGates.java:29-31). `sortKeys` returns null for
  underivable keys:
  - :114;
  - a computed `sortBy` body, :143;
  - a native sort outside `ORDER_PRESERVING`, :152.
- So `overSort` (`facts.pageKeys() != null`, RefereeVerify.java:810 and :985) is false.
- `pageVerdict` then runs `verdict("page-membership")` (:1350-1351).
- Example: `Person.all()->sortBy(p|$p.firstName + $p.lastName)->limit(2)`. A wrong page of the right size made of
  population rows passes, labelled as an unordered page.
- No current test takes this route: the 28 reconcile with the spike's undefined-input pages. But it is the hole the
  user's ruling closed for ordered pages, and it hides inside the count meant for unordered ones.
- Fix: carry "sorted input" separately from its keys, so this case is at least `page-keys-unmappable`, or refused.

**N2 (unruled residual leniency, no ceiling).** `page-keys-unmappable` (1, `query::paginate::testPaginatedByVendor`) is
judged by membership.
- The user's rule for an ordered chain with unmappable keys is "in sequence, a difference fails by name", and "a
  sorted chain is never compared as a multiset" (RefereeVerify.java:836-841). Applied here, that rule would fail this
  test, because golden `[22|John|Johnson]` and ours `[12|John|Hill]` cut the "John" tie differently.
- So membership gives the right answer here, but by a weaker check the user did not rule (the spike listed it as
  "Unknown").
- The key is the path alias of `sortBy(#/Person/firstName!fn#)` (upstream `testPaginated.pure:118`). Mapping a path
  key to its property would make it `page-sorted`.
- The page verdict kinds are only displayed (MinimalCorpusTest.java:410-412). None has a ceiling, so N1 and N2 can grow
  silently.

**N3 (the ruled unsorted check is self-referential).** "Our page is rows of our own population" compares lite with
lite. A lite defect that affects both the page and the unpaged query passes.
- Example: `T.all()->filter(x|$x.age > 30)->limit(2)` with the filter dropped by lite.
  - The golden's 2 rows are in our over-large population.
  - Our 2 rows (possibly under 30) are in it too.
  - The sizes are equal, so it passes.
- FOR-THE-USER said the recommendation "closes the hole". That is true for a page inventing rows, not for a wrong
  population. Without a golden population nothing stronger is available, but the user should know.

**N4 (L4 Float is a rounding).**
- `case "Float" -> norm(d.doubleValue())` (:545) bypasses `cellEquals2Ulp`'s "two integral spellings compare as text
  only" (:1135, the epoch-millis lesson).
- Example, under a Float column:
  - a golden DECIMAL of 9007199254740993 rounds to 9007199254740992;
  - it now equals our double 9007199254740992;
  - on main the two integral texts differed, and the test failed.
- This only matters above 2^53, and it is arguably the correct reading in Float. It should be stated as a rounding in
  the javadoc and record, which currently say "a Float as a double".

**N5 (L2 is wider than its name).**
- The class javadoc (:32) calls L2 "a Float cell within 2 ULP". But `cellEquals2Ulp` (:1131-1144) is type-blind.
- Example under a **Decimal** column: a golden DOUBLE of `0.30000000000000004` against our `0.3D` pairs, 1 ULP apart.
- This predates the build. It contradicts L4's "read in our declared type" for the exact family.

**N6 (ceiling slack left by the build).**
- `float-2ulp`: H2 measured 5 -> 1 with the ceiling left at 5 (MinimalCorpusTest.java:838). DuckDB measured 14 against
  a ceiling of 23 (:828).
- Leaving them is allowed, but the file's own practice is "shrink-only means shrink" (the comment at about :720). The H2
  slack of 4 was created by this build.
- The class javadoc's "decides 3 tests on DuckDB, 4 on H2" (:32-33) is now stale: L4's rounding decides most of them.

**N7 (what 97/95 count).**
- The ceilings count every golden/declared kind difference. That includes Integer-against-DECIMAL reads, where no value
  conversion happens, and Number columns.
- The user was shown "54 | 54". The record explains the gap, but its split is not given.
- No log is committed to re-check 97/95/2/2, or the 45-verdict breakdown.

**N8 (silent L4n pairs remain, uncounted).**
- `golden` spells every non-number golden by value (:526-529). So:
  - a golden **VARCHAR '3'** under our **Integer** column gives "3" == "3" and passes;
  - a golden BOOLEAN under our String column holding 'true' passes.
- Neither is counted, and neither is under S484 or S485. The spike measured 0 firings, so making them refuse would move
  nothing.
- S485's graph case (`testAllWithJoinToView`) is also uncounted, so the ceiling of 2 does not bound it.
- `golden`'s default arm does not refuse an unknown declared type, where `ours` does (invariant 4). This is reachable
  only when our column has no non-null cell.

**N9.** The S485 reading is confined to Boolean-declared tabular columns, not to `case()`-mapped properties (see Q2).
The ceiling of 2 bounds it.

**N10.** The FACTS entry `SqlTextAtTheDoor$Judged.pageKeys` (PlanTypesAreDataTest) has a dated note naming the L9
ruling. The comparable referee plan-data fields of 2026-12-04 (spellings, zone, planBindings, contract) each cite the
user's word on the field itself. The build lists it "for the user", which is correct; it needs that word before
landing.

**N11 (drift risk).** `ReplayGates.pageInput` (ReplayGates.java:39-66) duplicates `SqlTextReads.unpagedRead`'s descent
(SqlTextReads.java:25-61), in another module.
- If they diverge, `pageKeys` can describe a different page from the one the population removes.
- They are identical today. One shared helper would make that structural.

**N12 (L8 inside pages, uncounted).**
- The graph page path passes the collapsed golden to `pageVerdict` (:809) without `verdict("golden-fanout-collapsed")`.
- Under the new `page-whole` and `page-sorted` equality, the collapse can now decide page verdicts, not only size.
- The L8 ceiling of 1 does not see it. This predates the build in part.

**N13 (minor test weakness).** `RefereeVerifyNormTest.theGoldensNumberIsReadInOurDeclaredType` asserts
`assertNotEquals("3.5", golden(3.5, "Integer", ...))`. It should assert that the result is the refusal spelling, or that
it does not equal `ours(3L, ...)`.
