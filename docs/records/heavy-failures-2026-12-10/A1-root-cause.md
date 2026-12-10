# A1, `//spec:update_reference_lane_test`: what moved, and what the last re-bless hid (root cause, 2026-12-10, worker A)

**Failure:** the generated report (`<`) differs from the committed
`spec/src/test/resources/reference-lane/core_relational.txt` (`>`):
- our bodies FAILED 962 vs 960;
- reference typed, we FAILED 799 vs 797;
- AGREE 74609 vs 74637;
- ABSENT 85224 vs 85244;
- two new failed bodies, `boolean::tests::is::testIsEnum` and `testIsPrimitive`;
- `ABSENT extractEnumValue` 2083 vs 2100, `letFunction` 20280 vs 20283.

Reproduced locally on `main` (`caa99b35`): the diff is identical to #178's job 148830621374.

## 1. Root cause

**Today's diff is not a regression.** Its cause is a ruled refusal that landed after the last blessing. Register
S463, ruled by the user on 2026-12-03 ("Okay agree with all"), refuses `is` of a primitive. `624aec3fd` (2026-12-04,
landed in #148, `987bd9637`) walled legend-pure's two `is.pure` test bodies that ask exactly that
(`WalledBodies`, "is of a primitive, refused by decision (register S463)").

The golden had been re-blessed one day earlier, at `d94a88ed6` (2026-12-03). The two bodies' 48 call sites leave the
comparison:
- 28 AGREE;
- 20 ABSENT: 17 `extractEnumValue` (the `TestEnum1.FIRST` reads) and 3 `letFunction`.

That accounts for every moved line.

**What the 2026-12-03 re-bless hid.** `d94a88ed6`, "reference lane re-blessed at 87624afbf (measurement)", re-recorded
the file last blessed on 2026-10-22 (`eeba69684`). Its records (`925598dac`, `40ffed4be`) explain the failing bodies
(970 -> 960) and the PACKAGE `assert` row. They do not explain three other moves:
- **AGREE 79436 -> 74637 (-4,799), ABSENT 80145 -> 85244 (+5,099), OVERLOAD 70 -> 40.** Caused by `b45280a41` and
  `be118a48f` (2026-11-27, step 6, landed in #141 `8d6bc27c5`). `EqualityClasses.notTheQuerys` strips the source
  position off every comparison written in a function's body (`c.with(c.args(), c.info(), null)`). A null position is
  how the planning-time refusal tells "the query's own comparison" from a body's. The lane reports each call at its
  position (`OurResolutions.walk` -> `at(c.pos(), ...)`), so a positionless call matches no reference site:
  - 11,985 of lite's 12,160 `equal` rows have no line;
  - so do 484 `greaterThan`, 481 `in`, 452 `indexOf`, 282 `contains`, 242 `lessThan`, and others.

  The typing did not regress: these bodies still type. The lane lost its sight of them.
- **`/platform/pure/essential/lang/cast/cast.pure` dropped.** This is A3's defect (`3e7e1d1d2`, 2026-11-05), blessed
  into the golden as if it were a baseline.
- (the PACKAGE `assert` row and the edition's 104 bodies: explained in `925598dac`.)

So on 2026-11-26 the lane was red at least for the cast.pure drop (since #83, 2026-11-06) and the PACKAGE `assert`
class (since `e13a9c6d6`, 2026-11-23). The position strip joined it on 2026-11-27-30. All three went into the
2026-12-03 golden, and only the PACKAGE class had a stated cause.

## 2. Evidence

- Today's diff: `bazel test //spec:update_reference_lane_test` on `caa99b35`, the same diff as CI's.
- The new failures' reasons, from the report's own failures file (`bazel-bin/spec/reference-lane/core_relational-failures.tsv`):
  `WalledBodyException: walled body '...is::testIsEnum': is of a primitive, refused by decision (register S463)`.
- Probe A (temporary): the Typer's S463 refusal turned off and the two walls removed, at `caa99b35`.
  `//spec:update_reference_lane_test` PASSES: the generated file equals the committed one byte for byte.
- The hidden move: `git show d94a88ed6` (214 lines). The top deltas are `ABSENT equal` 129 -> 3725, `in` 2 -> 361,
  `greaterThan` 3 -> 334, `contains` 10 -> 199, `lessThan` 4 -> 167 (summed in `rebless-moves`, recomputable from the commit).
- Probe B (temporary print in the lane's walker, function `builderGeneration`, legend-engine
  `core/pure/protocol/generation/builder/generation.pure:41`, `$content == ''`): the node is
  `TypedNativeCall meta::legend::lite::equalAsWritten written=true pos=null`. Its neighbours `plus` and
  `elementToPath` carry `SourceInfo[startLine=41, ...]`.
- Probe C (temporary): `notTheQuerys` returning its argument unchanged. The report's AGREE is **79,621** and OVERLOAD **70**,
  the 2026-10-22 levels (79,436 and 70; the +185 is the edition's 104 bodies typing now).
- Breaking commits: `git log -S notTheQuerys` gives `b45280a41` (2026-11-27). `git log -S "is of a primitive, refused"`
  gives `624aec3fd`.

## 3. The proposed fix

- (a) **S463's two walls:** re-bless the golden. It is a ruled change. A GATES log entry and a dated note name S463,
  `624aec3fd`, and the 48 call sites.
- (b) **A3's fix** lands first, or in the same change. Its move (cast.pure no longer dropped, +11 functions) goes into the
  same re-bless, with its cause.
- (c) **The position strip (needs a ruling; see 5).** Recommended: the comparison keeps its source position, and "a
  body's comparison, not the query's" is carried by what the planning-time refusal actually reads, not by deleting the
  position. A null position is a hidden mark. It also costs any later error at that comparison its location. With
  that, the lane's AGREE returns to about 79.6k, and the re-bless records it.

  The alternative is to leave the product alone and have the lane match positionless calls by another key. That is weaker:
  the lane would be measuring around a product defect.

## 4. What moves

- The golden `spec/src/test/resources/reference-lane/core_relational.txt`, re-blessed once, with each cause:
  - S463: failed +2, AGREE -28, ABSENT -20;
  - A3: cast.pure typed, +11 functions;
  - with (c): AGREE about +4,984, ABSENT about -5,000, OVERLOAD +30. Those 30 overload rows (e.g. `greaterThan`'s
    `[0..1]` overload, 24) come back and each needs its class's reason in `reasons.tsv`, which
    `//spec:reference_lane` checks.
- No test answer changes for (a) and (b). For (c), what the planning-time refusal reads must stay the same. Its tests
  (step 6's) say whether it does.
- No new register row (S463 exists).
- Known-red: `//spec:update_reference_lane_test`'s line stays on until the re-bless (one line per target; not mine to
  edit).

## 5. Needs the user's ruling

1. Agreement to re-bless for S463's two walls (a ruled refusal, so expected).
2. (c): whether the product should keep comparisons' positions (my recommendation), with a non-positional way for
   the planning-time refusal to tell the query's comparisons from a body's. Or whether the lane should adapt instead.
3. A process note: the 2026-12-03 re-bless recorded about 5,000 moved agreements as "(measurement)" without a cause.
   The guard-files rule asks for a cause. This report supplies it after the fact.

## 6. Option (c) prototyped (2026-12-10, local, not landed)

The patch is beside this file: `A1-option-c-prototype.patch.txt`.
- `TypedNativeCall` gets a component, `inABody`. `EqualityClasses.notTheQuerys` sets it (`markedInABody()`) instead
  of deleting the position.
- The two readers of "no position = not the query's own", `HeldKinds.refuseAcrossKinds` and `Equalities.kindsApart`,
  also read the new component.
- The rebuilds (`with`, `withChildren`, `calling`, `asWritten`, `withInfo`) carry it.

Measured with A3's fix in place:
- `//core:core_tests` (23 shards), `//compatibility/test-runner:tests` and `//compatibility/test-runner:guardrails`
  PASSED.
- `OneEqualityLedgerTest`'s exact pin of 13,857 lines holds. The three ledger files change within existing lines;
  `TypedNativeCall` grows by about 10 lines and is not a ledger file.
- The reference lane, with S463's two walls and A3's fix:

  | | prototype | committed golden |
  |---|---|---|
  | AGREE | 79,621 | 74,637 |
  | OVERLOAD | 70 | 40 |
  | ABSENT | 80,220 | 85,244 |
  | EXTRA | 18,350 | 18,064 |
  | our bodies FAILED | 962 | 960 |

Open points if it is ruled:
- The 30 OVERLOAD rows that return each need a reason in `reasons.tsv` (`//spec:reference_lane`).
- The real change would rename the javadoc of `notTheQuerys` and its readers.
- A boolean component is a mark of where code was written, not of who is asking. Whether it counts as a "flag" under
  the one-seam goal's definition is the user's word.

## 7. Ruled and done (2026-12-10)

The designs put to the user (through the orchestrator, 2026-12-10), each measured locally:
- (c1): a boolean component on the call meaning "written in a function's body";
- (c2): provenance as data, the name of the function whose body the comparison was written in, asked one question;
- (d): no distinction at all.

The user's rulings:
- S463 stays ("Okay on is()"). `is` of a primitive is refused, and the enumeration-against-a-primitive case too.
- The comparison design is (c2) ("Yes on c2"), provenance as a function's name, so section 6's open question
  (whether a boolean mark is a flag) did not need answering. A comparison keeps its position and records its
  provenance, `TypedNativeCall.bodyOf`. The lowering asks one question of it, `theQuerysOwn()`. There is no fallback.

Option (d) was measured and recommended against by this worker and the orchestrator, and the user chose (c2): it
changes the answers of five working cases
(LiteralRuleAnswersTest ×2, RunTimeComparisonTest ×2, UpstreamTiesTest), because `Equalities.kindsApart` reads
provenance.

The golden is re-blessed once. The PR is #192; its dated note is
`docs/gates/log/2026-12-10-the-reference-lane-re-blessed-s463-a3-s-cast-pure-and-c2.md`, with every moved number and
its cause:

| | committed (d94a88ed6) | re-blessed |
|---|---|---|
| AGREE | 74,637 | 79,621 |
| OVERLOAD | 40 | 70 |
| ABSENT | 85,244 | 80,220 |
| EXTRA | 18,064 | 18,350 |
| our bodies FAILED | 960 | 962 (S463's two) |

Against the 2026-10-22 blessing: AGREE is above it (79,436), OVERLOAD equal (70); ABSENT (80,145) and EXTRA (18,225)
are not back to it, as the bodies typed since differ.

The 30 OVERLOAD rows each have their own reason in `reasons.tsv` (S40, `[0..1]` against `[1]`).

No register row: no answer moves, and nothing new differs from upstream.

A correction to a claim made to the orchestrator while measuring (c2) without its fallback, not in sections 1 to 6:
the query's own comparisons kept for their call never lost a position on main. Their answer at the call is never a
plain call, which is all `notTheQuerys` strips. The one real defect was the one in
section 1: a body's comparison lost its position.

Follow-up (#196, 2026-12-10): the two rebuilds before the mark carry `bodyOf`; every rebuild of `TypedNativeCall`, a
generic body and a body's lambda in a generic function are tested; `ArchitectureTest.aComparisonsProvenanceIsAskedOneQuestion`
keeps `bodyOf` read through `theQuerysOwn()` alone, over every module.
