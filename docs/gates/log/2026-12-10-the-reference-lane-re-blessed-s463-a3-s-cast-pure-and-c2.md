# 2026-12-10 — the reference lane re-blessed once: S463, A3's cast.pure, and (c2) (a body's comparison keeps its position)

Heavy failures A1 (`docs/records/heavy-failures-2026-12-10/A1-root-cause.md`). `//spec:update_reference_lane_test`
was red; its golden, blessed at `d94a88ed6` (2026-12-03, "(measurement)", no cause recorded), had hidden ~5,000
agreements lost on 2026-11-27 and A3's dropped `cast.pure`. The user's rulings, 2026-12-10: S463 stays ("Okay on
is()"), and the comparison design is (c2) ("Yes on c2"). One re-bless, every moved number with its cause; nothing
moved that the three causes below do not explain (checked line by line against main's own report at `9926619ea`, the
heavy run on #183, job 149038886172, which is S463 + A3 alone).

**The three causes:**
- **S463** (`624aec3fd`, 2026-12-04; ruled 2026-12-03): legend-pure's `is.pure` tests `testIsEnum` and
  `testIsPrimitive` walled (`is` of a primitive refused). Their 48 call sites leave the comparison.
- **A3** (#183, merged `9926619ea`): `NameResolver` keeps a primitive extension's type variables, so legend-pure's
  `cast.pure` loads (it was a dropped source since `3e7e1d1d2`, 2026-11-05) and its 11 functions type.
- **(c2)** (this PR): a comparison written in a function's body keeps its source position and records its function
  (`TypedNativeCall.writtenIn`); since `b45280a41` (2026-11-27) it had lost its position, and the lane, which joins
  calls by position, read each as ABSENT. Every spelling it moves is a comparison the type-checker marks
  (`EqualityClasses`' table: `equal`, `eq`, `in`, `contains`, `indexOf`, `<`, `<=`, `>`, `>=`, `compare`, two-argument
  `max`/`min`), plus `not`: `$a != $b` is `not(equal(...))` at the operator's one position, and the join keeps one call
  per position (`ReferenceJoin.ourCalls`), so with `equal` positionless our `not` stood there unpaired (EXTRA) and the
  reference's `equal` found no partner (ABSENT); with `equal` back, the two pair.

| line | was | now | cause |
|---|---|---|---|
| our functions | 16,191 | 16,202 | A3 (+11) |
| our bodies typed | 17,309 | 17,320 | A3 (+11) |
| our bodies FAILED | 960 | 962 | S463 (+2) |
| our sources DROPPED | 23 | 22 | A3 (cast.pure loads) |
| functions in both | 11,884 | 11,895 | A3 (+11) |
| reference only | 496 | 485 | A3 (-11) |
| reference typed, we FAILED | 797 | 799 | S463 (+2) |
| AGREE | 74,637 | 79,621 | S463 -28, A3 +27, (c2) +4,985 |
| OVERLOAD | 40 | 70 | (c2) +30: `greaterThan` 24, `lessThanEqual` 2, `in` 2, `lessThan` 1, `greaterThanEqual` 1 |
| ABSENT | 85,244 | 80,220 | S463 -20, A3 +11 (`cast` +2, `new` +9), (c2) -5,015 |
| EXTRA | 18,064 | 18,350 | (c2) +286 |
| dropped `cast.pure`, failed `is::testIsEnum`/`testIsPrimitive` | | | A3; S463 |
| ABSENT `extractEnumValue` 2,100 -> 2,083, `letFunction` 20,283 -> 20,280 | | | S463 |
| ABSENT `cast` 5,185 -> 5,187, `new` 7,762 -> 7,771 | | | A3 |
| ABSENT `equal` 3,725 -> 168, `in` 361 -> 4, `greaterThan` 334 -> 3, `contains` 199 -> 8, `lessThan` 167 -> 4, `lessThanEqual` 100 -> 4, `eq` 96 -> 8, `indexOf` 95 -> 3, `greaterThanEqual` 82 -> 5, `compare` 59 -> 2, `max` 2 -> 0, `min` 2 -> 0, `meta::pure::functions::boolean::equal` 2 -> 0 | | | (c2) |
| EXTRA `boolean::equal` 34 -> 495, `not` 399 -> 124, `indexOf` 0 -> 54, `contains` 2 -> 17, `in` 0 -> 15, `greaterThanEqual` 0 -> 8, `greaterThan` 0 -> 6, `eq` 0 -> 2 | | | (c2) |

(A3's split of AGREE and ABSENT is from the heavy run's main-only report: AGREE 74,636, ABSENT 85,235 with S463 and A3
alone.)

**The 30 OVERLOAD rows** are each a class with its own reason in `reasons.tsv`: `greaterThan`'s row existed (S40,
legend-pure types the compared column `[0..1]` where we type `[1]`); `greaterThanEqual`, `in`, `lessThan` and
`lessThanEqual` had only the `*` row and now each has its own, the same cause read from each class's two ids (the
reference's `$0_1$` overload against ours `_1_`). `//spec:reference_lane` PASSED.

No register row: no answer moves, and no new difference from upstream (the lane measures the type-checker's calls;
the product's answers are unchanged, measured by core_tests, the four #TS targets, the test runner's tests and guards,
and PCT channel B).

`//spec:update_reference_lane_test`'s line on the known-red list can come off once a night passes it; a person takes
it off.
