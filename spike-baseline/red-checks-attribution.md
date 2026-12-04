# Four red checks on the builds' common base: which commit moved each (measure only, 2026-12-04)

Nothing was regenerated or re-pinned. The commits were run in the build tree (`/home/user/legend-lite`, detached) with
`bazel test <targets> --keep_going --jobs=3 --local_test_jobs=2`. `main` (`f9d7c7c5`) is NOT an ancestor of the step
branch (`0784e1c7`); `0784e1c7` is an ancestor of `2a4d5ede`, and `2a4d5ede` of both `d0dd56e` and `8a84aa09`.

## The table (green / red, the number read)

| Check | `main` f9d7c7c5 | `65acd94` (parent of c0dc609) | `c0dc609` | `4b82c42` (parent of 0784e1c) | step branch `0784e1c7` | `2a4d5ede` | `d0dd56e` |
|---|---|---|---|---|---|---|---|
| `spec_tests` ImplementationTableTest (Intrinsic, pin 841) | green (its own pin, 765) | green | green | green | **red 843** | **red 843** | (ratchet diff: 843 vs 841) |
| `spec_tests` SpecBodyCensusTest (UNWALLED boot failures) | green | green 0 | **red 2** | red 2 | red 2 | red 2 | not run |
| `spec_tests` CatalogUpstreamDiffTest (NOT_UPSTREAM, ceiling 179) | green | green | green | green | **red 181** | **red 181** | not run |
| `//spec:update_ratchets_test` (`ratchets.tsv`'s Intrinsic line) | green | green | green | green | **red 843 vs 841** | red | **red 843 vs 841** |
| `//core:update_generated_4_test` (`native-claims.tsv`) | green | not run | not run | not run | green | green | **red, 3 rows** |
| `//pct:door_parity_pct` | green | green | green | green | **red, 6 bodies gone** | red, the same | not run |
| `//spec:door_parity_corpus_duckdb` | green | not run | not run | not run | **red** | red | not run |
| `//spec:door_parity_corpus_h2` | **red** (main's own) | not run | not run | not run | **red** | red | not run |

## 1. `//spec:spec_tests`

**Intrinsic 841 -> 843: `0784e1c` (C10/C11).** It adds two natives to `Pure.java`, both registered as Intrinsic:
`meta::legend::lite::dateTimeTextAsPure(DateTime[1]):String[1]` and `meta::legend::lite::formatAsPure(String[1],
Any[*]):String[1]`. Neither CHANGED kind: they are NEW rows, and every other kind is unchanged (Body 2018, Form 228,
PlatformPure 35, Refused 131, Unimplemented 69). Confirmed by build: green at the parent `4b82c42`, red at `0784e1c`.
(The 841 itself was set at `c0dc609`, where `is` became a registry native: Intrinsic 840 -> 841, Unimplemented 70 -> 69.)
**Direction:** none. The kinds are an exact measurement ("Rows per implementation kind ...: a measurement, in spec's
ratchets.tsv"; `assertEquals`), held by `//spec:update_ratchets_test`, with the remedy "bazel run //spec:update_ratchets,
and give the reason in the commit". A re-pin to 843 naming C10's two natives is the allowed move.

**CatalogUpstreamDiffTest NOT_UPSTREAM 179 -> 181: `0784e1c`.** The same two natives: lite-internal names that
upstream does not declare. Green at `4b82c42`, red at `0784e1c`. **Direction:** a CEILING
(`NOT_UPSTREAM_MAX = 179`; the test fails on "GREW", and each past rise carries a dated note with the user's word,
e.g. "113 -> 179 (2026-12-03, L4 ...)"). 181 is the forbidden way until it is raised with a dated note under the user's
word, as every earlier rise was.

**SpecBodyCensusTest, 2 UNWALLED boot failures: `c0dc609`** ("is compares by identity: ... a primitive refused",
register S463). The two are upstream's `meta::pure::functions::boolean::tests::is::testIsEnum()` and `testIsPrimitive()`.
Their bodies call `is` on what the type-checker now refuses (a side of no identity), and no wall names them. Green at
`65acd94`, red at `c0dc609`. **Direction:** an absolute, "UNWALLED boot failures (must be zero)". It is no ratchet: the
fix is a named wall (or the bodies' typing), never a pin.

## 2. `//:generated`

**`ratchets.tsv`'s Intrinsic line: `0784e1c`**, as above. This is the older part. It is red on the step branch,
on `2a4d5ede` and on `d0dd56e` (generated 843, committed 841).

**`native-claims.tsv`: all three rows are build 3's own, `4bd7d54`** ("legend-engine's plan and SQL texts are no
longer written for tests; the test-only plan generator is deleted"), merged into `d0dd56e`. Green on `0784e1c` and
`2a4d5ede`; red on `d0dd56e`. The generated file (current code) against the committed one:
- `executionPlan(f, m, runtime, context, extensions)`: owners `PlatformTypes`, where the committed file has
  `EnginePlans;PlatformTypes`.
- `in` (both overloads): its owners lose `EnginePlans`.
- `planTestDataGeneration` (both overloads): no owner, where the committed file has `PlatformTypes`. `4bd7d54` deleted
  the constant `PlatformTypes.PLAN_TEST_DATA_GENERATION`.

None of it is older than build 3. **Direction:** a generated file, held exactly; the remedy is to regenerate it
(`bazel run //core:update_generated_4`).

## 3. The three door-parity lanes

All three pin files were last written at **`d94a88e`** (2026-12-03, "reference lane re-blessed at 87624afbf"). Each
pin names the parts of the door's style that account for a held body. A `form:` part is the class name of a style's
two-form kind (`DoorParity`: `"form:" + kind.getSimpleName()`). The commits after `d94a88e` deleted parts, and each
deletion moves the held bodies' lines:

| Part named in the pins | deleted by |
|---|---|
| `form:ActivityTexts` | `220afa8` (C14, L7) |
| `traceCell` (a part of `DoorParity`) | `82f1d9c` (L7, C05) |
| `form:LoweringForms` | `c92dd00` (C12d); the same commit adds the part `connection` |
| `form:Printing` | `e1c741c` (C13b) |
| `form:RoutedQueries` | `cff0d8a` (C15) |
| `graphKeys` (a part of `DoorParity`) | `4b82c42` (C06) |
| `form:DateTimeTexts`, `form:ListTexts` | `0784e1c` (C10/C11) |

- **`//pct:door_parity_pct`: `0784e1c`.** Green at `4b82c42`, red at `0784e1c`. 6 bodies gone (5 `form:DateTimeTexts`,
  1 `form:ListTexts`: `testFormatRepr`, `testSimpleFormatDate`, `testDateTimeToString`,
  `testDateTimeWithTimezoneToString`, `testSimpleDateToString`, `testPairCollectionToString`), no new body, no refusal
  moved. All 1249 bodies are IDENTICAL now.
- **`//spec:door_parity_corpus_duckdb`** (step branch): 727 new and 889 gone lines. Gone: `form:ActivityTexts` 716
  across its combinations, `form:LoweringForms` 172, `form:Printing` 2, `form:RoutedQueries` 2 (with
  `form:ActivityTexts`). New: `engineText` 666, `dialect,engineText` 45, `dialect` 13, `connection` 3. Refusals:
  `DOOR_REFUSES 212 -> 210` (`2a4d5ede`: 211, and `PRODUCT_REFUSES 714 -> 713`).
- **`//spec:door_parity_corpus_h2`** (step branch): 13 new (`engineText`); gone `form:LoweringForms` 150,
  `form:Printing` 2, `form:RoutedQueries` 2, `form:ActivityTexts` 5, and `traceCell` 8. No refusal moved.
- The lines group by these parts; the corpus lanes were NOT run per commit (about 25 minutes a commit). So the
  attribution of their lines rests on the part each line names, matched to the commit that deleted it.

**Direction** (`DoorParityPins`' javadoc): held bodies are held EXACTLY, so a new one and a gone one both fail, and
neither has a direction; their re-pin needs a dated reason (here, the parts' deletions). The refusals' counts are
ceilings: "DOOR_REFUSES and PRODUCT_REFUSES may not grow (the comparison's coverage cannot shrink in silence), and a
shrink re-pins". DuckDB's 212 -> 210 (and 211, 713) are shrinks, the allowed way. Nothing grew.

**On `main`:** `door_parity_corpus_h2` is red (IDENTICAL 528, EXPLAINED 15, STAMPS 10, UNEXPLAINED 1041; new lines
`engineText`, gone `engineText,form:ActivityTexts`). Its pins were written at `f5cfe51` (2026-12-01); 29 commits on
`main`'s own line follow. It is `main`'s own drift, not on the step branch's line, and was not bisected (about 9 minutes
a step). The other door-parity lanes and `spec_tests` are green on `main`.

Logs per commit: in this session's scratchpad (`att/<commit>/`), on request.
