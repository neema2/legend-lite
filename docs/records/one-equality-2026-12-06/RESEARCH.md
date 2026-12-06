> Research by reading, on main 88ad08d1, by a subagent of the orchestrator, 2026-12-06. Nothing was built or run. NOT yet audited: its claims are checked by the spikes it proposes (section 5) before any build. Its measure findings (the ledger target, the clean ceiling) are the user's to rule.

# One equality: what it would take, and in what order (read-only research)

All references are to `origin/main` at `88ad08d1df` (2026-12-06), read with `git show` into a scratch copy. Nothing
was built or run: every "holds" below was established by reading code, never by running it. "Not checked" means I did
not read it this pass. No answer of legend-pure or legend-engine is recalled here. Where one is needed, it says so.

## 0. Where the measures stand on main

| Measure | Reading on main | Where |
|---|---|---|
| `OneEqualityLedgerTest.LINES` (the old comparison code, 24 files) | **13,857**. Recounted: core 7,519 + test runner 4,449 + compatibility 1,889 | `OneEqualityLedgerTest.java:242`, list `:42-71` |
| The finish line's first number | under **12,556** | ledger javadoc above `:242`; `ONE-EQUALITY-FINISH-LINE.md` |
| The clean classes (EqForm, EqSame, EqTagged, EqOverRows, EqualityFacts) | **1,380** (366+376+414+159+65), ceiling **1,500** | `:248`, `:253-257` |
| Moved in (EqMember 370, EqNot 145, EqDistinct 110, EqEnum 112) | **737**, each pinned | `:305-315` |
| The doors' rules (AsWritten 276, KindFamilies 38) | **314** | `:273` |
| The second paths (SideEqualities pair forms; the checker's own pair) | **0**, held | `:327-339` |
| Comparing-instruction sites outside the 8 Eq classes | **148 in 33 files** (my sum of the pins; the javadoc said 220 in 43 on 2026-11-29) | `OneEqualityGuardTest.java:66-164` |
| The positions grid `{not right everywhere, wrong lines, contradicting}` | DuckDB **{1,228, 41, 18}**, H2 **{2,304, 48, 28}** | `EqualityPositionsPinTest.java:90-121` |
| Door reads | 0, except `Comparisons.emptySideByPlace(` = **1** | `ComparisonDoorReadsRatchetTest`; the call is at `Lowerer.java:420` |

Three facts about the measure matter for any plan:

1. **The 12,556 line is now measured over a wider list.** On 2026-12-04 the user agreed (row B8) to count the
   SQL-text assert's own files: `SqlTextAtTheDoor` 1,154, `SqlTextVerdicts` 428, `SqlTextRuns` 91 and `Appeals` 72,
   1,745 lines in all (ledger `:63-70`). Without them the ledger reads **12,112**, already under 12,556. With them
   the target means deleting about 1,300 more lines, some of them compatibility's referee, which is not product
   equality. Only the user can re-state the target. Nobody should "meet" it by moving a file off the list.
2. **The ledger counts whole files.** `Lowerer.java` and `Scalars.java` are on none of its lists. Moving a comparison
   from `Equalities.java` into `Lowerer.java` would lower the ledger and delete nothing. The guard's site count
   (`OneEqualityGuardTest`) does see those files (Lowerer 7, Scalars 14). Every slice below should report both numbers.
3. **The clean-class ceiling has 120 lines of headroom** (1,380 of 1,500). Any slice that moves rule code into the
   clean classes will cross it, and the ceiling moves only on the user's word (`:248`). Ask for it before slice S4,
   not in the middle of it.

## 1. The two codes side by side

### 1.1 AGENTS.md's "two codes" paragraph is stale

AGENTS.md says whole sides go through `planner.RootComparison` over `lowering.SideEqualities`, and single values
through `lowering.Equalities`. On main that is true **for tables only**:

- `RootComparison.plan` sends tables to `tables(...)` (`RootComparison.java:86-88`).
- Its last branch, for every other kind, returns null (`:108-116`): "EVERY COMPARISON OF TWO SIDES THAT ARE NO TABLE HAS
  NO STATEMENT OF ITS OWN (2026-11-29)". The lowering compares those.
- What `RootComparison` still does for non-tables: two checks before it hands back null.
  - The known-type refusal (`:89-100`).
  - The order rule for whole lists (`:102-107`, `refuseUnordered` `:379`, through `OrderedAsserts.unorderedSide`, `OrderedAsserts.java:165`).

So the real division on main is three bodies of code, not two:

- **Code A, the lowering's rule** (every `==` that is not of two tables):
  - `Scalars` `==` rule (`Scalars.java:111`);
  - then `Lowerer.written` (`Lowerer.java:397-423`);
  - then `Equalities` (single values `equal` `:256-353`; lists through `asSameValues` `:106/:115`, the `SAME_IN_ORDER` instruction);
  - `EqForm`/`EqSame` for objects and containers (`EqForm.form` `:263-330`, `EqSame.overForms` `:218`, `EqSame.eq` `:340`);
  - `EqTagged`, `TaggedLists`, `MixedEncoding` for values typed when the query runs;
  - `EqMember`, `EqDistinct`, `EqNot`, `EqEnum`;
  - the dialects' `SameValuesForm` (`boundOnce` `:44`, `inOrder` `:83`, `anyOrder` `:112`).
- **Code B, the table code:**
  - `RootComparison.tables` (`:340-367`);
  - `SideEqualities.tables`, `grids`, `typedCells`, `besideExact` (`SideEqualities.java:1039-1260`);
  - `VerdictSql.typedTdsEquivalent` (`VerdictSql.java:626-692`), which builds on the same grid helpers.
- **Code C, the bound-side branches.** This is product code that only an assert reaches: the assert's sides are
  planned apart and bound once, then the product's comparison is lowered over the bound values.
  - `Lowerer.overSides` and its `boundSides` field (`Lowerer.java:3932-3984`), read at `:4000` and `:4119`;
  - `Equalities.asSameValues(..., boundSides)` (`:117`, used at `:220`);
  - `Equalities.amongRows` (`:589`, called at `Lowerer.java:409-413`);
  - `EqForm.sameBoundDates` (`:62-73`, called at `Equalities.java:338`);
  - in `SideEqualities`, the binding and its second reading of kinds: `boundOnce` (`:182/:190`), `boundWithKinds` (`:385`),
    `kindsOf` (`:552`), `kindedRows` (`:649`), `instants` (`:771`), `instantOfHeld`/`instantOfText` (`:814/:821`).

### 1.2 Rule by rule

| Rule (AGENTS.md's equality rule) | Code A: the lowering | Codes B/C: tables and bound sides | Same or different |
|---|---|---|---|
| Different types never compare (compile error) | Type-checker: `EqualityClasses.crossing` (`EqualityClasses.java:127/:165`), `neverEqual` (`:223`); `LiteCrossTypeRule.atTheCall` (`:139`). The doors' false: `Equalities.kindsApart` (`:423`), `neverEqualButEvaluated` (`:641`) | `EqualityClasses.of` answers **empty for a `RelationType`** (`:277`), so the type-checker never refuses two tables. `SideEqualities.grids` tags a column whose two kinds differ and compares the tags (`:1131-1137`, `tagged.add(twoKinds && !exact)`); `RootComparison.plan`'s own known-type refusal for non-tables (`:89-100`) | **Differs (read, not run):** `1 == 1.0` is a compile error, while a table with an Integer column against one with a Float column of the same name compiles and answers at run time. A new candidate disagreement, not on the closing batch's list |
| Two number families | `Equalities.equal` (`:256-353`); `MixedEncoding.family` (`:448`), `exactNumber` (`:453`); `KindFamilies.EXACT_TOGETHER` | `grids`: `bothExact` (`:1133`), `besideExact` (`:1192`): an Integer is carried beside a Decimal as a Decimal wide enough, or as canonical text past scale 19 (`holdsEveryInteger` `:1208`) | Same rule, written twice. B has a text path A does not |
| A type only a column gives | `HeldKinds.refuseAcrossKinds` (`HeldKinds.java:88`), called from `Scalars.lower` (`Scalars.java:2448`) | `RootComparison.tables` reads `AssertConditions.wireDecidedKinds` (`AssertConditions.java:885`) per column, then `grids` tags | Two readings of "the kind the plan's output decides" |
| Functions whose types the caller gives | `Lowerer.runTimeComparison` (`Lowerer.java:4016-4090`); `LiteCrossTypeRule.atTheCall` | not checked for tables (a function generic over a relation's columns) | not checked |
| Tables: `==` in order, `hasSameElements` any order, unordered side refused | Lists: `asSameValues` / `SAME_IN_ORDER`; the order refusal for lists is still `RootComparison`'s (`:102-107`) | `RootComparison.tables` (`:340-367`); `refuseUnordered` (`:379`) shares `OrderedAsserts.unorderedSide` with the assert | The order rule is one code (good). The cell rule is two |
| Wherever it stands | Every position: `Lowerer.written` "every position passes here" (`:395-397`) | Tables only at the comparisons the planner hands over (`WholeComparisons`, `asTheStatement`/`insideAnExpression`). "A table against a table per row" is a recorded limit (closing record `:159-163`) | Tables are narrower |
| Empty side (Pure, two-valued) | `Equalities.emptySidesAsPure` (`:52`) at `Lowerer.written` (`:420-422`); positive conditions at `Lowerer.asCondition` (`:319`) | Row structs compared null-safe by the dialect (e.g. `H2.java:707`, `nullSafe`); `typedTdsEquivalent`'s own "both NULL are alike" (`VerdictSql.java:666-684`) | Three writings: the lowering's, the dialect's null-safety, the checker's |
| Two types: same only where both empty | `Equalities.sameOnlyWhereBothEmpty` (`:656`) | `AssertConditions.sameOnlyWhereBothEmpty` (`:602`), chosen by `DatabaseJudge` (`:205-206`, `:294-318`) | **The same rule twice:** once in SQL for `==`, once in Pure for asserts |
| `eq` | `EqSame.eq` (`:340`), `SAME_TYPE` (`:328`); `Scalars.java:116-117` | `DatabaseJudge` re-derives it: `name.endsWith("Eq") && EqSame.ofTwoExactTypes(...)` (`DatabaseJudge.java:205-206`) | The checker restates the product's `eq` type rule |
| An assert is the comparison it means | `AssertConditions.sameSides` (`:594`), `sameElements` (`:617`) | The *choice* of condition is `DatabaseJudge.theProductsComparison`'s (`:294-318`) and its callers' (`:205-236`) | See section 2 |
| A number literal reads as the other side's type | `compiler.spec.NumberLiterals`, upstream of both codes (not re-read this pass) | same typed tree | One code (by construction, not re-checked) |
| Run-time types carry their type | `EqTagged`; `TaggedLists.sameElement` (`:622/:641/:711`); `MixedEncoding.kindOfValue` (`:523`); `Equalities.taggedEquality` (`:817`) | `SideEqualities.boundWithKinds` (`:385`), `kindsOf` (`:552`), `kindKey` (`:642`), `dateKindOfText` (`:601`), `writtenKindIs` (`:610`), `kindedRows` (`:649`) | Two readings of a value's kind |
| Within one type by value (Decimal S139, date-time instant S399) | `Equalities.datesReadByTheirForms` (`:168`), `partialDates` (`:358`); `EqForm.dateForm` (`:46`), `sameBoundDates` (`:62-73`) | `SideEqualities.instants` (`:771`), `instantOfHeld`/`instantOfText` (`:814/:821`); `besideExact`'s DECIMAL_TEXT | Restated per carrier |
| Classes: keys, else identity | `EqForm.form` (`:263-330`: keyed gives `CanonicalRenderSql.instanceEqualityCanon`; keyless gives identity), `EqSame.sameObjectLists` (`:159`); **and** `InstanceEquality` (306 lines, its own canon or `__id`) | `SideEqualities.typedClass` (`:755`), `refuseIdentityOnly` (`:1403`) | Two object codes inside A itself (`InstanceEquality` vs `EqForm`/`EqSame`), plus B's refusal |
| The doors' looseness | `AsWritten.register` (`:51`), called at `Scalars.java:2311`; `Comparisons.emptySideByPlace` (`Comparisons.java:158`) | the same | One place (pinned at 314 lines and 1 read) |

### 1.3 The known disagreements, checked on main

All of these were checked by reading code. None was run.

| # | Disagreement (closing record, `step-6-closing-batch-2026-11-27.md:173-210`) | On main |
|---|---|---|
| K1 | `%2020-01-02T00:00 == [%2020-01-02, %2020-01-01T00:00]->at(0)`: true as `==`, false as the assert (S399 gap) | **Holds.** `SideEqualities.refuseMixedDays` (`:1414-1423`) reads `VariantEquality.dateKinds`, which "never [reads] a function's arguments" (`:1409`). So a list read through `at(0)` passes the refusal, and the database compares a day with a date-time as midnight |
| K2 | SQLite compares date-times as their written text (8-12 bodies) | not checked |
| K3 | Decimals at two scales in a JSON list (H2, SQLite) | **Narrowed, not gone.** SQLite and MariaDB/MySQL refuse by name (`SQLite.java:1914`, `MariaDb.java:2139`, through `SameValuesForm.refuseExactNumbersOfTwoScales` `:154`). H2 has no such arm: it writes `SAME_IN_ORDER` as a null-safe equality (`H2.java:707`). Whether H2 still answers false: not checked |
| K4 | `0 == ''->ascii()` returns no value on H2 | **Holds**, and it is the function, not the comparison: `H2.java:781`, `case ASCII_CODE -> writer.function("ascii", c.args())`, with no empty-string-to-0 |
| K5 | `hasSameElements(list, frame cells)` refused where `assertSameElements` answers | **Holds.** `RootComparison.tables` (`:342-345`), "a table against a side that is no table" |
| B18 | Two whole lists of a `Number` property, one exact and one Float, answer false where single values are refused | not checked (recorded, not built, `:159-160`) |
| C8 | The doors' tie rules / `emptySideByPlace` | not checked beyond the one pinned read |
| **new** | Tables whose same-named columns have different kinds compile and answer at run time; single values of those kinds are a compile error | **Read, not run** (`EqualityClasses.java:277`; `SideEqualities.java:1131-1137`). What the rule should say here is the user's to rule; upstream's answer is not recalled |

The census on `origin/claude/census-test-product-f4703r` (`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`
§1, its rows K1-K6) reaches the same K1, K4 and K5 verdicts independently.

## 2. The test checker's own comparisons

"In disguise" means: the checker decides something about values that the product's equality rule already decides,
or should decide.

| # | Where | What it does | A product comparison in disguise? |
|---|---|---|---|
| T1 | `DatabaseJudge.java:59-66`, the kind gate | Two sides whose static kinds differ and are not both primitives are "unjudged" | **Yes.** It restates "two unrelated classes never compare" (`EqualityClasses.crossing`) as a checker decision |
| T2 | `DatabaseJudge.java:205-206`, `:277-281` (`twoTypes`) | Decides that two plain values are "two types", using `EqualityClasses.neverEqual`, **plus** its own `eq` rule (`EqSame.ofTwoExactTypes`) | **Yes.** What `assertEquals(1, 1.0)` or `assertEq(1, 1D)` *means* is the type-checker's question, answered here |
| T3 | `DatabaseJudge.java:227-236` (`apart`) | Number families (`EqTagged.numbersOfOneFamily`), two kinds the plans name, Variants (`JudgmentFacts.variantDisjoint`, S401) | **Yes.** The family rule and S401, decided again |
| T4 | `DatabaseJudge.java:240-253` (`documents`, `kinded`) | Picks the record's family (`EQUALS_DOCUMENTS`, the kinded record) | **No:** the condition is still `sameSides` (`:302-305`); this chooses only how the failure is written |
| T5 | `AssertConditions.sameOnlyWhereBothEmpty` (`:602`) beside `Equalities.sameOnlyWhereBothEmpty` (`:656`) | The same rule, in Pure for asserts and in SQL for `==` | **Yes, a duplicate** |
| T6 | `VerdictSql.typedTdsEquivalent` (`:626-692`) | Joins two tables' rows by position (`RN`), treats two NULL cells as alike (`:683-684`), compares row counts (`:690-692`). The cell condition is the product's (`within.over`, i.e. `AssertConditions.withinTolerance` `:507` / `cellsAlike` `:519`) | **Partly.** The cell rule is the product's. The table walk (zip by position, empty-alike) is the checker's own SQL. It is legend-pure's definition of the assert (burndown §6) and could be written as a product condition over the two tables |
| T7 | `VerdictSql.java` sites `:133, :426, :444, :448, :596 (2), :676, :683, :684` | Of these, `:676-684` are T6. The others were not read site by site | not checked individually |
| T8 | Code C (section 1.1): `Lowerer.overSides`, `boundSides`, `amongRows`, `sameBoundDates`, `SideEqualities.boundOnce`/`boundWithKinds`/`kindedRows`/`instants` | Product code with a second reading for sides that arrive as bound rows | **Yes, in the product.** It exists because the checker binds sides instead of handing the lowering typed values |
| T9 | `testplan/JsonKeyOrder.java:48, :63` (census J6) | A canonical JSON form for `assertJsonStringsEqual` | Yes, but of a JSON function, outside the equality rule proper; recorded, not ruled (census) |
| T10 | `testexec/Equality.java` (488 lines), `HostEquality` | The host judge's independent rule | **No. It is allowed** (tenet 5: the one Java comparison, kept because it is independent). Not to be merged |
| T11 | `HostJudge.java:97-127` (`readerGap`, `sameElementsGap`, `containsGap`; census H5) | On these shapes the host reads the **product's** answer | The inverse problem: the host is not independent there. Not an equality-code duplicate, but it weakens tenet 5's check |
| T12 | Compatibility: `RefereeVerify` 2-ULP, `CompiledPureHostForms.withinUlps`, `EqualToJson` (census J1-J3) | The referee's and service tests' comparators | Edge code, allowed by G6. Counted by the ledger since B8. Not product equality. The census notes J1's 2-ULP has no current register row |
| T13 | `testplan/AssertVerdicts.java` (1,736 lines, in the ledger) | not checked which parts compare | not checked |

## 3. What the one code would be

**The survivor is Code A, the lowering's rule, reshaped into one move:** reduce each side to its kind's normal form,
then compare with one instruction. That instruction is `EQUAL` for single values, and `SAME_IN_ORDER` /
`SAME_IN_ANY_ORDER` for lists and rows. This is the shape of `ONE-RULE-DESIGN-R2-2026-11-29.md`, which is **not
approved**, and which lists table operations as out of its scope. A third shape is not needed. Code A is the survivor
for four reasons:

- **Code A already stands everywhere.** Since 2026-11-29 every non-table `==` is the lowering's (`RootComparison.java:108-116`).
  The positions grid is pinned against it.
- **Tables already use the same instruction.** `SideEqualities.grids` compares two lists of row structs with
  `SAME_IN_ORDER`/`SAME_IN_ANY_ORDER` (`:1161-1163`), the instruction lists use. What differs is only how each
  *cell* is reduced (`typedCells`, `besideExact`, kind tags). If each row struct's field is the cell's normal form by
  its column's type (`EqForm.form`, `EqForm.java:263-330`), a table becomes "a list of rows" compared by the lowering's
  rule. That is the burndown's C3 and the finish line's "tables as lists of rows".
- **The planner keeps only *where*:**
  - which rows to read for a side (`WholeComparisons.sideRows`, `everyValueRead`);
  - the order rule, already one code shared with asserts (`OrderedAsserts.unorderedSide`).
  `RootComparison` ends as a router with no comparison of its own.
- **The checker keeps only bind, call and write.** It binds the sides, calls the product's condition, reads the
  Boolean and writes the record. Which condition an assert means (T1-T3, T5) is decided once, in the type-checker,
  where `==`'s meaning is decided (`AssertConditions`, `EqualityClasses`). The host judge stays as the independent
  check (tenet 5).

The open design choice is **how a bound side reaches the lowering** (Code C). There are two options:
- (a) A bound side becomes an ordinary typed value of the lowering: a CTE or VALUES whose column carries the declared
  type, or a tagged value as mixed lists already are. Then `boundSides`, `amongRows`, `sameBoundDates` and
  `SideEqualities`'s second kind-reading go.
- (b) Keep binding, but give the bound path the same normal forms.

(a) deletes more; whether every database can carry a declared type through a bound CTE is unknown. That is spike 2.

**Do the burndown's parts C and D still hold?** Mostly yes, as targets. Part of the progress is already done:

| Item | On main |
|---|---|
| C1, the rule restated per carrier | Holds. The pair forms are gone (ledger `:327-339`); the cell carriers, B's kind readings and `InstanceEquality` remain |
| C2, single values and mixed lists into the clean classes | Holds. `Equalities` 982, `TaggedLists` 943, `MixedEncoding` 1,244 lines are still outside them |
| C3, tables out of `SideEqualities` | **Holds in full**: the largest open piece |
| C4, the checker reduced to bind, call and write | **Half done.** `theProductsComparison` calls the product; the choice (T1-T3) and T6 remain |
| C5, "may these types be compared", decided in 5 places | Holds. By my reading it is 6 on main: `EqualityClasses`, `LiteCrossTypeRule`, `HeldKinds`, `RootComparison.plan :89-100`, `DatabaseJudge` (T1-T3), `SideEqualities.grids` (`twoKinds`) |
| C6, sort the comparison sites | Holds. 148 sites in 33 files today. Many are structural SQL equalities (join keys, row numbers in `CalendarAgg`, `KeyedCounts`, `TestDataPlanner`), not value comparisons. Not sorted this pass |
| C7, C8, C9 | not checked in detail. Of C9's Java comparers, the host judge and the fold rule's `LiteralUnroll.comparedHere` are allowed by ruling, not targets for deletion |
| Part D: D-G2 (guard built), D-G3 (grid ratchet, built) | Done |
| D-G1, only Eq classes write a comparison | A ratchet that is not yet at zero |
| D-G4 to D-G10 | Open; they stand as written |

Of the finish line's own table:
- **Done:** whole-side forms 7 to 0; the checker's own path 2 to 0.
- **Door reads:** at 1.
- **Not met:** "classes that write the comparison: 1"; lines under 12,556 (see section 0, point 1).

## 4. An ordered plan of slices

Every slice reports, first:
- the ledger `LINES`;
- the clean total against its ceiling;
- the guard's outside-site total;
- the grid `{a, b, c}` on DuckDB and H2;
- the acceptance measure's differing bodies and its judge-against-judge disagreements.

Each slice is done when its deletion is done and its independent audit is in (AGENTS.md). Line deltas below are
estimates from the line spans read, not measured.

**S0. Re-baseline (records only; small).**
- **Delete:** nothing.
- **Do:**
  - run the acceptance measure on main (spike 0);
  - correct AGENTS.md's stale "two codes" paragraph (section 1.1);
  - put two questions to the user: re-state the 12,556 target over the B8-widened list, and the ceiling ask (section 0).
- **Answers that can move:** none.
- **Ledger after:** unchanged.

**S1. One decision of what a comparison and an assert mean, in the type-checker (medium).**
- **Delete:**
  - `DatabaseJudge`'s kind gate (`:59-66`);
  - its `twoTypes`/`eq` re-derivation and `apart` (`:205-236`, `:277-281`);
  - `RootComparison.plan`'s known-type refusal (`:89-100`), which the type-checker already makes;
  - one of the two `sameOnlyWhereBothEmpty` (T5).
- **Add:** the type-checker chooses the assert's condition once (`AssertConditions`). If the user rules it, the
  type-checker also refuses tables whose same-named columns have kinds that never compare (`EqualityClasses.of` over
  a `RelationType`'s columns).
- **Can move:**
  - the new table candidate (run-time answer to compile error, if ruled);
  - refusals that were "unjudged" becoming compile errors;
  - failure records, if a family choice moves.
- **Measure:**
  - `AssertBarTest`, `RootComparisonTest`;
  - `//test-runner:equality_measure` acceptance;
  - PCT channel B on DuckDB (CI);
  - the corpus lanes (CI).
- **Ledger after:** `DatabaseJudge` about -80, `RootComparison` about -15, `EqualityClasses` about +20.
- **Grid:** no worse.

**S2. Tables as lists of rows under the lowering's rule (large; spike 1 first).**
- **Delete:**
  - `SideEqualities.grids`, `typedCells`/`typedCell`, `cellType`, `besideExact`, `holdsEveryInteger`, `tables`,
    `tableSide` (`:1039-1260`);
  - `RootComparison.tables`'s own statement (`:340-367`). It becomes the lowering's `SAME_IN_ORDER` /
    `SAME_IN_ANY_ORDER` over row structs whose fields are `EqForm.form` by column type.
- **Rewrite:** `typedTdsEquivalent` (T6) over the same row forms, or as a product condition (a positional pairing
  plus a forall).
- **Can move:**
  - Integer against Decimal columns past scale 19 (B's text path);
  - date-time columns (B's `instants`);
  - columns of two kinds (tags);
  - multiset tables;
  - SQLite/MariaDB JSON-list tables.
- **Measure:**
  - `RootComparisonTest`;
  - the table rows of `EqualityPositionsPinTest`;
  - `bazel run //spec:corpus_one` on the TDS-assert tests, then both corpora;
  - PCT channel B on DuckDB, H2, Postgres (CI) and the database lanes (SQLite, MariaDB/MySQL, ClickHouse);
  - `tools/equality-measure/sql-changes.sh` for SQL size (pins only go down).
- **Ledger after:** `SideEqualities` about -250, `RootComparison` about -60, the clean classes about +60.
- **Guard:** `SideEqualities` sites 11, falling.

**S3. A bound side is an ordinary typed value (large; spike 2 first).**
- **Delete Code C:**
  - `Lowerer.overSides`' `boundSides` branch and its reads (`:3932-3984`, `:4000`, `:4119`);
  - the `boundSides` parameter of `Equalities.asSameValues` (`:117`, `:220`);
  - `Equalities.amongRows` (`:589`);
  - `EqForm.sameBoundDates` (`:62-73`);
  - `SideEqualities.boundOnce`, `boundWithKinds`, `kinded`, `kindsOf`, `kindedRows`, `instants`, `instantOf*`
    (about `:182-470` and `:552-850`).
- **Can move:**
  - the date and precision group of the acceptance measure. K1 may converge or diverge: the assert would take
    `==`'s path, so where `==` is wrong the assert becomes wrong too. Report it, do not hide it;
  - number-family asserts;
  - mixed-list asserts.
- **Measure:**
  - acceptance (its bold rows, closing record `:173-177`);
  - `AssertBarTest`;
  - PCT channel B on every lane;
  - the corpus.
- **Ledger after:** `SideEqualities` about -600 (what remains is the side readers `valueRows`, `listed`, `cross`, or
  the file moves to the test runner), `Equalities` about -40, `Lowerer` (uncounted) about -60.

**S4. The single-value ladder into the clean classes (medium; needs the ceiling first).**
- **Move or delete:**
  - `Equalities.equal` (`:256-353`), `kindsApart` (`:423`), `heldApart` (`:449`);
  - `neverEqualButEvaluated` (`:641`, the text cast of S5 in the closing record);
  - `partialDates` (`:358`), `datesReadByTheirForms` (`:168`);
  - these become "same over forms" in `EqSame`/`EqForm`; `Equalities.java` ends small or deleted.
- **Can move:** the doors' false for two types (it stops casting to text). Lite's own answers should not move.
- **Measure:**
  - the grid pin (all rows);
  - `OneValueWithinOneTypeTest`, `EmptySideEqualityTest`;
  - PCT channel B;
  - the doors' tests (`UpstreamTiesTest`).
- **Ledger after:** `Equalities` about -500. The clean classes gain about 150, which crosses the 1,500 ceiling
  (section 0, point 3).

**S5. Objects: one code (medium).**
- **Delete:** `InstanceEquality.java` (306 lines). `EqForm.form` already writes both the keyed canon and identity
  (`:263-330`).
- **Can move:** keyless identity and keyed canon answers where the two codes differ (not checked which, if any).
- **Measure:**
  - the grid's object rows;
  - the corpus (instances and graphs);
  - PCT channel B.
- **Ledger after:** -306, plus a little in `EqForm`.

**S6. Mixed lists: one reading of a value's kind (large).**
- **Move:** `TaggedLists.sameElement` (`:622-711`) and the comparison parts of `MixedEncoding` (`family` `:448`,
  `exactNumber` `:453`, `kindOfValue` `:523`) into `EqTagged`. Most of the 2,187 lines in those two files are
  encoding, not comparison (not measured).
- **Can move:**
  - mixed-list answers on H2 (the closing record's H2 mixed-list syntax error group);
  - SQLite's list forms.
- **Measure:**
  - the grid's mixed rows;
  - PCT channel B on every lane;
  - acceptance.
- **Ledger after:** `TaggedLists` minus its 32 guard sites, which are the largest single file of the 148.

**S7. Lock (small to medium).**
- **Do:**
  - D-G1 to zero outside the Eq classes, after C6's sort separates structural SQL equalities from value comparisons;
  - the ledger at its re-stated target;
  - D-G4 (the two checkers agree on the acceptance measure, held by a test);
  - rewrite AGENTS.md's equality section to "one code".
- **Can move:** nothing.

**Why this order:**
- The finish line's order was doors, whole-side forms by kind, single values, the checker's old path, mixed lists,
  lock. The first two are done except tables, so tables come next (S2).
- S1 goes first because S2 and S3 both need to know which condition an assert means.
- S3 follows S2 because `typedTdsEquivalent` and `boundOnce` lean on the grid helpers S2 rewrites.
- S4 follows S3 because the ladder's `boundSides` parameter leaves in S3.
- The census's own order puts one equality after its other test-versus-product items. The two orders do not
  conflict, but they share `DatabaseJudge`, so S1 should be scheduled with the census's J8 row, not against it.

## 5. Spikes worth running first

Each spike runs on a scratch branch and lands nothing.

| Spike | What | Pass | Fail |
|---|---|---|---|
| 0, baseline | `//test-runner:equality_measure` on main's 1,733 bodies (last run on `3bee40e22`, 2026-11-27: 80 differing, DuckDB 22 / H2 53 / SQLite 49, closing record `:206`) | Numbers recorded, judges disagree 0 | Judges disagree: stop and read before any slice |
| 1, tables as rows of forms | `RootComparison.tables` builds row structs of `EqForm.form` per column, compared by the lowering's `SAME_IN_ORDER`/`SAME_IN_ANY_ORDER`; `SideEqualities.grids` unused | `RootComparisonTest` green; grid pin exact (DuckDB {1,228, 41, 18}, H2 {2,304, 48, 28}); `corpus_one` on the TDS-assert tests, then both corpora's rosters unchanged; PCT channel B DuckDB unchanged; SQL size pins not up | A verdict moves with no named cause, or a column kind has no form on some database (the scale-19 case on MariaDB/MySQL, closing record's MEDIUM 5) |
| 2, a bound side as a typed value | An assert's two sides handed to the lowering as declared-type CTEs or tagged values; `boundSides` off | Acceptance: no group worse than spike 0, judge-against-judge 0; `AssertBarTest` green; PCT channel B on DuckDB, H2, SQLite | Any database cannot carry the declared type through the CTE (a refusal) or a verdict flips the wrong way |
| 3, the assert's condition chosen by the type-checker | `AssertConditions` picks `sameSides` / `sameElements` / `sameOnlyWhereBothEmpty`; `DatabaseJudge` only binds | Acceptance unchanged; failure-record tests unchanged | A record family changes, or an "unjudged" becomes a wrong verdict |
| 4, the table column-kind candidate | A lite-door query comparing two literal tables whose same-named columns are Integer and Float | Fact-finding: compile error or run-time answer, on DuckDB and H2. If it answers, it goes to the user with a register row; upstream's answer must be read or asked of the engine runner, not recalled | none (a measurement) |
| 5, InstanceEquality vs EqForm | Route every object comparison through `EqForm.form` | Grid object rows and the corpus unchanged | Any answer moves: then the two codes really differ, and that is the finding |

## Summary (10 lines)

1. On main, `RootComparison` plans a statement of its own only for tables (`RootComparison.java:108-116`). AGENTS.md's "two codes" paragraph is stale.
2. The real duplicates are the table cell rule (`SideEqualities.grids` `:1120-1180`), the bound-side branches (Code C) and per-carrier restatements inside the lowering.
3. Of the known disagreements, K1 (S399 `at(0)`), K4 (H2 `ascii`, `H2.java:781`) and K5 (`RootComparison.java:342-345`) hold by reading. K3 is narrowed (no H2 arm). K2, B18 and C8 were not checked.
4. A new candidate: tables whose same-named columns have different kinds compile and answer at run time (`EqualityClasses.java:277`), where single values are refused. Read, not run.
5. The checker still decides what an assert means: `DatabaseJudge` `:59-66` and `:205-236`, the `eq` rule re-derived, `sameOnlyWhereBothEmpty` written twice. `typedTdsEquivalent` walks tables itself.
6. The host judge (tenet 5) stays. Its reader gaps (`HostJudge.java:97-127`) make it non-independent on three shapes.
7. One code is the lowering's rule as "normal form, then one instruction"; tables become lists of row forms; the planner keeps only where and the order rule.
8. Slices: S0 re-baseline, S1 the decision in the type-checker, S2 tables, S3 bound sides, S4 single-value ladder, S5 objects, S6 mixed lists, S7 lock.
9. The ledger reads 13,857. Without B8's 1,745 compatibility lines it reads 12,112, already under 12,556, so the user should re-state the target. The clean ceiling has only 120 lines of headroom.
10. Run spikes 0 to 2 first: the acceptance baseline on main, tables as row forms and bound sides as typed values. Each is judged by the grid pin, the acceptance measure, the corpus and PCT channel B.
