> Independent audit of the one-equality spike 1 (ec935ee8 on claude/spike-one-equality-f4703r) and of its finding on main, by reading main 88ad08d1. By a subagent of the orchestrator, 2026-12-06; no Bazel run. The finding is NOT a defect: the ruled literal rule (2026-11-26) reads a written Float list as Integers. Spike 1 changes five more behaviours than it reported, and its refusal is a planning-time NotImplementedException where AGENTS.md asks for a compile error.

# Independent audit: one-equality spike 1 (ec935ee8 on claude/spike-one-equality-f4703r, base main 88ad08d1)

Method: reading only (git show / git grep / git diff). Nothing built or run. No upstream answer is recalled here.
Line numbers are at 88ad08d1 ("main") unless marked "spike" (ec935ee8).

## Verdicts at a glance

| # | Claim | Verdict |
|---|---|---|
| 5 | `[1, 2]->filter(x \| $x > 0) == [1.0, 2.0]` is a new wrong answer on main | **DOES NOT HOLD** as a defect. It compiles and answers true because of the ruled literal rule. The answer of true is consistent with the code (the probe's output is not committed) |
| 1 | One cause moves results; nothing else moved | **HOLDS WITH CONDITIONS.** The two-kind refusal is the intended change, but the code has at least five more behaviour changes the measure may not have exercised (B.1) |
| 1a | Grid pin numbers exact (DuckDB {1,228, 41, 18}, H2 {2,304, 48, 28}); baseline lines moved by that cause only | **NOT CHECKABLE.** The numbers equal main's pins (`EqualityPositionsPinTest.java`, the `BURN_DOWN` map). No baseline file is committed on the branch |
| 1b | Corpus rosters unchanged, but reach can't be shown | **HOLDS, and it is stronger than stated.** By reading, the corpus lanes cannot reach the new code (C) |
| 1c | PCT channel B never reached it | **NOT CHECKABLE** by reading. It is plausible (see C) |
| 1d | Judges' 5 known disagreements unchanged; AssertBarTest:1397 moved by that cause | **HOLDS WITH CONDITIONS.** :1396-1397 is `assertEquals(#TDS id 1, #TDS id 1.0)`. On the assert road it now becomes UNJUDGED, not a refusal (B.1 e) |
| 2 | Found and fixed its own bug (typedTables without the column-name check) | **HOLDS.** The bug was only in the spike's own first commit, never on main |
| 3 | SQLite date-time at two precisions answers false; the scale-19 carriage has no counterpart | **HOLDS, and the gap is wider than stated.** All of `besideExact` is gone: the Integer/Decimal widening and the store-read `DECIMAL_TEXT` carriage too. The SQLite answer is NOT CHECKABLE by reading |
| 4 | Ledger 13,857 -> 13,960 (+103); about 140 deletable lines; net about -40 | **HOLDS WITH CONDITIONS.** Measured +104 (13,961). About 150-165 lines are deletable if nothing is restored. If the exact-number carriage must come back, the figure falls to about 120-135 |
| B | Debug println left in | **HOLDS:** two of them |

---

## A. Claim 5: `[1, 2]->filter(x | $x > 0) == [1.0, 2.0]`

### The path on main

1. **Typing of the computed side.** `filter<T>(value:T[*], func:...):T[*]` (`Pure.java:1759`). The left side is typed `Integer[*]` and the right side `Float[*]`.

2. **The type-checker does not skip the computed side.**
   - `Typer.comparedWhereItStands` calls `EqualityClasses.crossing(chosen, args, ctx)` (`Typer.java:453`).
   - That reads `args.get(i).info().type()` for both sides (`EqualityClasses.java:127-130`), computed or written.
   - `differing(INTEGER, FLOAT)` finds a crossing (`EqualityClasses.java:190-206`).
   - In a query it goes to `rule.inQuery(written)` (`Typer.java:483`).

3. **The literal rule rewrites the written side.**
   - `LiteCrossTypeRule.inQuery` (`LiteCrossTypeRule.java:41-47`): this is not two exact numbers, so it calls `NumberLiterals.read(crossing)`.
   - `NumberLiterals.read` (`NumberLiterals.java:53-66`): the left side is not written, the right side is (`written` accepts a collection of number literals, `:197-202`). So it reads the right side as the left side's type.
   - `as(r, INTEGER)` (`:212-233`) turns each Float literal into an Integer where it is exact (`literal(..., INTEGER)`, `:264-272`: `1.0` stripped of trailing zeros has scale 0, giving `TypedCInteger 1`).
   - The literal side is a Float, so the call is rewritten (`:99-105`). The typed tree becomes `filter(...) == [1, 2]`.

4. **Planner.**
   - `RootComparison.plan` (`RootComparison.java:60-117`) sees two Integer sides. The known-type refusal at `:89-101` does not fire.
   - The order rule at `:106-108` passes, because a filter over a written list keeps its order.
   - It returns null (`:116`), so the lowering compares.

5. **Lowering.** Two Integer lists become `Equalities.asSameValues` -> `SAME_IN_ORDER` (`Equalities.java:106-124, 196-237`). That is `[1,2]` against `[1,2]`, which is true.

### Why `1 == 1.0` differs

It is two literals. `NumberLiterals.read` returns null where both sides are written (`:61-64`), so the crossing stands as a compile error. For the same reason `[1, 2] == [1.0, 2.0]` is refused (spike 0's table, `spike0-runB-summary.md` §4e).

### This is the ruled rule, not a wrong answer

- **AGENTS.md**, "A number literal reads as the type of the value it is written against" (the user, 2026-11-26):
  - It lists as still a compile error: two literals; two values; "a literal that is not exact there (`1.5` against an Integer)"; a Decimal literal.
  - It follows that `1.0` against an Integer value is read as `1`.
- **The ruling's own text**, option (b) of `docs/records/edition-plan-to-finish-stage-b-2026-11-25.md` §6b item 1 (ruled §7a row 4, `:1038`):
  - (b) is "a number literal written against a value of another number type reads as that type when it is exact there".
  - The things it says stay an error are "two columns, a column and a computed value, or a literal that is not exact".
  - A computed value against a literal is therefore inside the rule.
- **The 2026-11-27 family ruling** is quoted at `LiteCrossTypeRule.java:49-53`: "a written literal still reads as the other side's type where nothing is lost".
- **Pinned on main.** `NumberLiteralsTest.aLiteralReadsAsTheValuesType` ("... a whole Float against an Integer: the literal reads as the value's type"):
  - `|let a = 1; $a == 2.0;` compiles, with `2.0` read as Integer 2 (`NumberLiteralsTest.java:58-83`).
  - The probe is that case with a list.

**Which written rule could it break?** None as written. The one open reading: AGENTS.md says "a number literal". The code extends the rule to "a collection of number literals ... every element or none" (`NumberLiterals.java:35-36`, examples `in([0, 1])`). The probe is the first case seen where the collection is a whole side of `==` against a computed list. That extension is documented in the code but not in AGENTS.md. If the user wants it stated (or narrowed), it is a wording question for them. It is not a defect.

### B18 is a different case

B18 is in `step-6-closing-batch-2026-11-27.md:63`, recorded-not-built at `:159-160`. It is "two whole lists of a Number property, one held exact and one held as floats, answer false where single values are refused". That is about the planning-time refusal of a type only a column gives (`HeldKinds`). No literal is involved. The FOLLOW-UPS-ALL row 5d ("Related to B18 ..., which recorded it as false") conflates the two. Recommendation: withdraw 5d as a tier-1 wrong answer, or reword it as "the literal rule reaches a written list against a computed list (documented at `NumberLiterals.java:35-36`); confirm the wording with the user".

### Is the probe right that it answers true?

- The probe test is on the branch: `core/src/test/java/com/legend/exec/SpikeTableKindsProbeTest.java`, last query, added in 09e48338.
- It prints and asserts nothing, and its output is not committed.
- By reading, true is the answer the code computes on every database whose list comparison handles two Integer lists. The spike changed nothing on this path, so main and the spike answer alike.

---

## B. Spike 1's diff (`git diff 88ad08d1 ec935ee8`)

Files changed:
- `SideEqualities` +96 (`tablesByForms` spike:1250-1307, `formCells` spike:1311-1336)
- `RootComparison` +4/-3
- `VerdictSql` +8/-1
- a probe test
- `collect.py`
- a summary doc

### B.1 Is the refusal of two-kind columns the only behaviour change? No.

**Intended change.** A column whose two kinds are not equal and not both exact is refused (spike:1271-1275). Main tagged the column with its kind name and compared the tags, so it answered false at run time (`SideEqualities.java:1128-1134, 1057-1060`).

The other changes, found by reading. Each needs a measurement:

a. **Main's "no typed form" path is gone.**
   - On main, `grids` returned null where:
     - `typedGrid` failed, which happens for a column with no `typedClass`: a time of day, a class, a Variant, or an abstract Number/Date/Any that the wire does not decide (`:755-762`, `:1269-1286`);
     - or a date column whose cells are not DATE/TIMESTAMP.
   - `RootComparison.tables` then used `unplanned(...)` (`RootComparison.java:365`). For `==` that returns null (`:314-319`): the statement is lowered "as any expression is", the plain comparison. For `hasSameElements` it is a refusal.
   - On the spike, `RootComparison` no longer has that branch (spike `RootComparison.java:364-367`). `tablesByForms` throws `NotImplementedException` instead (spike:1266-1270, 1279-1281, 1321-1324).
   - So for `==` on lite's door, every such pair moves from the plain lowering's answer to a refusal. What the plain lowering answered there is not checkable by reading.

b. **Text-held dates are now answered.**
   - Main refused any date column held as text (`typedGrid`, `:1281-1284`): unjudged on the assert road, the plain fallback on `==`.
   - The spike compares them by `EqForm.dateForm` text forms whenever either side is `TEMPORAL_TEXT` (spike:1282-1292, 1319-1327; `EqForm.java:46-53`).
   - This is new behaviour, not a refusal. The SQLite precision result in claim 3 is one of its answers.
   - A date column held as a plain VARCHAR on one side and TIMESTAMP on the other is now compared raw. Main refused it.

c. **The exact-number carriage is gone.** `besideExact` (`:1192-1201`), `wideEnough` (`:904-906`) and `holdsEveryInteger` (`:1208-1210`) had three jobs:
   - (i) carry an Integer column beside a Decimal one as a Decimal wide enough, or as canonical text past scale 19;
   - (ii) carry a store-read Decimal printed as `DECIMAL_TEXT` (`LiteralSpelling.java:285-307`, the text "1.5D") beside a typed Decimal, or beside a whole number (the outside audit of 2026-11-27, MEDIUM 6, cited at `:1135-1137`).

   The spike passes Integer/Decimal (spike:1271) and compares the raw cells inside the row struct. In the portable form (`SameValuesForm.inOrder` `:83-110`, `anyOrder` `:112-139`) that is `IS NOT DISTINCT FROM` of a BIGINT against a DECIMAL, or of a "1.5D" text against a DECIMAL. Claim 3 names only the scale-19 text path. Case (ii) is the larger risk: a store-read Decimal table against a written Decimal table.

d. **An empty or Nil-typed column now refuses.**
   - `typedClass` keeps Nil (`:757-758`). A Nil column against an Integer column now refuses as "two kinds that are never equal".
   - Main tagged both, and two NULL cells were alike, so an all-NULL Integer column against a Nil column answered true.
   - A related case: `wireDecidedKinds` re-kinds a declared String column by its wire type (`AssertConditions.java:885-903`; `Type.wireDecided` includes STRING, `Type.java:741-744`). Two columns both declared String can now be refused if one side's wire is BIGINT. AGENTS.md's "a type only a column gives" names Number, Any and the abstract Date, not String.

e. **The assert road becomes UNJUDGED, not refused.**
   - On the spike, `VerdictSql.typedTables` catches `NotImplementedException` and returns null (spike `VerdictSql.java:108-115`).
   - `DatabaseJudge` turns null into `unjudged(...)` (`DatabaseJudge.java:132-136`).
   - On main the same body had a typed FAIL.
   - AGENTS.md ("An assert is the comparison it means ... refused when the body is compiled") calls for a refusal, not an unjudged verdict.

f. **The kind of error.** For literal tables both column types are known at compile time. AGENTS.md ("Different types never compare ... a compile error naming the fix") asks for a type-phase error. The spike raises a planning-time `NotImplementedException`, because `EqualityClasses.of` answers empty for a `RelationType` (`EqualityClasses.java:313`), so the type-checker never sees the pair. A build has to decide where this refusal lives.

**Where the refusal reaches.** `RootComparison` reaches `tablesByForms` only for lite's `==` (`Pure.AT_BOOLEAN_EQUAL`, `RootComparison.java:67-70`) and for `hasSameElements` (lite's own function at every door). legend-pure's and legend-engine's editions swap `==` for their as-written functions (`PureEditionRows.java:37-39`, `EngineEditionRows.java:40-42`, read at `Typer.java:408-410`). So the refusal hits lite's door, `hasSameElements` at every door, and the database judge's assert road.

### B.2 Does `tablesByForms` keep every rule `grids` had?

| Rule | Main (`grids`, `:1120-1180`) | Spike | Kept? |
|---|---|---|---|
| Order (in order / any order) | `SAME_IN_ORDER` or `SAME_IN_ANY_ORDER` over row structs, rows numbered by `SideOrdinal` through `tableSide` (`:1165-1168`, `:1245`). The unordered side is refused earlier (`RootComparison.java:357-359`) | The same instruction and the same `tableSide`/`rowNumber` (spike:1277-1304). `refuseUnordered` is untouched | **Yes** |
| Column names, number, order | `columnsDiffer` -> `BoolLit(false)` (`:1165`, `:1214-1218`) | `columnsDiffer` -> `BoolLit(false)` (spike:1262, 1301) since ec935ee8 | **Yes** (claim 2) |
| Number families within a column | Integer vs Decimal by value through `besideExact`; Integer vs Float tagged, so false | Integer vs Float refused (the intended change). Integer vs Decimal compared raw, with no carriage | **Partly** (B.1 c) |
| Decimal by value (S139), store-read text | Two Decimals as typed; `DECIMAL_TEXT` beside a typed Decimal carried as text | Not carried | **No** for `DECIMAL_TEXT` (B.1 c ii) |
| Dates by instant (S399) | Only DATE/TIMESTAMP cells, compared by the database; text-held refused | Held cells as before; text-held compared by `dateForm` text forms; day vs date-time refused | **Changed** (B.1 b). The SQLite result is claim 3 |
| Empty cells | Struct fields compared null-safe; struct never NULL (`:1005-1011`) | The same `structRows` and instruction | **Yes**, except Nil columns (B.1 d) |
| Duplicates under any order | `SAME_IN_ANY_ORDER` (signed counts in `SameValuesForm.anyOrder`) | The same | **Yes** |
| Failure record rows | Cells themselves (`rowStructs`) where a column was tagged or carried (`:1158-1164`, `:1177-1179`) | The compared form cells: a text-held date column's record shows the VARCHAR form | **Changed** for dated columns only |

### B.3 Is the column-name check on both roads?

Yes, at ec935ee8:
- The `==` road has its own check before the plan (`RootComparison.java:347-351`, unchanged).
- `tablesByForms` checks again (spike:1262, 1301). This covers `VerdictSql.typedTables` (spike `VerdictSql.java:111`).

On main, both roads already had it through `SideEqualities.tables` -> `grids(..., columnsDiffer(l, r), ...)` (`:1237-1239`). The bug in claim 2 existed only in 3b624f549e:
- it had no `columnsDiffer`;
- it called `tableSide(right, width)` with the left side's width.

`git diff 3b624f549e ec935ee8` shows both fixes.

### B.4 Debug output

Two `System.err.println` calls are left in:
- spike `SideEqualities.java:1253` (`"SPIKE1-TABLES: ..."`), on every table comparison;
- spike `VerdictSql.java:113` (`"SPIKE1-UNJUDGED: ..."`).

There are also SPIKE comments at spike `RootComparison.java:362-363` and spike `VerdictSql.java:108-109`.

---

## C. Can the corpus reach the new code?

By reading, the corpus lanes (`//spec:corpus_duckdb`, `corpus_h2`, MinimalCorpusTest) **cannot** reach `tablesByForms`:

1. **The assert road is never taken.** The corpus is judged by the host judge alone:
   - `CorpusOne.java:14-15` ("the corpus is judged by the host alone", L8 2026-12-02);
   - `CorpusVerdictTest.java:10-11` ("judged by the HOST alone since 2026-11-17").

   The database judge's `DatabaseJudge` -> `VerdictSql.typedTables` (`DatabaseJudge.java:129-131`) does not run. The host compares tables in Java (`HostJudgments.java:396`, `TdsCompare.grids`).

2. **The `==` road is never taken.**
   - The corpus runs at legend-engine's door (`MinimalCorpus.java:73-78`, `Harness.CORPUS` default).
   - There, `==` is typed as `Comparisons.asWrittenInPlace(...)` (`EngineEditionRows.java:40-42`; `Typer.java:408-410`), not `Pure.AT_BOOLEAN_EQUAL`.
   - So `RootComparison.plan` returns null at `RootComparison.java:68-70`.
   - `hasSameElements` is lite's own function (register S430) and does not occur in legend-engine's code.

3. **Two heavy tests are the exception.** `DoorParityCorpusTest` (`DoorParityCorpusTest.java:46-63`) and, by its javadoc, `LeanSqlCorpusTest` also plan every corpus body in the product's edition (`own = Compiler.queryResolved(...)`). A corpus body's `==` of two tables could reach `RootComparison` -> `tablesByForms` there, at planning only.
   - I searched the legend-engine relational sources in the local Bazel repository cache.
   - I am inferring that they are the pinned checkout `legend.engine.root` points to. I did not verify the pin.
   - In `.../core_relational`, assert comparisons of results go through CSV text (`planExecutionTestUtility.pure:111-114`, `sortCsv` strings) or `.rows.values` lists (`testQualifier.pure:167, :183`).
   - I found no TDS-against-TDS `assertEquals`/`==`. This search was not exhaustive.

**What proves reach in a narrow run** (look for the `SPIKE1-TABLES` marker on stderr):
- `RootComparisonTest` (core): two-table `==` at `:98-117`; `hasSameElements` of tables at `:277-285`; a table against a non-table at `:348`; `:408`; `:435`.
- `AssertBarTest` (test-runner): grid asserts at `:1385-1400`, among them `:1395` (names differ) and `:1396-1397` (Integer vs Float column).
- To confirm the corpus does not reach it: `DoorParityCorpusTest` filtered to one body (`-Ddoorparity.only=...`) with `grep SPIKE1-TABLES` on the log. If any line appears, name the body. If none appears, the zero is measured rather than inferred.

There is no corpus test to name that would prove reach. On the corpus lanes the expected and inferred count is zero.

---

## D. The "about 140 deletable lines"

At 88ad08d1, nothing outside these spans calls them on the spike (checked with `git grep` at both commits; `tables` and `grids` have no caller at ec935ee8). All are in `core/src/main/java/com/legend/lowering/SideEqualities.java`:

| Method | Span at 88ad08d1 | Other callers | Deletable with the spike |
|---|---|---|---|
| `grids` (with javadoc) | 1107-1180 (74) | `tables` only | yes |
| `besideExact` | 1188-1201 (14) | `grids` only | yes, unless the carriage must be rebuilt |
| `holdsEveryInteger` | 1203-1210 (8) | `besideExact` only | yes, as above |
| `wideEnough` | 901-906 (6) | `besideExact` only (1197, 1200) | yes, as above |
| `tables` | 1220-1240 (21) | `RootComparison:362` and `VerdictSql:108`, both replaced | yes |
| `typedGrid` | 1267-1286 (20) | `grids` only (1122) | yes |
| `Compared.alone`, its 5-arg form and `answerOnly()` | 54-55, 65-73 (~12) | built non-null only by `grids` (1173); read at `RootComparison.java:324` | yes (plus 1 line in `RootComparison`) |
| `typedCells`' `tagged` branch | 1057-1060 (4) and parameters | `grids` only passes `tagged`. `rowStructs` (1011) and `valueCells` (1104) pass null | yes, with a signature change |

These stay because others use them:
- `typedCells`: `rowStructs`, `valueCells` -> `VerdictSql:649-650`
- `rowStructs`: `VerdictSql:688-691`
- `kindText`: `:583`, `:730`
- `cellType`: `valueCells`, spike
- `columnsDiffer`, `tableSide`, `carriesCells`, `wholeNumber`: other callers

**Sum:** about 159 lines of code and javadoc, plus about 8 blank separators, so about 165.

**Condition:** if a build has to keep or rebuild the exact-number carriage (B.1 c), `besideExact`, `holdsEveryInteger` and `wideEnough` (28 lines) stay or come back in another form. That leaves about 130-135.

**Ledger** (`OneEqualityLedgerTest`'s 24 files, counted with `wc -l` at both commits): 13,857 -> **13,961 (+104)**, not +103 (SideEqualities +96, VerdictSql +7, RootComparison +1).
- Net after the deletions above, and after removing the spike's printlns, its try/catch and its SPIKE comments: about -60 to -75 if nothing is restored, about -35 to -45 if the carriage comes back.
- The spike's "about -40" sits at the conservative end.
- Either way it is far from the 12,556 finish line.

---

## What must be measured before a build

1. **Integer/Decimal and Decimal-text columns** on DuckDB, H2, SQLite, Postgres, MariaDB, main against the spike:
   - an Integer table column against a Decimal one, at scale ≤19 and >19;
   - a store-read Decimal table (`DECIMAL_TEXT` root) against a written Decimal table.

   (B.1 c; the outside audit's MEDIUM 5 and 6 cases.)
2. **Every pair main sent to the plain fallback** (`RootComparison.java:365` with `==`): columns of time of day, class, Variant, undecided Number/Any/Date, and text-held dates. Record main's answer beside the spike's refusal or its new form-based answer (B.1 a, b).
3. **Nil or all-NULL columns** against a typed column, and two declared-String columns one of whose wires is BIGINT (B.1 d).
4. **Claim 3 on both commits:** SQLite's two-precision date-time table, main's answer and the spike's. Main did not use the grid path for `TEMPORAL_TEXT`, so "moved or not" is unknown.
5. **The grid pin's per-line baseline diff** (`EqualityPositionsPinTest`), committed or attached, so that "moved by that cause only" can be read and not taken on trust (claim 1a).
6. **Reach:** the narrow runs in C with the `SPIKE1-TABLES` marker. One filtered `DoorParityCorpusTest` run confirms the corpus does not reach it.
7. **Design decisions before a build:**
   - Where the "two kinds never equal" refusal lives: the type-checker (`EqualityClasses.of` of a `RelationType`, `:313`) or the lowering.
   - Whether it is a compile-phase error.
   - That the assert road refuses rather than going UNJUDGED (B.1 e, f).
8. **Claim 5:** if the user wants it, a wording check that the literal rule covers a written list against a computed list. Correct the follow-up row 5d (it is not B18).

## Summary

- **Claim 5 is not a defect.** `[1,2]->filter(...) == [1.0, 2.0]` compiles and answers true because the ruled literal rule (2026-11-26, restated 2026-11-27) reads the written Float list as Integers. That rule is in `NumberLiterals.read`, reached through `Typer.java:453` -> `LiteCrossTypeRule.inQuery`. It is pinned for the single-value case by `NumberLiteralsTest` (`$a == 2.0` over an Integer). B18 is a different case: Number properties, no literal.
- **Spike 1 does what it says for its headline cause**, and its claim-2 fix is real. But "nothing else moved" does not hold as a statement about the code. Five more changes need measuring:
  1. main's plain fallback became refusals;
  2. text-held dates are now answered by forms;
  3. the Integer/Decimal and `DECIMAL_TEXT` carriage is gone;
  4. Nil and wire-retyped String columns now refuse;
  5. the assert road goes UNJUDGED instead of refusing.
- **The corpus cannot reach the new code by reading:** it is host-judged and uses legend-engine's `==`, except in the product-edition planning of the heavy parity tests.
- **The ledger moves +104**, not +103. The deletable figure (about 165, about 130 if the carriage stays) roughly supports "about 140".
- **Two debug printlns are left** in main code.
