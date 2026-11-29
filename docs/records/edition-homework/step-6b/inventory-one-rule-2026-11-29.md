# Inventory: where the equality rule is stated today

Read-only inventory of `/home/user/ll-grid` at commit `3e65aee3e` (branch `claude/one-equality-grid`).

**Line numbers.** Every `file:line` is the file as it stands at `3e65aee3e`. The worktree has one uncommitted
edit to `lowering/Lowerer.java` (`byForms` gained a `keysOf` parameter). It moves the worktree's lines after
`Lowerer.java:664` down by 1 to 4. All other listed files match the commit.

Paths are short: `lowering/X.java` means `/home/user/ll-grid/core/src/main/java/com/legend/lowering/X.java`, and
the same goes for `sql/dialect/`, `compiler/spec/`, `planner/`, `testplan/` and `builtin/`.

The carriers in column "carrier" are abbreviated:
- **CT**: compile time (the typer).
- **SV**: single values where they stand (one SQL value each).
- **PL**: a plain typed list (an SQL array of one scalar type).
- **ML**: a mixed list or a value typed when the query runs (`SqlExpr.TaggedList` or `SqlExpr.Tagged`).
- **FORM**: an object or container compared by its form (EqForm / EqSame / InstanceEquality / canon text).
- **ROWS**: rows bound for an assert (or a side's typed rows, `SideEqualities.boundOnce` / `SameValuesForm`).
- **CELLS**: a table's cells (`SideEqualities.grids` / `tables`).
- **PLAN**: lowering-time refusal or decision over the planned SQL types (HeldKinds, RootComparison).
- **DOOR**: a compatibility door's rule (AsWritten).
- **JUDGE**: the test planner's pre-decisions (DatabaseJudge).

---

## Deliverable 1: the facts table

### F1. Integer and Decimal are one family, equal by value

| where | carrier | how |
|---|---|---|
| `lowering/KindFamilies.java:23` `EXACT_TOGETHER` | ML | kind -> `"exact number"` when `MixedEncoding.exactNumber(kind)`, else `family(kind)`; `canEqual` is `of(a).equals(of(b))` (:35) |
| `lowering/MixedEncoding.java:454` `exactNumber(String)` | ML | family is `"Integer"` or `"Decimal"` |
| `lowering/MixedEncoding.java:102` `numberTypePlace` | ML | Integer, Decimal -> 0; Float -> 1; else -1 (also the sort-tie place) |
| `lowering/MixedEncoding.MixedElems.typePlace` `:85` | ML | `max(0, numberTypePlace)` (selection tie order) |
| `lowering/TaggedLists.java:63` `oneChannelPerFamily` | ML | an Integer and a Decimal channel are one family in two arrays, so the caller switches to element-by-element comparison (`sameList`) |
| `lowering/TaggedLists.java:105`, `:622`, `:662`, `:729`, `:774` | ML | each element/channel pair is skipped unless `families.canEqual(kind, kind)`; then the database's `=` of the two channel values |
| `lowering/Equalities.java:447` `heldApart` | SV | `KindFamilies.EXACT_TOGETHER.canEqual(left, right)` -> leave the comparison as written |
| `lowering/Equalities.java:530` `member` | SV/PL membership | the same `canEqual` check for `contains`/`in`/`indexOf` |
| `lowering/Equalities.java:224` `sameValues` | PL | two lists of exact numbers make their rows ride with `SAME_IN_ORDER` (their JSON texts are not their values) |
| `lowering/SideEqualities.java:1071` `exactNumber(Type)` | PL/ROWS/CELLS | INTEGER, DECIMAL, PrecisionDecimal |
| `lowering/SideEqualities.java:1027` `comparedAsValues` | PL | `exactNumber(left) && exactNumber(right)` -> the `SAME_IN_ORDER`/`SAME_IN_ANY_ORDER` instruction |
| `lowering/SideEqualities.java:1046` `heldInOneKind` | PL (Number-typed) | kinds under the upcasts, `EXACT_TOGETHER.canEqual` |
| `lowering/SideEqualities.java:1077` `oneValueKind` | ROWS | `a.equals(b)`, or both exact numbers |
| `lowering/SideEqualities.java:736` `kindKey` (+`EXACT` :745) | ROWS (VerdictSql) | the compared column key is shared by Integer and Decimal: `"Exact number"` |
| `lowering/SideEqualities.java:1101` `stated`, `:1088` `wideEnough`, `:1094` `fitted` | ROWS | the Integer is cast to a DECIMAL(min(38, max(p, 19+s)), s) that holds both |
| `lowering/SideEqualities.java:1409-1419` `grids` and `:1469` `besideExact` | CELLS | an Integer column beside a Decimal column: both carried as `wideEnough` Decimal, or as `DECIMAL_TEXT` when the scale is past 19 (`holdsEveryInteger` :1485) |
| `lowering/EqTagged.java:213` `numbersOfOneFamily` | PL (Number-typed) | TRUE/FALSE/null by `EXACT_TOGETHER.canEqual` over `kindOfElements` |
| `lowering/HeldKinds.java:120` `refuseAcrossKinds` | PLAN | `EXACT_TOGETHER.canEqual` -> pass |
| `compiler/spec/EqualityClasses.java:222` `exactNumber`, `:191-199` `differing`, `:230` `neverEqual` | CT | an Integer/Decimal pair is still a "crossing", named only when no other inner pair differs; `neverEqual` filters it out |
| `compiler/spec/LiteCrossTypeRule.java:53` `exact`, `:70` `exactNumber`, `:41`, `:103`, `:160` | CT | an exact/exact crossing returns the plain comparison. Exception: a written whole number that no Decimal holds stays a crossing (`:62-64`) |
| `compiler/spec/LiteCrossTypeRule.java:240` `place` | CT ordering | exact 0, Float 1 |
| `planner/RootComparison.java:92-93` | PLAN | Integer side against Decimal side: not "two known types" |
| `testplan/DatabaseJudge.java:285` `valuesOfOneRule`, `:307` `exactNumber` | JUDGE | two exact numbers are bound "as the types they are declared" |
| `lowering/TaggedLists.java:418` `numberTypeOrder`, `:442` `numberTypeOrderAt` | ML ordering | equal numbers of different types sort exact before Float |

### F2. A Float never equals an Integer or a Decimal

| where | carrier | how |
|---|---|---|
| `lowering/KindFamilies.java:23` | ML | `"Float"` is its own family. `EACH_TYPE` (:29) is the doors' version: all three number types apart |
| `lowering/TaggedLists.java:105-108` `sameWrittenLists` | ML (written) | a position whose kinds cannot be equal sets `differ`, so the answer is `BoolLit(false)` when `quiet`, else null (array compare) |
| `lowering/TaggedLists.java:757-760` `contains` | ML | no channel of the needle's family -> `BoolLit(false)` |
| `lowering/TaggedLists.java:653-670` `sameElement(Tagged, kind, ...)` | ML | arms only for candidates of the needle's family; `anyOf` of none is `false` (:709-718) |
| `lowering/Equalities.java:447-461` `heldApart` | SV (Any/Number/Date) | kinds the text names that cannot be equal produce `neverEqualButEvaluated` (:658, `COALESCE('l'||CAST(l) = 'r'||CAST(r), FALSE)`). A list side or both-optional sides produce `sameOnlyWhereBothEmpty` (:673) |
| `lowering/Equalities.java:525-537` `member` | SV/PL | kinds apart -> `neverAmongButEvaluated` (:692) |
| `lowering/HeldKinds.java:89-144` `refuseAcrossKinds` | PLAN | two numbers whose column kinds cannot be equal: refused (ModelException LOWER), unless a side is a literal that reads as the other family (`readsAs` :170) |
| `compiler/spec/EqualityClasses.java:184-214` `differing` / `:276` `of` | CT | INTEGER, FLOAT, DECIMAL are distinct classes, so a crossing is recorded |
| `compiler/spec/LiteCrossTypeRule.java:40-46` `inQuery` | CT | crossing -> `NumberLiterals.read` (literal rule) or the `TypedCrossTypeComparison` marker, which is refused later |
| `compiler/spec/LiteCrossTypeRule.java:176-198` `atTheCall` | CT (function bodies) | EQUALITY -> `TypedCBoolean(false)` if never empty and harmless, else `answeredNeverEqual`; MEMBERSHIP -> false; INDEX -> -1; ORDERING -> `byValueThenType` (:244) |
| `lowering/Lowerer.java:4094-4127` `runTimeComparison` | SV/PL | marker `neverEqual` -> `sameOnlyWhereBothEmpty` / `neverEqualButEvaluated` / `neverAmongButEvaluated` |
| `lowering/Lowerer.java:540-548` `sameElementsOfTwoValues` | PL (hasSameElements) | `numbersOfOneFamily == FALSE` -> `sameOnlyWhereBothEmpty(holdsNothing, holdsNothing)` |
| `lowering/SideEqualities.java:1407-1411` `grids` | CELLS | two columns whose `typedClass` differ and are not both exact: compared by kind tag (`CASE WHEN cell IS NULL THEN NULL ELSE 'Float' END`, :1358-1361) |
| `testplan/DatabaseJudge.java:224-225`, `:241-242`, `:699-701` | JUDGE | `twoTypes` / `apart` -> `VerdictQueries.sameOnlyWhereBothEmpty` |
| `lowering/SideEqualities.java:1077` `oneValueKind` | ROWS | Float against exact is not one value kind |

### F3. A Decimal is compared by its number, whatever its scale

| where | carrier | how |
|---|---|---|
| `lowering/MixedEncoding.java:444-451` `family` (javadoc) | ML | a Decimal's kind names no scale, so all scales are one family |
| `lowering/TaggedLists.java:63-75`, `:166-168` | ML | two scales give two channels of one family, so the lists are compared element by element, not array by array |
| `lowering/MixedEncoding.java:462` `channelsOf` | ML | every channel of the family (several where several scales) |
| `lowering/TaggedLists.java:771-777` `contains` (written list) | ML | every element of the family, whichever slot holds it, in one `IN` |
| `lowering/Equalities.java:214-224` `sameValues` | PL | two written lists of exact numbers make their rows ride, so a row-comparing database compares numbers, not JSON texts |
| `lowering/CanonicalRenderSql.java:1033` `byItsNumber` | FORM (key canon text) | a Decimal key is cast to DECIMAL(38,18) when scale <= 18 and whole digits <= 20; otherwise its own text |
| `lowering/CanonicalRenderSql.java:879`, `:983` | FORM | `literalCanon(byItsNumber(...))` |
| `lowering/EqSame.java:134` `leafClass` | FORM (typed leaves) | `Decimal d -> "Decimal"`; leaves compared by `NULL_SAFE_EQUAL` (:74), the database comparing |
| `lowering/SideEqualities.java:291-309` `asItsKind` | ROWS | a JSON-carried Decimal is read as DECIMAL(38,18) |
| `lowering/SideEqualities.java:328-375` `unprinted` | ROWS | a root printing a Decimal as `DECIMAL_TEXT` is replaced by the number itself |
| `lowering/SideEqualities.java:107-149` `heldAsItsKind` (`:120-122`) | ROWS | PrecisionDecimal held as `Decimal` or `HUGEINT` |
| `lowering/SideEqualities.java:1011` `oneCarrier` | ROWS (VerdictSql) | `DECIMAL_TEXT` against a typed value -> no typed member (the caller refuses) |
| `lowering/SideEqualities.java:1415-1419`, `:1469` | CELLS | two Decimal columns, one a `DECIMAL_TEXT`: both carried as text (`LiteralSpelling.decimalText`) |
| `sql/dialect/SameValuesForm.java:154-166` `refuseExactNumbersOfTwoScales` | render (MariaDb.java:2141, SQLite.java:1919) | two list operands of different stated scales: DialectCapability |
| `compiler/spec/NumberLiterals.java:227-238` `as`/`wider` | CT | a collection literal takes the widest scale |
| `compiler/spec/EqualityClasses.java:282`; `lowering/SideEqualities.java:917` `typedClass` | CT / ROWS | PrecisionDecimal -> DECIMAL |

### F4. A date-time is compared by its instant, whatever digits were written

| where | carrier | how |
|---|---|---|
| `lowering/MixedEncoding.java:449` `family` | ML | `DateTime(n)` -> `"DateTime"`. `kindOf` (:498-502) and `taggedList` (:214-217) still mint `DateTime(n)` kinds (comment :499-500 says ".000 is not none"); `family` erases the difference for comparison |
| `lowering/SideEqualities.java:977` `instantOfText` | SV/PL/ROWS | `CAST(CASE WHEN STRPOS(v,':')=0 AND LENGTH(v)>10 THEN v||':00' END ELSE v AS TIMESTAMP)` (JUDGE cast) |
| `lowering/SideEqualities.java:970` `instantOfHeld` | SV/PL/ROWS | `CAST(v AS TIMESTAMP)` (JUDGE) |
| `lowering/SideEqualities.java:991` `instantOfTextOrNone` | SV/PL | `CASE WHEN STRPOS(v,'T')>0 THEN instantOfText(v) END` (NULL otherwise) |
| `lowering/SideEqualities.java:927-965` `instants` | ROWS / PL rows | a TEMPORAL_TEXT/VARCHAR/TIMESTAMP column of a DateTime side -> `instantOfText`/`instantOfHeld`; a JSON carrier -> null |
| `lowering/Equalities.java:741-792` `asInstants` | SV/PL | 7 arms: text list against text list (both DateTime), one text against text list, text list against held list, two single texts, text against held list, via `textAgainstHeld` (:796) |
| `lowering/Equalities.java:716`, `:722`, `:729`, `:812`, `:820` | PL | `instantsOfTexts` / `instantsWhereWritten` / `instantsOfHeld` / `heldInstants` / `instantListOf`, each `LIST_TRANSFORM` via `InstanceEquality.equalValues` (:167) |
| `lowering/Equalities.java:551-577` `member` | SV/PL membership | the same text-against-held pairs for `contains`/`in`/`indexOf` |
| `lowering/Equalities.java:192` `heldAsItsDateKind` | PL (hasSameElements) | a DateTime list must be TIMESTAMP, a StrictDate list DATE, or null |
| `lowering/EqForm.java:60-67` `dateForm` | SV/PL (abstract Date) | TEMPORAL_TEXT -> `COALESCE(CAST(instantOfTextOrNone(v) AS VARCHAR), v)`; DATE/TIMESTAMP -> `CAST(v AS VARCHAR)` |
| `lowering/SideEqualities.java:690-713` `writtenDateValue` `"DateTime"` | ROWS (VerdictSql) | its own copy: `CAST(CASE WHEN STRPOS(text,':')=0 THEN text||':00' END ... AS TIMESTAMP)` (no `LENGTH>10` test) |
| `lowering/SideEqualities.java:724` `instant`, `:568-570` `kindsOf`, `:812-813` `kindedRows` | ROWS (VerdictSql) | a DateTime slot is compared as TIMESTAMP |
| `lowering/TaggedLists.java:80-83` (javadoc), `:113-114` | ML | the database's `=` of two TIMESTAMP channel values |
| `lowering/MixedEncoding.java:389-396` `rankedComparableOf` | ML ordering | a date-time's precision field is capped at HOUR, so date-times tie in ordering |
| `lowering/AsWritten.java:160-176` `builtToTheHourOrMinute` | DOOR | the opposite rule: a date built to the hour/minute is equal only to a literal of the same precision, compared by text |

### F5. A year or year-month equals no day and no date-time; two partials compare by precision and value

| where | carrier | how |
|---|---|---|
| `lowering/Equalities.java:355-388` `partialDates` | SV | precision from `Scalars.partialPrecision(EqForm.held(...))` (`Scalars.java:3300`: YEAR 1, MONTH 2, only `TypedCDate`). Equal precisions -> `EQUAL` of the texts. A computed partial on TEMPORAL_TEXT -> `EQUAL`. Otherwise a full-precision date or a non-date -> `BoolLit(false)` (no evaluation of sides). Any -> null |
| `lowering/Equalities.java:834` `isFullPrecisionDate` | SV | STRICT_DATE, DATE_TIME, DATE |
| `lowering/EqTagged.java:109-117` `apartByPrecision` | SV/PL membership | a written list whose every element is a date of another precision than the needle -> never a member |
| `lowering/EqTagged.java:129-148` `dayAgainstText` | SV | a held DATE against a text -> `EQUAL(CAST(day AS VARCHAR), text)`; a held TIMESTAMP against an abstract-Date text -> `COALESCE(EQUAL(ts, instantOfTextOrNone(text)), FALSE)` |
| `lowering/EqForm.java:60-67` `dateForm` | SV/PL | a year's text stays its text and so equals no instant text |
| `lowering/Equalities.java:722` `instantsWhereWritten` | PL | a year or day in a Date list reads as NULL beside held instants |
| `lowering/MixedEncoding.java:218-223` (`taggedList`), `:876` `partialComparable`, `:826` `dayNumberOrNull` | ML | kind `"Date"` on TEMPORAL_TEXT; ordering by `make_timestamp(split_part...)` |
| `lowering/MixedEncoding.java:504-510` `kindOf` | ML | a written partial is kind `"Date"`; a non-literal Date has no kind (callers refuse) |
| `lowering/SideEqualities.java:606` `DATE_KINDS`, `:648` `dateKindOfText`, `:657` `writtenKindIs`, `:690` `writtenDateValue` | ROWS (VerdictSql) | a Date text is classified Year / YearMonth / StrictDate / DateTime by `T`/space and dash count; Year as BIGINT, YearMonth as year*12+month |
| `lowering/HeldKinds.java:125-126` | PLAN | partial dates are not read ("kinds this rule does not read") |
| `testplan/DatabaseJudge.java:285-299` | JUDGE | `abstractDate` pairs are bound as declared |

### F6. A day never equals a date-time

| where | carrier | how |
|---|---|---|
| `compiler/spec/EqualityClasses.java:279` `of` | CT | STRICT_DATE and DATE_TIME are distinct classes, so a crossing is recorded and refused (`TypedCrossTypeComparison.refusal`) |
| `lowering/HeldKinds.java:124-143` | PLAN | `dayOrDateTime` (:162) kinds of two families over a column: refused (ModelException LOWER), for orderings too |
| `lowering/HeldKinds.java:97-109` -> `SideEqualities.refuseMixedDays` (`SideEqualities.java:1690`) | PLAN | a non-written side whose values hold both days and date-times: NotImplementedException |
| `lowering/MixedEncoding.java:449` | ML | `"StrictDate"` and `"DateTime"` are separate families |
| `lowering/Equalities.java:447` `heldApart` | SV (Any/Date) | separate families -> `neverEqualButEvaluated` |
| `lowering/EqTagged.java:141-145` `dayAgainstText` | SV | a TIMESTAMP against a day's text: `instantOfTextOrNone` is NULL, so false |
| `lowering/EqForm.java:60-67` | SV/PL (abstract Date) | a day's text `YYYY-MM-DD` against an instant's text never matches |
| `lowering/Equalities.java:834` / `:377-379` | SV | full-precision against a partial -> false |
| `lowering/SideEqualities.java:1557-1558` `typedGrid` | CELLS | a StrictDate column must be DATE and a DateTime column TIMESTAMP, or no typed form |
| `testplan/DatabaseJudge.java:221-225` | JUDGE | `twoTypes` -> both-empty only |

### F7. An enumeration's value never equals the String of its name

| where | carrier | how |
|---|---|---|
| `compiler/spec/EqualityClasses.java:283` `of` | CT | an EnumType is its own class, so enum vs String is a crossing and refused |
| `lowering/EqTagged.java:92-104` `anEnumAgainstAnotherType` -> `Equalities.java:274-276` | SV (under an author's upcast) | -> `neverEqualButEvaluated` |
| `lowering/InstanceEquality.java:246-259` `staticallyDisjoint` | SV | **two different enums -> disjoint; enum vs non-String -> disjoint; enum vs STRING -> NOT disjoint** (javadoc :222-225: "enum-vs-STRING equality IS the corpus's deliberate name-comparison convention and stays allowed"; same at `Lowerer.java:4695-4698`) |
| `lowering/MixedEncoding.java:124` `enumerationOf`, `:224-228`, `:378-385` | ML | the kind is the enumeration's path (not `"String"`), so a different family; the slot holds the NAME as VARCHAR |
| `lowering/EnumSourceValues.java:28-49` `decodeInvert` (called at `Equalities.java:341`, `AsWritten.java:113`) | SV | a String literal (not an enum value) against an enum decode chain compares the RAW source (engine parity) |
| `lowering/NullSemantics.java:104` `enumInvolved`; `Equalities.java:1009` | SV | an enum operand blocks the optional-parameter null-safe arm; `NullSemantics.java:122` gives `!=` the OR-expanded arms |
| `lowering/SideEqualities.java:137-139`, `:558-560`, `:913` | ROWS | enum held as VARCHAR; an enumeration slot in a tagged side -> no typed kinds |
| `testplan/DatabaseJudge.java:99-107` | JUDGE | enum against an untyped (Any) wire: framed by the one declared enumeration (compared by names) |
| `lowering/SideEqualities.java:1032-1033` `comparedAsValues` | PL | two lists of one EnumType -> the same-values instruction |

### F8. Two values of different types are never equal (run-time types: Any / Number / Date)

| where | carrier | how |
|---|---|---|
| `lowering/Equalities.java:425-462` `heldApart` | SV | skipped when `n.pos()==null` (lite-written). Both written, or a side `typedAtRunTime` (:613). Kinds via `MixedEncoding.kindThroughUpcasts` (:555). `!canEqual` -> false evaluated, unless a number literal `readsAs` the other family |
| `lowering/Equalities.java:512-538` `member` | membership | the same reading: `kindOfElements` (:583) vs `kindThroughUpcasts` |
| `lowering/MixedEncoding.java:524` `kindOfValue` | ML/PLAN | a column of an open type takes its SQL column's kind (`kindName` :603) |
| `lowering/HeldKinds.java:89-144` | PLAN | column-typed open sides of two never-equal kinds: refused (not answered false) |
| `lowering/EqTagged.java:152-179` `withItsKind` / `byItsKind` | ML | an upcast one value becomes a one-candidate `Tagged` with its kind |
| `lowering/Scalars.java:3730-3736` `containsTail` | membership | a one-candidate tagged needle is sought as that kind |
| `lowering/TaggedLists.java:653-658` `sameElement`, `:751-756` `contains`; `lowering/EqTagged.java:76-80` `sameAt` | ML | a kind null (only the run names it): NotImplementedException |
| `lowering/MixedEncoding.java:938-944` `kindMismatch` -> `Scalars.java:3796` `inEarly` | membership | a primitive needle against class elements (or the reverse) -> `BoolLit(false)` |
| `lowering/Scalars.java:3750-3752` `containsTail` | membership | `isClassish(elem) != isClassish(val)` -> `BoolLit(false)` |
| `lowering/InstanceEquality.java:260-262` `staticallyDisjoint` | SV | a class instance literal vs a primitive -> disjoint |
| `lowering/Equalities.java:380-385` `partialDates` | SV | a partial date vs a non-date, non-Any type -> `BoolLit(false)` |
| `compiler/spec/EqualityClasses.java:139-161` `heldCrossing`/`held`, `:238-251` `atRunTime`, `:255` `declaredOpen`, `:260` `filledAtTheCall` | CT | a comparison with an open side becomes a `TypedRunTimeComparison` |
| `compiler/spec/LiteCrossTypeRule.java:143-199` `atTheCall` | CT | answered by the types at the call (see F2) |
| `lowering/Lowerer.java:4094-4127` `runTimeComparison` | SV/PL | `neverEqual` markers become SQL that evaluates both sides |
| `planner/RootComparison.java:88-99` | PLAN root | two known types: `==` -> null (plain); `hasSameElements` -> NotImplementedException |
| `testplan/DatabaseJudge.java:221-235`, `:695-707` | JUDGE | `twoTypes` -> `VerdictQueries.sameOnlyWhereBothEmpty` |
| `lowering/EqForm.java:29-47` `held`/`neverFails`; `lowering/HeldKinds.java:151-154` `upcast` | SV | what a side is under an upcast |

### F9. A keyed-class object: the same run-time class, then its keys by value

| where | carrier | how |
|---|---|---|
| `lowering/InstanceEquality.java:104-163` `equality` | FORM (two [1] objects) | different static class FQNs -> `false` only on the identity lane, else null (:128-135). Keyed with Struct layouts -> `EqSame.sameByTypedLeaves`; else canon text `EQUAL(CAST(canon AS VARCHAR), ...)` |
| `lowering/EqSame.java:59-78` `sameByTypedLeaves`, `:96-128` `leaves`, `:132` `leafClass` | FORM | `__type` leaf, then each key leaf (nested keyed recursively), `AND` of `NULL_SAFE_EQUAL(CAST(leaf AS type))`. Null when a key is many, has no field, or the leaf class differs |
| `lowering/EqForm.java:188-242` `form` | FORM | a keyed object -> `CAST(CanonicalRenderSql.instanceEqualityCanon(...) AS VARCHAR)`; `NoForm` thrown when null |
| `lowering/CanonicalRenderSql.java:717-801` `instanceCanon`, `:710` `classItIs`, `:855` `taggedLeaf`, `:1049` `literalCanon` | FORM | JSON object `{_type: <__type or keys.classFqn>, key: literal spelling ...}`; Integer bare, Float with point, Decimal with D (`LiteralSpelling`), so kinds never collide; empty [0..1] key -> `'[]'` |
| `lowering/CanonicalRenderSql.java:918-964` `constructionCanon` | FORM | the stamped `__canon` of a constructed instance (the same tree, its own copy) |
| `lowering/Lowerer.java:673-683` `byForms` | FORM | two optional (not both [1]) keyed objects -> `EqSame.sameByForm` (`NULL_SAFE_EQUAL` of forms) |
| `lowering/EqSame.java:157-171` `sameObjectLists` | FORM | lists of objects: `EQUAL(COALESCE(forms,[]), COALESCE(forms,[]))` |
| `lowering/Lowerer.java:659-662` `comparedByMoreThanItsJson` | FORM | a keyed object in a JSON-carried list is compared by more than its JSON |
| `lowering/SideEqualities.java:506-537` `restrictedRows`/`restricted` | ROWS (record only) | restricted to class and keys for the failure's record; not for the verdict |
| `compiler/spec/EqualityClasses.java:210-212`, `:267` `related` | CT | two classes cross unless subtype-related or sharing a subclass |
| `compiler/spec/typed/VariantEquality.java:231` `refuseVariantKeys` (called at `InstanceEquality.java:86`, `EqForm.java:230`) | FORM | a key declared Variant is refused |

### F10. A keyless-class object: its identity

| where | carrier | how |
|---|---|---|
| `lowering/InstanceEquality.java:116-127` | FORM | `eq` = `EQUAL(trackedId(l), trackedId(r))` for every class, keyed or not, when both layouts have `__id`; else null |
| `lowering/InstanceEquality.java:136-142` | FORM | keyless `equal` without an identity field -> null (the caller refuses) |
| `lowering/EqForm.java:231-232` | FORM | `keys == null` -> `CanonicalRenderSql.trackedId(value)` |
| `lowering/EqSame.java:102-110` `leaves` | FORM | keyless -> `__type` and `__id` leaves (identity leaf behind `trackedId`, :88-90) |
| `lowering/CanonicalRenderSql.java:635-669` `identityCanon`, `identityText`, `trackedId`, `tracked` | FORM | `'<' id ' instanceOf ' type '>'`; a NULL id -> `ERROR(UNTRACKED)` (:671) |
| `lowering/Lowerer.java:4912-4924` | FORM | InstanceEquality returns null -> NotImplementedException |
| `lowering/Lowerer.java:654-661` (javadoc) | FORM | a keyless object in a JSON list is compared by its JSON, which carries its identity |

### F11. A Pair, a List, a map: by their elements (a map in any entry order)

| where | carrier | how |
|---|---|---|
| `lowering/EqForm.java:200-224` `form` | FORM | Pair -> `StructLit{first: form, second: form}`; List -> `forms` (`LIST_TRANSFORM`, :96-116); Map -> `LIST_SORT(LIST_ZIP(forms(MAP_KEYS), forms(MAP_VALUES)))` |
| `lowering/EqForm.java:120-125` `hasOwnForm` | FORM | object, map, or Pair/List holding one with a form; anything else is compared as held |
| `lowering/EqSame.java:268-275` `sameMaps`/`entries` (called at `Equalities.java:271`) | SV (two one-maps) | `SAME_IN_ANY_ORDER(LIST_ZIP(MAP_KEYS, MAP_VALUES), ...)`: a second statement of "a map in any entry order" (EqForm sorts the zip; this compares in any order) |
| `lowering/EqSame.java:37-46` `sameByForm` | FORM | `NULL_SAFE_EQUAL(form(s), form(s))` |
| `lowering/Lowerer.java:686-691` `byForms` | FORM | two containers of one multiplicity -> `sameByForm` |
| `lowering/EqSame.java:198-210` `sameElementsByForm`/`listOfForms` | FORM (hasSameElements) | `SAME_IN_ANY_ORDER` of form lists |
| `lowering/EqSame.java:216-264` `overForms` | FORM | `in`/`contains`/`indexOf`/`isDistinct`/`removeDuplicates`/`distinct` over forms |
| `compiler/spec/EqualityClasses.java:185-200` `differing` | CT | Pair/List/Map compared by the types inside |
| `lowering/CanonicalRenderSql.java:811-850` `mapCanon`/`sortedEntries`/`valueAtKey` | canon text (judge wraps; reached from equality not traced) | sorted entry texts |
| `planner/RootComparison.java:413` `whole`, `:242` `holdsAnObjectInAContainer` | PLAN | map = whole side; a container holding an object has no statement |
| `lowering/SideEqualities.java:108-110` `heldAsItsKind` | ROWS | a container is held as its value |

### F12. An empty side: two empties are equal; an empty side never equals a value

| where | carrier | how |
|---|---|---|
| `lowering/Equalities.java:51-68` `emptySidesAsPure` (+ `mayHoldNoValue` :75, `oneValue` :86) | SV | both may be empty -> `NULL_SAFE_EQUAL`; one may be empty, not positive -> `COALESCE(l = r, FALSE)`; applied only to a plain `EQUAL` of two args |
| `lowering/Lowerer.java:443-468` `written` | SV | apply `emptySidesAsPure` for the `Comparisons.EQUAL` family, except `EQUAL_AS_WRITTEN_IN_PLACE` inside a store. `verbatimEquality`/`legacyNullUnsafeEquals` -> `NullSemantics.verbatim` (plain `=`) |
| `lowering/Lowerer.java:365-423` `asCondition`/`countPositive`/`countPlaces` | SV | equalities reached by `&&`/`||` from a filter/join/if condition are marked positive (no guard) |
| `lowering/NullSemantics.java:151-178` `negate`, `:68-85` `notEqualNullArms`, `:122-143` `notEqualExpandedArms` | SV (`!`) | the guarded form -> `NULL_SAFE_NOT_EQUAL`; NullLit -> `IS NOT NULL`; two literals -> `<>`; `IN` -> `NOT(...) OR x IS NULL` |
| `lowering/Equalities.java:245-250` `guardedSides` | SV | recognises `COALESCE(EQUAL(a,b), FALSE)` |
| `lowering/Equalities.java:277-307` (written `[]` ladder), `:469` `writtenEmpty`, `:474` `nilList`, `:482` `holdsNothing` | SV/PL | `[] == []` -> TRUE; `x == []` -> tagged size / list length / `IS NULL`; a Nil-typed list -> `sameOnlyWhereBothEmpty` |
| `lowering/Equalities.java:673-687` `sameOnlyWhereBothEmpty`/`noneOrSome`/`isNone` | SV/PL | `CONCAT(CASE WHEN none THEN 'n' ELSE 'v' END, ...) = 'nn'` |
| `lowering/Equalities.java:986-1012` `nullArms` | SV | NullLit operand -> `NULL_SAFE_EQUAL`; two optional `Column`s -> `NULL_SAFE_EQUAL`; optional `PlanParam` (not enum) -> `NULL_SAFE_EQUAL`; else `EQUAL` |
| `lowering/Equalities.java:456-461` `heldApart` | SV | list or both-optional -> `sameOnlyWhereBothEmpty` |
| `lowering/Equalities.java:139-144` `asSameElements` | PL | a Nil-typed side -> `sameOnlyWhereBothEmpty` |
| `lowering/Equalities.java:236-237` `sameValues` | PL | `CollectionLanes.compacted` drops empty slots |
| `lowering/Scalars.java:2439-2455` `emptiness`/`noElements`/`bothEmpty` | SV/PL/ML | `size = 0` / `COALESCE(LIST_LENGTH,0) = 0` / `IS NULL`; `bothEmpty` = AND |
| `lowering/InstanceEquality.java:265-274` `disjointAnswer` | SV | false, or `Scalars.bothEmpty` when both may be empty |
| `lowering/Scalars.java:3802-3804` `inEarly`, `:3984` `inOfOptionalRule`, `:3755-3757` `containsTail`, `:3877-3879` `inTail` | membership | an empty list -> false; an empty needle -> false; `COALESCE(..., FALSE)` |
| `lowering/Lowerer.java:4101-4105`, `:4133-4147` `none`, `:4152` `withoutEmptySlots`, `:4163` `readWhereItStands` | SV/PL | a run-time marker with both sides maybe empty -> `sameOnlyWhereBothEmpty` |
| `compiler/spec/LiteCrossTypeRule.java:187-189`, `:229` `neverEmpty` | CT | constant `false` only when a side is never empty |
| `lowering/SideEqualities.java:245-248`, `:438` `whereNoList`, `:1000` `noRows`, `:472` `everyValueRead` | ROWS | one side vs a list: `CASE WHEN one IS NULL THEN list IS NULL ...`; emptiness by rows |
| `lowering/EqSame.java:160-170` `sameObjectLists` | FORM | `COALESCE(forms, CAST([] AS VARCHAR[]))` |
| `lowering/CanonicalRenderSql.java:777-792` | FORM (keys) | an empty key and a NULL key -> `[]` / `'[]'` |
| `lowering/TaggedLists.java:109-114` `sameWrittenLists`, `:174` `sameListByKinds`, `:196` `presentPositions`; `MixedEncoding.java:296` | ML | non-literals null-safe; channels `NOT IS_DISTINCT_FROM`; empty positions dropped |
| `lowering/AsWritten.java:95-102` | DOOR | its own `[]` ladder (no cast/Nil) |
| `lowering/NullSemantics.java:94-98` `verbatim` | SV | a mapping's own condition: `NULL_SAFE_EQUAL` -> `EQUAL` |
| `compiler/spec/typed/VariantEquality.java:253` `mayBeEmpty`; `testplan/DatabaseJudge.java:359` `atMostOne`; `lowering/NullSemantics.java:57` `isOptional` | various | multiplicity readings |

### F13. A String is compared exactly (case, trailing spaces)

**Not stated as a rule in any listed file.** Related references:
- `lowering/Equalities.java:214-218`: comment only. Two written String lists are compared as list values; "a database's comparison of two String COLUMNS follows its collation, its comparison of two lists does not".
- `lowering/SideEqualities.java:1065` `plainKind` includes STRING; `:1032` one kind compared as values.
- `lowering/TaggedLists.java:205-210`: a channel `"String"` VARCHAR.
- Outside the list: `sql/dialect/MariaDb.java:42-44` (session collation utf8mb4 binary, PAD SPACE, so `' ' = ''`). `BINARY_COLLATE` arms (`DuckDb.java:606`, `H2.java:682`, `SQLite.java:1706`) are for ordering. Not traced further.

### F14. Variant (JSON) values

| where | carrier | how |
|---|---|---|
| `compiler/spec/typed/VariantEquality.java:174-202` `between` | all | a nested Variant, a Variant vs Variant or Any, or a Variant among several kinds -> NotImplementedException (`PlatformTypes.VARIANT_EQUALITY_REFUSED`); a Variant vs other types alone -> DISJOINT; else COMPUTED |
| callers of `between` | | `Equalities.java:994` (nullArms, refusal), `InstanceEquality.java:242` (DISJOINT -> fold), `Scalars.java:3634` (containsHead), `:3790` (inEarly), `:3925` (indexOfNothing), `Lowerer.java:542`, `SideEqualities.java:1681` (`refuseIdentityOnly`), `testplan/JudgmentFacts.java:121-122` |
| `VariantEquality.java:245` `refuseAmong` | dedup family | called at `Scalars.java:1438` (distinct), `:1831` (removeDuplicatesBy), `:2057` (isDistinct), `:3545` (removeDuplicates) |
| `lowering/Equalities.java:887-893` `taggedEquality` | ML vs variant list | `EQUAL(asVariantList(la), b)`: the carrier's JSON equality |
| `lowering/Lowerer.java:554-566` | PL (hasSameElements) | `SAME_IN_ANY_ORDER` of two variant lists, or `asVariantList` + variant list |
| `lowering/Scalars.java:3742-3746` `containsTail`, `:3835-3846` `inTail` | membership | Any elements: `Membership(TO_VARIANT(needle), list)` / `TO_VARIANT` IN |
| `lowering/Equalities.java:393-397` `wired` -> `VariantShapes.alignLiteralToJson` | SV | a literal side joined to a variant-carried side |
| `lowering/Lowerer.java:627-652` `refuseVariantsHoldingAnObject` | FORM | a variant-carried written list holding an object or container under a comparing function -> NotImplementedException |
| `lowering/SideEqualities.java:124-126`, `:574-583`, `:610-635`, `:820-854` | ROWS | Variant held as JSON; JSON kinds String/Integer/Float/Boolean by `JSON_TYPE`; object or array -> `ERROR(JUDGED_TREE_NOT_TYPED)` |
| `testplan/DatabaseJudge.java:84`, `:242` (`JudgmentFacts.variantDisjoint`) | JUDGE | DISJOINT -> apart |

### F15. Two tables: column names, rows in order, cells by kind

| where | carrier | how |
|---|---|---|
| `lowering/SideEqualities.java:1491-1495` `columnsDiffer` | CELLS | different column counts or names in order |
| `planner/RootComparison.java:339-366` `tables` | PLAN root | `columnsDiffer` -> constant `BoolLit(negated)`; `refuseUnordered` (:378); else `SideEqualities.tables` |
| `lowering/SideEqualities.java:1508-1516` `tables` -> `:1397-1457` `grids` | CELLS | per column: `typedClass` equal -> cell; two kinds -> kind tag text; exact/exact -> `besideExact`; then `SAME_IN_ORDER` or `SAME_IN_ANY_ORDER` of `listed(structRows(cells))` with `ScalarSubquery(cteRows)` riding |
| `lowering/SideEqualities.java:1545-1563` `typedGrid`, `:911` `typedClass`, `:1348` `typedCells`, `:1577` `kindText` | CELLS | every column needs a typed class; date columns must be DATE/TIMESTAMP; `emptyIsNull` columns are refused |
| `planner/RootComparison.java:378-388` `refuseUnordered` | PLAN | ModelException TYPE |
| `testplan/DatabaseJudge.java:137-166` | JUDGE | a grid pair -> `VerdictSql.typedGridPair`; a one-column grid vs a list -> `gridColumnPair` (:367) |
| `sql/dialect/DuckDb.java:890-898` `lambda` | render | a sub-query (a table comparison) inside a list lambda -> DialectCapability |

### F16 (added). Ordering ties: exact before Float; mixed kinds ordered by group

| where | carrier | how |
|---|---|---|
| `lowering/MixedEncoding.java:345-403` `rankedComparableOf` | ML | rank struct `{g, n DOUBLE, d TIMESTAMP, s VARCHAR, p}`, groups numbers 0, dates 1, Boolean 2, String 3, enum 4 |
| `lowering/MixedEncoding.java:96` `TiePick`, `:63-81` `MixedElems.tagged(winner, pick)` | ML | which element a selection keeps on a tie |
| `lowering/TaggedLists.java:320` `Ties`, `:323-364` `sort`, `:418-472` | ML | `ROW_NUMBER` over comparable, type place, position |
| `lowering/TaggedLists.java:491-505` `refuseInexactRanks`, `:525` `exactInADouble` | ML | a Decimal or integer not exact as DOUBLE -> NotImplementedException |
| `compiler/spec/LiteCrossTypeRule.java:244-270` `byValueThenType` | CT | `<`/`<=` swapped by which side is exact |
| `lowering/AsWritten.java:186-275` | DOOR | the doors' tie rules (`LEAST_OF_A_FOLD`, etc.) |

### F17 (added). A number literal reads as the type it is written against

| where | carrier | how |
|---|---|---|
| `compiler/spec/NumberLiterals.java:53-106` `read`/`readWritten`, `:212-276` `as`/`literal` | CT | exact in the target type by BigDecimal round trip (FLOAT :248-252); an Integer literal is left as written except in an assert; a Decimal literal is never reread |
| `compiler/spec/NumberLiterals.java:134-176` `inExactArithmetic` | CT | a Float literal in Decimal arithmetic becomes a Decimal |
| `lowering/HeldKinds.java:170-183` `readsAs` | PLAN | its own copy: an Integer literal within 2^53 against a Float; a whole Float literal within 2^53 against an exact number; a Decimal never |
| uses of `readsAs` | | `Equalities.java:452-455` (heldApart), `:531-532` (member), `HeldKinds.java:139` |
| `lowering/Equalities.java:436` | SV | two written values in two types (a let's cast gone) are treated as typed at run time |

### F18 (added). `eq` is identity for objects; for values it is `==`'s rule without `==`'s post-steps

- `lowering/Scalars.java:107-108`: `AT_BOOLEAN_EQ` registered to `Equalities::equal`.
- `lowering/InstanceEquality.java:69-71`, `:116-127`: objects -> `__id` comparison.
- `lowering/Lowerer.java:448`, `:465`: `asSameValues` is applied only for `AT_BOOLEAN_EQUAL`, and `emptySidesAsPure` only for the `Comparisons.EQUAL` family, which does not hold `EQ` (`builtin/Comparisons.java:31-33`). **So `eq` gets neither post-step.**
- `lowering/Lowerer.java:673`, `:686` (`byForms`) are `AT_BOOLEAN_EQUAL` only, so `eq` over containers reaches `overForms`, which returns null.

### F19 (added). `==` of lists/tables is in order; an order the query does not define is refused

- `planner/RootComparison.java:105-107`, `:356-358`, `:378-388` (ModelException).
- `hasSameElements` is the any-order comparison: `RootComparison.java:66`, `SideEqualities.java:1442-1445`, `SameValuesForm.java:112-139` (signed `UNION ALL` grouped, `HAVING SUM <> 0`, count = 0), `DuckDb.java:617` -> `AnsiSqlRenderer.java:1425-1440` (`list_sort(l) IS NOT DISTINCT FROM list_sort(r)`), `EqTagged.java:185-207` `sameMixedInAnyOrder` (per-element counts).

### F20 (added). Only a comparison the query's author wrote is read by kind / refused

- `lowering/Equalities.java:426-428` (`heldApart`: `n.pos()==null` -> null), `:525` (`member`), `lowering/HeldKinds.java:90`.
- `compiler/spec/EqualityClasses.java:52-61` `notTheQuerys`: strips the position of a comparison in a function body.

---

## Deliverable 2: the dispatch table

### The common chain

**Before lowering (compile time):**
- `EqualityClasses.crossing`/`heldCrossing` (`compiler/spec/EqualityClasses.java:126`, `:144`) check the registry `COMPARISONS` (:70-101). It holds `==`, `eq`, `hasSameElements`, `in`, `contains` (only `CONTAINS__ANY_MANY__ANY_1`), `indexOf`, the orderings, `compare`, `max`/`min` of two, and the asserts. **It does not hold `removeDuplicates`, `distinct` or `isDistinct`.**
- `LiteCrossTypeRule.inQuery`/`inBody`/`inGenericBody`/`atTheCall` produce one of: the plain call, a rewritten literal, a `TypedCrossTypeComparison` marker, or a `TypedRunTimeComparison`.

**At the root of a body (planner):**
- `Lowerer.wholeAnswer` (`Lowerer.java:712`, called :900) handles a last statement that is `==`, `hasSameElements`, or `!` of one. It calls `WholeComparisons.asTheStatement`, which goes to `RootComparison.plan` (`planner/RootComparison.java:59`).
- At `3e65aee3e`, `plan` returns a statement only for TABLES (:85-87). Every other pair returns null (:101-103, :115) and is lowered as an expression, or is refused (`hasSameElements`, `unplanned` :313).

**Every expression** goes `Lowerer.scalar` (:4077, a bound-side lookup for asserts) -> `scalarInner` (:4197). The arms that touch comparisons, in order:
1. `:4217` `TypedCrossTypeComparison` -> **throw** `x.refusal()`: ModelException TYPE "`<op>` compares `<L>` with `<R>`: two values are equal only when they have the same type and the same value, so this comparison is a mistake ..." (`TypedCrossTypeComparison.java:51-55`).
2. `:4223` `TypedRunTimeComparison` -> `runTimeComparison` (:4094):
   - `neverEqual` -> `sameOnlyWhereBothEmpty` / `neverEqualButEvaluated` / `neverAmongButEvaluated`.
   - `fixedByTheCall` -> **throw** IllegalStateException "a comparison kept for its call (... ) reached the lowering unanswered ...".
   - else lower the inner comparison.
3. `scalarRelationalArms` `:4703`: the `Comparisons.EQUAL` or `Comparisons.EQ` family (doors included) when `InstanceEquality.staticallyDisjoint` -> `disjointAnswer` (`BoolLit(false)` or `Scalars.bothEmpty`).
4. `scalarValueTailArms`:
   - `:4885` hasSameElements;
   - `:4903` lite's `==` when `wholeSides(n)` gives a statement -> `ScalarSubquery(statement)`;
   - `:4911` `comparedByForms`;
   - `:4912` `InstanceEquality.claims`;
   - `:4936` the default `written(n, nativeArgs(n))`.

**`written`** (`Lowerer.java:443`) calls `Scalars.lower` (`Scalars.java:2356`):
- `doorsRule` (an edition `NamedRule`, :2361) may take over.
- `HeldKinds.refuseAcrossKinds` (:2368). It reads only lite's `==`, `eq`, `in`, `contains(Any[*],Any[1])` and the orderings (`HeldKinds.java:64-77`), and needs a definition and a pos. It may **throw**:
  - ModelException LOWER "`<op>` compares `<L>` with `<R>`, the types of the columns its two sides read: ..." (`TypedCrossTypeComparison.java:74-78`);
  - via `SideEqualities.refuseMixedDays`, NotImplementedException "values holding both days and date-times are not compared: ..." (`SideEqualities.java:1694`).
- The rule from `RULES`. `ORDERINGS` over a `Tagged` value read `comparables` (:2400).

After the rule, `written` applies:
- `NullSemantics.verbatim` (verbatim / null-unsafe mode);
- for `AT_BOOLEAN_EQUAL`: `Equalities.asSameValues` (:452);
- for a bound `contains`/`in`: `Equalities.amongRows` (:459);
- for the `Comparisons.EQUAL` family (unless legend-engine's in-place inside a store): `Equalities.emptySidesAsPure` (:465-467).

### `==` (lite: `Pure.AT_BOOLEAN_EQUAL`, rule `Equalities::equal`, `Scalars.java:107-108`)

| shape | branch (file:line) | ends in |
|---|---|---|
| two known types (marked at CT) | `Lowerer.java:4217` | **refused**: ModelException "... compares X with Y: two values are equal only when ..." |
| side typed open in a function body | `LiteCrossTypeRule.java:143-199` -> `Lowerer.java:4094` | `BoolLit(false)` / `neverEqualButEvaluated` / `sameOnlyWhereBothEmpty`; **refused** at the call when fixed by it: ModelException "`<op>` compares X with Y in `<function>`, between values whose types this call gives: ..." (`TypedCrossTypeComparison.java:62-66`) |
| a table at the body's root | `RootComparison.java:85`, `:339` | constant (columns differ); **refused** unordered: ModelException "== compares two tables in order, and its first side's order is not one lite can tell is fixed ..."; else `SideEqualities.tables` -> `SAME_IN_ORDER(list, list, rows, rows)` -> render (below) |
| a table inside an expression | `Lowerer.java:4903` -> `RootComparison.java:173-196` | the same statement as a `ScalarSubquery`; inside a list's function on DuckDB **refused**: DialectCapability "a value that needs a statement of its own (a comparison of two tables or of two maps, ...)" (`DuckDb.java:892`) |
| a Variant vs other types / two different enums / enum vs non-String / instance literal vs primitive | `Lowerer.java:4703` | `BoolLit(false)` or `Scalars.bothEmpty` |
| a Variant vs Variant, Any, or mixed | `Equalities.java:994` (`nullArms`) | **refused**: NotImplementedException "an equality between two whole Variants is not computed: ..." |
| a variant-carried written list holding an object/container | `Lowerer.java:627-650` | **refused**: NotImplementedException "`<fn>` over a list that holds an object or a container beside values of other types: no rule compares it yet ..." |
| two lists of objects upcast to Any | `Lowerer.java:665-668` -> `EqSame.java:157` | `EQUAL(COALESCE(forms,[]), COALESCE(forms,[]))` |
| two keyed objects, at least one optional, both one-at-most | `Lowerer.java:673-683` -> `EqSame.java:37` | `NULL_SAFE_EQUAL(form, form)`, form = canon text |
| two containers, one multiplicity | `Lowerer.java:686-691` -> `EqSame.java:37` | `NULL_SAFE_EQUAL(forms)` |
| an object key with no canon | `EqForm.java:238-240` throws `NoForm`, caught at `Lowerer.java:612-617` | falls through to the next arm |
| two [1] objects, or lists of objects | `Lowerer.java:4912` -> `InstanceEquality.java:77-102` | lists -> `sameObjectLists`. One each -> identity lane class mismatch `false`; typed leaves `AND(NULL_SAFE_EQUAL ...)`; canon `EQUAL(CAST AS VARCHAR)`. null -> **refused**: NotImplementedException "`<fn>` over objects of [...] that carry no identity here: they are compared by their keys or their identity, never as structs ..." (`Lowerer.java:4918-4922`) |
| two one-maps | `Equalities.java:271-273` | `SAME_IN_ANY_ORDER(LIST_ZIP(keys, values), ...)` |
| an enum under an upcast vs another type | `Equalities.java:274-276` | `neverEqualButEvaluated` |
| a Nil-typed list | `Equalities.java:287-292` | `sameOnlyWhereBothEmpty` |
| a written `[]` | `Equalities.java:293-307` | `TRUE` / tagged emptiness / `noElements` / `IS_NULL` |
| a mixed list or tagged value on a side | `Equalities.java:311-315` -> `:840-898` | `TaggedLists.sameElement` (OR of tag/`EQUAL` arms), `sameWrittenLists` (AND of `EQUAL`/`NULL_SAFE_EQUAL` or `false`), `sameListByKinds` (`NOT IS_DISTINCT_FROM` per channel), `sameList` (`LIST_FILTER` count), `sameListOfKind`, variant `EQUAL`. **Refused** (NotImplementedException): "a mixed list compared with a list whose elements' kind is not static and that is not on the variant carrier: not lowered" (:894); "a tagged value compared with a value of type ..., whose kind only its runtime value names: not lowered" (`TaggedLists.java:656`) |
| a list of abstract Dates | `Equalities.java:319-324` | `EQUAL(LIST_TRANSFORM(dateForm), ...)` |
| a partial date | `Equalities.java:325-331` | `EQUAL` or `BoolLit(false)` |
| a day vs a text | `EqTagged.java:129` | `EQUAL(CAST(day AS VARCHAR), text)` / `COALESCE(EQUAL(ts, instantOfTextOrNone), FALSE)` |
| a date-time text vs held, or lists of them | `Equalities.java:339` (`asInstants`) | the operands replaced by `CAST ... AS TIMESTAMP` forms |
| an enum decode chain vs a String literal | `Equalities.java:341-344` | `EQUAL(source, literal)` |
| one value vs a list | `Equalities.java:345` | `PureSql.asList` both |
| sides typed open (Any/Number/Date), kinds named, never equal | `Equalities.java:347` -> `:425` | `neverEqualButEvaluated` / `sameOnlyWhereBothEmpty` |
| two optional columns / a NullLit / an optional PlanParam | `Equalities.java:986-1012` | `NULL_SAFE_EQUAL` |
| anything else | `Equalities.java:1013` | `EQUAL` |
| (after the rule) two plain lists of `comparedAsValues` or `heldAsOneKind` kinds | `Lowerer.java:448-454` -> `Equalities.java:114-123`, `:199-240` | `SAME_IN_ORDER(l, r[, rowsL, rowsR])` |
| (after the rule) a plain `EQUAL` with empty sides | `Lowerer.java:465-467` -> `Equalities.java:51` | `NULL_SAFE_EQUAL` or `COALESCE(EQUAL, FALSE)` |
| a column-typed open side of two families | `Scalars.java:2368` -> `HeldKinds.java:142-143` | **refused**: ModelException LOWER "... the types of the columns its two sides read: ..." |

**Render:**
- `EQUAL` is the infix `=` (`AnsiSqlRenderer.java:63`, `:1174`; `DuckDb.java:571-572`).
- `NULL_SAFE_EQUAL` is `(a IS NOT DISTINCT FROM b)` (`AnsiSqlRenderer.java:1388-1389`, `:1443`, via `DuckDb.java:615`). MariaDB spells `<=>` (`MariaDb.java:1951`); ClickHouse a coalesce form (`ClickHouse.java:2013`).
- `SAME_IN_ORDER`:
  - DuckDB: `sameLists`, `(l IS NOT DISTINCT FROM r)` (`DuckDb.java:617`, `AnsiSqlRenderer.java:1425`).
  - H2/Postgres/SQLite/Snowflake/Trino/Databricks/BigQuery (`nullSafe`) and ClickHouse/MariaDB (`sameValues` directly): 2 args -> `(l = r)` (`AnsiSqlRenderer.java:1400-1403`); 4 args -> `SameValuesForm.boundOnce`/`inOrder` (`SameValuesForm.java:44`, `:83`).
  - A value column that is an array or map -> **refused**: DialectCapability "a comparison of lists or maps of values (a query's ==, an assert's) has no typed form on a database that carries them as JSON: refused" (`SameValuesForm.java:76-77`).
- MariaDB and SQLite also call `SameValuesForm.refuseExactNumbersOfTwoScales` (`MariaDb.java:2141`, `SQLite.java:1919`). It **refuses** with DialectCapability "a comparison of two lists of exact numbers written at two scales ...". Which call arm reaches it: not traced.

### `!=` / `not(equal)` (`Scalars.java:201-214`)

- Parsing `!=` as `not(equal(...))`: not traced (the parser is outside the list). `not`'s argument is the `==` above, lowered first.
- `NullSemantics.negate` (`NullSemantics.java:151`):
  - the guarded form (`Equalities.guardedSides`) -> `notEqualNullArms`: `NULL_SAFE_NOT_EQUAL`; `NOT_EQUAL` when both are SQL literals; `IS_NOT_NULL` against a NullLit. With an enum -> `notEqualExpandedArms`, `(<> OR IS NULL ...)`;
  - `EQUAL` -> the same;
  - a 2-arg `SAME_IN_ORDER` -> `notEqualNullArms`;
  - `NULL_SAFE_EQUAL` <-> `NULL_SAFE_NOT_EQUAL`;
  - `IN` -> `NOT(in) OR x IS NULL`;
  - anything else -> `NOT(x)`.
- At the root: `wholeAnswer` with `negated` (`Lowerer.java:718-721`), so `RootComparison.answer` holds `!same` (`RootComparison.java:324`).
- An equality under `!` is not a positive condition (`Lowerer.java:404-412`), so it gets the empty-side guard first.
- Render `NULL_SAFE_NOT_EQUAL`: `(a IS DISTINCT FROM b)` (`AnsiSqlRenderer.java:1391-1392`).
- `Lowerer.java:5461` also calls `NullSemantics.negate` (`twoValued`): context not traced.

### `eq` (`Pure.AT_BOOLEAN_EQ`)

- CT: as `==` (`EqualityClasses.java:73`).
- `Lowerer.java:4703` staticallyDisjoint (the EQ family is included).
- `InstanceEquality.claims` (`InstanceEquality.java:69-71`): two [1] objects -> `__id` `EQUAL`, or null -> **refused** (same message as `==`).
- `comparedByForms` -> `refuseVariantsHoldingAnObject` (the `isFamily AT_BOOLEAN_EQUAL` check at `Lowerer.java:629` is false for `eq`; the other names are not `eq`, so no refusal) -> `byForms` -> `overForms` returns null.
- `written` -> `HeldKinds` (eq included, `HeldKinds.java:67`) -> `Equalities.equal` (the whole ladder above). **No `asSameValues` and no `emptySidesAsPure`** (F18).

### `hasSameElements` (`Pure.AT_LEGEND_LITE_HAS_SAME_ELEMENTS`)

| shape | branch | ends in |
|---|---|---|
| two known types (CT) | `EqualityClasses.java:76`, `LiteCrossTypeRule` | marker -> **refused** at `Lowerer.java:4217` |
| a body's root | `RootComparison.java:59-116` | **refused** (NotImplementedException) with: "hasSameElements: a value drawn afresh where it is written (random, generateGuid) would be drawn once for each side" (:78); "hasSameElements: its sides hold X and Y, two types, which are never equal" (:98); "hasSameElements: a table against a side that is no table, or a table whose columns exist only when the query runs" (:343); "hasSameElements: a table whose plan's columns are not its declared ones" (:354); "hasSameElements: a column of its tables has no typed comparison" (:364). Tables -> `SideEqualities.tables` with `SAME_IN_ANY_ORDER`; anything else null -> the expression path |
| an expression | `Lowerer.java:4885` -> `sameElementsOfTwoValues` (:504) | see the rows below |
| a variant-carried list holding an object | `Lowerer.java:508` | **refused** (as for `==`) |
| containers / objects | `Lowerer.java:509-511` -> `sameElementsByForm` (:582) | `wholeSides` statement first (unless a container holds an object), else `EqSame.sameElementsByForm` -> `SAME_IN_ANY_ORDER(listOfForms, listOfForms)` |
| a relation side | `Lowerer.java:524-526` | null -> `wholeSides` (:4893) or **refused** |
| two single values | `Lowerer.java:527-531` -> `written` -> `Scalars.java:2036-2041` | `emptySidesAsPure(Equalities.equal(...))` |
| not compared-as-values (mixed, Variant, Number of two families) | `Lowerer.java:532-571` | `sameOnlyWhereBothEmpty`; `EqTagged.sameMixedInAnyOrder` (per-element `LIST_FILTER` counts); `SAME_IN_ANY_ORDER(variantList, variantList)`; `SAME_IN_ANY_ORDER(asVariantList, variantList)`; `sameMixedInAnyOrder(kind)`; or null |
| compared values / Nil / Number one-kind / abstract dates | `Lowerer.java:573-575` -> `Equalities.java:134-163` | Nil -> `sameOnlyWhereBothEmpty`; date forms -> `SAME_IN_ANY_ORDER(LIST_TRANSFORM...)`; `asInstants`; `oneValueAsItsList`; `heldAsItsDateKind` false -> null; `sameValues(SAME_IN_ANY_ORDER)` (rows always ride, :223) or null |
| still null | `Lowerer.java:4893-4896` | `wholeSides`, else **refused**: NotImplementedException "hasSameElements over values of the row or element it stands in: it compares two whole sides ..." (`Scalars.java:3993`) |
| many sides reaching the scalar rule | `Scalars.java:2042` | **refused** (same message) |

**Render `SAME_IN_ANY_ORDER`:**
- DuckDB: `(list_sort(l) IS NOT DISTINCT FROM list_sort(r))` (`AnsiSqlRenderer.java:1425-1440`).
- Other dialects:
  - 2 args -> **refused**: DialectCapability "hasSameElements over values of the row or element it stands in reached a dialect that compares two lists by their rows: ..." (`AnsiSqlRenderer.java:1408`);
  - 4 args -> `SameValuesForm.anyOrder` (`SameValuesForm.java:112`).

### `contains` (`Scalars.java:1935` -> `Scalars.contains` :3608)

1. CT: `EqualityClasses` holds only `CONTAINS__ANY_MANY__ANY_1` (:78).
2. Lowerer `comparedByForms` (`Lowerer.java:4911`):
   - `refuseVariantsHoldingAnObject` (`contains` is listed) may **refuse**;
   - `byForms` -> `EqSame.overForms` (`EqSame.java:222-235`): both sides `needsForms` and the sought value one -> `COALESCE(Membership(form, listOfForms), FALSE)`.
3. `written` -> `HeldKinds.refuseAcrossKinds` (the Any[*]/Any[1] overload only), which may **refuse** two families over columns, or mixed days.
4. `containsHead` (:3621):
   - Variant DISJOINT -> `BoolLit(false)` (:3634-3639); a Variant vs Variant -> **refused** inside `between`;
   - a collection callee boxes its list (`PureSql.asList`, :3640-3644);
   - a comparator over a tagged list -> `TaggedLists.containsBy` (`LIST_FILTER` length > 0);
   - a comparator over a plain list -> `LIST_LENGTH(LIST_FILTER(substituted)) > 0`;
   - a singleton literal needle is unwrapped;
   - a TDSNull-typed needle or the `'TDSNull'` literal -> `CollectionLanes.nullMembership`;
   - String `contains` -> `STRPOS > 0` with optional guards;
   - a mixed list -> `TaggedLists.containsElement` or `TaggedLists.contains`:
     - written and quiet -> `COALESCE(IN(needle, same-family elements...), FALSE)` or `EQUAL`;
     - else `COALESCE(LIST_LENGTH(LIST_FILTER(tag/channel arms)) > 0, FALSE)`;
     - no family -> `false`;
     - **refused** when the kind is null: "a mixed list's membership of a value of type ..., whose kind only its runtime value names: not lowered" (`TaggedLists.java:754`);
   - a tagged needle in a one-kind list -> `EqTagged.taggedAmong` (`LIST_FILTER` count > 0).
5. `Equalities.member` (:512): precision apart, or kinds apart -> `neverAmongButEvaluated`; abstract dates -> `CAST(forms AS VARCHAR[])` + `dateFormOf`; the instant pairs.
6. `containsTail` (:3727):
   - a one-candidate tagged needle -> its value;
   - Any elements -> `Membership(TO_VARIANT(needle), list)`;
   - `isClassish` mismatch -> `BoolLit(false)`;
   - else `COALESCE(Membership(needle, list), FALSE)`.
7. Post (`Lowerer.java:455-460`): bound sides -> `Equalities.amongRows`, so `Membership(needle, list, ScalarSubquery(rows))`.

**Render `Membership`:**
- DuckDB: `list_contains(list, needle)` (`DuckDb.java:836-838`).
- A `PlanParam` list: `needle = ANY(?)` (`AnsiSqlRenderer.java:1090-1091`, `:2433`).
- The base: **refused** DialectCapability "collection membership reached a dialect without a list encoding [...]" (`AnsiSqlRenderer.java:1110`).
- Other dialects' membership: not traced.

### `in` (`Scalars.java:2271-2273` -> `Scalars.in` :3762; the `Any[0..1]` overload wrapped by `inOfOptionalRule` :3984: an empty needle -> false, else `COALESCE(..., FALSE)`)

1. CT `EqualityClasses.java:77`. Lowerer: `comparedByForms` -> `overForms` (as `contains`, sides swapped, `EqSame.java:224-225`). `HeldKinds` includes `AT_COLLECTION_IN`.
2. `inEarly` (:3787): Variant DISJOINT -> false; `MixedEncoding.kindMismatch` -> false; a NullLit list -> false.
3. `inSought` (:3809): `CastPolicy.comparisonWireOperand`.
4. `inMixed` (:3814): a tagged list or a one-candidate value -> `TaggedLists.containsElement` / `contains` (may **refuse**, as above); a tagged sought value in a one-kind list -> `EqTagged.taggedAmong`.
5. `Equalities.member`: never -> `neverAmongButEvaluated`; changed operands -> `COALESCE(Membership or EQUAL, FALSE)` (:3776-3781).
6. `inTail` (:3832):
   - an Any collection that is not plain literals -> `TO_VARIANT(needle)`;
   - relation-valued -> `COALESCE(Membership, FALSE)`;
   - a collection-valued expression -> `COALESCE(Membership, FALSE)`;
   - else `COALESCE(IN(needle, elements...), FALSE)`.
7. Render `IN`: `x IN (...)` (`AnsiSqlRenderer.java:1374`).
8. Not negated here: `not(in)` -> `NullSemantics.negate` IN arm.

### `indexOf` (`Scalars.java:1324` -> `Scalars.indexOf` :3885)

- `indexOfAList` false (:3915) -> `indexOfText`: `STRPOS - 1`, or the 3-arg suffix search (:3946).
- `indexOfNothing` (Variant DISJOINT) -> `IntLit(-1)` (:3889-3891). A Variant vs Variant is **refused** inside `between`.
- A mixed list, with a tagged needle or a known kind -> `EqTagged.indexOf`: `LIST_POSITION(positions, first(LIST_FILTER(sameAt))) - 1`. `sameAt`'s refusal "the place in a mixed list of a value of type ... not lowered" (`EqTagged.java:78`) is not reachable from this guard (the kind is known); other callers of `sameAt` not traced.
- A tagged needle in a one-kind list -> `EqTagged.taggedPlaceIn` (`RANGE_FN`/`LIST_FILTER`, -1).
- `member.never` -> `CASE WHEN never THEN 0 ELSE -1 END` (:3905-3908).
- else `positionIn`: `COALESCE(LIST_POSITION(list, needle), 0) - 1` (:3937).
- Objects/containers: `overForms` -> `COALESCE(LIST_POSITION(forms, form), 0) - 1` (`EqSame.java:231-233`).
- `HeldKinds` does not read `indexOf`; CT does (`EqualityClasses.java:80`, INDEX).

### `removeDuplicates` (`Scalars.java:1402` -> `removeDuplicatesRule(EXACT_TOGETHER)` :3534)

- Objects/containers first: `overForms` -> `LIST_FILTER(values, (e, i) -> LIST_POSITION(forms, form(e)) = i)` (`EqSame.java:236-263`).
- A to-one value -> `[x]`.
- Equality comparator or none -> `VariantEquality.refuseAmong`, which may **refuse**.
- A mixed list -> `TaggedLists.dedup` (`Dedup.keptDedup` with `sameElement(tl, p, q, families)`) or a comparator dedup.
- A plain list with no comparator -> `ListEncodings.orderedDedup` (not on the list; its SQL not traced).
- A custom comparator -> `Dedup.keptDedup` (`LIST_REDUCE` of the kept list). A malformed comparator -> **throw** IllegalStateException "removeDuplicates comparator must be a 2-parameter function".
- Neither CT nor HeldKinds reads it.

### `distinct` (`Scalars.java:1428-1440`, `DISTINCT__T_MANY`)

- To-one -> `[x]`.
- `refuseAmong`.
- `ListEncodings.orderedDedup(args.get(0))`. **There is no mixed-list branch here, unlike `removeDuplicates`.** What `orderedDedup` does with a `TaggedList` argument: not traced.
- Objects/containers -> `overForms` (dedup arm).

### `isDistinct` (`Scalars.java:2051-2065`, `IS_DISTINCT__T_MANY`)

- To-one -> `TRUE`.
- `refuseAmong`.
- A mixed list -> `EqTagged.isDistinct` (`TaggedLists.size(dedup) = size`).
- else `ALL_DISTINCT(asList)`. DuckDB renders `coalesce(len(list_distinct(x)) = len(x), TRUE)` (`DuckDb.java:1073-1076`); the base **refuses** with DialectCapability "collection isDistinct reached a dialect without a list encoding" (`AnsiSqlRenderer.java:1693`).
- Objects/containers -> `overForms`: `EQUAL(COALESCE(LIST_LENGTH(LIST_DISTINCT(forms)),0), COALESCE(LIST_LENGTH(forms),0))` (`EqSame.java:247-252`). DuckDB `LIST_DISTINCT` -> `list_distinct` (`DuckDb.java:1094`).
- Separate: `isDistinctFrom` -> `IS_DISTINCT_FROM` (`Scalars.java:2047-2050`).

### The doors' functions (`lowering/AsWritten.java`)

`register` (:50) builds a rule per door function from `Comparisons.doors()`, and skips `TDS_CONTAINS` and `IN_RELATION`.

| door function | rule | lite steps it calls | lite steps it leaves out |
|---|---|---|---|
| `equalAsWritten`, `equalAsWrittenInPlace`, `eqAsWritten` | `equal` (:84) | `builtToTheHourOrMinute` (door-only, :160); its own `[]` ladder (:95-102, `Scalars.emptiness`); `Equalities.taggedEquality(EACH_TYPE)`; `Equalities.partialDates`; `Equalities.textAgainstHeld` (not `asInstants`); `Equalities.wired`; `EnumSourceValues.decodeInvert`; `Equalities.oneValueAsItsList`; `Equalities.nullArms` | `oneMap`/`sameMaps`; `anEnumAgainstAnotherType`; `writtenEmpty` via a cast; `nilList`; `datesByTheirForms`; `dayAgainstText`; `asInstants`; `heldApart` |
| orderings | `Scalars.ruleOf(lites)` (:58-62) | lite's own ordering rule | |
| `containsAsWritten` (+InPlace) | `contains` (:119) | `Scalars.containsHead(EACH_TYPE)` + `containsTail` | `Equalities.member` |
| `inAsWritten` (+InPlace; optional wrapped `inOfOptionalRule`) | `in` (:125) | `inEarly`, `inSought`, `inMixed(EACH_TYPE)`, `inTail` | `member` |
| `indexOfAsWritten` | `indexOf` (:136) | `indexOfAList`/`indexOfText`, `indexOfNothing`, `positionIn(indexOfsList)` | the mixed-list `EqTagged.indexOf`/`taggedPlaceIn`, `member` |
| `removeDuplicatesAsWritten` | `Scalars.removeDuplicatesRule(EACH_TYPE)` (:71) | | |
| (not comparisons) | `sortTies` (:200), `extreme` (:216), `extremeOfTwoInTheDatabasesType` (:240) | | |

Door functions also reach these Lowerer arms, because they key on `Comparisons.name(...)` or on the families:
- `staticallyDisjoint` (`Lowerer.java:4703-4705`, `Comparisons.EQUAL`/`EQ`);
- `InstanceEquality.claims` (`InstanceEquality.java:59`, `Comparisons.name`);
- `EqSame.overForms` (`EqSame.java:220`);
- `refuseVariantsHoldingAnObject`'s names (`Lowerer.java:628-633`);
- `emptySidesAsPure` (`Lowerer.java:465-467`).

They skip `HeldKinds` (lite's ids only), `asSameValues` and `wholeSides` (`AT_BOOLEAN_EQUAL` only). Whether doors reach `overForms`/`claims` in practice (`instanceKeysOf` set): not traced.

### The judge's pre-decisions (`testplan/DatabaseJudge.java`)

| decision | line | rule read |
|---|---|---|
| kind gate | :83-90 | kinds differ, non-primitive, no Nil/Any/grids/variant-disjoint -> `unjudged("kind-gate: non-primitive")` |
| enum framing | :99-107 | Any vs Enum -> frame by the enum |
| grids | :137-166 | `VerdictSql.typedGridPair` or `gridColumnPair`; else `unjudged(...)` |
| objects / containers | :187-203 | `EqForm.anObject` both, or `aContainer` both -> `theProductsComparison` (SAME_ELEMENTS / EQ / EQUALS) |
| `twoTypes` | :224-225 | `(plainValue or abstractDate)` both, not `valuesOfOneRule`, types unequal |
| `plainValue` | :302 (+`plainValues` :265) | Integer, Decimal, Float, String, Boolean, StrictDate, DateTime, an enum, PrecisionDecimal |
| `valuesOfOneRule` | :285 | the same enum; both exact numbers; dates with one abstract |
| `oneFamily` / `apart` | :241-242 | `EqTagged.numbersOfOneFamily`; `variantDisjoint` |
| `kinded` | :243-244 | a plan column `SqlType.Tagged` and not apart |
| `documents` | :246-250 | the same keyed class FQN, both VARCHAR, not Any, not a PackageableElement |
| membership `twoTypes` | :699-701 | the same reading over coll/value |

Each of these ends in `theProductsComparison` (:317) or `theProductsMembership` (:718). Both go through `VerdictQueries.sameOnlyWhereBothEmpty`, `sameElements`, `sameSides` or `containsOf`, then `SideEqualities.boundOnce`, then `SidePlanner.overSides`, then `Lowerer.overSides` (`Lowerer.java:4035`).

### The registries of comparing functions (several)

- `builtin/Comparisons.java:31-59`: the families `EQUAL`, `EQ`, `LESS_THAN`, `LESS_THAN_EQUAL`, `GREATER_THAN`, `GREATER_THAN_EQUAL`, `CONTAINS`, `IN`, `TDS_CONTAINS`, `IN_RELATION`, `INDEX_OF`, `REMOVE_DUPLICATES`. Also the maps `LITES`, `AS_WRITTEN`, `IN_PLACE` (:72-112), `emptySideByPlace` (:158) and `equalityOf` (:191).
- `compiler/spec/EqualityClasses.java:70-101` `COMPARISONS`.
- `lowering/HeldKinds.java:64-77` `READ`.
- `lowering/EqSame.java:24-34`: name constants.
- `lowering/InstanceEquality.java:54` `EQUAL` name.
- `lowering/Lowerer.java:629-633`: the inline list.
- `lowering/Dedup.java:28-30`: the `removeDuplicates` name.
- `lowering/Scalars.java:2400` `ORDERINGS`.

---

## Deliverable 3: duplicates (helpers doing the same job in more than one copy)

| job | copies |
|---|---|
| "is an exact number" (Type) | `SideEqualities.java:1071` (INTEGER, DECIMAL, PrecisionDecimal); `DatabaseJudge.java:307` (same); `EqualityClasses.java:222` (INTEGER, DECIMAL only); `LiteCrossTypeRule.java:70` (INTEGER, DECIMAL only) |
| "is an exact number" (kind String) | `MixedEncoding.java:454`; inline in `KindFamilies.java:24` |
| number family place | `MixedEncoding.java:102` `numberTypePlace`; `MixedEncoding.MixedElems.typePlace` :85; `LiteCrossTypeRule.java:240` `place` |
| "is a number type" | `SideEqualities.java:1058` `number` (+NUMBER); `NumberLiterals.java:191` `number` (no NUMBER, no PrecisionDecimal) |
| "is a date" | `Equalities.java:171` `aDate(Type)`; `DatabaseJudge.java:296` `aDate(Type)`; `EqTagged.java:120` `aDate(TypedSpec)`; `Equalities.java:834` `isFullPrecisionDate` (the same set as `aDate`); `HeldKinds.java:162` `dayOrDateTime(String)` |
| "typed open / only at run time" | `Equalities.java:613` `typedAtRunTime`; `HeldKinds.java:156` `open`; `EqualityClasses.java:255` `declaredOpen`; `EqualityClasses.java:260` `filledAtTheCall` (+TypeVar); inline in `MixedEncoding.java:530-531` and `:561-562`; the negation in `RootComparison.java:391` `known` |
| what a side is under an upcast | `EqForm.java:29` `held` (TypedSpec); `EqualityClasses.java:149` `held` (Type, also through `valuesOf`); `MixedEncoding.java:535-539` (`kindOfValue` cast arm) and `:574-576` (`kindThroughUpcasts`); `HeldKinds.java:151` `upcast` |
| value type of a side (one-column relation -> its column) | `Equalities.java:929` `valueType`; `RootComparison.java:296` `valueType` (identical) |
| "is a written literal" (TypedSpec) | `Equalities.java:618` `literal`; `NumberLiterals.java:197`/`:204` `written`/`literal` (numbers only); `RootComparison.java:416` `written` (+enum); `CastPolicy.java:291` `literalish`; `AsWritten.java:272` `writtenNumber`; `LiteCrossTypeRule.java:207` `harmless` (a superset) |
| "is an SQL literal" (SqlExpr) | `NullSemantics.java:180` `isSqlLiteral`; `TaggedLists.java:130` `neverNull` (+casts/groups/negation); `MixedEncoding.java:324` `isNumericLiteral`; `TaggedLists.java:508` `literalUnder` |
| literal exact in the other number family | `NumberLiterals.java:242-276` `literal(..., target)` (BigDecimal round trip); `HeldKinds.java:170-183` `readsAs` (a 2^53 bound) |
| exact as a double | `TaggedLists.java:525` `exactInADouble`; `NumberLiterals.java:249-251` (inline) |
| "is a plain kind / plain value" | `SideEqualities.java:1064` `plainKind`; `DatabaseJudge.java:265` `plainValues` and `:302` `plainValue`; `SideEqualities.java:911` `typedClass`; `SideEqualities.java:107` `heldAsItsKind`; `Equalities.java:918` `plainList` (SQL); `Equalities.java:86` `oneValue` (SQL) |
| Pure type -> tagged kind name | `MixedEncoding.java:474` `kindOf` (TypedSpec); `MixedEncoding.java:603` `kindName` (Primitive); the inline chain in `MixedEncoding.java:191-231` (`taggedList`); `MixedEncoding.java:627` `columnChannel` (kind+slot); `EqSame.java:132` `leafClass` (SQL type -> kind); `EqTagged.java:225` `oneKindOf`; inline in `Equalities.java:874-882` |
| one kind of a written list | `MixedEncoding.java:583` `kindOfElements`; `EqTagged.java:225` `oneKindOf`; `Equalities.java:874-882` (inline in `taggedEquality`) |
| numbers of one family (Number-typed sides) | `EqTagged.java:213` `numbersOfOneFamily`; `SideEqualities.java:1046` `heldInOneKind` (same reading, Boolean); inline in `Equalities.java:445-455` and `:526-532` |
| SQL type of an expr | `EqForm.java:89` `stated`; `MixedEncoding.java:705` `typeOf` (identical); `Equalities.java:829` `carriedAs`, `:941` `aList`, `:705` `listOf`, `:936` `unstated` |
| struct field type by name | `SideEqualities.java:539` `fieldType`; inline `EqForm.java:204-206`; inline `CanonicalRenderSql.java:762-765` |
| layout has `__id` | `InstanceEquality.java:174` `hasIdentityField`; `CanonicalRenderSql.java:639-640` (inline); `EqSame.java:104` (via `fieldType`) |
| "is a user class / object" | `InstanceEquality.java:292` `userClass`; `EqForm.java:146` `anObject`; `InstanceEquality.java:199` `classInstanceFqn`; `Scalars.java:3265` `isClassish`; `MixedEncoding.java:938` `kindMismatch` (over `isClassish`) |
| many / at most one / optional | `Stamps.isMany`/`toOne`/`exactlyOne`; `Scalars.isToOne`; `Scalars.java:2457` `listValued`; `InstanceEquality.java:179` `isMany`; `DatabaseJudge.java:359` `atMostOne`; `NullSemantics.java:57` `isOptional`; `Equalities.java:75` `mayHoldNoValue`; `VariantEquality.java:253` `mayBeEmpty`; `LiteCrossTypeRule.java:229` `neverEmpty`; inline `Lowerer.java:4101-4102`; `EqForm.java:254` `oneMap` (multiplicity part) |
| emptiness of a side | `Scalars.java:2439` `emptiness`; `Scalars.java:2447` `noElements`; `Equalities.java:482` `holdsNothing`; `Equalities.java:685` `isNone`; `Lowerer.java:4133` `none`; `Scalars.java:2453` `bothEmpty` (AND) vs `Equalities.java:673` `sameOnlyWhereBothEmpty` (CONCAT='nn') |
| the written empty list | `Equalities.java:469` `writtenEmpty` (through a cast); `AsWritten.java:95-96` (inline, no cast) |
| date-time text -> instant | `SideEqualities.java:977` `instantOfText` (`STRPOS(':')=0 AND LENGTH>10`); `SideEqualities.java:707-711` `writtenDateValue("DateTime")` (`STRPOS(':')=0` only) |
| partial-date precision | `Scalars.java:3300` `partialPrecision` (literals); `MixedEncoding.java:876` `partialComparable` and `:826` `dayNumberOrNull` (`Scalars.datePrecision`); `SideEqualities.java:657` `writtenKindIs` (from the text at run time) |
| map in any entry order | `EqForm.java:215-224` (`LIST_SORT(LIST_ZIP(forms...))`); `EqSame.java:268-275` `sameMaps` (`SAME_IN_ANY_ORDER(LIST_ZIP(...))`); `CanonicalRenderSql.java:811`/`:841` (sorted entry texts) |
| keyed object compared | `EqSame.java:59` `sameByTypedLeaves`; `CanonicalRenderSql.java:717` `instanceCanon` (text, via `EqForm.form` and `InstanceEquality.equality`); `CanonicalRenderSql.java:918` `constructionCanon` |
| Decimal to one scale | `CanonicalRenderSql.java:1033` `byItsNumber` (DECIMAL(38,18)); `SideEqualities.java:296` (DECIMAL(38,18) in `asItsKind`); `SideEqualities.java:1088` `wideEnough` |
| "kinds can never be equal -> false, sides evaluated" | `Equalities.java:658` `neverEqualButEvaluated`; `Equalities.java:692` `neverAmongButEvaluated`; `AsWritten.java:175` (calls the first) |
| element/channel equality in a mixed list | `TaggedLists.java:622` `sameElement(tl, p, q)`; `TaggedLists.java:653` `sameElement(Tagged, kind, ...)`; `TaggedLists.java:723` `sameElement(Tagged, Tagged)`; `EqTagged.java:72` `sameAt` (per-channel tag+value like `TaggedLists.java:784-790`); `TaggedLists.java:751` `contains` (written arm :771-782 and lambda arm :784-800) |
| OR-of-arms then COALESCE false | `TaggedLists.java:709` `anyOf`; inline `EqTagged.java:81-87`; inline `TaggedLists.java:791-800` |
| list membership count > 0 | `TaggedLists.java:808-813`, `:895-900`; `EqTagged.java:51-53`; `Scalars.java:3662-3667` |
| the comparing-function registries | `builtin/Comparisons`, `EqualityClasses.COMPARISONS`, `HeldKinds.READ`, `EqSame` string constants, the `InstanceEquality.EQUAL` string, `Lowerer.java:629-633`, `Dedup.java:30` |
| list of a side's typed rows | `SideEqualities.java:494` `cteRows`; `SameValuesForm.java:58` `read` (identical shape) |
| cross join | `SideEqualities.java:1200` `cross`; `SameValuesForm.java:210` `cross` |
| null-safe comparison of two lists | `TaggedLists.java:174` (`NOT IS_DISTINCT_FROM`); `AnsiSqlRenderer.java:1425` `sameLists` |

### Stale javadoc worth knowing

- `Equalities.java:252-258`: "It takes NO optional-operand guards deliberately ... SQL NULL where Pure says true". `emptySidesAsPure` is now applied after it in `Lowerer.written`.
- `InstanceEquality.java:40-42`: says `contains`/`in` are `equal()` per element over canon texts. `claims` (:58-74) handles only `equal`/`eq`; the forms path is `EqSame.overForms`.
- `RootComparison.java:33-36`, `:40-42`: describe whole-side planning for lists. The body (:108-115) says every non-table pair has no statement.
- `Scalars.java:2031-2032`: "hasSameElements: answered as a query's last statement ...; its rule here is the refusal". The rule also answers two single values (:2037-2040).

---

## Deliverable 4: counts

`total` is the file length at `3e65aee3e`. `blank`/`comment`/`code` were counted mechanically (a line starting with `//`, `/*` or `*` is comment). The **(a)-(d) split is my estimate**, in total lines, with javadoc and comments attributed to the code they describe. (a) = statements of the rule's facts, (b) = carrier plumbing, (c) = refusals and messages, (d) = unrelated to comparing (including license, imports and boilerplate).

| file | total | blank | comment | code | (a) facts | (b) plumbing | (c) refusals | (d) unrelated |
|---|---|---|---|---|---|---|---|---|
| lowering/Equalities.java | 1015 | 57 | 397 | 561 | ~400 | ~540 | ~30 | ~45 |
| lowering/TaggedLists.java | 978 | 58 | 217 | 703 | ~150 | ~300 | ~25 | ~500 (sort, root, print, hash, at/first/last, map/filter) |
| lowering/MixedEncoding.java | 1245 | 69 | 290 | 886 | ~170 | ~330 | ~15 | ~730 (ranks, variant carriers, declaredOnly, slots, pair structs) |
| lowering/InstanceEquality.java | 306 | 18 | 91 | 197 | ~110 | ~110 | ~10 | ~75 |
| lowering/CanonicalRenderSql.java | 1143 | 49 | 381 | 713 | ~120 | ~200 | ~15 | ~810 (judge canon wraps, tds canon, tagged canon) |
| lowering/SideEqualities.java | 1702 | 100 | 398 | 1204 | ~300 | ~1050 | ~40 | ~310 (failure-record-only reads: restricted, printed, kinded, documents) |
| lowering/HeldKinds.java | 184 | 14 | 63 | 107 | ~110 | ~35 | ~10 | ~29 |
| lowering/KindFamilies.java | 38 | 6 | 21 | 11 | ~25 | 0 | 0 | ~13 |
| lowering/AsWritten.java | 276 | 17 | 88 | 171 | ~60 (door rules) | ~110 | ~5 | ~100 (ties, extremes) |
| lowering/Scalars.java | 4267 | 135 | 1169 | 2963 | ~150 | ~420 | ~30 | ~3670 |
| lowering/Lowerer.java | 5531 | 288 | 1502 | 3741 | ~100 | ~420 | ~40 | ~4970 |
| lowering/EqForm.java | 259 | 27 | 57 | 175 | ~120 | ~100 | ~8 | ~30 |
| lowering/EqSame.java | 276 | 24 | 43 | 209 | ~70 | ~170 | 0 | ~35 |
| lowering/EqTagged.java | 264 | 21 | 50 | 193 | ~80 | ~150 | ~5 | ~30 |
| lowering/EqOverRows.java | 117 | 6 | 21 | 90 | ~10 | ~95 | 0 | ~12 |
| lowering/Dedup.java | 83 | 8 | 19 | 56 | 0 | ~70 | 0 | ~13 |
| lowering/NullSemantics.java | 188 | 14 | 61 | 113 | ~50 | ~70 | 0 | ~68 (ordering guards, boilerplate) |
| sql/dialect/SameValuesForm.java | 213 | 16 | 43 | 154 | ~25 | ~150 | ~20 | ~18 |
| sql/dialect/AnsiSqlRenderer.java | 3077 | 272 | 886 | 1919 | ~10 | ~95 | ~20 | ~2950 |
| sql/dialect/DuckDb.java | 1536 | 118 | 379 | 1039 | ~3 | ~40 | ~10 | ~1480 |
| compiler/spec/EqualityClasses.java | 296 | 28 | 81 | 187 | ~200 | ~50 | 0 | ~46 |
| compiler/spec/LiteCrossTypeRule.java | 284 | 20 | 91 | 173 | ~170 | ~60 | ~5 | ~49 |
| compiler/spec/NumberLiterals.java | 298 | 21 | 75 | 202 | ~170 | ~90 | ~3 | ~35 |
| planner/RootComparison.java | 436 | 27 | 142 | 267 | ~70 | ~250 | ~40 | ~76 |
| testplan/DatabaseJudge.java | 1283 | 51 | 276 | 956 | ~60 | ~250 | ~30 | ~940 |
| builtin/Comparisons.java | 216 | 20 | 49 | 147 | ~10 | ~170 (the registry) | ~10 | ~26 |

Reached from outside the list and not traced further: `lowering/VerdictSql.java` (it calls `SideEqualities.kindedRows`, `kindsOf`, `subset`, `perElement`, `grids`), `ListEncodings.orderedDedup`, `CollectionLanes.compacted`/`nullMembership`, `VariantShapes.alignLiteralToJson`, `VerdictQueries.*`, `JudgmentFacts.*`, the parser's spelling of `!=`, and the dialects other than Ansi/DuckDB beyond their `SAME_IN_*`/`NULL_SAFE_EQUAL` arms.
