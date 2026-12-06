# Equality measurement

bodies collected: 1809; run: 1622 ({'core tests': 381, 'PCT pure': 469, 'PCT engine': 772})
left out: excluded:assertTdsEquivalent 77, excluded:assertError 42, excluded:fragment-joined-to-code 27, excluded:assertIs 13, excluded:assertInstanceOf 12, excluded:assertIsNot 6, excluded:eval-with-parameters 6, excluded:no-model-declares-its-names 4, excluded:assertJsonStringsEqual 2
unchanged by the rewrite (only assert/assertFalse... already plain): 122

## 4a. bodies whose two forms differ (any judge), per database
- DuckDB: 9
- H2: 79
- SQLite: 32
- on at least one database: 98 of 1622

| group | DuckDB | H2 | SQLite | examples |
|---|---|---|---|---|
| H2's missing list encodings | 0 | 60 | 0 | `LiteralChannelTest:84` "{\|assertEquals([1, 'a', true, 2.5], [1, 'a', true, 2.5])}" (REFUSED DialectCapability: LIST_FILTER reached a dialect without a list encoding); `LiteralChannelTest:97` "{\|assertNotEquals([1, 'a'], ['1', 'a'])}" (REFUSED DialectCapability: LIST_FILTER reached a dialect without a list encoding) |
| verdict moved: dates and written precision | 0 | 0 | 10 | `AssertBarTest:239` '{\|assertEquals(%2020-01-01T10:00:00.000+0000, %2020-01-01T10:00:00+0000)}' (PASS->FAIL); `AssertBarTest:240` '{\|assertEquals(%2020-01-01T10:00:00.5, %2020-01-01T10:00:00.500)}' (PASS->FAIL) |
| the database judge's UNJUDGED forms | 2 | 2 | 2 | `AssertBarTest:723` "{\|assertEquals(execute(\|p::Q.all()->project([x \| $x.id], ['id'])->sort('id'), p::M, p::RT." (UNJUDGED kind-gate: non-primitive \| assertEquals: UNJUDGED in database mode — kind-gate: n); `AssertBarTest:1228` "{\|assertNotContains([1, 2], '1'->fromJson()->cast(@Any))}" (UNJUDGED a Variant membership: no typed form \| assertNotContains: UNJUDGED in database mod) |
| the mixed-days refusal | 2 | 2 | 2 | `AssertBarTest:1223` '{\|assertContains([%2020-01-01T00:00, %2020-01-02], %2020-01-02T00:00)}' (REFUSED NotImplementedException: values holding both days and date-times are not compared:); `AssertBarTest:1224` '{\|assertEquals([%2020-01-01T00:00, %2020-01-02], [%2020-01-01T00:00, %2020-01-02T00:00])}' (REFUSED NotImplementedException: values holding both days and date-times are not compared:) |
| other: REFUSED DialectCapability: hasSameElements over values of the row or element it stands in reached | 0 | 3 | 3 | `AssertBarTest:290` "{\|assertSameElements([pair(2, 'b'), pair(1, 'a')], [pair(1, 'a'), pair(3, 'c')])}" (REFUSED DialectCapability: hasSameElements over values of the row or element it stands in ); `AssertBarTest:624` "{\|assertSameElements([pair(1, 'a'), pair(2, 'b')], [pair(2, 'b'), pair(1, 'a')])}" (REFUSED DialectCapability: hasSameElements over values of the row or element it stands in ) |
| verdict moved: number types | 1 | 2 | 2 | `AssertBarTest:440` '{\|let x = 1.0; assertEquals(1, $x);}' (PASS->FAIL); `AssertBarTest:1028` '{\|assertEquals(pair(1, 1.50D), pair(1, 1.5D))}' (PASS->FAIL) |
| a mixed-list syntax error (H2) | 0 | 5 | 0 | `AssertBarTest:1249` '{\|assertEquals(list([1, 2]), list([1, 2]))}' (ERROR DataError: Syntax error in SQL statement "WITH __bs0 AS (SELECT 0 AS ""__ix"", 1 AS ); `AssertBarTest:1250` '{\|assertEquals(list([1, 2]), list([2, 1]))}' (ERROR DataError: Syntax error in SQL statement "WITH __bs0 AS (SELECT 0 AS ""__ix"", 1 AS ) |
| the program road does not plan the body (an element's message in forAll, ...) | 2 | 0 | 2 | `AssertBarTest:114` '{\|let l = [10]; [1, 0]->forAll(i \| assertEquals(1, $i, \| $l->at($i)->toString()));}' (REFUSED NotImplementedException: the program road does not plan this body: host judge's pl); `AssertBarTest:134` '{\|let l = [10]; [1, 1]->forAll(i \| assertEquals(1, $i, \| $l->at($i)->toString()));}' (REFUSED NotImplementedException: the program road does not plan this body: host judge's pl) |
| other: ERROR ModelException: The type meta::pure::functions::variant::convert::tests::to::Pet is no | 1 | 1 | 1 | `engine:meta::pure::functions::variant::convert::tests::to::testToClassWithInheritance` '{\|let dogResult = fromJson(\'{"_type": "Dog", "name": "Doggo", "isPuppy": true}\')->to(@Pet)' (ERROR ModelException: The type meta::pure::functions::variant::convert::tests::to::Pet is ) |
| other: ODD 2 passing and 0 failing verdicts, no failure raised | 0 | 1 | 2 | `pure:meta::pure::functions::collection::tests::first::testFirstComplex` "{\|let smith = ^CO_Person(firstName='Fabrice', lastName='Smith');\n    let roe = ^CO_Person(" (ODD 2 passing and 0 failing verdicts, no failure raised); `pure:meta::pure::functions::math::tests::times::testLargeTimes` '{\|assertEq(18446744073709551614, (2 * 9223372036854775807));\n    assertEq(1844674407370955' (ODD 2 passing and 0 failing verdicts, no failure raised) |
| SQLite list and map forms | 0 | 0 | 3 | `AssertBarTest:258` '{\|assertContains([%2020-01-01T10:00:00.5, %2020-01-02T00:00:00.5], %2020-01-01T10:00:00.50' (REFUSED DialectCapability: an unnest in a select list reached SQLite, which has no set-ret); `AssertBarTest:260` '{\|assertContains([%2020-01-01T10:00:00.000, %2020-01-02T00:00:00.5], %2020-01-01T10:00:00)' (REFUSED DialectCapability: an unnest in a select list reached SQLite, which has no set-ret) |
| empties: == over an empty side answers nothing | 0 | 1 | 1 | `engine:meta::pure::functions::string::tests::ascii::testAsciiEmptyChar` "{\|assertEquals(0, ''->ascii());}" (ERROR IllegalStateException: assert condition must be one value, got 0); `pure:meta::pure::functions::date::tests::testDateDiffWithDifferentTimeZones` "{\|let ny = parseDate('2014-12-31T23:00:00.000-0500');\n   let paris = parseDate('2015-1-1T5" (ERROR IllegalStateException: assert condition must be one value, got 0) |
| other: ERROR NotImplementedException: assertEq over non-primitive values: eq is INSTANCE identity, which is  | 1 | 0 | 0 | `AssertBarTest:1243` "{\|assertEq(newMap([pair('a', 1)]), newMap([pair('a', 1)]))}" (ERROR NotImplementedException: assertEq over non-primitive values: eq is INSTANCE identity) |
| other: REFUSED DialectCapability: collection forAll reached a dialect without a list-predicate encoding | 0 | 1 | 0 | `AssertBarTest:323` '{\|assertFalse([1]->forAll(e \| [1, 2]->contains($e)))}' (REFUSED DialectCapability: collection forAll reached a dialect without a list-predicate en) |
| other: ERROR ModelException: The type meta::pure::functions::variant::convert::tests::to::Person is | 0 | 1 | 0 | `engine:meta::pure::functions::variant::convert::tests::to::testToClass` '{\|let result = fromJson(\'{"firstName": "John", "lastName": "Smith"}\')->to(@Person);\n    as' (ERROR ModelException: The type meta::pure::functions::variant::convert::tests::to::Person ) |
| other: REFUSED DialectCapability: a Decimal's arithmetic (MINUS) reached SQLite, which holds no exact de | 0 | 0 | 1 | `AssertBarTest:1271` '{\|assertEqWithinTolerance(1.0D, 1.05D, 0.1D)}' (REFUSED DialectCapability: a Decimal's arithmetic (MINUS) reached SQLite, which holds no e) |
| other: ERROR DataError: an integer past N bits has no SQLite value | 0 | 0 | 1 | `pure:meta::pure::functions::math::tests::minus::testLargeMinus` '{\|assertEq(9223372036854775766, (9223372036854775898 - 132));\n    assertEq(922337203685477' (ERROR DataError: an integer past 64 bits has no SQLite value) |
| other: ODD 3 passing and 0 failing verdicts, no failure raised | 0 | 0 | 1 | `pure:meta::pure::functions::math::tests::plus::testLargePlus` '{\|assertEq(9223372036854775826, (9223372036854775807 + 3 + (4 + 5) + 7));\n    assertEq(184' (ODD 3 passing and 0 failing verdicts, no failure raised) |
| verdict moved: Variants | 0 | 0 | 1 | `engine:meta::pure::functions::variant::convert::tests::to::testToDateTime` '{\|assertEquals(%2020-01-01T01:01:00.000, (fromJson(\'"2020-01-01T01:01:00.000"\')->to(@DateT' (PASS->FAIL) |

## 4b. judge disagreements (HOST vs DATABASE), per database and form
| database | form | any outcome differs | of which verdict-vs-verdict (PASS/FAIL) | UNJUDGED on DATABASE |
|---|---|---|---|---|
| DuckDB | written | 4 | 0 | 3 |
| DuckDB | rewritten | 0 | 0 | 0 |
| H2 | written | 61 | 1 | 3 |
| H2 | rewritten | 34 | 0 | 0 |
| SQLite | written | 14 | 4 | 3 |
| SQLite | rewritten | 2 | 0 | 0 |
- verdict disagreements H2 written: AssertBarTest:1028
- verdict disagreements SQLite written: AssertBarTest:637, AssertBarTest:638, AssertBarTest:644, AssertBarTest:1028

## 4c. compile refusals 'compares X with Y' (distinct bodies, HOST judge, any database)
- written: 46 body-pairs; Integer with Float 8, meta::pure::metamodel::variant::Variant with Integer 6, Integer with meta::pure::metamodel::variant::Variant 6, Float with Integer 4, String with Integer 3, p::E with String 3, StrictDate with DateTime 2, meta::pure::metamodel::variant::Variant with String 2, meta::pure::functions::boolean::tests::equalitymodel::TestEnum1 with meta::pure::functions::boolean::tests::equalitymodel::TestEnum2 2, DateTime with StrictDate 2, Float with Decimal 1, Boolean with meta::pure::metamodel::variant::Variant 1, Boolean with Integer 1, m::K with m::P 1, Integer with String 1, meta::pure::functions::collection::tests::model::CO_Firm with Integer 1, Integer with meta::pure::functions::collection::tests::in::Firm 1, in order, and its actual side's order is not defined (a store or frame read with no sort, or past a grouping, a join or a union) 1
- rewritten: 46 body-pairs; Integer with Float 8, meta::pure::metamodel::variant::Variant with Integer 6, Integer with meta::pure::metamodel::variant::Variant 6, Float with Integer 4, String with Integer 3, p::E with String 3, StrictDate with DateTime 2, meta::pure::metamodel::variant::Variant with String 2, meta::pure::functions::boolean::tests::equalitymodel::TestEnum1 with meta::pure::functions::boolean::tests::equalitymodel::TestEnum2 2, DateTime with StrictDate 2, Float with Decimal 1, Boolean with meta::pure::metamodel::variant::Variant 1, Boolean with Integer 1, m::K with m::P 1, Integer with String 1, meta::pure::functions::collection::tests::model::CO_Firm with Integer 1, Integer with meta::pure::functions::collection::tests::in::Firm 1, two lists in order, and its second side's order is not one lite can tell is fixed (a store or frame read with no sort, or past a grouping, a join, a union or a function whose order lite does not know) 1
- answered as written, a compile error once rewritten: 0; 

## 4d. censuses
asserts inside a helper function:
- core bodies: 0 of 472 call a model function that holds an assert (e.g. )
- PCT tests: 0 of 1357 call one of 178 helper functions that hold asserts; 0 of them hold no assert of their own (e.g. 26 PCT tests hold no assert call at all)

bodies with a comparison whose side is typed only at run time (statically Number, Date, Any or a type variable):
- PCT rewritten: Any 7 (of 1036 bodies with a typed comparison); e.g. engine:meta::pure::functions::collection::tests::in::testInPrimitive, pure:meta::pure::functions::collection::tests::concatenate::testConcatenateMixedType, pure:meta::pure::functions::collection::tests::contains::testContainsPrimitive
- PCT rewritten: Date 35 (of 1036 bodies with a typed comparison); e.g. engine:meta::pure::functions::collection::tests::greatest::testGreatest_Date, engine:meta::pure::functions::collection::tests::greatest::testGreatest_Empty, engine:meta::pure::functions::collection::tests::least::testLeast_Date
- PCT rewritten: Number 29 (of 1036 bodies with a typed comparison); e.g. engine:meta::pure::functions::collection::tests::greatest::testGreatest_Empty, engine:meta::pure::functions::collection::tests::greatest::testGreatest_Number, engine:meta::pure::functions::collection::tests::least::testLeast_Empty
- PCT written: Any 7 (of 1088 bodies with a typed comparison); e.g. engine:meta::pure::functions::collection::tests::in::testInPrimitive, pure:meta::pure::functions::collection::tests::concatenate::testConcatenateMixedType, pure:meta::pure::functions::collection::tests::contains::testContainsPrimitive
- PCT written: Date 38 (of 1088 bodies with a typed comparison); e.g. engine:meta::pure::functions::collection::tests::greatest::testGreatest_Date, engine:meta::pure::functions::collection::tests::greatest::testGreatest_Empty, engine:meta::pure::functions::collection::tests::least::testLeast_Date
- PCT written: Number 31 (of 1088 bodies with a typed comparison); e.g. engine:meta::pure::functions::collection::tests::greatest::testGreatest_Empty, engine:meta::pure::functions::collection::tests::greatest::testGreatest_Number, engine:meta::pure::functions::collection::tests::least::testLeast_Empty
- core rewritten: Any 27 (of 285 bodies with a typed comparison); e.g. AssertBarTest:1075, AssertBarTest:1076, AssertBarTest:1077
- core rewritten: Date 22 (of 285 bodies with a typed comparison); e.g. AssertBarTest:1220, AssertBarTest:1221, AssertBarTest:1223
- core rewritten: Number 13 (of 285 bodies with a typed comparison); e.g. AssertBarTest:118, AssertBarTest:120, AssertBarTest:1268
- core written: Any 43 (of 354 bodies with a typed comparison); e.g. AssertBarTest:1075, AssertBarTest:1076, AssertBarTest:1077
- core written: Date 22 (of 354 bodies with a typed comparison); e.g. AssertBarTest:1220, AssertBarTest:1221, AssertBarTest:1223
- core written: Number 18 (of 354 bodies with a typed comparison); e.g. AssertBarTest:118, AssertBarTest:120, AssertBarTest:1268

## 4e. the product against itself

| expression | DuckDB | H2 | SQLite |
|---|---|---|---|
| `[1, 2]->contains(1.0)` | ERROR ModelException: contains compares Integer with Float: two values are equal only  | ERROR ModelException: contains compares Integer with Float: two values are equal only  | ERROR ModelException: contains compares Integer with Float: two values are equal only  |
| `1.0->in([1, 2])` | ERROR ModelException: in compares Float with Integer: two values are equal only when t | ERROR ModelException: in compares Float with Integer: two values are equal only when t | ERROR ModelException: in compares Float with Integer: two values are equal only when t |
| `['A', 'B']->indexOf(t::E.A)` | ERROR ModelException: indexOf compares String with t::E: two values are equal only whe | ERROR ModelException: indexOf compares String with t::E: two values are equal only whe | ERROR ModelException: indexOf compares String with t::E: two values are equal only whe |
| `['A', 'B']->contains(t::E.A)` | ERROR ModelException: contains compares String with t::E: two values are equal only wh | ERROR ModelException: contains compares String with t::E: two values are equal only wh | ERROR ModelException: contains compares String with t::E: two values are equal only wh |
| `[] == [1, 2]->filter(x | $x > 5)` | [{"value":true}] | [{"value":true}] | [{"value":true}] |
| `[1, 2]->filter(x | $x > 5) == []` | [{"value":true}] | [{"value":true}] | [{"value":true}] |
| `[1, 2] == [1.0, 2.0]` | ERROR ModelException: == compares Integer with Float: two values are equal only when t | ERROR ModelException: == compares Integer with Float: two values are equal only when t | ERROR ModelException: == compares Integer with Float: two values are equal only when t |
| `[1.0D, 'a'] == [1.00D, 'a']` | [{"value":true}] | [{"value":true}] | [{"value":true}] |
| `1.0D == 1.00D` | [{"value":true}] | [{"value":true}] | [{"value":true}] |
| `pair(1, 1D) == pair(1, 1)` | [{"value":true}] | [{"value":true}] | [{"value":true}] |
| `%2020-01-01 == %2020-01-01T00:00:00` | ERROR ModelException: == compares StrictDate with DateTime: two values are equal only  | ERROR ModelException: == compares StrictDate with DateTime: two values are equal only  | ERROR ModelException: == compares StrictDate with DateTime: two values are equal only  |
| `[%2020-01-01] == [%2020-01-01T00:00:00]` | ERROR ModelException: == compares StrictDate with DateTime: two values are equal only  | ERROR ModelException: == compares StrictDate with DateTime: two values are equal only  | ERROR ModelException: == compares StrictDate with DateTime: two values are equal only  |
| `[%2020-01-01, 'a'] == [%2020-01-01T00:00:00, 'a']` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `[%2020-01-01, %2021-01-01]->contains(%2020-01-01T00:00:00)` | ERROR ModelException: contains compares StrictDate with DateTime: two values are equal | ERROR ModelException: contains compares StrictDate with DateTime: two values are equal | ERROR ModelException: contains compares StrictDate with DateTime: two values are equal |
| `%2020-01-01T10:00:00.000 == %2020-01-01T10:00:00` | [{"value":true}] | [{"value":true}] | [{"value":false}] |
| `1 == 1.0` | ERROR ModelException: == compares Integer with Float: two values are equal only when t | ERROR ModelException: == compares Integer with Float: two values are equal only when t | ERROR ModelException: == compares Integer with Float: two values are equal only when t |
| `[1, 'a'] == [1.0, 'a']` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `[1, 2.0]->max() == 2` | [{"value":false}] | ERROR DialectCapability: LIST_POSITION reached a dialect without a list encoding | [{"value":false}] |
| `[1, 2]->cast(@Any)->contains(1.0)` | [{"value":true}] | [{"value":true}] | [{"value":true}] |
| `1.0->cast(@Any)->in([1, 2]->cast(@Any))` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `['A', 'B']->cast(@Any)->indexOf(t::E.A)` | [{"value":-1}] | [{"value":-1}] | [{"value":-1}] |
| `['A', 'B']->cast(@Any)->contains(t::E.A)` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `[1, 2]->cast(@Any) == [1.0, 2.0]->cast(@Any)` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `1->cast(@Any) == 1.0->cast(@Any)` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `%2020-01-01->cast(@Any) == %2020-01-01T00:00:00->cast(@Any)` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `[%2020-01-01, %2021-01-01]->cast(@Any)->contains(%2020-01-01T00:00:00)` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
| `[1, 2]->cast(@Number)->contains(1.0)` | [{"value":true}] | [{"value":true}] | [{"value":true}] |
| `%2020-01-01->cast(@Date) == %2020-01-01T00:00:00->cast(@Date)` | [{"value":false}] | [{"value":false}] | [{"value":false}] |
