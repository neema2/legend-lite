// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.lowering;

/**
 * THE RULES AN EDITION'S TABLE MAY NAME ({@link EditionTable#lowersAs}; the edition program's step 5, 2026-11-26): a
 * closed list of the product's other ways to write a scalar call, each named by WHAT IT WRITES and never by who wants
 * it. A door's table maps a call to one of these and the lowering writes it in place of the call's own rule
 * ({@link NamedRules}); the product's own table names none.
 *
 * <p>These are rules, not functions: nothing in the Pure language names one, so no program can call one and no
 * frontend writes one. Until 2026-11-26 the first two were natives of the language
 * ({@code meta::legend::lite::substringAsGiven}, {@code substrAsGiven}) that only the compiler could write, a relic of
 * the door's rewrite of the typed query (A3, deleted 2026-11-25): the table is read where the SQL is produced, so a
 * row needs a rule to name and nothing more.
 *
 * <p>A rule is written for the call its row maps: it reads that call's typed operands as its own rule would.
 */
public enum NamedRule {

    /** The target database's own SUBSTRING over the arguments as given, unchanged: a start of 0 or below, a negative
     *  length, as that database reads them ({@code SqlFn.SUBSTRING_AS_GIVEN}, which every dialect writes as its plain
     *  SUBSTRING and no pass rewrites). Not lite's SQL meaning ({@code SqlFn.SUBSTRING}, a start below 1 raised to 1
     *  where a database reads it otherwise). */
    SUBSTRING_AS_GIVEN,

    /** The target database's own SUBSTRING over Pure's indexes ({@code s, start[, end]}: 0-based, end-exclusive) as
     *  {@code start + 1} and {@code end - start}, the positions SQL arithmetic the database computes, a literal index
     *  included, with no range check. In range that is Pure's answer; out of range it is the database's own cut-short
     *  reading. */
    SUBSTR_AS_GIVEN,

    /** SQL's POSITION: where the second argument first occurs in the first, 1-based, 0 when it does not (the
     *  database's STRPOS; the rule of {@code meta::legend::lite::sqlPosition}). */
    SQL_POSITION,

    /** The target database's own one-argument TRIM ({@code SqlFn.TRIM} with no set): the characters that database
     *  trims by default -- the space alone on Postgres, H2, SQLite, Snowflake and Databricks; Unicode's spaces too on
     *  DuckDB (measured, {@code IqFunctions}); white space on BigQuery, Trino and MongoDB (their documentation). Not the
     *  product's {@code trim}, Pure's, which strips the six white-space characters on every database. */
    TRIM_AS_GIVEN,

    /** The operand as it is, with no check that it holds exactly one value: SQL's null passes through (the rule of
     *  {@code meta::legend::lite::trustOne}). */
    TRUST_ONE,

    /** The target database's own ROUND over the arguments as given ({@code SqlFn.ROUND_RAW}, which every dialect
     *  writes as its plain ROUND): {@code round(x)} as an Integer, {@code round(x, n)} at {@code n} places, a value
     *  exactly halfway going where that database sends it (away from zero on DuckDB and H2: 16.5 to 17). Not the
     *  product's {@code round}, which sends a half to the even neighbour on every database, as Pure does (16.5 to
     *  16). */
    ROUND_AS_GIVEN,

    /** A value read as the target database's DECIMAL with no precision written ({@code SqlFn.DECIMAL_RAW}): the
     *  database's own default precision and scale -- three places on DuckDB, none on H2, where 3.8 is 4. Not the
     *  product's {@code toDecimal}, which keeps the value's own digits. */
    CAST_TO_BARE_DECIMAL,

    /** A text read as an Integer by the target database's own cast ({@code SqlFn.CAST_INT}), its refusal the
     *  database's own conversion error. Not the product's {@code parseInteger}, which checks the text against Pure's
     *  grammar first and raises lite's own error. */
    TEXT_CAST_TO_INTEGER,

    /** A text read as a Float by the target database's own cast ({@code SqlFn.CAST_FLOAT}), its refusal the
     *  database's own conversion error. Not the product's {@code parseFloat}, which checks the text first. */
    TEXT_CAST_TO_FLOAT,

    /** Whether a text has no cased letter: {@code LOWER(s) = UPPER(s)}, true of digits, signs, blanks and the empty
     *  text alike; NULL of NULL. */
    TEXT_HAS_NO_CASED_LETTER,

    /** Whether a text is a plain decimal number: an optional minus sign, digits, and optionally a point and digits,
     *  the whole text (a full match of {@code [-]?[0-9]+(\.[0-9]+)?}). No plus sign, no exponent, no blank; NULL of
     *  NULL. */
    TEXT_IS_PLAIN_DECIMAL,

    /** {@code dateDiff} as the target database's own date difference counts the unit ({@code SqlFn.DATE_DIFF}, the
     *  plain function): weeks, hours, minutes and seconds as that database counts them -- boundaries crossed on one,
     *  elapsed whole units on another. Not the product's {@code dateDiff}, which writes Pure's count for those four
     *  units on every database (weeks by Sunday boundaries; hours, minutes and seconds elapsed, truncated). */
    DATE_DIFF_AS_GIVEN,

    /** {@code splitPart} as the target database's own {@code split_part}, its index made 1-based and nothing else
     *  ({@code SqlFn.SPLIT_PART}): an empty part is a part, the separator is a whole text, an index past the parts is
     *  the empty text. Not the product's {@code splitPart}, Pure's (empty parts dropped, an index past them an
     *  error). */
    SPLIT_PART_AS_GIVEN,

    /** A Float's text as the target database's own cast of the value to text writes it ({@code CAST(x AS VARCHAR)}):
     *  that database's digits and its own exponent form, which differ by database ({@code 1e-05} on one,
     *  {@code 1.0E-5} on another, a whole value {@code 1} or {@code 1.0}), and a column a store holds as an integer
     *  under a Float its digits. A Float literal operand is written as the exact numeric of its shortest digits, laid
     *  out plain with a point, so the database prints the digits as written ({@code 0.000000013421}). Not the
     *  product's text of a Float, six decimals on every database. */
    FLOAT_TEXT_BY_CAST,

    /** {@link #FLOAT_TEXT_BY_CAST} with a Float literal operand read as the database's double first
     *  ({@code CAST(CAST(0.000000013421 AS DOUBLE) AS VARCHAR)}), so the database prints the literal as it prints any
     *  double ({@code 1.3421E-8}). */
    FLOAT_TEXT_BY_CAST_OF_A_DOUBLE,

    /** A DateTime's text as the target database's own cast of the value to text writes it
     *  ({@code CAST(x AS VARCHAR)}): that database's layout of a timestamp ({@code 2014-01-02 10:20:30.25} on most: a
     *  space, the fraction it holds, no zone). Not the product's text of a DateTime, ISO 8601 with nine fraction
     *  digits and {@code Z} (MongoDB's six: {@code SqlFn.DATETIME_TO_TEXT}). */
    DATE_TIME_TEXT_BY_CAST,

    /** A TDS cell's text with an EMPTY cell written as the word {@code TDSNull}, so that a join of cells' texts
     *  skips none: a cell's own text is {@code COALESCE(text, 'TDSNull')}; the elements of a list joined by
     *  {@code makeString} are each written so inside the join; a row's cells joined ({@code $row.values} under
     *  {@code makeString} or {@code joinStrings}) are the cells' texts and the separator one after another.
     *  legend-engine's TDS holds an empty cell as an instance of its class {@code TDSNull}, whose {@code toString()}
     *  answers that word (legend-engine 4.145.0, {@code core/pure/tds/tds.pure}:127-133). Not the product's text of
     *  a cell, which is empty where the cell is, so that the product's join skips it. A join that reads no cell's
     *  text is written by its own rule. (Until 2026-11-28 a pass of the compatibility edge's dialects rewrote the
     *  product's SQL to these forms, {@code edge.PurePrintForms}; the user's ruling of 2026-11-26, "tdsnull what are
     *  downsides if treat as table row? Seems like no brainer ?".) */
    EMPTY_CELL_TEXT_AS_TDS_NULL,

    /** A sort with no key and no comparator whose EQUAL NUMBERS OF DIFFERENT TYPES keep the order they were written
     *  in (a stable sort that compares {@code 3} and {@code 3.0} as equal): {@code [3.0, 3, 1]->sort()} is
     *  {@code [1, 3.0, 3]}. Not the product's {@code sort}, which orders equal numbers by their type (Integer, Float,
     *  Decimal). Every other sort is written by its own rule. */
    SORT_TIES_AS_WRITTEN,

    /** {@code max}, {@code min}, {@code greatest} and {@code least} keeping, where several elements hold the winning
     *  value, the element the function's own Pure body keeps. A Number or a date list's {@code max} and {@code min}
     *  are a left fold: the LAST written of a tie ({@code [3, 3.0]->max()} and {@code [3, 3.0]->min()} are the Float),
     *  of several ARGUMENTS the first ({@code max(3, 3.0)} is the Integer). The generic {@code max} and {@code min},
     *  and {@code greatest} and {@code least}, which call them, are an end of a stable sort: the greatest the LAST
     *  written of a tie, the least the FIRST ({@code [3, 3.0]->least()} is the Integer). Not the product's, which
     *  keeps the element whose type orders it so (the greatest of equal numbers the Decimal, then the Float; the
     *  least the Integer). */
    EXTREME_KEEPS_THE_FOLDS_TIE,

    /** {@code max} and {@code min} of an Integer and a Float, two arguments, in the type the DATABASE gives the two:
     *  a Float, whichever wins ({@code max} of the columns (3, 3.0) is {@code 3.0}, {@code min} of (2, 2.5) is
     *  {@code 2.0}). What legend-engine answers inside a store query, where it writes the database's own expression
     *  ({@code case when I < F then F else I end}: run 2026-11-26,
     *  docs/records/edition-homework/upstream-step6/answers.md rows S9b and K5); outside one its own Java keeps the
     *  winner in its own type ({@link #EXTREME_KEEPS_THE_FOLDS_TIE}). Written as that CASE with the Integer
     *  converted to a Float, so a NULL argument answers as legend-engine's statement does on each database. For any
     *  other pair of arguments, and for two written values (legend-engine's database answers the winner in its own
     *  type there: run 2026-11-27), it writes {@link #EXTREME_KEEPS_THE_FOLDS_TIE}'s rule (an Integer against a
     *  Decimal inside a store query was not run upstream, so it is not guessed). The user, 2026-11-27: "great to match engine but only if not too
     *  complex and costly". */
    EXTREME_OF_TWO_IN_THE_DATABASES_TYPE,

    /** A relation predicate's {@code EXISTS} ({@code exists}, {@code forAll}, {@code isEmpty}, {@code isNotEmpty}, a
     *  quantified comparison) that stands as a conjunct of a filter's WHERE, written as a LEFT JOIN to the distinct keys
     *  of its subquery with a NULL check on a key ({@code sql.ExistsJoins}: {@code LEFT JOIN (SELECT DISTINCT <keys>
     *  FROM <inner> WHERE <local>) ON <outer = key...> WHERE <key> IS [NOT] NULL}), where its subquery is a plain
     *  filtered select correlated by equalities alone; any other EXISTS as lowered. The same answer as the correlated
     *  EXISTS: legend-engine's "second exists emission" (pureToSQLQuery's {@code buildExistsAsJoinWithNullCheck};
     *  register S367). A statement shape, not a scalar's value: where the call is lowered as a scalar (no filter's
     *  conjunct), its own rule writes it ({@code NamedRules.shapesTheStatement}). Not the product's EXISTS, the leanest SQL with
     *  the same answer. (Until 2026-12-01 a two-form of the edge's lowering forms, {@code LoweringForms.existsJoin};
     *  round 2's R2 of step 8.) */
    EXISTS_AS_A_JOIN_TO_THE_DISTINCT_KEYS,

    /** A text read as the database's {@code DECIMAL(5, 2)} ({@code parseDecimal} of one argument that is no written
     *  text: its trailing {@code d} or {@code D} trimmed, then the cast), so a value rounds to two places and one of
     *  more than three whole digits is the database's overflow; a written text keeps its own digits, as the call's own
     *  rule reads it. legend-engine's fixed precision (h2Extension2_1_214.pure, {@code transformParseDecimalH2}; its
     *  goldens round through it, 123.450021 to 123.45). Not the product's {@code parseDecimal}, which reads the text at
     *  the product's Decimal precision and keeps its digits. (Until 2026-12-01 a two-form of the edge's lowering
     *  forms, {@code LoweringForms.parsedDecimal}; round 2's R2 of step 8.) */
    TEXT_CAST_TO_DECIMAL_FIVE_TWO
}
