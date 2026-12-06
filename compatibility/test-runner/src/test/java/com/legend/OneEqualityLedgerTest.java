// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ONE EQUALITY IS MEASURED BY WHAT IS DELETED (the user, 2026-11-28: "Each time I ask the bad code somehow keeps
 * going up and you keep telling me it's still not merged even though that is the stated goal. How do we make this
 * actually real one equality for real?"). Step 6B's plan of record asked for the second comparison code to be
 * deleted; every slice was accepted on its answers instead, and the comparison code GREW: 12,556 lines before step
 * 6B, 13,470 when its slices 1 to 6 landed (this base), 15,020 on the scratch branch of part 2, which is parked for
 * that reason ({@code claude/step-6b-next}). From here the code that compares may only shrink, and each of the
 * second paths is counted until it is zero
 * ({@code docs/records/edition-homework/step-6b/ONE-EQUALITY-FINISH-LINE.md} holds the finish line and each step's
 * target).
 *
 * <p>These pins are NOT the kind a dated note moves. A pin here goes UP only on the user's own word, quoted beside
 * it; a change that needs more lines in these files first deletes as many. A pin that can go down must go down in
 * the same change (the test is exact), so the number in this file is always the true one.
 */
@Tag("guardrail")
class OneEqualityLedgerTest {

    private static final String ROOT = "core/src/main/java/com/legend";

    /** Every file whose subject is comparing two values: the type rule, the two lowerings (single values, whole
     *  sides), the reductions, the mixed lists, the planner's comparison, the test checker's planning of an assert,
     *  and the dialects' forms of the one instruction. A new file that compares is added here in the change that
     *  adds it; one that is deleted leaves. */
    private static final List<String> COMPARISON_CODE = List.of(
            "lowering/SideEqualities.java", "lowering/Equalities.java",
            "lowering/InstanceEquality.java", "lowering/MixedEncoding.java", "lowering/TaggedLists.java",
            "lowering/HeldKinds.java",
            // VerdictSql, the lowering's until step 9's S10 (2026-11-30): a path move, its lines counted where it landed
            "testplan/VerdictSql.java", "planner/RootComparison.java",
            "planner/SidePlanner.java",
            // a side's canon wrap, SidePlanner's until step 9's S10 (2026-11-30): counted where it landed, a move lowers
            // nothing (the step-9 plan's count 7 note)
            "testplan/SideWrap.java",
            "testplan/DatabaseJudge.java", "testplan/JudgmentFacts.java",
            "testplan/AssertVerdicts.java", "compiler/spec/EqualityClasses.java",
            "compiler/spec/LiteCrossTypeRule.java",
            // compiler/spec/VerdictQueries, renamed (2026-11-30, step 9's S10, the user's tenet "asserts are a product
            // feature, run by the test runner"): a path move, its lines counted here as before, no pin moved
            "compiler/spec/AssertConditions.java",
            "sql/dialect/SameValuesForm.java",
            // the comparison families (step 6B, slice 7, T1, 2026-11-28): which functions are comparisons
            "builtin/Comparisons.java",
            // the test planner's plan of an assert a compatibility door hands its edge, AssertVerdicts's until the one-seam
            // program's build 1 (2026-12-04): counted (its audit, fix 7)
            "testplan/EdgeJudgedPlans.java",
            // the corpus's door's reads, AssertVerdicts's unpagedRead and JudgmentFacts's enumsOf until the build's audit
            // (2026-12-04, fix 3): counted where they landed, a move lowers nothing
            "compat/SqlTextReads.java",
            // THE SQL-TEXT ASSERT'S OWN FILES, which compare rows too and were never counted (the user, 2026-12-04,
            // "Okay" to "Widen it", piece 1's batch 2, row B8): the corpus's door, its reads of the texts, the referee's
            // runs and the appeals. Counted from here, shrink-only as every file of this list
            "compat/SqlTextAtTheDoor.java", "compat/SqlTextVerdicts.java", "compat/SqlTextRuns.java",
            "compat/Appeals.java");

    /** The lines of {@link #COMPARISON_CODE}, all of them (comments are part of what a reader must hold). 13,470 on
     *  2026-11-28, the landed slices 1 to 6 of step 6B. The finish line is under the 12,556 it started from, and is
     *  lowered at each step by what the step removed. */
    // 13,470 -> 13,517, 2026-11-28, slice 7's T1: the family registry, builtin/Comparisons (47 lines), is counted
    // here and paid for by the pin, on the user's word: "Bump the pin for registry - let's not get sidetracked on
    // the small things we have huge mountains to climb right now". The other 16 files did not grow (the 59
    // recognisers were edited in place).
    // 13,517 -> 13,622, the same day, T2: the registry with the doors' functions beside lite's (152 lines), on the
    // same word. The other 16 files are still 13,470 lines.
    // 13,622 -> 13,645, the same day, T3 (the flag NumberFamilies deleted) and the registry's last entries: the 16
    // files are 13,423 lines, 47 fewer than 13,470 -- lite's equality is one whole rule with no "is this the product's"
    // branch, and the door-only step that stood in lite's equality file (a built date's written precision) left it
    // -- and the registry is 222 lines with legend-engine's memberships, tdsContains, relation::in and the equality a
    // membership is defined by (the plan's 11.2 and the research's closing note; on the user's words "Registry we
    // just bumped pin" and "Bump the ledger pin for the registry's growth from this fix").
    // SAID PLAINLY, what this number does not show: the compatibility doors' own rules are not deleted, they are
    // one file of their own, counted below (DOORS_RULES_LINES). Slice 7 moved the CHOICE and the doors' rules out of
    // lite's; it deleted no second statement of lite's own rule.
    // 13,645 -> 13,644, 2026-11-28, the first fix of the port's step 1 (a date against a type that is no date is two
    // types: a written year is typed the abstract Date): seven lines in the type rule, paid for by the registry's
    // dead method (Comparisons.aDoors, no caller in main since slice 7) and the sentence that described it.
    // 13,644 -> 13,566, 2026-11-29, the clean equality's first deletions (one step from the landed number: nothing
    // between the two landed): the old object comparison's list functions (contains, removeDuplicates, isDistinct,
    // indexOf, the comparison of two lists of objects: InstanceEquality 497 -> 307 lines) are the form functions'
    // now (lowering/Eq*, counted apart below); the other counted files grew by 140 lines of callers and of
    // the judges' "an assert is the comparison it means".
    // 13,566 -> 13,522, 2026-11-29, buckets 1 to 5 and assertContains of the test checker moved onto the product's
    // own comparison (single values, lists, Pairs, maps, containers, objects: DatabaseJudge.theProductsComparison and
    // theProductsMembership), and the whole-side forms they made unused deleted: SideEqualities' INSTANCES and
    // COLLECTIONS forms (instances, collections, leafRows, tracked, entryRows, containsInstances: 251 lines) and the
    // checker's typedContainsInstances. Lists, maps, Pairs and objects are compared in one place now, by their
    // comparable forms (lowering/Eq*). Still one step from the landed 13,644: nothing between has landed.
    // 13,522 -> 13,502, 2026-11-29, the mixed lists: a test's assert over values typed when the query runs is the
    // product's own comparison too, each such side bound once as the list over its rows the product compares
    // (SideEqualities.boundWithKinds, 91 lines; EqOverRows.listOverRows), in order and in any order; a query's
    // comparison of two such lists in order has no statement of its own any more (RootComparison). Paid for by the
    // typed-leaves copy of the single-object rule (SideEqualities.sameInstance, pairedLeaves, leaves, leafOf,
    // leafClass: 122 lines; an object is compared by its form everywhere now).
    // 13,502 -> 13,499, 2026-11-29: assertContains over a side typed when the query runs and any-order asserts with
    // a single-valued side are the product's own (DatabaseJudge.theProductsMembership), the checker's older
    // same-type membership block and its helper deleted.
    // 13,499 -> 13,431, 2026-11-29: a query's comparison of two sides that are no table has no statement of its own
    // (RootComparison: 99 lines of whole-side planning deleted; the lowering compares them where they stand); the
    // checker's last residues are the product's comparison too (lists typed Number, a Variant against another
    // type, a value carried as JSON, two-type memberships).
    // 13,431 -> 13,138, 2026-11-29: THE SECOND PATHS ARE GONE. The test checker's own typed pair
    // (JudgmentFacts.TypedPair, tp.row) and its own membership members (VerdictSql.typedContains,
    // typedContainsTagged), and the whole-side pair forms they and the root planner read (SideEqualities.Pair and
    // its Form, pair, instanceTexts, containsTagged and what only they used) are deleted: every assert, and every
    // query's comparison of two sides that are no table, is the lowering's own rule. (An object or a container in
    // a mixed list had a channel of its own that day, MixedEncoding.ANY; taken back out in phase 0, below.)
    // 13,138 -> 13134, the same day: a dead helper the real build named (SideEqualities.exact).
    // 13,134 -> 12,958, 2026-11-29, phase 0 of the plan of that day (ONE-EQUALITY-BURNDOWN.md, top): the
    // whole-side members with no caller left are deleted (SideEqualities.values, tagged, contains and what only
    // they used: 276 lines), and the channel for an object in a mixed list is taken back out (MixedEncoding.ANY,
    // the user's "Def fix forward": a comparison never changes how a value is carried). Net of the phase's
    // checker fixes (a Decimal a root prints read as its number, a date-time's digits kept, the documents' family).
    // 12,958 -> 12,953, 2026-11-29, the plan's phase 0: how one value against a list bound from rows is read moved
    // from SideEqualities.boundOnce to the clean class (EqOverRows.oneBesideAList).
    // 12,953 -> 12,946, the same day, the fixes of the phase's independent audit: two dates bound for an assert are
    // compared in the clean class (EqForm.sameBoundDates), out of Equalities.equal.
    // THE PHASE, AS ITS AUDIT MEASURED IT (finding M3), so that the notes above mislead nobody: the counted code was
    // 12,923 lines at 3e65aee3e, the phase's base, where this pin -- then 13,134 -- was out of date. It is 12,946 at
    // the phase's end: 23 MORE, DatabaseJudge +18 (the checker's own decisions for two plain kinds of two types and
    // for two documents) and Equalities +6, SideEqualities -1. The pins above only went down because the first was
    // stale; against the landed code (13,644) the count is down 698. The 23 are in the phase's report to the user;
    // the checker's own decisions are phase 2's deletion.
    // 12,946 -> 12,793 (2026-11-29, the plan's phase 2, its first deletion: the members nothing called --
    // AssertConditions.assertMessage and csvCells, VerdictSql's second row-canons builder -- and the flags no caller
    // ever set: a checker side's canon-text order, Float value column and Decimal-by-value reading, a grid side's
    // Float columns and its toCSV empty-is-NULL reading, the literal channel of a side's rows. No statement moves).
    // 12,793 -> 12,773 (the same day, phase 2's second deletion: the test checker's own statement of which two plain
    // types can never be the same -- its families of exact numbers and of dates -- is the type-checker's answer,
    // EqualityClasses.neverEqual, asked in the three places it decided).
    // 12,773 -> 12,734 (the same day, phase 3's first step: the rule's facts about types -- an exact number, a
    // number's place, a date, a type declared open -- are stated once, in EqualityFacts, and the eight copies in the
    // type-checker, the lowering and the planner are deleted).
    // (12,734 -> 12,732: two imports the step left unused in HeldKinds)
    // 12,732 -> 12,731 (the same day, phase 4: a mixed list reads every element through the upcast its author wrote
    // -- one line where two did -- and the new rules of that step, a map's keys by equal and a list of dates by
    // their forms, are written in the clean classes)
    // 12,731 -> 12,730 (the same day, the user's ruling on eq, "Yes to all decision": eq is the same type and the
    // same value, written in the clean classes -- EqSame.eq -- and a test's assertEq of an Integer beside a Decimal
    // asks it; the checker's arms that only passed their arguments on are one line each)
    // 12,730 -> 12,720 (the same day, the same ruling after the real build of its first cut: assertEq of an Integer
    // beside a Decimal is the checkers' own assertEq again, told the two are two types -- it keeps assertEq's
    // message -- and the call of the product's eq the first cut added to the checker's queries is gone)
    // 12,720 -> 12,503 (the same day, THE MERGE; the user: "focus only on the merge"). Under the 12,556 it started
    // from, counting these files alone (the clean classes are counted apart, below). What went: the test checker's own compare mode in the kinded rows (its statement of
    // which kinds are one -- exact numbers together, a date by its written kind, a JSON value by its kind -- which
    // nothing called once an assert was planned as the product's comparison: SideEqualities.kindsOf and kindedRows
    // record a failure's values and compare nothing now; writtenDateValue, the JSON kinds, fitted, stated, heldType
    // deleted with it, 172 lines); "two kinds are never the same" stated once for == and for a membership
    // (Equalities.kindsApart); a mixed list's two positions compared by the tagged-value comparison they repeated
    // (TaggedLists.sameElement); the tagged equality's one-kind loop and SideEqualities.heldInOneKind read
    // EqTagged's. No answer moved on the grid.
    // 12,503 -> 12,441 (the same day; the user: "the main thing I wanted was the tests not to have special logic
    // outside of the project"): the database checker's own fold of assert(need->forAll(n | have->contains(n))) is
    // deleted -- its own comparison of two values, row against row. The assert is a condition like any other and
    // the product's forAll and contains answer it (on H2, which has no list functions, the database checker
    // refuses it by name and the host judges: the user's rule of that day for a gap that is H2's own).
    // 12,441 -> 12,407 (2026-11-29, every assert's verdict from the product, the user's goal of that day: "the
    // tests actually reflect and TEST what the product/platform actually does not its own implementation of what
    // the product does"): the per-element assert reads the product's == of each element's two operands (its own
    // IS NOT DISTINCT FROM and its "kinds never equal" rule deleted); assertEmpty and assertNotEmpty read the
    // product's isEmpty (the checker's count of a side's rows and its count of a graph's root objects deleted);
    // assertJsonStringsEqual's two comparisons are the product's == of two Strings and its hasSameElements.
    // 12,407 -> 12,387 (2026-11-29, the user: "You need to move all the asserts - including tolerance tables"):
    // assertEqWithinTolerance is the Pure condition it means, abs($e - $a) - abs($t) <= 0 (no kind cast: the user's
    // "Go" of that day), built of the product's declared functions and lowered by the product -- the judge's own subtraction,
    // ordering and choice of a number type deleted; an assert of two tables takes the one entry the product's
    // == of two tables takes; assertEmpty reads its side once.
    // 12,387 -> 12,322 (2026-11-29, the same ruling, assertTdsEquivalent): each pair of cells is judged by the
    // product's condition for its column, as legend-pure defines the assert (two numbers abs($e - $a) - abs($t)
    // <= 0, two dates by dateDiff in seconds, any other two the same) -- the judge's own arithmetic over every
    // cell cast to a Float, its own reading of a date's text and its one-row-per-cell form of a table, deleted.
    // 12,322 -> 12,321 (2026-11-29, the same ruling, assertError): what the function raised is matched by the
    // product's == of the two messages, lines and columns (legend-pure's own definition of the assert), the
    // judge's own = of each deleted; the comments of members already gone, deleted.
    // 12,321 -> 12,188 (2026-11-30, the audit of the test machinery the user asked for: "Is there anything else we
    // should check in the testing harness or database judge machinery to see if tests implement or reimplement things
    // that should be in the product?"): the database checker's own reading of a side's canon texts as rows
    // (DatabaseJudge.SideRows.rows, VerdictSql.sideRows, canonRows, canonRowsLayered, gridRowCanons, Side,
    // projectionOf, rowsOf) had no caller once every assert was the product's condition; deleted.
    // 12,188 -> 12,186 (2026-11-30, the landing audit's fixes): AssertConditions.contained, a copy of containsOf,
    // deleted; a per-element verdict whose comparison answers no value fails.
    // 12,186 -> 12,105 (2026-11-30, the edition program's step 8 merged onto PR #141 at 8a2c6641; at step 8's own base
    // the same deletion was 13,645 -> 13,564, its burn-down list's A4): the rendered-text
    // judgment deleted from both judges -- HostJudgment.Rendered with its planner (AssertVerdicts.renderedPlan,
    // renderedArm, renderedValueVerdict; HostJudge.planRendered), its arm (VerdictArm.rendered) and its run
    // (HostJudgments.renderedOf). It compared the two texts as Strings, as the equality does; a relation's text is a
    // String. A shrink, on the user's ruling of 2026-11-29: "delete the product's old rendered-text path with step 8".
    // 12,105 -> 12,100 (2026-11-30, step 9's S6, a shrink: SideEqualities.fieldOf, read by none since its verdict half
    // moved to the test planner's VerdictSql with S10, deleted).
    // 12,100 -> 12,099 (2026-12-02, the one-edition program's L2, census C42, a shrink: the one-form JSON grammar's
    // plug-in point deleted, its one form read directly).
    // 12,099 -> 12,096 (2026-12-03, the one-edition program's L4, a shrink: the test planner's AssertVerdicts and
    // AssertConditions read the platform function a call was written as through the call's own accessors,
    // TypedNativeCall#writtenName and #writtenArgs, their copies of that read deleted).
    // 12,096 -> 12,093 (2026-12-03, the abs/cast inconsistency fixed, a shrink: the type-checker reads the type a
    // comparison's side holds through arithmetic by the one join, compiler.spec.typed.HeldValues.joinedType, which the
    // lowering reads too, and EqualityClasses' own copy of HeldValues.valuesOf deleted; the user: "Find cause, if not
    // crazy expensive fix it").
    // 12,093 -> 12,070 (2026-12-03, the one-edition program's L7, census C10 and C11, a shrink: the plan style's two-form
    // list and DateTime texts deleted -- a list's text Pure's [a, b] in every edition, TaggedLists.print over
    // Scalars.bracketed, its JSON form and the edge's forms gone).
    // 12,070, the base's, KEPT (2026-12-04, the one-seam program's build 1 and its two audits): this pin goes up only on
    // the user's quoted word, never on a note, so the build does not move it, and THIS TEST IS RED on the build's
    // branch until the user rules. Measured on the build: 12,112 (+42). Which files moved and why: the counted files
    // grew by the generic node's planning, testplan/EdgeJudgedPlans.java (+86), and by the door's reads moved into the
    // count, compat/SqlTextReads.java (+144: AssertVerdicts' unpagedRead and JudgmentFacts' enumsOf and its decoding,
    // counted where they landed, the first audit's fix 7); AssertVerdicts.java fell by 105 and JudgmentFacts.java by 83
    // (the old arm's gates, the hold, the text origins, the moved reads). No method of the counted files lost its last
    // caller to the build, so no dead comparison code was left to delete (searched, the second audit's item 1). Across
    // the SQL-text assert's own files the code fell by 1,290 lines net, all lines counted as here (3,009 -> 1,719: the
    // old arm's twelve classes deleted, SqlTextVerdicts 1,609 -> 430, SqlTextRuns 281 -> 91, Appeals 341 -> 72, the
    // door's SqlTextAtTheDoor 982 and SqlTextReads 144 added). The user's to rule: raise this pin to 12,112, or ask for
    // 42 lines deleted first.
    // 12,070 -> 13,857 (2026-12-04, WIDENED, the user: "Okay", to piece 1's batch 2, row B8, put as a choice with
    // "Widen it" recommended; the orchestrator's reading of that word, said back to the user the same hour): the
    // SQL-text assert's own files are counted too, so this one number covers all comparison code. Measured at their
    // size before build 1 (2a4d5ed): 12,070 + 3,009 = 15,079 (SqlTextVerdicts 1,609, SqlTextRuns 281, Appeals 341,
    // and the old arm's twelve classes, deleted by build 1: EdgeEngineTestText 160, EngineTextJudgment 18, NotAConstant
    // 23, PlannedAppeals 56, EngineTestText 53, EngineTextGates 79, EngineTextPlanning 203, NoEngineTestText 52,
    // NumberedExtensions 55, TextAsk 27, TextCollector 39, TextPlanned 13). Measured now (bd8194dc, builds 1, 3 and 4):
    // 12,112 + SqlTextAtTheDoor 1,154 + SqlTextVerdicts 428 + SqlTextRuns 91 + Appeals 72 = 13,857, down 1,222. (The
    // 13,831 put to the user counted SqlTextReads twice, -144; the door at 982 lines, which it was before build 1's
    // second and third audits and the ruling on its nonExecutable post-processor grew it to 1,154, +172; and
    // SqlTextVerdicts at 430, which build 1's audits brought to 428, -2: 13,831 - 144 + 172 - 2 = 13,857.)
    // 13,857 -> 13,862 (2026-12-06, the product fixes, the user's "Party on sharing pin" and "Yes to all", docs/records/product-fixes-2026-12-05/RULINGS-PR.md on claude/c07-wip-z7trsb):
    // an empty side's "false" made one rule, Equalities.falseWhereEmpty (+5), which membership reads too (EqMember
    // 370 -> 369); its old copy, NullSemantics.optionalOperandGuards, went from an uncounted file (63 -> 38 lines).
    private static final int LINES = 13_862;

    /** The ceiling of the CLEAN equality's own classes ({@link #CLEAN_EQUALITY}), counted apart from the
     *  old code (the user, 2026-11-28: "Yes own pin for new classes"; the ceiling ruled the same day with the design,
     *  its ruling C: 1,500 lines for the first step). The old code only shrinks; the clean classes may grow to this
     *  and no further without the user's word. */
    private static final int CLEAN_EQUALITY_CEILING = 1_500;

    /** The clean equality's classes, one job each (the design's table; split from the first, single class
     *  {@code EqFunctions} on 2026-11-29): the comparable form of each kind, "the same" and the functions over it,
     *  the values typed when the query runs, and a side bound to its rows. */
    private static final List<String> CLEAN_EQUALITY = List.of("lowering/EqForm.java", "lowering/EqSame.java",
            "lowering/EqTagged.java", "lowering/EqOverRows.java",
            // (phase 3, 2026-11-29: the rule's facts about types, stated once -- counted with the clean classes so
            // that what moves out of the old code is still counted)
            "compiler/element/type/EqualityFacts.java");

    /** The lines of the compatibility doors' comparison rules ({@code lowering/AsWritten.java}) and of the relation
     *  they compare by ({@code lowering/KindFamilies.java}): every line of comparison code that is not lite's own
     *  (the user, 2026-11-28: "Why does scalars have any compatibility code in it at all? Feels like we don't have
     *  the proper guards"). Counted apart so that neither number hides in the other; exact, and up only on the
     *  user's word, as {@link #LINES}. First set with the file, the same day: no earlier number to compare with (the
     *  rules were spread through {@code Scalars} and {@code Equalities}, uncounted and counted). 215 with the
     *  comparison families' rules; 314 with the doors' tie rules too (where equal numbers of different types land in
     *  a sort and in max, min, greatest and least: three rules and their four ties flags, moved here from
     *  {@code Scalars} before the file first landed, on the user's "Yes fix the other comparisons" of the same day;
     *  {@code Scalars} is no file of the ledger, so no counted line became uncounted). The number was put to the
     *  user as a new pin needing confirmation, twice, 2026-11-28; the answer: "Let's land this" -- a go for the
     *  landing, not a yes to the number, which is put to the user again by name in the landing report. Confirmed: the
     *  user's "okay" to F5, "slice 7's 314 / 17 / 102" (2026-11-30, step-6b/ONE-EQUALITY-BURNDOWN.md, the F table;
     *  recorded here 2026-12-03 by the re-check of that day's open decisions). */
    private static final int DOORS_RULES_LINES = 314;

    @Test
    void theCodeThatComparesOnlyShrinks() throws IOException {
        int lines = 0;
        for (String file : COMPARISON_CODE) {
            lines += Files.readAllLines(source(file)).size();
        }
        assertTrue(lines <= LINES, "the code that compares two values is " + lines + " lines, over its ceiling of "
                + LINES + ": one equality is reached by deleting the second implementations, never by adding beside"
                + " them -- delete as much as this change adds, or bring the change to the user"
                + " (docs/records/edition-homework/step-6b/ONE-EQUALITY-FINISH-LINE.md)");
        assertEquals(LINES, lines, "the code that compares shrank to " + lines + ": lower the pin in this change, so"
                + " the ledger says what is true");
        int clean = 0;
        for (String file : CLEAN_EQUALITY) {
            clean += Files.readAllLines(source(file)).size();
        }
        assertTrue(clean <= CLEAN_EQUALITY_CEILING, "the clean equality's classes are " + clean + " lines, over their"
                + " ceiling of " + CLEAN_EQUALITY_CEILING + ": up only on the user's own word, quoted beside it");
        long doors = Files.readAllLines(source("lowering/AsWritten.java")).size()
                + Files.readAllLines(source("lowering/KindFamilies.java")).size();
        assertTrue(doors <= DOORS_RULES_LINES, "the compatibility doors' comparison rules are " + doors + " lines,"
                + " over their ceiling of " + DOORS_RULES_LINES + ": up only on the user's own word, quoted beside it");
        assertEquals(DOORS_RULES_LINES, doors, "the doors' comparison rules shrank to " + doors
                + ": lower the pin in this change");
    }

    /** Comparison code MOVED INTO the equality classes from files this ledger never counted (the native rules' file,
     *  the null rules, the list encodings: the census of 2026-11-29 found it there). Newly counted, each at the
     *  lines it arrived with, so the move is seen and what arrived only shrinks; it is no growth of the comparison
     *  code, which left the file it came from by as much. A number moves up on the user's own word alone. */
    private static final java.util.Map<String, Integer> MOVED_IN = java.util.Map.of(
            // contains, in and indexOf, from lowering/Scalars.java (2026-11-29); 369 since 2026-12-05 (the product
            // fixes' audit, S4: a String's contains answers its empty source by Equalities.falseWhereEmpty, the guard
            // it wrote here went)
            "lowering/EqMember.java", 369,
            // != and not(==), from lowering/NullSemantics.java (2026-11-29)
            "lowering/EqNot.java", 145,
            // mode, removeDuplicatesBy, isDistinct (lowering/Scalars.java), uniqueValueOnly (DateShifts), the dedup
            // filter (ListEncodings), 2026-11-29
            "lowering/EqDistinct.java", 110,
            // an enumeration mapped from a column compared by its source values, from lowering/EnumSourceValues.java
            // (deleted), 2026-11-29
            "lowering/EqEnum.java", 112);

    @Test
    void whatMovedIntoTheEqualityClassesOnlyShrinks() throws IOException {
        for (java.util.Map.Entry<String, Integer> moved : MOVED_IN.entrySet()) {
            assertEquals(moved.getValue(), Files.readAllLines(source(moved.getKey())).size(), moved.getKey()
                    + ": the lines of comparison code moved into the equality classes. Lower the pin where it"
                    + " shrank; it grows on the user's word alone.");
        }
    }

    @Test
    void theSecondPathsStayDeleted() throws IOException {
        // (the whole-side comparison's own forms, seven second implementations of "what is this kind compared by",
        // and the test checker's own judging path beside the product's comparison: both zero since 2026-11-29)
        String sides = Files.readString(source("lowering/SideEqualities.java"));
        assertTrue(!sides.contains("enum Form") && !sides.contains("record Pair("), "SideEqualities has a pair form"
                + " again: a kind is compared in ONE place, the lowering's rule -- never by a form of its own here");
        String judge = Files.readString(source("testplan/DatabaseJudge.java"));
        assertTrue(!judge.contains("tp.row(") && !judge.contains("typedPair(") && !judge.contains("typedContains"),
                "the test checker judges a pair by something of its own again: an assert is the product's own"
                        + " comparison of its two sides (DatabaseJudge.theProductsComparison, theProductsMembership)");
        String facts = Files.readString(source("testplan/JudgmentFacts.java"));
        assertTrue(!facts.contains("TypedPair"), "JudgmentFacts has a typed pair again");
    }

    private static Path source(String file) {
        // under the root, or where its files moved (step 9's S5, 2026-11-30: the three testplan/ files of
        // COMPARISON_CODE to test-runner/); compatibility's own under its tree (the one-seam program's build 1 and its
        // audit, 2026-12-04: the door's reads, counted where they landed); fails by name when it is not one declared source
        return file.startsWith("compat/")
                ? SourceFiles.fileWithMoved("compatibility/test-harness/src/main/java/com/legend", file)
                : SourceFiles.fileWithMoved(ROOT, file);
    }
}
