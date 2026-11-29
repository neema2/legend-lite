// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ONE EQUALITY, THE GUARD, AS A RATCHET (the one-equality plan's phase 3, 2026-11-29; the user: "How do we make this
 * actually real one equality for real?"). The finish line is that ONLY the equality classes write a comparison of the
 * user's values into SQL. This test holds the road to it: every place outside them that writes an equality, a
 * membership, a distinct or a same-values instruction is counted, file by file, and pinned. A count may only go
 * down; a file that is not listed may write none. So no new comparison can be written beside the rule, and each step
 * of the build shrinks a list the build enforces.
 *
 * <p>Above each pinned file is what the census of 2026-11-29 found in it, site by site, BEFORE the moves of that
 * day: comparisons of the user's values (which must come to call the rule), of the plan's own bookkeeping, in the
 * store's language (a mapping's join, a key match), a compatibility door's, and places that read a comparison's
 * shape. The files with the most of the user's values are the OLD equality code -- {@code Equalities}, {@code
 * TaggedLists}, {@code SideEqualities}, {@code VerdictSql} -- which folds into the equality classes; table
 * operations ({@code distinct}, group keys, quantifiers, pivots) are the database's own until they are ruled.
 *
 * <p>The count is of the code's text and cannot tell a comparison of the user's values from one of the plan's own
 * bookkeeping (a tag, a size, a position against a literal lite wrote): {@code
 * docs/records/edition-homework/step-6b/comparison-sites-census-2026-11-29.tsv} sorts every site by hand (50 of the
 * user's values outside the equality classes, in 15 files, the day this was written). The bookkeeping sites leave the
 * list when they are written through one helper; the user's sites when they call the rule.
 *
 * <p>Outside {@code sql/} every mention of a comparing instruction counts; in the dialects, whose render arms name
 * the instructions they render, only a CONSTRUCTION does ({@code Call.of(SqlFn.EQUAL, ...)}): a dialect that builds a
 * comparison of its own is a second equality too (the census: {@code SameValuesForm}, {@code CarrierStrategies}).
 */
@Tag("guardrail")
class OneEqualityGuardTest {

    private static final String ROOT = "core/src/main/java/com/legend";

    private static final String INSTRUCTIONS = "EQUAL|NOT_EQUAL|NULL_SAFE_EQUAL|NULL_SAFE_NOT_EQUAL|IS_DISTINCT_FROM"
            + "|IN|LIST_POSITION|LIST_DISTINCT|ALL_DISTINCT|SAME_IN_ORDER|SAME_IN_ANY_ORDER|LIST_MODE"
            // (a map's lookup compares the sought key with the map's: seen since 2026-11-29, phase 4)
            + "|MAP_EXTRACT";
    private static final String NODES = "new SqlExpr\\.(?:Membership|InSubquery|Quantified)\\(";
    private static final Pattern MENTIONS = Pattern.compile("SqlFn\\.(?:" + INSTRUCTIONS + ")\\b|" + NODES);
    private static final Pattern BUILDS =
            Pattern.compile("Call\\.of\\(\\s*SqlFn\\.(?:" + INSTRUCTIONS + ")\\b|" + NODES);

    /** The equality classes: where a comparison of the user's values belongs. */
    private static final Set<String> EQUALITY_CLASSES = Set.of("lowering/EqForm.java", "lowering/EqSame.java",
            "lowering/EqTagged.java", "lowering/EqOverRows.java", "lowering/EqMember.java",
            "lowering/EqNot.java", "lowering/EqDistinct.java", "lowering/EqEnum.java");

    /** Every other file outside {@code sql/} that mentions a comparing instruction, and how often (2026-11-29: 220
     *  in 43 files). Shrink-only: a number moves up on the user's own word alone. */
    private static final Map<String, Integer> OUTSIDE = Map.ofEntries(
            // (the census: the plan's own 1)
            Map.entry("edge/EdgeLoweringForms.java", 1),
            // (the census: a door 1, reads a comparison 1)
            Map.entry("edge/InProtocol.java", 2),
            // (the census: a door 2, reads a comparison 5)
            Map.entry("edge/PlanEnumForm.java", 5),
            // (the census: the plan's own 1)
            Map.entry("edge/PureDateTimePrint.java", 1),
            // (the census: the plan's own 1, the store's language 4)
            Map.entry("edge/TestDataFetches.java", 5),
            // (the census: the plan's own 3)
            Map.entry("executionplan/MirJson.java", 3),
            // (the census: a door 1)
            Map.entry("lowering/AsWritten.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/AsorReaders.java", 1),
            // (the census: the user's values 2, the plan's own 3)
            Map.entry("lowering/CalendarAgg.java", 5),
            // (the census: the plan's own 2)
            // 2 -> 3 (2026-11-29: the guard now sees a map's lookup, MAP_EXTRACT; no site is new -- a printed
            // record's field read by its name, the plan's own)
            Map.entry("lowering/CanonicalRenderSql.java", 3),
            // (the census: the user's values 1, the plan's own 3)
            Map.entry("lowering/CollectionLanes.java", 3),
            // (the census: the plan's own 1)
            Map.entry("lowering/CollectionRelations.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/DateCtorRule.java", 1),
            // 3 -> 1 (2026-11-29: mode, removeDuplicatesBy, isDistinct, uniqueValueOnly, the dedup filter moved to EqDistinct)
            // (the census: the user's values 2, the plan's own 1)
            Map.entry("lowering/DateShifts.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/DecimalKindRules.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/Dedup.java", 1),
            // (lowering/EnumSourceValues.java 4 -> gone, 2026-11-29: moved whole to the equality classes, EqEnum)
            // (the census: the user's values 15, the plan's own 2, reads a comparison 7)
            Map.entry("lowering/Equalities.java", 22),
            // (the census: the plan's own 1)
            Map.entry("lowering/Fold.java", 1),
            // (the census: reads a comparison 1, unsure 1)
            Map.entry("lowering/GraphAggDecorrelate.java", 2),
            // (the census: the user's values 2, reads a comparison 1)
            Map.entry("lowering/InstanceEquality.java", 2),
            // (the census: reads a comparison 3)
            Map.entry("lowering/KeyedCounts.java", 5),
            // (the census: the user's values 2)
            Map.entry("lowering/KeyedPivot.java", 1),
            // (the census: the plan's own 2)
            Map.entry("lowering/LetBinding.java", 2),
            // (lowering/ListEncodings.java 2 -> 0, 2026-11-29: its comparisons moved to the equality classes, EqDistinct)
            // (the census: the plan's own 1)
            Map.entry("lowering/ListRules.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/LiteralSpelling.java", 1),
            // 9 -> 7 (2026-11-29: hasSameElements over lists typed at run time moved to EqTagged)
            // (the census: the user's values 7, the plan's own 5, reads a comparison 1, unsure 1)
            Map.entry("lowering/Lowerer.java", 7),
            // (the census: the user's values 1, the plan's own 1)
            Map.entry("lowering/MixedEncoding.java", 2),
            // (the census: the plan's own 1)
            Map.entry("lowering/NamedRules.java", 1),
            // (lowering/NullSemantics.java 7 -> 0, 2026-11-29: != and not(==) moved whole to the equality classes, EqNot)
            // (the census: the user's values 1)
            Map.entry("lowering/Pivots.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/ProductRelationText.java", 1),
            // (the census: the user's values 4, reads a comparison 1)
            Map.entry("lowering/RelationPredicates.java", 4),
            // 26 -> 18 (2026-11-29: contains, in and indexOf moved whole to the equality classes, EqMember)
            // 18 -> 12 (2026-11-29: mode, removeDuplicatesBy, isDistinct, uniqueValueOnly, the dedup filter moved to EqDistinct)
            // (the census: the user's values 13, the plan's own 11, the store's language 2)
            // 12 -> 13 (2026-11-29: the guard now sees a map's lookup, MAP_EXTRACT; no site is new -- the lookup of
            // a map whose keys are their own form, where the database's comparison is the rule; a key with a form of
            // its own is found by EqSame.overMapKeys)
            Map.entry("lowering/Scalars.java", 13),
            // (the census: the user's values 5, the plan's own 18)
            Map.entry("lowering/SideEqualities.java", 22),
            // (the census: the plan's own 1)
            Map.entry("lowering/SnapshotEnvelope.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/SqlPostProcessors.java", 1),
            // (the census: the user's values 11, the plan's own 21)
            Map.entry("lowering/TaggedLists.java", 32),
            // (the census: the plan's own 1)
            Map.entry("lowering/ToOneGuard.java", 1),
            // (the census: the plan's own 1)
            Map.entry("lowering/ValueCollections.java", 1),
            // (the census: the user's values 6, the plan's own 9, reads a comparison 1)
            Map.entry("lowering/VerdictSql.java", 17),
            // (the census: the user's values 1, the plan's own 13, the store's language 4)
            Map.entry("testdatagen/TestDataPlanner.java", 15));

    /** The passes over the built SQL ({@code sql/}, the dialects apart) that BUILD a comparison: each re-homes an
     *  equality the lowering wrote (the census: an enumeration's value table, an EXISTS turned into a join). */
    private static final Map<String, Integer> PASSES = Map.ofEntries(
            // (the census: the user's values 2, the store's language 1, reads a comparison 3)
            Map.entry("sql/EnumValueTables.java", 1),
            // (the census: reads a comparison 2, unsure 2)
            Map.entry("sql/ExistsJoins.java", 1),
            // (the census: the plan's own 3)
            Map.entry("sql/SqlRewriter.java", 3));

    /** The dialect files that BUILD a comparison of their own, and how often (2026-11-29: 28 in 15 files). */
    private static final Map<String, Integer> DIALECTS = Map.ofEntries(
            Map.entry("sql/dialect/AsOfAsPick.java", 1),
            // (the census: reads a comparison 2)
            Map.entry("sql/dialect/CarrierStrategies.java", 5),
            Map.entry("sql/dialect/Databricks.java", 1),
            Map.entry("sql/dialect/DateTimeCanonText.java", 1),
            // (the census: reads a comparison 2)
            Map.entry("sql/dialect/DuckDb.java", 1),
            Map.entry("sql/dialect/FloatShortestText.java", 5),
            Map.entry("sql/dialect/LateralExplodeToUnion.java", 1),
            Map.entry("sql/dialect/MongoDbPipeline.java", 1),
            // (the census: reads a comparison 1)
            Map.entry("sql/dialect/OuterJoinResidualsAsMatches.java", 1),
            Map.entry("sql/dialect/PivotAsGroupBy.java", 1),
            // (the census: reads a comparison 1)
            Map.entry("sql/dialect/SQLite.java", 1),
            Map.entry("sql/dialect/SameValuesForm.java", 6),
            // (the census: reads a comparison 1)
            Map.entry("sql/dialect/Snowflake.java", 1),
            Map.entry("sql/dialect/WholePartitionOrderedSets.java", 1),
            Map.entry("sql/dialect/WindowAggregatesAsCorrelated.java", 1));

    @Test
    void onlyTheEqualityClassesWriteAComparison_everyOtherPlaceIsPinnedAndOnlyShrinks() throws IOException {
        List<String> over = new ArrayList<>();
        int scanned = 0;
        for (Path f : SourceFiles.under(ROOT)) {
            if (!f.toString().endsWith(".java")) {
                continue;
            }
            scanned++;
            // ('/' always, and relative to the walk's root: CarrierPurityRatchetTest says why)
            String rel = SourceFiles.rel(ROOT, f);
            rel = rel.startsWith("/") ? rel.substring(1) : rel;
            boolean dialect = rel.startsWith("sql/dialect/");
            // (sql/ itself declares the instructions and rebuilds nodes it copies: there, as in the dialects, only
            // a construction counts)
            boolean pass = rel.startsWith("sql/") && !dialect;
            if (EQUALITY_CLASSES.contains(rel)) {
                continue;
            }
            int n = 0;
            Matcher m = (dialect || pass ? BUILDS : MENTIONS).matcher(Files.readString(f));
            while (m.find()) {
                n++;
            }
            int pin = (dialect ? DIALECTS : pass ? PASSES : OUTSIDE).getOrDefault(rel, 0);
            if (n > pin) {
                over.add(rel + ": " + n + " (pin " + pin + ")");
            } else if (n < pin) {
                System.out.println("[one-equality-guard] " + rel + " shrank to " + n + " (pin " + pin
                        + "): tighten the pin");
            }
        }
        GuardCoverage.assertFloor("OneEqualityGuardTest", scanned, 1_100);
        assertTrue(over.isEmpty(), "one equality: a comparison is written outside the equality classes where none"
                + " was pinned, or more often than pinned. A comparison of the user's values belongs to the equality"
                + " classes (lowering/Eq*.java): call the rule there. A comparison of the plan's own bookkeeping is"
                + " named in the census. Over their pins:\n  " + String.join("\n  ", over));
    }
}
