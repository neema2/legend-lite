// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaConstructorCall;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * NO PLACEMENT BY DEFAULT AFTER THE TYPE-CHECKER (the placement-pass build, 2026-12-07; the orchestrator's ruling
 * (ii) of that day, on invariant 4 of AGENTS.md: a call whose placement mark a rebuild dropped would be decided by the
 * one placement pass as placed inside a store query, a silent wrong answer). Read from the compiled classes of the
 * core's jars: in the store resolver, the planner, the inliner and the placement pass, a typed call
 * ({@code compiler.spec.typed.TypedNativeCall}) is made only through a method that names its placement --
 * {@code mintedInside}, {@code placedAs}, {@code placedOutside}, or a rewrite of a call that keeps it ({@code with},
 * {@code calling}, {@code withChildren}) -- and a slice ({@code TypedSlice}) through {@code rebuilt}, which carries
 * the slice's own mark, or {@code mintedInside}; never through a constructor (the canonical one took a guessed literal
 * until the audit of the placement-pass build, 2026-12-07). Pinned at 0, and bitten by a planted class
 * ({@link #theGuardBitesAPlantedDefault}).
 *
 * <p>AN UNMARKED CALL IS NO DEFAULT (the orchestrator's ruling (ii), as the audit of that build, 2026-12-07, held it):
 * a call made from another carries that call's mark ({@code placedAs}), and {@code mintedInside} -- a call placed
 * inside a store query with no call of the code's standing in it -- is written only at the sites {@link #MINTED_INSIDE}
 * lists, each with its reason, so a new one fails the build ({@link #mintedInsideOnlyAtTheListedSites}). The audit's
 * BLOCKER 1 was such a site: an equality a membership stands for, minted inside where the membership was placed
 * outside.
 */
@Tag("guardrail")
class NoDefaultPlacementTest {

    /** Each placed type, to the number of parameters of the one constructor that states the placement, or -1 where
     *  none does: a call's placement shares its one component of notes with what its code wrote
     *  ({@code TypedNativeCall.Notes}), so a constructor handed {@code c.written()} would drop it -- a call is made only
     *  through the methods that name its placement. */
    private static final Map<String, Integer> CANONICAL = Map.of(
            "com.legend.compiler.spec.typed.TypedNativeCall", -1,
            "com.legend.compiler.spec.typed.TypedSlice", -1);

    /** The packages after the type-checker, held whole. */
    private static final List<String> PACKAGES = List.of("com.legend.resolver.", "com.legend.planner.");

    /** The inliner and the placement pass. */
    private static final Set<String> CLASSES = Set.of("com.legend.compiler.spec.UserCallInliner",
            "com.legend.compiler.spec.edition.EditionPass", "com.legend.compiler.spec.edition.OutsideAStoreQuery",
            "com.legend.compiler.spec.edition.OfTheDatabase");

    private static final int PIN = 0;

    /** Why a call is minted inside a store query at a site: no call of the code's stands in it. */
    private static final String FIXED = "a fixed function the resolver writes into the store query's own shape (a key"
            + " equality, a join or dispatch test, an EXISTS or emptiness wrapper, a fold of conditions, a key's text):"
            + " no call of the code's stands in it, and its meaning does not depend on where it runs";

    /** Why the inliner mints a native call inside a store query from a user call. */
    private static final String USER_CALL = "a native call made from a user call (an implementation's intrinsic or"
            + " form): a user call carries no mark, and the inliner reduces it before the placing places mark";

    /** Why the resolver mints a slice inside a store query from a class extent's {@code at(k)}. */
    private static final String EXTENT_ROW = "the k-th row of a class extent, the store query's own slice: the at(k) it"
            + " stands for reads a store, so it is inside a store query by construction";

    /** THE SITES THAT MINT A CALL INSIDE A STORE QUERY, "class#method" (a lambda's by the method it is written in) to
     *  how many calls it writes and why. A site leaves the list by carrying a mark ({@code placedAs}) or by deletion;
     *  a site joins it only with its reason, read here. */
    private static final Map<String, Site> MINTED_INSIDE = Map.ofEntries(
            Map.entry("com.legend.compiler.spec.UserCallInliner#inlineCall", new Site(1, USER_CALL)),
            fixed("com.legend.compiler.spec.UserCallInliner#literalArms", 2),
            fixed("com.legend.resolver.AssociationJoins#andCorrelatedIntoCondition", 1),
            fixed("com.legend.resolver.AssociationJoins#boolCall", 1),
            fixed("com.legend.resolver.AssociationJoins#pkEqualityCond", 2),
            fixed("com.legend.resolver.CastReRoot#reRoot", 2),
            fixed("com.legend.resolver.ChainDispatch#castGateFilter", 1),
            fixed("com.legend.resolver.ChainDispatch#chainMatchAsUnion", 2),
            fixed("com.legend.resolver.ChainDispatch#ifAsUnion", 2),
            fixed("com.legend.resolver.ChainDispatch#typeRaise", 1),
            fixed("com.legend.resolver.ChainNormalizer#identityCondition", 1),
            fixed("com.legend.resolver.ChainNormalizer#keyIdentity", 1),
            fixed("com.legend.resolver.ClassSources#wholeSourceStep", 2),
            fixed("com.legend.resolver.ClassWrites#held", 2),
            fixed("com.legend.resolver.CorrelatedSubselects#witnessPred", 1),
            fixed("com.legend.resolver.ElementReferences#elementRowByKey", 1),
            fixed("com.legend.resolver.FlattenOps#coalesceThreadedReads", 1),
            fixed("com.legend.resolver.GraphEmission#andFold", 1),
            fixed("com.legend.resolver.GraphEmission#chainedDerivedChild", 1),
            fixed("com.legend.resolver.GraphEmission#enumPrefixed", 1),
            fixed("com.legend.resolver.ImportDataFlowAppend#appendThreads", 1),
            fixed("com.legend.resolver.JsonSourceFrame#frame", 2),
            fixed("com.legend.resolver.ObjectReferenceArms#runtimeRefMembership", 2),
            fixed("com.legend.resolver.ObjectReferenceDecode#walk", 1),
            fixed("com.legend.resolver.Pipelines#onFormRelocate", 1),
            fixed("com.legend.resolver.StackBuilder#orOverRoutes", 1),
            fixed("com.legend.resolver.StackBuilder#plainPredicate", 1),
            fixed("com.legend.resolver.StackBuilder#strictPredicate", 1),
            Map.entry("com.legend.resolver.StoreResolver#collectOpChain", new Site(1, EXTENT_ROW)),
            fixed("com.legend.resolver.StoreResolver#identityText", 3),
            fixed("com.legend.resolver.Substitution#aggReadExpr", 1),
            fixed("com.legend.resolver.Substitution#appliedWhereItHoldsAValue", 1),
            fixed("com.legend.resolver.Substitution#boolFold", 1),
            fixed("com.legend.resolver.Substitution#pkMembership", 4),
            fixed("com.legend.resolver.Substitution#rewriteCallArms", 1),
            fixed("com.legend.resolver.Substitution#witnessTest", 1),
            fixed("com.legend.resolver.SyntheticHeads#andExpr", 1),
            fixed("com.legend.resolver.SyntheticHeads#andMerge", 1),
            fixed("com.legend.resolver.SyntheticHeads#positionalRows", 1),
            fixed("com.legend.resolver.TemporalFrame#cmpCall", 1),
            fixed("com.legend.resolver.TemporalFrame#dateCmpCall", 1),
            fixed("com.legend.resolver.TemporalFrame#outerDatedWindowCond", 2),
            fixed("com.legend.resolver.TemporalFrame#stampWithBlock", 1)
    );

    record Site(int count, String reason) {
    }

    private static Map.Entry<String, Site> fixed(String site, int count) {
        return Map.entry(site, new Site(count, FIXED));
    }

    @Test
    void afterTheTypeCheckerNoCallOrSliceIsPlacedByDefault() {
        JavaClasses core = coreClasses();
        Set<String> found = defaults(core);
        assertEquals(PIN, found.size(), "a call or slice placed by default after the type-checker: " + found);
        for (String c : List.of("com.legend.resolver.StoreResolver", "com.legend.resolver.Substitution",
                "com.legend.planner.BodyPlanner", "com.legend.compiler.spec.UserCallInliner",
                "com.legend.compiler.spec.edition.EditionPass")) {
            assertTrue(core.contain(c), "the import holds " + c);
        }
    }

    @Test
    void mintedInsideOnlyAtTheListedSites() {
        Map<String, Integer> listed = new java.util.TreeMap<>();
        MINTED_INSIDE.forEach((site, why) -> listed.put(site, why.count()));
        assertEquals(listed, mintedInside(coreClasses()), "a call minted inside a store query at a site not listed, or a"
                + " listed site gone (carry the source call's mark with placedAs, or list the site with its reason)");
    }

    /** A rebuild keeps the mark, and the pass's decision keeps it too (the audit of the placement-pass build,
     *  2026-12-07: a slice's meaning and a call's decision dropped it, so a decided call read as one placed inside). */
    @Test
    void everyRebuildKeepsTheMark() {
        com.legend.compiler.element.type.ExprType one = com.legend.compiler.element.type.ExprType.one(
                com.legend.compiler.element.type.Type.Primitive.INTEGER);
        var lit = new com.legend.compiler.spec.typed.TypedCInteger(1, one);
        var slice = new com.legend.compiler.spec.typed.TypedSlice(lit, lit, lit, one,
                com.legend.compiler.spec.typed.TypedSlice.OF_A_LIST).placedOutside();
        assertTrue(slice.meaning(com.legend.compiler.spec.typed.TypedSlice.OF_A_RELATION).outside());
        assertTrue(slice.decided().outside() && !slice.decided().undecided() && slice.undecided());
        assertTrue(slice.rebuilt(lit, lit, lit, one, slice.function()).outside());
        assertTrue(((com.legend.compiler.spec.typed.TypedSlice) slice.withChildren(List.of(lit, lit, lit))).outside());
        assertTrue(((com.legend.compiler.spec.typed.TypedSlice) slice.withInfo(one)).outside());
    }

    /** A planted resolver class making a call through a constructor that defaults its placement. */
    @Test
    void theGuardBitesAPlantedDefault() {
        Set<String> found = defaults(new ClassFileImporter().importClasses(
                com.legend.resolver.PlantedDefaultPlacement.class));
        assertTrue(found.stream().anyMatch(f -> f.contains("TypedNativeCall")), "a defaulted call unseen: " + found);
        assertTrue(found.stream().anyMatch(f -> f.contains("TypedSlice") && f.contains("(6 parameters)")),
                "a slice's canonical constructor, handed a guess, unseen: " + found);
        assertEquals(Map.of("com.legend.resolver.PlantedDefaultPlacement#mintedFromACall", 1),
                mintedInside(new ClassFileImporter().importClasses(com.legend.resolver.PlantedDefaultPlacement.class)),
                "an unlisted site minting a call inside a store query unseen");
    }

    /** Each site in scope that mints a call or slice inside a store query and leaves it there, "class#method" to its
     *  count: the method's calls of {@code mintedInside} less its calls of {@code placedAs}, which carry a source call's
     *  mark onto what was minted ({@code X.mintedInside(..).placedAs(from)}). (A {@code placedAs} on a rebuild that is
     *  no mint would hide one mint of its method: none does today, and the list's counts are exact.) */
    static Map<String, Integer> mintedInside(JavaClasses classes) {
        Map<String, Integer> out = new java.util.TreeMap<>();
        for (JavaClass c : classes) {
            String top = c.getName().contains("$") ? c.getName().substring(0, c.getName().indexOf('$')) : c.getName();
            if (!CLASSES.contains(top) && PACKAGES.stream().noneMatch(top::startsWith)) {
                continue;
            }
            for (var call : c.getMethodCallsFromSelf()) {
                boolean mint = call.getName().equals("mintedInside");
                if ((mint || call.getName().equals("placedAs"))
                        && CANONICAL.containsKey(call.getTargetOwner().getName())) {
                    String method = call.getOrigin().getName();
                    // a lambda by the method it is written in (javac's lambda$<method>$<n>)
                    if (method.startsWith("lambda$")) {
                        method = method.substring("lambda$".length(), method.lastIndexOf('$'));
                    }
                    out.merge(top + "#" + method, mint ? 1 : -1, Integer::sum);
                }
            }
        }
        out.values().removeIf(n -> n <= 0);
        return out;
    }

    /** Each construction, by a class in scope, of a placed type through a constructor that defaults its placement. */
    static Set<String> defaults(JavaClasses classes) {
        Set<String> out = new TreeSet<>();
        for (JavaClass c : classes) {
            String top = c.getName().contains("$") ? c.getName().substring(0, c.getName().indexOf('$')) : c.getName();
            if (!CLASSES.contains(top) && PACKAGES.stream().noneMatch(top::startsWith)) {
                continue;
            }
            for (JavaConstructorCall call : c.getConstructorCallsFromSelf()) {
                Integer canonical = CANONICAL.get(call.getTargetOwner().getName());
                if (canonical != null && call.getTarget().getRawParameterTypes().size() != canonical) {
                    out.add(c.getName() + " -> " + call.getTargetOwner().getSimpleName() + " ("
                            + call.getTarget().getRawParameterTypes().size() + " parameters) at line "
                            + call.getLineNumber());
                }
            }
        }
        return out;
    }

    /** The core's jars, as {@code //core:guardrails} lists them ({@code legend.product.jars}: {@code :core_jars}). */
    private static JavaClasses coreClasses() {
        List<java.util.jar.JarFile> jars = new java.util.ArrayList<>();
        try {
            for (java.nio.file.Path jar : com.legend.testing.Runfile.listed("legend.product.jars")) {
                jars.add(new java.util.jar.JarFile(jar.toFile()));
            }
        } catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
        return new ClassFileImporter().importJars(jars);
    }
}
