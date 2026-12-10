// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.generators;

import com.legend.builtin.Pure;
import com.legend.model.Function;
import com.legend.model.FunctionDefinition;
import com.legend.model.NativeFunctionDefinition;
import com.legend.model.PackageableElement;
import com.legend.model.SignatureMangle;
import com.legend.parser.GrammarLevel;
import com.legend.door.ModelFromText;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * THE CATALOG AGAINST UPSTREAM (platform architecture untangle, step 1,
 * 2026-09-24) — a measurement, no verdict yet.
 *
 * <p>The native catalog ({@link Pure}) is a copy of upstream declarations. This
 * census reads EVERY function declaration in the pinned upstream trees with our
 * own parser, identifies each by its engine signature id (generated from the
 * declaration, {@link SignatureMangle#mangle}), and classifies, for every FQN the
 * catalog declares:
 * <ul>
 *   <li>EXACT — a catalog overload whose id upstream also declares;</li>
 *   <li>DIVERGENT — a catalog overload at an FQN upstream declares, but with an
 *       id upstream does not have (our transcription differs);</li>
 *   <li>MISSING — an upstream overload at a catalog FQN the catalog lacks;</li>
 *   <li>NOT_UPSTREAM — a catalog FQN upstream does not declare at all (ours, or
 *       gone upstream).</li>
 * </ul>
 * It also counts the standard library's functions (the nine platform roots and
 * the five core_functions_* repositories) the catalog does not declare at all.
 * Rows go to {@code catalog-upstream-diff.tsv}; a file our parser cannot read is
 * counted and named, never silently skipped.
 */
class CatalogUpstreamDiffTest {

    /** One upstream declaration: its id, where it is, and whether it has a body. */
    private record Decl(String id, String fqn, String file, boolean bodied) {
    }

    @Test
    void census() throws IOException {
        Path pure = com.legend.testing.ProgramPaths.rootOf("legend.pure.root");
        Path engine = com.legend.testing.ProgramPaths.rootOf("legend.engine.root");
        // the pinned trees are declared inputs: absence is an error, never a skip
        org.junit.jupiter.api.Assertions.assertTrue(Files.isDirectory(pure) && Files.isDirectory(engine),
                "pinned upstream trees not present: " + pure + ", " + engine);

        // the standard library's files, by exact path (membership, never a name test)
        Set<Path> stdlibFiles = new LinkedHashSet<>();
        for (String r : UpstreamFiles.PLATFORM_ROOTS) {
            stdlibFiles.addAll(pureFiles(pure.resolve(r)));
        }
        for (String r : UpstreamFiles.STDLIB_ENGINE_ROOTS) {
            stdlibFiles.addAll(pureFiles(engine.resolve(r)));
        }

        // every upstream function declaration, per FQN
        Map<String, List<Decl>> upstream = new HashMap<>();
        Set<String> stdlibFqns = new LinkedHashSet<>();
        List<String> unreadable = new ArrayList<>();
        int files = 0;
        for (Path root : List.of(pure, engine)) {
            for (Path f : pureFiles(root)) {
                files++;
                List<PackageableElement> elements;
                try {
                    elements = ModelFromText.parse(Files.readString(f, StandardCharsets.UTF_8),
                            GrammarLevel.LEGEND_PLATFORM).elements();
                } catch (RuntimeException e) {
                    unreadable.add(root.relativize(f) + "\t" + SpecBodyCensusTest.first(e.getMessage()));
                    continue;
                }
                boolean inStdlib = stdlibFiles.contains(f);
                for (PackageableElement el : elements) {
                    if (el instanceof Function fn) {
                        Decl d = new Decl(SignatureMangle.mangle(fn), fn.qualifiedName(),
                                root.getFileName() + "/" + root.relativize(f), el instanceof FunctionDefinition);
                        upstream.computeIfAbsent(fn.qualifiedName(), k -> new ArrayList<>()).add(d);
                        if (inStdlib) {
                            stdlibFqns.add(fn.qualifiedName());
                        }
                    }
                }
            }
        }

        // the catalog, per FQN
        Map<String, List<NativeFunctionDefinition>> catalog = new LinkedHashMap<>();
        for (NativeFunctionDefinition n : Pure.all()) {
            catalog.computeIfAbsent(n.qualifiedName(), k -> new ArrayList<>()).add(n);
        }

        Map<String, Integer> counts = new LinkedHashMap<>();
        for (String k : List.of("EXACT", "DIVERGENT", "MISSING", "NOT_UPSTREAM")) {
            counts.put(k, 0);
        }
        List<String> rows = new ArrayList<>();
        rows.add("kind\tfqn\tcatalog id\tupstream id\tupstream file\tupstream bodied");
        Set<String> divergentFqns = new LinkedHashSet<>();
        Set<String> missingFqns = new LinkedHashSet<>();
        for (var e : catalog.entrySet()) {
            String fqn = e.getKey();
            List<Decl> ups = upstream.getOrDefault(fqn, List.of());
            Map<String, Decl> upIds = new LinkedHashMap<>();
            for (Decl d : ups) {
                upIds.putIfAbsent(d.id(), d);
            }
            Set<String> catIds = new LinkedHashSet<>();
            for (NativeFunctionDefinition n : e.getValue()) {
                catIds.add(SignatureMangle.mangle(n));
            }
            for (String id : catIds) {
                if (ups.isEmpty()) {
                    counts.merge("NOT_UPSTREAM", 1, Integer::sum);
                    rows.add("NOT_UPSTREAM\t" + fqn + "\t" + id + "\t\t\t");
                } else if (upIds.containsKey(id)) {
                    counts.merge("EXACT", 1, Integer::sum);
                } else {
                    counts.merge("DIVERGENT", 1, Integer::sum);
                    divergentFqns.add(fqn);
                    rows.add("DIVERGENT\t" + fqn + "\t" + id + "\t" + String.join(" | ", upIds.keySet())
                            + "\t" + ups.get(0).file() + "\t");
                }
            }
            for (Decl d : upIds.values()) {
                if (!catIds.contains(d.id())) {
                    counts.merge("MISSING", 1, Integer::sum);
                    missingFqns.add(fqn);
                    rows.add("MISSING\t" + fqn + "\t\t" + d.id() + "\t" + d.file() + "\t" + d.bodied());
                }
            }
        }

        // the standard library beyond the catalog
        int stdlibNotInCatalog = 0;
        int stdlibNotInCatalogBodied = 0;
        for (String fqn : stdlibFqns) {
            if (!catalog.containsKey(fqn)) {
                for (Decl d : upstream.get(fqn)) {
                    stdlibNotInCatalog++;
                    if (d.bodied()) {
                        stdlibNotInCatalogBodied++;
                    }
                }
            }
        }

        List<String> out = new ArrayList<>();
        out.add("# catalog vs pinned upstream — " + java.time.LocalDate.now());
        out.add("# upstream files=" + files + " unreadable=" + unreadable.size()
                + " upstream function FQNs=" + upstream.size() + " catalog FQNs=" + catalog.size()
                + " catalog overloads=" + Pure.all().size());
        out.add("# catalog overloads: " + counts + " | FQNs with a DIVERGENT overload=" + divergentFqns.size()
                + " | FQNs with a MISSING overload=" + missingFqns.size());
        out.add("# stdlib declarations at FQNs the catalog does not declare: " + stdlibNotInCatalog
                + " (bodied " + stdlibNotInCatalogBodied + ", native " + (stdlibNotInCatalog - stdlibNotInCatalogBodied) + ")");
        out.addAll(rows);
        out.add("## unreadable upstream files");
        out.addAll(unreadable);
        Files.createDirectories(com.legend.testing.TestOutputs.dir());
        Files.write(com.legend.testing.TestOutputs.file("catalog-upstream-diff.tsv"), out);
        out.subList(0, 4).forEach(System.out::println);

        // THE CATALOG NEVER DIVERGES: every overload it declares is upstream's
        // own declaration, id for id — the catalog may LACK overloads, never
        // restate one differently
        org.junit.jupiter.api.Assertions.assertEquals(0, counts.get("DIVERGENT"),
                "catalog overloads DIVERGE from upstream's declaration — see catalog-upstream-diff.tsv");
        // ours alone: the meta::legend::lite overloads (Pure.Lite)
        org.junit.jupiter.api.Assertions.assertTrue(counts.get("NOT_UPSTREAM") <= NOT_UPSTREAM_MAX,
                "catalog overloads upstream does not declare GREW: " + counts.get("NOT_UPSTREAM"));
        // upstream overloads at catalog FQNs the catalog lacks — what the
        // FQN-level suppressions hide; they leave as declarations come from
        // upstream whole (the untangle, steps 2-4). SHRINK-ONLY.
        org.junit.jupiter.api.Assertions.assertTrue(counts.get("MISSING") <= MISSING_MAX,
                "upstream overloads the catalog lacks GREW: " + counts.get("MISSING") + " > " + MISSING_MAX);
        org.junit.jupiter.api.Assertions.assertTrue(unreadable.size() <= UNREADABLE_MAX,
                "upstream files our parser cannot read GREW: " + unreadable);
    }

    /** Measured 2026-09-24 at legend-engine 4.145.0 / legend-pure 5.99.0 (43); 47 on 2026-10-16: the Cypher island's
     *  four meta::legend::lite natives (timeOf, atTime, instantIn, localIn -- the time-of-day and the zoned date-time
     *  legs, docs/CYPHER_STUDY_2026_10_15.md), declared by Pure.Lite: ours alone by design, never upstream's. 48 on
     *  2026-10-16 (the user's decision, the SQL islands' inline views): meta::legend::lite::inlineView, a lite-internal
     *  desugar native (NativeCatalogGovernanceTest's INTERNAL_DESUGAR, docs/LITE_INVENTION_CENSUS.md). 54 on
     *  2026-10-17 (the Cypher TCK-to-zero program, docs/CYPHER_TCK_TO_ZERO_PLAN_2026_10_17.md; landed by its W2,
     *  W10 and W11 legs without moving this pin, restored by the spec guards' repair): six meta::legend::lite
     *  overloads, ours alone -- elementId's two (a mapped instance's identity, W2), recurse (an unbounded
     *  variable-length pattern's WITH RECURSIVE, W10), isKind, minBy and maxBy (Cypher's orderability over Variants,
     *  W11). The W3 leg's lite random left in the same repair: rand() is upstream's meta::pure::functions::math::random.
     *  56 on 2026-10-18 (the user's decision of that day, the plan's W13 leg 1, docs/CYPHER_STUDY_2026_10_15.md
     *  §12.85): dateTimeOfText and timeOfText, a temporal value in text carriage -- what a nanosecond value leaves
     *  the database as; ours alone, legend-engine carries a date-time in the database's own type. 59 on 2026-10-18 (the
     *  writes design's leg 2, docs/WRITES_DESIGN_2026_10_18.md §4, L1): delete, update and merge, the store writes
     *  beside upstream's write -- lite's user-facing DML over a store table (NativeCatalogGovernanceTest's
     *  LITE_SURFACE); upstream declares no write but write itself. 60 on 2026-10-20 (the writes design's leg 6, §8):
     *  meta::legend::lite::stage, rows computed once into a temporary table of the session for the statements after
     *  (the Cypher island's writes); a lite-internal native, ours alone. 65 on 2026-10-20 (the writes design's leg 5,
     *  §4 L2): writeInstances, mergeInstances, deleteInstances, link and unlink, the class writes over a direct
     *  mapping, which the store resolver writes as L1's statements; ours alone. 66 on 2026-10-22 (merging main into the
     *  Cypher writes branch): main's meta::legend::lite::quotient (57 on 2026-10-18 on main, merging the IQ island's
     *  landing 5), an integer quotient cut toward zero, the database's own integer division -- upstream has none
     *  (legend-pure's divide of integers is a Float). 68 on 2026-10-27 (the user's "do the without/except function",
     *  docs/SEMANTICS_REGISTER.md S113): meta::legend::lite::without's two overloads (select's ColSpec and ColSpecArray
     *  shapes), the relation less the named columns, user-facing (Pure.LITE_SURFACE); upstream has no column drop,
     *  rename's T-Z+V being its only column-subtracting signature. 69 on 2026-10-27 (S114): meta::legend::lite::read, a
     *  row's column through a column spec, typed as the property read; upstream reads a column only as a reflected
     *  Column evaluated on a row. 70 on 2026-11-02 (the user: "Yes array read"; S114 amended): read's ColSpecArray
     *  overload, a row's values in several columns as one list without its empty cells, so the timeseries library's
     *  someValued is one function where it was twelve overloads (an answer's 12-column cap); upstream's ColSpecArray is
     *  names alone and no function of either pinned tree takes a row and one (checked per name 2026-11-02), and a list
     *  literal of [0..1] elements, [$r.a, $r.b], is refused there. 72 on 2026-11-16 (the first full CI on D's stage, the
     *  user's word: "You can bump up the number for the 2 new functions now that we know they are needed"): two
     *  lite-INTERNAL natives (Pure.INTERNAL_DESUGAR), meta::legend::lite::cellText (D1.3: a TDS cell's text, absent where
     *  the cell is empty; permanent: the in-query join skips it, S316) and meta::legend::lite::typeRaise (W5: the
     *  resolver's run-time type dispatch raising its kind; permanent: Pure has no typed raise). 73 on 2026-11-18 (PR
     *  #118 fix round: N2, the in-body assert's default message chosen by the plan's style at lowering; the user's word
     *  "Okay", the same function the user's "raise it" let into Pure.INTERNAL_DESUGAR): meta::legend::lite::
     *  assertFailedText, lite-INTERNAL -- the product's sentence, the compatibility edge's legend-pure "Assert failed". */
    // 73 -> 76 (2026-11-19, A3 of the compatibility program, piece 1; the user's word in the translator session, "Yes to
    // phases 1 guard move", and in the compat owner's session, "Okay approved", ~20:50): meta::legend::lite::sqlSubstring
    // (2 overloads) and sqlPosition (1), SQL's SUBSTRING and POSITION by name for the islands and the ###Relational
    // dynaFunctions -- upstream declares neither
    // 76 -> 78 (2026-11-19, A3, the user's word ~22:20 "Yes to all three" to the guard moves for the engine opt-in,
    // relayed by the compat owner): meta::legend::lite::substringAsGiven's two overloads, lite-INTERNAL and the
    // compiler's own -- the database's own SUBSTRING over the arguments as given, which the legend-engine door's engine
    // rewrite alone writes; upstream declares no such function
    // 78 -> 80 (2026-11-20, A3, the user's word ~07:45 "Okay 1", relayed by the compat owner): meta::legend::lite::
    // substrAsGiven's two overloads, lite-INTERNAL and the compiler's own -- the database's own SUBSTRING over Pure's
    // indexes corrected as legend-engine's processSubstr corrects them, which the legend-engine door's engine rewrite
    // alone writes, for substr and the corrected substring; upstream declares no such function
    // 80 -> 80 (2026-11-23, item 3's S6; the user's Q-C = C1 and Q-S6): meta::legend::lite::assertFailedText replaced one
    // for one by meta::legend::lite::assertRaise(kind), lite-INTERNAL and the compiler's own -- an in-body guard's raise
    // of its assert kind where its caller gives no message; upstream declares no such function
    // 80 -> 76 (2026-11-26, the edition program's step 5): substringAsGiven's and substrAsGiven's four overloads are
    // gone from the catalog -- rules the legend-engine door's table names (lowering.NamedRule), no natives
    // 76 -> 77 (2026-11-27, the edition program's step 6; the user's word that day on the question "should we be strict
    // with 2 table equals and have a separate operator or function for multiset compare?": "Yeah or ~= if want to be
    // cute, or setCompare()"): meta::legend::lite::hasSameElements, user-facing (Pure.LITE_SURFACE) -- two lists' elements
    // or two tables' rows the same in any order, the comparison assertSameElements is judged by, as a value; upstream has
    // the assert alone (docs/SEMANTICS_REGISTER.md S430). The pin's move confirmed by the user the same day ("Two pins
    // fine"); named hasSameElements on their word ("Should it be hasSameElements?")
    // 77 -> 92 (2026-11-28, step 6B's slice 7; the user's words that day, in the slice's plan,
    // docs/records/edition-homework/step-6b/slice-7-PLAN-2026-11-28.md 10.1: "Yes to carrier", "As many functions as
    // needed to make it correct and exact is fine", "Catalog pins are fine"): the compatibility doors' comparisons,
    // fifteen overloads under eleven names of meta::legend::lite (equalAsWritten, equalAsWrittenInPlace, eqAsWritten,
    // containsAsWritten 2, inAsWritten 2, indexOfAsWritten, removeDuplicatesAsWritten 3, and the four orderings typed
    // Any), lite-INTERNAL and the compiler's own -- a comparison in legend-pure's or legend-engine's code is a function
    // of its own that the type-checker calls, where the lowering asked the door at each comparison; upstream has the
    // meaning (it is upstream's own equal and ordering) and no such name
    // 92 -> 96 the same day (the plan's sections 11.2 and 12.1; the user's word in the research session, "Four more
    // functions to be exact for sure"): legend-engine's own memberships, containsAsWrittenInPlace and
    // inAsWrittenInPlace, two overloads each -- defined by legend-engine's equality, which a membership written out
    // as an EXISTS over a table must compare by
    // 96 -> 100 the same day (the user's ruling in the research's closing note: "Yes to the door functions this
    // needs: 19, plus tdsContains's"): tdsContainsAsWritten and tdsContainsAsWrittenInPlace, two overloads each --
    // the equality the store resolver derives from a program's tdsContains is the function's own
    // 100 -> 102 the same day (the second independent audit of the slice, H-B: the same hole in a fourth place):
    // inRelationAsWritten and inRelationAsWrittenInPlace, one overload each -- relation::in is written out as an
    // EXISTS by the same code. On the user's general words above ("As many functions as needed to make it correct and
    // exact is fine", "Catalog pins are fine"); past the count their closing note names, so FLAGGED in the slice's
    // report for their confirmation
    // 102 -> 106 (2026-11-29, the edition program's step 8, "the print rule"; the user's word that day, on being
    // told the four functions raise this count and asked "four markers or two": "Ah okay new functions make sense
    // yes"): the compatibility doors' print markers, one overload each under four names of meta::legend::lite
    // (printedText, printedLines, printedInteger, printedBoolean), lite-INTERNAL and the compiler's own
    // (Pure.DOORS_PRINTS, NativeFn.DoorsPrint) -- where a door takes a print off an assert's side it leaves the
    // print's operand under one of them, typed as what the side answers, so the test planner plans the operand as
    // any side and the run's edge prints its typed rows; never lowered. Upstream has the prints (toString, toCSV)
    // and no such name
    // 106 -> 102 (2026-11-30, the edition program's step 8, part A, a shrink: the four markers are deleted -- a print a
    // door takes off a side is a node of the typed tree, compiler.spec.typed.TypedPrinted, its record the edge's,
    // which the user ruled the right fix for the text note the markers carried: "Have to fix this properly in A")
    // 102 -> 103 (2026-11-30, the edition program's step 8, part B's B6; the user, 2026-11-29: "can we use our rewrite
    // door mechanism to match pure and engine and lite all faithfully at the doors", ruled as one function per
    // meaning through the doors): meta::legend::lite::sqlTrim, SQL's TRIM by name (the spaces), lite-INTERNAL, which
    // the #SQL and #IQ islands write so that Pure's trim takes Pure's meaning -- as sqlSubstring and sqlPosition.
    // Upstream has the meaning (the SQL language's trim) and no such name
    // 103 -> 116 (2026-12-02, the one-edition proof; landed with L3, an approved kind under item 22 (3) of the plan of record): the
    // editions' functions, lite-INTERNAL, which the type-checker writes for an edition's meaning and the planner
    // settles (substring, divide, cast, trim and parseDecimal "as the database", the plain functions they settle into,
    // and sortKeepingTies) -- Pure.EDITIONS_FUNCTIONS. Upstream has the meanings and no such names
    // 116 -> 113 (2026-12-02, the user's ruling "Agree with fixing parseDecimal in engine mode using option A"): the
    // three parseDecimal functions deleted (parseDecimalAsTheDatabase, parseDecimalOfTheDatabase,
    // parseDecimalAsDecimal52); parseDecimal is Pure's exact parse in every edition, register S365
    // 113 -> 179 (2026-12-03, L4 of the one-edition program, an approved kind under item 22 (3) of the plan of record):
    // the editions' functions, lite-INTERNAL, for the rows of the doors' tables L4 deleted (EditionTable, NamedRule,
    // EngineTable, PureTable) -- legend-engine's database meanings, "as the database" where the type-checker writes them
    // and "of the database" where the planner settles them (dateDiff, round, substr, splitPart, the casts and texts of a
    // Float, a date-time and a Decimal, the parses, acos/asin/sqrt, rem, quotient, range, slice, toOne, indexOf, the bit
    // shifts, isNumeric); the extremes that keep a tie's own element (maxKeepingTies, minAsAFold, minAsASort,
    // greatestKeepingTies, leastKeepingTies) and max and min of two as the database's CASE; legend-engine's equality
    // under LEGACY_SQL_NULL_UNSAFE_EQUALS (equalOfTheDatabase, the planner's, with the flags); the texts that write an
    // empty value (cellTextWritingEmpty, makeStringWritingEmpty); parseJsonLeniently; and the two facts of a written
    // text (textHasNoCasedLetter, textIsPlainDecimal): 66 overloads, Pure.EDITIONS_FUNCTIONS. Upstream has the meanings
    // and no such names
    // 179 -> 181 (2026-12-03, C10 and C11 of the one-edition program, 0784e1c; the user's rulings "Okay let's do it",
    // 2026-12-03, to the change, and "Okay", 2026-12-04, to this ceiling, piece 1's batch 2, B9): two texts legend-pure's
    // edition, and legend-engine's outside a store query, write for a written DateTime --
    // meta::legend::lite::dateTimeTextAsPure(DateTime[1]):String[1] in place of toString, and
    // meta::legend::lite::formatAsPure(String[1], Any[*]):String[1] in place of format (a written DateTime in a %s or
    // bare %t slot). Both lite-INTERNAL, Pure.EDITIONS_FUNCTIONS and Pure.WRITTEN_IN_PLACE_OF_A_CALL: written by the
    // type-checker alone, in place of the call the code wrote, for an edition's meaning. Upstream has the meaning
    // (legend-pure's printing of a DateTime) and no such names
    // 181 -> 182 (2026-12-05, the honest-verdicts build's part 2, M1; the user's ruling of that day, "Yes on the new
    // function", docs/records/honest-verdicts-2026-12-05/RULINGS.md on claude/c07-wip-z7trsb, 792e84a9):
    // meta::legend::lite::castAsDeclared's String target, its own overload (lite-INTERNAL, the normalizer's), so an
    // edition's row can name it -- a real cast to the declared String in lite's and legend-pure's editions, the wire
    // cast in legend-engine's; upstream declares no such function. Its one-argument form (value) where the question was
    // worded (value, type:String[1]): the user's ruling of 2026-12-05, "Yes on cast if it's the same idea we agreed
    // earlier", RULINGS.md item 8 (9fc5e836), beside item 1
    // 182 -> 183 (2026-12-05, the honest-verdicts build's confirming audit, S4; the user's ruling "Yes to both +1s",
    // RULINGS.md item 17): meta::legend::lite::typeAsDeclared's String target, its own overload (lite-INTERNAL, the
    // normalizer's), so an edition's row can name it -- a String property read through a JOIN from a column of another
    // kind: the cast to the text in lite's and legend-pure's editions, the bare read in legend-engine's; upstream
    // declares no such function
    // 183 -> 186 (2026-12-06, the setup-SQL build (2B), the user's ruling "1 accept 2 accept 3 accept 4 accept", item 25
    // of RULINGS.md (docs/records/honest-verdicts-2026-12-05/, on claude/c07-wip-z7trsb at 6179dcb7)): the three
    // overloads of meta::legend::lite::executeInDbAsTheDatabaseHolds, legend-engine's executeInDb as its edition rows
    // name it (ruling 7, 2026-12-05) -- compiler-own, upstream declares no such function
    // 186 -> 187 (2026-12-10, #198, the extends shape per edition; the user's words on the design, "Let's do the table
    // fix", relayed by the orchestrator, whose go named this move: "Native census counts that move up by one each get a
    // dated note naming this task and the user's words"): meta::legend::lite::ownMainTableOfExtendingSet, the
    // normalizer's marker on an extending set that names its own ~mainTable -- refused in lite's and legend-pure's
    // editions, erased in legend-engine's (compiler.spec.edition.ExtendedMainTables); upstream declares no such function
    private static final int NOT_UPSTREAM_MAX = 187;
    private static final int MISSING_MAX = 191;
    private static final int UNREADABLE_MAX = 16;

    private static List<Path> pureFiles(Path root) throws IOException {
        try (Stream<Path> walk = Files.walk(root)) {
            return walk.filter(p -> p.toString().endsWith(".pure")).sorted().toList();
        }
    }
}
