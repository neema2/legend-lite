// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.SourceFiles;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

/**
 * THE PARKED-WORK LEDGER (2026-09-15). Work deliberately NOT done yet is
 * recorded in {@code docs/PARKED_WORK_LEDGER.md} — one row per item, each
 * with the date, who parked it, why, the cost of leaving it parked, and the
 * acceptance test that closes it — and every row is ANCHORED here.
 *
 * <p>An anchor is a mechanical fact about today's code that holds only while
 * the item is still parked: the wall a missing capability raises, the single
 * call site a missing pass would displace. It turns "we'll remember" into a
 * red test. When the situation changes — someone builds the capability, or
 * the shape drifts — this goes red and the row must be CLOSED or restated in
 * the same commit.
 *
 * <p>A green anchor is not approval: each row is a debt with a stated price.
 * Rows leave by being fixed, never by being loosened.
 */
@Tag("guardrail")
class ParkedWorkLedgerTest {

    /** Ledger row id &rarr; (what the anchor matches, the product files that
     * may contain it). The file LIST is the pin: a new site, a removed site
     * or a moved site all fail. */
    private static final Map<String, Anchor> REGISTER = new TreeMap<>(Map.ofEntries(
            // PARK-1: cross-store associations require ONE shared predicate;
            // the engine's model is per-end. The wall is the anchor, and its
            // two sites also pin the duplicated implementation.
            Map.entry("PARK-1 xstore per-end predicates",
                    new Anchor("has direction-specific conditions",
                            List.of("MappingNormalizer.java", "XStorePureEnds.java"))),
            // PARK-2: no common-subexpression pass in the normal lowering
            // path, so a union read twice is built twice. The CTE builder is
            // reachable ONLY from the opt-in parity post-processor.
            Map.entry("PARK-2 union common-subexpression pass (call site)",
                    new Anchor("extractSubqueriesAsCtes\\(", List.of("SqlPostProcessors.java"))),
            // leg 3.1 (2026-09-18): VerdictSql builds a WITH too — the
            // database-mode verdict statement (two side CTEs + one verdict
            // row), NOT a common-subexpression pass; PARK-2 stays parked
            // leg 3.4 step 2 (2026-09-20): SqlWith.prepend hoists a statement's
            // frame CTEs to its head — a construction helper, not a pass
            // 2026-10-11 (BigQuery's burn-down, the recursive fold CTE): SqlRewriter's
            // copy-on-write rebuilds a WITH through SqlWith.with, which carries
            // its new recursive flag — the construction moved into SqlWith.java,
            // still no common-subexpression pass; PARK-2 stays parked
            // 2026-10-18, the plan path program's step 1b (docs/PLAN_PATH_PROGRAM_2026_10_17.md §3): MirJson.readQuery rebuilds a WITH from the plan's JSON (the typed tree read
            // back), no common-subexpression pass; PARK-2 stays parked
            Map.entry("PARK-2 union common-subexpression pass (construction)",
                    new Anchor("new SqlWith\\(", List.of("MirJson.java", "SqlWith.java"))),
            // PARK-3: the relational toString renders as the DATABASE's cast
            // in the engine; ours passes through to pure's ISO form. The
            // obvious arm collapses multiplicity (it LOST a corpus row), so
            // NOTHING dispatches on the member — that is the anchor.
            // Restated 2026-10-06 (the build rebuild's Phase 2): the platform's
            // decisions left the generated registry for DynaFnDecisions, which
            // names every decided member, TO_STRING's PURE decision among them.
            // That row is the one site; an arm naming it anywhere else is red.
            Map.entry("PARK-3 toString emits pure's ISO form, not the database's cast",
                    new Anchor("DynaFn\\.TO_STRING", List.of("DynaFnDecisions.java"))),
            // PARK-4: the ~groupBy wrapper. The prune's refusal to touch a
            // grouped select is NOT the cause (the engine projects those
            // columns too — lifting it LOST a row); the wrapper needs a
            // select-merge pass. The refusal is the anchor.
            Map.entry("PARK-4 the ~groupBy wrapper projects unread columns",
                    new Anchor("projections\\(\\)\\.isEmpty\\(\\) \\|\\| sel\\.distinct\\(\\)\\s*\\n\\s*\\|\\| !sel\\.groupBy\\(\\)",
                            List.of("SubselectPrune.java"))),
            // PARK-5 to PARK-14: the build rebuild's debts (2026-10-07, the user: fixed correctly after the program
            // lands, never worked around meanwhile). PARK-5: a platform call's names are worked out again at every
            // check, from the spelling.
            // (PARK-5 closed by L7 "resolve once", 2026-10-10: every call carries its record; no rule at a read)
            // PARK-6: a receiver typed to choose a route, then typed again by the route (the dot-call branch, the
            // auto-map probe, the legacy-TDS receiver checks)
            Map.entry("PARK-6 arguments typed more than once",
                            new Anchor("recv = (t\\.)?synth\\(af\\.parameters\\(\\)\\.get\\(0\\), env\\)",
                                    List.of("CallShapes.java", "TdsDesugars.java", "Typer.java"))),
            Map.entry("PARK-6 arguments typed more than once (the property's body call re-applied)",
                            new Anchor("applyGeneric\\(Calls\\.exact\\(d\\.bodyFunctionFqn\\(\\), qargs\\), env\\)",
                                    List.of("Overloads.java", "Typer.java"))),
            Map.entry("PARK-6 arguments typed more than once (the receiver-owned check)",
                            new Anchor("Type rt = t\\.synth\\(recv, env\\)", List.of("ReceiverOwnedFunctions.java"))),
            Map.entry("PARK-6 arguments typed more than once (the must-inline substitution)",
                            new Anchor("subst\\.put\\(chosen\\.parameters\\(\\)\\.get\\(i\\)\\.name\\(\\), af\\.parameters\\(\\)\\.get\\(i\\)\\)",
                                    List.of("Overloads.java"))),
            // PARK-7: Any ranked with the type parameters, legend-pure's literal order as the last tie-break
            Map.entry("PARK-7 Any ranked with the type parameters",
                            new Anchor("anyConcrete", List.of("InferenceKernel.java"))),
            // PARK-8: tie-breaks legend-pure does not have
            Map.entry("PARK-8 tie-breaks legend-pure does not have",
                            new Anchor("nativeWinners", List.of("InferenceKernel.java"))),
            // PARK-9: fits only this compiler's acceptance test admits, ranked at one fixed distance
            Map.entry("PARK-9 the acceptance test admits what legend-pure rejects",
                            new Anchor("PLATFORM_RULE_DISTANCE", List.of("InferenceKernel.java"))),
            // PARK-10: relation columns, type operations and type arguments not ported
            Map.entry("PARK-10 parts of legend-pure's ranking not ported",
                            new Anchor("Type\\.SchemaAlgebra ignored -> FunctionMatch\\.TypeFit\\.NULL",
                                    List.of("InferenceKernel.java"))),
            // (PARK-10's relation-columns part ported 2026-11-03, 2a: InferenceKernel.relationTypeFit, m3's
            // RelationTypeMatch, with its kernel test; its anchor went with it)
            Map.entry("PARK-10 parts of legend-pure's ranking not ported (type arguments by position)",
                            new Anchor("if \\(actualArgs\\.size\\(\\) == fg\\.arguments\\(\\)\\.size\\(\\)\\)",
                                    List.of("InferenceKernel.java"))),
            // PARK-11: legacy TDS functions recognized by name, falling back to the spelling
            Map.entry("PARK-11 legacy TDS functions and agg by name, not rows",
                            new Anchor("referents\\(\\)\\.isEmpty\\(\\) \\? name\\.equals\\(bare\\(\\)\\)",
                                    List.of("TdsLegacy.java"))),
            // PARK-15 (2026-10-08, execution plan boundary step 2): the legacy plan
            // picks an enumeration mapping without the place it is used — the first
            // over the enum for a parameter, the first declared for a result column
            // whose mapping names none; legend-engine chooses per place, from the
            // property mapping. The three choices with no place are the anchors. (Re-anchored 2026-11-17, Phase 6's
            // C: the lookup moved, unchanged, to plan/EnumMappings.of; the choice it parks did not move.)
            Map.entry("PARK-15 the legacy plan's enum parameter map (PlanText)",
                    new Anchor("var em = EnumMappings\\.of\\(ctx, mappingFqn, enumFqn\\);", List.of("PlanText.java"))),
            // (Re-pointed 2026-11-17, J4 of the edge audit: the parameter's enum-map function moved, unchanged, from
            // the planner's PlanAllocations to the edge's EnginePlanRows.templateFunctions; the planner hands it the
            // parameter's enumeration and the query's mapping as data.)
            Map.entry("PARK-15 the legacy plan's enum parameter map (EnginePlanRows)",
                    new Anchor("var enumMapping = com\\.legend\\.plan\\.EnumMappings\\.of\\(ctx, mappingFqn, enumFqn\\)",
                            List.of("EnginePlanRows.java"))),
            Map.entry("PARK-15 the legacy plan's enum result-column fallback",
                    new Anchor("candidates\\.isEmpty\\(\\) \\? null\\s*\\n\\s*: candidates\\.get\\(0\\)\\.mappingId\\(\\)",
                            List.of("PlanText.java"))),
            // PARK-16 closed 2026-10-16 (the dialect program's Phase 3): the test-data generator's statements are IR
            // its session's dialect writes; ReservedNamesGenerationTest is its acceptance
            // PARK-18 closed 2026-11-19 (A2 of the compatibility program, stage A ratified by the user 2026-11-19): the
            // legacy printer it parked was deleted with legend-engine's SQL text (CP-4: that text is never promised)
            // (a guard moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards down"))
            // PARK-20 (2026-10-09, step 2's landing 2 slice (e)): DuckDB's driver makes a decimal array of
            // scale 3, and a Date's or Number's list has no one element type
            Map.entry("PARK-20 a list of decimals, Dates or Numbers is not bound as a parameter",
                    new Anchor("a list of decimals, Dates or Numbers has no one element type",
                            List.of("QueryParameters.java"))),
            // PARK-21 (2026-10-09, step 2's landing 2 audit): what a plan does not bind yet, each refused by name
            Map.entry("PARK-21 an optional enumeration's absence is not bound",
                    new Anchor("an optional enumeration's absence is not bound", List.of("QueryParameters.java"))),
            Map.entry("PARK-21 a class instance is not bound as a plan's parameter",
                    new Anchor("a class instance is not bound as a plan's parameter", List.of("QueryParameters.java"))),
            Map.entry("PARK-21 a Byte, LatestDate or StrictTime value is not bound",
                    new Anchor("a Byte, LatestDate or StrictTime value is not bound", List.of("QueryParameters.java"))),
            // (2026-10-09, step 3's audit): the runner refuses the same, should a plan carry a Byte or a Variant
            // PARK-24 closed 2026-10-18 (the output layer's five steps, the plan path program's step 2): every
            // answer Pure's value in the API's text, the matrix all Pure's, the Number case projected again
            Map.entry("PARK-21 the runner binds no Byte or Variant value",
                    new Anchor("is not bound by a plan \\(PARK-21\\)", List.of("PlanParameters.java"))),
            // PARK-22 (2026-10-09, the protocol program's leg 5): engine JSON with spans for a path literal across
            // lines is refused, the spans not saying where its lines break; designed with leg 8
            Map.entry("PARK-22 engine JSON with spans for a path literal across lines is refused",
                    new Anchor("a multi-line path literal span", List.of("SpecIslandReader.java"))),
            // PARK-25 (2026-10-11, the DataCube line's duplicate-mapping report): services, data, connections,
            // runtimes and clean-sheet mappings still slot last-wins by plain intern; a DSL mapping takes its slot
            Map.entry("PARK-25 the shared element namespace misses services, data, connections, runtimes and clean-sheet mappings",
                    new Anchor("putAtId\\(services, intern\\(sd\\.qualifiedName\\(\\)\\), sd\\)",
                            List.of("ModelBuilder.java"))),
            // PARK-26 (2026-10-11, the same audit): two spellings of one include resolve to one name, counted twice
            // and satisfied once, so the mapping is refused as a cycle
            Map.entry("PARK-26 a mapping included under two spellings is refused as an include cycle",
                    new Anchor("if \\(fqn != null\\) \\{\\s+incs\\.add\\(fqn\\);",
                            List.of("StoreSubstitutionRewrite.java"))),
            // PARK-27 (2026-10-11, the protocol program's leg 8 step 2, with the Compiler Rewrite line): a decimal
            // literal beyond DECIMAL(38) rounds at the TYPER, where Pure's Decimal is unbounded and legend-engine
            // compiles any scale -- the width is the store's, met at render; which plan decides where it belongs
            Map.entry("PARK-27 a decimal literal past DECIMAL(38) rounds at the typer",
                    new Anchor("setScale\\(Type\\.PrecisionDecimal\\.MAX_PRECISION", List.of("Typer.java"))),
            // PARK-28 (2026-10-11, the descriptor-type refusal's audit): the descriptor's signature is cut away and
            // the name alone resolves, where the engine resolves by the full id
            Map.entry("PARK-28 a ~func descriptor's signature is not matched against the function's",
                    new Anchor("sig < 0 \\? funcRef : funcRef\\.substring\\(0, sig\\)",
                            List.of("MappingFromProtocol.java"))),
            // PARK-37 (2026-10-14, the iq-finds audit): a spelled integer at or above 2^63 read as an index
            // (an offset, a precision) wraps; the at() read over a spelled collection is the anchor
            Map.entry("PARK-37 a spelled integer at or above 2^63 read as an index, an offset or a precision wraps",
                    new Anchor("k\\.value\\(\\)\\.longValue\\(\\) < coll\\.elements\\(\\)\\.size\\(\\)",
                            List.of("ExecuteChainAssembly.java"))),
            // PARK-38 (2026-10-21, the reference checks after leg 8, the user: "we have to do 11 eventually, can put it
            // on roadmap for later"): the element kinds the door carries by name only, never compiled
            Map.entry("PARK-38 the element kinds lite carries by name are not compiled",
                    new Anchor("private static PackageableElement carried\\(String section, String kind, String qualifiedName\\)",
                            List.of("ModelFromProtocol.java"))),
            // PARK-39 (the same day): the class mappings the door skips -- merge and unknown Operations, and a
            // ServiceStore's or MongoDB's -- so the mapping compiles and a query of the class says it is unmapped
            Map.entry("PARK-39 the class mappings lite skips compile as no mapping",
                    new Anchor("return null;    // parse-and-skip, as above",
                            List.of("MappingFromProtocol.java")))));

    private record Anchor(String pattern, List<String> files) {
    }

    /** A row's anchor files, as this run reads them: the core's (compatibility's guard target adds the test planner's
     *  verdict statements to PARK-2's: SystemParkedWorkLedgerTest, step 9's S6, count 8, 2026-11-30). */
    List<String> anchorFiles(String row, List<String> files) {
        return files;
    }

    @Test
    @DisplayName("every parked row's anchor still holds (docs/PARKED_WORK_LEDGER.md)")
    void parkedRowsStillHold() throws IOException {
        List<Path> sources = mainSources();
        for (var row : REGISTER.entrySet()) {
            Anchor anchor = row.getValue();
            Pattern p = Pattern.compile(anchor.pattern());
            List<String> found = new java.util.ArrayList<>();
            for (Path f : sources) {
                if (p.matcher(Files.readString(f)).find()) {
                    found.add(f.getFileName().toString());
                }
            }
            java.util.Collections.sort(found);
            List<String> expected = anchorFiles(row.getKey(), anchor.files()).stream().sorted().toList();
            assertEquals(expected, found, () -> "PARKED WORK CHANGED — " + row.getKey()
                    + ": the anchor /" + anchor.pattern() + "/ no longer sits in exactly "
                    + expected + ". If you CLOSED this item, delete its row here and in"
                    + " docs/PARKED_WORK_LEDGER.md in this commit. If you moved the code,"
                    + " re-point the row. A parked item is a debt with a stated price —"
                    + " it never leaves by being loosened.");
        }
    }

    private static List<Path> mainSources() throws IOException {
        try (Stream<Path> s = SourceFiles.underWithMoved("core/src/main/java").stream()) {
            List<Path> out = s.filter(p -> p.toString().endsWith(".java")).toList();
            GuardCoverage.assertFloor("ParkedWorkLedgerTest", out.size(), 490);
            return out;
        }
    }
}
