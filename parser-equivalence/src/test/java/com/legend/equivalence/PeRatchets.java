// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.equivalence;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;

/**
 * PARSER-EQUIVALENCE'S MEASURED RATCHET VALUES (Bazel workplan P2-16, decision D9 (b)): counts tests pinned by
 * hand-copied constants -- the own-corpus elements matching the referee, the mutant deck's size -- measured by this
 * program into {@code ratchets.tsv} ({@code key<TAB>value}, sorted). {@code //parser-equivalence:ratchets} runs it,
 * {@code bazel run //parser-equivalence:update_ratchets} writes the committed copy and {@code //:generated} fails when
 * it is stale; a test compares its live value with the committed one ({@link #measured}). Allowances (the per-host
 * and per-file pins) stay hand-owned in Java.
 *
 * <pre>
 *   PeRatchets &lt;output&gt;
 * </pre>
 */
public final class PeRatchets {

    private PeRatchets() {}

    /** Each move of a value, dated and with its reason (AGENTS.md: a pin moves only with one; the A delta audit's note
     *  16, 2026-11-11), written into the file as comments above the values. A move appends a line here in the change
     *  that regenerates the file. THE USER'S STANDING WORD, 2026-11-24 (relayed by the orchestrator, verbatim: "Int as
     *  float agree, parser bumps are always okay"): a parser-equivalence value moving with the tests' models is
     *  approved; its line cites this word, and no move waits for another. */
    static final java.util.List<String> HISTORY = java.util.List.of(
            "own_corpus.matched 3090 -> 3091 (2026-11-09, 8ff49fc0): the follow-up audit's tests' models",
            "own_corpus.matched 3091 -> 3093 (2026-11-10, 59758819): the A2-A5 tests' models",
            "own_corpus.matched 3093 -> 3096 (2026-11-10, b8337475): A6's time-zone and number-text tests' models",
            "own_corpus.matched 3096 -> 3100 (2026-11-10, 1e2c23b3): A7's date-time fraction tests' models",
            "own_corpus.matched 3100 -> 3106 (2026-11-10, c755071b): the A checkpoint's tests' models (QueryRuntimeTest,"
                    + " RowLoadCellsTest, TextPlanSourceTest and the rest)",
            "own_corpus.matched 3106 -> 3116 (2026-11-11, B2e): EmbeddedDataKindsTest's ten elements (a Database and three"
                    + " Data elements; a service's model of six)",
            "own_corpus.matched 3116 -> 3117 (2026-11-11, B2a): JsonSourceFrameArrayTextTest's class, the frame's model",
            "own_corpus.matched 3117 -> 3136 (2026-11-11, B2d.2 and its audit round): the test-data generator's tests'"
                    + " models (GeneratedTestDataProgramTest's store, mapping, helpers and runtimes, TestDataPlannerTest's"
                    + " and ReservedNamesGenerationTest's)",
            "own_corpus.matched 3136 (2026-11-11, the JSON pass, 101b557, merged onto B2d.2): it measured 3117 -> 3126 on its"
                    + " own branch; the merged tree measures 3136, the two branches' moves not additive (as measured, not"
                    + " attributed)",
            "own_corpus.matched 3136 -> 3137 (2026-11-11, B3 merged onto the total wall, f1a6eea2c): B3's tests' models (its"
                    + " remote mount's and host file's tests)",
            "own_corpus.matched 3137 -> 3140 (2026-11-11, the B checkpoint's audit fixes on claude/total-wall: M1, C1/C9,"
                    + " C3, LOW 8): their tests' models (a Databricks runtime with a declared parameter, the catalog's"
                    + " staged reads, the text plan's catalog read)",
            "own_corpus.matched 3140 -> 3159 (2026-11-12, B2d.3a-e on claude/total-wall-b2d3): the generator's slices'"
                    + " tests' models (TestDataPlannerTest's view, seed, schema and reload models, TestDataRoutesTest's"
                    + " store, mapping and runtime)",
            "own_corpus.matched 3159 -> 3163 (2026-11-12, the B checkpoint's G4 and the routes' parameters on"
                    + " claude/total-wall-b2d3): their tests' models (TestDataPlannerTest's keyless table and lower-case"
                    + " view, GeneratedTestDataProgramTest's lower-case table, TestDataRoutesTest's parameterised query)",
            "own_corpus.matched 3163 -> 3164 (2026-11-12, G7 built as ruled, S302, on claude/total-wall-b2d3):"
                    + " TestDataTextAsWrittenTest's store",
            "own_corpus.matched 3164 -> 3166 (2026-11-12, the simple synthesize slice merged, a24f3a5b4):"
                    + " DuckDbSynthesizeTest's models (its TRADES table and the refusals' tables)",
            "own_corpus.matched 3166 -> 3179 (2026-11-12, the B2d.3 audit's findings M1-M5, L1-L9): their tests'"
                    + " models (TestDataPlannerTest's route text, seed shapes, default-schema and view-with-note models,"
                    + " TestDataTextAsWrittenTest's two-database connection, TestDataRoutesTest's view and unmapped"
                    + " runtime, PostgresArmTest's seed model)",
            "own_corpus.matched 3179 -> 3192 (2026-11-12, L9's printing merged, 7d1bfcf8e; it measured 3164 -> 3177 on its"
                    + " branch): its tests' models (TestDataPlannerTest's timestamp store, GeneratedTestDataPrintingTest's,"
                    + " TestDataRoutesTest's timestamp route)",
            "own_corpus.matched 3192 -> 3211 (2026-11-13, the final full audit's fixes, d7c037ebf, found red by the gate on"
                    + " that head): their tests' models (TestDataRoutesTest's temporal keys, TdsTemporalCellTest,"
                    + " EngineSeedRowTest's refusals, DuckDbOutputPlanTest's every-type and decimal-sum tables, the"
                    + " snapshot-copy and output-plan tests)",
            "own_corpus.matched 3211 -> 3221 (2026-11-13, claude/total-wall-d with main merged onto total-wall-e,"
                    + " 8f0037994d, found by //:generated on 3a711976af): as measured, not attributed -- the merge"
                    + " joined D's, main's and E's new tests (RaisedKindTest, ErrorKindTest, EdgeSpellingHookTest,"
                    + " LetBindingTest, FusedHostColumnsTest and their siblings); the ten models were not traced one by"
                    + " one",
            "own_corpus.matched 3221 -> 3222 (2026-11-13, D3 and S341 on claude/total-wall-e): TypeToStringTest's model"
                    + " (its d3::Car class)",
            "own_corpus.matched 3211 -> 3246 (2026-11-13, main's #95 merged into the timeseries branch, 599d3c4c8, PR"
                    + " #81; the branch read 3126 alone at 27a35760b): the timeseries branch's tests' models (the #TS"
                    + " island's, the library's, the documents', the adversarial fixture's and the frame and as-of"
                    + " tests')",
            "own_corpus.matched 3222/3246 -> 3257 (2026-11-14, merged main 3a217086a (#81) into claude/total-wall-e, measured on"
                    + " the merged tree):"
                    + " both sides' models joined, 3222 + 3246 - 3211 = 3257, not one side's number",
            "own_corpus.matched 3246 -> 3251 (2026-11-14, main 3a217086a (#81) merged into claude/total-wall-d,"
                    + " whose own tests had not been measured: phase D's, the edge's and the raise kinds'), as measured"
                    + " on the merged tree, not attributed",
            "own_corpus.matched 3257/3251 -> 3257 (2026-11-14, claude/total-wall-d 392ce271b merged into"
                    + " claude/total-wall-e, as measured): D's added models were already E's, through E's earlier merge of D",
            "own_corpus.matched 3211 -> 3226 (2026-11-14, C4's must-haves M1-M5, found red by the gate on b915e29405):"
                    + " the stream's new tests' models (PreQuotedNamesTest's H2 model for the auditor's FILE_READ case among"
                    + " them)",
            "own_corpus.matched 3226, 3246 -> 3261 (2026-11-14, merged main 3a217086a (#81) into the separation stream,"
                    + " measured by //parser-equivalence:update_ratchets on the merged tree): both sides' models together",
            "own_corpus.matched 3261 -> 3266 (2026-11-15, main cf865632c (#101, C4) merged into claude/total-wall-d,"
                    + " measured by //parser-equivalence:update_ratchets on the merged tree): both sides' models together",
            "own_corpus.matched 3261 -> 3262 (2026-11-15, C5-J, found by the gate on its branch): its new tests' models,"
                    + " measured by //parser-equivalence:update_ratchets",
            "own_corpus.matched 3266, 3262 -> 3267 (2026-11-15, the merge of #106 into #104: both sides' tests'"
                    + " models together; TO RE-MEASURE by //parser-equivalence:update_ratchets after the build)",
            "own_corpus.matched 3257/3261 -> 3272 (2026-11-15, merged main cf865632c (#101) into claude/total-wall-e,"
                    + " measured on the merged tree): E's 3257 and C4's fifteen (3261 - 3246), joined",
            "own_corpus.matched 3272/3262 -> 3273 (2026-11-15, main 0c9032f56 (C5-J's 3261 -> 3262) merged into"
                    + " claude/total-wall-e, measured on the merged tree): C5-J's one new model joined E's",
            "own_corpus.matched 3267/3273 -> TO RE-MEASURE (2026-11-16, W1 of docs/records/d-plan-2026-11-16.md: E's PR1"
                    + " merged into D's stage, both sides' models together; by //parser-equivalence:update_ratchets)",
            "own_corpus.matched 3273 -> 3281 (2026-11-16, D's stage at 97c178a44, the first full CI's parser_equivalence"
                    + " lane): eight more of lite's own models match, a ratchet UP",
            "own_corpus.matched 3281 -> 3284 (2026-11-16, D's stage: PlanDeclaresItsRaisesTest's MongoDB model written"
                    + " as the reference grammar reads it -- serverURLs [localhost:27017], where an IP address was refused"
                    + " (GRAMMAR-REFUSAL-nullmsg, stage-linux 43917161620) -- and the stage's new test models; UP)",
            "own_corpus.matched 3284 -> 3287 (2026-11-17, phase D's Phase 2, 8d38788b0: InterimEdgeSitesTest's model --"
                    + " its s::DB, s::Conn and s::RT -- matches the reference grammar; UP)",
            "own_corpus.matched 3287 -> 3290 (2026-11-17, A1 0902f0f33 (its 1c18e97f4): BoundaryLiteExportsTest's model --"
                    + " its t::P, t::DB and t::M -- matches the reference grammar; UP; stage-linux run 44097841621)",
            "own_corpus.matched 3290 -> 3302 (2026-11-18, D's train 8, measured on d-int8 ce6132f60: twelve more own-corpus"
                    + " models, added by trains 7 and 8's tests, match the reference grammar (red on d-int7 a789d7095 too, E-P5's"
                    + " report); UP)",
            "own_corpus.matched 3302 -> 3309 (2026-11-18, the host train claude/total-wall-h-datacube at cd7d1eece, found by"
                    + " its gate pass (update_ratchets_test): seven more own-corpus models, added by the host train's tests, match"
                    + " the reference grammar, measured by //parser-equivalence:update_ratchets on its tree (D's d-int18 measures"
                    + " 3302); a floor rising, UP)",
            "own_corpus.matched 3309 -> 3310 (2026-11-18, PR #118 fix round: one more own-corpus model, added by the"
                    + " batch's tests, matches the reference grammar; UP)",
            "own_corpus.matched 3310 -> 3309 (2026-11-19, A2 of the compatibility program: PureV1SqlTextTest's model"
                    + " joins, LegacyTextTest's models leave with the printers; net -1, measured; DOWN -- the line's"
                    + " '3310 -> 3311 ... UP' corrected on the stage-A batch by census B2's classification, c2269b7b4)",
            "own_corpus.matched 3310 -> 3312 (2026-11-19, A3 piece 3 (the detector), ruled by the user 2026-11-19 ~20:10"
                    + " ('Yes', to the owner's question on these three moves): two more own-corpus elements, from"
                    + " PureMeaningCheckTest's model text, match the reference grammar (a verdict is per element); UP)",
            "own_corpus.matched 3312 -> 3315 (2026-11-19, A3 piece 3's review fixes (the independent reviewer's record"
                    + " 88e3def8, M1), under the user's ruling of 2026-11-19 ~20:10 ('Yes' to the parser-equivalence"
                    + " ratchet regenerated for the detector's test models, the final value regenerated on the merged"
                    + " tree; applied to this move by the compat owner, ~20:57): PureMeaningCheckTest's new one-line"
                    + " declarations (an M2M target class, an auth class, a class holding a function value, a function"
                    + " whose body does not type) are new own-corpus candidates, and the measured count of elements"
                    + " matching the reference grammar rises by three, 3312 + 3 = 3315; on the merged batch with A2's"
                    + " move (3310 -> 3311), 3310 + 2 + 3 + 1 = 3316 expected, regenerated on the merged tree; UP)",
            "own_corpus.matched 3309/3315 -> 3314 (2026-11-19, the stage-A batch's merged tree -- A2, A5, A4, main, the"
                    + " parser-parity memo and A3's detector -- measured by //parser-equivalence:update_ratchets there,"
                    + " under the user's ruling of 2026-11-19 ~20:10: 3310 - 1 (A2, census B2's corrected DOWN) + 2 + 3"
                    + " (A3) = 3314, not the 3316 the line above expected from A2's uncorrected +1; UP)",
            "own_corpus.matched 3315 -> 3321 (2026-11-19, A3 piece 3's section fix (the judges' fast loop on the batch:"
                    + " parser_parity found six of PureMeaningCheckTest's model literals without their ###Section"
                    + " headers), under the user's ruling of 2026-11-19 ~20:10 (the ratchet regenerated for the"
                    + " detector's test models): each non-Pure element's literal now carries its own header, so the six"
                    + " elements (a Database, two Mappings, a Connection, two Runtimes) parse on the reference grammar"
                    + " and match, 3315 + 6 = 3321; the class holding a function value (lite's own dialect, which"
                    + " the reference grammar refuses) is replaced by a lambda read from a collection; the merged value"
                    + " is regenerated on the merged tree; UP)",
            "own_corpus.matched 3314/3321 -> 3325 (2026-11-19, the stage-A batch's merged tree with the detector's section"
                    + " fix, measured by //parser-equivalence:update_ratchets there: 3314 + 6 (the section fix, under the"
                    + " user's ruling of 2026-11-19 ~20:10) + 5 (the batch's InCollectionSpliceRefusalTest model, a Class,"
                    + " a Database, a Mapping, a Connection and a Runtime, which match the reference grammar; 3320 measured"
                    + " without it; a floor rising, listed for the user's word at the batch PR) = 3325; UP)",
            "own_corpus.matched 3325 -> 3327 (2026-11-20, the stage-A batch with B1's native and the engine wiring: B1's"
                    + " EngineSubstitutesTest model literals take their ###Section headers, so its Database and its"
                    + " Runtime parse on the reference grammar and match; measured by //parser-equivalence:update_ratchets;"
                    + " a floor rising, listed for the user's word at the batch PR; UP)",
            "own_corpus.matched 3327 -> 3330 (2026-11-20, A3's follow-up on claude/compat-a3-engine-followup, the"
                    + " reviewer's should on 67fa4df51: PureMeaningPostgresTest's model, a Database, a Class and a"
                    + " Mapping, which match the reference grammar (its Connection and Runtime carry the backend's text,"
                    + " not a literal); measured by //parser-equivalence:update_ratchets; a floor rising, the same kind the"
                    + " user's word of 2026-11-19 ~20:10 covered for the detector's test models, listed for the user's"
                    + " word at the PR; UP)",
            "own_corpus.matched 3330 -> 3344 (2026-11-21, stage B's BE on claude/compat-error-model: fourteen more"
                    + " of core's test model literals, added or changed by the branch's tests (the last six the BE audit"
                    + " 5's MappingNormalizerTest models, which Windows' parser_parity caught at 3338), match the"
                    + " reference grammar;"
                    + " measured by //parser-equivalence:update_ratchets; a floor rising, listed for the user's word at"
                    + " the BE PR; UP)",
            "own_corpus.matched 3344 -> 3345 (2026-11-24, B2a slice 3 on claude/compat-b2-nufdlk: the model of"
                    + " RelationalMappingIntegrationTest.testFloatHeldAsIntegerPrintsAFloatsText, a Float property over"
                    + " an INTEGER column (the independent audit's finding, one text per type), matches the reference"
                    + " grammar; measured by //parser-equivalence:update_ratchets; a floor rising, approved by"
                    + " the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3345 -> 3350 (2026-11-24, B2a's end design audit's fixes on claude/compat-b2-nufdlk:"
                    + " FloatTextTest.anIntegerHeldFloatsTextAtTheEdgeIsItsDigits's model -- a Class, a Database, a"
                    + " Mapping, a Connection and a Runtime -- matches the reference grammar; measured by"
                    + " //parser-equivalence:update_ratchets; a floor rising, approved by"
                    + " the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3350 -> 3345 (2026-11-24, the independent re-review's round on"
                    + " claude/compat-b2-nufdlk: FloatTextTest's model gone, its pin a render of the edge's SQL with no"
                    + " fixture write (FixtureWriteCensusTest), and the integer-held product pin moved into"
                    + " RelationalMappingIntegrationTest.testManyColumnTypes, one model; measured by"
                    + " //parser-equivalence:update_ratchets; DOWN)",
            "own_corpus.matched 3345 -> 3346 (2026-11-25, B2b S5c with S5b's review fixes on claude/compat-b2-nufdlk,"
                    + " found by the full round's update_ratchets_test: one more own-corpus model, added by the fix"
                    + " round's tests (ProductRelationTextTest's enumeration model the new one), matches the reference"
                    + " grammar; measured by //parser-equivalence:update_ratchets; a floor rising, approved by the"
                    + " user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3345 -> 3346 (2026-11-25, B3 step 5a on claude/compat-b3-nufdlk: the one equality's"
                    + " tests' models (CrossTypeComparisonsTest's -- an enumeration, classes with two supertypes, a"
                    + " function and a relation-generic function) match the reference grammar; measured by"
                    + " //parser-equivalence:update_ratchets; a floor rising, approved by the user's standing word of"
                    + " 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3346/3346 -> 3347 (2026-11-25, B3 step 5a and its client fix (96f0d33c) merged into"
                    + " claude/compat-b2-nufdlk, measured by //parser-equivalence:update_ratchets on the merged tree: both"
                    + " sides' models together; UP)",
            "own_corpus.matched 3347 -> 3359 (2026-11-26, the edition program's steps 1 to 5 on"
                    + " claude/modest-galileo-h6swr4, measured by //:update_generated on the batch's tree: the new tests'"
                    + " models match the reference grammar -- the last seven are steps 4 and 5's, NumberLiteralsTest's,"
                    + " CrossTypeRuleTest's and EngineTablePlacementTest's, then the four functions of"
                    + " LiteralRuleAnswersTest, a test the batch's audit asked for; a floor rising, the user's standing"
                    + " word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3359 -> 3368 (2026-11-26, the edition program's step 8 on claude/edition-step8,"
                    + " measured by //parser-equivalence:update_ratchets on its tree: nine more of the step's new"
                    + " tests' model literals match the reference grammar (EngineFloatTextRowTest's and"
                    + " EngineDateTimeTextRowTest's stores, classes, mappings and runtimes among them; the nine not"
                    + " traced one by one); a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are"
                    + " always okay\"); UP)",
            "own_corpus.matched 3359 -> 3361 (2026-11-26, the edition program's step 6.1 batch on"
                    + " claude/modest-galileo-h6swr4, measured by //:update_generated on the batch's tree:"
                    + " LiteralRuleAnswersTest's two new functions (a whole number against Float literals and its mirror,"
                    + " the test the re-check of the batch's audit asked for) match the reference grammar; a floor"
                    + " rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3364/3368 -> 3381 (2026-11-28, the program branch claude/compat-b3-nufdlk at"
                    + " c7babd506 merged into claude/edition-step8, measured by //parser-equivalence:update_ratchets on"
                    + " the merged tree: both sides' models together (step 6's and step 8's new tests' model"
                    + " literals); a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always"
                    + " okay\"); UP)",
            "own_corpus.matched 3381 -> 3373 (2026-11-30, the edition program's pull request #141 at 8a2c6641 merged into step 8's branch, measured by //:update_generated on the merged tree: MATCH=3373, REFERENCE_REJECTED=339, no model the two parsers read differently; no test file was deleted on either side, and 3381 was set at the 2026-11-28 merge and not measured again after step 7's; as measured, not attributed; DOWN)",
            "own_corpus.matched 3376 -> 3385 (2026-12-01, pull request #146, the corpus's catalog preload, measured by"
                    + " //parser-equivalence:update_ratchets on its merge of main ffe5acf7): CatalogPreloadTest's two"
                    + " classes (test::Person, test::Trade) and CrossStoreGuardTest's seven elements (five databases, two"
                    + " runtimes; the test of the planning fix carried from claude/system-store-once-wip, 05fe4153); a"
                    + " floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3385 -> 3389 (2026-12-02, the one-edition proof, landed with L3 under item 22 (3) of"
                    + " the plan of record, measured by //parser-equivalence:update_ratchets): the proof's own test"
                    + " models (EditionMixingTest's two packages, EditionRowsTest's, ProofChecksTest's), four more models"
                    + " the two parsers read alike; a floor rising, the user's standing word of 2026-11-24 (\"parser bumps"
                    + " are always okay\"); UP)",
            "own_corpus.matched 3389 -> 3399 (2026-12-03, L4 of the one-edition program, measured by"
                    + " //parser-equivalence:update_ratchets): L4's own test models (the edition rows', legend-pure-only"
                    + " texts', SQLite's Decimal arithmetic's and the placement tests'), ten more models the two parsers"
                    + " read alike; a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always"
                    + " okay\"); UP)",
            "own_corpus.matched 3400 -> 3395 (2026-12-04, build 3 of the one-edition program, the user's ruling \"Okay"
                    + " we can delete the second PlanGen\", measured by //parser-equivalence:update_ratchets): the"
                    + " deleted tests' models leave the own corpus -- InCollectionSpliceRefusalTest's five elements"
                    + " (its class, store, mapping, connection and runtime), deleted with the edge's in-list protocol;"
                    + " no model the two parsers read alike before reads apart now; DOWN, the corpus smaller)",
            "own_corpus.matched 3395 -> 3396 (2026-12-04, build 4 and build 1 at 71908c3 merged into build 3 of the"
                    + " one-edition program, measured by //parser-equivalence:update_ratchets on the merged tree: the"
                    + " two builds' test models beside build 3's deletions, one more model the two parsers read alike;"
                    + " a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3396 -> 3402 (2026-12-04, build 3 of the one-edition program's commit Y, measured by"
                    + " //parser-equivalence:update_ratchets at Y and at its parent, d0dd56e, which reads 3396): Y's test"
                    + " model (PlanHandleEditionTest's class, store, mapping, connection, runtime and function), six"
                    + " more models the two parsers read alike; a floor rising, the user's standing word of 2026-11-24"
                    + " (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3402 -> 3405 (2026-12-04, build 3 of the one-edition program's audit, its fixes F1 and"
                    + " F7, measured by //parser-equivalence:update_ratchets): the new tests' models (F7's"
                    + " UpstreamDdlTextsTest: two functions and a store; F1's PlanHandleOnLitesTestDoorTest repeats a"
                    + " model core's tests already hold), three more models the two parsers read alike; a floor"
                    + " rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3405 -> 3411 (2026-12-04, the second audit of build 3's fixes, its items 4 and 5, measured"
                    + " by //parser-equivalence:update_ratchets): the new tests' models (compatibility's"
                    + " PlanHandleAtACompatibilityDoorTest and ElementConsumptionEditionTest), six more models the two"
                    + " parsers read alike; a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are"
                    + " always okay\"); UP)",
            "own_corpus.matched 3411 -> 3416 (2026-12-04, PR #148's CI, the parser lane red on three operating systems,"
                    + " measured by //parser-equivalence:update_ratchets): EditionRowsTest's two models written without"
                    + " a type parameter on their function (x::one<T> to x::one of a String), so legend-engine's grammar"
                    + " reads them: their five elements (two functions and a class; a function and a class) join the"
                    + " models the two parsers read alike; a floor rising, the user's standing word of 2026-11-24"
                    + " (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3416 -> 3417 (2026-12-05, the honest-verdicts build's part 2b, 725e7a2c, measured by"
                    + " //parser-equivalence:update_ratchets): RelationalMappingIntegrationTest"
                    + ".testStringPropertyOverIntegerColumn's model, one more model the two parsers read alike; a floor"
                    + " rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3417 -> 3426 (2026-12-05, the honest-verdicts build's audit fixes, measured by"
                    + " //parser-equivalence:update_ratchets): the new tests' models (GraphAnswerTypeTest's Firm and"
                    + " Person store, the String-over-BIT and String-over-binary tests' models) and"
                    + " upstream-api/s472-datetime-inclusive-range.pure, legend-engine's answer for register S472; a"
                    + " floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3426 -> 3435 (2026-12-06, the honest-verdicts build's fold and its audit's follow-ups,"
                    + " measured by //parser-equivalence:update_ratchets): the new tests' models (DeclaredTextEditionsTest's"
                    + " join store and its typeAsDeclared queries, RelationalMappingIntegrationTest's join-path model);"
                    + " a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3435 -> 3445 (2026-12-06, piece 2A stacked on the honest-verdicts build, measured by"
                    + " //parser-equivalence:update_ratchets): piece 2A's new tests' models (AnyCastAtPuresDoorH2Test's,"
                    + " PlanEnvelopeOrderH2Test's plan store, OrderedAssertsTest's classes with their navigation; its helper"
                    + " taking a lambda is a resource, legend-pure's grammar); a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3445 -> 3450 (2026-12-06, piece 2(b)'s build, measured by"
                    + " //parser-equivalence:update_ratchets): its new tests' models (FrameBoundaryTest's, WholeResultTest's,"
                    + " PureMeaningEngineTest's firm for a last execute); a floor rising, the user's standing word of"
                    + " 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3450 -> 3456 (2026-12-06, A1's both-judges build, measured by"
                    + " //parser-equivalence:update_ratchets): ServiceTestUnjudgedAssertionTest's model (local::P, DB, M,"
                    + " Conn, RT, S); a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always"
                    + " okay\"); UP)",
            "own_corpus.matched 3456 -> 3457 (2026-12-07, B1a of the one-edition program, measured by"
                    + " //parser-equivalence:update_ratchets): EngineToOneOfNothingTest's model (t::DB, its classes,"
                    + " mapping, connection and runtime, one text block); a floor rising, the user's standing word of"
                    + " 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3457 -> 3460 (2026-12-07, the placement-pass build and its audit's fixes, on its own"
                    + " branch, measured by //parser-equivalence:update_ratchets): LitesCodeWritesNoEditionAnswerTest's"
                    + " model written as one text block (four snippets, each refused, GRAMMAR-REFUSAL-nullmsg=4, until"
                    + " then -- the class gone) and PureMeaningEngineTest's PERSON_FIRMS model, one text block; a floor"
                    + " rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3460 -> 3461 (2026-12-07, main 808d54e6 merged into the placement-pass build, on its own"
                    + " branch, measured by //parser-equivalence:update_ratchets on the merged tree: main's own new test"
                    + " models, +1; a floor rising, the user's standing word of 2026-11-24 (\"parser bumps are always"
                    + " okay\"); UP)",
            "own_corpus.matched 3457 -> 3463 (2026-12-07, the goal-1 fallbacks build, merged with main's B1a; measured"
                    + " by CI's parser_parity lane on the PR's merge commit, 3463): six elements of its new tests' models"
                    + " joined and matched, none stopped matching -- CatalogListsUncompiledClassTest's two snippets (t::Db,"
                    + " t::M; t::B, t::A) and UpstreamPrintsTest's REFUSED_HELPER_MODEL (t::bad, t::check); a floor rising,"
                    + " the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3463 -> 3464 (2026-12-07, landing train 1: the backfill build merged onto main, measured by"
                    + " //parser-equivalence:update_ratchets on the merged tree): the backfill's TestDoorTest ###Pure"
                    + " function x::rt(), one element (the handle refusal's test; 3457 -> 3458 on its own branch); a floor"
                    + " rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)",
            "own_corpus.matched 3464 -> 3468 (2026-12-07, landing train 1: the placement-pass build merged, measured by"
                    + " //parser-equivalence:update_ratchets on the merged tree): the placement-pass build's test models"
                    + " (+4, as on its own branch, 3457 -> 3461); a floor"
                    + " rising, the user's standing word of 2026-11-24 (\"parser bumps are always okay\"); UP)");

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("usage: PeRatchets <output>");
        }
        Map<String, Integer> out = new TreeMap<>();
        out.put("mutation.deck", MutationFuzzTest.deckSize());
        OwnCorpusLedgerDraft.Diffs own = OwnCorpusLedgerDraft.diffs();
        out.put("own_corpus.matched", own.matched());
        // the count's verdicts by kind on one line: two measurements that differ diff to one line
        System.out.println("[pe-ratchets] own_corpus " + own.kinds());
        StringBuilder text = new StringBuilder("# parser-equivalence's measured ratchet values (PeRatchets) --"
                + " regenerate: bazel run //parser-equivalence:update_ratchets\n");
        HISTORY.forEach(h -> text.append("# ").append(h).append('\n'));
        out.forEach((k, v) -> text.append(k).append('\t').append(v).append('\n'));
        Files.writeString(Path.of(args[0]), text.toString(), StandardCharsets.UTF_8);
    }

    /** The committed file, read on first use only: the generator ({@link #main}) never reads it, so a damaged copy
     *  cannot block its own regeneration. */
    private static final class Committed {
        static final Map<String, Integer> VALUES = load();

        private static Map<String, Integer> load() {
            Map<String, Integer> m = new TreeMap<>();
            try (InputStream in = PeRatchets.class.getResourceAsStream("ratchets.tsv")) {
                if (in == null) {
                    throw new IllegalStateException("ratchets.tsv is not on the classpath -- bazel run //parser-equivalence:update_ratchets");
                }
                int n = 0;
                for (String line : new String(in.readAllBytes(), StandardCharsets.UTF_8).split("\n")) {
                    n++;
                    if (line.isBlank() || line.startsWith("#")) {
                        continue;
                    }
                    String[] kv = line.split("\t", -1);
                    if (kv.length != 2 || !kv[1].matches("-?\\d+")) {
                        throw new IllegalStateException("ratchets.tsv line " + n + " is no key<TAB>integer: " + line
                                + " -- bazel run //parser-equivalence:update_ratchets");
                    }
                    m.put(kv[0], Integer.parseInt(kv[1]));
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return m;
        }
    }

    /** The committed measured value for {@code key}. */
    static int measured(String key) {
        Integer v = Committed.VALUES.get(key);
        if (v == null) {
            throw new IllegalStateException("ratchets.tsv has no " + key
                    + " -- bazel run //parser-equivalence:update_ratchets");
        }
        return v;
    }
}
