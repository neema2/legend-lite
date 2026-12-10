// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;


import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.io.IOException;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE TENET RATCHET (JAVA_EVICTION_PLAN E0; program CLOSED 2026-08-18;
 * claim recalibrated by docs/ADVERSARIAL_TENET_AUDIT_2026_08_18.md):
 * tenet #1 — "Java orchestrates, the DATABASE executes" — enforced as a
 * shrink-only ledger instead of prose. The honest, measurable claim: NO
 * host interpreter remains; the QUERY COMPILER executes no values; the
 * egress boundary is a small set of irreducible carriage sites plus the
 * NAMED, SHRINKING residue registered below (PCT wire, product
 * CSV/JSON, corpus rows, metadata grids, JSON-source frames, testdatagen
 * text, grid-read chains are all DATABASE-PRODUCED). Growth is a new
 * Java-evaluation site and needs a deliberate pin bump with a written
 * justification.
 *
 * <p>THE METAMODEL CHANNEL (ratified adjudication, JAVA_EVICTION_PLAN;
 * HostEval evicted whole with Phase 1 — row deleted 2026-08-19 audit):
 * MetamodelWalk/MetamodelSteps/AggAwareActivities (and the legacy plan printer, deleted 2026-12-04)
 * evaluate MODEL CONSTANTS (instance construction from {@code ^Class}
 * literals), replicate engine metamodel TRANSFORMATIONS under test
 * (convertElement, wrapH2Boolean — node-to-node assertions, no text),
 * and compose engine-parity TEXT through single-owner spellings (the
 * Ddl ENGINE_TEXT flavor, dataTypeToSqlText, the plan-text envelope).
 * NO DATABASE VALUE can enter the channel: grid chains are typed
 * relations the ordinary pipeline compiles (GridReads DIED with Phase 1;
 * its ledger rows were deleted with it) and
 * {@code ArchitectureTest.theInterpreterPerformsNoJdbc} makes the
 * boundary mechanical (the channel cannot reach a connection).
 *
 * <p>PERMANENT-ALLOWED (the registered residue — justified, not
 * counted): the egress decode cluster ({@code Executor.fetch/unwrap/
 * latticeKind/decodeAny} — decoding carriers the DATABASE produced, by
 * declared contract), {@code LiteralFold} (the engine's own
 * ConstantExecutionNode, differential-pinned), the compiler's
 * {@code Literals} fold of CONSTANT tokens (a literal, a list of them, a
 * let bound to one, and three string operations over such constants
 * alone -- {@code +}, {@code joinStrings}, {@code replace} -- never a
 * value the database answered; the user's ruling of 2026-10-30, "it's
 * okay to join CONSTANT strings only": the set is pinned by
 * {@link #theCompilersLiteralFoldJoinsConstantsAlone} and proven equal to
 * the database's answer by {@code LiteralsParityTest}; narrowed by item 3's
 * S7, 2026-11-23, the user's Q-D: a join serves the ruled carve-outs alone,
 * a compared side takes the tokens, LiteralJoinCensusTest), the harness COMPARISON
 * layer (verification consumes two sides, never produces a result),
 * and the deleted {@code JsonAssertCanon.sortByKey} (re-created the TEST'S OWN
 * canonicalization over a metamodel that never executes through SQL).
 */
@Tag("census")
class JavaEvalLedgerTest {

    /** SIZE rows — the METAMODEL-CHANNEL register: pinned MAX count of
     * COMMENT-STRIPPED NON-BLANK lines, shrink-only (growth needs a pin
     * bump with a written justification — the code-shape-guard
     * convention). Stripped counting is the Tier-2 audit's answer to
     * the ADVERSARIAL_TENET_AUDIT §3.1 probe: with raw line counts,
     * deleting comments funded new evaluation code under a green pin —
     * stripped, only CODE moves the number. The PCT extension row is
     * the E1 adapter-contract residue (ingress splicing, the scalar
     * bridge, the H4 message remap). */
    // Phase 0.8 (batch 134, 2026-09-08): every row re-pinned to its MEASURED
    // stripped count and the check made exact (a shrink re-pins, like
    // EVICT_NAMES) — 723 lines of banked headroom burned: AggAwareActivities
    // 227→211, StatementExecutor (BodyDriver since 2026-10-29) 2699→2045, DynamicPivot 118→106, JsonCompare
    // 70→64, StoreNav 199→188, PctExecuteNative 131→107.
    private static final Map<String, Integer> EVICT_SIZE = Map.ofEntries(
            // 844 -> 850 (documented-debts 2026-08-18): the emptyCell
            // single-owner helper (six scattered null-drops now route
            // through ONE argued rule) and the LocalDateTime arm's
            // declared-type consult (the one-carrier Executor change
            // exposed the missing StrictDate narrowing) — both shrink
            // ambiguity, not evaluation
            // 850 -> the three-file split (truthfulness burn, census
            // §5c): the burns took the pair well below the old pin and
            // the file split along the derived seams — entry (thin
            // orchestration), packer (transport-contingent inbound),
            // bridge (the permanent bijection). Pins re-seeded at the
            // split's measured stripped counts; shrink-only from here.
            // 107 -> 109 (feature-flag leg, 2026-09-12): the adapter sets ONE
            // execution option (CORRECT_SQL_SUBSTRING_INDEXING) on the call —
            // a runner default, evaluated nowhere in Java
            // 109 -> 110 (store types step 5, 2026-10-02): ONE call to the
            // DEBUG-ONLY census recorder (PctCaseRecorder: a no-op unless
            // -Dlegend.diagnostics=pct-cases; tools/census/README.md) -- records the
            // case, evaluates nothing in Java
            // 110 -> 106 (leg P2, 2026-10-02): the database a lane runs on moved to PctBackend
            // (DuckDB, H2, Postgres), one call here
            // 105 -> 106 (2026-10-11, the system database on a server engine, a9c83ec): the adapter hands the platform
            // the lane's system connection (.withSystemConnections(PctBackend.systemConnections())), one option of the
            // execution it already orchestrates; nothing evaluated in Java
            // 106 -> 108 (2026-10-17, the MongoDB line's homework 1, docs/MONGODB_PLAN_2026_10_16.md §11.2): the shape
            // census -- two recorder calls (PctCaseRecorder.recordShape, recordShapeError) that write each case's
            // result kind to the outputs under -Dlegend.diagnostics=pct-shapes; a measurement beside the result,
            // nothing evaluated in Java
            // 108 -> 109 (2026-10-17, the MongoDB line's homework 2, §11.2 of the same plan): the shadow run's one call
            // (PctShadowPlan.record) beside the result under -Dlegend.diagnostics=pct-shadow-plan; a measurement
            // 109 -> 116 (2026-10-17, the MongoDB PCT lane, §11.3 of the same plan): the route by lane -- a lane with
            // no JDBC session runs through the plan (PctPlanRoute, one call); the legacy route is its own method
            // (legacyRoute, the query service on the session PctBackend opens, as before). Nothing evaluated in Java.
            // 116 -> 94 (2026-10-27, the result boundary program's phase 4: the legacy route and the shadow plan
            // deleted; the PCT runs the typed plan alone); 94 -> 99 the same day (stage 1, step 3: the relation's
            // crossing measured both ways, Pure's TDS text and the engine's JSON read by its own adapter's steps; the
            // loser's lines leave with the switch); 99 -> 94 (2026-10-28, the switch: every lane measured the
            // engine's crossing exact, and the TDS text crossing is deleted with PureTdsText)
            Map.entry("pct/src/test/java/org/finos/legend/lite/pct/extension/PctExecuteNative.java", 94),   // 106 -> 105 (2026-10-04, C3b: PctBackend.withStorelessRuntime declares the lane's real session)
            // 250 -> 259 (B4): the no-shadowing WALL — a fixture function
            // colliding with a lite-native name refuses injection loudly;
            // guard growth, anti-compensation
            // 259 -> 266 (B3+B11): the decoration-strip regexes DELETED
            // (verbatim injection, probed) and the silent property-drop
            // channels became LOUD WALLS (generic classes, no-path
            // types) — wall growth, zero evaluation
            // 266 -> 261 (2026-10-21, the reference checks): primitivePureName deleted -- a primitive is judged by
            // its M3 kind (the name match missed 'Integer' and injected the primitive as a class)
            // 261 -> 281 (the same day, the independent audit): typeVariableValues -- a precise primitive's values
            // (Varchar(200)) rendered as written or refused loudly, never dropped: wall growth, zero evaluation
            // 281 -> 318 (2026-10-22, main's merge into the plan path branch, measured): the branch's own extraction of
            // 2026-10-20 -- a test's own primitive declared (renderPrimitiveDef: Primitive my::P extends Integer, a
            // parameterised one refused by name), a platform primitive skipped by the catalog (Type.Primitive), and a
            // property's <<equality.Key>> stereotype carried (equalityKey, object identity step 3): model text
            // extracted, zero evaluation
            Map.entry("pct/src/test/java/org/finos/legend/lite/pct/extension/ModelPacker.java", 318),
            // +2 (B8): the BigDecimal-under-FLOAT arm — the reference's own
            // Float shape (FloatCoreInstance IS BigDecimal-backed)
            // 355 -> 376 (2026-10-27, the result boundary program's phase 4: a value's elements built as the
            // reference's own instances from the plan's typed cells, by the query's result type -- the conversions
            // pct_adapter.pure's text readers (readPureLiteral, quotedCells) did, deleted with them; each cell one
            // carrier hop, nothing evaluated)
            // 376 -> 428 the same day (stage 1, step 3: the engine's JSON answer read as legend-engine's PCT adapter reads
            // it, json-simple's typing of each value, beside the TDS text crossing it is measured against; one of the
            // two is deleted with the switch); 428 -> 418 (2026-10-28, the switch: the TDS text's wrapper,
            // createTDSResult, deleted; the engine's crossing is the one that stays); 418 -> 417 (2026-10-29, S1.4's
            // correction: the written-precision fact read off the plan column in place of two slot-spelling matches);
            // 417 -> 425 (2026-12-06, step 1, honest verdicts, PR #151: each instance of a class-typed answer recorded by
            // value for the identity tests' pins, IdentityPins/ReturnedInstances; test observation, nothing evaluated;
            // the user's word, 2026-12-06: "Raise value bridge yes")
            Map.entry("pct/src/test/java/org/finos/legend/lite/pct/extension/ValueBridge.java", 425),
            // (core/src/main/java/com/legend/edge/ -- the legacy plan printer, 748 -- left 2026-12-04 with legend-engine's
            // plan text for tests, build 3 of the one-edition program, the user's ruling "Okay we can delete the second
            // PlanGen"; a guard moving down only, its file deleted)
            // 225 -> 227 (lambda-classifier slice: the lambda spelling
            // reader unwraps the m3 carrier stamp — LambdaFunction<ft> —
            // via PlatformTypes.functionTypeOf; a TYPE read, no evaluation)
            // path only (2026-10-31, the seam program's S2g): the activity rows' Java derivation left the driver for the planner
            // the path planner/ -> edge/ (2026-11-17, J5 of the edge audit: legend-engine's routed-query print, the edge's form
            // of the planner's two-form RoutedQueries; nothing evaluated differently, the row follows the file)
            Map.entry("core/src/main/java/com/legend/edge/AggAwareActivities.java", 250),   // 226 -> 250 (2026-12-03, found by //core:census in the one-seam audit's round, not run with C15 when it landed: C15 of the one-edition program, the user's ruling of item 35 -- legend-engine's print of the routed query moved to its door, edge Java printing what the plan states, from the core's RoutedQueries hook, deleted; printing, nothing evaluated)   // 211 -> 226 (2026-11-18, F's J40: AggregationAwareRouting.mainSetId moved here, private -- no product code reads a main set's id; approved by the user in D's session, "Yes, raise both")
            // 1556 -> 1553 (2026-11-18, J39: the census counts a static verdict at its turn, never at planning -- the fell-through count deleted, the header count a planned step); 1558 -> 1556 (2026-11-17, census C3: the engine-text gate a switch over the hook's TextsHeld answer, the texts the edge's own record; nothing evaluated)  // 1520 -> 1558 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). 1529 -> 1520 (2026-11-16, W9's judge half S2c, E-Java: the engine-text arm's routing is the facet's own (EngineTestText.armFor) and its arm the edge's; back at S2b's starting count, the orchestrator's condition met)   // 1520 -> 1529 (2026-11-16, W9's judge half S2b, E-Java: engineTextArm, the engine-text arm reached through the plan style's facet -- the shape claimed, then the edge's answer or the product's refusal by name; routing, nothing evaluated; TRANSITIONAL, the orchestrator's condition: S2c returns this below 1520)   // 1527 -> 1520 (2026-11-16, PR1: DE5 group 2, 14f221a17a, gated the dual-golden root whose text arm declined as the assertEquals it plans as, +7 lines of planning dispatch that compute nothing; three methods no caller reached deleted -- databaseMode, containsTreeMarker, concat -- -14)   // 1528 -> 1527 (2026-11-15, PR1: DE5 group 1, a76b1e3a53, gated a nested quantified element by the quantified rule, +2 lines of planning dispatch that compute nothing; the element loop's two early returns merged into one condition, the same decisions, -3)   // 1536 -> 1528 (2026-11-11, B2d.2 of the total-wall program: the generator's assertSqlEquals root arm deleted with the TDG appeal; nothing evaluated)   // 1789 -> 1536 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the package split: the verdicts' run halves left for testexec/AssertRuns (208) and AssertErrorRuns (70), pinned below; planning keeps the classification and the plans)   // 1791 -> 1789 (2026-11-08, the slice 3 invariant audit's fixes: the database judge's planning counts no verdict outcome -- the census's enter and a wall's raise at planning deleted, the root loop counting them at the root's turn from the plan's data; nothing evaluated)   // 1802 -> 1791 (2026-11-08, the slice 2 audit: HostAssert's enter() and its two judge(...) deleted, nothing called them -- the run judges from the verdict's own facts)   // 1799 -> 1802 (2026-11-08, the plan-as-data design's step 4b (docs/PLAN_AS_DATA_2026_11_07.md 2.3): the three step seams take the plan's host facts -- the assert, its judgment, its sides' shapes -- off the verdict, where they read the planner's assert; signatures, nothing evaluated)   // 1784 -> 1799 (2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): an assert's facts and parts as the plan's data (assertionOf, part) and their census and judgment at the step (enter, judge), HostAssert's own delegating; nothing evaluated)   // 1782 -> 1784 (2026-11-08, the plan-as-data design's step 2 (docs/PLAN_AS_DATA_2026_11_07.md 2.4): failures as data -- a planning failure recorded as data with its site (Failures.of), raised from it at its turn; nothing evaluated)   // 1815 -> 1782 (2026-11-07, the P1 milestone audit's 4: the keyless-constructor scan the byte channel's gate read deleted; nothing evaluated)   // 1847 -> 1815 (2026-11-07, P1: the host judge's byte channel deleted -- a canon rider built and declined at run since the plan path's step 6, 2026-10-18, the dual verdict it fed, its canon framing, its census and the grid canons it read; nothing evaluated, nothing judged differently)   // 1884 -> 1847 (2026-11-07, I2: the walk's leftovers deleted -- measured unreached on every lane by print-only probes, then cut: the eager frame run, the statement executor and its effect sends, the host arm judged in place, the no-batch verdicts; nothing evaluated)   // 1960 -> 1884 (2026-11-06, the walk's orphans: tryAdjudicate, the walk's statement-root entry, with batched and flush)   // 1956 -> 1960 (2026-11-06, the walk deletion: a rendered RAW grid -- executeInDb's late-bound rows, its text a keyed statement -- planned by the database arm as a static grid is, renderedStatic's rawGrid; a type read, nothing evaluated)   // 1938 -> 1956 (2026-11-06, the walk deletion's step 3: engineTextDecidedEqual -- an engine-text assert whose two texts are constants and equal never appeals, so a system-routed body admits it -- and the unplanned census named by test under judge-declines; planning and measurement, nothing evaluated)   // 1934 -> 1938 (2026-11-05, the deep audit: two grids whose schemas differ fail by name under the database judge instead of reaching the host grid owner; nothing evaluated)   // 1906 -> 1934 (2026-11-05, the user's ruling S135, assertError -- the host catches, the database judges: judgedRowAtItsStep, the database's own verdict row for an assertError judged at its step and counted and reported as judgedAtItsStep counts a host verdict; the comparison is the statement's, VerdictSql.assertError; nothing evaluated)   // 1900 -> 1906 (2026-11-05, the user's ruling "after a verdict the harness may only explain": textFirst's clean-mode branch -- under the LITE rules a rendered text is one string comparison the database computes (runVerdict over the text row), the ruled row comparison compatibility mode's alone; nothing evaluated)   // 1897 -> 1900 (2026-11-05, the user's clean-ups: the message reader through the step judges; signatures, nothing evaluated)   // 1891 -> 1897 (2026-11-04, the assert bar: a caller's message that reads handed to the batch, read only where the assert fails -- VerdictBatch.message; plan wiring, nothing evaluated)   // 1864 -> 1891 (2026-11-04, the assert bar: a caller's message that reads planned as a side, its planning failure the assert's failure text under the database judge; assertIs over two primitives judged as assertEq (compiled pure's Is native: left == right); assertError over a failing assert, the literal-indexed element's static type; plan wiring, nothing evaluated)   // 1842 -> 1864 (2026-11-04, the asserts-as-plan-nodes program, step 5: a quantified equality element by element -- perElementPairs and the per-element route in planQuantified and the walk's unrolled; the row reader steps aside on a computed argument; plan wiring, nothing evaluated)   // 1841 -> 1842 (2026-11-04, the explicit rule: the rules each verdict is judged by are its plan step's, ExecutionPlan.JudgingRules, handed to the judge -- the host assert is judged under the rules its step names; the Compat wrapper deleted; nothing evaluated)   // 1840 -> 1841 (2026-11-04, the asserts-as-plan-nodes program: the planned vector form's message is the call's literal one, AssertConditions.assertMessage; nothing evaluated)   // 1837 -> 1840 (2026-11-04, the corpus regression of the asserts-as-plan-nodes batch, bisected: the judgment's wrappers (Compat, Messaged) hid its type, so gateOf, holdsEngineText, deferredTextOrigin, oneTextOrigin and the routed census ask HostJudgment.core; staticTypeName's narrowing to a construction (aaa8badb) reverted -- it lost two PCT tests and closed no gap; plan wiring, nothing evaluated)   // 1836 -> 1837 (2026-11-04, backwards-compatibility mode: a compat run's judgment wrapped at planning; plan wiring)   // 1826 -> 1836 (2026-11-04, the asserts-as-plan-nodes program, step 2: an assert call split into its base overload and its message at the two entries (planHost, adjudicate); plan wiring, nothing evaluated)   // 1820 -> 1826 (2026-11-04, the core program: -Dlegend.diagnostics=judge-declines prints the database planner's refusals -- the gate's and the arm's -- with the running test; measurement, nothing evaluated)   // 1791 -> 1820 (2026-11-04, the core program: the rendered-text asserts generic first -- textFirst (the two strings compared, the database computing the render) and the ruled row comparison split out as its fallback (renderedRows); nothing evaluated)   // 1778 -> 1791 (2026-11-04, the core program: the database gate's ENGINE_TEXT_READ and planDatabase running the arm under the database judge's text collector; nothing evaluated)   // 1777 -> 1778 (2026-11-04, the core parity program: a grid pair whose schemas differ planned by the database judge -- names or widths decide false at planning (VerdictSql.decidedFalse), kinds that differ spelled in the expected's; no value computed)   // 1769 -> 1777 (2026-11-04, the core parity program: assertEq over two keyless instances planned by the database judge -- the static gate admits the pair (AssertVerdicts.keylessInstances), the verdict the identity canon the database compares; the host's distinct-instances failure in upstream's %r words; no value computed)   // 1766 -> 1769 (2026-11-04, the core program: the quantified assertEquals / assertEqWithinTolerance over rows planned for the program road -- HostJudgment.Rows, its arguments and the zip's pairing read at planning as data, judged row by row by PureAsserts as the walk judged them; the walk's copy deleted, it runs the planned check in place; no value computed)   // 1566 -> 1766 (2026-11-03, the user's ruling "no sort can be multiset compare" restored: the order view read at the equality and grid-pair arms, the rendered-text arm whole (renderedArm, renderedPlan, renderedValueVerdict, renderForm, firstTextDiff, renderedStatic) at the walk, the planner and the database gate; bareSortOverCells, serializedRootMany and planIsEnvelope stay deleted; nothing evaluated)   // 1871 -> 1566 (2026-11-03, the user's ruling: never more lenient than upstream -- the multiset, rendered-text, cell-pool, unordered-JSON and stamped-kind paths deleted)   // 1885 -> 1871 (2026-11-03, the walker-deletion program): sideRefused deleted -- a side the runner could not read is judged by the step's one path (judgedAtItsStep over a side that raises its error)   // 1824 -> 1885 (2026-11-02, the walker-deletion program: the agreement judge on the program road -- heldAtItsStep holds the host half's verdict over the sides the runner read, agreedAtItsStep reports the verdict of record the agreement rule decides, each counted and reported as tryAdjudicate counts the walk's agreement arm; HostHeld, the held verdict as data; nothing evaluated)   // 1819 -> 1824 (2026-11-02, the unplanned-assert census: a refusal label written only where the statement reaches a verdict -- the walk asks the host planner about every statement root, and a println is no refused assert; a measurement)   // 1815 -> 1819 (2026-11-02, M10c item 9): planArm plans the cell pool where it refused it; nothing evaluated   // 1795 -> 1815 (2026-11-02, the M10c item 8 audit's folds: the database gate refuses an engine text read at the step by name -- the batch row composes the equality at planning, so the side would be read then -- and oneTextOrigin refuses an unroll whose parts carry two statement origins; the if-root census label narrowed; nothing evaluated)   // 1794 -> 1795 (2026-11-02, M10c item 8's census: a root that is no call named for the census, the equals arm's decline named on a final decline alone; a measurement)   // 1777 -> 1794 (2026-11-02, the test-is-the-product plan's M10c item 8): deferredTextOrigin reads the origin the arm marked for a deferred text off the judgment, and the walk's run fetches such a check under it as the program road's step is sent; nothing evaluated   // 1775 -> 1777 (2026-11-02, the test-is-the-product plan's M10c): the not-a-constant census row names the side the arm would evaluate beside the assert's shape (SqlTextVerdicts.why); a measurement, nothing evaluated   // 1737 -> 1775 (2026-11-02, the test-is-the-product plan's M10c): the unplanned-assert census -- Census.unplannedAssert at each of the host planner's declines and shapeOf, an assert's callee and argument types as a label the lanes histogram; a measurement, nothing evaluated
            // NEW ROW (2026-08-19 cross-phase audit E.2): the
            // K-ORCHESTRATOR itself. Not host evaluation — statement
            // routing, session plumbing, verdict dispatch — but it
            // absorbs by design, and absorption that should have been
            // COMPILATION is exactly what a silent-growth watch catches.
            // Shrink-only like every row; bump with written justification.
            // 2695→2724 (2026-08-19 deferred-TDS): the orchestrator's share
            // of the dynamic-pivot toString — supplies the LIMIT-0 probe
            // to the LOWERING-owned composition pass (invariant 6d kept
            // the layers honest: exec never calls the middle-end, so the
            // orchestrator bridges with a probe function). Plumbing, not
            // evaluation — the '#TDS' text still composes IN SQL.
            // 2724→2728 (2026-08-20 Row-vs-Relation model B): table
            // tests spell Type.isRelation/relationSchema on the wrapped
            // form — multiline type-spelling only, zero new evaluation.
            // 2728→2363 BANKED DOWN (2026-08-22 V11): prepCanon/runCanon
            // and their records DELETED — the canon rides the side query
            // itself (wrapWithCanon), one execution per side; the
            // residual +37 over the first cut is the decline tunnel
            // (wrapped→bare→fold, the designed sentinel chain).
            // 2363→2368 (X5): the driver resolves the key tree from the
            // model for the wrap (five lines of ctx plumbing).
            // 2368→2385 (F13): identity threading — the ExecEnv carries
            // the per-env site-id minter (one InstanceIds shared by both
            // verdict sides), and lowerAndPrepare selects the identity-
            // bearing layout on the rider lane only (golden-SQL text
            // lanes stay unperturbed). Plumbing, zero evaluation.
            // 2385->2402 (F13c): identity-flag threading (evalValue/
            // executeTyped overloads) + the keys-resolver handle to the
            // Lowerer — plumbing, zero evaluation.
            // 2402->2423 (F10 v1): the canon-exec tunnel's middle rung
            // (re-wrap without the literal candidate — bare byte
            // verdicts survive a lying stamp). Orchestration, zero
            // evaluation.
            // 2423->2456 (metamodel-store leg 2026-08-28): the seed
            // hook at the one execution-setup owner — a body reading
            // the system store gets its registry extent seeded (Ddl
            // renders, the database evaluates; the extent query itself
            // is ordinary lowered SQL). Setup orchestration, zero
            // evaluation.
            // 2456->2469 (V7 batch 2): the evalValue hook overload —
            // the statement loop's envelope-splice hook threads into
            // verdict side evaluation. Orchestration, zero evaluation.
            // 2469->2472 (V7 batch 2 slice 2): DriverPkAppend applies in
            // the verdict side lane exactly as in the generic statement
            // path (the option is EXECUTION ENV — the validation-family
            // probe caught the missing ID column). Parity, not eval.
            // 2472->2482 (V7 §8 leg 1): TABULAR-shaped rider routing —
            // the executor picks the GRID canon wrap from the declared
            // result shape (static, pre-execution); the database
            // renders the row canons. Routing, zero evaluation.
            // 2482 -> 2513 (sql-producer leg slice 1, task #13): the
            // Frames.relationalActivitySql door — the activity log's
            // RelationalActivity.sql answered from the frame's OWN query
            // via the SAME engineSql render toSQLString uses (a COMPILER
            // fact retained and served, no evaluation; ExecFrame keeps
            // its source execute call for it)
            // 2513 -> 2520 (slice-3 equality half): the renderSqlText
            // Frames door — toSQLString folds POSITION-INDEPENDENTLY at
            // the splice through the SAME toSqlString K-arm (a render
            // reuse, no evaluation added; burned 94 backlog rows whose
            // asserts were walled behind statement-root-only dispatch)
            // 2520 -> 2524 (§9a transcript-fidelity fix): the schema
            // K-arm records its executed statement on the MAIN replay
            // channel too — the metadata-only recording was editing a
            // corpus-authored statement out of the mirror's ledger
            // (root cause of the 9-test experiment residue). RECORDING,
            // zero evaluation.
            // 2524 -> 2541 (§10m ladder completion): the EFFECT-arm
            // REGISTRY (method-reference map + loud-miss + the two
            // governance accessors NativeRegistryGovernanceTest pins
            // against the catalog) replacing SIX scattered silhouette
            // arms + one raw-string-literal dispatch. Table + accessors,
            // zero evaluation logic added; the growth is the price of
            // registry-equals-catalog enforcement.
            // 2541 -> 2566 (harness-deletion item 1, slice 2): ExecEnv
            // carries the AssertListener + the execute() listener
            // overload. Plumbing for the runner's scoring seam — no
            // evaluation, no routing change; run-scoped fact rides the
            // env (never a static sink).
            // 2566 -> 2571 (SQLTEXT charter §2, slice 1 2026-09-01):
            // ExecEnv carries the SqlReplayReferee beside the listener
            // (same seam, same nullable carriage, same env-not-static
            // discipline). Registration plumbing only — no evaluation.
            // 2571 -> 2594 (metamodel-as-relations group F burn,
            // 2026-09-02): ExecEnv carries the resolver's side-output
            // seed rows (constructed metamodel instances as rows) and
            // the execution setup seeds them after the model's own —
            // the same env-not-static carriage; no evaluation.
            // 2594 -> 2680 (harness burn-down batches 14-15, GROUP D —
            // the router's string entry, 2026-09-03): ORCHESTRATION only —
            // the executeLegendQuery result frame (vars bound as lets, the
            // envelope over the chain, the activity text render, runtime
            // setups for inline frames), the statement-sequence route for
            // helper bodies with non-let intermediates, and the post-inline
            // adjudication of a string-entry read. Value evaluation still
            // lowers to SQL (TypedJsonResult / TypedJsonAccess); nothing
            // here computes a value host-side.
            // 2680 -> 2692 (batch 16, group D remainder): the from() node's
            // testDataSetupCsv FACTS become seed SQL at connection
            // establishment (CsvSeed against the store) — the executor's
            // half of the CSV route; the compiler only records the facts.
            // 2692 -> 2696 (batch 30, 2026-09-03): an effectful HELPER's
            // effect-free VALUE (let runtime = initDatabase(): DDL effects,
            // then ^Runtime(...)) binds as the let would have — a frame for
            // an execute() value, a plain let otherwise; orchestration
            // (binding), no host evaluation
            // 2696 -> 2699 (batch 40, 2026-09-03): planToString over a TDG
            // plan carrier routes to TestDataGenerationNatives.planTextResult
            // (the platform's own printer) — three routing lines, no
            // evaluation.
            // 2045 → 2038 (batch 136): the engine-text funnel's two thread-local
            // scopes became a Lowerer option
            // 2038 → 2029 (batch 137): the raw-SQL ledger's static installs and the
            // record-only PRIMARY KEY ALTER strings (a write-only meta ledger)
            // are gone; the trace and the recorder ride the environment
            // 2029 → 2033 (batch 146): the importDataFlow option's append hook
            // beside DriverPkAppend — four routing lines from the frame's bound
            // context to the resolver pass; no evaluation (the database
            // computes the coalesced key threads)
            // +4 (2026-09-10, Subsumed registry): the effect-reachability scan must
            // not compile a SUBSUMED engine program's body (it cannot compile here —
            // that is why the program is subsumed); a guard, not evaluation
            // 1999 -> 2026 (feature-flag leg, 2026-09-12): the executor READS the
            // query's execution feature flags off its two engine carriers (the
            // exeCtx overload's ExecutionOptionContext, withFeatureFlags calls in
            // the body) into the frame's options and hands them to the Lowerer —
            // orchestration of a compile-time fact, no value evaluated in Java
            // 2026 -> 2036 (enum push-down, 2026-09-12): the mapping-less plan form
            // adds PUSH_DOWN_ENUM_TRANSFORM (the engine's contextWithEnumPushDown)
            // and the plan printer is told the flag — orchestration of a
            // compile-time fact, no value evaluated in Java
            // 2036 -> 2089 (2026-09-16): a declared connection's test data
            // (LocalH2 testDataSetupCSV/Sqls on an ELEMENT runtime) seeds the
            // session at establishment — the engine's own step, missing here
            // before — once per session, re-seeded after a writing statement;
            // orchestration of declared facts, no value evaluated in Java
            // 2234 -> 2259 (2026-09-20, leg 3.4): the body's verdict batch on the
            // env and its three flush points (before a let, before a non-assert
            // statement, at the body's end) — sequencing, no evaluation
            // 2259 -> 2322 (2026-09-20, leg 3.4 step 2): planValue factored into
            // planBare (the plan before the canon wrap) + planFrame (a
            // relation-rooted frame planned once at its let); the frame CTEs
            // defined at the statement's head; the splice hands the plan —
            // planning and sequencing, no value evaluated
            // +12 (leg 3.4 step 2): the declared-columns guard on a planned frame
            // 2332 (leg 3.4 step 2, 2026-09-20): the executor renders each statement with the batch's
            // frame definitions attached (renderFor) and executeTdsText takes the env
            // 2332 -> 2345 (2026-09-20, lean ladder): a let's frame is not RUN at the let
            // under a verdict batch (one statement per body) — the resultNeeded
            // overload and the reserved activity comment; sequencing, no evaluation
            // 2345 -> 2366 (2026-09-20, lean ladder rung 12): a PLAIN class-rooted let
            // is planned once and its root rows defined as the body's CTE (extentRows
            // on the frame, the census arm, the hook defining the class frame's CTE)
            // — planning and sequencing, no value evaluated
            // 2366 -> 2391 (2026-09-20, statement-origin census): every statement-sending site
            // marks WHY it runs (let / value, seed, raw, side, statement) — scopes, nothing evaluated
            // 2391 -> 2388 (2026-09-21, block-compiler rung 1): two positional flushes deleted,
            // one effect-only rule — the evaluator shrank
            // 2388 -> 2394 (2026-09-21, block compiler stage 1): the dispatch of a PURE body to
            // BodyCompiler and the batch construction factored out for it — sequencing only
            // 2281 -> 2298 (2026-10-11, the system database on a server engine, a9c83ec): ExecEnv.withSystemRoute -- a
            // metamodel read runs on the host's system connection, its tables read through the session's renames
            // (metamodel_<table>), a conflicting rename refused loudly; routing, nothing evaluated in Java
            // 2298 -> 2297 (2026-10-13, the dialect program's Phase 1c, decision D2): adaptRaw deleted; the language of
            // executeInDb's text and of a from()'s setup SQL is read by the context reader (ExecutionContext.rawLanguage)
            // and passed to the dialect (SqlDialect.raw); nothing evaluated
            // 2296 -> 2297 (2026-10-16, the dialect program's Phase 3: the test-data generator's plan takes its engine-text dialect and connection from the caller, two arguments on a second line, where it hard-coded H2's; nothing evaluated); 2297 -> 2296 (2026-10-16, the dialect program's Phase 3: the cross-store plan's four engine-text renderers are one, which also writes each node's select list; nothing evaluated); 2314 -> 2281 (2026-10-08, execution plan boundary step 2: the legacy plan's two parameter readers — its text form and its walkable form, each spelling optionality, types and template parameters itself, one with a dead `many` flag — replaced by QueryParameters, the one parameter list; nothing evaluated); 2382 -> 2314 (2026-10-04, C1: the effect scan, containsEffect, moved verbatim to compiler/spec/StatementEffects -- a compile-time fact about the typed program, the plan side's one reach into execution); 2377 -> 2382 (2026-10-04, C3b: one execution-resolution helper, resolvedToExecute — resolve, then check every touched store against the runtime's connections — used by all four BodyDriver execution paths, three of which ran unchecked; the system database opened by the declared type; nothing evaluated); 2392 -> 2377 (2026-10-03, C3a: the engine-text renderer choice — the toSQLString switch and planDialect with its default -> H2 — moved to its one owner EngineText, by declared DatabaseType; nothing evaluated); 2413 -> 2392 (2026-09-27: running a connection's setup steps moved to CsvSeed.run, beside declaredSteps which builds them, so pure/v1 execute establishes a connection through the same loop); 2415 -> 2413 (2026-09-26, execution plan step 2: a callee compare against a catalog constant reads the constant's identity on one line, `FunctionId.of(Pure.X)`, where the two-line signature-key build stood, and the context-owner family is asked by the callee's identity instead of a name held in a local; nothing evaluated); 2427 -> 2415 (2026-09-23: a runtime's declared test data moved to CsvSeed.declaredSteps, beside the CSV steps it builds; test data rows load through Executor.load); 2431 -> 2427 (2026-09-23: an execute() call's activity rows are LAZY — PlanAllocations builds the second render on first read, so the two call sites hand it the chain instead of the rendered SQL); 2436 -> 2431 (2026-09-22: the driver's hand-built view accessor deleted — the compiler hands it the view's relation); 2414 -> 2436 (views stage 3, 2026-09-22: the test-data generator's view fetch renderer — the view's relation accessor compiled and planned by the driver like any query, the fetched tables renamed by the replaceTables pass; it replaces ~150 lines of hand-built view SQL in the generator; no evaluation); 2385 -> 2414 (2026-09-22, literal folding — a side a canon rider rides is NOT folded (its canon text is the database's render): a literal-only side (golden text, seed CSV, bare number — 167 of 168 sides measured) is read from the compiler's fold instead of sent, AFTER the inliner (a helper-built golden is literal only then): the side body split into its inline and staging steps; the lines ask the folder and box its answer, they evaluate nothing) — after 2367 -> 2385 (exact-FQN datatypes)
            // 2297 -> 2296 (2026-10-16, the dialect program's Phase 3: the test-data specification's class is the model's, ConnectionSpecification.TEST_DATA_SPECIFICATION_CLASS, one line where PlatformTypes' took two; nothing evaluated)
            // 2296 -> 2298 (2026-10-18, the Cypher line's W5 legs 1 and 2a, found by the merge of main for its PR): the
            // datatype-to-store-type table gains the relational grammar's TIME and TIMESTAMP_NS column types (one entry
            // each); a type mapped, nothing evaluated
            // 2298 -> 2329 (2026-10-18, the writes design's leg 2, docs/WRITES_DESIGN_2026_10_18.md §4, L1): a store
            // write at the statement's root is lowered to its DML statement, rendered by the dialect and handed to the
            // database (storeWrite; its value the database's update count), the Lowerer's construction shared with
            // lowerAndPrepare (lowererFor), and a program that writes a store runs inside one transaction
            // (Executor.inTransaction); dispatch and sequencing, nothing evaluated in Java
            // 2329 -> 2393 (2026-10-20, the writes design's leg 6, §8): a staged let (Pure.Lite.STAGE) is run at its
            // turn into a temporary table of the session (stageRows: the let's rows lowered and rendered as the
            // dialect's CREATE TEMPORARY TABLE ... AS, handed to the database), the store its table is read under
            // (storeOf), the tables dropped once the program has run (dropStaged), and stage refused by name as a
            // statement's value; the database computes the rows, Java sequences them
            // 2393 -> 2394 (2026-10-20, the writes design's leg 4, §8: #SQL{...}# RETURNING): a staged let's temporary
            // table names its columns as the staged relation does (StagedRows.columns), Postgres folding a stored
            // column's name otherwise; one wrapped argument, a name passed, nothing evaluated
            // 2394 -> 2380 (2026-10-20, the writes design's leg 7, §8: write plans): the staged table's name and the
            // store it is read under moved to StagedRows (table, storeOf), which a write plan's staging names too;
            // the executor delegates; nothing evaluated
            // 2380 -> 2391 (2026-10-22, PR #67's review, docs/PR67_REVIEW_2026_10_22.md fixes 2, 4 and 5): a program
            // that stages rows runs in one transaction, as one that writes does; a staged table is not dropped where
            // the database drops it as the transaction ends (H2, SqlDialect.dropsStagedTablesWithTheirTransaction);
            // the staged query names its columns (lowerAndPrepare's named overload, Lowerer.namedColumns); the lets
            // around the writes are checked before the transaction opens (StagedRows.refuseLetsTheWritesChange);
            // sequencing and one delegated check, nothing evaluated
            // 2296 -> 2297 (2026-10-18, the plan path program's step 3, the text carrier: the legacy executor hands the classes' canonical layouts to the TDS text it wraps, one more argument on its own line, so a class instance's cell is spelled over them; nothing evaluated; the executor is deleted by the program's step 10)
            // 2297 -> 2323 (2026-10-18, the plan path program's step 7: the legacy executor PLANS a side for the
            // judges, planHostSide -- the let prefix, the inliner's splice, the natives' staging, the store
            // resolution, the wire reconciliation -- so both judges' sides take the one road; nothing evaluated;
            // the executor is deleted by the program's step 11; measured 2026-10-19 at step 9's merge)
            // 2296 -> 2298 on main (2026-10-18, the Cypher line's W5 legs 1 and 2a, found by the merge of main for its
            // PR): the datatype-to-store-type table gains the relational grammar's TIME and TIMESTAMP_NS column types
            // (one entry each); a type mapped, nothing evaluated. -> 2326 at main's merge into the plan path branch
            // (2026-10-22, measured): both sides' lines, nothing evaluated
            // 2391 (main, the writes line) and 2326 (the plan path branch) -> 2419 at main's second merge into the plan
            // path branch (2026-10-26, measured by the ledger's own run at d408e1b8: stripped code lines): main's
            // lowererFor and the named lowerAndPrepare carry the branch's object layouts and declared egress; both
            // sides' lines, nothing evaluated
            // 2419 -> 2316 (2026-10-27, the result boundary program's phase 5: the body driver's effects sent through
            // the plan runner, its value statements through JudgePlans, the canon rider off the value path)
            // 2316 -> 2313 (2026-10-29, track B's B1a: the body driver's schema probes and seeds read its session
            // through the seam (ExecEnv.statements); its JDBC tunnel for the grid referee and its connection
            // parameter to lowerAndPrepare are gone)
            // 2313 -> 2290 (2026-10-29, the result boundary program's track B, B1b: the Connection leaves the body driver -- its environment holds a session (Sessions.Session) and reaches the database through the seam's statements, state and version; the established-state class and its two statics moved to exec/SessionState; three unused Connection locals deleted; nothing evaluated)
            // 2290 -> 2273 (2026-10-29, track B's B2: the back half takes the query typed once (TypedQuery: its body and its spec compiler) where it typed the resolved AST itself for each of three entries, two of them delegating; nothing evaluated)
            // StatementExecutor.java renamed BodyDriver.java 2026-10-29 (track D: named for what it is), the count kept
            // 2273 -> 2282 (2026-10-29, the doors): the seeds as the plan side's setup steps the plan runner runs
            // (CsvSeed.planned, PlanRunner.setUp, the referee's recorder as the runner's listener), the environment's
            // plan-sessions and target accessors in place of its statements accessor, the transaction bracket on the
            // session -- plumbing to the one seam, nothing evaluated; exec.SetupRunner deleted with it
            // 2282 -> 2313 (2026-10-29, the doors, door 1): the body's last value statement answered to the caller's sink
            // (answerValue, the answer parameter of executeTyped, answered, toOneReader) -- a planned statement
            // streams through the plan runner (JudgePlans.streamResult), a computed side goes as host rows
            // (com.legend.testexec.SideShapes.host); plumbing to the one seam, nothing evaluated; the materialized ProgramReport gone
            // the body driver's planning helpers (the seam program's S2g, 2026-10-31), moved with no rule changed and
            // pinned where they went, so the code they hold stays on this ledger: the engine's plan text (D30's plan-time
            // values: planToString, toSQLString, the plan model) and the body planner (the resolver, the Lowerer, the
            // plan-preparation ladder, a value's road to its body); 2,281 = 1,498 + 658 + 127 - 2 (the generator's plan
            // text handed in by the driver, two lines more there)
            Map.entry("core/src/main/java/com/legend/edge/EnginePlans.java", 57),   // 75 -> 57 (2026-12-04, build 3 of the one-edition program's commit Z, the user's ruling "Okay we can delete the second PlanGen", a shrink: the step after inlining, AFTER_INLINING, answered and ddlAnswered, deleted -- the toDDL text is written at the compatibility door's input, compat.UpstreamDdlTexts, from EnginePlans.ddlText); 770 -> 75 (2026-12-04, the one-edition program's build 3, the user's ruling "Okay we can delete the second PlanGen", a shrink: legend-engine's plan and SQL texts for tests and the plan handles' rows deleted; the DDL step, its DDL text and the seed SQL stay)   // 763 -> 770 (2026-12-03, a MOVE: the plan handle's tolerance of a shape its plan model does not build, planner.PlanAllocations' catch until then, now the harness's own step's, so the product's refusal is never read as "no rows"; nothing evaluated) 726 -> 763 (2026-12-03, a MOVE: census C07b, the user's "Yes to the first two", item 35 -- the plan texts' staging, the plan handle's facts and its seeds' setup SQL moved from the planner (BodyPlanner 316 -> 291, PlanAllocations) into the step after inlining the harness installs; with C13's, C12d's and C10/C11's edge printing of the same day, not measured when they landed; nothing evaluated)   // 750 -> 726 (2026-12-03, the one-edition program's L7, census C05: legend-engine's trace comment an edition row the type-checker writes around each read, compiler.spec.edition.TraceComments, no longer the edge's plan rows' text; a shrink, nothing evaluated); 755 -> 750 (2026-12-02, the one-edition program's L2, census C12e/C12f: the EXISTS join form and the WHERE zones deleted, every door plans the EXISTS as lowered; a shrink, nothing evaluated); 757 -> 755 (2026-11-19, A2's second PR: the adapter LiteSqlText deleted, the plan text taking the edge's dialect, its params call and select-list cuts gone; a guard moving down only, approved by the user 2026-11-19 ~20:45, "Approved to move guards down"); 760 -> 757 (2026-11-19, A2 of the compatibility program, stage A ratified by the user 2026-11-19; a guard moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards down"): legend-engine's SQL text printers deleted, CP-4 -- the engine statement shape and the relational root form left engineSql, and toDDL's drop and create share one table lookup; nothing evaluated); 761 -> 760 (2026-11-18, J40.PlanStyle: the activity SQL a static of the edge, ActivityTexts' edge form, no longer the facet's override); 763 -> 761 (2026-11-18, J40, E-Java: legend-engine's plan-text line for a connection (planText) moved here from ExecutionContext.PlanConnection; the toDDL names read from NativeFn, one declaration); 762 -> 763 (2026-11-18, D's train 15: J31 -2 and F's J40 +3 -- BodyPlanner.pushDownEnums moved to the edge; approved by the user in D's session, "Yes, raise both"); 762 -> 760 (2026-11-18, the audit's J31: the template parameters held in the edge's own table; nothing evaluated)  // 764 -> 762 (2026-11-17, the edge audit's J19: the EXISTS join a request on the shape, the temporal-root branch one expression; nothing evaluated)  // 763 -> 764 (2026-11-17, Phase 6's B5 merged with d-stage 7058510a: 5b's one line, withFloatLiteralKind on the edge's Lowerer, beside B5's shape; measured on the merged tree)   // 759 -> 760 (2026-11-17, Phase 5b merged with Phase 6: 5b's one line, register S20 built under the orchestrator's GO on design (d) -- the edge's engine SQL lowers a Float literal of the plan environment's kind, passed as data (withFloatLiteralKind); nothing evaluated; the user, 2026-11-17, approved 5b's landing ('Okay'); 5b's own 724 -> 725, lost at the merge's conflict)  // 759 -> 763 (2026-11-17, Phase 6's B5, the orchestrator's ruling: the plan-text natives' dispatch and the unformatted form's strip moved here from the planner's routine table (UpstreamPlans.routineText); a switch over the catalog's routines, nothing evaluated)   // 757 -> 759 (2026-11-17, Phase 6's B5: legend-engine's statement shape, UPSTREAM_SHAPE, the edge's choice of the lowering's LoweringShape where the Lowerer held an engine-text mode; a constant, nothing evaluated)   // 745 -> 757 (2026-11-17, Phase 6's B13 COMPAT half: upstream's test-data timestamp text (the SECONDS format and its STRFTIME) moved here from testdatagen, answered as the UpstreamPlans facet's testDataTimestampText; nothing evaluated) // 744 -> 745 (2026-11-17, Phase 6's B5: legend-engine's execution-trace comment moved here from the plan node model, a constant; nothing evaluated) // 724 -> 744 (2026-11-17, Phase 6's A, the orchestrator's ruling: upstream's test forms moved off PlanStyle onto the UpstreamPlans facet the edge answers -- engineSeedSql, engineSeedSqlFromRecords, generatedTestDataPlan, each a delegation to a printer the edge already held; nothing evaluated) // 712 -> 724 (2026-11-16, W9's planner half: the style's UpstreamPlans facet, five delegating methods replacing the routine table, which the planner keeps as UpstreamPlans.routines; nothing evaluated) // the path planner/ -> edge/ (2026-11-16, W9's planner half: upstream's plan text moved to the edge, nothing evaluated differently; the row follows the file)   // 717 -> 712 (2026-11-14, S310 RULED by the user, DE2 (a): engineTestSql deleted, an execute's activity SQL the style's pick in PlanAllocations; nothing evaluated)   // 707 -> 717 (2026-10-31, the test-is-the-product plan's M2, its census re-run): toSQLString applies its own runtime argument's table renames (the connection's post-processors, read from the model) wherever it is planned -- the product stages it with no frame, and printed the text without them; nothing evaluated   // 663 -> 707 (2026-10-31, the shared preparation): the DDL text generators' text (ddlText, D30's plan-time values) from the body driver's prelude   // 658 -> 663 (2026-10-31, S2g's third step): engineTestSql, the frame planner's road to an activity's engine SQL (only the plan-text classes hold the engine-text dialect)
            // 127 -> 268 (2026-10-31, the shared preparation): the body driver's prelude's framing and its classification of a
            // statement's answer with no plan (prepare), the orchestration handle's type, the effect scan, and the bare plan with
            // no session (bare) -- from the body driver; the answers that run stay there
            Map.entry("core/src/main/java/com/legend/planner/BodyPlanner.java", 288),   // 289 -> 288 (2026-12-06, piece 2(b), a shrink: a frame's value inlined by the one inliner, UserCallInliner.ofTestBody deleted; measured 288 with LF and CRLF line endings alike)   // 290 -> 289 (2026-12-06, a shrink, the setup-SQL build's part 8: isLiteralSelect asks the call's effect, NativeFn.Effect.of, where it compared a name in two lines -- executeInDb or legend-engine's own, ruling 7); 291 -> 290 (2026-12-04, build 3 of the one-edition program's commit Z, the user's ruling "Okay we can delete the second PlanGen", a shrink: the staged side checked by the planner's refusal alone, no step handed); 316 -> 291 (2026-12-03, a shrink: census C07b -- the plan texts' staging left the planner for the step after inlining)   // 315 -> 316 (2026-12-03, L4's flags slice of the one-edition plan of record, census C16c and C25, approved by kind under its item 22 (3)): a statement's lowering refuses by name a feature flag nothing consumes (featuresOf, the one place the flags are read, Feature.answered) -- one call, where the Lowerer's own flag read and FeatureRules' four were deleted; nothing evaluated   // 316 -> 315 (2026-12-03, L4 of the one-edition plan of record, a shrink under its item 22 (3): the statement's lowerer no longer asks for the exists-join form, withExistsJoinable's call gone with the form itself, deleted by L2's C12e)   // 315 -> 316 (2026-12-02, P10 of the one-edition proof; landed with L3 under item 22 (3) of the plan of record): the body's judged side's inliner told whether the door's table reads the mark -- one argument; nothing evaluated   // 313 -> 315 (2026-12-02, the one-edition proof's P2; landed with L3 under item 22 (3) of the plan of record): the resolver handed the planner's settling of a function whose answer depends on the statement's database (OfTheDatabase.settle, the database read only where such a function stands) -- one call; nothing evaluated   // 316 -> 313 (2026-11-29, the corpus speed work, a shrink: an assert's side is lowered after the lets it still reads, by the statements' own rule, ProductStatements.seeded, where lowerAndPrepare called SeedableLets itself over every let of the body -- its call and its import gone; docs/records/corpus-speed-2026-11-29.md); 318 -> 316 (2026-11-26, the edition program's step 3: inlinedSide's two inliner forms are one, UserCallInliner.ofTestBody, which stamps a test body's own code where the door's edition asks); 342 -> 318 (2026-11-18, train 17: two shrinks from 342 measured together, F's J40 census -19 and E-SQL's J40 sql.SqlExpr -5); 342 -> 337 (2026-11-18, J40 sql.SqlExpr: the dynamic pivot text's after-lowering check gone, the edge refusing at lowering); 342 -> 323 (2026-11-18, J40's only-edge-callers census: boundContext's two overloads moved to edge.RuntimeContexts); 346 -> 342 (2026-11-18, J40: pushDownEnums moved to the edge, EnginePlans.pushDownEnums -- its callers the edge's alone); 345 -> 346 (2026-11-17, Phase 5b, register S20 built under the orchestrator's GO on design (d)): a statement's lowerer takes the plan environment's Float literal kind, passed as data (withFloatLiteralKind); nothing evaluated; the user, 2026-11-17, approved 5b's landing ('Okay')   // 343 -> 345 (2026-11-15, phase D's D1.2, register S312: the resolver handed the plan style's text of a graph fetch's key arguments -- one call, two method references; nothing evaluated)   // 341 -> 343 (2026-11-06, I1: the runtime wall's guard at boundContext -- RunScope.planning, a run that would bind a runtime's context refused by name; a guard, nothing evaluated)   // 336 -> 341 (2026-11-01, the test-is-the-product plan's M9c): lowererFor binds the environment's trace-stamp parameters (PlanEnv.stamps) as typed String plan parameters, as the program road binds every stamp it minted (PlanMaker.withStamps); plumbing, nothing evaluated   // 294 -> 336 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated   // 282 -> 294 (2026-11-01, the test-is-the-product plan's M3h, R17 C9): a statement's from() frame's own table renames merged with the environment's, a conflict refused by name; nothing evaluated   // 268 -> 282 (2026-10-31, S2j's first piece): the generator's view SQL (viewSql), from the body driver
            // a frame's chain planned (the seam program's S2g, third step, 2026-10-31): moved from the body driver, pinned where it went
            Map.entry("core/src/main/java/com/legend/planner/FramePlanner.java", 162),   // 166 -> 162 (2026-12-06, piece 2(b), a shrink: the test body's flag deleted from a frame's chain -- its parameter, its threading through chain's two calls and the package-private overload; every program's statements placed by one rule, the frame's boundary marked in the typed tree)   // 167 -> 166 (2026-12-04, the second audit of build 3's fixes, its item 2, a shrink: the predicate's first half named, executedBuild, read by relationRooted and the refusals; a plan executed with values refused by a sentence of its own)   // 172 -> 167 (2026-12-04, build 3 of the one-edition program's audit, its fix F3, a shrink: the plan an execute runs decided by one predicate, executedPlan, which chain, relationRooted and the refusal after inlining read; chain's two walls of its own the refusal's one sentence)   // 166 -> 172 (2026-12-03, found by //core:census in the one-seam audit's round, not run with C12d when it landed: C12d, the user's "Connection - okay" -- an object reference's connection is the door's connection data, carried to the frame's chain; nothing evaluated)   // 162 -> 166 (2026-12-03, L4 of the one-edition plan of record, approved by kind under its item 22 (3); the L3 audit's SF1): a frame's chain told whether it is a test body's, so a product program's and a product query's lets are placed by the query rule and a test body's by its own (ProgramKinds.answersAsATest) -- one parameter threaded through chain's two calls and a package-private overload; nothing evaluated   // 175 -> 162 (2026-12-01, the merge of step 9 into part B: measured on the merged tree -- step 9's moves (212 -> 175 on its side) and part B's B8a and B8b (212 -> 199 on its side: the string entry's relation, class and serialized envelopes deleted -- a reading no door takes off refused by name, as written and as its chain resolves it -- and the activity SQL they read, activitySql and firstMappingFqn, and the ExecutedValues kind's ask, with them) together; a shrink); 171 -> 175 (2026-11-30, step 9's S6, round 12's fix: bareLowering, the frame CTE's one entry to the planner's bare lowering, so BodyPlanner.bare stays the planner's own -- a door, nothing evaluated); 238 -> 171 (2026-11-30, step 9's S9, a shrink: the frame's CTE -- cte, its two overloads, and classExtentRows -- made only by the test planner, left for testplan/FrameCtePlanner); 212 -> 238 (2026-11-30, step 9's S10, a MOVE counted where it landed: classExtentRows, a frame's class-extent rows, from the verdict statements (lowering/VerdictSql) to the frame's own planner); 213 -> 212 (2026-11-18, train 17 item 2 TDS/CLASS, E-Java: the activity SQL rendered only when the edge's form asks); 214 -> 213 (2026-11-18, train 17 item 2 VALUES, E-Java: a serialized root's value asked of the style's ExecutedValues kind); 212 -> 214 (2026-11-15, the C5-J audit's nit: the executeLegendQuery activity through PlanAllocations.activityOrNone, one rule with execute()'s -- two effectively-final locals for its lambda; still below main's 219; nothing evaluated)   // 219 -> 212 (2026-11-15, C5-J item 4, G7: the legendQuery activity SQL's catch-and-continue deleted -- a chain with no engine-style render fails the body by name; nothing evaluated)   // 199 -> 219 (2026-11-01, the test-is-the-product plan's M9b audit, F5): relationRooted, a frame's relation-rootedness read off the query lambda's typed root with no chain built and no raise, for the body-class rule; planning over a typed fact, nothing evaluated   // 201 -> 199 (2026-11-01, MR's audit fold): two fully-qualified names split across lines joined and imported; nothing evaluated   // 176 -> 201 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated   // 172 -> 176 (2026-11-01, the test-is-the-product plan's M3g): the CTE planner takes its chain's lowering (the walk's identity lane or the product's), its old signature delegating; nothing evaluated   // 140 -> 172 (2026-10-31, the test-is-the-product plan's M3f): the frame renames' union (renames), from the body driver's frameReplaceEnv, which delegates; nothing evaluated   // 96 -> 140 (2026-10-31, the shared preparation): the frame's planned CTE and class extent rows (cte), from the body driver's buildFrame
            // a let's kind (the seam program's S2b, 2026-10-31): the frame alias analysis from the body driver, the
            // read-after-effect analysis from the body compiler, pinned where they went
            Map.entry("core/src/main/java/com/legend/planner/LetPlanner.java", 191),   // 131 -> 191 (2026-11-03, the user's ruling of 2026-11-02: an unread let IS the statement it binds -- unreadAsStatements rewrites each unread let before the body's last into its value at the same place, the reads asked of the SOURCE body (the typer substitutes a let into the lambdas that read it; readInSource, by name and occurrence) and of the typed tree; kept: a staged let, a frame alias, a value that does no work (a lambda, an element, a variable, a constant, a handle, the census carrier) and the generator's carrier until T8; planning, nothing evaluated)   // 123 -> 131 (2026-11-01, the test-is-the-product plan's M9a audit, S1): badAliasIndex names the shape aliasOf raises on, both over one unwrap walk (a private record for its two facts), so the frame rule leaves that body to the walk by name instead of catching the raise; nothing evaluated   // 107 -> 123 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated   // 110 -> 107 (2026-11-01, the test-is-the-product plan's M3 audit fold): the frame test (execute or executeLegendQuery) is NativeFn.Handle.runsAFrame, the let kinds' and the query door's one test; nothing evaluated
            // the system route planned (the seam program's S2h, 2026-10-31): the route and its tables' names, from the body driver
            Map.entry("core/src/main/java/com/legend/planner/SystemRoutes.java", 38),   // 66 -> 38 (2026-11-11, B4: every route goes to the process's in-process catalog -- the server's temporary-table renames, the in-process gate and the server's graph key deleted; the route carries its catalog's engine and dialect; nothing evaluated)   // 137 -> 66 (2026-11-09, L4b: the system target and the store's loads left for planner/SystemCatalog, registered with the planner's classes; the routes stay)   // 135 -> 137 (2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L4a: the system store's load made by the load planner and named by its content -- the identity memoized beside its steps, one record; nothing evaluated)   // 134 -> 135 (2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L1: the system store's seed step is a Load, its cadence named on its own line; nothing evaluated)   // 130 -> 134 (2026-11-08, the slice 2 lanes: the content key hashed in plain long arithmetic, two 64-bit hashes, where MessageDigest stood -- the planner's WebAssembly build (TeaVM) has no java.security; nothing evaluated)   // 93 -> 130 (2026-11-08, the plan-as-data design's step 7 (docs/PLAN_AS_DATA_2026_11_07.md 2.6): the graph's system store named by its content's key -- a hash of each table's definition and the graph's rows, derived once per graph at planning (knowledge, never a query's value); nothing evaluated)     // 94 -> 93 (2026-11-04, the core program: the store scan named, SystemRoutes.stores, and the mixed-store refusal moved to CrossStoreGuard.oneSession, which the program road's statements ask too; nothing evaluated)   // 58 -> 94 (2026-11-03, planning sends nothing: the graph's system store as the plan's own seed step, SystemRoutes.seeds -- every table's DDL and rows planned into one Setup, memoized per graph and engine, moved here from the driver's SystemDatabase, which only opens the session now; nothing evaluated)   // 55 -> 58 (2026-11-01, the test-is-the-product plan's M10a): inProcess -- whether a runtime's engine runs in process, the class rule's gate for a system-routed body; a model read, nothing evaluated
            // a side's plan made with no session (the seam program's S4a, 2026-10-31): the body driver's prelude's route
            // and planStaged/wrapSide, pinned where they went
            Map.entry("core/src/main/java/com/legend/planner/SidePlanner.java", 60));   // 108 -> 60 (2026-11-30, step 9's S10, a shrink: the canon wrap left for the test planner, testplan/SideWrap, and the judge's flag with it); 102 -> 108 (2026-11-28, step 6B slices 5+6: an assert of plain values, of a side that holds nothing, and assertContains are the product's own comparison over sides bound once -- the new path stands BESIDE the judge's old member until the kinds it does not take yet (class instances, tables, mixed lists, values typed at run time: part 2) move too, and the old member is deleted then; a growth the user was told of the same day) || 97 -> 102 (2026-11-26, the edition program's step 6, first slice: the planner's entry for a condition over bound values, SidePlanner.over -- five lines that refuse a comparison across types and hand the condition to the product's lowerer; nothing evaluated. It is the road the judge's own comparison code leaves by: VerdictSql 2286 -> 2263 and DatabaseJudge 838 -> 828 the same day, 33 lines down for these five); 87 -> 97 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated
    // Phase 1c: DbMetaData MOVED OUT of the evaluator surface — its
    // content was always pure catalog-SQL composition (zero JDBC), now
    // compiler/spec/CatalogGrids (the Typer's fetchDb retype needs the
    // registered catalog SQL; Invariant 6e forbids compiler->exec)
    // E4.b LANDED (2026-08-17): DbMetaData's row is RETIRED — the
    // shadow-H2 replay is DELETED and every metadata VALUE is now
    // database-produced (catalog queries over the AMBIENT session's
    // information_schema, F6.6's rule; identifier columns upper()'d in
    // SQL for the H2 engine-parity spelling). The residual file is
    // catalog-query ORCHESTRATION + egress decode by contract — the
    // decision rule's permitted classes. (E4.e's fold/at interpreter
    // residue DIED with HostEval's Phase-1 eviction — grids are typed
    // relations now; its stale ledger row was deleted 2026-08-19.)
    // (2026-10-27, the result boundary program's phase 3: the wires below are
    // deleted -- a result is its typed rows, spelled by a writer at the edge,
    // com.legend.result.) E5 wire rows LANDED (2026-08-17): the product wire was
    // PLAN-RENDERED (Compiler.executeWire → WireRender → Render
    // csvWire/jsonWire — the DB composes the bytes through the ONE
    // RFC-4180 owner and its own json_object policy). ResultJson is
    // DELETED (the Java JSON value policy died with it; streaming
    // writes plan-rendered row texts plus array punctuation only);
    // CsvSerializer/JsonSerializer shrank to format METADATA
    // (id/contentType/streaming capability — no serialize method
    // exists on the registry surface anymore), so their size rows
    // are retired rather than pinned.

    /** NAME rows (surgical surfaces inside shared files): explicit
     * name-family regex, EXACT pinned occurrence count (definitions and
     * call sites both — a stable proxy; any drift is a conscious
     * decision). */
    private static final Map<String, Object[]> EVICT_NAMES =
            new LinkedHashMap<>();

    static {
        // E4 — StatementExecutor's (BodyDriver since 2026-10-29) walk family. 42→40 (2026-08-21):
        // activityEnvelopeRead moved to compiler.spec.ResultEnvelopeSplice
        // (splice-ownership leg slice 1, Invariant 7) — there it is a
        // private REWRITE RULE; the Java-side derivation it asks for
        // (AggAwareActivities.rewrittenQuery) stays executor-side behind
        // the Frames SPI and stays on this ledger's radar.
        // (batch 18, 2026-09-03 — plan nodes as rows: the plan model's
        // ROWS registration lives in PlanAllocations; this row's count
        // stands at 40, the walk's own planModel call retires with planWalk.)
        // 40 -> 5 (batch 55a, 2026-09-04): the walk family is DELETED —
        // planWalk/walkProp/walkFilter/walkResult/constructNode/constructOp/
        // nodeValue/typeRefSimple are gone with MetamodelWalk/MetamodelSteps;
        // what stands is the plan MODEL (planModel, planConnOf,
        // 5 -> 3 (batch 114, execution context as a VALUE, 2026-09-06):
        // connectionStoreElementOf is gone — the plan connection reads
        // the bound ExecutionContext (its store, its connection instance).
        // connectionStoreElementOf) that PlanRows turns into rows.
        // 2026-10-31 (the seam program's S2g): the plan MODEL left the body driver for the planner with the engine's
        // plan text (planner/EnginePlans), the same three sites, so the row follows the file (path only)
        // 2026-11-16 (W9's planner half): to the edge with the engine's plan text (path only)
        EVICT_NAMES.put("core/src/main/java/com/legend/edge/EnginePlans.java",
                new Object[]{"(planWalk|walkProp|walkFilter|walkResult|planModel|planConnOf|constructNode|constructOp|nodeValue|typeRefSimple|activityEnvelopeRead|connectionStoreElementOf)\\(",
                        // 3 -> 5 (2026-11-16, W9's planner half): the UpstreamPlans facet's planModel, declared and
                        // delegating to the same walk -- a name, no new site
                        // 5 -> 4 (2026-11-17, J4 of the edge audit: the facet answers the handle's rows, planRows, its
                        // planModel declaration gone; the walk's call stays)
                        // 4 -> 0 (2026-12-04, the one-edition program's build 3, the user's ruling "Okay we can delete
                        // the second PlanGen": the plan walk deleted with the plan handles' rows; the eviction landed)
                        0});
        // E4.d batch 1 LANDED (2026-08-17, user-ratified "engine-exact
        // text is a lower TARGET"): the second DDL speller is DEAD —
        // dropTableStatementText/createTableStatementText/engineSpell
        // merged into the ONE generator (Ddl.createTable + Flavor
        // {H2_EXEC, DUCK_EXEC, ENGINE_TEXT}; the flavored type spelling
        // is the only per-target delta). This row pins the dead names
        // at zero. setUpDataSqlsText* remain as the engine-text
        // setUpDataSQLs walkers, now composing THROUGH the one
        // generator — engine-golden text of the model's own seed data
        // (compilation-class; asserted against engine goldens); the
        // edge's since 2026-11-18 (J32: edge.EngineSeedText).
        // 2026-10-08: CsvSeed/Ddl/RowLoad text half moved exec -> setup, execution plan boundary step 2's opening
        // piece; docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §9 (path only)
        EVICT_NAMES.put("core/src/main/java/com/legend/setup/Ddl.java",
                new Object[]{"(dropTableStatementText|createTableStatementText|engineSpell)\\(",
                        0});
        // E2 LANDED (2026-08-17): the host-side row explosion is DEAD
        // — the scalar-stream projection explodes IN SQL (LEFT LATERAL
        // UNNEST at project lowering; probe: ZERO firings on the full
        // sweep). This row pins the deletion: a list cell in a scalar
        // slot is a loud lowering-defect wall now, never a repair.
        // (its Executor.java row left 2026-10-27 with the file: the result boundary program's phase 5 deleted the
        // legacy executor whole, so nothing remains to pin the explosion's deletion in)
        // E3 LANDED (2026-08-17): the frame is a one-Variant-column
        // VALUES relation — each cell an object's RAW JSON TEXT, every
        // property a typed variant extraction IN SQL (get + to-cast +
        // toOne); the DATABASE does all value interpretation. This row
        // PINS the deletion of the Java realization (classSource /
        // cellText / Json.parseAll — the lossy string grid) at zero.
        // The scissors (a lexical string-aware brace scan cutting the
        // payload into records) moved to the planner with the frame's
        // move onto the data: load (B2a, 2026-11-11: DataSources.records,
        // each record a row of the plan's load, never of the statement);
        // no JSON value ever materializes in Java.
        EVICT_NAMES.put("core/src/main/java/com/legend/resolver/JsonSourceFrame.java",
                new Object[]{"(classSource|cellText)\\(", 0});
        // E5 LANDED (2026-08-17): the testdatagen ROW TEXT is SQL — the
        // cell display casts, the '---null---' token, and the comma
        // joins all ride the projection; Java (csvEnvelope) assembles
        // only the ENVELOPE from catalog metadata (schema/table/header
        // lines, table separators) and appends DB-produced lines. This
        // row pins the deleted value composition at zero. headerCase is
        // re-registered PERMANENT: identifier-DISPLAY casing over
        // catalog names (the engine's H2 uppercase parity rule) — no
        // value ever flows through it (decision rule: metadata text,
        // census-classified).
        EVICT_NAMES.put("core/src/main/java/com/legend/testdatagen/TestDataGenerator.java",
                new Object[]{"renderCsv\\(", 0});
        // E1 LANDED (2026-08-17): the composition family is DEAD — the
        // PLAN emits the PCT wire text (Lowerer/Render pctTds via
        // PctRender at the execution seam; PCT 1110/1110). This row now
        // PINS the deletion at zero. The adapter-contract RESIDUE moved
        // to the PERMANENT register: createTDSResult (wraps the DB text
        // into the TDSResult CoreInstance; deleted 2026-10-28 with the
        // TDS text crossing), multText (model-source
        // extraction, ingress), stripTrailingZeros (scalar-bridge date
        // instance precision decode), remapErrorMessage (error-text
        // adapter, H4 known weakness documented), reEscapeStringLiterals
        // (interpreter-artifact ingress).
        EVICT_NAMES.put("pct/src/test/java/org/finos/legend/lite/pct/extension/ValueBridge.java",
                new Object[]{"(formatAsTds|formatValue|formatDate|purePctName)\\(",
                        0});
        EVICT_NAMES.put("pct/src/test/java/org/finos/legend/lite/pct/extension/PctExecuteNative.java",
                new Object[]{"(formatAsTds|formatValue|formatDate|purePctName)\\(",
                        0});
    }

    /** The EXEC PACKAGE is a CLOSED REGISTER (Tier-2 audit 2026-08-18;
     * ADVERSARIAL_TENET_AUDIT §3 probe: "new class in com.legend.exec
     * hashing a live cell" landed GREEN — exec had no class-list pin).
     * The egress boundary lives here; a NEW class is a new egress
     * surface and registers consciously. Exact in both directions. */
    private static final java.util.Set<String> EXEC_CLASSES =
            java.util.Set.of(
                    // RowDecode.java (2026-10-18) left the register 2026-10-27 (the result boundary program's
                    // phase 3): moved to the plan side's result package, where a host's rows decode by it too
                    // 2026-10-08: CsvSeed/Ddl/RowLoad text half moved exec -> setup, execution
                    // plan boundary step 2's opening piece (docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md
                    // §9): CsvSeed.java, Ddl.java and RowLoad.java left the register (no JDBC, no
                    // egress: they write text and rows); SetupRunner.java was CsvSeed.run, the half
                    // that ran them on a connection -- deleted 2026-10-29 (the doors): the runner runs the
                    // steps (PlanRunner.setUp)
                    // execution plan step 3 (2026-10-09, docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md
                    // §9): THE RUNNER -- a plan's own statement run as the plan says, model-free
                    // (ArchitectureTest.theRunnerIsModelFree): PlanRunner binds the plan's slots and
                    // carries the database's text out, writing a value's type into a plan's type hole;
                    // PlanParameters checks a caller's typed values (none parsed, none computed:
                    // a Float bound as its literal is typed, SqlTyping.floatDecimal); PlanSessions gives out
                    // sessions by the plan's target and runs its setup once. No value is computed or compared:
                    // the database executes. BulkLoads.java (an engine's loader found) left 2026-11-10 (A2,
                    // docs/DATA_DELIVERY_DESIGN_2026_11_10.md): deleted with the plan's rows step, the model's data
                    // statements in the plan
                    "PlanRunner.java", "PlanParameters.java", "PlanSessions.java",
                    // 2026-11-08, the plan-as-data design's step 3 (docs/PLAN_AS_DATA_2026_11_07.md 2.8), the user's ruling: the runner's program half, its own target until step 9's S8 (2026-11-30) folded it into exec as its one walker -- a program's steps on one
                    // session and a callback at a step it does not know; no value is computed or compared
                    "ProgramRunner.java",
                    // 2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L1: a file's load, its data -- the plan's reference
                    // read through the run's stores, its size and digest checked, the verified bytes written to a copy
                    // of the runner's own, which the DATABASE reads with its own reader (text corrected 2026-11-12, the
                    // final audit: until A3 the bytes were split into text cells here and streamed; since then nothing
                    // here reads a cell); no value is computed or compared, and no session is touched (PlanRunner sends)
                    "DataLoads.java",
                    // a live source's admission (L6a, 2026-11-10, the user's ruling: a file: source is a pointer):
                    // the run's configured directories, a location's real path compared with them and its path
                    // handed to the binding, or the source refused by name; no value is computed and no session
                    // is touched
                    "SourceAdmission.java",
                    // the Statements seam (2026-10-17, docs/MONGODB_PLAN_2026_10_16.md D12): what a session does
                    // with a plan's text -- JdbcStatements is the runner's JDBC moved whole (prepare, bind, run,
                    // the one getString: carriage); DatabaseConnector (main's Phase 5, listed below since its merge,
                    // 2026-10-22) is also the seam a database with no JDBC joins through, beside the drivers. No value
                    // is computed or compared: the database executes
                    // the typed seam (2026-10-18, the plan path program's step 7,
                    // docs/PLAN_AND_RESULT_MODEL_2026_10_18.md §3 and §4): JdbcDecode reads a row's cells from
                    // the driver by the plan's columns, one carrier conversion each (the legacy executor's fetch
                    // and unwrap rules, the slot first). CORRECTED 2026-11-12 (E2; docs/LEAN_PRODUCT_P3_2026_11_10.md
                    // §9 item 1: "nothing computed, nothing compared" was false): its carrier reads AND the P3 residue
                    // it still holds -- a REAL respelled through its four-byte text (site 1), BigQuery's decimal zeros
                    // padded (site 2), a BC year's era repaired (site 4), each going after D1 -- are counted by name in
                    // WriterCarriageGuardTest's register, which now scans exec; the zone shift (site 3) and the kinds
                    // chosen from a cell's text (site 5) are deleted. RowDecode (step 6) stays for a document's row
                    // and a JSON-carried cell, under the same guard
                    "JdbcDecode.java",
                    // the JSON a database writes with a bare token for a double that is not finite (2026-10-27,
                    // the result boundary program's phase 5; DatabaseConnector.decoding().nonFiniteJson): the typed
                    // reader's parse of such a cell, the token kept to be written back; nothing computed
                    "NonFiniteJson.java",
                    "Statements.java", "JdbcStatements.java",
                    // ExecutionResult.java renamed TypedSide.java 2026-10-29 (the result boundary program's track D: the
                    // judges' collected side, its old-door role gone); Executor.java left 2026-10-27: deleted (phase 5)
                    // leg 3.4 (2026-09-20): the body's DEFERRED verdict
                    // statements sent as one statement and reported in body
                    // order; the SQL shape is the lowering's, the row's
                    // judgment the verdict arm's — no value compared here
                    // D72, 2026-10-30 (B2, the wall): Column and Row left for judge (a judged side's column in the
                    // compiler's types; the runtime's row is typed by the plan's own column), SystemDatabase for the
                    // root (the driver's: keyed by the graph, seeded through the plan side's DDL and dialect)
                    // Census.java left 2026-11-08 (the plan-as-data design's step 0): the one census owner moved to
                    // //core:diagnostics, which both the planning and the running halves reach (counters only)
                    // BulkLoad.java (2026-09-23, the seam an engine's own bulk API joined through) left 2026-11-10
                    // (A2): deleted with DuckDB's Appender, the model's data statements in the plan
                    // C3c (2026-10-04): a driver's own cell types, found beside the
                    // driver by ServiceLoader (DuckDB's JSON node to its text); the
                    // executor names no driver class. Carriage only
                    "DriverCells.java",
                    // C3b (2026-10-04): the execution side's ONE session owner, which
                    // absorbed JdbcMetadata (the driver's one metadata read, kept out of
                    // Compiler so the plan surface loads without java.sql): a handed
                    // session's product checked, a declared connection or a private
                    // in-memory database opened; reads names, computes nothing
                    "Sessions.java",
                    // the dialect program's Phase 5 (2026-10-16, docs/DIALECT_LEAK_CENSUS_AND_PLAN_2026_10_12.md):
                    // each database's sessions in a connector of its own -- its driver's product name, the URL a
                    // declared connection opens, its private in-memory instance -- and Connectors the one place
                    // a declared type finds its connector; Sessions asks them. Names, URLs and openings, and
                    // MariaDbConnector's one fixed read and reset of a session's held raise (its two statements,
                    // moved from Sessions): nothing is evaluated, produced or compared
                    "DatabaseConnector.java", "Connectors.java", "H2Connector.java", "DuckDbConnector.java",
                    "SqliteConnector.java", "PostgresConnector.java", "MariaDbConnector.java",
                    "MySqlConnector.java", "SnowflakeConnector.java", "DatabricksConnector.java",
                    "BigQueryConnector.java", "TrinoConnector.java", "ClickHouseConnector.java",
                    // EffectSink.java deleted 2026-11-07 (I2: never constructed once the walk's effect sends went)
                    // lean ladder (2026-09-20): env-switched diagnostics (LEGEND_LITE_PREP_TRACE) writing the
                    // verdict batch's branch sizes; no value a verdict reads is produced (its timed prepare/execute
                    // arms deleted 2026-10-29, the doors' audit D64: callerless since the plan runner)
                    // THE SYSTEM DATABASE (user ruling 2026-09-02): the
                    // graph's metamodel rows in a database of their own,
                    // separate from every user connection — opened once
                    // per graph per engine, written once; store-reading
                    // bodies ROUTE to it (BodyDriver). Egress only:
                    // seed DDL + content-addressed constructed rows; no
                    // value a verdict reads is produced here
                    // Phase 2 (One-Platform Plan): THE COMPARISON LAYER —
                    // the platform assert family (spec = legend-pure's
                    // essential/tests/*.pure) + the TDS-grid compare
                    // policies. Verification CONSUMES two produced sides,
                    // never produces a result (the permanent-allowed
                    // decision rule); wireEquals' private copy DIED here.
                    // B7 (truthfulness burn): the ONE owner of raised-
                    // message envelope unwrap — provenance-scoped
                    // (sentinel pair), so native errors keep their class;
                    // replaced the adapter's remapErrorMessage AND
                    // AssertErrorNative's broad prefix regex
                    "RaisedErrors.java",
                    // JUDGING_TWO_MODES step 2 (2026-09-17): HOST MODE's ONE
                    // judge — every equality the host answers (scalars by
                    // declared kind, collections, grids, the two JSON rules
                    // the engine has), the one counted leniency; the lattices
                    // in PureAsserts / TdsCompare / JsonCompare /
                    // TestAssertions became delegations to it. It compares
                    // two produced sides and never produces a value.
                    // (H2Settings.java: H2's URL settings, DELETED 2026-10-16 -- into H2Connector.SETTINGS,
                    // the dialect program's Phase 5)
                    // leg 3.3 (2026-09-19): the wire-decided kinds of a
                    // store-reading verdict side are the DATABASE's — one
                    // prepare (no row fetched), the reported type cast
                    // onto the projection so the canon spells the wire's
                    // kind (the engine types a cell by result-set metadata,
                    // never by the store's declaration; §4t). A schema read
                    // at the execution seam, ColumnProbe's own pattern; no
                    // value a verdict reads is computed here.
                    // D71, 2026-10-30 (the seam-and-wall program's B1): the judge layer left for com.legend.judge (com.legend.testexec since 2026-11-09, slice 5)
                    // (TESTEXEC_CLASSES, SystemJavaEvalLedgerTest's since step 9's S6, 2026-11-30: PureAsserts, TdsCompare, Equality, CanonicalForm, CanonicalDivergence,
                    // TypedSide, VerdictBatch, CanonRider, InstanceIds, SqlTypeCensus, PrimitiveCensus, AssertListener,
                    // SqlReplayReferee) and the probes for the root (ROOT_CLASSES: ColumnProbe, GridProbe, DynamicPivot,
                    // and WireProbe, the probe half of WireTypes); exec is the runtime: a plan and a session to typed rows
                    "WireTypes.java",   // the wire TABLE only since D71 (JDBC's type codes to the SQL vocabulary)
                    // 2026-10-29 (the result boundary program's track B, B1b): what a body driver ESTABLISHED on a
                    // session -- the seeds it ran by their sources, the reported column types per statement, the
                    // write mark -- keyed weakly by the session's connection; the driver's own ESTABLISHED map and
                    // its Established class, moved to the seam so the driver holds a session and no JDBC. A memo of
                    // facts the database reported; no value a verdict reads is computed here.
                    "SessionState.java",
                    // (ExecutionTrace.java, batch 83's execution-trace comment written in front of every statement
                    // at the JDBC boundary: DELETED by C1, 2026-11-12, the user's ruling of 2026-11-10 -- the database
                    // receives exactly the plan's text; the execution id is the runner's bound value, register S304)
                    // (TestResources.java: the per-run resource resolver — DELETED
                    // in batch 138, it rides ExecuteOptions.resources now)
                    // (QueryPlan.java and ResultShape.java: LEFT exec for com.legend.plan
                    // 2026-09-27, move group F — plan facts on compiler types only, never
                    // an execution class; rows deleted, the register shrinks)
                    // Phase 1c: the LIMIT-0 schema probe — the
                    // DynamicPivot.staticize model (a FIRST query pins a
                    // late-bound raw grid's columns; schema read only,
                    // never values). The REWRITE pass moved to
                    // resolver.RawGridSchema (Invariant 7, staged
                    // compilation); only the probe stays in exec.
                    // StatementOrigin (2026-09-20): the statement-origin CENSUS — a thread-scoped
                    // mark + counters; sends nothing, reads no value; printed by the corpus lanes
                    "StatementOrigin.java",
                    // R1 (CANONICAL_FORM_SPEC §0): the byte-channel
                    // REFERENCE render + its divergence census. Pure
                    // MEASUREMENT beside the comparison layer — probes
                    // consume two produced sides and count agreement;
                    // neither class can produce a result or affect a
                    // verdict (the probe returns void). R2 moves the
                    // render of record into SQL; these stay as the
                    // permanent parallel-referee half.
                    // V11 (2026-08-22, user-ratified single-query
                    // canon): the rider that carries DB-computed canon
                    // texts OUT of the one side execution — pure
                    // carriage state (candidate kinds + harvested
                    // VARCHAR cells + decline reason); no JDBC, no
                    // evaluation, no verdict logic. It EXISTS so the
                    // second per-side execution (runCanon) could be
                    // deleted — tenet #1's number went DOWN with it.
                    // D4 (arch-audit 2026-08-28, user-ratified): the
                    // DECLINE-TAXONOMY REGISTER — a constants list of
                    // the byte channel's refusal prefixes, guarded by
                    // CanonDeclineTaxonomyTest so a respelled reason
                    // can never silently split a census class. Pure
                    // data: no JDBC, no evaluation, no verdict.
                    // F13 (2026-08-22, OPEN_REGISTER): the SITE-ID
                    // minter for synthetic instance identity — an
                    // IdentityHashMap from construction-site NODE to a
                    // deterministic id, scoped to one ExecEnv. Pure
                    // bookkeeping: no JDBC, no evaluation, no verdict —
                    // the id EMITS into SQL as a struct literal (the
                    // database still computes every compare over it).
                    // TYPED-IR Slice 1 (2026-08-23, user-ratified deep
                    // fix): the LABEL-LIE CENSUS — declared OutputCol
                    // labels vs the bottom-up SqlTyping judgment, per
                    // executed plan. Pure measurement beside
                    // CanonicalDivergence (probes consume a finished
                    // plan and count; nothing here produces a result).
                    // Its wire arm (a ResultSet's metadata against the labels) deleted 2026-10-29 (the doors'
                    // audit D64: callerless since the plan runner), with its counters and the pins on them
                    // the PRIMITIVE CENSUS (2026-10-12, the coverage map, docs/PRIMITIVE_COVERAGE_2026_10_12.md):
                    // reads each executed plan's MIR primitives and counts them by the statement's outcome, under
                    // a diagnostics switch only. Pure measurement beside SqlTypeCensus: no JDBC, no value
                    // computed, nothing a verdict reads.
                    // HARNESS-DELETION item 1 slice 2 (2026-08-31): the
                    // assert-verdict OBSERVER interface — one callback
                    // the runner supplies to score (count/attribute)
                    // verdicts the platform judges. Pure notification:
                    // no JDBC, no evaluation, no verdict logic — it
                    // exists so the harness's own assert orchestration
                    // can delete at the whole-test cutover.
                    // SQLTEXT charter §2 (slice 1, 2026-09-01): the
                    // replay-oracle SPI — one interface the harness
                    // implements (its H2 mirror) and registers on
                    // ExecEnv beside the listener; production
                    // registers nothing and a SQL-text assert walls
                    // loudly. Pure seam: no JDBC of its own, no
                    // evaluation, no verdict logic — rows come from
                    // the REFEREE database, judgment stays in the
                    // verdict layer.
                    // SQLTEXT slice 3 (2026-09-01): the text-emission
                    // CENSUS — pure counters (LongAdders) the sql-text
                    // verdict arms feed and the runner prints. Under
                    // the row-verdict charter text match/diff is a
                    // census number, never a verdict: nothing here can
                    // affect one (the CanonicalDivergence pattern); no
                    // JDBC, no evaluation.
                    "package-info.java",
                    // 2026-11-09, slice 5: PrepTrace moved to diagnostics (a trace switch, read by planning and run alike).
                    // THE SYSTEM DATABASE HOLDER, the driver's until slice 5 (hole 2): the current system database of
                    // each engine, found by the plan's own target and leased per run; it opens and closes sessions
                    // through the seam's doors and evaluates nothing
                    "SystemDatabase.java",
                    // 2026-11-09, slice 5's two doors: a product plan's run (the door's runPlan until then: where the plan
                    // says it runs -- its writes on its own sessions, a read on its answer's target's session, a constant
                    // on none) and the contract of where a read's session comes from (the door's Source); both take the
                    // plan and nothing of the model, and evaluate nothing
                    "ProductRun.java", "SessionSource.java");



    /** THE ROOT, closed (user directive 2026-09-01, SQLTEXT slice 3; step C, D73, 2026-10-30): the top-level package
     * holds the product's public doors and nothing else -- the plan side's {@code Compiler}, {@code TypedQuery},
     * {@code HeldModels}, the product's {@code Execution} and the test body's {@code TestExecution} and
     * {@code ExecuteOptions} (the two execution doors split in slice 5, 2026-11-09). Until D73 it held the
     * executor and the verdict arms too (exactly where host evaluation likes to creep back in), told apart from the
     * plan side by Bazel alone; the machinery is {@code planner/} and {@code driver/} now, each a closed register
     * below, and a NEW file at the root is a new door, registered consciously. */
    private static final java.util.Set<String> ROOT_CLASSES =
            java.util.Set.of(
                    "Compiler.java", "TypedQuery.java", "HeldModels.java",
                    "Execution.java",
                    // (the test body's door and its options, TestExecution.java and ExecuteOptions.java: registered in
                    // the test runner's root, TEST_RUNNER_ROOT_CLASSES, since step 9's S5, 2026-11-30 -- they moved there; a row of
                    // SystemJavaEvalLedgerTest since S6)
                    // (ExecutionIds.java, the test door's mint of one id per execute(), went 2026-11-12 with the user's
                    // ruling: one execution id per plan run -- the door mints the run's id itself)
                    "package-info.java");


    /** THE PLANNER'S MACHINERY, closed (step C, D73, 2026-10-30): a typed query to its plan -- the plan maker, the
     * system store's rows, a program's facts, a query's parameters, the cross-store guard. Part of
     * {@code //core:planner} with the root's three plan-side doors; depends on no execution class
     * ({@code ArchitectureTest.plannerIsExecutionFree}). Exact in both directions. */
    private static final java.util.Set<String> PLANNER_CLASSES =
            java.util.Set.of(
                    "PlanMaker.java",
                    // 2026-11-12, E-1 of the total-wall program (the user's ruling: the lean-SQL sets' capture OUT of
                    // the product): the planner's one typed observer hook -- told what the text doors made, reading
                    // nothing back; none installed in the product, a test harness's in its tests; nothing evaluated
                    "PlanningObserver.java",
                    // 2026-11-08, the plan-as-data design's step 7 (docs/PLAN_AS_DATA_2026_11_07.md 2.6): the plan's copy of a
                    // connection description made from the model's, variant by variant and field by field; nothing evaluated
                    "ConnectionPlans.java",
                    // 2026-11-08, the plan-as-data design's step 3 (docs/PLAN_AS_DATA_2026_11_07.md 2.8): a program's step as the planner holds it, a product node or an extension's by its handle
                    "PlannedStep.java",
                    // 2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L2 (P2): the one place a plan's load is made and the
                    // one identity scheme (a digest of the steps' content, every digest in it); data in, no value computed
                    "LoadPlanner.java",
                    // 2026-11-12, C2 (D4, the charter's A3(c)): a target as its dialect writes it -- the database, the
                    // session setup and the error read-back the dialect declares, copied into the plan; nothing evaluated
                    "Targets.java",
                    // 2026-11-12, register S303 (the user's ruling of that day: SYNTHESIZE's simple slice, DuckDB alone):
                    // a declared table's rows as one load -- the table made as declared, then one statement whose every
                    // value is a formula of the row's number the DATABASE computes; the planner chooses each column's
                    // formula from its declared type and the request's knob (model and request text, never a value)
                    "Synthesize.java",
                    // 2026-11-14 (the desk roadmap's C0, the user's go of that day): an ingest dataset's landing as three
                    // loads -- its table made as declared, a batch the host holds attached by name and put in by the
                    // write mode, the retention kept by arrival -- each from the ingest's declaration (model text, never
                    // a value); the database moves every row
                    "IngestPlanner.java",
                    // 2026-11-14 (the desk roadmap's B1, the user's go of that day): the topics a database's streams read,
                    // each a dataset's name, columns, key and retention read from its ingest's declaration -- model text
                    // alone, no row and no value
                    "IngestTopics.java",
                    // 2026-11-15 (docs/DEPLOYMENT_DESIGN_2026_11_14.md step 1; replaces 2026-11-14's DeephavenStartup,
                    // deleted with the generated Groovy it wrote): a deployment checked, and its live Deephaven target's
                    // plan rendered as data -- each landing table's topic, brokers (the deployment's source), columns and
                    // keep, read from the model's declarations; model text alone, no row and no value
                    "DeploymentPlanner.java",
                    // 2026-11-15 (docs/DEPLOYMENT_DESIGN_2026_11_14.md step 2): what a deployed data product reads --
                    // its model groups' mappings' main tables as the compiled bindings stamp them, and its access
                    // points' table reads -- each found among the ingests its store includes; model text alone, no row
                    // and no value
                    "DataProducts.java",
                    // 2026-11-12 (the user's ruling "Yes do 5 and 6": Studio's SQL playground through the planner): a
                    // person's one statement as a plan, carried as written -- never parsed, rewritten or split; the
                    // planner computes nothing, the database answers the relation it reports
                    "Authored.java",
                    // 2026-11-12, the final audit's 1(b) (the user's ruling; B3's contract): a snapshot's copy as one
                    // writing plan -- the pull planned as the product plans its one statement, the copy its statement's
                    // tree written by the dialect (CREATE TABLE ... AS), its payloads the pull's; schema, drop and copy
                    // the host's operations, on a target carrying the database's transaction; nothing evaluated
                    "SnapCopy.java",
                    // 2026-11-12, the final audit's item 2 (the user's ruling (b); B3's contract): a DataCube table Output
                    // as one writing plan -- a created table's DDL from the rows' relation type (each Pure type mapped
                    // by the dialect, every name delimited), then the store write the planner plans; the program's text
                    // the parser's own reading of a template, the rows and the target placed as protocol nodes;
                    // nothing evaluated
                    "OutputPlan.java",
                    // 2026-11-10, docs/DATA_IN_THE_PLAN_2026_11_09.md L6b: a query's data: sources as one load into
                    // session tables named by their content's digest, the payload split into its elements verbatim
                    // (build-time model text, compared never computed) and the source read as its table
                    "DataSources.java",
                    // ContentRows.java (2026-11-10, L6c: the model's rows inline or from the load's bundle through a
                    // text staging table) left the same day (A2): every table's rows a content blob of statements,
                    // setup.LoadSteps
                    // 2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L4b (docs/SYSTEM_CATALOG_DESIGN_2026_11_08.md): the one
                    // maker of a system target and of the store's loads -- the catalog's ONCE load (its tables, the
                    // platform's rows), a model's registration (its rows less the platform's, compared as multisets of
                    // texts), a server's whole store; knowledge, no value computed
                    "SystemCatalog.java",
                    "MetamodelSeeds.java", "OpSeeds.java",
                    // (ProgramFacts.java left for the test planner 2026-11-30, step 9's S9: the test plan's facts; the
                    // compiler's effect door asks the effect scan itself)
                    "QueryParameters.java",
                    "CrossStoreGuard.java",
                    // the planning half of a body's environment (the seam program's S2g, 2026-10-31): the model, the
                    // runtime, the dialect, the lets, the renames, the frame, the features -- what a statement is
                    // planned against, no session. InstanceIds.java DELETED 2026-10-31 (the test-is-the-product plan's
                    // M1, B9): it was the lowering's ObjectSites twice over, and one program's objects take one minter
                    "PlanEnv.java",
                    // a door's edition as the planner reads it, and the product's (the edition program's step 2,
                    // 2026-11-26; docs/records/edition-plan-to-finish-stage-b-2026-11-25.md sections 2.2 and 2.3): an
                    // interface of questions about the program's shape or the door (what is stamped, a test body's
                    // own code among it since step 3, whether
                    // written flags are read, the lowering's table for a database) and its product form, which
                    // answers no to each and hands the table with no row; signatures and constants, nothing evaluated
                    // (Edition.java, LiteEdition.java: deleted build 4 of the one-edition program, 2026-12-04 -- the edition the type-checker's alone; a down move)
                    // the body driver's planning helpers (the seam program's S2g, 2026-10-31): the body planner (the
                    // statement resolver, the Lowerer and the plan-preparation ladder, a value's road to its body),
                    // the engine's plan text (EnginePlans, EngineText, its envelope, SqlTextInputs), the handles' and
                    // activities' rows (PlanAllocations, AggAwareActivities) -- planning work, no session, moved from
                    // the driver with no rule changed
                    // (EnginePlans, EngineText and the envelope left for the edge 2026-11-16, W9's planner half; the planner
                    // named upstream's plan text as the style's facet, UpstreamPlans, and its lazy routine table,
                    // PlanTextRoutines, until 2026-12-03 -- both deleted with census C07a and C07b of the one-edition
                    // program, the step after inlining in their place: one neutral step the planner hands a statement to
                    // and takes back checked, names none of upstream's text; planning, nothing evaluated; the step
                    // itself, AfterInlining.java, deleted 2026-12-04 by build 3 of the one-edition program, its commit Z)
                    "BodyPlanner.java",
                    // the step's checks and the product's step (2026-12-03, census C07b and the one-seam audit): a
                    // statement taken back from the step checked (its type kept, no user call written in), and the
                    // product's step, which refuses a plan-text call by name; nothing evaluated (since build 3's commit Z,
                    // 2026-12-04: the refusal alone, checking each statement the planner prepares)
                    "StepAfterInlining.java",
                    // where legend-engine runs code, worked out for every program from its shape (P10 of the one-edition
                    // proof, 2026-12-02; landed with L3 under item 22 (3) of the plan of record): two facts of the program, nothing evaluated
                    "Placement.java",
                    // a frame's chain (S2g's third step, 2026-10-31): the execute call to the chain its readers splice
                    "FramePlanner.java",
                    // a let's kind and its read analyses (S2b, 2026-10-31): where a let's rows live, decided with no
                    // session; the connection-chain read analysis with it, the driver's until then
                    "LetPlanner.java",
                    // (ConnectionLets.java left for the test planner 2026-11-30, step 9's S9: only its body class and its
                    // kinds read it)
                    // the system route (S2h, 2026-10-31): the system store's database and its tables' names, planned
                    "SystemRoutes.java",
                    // a statement's body prepared, or the kind of answer it is given with no plan (the shared
                    // preparation, 2026-10-31): a closed result type the driver dispatches on
                    "Prepared.java",
                    // (EffectPlanner.java, S2d's effect statements, left for the test-planning library at M3d, 2026-10-31)
                    // a side's plan (S4a, 2026-10-31): a statement's or a verdict side's body prepared under its system
                    // route, lowered and wrapped as its judge reads it, with no session; the driver opens the route
                    "SidePlanner.java",
                    // (SqlTextInputs.java left for the edge 2026-11-18, J40's only-edge-callers census)
                    "PlanAllocations.java",
                    // (RoutedQueries.java, an execute's routing activity text, a two-form hook of the plan style (J5
                    // of the edge audit, 2026-11-17): gone 2026-12-03, C15 of the one-edition program -- the set a
                    // query was routed to is a product fact, legend-engine's door prints its text; a shrink)
                    // (ExecutedValues.java and RefusedExecutedValues.java, a serialized root's string-entry value, a
                    // two-form kind of the plan style, train 17 item 2, 2026-11-18: gone 2026-11-30, part B's B8b; a
                    // shrink)
                    // (ActivityTexts.java, an execute's activity SQL, a two-form hook of the plan style: gone 2026-12-03,
                    // C14 of the one-edition program -- every door's activity reports lite's own SQL; a shrink)
                    // the product's statement road (the test-is-the-product plan's M2, B11, 2026-10-31): a query's and
                    // a program's statements planned by the test road's front half (inlined with the lets kept, natives
                    // staged, resolved with the lets' bindings, prepared, lowered with the product's configuration and
                    // the frame's facts, post-processed); a String or Boolean literal -- a staged planToString or
                    // toSQLString text among them -- and a DDL text the plan's own constant; the admitted literal kinds'
                    // one owner. Planning, no session; nothing evaluated: a constant is the literal's, the model's or
                    // the plan-time text's
                    "ProductStatements.java",
                    // a statement whose answer is a comparison of two whole sides (the edition program's step 6, the
                    // one equality, 2026-11-27): it reads the statement's typed shape (an equal call at its root, the
                    // two sides' declared types and multiplicities), has each side lowered as the statement it is, and
                    // asks the product's equality over two sides to compare them. Planning, no session; no value
                    // compared or computed here: the comparison is SQL the database runs
                    "RootComparison.java",
                    // the query door and the program road's state (the test-is-the-product plan's M3c, B12 items 1-3,
                    // 2026-10-31): the door scans a typed body once for the kinds only a test's program holds and
                    // refuses them by name (the compiler's own reach scans; no value computed); the one planning
                    // state of a program; the extension point the test-planning library plans those kinds through.
                    // Planning, no session
                    "QueryDoor.java", "ProgramState.java", "ProgramKinds.java",
                    // a program's frames (M3f, B12 items 8 and 10): the execute(...) results its statements read,
                    // spliced by the inliner's hook; their activity rows and the stamp parameters their comments
                    // bind. Planning, no session; nothing evaluated (a stamp is the runner's, bound when the plan runs)
                    "ProgramFrames.java",
                    "package-info.java");


    /** The RESULT PACKAGE is a CLOSED REGISTER too (2026-10-28, the result boundary program's R3 and R8; the start
     * page's S1.4 item 3, approved by the user 2026-10-28): the typed result as a stream of batches, and the writers
     * at the edge, where every value leaves as text. A writer spells the typed value it was handed and decides none
     * ({@code SystemArchitectureTest.writersAreCarriageOnly} keeps it off every other layer, {@code WriterCarriageGuardTest}
     * keeps arithmetic and comparison out of it); a NEW class here is a new place a value meets text and registers
     * consciously with its tenet argument. Exact in both directions. */
    private static final java.util.Set<String> RESULT_CLASSES =
            java.util.Set.of(
                    // the typed result (phase 1, 51688f36, R8): ResultSink is the seam a result streams into (columns,
                    // batches, end); Batch holds up to N rows as typed arrays with a null mask behind one accessor;
                    // Batcher fills and flushes them. No value is computed or compared. (Collector, a whole result
                    // collected into memory, the judges' writer: moved to the test runner, testexec/Collector, by
                    // step 9's S11, 2026-11-30 -- the product holds no whole answer; a down move)
                    "ResultSink.java", "Batch.java", "Batcher.java",
                    // what an answer is, told to its writer once before its columns (2026-12-03, census C35, the user's
                    // "Yes on run id"): its shape, its run's id, what its plan states -- a record carried, nothing
                    // computed or compared
                    "Answer.java",
                    // the decode of a host's rows (the plan path program's step 6, moved here from exec 2026-10-27, held
                    // model-free by ArchitectureTest.theRunnerIsModelFree): a cell from a JSON row's token by the plan's
                    // column -- one carrier conversion each, by the slot then the Pure type; nothing computed, a token no
                    // arm reads refused by name. HostRows streams the rows a host's own database ran through it
                    "RowDecode.java", "HostRows.java",
                    // the cell texts (phase 2, 12b89c7d, R3): every spelling of a typed cell -- Pure's print forms,
                    // legend-engine's tokens, lite's -- each a function of the carrier and the column's facts alone (its
                    // written-precision fact since 2026-10-28); digits chosen for a value held whole, no kind converted,
                    // no zone shifted, no null defaulted
                    "CellText.java",
                    // a planned raise's words at the last step (stage B's BE, 2026-11-21, the one catalog): a site's
                    // record and sentence, each operand printed as its kind's form names (CellText's Float text, a
                    // date's legend-pure text, <computed> for a value only the database holds); the run and the edge
                    // word a raise here alike, deciding nothing (its operations are WriterCarriageGuardTest's rows)
                    "RaiseWords.java",
                    // the writers (phase 2, R4): legend-engine's exact answer (LEGACY), lite's JSON rows and CSV (LEAN),
                    // each a ResultSink spelling cells through CellText in its consumer's layout; nothing else
                    // (PureV1Writer.java left for com.legend.edge 2026-11-16, W8 of docs/records/d-plan-2026-11-16.md)
                    "JsonRowsWriter.java", "CsvWriter.java",
                    // the Arrow writer (track A, 2026-10-29, docs/RESULT_BOUNDARY_START_HERE.md): a ResultSink that
                    // lays each batch's typed cells into Arrow IPC buffers (the framer //arrow_ipc, a FlatBuffers
                    // builder over base alone) -- one encoder per column kind, each a carriage of the carrier's own
                    // bits (a long's eight bytes, a BigDecimal's unscaled value at the column's scale, a text's
                    // UTF-8, a date's epoch days); nothing computed, a carrier an encoder cannot lay down refused
                    // by name; its carriage register is WriterCarriageGuardTest's ArrowWriter.java rows
                    "ArrowWriter.java",
                    // a tagged column's cell as a decoder hands it to the batch (track F, 2026-10-29; D57 (5)): the
                    // slot index and the slot's carrier, a record of two fields and nothing computed
                    "TaggedCell.java",
                    // TdsObjectsWriter.java went to the edge 2026-11-15 (phase D's D1.4: legend-engine's PURE_TDSOBJECT,
                    // the service test runner's; listed in the edge's funnel below)
                    // where a run's answer goes, as data (2026-11-09, the user's question "why do we have any
                    // callbacks?"): a closed set of formats and their streams, the writer chosen by the answer's shape
                    // from the plan before any statement runs (PureV1Writer.Facts, the envelope's facts read before the
                    // run) -- a switch over the variants and the shape; nothing computed, an answer a format has no
                    // form for refused by name
                    "Output.java",
                    // whether an answer is an execute(...)'s whole Result, and the one refusal of a format that cannot
                    // hold it (2026-12-06, piece 2(b), the user's decision 2 of that day, "Yes whole result"; register
                    // S486): CSV and Arrow, which cannot hold an object holding a table, refuse it by name. A test of
                    // the column's spelled type and a sentence; it decides nothing about a value and changes none
                    // (tenet 2 of the six). RULED: the user 2026-12-06 ~19:50Z, "I guess land the PRs" (to the
                    // orchestrator's decision 4: the S128 wording, the S486 wording, and this register entry)
                    "WholeResults.java");

    /** The other funnel packages (documented-debts 2026-08-18,
     * audit item 9's remainder): server and testdatagen could touch JDBC
     * under F1.3's package exemption (gone 2026-10-30, D69: the funnel exempts the JDBC census register's classes
     * only; testdatagen left 2026-10-29), so their class lists close the same way exec's does; the result package
     * (2026-10-28) closes as the edge where every value becomes text. */
    static java.util.Set<String> union(java.util.Set<String> a, java.util.Set<String> b) {
        java.util.Set<String> out = new java.util.TreeSet<>(a);
        out.addAll(b);
        return java.util.Collections.unmodifiableSet(out);
    }

    /** The folder registers from their (folder, files) pairs: Map.of holds ten pairs, and step 9's S5 (2026-11-30) made
     *  twelve (the test runner's root, and the compatibility harness's folder in two). */
    @SuppressWarnings("unchecked")
    static java.util.Map<String, java.util.Set<String>> registers(Object... pairs) {
        java.util.Map<String, java.util.Set<String>> out = new java.util.LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            if (out.put((String) pairs[i], (java.util.Set<String>) pairs[i + 1]) != null) {
                throw new IllegalStateException("a folder registered twice: " + pairs[i]);
            }
        }
        return java.util.Collections.unmodifiableMap(out);
    }

    private static final java.util.Map<String, java.util.Set<String>>
            FUNNEL_PACKAGE_REGISTERS = registers(
                    "core/src/main/java/com/legend", ROOT_CLASSES,
                    // THE COMPATIBILITY EDGE (phase D; registered 2026-11-15, the D part 1 audit's S6: it had escaped
                    // the registers since D1.0b): upstream's spellings, routes and texts over the product -- parse,
                    // plan and print; no connection, no JDBC, no value computed (the JDBC funnel rules hold its jar).
                    // One named exception since 2026-11-26, PrintTail.java below: it computes over a text the edge
                    // itself printed, by the user's words of that day
                    "core/src/main/java/com/legend/edge", java.util.Set.of(
                            // (PlanStyleFacets.java, the plan style's closed list of kinds (2026-11-30, step 9's S3: moved
                            // from testplan, its one reader PureText): deleted build 4 of the one-edition program, 2026-12-04 with the two-form kinds; a shrink)
                            // GONE DOWN (2026-11-26, the edition program's step 9, slice 1: test machinery out of the product's sources, moved
                            // unchanged to the testonly //core:edge_harness and //core:edge_service_tests, sources under
                            // core/src/edge_harness -- so out of this register's scan): the 15 rows CompatEdge.java,
                            // EdgeCodec.java, AppealJson.java, PlannedAppeals.java, AppealRun.java, Appeals.java,
                            // SqlTextRuns.java, SqlReplayReferee.java, EffectTexts.java, RawLedger.java, RefereeLoad.java,
                            // ServiceTestRunner.java, TdsObjectsWriter.java, CompiledPureHostForms.java, EqualToJson.java
                            // 2026-11-16 (W9's judge half, E-Java): the edge's answer to the plan style's engine-text
                            // facet (testplan.EngineTestText); the arm's planning arrives behind it
                            // (EdgeEngineTestText.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // 2026-11-16 (W9's judge half, S2c): the engine-text arm itself, moved from the test planner
                            // (SqlTextVerdicts.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // 2026-11-17, census C2: the referee and the appeals moved to the edge (the orchestrator's P1+P2): the appeal's record
                            // (its JSON, the plan's by number, the run that hears it, its decision and the referee's SPI
                            // left for the harness, 2026-11-26, the edition program's step 9, slice 1)
                            // (Appeal.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // 2026-11-18, J33: the referee's residue left in the product after C2 (its reads over a Result, its fixed
                            // parameter bindings, the golden texts' shapes), moved unchanged from AssertConditions and Verdicts
                            // (SqlTextReferee.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // 2026-11-18, J32: legend-engine's setUpDataSQLs text, moved unchanged from setup.Ddl --
                            // composes the engine-text dialect's statements, a cell typed by its column; runs nothing
                            "EngineSeedText.java",
                            // the server's composition root with legend-engine's API mounted: routes, no planning of its own
                            "EdgeServer.java",
                            // legend-engine's module as the shipped server's opt-in (K2's server half, 2026-11-18, the
                            // user's ruling "Product root, edge opt-in"): a MountProvider naming EdgeServer's mount
                            "EngineMount.java",
                            // the texts of upstream's refusals, and legend-pure's raise sentences, as SQL (the effects'
                            // ledger texts, EffectTexts.java, left for the harness, 2026-11-26, the edition program's step 9, slice 1)
                            "PureMessages.java",
                            // (EngineWhereZones.java, legend-engine's WHERE conjunct zones, L10: deleted 2026-12-02, the one-edition program's L2, census C12e/C12f: every door writes the EXISTS as lowered and appends its conjuncts (S367 amended by the user's word); a down move)
                            // (SiteWords.java and SiteWordsRecorder.java, K10b's words of a planned raise site and
                            // their recorder: deleted 2026-11-20 with stage B's B1 -- a site is worded after the run
                            // from its record)
                            // 2026-11-19, A3 of the compatibility program (the user's word ~22:20 "Yes to all three" to
                            // the guard moves for the engine opt-in, relayed by the compat owner): a call built at a
                            // compatibility door, typed by the typer's own overload resolution over the registry;
                            // builds typed nodes, plans and runs nothing (2026-11-26, the edition program's step 2:
                            // its substitutes for the door's rewrite went with the rewrite; the test-body door's
                            // order-free assert still builds its call here)
                            // (EngineSubstitutes.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // 2026-11-18, J40's only-edge-callers census: the bound context of legend-engine's test natives'
                            // runtime argument, moved from planner.BodyPlanner; a typed read, nothing evaluated
                            "RuntimeContexts.java",
                            // 2026-11-18, J40's only-edge-callers census: legend-engine's toSQLString surface's inputs, moved from
                            // planner; a typed read, nothing evaluated
                            "SqlTextInputs.java",
                            // the dialects spelled upstream's way (D1.0); legend-engine's text printers (O3) left
                            // 2026-11-19 (A2 of the compatibility program, stage A ratified by the user 2026-11-19:
                            // legend-engine's SQL text deleted, CP-4); the adapter that took their seams,
                            // LiteSqlText.java, left the same day with its engine-only questions (A2's second PR): the
                            // plan text takes the edge's dialect itself (the three printers' removals and LiteSqlText's:
                            // a guard moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards
                            // down"))
                            "PureText.java",
                            // (PurePrintForms.java, legend-engine's TDSNull written for the product's text of a
                            // joined cell by a pass over the SQL tree: deleted 2026-11-28, the edition program's step
                            // 8 -- the word is a row of the doors' tables; a register moving down)
                            // 2026-11-28, the edition program's step 8: EmptyCellTexts, the calls that read a TDS
                            // cell's text mapped to the name of the rule the lowering holds for them (the user's
                            // ruling of 2026-11-26, "tdsnull ... treat as table row"), read by both doors' tables as
                            // UpstreamTies is -- data, no SQL, no value
                            "EmptyCellTexts.java",
                            // pure/v1's routes and the test-data routes (D1.0b): read, compile and plan only
                            "PureV1Routes.java", "TestDataRoutes.java",
                            // (PureMeaningCheck.java and PureMeaningRewrite.java, A3's detector and its rewrite of the
                            // typed query at pure/v1's routes: deleted 2026-11-26 with the edition program's step 2 --
                            // the lowering's table and the planner's stamp decide what they decided; a register moving
                            // down only)
                            // the edition at legend-engine's door and at legend-pure's (EngineTable.java and
                            // PureTable.java, the doors' editions and tables since the edition program's steps 2 and
                            // 6, 2026-11-25 and 26: renamed EngineEdition.java and PureEdition.java 2026-12-02, the
                            // one-edition program's L4, the tables deleted -- what is left is the door's planner
                            // edition: whether its programs run whole in the store, the flags its code's own text
                            // sets, the edition its code is typed in). Data: no SQL, no value computed
                            // (EngineEdition.java, PureEdition.java: deleted build 4 of the one-edition program, 2026-12-04 -- the edition the type-checker's
                            // alone; a down move)
                            // 2026-11-26 (the edition program's step 6, slice 6.2, the user's rulings of 2026-11-26
                            // ~23:10): where equal numbers of different types land at the two compatibility doors --
                            // UpstreamTies, a map from a function to the core's function that keeps a tie (since L4,
                            // 2026-12-02; the name of a rule the lowering held until then). Data: no SQL, no value
                            // computed, nothing read from a row
                            "UpstreamTies.java",
                            // a pure/v1 request's model, text or PureModelContextData (2026-10-21, leg 8 step 3) -- read
                            // and compiled only; no connection, no JDBC, no value. Moved here from com.legend.server
                            // 2026-11-18 (J40.ModelInput: legend-engine's routes alone read it)
                            "ModelInput.java",
                            // legend-engine's error envelope ({code: -1, status, message, errorType}) and its pure/v1
                            // call boundary, moved byte for byte from server.LiteV1Api (2026-11-17, lite's API v1 J18:
                            // lite answers its own shape, {kind, message, where?, raise?}): spells a failure, decides
                            // nothing
                            "EngineEnvelope.java",
                            // legend-engine's JSON without source information (J35's residue, 2026-11-18): moved from
                            // protocol.SourceInformation; cuts spans from text, decides nothing
                            "EngineSpans.java",
                            // legend-engine's grammar where the edge reads its protocol (J21 of the edge audit,
                            // 2026-11-17, the user's "yes to the rule"): three delegations to the parse door's engine
                            // entries; parses, decides nothing
                            "EngineGrammar.java",
                            // (legend-engine's plan variables in a statement, J28 of the edge audit, 2026-11-17: left 2026-12-04 with legend-engine's plan text for tests, build 3 of the one-edition program, the user's ruling "Okay we can delete the second PlanGen"; a shrink)
                            // legend-engine's RelationType JSON and a column's engine type and relational spelling,
                            // moved from com.legend.plan (Phase 6's C, 2026-11-17, the orchestrator's approved method
                            // list): spells a compiled type, decides nothing
                            "UpstreamRelationType.java",
                            // (legend-engine's in-collection temp-table protocol text, legend-pure's source printer for
                            // a plan's PureExp lines, planTestDataGeneration's plan text and its fetch tree, Phase 6,
                            // 2026-11-17: left 2026-12-04 with legend-engine's plan text for tests, build 3 of the one-edition program, the user's ruling "Okay we can delete the second PlanGen"; a shrink)
                            // EngineTextDialect.java (legend-engine's text dialect type, here since Phase 6's B3,
                            // 2026-11-17) left 2026-11-19 with its printers (A2 of the compatibility program, CP-4) (a
                            // guard moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards
                            // down"))
                            // (RawLedger.java, the referee's raw-SQL ledger moved from sql.dialect's RawSqlBoundary by
                            // Phase 6's B4 (i), 2026-11-17: left for the harness, 2026-11-26, the edition program's step 9, slice 1)
                            // (EngineResultEnvelopes.java, legend-engine's result envelopes composed in SQL, moved from
                            // lowering.JsonEmission by Phase 6's B5, 2026-11-17: deleted 2026-11-30, part B's B8a --
                            // the result JSON is printed in Java at the edge, PrintedSides and JsonWalk below; a shrink)
                            // (EdgeDateTimeTexts.java, the two-form hook DateTimeTexts' edge form, census B9,
                            // 2026-11-17: deleted 2026-12-03 with the kind, census C11 of the one-edition program --
                            // legend-pure's and legend-engine's editions write dateTimeTextAsPure; a shrink)
                            // (EdgeLoweringForms.java, the two-form LoweringForms kind's edge forms, the audit's K5,
                            // 2026-11-17: deleted 2026-12-03 with the kind, the one-edition program's L7, census C12d --
                            // its last form, an object reference's connection, is the door's connection data in PureText;
                            // a shrink)
                            // (EngineDatabaseSettings.java, the two-form DatabaseSettingsForm kind's edge form, the audit's
                            // J22, 2026-11-17: deleted 2026-12-03, the one-edition program's L6, census C03 -- legend-engine's
                            // H2 settings are a constant list in PureText, the data its door's H2 is made with; a shrink)
                            // (legend-engine's plan-template parameters, the edge's own table, the audit's J31,
                            // 2026-11-18: left 2026-12-04 with legend-engine's plan text for tests, build 3 of the one-edition program, the user's ruling "Okay we can delete the second PlanGen"; a shrink)
                            // (RawSqlBoundary.java, legend-engine's H2 text translated for DuckDB and Postgres, moved
                            // from sql.dialect with its two dialect arms by Phase 6's B4 (ii), 2026-11-17: left for the
                            // harness with those arms, 2026-11-26, the edition program's step 9, slice 2 -- the edge's
                            // dialects run a raw statement as written, as the product's do)
                            // (RefereeLoad.java, the referee's load of a fixture's rows, and legend-engine's service
                            // tests of D1.4, 2026-11-15 -- ServiceTestRunner.java and TdsObjectsWriter.java: left for
                            // the harness, 2026-11-26, the edition program's step 9, slice 1)
                            // legend-pure's text of a relation written in Java from lite's typed rows, and the run's
                            // receiver that prints it (stage B's B2, B2b S1, 2026-11-24: the plan of record's B2, the
                            // user's ~18:12 ruling of 2026-11-19, "Yes record it"; rule 3 and G6, small Java formatting
                            // at the edge): spells each typed cell as legend-pure prints it, decides nothing, computes no
                            // value (the database computed every cell); the one string operation it ran is the
                            // program's literal replace calls on the printed text, the user's ruling of 2026-11-24
                            // ~13:53 ("also do the replace in java too"). Since 2026-11-26 (the edition program's step
                            // 8) the receiver prints one value under its VALUE form; a print's tail, PrintTail.java
                            // below, is applied by the door that lifted the print, never by the receiver (the
                            // independent audit of slice 2, that day)
                            "PureRelationText.java", "PureRelationTextWriter.java",
                            // the edge's value printer (B2b S6a's legend-pure door, 2026-11-25, the orchestrator's
                            // agreement, G1): the cell rules moved, unchanged, from PureRelationText (a move); S6a's
                            // last-step Float print, held on 2026-11-25, is back since 2026-11-26 (the edition
                            // program's step 8: tenet 1 as the user amended it on 2026-11-25) -- spells a typed value,
                            // decides nothing
                            "PureValueText.java",
                            // a program whose last step prints a relation, lifted at legend-pure's and legend-engine's
                            // doors (stage B's B2, B2b S2, 2026-11-24: the plan of record's B2; E0 = A, 2026-11-20, "E0 -
                            // yes"): reads the typed query, removes the final toString/toCSV and its literal replace
                            // calls by TypedQuery.withBody -- whole calls removed, nothing planned. Since 2026-11-26
                            // (the edition program's step 8) it removes the print's whole tail at legend-pure's doors
                            // (the replaces alone at legend-engine's) and a Float's or a computed DateTime's last
                            // toString; it APPLIES the tail to the printed text for the door (answer(): PrintTail.java
                            // below, the registered class that computes) and writes a Float literal's print itself
                            // (the literal's own double, or its negation where Pure wrote it under a unary minus: a
                            // constant of the program's text, no row's value)
                            "PrintedRelations.java",
                            // the tail of a lifted print (the edition program's step 8, 2026-11-26; the user's words
                            // that day, "maybe small set up string/count functions chained should all be in java", and
                            // of 2026-11-24, "also do the replace in java too"): one closed set of functions of a text
                            // (replace, length, trim, startsWith, endsWith, contains, indexOf; split since 2026-11-29,
                            // the user: "isn't that exactly the same as the replace shape?"; a + with literal Strings
                            // the same day, the print rule's item 4), each legend-pure's own
                            // Java for it, applied to the text the edge's printer wrote -- upstream's text, which no
                            // database holds. It COMPUTES values in Java (a length, an index, a Boolean), the one
                            // class of the edge that does, and only over that text. The set's members and this
                            // exception were ruled by the user, 2026-11-26 ~13:57: "yes should add guard"; pinned by
                            // edge.PrintTailTest
                            "PrintTail.java",
                            // a test's walk over legend-engine's result JSON (the edition program's step 8, part B's
                            // B8a, 2026-11-30; the user that day: "put JSON and helper reach first in B"): the print
                            // rule's item 4 for legend-pure's JSON functions -- a closed list (parseJSON, a cast to a
                            // kind, a member by a written key, every member, a member's value, an array's elements, a
                            // string's text, toOne, toCompactJSONString, size), each legend-pure's own Java for it (read in
                            // the pinned sources: json-simple's HashMap order and number tokens, json.pure's compact
                            // text), applied to the JSON the edge's printer wrote from the side's typed rows -- upstream's
                            // text, which no database holds. Like PrintTail.java, it computes only over that text (a
                            // member chosen by its key, legend-pure's errors of a cast and a toOne); pinned by
                            // edge.JsonWalkTest
                            "JsonWalk.java",
                            // the record a door leaves where it took a print off a test body's side, and the print of
                            // that side's typed rows (the edition program's step 8, 2026-11-28; AGENTS.md, "the print
                            // rule", the user: "get typed results back to the host java judge that would then print
                            // all the presentation stuff in java"). It WRITES upstream's text of rows the side's own
                            // statement fetched (PureRelationText, PureValueText: presentation, tenet 3 of the six)
                            // and applies the print's tail to that text (PrintTail.java above, the registered class
                            // that computes); it decides nothing about a value, and compares one thing only: a
                            // sort's tied rows against the written golden, to write them in its order (A12,
                            // 2026-11-30; register S131). It replaces the
                            // read before the body (UpstreamPrints until that day), which ran each printed table twice
                            // (PrintedSides.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // (StableScanOrder.java, legend-engine's scan order for the corpus lanes, moved from
                            // com.legend.sql.dialect by W6 of docs/records/d-plan-2026-11-16.md, 2026-11-16: left for the
                            // harness, 2026-11-26, the edition program's step 9, slice 2 -- only the corpus lanes
                            // switch it on; deleted 2026-11-30, part B's B9 (the user: "okay lets fail that test - seems
                            // like a bad test to depend on without ordering"): the scan-order imitation deleted)
                            // legend-engine's answers moved from com.legend.result and com.legend.server (W8 of
                            // docs/records/d-plan-2026-11-16.md, 2026-11-16): its pure/v1 writer (spells, decides
                            // nothing), its receivers through the run's Output.Rows, and the host's plan and answer
                            // halves (plan and write only; no connection, no JDBC); and legend-engine's and legend-pure's
                            // text of a cell, moved from result.CellText (spells, decides nothing:
                            // WriterCarriageGuardTest registers its representation operations)
                            "PureV1Writer.java", "EngineAnswers.java", "HostAnswers.java", "Presenter.java",
                            // legend-engine's DDL text and seed SQL for its tests, moved from com.legend.planner (W9's
                            // planner half, 2026-11-16), the step after inlining the harness installs since 2026-12-03
                            // (census C07b) -- planning work, no session; and its text constants. (Its plan and SQL texts,
                            // its plan handle's node model and rows, and their envelope, allocation, enum-form, mapper-rename
                            // and node and connection records left 2026-12-04 with legend-engine's plan text for tests,
                            // build 3 of the one-edition program, the user's ruling "Okay we can delete the second
                            // PlanGen"; a shrink)
                            "EnginePlans.java", "EngineText.java",
                            // legend-engine's plan support functions and precise types, moved from com.legend.plan (J4/K3
                            // of the edge audit, 2026-11-17): the product's plan route's (PureV1Routes) -- spells,
                            // decides nothing
                            "PlanSupportFunctions.java", "PreciseTypes.java",
                            // legend-engine's AggregationAwareActivity, the routed query's print, moved from the
                            // planner (J5 of the edge audit, 2026-11-17): the edge's form of the two-form RoutedQueries
                            // until C15 (2026-12-03), now the door's print of the routed set the product states;
                            // spells a routed chain, decides nothing
                            "AggAwareActivities.java",
                            // legend-engine's sentence of a query store's refusal (the P2 checkpoint audit's M2,
                            // 2026-11-16): a kind to its words, no state, no evaluation; its own target for the page
                            "StoreWords.java",
                            // (RelationTextLowering.java, legend-engine's text of a relation: gone 2026-11-25, stage B's
                            // B2b S5c -- a relation's toString and toCSV are lite's own texts, ProductRelationText, and a
                            // TDS's csv was refused by name (lite's CSV since the ruling of 2026-11-25, S405), a last step's the doors' Java printer's; a shrink)
                            // (EdgePureOnlyTexts.java, legend-pure's texts only it writes, the plan style's PureOnlyTexts
                            // facet, census B8 (i), 2026-11-17: deleted 2026-12-02, L4 of the one-edition program, census
                            // C08 -- legend-pure's texts are the core's lowering.PureTexts, reached in legend-pure's and
                            // legend-engine's editions; a shrink)
                            // (PureListTexts.java, legend-pure's text of a list, the edge's form of the two-form
                            // ListTexts kind, the separation census's B8, 2026-11-17: deleted 2026-12-03 with the kind,
                            // census C10 of the one-edition program -- a list's text is Pure's [a, b] in every edition,
                            // the lowering's own; a shrink)
                            // (PureDateTimePrint.java, legend-pure's print form of a DateTime composed from the
                            // product's nodes, census B12: deleted 2026-11-26, the edition program's step 8 -- a
                            // computed DateTime's print is Java's at a last step and lite's own text used further,
                            // the user's ruling of that day, "go with lite in the middle")
                            // (JsonSimpleGrammar.java, json-simple 1.1.1's grammar, register S144: deleted 2026-11-24,
                            // B3 step 2 -- the judges read strict JSON on every route, the two goldens it read past
                            // cleaned at the test-body door, UpstreamTestBodies)
                            // (UpstreamRenderedTexts.java, the compatibility rules' rendered-text comparison, S131/S132:
                            // deleted 2026-11-24, B3 step 2b -- a printed side read before the body and printed by the
                            // edge's printer, an unordered printed table an explicit assertSameElements of its lines,
                            // UpstreamPrints)
                            // (CompiledPureHostForms.java, compiled legend-pure's host forms, the edge's form of the
                            // run hook's HostForms since census C1's step 2c, 2026-11-17: left for the harness,
                            // 2026-11-26, the edition program's step 9, slice 1)
                            // (CompiledPureNumbers.java, UpstreamRenderedTextRule.java, UpstreamDateLiteralTexts.java,
                            // UpstreamGoldenNullWord.java and CompiledPureVerdictNumbers.java: gone 2026-11-19, with
                            // the database judge's two-form kinds whose edge forms they were -- A4 of the compatibility
                            // program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of
                            // 2026-11-19 ~20:45 ("Approved to move guards down"))
                            // (EngineExecutedValues.java, legend-engine's json-builder envelope composed in SQL around a
                            // serialized root's text, train 17 item 2, 2026-11-18: deleted 2026-11-30, part B's B8b --
                            // printed in Java at the edge, PrintedSides.jsonBuilder; a shrink)
                            // (UpstreamVerdictWords.java, legend-pure's words of the database judge's failures: gone
                            // 2026-11-21, item 3's S3, a shrink -- one catalog, and VerdictWords no two-form kind)
                            // (CompatRules.java: gone 2026-11-18, train 17, with the judging rules -- the compiled
                            // legend-pure equality is the edge's two-form forms, CompiledPureHostForms and
                            // CompiledPureVerdictNumbers)
                            // (EqualToJson.java, legend-engine's service-test comparator, J11's residue of 2026-11-17:
                            // left for the harness with its runner, 2026-11-26, the edition program's step 9, slice 1)
                            // (EdgeHostWords.java, legend-pure's words of a failed assert: gone 2026-11-21, item 3's S2, Q15 = A)
                            // (legend-engine's set-implementation identity for the plan printer, J40, 2026-11-18: left
                            // 2026-12-04 with legend-engine's plan text for tests, build 3 of the one-edition program, the
                            // user's ruling "Okay we can delete the second PlanGen"; a shrink)
                            // the referee's gates, typed-tree navigation over a verified chain (the edge audit's J40,
                            // 2026-11-18: moved from AssertVerdicts.ReplayGates and AssertConditions.extentSubset) -- facts read
                            // off the tree, nothing evaluated
                            // (ReplayGates.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // the engine-text arm's refusal of a text side that is not a constant of the plan, raised
                            // by its own collector (train 17, 2026-11-18: moved from testplan) -- a signal, data
                            // (NotAConstant.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // the test-body door (B3 step 2, 2026-11-24, renamed from UpstreamRelationCounting, the
                            // edge's form of the two-form RelationCounting kind since census C1, 2026-11-17): a body
                            // rewritten as upstream's runners read it before it is planned -- a relation passed to
                            // assertSize/assertNotEmpty counted as ONE value (register S137), and an assertJsonStringsEqual
                            // golden's stray trailing quote dropped where strict JSON reads its literals only without it
                            // (register S144: the literals' text parsed to decide, never a value computed); an unordered
                            // join and an unordered rows assertEquals made assertSameElements (B3 steps 2b and 4,
                            // 2026-11-24: the golden's literal pieces cut at a literal separator, the typer choosing the
                            // overload); a typed tree rewritten
                            // (UpstreamTestBodies.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // the print rule at a test body's door (the edition program's step 8, 2026-11-29; AGENTS.md,
                            // "the print rule"): each print that is an assert's own side is taken off the typed body and
                            // its operand left under the edge's typed record (a TypedPrinted node, typed as the text it stands for); an
                            // unordered printed table's assertEquals is made an explicit assertSameElements of the
                            // golden's lines and the side's lines, the golden's text cut at a literal separator -- a
                            // typed tree rewritten, nothing run, nothing computed. (Until that day, B3 step 2b's lift:
                            // the side read BEFORE the body through the public test door and pasted back as a literal;
                            // deleted)
                            // (UpstreamPrints.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // the one equality's doors (B3 step 5, the user's ruling of 2026-11-24, "Love it"): each
                            // comparison across types answered -- legend-engine's the call itself (the database's
                            // comparison), legend-pure's Pure's answer by the types alone (false; -1; the comparison
                            // itself for an ordering) -- typed code for typed code, nothing computed. Each is its door's
                            // comparison setting, asked by the type-checker where it types the comparison (the edition
                            // program's step 2b, 2026-11-26; until then a rewrite of the typed query's markers)
                            "EngineComparisons.java",
                            "PureComparisons.java",
                            // legend-pure's edition as rows the core finds as a service (the one-edition proof's P3,
                            // 2026-12-02; landed with L3 under item 22 (3) of the plan of record): each row names one of the core's functions or rules -- data,
                            // nothing evaluated
                            "PureEditionRows.java",
                            "EngineEditionRows.java",
                            // legend-pure's comparison across types (moved from compiler.spec.edition by the proof's P3:
                            // legend-pure's edition is the edge's) -- typed code for typed code, nothing computed
                            "PureCrossTypes.java",
                            // legend-engine's comparison across types, as written (B1a of the one-edition program,
                            // 2026-12-06: moved from compiler.spec.CrossTypeRule.AS_WRITTEN, whose last user its rows
                            // were) -- the comparison handed to the database as the code wrote it, typed code for typed
                            // code, nothing computed (the database compares)
                            "EngineCrossTypes.java",
                            // an engine-text assert's comparison, the edge's own record in the plan (census C3,
                            // 2026-11-17: moved out of the product's HostJudgment) -- data, nothing evaluated
                            // (EngineTextJudgment.java: left for the tests' harness, 2026-11-30, step 9's S3 -- registered there)
                            // legend-engine's ExecuteInput read at the edge (B7 of the separation census, 2026-11-17,
                            // moved unchanged from server.PureV1Api): its parameterValues bound to the lambda as lets --
                            // a protocol rearrangement, no session, no value computed (the database computes each)
                            "ExecuteInputs.java"),
                            // (EdgePureWords.java, legend-pure's words of an assert's failure at run: gone 2026-11-21, item 3's S2)
                    "core/src/main/java/com/legend/planner", PLANNER_CLASSES,
                    "core/src/main/java/com/legend/exec", EXEC_CLASSES,
                    "core/src/main/java/com/legend/result", RESULT_CLASSES,
                    "core/src/main/java/com/legend/server",
                    java.util.Set.of("ConnectionResolver.java",
                            "DiagramService.java",
                            "LegendHttpServer.java",
                            // the server's query log (--query-log FILE; step 9's S11, 2026-11-30, the user: "for Observer
                            // what is the cheapest useful thing we can do to use it in product"): the planner's observer
                            // heard by the server, which owns the file -- a JSON line of the texts it was given, nothing
                            // computed
                            "QueryLog.java",
                            // 2026-11-18, K2's server half (the user's ruling "Product root, edge opt-in"): the hook a
                            // module implements to offer the server a mount by its engine's name -- signatures only,
                            // no connection, no JDBC, no value computed (pinned in HookRulingTest)
                            "MountProvider.java",
                            "PureLspServer.java",
                            // 2026-10-10/11, DataCube's Create a Class…, an Association…, a Data Space…
                            // (docs/DATACUBE_MODEL_DESIGN_2026_10_10.md §15.6a): the model's writer and its three
                            // actions -- parse, compile, plan and print only; no connection, no JDBC, no value computed
                            "CreateAssociation.java", "CreateClass.java", "CreateDataSpace.java", "ModelChanges.java",
                            // 2026-09-27, legend-engine's pure/v1 calls: parse, emit,
                            // compile and PLAN only -- no connection, no JDBC, no value
                            // computed; the plan's SQL is the database's to run (lite's own API kit since B7,
                            // 2026-11-17: PureV1Api renamed, its engine content the edge's)
                            "LiteV1Api.java",
                            // 2026-11-17, the edge program's HOST stream (the orchestrator's Q1 ruling): lite's own
                            // grammar and typing routes -- a model's or a lambda's text read, a lambda printed, its
                            // relation type compiled -- the product calls the tab's lite exports make; parse, compile
                            // and print only, no connection, no JDBC, no value computed
                            "LiteV1Planning.java",
                            // 2026-11-03, the one reader (docs/TS_A3_ONE_READER_PLAN_2026_11_03.md step 2): one #TS
                            // item's parsed tree written as data for the route that answers it -- each node's kind,
                            // place and parts, a number's text as the parser read it; parse only, no connection, no
                            // JDBC, no value computed
                            "TsTree.java"),
                            // (ModelInput.java, a pure/v1 request's model, left this package 2026-11-18 for
                            // com.legend.edge -- J40.ModelInput, the orchestrator's ruling: legend-engine's routes alone
                            // read it)
                            // (TestDataRoutes.java, legend-engine's four test-data routes, left this package 2026-11-12
                            // for com.legend.edge with pure/v1's upstream routes: phase D's D1.0b)
                            // (SavedQueries.java left this package 2026-10-13 for com.legend.queries, the program's B5:
                            // the rules over a records interface, one implementation for the server, Python and the page;
                            // QueryService.java and OutputFormat.java DELETED 2026-10-30, D67: the HTTP door's runner is
                            // ConnectionResolver.RUNNER over Execution.run, and the text conveniences were tests' alone)
                    "core/src/main/java/com/legend/testdatagen",
                    // TestDataGenerationNatives (TDG lane S1): the ORCHESTRATION-time fold
                    // of the checker's census CARRIER — computes the census
                    // (this layer owns it) and calls DOWN to the compiler's
                    // literal factory; no evaluation, no JDBC of its own
                    java.util.Set.of("TestDataGenerator.java",
                            "TestDataGenerationNatives.java",
                            // 2026-11-11, B2d (the user's approved design of 2026-11-10): the generator as ONE
                            // planned read-only statement -- WITH clauses per fetch, each table's lines hashed,
                            // scrubbed and joined by the database; it builds IR and evaluates nothing
                            "TestDataPlanner.java",
                            // 2026-11-12, B2d.3b (the B2d.3 design's §3.2, the user's rulings of 2026-11-11): the
                            // census (getRelationalCSVDataFromQuery) as a planning constant -- a MODEL fact read from
                            // the relation tree (build-time model text -> typed constants, the charter's rule); it
                            // reads no row and evaluates nothing
                            "TestDataCensus.java",
                            // 2026-11-17, GUARD's C.9 on J7/K12: the product's form of the two-form Printing, moved out
                            // of the kind into a class of its own (hook criterion (a)); builds IR, evaluates nothing
                            "LitePrinting.java"));


    /** The files that hold a SESSION and never its connection (the result boundary program's track B, B1b,
     *  2026-10-29): the body driver, the judges and their arms, the seed and error natives, the generator and its
     *  natives.
     *  {@code SystemArchitectureTest.theBodyDriverAndTheJudgesHoldNoJdbc} pins their bytecode to no {@code java.sql}; an
     *  ArchUnit dependency rule cannot see a {@code .connection()} call chained into a {@code com.legend} callee
     *  (the B1b audit's finding 2), so the SPELLING is pinned at zero here, in comment-stripped source. */
    private static final java.util.List<String> SESSION_ONLY_FILES = java.util.List.of(
            "core/src/main/java/com/legend/testdatagen/TestDataGenerationNatives.java",
            // 2026-10-29 (the doors): the generator itself -- every statement the plan runner's
            "core/src/main/java/com/legend/testdatagen/TestDataGenerator.java");

    /** The doors' sources (the user's question of 2026-11-09: "something that enforces that this should only call one
     *  line to call planner and one line to call executor and that's all it can do"). */
    private static final java.util.List<String> DOOR_FILES = java.util.List.of(
            "core/src/main/java/com/legend/Execution.java");


    /** Logic's spellings: a branch, a loop, a catch, a throw, a lambda or method reference, a ternary, an object made. */
    private static final Pattern DOOR_LOGIC = Pattern.compile(
            "\\b(if|else|for|while|do|switch|case|try|catch|finally|throw|new|synchronized)\\b|->|::|(?<![<,]|[<,] )\\?");

    /** THE DOORS HOLD NO LOGIC (slice 5, 2026-11-09): in comment-stripped source, a door spells no branch, loop, catch,
     *  throw, lambda, method reference, ternary or {@code new}, and each method is ONE statement -- its run call, the
     *  planning call an argument of it
     *  ({@code SystemArchitectureTest.theDoorsOnlyCompose} pins which calls, in bytecode; a branch is invisible there). Pinned
     *  at zero, no register: a door that needs a decision has found work for the planner or the runner. */
    @Test
    void theDoorsHoldNoLogic() throws IOException {
        String drift = doorDrift(DOOR_FILES, null);
        org.junit.jupiter.api.Assertions.assertTrue(drift.isEmpty(),
                "a door holds logic (move it to the planner or the runner):" + drift);
    }

    /** {@link #theDoorsHoldNoLogic}'s reading of {@code files}, {@code optionsFile} the one where a wither's {@code new}
     *  is allowed (the test runner's door holds its options: SystemJavaEvalLedgerTest, step 9's S6, 2026-11-30). */
    static String doorDrift(java.util.List<String> files, String optionsFile) throws IOException {
        StringBuilder drift = new StringBuilder();
        for (String f : files) {
            String src = Files.readString(SourceFiles.file(f))
                    .replaceAll("(?s)/\\*.*?\\*/", "")
                    .replaceAll("//.*", "")
                    .replaceAll("\"(\\\\.|[^\"\\\\])*\"", "\"\"");
            String[] lines = src.split("\n", -1);
            for (int i = 0; i < lines.length; i++) {
                java.util.regex.Matcher m = DOOR_LOGIC.matcher(lines[i]);
                boolean found = m.find();
                while (found && f.equals(optionsFile) && m.group().equals("new")) {
                    found = m.find();
                }
                if (found) {
                    drift.append("\n  ").append(f).append(":").append(i + 1).append(": '").append(m.group())
                            .append("' in ").append(lines[i].strip());
                }
            }
            // ONE STATEMENT A METHOD: a method's body (depth 2, inside the class's) holds at most one statement -- its
            // run, the plan an argument of it -- so nothing is planned after a run starts and nothing sits between
            int depth = 0;
            int line = 1;
            int bodyLine = 0;
            int statements = 0;
            for (int i = 0; i < src.length(); i++) {
                char c = src.charAt(i);
                if (c == '\n') {
                    line++;
                } else if (c == '{') {
                    depth++;
                    if (depth == 2) {
                        bodyLine = line;
                        statements = 0;
                    }
                } else if (c == '}') {
                    if (depth == 2 && statements > 1) {
                        drift.append("\n  ").append(f).append(":").append(bodyLine).append(": a method of ")
                                .append(statements).append(" statements (a door's is one: its run, its plan an argument)");
                    }
                    depth--;
                } else if (c == ';' && depth == 2) {
                    statements++;
                }
            }
        }
        return drift.toString();
    }

    private static final Pattern CONNECTION_SPELLING = Pattern.compile("\\.connection\\(\\)|java\\.sql\\.");

    @Test
    void theBodyDriverSpellsNoConnection() throws IOException {
        String drift = connectionDrift(SESSION_ONLY_FILES);
        assertTrue(drift.isEmpty(), CONNECTION_BANNED + drift);
    }

    static final String CONNECTION_BANNED = "the body driver, the judges and the generator's natives hold a session and"
            + " never reach its connection (track B's B1b; banned at zero, no register):";

    /** {@link #theBodyDriverSpellsNoConnection}'s reading of {@code files} (the twin over the test runner's and
     *  compatibility's files calls it too: SystemJavaEvalLedgerTest, step 9's S6, 2026-11-30). */
    static String connectionDrift(java.util.List<String> files) throws IOException {
        StringBuilder drift = new StringBuilder();
        for (String f : files) {
            String src = Files.readString(SourceFiles.file(f))
                    .replaceAll("(?s)/\\*.*?\\*/", "")
                    .replaceAll("//.*", "");
            String[] lines = src.split("\n", -1);
            for (int i = 0; i < lines.length; i++) {
                if (CONNECTION_SPELLING.matcher(lines[i]).find()) {
                    drift.append("\n  ").append(f).append(":").append(i + 1).append(": ").append(lines[i].strip());
                }
            }
        }
        return drift.toString();
    }

    /** The compiler's fold of literal-only expressions ({@code compiler/spec/typed/Literals}): the operations it
     *  evaluates are exactly three, each over constants the test wrote ({@code +}, {@code joinStrings},
     *  {@code replace}), and every other native returns null so the side is sent to the database. A fourth operation
     *  is a ruling first (the user, 2026-10-30, the seam program's S2f), then a parity leg in
     *  {@code LiteralsParityTest}, then this pin. Who may take a JOIN is narrowed since item 3's S7 (2026-11-23, the
     *  user's Q-D: the ruled carve-outs alone, pinned by {@code LiteralJoinCensusTest}; a compared side takes the
     *  program's tokens, {@code Literals.tokens}). */
    @Test
    void theCompilersLiteralFoldJoinsConstantsAlone() throws IOException {
        String src = Files.readString(SourceFiles.file("core/src/main/java/com/legend/compiler/spec/typed/Literals.java"))
                .replaceAll("(?s)/\\*.*?\\*/", "")
                .replaceAll("//.*", "");
        java.util.List<String> operations = new java.util.ArrayList<>();
        java.util.regex.Matcher m = Pattern.compile("case TypedNativeCall n when ([A-Za-z_.]+)").matcher(src);
        while (m.find()) {
            operations.add(m.group(1));
        }
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("PlatformTypes.isPlus",
                "PlatformTypes.STRING_JOIN_STRINGS.equals", "PlatformTypes.STRING_REPLACE.equals"), operations,
                "the compiler's literal fold evaluates three string operations over constants, by the user's"
                        + " ruling of 2026-10-30; a fourth is a ruling, a parity leg and this pin, in that order");
        assertTrue(src.contains("default -> null;"), "anything the fold does not admit is sent to the database");
    }

    @Test
    void theFunnelPackagesAreClosedRegisters() throws IOException {
        String drift = registerDrift(FUNNEL_PACKAGE_REGISTERS);
        assertTrue(drift.isEmpty(), "funnel class-register drift (Tier-2 audit):" + drift);
    }

    /** {@link #theFunnelPackagesAreClosedRegisters}'s reading of {@code registers} (a folder to its files; the twin over
     *  the test runner's and compatibility's folders calls it too: SystemJavaEvalLedgerTest, step 9's S6, 2026-11-30). */
    static String registerDrift(java.util.Map<String, java.util.Set<String>> registers) throws IOException {
        StringBuilder drift = new StringBuilder();
        for (var e : registers.entrySet()) {
            String dir = e.getKey();
            java.util.Set<String> actual = new java.util.TreeSet<>();
            try (var s = SourceFiles.in(dir).stream()) {
                s.map(p -> p.getFileName().toString())
                        .filter(n -> n.endsWith(".java"))
                        .forEach(actual::add);
            }
            for (String f : actual) {
                if (!e.getValue().contains(f)) {
                    drift.append("\n  NEW class in ").append(e.getKey())
                            .append(": ").append(f)
                            .append(" — a new funnel-package surface"
                                    + " registers consciously with its"
                                    + " tenet argument");
                }
            }
            for (String f : e.getValue()) {
                if (!actual.contains(f)) {
                    drift.append("\n  ").append(f).append(" in ")
                            .append(e.getKey())
                            .append(" is GONE — delete its register row");
                }
            }
        }
        return drift.toString();
    }

    @Test
    void javaEvaluationSurfaceOnlyShrinks() throws IOException {
        StringBuilder drift = new StringBuilder(surfaceDrift(EVICT_SIZE));
        nameDrift(drift);
        assertTrue(drift.length() == 0,
                "Java-evaluation ledger drift (JAVA_EVICTION_PLAN E0):"
                + drift);
    }

    /** The SIZE rows' reading of {@code pins} (a file to its pinned stripped lines; the twin over the test runner's and
     *  compatibility's files calls it too: SystemJavaEvalLedgerTest, step 9's S6, 2026-11-30). */
    static String surfaceDrift(Map<String, Integer> pins) throws IOException {
        StringBuilder drift = new StringBuilder();
        for (var e : pins.entrySet()) {
            if (!SourceFiles.has(e.getKey())) {
                drift.append("\n  ").append(e.getKey())
                        .append(": EVICTED WHOLE — delete this ledger row"
                                + " (a stale row is a register lying about"
                                + " what exists; found live once:"
                                + " HostEval.java, 2026-08-19 audit)");
                continue;
            }
            long lines = Files.readString(SourceFiles.file(e.getKey()))
                    .replaceAll("(?s)/\\*.*?\\*/", "")
                    .replaceAll("//.*", "")
                    .lines().filter(l -> !l.isBlank()).count();
            if (lines > e.getValue()) {
                drift.append("\n  ").append(e.getKey()).append(": ")
                        .append(lines).append(" > ").append(e.getValue())
                        .append(" stripped code lines — the evaluator"
                                + " GREW (tenet #1: the database"
                                + " executes; evict, or bump the pin"
                                + " with a written justification)");
            } else if (lines < e.getValue()) {
                // Phase 0.8 (audit §6): a grow-only pin banks every
                // deletion as headroom (751 lines of slack found) — a
                // shrink re-pins to the measured count, like EVICT_NAMES
                drift.append("\n  ").append(e.getKey()).append(": ")
                        .append(lines).append(" < ").append(e.getValue())
                        .append(" stripped code lines — the evaluator SHRANK:"
                                + " re-pin to the measured count (headroom is"
                                + " not a pin)");
            }
        }
        return drift.toString();
    }

    private static void nameDrift(StringBuilder drift) throws IOException {
        for (var e : EVICT_NAMES.entrySet()) {
            int pinned = (Integer) e.getValue()[1];
            if (!SourceFiles.has(e.getKey())) {
                if (pinned != 0) {
                    drift.append("\n  ").append(e.getKey())
                            .append(": file GONE — delete its ledger row");
                }
                continue;
            }
            String src = Files.readString(SourceFiles.file(e.getKey()))
                    .replaceAll("//.*", "")
                    .replaceAll("(?s)/\\*.*?\\*/", "");
            Matcher m = Pattern.compile((String) e.getValue()[0]).matcher(src);
            int n = 0;
            while (m.find()) {
                n++;
            }
            if (n != pinned) {
                drift.append("\n  ").append(e.getKey()).append(": ")
                        .append(n).append(n > pinned ? " > " : " < ")
                        .append(pinned)
                        .append(n > pinned
                                ? " — a NEW Java-evaluation site (tenet #1;"
                                        + " evict or register PERMANENT with"
                                        + " a justification)"
                                : " — an EVICTION landed: shrink this pin");
            }
        }
    }
}
