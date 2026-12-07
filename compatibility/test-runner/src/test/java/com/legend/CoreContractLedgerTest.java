// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;

import com.legend.testing.Runfile;
import com.tngtech.archunit.core.domain.AccessTarget;
import com.tngtech.archunit.core.domain.JavaAccess;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaCodeUnit;
import com.tngtech.archunit.core.domain.JavaConstructor;
import com.tngtech.archunit.core.domain.JavaMethod;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE CORE'S CONTRACT WITH THE TEST RUNNER, PINNED SO IT ONLY SHRINKS (step 9, 2026-11-30; the user: "yeah lets add
 * count 9 and count 5 "public" version both i think as part of shrink guards / then we have to think about how to truly
 * shrink - so we have real set of public APIs in core"). Two numbers of docs/records/step-9-PLAN-2026-11-28.md
 * section 3, measured by the plan's probe (docs/records/step-9-homework/Probe.java.txt) ported here:
 * <ul>
 *   <li><b>Count 9, the contract:</b> the distinct members (methods, constructors, fields) of the core -- its classes
 *   and its edge's, less the //base and //json libraries -- that a class of the test runner (testplan, testexec,
 *   testexecutionplan, test, testdoor, probe) or of compatibility (com.legend.compat) reaches DIRECTLY;</li>
 *   <li><b>Count 5's public face:</b> of the core's test-only code units (reached from the test runner or compatibility,
 *   by any chain of calls, and from no shipped surface: the root doors' public members, the server's package, the
 *   hosts' boundary jars, the edge's three entries, every service provider), those such a class calls DIRECTLY -- the
 *   doors the tests come through. Count 5 itself (the units behind them too) is written beside, not pinned.</li>
 * </ul>
 * Each pin is exact: a number above it is a new reach into the core (go through an entry the core already offers, or
 * pin it here with its reason); a number below it is a shrink, pinned down in the same change. The lists are written to
 * the test's outputs ({@code core-contract-*.txt}) so a review reads what moved. Limits, the probe's (its README,
 * section 1): rapid type analysis over the bytecode; reflection, a name in a string and a compile-time constant are not
 * seen; a public door member that only tests call counts as test-only.
 */
@Tag("guardrail")
class CoreContractLedgerTest {

    /** Count 9: the core's members the test runner and compatibility call directly. Measured 2026-11-30 (step 9's S11
     *  head, the collector moved, the server's query log added): 1,325 -- the count 9 research's estimate, about 1,290
     *  with compatibility counted. The finish: the core's named entries alone (the public-API proposal,
     *  docs/records/step-9-homework/contract-research-2026-11-30/core-public-api-proposal.md: about 360).
     *  1,325 -> 1,361 (2026-12-01, the merge of step 9 into part B, re-measured on the merged tree, none gone): step 8's
     *  part B, B8, whose compatibility code reaches the core where step 9 had moved it -- the JSON walk's steps and
     *  answers (edge.JsonWalk: its nine step records, Kind, Envelope, Answers, answers, answersText, answersACount,
     *  applied, readsTheResult; 24 members), a printed side's walk and envelope (PrintedRelations.Side#walk,
     *  #envelope), its print form (PureRelationTextWriter.Form#ENGINE_RESULT) and the door's spine (PrintedRelations
     *  #spineLets), read by compat.PrintedSides, compat.UpstreamPrints and compat.EdgeCodec (28 in all); and the door
     *  reading through a test's helpers and running legend-engine's query as written (compat.UpstreamPrints:
     *  UserCallInliner#inlineBody(List, Integer), ExecuteChainAssembly#prepareLegendQuery and Prepared#lam,
     *  NativeFn.Handle#fqn, and the protocol nodes it builds, AppliedProperty, KeyExpression, NewInstance and its
     *  KeyBinding; 8). A rise of a shrink-only pin, moved on the user's word (2026-12-01: "You can move the contract
     *  count yes"): part B's reaches were written before the contract was pinned (step 9 landed first), and each goes
     *  through an entry of the core's named contract when it is made (the public-API proposal above).
     *  1,361 -> 1,360 (2026-12-01, the one-edition program's E-2; a shrink): the test planner's reading with no compile
     *  check (testplan.ProgramFacts) reached the spec compiler's constructor with a comparison setting and
     *  CrossTypeRule#AS_WRITTEN; it reaches SpecCompiler#unchecked alone, a door hands an edition and never a setting. 
     *  1,360 -> 1,362 (2026-12-02, the one-edition program's L8, the doors defined once): compatibility's door
     *  definition (compat.HarnessDoor) reaches two of the core's members that PCT's and the corpus's tests reached
     *  before (outside these jars) -- a move of the reach into the one place the doors are defined, not a new use; a rise
     *  of a shrink-only pin, moved on the user's word (2026-12-02: "Contract is okay to bump up").
     *  1,362 -> 1,360 (2026-12-02, the one-edition program's L8, census C09; a shrink): PlanStyle#answers and
     *  PureText#isEdgeStyle deleted -- the SQL-text arm is installed in a run's options by the doors' one definition,
     *  never asked of a style.
     *  1,360 -> 1,361 (2026-12-02, the one-edition program's L3, P7 reworked; a rise moved on the user's word of that day,
     *  "Contract is okay to bump up", for the program's moves): SpecCompiler#equalityFunction, the equality function the
     *  type-checker chose for the body's code, which the test planner writes into the body's facts
     *  (testplan.TestPlanner#facts) and the host judge implements (testexec.HostEquality) -- in place of a flag, whether
     *  the body's equality was lite's, that the plan carried until then.
     *  1,361 -> 1,362 (2026-12-03, the one-edition program's L4; a rise moved on the user's word of 2026-12-02,
     *  "Contract is okay to bump up", item 22 (3) of the plan of record): TypedNativeCall#writtenName and #writtenArgs
     *  (+2), the platform function a call was written as and its arguments in that order, which the test planner's
     *  AssertVerdicts reads where an edition's function stands for a platform one (the type-checker writes
     *  legend-engine's and legend-pure's meanings as functions of their own since L4); PlanStyle#facet(Class, Supplier)
     *  (-1), deleted with the edge's per-kind refusals, which compat.HarnessText overrode.
     *  1,362 -> 1,361 (2026-12-03, the one-edition program's L4, its flags slice; a shrink): Implementation.Position
     *  #SCALAR, no longer read by probe.Shadow -- the flags are settled by the planner into the functions they mean,
     *  so no implementation is a scalar's under a feature flag (census C16c and C25).
     *  1,361 -> 1,362 (2026-12-03, the one-edition program's L5; a rise moved on the user's word of 2026-12-02,
     *  "Contract is okay to bump up", item 22 (3) of the plan of record): ExecutionContext#withRuntime and
     *  TypedPackageableRef#<init> (+2), which compat.HarnessDoor reaches to send a legend-engine PCT case under
     *  ->from(runtime) as the type-checker binds a written one; PureText#ENGINE_PCT (-1), deleted with the door's PCT
     *  style (census C16b).
     *  1,362 -> 1,360 (2026-12-03, the one-edition program's L7, census C35's needsAPlan; a shrink): ResultSink
     *  #needsAPlan and Output$Rows#sink (-2), which the test runner read to refuse a receiver that writes only a planned
     *  answer -- deleted, no test body's run makes legend-engine's answer
     *  (SystemArchitectureTest.noTestBodyRunMakesLegendEnginesAnswer).
     *  1,360 -> 1,361 (2026-12-03, the one-edition program's L7, census C13 (i); a rise moved on the user's word of
     *  2026-12-02, "Contract is okay to bump up", and of 2026-12-03, "4 (i) okay"): TypedTestDataGen
     *  #timestampsToTheSecond and LitePrinting#of(boolean) (+2), which testplan.GeneratedTestData reads where the
     *  generator's timestamp cut is a fact of its code's edition; UpstreamPlans#testDataTimestampText (-1), deleted with
     *  the style's form of it.
     *  1,361 -> 1,360 (2026-12-03, the one-edition program's L7, census C05; a shrink): PlanStyle#traceCell (-1),
     *  which compat.HarnessText's style forwarded -- deleted with the style's trace cell: the comment's words are an
     *  edition row the type-checker writes around each read of the comment (EditionRows.TraceWords).
     *  1,360 -> 1,364 (2026-12-03, the one-edition program's L7, census C35 and C12d; the user's "Contract is okay to bump
     *  up", 2026-12-02, for the program's moves): Answer#execution and Answer#shape (+2, C35: the run's id and what the
     *  plan states of its answer are facts every answer carries, which compatibility's writers read in place of the plan
     *  a sink was handed), PlanStyle#objectReferenceConnection (+1, C12d: compat.HarnessText's style passes the door's
     *  connection data on) and Presenter#engineReferences (+1, C12d: PrintedSides prints a reference in legend-engine's
     *  URL-safe alphabet, as the server's writer does).
     *  1,364 -> 1,371 (2026-12-03, the one-edition program's L7, census C15; the user's "Contract is okay to bump up",
     *  2026-12-02, for the program's moves): AggAwareActivities#routed and its record Routed (its constructor, its three
     *  components and #text, +6) and PureRelationTextWriter$Form#ROUTED_QUERY (+1), which compat.UpstreamPrints and
     *  compat.PrintedSides read where legend-engine's door prints a routed query from the set the product states.
     *  1,371 -> 1,370 (2026-12-03, the one-edition program's L7, census C06; a shrink): PlanStyle#graphKeyDate and
     *  #graphKeyString (-2), which compat.HarnessText's style overrode -- deleted with the style's graph keys (a key is
     *  the call as Pure writes it on every door); Presenter#engineKeys (+1), which compat.PrintedSides calls where
     *  legend-engine's door prints a serialize's text, as the server's writer does.
     *  1,370 -> 1,365 (2026-12-03, the one-edition program's L7, census C07a and C07b, the user's "Yes to the first
     *  two"; a shrink): the planner's plan-text facet, which the test planner and compat.HarnessText asked
     *  (PlanStyle#facet, planner.UpstreamPlans, planner.PlanTextRoutines), left for the one neutral step after inlining
     *  the harness's door installs (planner.AfterInlining: #handed and #refusal, PlanEnv#withAfterInlining), whose
     *  answers are the edge's (edge.EnginePlans#AFTER_INLINING and the two seed texts compat.EnginePlanTexts forwards);
     *  measured, the lists in the test's outputs.
     *  1,365 -> 1,366 (2026-12-03, the one-seam audit, the user's "we can do A" and "Contract is okay to bump up"):
     *  StepAfterInlining#REFUSING, the product's step, which the test runner's door hands the planner where a test plans
     *  with none named (testplan.TestDoor) -- INTERIM under the one-seam goal (AGENTS.md).
     *  1,366 -> 1,377, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2) (2026-12-04, the one-seam program's build 1): the generic node a
     *  compatibility door writes in place of an assert it hands its edge, compiler.spec.typed.TypedJudgedAtEdge -- its
     *  constructor, which the corpus's door calls (compat.SqlTextAtTheDoor), and its ten accessors (name, family,
     *  compared, carried, carriedLets, context, origin, counted, judgment, info), which the door and the test planner
     *  read (testplan.EdgeJudgedPlans#plan, JudgePlans#edgeRecord): +11. Measured, the lists in the test's
     *  outputs against the base's (2a4d5ed); the old arm's reaches it replaced were already members.
     *  1,377 -> 1,378, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2) (2026-12-04, the one-seam program's build 1 and its audit; measured, the
     *  lists in the test's outputs): the node's three census labels' accessors gone (family, origin, counted, fix 4) and
     *  its message() added (fix 1); Judgment#getClass gone; the lowering's LiteralSpelling#inZone and #isoTimestamp no
     *  longer reached (fix 3: the door's reads moved to compatibility, the zone shift to the harness's referee); the
     *  planner's FreeVars#ofBodyReadingTrees in place of FreeVars#of (fix 2: the door reads liveness as the planner
     *  does); four public PureDateLiteral#canonicalText reads (the harness's own spelling of a temp seed, the lowering's
     *  isoTimestamp kept for its own use).
     *  1,378 -> 1,381, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2) (2026-12-04, the one-seam program's build 1, after its audit's fixes: the
     *  fixed tree's lanes found fix 2's liveness read the typed tree alone, which misses a let the typer substituted into
     *  the lambdas that read it -- testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes lost its verdict): the door
     *  asks the source too, as the planner's LetPlanner.unreadAsStatements does, through the compiler's own helpers --
     *  TypedQuery#resolved(), SourceSubst#letName, SourceSubst#freeVarsOfBody: +3. Measured, the lists in the test's
     *  outputs.
     *  1,381 -> 1,382, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2) (2026-12-04, the one-seam program's build 1 and its second audit, item 3:
     *  no static of the door's own): diagnostics.Census#incKeyed, the core's one census owner, where the door counts the
     *  SQL-text asserts it does not claim, by reason (until then a static map of the door's). Measured.
     *  (Build 4 of the one-edition program's own notes on this count, made on its branch, follow.)
     *  1,377 -> 1,368 (2026-12-04, the one-edition program's build 3, the user's ruling "Okay we can delete the second
     *  PlanGen", a shrink, measured against a5542f5b's lists): the test runner no longer reaches NativeFn$JavaRoutine's
     *  PLAN_TO_STRING, PLAN_TO_STRING_WITHOUT_FORMATTING, TO_SQL_STRING and TO_SQL_STRING_PRETTY (the body driver's
     *  routine keys) or PlanEnv#planRows (-5); ExecutionContext#connectionName, #connectionInstance, #quoteIdentifiers
     *  and #storeFqn are deleted, computed for the plan text alone (-4; the constructor, a member, loses those
     *  arguments). */
    // 1,366 -> 1,364 (build 4 of the one-edition program, 2026-12-04, a shrink measured by the guard's round: the style's members the test runner and
    // compatibility call are the record's -- PRODUCT, PRODUCTS, dialect, withWriters and its hook's of -- where the
    // interface's were, twoForm and objectReferenceConnection among them, planner.Edition's typedIn gone); the harness's
    // writers call the product's owner, Databases.dialect, not the style's PRODUCTS
    // 1,364 -> 1,363 (the audit of build 4 (one-edition program), 2026-12-04, a shrink: HarnessText's two constants one, HARNESS_CONNECTION, and EngineProjectAudience's
    // BODY_STYLE gone -- one edge constant, PureText.ENGINE_CONNECTION_DATA, read in their place)
    // 1,381 (build 1 at 71908c3), 1,363 (build 4) and 1,368 (build 3) -> 1,369 (2026-12-04, build 4 and build 1 merged
    // into build 3 of the one-edition program: the measured number on the merged tree, the three builds' moves
    // together; build 1's growth RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2))
    // 1,369 -> 1,367 (2026-12-04, build 3 of the one-edition program's commit Z, the user's ruling "Okay we can delete the second PlanGen", a shrink, measured): StepAfterInlining#REFUSING and #handed,
    // PlanEnv#withAfterInlining and EnginePlans#AFTER_INLINING gone with the step (-4); StepAfterInlining#checked, the
    // test planner's refusal of each statement, and EnginePlans#ddlText, the door's input (compat.UpstreamDdlTexts), reached
    // in their place (+2)
    // MERGED (2026-12-04, build 4 of the one-edition program merged into the one-seam program's build 1, d44b2afc): the
    // two builds' counts against their common base (2a4d5ed, 1,366): build 1 +16 (1,382), build 4 -3 (1,363); the merged
    // tree's measure, 1,379, its growth over the base build 1's and RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2)
    // 1,382 (build 1 at 36f7cde, the working branch 4412a9e9) and 1,367 (build 3 with Z) -> 1,368 (2026-12-04, the
    // working branch merged into build 3: the measured number on the merged tree; build 1's last growth, Census#incKeyed,
    // over build 3's count, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2))
    // 1,368 -> 1,400 (2026-12-06, the setup-SQL build (2B) merged onto piece 2A (6a2f5b4c): the merged tree's measure,
    // 2B's +32 -- the test runner's reader of a test's H2 text building the core's DDL/DML tree (SqlDdl, SqlDml, SqlExpr,
    // SqlFn, NameQuoting, a dialect's finest digits), RULED by the user 2026-12-06, "1 accept 2 accept 3 accept 4
    // accept", item 24 of RULINGS.md (docs/records/honest-verdicts-2026-12-05/, on claude/c07-wip-z7trsb at 6179dcb7))
    // 1,400 -> 1,399 (2026-12-06, piece 2(b)'s build, a shrink: the test runner no longer calls
    // ProductStatements.asATestAnswers, deleted with the planner's test-body question)
    // 1,399 -> 1,400 (2026-12-06, piece 2(b)'s audit fixes, item 5: a judge's side refuses a handle in the product's one
    // wording, ProductStatements.handleRefused, which the test runner now calls -- back to main's 1,400, net zero against
    // main for the piece)
    // 1,400 -> 1,398 (2026-12-07, main merged into B1a of the one-edition program: B1a's two shrinks over main's 1,400,
    // below)
    // 1,400 -> 1,399 (2026-12-06, B1a of the one-edition program, a shrink): SpecCompiler#unchecked(ModelContext) out -- the
    // test planner's effect scan reads the admitted query's own spec compiler (TypedQuery#specs, already in the contract)
    // 1,399 -> 1,398 (2026-12-06, B1a's audit fixes, N5, a shrink): SpecCompiler#typeQueryBody(ValueSpecification) out --
    // the test planner's effect scan reads the body its door admitted (TypedQuery#body, already in the contract), not
    // its resolved statements typed again
    // 1,398 -> 1,397 (2026-12-06, PlanStyle deleted, the user's "agree on b - lets delete the code" and "yes put
    // settings on the connection"; a shrink): PlanStyle's members the test runner and compatibility called (its
    // PRODUCT, its dialect, its constructor) out; in, the connection's data in their place --
    // TypedQuery#withConnectionData, Databases#dialect(Target) and (DatabaseType, Target), Target#type
    // 1,397 -> 1,395 (2026-12-06, the PlanStyle build's audit fixes, 4b; a shrink): HarnessDoor's and the tests'
    // overlays gone with the overlay at the door's admit (TypedQuery#withConnectionData and Target#objectReferenceName
    // no longer called from outside the core)
    // 1,398 -> 1,396 (2026-12-07, the backfill audit of #157, a shrink; on its own branch, beside the PlanStyle build):
    // ProductStatements#handleRefused and Prepared$Handle#type() out -- the side's planner (SidePlanner#staged, already
    // in the contract) refuses a handle itself, so the test runner no longer reaches the refusal or reads the handle's
    // type (760f9513 had raised this pin 1,399 -> 1,400 for that reach without the user's word)
    // 1,395 -> 1,393 (2026-12-07, landing train 1: the backfill build merged onto main; measured on the
    // merged tree, both shrinks together)
    // 1,395 -> 1,394 (the placement-pass build, 2026-12-07, on its own branch, merged onto main's 1,395; its own 1,398 -> 1,397, a shrink): StepAfterInlining#checked out -- the test runner's
    // body driver no longer refuses a helper's side before store resolution; the one refusal runs after the placement
    // pass, where the planner resolves the side (BodyPlanner#stagedSide)
    // 1,393 -> 1,392 (2026-12-07, landing train 1: the placement-pass build merged; measured on the merged tree, a shrink)
    // 1,395 -> 1,399 (2026-12-07, the one-seam goal's deletes build, item 5, ordered-asserts-as-data, RULED by the user, 2026-12-07 ~11:25Z: "Keep item 5" (a growth): the order rule answers its order-dependent asserts as data, so legend-engine's test-body door (compat.UpstreamTestBodies) reads OrderedAsserts#found and the record's call(), fn(), side() and lets() in, OrderedAsserts#rewrite (the walk with the deleted AtAssert callback) out)
    // 1,392 -> @@CCL@@ (2026-12-07, landing train 1: the deletes build merged; measured on the merged tree -- its item 5's ruled
    // rise, +4, with the shrinks above)
    static final int CONTRACT_MEMBERS = 1392;

    /** Count 5's public face: the core's test-only units the test runner and compatibility call directly. Measured
     *  2026-11-30, as above: 240 (of 442 test-only units in all: the count 5 research's 769, less the collector's and
     *  the //base and //json libraries'). The finish: zero, or each on the core's named contract list.
     *  240 -> 238 (2026-12-01, the merge of step 9 into part B, re-measured on the merged tree; a shrink): Lets#bare and
     *  ResultSink#needsAPlan (with ProgramRunner.Through#needsAPlan behind it: 442 -> 439 units in all) are no longer
     *  test-only -- part B's items 8 and 9 (B11) reach them from the server's pure/v1 execute, a shipped surface.
     *  238 -> 240 (2026-12-01, the corpus's catalog preload, docs/records/corpus-catalog-preload-2026-12-01.md, merged
     *  over the shrink above; the user's go of that day, "Let's do it", to the contract growing for the preload, and "we
     *  should pull in the platform fixes too"): planner.SystemCatalog#preload, the preloaded catalog's target with the
     *  loads that make it, called by testplan.TestPlanner.catalogPreload; and
     *  compiler.spec.typed.ExecutionContext$Reader#csvSetups, the inline-CSV read in one walk where testplan.ProgramFacts
     *  read a whole execution context (ten walks) -- one of the four planning fixes carried from
     *  claude/system-store-once-wip (012a8394). Count 9 is unchanged by the preload.
     *  240 -> 241 (2026-12-02, the one-edition program's L3, P7 reworked; the same word): SpecCompiler#equalityFunction,
     *  count 9's new member above, read by testplan.TestPlanner alone.
     *  241 -> 242 (2026-12-03, the one-edition program's L4; the same word): FramePlanner#chain(TypedNativeCall, List,
     *  SpecCompiler, PlanEnv), the test body's frame chain, called by testplan.BodyDriver and TestKinds alone since
     *  the product's frames ask chain(..., testBody) with the program's kind (the L3 audit's SF1: a product program's
     *  and a query's lets are placed by the query rule). Already a member of count 9; now test-only.
     *  242 -> 244 (2026-12-03, the one-edition program's L7, census C13 (i); the same word): TypedTestDataGen
     *  #timestampsToTheSecond and LitePrinting#of(boolean), count 9's new members above, read by testplan.GeneratedTestData
     *  alone.
     *  244 -> 245 (2026-12-03, the one-edition program's L7, census C13 (ii), the user's "Test data - okay"; the same
     *  word): TestDataPlanner$Planned#csv(), already a member of count 9, now test-only -- legend-engine's routes lay out
     *  the tables the generator's plan states (edge.TestDataRoutes.routesText, TestDataPlanner#lines) and no longer read
     *  the function's whole text, which testplan.GeneratedTestData alone reads.
     *  245 -> 242 (2026-12-03, the one-edition program's L7, census C07a and C07b; a shrink): the plan-text facet's
     *  test-only units the test planner called (the style's facet ask and the routines' staging) went with it, above.
     *  242 -> 241 (2026-12-03, a shrink; the user's "as long as the product is single statement"): TestDataPlanner$Planned
     *  #csv() no longer test-only -- legend-engine's routes run the product's one statement again and re-lay out its text
     *  (edge.TestDataRoutes.routesText; TestDataPlanner#lines, the statement a table they ran, deleted).
     *  241 -> 240 (2026-12-03, the one-seam audit's batch A, a shrink measured by the guard's round: one test-only door
     *  fewer after C13's format as data and the plan handle's tolerance left the planner; the list is
     *  core-contract-test-only-doors.txt in the test's outputs).
     *  240 -> 250, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2) (2026-12-04, the one-seam program's build 1): the same node's constructor and
     *  its nine accessors the test runner and compatibility alone call (all but name), each a test-only door.
     *  250 -> 248 (2026-12-04, the one-seam program's build 1 and its audit; a shrink, measured): the node's census
     *  labels' accessors gone (family, origin, counted) and its message() added; FreeVars#of(Collection) no longer
     *  called.
     *  250 -> 254, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2) (2026-12-04, the one-edition program's build 3, the user's ruling "Okay we
     *  can delete the second PlanGen", measured against a5542f5b's lists): four members the test runner, compatibility
     *  and the corpus's harness already called, whose one PRODUCT caller was legend-engine's plan text for tests,
     *  deleted -- no new reach, the product's own reach gone; none can move or go at no cost (item 6 of the
     *  orchestrator's answer to build 3's interim): NativeDispatch$RoutineCall#of(TypedNativeCall) (compat.SqlTextVerdicts,
     *  build 1's door, which build 1 is changing); TypedTestDataGen#params() and TestDataGenerationNatives#classifyArg
     *  (testplan.GeneratedTestData; classifyArg's move to the test runner is 266 lines and their guard rows);
     *  plan.EnumMappings#of(ModelContext, String, String) (testplan.JudgmentFacts and the corpus harness's RefereeVerify;
     *  moved into JudgmentFacts it grew the test runner's evaluation pin, 193 -> 222 lines, and the comparison code's
     *  ceiling, 12,038 -> 12,073, both measured, so it stayed). Three more were doors in the deletion's first cut and are
     *  not now: ExecutionContext#connectionInstance(), #quoteIdentifiers() and #storeFqn(), deleted; TypedTestDataGen#flavor(),
     *  read by the planner's refusal again (StepAfterInlining.noValueOfTheCores). */
    // 240 -> 241 (build 4 of the one-edition program, 2026-12-04; GROWN, RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2); PlanStyle.Writers AS TEMPORARY: build 8 deletes PlanStyle.Writers by the user's ruling of the same day, "Only makes sense to do both I think"): PlanStyle#withWriters, called by compat.HarnessText alone
    // (its two constants hand the edge's connection data the harness's writers, its DuckDB and Postgres); until then the
    // harness wrapped a style of its own, HarnessText.Style, and reached no core member to do it
    // 248 (build 1), 241 (build 4) and 254 (build 3) -> 253 (2026-12-04, build 4 and build 1 merged into build 3 of the
    // one-edition program: the measured number on the merged tree, the three builds' moves together; the growth of
    // each RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2))
    // MERGED (2026-12-04, build 4 merged into build 1, d44b2afc): against the common base's 240, build 1 +8 (248), build 4
    // +1 (241); the merged tree's measure, 249, both growths RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2)
    // 248 (build 1 at 36f7cde) and 253 (build 3) -> 253 (2026-12-04, the working branch merged into build 3, measured on
    // the merged tree; the growth of each RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2))
    // 253 -> 254 (2026-12-06, piece 2A's build, RULED by the user, "Yes to both +1s", the orchestrator's RULINGS item 16 on
    // claude/c07-wip-z7trsb): the written road's one entry into the product planner (planner.PlanMaker#answer) and the
    // compatibility door's rewrite sharing the order rule's walk (compiler.spec.OrderedAsserts#positionRead, ruling 5(b))
    // in; OrderedAsserts#refused out (BodyDriver refuses a helper's root by OrderedAsserts#refuse)
    // 254 -> 255 (2026-12-06, the setup-SQL build (2B) on piece 2A, RULED by the user, "Okay", RULINGS item 27 on
    // claude/c07-wip-z7trsb, which replaces item 24's "net doors unchanged"): the test planner's reading of a seed's raw
    // text into the tree -- setup.CsvSeed$Step$Sql#writtenFor and CsvSeed$Step$Values#<init> in; PlanStyle#withWriters
    // out, the plan style's writers deleted
    // 255 -> 259 (2026-12-07, the one-seam goal's deletes build, item 5, ordered-asserts-as-data, RULED by the user, 2026-12-07 ~11:25Z: "Keep item 5" (a growth): the order rule answers its order-dependent asserts as data, so legend-engine's test-body door (compat.UpstreamTestBodies) reads OrderedAsserts#found and the record's call(), fn(), side() and lets() in, OrderedAsserts#rewrite (the walk with the deleted AtAssert callback) out)
    static final int TEST_ONLY_DOORS = 259;

    static final Set<String> MACHINERY_PACKAGES = Set.of("com.legend.testplan", "com.legend.testexec",
            "com.legend.testexecutionplan", "com.legend.test", "com.legend.testdoor", "com.legend.probe");

    /** The core's foundation libraries, not the core (the count 9 research of 2026-11-30). */
    static final Set<String> NOT_THE_CORE = Set.of("com.legend.base", "com.legend.json");

    static boolean machinery(JavaClass c) {
        return MACHINERY_PACKAGES.contains(c.getPackageName());
    }

    static boolean harness(JavaClass c) {
        return c.getPackageName().equals("com.legend.compat") || c.getPackageName().startsWith("com.legend.compat.");
    }

    static boolean core(JavaClass c) {
        return c.getName().startsWith("com.legend.") && !machinery(c) && !harness(c)
                && !NOT_THE_CORE.contains(c.getPackageName());
    }

    @Test
    void theCoresContractWithTheTestRunnerOnlyShrinks() throws IOException {
        Measure m = measure();
        write("core-contract-members.txt", m.contract);
        write("core-contract-test-only-doors.txt", m.doors.keySet().stream()
                .map(k -> k + "\t" + String.join(" ", m.doors.get(k))).toList());
        write("core-contract-test-only-units.txt", m.testOnly);
        assertTrue(m.classes > 3000 && m.contract.size() > 100, "the system's classes are read: " + m.classes);
        assertEquals("count 9 = " + CONTRACT_MEMBERS + ", count 5's doors = " + TEST_ONLY_DOORS,
                "count 9 = " + m.contract.size() + ", count 5's doors = " + m.doors.size(),
                "the core's contract with the test runner moved (count 5, all units: " + m.testOnly.size() + "): above"
                        + " its pin, a new reach into the core -- go through an entry the core offers, or pin it with its"
                        + " reason; below, a shrink -- pin it down in this change (the lists: core-contract-*.txt in the"
                        + " test's outputs)");
    }

    record Measure(int classes, Set<String> contract, Map<String, Set<String>> doors, Set<String> testOnly) {
    }

    static Measure measure() throws IOException {
        List<JarFile> all = new ArrayList<>();
        List<JarFile> authoredJars = new ArrayList<>();
        for (String property : List.of("legend.product.jars", "legend.edge.jars", "legend.authored.jars")) {
            for (Path p : Runfile.listed(property)) {
                JarFile j = new JarFile(p.toFile());
                all.add(j);
                if (property.equals("legend.authored.jars")) {
                    authoredJars.add(j);
                }
            }
        }
        JavaClasses classes = new ClassFileImporter().importJars(all);
        Set<String> authored = new HashSet<>();
        new ClassFileImporter().importJars(authoredJars).forEach(c -> authored.add(c.getName()));
        Map<String, JavaClass> byName = new HashMap<>();
        classes.forEach(c -> byName.put(c.getName(), c));

        // count 9: each core member a test-runner or compatibility class reaches directly
        Set<String> contract = new TreeSet<>();
        for (JavaClass c : classes) {
            if (!machinery(c) && !harness(c)) {
                continue;
            }
            for (JavaAccess<?> a : c.getAccessesFromSelf()) {
                JavaClass owner = a.getTargetOwner();
                if (!core(owner)) {
                    continue;
                }
                String entry = owner.getName() + "#" + a.getName();
                if (a.getTarget() instanceof AccessTarget.CodeUnitAccessTarget unit) {
                    entry += unit.getRawParameterTypes().stream().map(JavaClass::getName)
                            .collect(Collectors.joining(",", "(", ")"));
                }
                contract.add(entry);
            }
        }

        // count 5: the core's units reached from the test machinery and from no shipped surface
        Set<String> universe = new HashSet<>();
        Set<String> everything = new HashSet<>();
        for (JavaClass c : classes) {
            everything.add(c.getName());
            if (!machinery(c) && !harness(c)) {
                universe.add(c.getName());
            }
        }
        Set<String> providers = providers(all);
        Set<String> productRoots = new TreeSet<>();
        Set<String> machineryRoots = new TreeSet<>();
        for (JavaClass c : classes) {
            String t = top(c.getName());
            boolean door = Set.of("com.legend.Compiler", "com.legend.TypedQuery", "com.legend.HeldModels",
                    "com.legend.Execution").contains(t);
            boolean server = c.getPackageName().equals("com.legend.server")
                    || c.getPackageName().startsWith("com.legend.server.");
            boolean host = authored.contains(c.getName());
            boolean edgeRoot = Set.of("com.legend.edge.EdgeServer", "com.legend.edge.EngineMount",
                    "com.legend.edge.StoreWords").contains(t);
            boolean provider = providers.contains(c.getName());
            if (door || server || host || edgeRoot || provider) {
                for (JavaCodeUnit u : c.getCodeUnits()) {
                    if (u.getModifiers().contains(JavaModifier.PUBLIC) || provider || server || host) {
                        productRoots.add(key(u));
                    }
                }
            }
            if (machinery(c) || harness(c)) {
                c.getCodeUnits().forEach(u -> machineryRoots.add(key(u)));
            }
        }
        Set<String> product = reach(classes, universe, productRoots);
        Set<String> tests = reach(classes, everything, machineryRoots);
        Set<String> testOnly = new TreeSet<>();
        for (JavaClass c : classes) {
            if (!universe.contains(c.getName()) || !core(c)) {
                continue;
            }
            for (JavaCodeUnit u : c.getCodeUnits()) {
                String k = key(u);
                if (!product.contains(k) && tests.contains(k)) {
                    testOnly.add(k);
                }
            }
        }
        Map<String, Set<String>> doors = new TreeMap<>();
        for (JavaClass c : classes) {
            if (!machinery(c) && !harness(c)) {
                continue;
            }
            for (JavaAccess<?> a : c.getAccessesFromSelf()) {
                if (a.getTarget() instanceof AccessTarget.CodeUnitAccessTarget t) {
                    Optional<? extends JavaCodeUnit> m = t.resolveMember();
                    if (m.isPresent() && testOnly.contains(key(m.get()))) {
                        doors.computeIfAbsent(key(m.get()), x -> new TreeSet<>()).add(top(c.getName()));
                    }
                }
            }
        }
        return new Measure(byName.size(), contract, doors, testOnly);
    }

    private static void write(String name, java.util.Collection<String> lines) throws IOException {
        String dir = System.getenv("TEST_UNDECLARED_OUTPUTS_DIR");
        if (dir != null) {
            Files.write(Path.of(dir, name), lines, StandardCharsets.UTF_8);
        }
    }

    static String top(String name) {
        int i = name.indexOf('$');
        return i < 0 ? name : name.substring(0, i);
    }

    static String key(JavaCodeUnit u) {
        return u.getOwner().getName() + "#" + u.getName() + "(" + u.getRawParameterTypes().stream()
                .map(JavaClass::getName).collect(Collectors.joining(",")) + ")";
    }

    static boolean legend(JavaClass c) {
        return c.getName().startsWith("com.legend.") || c.getPackageName().equals("planner");
    }

    static Set<String> providers(List<JarFile> jars) throws IOException {
        Set<String> out = new TreeSet<>();
        for (JarFile j : jars) {
            var en = j.entries();
            while (en.hasMoreElements()) {
                var e = en.nextElement();
                if (e.getName().startsWith("META-INF/services/") && !e.isDirectory()) {
                    for (String line : new String(j.getInputStream(e).readAllBytes(), StandardCharsets.UTF_8)
                            .split("\n")) {
                        String l = line.replaceAll("#.*", "").trim();
                        if (!l.isEmpty()) {
                            out.add(l);
                        }
                    }
                }
            }
        }
        return out;
    }

    /** Reachability inside {@code universe} from {@code roots} (the probe's): a call reaches its declared target; an
     *  override is reached only in a class something reached instantiates (a constructor of it reached, an enum's
     *  constants where the enum is used, a root's class), which is rapid type analysis. */
    static Set<String> reach(JavaClasses classes, Set<String> universe, Set<String> roots) {
        Map<String, JavaCodeUnit> units = new HashMap<>();
        for (JavaClass c : classes) {
            if (universe.contains(c.getName())) {
                for (JavaCodeUnit u : c.getCodeUnits()) {
                    units.put(key(u), u);
                }
            }
        }
        Set<String> reached = new HashSet<>();
        Set<String> liveClasses = new HashSet<>();
        Set<String> instantiated = new HashSet<>();
        Map<String, Set<String>> virtualCalls = new HashMap<>();
        Map<String, Set<JavaClass>> instantiatedBySuper = new HashMap<>();
        Deque<JavaCodeUnit> work = new ArrayDeque<>();
        java.util.function.Consumer<JavaCodeUnit> add = u -> {
            if (universe.contains(u.getOwner().getName()) && reached.add(key(u))) {
                work.add(u);
            }
        };
        java.util.function.Consumer<JavaClass> instantiate = new java.util.function.Consumer<>() {
            @Override
            public void accept(JavaClass c) {
                if (!universe.contains(c.getName()) || !instantiated.add(c.getName())) {
                    return;
                }
                Set<String> supers = supersOf(c);
                for (String sup : supers) {
                    instantiatedBySuper.computeIfAbsent(sup, k -> new HashSet<>()).add(c);
                }
                instantiateOverrides(c, add);
                for (JavaClass k : chain(c)) {
                    if (!universe.contains(k.getName())) {
                        continue;
                    }
                    for (JavaMethod m : k.getMethods()) {
                        Set<String> owners = virtualCalls.get(sig(m.getName(), m.getRawParameterTypes()));
                        if (owners != null && owners.stream().anyMatch(supers::contains)) {
                            add.accept(m);
                        }
                    }
                }
            }
        };
        for (String r : roots) {
            JavaCodeUnit u = units.get(r);
            if (u != null) {
                add.accept(u);
                instantiate.accept(u.getOwner());
            }
        }
        while (!work.isEmpty()) {
            JavaCodeUnit u = work.poll();
            JavaClass owner = u.getOwner();
            live(owner, liveClasses, universe, add, instantiate);
            if (u instanceof JavaConstructor) {
                instantiate.accept(owner);
            }
            for (JavaAccess<?> a : u.getAccessesFromSelf()) {
                JavaClass targetOwner = a.getTargetOwner();
                if (!legend(targetOwner)) {
                    continue;
                }
                if (universe.contains(targetOwner.getName())) {
                    live(targetOwner, liveClasses, universe, add, instantiate);
                }
                if (a.getTarget() instanceof AccessTarget.CodeUnitAccessTarget t) {
                    Optional<? extends JavaCodeUnit> resolved = t.resolveMember();
                    resolved.ifPresent(add);
                    boolean isStatic = resolved.isPresent()
                            && resolved.get().getModifiers().contains(JavaModifier.STATIC);
                    if (!"<init>".equals(t.getName()) && !isStatic) {
                        String sig = sig(t.getName(), t.getRawParameterTypes());
                        if (virtualCalls.computeIfAbsent(sig, k -> new HashSet<>()).add(targetOwner.getName())) {
                            for (JavaClass sub : new ArrayList<>(instantiatedBySuper.getOrDefault(
                                    targetOwner.getName(), Set.of()))) {
                                for (JavaClass k : chain(sub)) {
                                    if (!universe.contains(k.getName())) {
                                        continue;
                                    }
                                    for (JavaMethod m : k.getMethods()) {
                                        if (sig(m.getName(), m.getRawParameterTypes()).equals(sig)) {
                                            add.accept(m);
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        return reached;
    }

    static String sig(String name, List<JavaClass> params) {
        return name + "(" + params.stream().map(JavaClass::getName).collect(Collectors.joining(",")) + ")";
    }

    static Set<String> supersOf(JavaClass c) {
        Set<String> out = new HashSet<>();
        out.add(c.getName());
        c.getAllRawSuperclasses().forEach(s -> out.add(s.getName()));
        c.getAllRawInterfaces().forEach(s -> out.add(s.getName()));
        return out;
    }

    static List<JavaClass> chain(JavaClass c) {
        List<JavaClass> out = new ArrayList<>();
        out.add(c);
        out.addAll(c.getAllRawSuperclasses());
        out.addAll(c.getAllRawInterfaces());
        return out;
    }

    static void live(JavaClass c, Set<String> liveClasses, Set<String> universe,
            java.util.function.Consumer<JavaCodeUnit> add, java.util.function.Consumer<JavaClass> instantiate) {
        if (!universe.contains(c.getName()) || !liveClasses.add(c.getName())) {
            return;
        }
        c.getStaticInitializer().ifPresent(add);
        if (c.isEnum()) {
            instantiate.accept(c);
        }
    }

    static void instantiateOverrides(JavaClass c, java.util.function.Consumer<JavaCodeUnit> add) {
        Set<JavaClass> supers = new HashSet<>(c.getAllRawSuperclasses());
        supers.addAll(c.getAllRawInterfaces());
        for (JavaMethod m : c.getMethods()) {
            if (m.getModifiers().contains(JavaModifier.STATIC)) {
                continue;
            }
            String[] params = m.getRawParameterTypes().stream().map(JavaClass::getName).toArray(String[]::new);
            for (JavaClass s : supers) {
                if (!s.getName().startsWith("com.legend.") && s.tryGetMethod(m.getName(), params).isPresent()) {
                    add.accept(m);
                    break;
                }
            }
        }
    }
}
