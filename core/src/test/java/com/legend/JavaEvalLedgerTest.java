// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend;


import com.legend.testing.SourceFiles;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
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
 * MetamodelWalk/MetamodelSteps/PlanText/AggAwareActivities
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
            // correction: the written-precision fact read off the plan column in place of two slot-spelling matches)
            Map.entry("pct/src/test/java/org/finos/legend/lite/pct/extension/ValueBridge.java", 417),
            // MetamodelWalk (1307) + MetamodelSteps (196) DELETED (batch 55a,
            // 2026-09-04): the Java port of toPostgresModel and the host
            // metamodel walk are gone — the three tests they still scored
            // ride rows (plan connections) and the identity struct of a
            // property-less class
            // raw-line history: 888 -> 943 -> 957 (burn batches 1-2:
            // temp-table IN envelope emitters + PureExp let-allocation —
            // engine-parity plan TEXT, the register's own class);
            // re-seeded stripped 2026-08-18
            // 749 -> 750 (Phase 1 dialect-blind fix: spliceLeftVar takes
            // a render FUNCTION instead of the AnsiSqlRenderer type)
            // 750 -> 760 (batch 38, 2026-09-03): enumMappingOf chases the
            // mapping's INCLUDES (real pure visibility of an included
            // mapping's enumeration mappings) — lookup, not evaluation.
            // 760 -> 845 (batch 46, 2026-09-03): the RELATION-ROOTED
            // single node (table accessor / tableToTDS plans; engine
            // spelling facts — precisePrimitives + default relational
            // types via PreciseTypes) and the plan-root finders MOVED here
            // from StatementExecutor (BodyDriver since 2026-10-29; its count fell 2724 -> ~2700 under
            // its unchanged pin). Printing engine plan text, no evaluation.
            // 845 -> 881 (batch 112, 2026-09-06): PlanText.storeDbs +
            // tableIn — the plan printer types each physical column by
            // ITS table's store (the root's database first, then every
            // other root class's); a lookup over model facts for the
            // cross-store TDS join plans, no evaluation
            // 881 -> 882 (enum push-down, 2026-09-12): the TDS tuple stamps the
            // enumeration-mapping id only when the plan does NOT push the decode
            // down — one flag read, no evaluation
            // 882 -> 860 (2026-10-16, the dialect program's Phase 3): the three H2-defaulting single() overloads
            // collapsed into one taking the runtime's connection, and the scalar select item is the plan text's
            // dialect's select list (EngineTextDialect.selectList), not cut out of the rendered text
            // 860 -> 862 (2026-10-18, the Cypher line's W5 legs 1 and 2a, found by the merge of main for its PR): the
            // plan printer's exhaustive store-type spelling gains the relational grammar's TIME and TIMESTAMP_NS column
            // types (one arm each); a type's name, nothing evaluated
            // 862 -> 789 (2026-11-17, Phase 6's C, the orchestrator's approved method list): the enum-mapping lookup
            // and Pure's type spelling moved off the engine printer to plan/EnumMappings and plan/PureSpelling (model
            // lookups and names, nothing evaluated); PlanText itself goes to the edge later in Phase 6
            // the path plan/ -> edge/ (2026-11-17, J4 of the edge audit: legend-engine's plan printer moved to the edge,
            // nothing evaluated differently; the row follows the file) -- its type spelling the model's
            // RelationalDataType.sqlText, PlanText.spell a delegation
            // 789 -> 762 (2026-11-17, J4: the type spelling's switch moved to the model, RelationalDataType.sqlText,
            // PlanText.spell a delegation; nothing evaluated)
            // 762 -> 748 (2026-11-19, A2's second PR: the select-list and alias-spelling functions and the
            // FreeMarker conditional's text gone with legend-engine's SQL text; a guard moving down only, approved by the
            // user 2026-11-19 ~20:45, "Approved to move guards down")
            Map.entry("core/src/main/java/com/legend/edge/PlanText.java", 748),
            // 225 -> 227 (lambda-classifier slice: the lambda spelling
            // reader unwraps the m3 carrier stamp — LambdaFunction<ft> —
            // via PlatformTypes.functionTypeOf; a TYPE read, no evaluation)
            // path only (2026-10-31, the seam program's S2g): the activity rows' Java derivation left the driver for the planner
            // the path planner/ -> edge/ (2026-11-17, J5 of the edge audit: legend-engine's routed-query print, the edge's form
            // of the planner's two-form RoutedQueries; nothing evaluated differently, the row follows the file)
            Map.entry("core/src/main/java/com/legend/edge/AggAwareActivities.java", 226),   // 211 -> 226 (2026-11-18, F's J40: AggregationAwareRouting.mainSetId moved here, private -- no product code reads a main set's id; approved by the user in D's session, "Yes, raise both")
            // ADVERSARIAL_TENET_AUDIT_2026_08_18 §5: the grid egress was
            // "the sixth class the JDBC guard doesn't name" — these four
            // rows pin it until the relation-typed fetchDb leg DELETES
            // GridReads + DbMetaData's carrier wholesale (delete the
            // rows with the files, never bump them)
            // Phase 1 (One-Platform Plan): GridReads is DELETED — its
            // recognition survives as ResultNav's navigation-to-relation
            // mapping; the string SQL, HostResultSet carrier, and hand
            // shaping DIED (execution rides MIR + the standard Executor)
            // +77 (Phase 1 batch 2): HostEval's fold-in — owns()/chainBottom
            // moved to their owner (the shim's 132 lines net -30)
            // Phase 1c ENDGAME: ResultNav is DELETED WHOLESALE — grid
            // chains are typed relations the pipeline serves; the probe
            // moved to RawGridSchema, chainBottom to StoreNav (its row
            // below absorbs the walker)
            // +25 (Phase 1 batch 2): owns() + the curated construction set
            // +~50 (Phase 1c endgame): chainBottom moved in from deleted
            // ResultNav (this predicate is the walker's last consumer)
            // 196→199 (audit slice 3): the nav walker recognizes BOTH
            // toOne spellings inline (invariant 6d keeps exec off the
            // frontend) — recognition lines, not evaluation.
            // 106 -> 107 (2026-09-20, statement-origin census): the pivot-key probe counts itself
            // 107 -> 111 (2026-10-02, Postgres delivers HUGEINT as NUMERIC(38)): the probed key decodes by
            // its DECLARED type, Executor.unwrap's rule -- an integer key arriving as a numeric is an
            // integer literal (a decode, not evaluation)
            // 111 -> 112 (2026-10-12, ClickHouse delivers an Int128 key, a sum of integers, as BigInteger): the same
            // rule's arm for that JDBC kind, the integral BigDecimal arm's twin (a decode, not evaluation)
            // 112 -> 111 (2026-10-29, track B's B1a: the static pivot reads its keys as typed rows through the body's
            // session seam, DynamicPivot.KeyReader, and types a key the lowering did not by the database's report,
            // Statements.columns; its own JDBC statement and result-set decode are gone)
            // 111 -> 113 (2026-10-29, the doors): the key's type probe is a plan statement of the body's target the
            // plan runner runs (PlanRunner.columns: checked, the target's session statements run) -- two lines of
            // parameters (the plan sessions, the target), no evaluation
            // DynamicPivot.java's row RETIRED 2026-10-31 (the planner-driver seam program's S3a): the staticizer deleted,
            // a dynamic pivot keyed where it is planned, its keys read when the plan runs (KeyedPivotKeyRoundTripTest)
            // Phase 1c endgame: the boundary resolver (stamp + marker
            // substitution over stamped schema — the DynamicPivot model;
            // audit 2026-08-18 Tier-3: size-pinned so the resolver never
            // silently grows back into a recognizer)
            // 248→237 (2026-08-19 P3-1): the static at-pick DELETED — a
            // resolver-side duplicate of the lowering's collection-at rule
            // (one owner: the compiler lowers at()); referee identical.
            // 237→261 (2026-08-19 P3-2 single-query): the DEMAND GATE —
            // the LIMIT-0 probe now runs ONLY when a columnNames/values
            // read statically demands the schema; an undemanded grid is
            // ONE query (egress adopts result headers). The growth is
            // demand ANALYSIS (a tree scan), not evaluation — it exists
            // to DELETE a whole query from the common path.
            // (RawGridSchema row RETIRED 2026-08-21: the rewrite pass
            // moved to resolver/ under Invariant 7's structural guard —
            // staged compilation; only the LIMIT-0 probe stays exec-side,
            // pinned below as GridProbe.)
            // 48 -> 52 (§4bZ-U follow-on, JUSTIFIED): probeTypedColumns
            // maps the LIMIT-0 metadata's SQL type names to Pure columns
            // for the boundary resolver's referee — SCHEMA plumbing (the
            // probe's own metadata, one lookup per column), zero value
            // evaluation; it EXISTS to delete the Any-wildcard stamp so
            // late-bound cells type and the wire ledger burns.
            // 52 -> 53 (2026-09-20, statement-origin census): the column probe counts itself
            // 53 -> 46 (2026-10-29, track B's B1a: the probe reads the session's reported columns through the seam,
            // Statements.columns; its own JDBC statement and metadata read are gone)
            // 46 -> 48 (2026-10-29, the doors): the LIMIT-0 probe is a plan statement of the body's target the plan
            // runner runs (PlanRunner.columns) -- two lines of parameters, no evaluation
            // GridProbe.java 52 -> gone (2026-10-30, the planner-driver seam program's S3c): the LIMIT-0 probe deleted with the stamp it fed; a raw grid's columns are the ones its result reports, read when the plan runs
            // Phase 2: the comparison layer, size-pinned at its landing
            // 212 -> 221: assertEqWithinTolerance MIGRATED IN from the
            // harness arm (net move, not new evaluation)
            // 221→250 (2026-08-19 phase-2 deep audit): EXACT-arithmetic
            // tolerance (P2-1 — the double round-trip silently widened
            // it), temporal sort BY INSTANT (P2-2 — contract said
            // instant, code said text), assertEq with LOUD non-primitive
            // refusal (P2-5 — eq is identity, unobservable on a wire),
            // tree arms delegate to JsonCompare (P2-4/P2-6).
            // Adjudication-layer correctness, not new evaluation surface.
            // 250→264 (2026-08-19 Clause-2c redesign — the K-arm's honest
            // wire crossing exposed World-1 completeness gaps): integral×
            // Decimal equality is NUMERIC (spec witness testIntToDecimal),
            // the temporal string-carrier bridge is SYMMETRIC (the
            // designed partial-precision carrier sits on either side),
            // OffsetDateTime joins repr. Adjudication-layer correctness.
            // 264→298 (2026-08-19 standard-suite burn): assertInstanceOf's
            // World-1 adjudicator — the RUNTIME carrier kind against the
            // named type up the m3 value lattice (carrierTypeName is the
            // decode table). Spec witness testHashCode; the pure body is
            // unportable m3 reflection (elementToPath). Adjudication over
            // a DB-produced value, never evaluation.
            // 298→311 (2026-08-20 host-logic audit): temporalEquals
            // restructured to SPEC instant equality — pure DateTime
            // equality is instant-based and a naive DateTime means UTC
            // (parseDate.pure's own expectations), so an offset-bearing
            // EXPECTED literal string compares by instant against the
            // naive-UTC wire carrier. World-2 consistent BY CONSTRUCTION
            // now: parseDate normalizes to the same convention AT
            // EMISSION (the compensating utcLocal arm was deleted the
            // same day). On the audit's compile-through eviction path
            // (docs/HOST_LOGIC_AUDIT_2026_08_20.md fix queue 3).
            // 311 -> 313 (metamodel-as-relations batch 6, 2026-09-02):
            // toRepresentation's INSTANCE form (toRepresentation.pure:28,
            // `<id instanceOf T>`) for a FAILED assert's message over
            // instance rows — spec message text, no verdict is computed
            // here (the verdict rode the database; the message used to
            // wall "toRepresentation for LinkedHashMap is not modeled").
            // NEW ROW (JUDGING_TWO_MODES step 2, 2026-09-17): the host judge —
            // the decision code that lived in the four rows below, in one
            // place; a judge, never an evaluator (it computes no value)
            // 416 -> 441 (step 2b): grid cells by COLUMN kind and the mixed
            // verdict's leniency-only test moved here from TdsCompare (-59)
            // and AssertVerdicts; PureAsserts -24, JsonCompare gone (-25)
            Map.entry("test-runner/src/main/java/com/legend/testexec/Equality.java", 343),   // 324 -> 343 (2026-11-29, the clean equality, PUT TO THE USER in the record's "what moves at landing" list: the host judge compares an object, wherever it is held (a Pair, a list, a map), by the class it is and its keys, never field by field -- its own rule, so it stays the independent judge on those shapes, the user: "I agree on independence for sure"); 322 -> 324 (2026-11-27, the same ruling: the run hook says whether two exact numbers are equal by value, lite yes and the edge no, so the other two modes' asserts are judged as before it -- "legend-pure's and legend-engine's modes keep their own behaviour"; true of the tie-break of a sort too since the outside audit of 2026-11-27, which found it applied whatever the hook said: same count, the hook now read there); 320 -> 322 (2026-11-27, UP by the user's word that day, "Yes I like the rule, keep ordering strict": numbers are of two families, exact (Integer, Decimal) and approximate (Float), and the host judge calls an Integer and a Decimal of one value equal, as the database judge does); 319 -> 320 (2026-11-26, UP by the user's word that day ("I agree with the framing", decision D4 of docs/records/edition-homework/open-decisions-2026-11-26.md: the host judge's size pin may rise by about four lines for the tie-break): the edition program's step 6, slice 6.2 -- the multiset match sorts both sides and pairs them, and equal values of two types (3 and 3.0) need one place on both sides, so the kind breaks the tie, one line); 320 -> 319 (2026-11-24, a shrink, B3 step 2: the review of step 1a -- an unused import deleted); 324 -> 320 (2026-11-24, a shrink, B3 step 1: one host rulebook -- the crossing, date and Decimal rules read lite's own, the run hook no longer asked); 322 -> 324 (2026-11-23, the user's word of 2026-11-23, "Yes approved, bump them", on the audit of c2217801's fixes: a Variant is the same as a Variant alone, never a String, a number or a Boolean of its text, and Variants sort among the values; since S401, ruled the same day, two whole Variants never reach the host: refused at planning); 326 -> 322 (2026-11-22, item 3's S4, instances: the dead membership helper contains deleted; assertSameElements matches instances and maps as a multiset, rowMultiset, not lined up by their text); before: 345 -> 326 (2026-11-18, train 17 item 4, E-Java: withinUlps and the 2-ULP and scale-sensitive branches moved to the run hook's HostForms forms); before: 438 -> 345 (2026-11-18, D's train 9: the union of two shrinks from 441 -- J11's -93, (2026-11-17, J11's residue: legend-engine's service-test EqualToJson moved to the edge, edge.EqualToJson); 447 -> 441 (2026-11-17, census C1 step 2c: compiled legend-pure's cross-kind rule asked of the run hook, HostForms, moved to the edge's CompiledPureHostForms); 452 -> 447 (2026-11-17, C5's step C, C-3: Equality.scalar's unread message text deleted, ordered/sameElements decisions)
           // 441 -> 438 (2026-11-17, C-2's corpus fix: the null-cell wire token decoded at read, SideShapes; Equality meets no sentinel)
           // 447 -> 441 (2026-11-17, census C1 step 2c: compiled legend-pure's cross-kind rule asked of the run hook, HostForms, moved to the edge's CompiledPureHostForms); 452 -> 447 (2026-11-17, C5's step C, C-3: Equality.scalar's unread message text deleted, ordered/sameElements decisions)
              // 444 -> 452 (2026-11-08, the plan-as-data design's step 1 (docs/PLAN_AS_DATA_2026_11_07.md 2.5): the judges' types the exec way -- a judged value carries the plan's type name, never the compiler's Type: declaredNumeric reads a declared kind from that name, the same decisions as the Type arms it replaces; nothing evaluated)   // 461 -> 444 (2026-11-07, P1: the host judge's byte channel deleted -- a canon rider built and declined at run since the plan path's step 6, 2026-10-18, the dual verdict it fed, its canon framing, its census and the grid canons it read; nothing evaluated, nothing judged differently)   // 498 -> 461 (2026-11-06, the S132 scope fix, the user's "okay": two Strings compare exactly under every rule set, the float-token comparison inside any two Strings deleted; a rendered text's 2-ULP cells stay TdsCompare's on the host, the rows in the verdict row on the database judge) 494 -> 498 (2026-11-05, the exact-comparison report (the user's ruling S15/S132, 2026-11-05: clean mode compares Floats exactly, measured first): a print under -Dlegend.diagnostics=judge-declines where the 2-ULP tolerance, not equality, decided a verdict; a measurement, nothing evaluated)   // 502 -> 494 (2026-11-04, the explicit rule: the rules each verdict is judged by are its plan step's, ExecutionPlan.JudgingRules, handed to the judge -- the thread-local and its scope deleted, the comparisons take the rules as a parameter)   // 498 -> 502 (2026-11-04, register S127 ruled by the user: two numbers of different kinds are never equal in lite's own runs; in backwards-compatibility mode compiled legend-pure's rule, an Integer and a Decimal by their texts -- integerAndDecimal; one comparison, nothing computed)   // 487 -> 498 (2026-11-04, backwards-compatibility mode (the user, 2026-11-04: lite's own runs exact, PCT and the corpus in compat mode): S132's float tokens in a String scoped to a compat run's judgment (compat); the comparison itself unchanged)   // 485 -> 487 (2026-11-03, S132 narrowed: two spellings of one double fail as text, never tolerated -- the H2 percentile witness; judgement only, nothing evaluated)   // 420 -> 485 (2026-11-03, the user's ruling "no sort can be multiset compare" restored: pureJsonUnorderedRoot, an unsorted chain's root array as a multiset, back (+28); with it the same day's S15 float-token tolerance the user allowed, floatTokensWithinTwoUlp and the STRING arm that calls it (+37), measured here; judgement only, nothing evaluated)   // 448 -> 420 (2026-11-03, the user's ruling: never more lenient than upstream -- the multiset, rendered-text, cell-pool, unordered-JSON and stamped-kind paths deleted)   // 447 -> 448 (2026-10-30, D71): in judge, out of exec -- the one exec import the move needs (the census); no rule changed   // 451 -> 447 (cleanup move 3: the ULP-firing counter moved to the one census owner; no rule changed)
            // 242 -> 218 -> 229 (step 2b): the equality API is gone; the typed
            // message facade (assertEqualsTyped) builds a grid's narrative
            // from the SAME typed cells the judge decided — no divergence
            Map.entry("test-runner/src/main/java/com/legend/testexec/PureAsserts.java", 99),   // 107 -> 99 (2026-11-21, item 3, a shrink under the user's standing word for cleanups: S2, sorted() gone with its one caller, the edge's legend-pure words); 154 -> 107 (2026-11-18, census J29, E-Java: the message methods left with the PureWords hook -- the words are the run's HostWords, legend-pure's the edge's EdgeHostWords; the decisions stay); 180 -> 154 (2026-11-18, census J17, E-Java: the test-only message wrappers assertEquals, assertSize, assertEqWithinTolerance deleted; the class mapped in CompatSpellingGuardTest.WORDED_BY_HOOK); 220 -> 180 (2026-11-17, C5's step B, E-P5): legend-pure's words of an assert's failure to the edge (edge.EdgePureWords, reached through EdgeHearing.pureWords); the decisions stay   // 218 -> 220 (2026-11-16, the ledger audit's D4, a false green: sameElementsMessage, assertSameElements' text over two sides a verdict already failed, so the host's message is the failed typed comparison's and never a second, untyped one -- which had passed a failed assertSameElements; it compares nothing)   // 257 -> 218 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the shared value spelling (repr, wireId) left for the test plan's library, testexecutionplan/Verdicts (148, pinned below), read by planning's messages and the run's judges alike)   // 263 -> 257 (2026-11-08, the plan-as-data design's step 1 (docs/PLAN_AS_DATA_2026_11_07.md 2.5): the judges' types the exec way -- the messages take a side's class FQN, classFqnOf's walk of the compiler type deleted; nothing evaluated)   // 250 -> 263 (2026-11-05, the assert bar: assertSameElements' and assertContains' messages take each side's static type -- an instance's instanceOf half, a list of pairs printed 'instanceOf ?'; messages from values already read, nothing evaluated)   // 251 -> 250 (2026-11-04, the assert bar: assertEquals' message writes each side's %r where BOTH hold one value, else both as lists -- upstream's rule, one helper for the two entries; reprSide deleted)   // 247 -> 251 (2026-11-04, the core parity program: assertEq over two keyless instances planned by the database judge -- the static gate admits the pair (AssertVerdicts.keylessInstances), the verdict the identity canon the database compares; the host's distinct-instances failure in upstream's %r words; no value computed)   // 229 -> 247 (2026-11-03, the user's order of fixes, step 3: upstream's own failure texts for assertNotEquals, assertContains and assertEmpty (their .pure format strings, verbatim), spelled from the values the step read -- nothing evaluated)   // in judge since 2026-10-30 (D71)   // 313 -> 336 (numeric charter Rule 3, 2026-09-17: equality by the DECLARED kind — a Float-declared BigDecimal carrier and a double are the same kind, compared by canonical value; judgement only, nothing evaluated)
            // NEW ROW (2026-08-19 Clause-2c redesign): the K-arm —
            // assert-family VERDICT dispatch (World 1). Arguments execute
            // in the database (BodyDriver.evalValue); this file
            // only routes members to PureAsserts and judges the quantified
            // boolean vector. Adjudication orchestration, never evaluation.
            // 221→246 (2026-08-19 standard-suite burn): the assertInstanceOf
            // arm — the RUNTIME carrier kind adjudicated against the named
            // type (spec witness testHashCode; the spec body needs
            // elementToPath, unportable m3 reflection). Verdict dispatch,
            // never evaluation — the instance still computes in the DB.
            // 246→300 (2026-08-19 relation-suite landing): the GRID VERDICT
            // arm — assertTdsEquivalent executes BOTH relations in the
            // database and cell-zips host-side via TdsCompare (Clause
            // 2c's chartered route; the 79-row relation witness). Verdict
            // orchestration over DB-produced frames, never evaluation.
            // 300→304 (2026-08-19 burn slice 1): the side-flatten's
            // ONE-CARRIER normalization — raw JDBC array elements arrive
            // as driver temporals; java.time is the platform convention
            // (the invisible-diff bug: a Timestamp reprs identically to
            // the LocalDateTime it never equals). Decode, not evaluation.
            // 304→398 (2026-08-20 slice 11): the assertIs IDENTITY verdict
            // (is.pure:23 "pointer equality", PCT.platformOnly). Identity
            // is NOT DB-computable by definition — a wire carries values,
            // never references (the eq/equalNonPrimitive irreducible
            // ruling) — so the K-arm adjudicates the STATICALLY-identified
            // cases in World 1: type refs (bare element / type() /
            // genericType().rawType, one canonical spelling) and same
            // let-bound instance provenance. Verdict adjudication of
            // compile-time facts, never value evaluation; every other
            // shape falls through to is()'s missing SQL rule and walls.
            // 398→455 (2026-08-22 R2a, CANONICAL_FORM_SPEC §0): the BYTE
            // VERDICT OF RECORD — sqlByteVerdict routes scalar-kind
            // assertEquals verdicts to DB-COMPUTED canonical renders
            // (CanonicalRenderSql; Java compares two byte strings) with
            // the host lattice demoted to the permanent parallel
            // referee. The growth is verdict ROUTING toward the
            // database — the ledger's own direction — plus the counted
            // decline/divergence census hooks; zero new value
            // evaluation.
            // 455→486 (2026-08-22 V4/V5): assertSameElements (canonical
            // ORDER BY multiset byte verdict) and assertEq join the DB
            // verdict of record — same routing shape, same census.
            // 486→573 (2026-08-22 V6): the decline burn — PAIR RULES for
            // pure's NON-TRANSITIVE numeric equality (stamp-certain
            // int×float static FALSE; Decimal/refined pairs by VALUE
            // spelling), the mixed-kind-collection gate (a ROUTING fact
            // read from host-fetched kinds — SQL column promotion erases
            // element kinds), decline REASONS + verdict detail into the
            // census. Verdict routing + diagnosis text, zero value
            // evaluation; declines fell 207→97.
            // 573→612 (2026-08-22 V6 round 2, user-caught): the CIRCULAR
            // plan-type refinement DELETED (OutputCol.type() is
            // stamp-derived — it carried no information), replaced by
            // RUNTIME-KIND refinement from the fetched values — pure's
            // own Number-equality dispatch. Routing + kind classification
            // over DB-produced values; zero evaluation.
            // 612→628 (2026-08-22 X-slice close): the USER-RATIFIED
            // 2-ULP dialect-arithmetic policy arm on the byte verdict —
            // runtime-kind refinement widened the byte channel's claim
            // into territory the unrefined-NUMBER decline used to route
            // to the host policy; the policy must ride the claim
            // EXPLICITLY (sqlUlpPolicy census) or it silently retires.
            // PureAsserts owns the tolerance; this only vectorizes the
            // pair check + counts. Zero value evaluation.
            // 628→675 (2026-08-22 V11 single-query canon): candidate-
            // column SELECTION (runtime kind picks which DB-computed
            // render judges) + renderSide FRAMING (spec separators over
            // DB-computed element texts) moved here when the canon
            // collapsed into the side query. In exchange the WHOLE
            // prepCanon/runCanon execution arm left StatementExecutor (BodyDriver since 2026-10-29)
            // (−402): the verdict system's total surface SHRANK 355.
            // The DB still computes every element text and the
            // canonical order — framing writes '[', ', ', ']' only.
            // 675→728 (2026-08-22 X5, equality.Key): the keyed-instance
            // rules at the verdict layer — instanceKeys (the pair's
            // shared key tree from the MODEL), restrictToKeys (the
            // engine's keyed-equality relation applied as evidence
            // projection before EITHER channel judges — EqualityUtilities
            // compares key properties ONLY), the Nil/empty kind-gate
            // bypass, and the '[]' empty-canon unification. Model-driven
            // routing + projection; zero value evaluation — the DB still
            // computes every render (instanceCanon, lowering-owned).
            // 728→787 (2026-08-22 F13, synthetic instance identity):
            // the IDENTITY-pair guards at the verdict seam — the v1
            // lambda-exclusion scan (a keyless ctor under a lambda
            // mints ONE site id for many evaluations — decline,
            // counted) and the identityless-wire decline (an instance
            // map with no __id must never byte-judge). Routing +
            // decline classification; the DB still computes every
            // identity compare (the {_type,_id} canon, lowering-owned).
            // 787->790 same slice: Map-carrier exemption (mapEquals is
            // F12's claimed rule, not an identity pair) + the shared
            // SYNTHETIC_ID spelling constant.
            // 790->796 (2026-08-23 F13c): the assert-CONDITION sides ride
            // the identity lane (identitySide — an evalValue flag, zero
            // evaluation; the in-SQL eq/equal arm needs instance identity
            // and the boolean egress keeps other lanes blind).
            // 796->829 (2026-08-23 F10 v1): the literal-channel SELECTION
            // (Any-involving pairs pick the literal candidates; the
            // mixed-numeric gate exempts JSON-carried sides — no
            // promotion), the tree-marker decline, and the anyAny gate
            // bypass. Routing + decline classification; the DATABASE
            // computes every literal render (anyJsonCanon,
            // lowering-owned).
            // +5 (B8): carrier-vs-kind resolution in selectedFineKind — a
            // runtime BigDecimal under a candidate set that rules
            // pure-Decimal OUT is a decimal-carried FLOAT (static truth
            // gates; the value never decides a kind alone)
            // +6 (2026-08-28 V7 batch 1): the side-size histogram hook in
            // decodeSide (CanonicalDivergence.v7SideRows) — measurement
            // only, the V12 VALUES-cost bracket; no evaluation added
            // 840->878 (V7 batch 2): SpliceHook threading through every
            // side evaluation (routing, not evaluation) + two byte-
            // channel adjudications the dual-verdict alarm caught: the
            // enum-under-Any NAMED decline and the DECLARED TDSNull-
            // sentinel policy arm (the 2-ULP shape — a counted policy
            // row, the LATTICE still owns the rule; the walker only
            // detects the golden's sentinel spelling)
            // 878->1145 (V7 batch 2 slice 2, D3): the ORDER-VIEW walker
            // (SORTED/INCIDENTAL/DEFINED — routing facts, the audited
            // harness list moved verbatim), the rendered-text and
            // grid-pair ARMS (the DATABASE still renders/computes every
            // side; the arms only ROUTE to the one comparison owner,
            // TdsCompare), and the forAll-contains subset fold (both
            // sides DB-computed, membership judged by the lattice — the
            // interpreter-free quantified shape). Routing + dispatch;
            // the burn target is the HARNESS lattice this replaces
            // wholesale at cutover.
            // 1145->1210 (slice 3a): assertSize's per-result-kind size
            // rule (envelopeCarriers is the MODEL's; the arm only keys
            // the read shape) + the assertContains membership arm (both
            // sides DB-computed, lattice judges). Dispatch, not eval.
            // 1210->1240 (slice 3b, D4): the assertJsonStringsEqual
            // verdict arm (sides DB-computed; JsonCompare — the V3
            // register's one tree walker — judges) and the Graph-side
            // decode convention (the DB-built JSON array's elements,
            // the harness Eval rule moved to the owner). Dispatch +
            // decode routing, not evaluation.
            // 1240->1480 (V7 §8 leg 1, user-ratified grid canon): the
            // FLAT-CELLS verdict arms — the DATABASE computes every
            // row's canonical text (wrapTdsCanon rides the side
            // query); Java's share is framing (chunking peer element
            // canons by width — separators only), the host-referee
            // dispatch, and counted declines. The comparison POLICIES
            // stay with TdsCompare/PureAsserts; nothing here renders
            // or evaluates. Burns the 353-decline wall class.
            // 1480->1522 (leg 1 alarm diagnostics + declared policy):
            // the dual-verdict disagreement detail carries the FIRST
            // DIFFERING canon pair (the reverted attempt's lesson — a
            // bare host/sql flag cannot be diagnosed), and the
            // declared 2-ULP dialect-arithmetic policy gets its grid
            // arm (positional cell gate; PureAsserts OWNS the
            // tolerance — this vectorizes it, counted in the policy's
            // own census row). Reporting + policy gate, zero
            // evaluation. (+3: the witness message folds its first
            // line so the census row carries the expected/actual
            // payload — the same diagnosability rule.)
            // 1525 -> 1401 (user ruling 2026-08-28, consolidation):
            // the grid comparison POLICIES moved to their owner
            // (TdsCompare — see its row); this file keeps dispatch
            // only. Shrink banked.
            // 1401 -> 1394 (D1, arch-audit): five hand-copied
            // verdict/message/probe tails become ONE finisher with the
            // structural coupling invariant. Shrink banked.
            // 1394 -> 1405 (leg 2/3): the JSON side reader — a GRAPH
            // result's DB-built envelope IS the String[1] document
            // (leg 2 typed it so); decode routing, zero evaluation.
            // 1405 -> 1418 (disagree-9 burn): valueRead, the host-twin
            // wire decode. 1418 -> 1408 (Java-eval retirement, SAME
            // DAY, user challenge honored): valueRead DELETED — the
            // decode rides the FETCH (wrapTdsCanon conforms the grid
            // plan on the GRID_FETCH lane; the executor's label-driven
            // unwrap hands BOTH channels the decoded value). Honest
            // net vs the 1405 day-start: +3 — the EVALUATION (+13
            // decode) is fully deleted; the +3 is renderedArm's
            // both-rendered dispatch (comparison-policy routing, the
            // header's permanent-allowed class), while disagree
            // burned 9 -> 0.
            // 1408 -> 1436 (harness-deletion item 1, slice 2): the
            // ASSERT-VERDICT LISTENER wrapper — tryAdjudicate reports
            // each owned verdict (pass, or the raised detail) to an
            // observer the runner supplies. OBSERVATION, zero
            // evaluation: judgment stays in adjudicate()/PureAsserts
            // untouched; the seam exists so the harness's THIRD assert
            // implementation (checkAssert's walk) can DELETE — the
            // whole-test flip scores from these events instead of
            // re-implementing assert semantics.
            // 1436 -> 1441 (SQLTEXT slice 3a, 2026-09-01): the
            // five-line dispatch hook handing the sql-text shape to
            // SqlTextVerdicts (its own ledger row below) — routing
            // only, no evaluation, no judgment change for other arms.
            // 1441 -> 1450 (charter §8.3d): the dual-golden root
            // dispatch hook (9 lines — exact-FQN match + hand-off to
            // the arm, the assertSameSQL hook's sibling).
            // 1450 -> 1459 (TDG scoring flip): the assertSqlEquals
            // root dispatch hook (exact-FQN match + hand-off).
            // 1459 -> 1511 (batch 28, 2026-09-03): the UNROLLED quantified
            // verdict — `[pairs]->map(p| lets...; assertEquals(e, a, fmt,
            // args))->distinct() == [true]` (the toSQLString dialect-table
            // idiom) unrolls per literal element through the inliner
            // (AssertConditions.unrolledElement mints the nodes) and each
            // element's assert adjudicates through the EXISTING arms over
            // database results — a verdict SHAPE, no host evaluation
            // 1511 -> 1529 (batch 53, 2026-09-03, WORLD_MAP §4): the keyed
            // K-arm restricts a POLYMORPHIC key slot's values by their own
            // class (restrictNested reads the wire's __type) — the engine's
            // equal() rule for RelationalOperationElement[*] keys, model-
            // driven evidence projection, no value computed; the side-stamp
            // narrowing itself lives in the compiler layer
            // (ExecuteChainAssembly.narrowSideStamps)
            // 1529 -> 1568 (batch 54, 2026-09-04): a wider-DECLARED side
            // (a program's Node[1]) is narrowed by its wire __type before the
            // key tree judges; a class-kind side that rode a JSON carrier
            // decodes to its structure — both are evidence PROJECTION for
            // the key verdict (WORLD_MAP §4), no Java value computation.
            // 1568 -> 1576 (batch 55a): assertInstanceOf over a CLASS value
            // reads the wire's __type up the model's subtype relation (the
            // harness's NodeH string-match arm is deleted with the walk) —
            // a compare on the wire's classifier, no value computation.
            // 1576 -> 1595 (batch 58, the H2VERSION decision): an if whose
            // BRANCHES are asserts (assertEqualsH2Compatible's body) — the
            // condition is a value QUERY the database evaluates
            // (BodyDriver.evalValue); Java only dispatches the taken
            // branch to the existing verdict arms. No value computation.
            // 1595 -> 1599 (batch 59, the lineage-tree row verdict): the
            // seam dispatches the assert to LineageTreeVerdicts (its rows
            // compute in the database) — dispatch only.
            // 1599 -> 1605 (batch 72a, 2026-09-05): the JSON verdict names
            // the GOLDEN side when the strict parse refuses it ("golden JSON
            // does not parse") — a message wrapper for the engine-golden-
            // defect register (the `]"` graphFetch goldens); no evaluation.
            // 1605 -> 1646 (batch 88 / L8, 2026-09-06): two JUDGMENT arms —
            // forAll(coll, x | <assert>) rides the quantified unroll (its
            // element SYNTHESIS lives in AssertConditions; the verdict file
            // only fetches a zip arm's cells and judges), and a bare
            // no-key sort() over flat TDS cells judges as the cell-pool
            // multiset (both channels order-insensitive) — a mixed
            // Integer/StrictDate pool is never a SQL column to sort.
            // 1646 -> 1652 (batch 115): the assertEqualsH2Compatible arm is
            // TOTAL — where no text arm applies it adjudicates the function's
            // own meaning on our H2, assertEquals(upgraded, actual), instead
            // of leaving a standing call for a deleted route; no evaluation
            // added (the verdict is the plain one)
            // 1652 → 1712 (batch 130, Phase 0.5): the referee's REPLAY FACTS
            // derived by the verdict arm — orderView == SORTED and the
            // tail-most sort's key names off the typed chain (typed-tree
            // navigation, nothing evaluated); the facts replace three
            // referee thread-locals whose writer batch 115 deleted
            // 1712 → 1750 (batch 0.5b): unpagedRead — the rows read minus its
            // tail page node, rebuilt through withChildren (typed-tree
            // navigation for the referee's page-membership population;
            // the population itself executes in the database)
            // 1750 -> 1765 (batch 142): the quantified arm learned NESTED quantification
            // (ids->map(i | pairs->map(cv | assert))), a computed message routed through the
            // per-element unroll, and let-bound instance fields as unroll sources — verdict
            // ORCHESTRATION (which statement-root assert to judge), never evaluation
            // 1765 -> 1774 (batch 143): the quantified verdict's SOURCE reduces through the
            // inliner with the literal arms on (enumValues()->filter(in) unrolls) — which
            // elements to judge, never a judgment
            // 1831 -> 1840 (JUDGING_TWO_MODES step 2, 2026-09-17): the run-level
            // judge mode read once, and each side's values paired with their
            // DECLARED kind for the host judge — routing, no evaluation
            // 2565 -> 2598 (2026-09-20, leg 3.4): the batched() deferral seam —
            // an assert's verdict statement joins the body's batch and its
            // decided outcome or raise becomes a step in order; routing, the
            // row's reading unchanged (verdictOf) and no value evaluated
            // 2598 -> 2599 (leg 3.4 step 2, 2026-09-20): an immediately executed verdict
            // statement carries the batch's frame definitions (one attach line)
            // 2599 -> 2593 (2026-09-20, lean ladder): the once-per-JVM JUDGE_MODE static
            // deleted — the mode rides the run's options (com.legend.testplan.PlanningOptions.JudgeMode)
            // 2593 -> 2599 (2026-09-20, lean ladder rung 4): SideRows.scalarRow — a
            // declared-one operand handed to VerdictSql as a one-row relation; plan
            // wiring, nothing evaluated
            // 806 -> 804 (2026-10-19, re-pinned to the measured count after the plan path program's step 6)
            // 2026-11-29, the user's ruling on eq, after the real build of its first cut (which lost assertEq's
            // message): assertEq of an Integer beside a Decimal is told the two are two types. AssertVerdicts 1,348 ->
            // 1,342 (the routed arms gone), HostJudge 267 -> 271 (planNeverEq: a decided verdict negated, worded as
            // assertEq's failure), DatabaseJudge 930 -> 932 (the two-types test reads eq's). Net zero over the three;
            // each plans a check and computes no value.
            Map.entry("test-runner/src/main/java/com/legend/testplan/HostJudge.java", 260),   // 271 -> 260 (2026-11-30, a shrink: the edition program's step 8 merged onto PR #141 -- the rendered-text judgment deleted from both judges, step 8's A4, measured on the merged tree); 243 -> 267 (2026-11-29, the clean equality, PUT TO THE USER in the record's "what moves at landing" list: the shapes the host's rows do not carry yet, named in one place: readerGap, sameElementsGap, containsGap -- a list to burn down); 245 -> 243 (2026-11-25, B3 step 4's review, M4: the grid pair's order passed in, not read from the order view); 246 -> 245 (2026-11-24, B3 step 4: the incidental-order row multiset deleted -- an assertEquals of rows with no defined order refused by the planner, OrderedAsserts, and made assertSameElements at the compatibility door); 237 -> 246 (2026-11-22, item 3's S4, the audit of 946d16f2, raised by the user's word of 2026-11-22 ("Java growth in product is okay but has to be managed carefully and thoughtfully with real reasons", then "Let's wrap up item 3" on the case-by-case table): assertContains reads instances on the identity lane with their keys, as upstream's contains is its equal; assertInstanceOf carries the value's declared class -- correctness, the host disagreed with Pure and the database judge); 241 -> 237 (2026-11-17, census C1: the unreached equalsMessage, legend-pure's assertEquals text, deleted); 237 -> 241 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). 864 -> 237 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the package split: the host judge's run half -- the judgment over the rows the database read -- left for testexec/HostJudgments (pinned below at 633) and HostSideShapes (27); the planning half stays; nothing evaluated differently)   // 829 -> 864 (2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): the key tree a pair restricts to selected here at run from the plan's facts (restrictKeys, from HostJudgment.Keys.resolve, which left with the judgment for the test plan's library), a row assert's literal read back from its carrier and text; nothing evaluated)   // 828 -> 829 (2026-11-08, the plan-as-data design's step 3 (docs/PLAN_AS_DATA_2026_11_07.md 2.8): the test plan's types in its signatures (the verdict and its side are TestPlan's); nothing evaluated)   // 826 -> 828 (2026-11-08, the plan-as-data design's step 2 (docs/PLAN_AS_DATA_2026_11_07.md 2.4): failures as data -- a planned failure raised from its data at its turn (Failures.raised); nothing evaluated)   // 825 -> 826 (2026-11-08, the plan-as-data design's step 1 (docs/PLAN_AS_DATA_2026_11_07.md 2.5): the judges' types the exec way -- a side's declared type its plan name, the class FQN handed to the messages; one line, nothing evaluated)   // 840 -> 825 (2026-11-07, the P1 milestone audit's 4: the byte channel's static gate -- the keys and keyless-constructor scan built at planning and read by nothing -- deleted with its record; nothing evaluated)   // 1087 -> 840 (2026-11-07, P1: the host judge's byte channel deleted -- a canon rider built and declined at run since the plan path's step 6, 2026-10-18, the dual verdict it fed, its canon framing, its census and the grid canons it read; nothing evaluated, nothing judged differently)   // 1086 -> 1087 (2026-11-07, register S144, the user's ruling: assertJsonStringsEqual's texts read as the judging rules read JSON -- JudgeJson; the rules handed to the JSON judgment, one line; nothing evaluated)   // 1266 -> 1086 (2026-11-07, I2: the walk's leftovers deleted -- measured unreached on every lane by print-only probes, then cut: the eager frame run, the statement executor and its effect sends, the host arm judged in place, the no-batch verdicts; nothing evaluated)   // 1263 -> 1266 (2026-11-05, the user's ruling "after a verdict the harness may only explain": a rendered text's ruled row comparison only under the compatibility rules (renderedOf takes the step's rules); nothing evaluated)   // 1255 -> 1263 (2026-11-05, the user's clean-ups: the caller's message an EXPLICIT reader handed to the judgment -- the lazily filled list deleted; signatures, nothing evaluated)   // 1253 -> 1255 (2026-11-05, the assert bar: assertContains' judgment carries its sides' static facts, an instance's instanceOf half in the message; nothing evaluated)   // 1248 -> 1253 (2026-11-04, the assert bar: messagedOf raises an unplanned message's failure where the assert fails; assertError's judgment takes the run's rules for an inner assert; nothing evaluated)   // 1234 -> 1248 (2026-11-04, the asserts-as-plan-nodes program, step 5: a quantified equality element by element -- planPerElement: the host reads the operand pairs the database computed, each judged as the element arm judges a pair; nothing computed in Java)   // 1229 -> 1234 (2026-11-04, the explicit rule: the rules each verdict is judged by are its plan step's, ExecutionPlan.JudgingRules, handed to the judge -- the dispatch passes the rules down; HostJudge.decided, a planned verdict that compares nothing; nothing evaluated)   // 1228 -> 1229 (2026-11-04, backwards-compatibility mode: the Compat judgment's one dispatch arm; nothing evaluated)   // 1210 -> 1228 (2026-11-04, the asserts-as-plan-nodes program, steps 2-3: a caller's failure message one more side of the check, HostJudgment.Messaged raising its text (HostJudge.messaged, messagedOf); nothing evaluated)   // 1206 -> 1210 (2026-11-04, the core program: equalsMessage, upstream's assertEquals text for an engine-text arm declining its step's texts, spelled on the verdict seam; nothing evaluated)   // 1203 -> 1206 (2026-11-04, the core program: statementAsk -- an assertIs / assertInstanceOf no arm plans is lowered as the walk's generic path lowers it, its raise the assert's at its turn; no value computed)   // 1179 -> 1203 (2026-11-04, the core program: the quantified assertEquals / assertEqWithinTolerance over rows planned for the program road -- HostJudgment.Rows, its arguments and the zip's pairing read at planning as data, judged row by row by PureAsserts as the walk judged them; the walk's copy deleted, it runs the planned check in place; no value computed)   // 1170 -> 1179 (2026-11-03, the core parity program: the grid pair's failure in upstream's words, '\nexpected: %r\nactual:   %r', each grid's rows framed as the database judge frames them (gridText) -- the summary '[age] (2 rows) does not match' was lite's; a message composed from rows already read, no value computed)   // 1100 -> 1170 (2026-11-03, the user's ruling "no sort can be multiset compare" restored: where the actual side is not SORTED the equality may be a multiset again -- the incidental flat-cells row-cohesion fallback and its byte channel's two-sided sort, the grid pair under the order view, the JSON root multiset, the rendered-text arm (rendered, planRendered, renderedOf); the cell pool and the [x] root unwrap stay deleted; nothing evaluated)   // 1189 -> 1100 (2026-11-03, the user's ruling: never more lenient than upstream -- the multiset, rendered-text, cell-pool, unordered-JSON and stamped-kind paths deleted)   // 1184 -> 1189 (2026-11-03, the walker-deletion program): the dispatch over a side read as rows OR its error -- assertError's judgment takes the error as its answer, every other judgment's failure (the user's "why are we special casing assertError"); the walk's arm and its silent verdict go with the walk; nothing evaluated   // 1168 -> 1184 (2026-11-02, the test-is-the-product plan's M10c item 9): planCellPool (the pool's two asks, judged as a cell multiset where a side is planned as a grid: a planning fact read with nothing sent) and cellPoolOf (the walk's judgment at the step); the walk's cellPool now runs the plan; nothing evaluated   // 1132 -> 1168 (2026-11-02, the test-is-the-product plan's M10c item 5): planAllRows, allRowsOf (the walk's quantified judgment, planned), unrolledOf (each element's planned assert judged over its slice, as the walk adjudicates them); the judgments the walk made, at the step   // 1128 -> 1132 (2026-11-02, the test-is-the-product plan's M10c item 2): the gridPair arm of the one dispatch, the grid owner as before; nothing evaluated   // 1127 -> 1128 (2026-11-01, the test-is-the-product plan's M10b): the EngineText arm of the one dispatch; nothing evaluated   // 1066 -> 1127 (2026-11-01, the test-is-the-product plan's M8a): the host judgment as DATA -- each planX builds a HostJudgment record (the comparison's name and the facts read at planning: the side facts, the key trees, the byte gates, the flat facts, the order views) and ONE static dispatch (judge) switches on it; each xOf takes the record and the rows and nothing else. The growth is the dispatch and the records' unpacking; the comparisons are the same ones (structuredSide moved in from AssertVerdicts); no judgment moved into Java   // 956 -> 1066 (2026-11-01, the test-is-the-product plan's M6): every single-fetch arm split into a PLAN half (planX: the sides it asks for and its judgment, HostSides.Check) and the walk's run form (X = run/judged of planX, both halves back to back), so the program road places the sides as a verdict step and judges at that step; the same comparisons, not one more -- the growth is the second entry per arm, which goes with the walk's run forms at M10   // 817 -> 956 (2026-10-30, the seam program's step after S2f): the quantified assert's row form, and a zip's arms read as sides of one group and paired by position (zip's own rule, the pairing the unroll did; it replaces the unroll's database fetch and the compiler's literal re-spelling, both deleted) -- the zip's rows read ONCE and each judged as the element arm judges it (PureAsserts, the same decision and message), the predicate vector for assert/assertFalse; the host fetches no zip arm into Java any more (sideCells deleted)   // 804 -> 817 (2026-10-30, the seam program's S2f): the arms name their sides up front and take them back from the runner by position (the three ask helpers and the group fetch); no judgment moved into Java   // 802 -> 806 (2026-09-22, forAll/zip relational: quantifiedVector returns null: the host judge fetches and unrolls by design)
            // JudgmentFacts PINNED 2026-11-23 (the final audit of c758fe95, its M4): the typed pairs' planning moved here
            // from DatabaseJudge during item 3 (S4-S9), and no pin held it; pinned at its measured count, shrink-only
            // from here like its neighbours. Its growth over item 3 (177 -> 356 stripped lines, 225 -> 512 raw) is the
            // typed pairs' facts that the sentence SQL's deletion needed; accepted by the user 2026-11-23 ("Accept ...
            // judgement growth"). 356 -> 355 (2026-11-23, a shrink, the narrow review of f9e74256: the mixed-days
            // refusal reads a side through VariantEquality.dateKinds)
            // 355 -> 237 (2026-11-27, a shrink, the "one equality" item, the edition program's step 6: how two sides
            // compare -- the pair's kinds and its form, a date side's kind, the refusals only identity decides -- is the
            // product's equality's, lowering.SideEqualities.pair, moved as it stood; the judge's view of a pair keeps
            // its record family and its literal-channel gate)
            Map.entry("test-runner/src/main/java/com/legend/testplan/JudgmentFacts.java", 193),   // 240 -> 193 (2026-11-29, the one-equality plan's phase 0, a shrink: the members no caller reads went (the old per-kind facts the bound comparison replaced)); 237 -> 240 (2026-11-28, step 6B slices 5+6: an assert of plain values, of a side that holds nothing, and assertContains are the product's own comparison over sides bound once -- the new path stands BESIDE the judge's old member until the kinds it does not take yet (class instances, tables, mixed lists, values typed at run time: part 2) move too, and the old member is deleted then; a growth the user was told of the same day)
            // VerdictSql FROZEN 2026-11-23 (item 3's landing; the design review's condition (b), posted to the user): the
            // database judge's own comparison layer, beside the product's ==, gains no judge-only typed member until the
            // "one equality" item replaces it with the product's own lowering; pinned at its measured count, shrink-only
            // 2286 -> 2263 (2026-11-26, a shrink, the "one equality" item's first slice, the edition program's step 6:
            // assertSize is the Pure condition it means, size(c) == n, lowered by the product over its sides' bound
            // values -- typedOverValues writes no comparison of its own; the judge's own counts of a side's rows and of
            // a graph's root objects left: typedSize, typedSizeOfGraph, counted, countRows, gridCountRows)
            // 2263 -> 1119 (2026-11-27, a shrink, the "one equality" item itself, the edition program's step 6: the
            // judge's own comparison layer LEFT -- its typed members that compare two sides (values, lists and maps,
            // tagged values, instances, membership, the subset fold, a quantified equality, two tables) and their
            // helpers are the product's equality over two sides computed once, lowering.SideEqualities, moved as they
            // stood; what stays here is each member's verdict under the assert's polarity and the failure's record)
            // 2026-11-29 (a shrink, both): the checker's own subset fold deleted -- VerdictSql 1,051 -> 1,047,
            // DatabaseJudge 932 -> 907; assert(need->forAll(n | have->contains(n))) is the product's condition.
            Map.entry("test-runner/src/main/java/com/legend/testplan/VerdictSql.java", 858),   // 823 -> 858 (2026-11-30, step 9's S10, a MOVE counted where it landed: SideEqualities.perElement and fieldOf, the verdict statement's one reader's, came with it from the lowering; the lowering's import-free names qualified); 913 -> 823 (2026-11-30, a shrink: the checker's own canon-row readers had no caller once every assert was the product's condition, deleted); 917 -> 913 (2026-11-29, assertError, a shrink: the raised message, line and column are matched by the product's ==, the judge's own = of each went); 995 -> 917 (2026-11-29, assertTdsEquivalent, a shrink: each pair of cells is the product's condition for its column -- the judge's own arithmetic over cells cast to a Float, its reading of a date's text and its one-row-per-cell form of a table went); 1008 -> 995 (2026-11-29, the tolerance and the table asserts, a shrink: assertEqWithinTolerance is the product's typed condition and the judge's own subtraction and ordering went; two tables take the product's one entry); 1047 -> 1008 (2026-11-29, every assert's verdict from the product, a shrink: the emptiness asserts read the product's isEmpty -- the checker's count of a graph's root objects and its three emptiness members went); 1107 -> 1051 (2026-11-29, the one-equality plan's phase 2, a shrink: a side's flags that were always false and the members nothing called went); 1120 -> 1107 (2026-11-29, the one-equality plan's phase 0, a shrink: the members no caller reads went); 1119 -> 1120 (2026-11-28, step 6B slices 5+6: an assert of plain values, of a side that holds nothing, and assertContains are the product's own comparison over sides bound once -- the new path stands BESIDE the judge's old member until the kinds it does not take yet (class instances, tables, mixed lists, values typed at run time: part 2) move too, and the old member is deleted then; a growth the user was told of the same day)
            Map.entry("test-runner/src/main/java/com/legend/testplan/DatabaseJudge.java", 892),   // 896 -> 892 (2026-11-30, a shrink: the edition program's step 8 merged onto PR #141 -- its rendered-text arm, deleted at step 8's own base, measured on the merged tree); 900 -> 896 (2026-11-30, a shrink: SideRows.rows, a side's canon rows, had no caller); 902 -> 900 (2026-11-29, assertTdsEquivalent, a shrink: the tables' kinds and grid sides are read where the verdict is planned); 905 -> 902 (2026-11-29, the tolerance and the table asserts, a shrink: the judge's choice of a number type for the tolerance and its own grid side went); 907 -> 905 (2026-11-29, every assert's verdict from the product, a shrink: the emptiness assert's three members are one call, and the two-sided and JSON asserts share one lowering of the product's condition); 946 -> 930 (2026-11-29, phase 2: whether two plain types can ever be the same is the type-checker's answer, the checker's own reading of it deleted); 965 -> 946 (2026-11-29, the plan's phase 2, a shrink toward the 911 the temporary ceiling was raised from: the toCSV flag no caller set went); 911 -> 965 (2026-11-29, the one-equality plan's phase 0, A TEMPORARY CEILING at the measured count, the user: \"Pins are okay\". Of the 54, 45 were there before the phase -- the count was 956 at 3e65aee3e, this pin out of date since the clean equality's port -- and the phase adds 9 (the audit of the phase, M3) -- the failure record names its family by the plans it was given (a tagged side's record is the canonical one), two plain kinds of different types are apart with no statement, and two documents take the document family; the checker's own decisions about a pair are phase 2's deletion, and the final number goes back to the user at the end of phase 3); 907 -> 911 (2026-11-29, the clean equality, PUT TO THE USER in the record's "what moves at landing" list: a membership the host answers by the product's own comparison (HostJudge.containsGap) the database answers the same way, so the two judges agree on the verdict and on its record; every other decline is as it was); 827 -> 907 (2026-11-28, step 6B slices 5+6: an assert of plain values, of a side that holds nothing, and assertContains are the product's own comparison over sides bound once -- the new path stands BESIDE the judge's old member until the kinds it does not take yet (class instances, tables, mixed lists, values typed at run time: part 2) move too, and the old member is deleted then; a growth the user was told of the same day) || 828 -> 827 (2026-11-26, a shrink, the audit of the next batch, N2: the size arm's unused variable deleted); 838 -> 828 (2026-11-26, a shrink, the edition program's step 6, first slice: the size arm plans the product's size(c) and the product's == over the two bound values, a graph side's too; the graph size arm, SideRows.countRows and the no-polarity overload left); 843 -> 838 (2026-11-23, a shrink, the final audit of c758fe95: the cross-kind gate's planned sentence deleted, two primitives of different kinds the typed pair's; the Variant membership gate one line); 844 -> 843 (2026-11-23, a shrink under the standing word for cleanups, the audit of 581a93cb and 386db8fe: register S401 read by one helper, VariantEquality, through JudgmentFacts -- a Variant membership's gate one line, a Variant against values of other types past the kind gate to the typed pair); 840 -> 844 (2026-11-23, the user's word of 2026-11-23, "Yes approved, bump them", on the audit of c2217801's fixes: a Variant membership refused by name, never compared as its text); 811 -> 840 (2026-11-22, item 3's S4, the audit of 946d16f2, raised by the user's word of 2026-11-22 ("Java growth in product is okay but has to be managed carefully and thoughtfully with real reasons", then "Let's wrap up item 3" on the case-by-case table): routes to typed members that compute nothing -- mixed-list contains and emptiness, a wider table against a list, a declared-precision Decimal in a tolerance, a literal JSON actual's keys sorted; each passed at the audit's base and the host passes it, or a wrong verdict fixed; H2's built-instance route dropped by the same review); 912 -> 811 (2026-11-22, item 3's S4 step 4, a shrink under the user's standing word for cleanups: the database judge's sentence rows deleted, every assert a typed row or a refusal by name); 914 -> 912 (2026-11-22, item 3's S4, a shrink under the user's standing word for cleanups: an equality pair's typed member chosen by the pair's own form, JudgmentFacts.TypedPair.row -- values, dates, empty-only, tagged; the planning moved to JudgmentFacts, which no pin holds); 915 -> 914 (2026-11-22, item 3's S4, a shrink under the user's standing word for cleanups: assertInstanceOf decided by the value's static type a typed member, its written sentence gone); 916 -> 915 (2026-11-22, item 3's S4, the table slice's audit, a shrink under the user's standing word for cleanups: assertTdsEquivalent reads no Float flags, each grid's cells by its own kinds; a grid whose plan names no cells refused by name); 928 -> 916 (2026-11-22, item 3's S4 tables, a shrink under the user's standing word for cleanups: assertTdsEquivalent and the grid pair typed members, VerdictSql.typedTdsEquivalent and typedGridPair -- the columns-differ sentence of the database judge's own gone, the two grids' schemas one rule, AssertVerdicts.gridSchemasDiffer; the dates audit's dead DateTime-precision branch); 930 -> 928 (2026-11-22, item 3's S4, a shrink under the user's standing word for cleanups: an equality pair's typed kinds one planning fact, JudgmentFacts.typedPair -- dates by kind and instant, register S399); 931 -> 930 (2026-11-22, the same round: a literal whose written form a round trip may not keep -- a date, a Decimal -- named once, JudgmentFacts.writtenForm); 937 -> 931 (2026-11-22, item 3's S4, a shrink under the user's standing word for cleanups: which kinds the database judge types is one rule, SideEqualities.typedClass -- Decimals of every precision, enumerations, and two number kinds the same only where both are empty (S127) -- typedKind deleted); 955 -> 937 (2026-11-22, item 3's S4 phase 2, a shrink under the user's standing word for cleanups: the rendered-text family compared as the String it is by the typed equality (Q-A), its text-row helper and the rendered-strings flag deleted); 887 -> 955 (2026-11-22, item 3's S4 step 2, INTERIM under the same word of the user's: the tolerance, per-element, quantified vector and subset families' typed planning beside their seven-column arms; S4's deletions bring it below 799); 842 -> 887 (2026-11-22, item 3's S4 step 2, INTERIM under the same word of the user's: the condition, size, empty and contains families' typed planning beside their seven-column arms; S4's deletions bring it below 799); 799 -> 842 (2026-11-22, item 3's S4 step 2, INTERIM, raised by the user's word that day ("Yes", then "I approve raising the ledger ceiling"): runTyped and typedKind, the typed members' planning, beside the seven-column arms they replace family by family; S4's deletions bring it below 799, the final number in the PR's pins table); 808 -> 799 (2026-11-21, item 3, a shrink under the user's standing word for cleanups: the database judge's legend-pure message default out (S0) -- the style passed to every message, the two written() helpers one -- and its words no two-form kind (S3)); 852 -> 808 (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): legend-pure's comparison rules left the database judge -- the cross-kind numbers, the verdict numbers, the date literal's text and the compatibility message branches (instances, Decimals, raw strings) deleted; lite's rules read directly); 851 -> 852 (2026-11-18, PR #118 fix round: N2's added lines wrapped honestly instead of joined to hold the pin; raised by the user's word); ratified by the user 2026-11-18 (PR #118); 853 -> 851 (2026-11-18, census J29, E-Java: the database judge's words the style's VerdictWords, lite's or the edge's; the withLite helper inlined); 857 -> 853 (2026-11-17, census C1: a date literal's message text asked of the style, DateLiteralTexts -- lite's override and legend-pure's spelling gone from here); 862 -> 857 (2026-11-17, census C1 2b/2c: the cross-kind numbers rule asked of the style's CrossKindNumbers form, the compiled-pure text rule moved to the edge's CompiledPureNumbers); 859 -> 862 (2026-11-17, the merge of d-stage 3034c6bc9 into the isolated-BOTH stack: B8's Styled seam's ruled +2 (791 -> 793) on top of isolated BOTH's, and one line of the merged written() signature that carries both the lite flag and the style; the orchestrator's approval asked that day); 791 -> 859 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). 790 -> 791 (2026-11-16, W8 of docs/records/d-plan-2026-11-16.md: a date literal's message text through the judges' explicit printer, Verdicts.pureText -- its import, one line -- where PureDateLiteral.toString wrote it until then; nothing evaluated) || 819 -> 790 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the package split: the database judge's verdict over a row left for testexec/DatabaseVerdicts (38), pinned below) || 818 -> 819 (2026-11-08, the slice 3 follow-up audit: a verdict row's UNJUDGED column is counted at the row's turn, in verdictOf -- the run's census, which the move off planning had left uncounted; nothing evaluated) || 819 -> 818 (2026-11-08, the slice 3 invariant audit's fixes: an UNJUDGED shape is counted at the root's turn (RootLoops), not when the arm plans it; nothing evaluated) || 818 -> 819 (2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): the kind class the test plan's (one import); nothing evaluated) || 815 -> 818 (2026-11-07, register S144, the user's ruling: the JSON golden read once as the judging rules read JSON -- JudgeJson -- and a golden they refuse fails in the host judge's words; nothing evaluated) || 819 -> 815 (2026-11-07, I2: the walk's leftovers deleted -- measured unreached on every lane by print-only probes, then cut: the eager frame run, the statement executor and its effect sends, the host arm judged in place, the no-batch verdicts; nothing evaluated) || 828 -> 819 (2026-11-06, the user: "Remove fallback": holdsNow deleted -- a rendered text sent alone and its rows sent after a failure; the two are one verdict row in the batch, refused by name outside one) // 825 -> 828 (2026-11-05, the user's ruling S139: lite compares a Decimal by value -- each equality side, and the per-element form, told whether its Decimal canon drops its scale, VerdictSql.decimalByValue, three argument lines; nothing evaluated) || 824 -> 825 (2026-11-05, the user's ruling S15/S132 built: clean mode compares a Float exactly, the 2-ULP tolerance compatibility mode's alone -- the equality verdict told the rules' JudgingRules.floatTolerance, one argument line; nothing evaluated) || 823 -> 824 (2026-11-05, the exact-comparison report (the user's ruling S15/S132, 2026-11-05: clean mode compares Floats exactly, measured first): a print under -Dlegend.diagnostics=judge-declines where the 2-ULP tolerance, not equality, decided a verdict; a measurement, nothing evaluated) || 821 -> 823 (2026-11-05, the strict database judge's measurement: a verdict statement sent after the plan's rows are read named under -Dlegend.diagnostics=judge-declines -- holdsNow and runVerdict with no batch; a measurement, nothing evaluated) || 818 -> 821 (2026-11-05, the user's clean-ups: a date literal's message text spelled at planning as a constant -- the SQL string-length rule deleted; nothing evaluated) || 809 -> 818 (2026-11-05, the assert bar: a list of a generic class's instances -- pairs -- written per element from their structs (VerdictSql.Message.instances), the side's plan read for its struct type at planning; nothing evaluated) || 803 -> 809 (2026-11-05, the assert bar: one instance of a generic class -- a Pair -- written for the failure message from its struct's fields (VerdictSql.genericInstanceRepr), the planned objects' own representation for every other; nothing evaluated) || 795 -> 803 (2026-11-04, the assert bar: plannedMessage -- a caller's message planned with the session its row reads, so the batch sends it at the failing root's place alone; a generic class's instance written by its raw class; nothing evaluated) || 775 -> 795 (2026-11-04, the assert bar: each side's elements WRITTEN in the failure message as upstream writes them -- VerdictSql.Message from the side's canon kind, the emptiness and membership verdicts over written rows (toRepresentation, Pure's sort for assertSameElements, a List's %s for assertEmpty); the comparison the canons'; nothing evaluated) || 751 -> 775 (2026-11-04, the asserts-as-plan-nodes program, step 5: a quantified equality element by element -- the database arm plans the operand pairs as a side and VerdictSql.perElement composes the verdict; an assertEquals no longer reads SQL equal over a predicate vector; nothing evaluated) || 726 -> 751 (2026-11-04, register S127 ruled by the user: two single numbers of different known kinds decided false at planning, the rows read for the message (crossNumberKinds, fineNumber); in backwards-compatibility mode an Integer and a Decimal compared by the canon's text as compiled legend-pure compares them; nothing evaluated) || 725 -> 726 (2026-11-04, the asserts-as-plan-nodes program: the vector form's assert fails with the call's literal message, AssertConditions.assertMessage, not the default; nothing evaluated) || 719 -> 725 (2026-11-04, the asserts-as-plan-nodes program: a single Decimal side's message text carries its D as upstream's %r writes it -- VerdictSql.messageWithDecimals over the row's expected and actual texts, the comparison the row's own; nothing evaluated) || 703 -> 719 (2026-11-04, the asserts-as-plan-nodes program, step 2: a caller's failure message carried to the verdict row (failureMessage: a folded literal or the row the database computes; runVerdict's one hook); nothing evaluated) || 684 -> 703 (2026-11-04, the core program: an equality over two class sides spells its failure message as the host judge prints instances -- instancesMessage, classOf, the re-spelled plans joined into the row (VerdictSql.instancesRepr, messageAsInstances); nothing evaluated) || 679 -> 684 (2026-11-04, the core program: a quantified equality over a literal source declines the vector form, each element judged as itself with upstream's own message; nothing evaluated) || 672 -> 679 (2026-11-04, the core program: textRow, a rendered text planned as the host judge plans it, a plain value with no canon wrap, for the verdict row; nothing evaluated) || 664 -> 672 (2026-11-04, the core program: holdsNow, a generic verdict run with no batch open and its holds column read, where a ruled fallback decides its failure; nothing evaluated) || 655 -> 664 (2026-11-04: the grid-pair rule scoped to the grid pair family -- databaseVerdict's gridPairArm overload; a flat cells compare that reaches two grids compares their cells alone, the corpus's validation tests; no value computed) || 643 -> 655 (2026-11-04, the core parity program: a grid pair whose schemas differ planned by the database judge -- names or widths decide false at planning (VerdictSql.decidedFalse), kinds that differ spelled in the expected's; no value computed) || 639 -> 643 (2026-11-04, the core parity program: assertEq over two keyless instances planned by the database judge -- the static gate admits the pair (AssertVerdicts.keylessInstances), the verdict the identity canon the database compares; the host's distinct-instances failure in upstream's %r words; no value computed) || 616 -> 639 (2026-11-03, the core parity program: core's tests under the database judge alone write the host's words -- an assert's own message ("Assert failed", the quantified assert's), assertInstanceOf decided by the value's static type with upstream's 'expected %r to be an instance of %s, actual: %s' over the value's row, each composed into the statement the database runs (VerdictSql); nothing evaluated) || 612 -> 616 (2026-11-03, round 18: two single Strings compared by their raw text print as upstream's %r prints a String -- the message framed by VerdictSql.messageAsStrings, a statement the database writes; nothing evaluated) || 602 -> 612 (2026-11-03, the database judge on par with the host, round 17: the rendered-text family's message the two Strings upstream prints -- databaseVerdict's overload carrying the flag and its three statements framed by VerdictSql.messageAsStrings, a statement the database writes; nothing evaluated) || 603 -> 602 (2026-11-03, the database judge on par with the host: a side's decline renders the side first, so the dialect's refusal is the outcome as the host's read raises it -- the two decline arms one; nothing evaluated) || 581 -> 603 (2026-11-03, the corpus's database pass: the unsorted-root JSON multiset (bucket 9) restored under the host's own gate, OrderView INCIDENTAL, so the two judges decide the same documents alike -- the statement the database runs, nothing evaluated) || 576 -> 581 (2026-11-03, the user's ruling "no sort can be multiset compare" restored: the equality and grid-pair arms take the order view again, the rendered arm back (renderedValueVerdict); the cell pool and the JSON root multiset gated by the deleted rootMany sniff stay out; plan wiring, nothing evaluated) || 600 -> 576 (2026-11-03, the user's ruling: never more lenient than upstream -- the multiset, rendered-text, cell-pool, unordered-JSON and stamped-kind paths deleted) || 595 -> 600 (2026-11-02, the test-is-the-product plan's M10c item 2): the gridPair arm -- the SQL grid pair over two planned grids (databaseVerdict's two-grid branch, a statement the database judges); nothing evaluated || 596 -> 595 (2026-11-01, the test-is-the-product plan's M8b): verdictOf reads the row's own holds and message (the polarity and the text composed in the statement by VerdictSql.selfContained), one line less; nothing evaluated || 595 -> 596 (2026-10-30, the step after S2f): the vector arm's signature carries the source, the lambda and the element assert (one line); no evaluation added || 586 -> 595 (2026-09-22, forAll/zip relational: quantifiedVector: the predicate vector planned and judged in the fused statement)
            // 1249 -> 1258 (2026-10-27, the result boundary program's phase 5: Executor.structured moved here, its
            // one caller, when the old executor was deleted; a JSON text read to its structure, nothing evaluated)
            // 1357 -> 1356 (2026-11-29, the one-equality plan's phase 4, a shrink: assertContains and assertNotContains
            // are one arm, both asking the product's membership where a container holds an object)
            // 1356 -> 1348 (2026-11-29, the user's ruling on eq, a shrink: the arms that only passed their arguments on
            // are one expression each; assertEq of an Integer beside a Decimal asks the product's eq)
            Map.entry("test-runner/src/main/java/com/legend/testplan/AssertVerdicts.java", 1270),   // 1280 -> 1270 (2026-11-30, step 9's S10, a shrink: the lineage-tree golden's two branches left for the compatibility door, edge/LineageTreeLines); 1334 -> 1280 (2026-11-30, a shrink: the edition program's step 8 merged onto PR #141 -- the rendered-text judgment deleted from both judges, step 8's A4, measured on the merged tree); 1332 -> 1334 (2026-11-30, a fix, the landing audit's S2: the host checker's assertNotEq applies the eq ruling of 2026-11-29 as its assertEq does -- an Integer beside a Decimal is never eq -- so the two checkers agree); 1342 -> 1332 (2026-11-29, the table asserts, a shrink: two wrappers over the product's "do the two tables' columns differ" went); 1334 -> 1357 (2026-11-29, the clean equality, PUT TO THE USER in the record's "what moves at landing" list: each side judged as what it is under its author's upcast (1->cast(@Any) is the Integer); on the shapes the host does not carry (HostJudge.readerGap, sameElementsGap, containsGap) both judges answer by the product's own comparison); 1335 -> 1334 (2026-11-27, the edition program's step 6: whether two tables' columns differ is one rule, lowering.SideEqualities.columnsDiffer, which the product's == over two tables asks too; the copy here went); 1324 -> 1335 (2026-11-25, B3 step 4's review, M5 and M4: an assertSameElements of two whole tables planned on the grid pair's arm by both judges, a multiset of rows with its columns checked -- it was a pool of loose cells on the host and unjudged by the database judge -- and an assertEquals of two grids in order); 1329 -> 1324 (2026-11-24, B3 step 4: the incidental-order row multiset deleted -- an assertEquals of rows with no defined order refused by the planner, OrderedAsserts, and made assertSameElements at the compatibility door); 1330 -> 1329 (2026-11-23, a shrink under the standing word for cleanups, the audit of 581a93cb and 386db8fe: primitivePair reads register S401 first, so assertIs, assertNotEq and assertIsNot refuse two Variants by name); 1333 -> 1330 (2026-11-23, item 3's S6, a shrink under the user's standing word for cleanups: defaultConditionMessage, dead since S4, deleted); 1339 -> 1333 (2026-11-22, item 3's S4 tables, a shrink under the user's standing word for cleanups: the grids' schemas differ by one rule over two relation types, gridSchemasDiffer, the database judge's typed grid pair reading it); 1372 -> 1339 (2026-11-22, item 3's S4 phase 2, a shrink under the user's standing word for cleanups: the rendered-text road the generic equality's: its golden reader, the raw-grid branch and textFirst deleted); 1374 -> 1372 (2026-11-22, item 3's S4, the step 3 audit's LOW 4, a shrink under the user's standing word for cleanups: an unrolled element's scope a try-with-resources, its own error standing over the scope's refusal); 1363 -> 1374 (2026-11-21, the BE audit of D, findings 1 and 4, stage B's BE: a refusal drops its verdict root and leaves as itself, plannedOrDropped; a caller's message whose planning raised a refusal refuses the body -- raised for the user's word in the BE PR); 1394 -> 1363 (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the database arm's engine-text entries and the gate's appeal flags deleted); 1465 -> 1394 (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the rendered-text rule's fallback (renderedRows, the golden brought to rows) deleted with the RenderedTextRule kind and the golden's null word); 1464 -> 1465 (2026-11-18, PR #118 fix round: N2's added lines wrapped honestly instead of joined to hold the pin; raised by the user's word);   // 1530 -> 1464 (2026-11-18, the edge audit's J40, E-Java: the referee's gates (ReplayGates, replayFacts, the sort-key walk) moved to the edge's ReplayGates); 1531 -> 1530 (2026-11-18, D's train 14: the union of three shrinks from 1556, J39's -3, J41's -22 and J29's -1; 1556 -> 1555 (2026-11-18, census J29, E-Java: a decided pair's and a condition's words asked of the style's VerdictWords); 1558 -> 1556 (2026-11-17, census C3: the engine-text gate a switch over the hook's TextsHeld answer, the texts the edge's own record; nothing evaluated)  // 1520 -> 1558 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). 1529 -> 1520 (2026-11-16, W9's judge half S2c, E-Java: the engine-text arm's routing is the facet's own (EngineTestText.armFor) and its arm the edge's; back at S2b's starting count, the orchestrator's condition met)   // 1520 -> 1529 (2026-11-16, W9's judge half S2b, E-Java: engineTextArm, the engine-text arm reached through the plan style's facet -- the shape claimed, then the edge's answer or the product's refusal by name; routing, nothing evaluated; TRANSITIONAL, the orchestrator's condition: S2c returns this below 1520)   // 1527 -> 1520 (2026-11-16, PR1: DE5 group 2, 14f221a17a, gated the dual-golden root whose text arm declined as the assertEquals it plans as, +7 lines of planning dispatch that compute nothing; three methods no caller reached deleted -- databaseMode, containsTreeMarker, concat -- -14)   // 1528 -> 1527 (2026-11-15, PR1: DE5 group 1, a76b1e3a53, gated a nested quantified element by the quantified rule, +2 lines of planning dispatch that compute nothing; the element loop's two early returns merged into one condition, the same decisions, -3)   // 1536 -> 1528 (2026-11-11, B2d.2 of the total-wall program: the generator's assertSqlEquals root arm deleted with the TDG appeal; nothing evaluated)   // 1789 -> 1536 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the package split: the verdicts' run halves left for testexec/AssertRuns (208) and AssertErrorRuns (70), pinned below; planning keeps the classification and the plans)   // 1791 -> 1789 (2026-11-08, the slice 3 invariant audit's fixes: the database judge's planning counts no verdict outcome -- the census's enter and a wall's raise at planning deleted, the root loop counting them at the root's turn from the plan's data; nothing evaluated)   // 1802 -> 1791 (2026-11-08, the slice 2 audit: HostAssert's enter() and its two judge(...) deleted, nothing called them -- the run judges from the verdict's own facts)   // 1799 -> 1802 (2026-11-08, the plan-as-data design's step 4b (docs/PLAN_AS_DATA_2026_11_07.md 2.3): the three step seams take the plan's host facts -- the assert, its judgment, its sides' shapes -- off the verdict, where they read the planner's assert; signatures, nothing evaluated)   // 1784 -> 1799 (2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): an assert's facts and parts as the plan's data (assertionOf, part) and their census and judgment at the step (enter, judge), HostAssert's own delegating; nothing evaluated)   // 1782 -> 1784 (2026-11-08, the plan-as-data design's step 2 (docs/PLAN_AS_DATA_2026_11_07.md 2.4): failures as data -- a planning failure recorded as data with its site (Failures.of), raised from it at its turn; nothing evaluated)   // 1815 -> 1782 (2026-11-07, the P1 milestone audit's 4: the keyless-constructor scan the byte channel's gate read deleted; nothing evaluated)   // 1847 -> 1815 (2026-11-07, P1: the host judge's byte channel deleted -- a canon rider built and declined at run since the plan path's step 6, 2026-10-18, the dual verdict it fed, its canon framing, its census and the grid canons it read; nothing evaluated, nothing judged differently)   // 1884 -> 1847 (2026-11-07, I2: the walk's leftovers deleted -- measured unreached on every lane by print-only probes, then cut: the eager frame run, the statement executor and its effect sends, the host arm judged in place, the no-batch verdicts; nothing evaluated)   // 1960 -> 1884 (2026-11-06, the walk's orphans: tryAdjudicate, the walk's statement-root entry, with batched and flush)   // 1956 -> 1960 (2026-11-06, the walk deletion: a rendered RAW grid -- executeInDb's late-bound rows, its text a keyed statement -- planned by the database arm as a static grid is, renderedStatic's rawGrid; a type read, nothing evaluated)   // 1938 -> 1956 (2026-11-06, the walk deletion's step 3: engineTextDecidedEqual -- an engine-text assert whose two texts are constants and equal never appeals, so a system-routed body admits it -- and the unplanned census named by test under judge-declines; planning and measurement, nothing evaluated)   // 1934 -> 1938 (2026-11-05, the deep audit: two grids whose schemas differ fail by name under the database judge instead of reaching the host grid owner; nothing evaluated)   // 1906 -> 1934 (2026-11-05, the user's ruling S135, assertError -- the host catches, the database judges: judgedRowAtItsStep, the database's own verdict row for an assertError judged at its step and counted and reported as judgedAtItsStep counts a host verdict; the comparison is the statement's, VerdictSql.assertError; nothing evaluated)   // 1900 -> 1906 (2026-11-05, the user's ruling "after a verdict the harness may only explain": textFirst's clean-mode branch -- under the LITE rules a rendered text is one string comparison the database computes (runVerdict over the text row), the ruled row comparison compatibility mode's alone; nothing evaluated)   // 1897 -> 1900 (2026-11-05, the user's clean-ups: the message reader through the step judges; signatures, nothing evaluated)   // 1891 -> 1897 (2026-11-04, the assert bar: a caller's message that reads handed to the batch, read only where the assert fails -- VerdictBatch.message; plan wiring, nothing evaluated)   // 1864 -> 1891 (2026-11-04, the assert bar: a caller's message that reads planned as a side, its planning failure the assert's failure text under the database judge; assertIs over two primitives judged as assertEq (compiled pure's Is native: left == right); assertError over a failing assert, the literal-indexed element's static type; plan wiring, nothing evaluated)   // 1842 -> 1864 (2026-11-04, the asserts-as-plan-nodes program, step 5: a quantified equality element by element -- perElementPairs and the per-element route in planQuantified and the walk's unrolled; the row reader steps aside on a computed argument; plan wiring, nothing evaluated)   // 1841 -> 1842 (2026-11-04, the explicit rule: the rules each verdict is judged by are its plan step's, ExecutionPlan.JudgingRules, handed to the judge -- the host assert is judged under the rules its step names; the Compat wrapper deleted; nothing evaluated)   // 1840 -> 1841 (2026-11-04, the asserts-as-plan-nodes program: the planned vector form's message is the call's literal one, AssertConditions.assertMessage; nothing evaluated)   // 1837 -> 1840 (2026-11-04, the corpus regression of the asserts-as-plan-nodes batch, bisected: the judgment's wrappers (Compat, Messaged) hid its type, so gateOf, holdsEngineText, deferredTextOrigin, oneTextOrigin and the routed census ask HostJudgment.core; staticTypeName's narrowing to a construction (aaa8badb) reverted -- it lost two PCT tests and closed no gap; plan wiring, nothing evaluated)   // 1836 -> 1837 (2026-11-04, backwards-compatibility mode: a compat run's judgment wrapped at planning; plan wiring)   // 1826 -> 1836 (2026-11-04, the asserts-as-plan-nodes program, step 2: an assert call split into its base overload and its message at the two entries (planHost, adjudicate); plan wiring, nothing evaluated)   // 1820 -> 1826 (2026-11-04, the core program: -Dlegend.diagnostics=judge-declines prints the database planner's refusals -- the gate's and the arm's -- with the running test; measurement, nothing evaluated)   // 1791 -> 1820 (2026-11-04, the core program: the rendered-text asserts generic first -- textFirst (the two strings compared, the database computing the render) and the ruled row comparison split out as its fallback (renderedRows); nothing evaluated)   // 1778 -> 1791 (2026-11-04, the core program: the database gate's ENGINE_TEXT_READ and planDatabase running the arm under the database judge's text collector; nothing evaluated)   // 1777 -> 1778 (2026-11-04, the core parity program: a grid pair whose schemas differ planned by the database judge -- names or widths decide false at planning (VerdictSql.decidedFalse), kinds that differ spelled in the expected's; no value computed)   // 1769 -> 1777 (2026-11-04, the core parity program: assertEq over two keyless instances planned by the database judge -- the static gate admits the pair (AssertVerdicts.keylessInstances), the verdict the identity canon the database compares; the host's distinct-instances failure in upstream's %r words; no value computed)   // 1766 -> 1769 (2026-11-04, the core program: the quantified assertEquals / assertEqWithinTolerance over rows planned for the program road -- HostJudgment.Rows, its arguments and the zip's pairing read at planning as data, judged row by row by PureAsserts as the walk judged them; the walk's copy deleted, it runs the planned check in place; no value computed)   // 1566 -> 1766 (2026-11-03, the user's ruling "no sort can be multiset compare" restored: the order view read at the equality and grid-pair arms, the rendered-text arm whole (renderedArm, renderedPlan, renderedValueVerdict, renderForm, firstTextDiff, renderedStatic) at the walk, the planner and the database gate; bareSortOverCells, serializedRootMany and planIsEnvelope stay deleted; nothing evaluated)   // 1871 -> 1566 (2026-11-03, the user's ruling: never more lenient than upstream -- the multiset, rendered-text, cell-pool, unordered-JSON and stamped-kind paths deleted)   // 1885 -> 1871 (2026-11-03, the walker-deletion program): sideRefused deleted -- a side the runner could not read is judged by the step's one path (judgedAtItsStep over a side that raises its error)   // 1824 -> 1885 (2026-11-02, the walker-deletion program: the agreement judge on the program road -- heldAtItsStep holds the host half's verdict over the sides the runner read, agreedAtItsStep reports the verdict of record the agreement rule decides, each counted and reported as tryAdjudicate counts the walk's agreement arm; HostHeld, the held verdict as data; nothing evaluated)   // 1819 -> 1824 (2026-11-02, the unplanned-assert census: a refusal label written only where the statement reaches a verdict -- the walk asks the host planner about every statement root, and a println is no refused assert; a measurement)   // 1815 -> 1819 (2026-11-02, M10c item 9): planArm plans the cell pool where it refused it; nothing evaluated   // 1795 -> 1815 (2026-11-02, the M10c item 8 audit's folds: the database gate refuses an engine text read at the step by name -- the batch row composes the equality at planning, so the side would be read then -- and oneTextOrigin refuses an unroll whose parts carry two statement origins; the if-root census label narrowed; nothing evaluated)   // 1794 -> 1795 (2026-11-02, M10c item 8's census: a root that is no call named for the census, the equals arm's decline named on a final decline alone; a measurement)   // 1777 -> 1794 (2026-11-02, the test-is-the-product plan's M10c item 8): deferredTextOrigin reads the origin the arm marked for a deferred text off the judgment, and the walk's run fetches such a check under it as the program road's step is sent; nothing evaluated   // 1775 -> 1777 (2026-11-02, the test-is-the-product plan's M10c): the not-a-constant census row names the side the arm would evaluate beside the assert's shape (SqlTextVerdicts.why); a measurement, nothing evaluated   // 1737 -> 1775 (2026-11-02, the test-is-the-product plan's M10c): the unplanned-assert census -- Census.unplannedAssert at each of the host planner's declines and shapeOf, an assert's callee and argument types as a label the lanes histogram; a measurement, nothing evaluated) ; 1556 -> 1534 (2026-11-18, J41: the database gate a record, its two engine-text constants and their mapping gone -- the edge's arm answers its own gate, EngineTestText.gate); 1558 -> 1556 (2026-11-17, census C3: the engine-text gate a switch over the hook's TextsHeld answer, the texts the edge's own record; nothing evaluated)  // 1520 -> 1558 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). 1529 -> 1520 (2026-11-16, W9's judge half S2c, E-Java: the engine-text arm's routing is the facet's own (EngineTestText.armFor) and its arm the edge's; back at S2b's starting count, the orchestrator's condition met)   // 1520 -> 1529 (2026-11-16, W9's judge half S2b, E-Java: engineTextArm, the engine-text arm reached through the plan style's facet -- the shape claimed, then the edge's answer or the product's refusal by name; routing, nothing evaluated; TRANSITIONAL, the orchestrator's condition: S2c returns this below 1520)   // 1527 -> 1520 (2026-11-16, PR1: DE5 group 2, 14f221a17a, gated the dual-golden root whose text arm declined as the assertEquals it plans as, +7 lines of planning dispatch that compute nothing; three methods no caller reached deleted -- databaseMode, containsTreeMarker, concat -- -14)   // 1528 -> 1527 (2026-11-15, PR1: DE5 group 1, a76b1e3a53, gated a nested quantified element by the quantified rule, +2 lines of planning dispatch that compute nothing; the element loop's two early returns merged into one condition, the same decisions, -3)   // 1536 -> 1528 (2026-11-11, B2d.2 of the total-wall program: the generator's assertSqlEquals root arm deleted with the TDG appeal; nothing evaluated)   // 1789 -> 1536 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the package split: the verdicts' run halves left for testexec/AssertRuns (208) and AssertErrorRuns (70), pinned below; planning keeps the classification and the plans)   // 1791 -> 1789 (2026-11-08, the slice 3 invariant audit's fixes: the database judge's planning counts no verdict outcome -- the census's enter and a wall's raise at planning deleted, the root loop counting them at the root's turn from the plan's data; nothing evaluated)   // 1802 -> 1791 (2026-11-08, the slice 2 audit: HostAssert's enter() and its two judge(...) deleted, nothing called them -- the run judges from the verdict's own facts)   // 1799 -> 1802 (2026-11-08, the plan-as-data design's step 4b (docs/PLAN_AS_DATA_2026_11_07.md 2.3): the three step seams take the plan's host facts -- the assert, its judgment, its sides' shapes -- off the verdict, where they read the planner's assert; signatures, nothing evaluated)   // 1784 -> 1799 (2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): an assert's facts and parts as the plan's data (assertionOf, part) and their census and judgment at the step (enter, judge), HostAssert's own delegating; nothing evaluated)   // 1782 -> 1784 (2026-11-08, the plan-as-data design's step 2 (docs/PLAN_AS_DATA_2026_11_07.md 2.4): failures as data -- a planning failure recorded as data with its site (Failures.of), raised from it at its turn; nothing evaluated)   // 1815 -> 1782 (2026-11-07, the P1 milestone audit's 4: the keyless-constructor scan the byte channel's gate read deleted; nothing evaluated)   // 1847 -> 1815 (2026-11-07, P1: the host judge's byte channel deleted -- a canon rider built and declined at run since the plan path's step 6, 2026-10-18, the dual verdict it fed, its canon framing, its census and the grid canons it read; nothing evaluated, nothing judged differently)   // 1884 -> 1847 (2026-11-07, I2: the walk's leftovers deleted -- measured unreached on every lane by print-only probes, then cut: the eager frame run, the statement executor and its effect sends, the host arm judged in place, the no-batch verdicts; nothing evaluated)   // 1960 -> 1884 (2026-11-06, the walk's orphans: tryAdjudicate, the walk's statement-root entry, with batched and flush)   // 1956 -> 1960 (2026-11-06, the walk deletion: a rendered RAW grid -- executeInDb's late-bound rows, its text a keyed statement -- planned by the database arm as a static grid is, renderedStatic's rawGrid; a type read, nothing evaluated)   // 1938 -> 1956 (2026-11-06, the walk deletion's step 3: engineTextDecidedEqual -- an engine-text assert whose two texts are constants and equal never appeals, so a system-routed body admits it -- and the unplanned census named by test under judge-declines; planning and measurement, nothing evaluated)   // 1934 -> 1938 (2026-11-05, the deep audit: two grids whose schemas differ fail by name under the database judge instead of reaching the host grid owner; nothing evaluated)   // 1906 -> 1934 (2026-11-05, the user's ruling S135, assertError -- the host catches, the database judges: judgedRowAtItsStep, the database's own verdict row for an assertError judged at its step and counted and reported as judgedAtItsStep counts a host verdict; the comparison is the statement's, VerdictSql.assertError; nothing evaluated)   // 1900 -> 1906 (2026-11-05, the user's ruling "after a verdict the harness may only explain": textFirst's clean-mode branch -- under the LITE rules a rendered text is one string comparison the database computes (runVerdict over the text row), the ruled row comparison compatibility mode's alone; nothing evaluated)   // 1897 -> 1900 (2026-11-05, the user's clean-ups: the message reader through the step judges; signatures, nothing evaluated)   // 1891 -> 1897 (2026-11-04, the assert bar: a caller's message that reads handed to the batch, read only where the assert fails -- VerdictBatch.message; plan wiring, nothing evaluated)   // 1864 -> 1891 (2026-11-04, the assert bar: a caller's message that reads planned as a side, its planning failure the assert's failure text under the database judge; assertIs over two primitives judged as assertEq (compiled pure's Is native: left == right); assertError over a failing assert, the literal-indexed element's static type; plan wiring, nothing evaluated)   // 1842 -> 1864 (2026-11-04, the asserts-as-plan-nodes program, step 5: a quantified equality element by element -- perElementPairs and the per-element route in planQuantified and the walk's unrolled; the row reader steps aside on a computed argument; plan wiring, nothing evaluated)   // 1841 -> 1842 (2026-11-04, the explicit rule: the rules each verdict is judged by are its plan step's, ExecutionPlan.JudgingRules, handed to the judge -- the host assert is judged under the rules its step names; the Compat wrapper deleted; nothing evaluated)   // 1840 -> 1841 (2026-11-04, the asserts-as-plan-nodes program: the planned vector form's message is the call's literal one, AssertConditions.assertMessage; nothing evaluated)   // 1837 -> 1840 (2026-11-04, the corpus regression of the asserts-as-plan-nodes batch, bisected: the judgment's wrappers (Compat, Messaged) hid its type, so gateOf, holdsEngineText, deferredTextOrigin, oneTextOrigin and the routed census ask HostJudgment.core; staticTypeName's narrowing to a construction (aaa8badb) reverted -- it lost two PCT tests and closed no gap; plan wiring, nothing evaluated)   // 1836 -> 1837 (2026-11-04, backwards-compatibility mode: a compat run's judgment wrapped at planning; plan wiring)   // 1826 -> 1836 (2026-11-04, the asserts-as-plan-nodes program, step 2: an assert call split into its base overload and its message at the two entries (planHost, adjudicate); plan wiring, nothing evaluated)   // 1820 -> 1826 (2026-11-04, the core program: -Dlegend.diagnostics=judge-declines prints the database planner's refusals -- the gate's and the arm's -- with the running test; measurement, nothing evaluated)   // 1791 -> 1820 (2026-11-04, the core program: the rendered-text asserts generic first -- textFirst (the two strings compared, the database computing the render) and the ruled row comparison split out as its fallback (renderedRows); nothing evaluated)   // 1778 -> 1791 (2026-11-04, the core program: the database gate's ENGINE_TEXT_READ and planDatabase running the arm under the database judge's text collector; nothing evaluated)   // 1777 -> 1778 (2026-11-04, the core parity program: a grid pair whose schemas differ planned by the database judge -- names or widths decide false at planning (VerdictSql.decidedFalse), kinds that differ spelled in the expected's; no value computed)   // 1769 -> 1777 (2026-11-04, the core parity program: assertEq over two keyless instances planned by the database judge -- the static gate admits the pair (AssertVerdicts.keylessInstances), the verdict the identity canon the database compares; the host's distinct-instances failure in upstream's %r words; no value computed)   // 1766 -> 1769 (2026-11-04, the core program: the quantified assertEquals / assertEqWithinTolerance over rows planned for the program road -- HostJudgment.Rows, its arguments and the zip's pairing read at planning as data, judged row by row by PureAsserts as the walk judged them; the walk's copy deleted, it runs the planned check in place; no value computed)   // 1566 -> 1766 (2026-11-03, the user's ruling "no sort can be multiset compare" restored: the order view read at the equality and grid-pair arms, the rendered-text arm whole (renderedArm, renderedPlan, renderedValueVerdict, renderForm, firstTextDiff, renderedStatic) at the walk, the planner and the database gate; bareSortOverCells, serializedRootMany and planIsEnvelope stay deleted; nothing evaluated)   // 1871 -> 1566 (2026-11-03, the user's ruling: never more lenient than upstream -- the multiset, rendered-text, cell-pool, unordered-JSON and stamped-kind paths deleted)   // 1885 -> 1871 (2026-11-03, the walker-deletion program): sideRefused deleted -- a side the runner could not read is judged by the step's one path (judgedAtItsStep over a side that raises its error)   // 1824 -> 1885 (2026-11-02, the walker-deletion program: the agreement judge on the program road -- heldAtItsStep holds the host half's verdict over the sides the runner read, agreedAtItsStep reports the verdict of record the agreement rule decides, each counted and reported as tryAdjudicate counts the walk's agreement arm; HostHeld, the held verdict as data; nothing evaluated)   // 1819 -> 1824 (2026-11-02, the unplanned-assert census: a refusal label written only where the statement reaches a verdict -- the walk asks the host planner about every statement root, and a println is no refused assert; a measurement)   // 1815 -> 1819 (2026-11-02, M10c item 9): planArm plans the cell pool where it refused it; nothing evaluated   // 1795 -> 1815 (2026-11-02, the M10c item 8 audit's folds: the database gate refuses an engine text read at the step by name -- the batch row composes the equality at planning, so the side would be read then -- and oneTextOrigin refuses an unroll whose parts carry two statement origins; the if-root census label narrowed; nothing evaluated)   // 1794 -> 1795 (2026-11-02, M10c item 8's census: a root that is no call named for the census, the equals arm's decline named on a final decline alone; a measurement)   // 1777 -> 1794 (2026-11-02, the test-is-the-product plan's M10c item 8): deferredTextOrigin reads the origin the arm marked for a deferred text off the judgment, and the walk's run fetches such a check under it as the program road's step is sent; nothing evaluated   // 1775 -> 1777 (2026-11-02, the test-is-the-product plan's M10c): the not-a-constant census row names the side the arm would evaluate beside the assert's shape (SqlTextVerdicts.why); a measurement, nothing evaluated   // 1737 -> 1775 (2026-11-02, the test-is-the-product plan's M10c): the unplanned-assert census -- Census.unplannedAssert at each of the host planner's declines and shapeOf, an assert's callee and argument types as a label the lanes histogram; a measurement, nothing evaluated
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
            Map.entry("core/src/main/java/com/legend/edge/EnginePlans.java", 755),   // 757 -> 755 (2026-11-19, A2's second PR: the adapter LiteSqlText deleted, the plan text taking the edge's dialect, its params call and select-list cuts gone; a guard moving down only, approved by the user 2026-11-19 ~20:45, "Approved to move guards down"); 760 -> 757 (2026-11-19, A2 of the compatibility program, stage A ratified by the user 2026-11-19; a guard moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards down"): legend-engine's SQL text printers deleted, CP-4 -- the engine statement shape and the relational root form left engineSql, and toDDL's drop and create share one table lookup; nothing evaluated); 761 -> 760 (2026-11-18, J40.PlanStyle: the activity SQL a static of the edge, ActivityTexts' edge form, no longer the facet's override); 763 -> 761 (2026-11-18, J40, E-Java: legend-engine's plan-text line for a connection (planText) moved here from ExecutionContext.PlanConnection; the toDDL names read from NativeFn, one declaration); 762 -> 763 (2026-11-18, D's train 15: J31 -2 and F's J40 +3 -- BodyPlanner.pushDownEnums moved to the edge; approved by the user in D's session, "Yes, raise both"); 762 -> 760 (2026-11-18, the audit's J31: the template parameters held in the edge's EngineParams table; nothing evaluated)  // 764 -> 762 (2026-11-17, the edge audit's J19: the EXISTS join a request on the shape, the temporal-root branch one expression; nothing evaluated)  // 763 -> 764 (2026-11-17, Phase 6's B5 merged with d-stage 7058510a: 5b's one line, withFloatLiteralKind on the edge's Lowerer, beside B5's shape; measured on the merged tree)   // 759 -> 760 (2026-11-17, Phase 5b merged with Phase 6: 5b's one line, register S20 built under the orchestrator's GO on design (d) -- the edge's engine SQL lowers a Float literal of the plan environment's kind, passed as data (withFloatLiteralKind); nothing evaluated; the user, 2026-11-17, approved 5b's landing ('Okay'); 5b's own 724 -> 725, lost at the merge's conflict)  // 759 -> 763 (2026-11-17, Phase 6's B5, the orchestrator's ruling: the plan-text natives' dispatch and the unformatted form's strip moved here from the planner's routine table (UpstreamPlans.routineText); a switch over the catalog's routines, nothing evaluated)   // 757 -> 759 (2026-11-17, Phase 6's B5: legend-engine's statement shape, UPSTREAM_SHAPE, the edge's choice of the lowering's LoweringShape where the Lowerer held an engine-text mode; a constant, nothing evaluated)   // 745 -> 757 (2026-11-17, Phase 6's B13 COMPAT half: upstream's test-data timestamp text (the SECONDS format and its STRFTIME) moved here from testdatagen, answered as the UpstreamPlans facet's testDataTimestampText; nothing evaluated) // 744 -> 745 (2026-11-17, Phase 6's B5: legend-engine's execution-trace comment moved here from plan.PlanNode, a constant; nothing evaluated) // 724 -> 744 (2026-11-17, Phase 6's A, the orchestrator's ruling: upstream's test forms moved off PlanStyle onto the UpstreamPlans facet the edge answers -- engineSeedSql, engineSeedSqlFromRecords, generatedTestDataPlan, each a delegation to a printer the edge already held; nothing evaluated) // 712 -> 724 (2026-11-16, W9's planner half: the style's UpstreamPlans facet, five delegating methods replacing the routine table, which the planner keeps as UpstreamPlans.routines; nothing evaluated) // the path planner/ -> edge/ (2026-11-16, W9's planner half: upstream's plan text moved to the edge, nothing evaluated differently; the row follows the file)   // 717 -> 712 (2026-11-14, S310 RULED by the user, DE2 (a): engineTestSql deleted, an execute's activity SQL the style's pick in PlanAllocations; nothing evaluated)   // 707 -> 717 (2026-10-31, the test-is-the-product plan's M2, its census re-run): toSQLString applies its own runtime argument's table renames (the connection's post-processors, read from the model) wherever it is planned -- the product stages it with no frame, and printed the text without them; nothing evaluated   // 663 -> 707 (2026-10-31, the shared preparation): the DDL text generators' text (ddlText, D30's plan-time values) from the body driver's prelude   // 658 -> 663 (2026-10-31, S2g's third step): engineTestSql, the frame planner's road to an activity's engine SQL (only the plan-text classes hold the engine-text dialect)
            // 127 -> 268 (2026-10-31, the shared preparation): the body driver's prelude's framing and its classification of a
            // statement's answer with no plan (prepare), the orchestration handle's type, the effect scan, and the bare plan with
            // no session (bare) -- from the body driver; the answers that run stay there
            Map.entry("core/src/main/java/com/legend/planner/BodyPlanner.java", 316),   // 318 -> 316 (2026-11-26, the edition program's step 3: inlinedSide's two inliner forms are one, UserCallInliner.ofTestBody, which stamps a test body's own code where the door's edition asks); 342 -> 318 (2026-11-18, train 17: two shrinks from 342 measured together, F's J40 census -19 and E-SQL's J40 sql.SqlExpr -5); 342 -> 337 (2026-11-18, J40 sql.SqlExpr: the dynamic pivot text's after-lowering check gone, the edge refusing at lowering); 342 -> 323 (2026-11-18, J40's only-edge-callers census: boundContext's two overloads moved to edge.RuntimeContexts); 346 -> 342 (2026-11-18, J40: pushDownEnums moved to the edge, EnginePlans.pushDownEnums -- its callers the edge's alone); 345 -> 346 (2026-11-17, Phase 5b, register S20 built under the orchestrator's GO on design (d)): a statement's lowerer takes the plan environment's Float literal kind, passed as data (withFloatLiteralKind); nothing evaluated; the user, 2026-11-17, approved 5b's landing ('Okay')   // 343 -> 345 (2026-11-15, phase D's D1.2, register S312: the resolver handed the plan style's text of a graph fetch's key arguments -- one call, two method references; nothing evaluated)   // 341 -> 343 (2026-11-06, I1: the runtime wall's guard at boundContext -- RunScope.planning, a run that would bind a runtime's context refused by name; a guard, nothing evaluated)   // 336 -> 341 (2026-11-01, the test-is-the-product plan's M9c): lowererFor binds the environment's trace-stamp parameters (PlanEnv.stamps) as typed String plan parameters, as the program road binds every stamp it minted (PlanMaker.withStamps); plumbing, nothing evaluated   // 294 -> 336 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated   // 282 -> 294 (2026-11-01, the test-is-the-product plan's M3h, R17 C9): a statement's from() frame's own table renames merged with the environment's, a conflict refused by name; nothing evaluated   // 268 -> 282 (2026-10-31, S2j's first piece): the generator's view SQL (viewSql), from the body driver
            // a frame's chain planned (the seam program's S2g, third step, 2026-10-31): moved from the body driver, pinned where it went
            Map.entry("core/src/main/java/com/legend/planner/FramePlanner.java", 171),   // 238 -> 171 (2026-11-30, step 9's S9, a shrink: the frame's CTE -- cte, its two overloads, and classExtentRows -- made only by the test planner, left for testplan/FrameCtePlanner); 212 -> 238 (2026-11-30, step 9's S10, a MOVE counted where it landed: classExtentRows, a frame's class-extent rows, from the verdict statements (lowering/VerdictSql) to the frame's own planner); 213 -> 212 (2026-11-18, train 17 item 2 TDS/CLASS, E-Java: the activity SQL rendered only when the edge's form asks); 214 -> 213 (2026-11-18, train 17 item 2 VALUES, E-Java: a serialized root's value asked of the style's ExecutedValues kind); 212 -> 214 (2026-11-15, the C5-J audit's nit: the executeLegendQuery activity through PlanAllocations.activityOrNone, one rule with execute()'s -- two effectively-final locals for its lambda; still below main's 219; nothing evaluated)   // 219 -> 212 (2026-11-15, C5-J item 4, G7: the legendQuery activity SQL's catch-and-continue deleted -- a chain with no engine-style render fails the body by name; nothing evaluated)   // 199 -> 219 (2026-11-01, the test-is-the-product plan's M9b audit, F5): relationRooted, a frame's relation-rootedness read off the query lambda's typed root with no chain built and no raise, for the body-class rule; planning over a typed fact, nothing evaluated   // 201 -> 199 (2026-11-01, MR's audit fold): two fully-qualified names split across lines joined and imported; nothing evaluated   // 176 -> 201 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated   // 172 -> 176 (2026-11-01, the test-is-the-product plan's M3g): the CTE planner takes its chain's lowering (the walk's identity lane or the product's), its old signature delegating; nothing evaluated   // 140 -> 172 (2026-10-31, the test-is-the-product plan's M3f): the frame renames' union (renames), from the body driver's frameReplaceEnv, which delegates; nothing evaluated   // 96 -> 140 (2026-10-31, the shared preparation): the frame's planned CTE and class extent rows (cte), from the body driver's buildFrame
            // a let's kind (the seam program's S2b, 2026-10-31): the frame alias analysis from the body driver, the
            // read-after-effect analysis from the body compiler, pinned where they went
            Map.entry("core/src/main/java/com/legend/planner/LetPlanner.java", 191),   // 131 -> 191 (2026-11-03, the user's ruling of 2026-11-02: an unread let IS the statement it binds -- unreadAsStatements rewrites each unread let before the body's last into its value at the same place, the reads asked of the SOURCE body (the typer substitutes a let into the lambdas that read it; readInSource, by name and occurrence) and of the typed tree; kept: a staged let, a frame alias, a value that does no work (a lambda, an element, a variable, a constant, a handle, the census carrier) and the generator's carrier until T8; planning, nothing evaluated)   // 123 -> 131 (2026-11-01, the test-is-the-product plan's M9a audit, S1): badAliasIndex names the shape aliasOf raises on, both over one unwrap walk (a private record for its two facts), so the frame rule leaves that body to the walk by name instead of catching the raise; nothing evaluated   // 107 -> 123 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated   // 110 -> 107 (2026-11-01, the test-is-the-product plan's M3 audit fold): the frame test (execute or executeLegendQuery) is NativeFn.Handle.runsAFrame, the let kinds' and the query door's one test; nothing evaluated
            // the system route planned (the seam program's S2h, 2026-10-31): the route and its tables' names, from the body driver
            Map.entry("core/src/main/java/com/legend/planner/SystemRoutes.java", 38),   // 66 -> 38 (2026-11-11, B4: every route goes to the process's in-process catalog -- the server's temporary-table renames, the in-process gate and the server's graph key deleted; the route carries its catalog's engine and dialect; nothing evaluated)   // 137 -> 66 (2026-11-09, L4b: the system target and the store's loads left for planner/SystemCatalog, registered with the planner's classes; the routes stay)   // 135 -> 137 (2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L4a: the system store's load made by the load planner and named by its content -- the identity memoized beside its steps, one record; nothing evaluated)   // 134 -> 135 (2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L1: the system store's seed step is a Load, its cadence named on its own line; nothing evaluated)   // 130 -> 134 (2026-11-08, the slice 2 lanes: the content key hashed in plain long arithmetic, two 64-bit hashes, where MessageDigest stood -- the planner's WebAssembly build (TeaVM) has no java.security; nothing evaluated)   // 93 -> 130 (2026-11-08, the plan-as-data design's step 7 (docs/PLAN_AS_DATA_2026_11_07.md 2.6): the graph's system store named by its content's key -- a hash of each table's definition and the graph's rows, derived once per graph at planning (knowledge, never a query's value); nothing evaluated)     // 94 -> 93 (2026-11-04, the core program: the store scan named, SystemRoutes.stores, and the mixed-store refusal moved to CrossStoreGuard.oneSession, which the program road's statements ask too; nothing evaluated)   // 58 -> 94 (2026-11-03, planning sends nothing: the graph's system store as the plan's own seed step, SystemRoutes.seeds -- every table's DDL and rows planned into one Setup, memoized per graph and engine, moved here from the driver's SystemDatabase, which only opens the session now; nothing evaluated)   // 55 -> 58 (2026-11-01, the test-is-the-product plan's M10a): inProcess -- whether a runtime's engine runs in process, the class rule's gate for a system-routed body; a model read, nothing evaluated
            // an effect's statements planned (the seam program's S2d, 2026-10-31): the effect arms' texts and the store data
            // types' readers, from the body driver; in the test-planning library since M3d (2026-10-31, R17 C7: a
            // test's effects ship in no planner of the plan side), moved whole
            // base/src/main/java/com/legend/base/CsvCells.java unregistered 2026-11-11 (B2b, docs/DATA_DELIVERY_DESIGN_2026_11_10.md §6): the referee reads a file with its own CSVREAD, so no load splits a file's cells in Java; the class has no caller and no build reference, the census reads it no more, and its creator deletes the file (census M15-referee)
            Map.entry("test-runner/src/main/java/com/legend/testplan/EffectPlanner.java", 225),   // 226 -> 225 (2026-11-11, B3, docs/TOTAL_WALL_START_HERE_2026_11_11.md §5.2: a host's upload formats join the data reference's -- loadCsvToDbTable's format check one refusal of every reference but a CSV, where a switch named each; nothing evaluated)   // 219 -> 226 (2026-11-11, B2b, docs/DATA_DELIVERY_DESIGN_2026_11_10.md §6: the referee's copy of a CSV file's load is the same file read by the referee's own H2 -- its csvLoad written when an edge asks, a format its reader cannot take refused by name -- where the Java split of the file's cells stood (base.CsvCells, its use gone); planning, nothing evaluated)   // 224 -> 219 (2026-11-10, docs/DATA_DELIVERY_DESIGN_2026_11_10.md A3: a file is read by its database or refused by name -- the streamed delivery's arm and the planner's split of a file's cells deleted; nothing evaluated)   // 222 -> 224 (2026-11-10, L6c: a rows reference is the content store's, refused by name for loadCsvToDbTable, the CSV file's native -- the format's new arm; nothing evaluated)   // 204 -> 222 (2026-11-10, the user's ruling "Okay I guess that can be used for databases that have no csv read then": the delivery the dialect chose, the streamed one's cells refused at planning by upstream's rule as before L2 (S174), and each column's declared type for a server's cast; nothing evaluated)   // 216 -> 204 (2026-11-10, the user's CSV ruling of 2026-11-09: the database reads the file, so the planner no longer splits its cells, refuses a malformed file or chooses a bulk delivery -- one Reads delivery the dialect spells; nothing evaluated)   // 212 -> 216 (2026-11-09, the M1 tenets audit's finding 8: a file load through the database's bulk loader where its dialect has one -- the staging statements chosen at planning -- and the referee's copy of the rows rendered only when an edge asks; nothing evaluated)   // 211 -> 212 (2026-11-09, the user's ruling D-b: loadCsvToDbTable's size limit, upstream's 500 MB, a named constant the file step carries; nothing evaluated)   // 209 -> 211 (2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L2, decision 6: the file's cells read once at planning by its declared format (base.CsvCells.table, upstream's rule), a malformed file or a record of another width refused by name before anything is sent, the delivery the one streamed form; the header check folded into the format's reading; nothing evaluated)   // 187 -> 209 (2026-11-09, docs/DATA_IN_THE_PLAN_2026_11_09.md L1: loadCsvToDbTable planned as a load by reference -- the delivery the dialect chose, the header's width checked against the table's, the referee's copy of the rows split by base.CsvCells, carriage, until L8 replays the plan's loads; nothing evaluated)   // 186 -> 187 (2026-11-09, mutable static state: the referee's DDL dialect made per use (refereeDdl()), where one shared instance held per-render state; nothing evaluated)   // 156 -> 186 (2026-11-06, the owner's ruling: loadCsvToDbTable is a plan step the database runs -- its statement planned here, the table and columns the store declares, the file the resource names; nothing evaluated)   // 133 -> 156 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated   // 132 -> 133 (2026-10-31, the test-is-the-product plan's M3d): the one import line the move needs (planner.PlanEnv); nothing evaluated
            // a side's plan made with no session (the seam program's S4a, 2026-10-31): the body driver's prelude's route
            // and planStaged/wrapSide, pinned where they went
            Map.entry("core/src/main/java/com/legend/planner/SidePlanner.java", 60),   // 108 -> 60 (2026-11-30, step 9's S10, a shrink: the canon wrap left for the test planner, testplan/SideWrap, and the judge's flag with it); 102 -> 108 (2026-11-28, step 6B slices 5+6: an assert of plain values, of a side that holds nothing, and assertContains are the product's own comparison over sides bound once -- the new path stands BESIDE the judge's old member until the kinds it does not take yet (class instances, tables, mixed lists, values typed at run time: part 2) move too, and the old member is deleted then; a growth the user was told of the same day) || 97 -> 102 (2026-11-26, the edition program's step 6, first slice: the planner's entry for a condition over bound values, SidePlanner.over -- five lines that refuse a comparison across types and hand the condition to the product's lowerer; nothing evaluated. It is the road the judge's own comparison code leaves by: VerdictSql 2286 -> 2263 and DatabaseJudge 838 -> 828 the same day, 33 lines down for these five); 87 -> 97 (2026-11-01, the test-is-the-product plan's MRa, R20): imports for the inline fully-qualified names, one line each; nothing evaluated
            // 522 -> 524 (2026-11-14, phase D's O3 and S309, ruled 2026-11-14 (a): the body's planning environment takes its plan
            // style -- the generator's plan text asks the style for legend-engine's printer -- a parameter threaded, nothing evaluated)
            Map.entry("test-runner/src/main/java/com/legend/testplan/BodyDriver.java", 545),   // 544 -> 545 (2026-11-30, step 9's S10, a MOVE: the JSON key order's call, SidePlanner's until then, back to the body driver where its rider is); 547 -> 544 (2026-11-26, the edition program's step 3: the driver's own copy of a side's inlining left for the planner's, BodyPlanner.inlinedSide, so a test body's own code is stamped in one place); 542 -> 547 (2026-11-25, B3 step 4's review, H1: an assertEquals of unordered rows inside a helper refused where the judges inline it, the order rule's walk run over the helper's root); 544 -> 542 (2026-11-22, item 3's S4 step 4, a shrink under the user's standing word for cleanups: the database judge's sentence rows deleted, every assert a typed row or a refusal by name); 545 -> 544 (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the verdict batch made with no ruled-row seam (Either)); ratified by the user 2026-11-18 (PR #118); 543 -> 545 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). 544 -> 543 (2026-11-16, W9's judge half: the generator's engine text and connection from the style's judge methods)   // 524 -> 544 (2026-11-16, E-Java on D's hook fold a4ac096b5: refusePlanHandlesOffTheEdge, a body that binds a plan handle refused BY NAME on any style but the edge's, once before either judge plans it -- a walk for the native and the style's own refusal; planning, nothing evaluated)   // 516 -> 522 (2026-11-13, main's #95 merged into the timeseries branch, measured by the guard's run: the branch's six lines of 2026-11-09 -- its planValue writing a database-judge side's shared relations in place, and the plan options (PlanOption) given to the body's planning -- on main's 516; nothing evaluated)   // 514 -> 516 (2026-11-12, the execution id as upstream: an inline execute's activity is an execution of its own -- inlineStamp names it by its call site and registers it on the environment -- where ActivityComments' one constant comment stood; nothing evaluated)   // 523 -> 514 (2026-11-11, the JSON pass: the body's data: tables gone from its environment -- the component, its reader through them and sharingTables; a payload is its statement's own, read in the environment's dialect; nothing evaluated)   // 519 -> 523 (2026-11-11, B4's audit, finding 4: ExecEnv.sharingTables -- a system-routed body on a server reads and makes one set of data: tables through its two environments, the catalog's and its own; a copy of the environment, nothing evaluated)   // 503 -> 519 (2026-11-11, B4: the environment over the process's catalog in the catalog's dialect for a body on a server -- ExecEnv.withTarget switching the dialect onto a catalog of another engine than the runtime's and back, which every judge's retargeting of a side goes through, and onCatalogBody, a whole system-routed body's copy with its data: tables in that dialect; the route's helpers shortened; nothing evaluated)   // 498 -> 503 (2026-11-11, B2a: the body's data: tables, one more component of its environment, threaded through its copies, and its reader that every judge statement is planned from; nothing evaluated)   // 501 -> 498 (2026-11-09, L4b: the system target made by planner/SystemCatalog, the route carries no graph key; nothing evaluated)   // 502 -> 501 (2026-11-09, mutable static state: the engine-text DDL dialect made per use (EngineText.engineText()), the shared instance gone; nothing evaluated)   // 504 -> 502 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the run record: the environment's activity comment is planning's ActivityComments, the thread-local scope deleted)   // 514 -> 504 (2026-11-08, the plan-as-data design's slice 3, holes 4 and 5 (docs/PLAN_AS_DATA_2026_11_07.md §11): the planning environment carries no listener and no referee -- ExecEnv's two components, withListeners and bodyEnv's two parameters deleted: planning tells no one anything and depends on no run-time service; nothing evaluated)   // 512 -> 514 (2026-11-08, the plan-as-data design's step 7 (docs/PLAN_AS_DATA_2026_11_07.md 2.6): the system database's target names the plan's database type, the model's copied (ConnectionPlans.type), and its store by its content's key (7b); two lines, nothing evaluated)   // 511 -> 512 (2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): the body's engine-text appeals, one more component of its environment; nothing evaluated)   // 514 -> 511 (2026-11-08, the plan-as-data design's step 1 (docs/PLAN_AS_DATA_2026_11_07.md 2.5): the judges' types the exec way -- a constant side built with its type's name; nothing evaluated)   // 512 -> 514 (2026-11-08, the plan-as-data design's step 0: the body's verdict ids, one more component of its environment, threaded through its copies and handed to its verdict batch; nothing evaluated)   // 517 -> 512 (2026-11-07, P1: the test-data generator's view renderer, called by the deleted transcript path, deleted; nothing evaluated)   // 520 -> 517 (2026-11-07, D2: a relation's toOne() is the database's to check -- ToOneGuard in the SQL; the Java row count and the run-time read of the typed tree deleted)   // 532 -> 520 (2026-11-07, I3: planning names a target, never a session -- the environment's session, its sources and the system route's opening gone from planning; the test-data generator's rows leg refused by name, its transcript helpers deleted; nothing evaluated)   // 800 -> 532 (2026-11-07, I2: the walk's leftovers deleted -- measured unreached on every lane by print-only probes, then cut: the eager frame run, the statement executor and its effect sends, the host arm judged in place, the no-batch verdicts; nothing evaluated)   // 820 -> 800 (2026-11-06, the walk's orphans: evalValue, whose callers went with the walk; found by name-level reachability)   // 1044 -> 820 (2026-11-06, the walk deleted: BodyDriver.execute and executeStatements, the prepared value and its run, the segment walk's staging, script sends and context establishing -- with BodyCompiler and WalkDoor, whose files are gone)   // 1043 -> 1044 (2026-11-06, the walk deletion: an eager inline execute planned for the program road builds its frame without running it -- the test door runs it as a check step; nothing evaluated)   // 1038 -> 1043 (2026-11-06, the walk deletion's step 3: ExecEnv's appealOn -- the environment a system-routed body's compatibility appeal plans its rows under, the database judge's as the host's -- and its wither; nothing evaluated)   // 1037 -> 1038 (2026-11-05, the deep audit: the walk checks its own door, WalkDoor.check at BodyDriver.execute; nothing evaluated)   // 1034 -> 1037 (2026-11-05, planning sends nothing, mechanically: the system route seeds the store only when the walk runs as it plans -- while a program is planned the plan's own seed step writes it (PlanMaker); nothing evaluated)   // 1015 -> 1034 (2026-11-04, the asserts-as-plan-nodes program, step 3 narrowed: isAssertHelper -- a helper is its assert only where its body is one statement, an assert or another such helper -- and the helper root rule restored to readsStringEntry or assertsClassValue beside it; plan wiring, nothing evaluated)   // 1004 -> 1015 (2026-11-04, the asserts-as-plan-nodes program, steps 2-3: ExecEnv's failure message and its wither; a helper whose inlined root is any assert, or an assert the compiler decided (assert(true)), planned as that assert; nothing evaluated)   // 1005 -> 1004 (2026-11-03, planning sends nothing: the system route opens the graph's system database and the plan side's own seed step writes it, PlanRunner.seedSystemStore; the renames check gone with the holder's renames; nothing evaluated)   // 1000 -> 1005 (2026-11-02, the identity guardrail's ratchet: assertsPackageNative asks the verdict family and assertError's by the callee's id where the helper rule read the name's package prefix -- the same set; nothing evaluated)     // 961 -> 1000 (2026-11-02, the test-is-the-product plan's M10c item 4, with its audit's folds): the walk's helper rule named once (isHelperAssertRoot) and its inlining shared with the program road (helperAssertRoot: a necessary-condition pre-check over the callee's body, then the same inliner and staging prepareValue runs); nothing evaluated   // 954 -> 961 (2026-11-01, the test-is-the-product plan's M10b): ExecEnv carries the engine-text arms' collector while an assert is planned for the program road (withEngineText); nothing evaluated   // 946 -> 954 (2026-11-01, the test-is-the-product plan's M10a): systemRoute (the graph's system database opened once per graph, shared with the router) and systemRouteOf (the route of a system-routed body: the runtime's engine, the system store) factored out of openRoute; nothing evaluated   // 945 -> 946 (2026-11-01, the test-is-the-product plan's M8b): newVerdictBatch hands the batch the lowering's self-contained form of a verdict row (VerdictSql::selfContained), one more argument line; nothing evaluated   // 939 -> 945 (2026-11-01, the test-is-the-product plan's M9c): plannedFrame, a moved body's frame built as the walk builds it but not run, its activity comment the stamp parameter the program's check step binds (registered on the environment for the sides' lowering); the private build takes the parameter; nothing evaluated   // 934 -> 939 (2026-11-01, the test-is-the-product plan's M6): bodyEnv, the body's environment at its start factored out of execute, so the router plans an assert program's asserts on the walk's own environment; nothing evaluated   // 937 -> 934 (2026-11-01, the test-is-the-product plan's M5f, its audit's B4): the to-one reader rule spelled once, in ProductStatements.toOneReader, for the walk, the body classes and the router; nothing evaluated   // 939 -> 937 (2026-11-01, the test-is-the-product plan's M5, its audit's B3): an effect segment's failure message spelled once, in testplan/EffectSegment, for the walk and the program road; nothing evaluated   // 963 -> 939 (2026-10-31, the test-is-the-product plan's M3f): frameReplaceEnv's union left for planner/FramePlanner.renames; nothing evaluated   // 1009 -> 963 (2026-10-31, the test-is-the-product plan's M3e): a statement's seed sources and steps left for testplan/Seeds, their one owner for the walk and the test door; nothing evaluated   // 1012 -> 1009 (2026-10-31, the test-is-the-product plan's M1, its audit): the environment's site-id accessor deleted (no caller; the minter is the planning half's, one per program); nothing evaluated   // 1062 -> 1012 (2026-10-31, the seam program's S4a): a side's plan made with no session in planner/SidePlanner (the body prepared under its system route, lowered, the canon wrap); the driver opens the route's session once the side is planned and answers a kind with no plan on it; nothing evaluated   // 1074 -> 1062 (2026-10-31, the seam program's S2j, first piece): the test-data generator's view SQL planned in the planner (BodyPlanner.viewSql); the renderer the driver hands the generator a call of it; nothing evaluated   // 1154 -> 1074 (2026-10-31, the seam program's S2d): the effect arms ask planner/EffectPlanner for their statements (two phases: the String arguments, evaluated here, then the texts) and send them; the referee's DDL spelling and the data types' readers left with them; nothing evaluated   // 1345 -> 1154 (2026-10-31, the seam program's shared preparation): the prelude prepares through the planner and runs only the answers that run (an effect's arm, a store write, an effectful map); the DDL text, the handle's type and the frame's planned CTE left for the planner; nothing evaluated   // 1369 -> 1345 (2026-10-31, the seam program's S2h): the system route's stores, refusal and table renames planned in planner/SystemRoutes; the driver opens the session and checks it names the tables as planned; ExecEnv.withSystemRoute gone; nothing evaluated   // 1407 -> 1369 (2026-10-31, the seam program's S2b): the frame alias analysis left for planner/LetPlanner with the let's kind; nothing evaluated   // 1498 -> 1407 (2026-10-31, the seam program's S2g, third step): the frame's chain planned in planner/FramePlanner (the plan-execute normalization, the string entry's envelope and activity SQL, the runtime's renames, the chain's assembly); the run at the let, its trace comment and the planned CTE stay; nothing evaluated   // 2281 -> 1498 (2026-10-31, the seam program's S2g, second step): the planning helpers left for the planner (EnginePlans and BodyPlanner, pinned above; PlanAllocations, PlanEnvelope, EngineText, SqlTextInputs and AggAwareActivities moved whole); nothing evaluated   // 2310 -> 2281 (2026-10-31, the seam program's S2g, first step): the environment split in two -- its planning half (the model, the runtime, the dialect, the lets, the renames, the frame, the features, the site ids) is planner/PlanEnv, the record here holds the session, the trace, the batch, the sink, the listeners and the options and delegates the rest; the six legacy constructors gone for one factory; nothing evaluated   // 2318 -> 2310 (2026-10-31, the seam program's S3a, the staticizer deleted): the static pivot's call and its key reader gone (a dynamic pivot keyed where it is planned)   // 2304 -> 2318 (2026-10-30, the seam program's S3c, third part): a raw grid let read after an effect is a STAGED TABLE (D75) -- its table named (stagedGridTable), dropped when the body ends (dropTables) and read back raw (stagedGridRead); plumbing to the one seam, nothing evaluated; the stamp and its referee deleted here, RawGridSchema (361 lines), GridProbe (87) and WireProbe (43) deleted outright   // 2309 -> 2304 (2026-10-30, the seam program's S3c): the database judge's late-bound grid side is not framed by a planning-time describe (WireProbe.staticized's call in wrapSide deleted)   // 2317 -> 2309 (2026-10-30, the seam program's S3b): the wire probe's reconcile call deleted (the canon asks the value in the statement)   // 2322 -> 2317 (2026-10-30, the seam program's S3a): the column probe's call deleted, a refusal by name in its place   // 2321 -> 2322 (2026-10-30, S2f): a planned value says whether the compiler JOINED a constant's tokens (the plan's constant side marks it); no evaluation added   // 2313 -> 2321 (2026-10-30, D73, step C): in com.legend.driver -- the eight import lines the move needs (the root's doors, the planner's classes); no rule changed
            // NEW (SQLTEXT charter slice 3a, 2026-09-01): the sql-text
            // verdict arm — detection (typed-node + exact FQN),
            // four-artifact sequencing through evalValue and the
            // referee SPI, outcome judgment + the emission census.
            // Zero evaluation: every text and every row computes in
            // the database; the §4 residue arms judge TEXT equality of
            // two DB-computed strings (Clause 2c judgment).
            // 145 -> 156 (same slice): the LET-AWARE producer chase
            // (the platform keeps lets as lets; measured — 44 flipped
            // tests all missed the arm until it landed), the arm-fired
            // probe marker, and the rows-null decline path; the
            // TypedFrom mint moved OUT to AssertConditions (Invariant 7).
            // Navigation and outcome routing only — zero evaluation.
            // 156 -> 161: the OUR-ROWS leg is REFEREE-CLASS execution —
            // wire-census suspension with save/restore so the arm's
            // derivation plans never move the primary lane's shrink-only
            // ceilings (and an outer probe's suspension survives).
            // 161 -> 210 (charter §8.3b, the ~750-test assert-form
            // cohort): the assertSameSQL ROOT arm — the statement root
            // arrives pre-inline, OUR TEXT/ROWS are AssertConditions
            // mints answered by the envelope splice, the rows leg +
            // verdict policy extracted to ONE shared tail both arms
            // use. Navigation, minted-read sequencing and judgment
            // only — zero evaluation (the judgment-vocabulary pin
            // covers this file mechanically).
            // 210 -> 293 (charter §8.3c): the exec-sql-read arm —
            // tryArmExecRead + the let-aware findSqlRead walk (exact
            // splice FQNs, first-statement forms only). Same tenet
            // argument as the file's header: navigation + sequencing +
            // judgment; both texts, our rows and the golden replay all
            // compute in the database. The judgment-only vocabulary
            // ban (verdictFilesJudgeOnly) still binds every line.
            // 293 -> 344 (charter §8.3d): the dual-golden arm
            // (tryArmDualGolden — replays the UPGRADED golden, the same
            // choice the engine's own version dispatch makes on our
            // referee; both actual spellings owned via the existing
            // findSqlRead chase). Same class: detection + sequencing +
            // judgment; the vocabulary ban binds every line.
            // 344 -> 354 (§8.3e hardening): recognized-but-
            // underivable SQL shapes WALL counted instead of falling
            // through to a generic TEXT verdict (the charter's one
            // forbidden outcome) — guard growth, zero evaluation.
            // 354 -> 474 (charter §5 first cut): the plan-text arm
            // (tryArmPlanText + findPlanProducer) — referee bindings
            // are MINTED LETS (SqlTextReferee.refereeBindings), the
            // rows leg is the lambda through the one router with those
            // lets, the golden replays hole-filled through the referee.
            // Detection + sequencing + judgment; the vocabulary ban
            // binds every line; unbindable/operation-hole shapes WALL
            // counted.
            // 474 -> 585 (TDG scoring flip): tryArmTdgSql /
            // tryArmTdgRoot + hasTdgProducer — the fetch-text verdict
            // rides the SPI (verifyFetchTexts); both sides execute in
            // their databases, this file sequences and judges. Same
            // class, same vocabulary ban.
            // 585 -> 592 (TDG arm reach, 2026-09-01): hasTdgProducer
            // recognizes the generator carrier's FOLDED form (the
            // TestDataGenResult literal the orchestrator leaves in the
            // let) and the TDG door moves AHEAD of the exec-read claim
            // in tryArmExecRead (the old in-branch copy deleted — one
            // door). Routing + recognition only: both sides still
            // execute in their databases through verifyFetchTexts; no
            // judgment or evaluation added.
            // 592 -> 628 (batch 38, 2026-09-03): the exec-read rows leg
            // recovers the executed FRAME's mapping and root class for the
            // referee's enum decode (frameMappingAndClass: the let-chase,
            // then the splice hook's activities read to the frame's own
            // execute() call) and the general arm let-chases a toSQLString
            // query lambda. Recognition + routing only: the referee still
            // executes both sides in their databases; no judgment added.
            // 628 -> 657 (batch 39, 2026-09-03): a plan-text golden replays
            // its ONE `sql =` node (planReplaySql: recognition of the plan
            // text's sql line; a multi-node plan stays a counted text
            // contract) — routing only; the referee still executes both
            // sides in their databases.
            // 657 -> 669 (batch 42, 2026-09-03): the exec-read frame facts
            // carry the STATIC extent-subset fact (AssertConditions.extentSubset
            // over the typed chain — the compiler layer owns the walk) to
            // the referee's pk-collapse — routing of a fact, no evaluation.
            // 669 -> 690 (batch 52, 2026-09-03): the golden-vs-render arm
            // accepts the RUNTIME overload of toSQLString (dialect read from
            // the connection, the runtime's post-processor hooks applied to
            // the rows leg through the env's tableReplace channel) — the
            // same recogniser the frame path uses; no evaluation moved here.
            // 690 -> 765 (batch 64, 2026-09-04): the chained generator-fetch
            // arm ADDRESSES a hop ($testData.sqls->at(i) → index + the
            // let-bound generator node) and hands the referee SPI the
            // generator re-run as a supplier in the SPI's own transcript
            // terms — routing of a fact to the referee; the replay, temps
            // and compare live in the referee.
            // 765 -> 830 (batch 65, 2026-09-04): the inline in-list temp
            // table — the arm reads the query's in([...]) literal (typed
            // literals, no evaluation) into a TempTable spec for the referee;
            // the frame's query rides FrameFacts to the rows leg.
            // 830 -> 842 (batch 66, 2026-09-05): the plan-text arm hands a
            // multi-node plan and the referee bindings to the referee's plan
            // replay (verifyPlan) — routing; the lambda's leading lets scope
            // the rows leg; the hop finder sees through sqlRemoveFormatting.
            // 842 -> 919 (batch 67, 2026-09-05): the exec-read arm ADDRESSES
            // the engine's two-statement in-list plan — the population
            // statement's rows leg is the query lambda's let expression, the
            // main statement's temp is a "population" TempTable spec for the
            // referee; the n>0 read is owned for that shape. Routing of typed
            // facts; the replay and the compare stay in the referee.
            // 919 -> 1011 (batch 69a, 2026-09-05): the engine's plan is one
            // statement per store-backed LET of the query lambda — golden(k)
            // routes to let k's own rows (statementRoute/statementLets),
            // shared by the exec-read arm and the H2Compatible arm (its
            // verdict tail extracted so the n-th read routes there too).
            // Routing of typed facts; the replay and compare stay in the
            // referee.
            // 1011 -> 1035 (batch 69c): the engine's chained-plan warning
            // line is stripped off a golden before replay (a spec-text
            // shape), and the toSQLString arm takes MULTI-STATEMENT lambdas
            // — golden(0) routes to statement let 0's rows, the lets scope
            // the rows leg. Routing; the replay and compare stay in the
            // referee.
            // 1035 -> 1057 (batches 75 + 81, 2026-09-06): the producer's
            // structured inputs read through SqlTextInputs (the toSQL
            // handle form — recognition, the argument positions no longer
            // read here), the toNonExecutableSQLString producer recognized,
            // and its rows leg run under the producer's own nonExecutable
            // pass (a boundary flag around the leg — routing, no
            // evaluation: both sides still compute in the database).
            // 1057 -> 1061 (batch 86, 2026-09-06): the in-list temp table the
            // referee seeds for the golden replay spells DateTime literals
            // in the connection's time zone — the same literal spelling the
            // lowering uses (LiteralSpelling.inZone); a spelling fact, no
            // evaluation.
            // 1061 -> 1063 (batch 114): the referee dialect reads the BOUND
            // execution context (ExecutionContext.reader().read(...).databaseType())
            // — three lines where the retired ConnectionFlags read was one;
            // no evaluation added
            // 1063 → 1071 (batch 120, justified): the PostProcessBoundary thread-local's
            // set-and-restore around the producer's rows leg became legContext (the
            // leg's from carries the producer's bound context), the referee's temp
            // seeding reads the zone off the spliced read's from (frameZone), and
            // FrameFacts carries the frame's context — context plumbing moved out of a
            // static sink, no Java evaluation added; shrink-only from here.
            // 1071 → 1083 (batch 0.5b): the population read threaded to the
            // rows leg and executed there (evalValue, in the database) for
            // the referee's page-membership verdict — plumbing, no judgment
            // 1083 → 1102 (batch 132, Phase 0.6): the six text-decided arms
            // REPORT their named decline to the listener before the text
            // decides, and the two outcome switches fail a referee FAULT
            // whatever the text said — reporting and refusal, no judgment
            // 1102 → 1111 (batch 133, Phase 0.7): the referee's per-assert row
            // outcome REPORTED to the listener at the two outcome switches —
            // reporting, no judgment
            // 1110 -> 1114 (batch 5 leg 5c, 2026-09-11): the receiver form
            // toSQL(...).toSQLString(...) is SQLResult's QUALIFIED PROPERTY (a
            // TypedUserCall to the lifted declaration, implemented by the
            // toSQLString routine) — the producer finder reads that node
            // kind beside the native call; no value is computed here
            // 1114 -> 1145 (corpus-zero program, fixture on demand, 2026-09-12):
            // before the rows leg reads, the stores the golden's MAPPING reads
            // (compiled mapping model: class-binding sources, includes) are
            // offered to the RUNNER (AssertListener.provideStore), which seeds a
            // store when exactly one corpus fixture does (the platform's
            // ProgramFacts.seedsStores, typed element references) — model
            // navigation and a listener call, no SQL text, no judgment
            // 1145 -> 1143 (corpus-zero cluster B, 2026-09-12): the plan-text
            // arm accepts the MAPPING-LESS executionPlan(lambda, extensions)
            // — the rows read is the statement as written (its from() binds
            // the mappings) — two lines fewer; shrink re-pinned
            // 1143 -> 1177 (2026-09-17, the plan producer BEHIND A HELPER): a
            // plan-text assert whose plan string comes from a user function
            // (the datetime tests' executionPlanForQueryWith...(dt, zone))
            // reaches the arm through the PLATFORM's own inliner (parameters
            // replaced by the call's arguments, the helper's lets substituted
            // forward) and the rows leg binds that reduced scope — routing to
            // the platform, no value evaluated in Java; the helper is never
            // hijacked or emptied. Five datetime plan rows judged by rows.
            // 1177 -> 1193 (2026-09-20, statement-origin census): the referee marks its rows legs
            // (ours / golden / the TDG and text arms) with their origin — scopes, nothing evaluated
            // 1193 -> 1222 (2026-09-21, block-compiler rung 2a): the one seam every text arm
            // converges on defers the text row into the batch with the rows leg as its APPEAL,
            // and applies the byte-equal ruling outside a batch — routing and deferral, nothing
            // evaluated on the host that was not before
            Map.entry("test-runner/src/main/java/com/legend/testplan/EngineTextPlanning.java", 125),   // 151 -> 125 (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the edge's engine-text rows' batch helpers under the database judge deleted); ratified by the user 2026-11-18 (PR #118); 154 -> 151 (2026-11-18, D's train 17: E-Java's item 5 -3, notAConstantError deleted); 193 -> 154 (2026-11-18, D's train 16: three shrinks from 193 measured together, E-Java's J40 -15, F's J40 census -20, GUARD's batch -4; 193 -> 173 (2026-11-18, J40's only-edge-callers census: its forwarding reads of SqlTextInputs and boundContext deleted, the edge reading them directly); PINNED 2026-11-17 (census C4, the orchestrator's ruling (b): the listed facade of the engine-text arm into the test planner, forwarding calls alone -- shrink-only; a helper with logic moves to the edge)); 193 -> 178 (2026-11-18, the edge audit's J40, E-Java: the gates' five forwarders gone with them to the edge); PINNED 2026-11-17 (census C4, the orchestrator's ruling (b): the listed facade of the engine-text arm into the test planner, forwarding calls alone -- shrink-only; a helper with logic moves to the edge)
            Map.entry("compatibility/test-harness/src/main/java/com/legend/edge/SqlTextVerdicts.java", 1089),   // 1086 -> 1089 (2026-11-21, the BE audit of D, finding 9, stage B's BE: a defect in an appeal's side fails loud -- raised for the user's word in the BE PR); 1146 -> 1086 (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the database judge's verdict-batch branches and its text collector deleted, the appeal path); 1149 -> 1146 (2026-11-18, D's train 17: E-Java's item 5 -1, the collector raises NotAConstant itself; E-Java's j40b -2, TO_NON_EXECUTABLE_SQL_STRING read from the edge's EdgeEngineTestText); 1150 -> 1149 (2026-11-18, J40, E-Java: the nonExecutable context built here with the canonical constructors, the product's two withers gone); 1152 -> 1150 (2026-11-18, the edge audit's J40, E-Java: toSQLString's two names read from EdgeEngineTestText, moved there from PlatformTypes); 1153 -> 1152 (2026-11-17, census C1: the compatibility rules the edge's CompatRules, compared on one line); 1152 -> 1153 (2026-11-17, census C4, the orchestrator's ruling (b) and approval: the deferred side's scalar-row conditional left the product facade EngineTextPlanning for its edge caller -- rows.why() != null ? null : rows.scalarRow(false) through the facade's forwarders; net product Java down, nothing evaluated)   // MOVED 2026-11-16 (W9's judge half S2c, E-Java; the orchestrator's ruling (b)): the engine-text arm is the compatibility edge's, its reads of the test planner through testplan.EngineTextPlanning; the product holds none of it (the condition "SqlTextVerdicts <= 1157 in the product" met: 0); its count re-pinned as the edge's, shrink-only   // 1173 -> 1166 (2026-11-16, W9 S2c-1a: the collector and NotAConstant are the facet's types, EngineTestText; still TRANSITIONAL, S2c returns this below 1157)   // 1157 -> 1173 (2026-11-16, W9's judge half S2b, E-Java: claims, the product-side recognition of an engine-text assert shape the plan style's facet is then asked for, sharing the arm's argument narrowing; reading the typed tree, nothing evaluated -- the arm itself leaves for the edge in the next slices; TRANSITIONAL, the orchestrator's condition: S2c returns this below 1157)   // 1237 -> 1157 (2026-11-11, B2d.2 of the total-wall program: the TDG appeal deleted -- tryArmTdgSql, tryArmTdgRoot, hasTdgProducer and their gates; the generator's fetch texts are planning constants, compared as texts, register S193; nothing evaluated)   // 1259 -> 1237 (2026-11-10, L5, census M9: an appeal's rows name no stores for the harness to provide -- storesOf and the plan field deleted with the on-demand fixtures; nothing evaluated)   // 1491 -> 1259 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the package split: the engine-text appeal's decision after the run left for testexec/SqlTextRuns (233), pinned below)   // 1490 -> 1491 (2026-11-08, slice 4's A1: a database row's appeal that is a second hearing of the host half's joins it, Appeals.join, never holding a second; plan wiring, nothing evaluated)   // 1489 -> 1490 (2026-11-08, the plan-as-data design's slice 4, hole 1: the rows leg's appeal carries the enumerations the referee decodes, read from the model at planning (JudgmentFacts.enumsOf), and its decision takes no model; plan wiring, nothing evaluated)   // 1492 -> 1489 (2026-11-08, the slice 3 invariant audit's fixes: an engine-text step reports its decline once, first, whatever the texts then decide (the agreement judge's host half reported none for a golden read at the step that differed); nothing evaluated)   // 1552 -> 1492 (2026-11-08, the plan-as-data design's slice 3, holes 4 and 5 (docs/PLAN_AS_DATA_2026_11_07.md §11): an arm's decline is its verdict row's data (RootLoop.Row.decline), reported at the row's turn -- the planning-time report and its two listener helpers deleted, a decline no plan carries refused by name; the six "needs a replay oracle" walls and rowsLegAndVerdict's unread referee parameter deleted (planning gates on the judging rules alone, the decision refuses a missing referee); the rows leg's after-run fixture ask deleted (the caller provides the plan's stores before the run); nothing evaluated)   // 1528 -> 1552 (2026-11-08, the slice 2 audit: an appeal side's planning failure of a class off the closed list kept as its words (Appeal.Unlisted) and read as the decline or the fault it was, its one decline spelled once (underivable); a failed text at planning under the compatibility rules refused by name without numbering an appeal; nothing evaluated)   // 1535 -> 1528 (2026-11-08, the plan-as-data design's step 8c: the rows leg names its stores without asking the harness at planning -- the harness is asked before the run, from the plan; nothing evaluated)   // 1492 -> 1535 (2026-11-08, the plan-as-data design's step 8b (docs/PLAN_AS_DATA_2026_11_07.md 2.7): an engine-text appeal is the plan's data -- the four closures replaced by records, the rows leg decided after the run from them (decideAppeal, rowAppealed, the planned side read and shaped from the plan); the referee compares, nothing evaluated)     // 1489 -> 1492 (2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): the engine-text comparison written into the plan's judgment as data, its appeal held by number (EngineTextAppeals) and read back at the step; nothing evaluated)   // 1488 -> 1489 (2026-11-08, the plan-as-data design's step 2 (docs/PLAN_AS_DATA_2026_11_07.md 2.4): failures as data -- the engine-text arm's refusal recorded as the plan's Failure and asked by its kind; nothing evaluated)   // 1495 -> 1488 (2026-11-07, the P1 milestone audit's 5: the test-data generator's folded result, never minted since the walk's fold was deleted, no longer looked for; nothing evaluated)   // 1496 -> 1495 (2026-11-07, D2: a relation's toOne() is the database's to check -- ToOneGuard in the SQL; the Java row count and the run-time read of the typed tree deleted)   // 1602 -> 1496 (2026-11-07, I3: planning names a target, never a session -- the environment's session, its sources and the system route's opening gone from planning; the test-data generator's rows leg refused by name, its transcript helpers deleted; nothing evaluated)   // 1649 -> 1602 (2026-11-06, I1: the engine-text appeal planned with its assert -- the arm's re-run over the step's texts (Replaying, Rerun), the judge-time IN-list temps and the plan-now fallback deleted; TextAppeal takes the golden the step read, the IN-list seed planned (InListSeed); nothing evaluated)   // 1653 -> 1649 (2026-11-06, the walk deletion's step 3: THE WALL's named residue deleted -- the appeal's rows leg no longer wrapped in RunScope.residue(ENGINE_TEXT_APPEAL), the constant gone; nothing evaluated)   // 1644 -> 1653 (2026-11-06, the walk deletion's step 3: the appeal reads its planned rows through the running program's reader (RunReader) and runs on its own environment (ExecEnv.appealOn: the referee, the store provision); a runtime-dialect text deferred with its environment; no value evaluated)   // 1640 -> 1644 (2026-11-06, THE WALL made total: the engine-text appeal's runs inside a body's run named as the wall's one residue -- RunScope.residue(ENGINE_TEXT_APPEAL) around the rows leg, its door opened by the corpus lanes alone; nothing evaluated)   // 1567 -> 1640 (2026-11-05, zero exemptions on the runtime wall: the compatibility appeal's rows planned with the assert -- rowsAhead, RowsAhead and SideAhead (our rows and the page population planned as evalSide plans a side, run and shaped at the appeal; a planning failure kept and raised there), the runner's fixture provision planned ahead (fixtureAhead), the re-run arm reading the rows its planning planned (Replaying); the exemption's wrapper deleted; plan wiring, nothing evaluated)   // 1562 -> 1567 (2026-11-05, the deep audit's runtime wall: the appeal is heard through SqlTextVerdicts.appealed, which enters the wall's one exemption -- compatibility mode's rows after a text mismatch, the owner's ruled exception; nothing evaluated)   // 1542 -> 1562 (2026-11-05, the user's ruling "after a verdict the harness may only explain": an engine text's equality with its golden IS the verdict under the LITE rules -- the clean branch of decide (the text row deferred with no appeal), appeals() and textsDiffer (the failure naming the first difference); the appeal and the re-run compatibility mode's alone; nothing evaluated)   // 1541 -> 1542 (2026-11-04, the corpus regression's fix: notAConstant and why read the judgment through HostJudgment.core; nothing evaluated)   // 1406 -> 1541 (2026-11-04, the core program: the SQL-text asserts generic first -- either text, the golden too, a side the verdict step reads (Collecting), the arm re-run over the step's texts on a failed comparison (Replaying, armOf, readText), the database judge's text collector planning our text into the verdict row (BatchTexts); sides planned and texts routed, nothing evaluated)   // 1405 -> 1406 (2026-11-02, the identity guardrail's ratchet: the not-a-constant label a constant the census reads, no name cut; nothing evaluated)     // 1343 -> 1405 (2026-11-02, the test-is-the-product plan's M10c item 8): OUR text as a side the verdict step RUNS -- the collector defers a VALUES text side (the step's ask, the origin the arm marked) and answers the arm a token, the appeal takes the texts it judges as parameters (TextAppeal), the step's judge reads our text off the side the database answered and computes the equality the arm computed, and one reader (oursText) gates every arm's actual side by its declared type (R16) where the walk evaluated it to learn it; the texts are the database's, nothing evaluated here that was not   // 1335 -> 1343 (2026-11-02, the test-is-the-product plan's M10c): the not-a-constant answer carries its reason (the side's kind and planned root) for the unplanned-assert census -- notAConstant and why read the check; a measurement, nothing evaluated   // 1254 -> 1335 (2026-11-01, the test-is-the-product plan's M10b): the arms' PLANNING ENTRY for the program road (plan: the arm run once under a collector, its two texts the verdict step's constant sides, its appeal the walk's own rows leg), the step's judge, and decide -- the one verdict site the arms' three policy sites folded into (the batch row, the step, the walk); the texts are constants and the rows leg is unchanged: nothing evaluated here that was not   // 1240 -> 1254 (2026-11-01, the test-is-the-product plan's M6): mayArm, a static superset of tryArm's gates, so the host checks leave an engine-text assert on the walk by a rule over the typed shape (R16); nothing evaluated   // 1239 -> 1240 (views stage 3, 2026-09-22: the TDG transcript takes the driver's view renderer — one argument threaded to the generator, no rule; 1248 -> 1239 cleanup move 4: the let-binding lookups and callee-name readers moved to Lets / Calls in the typed package)
            // NEW ROW (batch 59, 2026-09-04): the lineage-tree verdict arm —
            // the scanRelations sibling of SqlTextVerdicts: both prints
            // become rows through one DATABASE query (TREE_ROWS) and the
            // row lists compare; no value computation in Java.
            // NEW (same audit): the structural tree walker — replaces the
            // harness's private copy; verification CONSUMES two produced
            // sides, never produces a result
            // 295 -> 431 (V7 §8 leg 1 + user consolidation ruling
            // 2026-08-28): the GRID-CANON byte-channel policies land
            // with the OTHER grid comparison rules — row/cell canon
            // extraction, peer framing (separators only), the 2-ULP
            // grid gate (PureAsserts owns the tolerance), the alarm's
            // first-diff payload. Comparison layer (consumes two
            // sides, never produces a result — the header's
            // permanent-allowed class); the paired AssertVerdicts row
            // SHRANK 1525 -> 1401 in the same slice.
            // 431 -> 444 (charter §8.3b): TREE_MARKER decline-on-sight
            // at both TDS canon doors (markers are never comparable —
            // the F10 contract enforced where the cell is claimed) +
            // threading the chain's sortedness/form into the byte
            // channel's grid probe (the wobble burn — unordered grids
            // judge under the verdict's own declared row-multiset
            // policy). All comparison-layer judgment: consumes two
            // produced sides, never produces a result.
            Map.entry("test-runner/src/main/java/com/legend/testexec/HostJudgments.java", 624),   // 649 -> 624 (2026-11-29, the edition program's step 8, the burn-down list's A4: the rendered-text judgment deleted -- a relation's text is a String, compared by the equality; the user's ruling of 2026-11-29, "delete the product's old rendered-text path with step 8"); 659 -> 649 (2026-11-24, B3 step 4: the incidental-order row multiset deleted -- an assertEquals of rows with no defined order refused by the planner, OrderedAsserts, and made assertSameElements at the compatibility door); 660 -> 659 (2026-11-24, B3 step 2b: the rendered arm compares the two texts exactly, the run hook's renderedTexts deleted -- a shrink); 659 -> 660 (2026-11-24, B3 step 3, the user's rulings of 2026-11-24 on the catalog in legend-pure's words: a rendered text's NOT_EQUALS record carries both sides, as legend-pure's "X should not equal Y" prints them -- one argument more, its line wrapped; nothing evaluated); 662 -> 659 (2026-11-23, the audit of 8477c703, a shrink under the user's standing word for cleanups: a Variant cast to Any a Variant in its facts at planning, JudgmentFacts.sideType -- the host's own reading went); 659 -> 662 (2026-11-23, the user's word of 2026-11-23, "Yes approved, bump them", on the audit of c2217801's fixes: a Variant cast to Any read as the Variant it is compared with, as the database judge reads it); 656 -> 659 (2026-11-22, item 3's S4, the audit of 946d16f2, raised by the user's word of 2026-11-22 ("Java growth in product is okay but has to be managed carefully and thoughtfully with real reasons", then "Let's wrap up item 3" on the case-by-case table): contains by keys or identity, instanceOf by declared class; equals, sameElements and contains read their sides through one rule, asEqualSees); 663 -> 656 (2026-11-22, item 3's S4 tables, a shrink under the user's standing word for cleanups: a grid's rows written by the records' one row writer, AssertRecords.rowsText, liteRows gone); 666 -> 663 (2026-11-22, item 3's S4 step 3, a shrink under the user's standing word for cleanups: an unrolled element's own caller's message read through the run (BodyRun.message, the user's decision 4), and an element's failure framed at its index by the one helper both judges call (AssertRecords.atIndex), where each framed it itself); 670 -> 666 (2026-11-22, item 3's S4 step 2, a shrink under the user's standing word for cleanups: an equality's record chosen by AssertRecords.equality, the one choice both judges call); 674 -> 670 (2026-11-21, item 3, a shrink under the user's standing word for cleanups: the S2+S3 fixes' audit, the forAll-contains subset's failure the condition's record, not a contains record of its own); 679 -> 674 (2026-11-21, item 3, a shrink under the user's standing word for cleanups: S2, the host judge's failures records of the one catalog -- the words hook and its two forms gone); ratified by the user 2026-11-18 (PR #118); 680 -> 679 (2026-11-18, train 17 JudgingRules step 2, E-Java: the plan's rules gone from HostRules);   // 783 -> 680 (2026-11-18, census J29, E-Java: every failure's words asked of the run's HostWords -- lite's sentences LiteHostWords, legend-pure's the edge's EdgeHostWords; no lite flag); 788 -> 783 (2026-11-17, train 4: C5 step B's -1 and C1's -4 together, measured); 788 -> 784 (2026-11-17, census C1: the ruled rendered-text comparison asked of the run hook, RenderedTexts, its policy moved to the edge's UpstreamRenderedTexts); 633 -> 788 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the host judge's run half, from testplan/HostJudge (864 -> 237): the host lattice's judgment over the rows the plan read, the judgment record the plan's)
            Map.entry("test-runner/src/main/java/com/legend/testexec/HostSideShapes.java", 27),   // new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the host sides' row-count contract at run, from testplan/HostJudge)
            Map.entry("test-runner/src/main/java/com/legend/testexec/AssertRuns.java", 128),   // 129 -> 128 (2026-11-22, item 3's S4 step 4, a shrink under the user's standing word for cleanups: the listener's verdict call back on one line, the record read off the run's failure); 142 -> 129 (2026-11-22, item 3's S4 step 4, a shrink under the user's standing word for cleanups: the database judge's sentence rows deleted, every assert a typed row or a refusal by name); 143 -> 142 (2026-11-18, train 17 JudgingRules step 2, E-Java: its rules parameter);   // 208 -> 143 (2026-11-17, (b) of the orchestrator's order: the fused agreement path deleted: the agreement judge's held host half and its verdict of record went). new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the verdicts' run half, from testplan/AssertVerdicts (1789 -> 1536): a planned verdict step judged at its turn)
            Map.entry("test-runner/src/main/java/com/legend/testexec/AssertErrorRuns.java", 56),   // 66 -> 56 (2026-11-22, item 3's S4 step 4, a shrink under the user's standing word for cleanups: the database judge's sentence rows deleted, every assert a typed row or a refusal by name); 68 -> 66 (2026-11-22, item 3's S8, a shrink under the user's standing word for cleanups: an assertError expecting legend-pure's unraised text passes, Q-B -- the no-error and the message checks one rule each); 72 -> 68 (2026-11-21, item 3, a shrink under the user's standing word for cleanups: S2, assertError's failures records: the words hook and the line/column sentence outside the catalog gone); 68 -> 72 (2026-11-21, the BE audit 2's S3, stage B's BE: the inner assert's branch takes an error by its code, as the branch beside it does -- a run-time cell offset no longer escapes the arm, a refusal stays loud -- raised for the user's word in the BE PR); 64 -> 68 (2026-11-21, the BE audit of D, finding 6, stage B's BE: assertError catches every error upstream raises at run, as upstream's does, and a refusal stays loud -- raised for the user's word in the BE PR); 80 -> 64 (2026-11-18, census J29, E-Java: assertError's four failures worded by the run's HostWords, legend-pure's at the edge); 70 -> 80 (2026-11-17, isolated BOTH and #28, the orchestrator's ruling: lite's sentence table beside the compat words; C1 moves the compat half to the edge and re-pins DOWN). new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): assertError's run half, from testplan/AssertVerdicts: the planned failure compared with the raised one)
            Map.entry("test-runner/src/main/java/com/legend/testexec/SideShapes.java", 285),   // 286 -> 285 (2026-11-20, stage B's B1: the no-rows refusal raised as its record, testexec.SizeRefusal; no size words); 287 -> 286 (2026-11-17, C-2's corpus fix: the null-cell wire token decoded at read, SideShapes; Equality meets no sentinel)
              // new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): a side's row-count and shape contract at run, from TestPlanner's Moved and AssertVerdicts: counting rows, never computing a cell); 279 -> 287 (2026-11-12, the C4 exec-id item, B3's check): the cardinality holder hands on answers() and execution() to the sink it holds -- two delegating methods, no value computed -- so the door's execution id reaches a writer under it
            // BACK IN THIS LEDGER at its new path (2026-11-30, step 9's S0, the PR #141 audit's finding 9: slice 1 moved the
            // file out of core/src/main and dropped its pin, so the evaluator stopped being bounded; a pin moves with its
            // file, never down because the file left a scan): 199 at the old path when it left the scan; 203 measured at the new one: it GREW by 4 while no guard bounded it
            Map.entry("compatibility/test-harness/src/main/java/com/legend/edge/SqlTextRuns.java", 203),
            // (core/src/main/java/com/legend/edge/SqlTextRuns.java, 199: EVICTED WHOLE from the product's sources -- 2026-11-26, the edition program's step 9, slice 1: the appeals' decision after the run is test machinery, moved unchanged to the testonly //core:edge_harness (core/src/edge_harness), out of this register's scan; a guard moving down only. Its history: 214 -> 199 (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down"): the database judge's row appeal deleted); 220 -> 214 (2026-11-18, train 17 JudgingRules step 1, E-Java: the edge's hook always appeals a failed text, the rules' check deleted); MOVED (2026-11-17, census C2: the referee and the appeals moved to the edge (the orchestrator's P1+P2)). 224 -> 220 (2026-11-11, B2d.2 of the total-wall program: the TDG appeal's case deleted with its kind; nothing evaluated)   // 233 -> 224 (2026-11-09, mutable static state: the census suspend toggles around the appeal's runs deleted with SqlTypeCensus, a dead census; nothing evaluated)   // new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the engine-text appeal decided after the run, from testplan/SqlTextVerdicts (1491 -> 1259)))
            Map.entry("test-runner/src/main/java/com/legend/testexec/DatabaseVerdicts.java", 23),   // 36 -> 23 (2026-11-22, item 3's S4 step 4, a shrink under the user's standing word for cleanups: the database judge's sentence rows deleted, every assert a typed row or a refusal by name); 38 -> 36 (2026-11-22, item 3's S4 step 2, a shrink under the user's standing word for cleanups: a typed row's verdict asks AssertRecords.ofTypedRow, the one choice of a failure's record the host judge makes too, and the lenient column's census, planned false since A4, is gone); new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the database judge's verdict over its row, from testplan/DatabaseJudge (819 -> 790))
            Map.entry("test-runner/src/main/java/com/legend/testexecutionplan/Verdicts.java", 77),   // 80 -> 77 (2026-11-23, a shrink, the final audit of c758fe95: fail(String) moved to the edge, SqlTextReferee, its one caller once the database judge planned no sentence); 93 -> 80 (2026-11-21, item 3's S2, a shrink under the user's standing word for cleanups: a failure raised as its record, fail(ErrorRecord), +2; firstTextDiff moved to the edge's referee, its one caller, -15); 98 -> 93 (2026-11-18, J33 narrowed: scalarString moved to the edge's SqlTextReferee, with AssertConditions.fromWrapped's two overloads); 113 -> 98 (2026-11-18, J33: the referee's golden-text helpers textsDiffer, stripChainedPlanWarning and isPopulationGolden moved to the edge's SqlTextReferee); 151 -> 113 (2026-11-17, census C5's Verdicts row, closed by E-Java: repr and pureText deleted, legend-pure's date text the edge's UpstreamDateLiteralTexts); 148 -> 151 (2026-11-16, W8 of docs/records/d-plan-2026-11-16.md: legend-pure's text of a date, pureText, the judges' own printer where PureDateLiteral.toString wrote it until then -- the minute rule moved, nothing evaluated)   // new (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the shared value spelling (repr, wireId) from testexec/PureAsserts (257 -> 218), read by planning's messages and the run's judges)
            Map.entry("test-runner/src/main/java/com/legend/testexec/TdsCompare.java", 107));   // 236 -> 107 (2026-11-17, census C1: the compatibility rules' rendered-text comparison moved to the edge's UpstreamRenderedTexts); 235 -> 236 (2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): one import line: the judged side's type is the test plan's library's, com.legend.testexecutionplan.TypedSide; nothing evaluated)   // 350 -> 235 (2026-11-07, P1: the host judge's byte channel deleted -- a canon rider built and declined at run since the plan path's step 6, 2026-10-18, the dual verdict it fed, its canon framing, its census and the grid canons it read; nothing evaluated, nothing judged differently)   // 346 -> 350 (2026-11-05, the exact-comparison report (the user's ruling S15/S132, 2026-11-05: clean mode compares Floats exactly, measured first): a print under -Dlegend.diagnostics=judge-declines where the 2-ULP tolerance, not equality, decided a verdict; a measurement, nothing evaluated)   // 207 -> 346 (2026-11-03, the user's ruling "no sort can be multiset compare" restored: grids' row multiset unless the actual side is sorted, renderedText with its line / token multiset and cell rule, ordLeniency, as at de641baf (344) plus the per-side column kinds kept (+2); judgement only, nothing evaluated)   // 344 -> 207 (2026-11-03, the user's ruling: never more lenient than upstream -- the multiset, rendered-text, cell-pool, unordered-JSON and stamped-kind paths deleted)   // 343 -> 344 (2026-10-31, the seam program's S4a): the import of CanonRider, the lowering's now; nothing evaluated   // in judge since 2026-10-30 (D71)   // 366 -> 343 (2026-09-20, one float rule: the printed-precision cell tolerance DELETED; cellEquals delegates to Equality.withinTwoUlp)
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
                        4});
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
                    // (TESTEXEC_CLASSES below: PureAsserts, TdsCompare, Equality, CanonicalForm, CanonicalDivergence,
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

    /** THE JUDGE PACKAGE is a CLOSED REGISTER (D71, 2026-10-30, the seam-and-wall program's B1): the verdict layer
     * out of exec -- the host lattice, the grid compare, the canonical instruments, the verdict batch, the referee,
     * the judges' collected side, the rider, the instance ids, the censuses, the listener. Reachable only from the
     * verdict seam (ArchitectureTest.hostVerdictIsReachableOnlyFromTheVerdictSeam); a NEW class here is a new place
     * Java judges a value and registers consciously. Exact in both directions. */
    private static final java.util.Set<String> TESTEXEC_CLASSES =
            java.util.Set.of(
                    "PureAsserts.java", "TdsCompare.java",
                    "Equality.java",
                    "CanonicalForm.java", "CanonicalDivergence.java",
                    // the judged side's column and row, exec's until D72 (2026-10-30)
                    // 2026-11-08 (the plan-as-data design's step 5): the database judge's root loop run from the plan --
                    // the batch's planned half's run, moved: each row judged by the function the caller hands, the
                    // census and listener protocol as before; no value produced (it leaves for testexec at step 10)
                    "RootLoops.java",
                    // 2026-11-08 (the plan-as-data design's step 0): a body's verdict ids, one counter per body -- planning
                    // state that names each verdict of the plan; it produces no value and compares none (it leaves for
                    // testplan with the planners, step 10)
                    // 2026-11-08 (the plan-as-data design's step 2): a planning failure to the test plan's data and back
                    // at its turn -- the exception's class and message carried, no value produced or compared (its two
                    // halves leave for testplan and testexec at step 10)
                    // 2026-11-08, the plan-as-data design's step 3 (docs/PLAN_AS_DATA_2026_11_07.md 2.8): the reader of a test plan's side on demand (a verdict's message, where it fails) -- the
                    // judges' type, the side being the test plan's; it reads, it computes nothing
                    "SideReader.java",
                    // CanonRider.java left for the lowering 2026-10-31 (the seam program's S4a): the canon wrap's outcome,
                    // written by CanonicalRenderSql's caller where a side is planned and read by the judges
                    // InstanceIds.java left for the planner 2026-10-31 (the seam program's S2g): the site-id minter is
                    // planning state (the lowering mints ids from it), the planning half of the body's environment
                    // SqlTypeCensus.java and PrimitiveCensus.java deleted 2026-11-09 (the full audit, no mutable static
                    // state): neither had a feeder -- their probe and record lost their last callers -- so every count
                    // read zero; the PCT gates that pinned them were dead gates
                    // (SqlReplayReferee.java moved to the edge: 2026-11-17, census C2: the referee and the appeals moved to the edge (the orchestrator's P1+P2))
                    // 2026-11-07, P1.2 (the goals of record: a compatibility appeal is decided after the body's run):
                    // whether the assert being judged carries a caller's message, so an appeal held under it is refused
                    // by name if it fails (the message is unread after the run) -- a flag, no value judged
                    // 2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the judge package is the
                    // test's run, testexec. The judged side, its column and row, the listener and the failures went to the
                    // test plan's library (data the plan carries); the verdict batch and its ids to the test's planner;
                    // CallerMessage was deleted with the thread-local state (the flag is the run record's). Joining them,
                    // the driver's run classes and the run halves of the classes that held both halves until slice 5:
                    // the run's entry and sink (TestRunner, Answer), the run record (BodyRun), the held appeals and their
                    // decision after the run (Appeals, SqlTextRuns), the judges' run halves over rows the database read
                    // (HostJudgments, AssertRuns, AssertErrorRuns, DatabaseVerdicts, SideShapes, HostSideShapes), the
                    // the plan's run (TestRun; the agreement rule, AgreementArm and AgreementRuns, went: 2026-11-17, (b) of the orchestrator's order: the fused agreement path deleted). They judge rows the plan
                    // read, compute nothing the database did not, and reach no planning library
                    "TestRunner.java", "BodyRun.java",
                    // (2026-11-17, census C2: the referee and the appeals moved to the edge (the orchestrator's P1+P2): Appeals.java and SqlTextRuns.java moved there) the run's hook in the
                    // referee's slot -- signatures, and the product's refusal, which judges nothing
                    "EdgeRun.java", "EdgeHearing.java", "NoEdgeRun.java",
                    // (RenderedTexts.java, whether a rendered text that differs from its golden is held, census C1,
                    // 2026-11-17: deleted 2026-11-24, B3 step 2b -- the two texts are the verdict on every route)
                    // the host judge's behaviours the run hook answers, and the plan's rules carried with them (census
                    // C1's step 2c, 2026-11-17): signatures, lite's form and a record; nothing evaluated
                    "HostForms.java", "HostRules.java",
                    // the product's forms of the two run-hook kinds, classes of their own (GUARD's C.9, 2026-11-17)
                    "LiteHostForms.java",   // (LiteRenderedTexts.java: deleted 2026-11-24, B3 step 2b)
                    // the host judge's failed asserts as records of the one catalog (census J29's HostWords and
                    // LiteHostWords until 2026-11-21, item 3's S2: the hook and its two forms went, lite's form renamed
                    // AssertRecords) -- each a record of the verdict's facts, nothing decided
                    "AssertRecords.java",
                    "HostJudgments.java", "AssertRuns.java", "AssertErrorRuns.java", "DatabaseVerdicts.java",
                    "SideShapes.java", "HostSideShapes.java", "TestRun.java",
                    // 2026-11-20, stage B's B1 (errors as records): a required side's or answer's refusal of no rows,
                    // raised as its SIZE_NOT_MULTIPLICITY site's record; nothing evaluated
                    "SizeRefusal.java",
                    // 2026-11-17 (isolated BOTH, the orchestrator's ruling): each judge's plan run alone and the two
                    // runs' verdict texts compared (IsolatedRun: it compares, evaluates nothing); the host judge's lite
                    // text of a value it read (LiteWords, LiteText's twin in SQL)
                    "IsolatedRun.java", "LiteWords.java",
                    // (JsonDocument.java, the host judge's Variant document, registered 2026-11-23 and deleted the same
                    // day: register S401 ruled by the user, "Okay" -- two whole Variants refused by name at planning)
                    // (MintedPlan.java, the executions a door minted for one run, went 2026-11-12 with the user's ruling:
                    // one execution id per plan run)
                    "package-info.java");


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
                    // the test runner's root, TEST_RUNNER_ROOT_CLASSES, since step 9's S5, 2026-11-30 -- they moved there)
                    // (ExecutionIds.java, the test door's mint of one id per execute(), went 2026-11-12 with the user's
                    // ruling: one execution id per plan run -- the door mints the run's id itself)
                    "package-info.java");

    /** THE TEST RUNNER'S ROOT, closed (step 9's S5, 2026-11-30: the test body's two doors, moved from the core's root
     *  package's folder to test-runner/src/main/java/com/legend). 2026-11-09, slice 5 (the user's word: "split the
     *  door"): the test body's door, its own library beside the product's -- a body planned by the test planner, its
     *  plan run by the test runner; it holds no logic (theDoorsHoldNoLogic; SystemArchitectureTest.theDoorsOnlyCompose). */
    private static final java.util.Set<String> TEST_RUNNER_ROOT_CLASSES =
            java.util.Set.of("ExecuteOptions.java", "TestExecution.java");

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
                    "Edition.java", "LiteEdition.java",
                    // the body driver's planning helpers (the seam program's S2g, 2026-10-31): the body planner (the
                    // statement resolver, the Lowerer and the plan-preparation ladder, a value's road to its body),
                    // the engine's plan text (EnginePlans, EngineText, PlanEnvelope, SqlTextInputs), the handles' and
                    // activities' rows (PlanAllocations, AggAwareActivities) -- planning work, no session, moved from
                    // the driver with no rule changed
                    // (EnginePlans, EngineText and PlanEnvelope left for the edge 2026-11-16, W9's planner half; the planner
                    // names upstream's plan text as the style's facet, UpstreamPlans: an interface and its lazy routine
                    // table, no text of upstream's)
                    "BodyPlanner.java", "UpstreamPlans.java",
                    // the lazy routine table, moved off UpstreamPlans 2026-11-17 (the terminal-hook criteria: a hook is
                    // signatures only): the same table, asking the facet when called; planning, nothing evaluated
                    "PlanTextRoutines.java",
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
                    // an execute's routing activity text, a two-form hook of the plan style (J5 of the edge audit,
                    // 2026-11-17): signatures only, the product's form none, the edge's legend-engine's print
                    "RoutedQueries.java",
                    // a serialized root's string-entry value, a two-form kind of the plan style (train 17 item 2,
                    // 2026-11-18): signatures, and the product's form a refusal by name; nothing evaluated
                    "ExecutedValues.java", "RefusedExecutedValues.java",
                    // an execute's activity SQL, a two-form hook of the plan style (J40.PlanStyle, 2026-11-18): signatures
                    // only, the product's form lite's own SQL (PlanAllocations), the edge's legend-engine's text
                    "ActivityTexts.java",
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

    /** THE DRIVER, closed (step C, D73, 2026-10-30): the execution side's machinery behind the root's two execution
     * doors -- the body driver and compiler, the judges' arms and their plans, the seeds and loads, the schema probes,
     * the graph's system database. The one layer holding a compiled model and a session at once; the body driver is
     * the execution door's alone ({@code ArchitectureTest.theDriverHasOneCaller}); no JDBC
     * ({@code theBodyDriverAndTheJudgesHoldNoJdbc}). Every file registers at birth with its tenet argument; the line
     * ledger above still ratchets the named evaluators. Exact in both directions. */
    private static final java.util.Set<String> TESTPLAN_FROM_DRIVER =
            java.util.Set.of(
                    "JudgePlans.java",
                    // (AgreementAsserts.java and the agreement judge's run from the plan went: 2026-11-17, (b) of the orchestrator's order: the fused agreement path deleted)
                    // 2026-11-08 (the plan-as-data design's step 8b): the appeals a test plan's verdicts name, by verdict
                    // (the plan's extensionsByVerdict, built from the arms' planned records) and by number at run; a
                    // walk over the plan's data, nothing evaluated
                    // (2026-11-17, census C2: the referee and the appeals moved to the edge (the orchestrator's P1+P2): AppealsByVerdict folded into NumberedExtensions) the edge's records by
                    // number, opaque, and the plan's extensionsByVerdict built from them; nothing evaluated
                    "NumberedExtensions.java",
                    // an assert under an if (the asserts-as-plan-nodes program, step 4, 2026-11-04): a branch
                    // statement's parts read from the typed tree -- its condition, each side a statement a judge plans
                    // or a constant -- so each side is planned as a body of its own by the same judge's planner, the
                    // branch a plan node the runner takes one side of. Reads the tree; plans nothing itself, sends
                    // nothing, evaluates nothing
                    "AssertBranch.java",
                    // the run's reader while a moved body's sink judges (the walk deletion's step 3, 2026-11-06): the
                    // program's own SideReader published for the judgment, so a compatibility appeal reads the rows
                    // planned with its assert inside the body's run and never starts a run of its own. A scoped slot;
                    // sends nothing itself, plans nothing, evaluates nothing
                    // 2026-11-07, P1.2 (the goals of record, G4/G5: a compatibility appeal plans and runs its own
                    // statements after the body's run, never through the body's reader): a body's held appeals --
                    // held at their asserts while the run goes on, the listener's reports kept back, then decided in
                    // order, each planned side read as a plan of its own on the body's sessions. Plans nothing, sends
                    // through the runner, judges nothing itself (the appeal's judgment is SqlTextVerdicts')
                    // 2026-11-07, register S144 (the user's ruling, option 2): assertJsonStringsEqual's two texts as
                    // both judges read them -- strict JSON in lite's own runs, upstream's json-simple 1.1.1 grammar
                    // under the compatibility rules. Reads text into values; judges nothing, sends nothing
                    // the host judge's sides as a verdict step's base (the seam program's S2f, 2026-10-30): plans the
                    // arm's sides, hands them to the runner as one verdict's base and carries the rows back by
                    // position; judges nothing (D7: the host judge is the receiver's exception, never in the plan)
                    "HostSides.java",
                    // the database judge's asserts planned before the program (the test-is-the-product plan's M7,
                    // 2026-11-01): the body walked under a COLLECTING verdict batch (each arm's verdict statement
                    // deferred, nothing sent), the batch planned at each segment's close (VerdictBatch.plan: the fused
                    // statement composed as the walk composes it) and placed as the segment's verdict groups; the
                    // router's sink hands the rows back and the batch's own root loop judges (the walk's census and
                    // listener protocol). Plans only; sends nothing; judges through the batch's seam
                    "DatabaseAsserts.java",
                    // the host judge's asserts planned before the program (the test-is-the-product plan's M6, B3,
                    // 2026-11-01): each statement-root assert of an assert program classified (AssertVerdicts.planHost)
                    // and its sides planned (HostSides.plan) with the walk's let prefix and environment, handed to the
                    // test library as the verdict step at the assert's turn (TestDoor.Asserts); a planning failure a
                    // planned raise at that turn (R14). Plans only; sends nothing, counts nothing, judges nothing (the
                    // router's sink judges at the step through AssertVerdicts' seam)
                    "HostAsserts.java",
                    // 2026-11-17, the orchestrator's (1) (host side batching, the isolated pair's speed): consecutive
                    // host asserts' sides planned as ONE statement of the host plan -- a UNION ALL of one branch per
                    // side, the lowering's HostSideBatch -- each side a batched cell of it. Plans only; sends nothing,
                    // judges nothing (the host judge reads the cells as it reads a side's own rows)
                    "HostSideBatching.java",
                    // 2026-11-30, step 9's S10: the batch statement itself, the lowering's until then -- a UNION ALL of
                    // one branch per side, each side's columns and a typed slot for the others', written as MIR; the
                    // dialect renders it. Plans only; sends nothing, evaluates no value, judges nothing
                    "HostSideBatch.java",
                    // the host judgment as DATA (the test-is-the-product plan's M8a, 2026-11-01): one sealed record per
                    // host comparison, carrying the facts the comparison needs beyond the rows -- a side's static type
                    // and kind class, the key trees and the subtype relation, the byte gates, the flat and order
                    // facts -- every one read from the typed tree and the model when the arm is PLANNED; the sink
                    // holds no typed tree, no let prefix, no model, no closure. Data: it evaluates nothing (Keys.resolve
                    // reads the wire's classifiers to pick the planned key tree, a selection, never a computation)
                    // HostJudgment.java left for the test plan's library 2026-11-08 (step 4): the judgment as the plan's
                    // data; its planning facts are JudgmentFacts' (below), its key-tree selection the host judge's
                    "AssertErrorNative.java",
                    // 2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): the judgment's facts read at planning from the typed tree and the model
                    // (a side's facts, its kind class, the key trees) into the test plan's vocabulary; nothing evaluated
                    "JudgmentFacts.java",
                    // 2026-11-08, the plan-as-data design's step 4 (docs/PLAN_AS_DATA_2026_11_07.md 2.2): the body's engine-text appeals by number, planning's registry
                    // (since step 8b the plan carries those its verdicts name); it holds and hands back, it decides nothing
                    // (EngineTextAppeals.java renamed NumberedExtensions: 2026-11-17, census C2: the referee and the appeals moved to the edge (the orchestrator's P1+P2))
                    // 2026-11-16 (W9's judge half, E-Java; the orchestrator's ruling): the plan style's test-planning
                    // facets -- the closed list of their kinds, and the engine-text assert's arm, an interface the edge
                    // answers; declarations, nothing evaluated
                    // (PlanStyleFacets.java: left for the edge, 2026-11-30, step 9's S3 -- its one reader, PureText)
                    "EngineTestText.java",
                    // the engine-text hook's records and its gates' asker, top-level since C4 (2026-11-17, the
                    // orchestrator's ruling: EngineTestText bare): the ask, the answer, the collector and batch hooks,
                    // data and signatures (the not-a-constant signal went to the edge's collector, train 17,
                    // 2026-11-18); the gates ask the style's capability first
                    "TextAsk.java", "TextPlanned.java", "TextCollector.java",
                    // (BatchTexts.java: gone 2026-11-19, A4 of the compatibility program, stage A ratified by the user
                    // 2026-11-19; moved down by the user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down")
                    // -- the database judge's text collector)
                    "EngineTextGates.java",
                    // the database judge's static gate, the engine-text hook's answer for its own comparisons (J41,
                    // 2026-11-18; census C3's TextsHeld until then): a record of three facts, nothing evaluated
                    "DatabaseGate.java",
                    // (CrossKindNumbers.java, RenderedTextRule.java, DateLiteralTexts.java and their product forms
                    // LiteCrossKindNumbers.java, LiteRenderedTextRule.java, LiteDateLiteralTexts.java: gone 2026-11-19,
                    // A4 of the compatibility program, stage A ratified by the user 2026-11-19; moved down by the
                    // user's ruling of 2026-11-19 ~20:45 ("Approved to move guards down") -- the host judge is the only
                    // judge in compatibility, so the database judge asks no style for a comparison rule)
                    // (FailureWords.java, LiteFailureWords.java: gone 2026-11-18, census J29 -- the database judge's words
                    // are the lowering's two-form VerdictWords kind, lite's form LiteVerdictWords)
                    "AssertVerdicts.java",
                    "HostJudge.java", "DatabaseJudge.java",
                    "VerdictArm.java",
                    "BodyDriver.java",
                    // the test door's router (the test-is-the-product plan's M5, R16, 2026-11-01): a body of a moved
                    // class (testplan/BodyClass) planned whole and run as one plan, every other walked; it plans
                    // nothing itself and evaluates no value (the ledger's texts are the plan's, recorded as they
                    // ran). Since M5f (2026-11-01) it holds on a moved body's answer the row-count contract the walk
                    // holds (com.legend.testexec.SideShapes.holding: at most one row, at least one, exactly one for a to-one reader),
                    // counting rows, never computing a cell -- the D30 residue until the plan carries the contract
                    "TestPlanner.java",
                    // 2026-11-11, B2d.2 of the total-wall program (docs/TOTAL_WALL_START_HERE_2026_11_11.md §5.2, the
                    // generator design the user approved 2026-11-10): a body's generateTestData planned before the body
                    // is classed (TestDataPlanner's one read-only statement), its sqls the fetch texts as constants, its
                    // dataCsvString the statement's cell read where it stands; planning only, it rewrites the typed
                    // body, sends nothing and evaluates no value (the database answers the text)
                    "GeneratedTestData.java",
                    // 2026-11-08, the plan-as-data design's step 3 (docs/PLAN_AS_DATA_2026_11_07.md 2.8): a test plan run -- lowered to the runner's program, each verdict step read as its judge
                    // asks through the callback and handed to the judges; it reads and hands on, it decides nothing
                    // ConnectionLets.java left for the planner 2026-10-31 (the seam program's S2b: a let's read analysis)
                    // KindClass.java left for the test plan's library 2026-11-08 (step 4): a side's kind class is plan data
                    "LiteralFold.java",
                    // AggAwareActivities, PlanAllocations, PlanEnvelope, SqlTextInputs and EngineText left for the
                    // planner 2026-10-31 (the seam program's S2g: planning work, PLANNER_CLASSES above)
                    "SeedSqlForms.java",
                    // SqlTextVerdicts.java left for the edge 2026-11-16 (W9's judge half, S2c: the engine-text arm is
                    // upstream's); the test planner reaches it through its facet, and it the test planner through the
                    // facade -- one public class, nothing evaluated: each method forwards one call
                    "EngineTextPlanning.java",
                    // CsvLoad.java deleted 2026-11-07 (I2: the walk's loadCsvToDbTable arm; the load is a plan step)
                    // the schema probes (D71) and the graph's system database (D72), out of exec; ColumnProbe deleted
                    // 2026-10-30 (the seam program's S3a: a cast-named pivot's columns are the compiler's, F10);
                    // WireProbe and GridProbe the same day (S3b, S3c: the canon asks the value in the statement; a raw
                    // grid's columns are the ones its result reports)
                    // DynamicPivot.java deleted 2026-10-31 (the seam program's S3a: a dynamic pivot keyed where planned)
                    // 2026-11-09, slice 5 (docs/PLAN_AS_DATA_2026_11_07.md, "Slice 5: the spec"): the driver package is
                    // deleted. Its planning classes above are the test's planner's (testplan); its run classes went to
                    // testexec, the system database holder to exec, the compatibility JSON reader to the test plan's
                    // library, and RunReader was deleted with the thread-local state (the reader is the run record's).
                    // Joining them: its options (PlanningOptions), and the verdict batch and its ids from the judge
                    // package -- planning only, nothing evaluated, no session. (ActivityComments, planning's activity
                    // comment, left 2026-11-12 with the execution id as upstream: an inline execute's activity is an
                    // execution of its own, its stamp named by its call site, BodyDriver.inlineStamp)
                    "PlanningOptions.java", "VerdictBatch.java", "VerdictIds.java");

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
                    // Batcher fills and flushes them; Collector collects a whole result into memory, a test helper and
                    // the judges' writer, never a production method. No value is computed or compared
                    "ResultSink.java", "Batch.java", "Batcher.java", "Collector.java",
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
                    "Output.java");

    /** The other funnel packages (documented-debts 2026-08-18,
     * audit item 9's remainder): server and testdatagen could touch JDBC
     * under F1.3's package exemption (gone 2026-10-30, D69: the funnel exempts the JDBC census register's classes
     * only; testdatagen left 2026-10-29), so their class lists close the same way exec's does; the result package
     * (2026-10-28) closes as the edge where every value becomes text. */
    private static java.util.Set<String> union(java.util.Set<String> a, java.util.Set<String> b) {
        java.util.Set<String> out = new java.util.TreeSet<>(a);
        out.addAll(b);
        return java.util.Collections.unmodifiableSet(out);
    }

    /** The folder registers from their (folder, files) pairs: Map.of holds ten pairs, and step 9's S5 (2026-11-30) made
     *  twelve (the test runner's root, and the compatibility harness's folder in two). */
    @SuppressWarnings("unchecked")
    private static java.util.Map<String, java.util.Set<String>> registers(Object... pairs) {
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
                    "test-runner/src/main/java/com/legend", TEST_RUNNER_ROOT_CLASSES,
                    // THE COMPATIBILITY EDGE'S TEST HARNESS (2026-11-30, step 9's S0, the PR #141 audit's finding 9: the 15
                    // files slice 1 moved out of core/src/main left the edge's register below with a note, and no register
                    // read them since; registered by their folder, the same rule: a new file is a conscious entry). Step
                    // 9's S2 and S3 (2026-11-30) brought fifteen more from the edge's product sources (the harness's
                    // styles and the corpus's two dialect hooks; the SQL-text assert's arm, the test-body door, the printed
                    // sides, the third audience), each registered where it landed with what its row in the edge's
                    // register said: a typed tree read or rewritten, a record, a planned text, nothing run and no value
                    // computed. Step 9's S5 (2026-11-30) moved the folder in two, and each half is its own register:
                    // the tests' harness (testonly) --
                    "compatibility/test-harness/src/main/java/com/legend/edge", java.util.Set.of(
                            "Appeal.java",
                            "AppealJson.java",
                            "AppealRun.java",
                            "Appeals.java",
                            "CompatEdge.java",
                            "EdgeCodec.java",
                            "EdgeEngineTestText.java",
                            "EffectTexts.java",
                            "EngineTextJudgment.java",
                            "HarnessText.java",
                            "NotAConstant.java",
                            "PlannedAppeals.java",
                            "RawLedger.java",
                            "RawSqlBoundary.java",
                            "RefereeLoad.java",
                            "SqlReplayReferee.java",
                            "SqlTextReferee.java",
                            "SqlTextRuns.java",
                            "SqlTextVerdicts.java",
                            "StableScanOrder.java"),
                    // -- and running a legend-engine project's own tests (product by the user's D12: "Yes running engine
                    // user tests is product"): the test-body door, the printed sides and the replay gates it reads, the
                    // compatibility host forms, the third audience, and legend-engine's service test runner
                    "compatibility/test-runner/src/main/java/com/legend/edge", java.util.Set.of(
                            "CompiledPureHostForms.java",
                            "EngineProjectAudience.java",
                            "EngineSubstitutes.java",
                            "EqualToJson.java",
                            // 2026-11-30 (step 9's S10): the lineage-tree golden's two branches, out of the test
                            // runner's AssertVerdicts to the compatibility door -- a text over the typed tree, nothing
                            // evaluated
                            "LineageTreeLines.java",
                            "PrintedSides.java",
                            "ReplayGates.java",
                            "ServiceTestRunner.java",
                            "TdsObjectsWriter.java",
                            "UpstreamPrints.java",
                            "UpstreamTestBodies.java"),
                    // THE COMPATIBILITY EDGE (phase D; registered 2026-11-15, the D part 1 audit's S6: it had escaped
                    // the registers since D1.0b): upstream's spellings, routes and texts over the product -- parse,
                    // plan and print; no connection, no JDBC, no value computed (the JDBC funnel rules hold its jar).
                    // One named exception since 2026-11-26, PrintTail.java below: it computes over a text the edge
                    // itself printed, by the user's words of that day
                    "core/src/main/java/com/legend/edge", java.util.Set.of(
                            // the plan style's closed list of facet kinds (2026-11-30, step 9's S3: moved from testplan, its
                            // one reader PureText) -- declarations, nothing evaluated
                            "PlanStyleFacets.java",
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
                            // 2026-11-18, L10: legend-engine's WHERE conjunct zones, moved from lowering.WhereMerge (and the
                            // DISTINCT-key subselect's zone order, from sql.ExistsJoins); its own order, nothing evaluated
                            "EngineWhereZones.java",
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
                            // the edition's table at legend-engine's door (the edition program's step 2, 2026-11-25):
                            // per native, which product native's rule lowers a call, by its stamp, the statement's
                            // flags, its operand's static multiplicity and the statement's database -- data, no SQL,
                            // no value computed
                            "EngineTable.java",
                            // 2026-11-26 (the edition program's step 6, slice 6.2, the user's rulings of 2026-11-26
                            // ~23:10): where equal numbers of different types land at the two compatibility doors --
                            // UpstreamTies, a map from a function to the name of a rule the lowering holds, and
                            // PureTable, legend-pure's door's edition and table, whose only rows are that map. Data:
                            // no SQL, no value computed, nothing read from a row
                            "PureTable.java", "UpstreamTies.java",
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
                            // legend-engine's plan variables in a statement (J28 of the edge audit, 2026-11-17):
                            // the relations it reads and does not define, read off the MIR; decides nothing
                            "PlanVariables.java",
                            // legend-engine's RelationType JSON and a column's engine type and relational spelling,
                            // moved from com.legend.plan (Phase 6's C, 2026-11-17, the orchestrator's approved method
                            // list): spells a compiled type, decides nothing
                            "UpstreamRelationType.java",
                            // legend-engine's in-collection temp-table protocol text and legend-pure's source printer
                            // for a plan's PureExp lines, moved from com.legend.plan (Phase 6's C, 2026-11-17): spell
                            // the plan's text, decide nothing
                            "InProtocol.java", "PurePrint.java",
                            // legend-engine's planTestDataGeneration plan text over the generator's fetches (Phase 6's
                            // B13, 2026-11-17, moved from testdatagen's printer): spells the generator's data, decides
                            // nothing
                            "TestDataPlanText.java",
                            // legend-engine's planTestDataGeneration shape as data, the fetch tree and its view walk,
                            // moved from testdatagen.TestDataGenerator (J6 of the edge audit, 2026-11-17): plans the
                            // generator's fetches for the edge's text, decides nothing, runs nothing
                            "TestDataFetches.java",
                            // EngineTextDialect.java (legend-engine's text dialect type, here since Phase 6's B3,
                            // 2026-11-17) left 2026-11-19 with its printers (A2 of the compatibility program, CP-4) (a
                            // guard moving down only: approved by the user 2026-11-19 ~20:45 ("Approved to move guards
                            // down"))
                            // (RawLedger.java, the referee's raw-SQL ledger moved from sql.dialect's RawSqlBoundary by
                            // Phase 6's B4 (i), 2026-11-17: left for the harness, 2026-11-26, the edition program's step 9, slice 1)
                            // legend-engine's result envelopes (tdsBuilder, classBuilder, the json builder), moved from
                            // lowering.JsonEmission (Phase 6's B5, 2026-11-17): composes the envelope's SQL from the
                            // product's parts, decides nothing
                            "EngineResultEnvelopes.java",
                            // the two-form hook DateTimeTexts' edge form (census B9, 2026-11-17): names legend-pure's
                            // DateTime node, decides nothing
                            "EdgeDateTimeTexts.java",
                            // the two-form LoweringForms kind's edge forms (the audit's K5, 2026-11-17): legend-engine's
                            // plain raises (B7's census class A), a view nested and a wire cast left to the reader --
                            // picks a lowered shape, planning work, no session, no value computed
                            "EdgeLoweringForms.java",
                            // the two-form DatabaseSettingsForm kind's edge form (the audit's J22, 2026-11-17): legend-engine's
                            // database settings as data -- no session, no statement, no value computed
                            "EngineDatabaseSettings.java",
                            // legend-engine's plan-template parameters, the edge's own table (the audit's J31, 2026-11-18):
                            // names, kinds and template functions as data -- no session, no statement, no value computed
                            "EngineParams.java",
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
                            // switch it on)
                            // legend-engine's answers moved from com.legend.result and com.legend.server (W8 of
                            // docs/records/d-plan-2026-11-16.md, 2026-11-16): its pure/v1 writer (spells, decides
                            // nothing), its receivers through the run's Output.Rows, and the host's plan and answer
                            // halves (plan and write only; no connection, no JDBC); and legend-engine's and legend-pure's
                            // text of a cell, moved from result.CellText (spells, decides nothing:
                            // WriterCarriageGuardTest registers its representation operations)
                            "PureV1Writer.java", "EngineAnswers.java", "HostAnswers.java", "Presenter.java",
                            // legend-engine's plan text, moved from com.legend.planner (W9's planner half, 2026-11-16):
                            // planToString/toSQLString, a toDDL statement, a $plan handle's node model, an execute's
                            // activity SQL -- planning work, no session; the style's UpstreamPlans facet
                            "EnginePlans.java", "EngineText.java", "PlanEnvelope.java", "EngineAllocations.java",
                            // legend-engine's plan printer and model, moved from com.legend.plan (J4/K3 of the edge
                            // audit, 2026-11-17): its plan text, support functions, enum forms, precise types, the
                            // relational mapper's renames, its node and connection records, and a $plan handle's rows
                            // from them (EnginePlanRows, moved from plan.PlanRows) -- planning work, no session; spells,
                            // decides nothing
                            "PlanText.java", "PlanSupportFunctions.java", "PlanEnumForm.java", "PreciseTypes.java",
                            "RelationalMapperRenames.java", "PlanNode.java", "PlanConn.java", "EnginePlanRows.java",
                            // legend-engine's AggregationAwareActivity, the routed query's print, moved from the
                            // planner (J5 of the edge audit, 2026-11-17): the edge's form of the two-form RoutedQueries;
                            // spells a routed chain, decides nothing
                            "AggAwareActivities.java",
                            // legend-engine's sentence of a query store's refusal (the P2 checkpoint audit's M2,
                            // 2026-11-16): a kind to its words, no state, no evaluation; its own target for the page
                            "StoreWords.java",
                            // (RelationTextLowering.java, legend-engine's text of a relation: gone 2026-11-25, stage B's
                            // B2b S5c -- a relation's toString and toCSV are lite's own texts, ProductRelationText, and a
                            // TDS's csv was refused by name (lite's CSV since the ruling of 2026-11-25, S405), a last step's the doors' Java printer's; a shrink)
                            // legend-pure's texts only it writes (format's padding, ...), composed at lowering from the
                            // product's nodes (the separation census's B8 (i), 2026-11-17): the plan style's
                            // PureOnlyTexts facet -- planning work, no session, no value computed
                            "EdgePureOnlyTexts.java",
                            // legend-pure's text of a list (a list's toString, a mixed list's elements printed), the
                            // edge's form of the two-form ListTexts kind (the separation census's B8, TEXT_FORMS gone
                            // from SqlFn 2026-11-17) -- planning work, no session, no value computed
                            "PureListTexts.java",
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
                            // legend-engine's json-builder envelope around a serialized root's text, the edge's form of
                            // the planner's ExecutedValues kind (train 17 item 2, 2026-11-18: moved from the compiler's
                            // VALUES kind and ResultEnvelopes.values) -- a typed tree built at planning, nothing evaluated
                            "EngineExecutedValues.java",
                            // (UpstreamVerdictWords.java, legend-pure's words of the database judge's failures: gone
                            // 2026-11-21, item 3's S3, a shrink -- one catalog, and VerdictWords no two-form kind)
                            // (CompatRules.java: gone 2026-11-18, train 17, with the judging rules -- the compiled
                            // legend-pure equality is the edge's two-form forms, CompiledPureHostForms and
                            // CompiledPureVerdictNumbers)
                            // (EqualToJson.java, legend-engine's service-test comparator, J11's residue of 2026-11-17:
                            // left for the harness with its runner, 2026-11-26, the edition program's step 9, slice 1)
                            // (EdgeHostWords.java, legend-pure's words of a failed assert: gone 2026-11-21, item 3's S2, Q15 = A)
                            // legend-engine's set-implementation identity for the plan printer (J40, 2026-11-18: moved
                            // from lineage.ScanRelations#rootImpl) -- the product's mapping reads, composed; nothing evaluated
                            "SetImplementations.java",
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
                    "test-runner/src/main/java/com/legend/testexec", TESTEXEC_CLASSES,
                    "core/src/main/java/com/legend/result", RESULT_CLASSES,
                    "core/src/main/java/com/legend/server",
                    java.util.Set.of("ConnectionResolver.java",
                            "DiagramService.java",
                            "LegendHttpServer.java",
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
                    // THE TEST-PLANNING LIBRARY (the test-is-the-product plan's B4, brought forward to M3 by R17 C7,
                    // 2026-10-31): the test door and a test's kinds on the program road; planning, no session
                    "test-runner/src/main/java/com/legend/testplan",
                    union(TESTPLAN_FROM_DRIVER, java.util.Set.of(
                            // the test door: a body planned whole through the program road (M3c)
                            "TestDoor.java",
                            // from the planner's register (2026-11-30, step 9's S9: moved, not added): a let's
                            // connection-chain read analysis (S2b), and a body's facts as data, effects, seeds, verdicts and
                            // its shape, in one typing pass -- planning, no value computed
                            "ConnectionLets.java", "ProgramFacts.java",
                            // an assertError at a statement's root and the one assert its function is (2026-11-30, step
                            // 9's S9: the query door's two members until then) -- a typed tree read, nothing computed
                            "AssertErrorRoots.java",
                            // from the compiler (2026-11-30, step 9's S9: compiler/spec's until then, the test planner's
                            // alone): the stores a body seeds, the relation count asserts' refusal, an assert's verdict
                            // route inside a helper -- typed trees read, nothing computed (AssertLift went back: it makes
                            // typed nodes, the compiler's alone)
                            "SeededStores.java", "RelationCountAsserts.java", "VerdictRoutes.java",
                            // the replay referee's copy of a seed, made from the steps the core hands it (step 9's S7,
                            // 2026-11-30: the core's CsvSeed.Planned until then) -- planned texts, nothing run
                            "RefereeCopy.java",
                            // a test's kinds on the program road: effects as script steps (M3d), the others refused
                            // by name until their sub-step
                            "TestKinds.java",
                            // an effect's statements: the texts executeInDb and the DDL natives send, written from their
                            // String arguments' values (S2d; moved from the planner at M3d)
                            "EffectPlanner.java",
                            // a statement's seeds: their sources (the key the session's state is checked by) and their
                            // setup steps (CsvSeed.planned), one owner for the walk and the test door (M3e, from the
                            // body driver); since M10c item 7c (2026-11-02) the one reader of a seed form mapped over an
                            // effect too (its data folded, its texts CsvSeed's); nothing evaluated
                            "Seeds.java",
                            // the classes of bodies that run whole on the program road (M5, R16, 2026-11-01): a named
                            // rule over a body's typed shape, reading it, never running it; nothing evaluated
                            "BodyClass.java",
                            // (EffectSegment.java, an effect segment's name and its failure's message, deleted
                            // 2026-11-07, P1: a failed script raises the database's own error, as upstream's executeInDb
                            // does; nothing read which statement failed -- no corpus body fails in a script)
                            // the kind census of a body the router leaves on the walk (M9, 2026-11-01): the kinds it
                            // holds, named in the body-class rule's own vocabulary and joined for the lanes'
                            // histogram; a measurement carrier like ProgramFacts.shape, deciding nothing
                            "BodyKinds.java",
                            // the consumption of a body's element bindings (M10c item 7b, 2026-11-02): which lets bind
                            // store elements alone and are read in source form only -- through a chain of lets, through
                            // a helper's parameter -- a static reading of the typed tree for the body-class rule and the
                            // kinds census; it evaluates nothing and sends nothing
                            "ElementConsumption.java",
                            // after the condition, the test runner's (step 9's S10, 2026-11-30, the user's ruling that
                            // asserts are a product feature run by the test runner: moved, not added): the verdict
                            // statement over the product's condition (VerdictSql, the lowering's until then), a side's
                            // canon wrap (CanonWrapSql, lowering/CanonicalRenderSql's wrap) and its outcome on the rider
                            // (CanonRider, the lowering's), a side wrapped for its judge (SideWrap, planner/SidePlanner's)
                            // and the JSON keys a verdict side spells sorted (JsonKeyOrder, sql/'s) -- each writes MIR
                            // the dialect renders; nothing sent, no value computed
                            "VerdictSql.java", "CanonWrapSql.java", "CanonRider.java", "SideWrap.java",
                            "JsonKeyOrder.java",
                            // a frame's planned CTE (step 9's S9, 2026-11-30: planner/FramePlanner's cte until then,
                            // made only by the test kinds) -- a let's chain planned once, IR, nothing evaluated
                            "FrameCtePlanner.java",
                            // the assert boundary's scan-order key (step 9's S10, 2026-11-30: sql/ScanOrder until then,
                            // read by the test planner and the harness alone) -- an ORDER BY written as MIR, no value
                            "ScanOrder.java")),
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

    /** THE JUDGMENT-ONLY VOCABULARY PIN (user directive 2026-09-01):
     * verdict-arm files may JUDGE database-produced results — equals,
     * boolean logic, dispatch, type classification (instanceof), calls
     * into the chartered judgment owners and the evaluation router —
     * but may not COMPUTE values. The classic eviction-era creep
     * ("the expected side is just 2+3, compute it here") arrives
     * through a small, enumerable API surface: value construction,
     * parsing, numeric/temporal arithmetic. That surface is BANNED AT
     * ZERO with no register to append to — the only fix for a hit is
     * routing the computation to the database. (Known hole, accepted:
     * bare primitive arithmetic is invisible to a call scan; real
     * evaluation reaches for these APIs within a line or two.
     * {@code .add(} is excluded from the arithmetic set — List.add —
     * and covered instead by the construction/parse bans: arithmetic
     * needs a number you cannot mint.) */
    private static final java.util.List<String> VERDICT_FILES =
            java.util.List.of(
                    "test-runner/src/main/java/com/legend/testplan/AssertVerdicts.java",
                    "compatibility/test-harness/src/main/java/com/legend/edge/SqlTextVerdicts.java",
                    "test-runner/src/main/java/com/legend/testplan/AssertErrorNative.java");

    private static final java.util.List<java.util.regex.Pattern>
            EVAL_VOCABULARY = java.util.stream.Stream.of(
                    "Math\\.",
                    "new\\s+(java\\.math\\.)?Big(Decimal|Integer)",
                    "Big(Decimal|Integer)\\.valueOf",
                    "\\.parse(Int|Long|Double|Float)\\(",
                    "(Integer|Long|Double|Float|Short|Byte)\\.valueOf\\(",
                    "(LocalDate|LocalDateTime|LocalTime|Instant|Duration"
                            + "|Period)\\.(now|of|parse|from)\\(",
                    "\\.plus(Days|Months|Years|Hours|Minutes|Seconds"
                            + "|Nanos)\\(",
                    "\\.minus(Days|Months|Years|Hours|Minutes|Seconds"
                            + "|Nanos)\\(",
                    "\\.(multiply|divide|subtract|pow|negate|remainder)\\(")
            .map(java.util.regex.Pattern::compile).toList();

    @Test
    void verdictFilesJudgeOnly() throws IOException {
        StringBuilder drift = new StringBuilder();
        for (String f : VERDICT_FILES) {
            Path p = SourceFiles.file(f);
            String src = Files.readString(p)
                    .replaceAll("(?s)/\\*.*?\\*/", "")
                    .replaceAll("//.*", "");
            String[] lines = src.split("\n", -1);
            for (int i = 0; i < lines.length; i++) {
                for (var pat : EVAL_VOCABULARY) {
                    if (pat.matcher(lines[i]).find()) {
                        drift.append("\n  ").append(f).append(":")
                                .append(i + 1).append(" matches banned"
                                        + " evaluation vocabulary '")
                                .append(pat.pattern()).append("': ")
                                .append(lines[i].strip());
                    }
                }
            }
        }
        assertTrue(drift.length() == 0,
                "verdict files JUDGE, never COMPUTE (banned at zero, no"
                        + " register — route the computation to the"
                        + " database):" + drift);
    }

    /** The files that hold a SESSION and never its connection (the result boundary program's track B, B1b,
     *  2026-10-29): the body driver, the judges and their arms, the seed and error natives, the generator and its
     *  natives.
     *  {@code SystemArchitectureTest.theBodyDriverAndTheJudgesHoldNoJdbc} pins their bytecode to no {@code java.sql}; an
     *  ArchUnit dependency rule cannot see a {@code .connection()} call chained into a {@code com.legend} callee
     *  (the B1b audit's finding 2), so the SPELLING is pinned at zero here, in comment-stripped source. */
    private static final java.util.List<String> SESSION_ONLY_FILES = java.util.List.of(
            "test-runner/src/main/java/com/legend/testplan/BodyDriver.java",
            "test-runner/src/main/java/com/legend/testplan/HostJudge.java",
            "test-runner/src/main/java/com/legend/testplan/DatabaseJudge.java",
            "test-runner/src/main/java/com/legend/testplan/JudgePlans.java",
            "test-runner/src/main/java/com/legend/testplan/AssertVerdicts.java",
            "compatibility/test-harness/src/main/java/com/legend/edge/SqlTextVerdicts.java",
            "test-runner/src/main/java/com/legend/testplan/VerdictArm.java",
            "test-runner/src/main/java/com/legend/testplan/SeedSqlForms.java",
            "test-runner/src/main/java/com/legend/testplan/AssertErrorNative.java",
            // 2026-11-09, slice 5: the test's run holds the body's sessions (the run record's) and never a connection
            "test-runner/src/main/java/com/legend/testexec/TestRunner.java",
            "test-runner/src/main/java/com/legend/testexec/TestRun.java",
            // (2026-11-17, census C2: the referee and the appeals moved to the edge (the orchestrator's P1+P2))
            // (2026-11-26, the edition program's step 9, slice 1: the three moved to the edge's test harness, core/src/edge_harness; the
            // entries move with their files, so the connection ban still holds them)
            "compatibility/test-harness/src/main/java/com/legend/edge/Appeals.java",
            "compatibility/test-harness/src/main/java/com/legend/edge/SqlTextRuns.java",
            "compatibility/test-harness/src/main/java/com/legend/edge/SqlReplayReferee.java",
            // 2026-11-18, J33: the referee's residue moved from AssertConditions and Verdicts
            "compatibility/test-harness/src/main/java/com/legend/edge/SqlTextReferee.java",
            "core/src/main/java/com/legend/testdatagen/TestDataGenerationNatives.java",
            // 2026-10-29 (the doors): the generator itself -- every statement the plan runner's
            "core/src/main/java/com/legend/testdatagen/TestDataGenerator.java");

    /** The doors' sources (the user's question of 2026-11-09: "something that enforces that this should only call one
     *  line to call planner and one line to call executor and that's all it can do"). */
    private static final java.util.List<String> DOOR_FILES = java.util.List.of(
            "core/src/main/java/com/legend/Execution.java",
            "test-runner/src/main/java/com/legend/TestExecution.java",
            // the test door's options (the full audit, 2026-11-09: a switch and a check hid there): a record of the two
            // halves' options and its withers -- a wither makes options, so {@code new} is its one allowance
            "test-runner/src/main/java/com/legend/ExecuteOptions.java");

    /** The doors' options file: where {@code new} is allowed (its withers). */
    private static final String OPTIONS_FILE = "test-runner/src/main/java/com/legend/ExecuteOptions.java";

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
        StringBuilder drift = new StringBuilder();
        for (String f : DOOR_FILES) {
            String src = Files.readString(SourceFiles.file(f))
                    .replaceAll("(?s)/\\*.*?\\*/", "")
                    .replaceAll("//.*", "")
                    .replaceAll("\"(\\\\.|[^\"\\\\])*\"", "\"\"");
            String[] lines = src.split("\n", -1);
            for (int i = 0; i < lines.length; i++) {
                java.util.regex.Matcher m = DOOR_LOGIC.matcher(lines[i]);
                boolean found = m.find();
                while (found && f.equals(OPTIONS_FILE) && m.group().equals("new")) {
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
        org.junit.jupiter.api.Assertions.assertTrue(drift.length() == 0,
                "a door holds logic (move it to the planner or the runner):" + drift);
    }

    private static final Pattern CONNECTION_SPELLING = Pattern.compile("\\.connection\\(\\)|java\\.sql\\.");

    @Test
    void theBodyDriverSpellsNoConnection() throws IOException {
        StringBuilder drift = new StringBuilder();
        for (String f : SESSION_ONLY_FILES) {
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
        assertTrue(drift.length() == 0,
                "the body driver, the judges and the generator's natives hold a session and never reach its"
                        + " connection (track B's B1b; banned at zero, no register):" + drift);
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
        StringBuilder drift = new StringBuilder();
        for (var e : FUNNEL_PACKAGE_REGISTERS.entrySet()) {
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
        assertTrue(drift.length() == 0,
                "funnel class-register drift (Tier-2 audit):" + drift);
    }

    @Test
    void javaEvaluationSurfaceOnlyShrinks() throws IOException {
        StringBuilder drift = new StringBuilder();
        for (var e : EVICT_SIZE.entrySet()) {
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
        assertTrue(drift.length() == 0,
                "Java-evaluation ledger drift (JAVA_EVICTION_PLAN E0):"
                + drift);
    }
}
