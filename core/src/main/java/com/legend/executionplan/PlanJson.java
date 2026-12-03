// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.executionplan;

import com.legend.executionplan.ExecutionPlan.Multiplicity;
import com.legend.executionplan.ExecutionPlan.Node;
import com.legend.executionplan.ExecutionPlan.Parameter;
import com.legend.executionplan.ExecutionPlan.Sequence;
import com.legend.executionplan.ExecutionPlan.LoadStep;
import com.legend.executionplan.ExecutionPlan.Slot;
import com.legend.executionplan.ExecutionPlan.Sql;
import com.legend.executionplan.ExecutionPlan.Target;
import com.legend.executionplan.ExecutionPlan.TdsResult;
import com.legend.json.Json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * THE LITE PLAN FORMAT: an {@link ExecutionPlan} as JSON and back. Lite's own, clean shape — legend-engine's protocol is a
 * separate, later serialisation of the same plan (docs/EXECUTION_PLAN_BOUNDARY_2026_10_05.md §8). Every {@code _type} is an
 * enum constant shared by the writer and the reader, read by an exhaustive switch; an unknown tag is refused by name. The typed SQL tree is written too ({@link MirJson}, 2026-10-18): a plan read back is as typed as the planner's.
 */
public final class PlanJson {

    /** The format's name and version, the first two fields of every plan. */
    public static final String FORMAT = "legend-lite-plan";
    /** 2 since 2026-10-08: step 2's records (enum values by name, {@code textResult}, setup steps, no identity); 3 since
     *  2026-10-09: the planner's plans (step 2's landing 2) — a target's database (declared or the platform's), its
     *  server versions and session statements, and a text result's columns without a SQL type; 4 since 2026-10-09: the
     *  runner's plans (step 3) — each slot's binding (one value with its null's type and, where the statement names the
     *  value's type, its type hole; or a list as one array); 5 since 2026-10-17: a text result's column's three type
     *  facts -- its multiplicity, the SQL type of its slot, its store's declared type or null -- and the typed SQL
     *  tree, every MIR variant its own tag ({@link MirJson}; docs/PLAN_PATH_PROGRAM_2026_10_17.md §3); 6 since
     *  2026-10-18: a tabular result's columns carry the same three type facts (the plan path program's step 6: the
     *  runner decodes typed rows by them), where they carried a name, a type and a SQL type; 7 since 2026-10-19: a
     *  pivot carries the values a cast over it names ({@code named}, the plan path program's step 9) beside its IN; 8
     *  since 2026-10-20: the keyed result (a dynamic pivot's probe plan: a keys probe, a body with per-key regions, its
     *  fixed and per-key outputs, its snapshot), a statement's per-key regions, a key's cell as a slot's binding and a
     *  MIR leaf, a per-key name as an output origin; the row-as-JSON leaf gone; 9 since 2026-10-20: the keyed result's
     *  cells named as its statements write them (the probe's {@code keyFields}, each output's {@code field}: a session
     *  reading a cell by name, MongoDB's, reads it so); 10 since 2026-10-23: the tagged type (a mixed selection's
     *  winner as a tag and typed slots, docs/RESULTS_AND_RENDERERS_2026_10_22.md §5a); 11 since 2026-10-26: main's write plans
     *  merged in (docs/WRITES_DESIGN_2026_10_18.md §8, leg 7: the {@code update} and {@code check} nodes, main's own
     *  format 5); 12 since 2026-10-27: a typed result says what its rows are ({@code shape}: a relation's rows, a value's
     *  elements, a graph fetch's objects; the result boundary program, docs/RESULT_BOUNDARY_PROGRAM_2026_10_26.md R8);
     *  13 since 2026-10-27: a text result is Pure's TDS text alone (the CSV, JSON and per-row JSON texts the database
     *  wrote are gone: typed rows are every other answer, the result boundary program's phase 3); 14 since 2026-10-27:
     *  no text result at all -- every answer is typed rows (Pure's TDS text went with the program's phase 4: the PCT
     *  reads typed rows), so a keyed result has no format and its fixed outputs no format's name; 15 since 2026-10-27:
     *  the {@code effect} node (a statement sent for what it does -- a raw statement a program wrote, a DDL, a script --
     *  the body driver's effects on the plan, the program's phase 5); 16 the same day: a keyed result says where its
     *  per-key columns stand among the fixed ones ({@code perKeyAt}: an extend after a pivot answers last); 17 since
     *  2026-10-28: a column's fourth fact, how a temporal cell's written precision is known ({@code precision}:
     *  {@link ExecutionPlan.Precision}; the result boundary program's R2, the start page's S1.4 item 1); 18 since
     *  2026-10-29: the fact's fourth value, MINIMAL, a value root's instant at the precision its digits show (a
     *  relation's INSTANT keeps the nine digits legend-engine spells: the upstream-fidelity tenet, register S118); 19
     *  since 2026-10-29: the {@code LITERAL} slot word retired (track L's L2: a mixed value is a tagged value, never a
     *  spelled text; a plan naming the word is refused at the reader); 20 since 2026-10-30: the {@code verdicts} node
     *  (a run of asserts as one step: each verdict's name, arm, equality flag, base sides -- typed rows, a keyed
     *  result, or a constant of text cells -- and database wrapper; the group's fused statement), the planner-driver
     *  seam program's S1b; 21 since 2026-10-30: a constant side's {@code folded} (its cells the compiler's join of the
     *  program's constant tokens, not the tokens verbatim: S2f, the user's ruling "it's okay to join CONSTANT strings
     *  only"); 22 since 2026-10-31: a keyed result's {@code keysOf} and {@code admitted} (its keys a raw grid's
     *  reported columns, the kinds its cells may be in) and a verdict's keyed wrapper (the seam program's S3c); 23 since
     *  2026-10-31: the {@code constant} node (a value the program wrote, answered with nothing sent: the
     *  test-is-the-product plan's M2, MV12) and a keyed result's {@code shape} (a value read off a raw grid's report is
     *  a value's answer, not a relation's: M2's audit); 24 since 2026-10-31: an effect's {@code script} (its
     *  statements, bracketed form and abort), the {@code setup} node (a program's seed step: its key, steps and target) and a
     *  verdict group's {@code savepoint} (F11) -- the test-is-the-product plan's M3, B12; 25 since 2026-11-01: a verdict
     *  carries no {@code wantEqual} -- the database judge's row answers holds and message itself and the host judgment
     *  record carries its own polarity (the test-is-the-product plan's M8b, MV2: the plan carries nothing about the
     *  assert but the listener's name and the census arm); 26 since 2026-11-01: a target's database may be the graph's
     *  SYSTEM database on an engine ({@code system}: a test body reading the metamodel store, the test-is-the-product
     *  plan's M10a); 27 since 2026-11-08: the verdict group and the branch leave for the test plan's own format (the
     *  plan-as-data design's step 3); 28 the same day: the system database names its store by its content's key
     *  ({@code graphKey}, step 7); 29 the same day: a declared or platform database carries its project's identity
     *  ({@code project}: the plan-as-data design's hole 7); 30 since 2026-11-09: whether the plan writes
     *  ({@code writes}: the plan-as-data design's slice 5 -- the run reads it from the plan, never from the query), and a
     *  project database's refusal ({@code refused}: why its Data rows cannot make it, raised where it is made); 31 since
     *  2026-11-09: the {@code setup} node is the {@code load} node, with its {@code identity} and {@code cadence}, and a
     *  load step may be a {@code file} -- its data reference (namespace, name, digest, size, format: never a path) and
     *  its delivery (the database reads the runner's copy, or the runner streams its cells), the data-in-the-plan
     *  design's L1 (docs/DATA_IN_THE_PLAN_2026_11_09.md); 32 since 2026-11-09: a data reference's {@code format} is
     *  the declared format, an object ({@code _type} {@code csv}, its {@code delimiter} and {@code quote}: decision 6),
     *  and a file's one delivery is the streamed one (the database's own reader cannot read the declared format exactly:
     *  the {@code databaseReads} delivery is gone, L2), a file step its {@code sizeLimitMegabytes}, and a target's
     *  {@code setup} is its {@code loads}: each a {@code PER_ACQUISITION} load, written once in the plan's {@code loads}
     *  section and named by its identity in every target that needs it (L2); a project names its key and refusal
     *  alone, its Data rows the target's ONCE load (L3); a placeholder's
     *  type is its declared type's, written when the plan is made: a binding's {@code typeHole} is gone, a date or
     *  date-time bound as its text {@code asText} (P4, D1). A planned parameter's {@code byValue} is its
     *  {@code declared} kind. 33 since 2026-11-09: a load's cadence may be {@code PER_TRANSACTION} (a model's
     *  registration in the process's system catalog, rolled back with its run) and a system database's target names the
     *  catalog's {@code ONCE} load (the store's tables and the platform's rows), named by the platform's key (L4b).
     *  34 since 2026-11-10: a file's delivery is the database's reading of it, {@code reads} (its statements, each
     *  {@code ?} the runner's copy's path: the user's ruling of 2026-11-09, each database's own reader); the streamed
     *  and bulk deliveries are gone. 35 since 2026-11-10: the streamed delivery back, {@code streamed} (one row's
     *  insert and its width), for every database with no reader that reads the format as upstream does (the user's ruling of 2026-11-10, "Okay I guess that can be used for databases that have no csv read then"). 36 since 2026-11-10: a slot may bind a live source's location ({@code source}: a model's
     *  {@code file:} source as a pointer, the runner binding the path its admission allows; L6).  37 since 2026-11-10: a load may hold its bundle inline ({@code content}: the model's text above the
     *  inline threshold, by digest, read by a file step of the {@code CONTENT} namespace and {@code rows} format; L6c),
     *  or travel as a {@link Bundle}, its JSON plus one blob per digest. 38 since 2026-11-10
     *  (docs/DATA_DELIVERY_DESIGN_2026_11_10.md A2): the model's data is a load step of {@code statements}, a CONTENT
     *  blob of SQL statements (the {@code statements} format) by digest; the {@code rows} step and format are gone; the
     *  bundle's inline part bounded per plan ({@link #INLINE_LIMIT_BYTES}), a program step's loads included. 39 since
     *  2026-11-10 (A3): a file's load is the database's reading of it alone, {@code reads}; the {@code streamed}
     *  delivery is gone (a database with no reader refuses the file by name). 40 since 2026-11-10 (A4): a load's
     *  {@code statements} step names the data it loads ({@code of}), which a refusal names. 41 since 2026-11-10 (A7,
     *  S181): a date bound as its text carries no digit count ({@code asText} is {@code {}}): the runner sends every
     *  digit and the statement's own raise refuses a value finer than its slot keeps. 42 since 2026-11-10 (the A
     *  checkpoint's tenets audit, 3): a column's {@code store} is its declared type as an object
     *  ({@code plain}/{@code sized}/{@code scaled}), no longer the grammar's spelling exec matched by its text; a file
     *  load's {@code reads} delivery carries its {@code after} statements, run on every exit (14). 43 since
     *  2026-11-11 (the A delta audit's 2, S181): a list's {@code array} binding of dates or date-times carries the
     *  digits of a second its database keeps of an element ({@code fraction}), which the runner holds an element to.
     *  44 since 2026-11-11 (B2a and its audit): a {@code sourceUrl} source names its form ({@code ELEMENTS}, an array's
     *  elements; {@code RECORDS}, a JSON connection's records and their places), and a load may be {@code SOURCE}, a
     *  live source's session table at its place, which writes no store of the body's. 45 since 2026-11-11 (the second
     *  audit's S12): a plan may carry its {@code release} (its target {@code on} and its {@code statements}), sent once
     *  its run is over whatever the outcome. 46 the same day: a slot may bind a {@code data:} payload's one JSON array, the plan's own value
     *  ({@code payload}, its {@code json}: the dialect's delivery, Snowflake's and BigQuery's). 47 the same day (B3): a
     *  data reference may name a HOST's own file (a person's upload) in the formats {@code detectedCsv},
     *  {@code parquet} and {@code json}, and a load may be HOST_SESSION (kept until the person resets it), a host's
     *  alone; and (B3's Q3, the same day) such a load's step may be {@code bound}: a statement whose {@code ?}s the host
     *  binds ({@code binds}: the plan's own {@code value}, or a {@code held} one named by its store's {@code name} and
     *  {@code field}, never its value), its {@code reach} DATABASE or CONNECTION. 48 since 2026-11-11 (the JSON pass,
     *  over B3's 47 when the two merged): a payload slot names its text by its SHA-256 ({@code payload}'s
     *  {@code digest}), the text in its statement's {@code content}, the bundle a load's is -- inline below
     *  {@link #INLINE_LIMIT_BYTES}, a blob beside the plan above, verified against its digest where the plan is read;
     *  and with it no plan carries a {@code release} and no load is {@code SOURCE} or {@code AT_RELEASE}: every payload
     *  is bound or inline, so no session table is made or dropped. Still 48 (not on main), 2026-11-12, the user's ruling
     *  of 2026-11-11 ("This is the right plan"): a HOST_SESSION load's step may be {@code stream} (a remote
     *  {@code plane} by name, its {@code sql}, the {@code schema} and {@code table} it lands in, the {@code prepare}
     *  statements before it, the {@code count} after it and its {@code transaction}'s statements) or {@code attach} (a {@code held} value by name, attached {@code as} a relation, its
     *  {@code reach}); and (C2, 2026-11-12) a target may carry {@code raiseReadBack}, the {@code read} and {@code reset}
     *  statements exec sends after a failure (MariaDB's and MySQL's), written only where a target declares them. 49
     *  since 2026-11-12 (the C checkpoint's SHOULD-FIX 3, the orchestrator's ruling: bumped): a target may carry
     *  {@code settings}, the {@code required} settings its database must have (each a {@code name} and {@code value})
     *  and their {@code readBack} statement (H2's {@code MODE} and {@code DEFAULT_NULL_ORDERING}), written only where a
     *  target declares them. Still 49 (not on main), 2026-11-12, the third re-audit's MUST-FIX 2: {@code required} may
     *  be empty, with no {@code readBack} -- a declared database run as it is, none of its settings written or read. 50
     *  since 2026-11-12 (the re-audit's S8): a target may carry {@code transaction}, the
     *  {@code begin}, {@code commit} and {@code rollback} statements a host opens, commits and rolls back a transaction
     *  with on its database (DuckDB's), written only where the database has them -- a host's runner reads them from the
     *  plan, never asking the planner at run. 51 since 2026-11-12 (the user's ruling: "that is a real off platform
     *  problem"): a stream step's {@code sql} is the planner's own plan of the snapshot's pull (its model, runtime and
     *  lambda, planned in the call that answers the plan) -- no request carries the statement a plane runs. 52 since
     *  2026-11-13 (phase D's D1.1, merged onto 51): a statement's tree may hold a {@code raiseText}, a raise's message as
     *  its {@code kind} and its {@code operands}. 53 since 2026-11-13 (E-4, the cast-and-case rule, its number after
     *  D's): every {@code cast} and {@code caseExpr} of a statement's tree names its {@code reason}
     *  ({@code SqlExpr.Reason}'s code), the cast's {@code conform} flag folded into it. 54 since 2026-11-15 (phase D's option
     *  (D), the orchestrator's go; its number after E's, renumbered at landing): a plan carries {@code raises}, each
     *  product raise its statements can send, its kind's name to the kind's sentence ({@link #raises}) -- a host words a
     *  raise from the plan it runs, never from a table of its own. 55 since 2026-11-16 (the P2 checkpoint audit's S1:
     *  80f69d4cf added it unbumped): each statement carries {@code raises}, the kinds its renderer wrote, and the plan's
     *  {@code raises} is their union -- a v54 plan, whose statements carry none, is refused by its version. 56 since
     *  2026-11-16 (phase D's Phase 2, raises as SITES: docs/records/d-phase2-raise-marker-2026-11-16.md): a statement
     *  raises a bare token {@code LG#<n>} and carries {@code sites} instead of {@code raises}, each {@code n}, its
     *  {@code kind}, its {@code where}, its {@code message} (the product's sentence) and, in a plan the compatibility edge
     *  wrote, its {@code upstream} (legend-pure's sentence), worded at planning; a CSV file's reading carries its
     *  {@code sites} too; the plan's {@code raises} is derived from them -- a v55 plan, whose statements raise a kind's
     *  name, is refused by its version. 57 since 2026-11-17 (the host train, the orchestrator's ruling; Python's
     *  finding): a column's {@code type} is its plain path ({@code Decimal}, never {@code Decimal(10,2)}), a precise
     *  decimal's digits data, its {@code decimal: {precision, scale}} (absent for any other type: omitted when null, read back as null -- a codec form, not a format change, 2026-11-18, the orchestrator's ruling (A) after the host train's gate pass found {@code "decimal":null} on every column against lean SQL's shrink-only G3) -- a v56 plan, whose types may carry arguments, is
     *  refused by its version. 58 since 2026-11-18 (K10 of the edge audit, riding the host train after 57): a site carries no
     *  {@code upstream} -- legend-pure's words of a site are the compatibility edge's records, never the product plan's
     *  -- a v57 plan, whose edge sites carry them, is refused by its version. 59 since 2026-11-20 (stage B's B1, errors as
     *  records: the user's rulings of ~16:40 and ~17:00, the plan carries the error's facts and no words): a site carries
     *  its {@code operands} ({@link Operand}: one key each, a literal by its Pure kind or {@code computed}) and no
     *  {@code message}, and the plan's {@code raises} is the sorted list of the kinds its statements can send, no
     *  sentence -- each audience words a raise in its own code after the run (the product's sentence:
     *  {@code ExecutionPlan.Site#sentence}); a v58 plan, which carries the product's words, is refused by its version.
     *  60 since 2026-11-21 (stage B's BE, the one error model): a site carries no {@code where} (its facts are its
     *  operands), and the raise kinds whose operand was prose are replaced by kinds whose operands are facts
     *  (VALUE_NOT_HELD, FRACTION_NOT_KEPT and the old CSV_TOO_WIDE went); a v59 plan is refused by its version.
     *  61 since 2026-11-25 (stage B's B2b S7a, the user's ruling "go with A"; the slice's review): a raise record carries
     *  no {@code asData} (a checked graph's unevaluable-constraint defect is a string literal) and the raise kind
     *  CONSTRAINT_UNEVALUABLE went; a v60 plan, which may carry either, is refused by its version.
     *  62 since 2026-12-03 (census C06 of the one-edition program, the user's ruling of that day, plan of record item
     *  35): a column may carry {@code graphKeys}, the keys with arguments of the graph JSON its cells hold (each its
     *  {@code key}, {@code property} and {@code arguments}, an argument its {@code kind} and {@code written} text),
     *  omitted when none; a v61 plan is refused by its version. */
    public static final int VERSION = 62;

    private PlanJson() {
    }

    /** The {@code _type} tags of the lite format, one spelling for the writer and the reader: an exhaustive switch over
     *  each family, an unknown tag refused by name ({@link #tag}). */
    enum NodeTag { sequence, tdsResult, keyed, update, check, effect, load, constant }

    enum OutputTag { fixed, perKey }

    enum SetupTag { statement, statements, file, bound, stream, attach }

    enum BindTag { value, held }

    enum BindingTag { one, array, key, source, payload }

    enum DatabaseTag { declared, platform, system }

    private static <E extends Enum<E>> E tag(Class<E> family, Json.Obj o, String what) {
        return named(family, o.getString("_type"), what + " _type");
    }

    private static <E extends Enum<E>> E named(Class<E> family, String name, String what) {
        for (E e : family.getEnumConstants()) {
            if (e.name().equals(name)) {
                return e;
            }
        }
        throw new IllegalArgumentException("unknown " + what + " '" + name + "'");
    }

    /** Why {@code plan} does not survive its JSON (written, read back, compared), or null where it does: the goals of
     *  record's G11, the plan as portable data. Measured 2026-11-07 on every plan of the DuckDB corpus under both judges
     *  and of the stress lane: none differs; {@link #requireRoundTrip} is the guard. */
    public static @com.legend.base.Nullable String roundTripDifference(ExecutionPlan plan) {
        // a plan that cannot be written or read back raises here, as itself
        String json = write(plan);
        ExecutionPlan back = read(json);
        if (back.equals(plan)) {
            return null;
        }
        String again = write(back);
        return again.equals(json) ? "read back unequal, its JSON the same (a field the JSON does not carry)"
                : "read back with different JSON";
    }

    /** G11's guard: {@code plan} survives its JSON, or the planner made a plan that is not portable data -- refused by
     *  name, never run. */
    public static void requireRoundTrip(ExecutionPlan plan) {
        String why = roundTripDifference(plan);
        if (why != null) {
            throw new IllegalStateException("a plan that is not portable data (G11): " + why);
        }
    }

    // ---- write ------------------------------------------------------------------------------------------------------

    public static String write(ExecutionPlan plan) {
        return Json.toCompact(tree(plan));
    }

    private static Map<String, Object> tree(ExecutionPlan plan) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("format", FORMAT);
        out.put("version", VERSION);
        out.put("parameters", plan.parameters().stream().map(PlanJson::parameterJson).toList());
        out.put("root", node(plan.root()));
        out.put("writes", plan.writes());
        out.put("loads", hoistLoads(out));
        out.put("raises", raises(plan));
        return out;
    }

    /**
     * THE PLAN'S RAISES (phase D's option (D), the orchestrator's go of 2026-11-15: "the plan-level raises map ... One
     * source: ErrorKind through the planner"): each product raise a statement of {@code plan} can send -- a text opening
     * with {@link com.legend.sql.RaiseKind#MARK} and a kind's name, as the renderer writes it
     * ({@code AnsiSqlRenderer.raiseMessage}), in a statement, a script, a load's step or its bundle, or a MongoDB
     * pipeline's JSON (the mark escaped there) -- by the kind's name, sorted: derived from the statements' sites since v56.
     * No sentence since v59 (stage B's B1, 2026-11-20): the kind's words are each audience's, written after the run.
     * The hosts read it from the plan's JSON
     * ({@code raises}); exec, which holds the plan, asks here when a statement fails (a raise the plan does not declare
     * is refused by name).
     */
    public static java.util.SortedSet<String> raises(ExecutionPlan plan) {   // a fresh set each call
        java.util.Set<com.legend.sql.RaiseKind> kinds = java.util.EnumSet.noneOf(com.legend.sql.RaiseKind.class);
        raisesOf(plan.root(), kinds);
        java.util.SortedSet<String> out = new java.util.TreeSet<>();
        for (com.legend.sql.RaiseKind kind : kinds) {
            out.add(kind.name());
        }
        return out;
    }

    /** The raises {@code node}'s statements can send: each statement's sites' kinds, as its renderer recorded them
     *  ({@link Sql#sites}), and a CSV file's read's, whose record check raises {@code CSV_TOO_WIDE}
     *  ({@code AnsiSqlRenderer.csvRecordCheck}). Typed, never read from a statement's text (audit B's item 1,
     *  2026-11-16: the text scan missed a raise whose text a dialect spells in its own escape). */
    private static void raisesOf(ExecutionPlan.Node node, java.util.Set<com.legend.sql.RaiseKind> kinds) {
        switch (node) {
            case ExecutionPlan.Sequence s -> s.steps().forEach(step -> raisesOf(step, kinds));
            case ExecutionPlan.TdsResult t -> raisesOf(t.sql(), kinds);
            case ExecutionPlan.Keyed k -> {
                raisesOf(k.keys(), kinds);
                raisesOf(k.body(), kinds);
            }
            case ExecutionPlan.Update u -> raisesOf(u.sql(), kinds);
            case ExecutionPlan.Check c -> raisesOf(c.sql(), kinds);
            case ExecutionPlan.Effect e -> raisesOf(e.sql(), kinds);
            case ExecutionPlan.Load l -> {
                for (LoadStep step : l.steps()) {
                    if (step instanceof LoadStep.File f && f.delivery() instanceof LoadStep.Delivery.Reads r) {
                        r.sites().forEach(site -> kinds.add(site.kind()));
                    }
                }
                raisesOf(l.target(), kinds);
            }
            case ExecutionPlan.Constant c -> {
                // rows, no statement
            }
        }
    }

    private static void raisesOf(Sql sql, java.util.Set<com.legend.sql.RaiseKind> kinds) {
        sql.sites().forEach(site -> kinds.add(site.kind()));
        raisesOf(sql.target(), kinds);
    }

    private static void raisesOf(Target target, java.util.Set<com.legend.sql.RaiseKind> kinds) {
        target.loads().forEach(load -> raisesOf(load, kinds));
    }

    /** The field of a load holding its bundle inline (L6c). */
    private static final String CONTENT = "content";

    /**
     * A PLAN AND ITS BUNDLE as they travel (L6c, 2026-11-10, decision 1 and the design's 2.1 {@code bundle}): the plan's
     * JSON with no content in it, and one blob per digest -- the model's text above the inline threshold, each read back
     * by {@link #read(String, Map)} and verified against its digest there.
     *
     * @param json  the plan's JSON, every load's bundle moved out
     * @param blobs each blob's text by its SHA-256
     */
    public record Bundle(String json, Map<String, String> blobs) {
        public Bundle {
            java.util.Objects.requireNonNull(json, "json");
            blobs = java.util.Collections.unmodifiableMap(new java.util.TreeMap<>(blobs));
        }
    }

    /** The most of the model's data a plan's JSON holds inline, over ALL its loads (docs/DATA_DELIVERY_DESIGN_2026_11_10.md
     *  §1.1: "the plan writer puts the blob inside the plan's JSON when the bundle is small and beside it when large";
     *  the checkpoint tenets audit's S-1: per plan, never per table): 16 KB, near a query's own SQL at its 99th
     *  percentile (decision 1's starting proposal). Above it the largest blobs travel beside the plan until what stays is
     *  under it. */
    public static final int INLINE_LIMIT_BYTES = 16 * 1024;

    /** {@code plan} as it travels ({@link Bundle}): its JSON holding at most {@link #INLINE_LIMIT_BYTES} of the model's
     *  data inline, every load's -- the load section's and a program step's alike (the correctness audit's note) -- the
     *  largest blobs moved beside it first. */
    @SuppressWarnings("unchecked")
    public static Bundle writeBundle(ExecutionPlan plan) {
        Map<String, Object> out = tree(plan);
        // every holder of a bundle: a load's, and a statement's payloads (the JSON pass, 2026-11-11: one mechanism)
        List<Map<String, Object>> loads = new ArrayList<>();
        collectBundles(out, loads);
        Map<String, String> texts = new java.util.TreeMap<>();
        // each text counted once per load that carries it inline, as the JSON writes it (the correctness audit's note,
        // 2026-11-10: until then once however many loads carried it)
        Map<String, Integer> carried = new java.util.HashMap<>();
        long inline = 0;
        for (Map<String, Object> load : loads) {
            Object content = load.get(CONTENT);
            if (content != null) {
                for (Map.Entry<String, Object> e : ((Map<String, Object>) content).entrySet()) {
                    texts.put(e.getKey(), (String) e.getValue());
                    carried.merge(e.getKey(), 1, Integer::sum);
                    inline += utf8Length((String) e.getValue());
                }
            }
        }
        // the largest first (ties by digest, so the split is deterministic), until what stays inline is under the limit
        List<Map.Entry<String, String>> bySize = new ArrayList<>(texts.entrySet());
        bySize.sort(java.util.Comparator.<Map.Entry<String, String>>comparingLong(e -> -utf8Length(e.getValue()))
                .thenComparing(Map.Entry::getKey));
        Map<String, String> blobs = new java.util.TreeMap<>();
        for (Map.Entry<String, String> e : bySize) {
            if (inline <= INLINE_LIMIT_BYTES) {
                break;
            }
            blobs.put(e.getKey(), e.getValue());
            inline -= utf8Length(e.getValue())
                    * java.util.Objects.requireNonNull(carried.get(e.getKey()), "every text a load carries is counted");
        }
        for (Map<String, Object> load : loads) {
            Object content = load.get(CONTENT);
            if (content != null) {
                Map<String, Object> kept = new LinkedHashMap<>((Map<String, Object>) content);
                kept.keySet().removeAll(blobs.keySet());
                if (kept.isEmpty()) {
                    load.remove(CONTENT);
                } else {
                    load.put(CONTENT, kept);
                }
            }
        }
        return new Bundle(Json.toCompact(out), blobs);
    }

    /** Every holder of a bundle written in {@code o}: an object holding its {@code content} inline -- a load's, a
     *  statement's payloads. */
    @SuppressWarnings("unchecked")
    private static void collectBundles(Object o, List<Map<String, Object>> out) {
        if (o instanceof Map<?, ?> m) {
            Map<String, Object> map = (Map<String, Object>) m;
            if (map.get(CONTENT) instanceof Map<?, ?>) {
                out.add(map);
            }
            for (Map.Entry<String, Object> e : map.entrySet()) {
                if (!e.getKey().equals(CONTENT)) {
                    collectBundles(e.getValue(), out);
                }
            }
        } else if (o instanceof List<?> l) {
            for (Object v : l) {
                collectBundles(v, out);
            }
        }
    }

    /** Every load in a read plan's tree: an object holding {@code identity}, {@code cadence} and {@code steps}. */
    private static void collectLoads(Json.Node o, List<Json.Obj> out) {
        if (o instanceof Json.Obj m) {
            if (m.fields().containsKey("identity") && m.fields().containsKey("cadence")
                    && m.fields().containsKey("steps")) {
                out.add(m);
            }
            for (Json.Node v : m.fields().values()) {
                collectLoads(v, out);
            }
        } else if (o instanceof Json.Arr l) {
            for (Json.Node v : l.items()) {
                collectLoads(v, out);
            }
        }
    }

    private static long utf8Length(String s) {
        long n = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
                // a supplementary character, four bytes for its pair (the correctness audit's note: until then five)
                n += 4;
                i++;
            } else {
                n += c < 0x80 ? 1 : c < 0x800 ? 2 : 3;
            }
        }
        return n;
    }

    /**
     * {@link #writeBundle}'s inverse: the plan read from {@code json}, each load given back the blobs its steps name
     * from {@code blobs}. A load whose step names a digest {@code blobs} lacks, or a blob whose bytes are not its digest,
     * is refused by name (the load's own check).
     */
    public static ExecutionPlan read(String json, Map<String, String> blobs) {
        return readTree(json, blobs);
    }

    /**
     * THE LOAD SECTION (docs/DATA_IN_THE_PLAN_2026_11_09.md 2.6, L2): every target in {@code tree} written with its
     * loads inline ({@link #target}) has them moved to one list, each once by its identity, the target naming the
     * identities alone; the list returned, for the plan's (or the test plan's) {@code loads}. A target is the object
     * holding {@code database}, {@code session} and {@code loads}. Two loads of one identity whose content differs are
     * refused: an identity digests its load.
     */
    @SuppressWarnings("unchecked")
    public static List<Object> hoistLoads(Map<String, Object> tree) {
        Map<String, Object> section = new LinkedHashMap<>();
        hoist(tree, section);
        return new ArrayList<>(section.values());
    }

    @SuppressWarnings("unchecked")
    private static void hoist(Object o, Map<String, Object> section) {
        if (o instanceof Map<?, ?> m) {
            Map<String, Object> map = (Map<String, Object>) m;
            if (map.containsKey("database") && map.containsKey("session") && map.get("loads") instanceof List<?> loads) {
                List<Object> identities = new ArrayList<>();
                for (Object each : loads) {
                    if (!(each instanceof Map<?, ?> load)) {
                        throw new IllegalStateException("a target's load is written inline before it is hoisted");
                    }
                    String identity = (String) load.get("identity");
                    Object seen = section.putIfAbsent(identity, load);
                    if (seen != null && !Json.toCompact(seen).equals(Json.toCompact(load))) {
                        throw new IllegalStateException("two loads of one identity differ: " + identity);
                    }
                    identities.add(identity);
                }
                map.put("loads", identities);
            }
            for (Object v : map.values()) {
                hoist(v, section);
            }
        } else if (o instanceof List<?> l) {
            for (Object v : l) {
                hoist(v, section);
            }
        }
    }

    /** {@link #hoistLoads}' inverse, in place: every target in {@code tree} given back its loads from {@code section}
     *  (the plan's {@code loads}), each named by its identity; an identity the section lacks is refused by name. */
    public static void inlineLoads(Json.Node tree, Json.Arr section) {
        Map<String, Json.Node> byIdentity = new LinkedHashMap<>();
        for (Json.Node n : section.items()) {
            String identity = ((Json.Obj) n).getString("identity");
            if (byIdentity.put(identity, n) != null) {
                throw new IllegalArgumentException("a plan's load section names a load twice: " + identity);
            }
        }
        inline(tree, byIdentity);
    }

    private static void inline(Json.Node n, Map<String, Json.Node> byIdentity) {
        if (n instanceof Json.Obj o) {
            if (o.fields().containsKey("database") && o.fields().containsKey("session")
                    && o.fields().get("loads") instanceof Json.Arr ids) {
                List<Json.Node> loads = new ArrayList<>();
                for (Json.Node id : ids.items()) {
                    String identity = id instanceof Json.Str s ? s.value() : null;
                    Json.Node load = identity == null ? null : byIdentity.get(identity);
                    if (load == null) {
                        throw new IllegalArgumentException("a target names a load its plan does not hold: " + id);
                    }
                    loads.add(load);
                }
                o.fields().put("loads", new Json.Arr(loads));
            }
            for (Json.Node v : o.fields().values()) {
                inline(v, byIdentity);
            }
        } else if (n instanceof Json.Arr a) {
            for (Json.Node v : a.items()) {
                inline(v, byIdentity);
            }
        }
    }

    /** A declared parameter as JSON: the test plan's format writes its parameters so. */
    public static Map<String, Object> parameterJson(Parameter p) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("name", p.name());
        o.put("type", p.type());
        o.put("multiplicity", multiplicity(p.multiplicity()));
        o.put("enumValues", p.enumValues());
        return o;
    }

    /** A store column's declared type, typed (the checkpoint tenets audit's 3, 2026-11-10): {@code plain} and its
     *  kind, {@code sized} and its kind and size, {@code scaled} and its kind, precision and scale; null for none. */
    private static @com.legend.base.Nullable Map<String, Object> store(
            com.legend.sql.SqlDdl.@com.legend.base.Nullable ColumnType t) {
        if (t == null) {
            return null;
        }
        Map<String, Object> o = new LinkedHashMap<>();
        switch (t) {
            case com.legend.sql.SqlDdl.ColumnType.Plain p -> {
                o.put("_type", "plain");
                o.put("kind", p.kind().name());
            }
            case com.legend.sql.SqlDdl.ColumnType.Sized z -> {
                o.put("_type", "sized");
                o.put("kind", z.kind());
                o.put("size", z.size());
            }
            case com.legend.sql.SqlDdl.ColumnType.Scaled c -> {
                o.put("_type", "scaled");
                o.put("kind", c.kind());
                o.put("precision", c.precision());
                o.put("scale", c.scale());
            }
        }
        return o;
    }

    /** {@link #store}'s inverse; a store type of another shape refused by name. */
    private static com.legend.sql.SqlDdl.@com.legend.base.Nullable ColumnType readStore(
            Json.@com.legend.base.Nullable Obj o) {
        if (o == null) {
            return null;
        }
        return switch (o.getString("_type")) {
            case "plain" -> new com.legend.sql.SqlDdl.ColumnType.Plain(
                    com.legend.sql.SqlDdl.ColumnType.Kind.valueOf(o.getString("kind")));
            case "sized" -> new com.legend.sql.SqlDdl.ColumnType.Sized(o.getString("kind"), o.getInt("size"));
            case "scaled" -> new com.legend.sql.SqlDdl.ColumnType.Scaled(o.getString("kind"), o.getInt("precision"),
                    o.getInt("scale"));
            default -> throw new IllegalArgumentException("a column's store type of the shape '"
                    + o.getString("_type") + "': not a legend-lite plan's");
        };
    }

    private static Map<String, Object> multiplicity(Multiplicity m) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("lower", m.lower());
        if (m.upper() != null) {
            o.put("upper", m.upper());
        }
        return o;
    }

    /** A product node as JSON: the test plan's format writes each product step so. */
    public static Map<String, Object> nodeJson(Node n) {
        return node(n);
    }

    private static Map<String, Object> node(Node n) {
        Map<String, Object> o = new LinkedHashMap<>();
        switch (n) {
            case Sequence s -> {
                o.put("_type", NodeTag.sequence.name());
                o.put("steps", s.steps().stream().map(PlanJson::node).toList());
            }
            case TdsResult t -> {
                o.put("_type", NodeTag.tdsResult.name());
                o.put("shape", t.shape().name());
                o.put("columns", columns(t.columns()));
                o.put("sql", sql(t.sql()));
            }
            case ExecutionPlan.Keyed k -> {
                o.put("_type", NodeTag.keyed.name());
                o.put("keys", sql(k.keys()));
                o.put("keysOf", k.keysOf().name());
                o.put("admitted", new ArrayList<Object>(k.admitted()));
                o.put("keyFields", new ArrayList<Object>(k.keyFields()));
                List<Object> outputs = new ArrayList<>();
                for (ExecutionPlan.Keyed.Output out : k.outputs()) {
                    Map<String, Object> oo = new LinkedHashMap<>();
                    switch (out) {
                        case ExecutionPlan.Keyed.Fixed f -> {
                            oo.put("_type", OutputTag.fixed.name());
                        }
                        case ExecutionPlan.Keyed.PerKey p -> {
                            oo.put("_type", OutputTag.perKey.name());
                            oo.put("name", p.name());
                        }
                    }
                    oo.put("field", out.field());
                    oo.put("column", columns(List.of(out.column())).get(0));
                    outputs.add(oo);
                }
                o.put("outputs", outputs);
                o.put("perKeyAt", k.perKeyAt());
                o.put("body", sql(k.body()));
                o.put("snapshot", k.snapshot().name());
                o.put("maxColumns", k.maxColumns());
                o.put("shape", k.shape().name());
            }
            case ExecutionPlan.Update u -> {
                o.put("_type", NodeTag.update.name());
                o.put("sql", sql(u.sql()));
                if (u.count() != null) {
                    o.put("count", u.count());
                }
            }
            case ExecutionPlan.Check k -> {
                o.put("_type", NodeTag.check.name());
                o.put("sql", sql(k.sql()));
            }
            case ExecutionPlan.Effect e -> {
                o.put("_type", NodeTag.effect.name());
                o.put("sql", sql(e.sql()));
                if (e.script() != null) {
                    Map<String, Object> so = new LinkedHashMap<>();
                    so.put("statements", new ArrayList<Object>(e.script().statements()));
                    so.put("bracketed", e.script().bracketed());
                    so.put("abort", e.script().abort());
                    o.put("script", so);
                }
            }
            case ExecutionPlan.Load u -> {
                o.put("_type", NodeTag.load.name());
                o.put("identity", u.identity());
                o.put("cadence", u.cadence().name());
                List<Object> steps = new ArrayList<>();
                for (LoadStep step : u.steps()) {
                    steps.add(setupStep(step));
                }
                o.put("steps", steps);
                o.put("target", target(u.target()));
                if (!u.content().isEmpty()) {
                    // the bundle inline (a plan written whole); writeBundle moves each text to a blob of its own
                    o.put(CONTENT, new LinkedHashMap<String, Object>(u.content()));
                }
            }
            case ExecutionPlan.Constant c -> {
                o.put("_type", NodeTag.constant.name());
                o.put("columns", columns(c.columns()));
                o.put("cells", c.cells());
            }
        }
        return o;
    }

    /** {@code columns} with their three type facts, as a JSON array's text: a result's columns handed to a host that
     *  runs its statement, and read back with its rows ({@link #readColumns}). A PRODUCT API, stated (J40 of the edge
     *  audit, 2026-11-18): the lite plan format's own spelling of a plan's columns, which a host's answer carries; the
     *  edge's host answers reuse it rather than spell the format a second time. */
    public static String writeColumns(List<ExecutionPlan.Column> columns) {
        return Json.toCompact(columns(columns));
    }

    /** {@link #writeColumns}'s text read back (a product API, as {@link #writeColumns}: J40, 2026-11-18). */
    public static List<ExecutionPlan.Column> readColumns(String json) {
        if (!(Json.parse(json) instanceof Json.Arr columns)) {
            throw new IllegalArgumentException("a plan's columns are a JSON array: " + json);
        }
        return readRelationColumns(columns);
    }

    /** The columns with their three type facts (format 5's relation columns; a tabular result's since format 6). */
    /** Columns with their type facts as JSON: a test plan's constant side writes its columns so. */
    public static List<Object> columnsJson(List<ExecutionPlan.Column> columns) {
        return columns(columns);
    }

    private static List<Object> columns(List<ExecutionPlan.Column> columns) {
        List<Object> cols = new ArrayList<>();
        for (ExecutionPlan.Column c : columns) {
            Map<String, Object> co = new LinkedHashMap<>();
            co.put("name", c.name());
            co.put("type", c.type());
            co.put("multiplicity", multiplicity(c.multiplicity()));
            co.put("slot", c.slot());
            co.put("store", store(c.store()));   // null: computed, no declared type
            co.put("precision", c.precision() == null ? null : c.precision().name());   // null: no temporal of its own
            // null: no precise decimal (v57: a Decimal(p,s)'s digits as data, its type the plain path)
            Map<String, Object> digits = null;
            if (c.decimal() != null) {
                digits = new LinkedHashMap<>();
                digits.put("precision", c.decimal().precision());
                digits.put("scale", c.decimal().scale());
            }
            // omitted when null (2026-11-18, ruling (A): lean SQL's G3; the reader reads it absent as null)
            if (digits != null) co.put("decimal", digits);
            // omitted when none (v62, census C06): the keys with arguments of the graph JSON the cells hold
            if (!c.graphKeys().isEmpty()) co.put("graphKeys", graphKeys(c.graphKeys()));
            cols.add(co);
        }
        return cols;
    }

    private static List<Object> graphKeys(List<ExecutionPlan.GraphKey> keys) {
        List<Object> out = new ArrayList<>(keys.size());
        for (ExecutionPlan.GraphKey k : keys) {
            Map<String, Object> ko = new LinkedHashMap<>();
            ko.put("key", k.key());
            ko.put("property", k.property());
            List<Object> args = new ArrayList<>(k.arguments().size());
            for (ExecutionPlan.GraphKey.Argument a : k.arguments()) {
                Map<String, Object> ao = new LinkedHashMap<>();
                ao.put("kind", a.kind().name());
                ao.put("written", a.written());
                args.add(ao);
            }
            ko.put("arguments", args);
            out.add(ko);
        }
        return out;
    }

    /** {@link #graphKeys}'s inverse; absent reads as none. */
    private static List<ExecutionPlan.GraphKey> readGraphKeys(Json.@com.legend.base.Nullable Arr keys) {
        if (keys == null) {
            return List.of();
        }
        List<ExecutionPlan.GraphKey> out = new ArrayList<>(keys.items().size());
        for (Json.Node n : keys.items()) {
            Json.Obj ko = (Json.Obj) n;
            List<ExecutionPlan.GraphKey.Argument> args = new ArrayList<>();
            for (Json.Node a : ko.getArr("arguments").items()) {
                Json.Obj ao = (Json.Obj) a;
                args.add(new ExecutionPlan.GraphKey.Argument(ExecutionPlan.GraphKey.Kind.valueOf(ao.getString("kind")),
                        ao.getString("written")));
            }
            out.add(new ExecutionPlan.GraphKey(ko.getString("key"), ko.getString("property"), args));
        }
        return out;
    }

    private static Map<String, Object> sql(Sql s) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("statement", s.statement());
        List<Object> slots = new ArrayList<>();
        for (Slot slot : s.slots()) {
            Map<String, Object> so = new LinkedHashMap<>();
            so.put("parameter", slot.parameter());
            so.put("binding", binding(slot.binding()));
            slots.add(so);
        }
        o.put("slots", slots);
        if (!s.regions().isEmpty()) {
            List<Object> regions = new ArrayList<>();
            for (ExecutionPlan.Region r : s.regions()) {
                Map<String, Object> ro = new LinkedHashMap<>();
                ro.put("start", r.start());
                ro.put("end", r.end());
                ro.put("lead", r.lead());
                ro.put("separator", r.separator());
                ro.put("empty", r.empty());
                ro.put("firstSlot", r.firstSlot());
                ro.put("slotCount", r.slotCount());
                ro.put("counters", r.counters());
                regions.add(ro);
            }
            o.put("regions", regions);
        }
        o.put("target", target(s.target()));
        if (!s.sites().isEmpty()) {
            // the raise sites its text can send, as the renderer numbered them (typed at render, never read from the text)
            o.put("sites", sitesJson(s.sites()));
        }
        if (s.stamp() != null) {
            o.put("stamp", s.stamp());
        }
        if (!s.content().isEmpty()) {
            // the payloads its slots bind, inline (a plan written whole); writeBundle moves each to a blob of its own
            o.put(CONTENT, new LinkedHashMap<String, Object>(s.content()));
        }
        // the typed SQL tree (MirJson; the plan path program's step 1b): a plan read back is as typed as the planner's
        o.put("tree", s.tree() == null ? null : MirJson.query(s.tree()));
        return o;
    }

    private static Map<String, Object> binding(ExecutionPlan.Binding binding) {
        Map<String, Object> o = new LinkedHashMap<>();
        switch (binding) {
            case ExecutionPlan.Binding.One one -> {
                o.put("_type", BindingTag.one.name());
                o.put("nullType", one.nullType());
                ExecutionPlan.AsText asText = one.asText();
                if (asText != null) {
                    o.put("asText", new LinkedHashMap<String, Object>());
                }
            }
            case ExecutionPlan.Binding.Array array -> {
                o.put("_type", BindingTag.array.name());
                o.put("elementSqlType", array.elementSqlType());
                if (array.fraction() != null) {
                    o.put("fraction", array.fraction());
                }
            }
            case ExecutionPlan.Binding.Key key -> {
                o.put("_type", BindingTag.key.name());
                o.put("cell", key.cell());
            }
            case ExecutionPlan.Binding.Source src -> {
                o.put("_type", BindingTag.source.name());
                o.put("location", src.location());
            }
            case ExecutionPlan.Binding.Payload payload -> {
                o.put("_type", BindingTag.payload.name());
                o.put("digest", payload.digest());
                o.put("characters", payload.characters());
            }
        }
        return o;
    }

    /** {@code target} in the lite format, alone: an unambiguous spelling of its whole content (a runner keys a shared
     *  database by it, decision A). */
    public static String writeTarget(Target target) {
        // the target as a plan writes it: its loads by identity (a key names what a target holds by its digests)
        Map<String, Object> t = target(target);
        hoistLoads(t);
        return Json.toCompact(t);
    }

    /** What {@code target}'s database IS, as {@link #writeTarget} writes it: its database and the settings it is made
     *  with -- no session statement, no load, no read-back and no transaction (the re-audit's S8), which are not what it
     *  holds (exec keeps a project's database by it, {@code exec.PlanSessions.projectKey}; the C final audit's J2,
     *  2026-11-12: until then exec built a target of its own to write it, and the run side builds no plan record that
     *  carries text). */
    public static String writeHeldDatabase(Target target) {
        return writeTarget(new Target(target.database(), List.of(), List.of(), null, target.settings(), null));
    }

    /** {@code t} as a JSON object (the test plan's format writes an appeal's replay target so: step 8b). */
    public static Map<String, Object> targetJson(Target t) {
        return target(t);
    }

    /** {@link #targetJson}'s inverse. */
    public static Target targetOf(Json.Obj t) {
        return readTarget(t);
    }

    private static Map<String, Object> target(Target t) {
        Map<String, Object> to = new LinkedHashMap<>();
        to.put("database", database(t.database()));
        to.put("session", t.session());
        // inline here; the plan's writer moves each to its load section once (hoistLoads)
        to.put("loads", t.loads().stream().map(PlanJson::node).toList());
        // the error read-back the target declares (C2, 2026-11-12: MariaDB's and MySQL's), written where there is one
        if (t.raiseReadBack() != null) {
            Map<String, Object> readBack = new LinkedHashMap<>();
            readBack.put("read", t.raiseReadBack().read());
            readBack.put("reset", t.raiseReadBack().reset());
            to.put("raiseReadBack", readBack);
        }
        // the settings the target's database must have (SHOULD-FIX 3, 2026-11-12: H2's), written where there are some
        if (t.settings() != null) {
            Map<String, Object> settings = new LinkedHashMap<>();
            settings.put("required", t.settings().required().stream().map(s -> {
                Map<String, Object> one = new LinkedHashMap<>();
                one.put("name", s.name());
                one.put("value", s.value());
                return one;
            }).toList());
            // none for a declared database run as it is (its required list empty: the third re-audit's MUST-FIX 2)
            if (t.settings().readBack() != null) {
                settings.put("readBack", t.settings().readBack());
            }
            to.put("settings", settings);
        }
        // the statements a host opens, commits and rolls back a transaction with (the re-audit's S8, 2026-11-12:
        // DuckDB's), written where the target's database has them
        if (t.transaction() != null) {
            to.put("transaction", transaction(t.transaction()));
        }
        return to;
    }

    private static Map<String, Object> transaction(ExecutionPlan.Transaction t) {
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("begin", t.begin());
        o.put("commit", t.commit());
        o.put("rollback", t.rollback());
        return o;
    }

    private static ExecutionPlan.Transaction readTransaction(Json.Obj t, String what) {
        only(t, what, "begin", "commit", "rollback");
        return new ExecutionPlan.Transaction(t.getStringArray("begin"), t.getStringArray("commit"),
                t.getStringArray("rollback"));
    }

    private static Map<String, Object> database(ExecutionPlan.Database database) {
        Map<String, Object> o = new LinkedHashMap<>();
        switch (database) {
            case ExecutionPlan.Database.Declared d -> {
                o.put("_type", DatabaseTag.declared.name());
                o.put("connection", ConnectionWire.write(d.connection()));
                o.put("project", project(d.project()));
            }
            case ExecutionPlan.Database.Platform p -> {
                o.put("_type", DatabaseTag.platform.name());
                o.put("databaseType", p.type().name());
                o.put("project", project(p.project()));
            }
            case ExecutionPlan.Database.System s -> {
                o.put("_type", DatabaseTag.system.name());
                o.put("databaseType", s.type().name());
                o.put("graphKey", s.graphKey());
            }
        }
        return o;
    }

    /** A data reference's JSON: its namespace, name, digest, size and declared format. */
    private static Map<String, Object> ref(DataRef r) {
        Map<String, Object> ref = new LinkedHashMap<>();
        ref.put("namespace", r.namespace().name());
        ref.put("name", r.name());
        ref.put("digest", r.digest());
        ref.put("size", r.size());
        Map<String, Object> format = new LinkedHashMap<>();
        switch (r.format()) {
            case DataRef.Csv csv -> {
                format.put("_type", "csv");
                format.put("delimiter", String.valueOf(csv.delimiter()));
                format.put("quote", String.valueOf(csv.quote()));
            }
            case DataRef.Statements statements -> format.put("_type", "statements");
            case DataRef.DetectedCsv detected -> format.put("_type", "detectedCsv");
            case DataRef.Parquet parquet -> format.put("_type", "parquet");
            case DataRef.Json json -> format.put("_type", "json");
        }
        ref.put("format", format);
        return ref;
    }

    /** A load step's JSON, as a plan's load writes it: the compatibility edge's record of the SQL-text replay's copy of a load
     *  writes its steps so (B2b, 2026-11-11). A PRODUCT API, stated (J40 of the edge audit, 2026-11-18): the lite plan
     *  format's own spelling of a load step; the edge's records reuse it rather than spell the format a second time. */
    public static Map<String, Object> loadStepJson(LoadStep step) {
        return setupStep(step);
    }

    /** A load step read from {@link #loadStepJson}'s JSON. */
    public static LoadStep loadStepOf(Json.Obj o) {
        return readLoadStep(o);
    }

    /** A load's bundle read: each text by its digest, a text whose bytes are not its digest refused by name here, where
     *  an untrusted plan is read (the portable SHA-256: the planner runs on WebAssembly, which has no MessageDigest); the
     *  load refuses a bundle that lacks a digest its steps read. {@code what} names the bundle's holder. */
    public static Map<String, String> contentOf(Json.@com.legend.base.Nullable Obj bundle, String what) {
        Map<String, String> content = new LinkedHashMap<>();
        if (bundle != null) {
            bundle.fields().forEach((digest, text) -> content.put(digest, ((Json.Str) text).value()));
        }
        content.forEach((digest, text) -> {
            if (!com.legend.cache.Hash.ofUtf8(text).hex().equals(digest)) {
                throw new IllegalArgumentException(what + "'s bundle holds bytes that are not their digest " + digest);
            }
        });
        return content;
    }

    private static Map<String, Object> setupStep(LoadStep step) {
        Map<String, Object> o = new LinkedHashMap<>();
        switch (step) {
            case LoadStep.Statement s -> {
                o.put("_type", SetupTag.statement.name());
                o.put("sql", s.sql());
            }
            case LoadStep.Statements st -> {
                o.put("_type", SetupTag.statements.name());
                o.put("ref", ref(st.ref()));
                o.put("table", st.table());
            }
            case LoadStep.File f -> {
                o.put("_type", SetupTag.file.name());
                o.put("ref", ref(f.ref()));
                o.put("sizeLimitMegabytes", f.sizeLimitMegabytes());
                Map<String, Object> delivery = new LinkedHashMap<>();
                switch (f.delivery()) {
                    case LoadStep.Delivery.Reads r -> {
                        delivery.put("_type", "reads");
                        delivery.put("statements", r.statements());
                        delivery.put("after", r.after());
                        if (!r.sites().isEmpty()) {
                            delivery.put("sites", sitesJson(r.sites()));
                        }
                    }
                }
                o.put("delivery", delivery);
            }
            case LoadStep.Bound b -> {
                o.put("_type", SetupTag.bound.name());
                o.put("sql", b.sql());
                o.put("reach", b.reach().name());
                List<Object> binds = new ArrayList<>();
                for (LoadStep.Bind bind : b.binds()) {
                    Map<String, Object> each = new LinkedHashMap<>();
                    switch (bind) {
                        case LoadStep.Bind.Value v -> {
                            each.put("_type", BindTag.value.name());
                            each.put("text", v.text());
                        }
                        case LoadStep.Bind.Held h -> {
                            each.put("_type", BindTag.held.name());
                            each.put("name", h.name());
                            each.put("field", h.field());
                        }
                    }
                    binds.add(each);
                }
                o.put("binds", binds);
            }
            case LoadStep.Stream s -> {
                o.put("_type", SetupTag.stream.name());
                o.put("plane", s.plane());
                o.put("sql", s.sql());
                o.put("schema", s.schema());
                o.put("table", s.table());
                o.put("prepare", s.prepare());
                o.put("count", s.count());
                o.put("transaction", transaction(s.transaction()));
            }
            case LoadStep.Attach a -> {
                o.put("_type", SetupTag.attach.name());
                o.put("held", a.held());
                o.put("as", a.as());
                o.put("reach", a.reach().name());
            }
        }
        return o;
    }

    // ---- read -------------------------------------------------------------------------------------------------------

    /** How deep a plan's JSON may nest: its typed SQL tree nests as the query does (a class instance's text, spelled
     *  over its layout, nests a CASE and a CONCAT per property per level), far past the reader's default of 64, which
     *  guards a server against hostile input; a plan is the planner's own text. */
    public static final int MAX_DEPTH = 4096;

    public static ExecutionPlan read(String json) {
        return readTree(json, Map.of());
    }

    private static ExecutionPlan readTree(String json, Map<String, String> blobs) {
        if (!(Json.parse(json, new Json.Config(MAX_DEPTH)) instanceof Json.Obj o)) {
            throw new IllegalArgumentException("a plan's JSON is an object");
        }
        String format = o.getStringOr("format", null);
        if (!FORMAT.equals(format) || o.getIntOr("version", -1) != VERSION) {
            throw new IllegalArgumentException("not a " + FORMAT + " v" + VERSION + " plan (format " + format
                    + ", version " + o.getIntOr("version", -1) + ")");
        }
        attachBlobs(o, blobs);
        inlineLoads(o, o.getArr("loads"));
        List<Parameter> parameters = new ArrayList<>();
        for (Json.Node n : o.getArr("parameters").items()) {
            parameters.add(readParameter((Json.Obj) n));
        }
        ExecutionPlan plan = new ExecutionPlan(parameters, readNode(o.getObj("root")), o.getBool("writes"));
        // the raises the plan carries are its statements' (v53, phase D's option (D)): a map that says otherwise is
        // refused by name, never trusted over the statements
        java.util.SortedSet<String> carried = new java.util.TreeSet<>();
        for (Json.Node e : o.getArr("raises").items()) {
            carried.add(((Json.Str) e).value());
        }
        java.util.SortedSet<String> stated = raises(plan);
        if (!stated.equals(carried)) {
            throw new IllegalArgumentException("a plan's raises are its statements' raises " + stated
                    + ", and this one carries " + carried);
        }
        return plan;
    }

    /** Each holder of a bundle in {@code tree} given back the blobs it names that it does not hold inline (L6c): a
     *  load, those its CONTENT steps name; a statement, the payloads its slots bind (the JSON pass, 2026-11-11). A digest
     *  {@code blobs} lacks is left out, and the holder refuses itself by name when it is read. */
    private static void attachBlobs(Json.Node tree, Map<String, String> blobs) {
        if (blobs.isEmpty()) {
            return;
        }
        List<Json.Obj> holders = new ArrayList<>();
        collectLoads(tree, holders);
        collectStatements(tree, holders);
        for (Json.Obj holder : holders) {
            LinkedHashMap<String, Json.Node> named = new LinkedHashMap<>();
            Json.Obj inline = holder.getObjOr(CONTENT, null);
            if (inline != null) {
                named.putAll(inline.fields());
            }
            for (String digest : namedDigests(holder)) {
                String text = blobs.get(digest);
                if (text != null && !named.containsKey(digest)) {
                    named.put(digest, new Json.Str(text));
                }
            }
            if (!named.isEmpty()) {
                holder.fields().put(CONTENT, new Json.Obj(named));
            }
        }
    }

    /** The digests {@code holder} names: a load's CONTENT steps', a statement's payload slots'. */
    private static List<String> namedDigests(Json.Obj holder) {
        List<String> out = new ArrayList<>();
        Json.Node steps = holder.getOr("steps", null);
        if (steps instanceof Json.Arr arr && holder.fields().containsKey("identity")) {
            for (Json.Node s : arr.items()) {
                Json.Obj ref = ((Json.Obj) s).getObjOr("ref", null);
                if (ref != null && DataRef.Namespace.CONTENT.name().equals(ref.getString("namespace"))) {
                    out.add(ref.getString("digest"));
                }
            }
        }
        Json.Node slots = holder.getOr("slots", null);
        if (slots instanceof Json.Arr arr && holder.fields().containsKey("statement")) {
            for (Json.Node s : arr.items()) {
                Json.Obj binding = ((Json.Obj) s).getObj("binding");
                if (BindingTag.payload.name().equals(binding.getString("_type"))) {
                    out.add(binding.getString("digest"));
                }
            }
        }
        return out;
    }

    /** Every statement in a read plan's tree: an object holding {@code statement} and {@code slots}. */
    private static void collectStatements(Json.Node o, List<Json.Obj> out) {
        if (o instanceof Json.Obj m) {
            if (m.fields().containsKey("statement") && m.fields().get("slots") instanceof Json.Arr) {
                out.add(m);
            }
            for (Json.Node v : m.fields().values()) {
                collectStatements(v, out);
            }
        } else if (o instanceof Json.Arr l) {
            for (Json.Node v : l.items()) {
                collectStatements(v, out);
            }
        }
    }

    /** {@link #parameterJson}'s inverse. */
    public static Parameter parameterOf(Json.Obj o) {
        return readParameter(o);
    }

    /** A data reference's declared format (decision 6): {@code csv}, its delimiter and quote one character each. */
    private static DataRef.Format format(Json.Obj o) {
        return switch (o.getString("_type")) {
            case "csv" -> new DataRef.Csv(oneChar(o.getString("delimiter")), oneChar(o.getString("quote")));
            case "statements" -> DataRef.Statements.JSON;
            case "detectedCsv" -> DataRef.DetectedCsv.DETECTED;
            case "parquet" -> DataRef.Parquet.PARQUET;
            case "json" -> DataRef.Json.RECORDS;
            default -> throw new IllegalArgumentException("a data reference's format is csv or rows: "
                    + o.getString("_type"));
        };
    }

    private static char oneChar(String s) {
        if (s.length() != 1) {
            throw new IllegalArgumentException("a CSV format's delimiter and quote are one character each: '" + s + "'");
        }
        return s.charAt(0);
    }

    private static Parameter readParameter(Json.Obj o) {
        return new Parameter(o.getString("name"), o.getString("type"), readMultiplicity(o.getObj("multiplicity")),
                o.getStringArray("enumValues"));
    }

    private static Multiplicity readMultiplicity(Json.Obj o) {
        return new Multiplicity(o.getInt("lower"), o.has("upper") ? o.getInt("upper") : null);
    }

    /** {@link #nodeJson}'s inverse. */
    public static Node nodeOf(Json.Obj o) {
        return readNode(o);
    }

    private static Node readNode(Json.Obj o) {
        return switch (tag(NodeTag.class, o, "plan node")) {
            case sequence -> {
                List<Node> steps = new ArrayList<>();
                for (Json.Node n : o.getArr("steps").items()) {
                    steps.add(readNode((Json.Obj) n));
                }
                yield new Sequence(steps);
            }
            case tdsResult -> new TdsResult(named(TdsResult.Shape.class, o.getString("shape"), "typed result shape"),
                    readRelationColumns(o.getArr("columns")), readSql(o.getObj("sql")));
            case keyed -> {
                List<ExecutionPlan.Keyed.Output> outputs = new ArrayList<>();
                for (Json.Node n : o.getArr("outputs").items()) {
                    Json.Obj oo = (Json.Obj) n;
                    ExecutionPlan.Column column = readRelationColumns(new Json.Arr(List.of(oo.getObj("column")))).get(0);
                    outputs.add(switch (tag(OutputTag.class, oo, "keyed output")) {
                        case fixed -> new ExecutionPlan.Keyed.Fixed(column, oo.getString("field"));
                        case perKey -> new ExecutionPlan.Keyed.PerKey(column, oo.getInt("name"), oo.getString("field"));
                    });
                }
                List<String> keyFields = new ArrayList<>();
                for (Json.Node n : o.getArr("keyFields").items()) {
                    keyFields.add(((Json.Str) n).value());
                }
                List<String> admitted = new ArrayList<>();
                for (Json.Node n : o.getArr("admitted").items()) {
                    admitted.add(((Json.Str) n).value());
                }
                yield new ExecutionPlan.Keyed(readSql(o.getObj("keys")),
                        named(ExecutionPlan.Keyed.KeysOf.class, o.getString("keysOf"), "keyed keys"),
                        admitted, keyFields,
                        outputs, o.getInt("perKeyAt"),
                        readSql(o.getObj("body")),
                        named(ExecutionPlan.Keyed.Snapshot.class, o.getString("snapshot"), "keyed snapshot"),
                        o.getOr("maxColumns", null) == null ? null : o.getInt("maxColumns"),
                        named(TdsResult.Shape.class, o.getString("shape"), "keyed result shape"));
            }
            case update -> new ExecutionPlan.Update(readSql(o.getObj("sql")), o.has("count") ? o.getString("count")
                    : null);
            case check -> new ExecutionPlan.Check(readSql(o.getObj("sql")));
            case effect -> {
                Json.Obj so = o.getObjOr("script", null);
                if (so == null) {
                    yield new ExecutionPlan.Effect(readSql(o.getObj("sql")));
                }
                List<String> statements = new ArrayList<>();
                for (Json.Node n : so.getArr("statements").items()) {
                    statements.add(((Json.Str) n).value());
                }
                yield new ExecutionPlan.Effect(readSql(o.getObj("sql")), new ExecutionPlan.Effect.Script(statements,
                        so.getString("bracketed"), so.getOr("abort", null) == null ? null : so.getString("abort")));
            }
            case load -> {
                List<LoadStep> steps = new ArrayList<>();
                for (Json.Node n : o.getArr("steps").items()) {
                    steps.add(readLoadStep((Json.Obj) n));
                }
                Map<String, String> content = contentOf(o.getObjOr(CONTENT, null), "the load "
                        + o.getString("identity"));
                yield new ExecutionPlan.Load(o.getString("identity"),
                        ExecutionPlan.Load.Cadence.valueOf(o.getString("cadence")), steps,
                        readTarget(o.getObj("target")), content);
            }
            case constant -> {
                List<List<String>> cells = new ArrayList<>();
                for (Json.Node r : o.getArr("cells").items()) {
                    if (!(r instanceof Json.Arr row)) {
                        throw new IllegalArgumentException("a constant answer's row is an array of cells");
                    }
                    List<String> out = new ArrayList<>();
                    for (Json.Node cell : row.items()) {
                        out.add(switch (cell) {
                            case Json.Str s -> s.value();
                            case Json.Null x -> null;
                            case Json.Num x -> throw notTextSide();
                            case Json.Bool x -> throw notTextSide();
                            case Json.Obj x -> throw notTextSide();
                            case Json.Arr x -> throw notTextSide();
                        });
                    }
                    cells.add(out);
                }
                yield new ExecutionPlan.Constant(readRelationColumns(o.getArr("columns")), cells);
            }
        };
    }

    private static IllegalArgumentException notTextSide() {
        return new IllegalArgumentException("a constant side's cell is text or null (the program's own spelling)");
    }

    /** {@link #columnsJson}'s inverse. */
    public static List<ExecutionPlan.Column> columnsOf(Json.Arr columns) {
        return readRelationColumns(columns);
    }

    /** Rows of TEXT cells (each a String or null): a constant's, as the program wrote them; {@code what} names the
     *  place that holds them. */
    public static List<List<String>> textCells(Json.Arr rows, String what) {
        List<List<String>> cells = new ArrayList<>();
        for (Json.Node r : rows.items()) {
            if (!(r instanceof Json.Arr row)) {
                throw new IllegalArgumentException(what + "'s row is an array of cells");
            }
            List<String> out = new ArrayList<>();
            for (Json.Node cell : row.items()) {
                out.add(switch (cell) {
                    case Json.Str s -> s.value();
                    case Json.Null x -> null;
                    case Json.Num x -> throw notTextSide();
                    case Json.Bool x -> throw notTextSide();
                    case Json.Obj x -> throw notTextSide();
                    case Json.Arr x -> throw notTextSide();
                });
            }
            cells.add(out);
        }
        return cells;
    }

    private static List<ExecutionPlan.Column> readRelationColumns(Json.Arr columns) {
        List<ExecutionPlan.Column> cols = new ArrayList<>();
        for (Json.Node n : columns.items()) {
            Json.Obj c = (Json.Obj) n;
            String precision = c.getStringOr("precision", null);
            cols.add(new ExecutionPlan.Column(c.getString("name"), c.getString("type"),
                    readMultiplicity(c.getObj("multiplicity")), c.getStringOr("slot", null),
                    readStore(c.getObjOr("store", null)),
                    precision == null ? null : ExecutionPlan.Precision.valueOf(precision),
                    readDecimal(c.getObjOr("decimal", null)), readGraphKeys(c.getArrOr("graphKeys", null))));
        }
        return cols;
    }

    private static ExecutionPlan.@com.legend.base.Nullable DecimalDigits readDecimal(@com.legend.base.Nullable Json.Obj o) {
        return o == null ? null : new ExecutionPlan.DecimalDigits(o.getInt("precision"), o.getInt("scale"));
    }

    private static ExecutionPlan.Binding readBinding(Json.Obj o) {
        return switch (tag(BindingTag.class, o, "binding")) {
            case one -> {
                Json.Obj t = o.getObjOr("asText", null);
                ExecutionPlan.AsText asText = t == null ? null
                        : new ExecutionPlan.AsText();
                yield new ExecutionPlan.Binding.One(o.getString("nullType"), asText);
            }
            case array -> new ExecutionPlan.Binding.Array(o.getString("elementSqlType"),
                    o.has("fraction") ? o.getInt("fraction") : null);
            case key -> new ExecutionPlan.Binding.Key(o.getInt("cell"));
            case source -> new ExecutionPlan.Binding.Source(o.getString("location"));
            case payload -> new ExecutionPlan.Binding.Payload(o.getString("digest"), o.getInt("characters"));
        };
    }

    private static Sql readSql(Json.Obj o) {
        List<Slot> slots = new ArrayList<>();
        for (Json.Node n : o.getArr("slots").items()) {
            Json.Obj s = (Json.Obj) n;
            slots.add(new Slot(s.getString("parameter"), readBinding(s.getObj("binding"))));
        }
        Json.Node tree = o.getOr("tree", null);
        List<ExecutionPlan.Region> regions = new ArrayList<>();
        Json.Node rs = o.getOr("regions", null);
        if (rs != null) {
            for (Json.Node n : ((Json.Arr) rs).items()) {
                Json.Obj r = (Json.Obj) n;
                List<Integer> counters = new ArrayList<>();
                for (Json.Node c : r.getArr("counters").items()) {
                    counters.add(Math.toIntExact(((Json.Num) c).longValue()));
                }
                regions.add(new ExecutionPlan.Region(r.getInt("start"), r.getInt("end"), r.getString("lead"),
                        r.getString("separator"), r.getStringOr("empty", null), r.getInt("firstSlot"),
                        r.getInt("slotCount"), counters));
            }
        }
        if (o.getOr("raises", null) != null) {
            throw new IllegalArgumentException("a statement's raises are its sites (v56), and this one carries"
                    + " kinds");
        }
        List<ExecutionPlan.Site> raised = readSites(o);
        return new Sql(o.getString("statement"), slots, readTarget(o.getObj("target")),
                tree == null ? null : MirJson.readQuery((Json.Obj) tree), regions, o.getStringOr("stamp", null),
                contentOf(o.getObjOr(CONTENT, null), "the statement")).raising(raised);
    }

    /** THE SITES OF {@code statement}, one of {@code plan}'s statements, as JSON (v56): what a host that runs that text
     *  alone (a text plan's {@code sql}) reads a token it raises through. None where the statement declares none; a text
     *  that raises a token and is none of the plan's statements refused by name; two statements of the text declaring different sites refused by name. */
    public static List<Map<String, Object>> sitesOf(ExecutionPlan plan, String statement) {
        List<List<ExecutionPlan.Site>> found = new ArrayList<>();
        statementsOf(plan.root(), statement, found);
        java.util.Set<List<ExecutionPlan.Site>> distinct = new java.util.LinkedHashSet<>(found);
        if (distinct.size() > 1) {
            throw new IllegalStateException("two statements of one text declare different raise sites: " + distinct);
        }
        if (distinct.isEmpty() && statement.contains(com.legend.sql.RaiseKind.TOKEN)) {
            throw new IllegalStateException("a text that raises a site's token is none of its plan's statements, so no"
                    + " site table declares its tokens: " + statement);
        }
        return distinct.isEmpty() ? List.of() : sitesJson(distinct.iterator().next());
    }

    private static void statementsOf(ExecutionPlan.Node node, String statement, List<List<ExecutionPlan.Site>> into) {
        java.util.function.Consumer<Sql> each = sql -> {
            if (sql.statement().equals(statement)) {
                into.add(sql.sites());
            }
        };
        switch (node) {
            case ExecutionPlan.Sequence s -> s.steps().forEach(step -> statementsOf(step, statement, into));
            case ExecutionPlan.TdsResult t -> each.accept(t.sql());
            case ExecutionPlan.Keyed k -> {
                each.accept(k.keys());
                each.accept(k.body());
            }
            case ExecutionPlan.Update u -> each.accept(u.sql());
            case ExecutionPlan.Check c -> each.accept(c.sql());
            case ExecutionPlan.Effect e -> each.accept(e.sql());
            case ExecutionPlan.Load l -> {
                // a load's statements raise no site of a text plan's statement
            }
            case ExecutionPlan.Constant c -> {
                // rows, no statement
            }
        }
    }

    /** A statement's raise sites as JSON (v60): each {@code n}, {@code kind}, and its
     *  {@code operands} where it has any, each one key ({@link Operand#key}) and its value (a Float, a Decimal, a date
     *  and a date-time as text, so no digit is lost to a JSON number; a computed operand {@code true}). */
    private static List<Map<String, Object>> sitesJson(List<ExecutionPlan.Site> sites) {
        List<Map<String, Object>> out = new ArrayList<>(sites.size());
        for (ExecutionPlan.Site site : sites) {
            Map<String, Object> so = new LinkedHashMap<>();
            so.put("n", site.n());
            so.put("kind", site.kind().name());
            if (!site.operands().isEmpty()) {
                so.put("operands", site.operands().stream().map(PlanJson::operandJson).toList());
            }
            out.add(so);
        }
        return out;
    }

    private static Map<String, Object> operandJson(Operand o) {
        Object value = switch (o) {
            case Operand.Text t -> t.value();
            case Operand.Int i -> i.value();
            case Operand.Flt f -> Double.toString(f.value());
            case Operand.Dec d -> d.value().toString();
            case Operand.Bool b -> b.value();
            case Operand.Day d -> d.iso();
            case Operand.Instant t -> t.iso();
            case Operand.Computed c -> true;
        };
        return Map.of(o.key(), value);
    }

    /** Each operand's reader by its one JSON key ({@link Operand#key}): a table, keyed by the operand's own key, so the
     *  wire names are the record's, written once. */
    private static final Map<String, java.util.function.Function<Json.Node, Operand>> OPERAND_READERS = operandReaders();

    private static Map<String, java.util.function.Function<Json.Node, Operand>> operandReaders() {
        Map<String, java.util.function.Function<Json.Node, Operand>> m = new LinkedHashMap<>();
        m.put(new Operand.Text("").key(), v -> new Operand.Text(((Json.Str) v).value()));
        m.put(new Operand.Int(0).key(), v -> new Operand.Int(((Json.Num) v).longValue()));
        m.put(new Operand.Flt(0).key(), v -> new Operand.Flt(Double.parseDouble(((Json.Str) v).value())));
        m.put(new Operand.Dec(java.math.BigDecimal.ZERO).key(),
                v -> new Operand.Dec(new java.math.BigDecimal(((Json.Str) v).value())));
        m.put(new Operand.Bool(false).key(), v -> new Operand.Bool(((Json.Bool) v).value()));
        m.put(new Operand.Day("").key(), v -> new Operand.Day(((Json.Str) v).value()));
        m.put(new Operand.Instant("").key(), v -> new Operand.Instant(((Json.Str) v).value()));
        m.put(Operand.Computed.IT.key(), v -> {
            if (!(v instanceof Json.Bool b) || !b.value()) {
                throw new IllegalArgumentException("a computed operand's value is true: " + v);
            }
            return Operand.Computed.IT;
        });
        return java.util.Collections.unmodifiableMap(m);
    }

    private static Operand readOperand(Json.Node n) {
        if (!(n instanceof Json.Obj o) || o.fields().size() != 1) {
            throw new IllegalArgumentException("a raise site's operand is one key and its value: " + n);
        }
        Map.Entry<String, Json.Node> e = o.fields().entrySet().iterator().next();
        java.util.function.Function<Json.Node, Operand> reader = OPERAND_READERS.get(e.getKey());
        if (reader == null) {
            throw new IllegalArgumentException("unknown raise site operand '" + e.getKey() + "'");
        }
        return reader.apply(e.getValue());
    }

    /** The raise sites {@code o} carries ({@link #sitesJson}), none where it has none; a key a site does not have (a
     *  v58 site's {@code message}) refused by name: a site carries no words. */
    private static List<ExecutionPlan.Site> readSites(Json.Obj o) {
        Json.Node ss = o.getOr("sites", null);
        if (ss == null) {
            return List.of();
        }
        List<ExecutionPlan.Site> out = new ArrayList<>();
        for (Json.Node n : ((Json.Arr) ss).items()) {
            Json.Obj so = (Json.Obj) n;
            only(so, "a raise site", "n", "kind", "where", "operands");
            List<Operand> operands = new ArrayList<>();
            Json.Node os = so.getOr("operands", null);
            if (os != null) {
                for (Json.Node on : ((Json.Arr) os).items()) {
                    operands.add(readOperand(on));
                }
            }
            out.add(new ExecutionPlan.Site(so.getInt("n"), named(com.legend.sql.RaiseKind.class,
                    so.getString("kind"), "raise kind"), operands));
        }
        return out;
    }

    private static Target readTarget(Json.Obj t) {
        // a key the target does not have is refused by name, as its read-back's and settings' are (the C final audit's
        // J4, 2026-11-12: until then one was ignored, so a misspelled "settings" read as a target that declares none)
        only(t, "a target", "database", "session", "loads", "raiseReadBack", "settings", "transaction");
        // the loads inline: the plan's reader gave each back from its load section (inlineLoads)
        List<ExecutionPlan.Load> loads = new ArrayList<>();
        for (Json.Node n : t.getArr("loads").items()) {
            if (!(n instanceof Json.Obj o) || !(readNode(o) instanceof ExecutionPlan.Load load)) {
                throw new IllegalArgumentException("a target's load is a load node: " + n);
            }
            loads.add(load);
        }
        ExecutionPlan.RaiseReadBack readBack = null;
        if (t.has("raiseReadBack")) {
            Json.Obj r = t.getObj("raiseReadBack");
            only(r, "a target's error read-back", "read", "reset");
            readBack = new ExecutionPlan.RaiseReadBack(r.getString("read"), r.getString("reset"));
        }
        ExecutionPlan.DatabaseSettings settings = null;
        if (t.has("settings")) {
            Json.Obj o = t.getObj("settings");
            only(o, "a target's database settings", "required", "readBack");
            List<ExecutionPlan.Setting> required = new ArrayList<>();
            for (Json.Node n : o.getArr("required").items()) {
                if (!(n instanceof Json.Obj one)) {
                    throw new IllegalArgumentException("a database setting is an object of its name and value: " + n);
                }
                only(one, "a database setting", "name", "value");
                required.add(new ExecutionPlan.Setting(one.getString("name"), one.getString("value")));
            }
            settings = new ExecutionPlan.DatabaseSettings(required, o.has("readBack") ? o.getString("readBack") : null);
        }
        ExecutionPlan.Transaction transaction = t.has("transaction")
                ? readTransaction(t.getObj("transaction"), "a target's transaction") : null;
        return new Target(readDatabase(t.getObj("database")), t.getStringArray("session"), loads, readBack, settings,
                transaction);
    }

    private static ExecutionPlan.Database readDatabase(Json.Obj o) {
        return switch (tag(DatabaseTag.class, o, "database")) {
            case declared -> new ExecutionPlan.Database.Declared(ConnectionWire.read(fields(o.getObj("connection"))),
                    readProject(o));
            case platform -> new ExecutionPlan.Database.Platform(
                    ConnectionWire.databaseType(o.getString("databaseType")), readProject(o));
            case system -> new ExecutionPlan.Database.System(
                    ConnectionWire.databaseType(o.getString("databaseType")), o.getString("graphKey"));
        };
    }

    /** A project database's identity (hole 7, 2026-11-08): its key and its refusal, or null for none (what fills it
     *  is the target's ONCE load, L3). */
    private static @com.legend.base.Nullable Map<String, Object> project(
            ExecutionPlan.@com.legend.base.Nullable Project project) {
        if (project == null) {
            return null;
        }
        Map<String, Object> o = new LinkedHashMap<>();
        o.put("key", project.key());
        // its refusal a code and its values (v60, stage B's BE: until then its sentence), in a fixed order
        com.legend.error.ErrorRecord r = project.refused();
        Map<String, Object> refused = null;
        if (r != null) {
            refused = new LinkedHashMap<>();
            refused.put("code", r.code().qualified());
            refused.put("values", r.values());
        }
        o.put("refused", refused);
        return o;
    }

    private static ExecutionPlan.@com.legend.base.Nullable Project readProject(Json.Obj database) {
        if (!database.has("project")) {
            throw new IllegalArgumentException("a declared or platform database read without its 'project'");
        }
        if (!(database.get("project") instanceof Json.Obj o)) {
            return null;
        }
        return new ExecutionPlan.Project(o.getString("key"), projectRefusal(o.getOr("refused", null)));
    }

    /** A project's refusal as the plan writes it, {@code {code, values}} or null; anything else refused by name. */
    private static com.legend.error.@com.legend.base.Nullable ErrorRecord projectRefusal(
            Json.@com.legend.base.Nullable Node node) {
        if (node == null || node instanceof Json.Null) {
            return null;
        }
        if (!(node instanceof Json.Obj r) || !(r.getOr("code", null) instanceof Json.Str code)
                || !(r.getOr("values", null) instanceof Json.Arr values) || r.fields().size() != 2) {
            throw new IllegalArgumentException("a project's refusal is {code, values}: " + node);
        }
        // its code qualified, as the test plan spells a record's (HostJson.wRecord), and one of the three a project's
        // data is refused by; its values exactly its sentence's (the BE audit 5's L6, 2026-11-21)
        if (!(com.legend.error.ErrorCode.named(code.value()) instanceof com.legend.error.CompileKind kind)
                || !PROJECT_REFUSALS.contains(kind)) {
            throw new IllegalArgumentException("a project's refusal's code is a project data refusal's: " + node);
        }
        List<String> texts = new ArrayList<>();
        for (Json.Node v : values.items()) {
            if (!(v instanceof Json.Str s)) {
                throw new IllegalArgumentException("a project's refusal's values are texts: " + node);
            }
            texts.add(s.value());
        }
        if (texts.size() < kind.arity()) {
            // at least its sentence's values, as a record's reader reads them (HostJson.rRecord; the BE audit 6's L-2)
            throw new IllegalArgumentException("a project's refusal " + kind.name() + " has at least " + kind.arity()
                    + " values: " + node);
        }
        return com.legend.error.ErrorRecord.of(kind, texts);
    }

    /** The codes a project's data is refused by ({@code setup.ProjectData.refusal}). */
    private static final java.util.Set<com.legend.error.CompileKind> PROJECT_REFUSALS = java.util.Set.of(
            com.legend.error.CompileKind.DATA_TABLE_EMPTY, com.legend.error.CompileKind.DATA_TABLE_UNDECLARED,
            com.legend.error.CompileKind.DATA_TABLE_DECLARED_TWICE);

    private static LoadStep readLoadStep(Json.Obj o) {
        return switch (tag(SetupTag.class, o, "setup step")) {
            case statement -> new LoadStep.Statement(o.getString("sql"));
            case statements -> {
                Json.Obj ref = o.getObj("ref");
                yield new LoadStep.Statements(new DataRef(DataRef.Namespace.valueOf(ref.getString("namespace")),
                        ref.getString("name"), ref.getString("digest"), ref.getLong("size"),
                        format(ref.getObj("format"))), o.getString("table"));
            }
            case file -> {
                // the reference refuses a path-shaped name as it is read (DataRef: never a machine's path in a plan)
                Json.Obj ref = o.getObj("ref");
                DataRef data = new DataRef(DataRef.Namespace.valueOf(ref.getString("namespace")), ref.getString("name"),
                        ref.getString("digest"), ref.getLong("size"), format(ref.getObj("format")));
                Json.Obj d = o.getObj("delivery");
                LoadStep.Delivery delivery = switch (d.getString("_type")) {
                    case "reads" -> new LoadStep.Delivery.Reads(d.getStringArray("statements"),
                            d.getStringArray("after"), readSites(d));
                    default -> throw new IllegalArgumentException("a file load's delivery is the database's reading of"
                            + " it: " + d.getString("_type"));
                };
                yield new LoadStep.File(data, delivery, o.getInt("sizeLimitMegabytes"));
            }
            case bound -> {
                // exactly the writer's keys: a key that might carry a value (a "secret", a "token") is refused as unknown
                only(o, "a bound statement", "_type", "sql", "reach", "binds");
                List<LoadStep.Bind> binds = new ArrayList<>();
                for (Json.Node n : o.getArr("binds").items()) {
                    Json.Obj b = (Json.Obj) n;
                    binds.add(switch (tag(BindTag.class, b, "bound statement's bind")) {
                        case value -> {
                            only(b, "a plan's own bound value", "_type", "text");
                            yield new LoadStep.Bind.Value(b.getString("text"));
                        }
                        case held -> {
                            only(b, "a held bound value", "_type", "name", "field");
                            yield new LoadStep.Bind.Held(b.getString("name"), b.getString("field"));
                        }
                    });
                }
                yield new LoadStep.Bound(o.getString("sql"), binds, ExecutionPlan.Reach.valueOf(o.getString("reach")));
            }
            case stream -> {
                // exactly the writer's keys: a stream names its plane, never a row
                only(o, "a remote plane's stream", "_type", "plane", "sql", "schema", "table", "prepare", "count",
                        "transaction");
                Json.Node schema = o.get("schema");
                yield new LoadStep.Stream(o.getString("plane"), o.getString("sql"),
                        schema instanceof Json.Str str ? str.value() : null, o.getString("table"),
                        o.getStringArray("prepare"), o.getString("count"),
                        readTransaction(o.getObj("transaction"), "a stream's transaction"));
            }
            case attach -> {
                only(o, "an attached held value", "_type", "held", "as", "reach");
                yield new LoadStep.Attach(o.getString("held"), o.getString("as"),
                        ExecutionPlan.Reach.valueOf(o.getString("reach")));
            }
        };
    }

    /** {@code o}'s keys exactly {@code keys}, any other refused by name ({@code what} names the object). */
    private static void only(Json.Obj o, String what, String... keys) {
        java.util.Set<String> allowed = java.util.Set.of(keys);
        for (String key : o.fields().keySet()) {
            if (!allowed.contains(key)) {
                throw new IllegalArgumentException(what + " has no key " + key);
            }
        }
    }


    /** {@code o} as the fields a model record reads ({@link ConnectionWire}: the model depends on no JSON). */
    private static ConnectionWire.Fields fields(Json.Obj o) {
        return new ConnectionWire.Fields() {
            @Override
            public String string(String key) {
                return o.getString(key);
            }

            @Override
            public @com.legend.base.Nullable String optionalString(String key) {
                return o.getStringOr(key, null);
            }

            @Override
            public int integer(String key) {
                return o.getInt(key);
            }

            @Override
            public boolean bool(String key) {
                return o.getBool(key);
            }

            @Override
            public boolean has(String key) {
                return o.has(key);
            }

            @Override
            public java.util.List<String> strings(String key) {
                return o.getStringArray(key);
            }

            @Override
            public ConnectionWire.Fields object(String key) {
                return fields(o.getObj(key));
            }
        };
    }
}
