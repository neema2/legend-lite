// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testexecutionplan;

import com.legend.executionplan.ExecutionPlan;
import com.legend.executionplan.PlanJson;
import com.legend.json.Json;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A TEST PLAN AS JSON (docs/PLAN_AS_DATA_2026_11_07.md 2.1 and 2.10's guard 2, the design's step 3, 2026-11-08): the
 * format the product's plan has ({@link PlanJson}) around its steps -- each product node in the product's own
 * spelling, the steps only a test holds in this one. Written and read back whole: the goals of record's G11 for a
 * test body's plan ({@link #requireRoundTrip}).
 */
public final class TestPlanJson {

    public static final String FORMAT = "legend-lite-test-plan";

    /** 1 (2026-11-08): the verdict groups and branches out of the product's format (its version 27), the frame runs
     *  steps of their own, the judge the plan's; 2 the same day (step 4): a verdict's host facts -- its assertion, its
     *  judgment, its sides' shapes; 3 the same day (step 5): the database judge's root loop on a segment's last group;
     *  4 the same day (step 6): the agreement judge's pairing on an assert's last group; 5 the same day (step 8): the
     *  edge's records by step and by verdict, each through its codec; 6 (slice 3): whether the body's last statement
     *  answers a verdict; 7 (slice 3, hole 5): a root loop's row carries the decline its arm decided; 8 (slice 4,
     *  hole 1): an appeal's rows carry the enumerations the referee decodes; 9 (A1): an appeal names the appeal it is a
     *  second hearing of; 10 (slice 5, 2026-11-09): the target of the session the body runs on; 11 (2026-11-09, the
     *  data-in-the-plan design's L1): a program's steps in the product's format version 31 -- the load node, a file
     *  load by its data reference; 12 (L2): the product's version 32, and the test plan's own {@code loads} section,
     *  each load once, every target naming it by identity; 13 (2026-11-10, L5): an appeal's rows name no stores for the
     *  harness to provide, the on-demand fixtures deleted (census M9); 14 (2026-11-11, B2a): the statements the runner
     *  sends after the run and its appeals, {@code release}; 15 the same day (the B2a audit's S2): the release names its
     *  target ({@code on}), the program's, where its tables were made; 16 the same day (B2b): the edge's record of a
     *  seed is the referee's copy as a load ({@code refereeLoad}: its steps and bundle), no longer its texts; 17
     *  (2026-11-11, the JSON pass): no {@code release} -- a body makes no {@code data:} session table to drop, its
     *  payloads bound or inline -- and the product's version 48; 18 (2026-11-12, the C checkpoint's SHOULD-FIX 3): a
     *  target may carry its database's settings, the product's version 49; 19 (2026-11-12, the re-audit's S8): a target
     *  may carry its database's transaction statements, the product's version 50; 20 (2026-11-12, the user's ruling on
     *  a snapshot's pull): the product's version 51; 21 (2026-11-13, phase D's D1.1): the product's version 52; 22 (2026-11-13, E-5c, the user's
     *  ruling O5, its number after D's): a side read from its group's fused row, {@code fusedCell}, a group's agreements
     *  one per root ({@code agreements}, each with its {@code root}), and the product's version 53 (E-4: every cast's and
     *  case's reason); 23 (2026-11-15, main's C5-J item 2 merged into E, its 21 renumbered after E's 22): the body's
     *  facts, {@code facts} (its effects, inline CSV seeds, verdicts and shape: what a runner reads of the body); 24
     *  (2026-11-16, phase D's option (D), merged after E): the product's version 54 (a plan's raises); 25 (2026-11-16, the P2 checkpoint audit's S1):
     *  the product's version 55 (each statement's raises); 26 (2026-11-16, phase D's Phase 2, raises as SITES): the
     *  product's version 56 (each statement's raise sites, its token's words planned); 27 (2026-11-17, C5's step E):
     *  a side's shape and the plan's answer carry their size refusal's words, planned ({@code SideShape.sizeWords},
     *  {@code TestPlan.answerSizeWords}); 28 (2026-11-17, census C1): the judging rules' one spelling,
     *  an isolated step's as a verdict group's ({@code lite}, {@code compiledPureCompat}); 29 (2026-11-17, census
     *  C1): the plan states whose words its failures are in ({@code upstreamWords}); 30 (2026-11-17, census C1): the judging
     *  rules as their data ({@code floatUlps}, {@code decimalScale}); 31 (2026-11-18, census J29): the words' name in
     *  {@code upstreamWords}' place ({@code words}: {@code lite}, or the edge's); 32 (2026-11-18, train 17, the
     *  orchestrator's ruling): no judging rules -- a Float's tolerance and a Decimal's scale are the two-form kinds'
     *  (the style's VerdictNumbers, the run hook's HostForms), and census C1's "the rules are data" is superseded; 33
     *  (2026-11-19, A4 of the compatibility program, stage A ratified by the user 2026-11-19: the host judge is the
     *  only judge in compatibility): a database root's row carries no {@code orElse}, {@code appeal} or
     *  {@code decline}, and the edge's appeal record no {@code batched} or {@code joins} -- the database judge's
     *  compatibility path deleted; 34 (stage B's B1, 2026-11-20, errors as records): a planned failure carries the facts an audience words
     *  it from ({@code fact}: its kinded compile error and lite's wrapper, or a file's size against a load's limit), no words planned in a style's; no size refusal's words
     *  ({@code SideShape.sizeWords}, {@code answerSizeWords}: the run raises the refusal as its record); and the
     *  product's version 59 (a raise site's facts, no words); 35 (stage B's BE, 2026-11-21, the one error model): a
     *  planned failure carries its error's {@code record} (a code, its values, its position, its frames) and, where it
     *  has one, no message -- B1's {@code fact} and lite's wrapper texts gone; 36 (stage B's BE-P, 2026-11-21): no Java
     *  in the test plan -- a planned failure carries no {@code where} (a planner method's name) and no kind of Java's
     *  own exceptions (a defect fails loud, never planned); 37 (stage B's BE, item 2, 2026-11-21): a database root's row
     *  and caller's message carry no refusal (a dialect's refusal refuses the body at planning, D: the slots were
     *  always empty), a message's side is required, and the product's version 60 (no prose in the product plan); 38
     *  (item 3, 2026-11-21, assert verdicts as records): a planned assert failure carries its record (an assert's
     *  code and its values), a decided verdict's failure ({@code Decided.failure}) and a vector's ({@code
     *  AllRows.failure}) are records, an unplanned message is its error's planned failure ({@code Messaged.unplanned}, and a database root's
     *  {@code RootLoop.Root.unplanned}, required, null where none),
     *  and the plan names no audience's words ({@code words} gone: one catalog); 39 (item 3's S4, 2026-11-21, the
     *  database judge over typed values): a database root's row carries its typed report ({@code RootLoop.Row.report},
     *  required, null for a seven-column row), and a fused verdict statement is one row, each member's columns under its
     *  prefix; 40 (item 3's S4, 2026-11-22, the user: one column per type each assert reuses): the fused verdict
     *  statement is a row per member, its number first, its columns shared by position and type, and the group carries
     *  each member's columns ({@code Verdicts.layout}, absent where none); a database root's row carries its unrolled
     *  element's own message or error ({@code RootLoop.Row.message}, {@code unplanned}) and an unrolled host part its
     *  own message side ({@code HostJudgment.Part.message}, {@code messageShape}), the user's decision 4; 41 (item 3's S4
     *  step 4, 2026-11-22: every assert typed or refused by name): a database root's row always carries its typed report
     *  (the seven-column row gone), its families the last ones typed, and the host's membership its keys
     *  ({@code HostJudgment.Contains.keys}) and an instanceOf its value's static class ({@code InstanceOf.valueClass}),
     *  the audit of 946d16f2; 42 (B3 step 4, 2026-11-24, its review's M6): the host's equality carries no incidental
     *  flag ({@code HostJudgment.Equals}: an assertEquals compares in order everywhere), so a plan written before reads
     *  as a refusal of its version, never as an in-order compare; 43 (the edition program's step 8, part A, 2026-11-30;
     *  its final audit's finding 4): a side a compatibility door took a print off is a side of its own ({@code printed}:
     *  its operand, what it answers, whether it is one value, the edge's record of the print), the product's rendered
     *  judgment is gone, and a side's shape carries no print. */
    public static final int VERSION = 43;

    private TestPlanJson() {
    }

    /** The {@code _type} tags of a test plan's steps and sides, one spelling for the writer and the reader. */
    enum StepTag { run, frameRun, verdicts, branch, isolated }

    enum SideTag { rows, keyedRows, constant, fusedCell, printed }

    private static <E extends Enum<E>> E tag(Class<E> family, Json.Obj o, String what) {
        String name = o.getString("_type");
        for (E e : family.getEnumConstants()) {
            if (e.name().equals(name)) {
                return e;
            }
        }
        throw new IllegalArgumentException("unknown " + what + " _type '" + name + "'");
    }

    /** Why {@code plan} does not survive its JSON, or null where it does. */
    public static @com.legend.base.Nullable String roundTripDifference(TestPlan plan) {
        String json = write(plan);
        TestPlan back = read(json);
        if (back.equals(plan)) {
            return null;
        }
        return write(back).equals(json) ? "read back unequal, its JSON the same (a field the JSON does not carry)"
                : "read back with different JSON";
    }

    /** G11's guard for a test body's plan: it survives its JSON, or it is refused by name, never run. */
    public static void requireRoundTrip(TestPlan plan) {
        readBack(plan);
    }

    /** The plan a test body RUNS (step 8's F1, done by step 9, 2026-11-30: guard 3 of docs/PLAN_AS_DATA_2026_11_07.md
     *  2.10, hard everywhere, where it had been the corpus lanes' switch alone): {@code plan} written to its JSON and
     *  read back, never the planner's objects -- so a run that reads anything but the plan's data cannot exist, by
     *  construction. Refused by name, never run, where the read-back is not equal to the plan (G11), or where the plan
     *  names an appeal it does not carry. One write and one read, as the guard alone made. */
    public static TestPlan readBack(TestPlan plan) {
        // the plan is self-contained: every appeal its verdicts name, it carries (the slice 2 invariant audit's D2)
        NamedExtensions.requireCarried(plan);
        String json = write(plan);
        TestPlan back = read(json);
        if (!back.equals(plan)) {
            throw new IllegalStateException("a test plan that is not portable data (G11): " + (write(back).equals(json)
                    ? "read back unequal, its JSON the same (a field the JSON does not carry)"
                    : "read back with different JSON"));
        }
        return back;
    }

    // ---- write ------------------------------------------------------------------------------------------------------

    public static String write(TestPlan plan) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("format", FORMAT);
        out.put("version", VERSION);
        out.put("productVersion", PlanJson.VERSION);
        out.put("judge", plan.judge().name());
        out.put("answersLastVerdict", plan.answersLastVerdict());
        out.put("session", PlanJson.targetJson(plan.session()));
        Map<String, Object> facts = new LinkedHashMap<>();
        facts.put("effects", plan.facts().effects());
        facts.put("seedsInlineCsv", plan.facts().seedsInlineCsv());
        facts.put("verdicts", plan.facts().verdicts());
        facts.put("shape", plan.facts().shape());
        facts.put("litesEquality", plan.facts().litesEquality());
        out.put("facts", facts);
        out.put("parameters", plan.parameters().stream().map(PlanJson::parameterJson).toList());
        out.put("steps", steps(plan.steps()));
        if (!plan.extensionsByStep().isEmpty() || !plan.extensionsByVerdict().isEmpty()) {
            Map<String, Object> ext = new LinkedHashMap<>();
            ext.put("byStep", extensions(plan.extensionsByStep()));
            ext.put("byVerdict", extensions(plan.extensionsByVerdict()));
            out.put("extensions", ext);
        }
        // each load once, every target naming it by identity (the data-in-the-plan design's 2.6, L2)
        out.put("loads", PlanJson.hoistLoads(out));
        return Json.toCompact(out);
    }

    /** One step's JSON, as {@link #write} writes it inside a plan: what a measurement of a step's plan data reads
     *  (the judge's plan JSON per verdict step, 2026-11-15). */
    public static String writeStep(TestPlan.TestStep step) {
        return Json.toCompact(step(step));
    }

    private static List<Object> steps(List<TestPlan.TestStep> steps) {
        List<Object> out = new ArrayList<>(steps.size());
        for (TestPlan.TestStep step : steps) {
            out.add(step(step));
        }
        return out;
    }

    private static Map<String, Object> step(TestPlan.TestStep step) {
        Map<String, Object> o = new LinkedHashMap<>();
        switch (step) {
            case TestPlan.Run r -> {
                o.put("_type", StepTag.run.name());
                o.put("node", PlanJson.nodeJson(r.node()));
            }
            case TestPlan.FrameRun f -> {
                o.put("_type", StepTag.frameRun.name());
                o.put("check", PlanJson.nodeJson(f.check()));
            }
            case TestPlan.Verdicts v -> {
                o.put("_type", StepTag.verdicts.name());
                List<Object> verdicts = new ArrayList<>();
                for (TestPlan.Verdict each : v.verdicts()) {
                    Map<String, Object> vo = new LinkedHashMap<>();
                    vo.put("id", each.id());
                    vo.put("name", each.name());
                    vo.put("arm", each.arm());
                    List<Object> base = new ArrayList<>();
                    for (TestPlan.Side side : each.base()) {
                        base.add(side(side));
                    }
                    vo.put("base", base);
                    vo.put("wrapper", each.wrapper() == null ? null : PlanJson.nodeJson(each.wrapper()));
                    if (each.message() != null) {
                        vo.put("message", side(each.message()));
                    }
                    if (each.raises()) {
                        vo.put("raises", true);
                    }
                    if (each.host() != null) {
                        // the host judge's facts, the judgment and the side shapes: the test plan's own codec
                        vo.put("host", HostJson.wHost(each.host()));
                    }
                    if (each.inner() != null) {
                        // an inner assert's typed row's report (item 3's S4)
                        vo.put("inner", HostJson.wRsReport(each.inner()));
                    }
                    verdicts.add(vo);
                }
                o.put("verdicts", verdicts);
                o.put("fused", v.fused() == null ? null : PlanJson.nodeJson(v.fused()));
                if (v.savepoint() != null) {
                    Map<String, Object> sp = new LinkedHashMap<>();
                    sp.put("set", v.savepoint().set());
                    sp.put("rollbackTo", v.savepoint().rollbackTo());
                    sp.put("release", v.savepoint().release());
                    o.put("savepoint", sp);
                }
                if (v.roots() != null) {
                    o.put("roots", HostJson.wRootLoop(v.roots()));
                }
                if (v.layout() != null) {
                    o.put("layout", new ArrayList<Object>(v.layout()));
                }
            }
            case TestPlan.Branch b -> {
                o.put("_type", StepTag.branch.name());
                o.put("condition", side(b.condition()));
                o.put("then", steps(b.then()));
                o.put("otherwise", steps(b.otherwise()));
            }
            case TestPlan.Isolated a -> {
                // each judge's plan whole, as that judge's plan is written by itself: the isolation is in the data
                o.put("_type", StepTag.isolated.name());
                o.put("host", write(a.host()));
                o.put("database", write(a.database()));
            }
        }
        return o;
    }

    /** A verdict's side, or a branch's condition. */
    static Map<String, Object> side(TestPlan.Side side) {
        Map<String, Object> so = new LinkedHashMap<>();
        switch (side) {
            case TestPlan.Side.Rows r -> {
                so.put("_type", SideTag.rows.name());
                so.put("result", PlanJson.nodeJson(r.result()));
            }
            case TestPlan.Side.KeyedRows k -> {
                so.put("_type", SideTag.keyedRows.name());
                so.put("keyed", PlanJson.nodeJson(k.keyed()));
            }
            case TestPlan.Side.Constant c -> {
                so.put("_type", SideTag.constant.name());
                so.put("columns", PlanJson.columnsJson(c.columns()));
                so.put("cells", c.cells());
                so.put("folded", c.folded());
            }
            case TestPlan.Side.FusedCell f -> {
                so.put("_type", SideTag.fusedCell.name());
                so.put("index", f.index());
                so.put("at", f.at());
                so.put("columns", PlanJson.columnsJson(f.columns()));
            }
            case TestPlan.Side.Printed p -> {
                so.put("_type", SideTag.printed.name());
                so.put("operand", side(p.operand()));
                so.put("answers", p.answers().name());
                so.put("oneValue", p.oneValue());
                so.put("print", extension(p.print()));
            }
        }
        return so;
    }

    // ---- read -------------------------------------------------------------------------------------------------------

    public static TestPlan read(String json) {
        if (!(Json.parse(json, new Json.Config(PlanJson.MAX_DEPTH)) instanceof Json.Obj o)) {
            throw new IllegalArgumentException("a test plan's JSON is an object");
        }
        String format = o.getStringOr("format", null);
        if (!FORMAT.equals(format) || o.getIntOr("version", -1) != VERSION
                || o.getIntOr("productVersion", -1) != PlanJson.VERSION) {
            throw new IllegalArgumentException("not a " + FORMAT + " v" + VERSION + " plan over the product's v"
                    + PlanJson.VERSION + " (format " + format + ", version " + o.getIntOr("version", -1)
                    + ", product version " + o.getIntOr("productVersion", -1) + ")");
        }
        PlanJson.inlineLoads(o, o.getArr("loads"));
        List<ExecutionPlan.Parameter> parameters = new ArrayList<>();
        for (Json.Node n : o.getArr("parameters").items()) {
            parameters.add(PlanJson.parameterOf((Json.Obj) n));
        }
        String judge = o.getString("judge");
        TestPlan.Judge j = null;
        for (TestPlan.Judge each : TestPlan.Judge.values()) {
            if (each.name().equals(judge)) {
                j = each;
            }
        }
        if (j == null) {
            throw new IllegalArgumentException("a test plan's judge '" + judge + "'");
        }
        Json.Obj ext = o.getObjOr("extensions", null);
        return new TestPlan(parameters, readSteps(o.getArr("steps")), j,
                ext == null ? Map.of() : readExtensions(ext.getObj("byStep")),
                ext == null ? Map.of() : readExtensions(ext.getObj("byVerdict")), o.getBool("answersLastVerdict"),
                PlanJson.targetOf(o.getObj("session")), factsOf(o.getObj("facts")));
    }

    private static BodyFacts factsOf(Json.Obj f) {
        return new BodyFacts(f.getBool("effects"), f.getBool("seedsInlineCsv"), f.getBool("verdicts"),
                f.getString("shape"), f.getBool("litesEquality"));
    }

    // ---- the edge's records (the plan-as-data design's step 8, 2.7) ------------------------------------------------

    /** The codecs the classpath registers (the edge's, through the {@code ServiceLoader} seam): none under a run that
     *  hands no edge, whose plan holds no record of the edge's. */
    private static List<ExtensionCodec> codecs() {
        return Codecs.ALL;
    }

    /** The registered codecs, loaded once (the slice 2 audit, 2026-11-08: each write and read loaded them again). */
    private static final class Codecs {
        static final List<ExtensionCodec> ALL = load();

        private static List<ExtensionCodec> load() {
            List<ExtensionCodec> out = new ArrayList<>();
            for (ExtensionCodec c : java.util.ServiceLoader.load(ExtensionCodec.class,
                    ExtensionCodec.class.getClassLoader())) {
                out.add(c);
            }
            return List.copyOf(out);
        }
    }

    private static Map<String, Object> extensions(Map<Integer, List<Extension>> byKey) {
        Map<String, Object> out = new LinkedHashMap<>();
        byKey.forEach((key, records) -> {
            List<Object> written = new ArrayList<>(records.size());
            for (Extension e : records) {
                written.add(extension(e));
            }
            out.put(Integer.toString(key), written);
        });
        return out;
    }

    /** One extension record as its codec writes it, tagged; refused by name where no codec writes it (census C3,
     *  2026-11-17: an edge-judged comparison's record, held by its verdict's judgment, written so too). */
    static Map<String, Object> extension(Extension e) {
        for (ExtensionCodec c : codecs()) {
            Map<String, Object> o = c.write(e);
            if (o != null) {
                return o;
            }
        }
        throw new IllegalStateException("a test plan's extension no codec writes: " + e.getClass().getSimpleName());
    }

    /** One extension record read by the codec that knows its tag; refused by name where none does. */
    static Extension readExtension(Json.Obj o) {
        String tag = o.getString("_type");
        for (ExtensionCodec c : codecs()) {
            Extension read = c.read(tag, o);
            if (read != null) {
                return read;
            }
        }
        throw new IllegalArgumentException("a test plan's extension tagged '" + tag + "' no codec reads");
    }

    private static Map<Integer, List<Extension>> readExtensions(Json.Obj byKey) {
        Map<Integer, List<Extension>> out = new LinkedHashMap<>();
        for (Map.Entry<String, Json.Node> e : byKey.fields().entrySet()) {
            List<Extension> records = new ArrayList<>();
            for (Json.Node n : ((Json.Arr) e.getValue()).items()) {
                records.add(readExtension((Json.Obj) n));
            }
            out.put(Integer.parseInt(e.getKey()), records);
        }
        return out;
    }

    private static List<TestPlan.TestStep> readSteps(Json.Arr steps) {
        List<TestPlan.TestStep> out = new ArrayList<>();
        for (Json.Node n : steps.items()) {
            out.add(readStep((Json.Obj) n));
        }
        return out;
    }

    private static TestPlan.TestStep readStep(Json.Obj o) {
        return switch (tag(StepTag.class, o, "test plan step")) {
            case run -> new TestPlan.Run(PlanJson.nodeOf(o.getObj("node")));
            case isolated -> new TestPlan.Isolated(read(o.getString("host")), read(o.getString("database")));
            case frameRun -> {
                if (!(PlanJson.nodeOf(o.getObj("check")) instanceof ExecutionPlan.Check c)) {
                    throw new IllegalArgumentException("a frame run's step is a check");
                }
                yield new TestPlan.FrameRun(c);
            }
            case verdicts -> {
                List<TestPlan.Verdict> verdicts = new ArrayList<>();
                for (Json.Node n : o.getArr("verdicts").items()) {
                    Json.Obj vo = (Json.Obj) n;
                    List<TestPlan.Side> base = new ArrayList<>();
                    for (Json.Node sn : vo.getArr("base").items()) {
                        base.add(readSide((Json.Obj) sn));
                    }
                    Json.Obj w = vo.getObjOr("wrapper", null);
                    Json.Obj m = vo.getObjOr("message", null);
                    Json.Obj h = vo.getObjOr("host", null);
                    Json.Obj in = vo.getObjOr("inner", null);
                    verdicts.add(new TestPlan.Verdict(vo.getInt("id"), vo.getString("name"), vo.getString("arm"),
                            base, w == null ? null : PlanJson.nodeOf(w), m == null ? null : readSide(m),
                            vo.getBoolOr("raises", false),
                            h == null ? null : HostJson.rHost(h), in == null ? null : HostJson.rRsReport(in)));
                }
                Json.Obj f = o.getObjOr("fused", null);
                Json.Obj sp = o.getObjOr("savepoint", null);
                Json.Obj roots = o.getObjOr("roots", null);
                yield new TestPlan.Verdicts(verdicts, f == null ? null : typedResult(f, "a fused verdict statement"),
                        sp == null ? null : new TestPlan.Verdicts.Savepoint(sp.getString("set"),
                                sp.getString("rollbackTo"), sp.getString("release")),
                        roots == null ? null : HostJson.rRootLoop(roots), readLayout(o));
            }
            case branch -> new TestPlan.Branch(readSide(o.getObj("condition")), readSteps(o.getArr("then")),
                    readSteps(o.getArr("otherwise")));
        };
    }

    private static ExecutionPlan.TdsResult typedResult(Json.Obj o, String what) {
        if (!(PlanJson.nodeOf(o) instanceof ExecutionPlan.TdsResult t)) {
            throw new IllegalArgumentException(what + " is a typed result, not a " + o.getString("_type"));
        }
        return t;
    }

    /** A database judge's fused group's layout: each member's fused columns, or null where the group has none. */
    private static @com.legend.base.Nullable List<List<Integer>> readLayout(Json.Obj o) {
        if (!(o.getArrOr("layout", null) instanceof Json.Arr members)) {
            return null;
        }
        List<List<Integer>> out = new ArrayList<>(members.items().size());
        for (Json.Node m : members.items()) {
            List<Integer> columns = new ArrayList<>();
            for (Json.Node c : ((Json.Arr) m).items()) {
                columns.add((int) ((Json.Num) c).longValue());
            }
            out.add(columns);
        }
        return out;
    }

    /** A verdict's side, or a branch's condition ({@code side}'s inverse). */
    static TestPlan.Side readSide(Json.Obj so) {
        return switch (tag(SideTag.class, so, "verdict side")) {
            case rows -> new TestPlan.Side.Rows(typedResult(so.getObj("result"), "a rows side"));
            case keyedRows -> {
                if (!(PlanJson.nodeOf(so.getObj("keyed")) instanceof ExecutionPlan.Keyed keyed)) {
                    throw new IllegalArgumentException("a keyed side holds a keyed result");
                }
                yield new TestPlan.Side.KeyedRows(keyed);
            }
            case constant -> new TestPlan.Side.Constant(PlanJson.columnsOf(so.getArr("columns")),
                    PlanJson.textCells(so.getArr("cells"), "a constant side"), so.getBool("folded"));
            case fusedCell -> new TestPlan.Side.FusedCell(so.getInt("index"), so.getInt("at"),
                    PlanJson.columnsOf(so.getArr("columns")));
            case printed -> new TestPlan.Side.Printed(readSide(so.getObj("operand")),
                    TestPlan.Side.Printed.Answers.valueOf(so.getString("answers")), so.getBool("oneValue"),
                    readExtension(so.getObj("print")));
        };
    }
}
