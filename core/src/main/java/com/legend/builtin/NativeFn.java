// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.builtin;

import com.legend.model.NativeFunctionDefinition;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * THE NATIVE FUNCTION FAMILIES — the catalog natives ({@link Pure}) grouped
 * by the code that IMPLEMENTS them, each family a CLOSED TYPE: an enum whose
 * constants carry their catalog overloads and whose owning switch is a
 * switch EXPRESSION with no default, so a new member does not COMPILE until
 * it is handled. The sibling of {@link com.legend.platform.CoreFn}
 * (language forms with their own checker): {@code CoreFn} = a form, {@code
 * NativeFn} = a native with an implementer. The registry
 * ({@code com.legend.claims.Claims}) reads {@link #families()}: the enum is
 * the set and the dispatch key, so nothing beside the code can drift, and no
 * compiler code dispatches on a function-name STRING (USER 2026-09-10:
 * "we should not dispatch on strings and only on typed things that are
 * registered"). One file, next to the catalog it groups.
 *
 * <p>Batch 4b of the upstream boundary program folds the batch-3 enums
 * ({@code CalendarFn}, {@code AssertFn}, {@code RowGetter}) in here and adds
 * a family per remaining implementer until the ledger's UNCLAIMED count is 0.
 */
public final class NativeFn {

    private NativeFn() {
    }

    /** The refusal's sentence for the functions whose value the core does not compute: legend-engine's plan and SQL
     *  texts and its DDL text generators (register S427). One sentence, thrown wherever one is refused: the planner's
     *  refusal after inlining ({@code planner.StepAfterInlining.refusalOf}) and the statement's preparation
     *  ({@code BodyPlanner.prepare}), the test planner's seed-SQL and DDL-text arms where a call is left
     *  ({@code testplan.SeedSqlForms}, {@code Seeds.ddlTexts}, the product's {@code NoUpstreamPlans}), and -- with build
     *  3's commit Y, RULED by the user 2026-12-04, "F fine" (piece 1's batch 1, A6: commit Y stays) -- lite's edition where it types {@code executionPlan}
     *  ({@code compiler.spec.edition.PlanHandles}, a ModelException at TYPE). A plan met after typing has a sentence of
     *  its own ({@link #PLAN_NOT_A_VALUE}), and so has a plan executed WITH parameter values, lite's gap
     *  ({@code StepAfterInlining.PLAN_VALUES_NOT_BOUND}). (Build 3 of the one-edition program, 2026-12-04; this javadoc
     *  named the step and the resolver alone until the second audit of its fixes, the same day; the plan handle was
     *  refused by it after typing until the audit of the follow-ups, its F-3, the same day. Its end "and lite refuses
     *  this call", decided for the user 2026-12-04 (piece 1's batch 3, row 1: speaks of the call in front of it, true at
     *  TYPE and at every planning site): until then "and so does this door", untrue at TYPE.) */
    public static final String NOT_A_USERS_TO_CALL = "legend-engine's plan-text functions (toSQLString,"
            + " toSQLStringPretty, toNonExecutableSQLString, planToString, planToStringWithoutFormatting,"
            + " executionPlan and the DDL text generators) are not a user's to call: legend-engine refuses a"
            + " query or a model that calls one when it compiles it (\"Function does not exist\"), and lite refuses"
            + " this call";

    /** What lite says of a PLAN it meets after typing -- built by {@code executionPlan} or
     *  {@code planTestDataGeneration}, then read, compared or navigated -- where the plan types (legend-engine's and
     *  legend-pure's editions): what lite does not do, with no claim about legend-engine (the audit of build 3's
     *  follow-ups, its F-3, 2026-12-04: S427's sentence, which says legend-engine refuses the call when it compiles it,
     *  was untrue there -- legend-engine's own tests build and run plans). Thrown by the planner's refusal after inlining
     *  and its frame chain ({@code planner.StepAfterInlining.refusalOf}), the statement's preparation
     *  ({@code BodyPlanner.prepare}) and the resolver (a plan the plan-execute normalization did not consume). Worded
     *  by the user, 2026-12-04 ("Okay", to piece 1's batch 3, row 2, the sentence put to them): until then "the one use
     *  of a plan lite plans is ...", which was not true of lite's edition with commit Y in (lite's code has no
     *  executionPlan; a plan from planTestDataGeneration still reaches this sentence there). */
    public static final String PLAN_NOT_A_VALUE = "an execution plan is not a value lite computes: lite never reads,"
            + " compares or navigates one; in legend-engine's and legend-pure's code it runs"
            + " meta::pure::executionPlan::execute of a plan meta::pure::executionPlan::executionPlan builds, with no"
            + " parameter values, as that plan's query";

    /** One member of a family: the FQN it implements and every catalog overload of it. */
    public interface Member {
        String fqn();

        List<NativeFunctionDefinition> overloads();

        /** The bare function name ({@code assertEquals}) — for messages. */
        default String bareName() {
            String f = fqn();
            return f.substring(f.lastIndexOf(':') + 1);
        }

        /** Whether an APPLIED name (pre-resolution: bare, or qualified) spells
         *  this member — the CoreFn parse-name rule, for the front-end forms
         *  the Typer reads before names resolve. */
        default boolean matches(String appliedName) {
            return appliedName.equals(fqn()) || appliedName.equals(bareName())
                    || appliedName.endsWith("::" + bareName());
        }
    }

    /** FQN -> member; immutable (ArchitectureTest invariant 3). */
    static <E extends Enum<E> & Member> Map<String, E> index(E[] values) {
        Map<String, E> m = new HashMap<>();
        for (E e : values) {
            m.put(e.fqn(), e);
        }
        return java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(m));
    }

    /** Every member of {@code values} by the identity of each of its catalog
     *  overloads — the dispatch key since execution plan step 2 (2026-09-26):
     *  a resolved callee is looked up by {@link FunctionId}, never by name. */
    static <E extends Enum<E> & Member> Map<com.legend.model.FunctionId, E> indexById(E[] values) {
        Map<com.legend.model.FunctionId, E> out = new HashMap<>();
        for (E m : values) {
            for (NativeFunctionDefinition o : m.overloads()) {
                E prior = out.put(com.legend.model.FunctionId.of(o), m);
                if (prior != null && prior != m) {
                    throw new IllegalStateException(o.qualifiedName() + " in two members: " + prior + ", " + m);
                }
            }
        }
        return java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(out));
    }

    /** Every family, by name — THE registration the claim registry reads. A
     *  new enum in this file that is not listed here is unclaimed, and the
     *  ledger says so. */
    /** Is the FQN a member of ANY family — a native this platform CLAIMS (the
     * claim registry's own question, asked at compile time: a typed native in no
     * family has no body here and is loud at evaluation). */
    public static boolean claims(String fqn) {
        for (List<? extends Member> family : families().values()) {
            for (Member m : family) {
                if (m.fqn().equals(fqn)) {
                    return true;
                }
            }
        }
        return false;
    }

    public static Map<String, List<? extends Member>> families() {
        Map<String, List<? extends Member>> out = new LinkedHashMap<>();
        out.put("Calendar", List.of(Calendar.values()));
        out.put("Verdict", List.of(Verdict.values()));
        out.put("RowGetter", List.of(RowGetter.values()));
        out.put("Frame", List.of(Frame.values()));
        out.put("RowGetter", List.of(RowGetter.values()));
        out.put("LowererForm", List.of(LowererForm.values()));
        out.put("LiteralForm", List.of(LiteralForm.values()));
        out.put("ContextOption", List.of(ContextOption.values()));
        out.put("PlanWrapper", List.of(PlanWrapper.values()));
        out.put("RelationQuantifier", List.of(RelationQuantifier.values()));
        out.put("GroupAggregate", List.of(GroupAggregate.values()));
        out.put("ObjectReference", List.of(ObjectReference.values()));
        out.put("SubtypeForm", List.of(SubtypeForm.values()));
        out.put("ResolverForm", List.of(ResolverForm.values()));
        out.put("LiteDesugar", List.of(LiteDesugar.values()));
        out.put("TyperForm", List.of(TyperForm.values()));
        out.put("JavaRoutine", List.of(JavaRoutine.values()));
        out.put("Handle", List.of(Handle.values()));
        out.put("Effect", List.of(Effect.values()));
        out.put("Carrier", List.of(Carrier.values()));
        out.put("ContextOwner", List.of(ContextOwner.values()));
        out.put("DdlStatement", List.of(DdlStatement.values()));
        return out;
    }

    /** the 32 calendar natives CalendarAgg lowers to SQL calendar aggregation. */
    public enum Calendar implements Member {
        CY_MINUS2("meta::pure::functions::date::calendar::CYMinus2",
                Pure.CAL_C_Y_MINUS2),
        CY_MINUS3("meta::pure::functions::date::calendar::CYMinus3",
                Pure.CAL_C_Y_MINUS3),
        ANNUALIZED("meta::pure::functions::date::calendar::annualized",
                Pure.CAL_ANNUALIZED),
        CME("meta::pure::functions::date::calendar::cme",
                Pure.CAL_CME),
        CW("meta::pure::functions::date::calendar::cw",
                Pure.CAL_CW),
        CW_FM("meta::pure::functions::date::calendar::cw_fm",
                Pure.CAL_CW_FM),
        MTD("meta::pure::functions::date::calendar::mtd",
                Pure.CAL_MTD),
        P12MTD("meta::pure::functions::date::calendar::p12mtd",
                Pure.CAL_P12MTD),
        P12WA("meta::pure::functions::date::calendar::p12wa",
                Pure.CAL_P12WA),
        P12WTD("meta::pure::functions::date::calendar::p12wtd",
                Pure.CAL_P12WTD),
        P4WA("meta::pure::functions::date::calendar::p4wa",
                Pure.CAL_P4WA),
        P4WTD("meta::pure::functions::date::calendar::p4wtd",
                Pure.CAL_P4WTD),
        P52WA("meta::pure::functions::date::calendar::p52wa",
                Pure.CAL_P52WA),
        P52WTD("meta::pure::functions::date::calendar::p52wtd",
                Pure.CAL_P52WTD),
        PMA("meta::pure::functions::date::calendar::pma",
                Pure.CAL_PMA),
        PMTD("meta::pure::functions::date::calendar::pmtd",
                Pure.CAL_PMTD),
        PQTD("meta::pure::functions::date::calendar::pqtd",
                Pure.CAL_PQTD),
        PRIOR_DAY("meta::pure::functions::date::calendar::priorDay",
                Pure.CAL_PRIOR_DAY),
        PRIOR_YEAR("meta::pure::functions::date::calendar::priorYear",
                Pure.CAL_PRIOR_YEAR),
        PW("meta::pure::functions::date::calendar::pw",
                Pure.CAL_PW),
        PW_FM("meta::pure::functions::date::calendar::pw_fm",
                Pure.CAL_PW_FM),
        PWA("meta::pure::functions::date::calendar::pwa",
                Pure.CAL_PWA),
        PWTD("meta::pure::functions::date::calendar::pwtd",
                Pure.CAL_PWTD),
        PYMTD("meta::pure::functions::date::calendar::pymtd",
                Pure.CAL_PYMTD),
        PYQTD("meta::pure::functions::date::calendar::pyqtd",
                Pure.CAL_PYQTD),
        PYTD("meta::pure::functions::date::calendar::pytd",
                Pure.CAL_PYTD),
        PYWA("meta::pure::functions::date::calendar::pywa",
                Pure.CAL_PYWA),
        PYWTD("meta::pure::functions::date::calendar::pywtd",
                Pure.CAL_PYWTD),
        QTD("meta::pure::functions::date::calendar::qtd",
                Pure.CAL_QTD),
        REPORT_END_DAY("meta::pure::functions::date::calendar::reportEndDay",
                Pure.CAL_REPORT_END_DAY),
        WTD("meta::pure::functions::date::calendar::wtd",
                Pure.CAL_WTD),
        YTD("meta::pure::functions::date::calendar::ytd",
                Pure.CAL_YTD);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        Calendar(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, Calendar> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<Calendar> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** the asserts AssertVerdicts adjudicates as row verdicts, plus the two relation verdict forms it owns. */
    public enum Verdict implements Member {
        ASSERT_EQUALS("meta::pure::functions::asserts::assertEquals",
                Pure.ASSERT_EQUALS__ANY_MANY__ANY_MANY, Pure.ASSERT_EQUALS__ANY_MANY__ANY_MANY__STRING_1, Pure.ASSERT_EQUALS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY, Pure.ASSERT_EQUALS__ANY_MANY__ANY_MANY__FN_1),
        ASSERT_NOT_EQUALS("meta::pure::functions::asserts::assertNotEquals",
                Pure.ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY, Pure.ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__STRING_1, Pure.ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY, Pure.ASSERT_NOT_EQUALS__ANY_MANY__ANY_MANY__FN_1),
        ASSERT_SAME_ELEMENTS("meta::pure::functions::asserts::assertSameElements",
                Pure.ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY, Pure.ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__STRING_1, Pure.ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__STRING_1__ANY_MANY, Pure.ASSERT_SAME_ELEMENTS__ANY_MANY__ANY_MANY__FN_1),
        ASSERT_SIZE("meta::pure::functions::asserts::assertSize",
                Pure.ASSERT_SIZE__ANY_MANY__INTEGER_1, Pure.ASSERT_SIZE__ANY_MANY__INTEGER_1__STRING_1, Pure.ASSERT_SIZE__ANY_MANY__INTEGER_1__STRING_1__ANY_MANY, Pure.ASSERT_SIZE__ANY_MANY__INTEGER_1__FN_1),
        ASSERT_JSON_STRINGS_EQUAL("meta::pure::functions::asserts::assertJsonStringsEqual",
                Pure.ASSERT_JSON_STRINGS_EQUAL__STRING_1__STRING_1),
        ASSERT_CONTAINS("meta::pure::functions::asserts::assertContains",
                Pure.ASSERT_CONTAINS__ANY_MANY__ANY_1, Pure.ASSERT_CONTAINS__ANY_MANY__ANY_1__STRING_1, Pure.ASSERT_CONTAINS__ANY_MANY__ANY_1__STRING_1__ANY_MANY, Pure.ASSERT_CONTAINS__ANY_MANY__ANY_1__FN_1),
        ASSERT_EQ("meta::pure::functions::asserts::assertEq",
                Pure.ASSERT_EQ__ANY_1__ANY_1, Pure.ASSERT_EQ__ANY_1__ANY_1__STRING_1, Pure.ASSERT_EQ__ANY_1__ANY_1__STRING_1__ANY_MANY, Pure.ASSERT_EQ__ANY_1__ANY_1__FN_1),
        ASSERT_EQ_WITHIN_TOLERANCE("meta::pure::functions::asserts::assertEqWithinTolerance",
                Pure.ASSERT_EQ_WITHIN_TOLERANCE__NUMBER_1__NUMBER_1__NUMBER_1, Pure.ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__STRING_1, Pure.ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__STRING_1__ANY_MANY, Pure.ASSERT_EQ_WITHIN_TOLERANCE__N_1__N_1__N_1__FN_1),
        ASSERT("meta::pure::functions::asserts::assert",
                Pure.ASSERT__BOOLEAN_1, Pure.ASSERT__BOOLEAN_1__STRING_1, Pure.ASSERT__BOOLEAN_1__FN_1, Pure.ASSERT__BOOLEAN_1__STRING_1__ANY_MANY),
        ASSERT_FALSE("meta::pure::functions::asserts::assertFalse",
                Pure.ASSERT_FALSE__BOOLEAN_1, Pure.ASSERT_FALSE__BOOLEAN_1__STRING_1, Pure.ASSERT_FALSE__BOOLEAN_1__STRING_1__ANY_MANY, Pure.ASSERT_FALSE__BOOLEAN_1__FN_1),
        ASSERT_INSTANCE_OF("meta::pure::functions::asserts::assertInstanceOf",
                Pure.ASSERT_INSTANCE_OF__ANY_1__TYPE_1, Pure.ASSERT_INSTANCE_OF__ANY_1__TYPE_1__STRING_1, Pure.ASSERT_INSTANCE_OF__ANY_1__TYPE_1__STRING_1__ANY_MANY, Pure.ASSERT_INSTANCE_OF__ANY_1__TYPE_1__FN_1),
        ASSERT_IS("meta::pure::functions::asserts::assertIs",
                Pure.ASSERT_IS__ANY_1__ANY_1, Pure.ASSERT_IS__ANY_1__ANY_1__STRING_1, Pure.ASSERT_IS__ANY_1__ANY_1__STRING_1__ANY_MANY, Pure.ASSERT_IS__ANY_1__ANY_1__FN_1),
        // the four default-message asserts, platform-claimed (#28, the orchestrator's go of 2026-11-17): each judged as
        // its positive family negated, its words the run's rules' (lite's sentence, or legend-pure's)
        ASSERT_NOT_EQ("meta::pure::functions::asserts::assertNotEq",
                Pure.ASSERT_NOT_EQ__ANY_1__ANY_1, Pure.ASSERT_NOT_EQ__ANY_1__ANY_1__STRING_1, Pure.ASSERT_NOT_EQ__ANY_1__ANY_1__STRING_1__ANY_MANY, Pure.ASSERT_NOT_EQ__ANY_1__ANY_1__FN_1),
        ASSERT_IS_NOT("meta::pure::functions::asserts::assertIsNot",
                Pure.ASSERT_IS_NOT__ANY_1__ANY_1, Pure.ASSERT_IS_NOT__ANY_1__ANY_1__STRING_1, Pure.ASSERT_IS_NOT__ANY_1__ANY_1__STRING_1__ANY_MANY, Pure.ASSERT_IS_NOT__ANY_1__ANY_1__FN_1),
        ASSERT_NOT_CONTAINS("meta::pure::functions::asserts::assertNotContains",
                Pure.ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1, Pure.ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__STRING_1, Pure.ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__STRING_1__ANY_MANY, Pure.ASSERT_NOT_CONTAINS__ANY_MANY__ANY_1__FN_1),
        ASSERT_NOT_SIZE("meta::pure::functions::asserts::assertNotSize",
                Pure.ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1, Pure.ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__STRING_1, Pure.ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__STRING_1__ANY_MANY, Pure.ASSERT_NOT_SIZE__ANY_MANY__INTEGER_1__FN_1),
        ASSERT_EMPTY("meta::pure::functions::asserts::assertEmpty",
                Pure.ASSERT_EMPTY__ANY_MANY, Pure.ASSERT_EMPTY__ANY_MANY__STRING_1, Pure.ASSERT_EMPTY__ANY_MANY__STRING_1__ANY_MANY, Pure.ASSERT_EMPTY__ANY_MANY__FN_1),
        ASSERT_NOT_EMPTY("meta::pure::functions::asserts::assertNotEmpty",
                Pure.ASSERT_NOT_EMPTY__ANY_MANY, Pure.ASSERT_NOT_EMPTY__ANY_MANY__STRING_1, Pure.ASSERT_NOT_EMPTY__ANY_MANY__STRING_1__ANY_MANY, Pure.ASSERT_NOT_EMPTY__ANY_MANY__FN_1),
        ASSERT_TDS_EQUIVALENT("meta::pure::functions::relation::assertTdsEquivalent",
                Pure.ASSERT_TDS_EQUIVALENT__REL_1__REL_1__NUMBER_1, Pure.ASSERT_TDS_EQUIVALENT__REL_1__REL_1__NUMBER_1__NUMBER_1),
        TO_CSV("meta::relational::tests::csv::toCSV",
                Pure.TO_CSV__TDS, Pure.TO_CSV__TDS_BOOL, Pure.TO_CSV__TDS_FMT);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        Verdict(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, Verdict> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<Verdict> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }


    /** the window-frame keywords Frames classifies and the over() checker consumes by type. */
    public enum Frame implements Member {
        ROWS("meta::pure::functions::relation::rows",
                Pure.ROWS__INTEGER_1__INTEGER_1, Pure.ROWS__UNBOUNDED_1__UNBOUNDED_1, Pure.ROWS__UNBOUNDED_1__INTEGER_1, Pure.ROWS__INTEGER_1__UNBOUNDED_1),
        RANGE("meta::pure::functions::relation::_range",
                Pure._RANGE__NUMBER_1__NUMBER_1, Pure._RANGE__UNBOUNDED_1__NUMBER_1, Pure._RANGE__NUMBER_1__UNBOUNDED_1, Pure._RANGE__INT_1__DU_1__INT_1__DU_1, Pure._RANGE__UNBOUNDED_1__INT_1__DU_1, Pure._RANGE__INT_1__DU_1__UNBOUNDED_1, Pure._RANGE__UNBOUNDED_1__UNBOUNDED_1),
        UNBOUNDED("meta::pure::functions::relation::unbounded",
                Pure.UNBOUNDED);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        Frame(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, Frame> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<Frame> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** relation forms the Lowerer lowers structurally (lateral joins, windowed map+reduce, composed window expressions, bi-variate aggregate maps). */
    public enum LowererForm implements Member {
        LATERAL("meta::pure::functions::relation::lateral",
                Pure.LATERAL__RELATION_1__FUNCTION_1),
        REDUCE("meta::pure::functions::relation::reduce",
                Pure.REDUCE__RELATION_1__WINDOW_1__T_1__FUNCTION_1__FUNCTION_1),
        Z_SCORE("meta::pure::functions::math::zScore",
                Pure.Z_SCORE__WINDOW),
        ROW_MAPPER("meta::pure::functions::math::mathUtility::rowMapper",
                Pure.ROW_MAPPER__T_0_1__U_0_1),
        WAVG_ROW_MAPPER("meta::pure::functions::math::wavgUtility::wavgRowMapper",
                Pure.WAVG_ROW_MAPPER__NUMBER_0_1__NUMBER_0_1);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        LowererForm(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, LowererForm> BY_ID = indexById(values());

        /** rowMapper / wavgRowMapper — the bi-variate aggregate map bodies. */
        public static boolean isBivariateMap(com.legend.model.FunctionId id) {
            LowererForm f = BY_ID.get(id);
            return f == ROW_MAPPER || f == WAVG_ROW_MAPPER;
        }

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<LowererForm> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** calls LiteralUnroll rewrites at type-check over spelled operands. */
    public enum LiteralForm implements Member {
        DYNAMIC_NEW("meta::pure::functions::lang::dynamicNew",
                Pure.DYNAMIC_NEW__CLASS_5, Pure.DYNAMIC_NEW__CLASS_6, Pure.DYNAMIC_NEW__GENERIC_5, Pure.DYNAMIC_NEW__GENERIC_6, Pure.DYNAMIC_NEW__CLASS_1__KEYVALUE_MANY, Pure.DYNAMIC_NEW__GENERICTYPE_1__KEYVALUE_MANY),
        ENUM_VALUES("meta::pure::functions::meta::enumValues",
                Pure.ENUM_VALUES),
        KEY_VALUES("meta::pure::functions::collection::keyValues",
                Pure.KEY_VALUES__MAP_1);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        LiteralForm(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, LiteralForm> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<LiteralForm> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** the execute-context post-processors ContextReading reads as options of the plan. */
    public enum ContextOption implements Member {
        EXTRACT_SUBQUERIES_AS_CTES("meta::relational::postProcessor::cteExtraction::extractSubqueriesAsCTEs",
                Pure.EXTRACT_CTES),
        NON_EXECUTABLE("meta::relational::postProcessor::nonExecutable",
                Pure.NON_EXECUTABLE_PP),
        REPLACE_TABLES("meta::relational::postProcessor::replaceTables",
                Pure.REPLACE_TABLES);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        ContextOption(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, ContextOption> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<ContextOption> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** plan-time wrappers ExecuteChainAssembly / StoreResolver read through (identity for row semantics) or fold; relationalExtensions is an ignored test-data-generation argument. */
    /** THE QUANTIFICATION FAMILY (engine core_functions_relation/quantification,
     *  4.145.0): a value tested against a SINGLE-COLUMN relation —
     *  {@code relation::in}, the ten quantified comparisons
     *  ({@code equal/greaterThan/greaterThanEqual/lessThan/lessThanEqual} ×
     *  {@code Any/All}) and {@code relation::exists(rel, predicate)} — lowered by
     *  RelationPredicates as SQL subquery predicates (IN / op ANY|ALL / EXISTS),
     *  two-valued the way the Pure bodies answer (engine
     *  processRelationQuantifiedComparison, processRelationIn, processRelationExists). */
    public enum RelationQuantifier implements Member {
        EXISTS("meta::pure::functions::relation::exists", Pure.EXISTS__RELATION_1__FUNCTION_1),
        // (with the compatibility doors' functions beside lite's, builtin.Comparisons.IN_RELATION)
        IN("meta::pure::functions::relation::in", Pure.IN__U_0_1__RELATION_1,
                Pure.IN_RELATION_AS_WRITTEN__U_0_1__RELATION_1, Pure.IN_RELATION_AS_WRITTEN_IN_PLACE__U_0_1__RELATION_1),
        EQUAL_ANY("meta::pure::functions::relation::equalAny", Pure.EQUAL_ANY__U_0_1__RELATION_1),
        EQUAL_ALL("meta::pure::functions::relation::equalAll", Pure.EQUAL_ALL__U_0_1__RELATION_1),
        GREATER_THAN_ANY("meta::pure::functions::relation::greaterThanAny",
                Pure.GREATER_THAN_ANY__U_0_1__RELATION_1),
        GREATER_THAN_ALL("meta::pure::functions::relation::greaterThanAll",
                Pure.GREATER_THAN_ALL__U_0_1__RELATION_1),
        GREATER_THAN_EQUAL_ANY("meta::pure::functions::relation::greaterThanEqualAny",
                Pure.GREATER_THAN_EQUAL_ANY__U_0_1__RELATION_1),
        GREATER_THAN_EQUAL_ALL("meta::pure::functions::relation::greaterThanEqualAll",
                Pure.GREATER_THAN_EQUAL_ALL__U_0_1__RELATION_1),
        LESS_THAN_ANY("meta::pure::functions::relation::lessThanAny",
                Pure.LESS_THAN_ANY__U_0_1__RELATION_1),
        LESS_THAN_ALL("meta::pure::functions::relation::lessThanAll",
                Pure.LESS_THAN_ALL__U_0_1__RELATION_1),
        LESS_THAN_EQUAL_ANY("meta::pure::functions::relation::lessThanEqualAny",
                Pure.LESS_THAN_EQUAL_ANY__U_0_1__RELATION_1),
        LESS_THAN_EQUAL_ALL("meta::pure::functions::relation::lessThanEqualAll",
                Pure.LESS_THAN_EQUAL_ALL__U_0_1__RELATION_1);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        RelationQuantifier(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, RelationQuantifier> BY_ID = indexById(values());

        /** The member a callee FQN resolves to — empty when the callee is not
         *  of this family (exact FQN, never a bare name). */

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<RelationQuantifier> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** THE GROUP-LAMBDA AGGREGATES (engine core_functions_relation joinStrings.pure,
     *  4.145.0): {@code relation::joinStrings(rel, col|f, separator[, sortInfos])} —
     *  written over the GROUP inside a groupBy/aggregate FuncColSpec
     *  ({@code ~names : g | $g->joinStrings(~name, ',', ~id->ascending())}) and
     *  desugared by GroupLambdaAggs to the map/reduce aggregate form whose
     *  reducer is the ordered {@code string_agg}. Never lowered as a call. */
    public enum GroupAggregate implements Member {
        JOIN_STRINGS("meta::pure::functions::relation::joinStrings",
                Pure.JOIN_STRINGS__RELATION_1__COL_SPEC_1__STRING_1,
                Pure.JOIN_STRINGS__RELATION_1__COL_SPEC_1__STRING_1__SORT_INFO_MANY,
                Pure.JOIN_STRINGS__RELATION_1__FUNCTION_1__STRING_1,
                Pure.JOIN_STRINGS__RELATION_1__FUNCTION_1__STRING_1__SORT_INFO_MANY);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        GroupAggregate(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }
    }

    public enum PlanWrapper implements Member {
        WITH_FEATURE_FLAGS("meta::pure::executionPlan::featureFlag::withFeatureFlags",
                Pure.WITH_FEATURE_FLAGS__T_MANY__ENUM_MANY),
        CONCATENATE_TEMPORAL_TDS_QUERIES("meta::relational::milestoning::concatenateTemporalTdsQueries",
                Pure.CONCATENATE_TEMPORAL_TDS_QUERIES);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        PlanWrapper(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, PlanWrapper> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<PlanWrapper> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** the object-reference encode / decode / membership arms of the resolver. */
    public enum ObjectReference implements Member {
        GENERATE("meta::alloy::objectReference::generateObjectReferences",
                Pure.GENERATE_OBJECT_REFERENCES__6),
        GENERATE_FOR_SET("meta::alloy::objectReference::generateObjectReferencesForGivenSetId",
                Pure.GENERATE_OBJECT_REFERENCES_FOR_GIVEN_SET_ID__7),
        DECODE("meta::alloy::objectReference::decodeObjectReferencesAndGetPkMap",
                Pure.DECODE_OBJECT_REFERENCES__3),
        OBJECT_REFERENCE_IN("meta::pure::functions::collection::objectReferenceIn",
                Pure.OBJECT_REFERENCE_IN__ANY_1__STRING_MANY);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        ObjectReference(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, ObjectReference> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<ObjectReference> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** type-narrowing forms the resolver and the verdicts read structurally (subType, whenSubType, instanceOf, genericType). */
    public enum SubtypeForm implements Member {
        SUB_TYPE("meta::pure::functions::lang::subType",
                Pure.SUB_TYPE__ANY_m__T_1),
        WHEN_SUB_TYPE("meta::pure::functions::lang::whenSubType",
                Pure.WHEN_SUB_TYPE__ANY_1__T_1, Pure.WHEN_SUB_TYPE__ANY_01__T_1, Pure.WHEN_SUB_TYPE__ANY_MANY__T_1),
        INSTANCE_OF("meta::pure::functions::meta::instanceOf",
                Pure.INSTANCE_OF__ANY_1__TYPE_1),
        GENERIC_TYPE("meta::pure::functions::meta::genericType",
                Pure.GENERIC_TYPE__ANY_MANY);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        SubtypeForm(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, SubtypeForm> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<SubtypeForm> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** forms single resolver / checker sites rewrite: tdsContains (EXISTS), variant get, alloyConfig, the from() mapping markers, the relational-mapper post-processor. */
    public enum ResolverForm implements Member {
        // (with the compatibility doors' functions beside lite's, builtin.Comparisons.TDS_CONTAINS: the resolver
        // rewrites each as it rewrites lite's)
        TDS_CONTAINS("meta::pure::tds::tdsContains",
                Pure.TDS_CONTAINS__T_1__FUNCTION_MANY__TDS_1, Pure.TDS_CONTAINS__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1,
                Pure.TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__TDS_1,
                Pure.TDS_CONTAINS_AS_WRITTEN__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1,
                Pure.TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__TDS_1,
                Pure.TDS_CONTAINS_AS_WRITTEN_IN_PLACE__T_1__FUNCTION_MANY__STRING_MANY__TDS_1__FUNCTION_1),
        VARIANT_GET("meta::pure::functions::variant::navigation::get",
                Pure.GET__VARIANT_0_1__STRING_1, Pure.GET__VARIANT_0_1__INTEGER_1),
        ALLOY_CONFIG("meta::pure::graphFetch::execution::alloyConfig",
                Pure.ALLOY_CONFIG__4, Pure.ALLOY_CONFIG__5, Pure.ALLOY_CONFIG__6, Pure.ALLOY_CONFIG__7, Pure.ALLOY_CONFIG__8),
        WITH_MAPPING("meta::pure::mapping::withMapping",
                Pure.WITH_MAPPING),
        WITH_CHAINED_MAPPINGS("meta::pure::mapping::withChainedMappings",
                Pure.WITH_CHAINED_MAPPINGS),
        RELATIONAL_MAPPER_POST_PROCESSOR("meta::pure::alloy::connections::relationalMapperPostProcessor",
                Pure.RELATIONAL_MAPPER_PP),
        // a mapped instance's identity as text, rewritten by the store resolver to the read of its class's primary
        // key (StoreResolver.elementIdRead; the Cypher island's identity, W2 of
        // docs/CYPHER_TCK_TO_ZERO_PLAN_2026_10_17.md; claimed here 2026-10-17, the spec guards' repair)
        ELEMENT_ID(Pure.Lite.ELEMENT_ID,
                Pure.ELEMENT_ID__ANY_0_1, Pure.ELEMENT_ID__ANY_MANY),
        // the class writes over direct mappings (docs/WRITES_DESIGN_2026_10_18.md §4, L2; 2026-10-20, the Cypher
        // island's writes on a domain model), each rewritten by the store resolver to L1's statement over its class's
        // mapped table (resolver/ClassWrites)
        WRITE_INSTANCES(Pure.Lite.WRITE_INSTANCES, Pure.WRITE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1),
        MERGE_INSTANCES(Pure.Lite.MERGE_INSTANCES, Pure.MERGE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1),
        DELETE_INSTANCES(Pure.Lite.DELETE_INSTANCES, Pure.DELETE_INSTANCES__RELATION_1__CLASS_1__COL_SPEC_1),
        LINK(Pure.Lite.LINK, Pure.LINK__RELATION_1__CLASS_1__COL_SPEC_1__COL_SPEC_1),
        UNLINK(Pure.Lite.UNLINK, Pure.UNLINK__RELATION_1__CLASS_1__COL_SPEC_1__COL_SPEC_1);

        /** Whether this form is one of the class writes (L2), which the store resolver writes as L1's. */
        public boolean classWrite() {
            return this == WRITE_INSTANCES || this == MERGE_INSTANCES || this == DELETE_INSTANCES || this == LINK
                    || this == UNLINK;
        }

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        ResolverForm(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, ResolverForm> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<ResolverForm> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** the platform's own desugar IR (meta::legend::lite) the mapping normalizer emits and the lowering consumes. */
    public enum LiteDesugar implements Member {
        OTHERWISE("meta::legend::lite::otherwise",
                Pure.OTHERWISE__T_1__T_0_1),
        LEGACY_ASSOC_PREDICATE("meta::legend::lite::legacyAssocPredicate",
                Pure.LEGACY_ASSOC_PREDICATE__A_1__B_1__RELATION_1__RELATION_1__FUNCTION_1, Pure.LEGACY_ASSOC_PREDICATE__A_1__B_1__STRING_1__STRING_1__FUNCTION_1),
        LEGACY_LOCAL_PROPERTY("meta::legend::lite::legacyLocalProperty",
                Pure.LEGACY_LOCAL_PROPERTY__ANY_1__STRING_1);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        LiteDesugar(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, LiteDesugar> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<LiteDesugar> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** forms the Typer desugars against the registered signature (paginated -> slice; extractEnumValue over a literal name). */
    public enum TyperForm implements Member {
        PAGINATED("meta::pure::functions::collection::paginated",
                Pure.PAGINATED__T_MANY__INTEGER_1__INTEGER_1),
        EXTRACT_ENUM_VALUE("meta::pure::functions::lang::extractEnumValue",
                Pure.EXTRACT_ENUM_VALUE, Pure.EXTRACT_ENUM_VALUE__OPTIONAL),
        UNION("meta::pure::functions::collection::union",
                Pure.UNION__T_MANY__T_MANY);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        TyperForm(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, TyperForm> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<TyperForm> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** legend-engine's compiler-output surfaces (plan text, SQL text), whose value the core does not compute: refused by
     *  name on every door (planner.StepAfterInlining.refusal, register S427). Until build 3 of the one-edition program,
     *  2026-12-04, the tests' harness staged them as a value in Java, NativeDispatch's routines, deleted with it. */
    public enum JavaRoutine implements Member {
        PLAN_TO_STRING("meta::pure::executionPlan::toString::planToString",
                Pure.PLAN_TO_STRING__EXECUTION_PLAN_1__EXTENSION_MANY),
        PLAN_TO_STRING_WITHOUT_FORMATTING("meta::pure::executionPlan::toString::planToStringWithoutFormatting",
                Pure.PLAN_TO_STRING_WITHOUT_FORMATTING__EXECUTION_PLAN_1__EXTENSION_MANY),
        /** Also IMPLEMENTS {@code SQLResult.toSQLString(databaseType, dbTimeZone,
         *  quoteIdentifiers, format)} — upstream's QUALIFIED PROPERTY of the
         *  toSQL handle (toSQLString.pure), whose body renders engine SQLQuery
         *  objects this platform never builds: the lifted declaration types the
         *  call, the routine computes it (the leg-4 row-accessor pattern). */
        TO_SQL_STRING("meta::relational::functions::sqlstring::toSQLString",
                "meta::relational::functions::sqlstring::SQLResult", "toSQLString",
                Pure.TO_SQL_STRING__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY),
        TO_SQL_STRING_PRETTY("meta::relational::functions::sqlstring::toSQLStringPretty",
                Pure.TO_SQL_STRING_PRETTY__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY, Pure.TO_SQL_STRING_PRETTY__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY),
        TO_NON_EXECUTABLE_SQL_STRING("meta::relational::functions::sqlstring::toNonExecutableSQLString",
                Pure.TO_NON_EXECUTABLE_SQL_STRING__FN_1__MAPPING_1__DATABASE_TYPE_1__EXTENSION_MANY);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;
        /** The lifted qualified property this routine implements, or null. */
        private final @com.legend.base.Nullable String implementedDerived;

        JavaRoutine(String fqn, NativeFunctionDefinition... overloads) {
            this(fqn, null, overloads);
        }

        JavaRoutine(String fqn, @com.legend.base.Nullable String derivedOwner,
                NativeFunctionDefinition... overloads) {
            this(fqn, derivedOwner, null, overloads);
        }

        JavaRoutine(String fqn, @com.legend.base.Nullable String derivedOwner,
                @com.legend.base.Nullable String derivedProperty, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
            this.implementedDerived = derivedOwner == null || derivedProperty == null ? null
                    : com.legend.model.DerivedPropertyNames.lifted(derivedOwner, derivedProperty);
            this.implementedMember = derivedOwner == null || derivedProperty == null ? null
                    : new com.legend.model.ClassMember(derivedOwner, derivedProperty);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private final com.legend.model.@com.legend.base.Nullable ClassMember implementedMember;

        /** The class member (a qualified property) this routine implements, if any. */
        public Optional<com.legend.model.ClassMember> implementedMember() {
            return Optional.ofNullable(implementedMember);
        }

        /** The lifted qualified property this routine implements, if any. */
        public Optional<String> implementedDerived() {
            return Optional.ofNullable(implementedDerived);
        }

        /** The routine implementing a lifted qualified-property callee, or empty. */
        public static Optional<JavaRoutine> ofDerived(@com.legend.base.Nullable String liftedFqn) {
            for (JavaRoutine r : values()) {
                if (r.implementedDerived != null && r.implementedDerived.equals(liftedFqn)) {
                    return Optional.of(r);
                }
            }
            return Optional.empty();
        }

        private static final Map<com.legend.model.FunctionId, JavaRoutine> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<JavaRoutine> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** natives producing an OPAQUE orchestration value consumers force (execute's result frame, the plan handle, the lineage scans, preval). */
    public enum Handle implements Member {
        EXECUTE("meta::pure::router::execute",
                Pure.ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY, Pure.ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__EXTENSION_MANY, Pure.ROUTER_EXECUTE__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY__DEBUG_CONTEXT_1),
        EXECUTION_PLAN_EXECUTE("meta::pure::executionPlan::execute",
                Pure.EXECUTION_PLAN_EXECUTE__EXECUTION_PLAN_1__ANY_MANY__EXTENSION_MANY),
        EXECUTE_LEGEND_QUERY("meta::legend::executeLegendQuery",
                Pure.EXECUTE_LEGEND_QUERY__FN_1__PAIR_MANY__EXTENSION_MANY, Pure.EXECUTE_LEGEND_QUERY__FN_1__PAIR_MANY__EXECUTION_CONTEXT_1__EXTENSION_MANY),
        TO_SQL("meta::relational::functions::sqlstring::toSQL",
                Pure.TO_SQL__FN_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY),
        EXECUTION_PLAN("meta::pure::executionPlan::executionPlan",
                Pure.EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY, Pure.EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__BOOLEAN_1__EXTENSION_MANY, Pure.EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXECUTION_CONTEXT_1__EXTENSION_MANY, Pure.EXECUTION_PLAN__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY__DEBUG_CONTEXT_1, Pure.EXECUTION_PLAN__FUNCTION_DEFINITION_1__EXTENSION_MANY, Pure.EXECUTION_PLAN__FUNCTION_DEFINITION_1__EXECUTION_CONTEXT_1__EXTENSION_MANY),
        SCAN_RELATIONS("meta::pure::lineage::scanRelations::scanRelations",
                Pure.SCAN_RELATIONS__FUNCTION_DEFINITION_1__MAPPING_1__EXTENSION_MANY, Pure.SCAN_RELATIONS__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__EXTENSION_MANY),
        SCAN_PROPERTIES("meta::pure::lineage::scanProperties::scanProperties",
                Pure.SCAN_PROPERTIES__4),
        BUILD_PROPERTY_TREE("meta::pure::lineage::scanProperties::propertyTree::buildPropertyTree",
                Pure.BUILD_PROPERTY_TREE__LISTS),
        SCAN_COLUMNS("meta::pure::lineage::scanColumns::scanColumns",
                Pure.SCAN_COLUMNS__2),
        PREVAL("meta::pure::router::preeval::preval",
                Pure.PREVAL__FUNCTION_DEFINITION_1__EXTENSION_MANY, Pure.PREVAL__FUNCTION_DEFINITION_1__EXTENSION_MANY__DEBUG_CONTEXT_1);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        Handle(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, Handle> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<Handle> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }

        /** The two execute spellings (router / executionPlan): the result frame. */
        public static boolean isExecute(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            Handle h = id == null ? null : BY_ID.get(id);
            return h == EXECUTE || h == EXECUTION_PLAN_EXECUTE;
        }

        /** A call whose result is a frame bound by a let: the two execute spellings and
         *  {@code executeLegendQuery} (the let kinds' test and the query door's, the
         *  test-is-the-product plan's M3c). */
        public static boolean runsAFrame(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            Handle h = id == null ? null : BY_ID.get(id);
            return h == EXECUTE || h == EXECUTION_PLAN_EXECUTE || h == EXECUTE_LEGEND_QUERY;
        }

        /** A call that HANDS A QUERY over, written as its first argument: to run ({@link #runsAFrame}), to give its
         *  SQL text or its plan ({@code toSQL}, {@code executionPlan}, and {@code toSQLString} with its forms,
         *  {@link JavaRoutine}), or to scan its lineage ({@code scanRelations}, {@code scanProperties},
         *  {@code scanColumns}). None runs the query in Pure: legend-engine routes it and writes its SQL (read in its
         *  pinned sources, docs/records/build-piece2b-2026-12-06/BUILD.md). So the query is the store's, and the code
         *  around the call is outside any store query: a BOUNDARY of the inliner's placement, for every program (the
         *  edition program's step 3, 2026-11-26, for a test body's code; piece 2(b), 2026-12-06, the user's ruling
         *  1b (iii), for every program and the lineage scans). */
        /** PROBE ONLY: the old handsEngineAQuery. */
        public static boolean runsAFrameOrPrints(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            if (runsAFrame(id)) {
                return true;
            }
            Handle h = id == null ? null : BY_ID.get(id);
            if (h == TO_SQL || h == EXECUTION_PLAN) {
                return true;
            }
            JavaRoutine r = JavaRoutine.of(id).orElse(null);
            return r == JavaRoutine.TO_SQL_STRING || r == JavaRoutine.TO_SQL_STRING_PRETTY
                    || r == JavaRoutine.TO_NON_EXECUTABLE_SQL_STRING;
        }

        public static boolean handsAQuery(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            if (runsAFrame(id)) {
                return true;
            }
            Handle h = id == null ? null : BY_ID.get(id);
            if (h == TO_SQL || h == EXECUTION_PLAN || h == SCAN_RELATIONS || h == SCAN_PROPERTIES
                    || h == SCAN_COLUMNS) {
                return true;
            }
            JavaRoutine r = JavaRoutine.of(id).orElse(null);
            return r == JavaRoutine.TO_SQL_STRING || r == JavaRoutine.TO_SQL_STRING_PRETTY
                    || r == JavaRoutine.TO_NON_EXECUTABLE_SQL_STRING;
        }

        /** The ORCHESTRATION position of an execute call: its runtime
         * argument (the third), which the statement executor reads in its
         * SOURCE form — a let's name resolved through the query's lets,
         * the user calls inside it run once as effects — so the inliner
         * and the substitution ({@code TypedSubst}) leave it as spelled.
         * {@code -1} when {@code id} is not execute or the call is
         * shorter (the three-argument floor is the inliner's old
         * {@code args().size() >= 3}). */
        public static int orchestrationArgument(@com.legend.base.Nullable com.legend.model.FunctionId id,
                int argCount) {
            return isExecute(id) && argCount >= 3 ? 2 : -1;
        }
    }

    /** EFFECTFUL Java routines at the execution boundary, run via their registered arm when evaluation reaches the call (never staged). */
    public enum Effect implements Member {
        // the ConnectionStore version (relationalExtension.pure's adapter) joins: the arm reads the SQL only
        // (build rebuild Phase 3: no name is owned, so the corpus's own adapter needs this row)
        EXECUTE_IN_DB("meta::relational::metamodel::execute::executeInDb",
                Pure.EXECUTE_IN_DB__STRING_1__CONN_1__INTEGER_1__INTEGER_1, Pure.EXECUTE_IN_DB__STRING_1__CONN_1,
                Pure.EXECUTE_IN_DB__STRING_1__CONNECTION_STORE_1,
                // ruling 7 (2026-12-05): legend-engine's executeInDb, the same effect, its text read as the database
                // holds each value (the type-checker writes it in legend-engine's edition, EditionRows.calledFunctions)
                Pure.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1__INTEGER_1__INTEGER_1,
                Pure.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONN_1,
                Pure.EXECUTE_IN_DB_AS_THE_DATABASE_HOLDS__STRING_1__CONNECTION_STORE_1),
        DROP_AND_CREATE_TABLE_IN_DB("meta::relational::functions::toDDL::dropAndCreateTableInDb",
                Pure.DROP_AND_CREATE_TABLE_IN_DB__ANY_1__STRING_1__CONN_1, Pure.DROP_AND_CREATE_TABLE_IN_DB__ANY_1__STRING_1__STRING_1__CONN_1),
        DROP_AND_CREATE_SCHEMA_IN_DB("meta::relational::functions::toDDL::dropAndCreateSchemaInDb",
                Pure.DROP_AND_CREATE_SCHEMA_IN_DB__STRING_1__CONN_1, Pure.DROP_AND_CREATE_SCHEMA_IN_DB__STRING_1__CONN_1__BOOLEAN_1),
        LOAD_CSV_TO_DB_TABLE("meta::relational::metamodel::execute::loadCsvToDbTable",
                Pure.LOAD_CSV_TO_DB_TABLE__STRING_1__TABLE_1__CONN_1),
        CREATE_TEMP_TABLE("meta::relational::metamodel::execute::createTempTable",
                Pure.CREATE_TEMP_TABLE__STRING_1__COLUMN_MANY__FUNCTION_1__CONN_1,
                Pure.CREATE_TEMP_TABLE__STRING_1__COLUMN_MANY__FUNCTION_1__BOOLEAN_1__CONN_1),
        DROP_TEMP_TABLE("meta::relational::metamodel::execute::dropTempTable",
                Pure.DROP_TEMP_TABLE__STRING_1__CONN_1),
        SET_UP_DATA_SQLS("meta::alloy::service::execution::setUpDataSQLs",
                Pure.SET_UP_DATA_SQLS__LIST_MANY__ANY_MANY__ANY_1, Pure.SET_UP_DATA_SQLS__STRING_1__DATABASE_MANY, Pure.SET_UP_DATA_SQLS__STRING_1__ANY_MANY__ANY_1),
        SET_UP_DATA_SQLS_V2("meta::alloy::service::execution::setUpDataSQLsV2",
                Pure.SET_UP_DATA_SQLS_V2__STRING_1__ANY_1__ANY_1),
        PRINT("meta::pure::functions::io::print",
                Pure.PRINT__ANY_M__INTEGER_1, Pure.PRINT__ANY_M),
        PRINTLN("meta::pure::functions::io::println",
                Pure.PRINTLN__ANY_M__INTEGER_1, Pure.PRINTLN__ANY_M),
        CONNECTION_BY_ELEMENT("meta::core::runtime::connectionByElement",
                Pure.CONNECTION_BY_ELEMENT__RUNTIME_1__STORE_1);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        Effect(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, Effect> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<Effect> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }

        /** The DATABASE effects (raw SQL, DDL, CSV load): statement-ordered, session-bound. */
        public static boolean isDbEffect(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            Effect e = id == null ? null : BY_ID.get(id);
            return e == EXECUTE_IN_DB || e == DROP_AND_CREATE_TABLE_IN_DB
                    || e == DROP_AND_CREATE_SCHEMA_IN_DB || e == LOAD_CSV_TO_DB_TABLE
                    || e == CREATE_TEMP_TABLE || e == DROP_TEMP_TABLE;
        }

        /** The seed-SQL forms (setUpDataSQLs / V2). */
        public static boolean isSeedSqlForm(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            Effect e = id == null ? null : BY_ID.get(id);
            return e == SET_UP_DATA_SQLS || e == SET_UP_DATA_SQLS_V2;
        }

        /** print / println — inert diagnostics (no value, no rows). */
        public static boolean isInertDiagnostic(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            Effect e = id == null ? null : BY_ID.get(id);
            return e == PRINT || e == PRINTLN;
        }

        /** The effects with PLANNING-TIME arguments, read as a handle's or a Java routine's are: the connection chosen
         *  for a store out of a runtime value ({@code connectionByElement}: both arguments, the step's target), and the
         *  store and the dialect a test's CSV is spelled against ({@code setUpDataSQLs}, {@code setUpDataSQLsV2}: the
         *  DDL and rows typed constants of the model's declared tables, AGENTS.md's decision rule -- their first
         *  argument, the data, is a VALUE the walk evaluates when it is not a literal: {@link #argumentReadAtPlanning}).
         *  A planning-time argument reads no row of any store, so an element or a runtime handed there is CONSUMED (the
         *  test-is-the-product plan's M10c item 7b, its audit's MEDIUM-2). */
        public static boolean readsArgumentsAtPlanning(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            Effect e = id == null ? null : BY_ID.get(id);
            return e == CONNECTION_BY_ELEMENT || e == SET_UP_DATA_SQLS || e == SET_UP_DATA_SQLS_V2;
        }

        /** Whether argument {@code k} of a planning-time effect ({@link #readsArgumentsAtPlanning}) is read at planning:
         *  every argument of {@code connectionByElement}; the store and the config of the two seed forms, not their data. */
        public static boolean argumentReadAtPlanning(@com.legend.base.Nullable com.legend.model.FunctionId id, int k) {
            Effect e = id == null ? null : BY_ID.get(id);
            return e == CONNECTION_BY_ELEMENT || (e == SET_UP_DATA_SQLS || e == SET_UP_DATA_SQLS_V2) && k >= 1;
        }
    }

    /** The n-ary arithmetic carriers: {@code a + b (+ ...)}, {@code a - b} and {@code a * b} are each ONE call to a
     *  {@code [*]} overload over a run of operands ({@code plus([a, b, ...])}), as legend-engine's and legend-pure's
     *  parsers both build them. A call is one when its RESOLVED declaration is one of these (the typer's operator-run
     *  mark, Typer.withOperatorRun), never by the name it was written with (2026-10-21: a set of spellings decided it
     *  before resolution, so a user's own {@code plus} over a list would have been read as arithmetic). Not a family
     *  ({@link #families()} groups natives by their IMPLEMENTER, and these overloads have theirs): a classification
     *  the typer reads, so it is no {@link Member} (2026-10-21, the independent audit). */
    public enum OperatorRun {
        PLUS("meta::pure::functions::math::plus", Pure.PLUS__INTEGER_MANY, Pure.PLUS__FLOAT_MANY,
                Pure.PLUS__DECIMAL_MANY, Pure.PLUS__NUMBER_MANY),
        STRING_PLUS("meta::pure::functions::string::plus", Pure.STRING_PLUS__STRING_MANY),
        MINUS("meta::pure::functions::math::minus", Pure.MINUS__INTEGER_MANY, Pure.MINUS__FLOAT_MANY,
                Pure.MINUS__DECIMAL_MANY, Pure.MINUS__NUMBER_MANY),
        TIMES("meta::pure::functions::math::times", Pure.TIMES__INTEGER_MANY, Pure.TIMES__FLOAT_MANY,
                Pure.TIMES__DECIMAL_MANY, Pure.TIMES__NUMBER_MANY);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        OperatorRun(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        public String fqn() {
            return fqn;
        }

        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, OperatorRun> BY_ID = byId();

        private static Map<com.legend.model.FunctionId, OperatorRun> byId() {
            Map<com.legend.model.FunctionId, OperatorRun> out = new HashMap<>();
            for (OperatorRun r : values()) {
                for (NativeFunctionDefinition o : r.overloads) {
                    if (out.put(com.legend.model.FunctionId.of(o), r) != null) {
                        throw new IllegalStateException(o.qualifiedName() + " in two operator runs");
                    }
                }
            }
            return java.util.Collections.unmodifiableMap(out);
        }

        /** The run whose overloads include the declaration {@code id}, or empty. */
        public static Optional<OperatorRun> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** natives BOUND ONCE at type-check to a carrier node that knows its implementation (the raw-grid relation, the test-data generators, the JDBC metadata grids). */
    public enum Carrier implements Member {
        EXECUTE_IN_DB_TO_TDS("meta::relational::metamodel::execute::executeInDbToTDS",
                Pure.EXECUTE_IN_DB_TO_TDS__STRING_1__FN_1),
        GENERATE_TEST_DATA("meta::relational::testDataGeneration::generateTestData",
                Pure.GENERATE_TEST_DATA__FUNCTION_DEFINITION_1__MAPPING_1__RUNTIME_1__TABLE_ROW_IDENTIFIERS_MANY__EXTENSION_MANY),
        GET_RELATIONAL_CSV_DATA("meta::relational::testDataGeneration::getRelationalCSVDataFromQuery",
                Pure.GET_RELATIONAL_CSV_DATA__FN_1__MAPPING_1),
        FETCH_DB_SCHEMAS_META_DATA("meta::relational::metamodel::execute::fetchDbSchemasMetaData",
                Pure.FETCH_DB_SCHEMAS_META_DATA),
        FETCH_DB_TABLES_META_DATA("meta::relational::metamodel::execute::fetchDbTablesMetaData",
                Pure.FETCH_DB_TABLES_META_DATA),
        FETCH_DB_COLUMNS_META_DATA("meta::relational::metamodel::execute::fetchDbColumnsMetaData",
                Pure.FETCH_DB_COLUMNS_META_DATA),
        FETCH_DB_PRIMARY_KEYS_META_DATA("meta::relational::metamodel::execute::fetchDbPrimaryKeysMetaData",
                Pure.FETCH_DB_PRIMARY_KEYS_META_DATA);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        Carrier(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, Carrier> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<Carrier> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }

        /** The JDBC DatabaseMetaData grid a fetchDb* native reads — host-evaluated
         *  against the H2 second target (engine-parity metadata casing), never lowered. */
        public enum FetchDbGrid { SCHEMAS, TABLES, COLUMNS, PRIMARY_KEYS }

        /** The metadata grid of a fetchDb* callee, or null when the callee is not one. */
        public static @com.legend.base.Nullable FetchDbGrid fetchDbGrid(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            Carrier c = id == null ? null : BY_ID.get(id);
            if (c == null) {
                return null;
            }
            return switch (c) {
                case FETCH_DB_SCHEMAS_META_DATA -> FetchDbGrid.SCHEMAS;
                case FETCH_DB_TABLES_META_DATA -> FetchDbGrid.TABLES;
                case FETCH_DB_COLUMNS_META_DATA -> FetchDbGrid.COLUMNS;
                case FETCH_DB_PRIMARY_KEYS_META_DATA -> FetchDbGrid.PRIMARY_KEYS;
                case EXECUTE_IN_DB_TO_TDS, GENERATE_TEST_DATA, GET_RELATIONAL_CSV_DATA -> null;
            };
        }
    }

    /** natives that establish their OWN evaluation context for their arguments (assertError's catch): staging never enters them. */
    public enum ContextOwner implements Member {
        ASSERT_ERROR("meta::pure::functions::asserts::assertError",
                Pure.ASSERT_ERROR__MATCHER, Pure.ASSERT_ERROR__FN_1__STRING_1, Pure.ASSERT_ERROR__FN_1__STRING_1__INTEGER_01__INTEGER_01);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        ContextOwner(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, ContextOwner> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<ContextOwner> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** the DDL statement-string natives the executor renders from the model (create / drop schema and table). */
    public enum DdlStatement implements Member {
        CREATE_SCHEMA_STATEMENT("meta::relational::functions::toDDL::createSchemaStatement",
                Pure.DDL_CREATE_SCHEMA_STATEMENT__STRING_1),
        CREATE_TABLE_STATEMENT("meta::relational::functions::toDDL::createTableStatement",
                Pure.DDL_CREATE_TABLE_STATEMENT__DB_1__STRING_1__STRING_1, Pure.DDL_CREATE_TABLE_STATEMENT__DB_1__STRING_1),
        DROP_SCHEMA_STATEMENT("meta::relational::functions::toDDL::dropSchemaStatement",
                Pure.DDL_DROP_SCHEMA_STATEMENT__STRING_1),
        DROP_TABLE_STATEMENT("meta::relational::functions::toDDL::dropTableStatement",
                Pure.DDL_DROP_TABLE_STATEMENT__DB_1__STRING_1, Pure.DDL_DROP_TABLE_STATEMENT__DB_1__STRING_1__STRING_1);

        private final String fqn;
        private final List<NativeFunctionDefinition> overloads;

        DdlStatement(String fqn, NativeFunctionDefinition... overloads) {
            this.fqn = fqn;
            this.overloads = List.of(overloads);
        }

        @Override
        public String fqn() {
            return fqn;
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return overloads;
        }

        private static final Map<com.legend.model.FunctionId, DdlStatement> BY_ID = indexById(values());

        /** The member whose overloads include the declaration {@code id}, or empty. */
        public static Optional<DdlStatement> of(@com.legend.base.Nullable com.legend.model.FunctionId id) {
            return id == null ? Optional.empty() : Optional.ofNullable(BY_ID.get(id));
        }
    }

    /** The ROW ACCESSORS — upstream's QUALIFIED PROPERTIES of {@code TDSRow}
     *  (tds.pure: {@code getString(colName){$this.get($colName)->cast(@String)}})
     *  and of the ResultSet {@code Row} twin ({@code value}), lifted as
     *  {@code <owner>$prop$<name>(this, colName)} and IMPLEMENTED by the
     *  platform: a literal column name FOLDS to the row's column read at type
     *  time; a non-literal name stays a call to the lifted property that
     *  RowGetters lowers by name (docs/TDS_ERASURE_DESIGN_2026_09_11.md §4b).
     *  No Pure.java overload: the prelude's declaration is the signature. */
    /** THE spelling of TDSRow (PlatformTypes.TDS_ROW reads it). */
    public static final String TDS_ROW_OWNER = "meta::pure::tds::TDSRow";
    /** The ResultSet Row (execute.pure). */
    public static final String EXECUTE_ROW_OWNER = "meta::relational::metamodel::execute::Row";

    public enum RowGetter implements Member {
        GET(TDS_ROW_OWNER, "get", false),
        IS_NULL(TDS_ROW_OWNER, "isNull", false),
        IS_NOT_NULL(TDS_ROW_OWNER, "isNotNull", false),
        GET_STRING(TDS_ROW_OWNER, "getString", true),
        GET_NULLABLE_STRING(TDS_ROW_OWNER, "getNullableString", true),
        GET_NUMBER(TDS_ROW_OWNER, "getNumber", true),
        GET_INTEGER(TDS_ROW_OWNER, "getInteger", true),
        GET_FLOAT(TDS_ROW_OWNER, "getFloat", true),
        GET_DECIMAL(TDS_ROW_OWNER, "getDecimal", true),
        GET_DATE(TDS_ROW_OWNER, "getDate", true),
        GET_DATE_TIME(TDS_ROW_OWNER, "getDateTime", true),
        GET_STRICT_DATE(TDS_ROW_OWNER, "getStrictDate", true),
        GET_BOOLEAN(TDS_ROW_OWNER, "getBoolean", true),
        GET_ENUM(TDS_ROW_OWNER, "getEnum", true),
        /** execute::Row's own by-name cell read (functions.pure: value(name) =
         *  at($this.values, indexOf($this.parent.columnNames, $name))) — the
         *  ResultSet twin of the TDSRow getters. */
        VALUE(EXECUTE_ROW_OWNER, "value", true);

        private final String owner;
        private final String property;
        private final boolean typedCell;

        RowGetter(String owner, String property, boolean typedCell) {
            this.owner = owner;
            this.property = property;
            this.typedCell = typedCell;
        }

        /** The class member (the row class's qualified property) this accessor implements. */
        public com.legend.model.ClassMember member() {
            return new com.legend.model.ClassMember(owner, property);
        }

        /** The declaring class. */
        public String owner() {
            return owner;
        }

        /** The property name. */
        public String property() {
            return property;
        }

        /** A TYPED cell read (getString, value, …) — folds to the column when
         *  the name is literal; get / isNull / isNotNull have their own forms. */
        public boolean typedCell() {
            return typedCell;
        }

        @Override
        public String fqn() {
            return com.legend.model.DerivedPropertyNames.lifted(owner, property);
        }

        @Override
        public List<NativeFunctionDefinition> overloads() {
            return List.of();
        }

        private static final Map<String, RowGetter> BY_PROPERTY;

        static {
            Map<String, RowGetter> m = new java.util.HashMap<>();
            for (RowGetter g : values()) {
                m.putIfAbsent(g.property, g);
            }
            BY_PROPERTY = java.util.Collections.unmodifiableMap(new java.util.LinkedHashMap<>(m));
        }

        /** The accessor an APPLIED (bare) name spells, or empty. */
        public static Optional<RowGetter> of(@com.legend.base.Nullable String appliedName) {
            if (appliedName == null) {
                return Optional.empty();
            }
            int cut = appliedName.lastIndexOf("::");
            return Optional.ofNullable(BY_PROPERTY.get(cut < 0 ? appliedName : appliedName.substring(cut + 2)));
        }

        /** Whether {@code classFqn} is an ERASED ROW class — an owner of this
         *  family (TDSRow, execute::Row): a row whose columns only its parent
         *  result knows; in a type position it IS the late-bound row struct. */
        public static boolean isOwner(String classFqn) {
            for (RowGetter g : values()) {
                if (g.owner.equals(classFqn)) {
                    return true;
                }
            }
            return false;
        }

        /** The accessor a lifted derived-property callee spells, or empty. */
        public static Optional<RowGetter> ofLifted(@com.legend.base.Nullable String liftedFqn) {
            String[] ref = liftedFqn == null ? null : com.legend.model.DerivedPropertyNames.split(liftedFqn);
            if (ref == null) {
                return Optional.empty();
            }
            for (RowGetter g : values()) {
                if (g.owner.equals(ref[0]) && g.property.equals(ref[1])) {
                    return Optional.of(g);
                }
            }
            return Optional.empty();
        }
    }
}
