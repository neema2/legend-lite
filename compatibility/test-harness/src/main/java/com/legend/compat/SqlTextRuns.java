// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PureMessages;

import com.legend.testexecutionplan.AssertListener;

import static com.legend.testexecutionplan.Verdicts.ok;
import static com.legend.compat.SqlTextReferee.fail;
import static com.legend.compat.SqlTextReferee.isPopulationGolden;
import static com.legend.compat.SqlTextReferee.stripChainedPlanWarning;
import static com.legend.compat.SqlTextReferee.scalarString;
import com.legend.exec.StatementOrigin;
import com.legend.testexecutionplan.HostJudgment;
import com.legend.testexecutionplan.TypedSide;
import java.util.List;

final class SqlTextRuns {

    private SqlTextRuns() {
    }


    /** {@code e} judged at its verdict step over the two text sides the runner handed back (the golden a constant of
     *  the plan, checked against the planned text; ours a constant likewise, or the side the step RAN for a deferred
     *  text, M10c item 8 -- its one string is our text, and the equality is computed here as the arm computes it): the
     *  decline reported, then the text decides -- equal holds; else the appeal, the walk's own rows leg, now, with the
     *  texts in hand. */
    static TypedSide judge(EngineTextJudgment e, int appeal, List<TypedSide> sides,
            Appeals run, List<com.legend.testexecutionplan.TestPlan.Side> demand,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        // the appeal is heard by its number, the plan's (step 8b): the run records the texts it read, and the edge
        // decides after the run -- a failed text is always appealed here: only the edge's hook hears an edge-judged
        // comparison (NoEdgeRun refuses one by name), and the edge's hook runs only the edge's style's plans
        // (train 17, 2026-11-18: until then the step's rules said so)
        if (sides.size() != 2) {
            throw new IllegalStateException(e.name() + ": the engine-text step handed " + sides.size()
                    + " sides, two texts expected");
        }
        String golden = scalarString(sides.get(0));
        String ours = scalarString(sides.get(1));
        if (e.golden() != null && !e.golden().equals(golden) || e.ours() != null && !e.ours().equals(ours)) {
            throw new IllegalStateException(e.name() + ": the verdict step's texts are not the texts the arm planned");
        }
        // the decline decided before the texts were compared: reported first, whatever the texts then decide -- once,
        // by the host's half under the agreement judge (its database half reports to no listener); until the slice 3
        // invariant audit (2026-11-08) a golden read at the step that differed from ours reported none
        if (e.decline() != null) {
            declinedTo(run.listener(), e.name(), e.decline());
        }
        if (e.golden() == null) {
            // a golden the plan read (2026-11-04, the core program): the two texts compare first, as any equality;
            // only a failed comparison re-runs the arm over them -- its golden processing and its appeal
            if (golden == null || ours == null) {
                return fail(e.name() + " (sql-text): " + (golden == null ? "the golden" : "our text")
                        + " side, a String to one, read no string at the verdict step");
            }
            if (golden.equals(ours)) {
                return ok();
            }
            // compatibility mode: the appeal PLANNED with the assert, over the golden as read (2026-11-06, the plan
            // ahead: until then the arm was re-run over the step's texts while the program ran, planning as it went).
            // The arm planned its route for a golden it could not see; a golden whose text would choose another route
            // -- an engine population statement, a numbered in-list temp -- is refused by name, never re-planned
            String g = stripChainedPlanWarning(golden);
            if (g.equals(ours)) {
                return ok();
            }
            if (isPopulationGolden(g) || NAMED_IN_TEMP.matcher(g).find()) {
                return fail(e.name() + " (sql-text): a golden read at the verdict step whose text chooses a statement"
                        + " route the plan did not plan (a population or in-list temp statement): " + g);
            }
            return run.decided(e.name(), appeal, g, ours, false, demand, demanded);
        }
        boolean textEqual = e.textEqual();
        if (e.ours() == null) {
            if (ours == null) {
                return fail(e.name() + " (sql-text): our text side, a String to one, read no string at the verdict"
                        + " step");
            }
            textEqual = e.golden().equals(ours);
        }
        // the equality arm's census route is the caller's to count once this answered (AssertVerdicts.HostAssert); the
        // decline reported above, the text decides -- equal holds, else the appeal heard, or the texts' failure
        String o = java.util.Objects.requireNonNull(ours);
        return textEqual ? ok() : run.decided(e.name(), appeal, e.golden(), o, textEqual, demand, demanded);
    }

    /**
     * AN APPEAL DECIDED AFTER THE BODY'S RUN, FROM THE PLAN'S DATA (the plan-as-data design's step 8b, 2026-11-08):
     * {@code a} heard over the texts the run recorded -- a contract's failure, or the rows leg: the stores' fixtures provided by the harness, our rows read through the edge's reader (each a plan of
     * its own on the body's sessions, Appeals), the golden replayed by the {@code referee} with the plan's enumerations (no model: hole 1), its verdict
     * the appeal's. Reports go to {@code listener}. Inside a judging scope that plans nothing.
     */
    static TypedSide decideAppeal(Appeal a, String golden, String ours, boolean textEqual,
            @com.legend.base.Nullable SqlReplayReferee referee,
            com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener,
            List<com.legend.testexecutionplan.TestPlan.Side> demand,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        String name = a.name();
        return switch (a.kind()) {
            case CONTRACT -> fail(java.util.Objects.requireNonNull(a.contract()) + ": expected " + golden + ", got "
                    + ours);
            case ROWS -> rowsLegNow(a, golden, ours, textEqual, referee, listener, demand, demanded);
        };
    }

    // (rowAppealed, the database judge's failed row's appeal heard (step 8b), and actualText, its row's actual cell:
    // deleted with the database judge's appeal path, A4 of the compatibility program, stage A ratified by the user
    // 2026-11-19)

    /** The rows leg itself, from the plan's data: OUR rows as planned, the golden replayed via the referee, judged. */
    private static TypedSide rowsLegNow(Appeal a, String golden, String ours, boolean textEqual,
            @com.legend.base.Nullable SqlReplayReferee referee,
            com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener,
            List<com.legend.testexecutionplan.TestPlan.Side> demand,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        String name = a.name();
        Appeal.Rows r = a.rows();
        if (r == null) {
            // no fallback (2026-11-06, the plan ahead): an appeal's rows and stores are planned with its assert
            throw new IllegalStateException(name + " (sql-text): an appeal whose rows were not planned with its assert");
        }
        if (referee == null) {
            throw new IllegalStateException(name + " (sql-text): an appeal decided with no replay referee");
        }
        // the stores' fixtures were the caller's to provide before the body's run, from the plan's data
        // (PlannedAppeals.stores; hole 4, 2026-11-08: until then the listener was asked again here, by name)
        Appeal.Unlisted unlisted = r.rows().unlisted();
        if (unlisted != null) {
            // our rows' planning failed with a class off the closed list: the same decline, in its words
            return underivable(listener, name, unlisted.simpleName(), unlisted.message(), textEqual, golden, ours);
        }
        TypedSide rows;
        try {
            // our rows: counted under REFEREE_OURS, the mark on the reader's sessions (Appeals.decide)
            rows = read(r.rows(), demand, demanded);
        } catch (com.legend.base.RunScope.Refused e) {
            // the runtime wall's refusal is never a rows-underivable decline: it fails the body by name
            throw e;
        } catch (RuntimeException e) {
            // the rows leg is underivable -- counted, text stays the contract (§3.7: a counted decline, visible, never
            // silent; DataError joined RuntimeException at the seam); in legend-pure's words, worded from the error's
            // record (stage B's B1, 2026-11-20: a raise's message is lite's sentence)
            return underivable(listener, name, e.getClass().getSimpleName(), PureMessages.compile(e), textEqual, golden, ours);
        }
        SqlReplayReferee.ReplayFacts facts = new SqlReplayReferee.ReplayFacts(r.extentSubset(), r.ordered(),
                r.sortKeys());
        if (r.population().demand() != null || r.population().failure() != null
                || r.population().unlisted() != null) {
            if (rows != null) {
                // the PAGE-MEMBERSHIP verdict's population (batch 0.5b): our rows for the same chain without its tail
                // page. No catch: the paged read just executed, so a failure here is a FAULT of ours and fails the
                // test loudly -- never a decline that rescues the text
                TypedSide population = read(r.population(), demand, demanded);
                if (population != null) {
                    facts = facts.withPopulation(population);
                }
            }
        }
        if (rows == null) {
            declinedTo(listener, name, "rows-underivable");
            return textEqual ? ok()
                    : fail(name + " (sql-text, rows underivable):"
                            + " expected " + golden + ", got " + ours);
        }
        List<SqlReplayReferee.TempTable> temps = r.temps().stream()
                .map(t -> new SqlReplayReferee.TempTable(t.name(), t.kind(), t.values())).toList();
        Appeal.InListSeed seed = r.seed();
        SqlReplayReferee.RowVerdict rv;
        // the referee replays the golden beside the body's session, counting its own statements under REFEREE_GOLDEN
        rv = r.goldenPlan() != null
                ? referee.verifyPlan(r.on(), r.goldenPlan(), r.planBindings(),
                        rows, r.mappingFqn(), r.classFqn(), facts, r.enums())
                : referee.verify(r.on(),
                        r.replaySql() != null ? r.replaySql() : golden,
                        rows, r.mappingFqn(), r.classFqn(), facts, r.enums(),
                        temps.isEmpty() ? (seed == null ? List.of()
                                : inListTemps(seed.kind(), seed.values(), golden)) : temps);
        if (listener != null) {
            listener.refereed(name, rv.outcome().name());
        }
        return switch (rv.outcome()) {
            case MATCH -> {
                // rows are the verdict (§0); text is a census number
                yield ok();
            }
            case DIVERGED -> fail(name + " (sql-text ROW verdict —"
                    + " golden rows vs ours diverged, whatever the text"
                    + " said): " + rv.detail());
            case FAULT -> fail(name + " (sql-text: referee FAULT — the"
                    + " referee's own machinery failed, the text cannot"
                    + " stand in): " + rv.detail());
            case DECLINED -> {
                // referee could not answer: text is the contract,
                // decline counted (§3.7)
                declinedTo(listener, name, "oracle-declined");
                yield textEqual ? ok()
                        : fail(name + " (sql-text, oracle declined: "
                                + rv.detail() + "): expected " + golden
                                + ", got " + ours);
            }
        };
    }

    /** SPIKE E, the orchestrator's E2 item 2 (THE ONE SWITCH, this line): true, a door's assert with no row verdict
     *  (our rows not planned or not read, or the referee declined) FAILS whatever the texts say; false, as the base,
     *  equal texts hold. The arm's asserts keep the base's rules (its equal texts hold before any appeal). */
    static final boolean NO_ROW_VERDICT_FAILS = false;

    /** SPIKE E (the user's ruling of 2026-12-04: the rows always decide): the rows leg over our rows and the page
     *  population as the run handed them, typed sides of the assert read as any side is: the golden replayed by the
     *  {@code referee}, its verdict the assert's, the text the contract only where the referee declines. */
    static TypedSide rowsLegOver(Appeal a, String golden, String ours, boolean textEqual,
            @com.legend.base.Nullable SqlReplayReferee referee,
            com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener, TypedSide rows,
            @com.legend.base.Nullable TypedSide population) {
        String name = a.name();
        Appeal.Rows r = java.util.Objects.requireNonNull(a.rows(), "a door's appeal carries its rows' facts");
        if (referee == null) {
            throw new IllegalStateException(name + " (sql-text): an appeal decided with no replay referee");
        }
        SqlReplayReferee.ReplayFacts facts = new SqlReplayReferee.ReplayFacts(r.extentSubset(), r.ordered(),
                r.sortKeys());
        if (population != null) {
            facts = facts.withPopulation(population);
        }
        List<SqlReplayReferee.TempTable> temps = r.temps().stream()
                .map(t -> new SqlReplayReferee.TempTable(t.name(), t.kind(), t.values())).toList();
        Appeal.InListSeed seed = r.seed();
        SqlReplayReferee.RowVerdict rv = r.goldenPlan() != null
                ? referee.verifyPlan(r.on(), r.goldenPlan(), r.planBindings(),
                        rows, r.mappingFqn(), r.classFqn(), facts, r.enums())
                : referee.verify(r.on(),
                        r.replaySql() != null ? r.replaySql() : golden,
                        rows, r.mappingFqn(), r.classFqn(), facts, r.enums(),
                        temps.isEmpty() ? (seed == null ? List.of()
                                : inListTemps(seed.kind(), seed.values(), golden)) : temps);
        if (listener != null) {
            listener.refereed(name, rv.outcome().name());
        }
        return switch (rv.outcome()) {
            case MATCH -> ok();
            case DIVERGED -> fail(name + " (sql-text ROW verdict —"
                    + " golden rows vs ours diverged, whatever the text"
                    + " said): " + rv.detail());
            case FAULT -> fail(name + " (sql-text: referee FAULT — the"
                    + " referee's own machinery failed, the text cannot"
                    + " stand in): " + rv.detail());
            case DECLINED -> {
                declinedTo(listener, name, "oracle-declined");
                yield textEqual && !NO_ROW_VERDICT_FAILS ? ok()
                        : fail(name + " (sql-text, oracle declined: "
                                + rv.detail() + "): expected " + golden
                                + ", got " + ours);
            }
        };
    }

    /** SPIKE E (E2): {@link #underivable}, for a door's assert. */
    static TypedSide underivableAt(com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener,
            String name, String failedAs, @com.legend.base.Nullable String message, boolean textEqual, String golden,
            String ours) {
        return underivable(listener, name, failedAs, message, textEqual && !NO_ROW_VERDICT_FAILS, golden, ours);
    }

    /** Our rows underivable: the decline counted, the text the contract (§3.7), the failure in its words. */
    private static TypedSide underivable(com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener, String name,
            String failedAs, @com.legend.base.Nullable String message, boolean textEqual, String golden, String ours) {
        declinedTo(listener, name, "rows-underivable");
        return textEqual ? ok()
                : fail(name + " (sql-text, rows underivable — " + failedAs + ": " + message + "): expected " + golden
                        + ", got " + ours);
    }

    /** One side of the rows leg read after the run: its failure raised as planned; a constant its text decoded; else
     *  its rows through the edge's reader (a plan of its own on the body's sessions), shaped by the plan; none: null. */
    private static @com.legend.base.Nullable TypedSide read(Appeal.Read read,
            List<com.legend.testexecutionplan.TestPlan.Side> demand,
            java.util.function.IntFunction<com.legend.testexec.Rows> demanded) {
        com.legend.testexecutionplan.Failure f = read.failure();
        if (f != null) {
            throw com.legend.testexecutionplan.Failures.raised(f);
        }
        Appeal.Unlisted unlisted = read.unlisted();
        if (unlisted != null) {
            // the population's planning failed with a class off the closed list: a fault, in its words
            throw new IllegalStateException("an appeal's side whose planning failed (" + unlisted.simpleName() + "): "
                    + unlisted.message());
        }
        Integer at = read.demand();
        com.legend.testexecutionplan.SideShape shape = read.shape();
        if (at == null || shape == null) {
            return null;
        }
        // SPIKE D5: the side named by its index in the verdict's on-demand sides
        com.legend.testexecutionplan.TestPlan.Side side = demand.get(at);
        if (side instanceof com.legend.testexecutionplan.TestPlan.Side.Printed) {
            // (the print rule, 2026-11-29; the independent audit's finding 4: an appeal reads its side here, past the
            // run's print step, TestRunner.printedThenShaped -- it would hand the appeal the side's unprinted rows)
            throw new IllegalStateException("an appeal's side is one a compatibility door took a print off: such a"
                    + " side is printed where the run shapes it for the host judge, and no appeal reads one");
        }
        if (side instanceof com.legend.testexecutionplan.TestPlan.Side.Constant c) {
            List<List<Object>> cells = new java.util.ArrayList<>(c.cells().size());
            for (List<String> row : c.cells()) {
                cells.add(new java.util.ArrayList<Object>(row));
            }
            return com.legend.testexec.SideShapes.shape(shape, new com.legend.testexec.Rows(c.columns(), cells));
        }
        return com.legend.testexec.SideShapes.shape(shape, demanded.apply(at));
    }

    /** SPIKE E4: {@link #declinedTo}, for a door's assert. */
    static void declinedAt(com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener, String name,
            String reason) {
        declinedTo(listener, name, reason);
    }

    /** A decline reported to the run's listener (the edge's after the run, the body's while it runs). */
    private static void declinedTo(com.legend.testexecutionplan.@com.legend.base.Nullable AssertListener listener, String name,
            String reason) {
        if (listener != null) {
            listener.declined(name, reason);
        }
    }

    /** An in-list temp table a golden names by its name ({@code tempTableForIn_x}): a golden whose text chooses a
     *  statement route the plan did not plan. */
    private static final java.util.regex.Pattern NAMED_IN_TEMP =
            java.util.regex.Pattern.compile("tempTableForIn_([A-Za-z_][A-Za-z0-9_]*)");

    /** The in-list temp table the engine numbers ({@code tempTableForIn_N}). */
    private static final java.util.regex.Pattern NUMBERED_IN_TEMP =
            java.util.regex.Pattern.compile("tempTableForIn_(\\d+)");

    /** The temp table the golden reads, seeded by the plan's in-list values: its one numbered
     *  {@code tempTableForIn_N}, or none. */
    private static List<SqlReplayReferee.TempTable> inListTemps(String kind, List<String> values, String golden) {
        var m = NUMBERED_IN_TEMP.matcher(golden);
        java.util.Set<String> names = new java.util.LinkedHashSet<>();
        while (m.find()) {
            names.add(m.group());
        }
        return names.size() != 1 ? List.of()
                : List.of(new SqlReplayReferee.TempTable(names.iterator().next(), kind, values));
    }
}
