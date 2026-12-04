// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.testplan;

import com.legend.base.Nullable;
import com.legend.builtin.NativeFn;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.element.type.PlatformTypes;
import com.legend.compiler.spec.typed.ExecutionContext;
import com.legend.compiler.spec.typed.Literals;
import com.legend.compiler.spec.typed.TypedFrom;
import com.legend.compiler.spec.typed.TypedMap;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.executionplan.ExecutionPlan;
import com.legend.setup.CsvSeed;
import com.legend.sql.dialect.SqlDialect;

import java.util.ArrayList;
import java.util.List;

/**
 * A STATEMENT'S SEEDS (D35; the test-is-the-product plan's M3e, brief B12 item 7): the test data a statement's
 * sources name -- each {@code from()}'s inline setups and the runtime it names, and the program's own runtime -- as
 * the plan's setup steps ({@code CsvSeed.planned}, their one owner), with the value they are a pure function of. One
 * owner for the walk ({@code BodyDriver.establishContexts}, until its body classes move) and the test door's program
 * road ({@link TestKinds}: a {@code Setup} step). Since M10c item 7c also the one reader of a SEED FORM mapped over an
 * effect ({@link #seedForm}, {@link #oneEffectMapper}: the corpus's setup helpers, unfolded into the body), for the
 * walk's {@code SeedSqlForms} and the test door's effect script alike.
 *
 * <p>ONCE PER SESSION: the engine runs a LocalH2 connection's {@code testDataSetupSqls} / {@code testDataSetupCsv}
 * when it ESTABLISHES the connection, not before every query. A program that already placed exactly these sources,
 * and has run no WRITING statement since, is in the established state; a write in between re-seeds. THE KEY IS THE
 * SEED'S SOURCES, never its rendered text (2026-09-16: keying by the text meant regenerating it before EVERY
 * statement only to find the session already seeded; the DuckDB shared lane went 20.7 s to 50 s at the DDL leg): the
 * from()s' inline setup values, and each runtime BY NAME. The key is one program's ({@code TestKinds}' established
 * set, {@code BodyClass}' own), and a program is planned over one model, where a name is one definition; so the
 * definitions themselves are not in it (until 2026-11-29 each statement's key held its runtimes' whole definitions
 * and their connections', built and hashed for every statement of every body: 3% of the corpus's planning). Across
 * programs nothing is keyed here: a plan names its loads by their content, and the runner skips one its session
 * holds clean.
 */
public final class Seeds {

    private Seeds() {
    }

    /** WHAT A SEED IS MADE OF, within one program: each from()'s inline setups and the runtime it names; the
     *  program's runtime. A runtime is its name (the class comment: one program, one model). */
    public record Sources(List<From> froms, @Nullable String runtimeFqn) {
        public record From(List<String> sqlSetups,
                List<ExecutionContext.CsvSetup> csvSetups,
                @Nullable String runtimeFqn) {
        }

        /** Whether nothing names test data: no from(), no runtime. */
        public boolean namesNothing() {
            return froms.isEmpty() && runtimeFqn == null;
        }
    }

    /** {@code statement}'s seed sources, {@code runtime} the program's. */
    public static Sources sources(TypedSpec statement, @Nullable String runtime) {
        List<TypedFrom> froms =
                ExecutionContext.froms(statement);
        List<Sources.From> fromSources = new ArrayList<>(froms.size());
        for (TypedFrom fr : froms) {
            fromSources.add(new Sources.From(fr.sqlSetups(), fr.csvSetups(),
                    fr.context().runtime().map(r -> r.fullPath()).orElse(null)));
        }
        return new Sources(fromSources, runtime);
    }

    /**
     * A SEED FORM mapped over an effect (the test-is-the-product plan's M10c item 7c; M9's T9 kind): the source of
     * {@code map} is {@code setUpDataSQLs(...)} or {@code setUpDataSQLsV2(...)}, its data argument folds to a String
     * over {@code lets} ({@link Literals#fold}: literals joined by {@code +} and {@code joinStrings}), its store argument
     * is read as a reference's name or as none -- exactly as the walk reads it ({@code SeedSqlForms}); null where the
     * data does not fold (the walk evaluates it as a statement there; the program road refuses by name). One reader
     * for both roads: the texts are {@link CsvSeed#sqls} on the program's dialect.
     */
    public static @Nullable SeedForm seedForm(TypedMap map, List<TypedSpec> lets) {
        // the source as spelled or through the let that binds it ($sqls, the unfolded helper's): the walk sees the
        // call once its lets are dissolved; the class rule and the test door read the body before that
        return seedFormCall(com.legend.compiler.spec.typed.Lets.bound(map.source(), lets), lets);
    }

    /** {@link #seedForm(TypedMap, List)} for the form's call itself ({@code let sqls = csv->setUpDataSQLs(db)}: a value
     *  let whose texts are planning-time constants), or null where {@code value} is not one or its data does not fold. */
    public static @Nullable SeedForm seedFormCall(TypedSpec value, List<TypedSpec> lets) {
        if (!(value instanceof TypedNativeCall sg) || sg.args().size() < 2
                || !(PlatformTypes.SET_UP_DATA_SQLS.equals(sg.callee().qualifiedName())
                        || PlatformTypes.SET_UP_DATA_SQLS_V2.equals(sg.callee().qualifiedName()))) {
            return null;
        }
        if (!(Literals.joined(sg.args().get(0), lets) instanceof String csv)) {
            return null;
        }
        // the store as spelled or through the let that binds it: the walk reads the call once its lets are dissolved
        // (a reference), the class rule and the test door before that (a variable) -- one reading
        String dbFqn = com.legend.compiler.spec.typed.Lets.bound(sg.args().get(1), lets) instanceof TypedPackageableRef pr
                ? pr.fullPath() : null;
        return new SeedForm(csv, dbFqn);
    }

    /** A seed form's folded data and its store's name (none where the store is a variable: the walk's reading). */
    public record SeedForm(String csv, @Nullable String dbFqn) {
        /** The statements the form spells, in the program's dialect. */
        public List<String> texts(ModelContext ctx, SqlDialect dialect) {
            return CsvSeed.sqls(csv, dbFqn, ctx, dialect);
        }
    }

    /**
     * A DDL TEXT COLLECTION mapped over an effect ({@code [dropSchemaStatement('s'), createTableStatement(db, 's', 't'),
     * ...]->map(s | executeInDb($s, $connection))}: the aggregation-aware package's setUp, the corpus burn-down of
     * 2026-11-06): the map's source, as spelled or through the let that binds it, a literal collection whose every
     * element is a text at planning -- a toDDL string generator over literal arguments (the tests' harness's step after
     * inlining spells it from the compiled store, {@code EnginePlans.ddlText}: build-time model text, a typed constant) or
     * a String literal folded
     * over {@code lets}. Its elements, or null where it is not one.
     */
    public static @Nullable List<TypedSpec> ddlTextSource(TypedMap map, List<TypedSpec> lets) {
        if (!(com.legend.compiler.spec.typed.Lets.bound(map.source(), lets)
                instanceof com.legend.compiler.spec.typed.TypedCollection coll) || coll.elements().isEmpty()) {
            return null;
        }
        for (TypedSpec e : coll.elements()) {
            if (e instanceof TypedNativeCall call && NativeFn.DdlStatement.of(call.callee().id()).isPresent()) {
                // the generator's arguments as it reads them: the store a reference, every other a String literal
                for (TypedSpec a : call.args()) {
                    if (!(a instanceof TypedPackageableRef) && !(a instanceof com.legend.compiler.spec.typed.TypedCString)) {
                        return null;
                    }
                }
            } else if (!(Literals.joined(e, lets) instanceof String)) {
                return null;
            }
        }
        return coll.elements();
    }

    /** {@link #ddlTextSource}'s {@code count} elements as the statement's own preparation answered them, in order:
     *  the source of the prepared map (a generator's text the step after inlining the run's door installed answered at
     *  the planner's one point -- the tests' harness's, legend-engine's spelling from the compiled store; the product's
     *  refuses by name -- or a literal folded), read off {@code prepared}, never asked of the step again (the one-seam
     *  program's build 2, 2026-12-04: until then a second call into the step, here, in an environment of its own). */
    public static List<String> ddlTexts(com.legend.planner.Prepared prepared, int count) {
        if (!(prepared instanceof com.legend.planner.Prepared.EffectfulMap pm)
                || !(pm.map().source() instanceof com.legend.compiler.spec.typed.TypedCollection coll)
                || coll.elements().size() != count) {
            throw new com.legend.error.NotImplementedException("a DDL text collection mapped over an effect whose"
                    + " statement prepared"
                    + " as " + prepared.getClass().getSimpleName() + ", its map's source not the " + count + " texts"
                    + " written: the texts are read off the statement as the planner prepared it");
        }
        List<String> texts = new ArrayList<>(count);
        for (TypedSpec e : coll.elements()) {
            if (!(Literals.joined(e, List.of()) instanceof String text)) {
                throw com.legend.planner.StepAfterInlining.refusal();
            }
            texts.add(text);
        }
        return texts;
    }

    /** Whether {@code map}'s lambda is ONE db-effect statement the test door writes, over its one parameter ({@code sql |
     *  executeInDb($sql, $connection)}): the shape the seed-form map runs (item 7c), by the rule a literal effect
     *  statement is admitted by ({@code BodyClass.literalEffect}, the audit's B): not {@code loadCsvToDbTable} (its CSV a
     *  test resource), every String argument the parameter itself or a literal folded over {@code lets}, and the
     *  parameter read nowhere else (the binder, {@code UserCallInliner.bindStringParam}, replaces it at an argument's
     *  root alone). */
    public static boolean oneEffectMapper(TypedMap map, List<TypedSpec> lets) {
        if (map.mapper().parameters().size() != 1 || map.mapper().body().size() != 1
                || !(map.mapper().body().get(0) instanceof TypedNativeCall c)
                || !NativeFn.Effect.isDbEffect(c.callee().id())
                || NativeFn.Effect.of(c.callee().id()).orElse(null) == NativeFn.Effect.LOAD_CSV_TO_DB_TABLE) {
            return false;
        }
        String param = map.mapper().parameters().get(0);
        List<TypedSpec> stringArgs = EffectPlanner.stringArgs(c);
        for (TypedSpec arg : stringArgs) {
            boolean theParameter = arg instanceof com.legend.compiler.spec.typed.TypedVariable v && param.equals(v.name());
            if (!theParameter && !(Literals.joined(arg, lets) instanceof String)) {
                return false;
            }
        }
        for (TypedSpec arg : c.args()) {
            if (!stringArgs.contains(arg) && com.legend.compiler.spec.UserCallInliner.referencesVar(arg, param)) {
                return false;
            }
        }
        return true;
    }
}
