// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.database;

import com.legend.model.ConnectionDefinition.DatabaseType;
import com.legend.sql.dialect.SqlDialect;

/**
 * THE PLAN STYLE (renamed from SqlSpelling 2026-11-12, the orchestrator's ruling: it will carry the lowering strategies
 * too, D's lowering hook). The spelling hook (phase D's D1.0, docs/data-delivery-homework/D_BRIEF_2026_11_10.md §0;
 * the design approved by the orchestrator 2026-11-12): where a plan's statements take their dialect from, handed to the planner by its door. The
 * product's doors write {@link #PRODUCT} -- the product's own dialects, lite's own spellings -- with no null,
 * no mode and no default branch anywhere below them. The compatibility edge ({@code com.legend.edge}) is the one other
 * supplier: its dialects subclass the product's and override only the arms that spell legend-pure's or legend-engine's
 * text, so the same typed plan is spelled upstream's way for PCT, the corpus and pure/v1 (G5: the edge depends on the
 * product, never the reverse). A memo of anything a dialect wrote keys on the dialect it was written in (the plan
 * caches' rule, the orchestrator's addition 1).
 */
public interface PlanStyle {

    /** The dialect a statement on {@code type} is written in; a database with none refused by name, as
     *  {@link Databases#dialect} refuses it. */
    SqlDialect dialect(DatabaseType type);

    /** An object reference's connection segment, CONNECTION DATA beside {@link #dialect}'s (census C12d, the
     *  one-edition program's L7; the user's ruling of 2026-12-03, plan of record item 35, "Connection - okay"): the
     *  connection a reference names, as the door hands it. The product's names none, the empty text (register S362);
     *  legend-engine's door its test connection as its tests declare it, printed as legend-engine's connection JSON
     *  ({@code edge.PureText}). The lowering writes it as it is given and decides nothing from it. (A two-form kind's
     *  form until then, {@code LoweringForms#objectReferenceConnection}.) */
    String objectReferenceConnection();

    // (traceCell, an execution's trace text in a TDS cell: gone 2026-12-03, C05 of the one-edition program -- an
    // activity's comment read in legend-engine's edition is its words joined around the id by the type-checker,
    // compiler.spec.edition.TraceComments)

    // (plainRaises, B7's set of the raises a plan writes plain: gone 2026-11-17, the audit's K5 -- the two-form kind
    // lowering.LoweringForms, asked by twoForm: the product's writes every check, the edge's pure/v1 form legend-engine's
    // census class A plain, docs/records/pure-v1-engine-census-2026-11-17.md)


    /** A TWO-FORM HOOK's form (the orchestrator's ruling of 2026-11-17, census B9; F's design): a value with a
     *  PRODUCT form, lite's one canonical form ({@code productForm}, the caller's, passed explicitly every time: no
     *  default), and an upstream form only the compatibility edge holds. The product's style answers
     *  {@code productForm}; the edge's answers its own implementation of {@code kind}. The kinds are a CLOSED list,
     *  declared beside the test planner ({@code edge.PlanStyleFacets.TWO_FORMS}: this layer cannot name them); a
     *  kind outside it is refused by name by the edge, and {@code HookRulingTest} pins the list as an exact set. */
    <F> F twoForm(Class<F> kind, F productForm);

    // (graphKeyDate and graphKeyString, a graph fetch's key arguments in the style's text (phase D's D1.2, register
    // S312): deleted 2026-12-03, census C06 of the one-edition program -- a key with arguments is the property call as
    // Pure writes it on every door, resolver.GraphEmission#callKey, and legend-engine's door re-spells it, edge.Presenter#engineKeys)

    // (errorWords, an error's message in the style's words where a test plans it as data: deleted 2026-11-20
    // with stage B's B1 -- a planned failure carries lite's message and its kinded part as data, and every audience
    // words it after the run)

    // (siteWords, the words of a statement's raise sites offered at planning to the edge's recorder: deleted 2026-11-20
    // with stage B's B1 -- a site's record carries its operands, and every audience words it after the run)

    /** A TEST-PLANNING FACET of the style (W9's judge half, the orchestrator's ruling of 2026-11-16): the one hook's
     *  typed accessor for the parts of a test's planning that are upstream's -- an engine-text assert's arm. The kinds
     *  are a CLOSED list, declared beside the test planner ({@code edge.PlanStyleFacets.KINDS}: this layer cannot
     *  name them); a style answers exactly those, and a kind outside the list fails BY NAME at the call, never null and
     *  never a default. The product answers none: each is the compatibility edge's, refused by name. */
    <F> F facet(Class<F> kind);

    // (answers(Class), whether the style answered a facet only some styles answered -- the SQL-text assert's arm, the one
    // kind asked: deleted 2026-12-02, the one-edition program's L8 (census C09): the arm is the tests' harness's,
    // installed in a run's options by the door definition that runs it (testplan.PlanningOptions#sqlTextArm), never a
    // question to the style)

    // (facet(kind, refusal), a facet asked with its call's refusal, the product's style throwing it: deleted 2026-12-02,
    // the one-edition program's L4, census C08 -- its one kind, lowering.PureOnlyTexts, went: the texts only legend-pure
    // writes are written on every door and refused in lite's edition by the type-checker)

    /** THE PRODUCT'S STYLE (phase D's D1.0): each declared type's statements written in the product's own dialect
     *  ({@link Databases#dialect}), and none of legend-engine's text; the compatibility edge hands its own (G5). */
    PlanStyle PRODUCT = new PlanStyle() {
        @Override
        public SqlDialect dialect(DatabaseType type) {
            return Databases.dialect(type);
        }

        /** No connection: the product's reference names none (register S362). */
        @Override
        public String objectReferenceConnection() {
            return "";
        }

        @Override
        public <F> F facet(Class<F> kind) {
            throw new com.legend.error.NotImplementedException("the test-planning facet " + kind.getName()
                    + ": upstream's forms are the compatibility edge's (com.legend.edge), never the product's");
        }





        /** The product's form, the caller's own: lite's canonical form, no upstream knowledge. */
        @Override
        public <F> F twoForm(Class<F> kind, F productForm) {
            return kind.cast(java.util.Objects.requireNonNull(productForm, "a two-form hook's product form"));
        }

    };

    // (dateTimeText, the product's text of a key's date: deleted 2026-12-03, census C06 -- a key's date is written as
    // Pure writes it, at its written precision)

}
