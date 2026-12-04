// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.legend.Compiler;
import com.legend.TypedQuery;
import com.legend.builtin.NativeFn;
import com.legend.compiler.element.ModelContext;
import com.legend.compiler.spec.edition.Edition;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedCollection;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.error.NotImplementedException;
import com.legend.model.ImportScope;
import com.legend.protocol.spec.AppliedFunction;
import com.legend.testbackend.StorelessRuntime;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * LEGEND-ENGINE'S DEPRECATED {@code toDDL} TEXTS AT A COMPATIBILITY DOOR'S INPUT ({@link UpstreamDdlTexts}; build 3 of
 * the one-edition program's commit Z, 2026-12-04, unit-tested by its audit's fix F7, the same day): what the door
 * rewrites, what it refuses by name, and what reaches the planner, which refuses it after inlining by the one sentence
 * (register S427). The bodies are typed as legend-engine's door types them, in its edition, whose tests call the
 * generators.
 */
class UpstreamDdlTextsTest {

    private static final String CREATE = "meta::relational::functions::toDDL::createTableStatement";
    private static final String DROP = "meta::relational::functions::toDDL::dropTableStatement";

    private static final String MODEL = """
            ###Pure
            function x::setUp():String[*]
            {
               'the set-up begins';
               [meta::relational::functions::toDDL::dropTableStatement(x::DB, 'T'),
                meta::relational::functions::toDDL::createTableStatement(x::DB, 'T')];
            }
            function x::ddl(t:String[1]):String[1]
            {
               meta::relational::functions::toDDL::createTableStatement(x::DB, $t)
            }
            ###Relational
            Database x::DB ( Table T (ID INTEGER PRIMARY KEY, NAME VARCHAR(32)) )
            """;

    private static ModelContext ctx() {
        return Compiler.compileModel(StorelessRuntime.with(MODEL, com.legend.database.Databases.PLATFORM));
    }

    /** {@code body} typed as legend-engine's door types it. */
    private static TypedQuery typed(ModelContext ctx, String body) {
        return Compiler.query(ctx, body).inEdition(Edition.ENGINE);
    }

    /** The sentence the door refuses a generator by when its arguments are not written where it stands. */
    private static String unreadable(String fqn) {
        return fqn + ": legend-engine's deprecated toDDL text is written at the compatibility door from the store where"
                + " its arguments (database, ['schema',] 'table') are written literally; these are computed";
    }

    private static TypedSpec last(TypedQuery q) {
        List<TypedSpec> body = q.body();
        return body.get(body.size() - 1);
    }

    /** A call whose arguments are written literally: replaced by its text, a String literal, the store's own table. */
    @Test
    void aReadableCallIsReplacedByItsText() {
        ModelContext ctx = ctx();
        TypedQuery answered = UpstreamDdlTexts.answered(typed(ctx, "|" + CREATE + "(x::DB, 'T')"));
        TypedCString text = assertInstanceOf(TypedCString.class, last(answered));
        assertTrue(text.value().toUpperCase(java.util.Locale.ROOT).startsWith("CREATE TABLE")
                && text.value().contains("ID") && text.value().contains("NAME"), text.value());
        // a body with no generator is handed back as it came
        TypedQuery none = typed(ctx, "|'x'");
        assertSame(none, UpstreamDdlTexts.answered(none));
    }

    /** A call whose arguments are computed: refused by name at the door, where it stands. */
    @Test
    void aCallWithComputedArgumentsIsRefusedByNameAtTheDoor() {
        ModelContext ctx = ctx();
        NotImplementedException e = assertThrows(NotImplementedException.class,
                () -> UpstreamDdlTexts.answered(typed(ctx, "|" + CREATE + "(x::DB, 't'->toUpper())")));
        assertEquals(unreadable(CREATE), e.getMessage());
    }

    /** A call whose arguments come through a let: the door reads the arguments where they are written, so a let's
     *  name is a computed argument, refused by name at the door. */
    @Test
    void aCallWhoseArgumentsComeThroughALetIsRefusedByNameAtTheDoor() {
        ModelContext ctx = ctx();
        NotImplementedException e = assertThrows(NotImplementedException.class,
                () -> UpstreamDdlTexts.answered(typed(ctx, "{| let t = 'T'; " + CREATE + "(x::DB, $t);}")));
        assertEquals(unreadable(CREATE), e.getMessage());
    }

    /** A call in a set-up: the runner hands a set-up to the door as its call resolved, which splices a program's
     *  statements in its place (compiler.StatementInline: a body of more than one statement), so the door reads the
     *  set-up's own statements and writes each generator's text there. */
    @Test
    void aCallInASetUpIsReplacedByItsText() {
        ModelContext ctx = ctx();
        // as the Pure test runner derives a set-up (test.PureTestRunner.deriveSetup) and admits it (runSetup)
        TypedQuery setUp = Compiler.queryResolved(ctx, Compiler.resolveQuery(
                List.of(new AppliedFunction("x::setUp", List.of())), new ImportScope(List.of()), ctx))
                .inEdition(Edition.ENGINE);
        TypedCollection texts = assertInstanceOf(TypedCollection.class, last(UpstreamDdlTexts.answered(setUp)));
        assertEquals(2, texts.elements().size(), texts.toString());
        for (TypedSpec e : texts.elements()) {
            assertInstanceOf(TypedCString.class, e, DROP + " and " + CREATE + " written as their texts");
        }
    }

    /** A call inside a value helper: the door does not open a helper (a call to a function whose body is one
     *  expression stays a call), so the call reaches the planner, which refuses it after inlining, by the one sentence
     *  (planner.StepAfterInlining.checked, register S427). */
    @Test
    void aCallInsideAHelperIsRefusedAfterInliningByTheOneSentence() {
        ModelContext ctx = ctx();
        TypedQuery answered = UpstreamDdlTexts.answered(typed(ctx, "|x::ddl('T')"));
        assertInstanceOf(TypedUserCall.class, last(answered), "the door leaves a helper's call whole");
        NotImplementedException e = assertThrows(NotImplementedException.class,
                () -> com.legend.testdoor.TestExecution.planBody(answered, StorelessRuntime.RUNTIME,
                        com.legend.testdoor.ExecuteOptions.NONE));
        assertSame(NotImplementedException.class, e.getClass(), e.toString());
        assertEquals(NativeFn.NOT_A_USERS_TO_CALL, e.getMessage());
    }
}
