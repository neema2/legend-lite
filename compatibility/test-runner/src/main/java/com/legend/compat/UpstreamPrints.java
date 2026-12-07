// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.edge.PrintTail;
import com.legend.edge.PrintedRelations;
import com.legend.edge.PureRelationTextWriter;

import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedSpec;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * THE PRINT RULE AT A TEST BODY'S DOOR (AGENTS.md, "the print rule"; the user, 2026-11-28: "we strip toString and
 * toCSV off the end of everything and then plan exactly like lite would plan nothing different and then get typed
 * results back to the host java judge that would then print all the presentation stuff in java"). Upstream's test
 * bodies compare a text upstream printed -- {@code $rel->toString()}, legend-engine's
 * {@code meta::relational::tests::csv::toCSV(...)}, a TDS's {@code csv}, a Float's {@code toString()}, each followed by
 * string functions of the closed list ({@link PrintTail}) -- with a golden. Lite's product prints its own text, so a
 * compatibility harness passes a typed body through {@link #marked} before it is planned:
 *
 * <ul>
 *   <li><b>the print is taken off.</b> Where a print is an assert's own argument, where it stands or through the
 *       {@code let} it is bound to, the argument becomes the door's print of its OPERAND ({@code TypedPrinted}, which
 *       holds the edge's typed record of which print it was and which string functions followed,
 *       {@link PrintedSides.Print}), typed as what it stands for: a text, its lines, or the Integer or Boolean the
 *       tail's last step answers. The operand reads the body's own lets; one
 *       reached through a let is bound to a let of its own placed before the print's let ({@code operandAt});
 *       nothing is inlined or run;</li>
 *   <li><b>the rest is lite's.</b> The test planner plans the operand as it plans any side
 *       ({@code testplan.JudgePlans.plannedSide}); where the run shapes the sides for the host judge it hands the
 *       side's typed rows to the edge, which prints them ({@code testexec.EdgeHearing#printed}, one member, its
 *       answer a typed {@code testexecutionplan.PrintedAnswer} checked against the answer the plan states;
 *       {@link PrintedSides}; four {@code printed...} members, one per answer, until the one-seam program's build C,
 *       2026-12-04); the host judge then judges the assert it was given.</li>
 * </ul>
 *
 * <p>A LITERAL's print ({@code 134.21e6->toString()}) is written here: a fact of the program, nothing fetched.
 *
 * <p>An executed serialize's values ({@code execute(...).values} of a query whose last statement is a serialize, where
 * it stands or through the lets it is bound to) are a print with no call to take off (the executeValues spike,
 * 2026-12-02): legend-engine's JsonBuilder writes exactly one object bare where lite writes its array, a format. The
 * argument is planned as the test wrote it and the edge spells its text ({@link PrintedSides#oneBare}); read in the
 * middle of a computation the values stay lite's array (the print rule's item 5).
 *
 * <p>A printed table whose row order the program does not define (a store read with no sort, past a grouping, a join,
 * a union) arrives in the database's order. Where an {@code assertEquals} compares it with a golden written as
 * literals, the assert becomes {@code assertSameElements} of the golden's lines and the side's lines (B3 step 4's
 * printed tables: upstream compared such a text's lines as a multiset, register S131), its message kept where it
 * carries one. Under any other assert it is printed as any side is, its rows in the order the side's own statement
 * returns them (until 2026-11-29 it was left as written, lite's text of the same rows: a leftover of the read before
 * the body, whose second reading could arrive in another order than the body's own; one statement has one order).
 *
 * <p>An {@code assert} of an equality with a print on one side ({@code assert($t->toString() == '...')}) is the
 * {@code assertEquals} it means, and is marked as one ({@link #comparisonItMeans}).
 *
 * <p>Left as written, lite's own text (the print rule's one recorded difference): a print inside a lambda (its own
 * scope, and it may never run), and a print in the MIDDLE of a computation -- passed to a function the test calls,
 * under a function outside the closed list, joined to a computed text.
 *
 * <p>Until 2026-11-28 a printed side was READ BEFORE THE BODY: a second program computed the table, Java printed it and
 * the text was pasted back as a literal (B3 step 2b). That ran each printed table twice and needed guards for every way
 * the second reading could differ from the body's own (a body that writes, a clock, a draw, a pick from unordered
 * rows). It is deleted: nothing is run in order to print.
 */
public final class UpstreamPrints {

    private UpstreamPrints() {
    }

    /** The prefix of the names an assert's arguments are written under while the door rebuilds it (its expected and
     *  actual sides, its message's parts), each put back in place as its typed node ({@code withSides}). */
    private static final String OPERAND = "printedRows";

    /** {@code e} read as a print the edge writes ({@link PrintedRelations#side(TypedSpec, boolean, List)}: a
     *  relation's, or with {@code values} a value's). */
    private static PrintedRelations.@com.legend.base.Nullable Side side(TypedSpec e, boolean values,
            List<TypedSpec> lets) {
        return PrintedRelations.side(e, values, lets);
    }

    /** Whether {@code n} is an assert: a call whose arguments are sides a judge compares. */
    private static boolean isAssert(TypedSpec n) {
        return n instanceof TypedNativeCall && com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(n)).isPresent();
    }

    /** A literal's print as the literal put in its place: the text, or the Integer or Boolean its tail's last step
     *  answers ({@link PrintTail#answers}). */
    private static TypedSpec literal(Object answer, com.legend.compiler.element.type.ExprType info) {
        return switch (answer) {
            case String s -> new TypedCString(s, info);
            case Long l -> new com.legend.compiler.spec.typed.TypedCInteger(l, info);
            case Boolean b -> new com.legend.compiler.spec.typed.TypedCBoolean(b, info);
            // a final split's pieces (the audit of 2026-11-30, finding 2: 1.5->toString()->split('.') raised here)
            case List<?> pieces -> {
                List<TypedSpec> texts = new ArrayList<>(pieces.size());
                com.legend.compiler.element.type.ExprType one = com.legend.compiler.element.type.ExprType.one(
                        com.legend.compiler.element.type.Type.Primitive.STRING);
                for (Object piece : pieces) {
                    texts.add(new TypedCString((String) piece, one));
                }
                yield new com.legend.compiler.spec.typed.TypedCollection(texts, info);
            }
            default -> throw new IllegalStateException("a printed side answers a String, a list of them, an Integer or a"
                    + " Boolean, not " + answer.getClass().getSimpleName());
        };
    }

    /** The body as it is rebuilt: the statements so far, the lets among them in order, and each let's place. */
    private static final class Rebuilt {
        final List<TypedSpec> out = new ArrayList<>();
        final List<TypedSpec> lets = new ArrayList<>();
        final List<Integer> letAt = new ArrayList<>();
        final Set<String> names = new java.util.HashSet<>();
        /** The lets on the chains of the walks over legend-engine's result JSON the door took off (by identity). */
        final Set<TypedSpec> takenOff = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        boolean changed;
        int fresh;

        void add(TypedSpec statement) {
            out.add(statement);
            if (statement instanceof TypedLet) {
                lets.add(statement);
                letAt.add(out.size() - 1);
            }
        }
    }

    /** {@code typed} with each print that is an assert's own argument taken off (above); the query itself where
     *  there is none. */
    public static com.legend.TypedQuery marked(com.legend.TypedQuery typed) {
        List<TypedSpec> body = throughHelpers(typed);
        if (!anyPrinted(body)) {
            return typed;
        }
        Rebuilt b = new Rebuilt();
        for (TypedSpec statement : body) {
            if (statement instanceof TypedLet let) {
                b.names.add(let.name());
            }
        }
        for (TypedSpec statement : body) {
            TypedSpec r = markedStatement(statement, typed, b);
            b.changed |= r != statement;
            b.add(r);
        }
        if (!b.changed) {
            return typed;
        }
        return typed.withBody(withoutUnreadResults(b.out, b.takenOff));
    }

    /**
     * THE DOOR READS THROUGH A TEST'S HELPERS (the edition program's step 8, part B's B8, 2026-11-30; the user that day:
     * "put JSON and helper reach first in B"). A statement that calls a function of the test's own -- at its root, or
     * as a {@code let}'s value -- is read in its inlined form, by the product's own inliner
     * ({@code compiler.spec.UserCallInliner}, phase G&frac12;, which every path runs), where that form holds a print
     * this door marks: an assert whose side it marks, or a let's value that is itself a print. Never by a helper's
     * name. Only statements that can hold one are inlined to look: a root call that answers a Boolean (an assert's
     * answer), a let's value that answers a String, an Integer or a Boolean (a print's); and of those, only the ones
     * that hold a print in the form the planner reads ({@link #holdsAPrintAsPlanned}). The planner inlines each
     * statement again: a form with no user call is its own inlined form.
     */
    private static List<TypedSpec> throughHelpers(com.legend.TypedQuery typed) {
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>(body.size());
        boolean changed = false;
        for (int i = 0; i < body.size(); i++) {
            TypedSpec statement = body.get(i);
            TypedSpec value = statement instanceof TypedLet let ? let.value() : statement;
            if (value instanceof com.legend.compiler.spec.typed.TypedUserCall && mayHoldAPrint(statement)
                    && holdsAPrintAsPlanned(statement, out, i, typed)) {
                // inlined as the statement it is: its own evaluations under its place's mark, so two calls that build
                // an object build two (UserCallInliner.inlineBody's statement; the independent audit of B8a). A helper
                // the inliner refuses as written -- a body lite's type-checker refuses in an arm the planner's own
                // reading never reaches, a recursion -- is not read through: the statement stays as written, planned as
                // before (the round of B8 on DuckDB, 2026-11-30: toPostgresModel's testConvertSubqueryPredicates, whose
                // assertConversion reaches convertSemiStructuredArrayFlatten). The catch takes both exception classes
                // whole, whatever the refusal's words. Census F11's half that stays (2026-12-07, the audit of
                // e9ab062c): read alone, the statement's arguments are free and every arm is inlined, so a refusal here
                // can name a function the body never reaches; refusing it would refuse a body the planner plans. Its
                // print is then not taken off, lite's own text: the honest fix inlines here in the planner's form, its
                // lets bound, without leaving those lets unread (an unread let becomes a statement of its own) --
                // docs/records/build-g1-fallbacks-2026-12-07
                TypedSpec inlined;
                try {
                    inlined = new com.legend.compiler.spec.UserCallInliner(typed.specs())
                            .inlineBody(List.of(value), i).get(0);
                } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException refused) {
                    out.add(statement);
                    continue;
                }
                TypedSpec read = statement instanceof TypedLet let ? new TypedLet(let.name(), inlined, let.info())
                        : inlined;
                if (marksAPrint(read, out, typed)) {
                    out.add(read);
                    changed = true;
                    continue;
                }
            }
            out.add(statement);
        }
        return changed ? out : body;
    }

    /**
     * Whether {@code statement}, the body's statement at {@code at} after the statements {@code before}, holds a print
     * this door marks in the form the planner reads it: inlined after the lets it reads (the planner inlines each
     * statement after the lets before it), so a helper that dispatches on its argument takes the one arm that
     * argument selects. Read on its own (below), the same statement's arguments are free, and every arm the
     * argument's declared type admits is inlined: the corpus's {@code toPostgresModel::tests::assertConversion}, whose
     * converter dispatches on the element it is handed, took about 1.3 s a statement that way where the planner takes
     * about 30 ms, and the corpus spent about 50 s of its run there (2026-12-01, measured; no such statement holds a
     * print). Only where this says yes is the statement read on its own and marked as before. Where its inlining is
     * refused, the answer is "no print", and that is no fallback (census F11, the audit of 9469f085, 2026-12-07): where
     * the body is planned, the planner inlines the helper itself and refuses it by name
     * ({@code UpstreamPrintsTest#aHelperTheInlinerRefusesIsRefusedByThePlanner}); where it is not -- a later door
     * rewrites the statement (the corpus's SQL-text door, {@code SqlTextAtTheDoor}), or the planner's splice hook takes
     * the call off -- a refusal here would name a function the plan never runs. (The door's inliner is a plain one;
     * the planner's carries the splice hook and the stamp.)
     */
    private static boolean holdsAPrintAsPlanned(TypedSpec statement, List<TypedSpec> before, int at,
            com.legend.TypedQuery typed) {
        List<TypedSpec> program = new ArrayList<>(letsRead(statement, before));
        program.add(statement instanceof TypedLet let ? let.value() : statement);
        TypedSpec inlined;
        try {
            inlined = new com.legend.compiler.spec.UserCallInliner(typed.specs()).inlineBody(program, at).get(0);
        } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException refused) {
            // no print: the planner refuses the same helper by name where it plans the body (above)
            return false;
        }
        return marksAPrint(statement instanceof TypedLet let ? new TypedLet(let.name(), inlined, let.info()) : inlined,
                before, typed);
    }

    /** The lets among {@code before} that {@code statement} reads, directly or through another of them, in their
     *  order: for each name, the last let before the statement that binds it. */
    private static List<TypedSpec> letsRead(TypedSpec statement, List<TypedSpec> before) {
        Set<String> wanted = new java.util.HashSet<>(com.legend.compiler.spec.typed.FreeVars.of(
                statement instanceof TypedLet let ? let.value() : statement));
        List<TypedSpec> read = new ArrayList<>();
        for (int j = before.size() - 1; j >= 0 && !wanted.isEmpty(); j--) {
            if (before.get(j) instanceof TypedLet let && wanted.remove(let.name())) {
                read.add(let);
                wanted.addAll(com.legend.compiler.spec.typed.FreeVars.of(let.value()));
            }
        }
        java.util.Collections.reverse(read);
        return read;
    }

    /** Whether {@code statement}, a call of the test's own, answers what a statement holding a print the door marks
     *  answers: at the root an assert's Boolean, as a let's value a print's String, Integer or Boolean. */
    private static boolean mayHoldAPrint(TypedSpec statement) {
        com.legend.compiler.element.type.Type t = (statement instanceof TypedLet let ? let.value() : statement)
                .info().type();
        return t == com.legend.compiler.element.type.Type.Primitive.BOOLEAN
                || statement instanceof TypedLet && (t == com.legend.compiler.element.type.Type.Primitive.STRING
                        || t == com.legend.compiler.element.type.Type.Primitive.INTEGER);
    }

    /** Whether {@code read}, after the statements {@code before}, holds a print this door marks: an assert it would
     *  rebuild, or a let's value that is a print. Read on a copy: nothing of {@code before} changes. */
    private static boolean marksAPrint(TypedSpec read, List<TypedSpec> before, com.legend.TypedQuery typed) {
        Rebuilt trial = new Rebuilt();
        for (TypedSpec statement : before) {
            if (statement instanceof TypedLet let) {
                trial.names.add(let.name());
            }
            trial.add(statement);
        }
        if (read instanceof TypedLet let) {
            return side(let.value(), true, trial.lets) != null;
        }
        return markedStatement(read, typed, trial) != read;
    }

    /** {@code body} without each let of {@code takenOff} -- the lets a walk over legend-engine's result JSON the door
     *  took off passed through ({@link PrintedRelations#spineLets}: the result text and the steps over it) -- that
     *  nothing after it reads: nothing could plan the text itself once its walk is a print. Only those lets, by
     *  identity (the independent audit of B8a, 2026-11-30: an unread let of the result elsewhere in the body is the
     *  planner's to refuse by name, never the door's to drop). The last statement is the body's answer and stays. */
    private static List<TypedSpec> withoutUnreadResults(List<TypedSpec> body, Set<TypedSpec> takenOff) {
        if (takenOff.isEmpty()) {
            return body;
        }
        List<TypedSpec> kept = new ArrayList<>(body.size());
        Set<String> live = new java.util.HashSet<>();
        for (int i = body.size() - 1; i >= 0; i--) {
            TypedSpec statement = body.get(i);
            if (i < body.size() - 1 && statement instanceof TypedLet let && takenOff.contains(let)
                    && !live.contains(let.name())) {
                continue;
            }
            if (statement instanceof TypedLet let) {
                live.remove(let.name());
            }
            live.addAll(com.legend.compiler.spec.typed.FreeVars.of(statement));
            kept.add(statement);
        }
        java.util.Collections.reverse(kept);
        return kept;
    }

    /** Whether any statement of {@code body} holds a print (a value's counted wherever it stands: the walk that
     *  follows marks only the ones at an assert's argument). A side is read through the body's lets, as the walk reads
     *  it. */
    static boolean anyPrinted(List<TypedSpec> body) {
        List<TypedSpec> lets = body.stream().filter(TypedLet.class::isInstance).toList();
        java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>(body);
        while (!work.isEmpty()) {
            TypedSpec n = work.pop();
            if (side(n, true, lets) != null) {
                return true;
            }
            work.addAll(n.children());
        }
        return false;
    }

    /** The sides of an assert of {@code verdict}: its first arguments, the ones a judge compares. What follows is the
     *  caller's message and its values, read only where the assert fails and never printed here. */
    private static int sidesOf(com.legend.builtin.NativeFn.Verdict verdict) {
        return switch (verdict) {
            // no assert: its relation is printed by the product's own rule
            case TO_CSV -> 0;
            case ASSERT, ASSERT_FALSE, ASSERT_EMPTY, ASSERT_NOT_EMPTY -> 1;
            case ASSERT_EQUALS, ASSERT_NOT_EQUALS, ASSERT_SAME_ELEMENTS, ASSERT_SIZE, ASSERT_JSON_STRINGS_EQUAL,
                    ASSERT_CONTAINS, ASSERT_EQ, ASSERT_EQ_WITHIN_TOLERANCE, ASSERT_INSTANCE_OF, ASSERT_IS,
                    ASSERT_NOT_EQ, ASSERT_IS_NOT, ASSERT_NOT_CONTAINS, ASSERT_NOT_SIZE, ASSERT_TDS_EQUIVALENT -> 2;
        };
    }

    /** One argument of an assert read as a print: the print, the lets in scope WHERE THE PRINT STANDS, and the let it
     *  was reached through (-1 where it stands in the assert itself). */
    private record Reached(PrintedRelations.@com.legend.base.Nullable Side print, List<TypedSpec> scope, int through) {
    }

    /** {@code arg} read as a print, where it stands or through the lets it is bound to. A print reached through a
     *  let is read with the lets BEFORE that let: a name bound again later is another value (the independent audit
     *  of 2026-11-29: read with every let before the assert, a re-bound name gave the print other rows). */
    private static Reached reached(TypedSpec arg, boolean values, List<TypedSpec> lets) {
        TypedSpec cur = arg;
        int from = lets.size() - 1;
        int through = -1;
        while (cur instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            int i = from;
            while (i >= 0 && !((TypedLet) lets.get(i)).name().equals(v.name())) {
                i--;
            }
            if (i < 0) {
                break;
            }
            through = i;
            cur = ((TypedLet) lets.get(i)).value();
            from = i - 1;
        }
        List<TypedSpec> scope = through < 0 ? lets : lets.subList(0, through);
        return new Reached(side(cur, values, scope), scope, through);
    }

    /** The operand of {@code r}'s print as the assert reads it. Where the print stands in the assert, or no name it
     *  reads is bound again between its let and the assert, the operand itself, read in place. Else the operand
     *  bound under a name of its own right before the print's let, where its names mean what they meant, and that
     *  name. */
    private static TypedSpec operandAt(Reached r, Rebuilt b) {
        TypedSpec operand = java.util.Objects.requireNonNull(r.print()).relation();
        if (r.through() < 0) {
            return operand;
        }
        boolean same = true;
        for (String name : com.legend.compiler.spec.typed.FreeVars.of(operand)) {
            same &= lastBinding(name, b.lets, r.through()) == lastBinding(name, b.lets, b.lets.size());
        }
        if (same) {
            return operand;
        }
        String name;
        do {
            name = "printedOperand" + b.fresh++;
        } while (!b.names.add(name));
        TypedLet let = new TypedLet(name, operand, operand.info());
        int at = b.letAt.get(r.through());
        b.out.add(at, let);
        for (int i = r.through(); i < b.letAt.size(); i++) {
            b.letAt.set(i, b.letAt.get(i) + 1);
        }
        b.lets.add(r.through(), let);
        b.letAt.add(r.through(), at);
        b.changed = true;
        return new com.legend.compiler.spec.typed.TypedVariable(name, operand.info());
    }

    /**
     * The QUERY RUN of legend-engine's result JSON taken off ({@link PrintedRelations}: the side's relation is the
     * {@code executeLegendQuery} call), as the assert reads it: the query run as lite runs a query, by its frame --
     * {@code let legendQuery<k> = meta::pure::router::execute(<query>, ^Mapping(name = ''), ^Runtime(), <extensions>)},
     * placed right before the assert, which reads {@code $legendQuery<k>.values}. The query is the string entry's own
     * ({@code ExecuteChainAssembly.prepareLegendQuery}, the one rule: its parameters bound to the call's variables as
     * lets inside the query, each coerced by its declared type as legend-engine's execute entry coerces them), and
     * {@code execute}'s with the empty-mapping sentinel is the frame the string entry was planned by (the same
     * {@code ExecuteChainAssembly.chain}): upstream's own spelling of a query that carries its {@code ->from()}s
     * (testFrom.pure:30). So the query is planned as before, its lets stay inside it, and a test's inline test data is
     * admitted around a frame as the body classes admit it ({@code testplan.BodyClass}). Null -- the side left as
     * written -- where a name the call reads is bound again between where the side stands and the assert.
     */
    private static @com.legend.base.Nullable TypedSpec legendQueryAt(PrintedRelations.Side p, Reached r, Rebuilt b,
            com.legend.TypedQuery typed) {
        TypedNativeCall call = (TypedNativeCall) p.relation();
        for (String name : com.legend.compiler.spec.typed.FreeVars.of(call)) {
            if (lastBinding(name, b.lets, r.scope().size()) != lastBinding(name, b.lets, b.lets.size())) {
                return null;
            }
        }
        if (call.args().size() == 4 && !(com.legend.compiler.spec.typed.Lets.bound(call.args().get(2), r.scope())
                instanceof com.legend.compiler.spec.typed.TypedNewInstance context && context.properties().isEmpty())) {
            // an ExecutionContext that sets something: the frame below runs none, so the side is left as written and
            // refused by name (the final audit of B8, 2026-11-30: the deleted string entry ignored it too; every corpus
            // call passes an empty one)
            return null;
        }
        com.legend.compiler.spec.typed.TypedLambda query = com.legend.compiler.spec.ExecuteChainAssembly
                .prepareLegendQuery(call, r.scope(), typed.specs()).lam();
        TypedSpec extensions = call.args().get(call.args().size() - 1);
        String queryName = OPERAND + "Query";
        String extensionsName = OPERAND + "Extensions";
        com.legend.protocol.spec.ValueSpecification run = new com.legend.protocol.spec.AppliedFunction(
                com.legend.builtin.NativeFn.Handle.EXECUTE.fqn(), List.of(
                        new com.legend.protocol.spec.Variable(queryName, null, null, null),
                        new com.legend.protocol.spec.NewInstance("meta::pure::mapping::Mapping", List.of(), List.of(),
                                List.of(new com.legend.protocol.spec.NewInstance.KeyBinding("name",
                                        new com.legend.protocol.spec.KeyExpression(
                                                new com.legend.protocol.spec.CString(""), false, false)))),
                        new com.legend.protocol.spec.NewInstance("meta::core::runtime::Runtime", List.of(), List.of(),
                                List.of()),
                        new com.legend.protocol.spec.Variable(extensionsName, null, null, null)),
                List.of(), call.pos(), false, false, false);
        java.util.Map<String, TypedSpec> by = java.util.Map.of(queryName, query, extensionsName, extensions);
        java.util.Map<String, com.legend.compiler.element.type.ExprType> types = new java.util.HashMap<>();
        by.forEach((name, e) -> types.put(name, e.info()));
        TypedSpec frame = placed(typed.specs().typeExpression(run, types), by);
        String name;
        do {
            name = "legendQuery" + b.fresh++;
        } while (!b.names.add(name));
        b.add(new TypedLet(name, frame, frame.info()));
        b.changed = true;
        return typed.specs().typeExpression(new com.legend.protocol.spec.AppliedProperty(
                new com.legend.protocol.spec.Variable(name, null, null, null), "values", null, null),
                java.util.Map.of(name, frame.info()));
    }

    /** The place among {@code lets} of the last one before {@code before} that binds {@code name}, or -1. */
    private static int lastBinding(String name, List<TypedSpec> lets, int before) {
        for (int i = before - 1; i >= 0; i--) {
            if (((TypedLet) lets.get(i)).name().equals(name)) {
                return i;
            }
        }
        return -1;
    }

    /** {@code assert(<a> == <b>)} where one side is a print, as the {@code assertEquals(<the other side>, <the print>)}
     *  it means; null for any other call (the user, 2026-11-29: "Boolean compare as an argument to assert - that's an
     *  'end of chain' pattern no?"). The comparison is the assert's whole meaning, so the print inside it is as much at
     *  the end as an {@code assertEquals}'s own argument; left as written, the database would compute the equality
     *  over lite's text. The host judge compares the two sides, as it does for any {@code assertEquals}; the edge
     *  compares nothing. The assert's message (a text, a function, or a format with its values) is the
     *  {@code assertEquals}'s, as written: the two take the same forms. A comparison bound by a {@code let} the assert
     *  reads is read through it where no name the comparison reads is bound again before the assert; else the assert
     *  is left as written. */
    private static @com.legend.base.Nullable TypedSpec comparisonItMeans(TypedNativeCall call,
            com.legend.TypedQuery typed, Rebuilt b) {
        if (com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(call))
                .orElse(null) != com.legend.builtin.NativeFn.Verdict.ASSERT || call.args().isEmpty()) {
            return null;
        }
        // the condition where it stands, or the value of the lets it is bound to, with the lets before it
        TypedSpec condition = call.args().get(0);
        List<TypedSpec> scope = b.lets;
        while (condition instanceof com.legend.compiler.spec.typed.TypedVariable v) {
            int at = lastBinding(v.name(), scope, scope.size());
            if (at < 0) {
                return null;
            }
            condition = ((TypedLet) scope.get(at)).value();
            scope = scope.subList(0, at);
        }
        if (!(condition instanceof TypedNativeCall eq) || eq.args().size() != 2
                // a door's own equality stands for lite's (builtin.Comparisons): recognised by the name it stands for
                || !com.legend.builtin.Pure.EQUAL__ANY_MANY__ANY_MANY.qualifiedName().equals(
                        com.legend.builtin.Comparisons.name(eq.callee().qualifiedName()))) {
            return null;
        }
        int print = -1;
        for (int side = 0; side < 2 && print < 0; side++) {
            PrintedRelations.Side p = reached(eq.args().get(side), true, scope).print();
            if (p != null) {
                print = side;
            }
        }
        if (print < 0) {
            return null;
        }
        if (scope != b.lets) {
            // read through a let: the two sides move to the assert, so each name they read must mean there what it
            // meant at the let
            for (String name : com.legend.compiler.spec.typed.FreeVars.of(eq)) {
                if (lastBinding(name, b.lets, scope.size()) != lastBinding(name, b.lets, b.lets.size())) {
                    return null;
                }
            }
        }
        return withSides(typed, call, com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS, 1,
                new com.legend.protocol.spec.Variable(OPERAND + "Expected", null, null, null),
                new com.legend.protocol.spec.Variable(OPERAND + "Actual", null, null, null),
                java.util.Map.of(OPERAND + "Expected", eq.args().get(1 - print), OPERAND + "Actual",
                        eq.args().get(print)));
    }

    /** {@code call} as an assert of {@code verdict} over the two sides {@code first} and {@code second}, each a name
     *  or an expression over names that {@code sides} gives their typed expressions for, with {@code call}'s own
     *  arguments from {@code from} on kept after them as written: its message. The asserts take the same message
     *  forms (a text, a function, a format with its values), so the message is the new assert's unchanged. */
    private static TypedSpec withSides(com.legend.TypedQuery typed, TypedNativeCall call,
            com.legend.builtin.NativeFn.Verdict verdict, int from,
            com.legend.protocol.spec.ValueSpecification first, com.legend.protocol.spec.ValueSpecification second,
            java.util.Map<String, TypedSpec> sides) {
        List<com.legend.protocol.spec.ValueSpecification> args = new ArrayList<>(List.of(first, second));
        java.util.Map<String, TypedSpec> by = new java.util.HashMap<>(sides);
        for (int i = from; i < call.args().size(); i++) {
            String name = OPERAND + "Message" + (i - from);
            args.add(new com.legend.protocol.spec.Variable(name, null, null, null));
            by.put(name, call.args().get(i));
        }
        java.util.Map<String, com.legend.compiler.element.type.ExprType> types = new java.util.HashMap<>();
        by.forEach((name, e) -> types.put(name, e.info()));
        return placed(typed.specs().typeExpression(new com.legend.protocol.spec.AppliedFunction(verdict.fqn(), args,
                List.of(), call.pos(), false, false, false), types), by);
    }

    /** {@code e} with each name of {@code by} replaced by its expression. */
    private static TypedSpec placed(TypedSpec e, java.util.Map<String, TypedSpec> by) {
        if (e instanceof com.legend.compiler.spec.typed.TypedVariable v && by.containsKey(v.name())) {
            return by.get(v.name());
        }
        List<TypedSpec> kids = e.children();
        List<TypedSpec> rebuilt = new ArrayList<>(kids.size());
        boolean changed = false;
        for (TypedSpec k : kids) {
            TypedSpec r = placed(k, by);
            changed |= r != k;
            rebuilt.add(r);
        }
        return changed ? e.withChildren(rebuilt) : e;
    }

    /** {@code n}, a statement after the lets of {@code b}: an assert with each side that is a print marked. */
    private static TypedSpec markedStatement(TypedSpec n, com.legend.TypedQuery typed, Rebuilt b) {
        if (!isAssert(n)) {
            return n;
        }
        TypedNativeCall call = (TypedNativeCall) n;
        TypedSpec meant = comparisonItMeans(call, typed, b);
        if (meant != null) {
            return markedStatement(meant, typed, b);
        }
        TypedSpec lines = unordered(call, typed, b);
        if (lines != null) {
            return lines;
        }
        int sides = sidesOf(com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(n)).orElseThrow());
        List<TypedSpec> rebuilt = new ArrayList<>(call.args().size());
        boolean changed = false;
        for (int i = 0; i < call.args().size(); i++) {
            TypedSpec k = call.args().get(i);
            Reached r = i < sides ? reached(k, true, b.lets) : null;
            PrintedRelations.Side p = r == null ? null : r.print();
            if (r == null || p == null) {
                rebuilt.add(k);
            } else if (p.written() != null) {
                rebuilt.add(literal(p.answer(p.written()), k.info()));
                changed = true;
            } else if (!readable(p.relation(), r.scope())) {
                // an operand that reads a name no earlier let binds: left as written
                rebuilt.add(k);
            } else if (p.form() == PureRelationTextWriter.Form.ROUTED_QUERY) {
                // legend-engine's AggregationAwareActivity's rewrittenQuery (census C15 of the one-edition program,
                // 2026-12-03, the user's ruling that day): the read planned as any side -- lite's activity answers the
                // set the query was routed to -- and legend-engine's text written from it and the query the test
                // executed; a query the printer does not know is left as written, and the test compares lite's fact
                com.legend.edge.AggAwareActivities.Routed routed = com.legend.edge.AggAwareActivities.routed(
                        p.relation(), r.scope(), typed.context());
                if (routed == null) {
                    rebuilt.add(k);
                } else {
                    rebuilt.add(printedAs(p, false, operandAt(r, b), PrintedSides.routedPrintOf(p, routed)));
                    changed = true;
                }
            } else if (p.envelope() == com.legend.edge.JsonWalk.Envelope.VALUES) {
                // an executed serialize's values (census C12c, 2026-12-03): no call is taken off -- the
                // argument as the test wrote it is the operand, planned as lite plans it (lite's array), and the edge
                // spells it as legend-engine's JsonBuilder does, one object bare (PrintedSides.oneBare)
                rebuilt.add(printed(p, false, k, null));
                changed = true;
            } else if (p.form() == PureRelationTextWriter.Form.ENGINE_RESULT) {
                // a walk over legend-engine's result JSON: its query planned as lite plans it, its texts compared as
                // the walk lists them (the design's "not changed, recorded": no order rule reads a JSON walk)
                List<TypedLet> spine = PrintedRelations.spineLets(k, b.lets);
                TypedSpec query = legendQueryAt(p, r, b, typed);
                if (query == null) {
                    rebuilt.add(k);
                } else {
                    b.takenOff.addAll(spine);
                    rebuilt.add(printed(p, false, query, null));
                    changed = true;
                }
            } else if (readsAnUndefinedOrder(p, r.scope(), call, b.lets)) {
                // an assert that reads the order of a printed list whose rows have no defined order (assertNotEquals:
                // the door's order rule leaves it, having no order-free twin): left as written, so the planner refuses
                // it by name as before the print rule (the audit of 2026-11-30, finding 4)
                rebuilt.add(k);
            } else if (readsASortsTies(p, r.scope(), call)) {
                // a row's text whose order is a sort's: its tied rows printed in the order the golden writes them
                // (PrintedSides.Ties); where the golden is no written text or list, or the sort's keys are not read
                // (a computed key, a cut after the sort), left as written
                PrintedSides.Ties ties = i < 2 && sides == 2 ? tiesOf(p, r.scope(), call.args().get(1 - i), b.lets)
                        : null;
                if (ties == null) {
                    rebuilt.add(k);
                } else {
                    rebuilt.add(printed(p, false, operandAt(r, b), ties));
                    changed = true;
                }
            } else {
                rebuilt.add(printed(p, false, operandAt(r, b), null));
                changed = true;
            }
        }
        return changed ? n.withChildren(rebuilt) : n;
    }

    /** {@code operand}, the print's operand as the assert reads it ({@link #operandAt}), as the door's print of it
     *  ({@code TypedPrinted}: the edge's typed record of the print, {@link PrintedSides.Print}; the side's rows' ties
     *  written by {@code ties} where it is not null), typed as what the print answers -- the judge is handed its lines,
     *  or by the tail's last step a text, its pieces, an Integer or a Boolean. */
    private static TypedSpec printed(PrintedRelations.Side p, boolean lines, TypedSpec operand,
            PrintedSides.@com.legend.base.Nullable Ties ties) {
        return printedAs(p, lines, operand, PrintedSides.printOf(p, lines, ties));
    }

    /** {@code operand} as the door's print of it by {@code print}, typed as {@link #printed} types it. */
    private static TypedSpec printedAs(PrintedRelations.Side p, boolean lines, TypedSpec operand,
            PrintedSides.Print print) {
        com.legend.compiler.element.type.Type string = com.legend.compiler.element.type.Type.Primitive.STRING;
        com.legend.compiler.element.type.ExprType answers = lines ? new com.legend.compiler.element.type.ExprType(
                string, com.legend.compiler.element.type.Multiplicity.Bounded.ZERO_MANY) : switch (p.answers()) {
            case "String" -> com.legend.compiler.element.type.ExprType.one(string);
            case PrintTail.STRINGS -> new com.legend.compiler.element.type.ExprType(string,
                    com.legend.compiler.element.type.Multiplicity.Bounded.ZERO_MANY);
            case "Integer" -> com.legend.compiler.element.type.ExprType.one(
                    com.legend.compiler.element.type.Type.Primitive.INTEGER);
            case "Boolean" -> com.legend.compiler.element.type.ExprType.one(
                    com.legend.compiler.element.type.Type.Primitive.BOOLEAN);
            default -> throw new IllegalStateException("a print's tail answers a String, a list of them, an Integer or"
                    + " a Boolean");
        };
        return new com.legend.compiler.spec.typed.TypedPrinted(operand, print, answers);
    }

    /** Whether {@code side} is a table's rows each printed by a text the test wrote, where the PROGRAM SORTS the table
     *  and the assert reads the rows' order (any assert but an {@code assertSameElements} of the rows' texts, and any
     *  where the rows' texts are joined into one). Read as a list, as the test wrote it, the rows a sort ties keep
     *  the order they were listed in; the side's own TABLE statement carries the sort's keys alone, and the database
     *  orders the ties (measured 2026-11-29 on DuckDB, tdsConcatenate::testConcatenateWithJoin: {@code ORDER BY
     *  lhs_lastName} where the list statement orders by the key and then by each row's place). Such a side's tied rows
     *  are printed in the golden's order ({@link #tiesOf}, the burn-down list's A12). */
    private static boolean readsASortsTies(PrintedRelations.Side side, List<TypedSpec> lets, TypedNativeCall at) {
        // (rows' texts the test sorts are in the sort's order whatever order they arrive in; an assert that compares
        // no order -- a size, a membership -- reads no tie: the audit of 2026-11-30, finding 9)
        // a joined text is one value: every assert that compares it whole reads its ties (the audit of the audit's
        // fixes, 2026-11-30, 2); a listed one, the asserts that compare in order
        boolean readsTheOrder = side.rowsJoinedBy() != null ? !readsNoOrderOfAText(at) : comparesInOrder(at);
        return side.form() == PureRelationTextWriter.Form.ROW_TEXTS && !side.sorted() && readsTheOrder
                && com.legend.compiler.spec.OrderView.of(side.relation(), lets)
                        == com.legend.compiler.spec.OrderView.SORTED;
    }

    /** Whether {@code at} reads no order of a joined text: only its size does. A membership compares the whole text,
     *  one value (Pure's {@code assertContains} and {@code assertNotContains} are a collection's membership), so the
     *  order of its tied rows is read by it as by an equality (the final audit of part A, 2026-11-30, finding 2: a
     *  verdict that would otherwise follow the database's tie order). */
    private static boolean readsNoOrderOfAText(TypedNativeCall at) {
        com.legend.builtin.NativeFn.Verdict v = com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(at)).orElse(null);
        return v == com.legend.builtin.NativeFn.Verdict.ASSERT_SIZE
                || v == com.legend.builtin.NativeFn.Verdict.ASSERT_NOT_SIZE;
    }

    /** Whether {@code at} compares its two sides in order: {@code assertEquals} and {@code assertNotEquals}. */
    private static boolean comparesInOrder(TypedNativeCall at) {
        com.legend.builtin.NativeFn.Verdict v = com.legend.builtin.NativeFn.Verdict.of(
                com.legend.compiler.spec.typed.Calls.calleeIdOf(at)).orElse(null);
        return v == com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS
                || v == com.legend.builtin.NativeFn.Verdict.ASSERT_NOT_EQUALS;
    }

    /** Whether {@code side} is a printed list (the rows' texts, a split's pieces) the print does not sort, over rows
     *  whose order the program does not define, under an assert that compares in order: the order the database
     *  returns would decide the verdict, which lite's planner refuses by name ({@code compiler.spec.OrderedAsserts}). */
    private static boolean readsAnUndefinedOrder(PrintedRelations.Side side, List<TypedSpec> lets,
            TypedNativeCall at, List<TypedSpec> beforeTheAssert) {
        // only where the planner refuses it: with at most one value on either side an ordered and an order-free
        // comparison agree, and the side is marked and printed (the audit of the audit's fixes, 2026-11-30, 1)
        return PrintTail.STRINGS.equals(side.answers()) && !side.sorted() && comparesInOrder(at)
                && com.legend.compiler.spec.OrderView.of(side.relation(), lets)
                        == com.legend.compiler.spec.OrderView.INCIDENTAL
                && com.legend.compiler.spec.OrderedAsserts.unorderedSide(at.args().get(0), at.args().get(1),
                        beforeTheAssert) >= 0;
    }

    /** How the rows a sort ties in {@code side} are printed ({@link PrintedSides.Ties}): the sort's key columns, read
     *  where no cut, rename, projection or map stands after the sort and each is a column of the side's table, and the golden {@code other}
     *  written as literals -- a text where the rows' texts are joined, a list of texts where they are listed. Null
     *  where any of these is not so: the side is left as written. */
    private static PrintedSides.@com.legend.base.Nullable Ties tiesOf(PrintedRelations.Side side,
            List<TypedSpec> scope, TypedSpec other, List<TypedSpec> lets) {
        // the keys in the print's own scope (a name bound again after the print's let is another table: the audit of
        // 2026-11-30, finding 7); the golden with every let before the assert
        List<String> keys = ReplayGates.sortKeysUncut(side.relation(), scope);
        if (keys == null || !side.tail().isEmpty()
                || !(com.legend.compiler.element.type.Type.relationSchema(side.relation().info().type())
                        instanceof com.legend.compiler.element.type.Type.RelationType schema)
                || !schema.columns().stream().map(com.legend.compiler.element.type.Type.Column::name).toList()
                        .containsAll(keys)) {
            return null;
        }
        TypedSpec golden = com.legend.compiler.spec.typed.Lets.bound(other, lets);
        if (side.rowsJoinedBy() != null) {
            String text = UpstreamTestBodies.literalText(golden);
            return text == null ? null : new PrintedSides.Ties(keys, null, text);
        }
        String one = golden instanceof com.legend.compiler.spec.typed.TypedCollection ? null
                : UpstreamTestBodies.literalText(golden);
        if (one != null) {
            // one written text -- a literal, or literals joined by + as the joined branch reads them -- is a list of
            // one (the final audit of part A, 2026-11-30, finding 7, and the audit of its fixes, 4): one row ties with
            // nothing, and the side is printed rather than left as written
            return new PrintedSides.Ties(keys, List.of(one), null);
        }
        if (!(golden instanceof com.legend.compiler.spec.typed.TypedCollection list)) {
            return null;
        }
        List<String> rows = new ArrayList<>();
        for (TypedSpec e : list.elements()) {
            if (!(e instanceof TypedCString c)) {
                return null;
            }
            rows.add(c.value());
        }
        return new PrintedSides.Ties(keys, rows, null);
    }

    private static boolean incidental(PrintedRelations.Side side, List<TypedSpec> lets) {
        // a value's print has no row order of its own
        return side.form() != PureRelationTextWriter.Form.VALUE
                && com.legend.compiler.spec.OrderView.of(side.relation(), lets)
                        == com.legend.compiler.spec.OrderView.INCIDENTAL;
    }

    /** {@code call} as an explicit order-free assert, or null: an {@code assertEquals} whose one side is a golden text
     *  written as literals (or a one-element list of one) and whose other is a printed table with no defined order,
     *  made {@code assertSameElements} of the golden's lines and the side's lines, the side printed by the run and cut
     *  at its line breaks. Where a literal {@code replace('\n', ',')} joined the rows on one line (the corpus's
     *  {@code toCSV(...)->replace('\n', ',')}), the side is printed with its line breaks and the golden is cut here
     *  into the same rows by the table's column count ({@link #rowsOf}) -- rows compared, never cells; a golden the
     *  count does not divide (a cell that holds the separator) or another separator leaves the assert as written. Upstream compared such a text's lines as a multiset (register S131). */
    private static @com.legend.base.Nullable TypedSpec unordered(TypedNativeCall call, com.legend.TypedQuery typed,
            Rebuilt b) {
        List<TypedSpec> lets = b.lets;
        if (com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(call))
                .orElse(null) != com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS || call.args().size() < 2) {
            return null;
        }
        // TWO PRINTED TABLES, the same print with nothing after it, one at least in no defined order: their lines as a
        // multiset, each side printed by the run from its own rows (S131 names a rendered text's lines; the corpus
        // compares two executions of one query so, cteExtraction::testCorrelatedSubQueryIsolationStrategy, whose two
        // statements return their rows in different orders on DuckDB)
        Reached first = reached(call.args().get(0), false, lets);
        Reached second = reached(call.args().get(1), false, lets);
        PrintedRelations.Side pf = first.print();
        PrintedRelations.Side ps = second.print();
        if (pf != null && ps != null && pf.written() == null && ps.written() == null && pf.form() == ps.form()
                && pf.form() != PureRelationTextWriter.Form.ROW_TEXTS
                && pf.form() != PureRelationTextWriter.Form.ENGINE_RESULT && pf.tail().isEmpty() && ps.tail().isEmpty()
                && readable(pf.relation(), first.scope()) && readable(ps.relation(), second.scope())
                && (incidental(pf, first.scope()) || incidental(ps, second.scope()))) {
            // the side reached through the later let first: binding an operand of its own before a let moves the
            // places of the lets after it
            boolean laterFirst = first.through() >= second.through();
            TypedSpec one = operandAt(laterFirst ? first : second, b);
            TypedSpec other = operandAt(laterFirst ? second : first, b);
            return withSides(typed, call, com.legend.builtin.NativeFn.Verdict.ASSERT_SAME_ELEMENTS, 2,
                    new com.legend.protocol.spec.Variable(OPERAND + "First", null, null, null),
                    new com.legend.protocol.spec.Variable(OPERAND + "Second", null, null, null),
                    java.util.Map.of(OPERAND + "First", printed(pf, true, laterFirst ? one : other, null),
                            OPERAND + "Second", printed(ps, true, laterFirst ? other : one, null)));
        }
        for (int side = 0; side < 2; side++) {
            // each side where it stands or through the let it is bound to; a relation's print alone: a value's has
            // no row order
            Reached r = reached(call.args().get(side), false, lets);
            PrintedRelations.Side p = r.print();
            String golden = UpstreamTestBodies.literalText(
                    com.legend.compiler.spec.typed.Lets.bound(call.args().get(1 - side), lets));
            if (p == null || golden == null || p.written() != null || !readable(p.relation(), r.scope())
                    || !incidental(p, r.scope())
                    // a printed TABLE's lines (S131): a row's text is compared as the test wrote it, and a walk over
                    // legend-engine's result JSON as the walk lists it
                    || p.form() == PureRelationTextWriter.Form.ROW_TEXTS
                    || p.form() == PureRelationTextWriter.Form.ENGINE_RESULT
                    // lines are cut from a text: a tail that holds a step other than a replace is left as written
                    || !p.tail().stream().allMatch(t -> t instanceof PrintTail.Replace)) {
                continue;
            }
            List<PrintTail.Replace> rs = p.tail().stream().map(t -> (PrintTail.Replace) t).toList();
            int joining = -1;
            for (int i = 0; i < rs.size(); i++) {
                if (rs.get(i).target().equals("\n")) {
                    joining = i;
                }
            }
            List<String> goldenLines;
            PrintedRelations.Side printed;
            if (joining < 0) {
                goldenLines = List.of(golden.split("\n", -1));
                printed = p;
            } else {
                int width = com.legend.compiler.element.type.Type.relationSchema(p.relation().info().type())
                        instanceof com.legend.compiler.element.type.Type.RelationType schema
                        ? schema.columns().size() : -1;
                List<String> cut = joining == rs.size() - 1 && rs.get(joining).replacement().equals(",") && width >= 1
                        ? rowsOf(List.of(golden.split(",", -1)), width, p.form()) : null;
                if (cut == null) {
                    return null;
                }
                goldenLines = cut;
                printed = new PrintedRelations.Side(p.relation(), p.form(),
                        List.<PrintTail>copyOf(rs.subList(0, joining)));
            }
            List<com.legend.protocol.spec.ValueSpecification> literals = new ArrayList<>();
            for (String line : goldenLines) {
                literals.add(new com.legend.protocol.spec.CString(line));
            }
            com.legend.protocol.spec.ValueSpecification g = new com.legend.protocol.spec.PureCollection(literals);
            com.legend.protocol.spec.ValueSpecification m = new com.legend.protocol.spec.Variable(OPERAND, null, null,
                    null);
            // the assert's message, where it carries one, is the new assert's (the same forms)
            return withSides(typed, call, com.legend.builtin.NativeFn.Verdict.ASSERT_SAME_ELEMENTS, 2,
                    side == 0 ? m : g, side == 0 ? g : m, java.util.Map.of(OPERAND,
                            printed(printed, true, operandAt(r, b), null)));
        }
        return null;
    }

    /** A joined golden's {@code cells} cut back into the printed text's lines, each row {@code width} cells; null
     *  where they are not that text's: a {@code #TDS} text opens with {@code #TDS} and closes with {@code #}, a CSV
     *  text ends with a line break (its last line is empty), and a TDS's {@code csv} is not cut. */
    private static @com.legend.base.Nullable List<String> rowsOf(List<String> cells, int width,
            PureRelationTextWriter.Form form) {
        boolean tds = form == PureRelationTextWriter.Form.TO_STRING;
        if (!tds && form != PureRelationTextWriter.Form.TO_CSV && form != PureRelationTextWriter.Form.TO_CSV_TDS_NULL) {
            return null;
        }
        int head = tds ? 1 : 0;
        int n = cells.size();
        if (n < head + 1 || (n - head - 1) % width != 0
                || (tds ? !cells.get(0).equals("#TDS") || !cells.get(n - 1).equals("#") : !cells.get(n - 1).isEmpty())) {
            return null;
        }
        List<String> out = new ArrayList<>();
        if (tds) {
            out.add(cells.get(0));
        }
        for (int i = head; i + width < n; i += width) {
            out.add(String.join(",", cells.subList(i, i + width)));
        }
        out.add(cells.get(n - 1));
        return out;
    }

    /** Whether every name {@code operand} reads is bound by one of {@code lets}: a lambda's parameter is not. */
    private static boolean readable(TypedSpec operand, List<TypedSpec> lets) {
        Set<String> bound = new java.util.HashSet<>();
        for (TypedSpec l : lets) {
            bound.add(((TypedLet) l).name());
        }
        return bound.containsAll(com.legend.compiler.spec.typed.FreeVars.of(operand));
    }
}
