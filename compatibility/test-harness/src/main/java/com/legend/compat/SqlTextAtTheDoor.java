// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compat;

import com.legend.TypedQuery;
import com.legend.base.Nullable;
import com.legend.compiler.spec.typed.TypedCString;
import com.legend.compiler.spec.typed.TypedJudgedAtEdge;
import com.legend.compiler.spec.typed.TypedLambda;
import com.legend.compiler.spec.typed.TypedLet;
import com.legend.compiler.spec.typed.TypedNativeCall;
import com.legend.compiler.spec.typed.TypedPackageableRef;
import com.legend.compiler.spec.typed.TypedSpec;
import com.legend.compiler.spec.typed.TypedUserCall;
import com.legend.testexecutionplan.Extension;
import com.legend.testexecutionplan.HostJudgment;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * AN SQL-TEXT ASSERT RECOGNISED ONCE, AT THE DOOR (the one-seam program's build 1, 2026-12-04, from spikes E and E4).
 * The door's one rewrite of a test body, before the body is planned, after the print rule's ({@link
 * UpstreamPrints#marked}): an assert that compares legend-engine's SQL or plan text with ours is replaced, where it
 * stands, by one generic node ({@link TypedJudgedAtEdge}) that says, as data, the sides to plan -- the golden
 * (compared); our rows and a paged chain's population (carried); and, where the assert carries one, the caller's message,
 * a child the planner plans as any assert's message and reads only where the assert fails -- and the edge's own record
 * ({@link Judged}), which the planners carry and never read. The test planner plans the node as it plans any assert's
 * sides; at the verdict the run hands the edge the typed sides ({@link #judged}).
 *
 * <p>THE NODE CARRIES NO TEXT OF OURS (the user's ruling of 2026-12-04: legend-engine's SQL and plan texts are not
 * written for tests): the rows always decide; a declined replay, or rows that cannot be planned, fail the assert in the
 * harness's words. A let whose readers the rewrite took away is dropped (one with an effect kept; one nothing read is
 * left to run). A map over a list the program writes, its lambda ending in such an assert, is unrolled here, one node an
 * element. Each SQL-text assert the door sees and does not claim is counted by its reason, returned as a value
 * ({@link Claim}) and counted in the core's census ({@link #UNCLAIMED_CENSUS}).
 *
 * <p>THE DOOR READS THE BODY'S TOP-LEVEL STATEMENTS, as the print rule's marks do. A dual golden there that the door
 * does not claim is given the function's own meaning on our H2, {@code assertEquals(upgraded, actual)}, and counted as
 * unclaimed. One nested in a function the body calls is that function's own body, inlined where it is planned, so it
 * means the function's own {@code assertEquals(upgraded, actual)} by its own definition: there is nothing for the door
 * to rewrite. (A plan text a helper produces and the door does not look through is not counted here: build 3's refusal
 * by name of a body the program road does not plan is what closes that path.)
 */
public final class SqlTextAtTheDoor {

    private SqlTextAtTheDoor() {
    }

    /** The census family the door's unclaimed SQL-text asserts are counted in, by reason: the core's one census owner,
     *  where the corpus's other per-run counts live (the build's second audit, 2026-12-04: no static of the door's own,
     *  no side channel). Not the test runner's (its third audit asked): {@code TestCensus} counts a closed list of keys
     *  and holds one list, the fused verdict's fallbacks, so a count by an open set of reasons would be a member of its
     *  own there; the test plan's {@code VerdictCensus.sqlRoute} counts by key, but it also sets the flag its run reads
     *  ({@code CHANNEL_SEEN}, for {@code sqlRaised}) and words its row as an assert judged by a route with no byte
     *  channel. The core contract's one member this costs, {@code Census#incKeyed}: RULED by the user 2026-12-04, "Okay" (piece 1's batch 2, B2). */
    public static final String UNCLAIMED_CENSUS = "sql-text-unclaimed";

    /** What the door's recognition answers for a statement, or for one route of it: the node it claims, or why it
     *  claims none; neither where the route does not read the shape at all. A value the recognition RETURNS (the build's
     *  second audit, 2026-12-04: the reason was a thread-local the routes set and the door read after). */
    record Claim(@Nullable TypedSpec node, @Nullable String why) {

        static final Claim NONE = new Claim(null, null);

        static Claim of(TypedSpec node) {
            return new Claim(java.util.Objects.requireNonNull(node), null);
        }

        static Claim declined(String why) {
            return new Claim(null, java.util.Objects.requireNonNull(why));
        }

        /** This route's answer where it claims or names why not, else {@code earlier}'s: the last route that spoke. */
        Claim after(Claim earlier) {
            return node != null || why != null ? this : earlier;
        }
    }

    /** What the door's unroll of a {@code map} over asserts answers: the nodes it writes in the statement's place, or why
     *  it writes none (an element it cannot claim, its reason); neither where the statement is no such map. */
    private record Unroll(@Nullable List<TypedSpec> nodes, @Nullable String why) {

        static final Unroll NONE = new Unroll(null, null);
    }

    /** The {@code execute(...)} a frame variable names, or why the door could not read it (a helper the inliner
     *  refuses); neither where it names none. */
    private record FrameRead(@Nullable TypedNativeCall ec, @Nullable String why) {

        static final FrameRead NONE = new FrameRead(null, null);
    }

    /**
     * THE EDGE'S RECORD OF ONE SQL-TEXT ASSERT, MADE AT THE DOOR.
     *
     * @param name         the assert's name in the failure's words
     * @param golden       the golden text where the door read it (a literal), else null (read at the verdict)
     * @param strip        whether the golden's chained-plan warning is stripped
     * @param population   whether the carried sides hold a paged chain's population after our rows
     * @param mappingFqn   the mapping our rows go through
     * @param classFqn     the root class
     * @param seed         the in-list seed, or none
     * @param enums        the enumerations our rows may hold, decoded under the mapping
     * @param propertyTypes the root class's declared property types, which the referee holds our object graph's cells
     *                      to
     * @param spellings    a plan text's parameter spellings the golden's holes are filled with, or none
     * @param planBindings a plan text's parameter bindings the referee replays a plan under, or none
     * @param contract     a written dialect the reference cannot replay (no rows are read), or none
     * @param temps        the named in-list temps the golden reads (the population temp route)
     */
    public record Judged(String name, @Nullable String golden, boolean strip, boolean population,
            @Nullable String mappingFqn, @Nullable String classFqn, boolean extentSubset, boolean ordered,
            @Nullable List<String> sortKeys, Appeal.@Nullable InListSeed seed, Appeal.Enums enums,
            Appeal.PropertyTypes propertyTypes, @Nullable Map<String, String> spellings, @Nullable Map<String, List<String>> planBindings,
            @Nullable String contract, List<Appeal.TempTable> temps)
            implements TypedJudgedAtEdge.Judgment, Extension {
        public Judged {
            java.util.Objects.requireNonNull(name, "name");
            java.util.Objects.requireNonNull(enums, "enums");
            java.util.Objects.requireNonNull(propertyTypes, "propertyTypes");
            temps = List.copyOf(temps);
        }
    }

    /** {@code typed} with each SQL-text assert this door claims replaced by its node; the query itself where none. */
    public static TypedQuery marked(TypedQuery typed) {
        List<TypedSpec> body = typed.body();
        List<TypedSpec> out = new ArrayList<>(body.size());
        List<TypedSpec> lets = new ArrayList<>();
        boolean changed = false;
        for (TypedSpec statement : body) {
            if (statement instanceof TypedLet) {
                out.add(statement);
                lets.add(statement);
                continue;
            }
            Unroll unroll = unrolledOrNull(statement, lets, typed);
            List<TypedSpec> unrolled = unroll.nodes();
            if (unrolled != null) {
                out.addAll(unrolled);
                changed = true;
                continue;
            }
            String unrollWhy = unroll.why();
            if (unrollWhy != null) {
                // a map over SQL-text asserts the door could not unroll: counted by its reason, the statement left whole
                // (the build's second audit, 2026-12-04: its reason was set and never counted)
                com.legend.diagnostics.Census.incKeyed(UNCLAIMED_CENSUS, unrollWhy);
            }
            Claim claim = judgedOrNull(statement, lets, typed);
            TypedSpec r = claim.node();
            boolean unclaimed = r == null;
            if (r == null && statement instanceof TypedUserCall dual && dual.args().size() == 3
                    && com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS_DUAL_GOLDEN.equals(
                            dual.callee().qualifiedName())) {
                // a dual golden the door does not claim is the function's own meaning on our H2, assertEquals(upgraded,
                // actual): the rewrite the test planner made where the old arm declined it, reached there only
                // through the arm's isRoot gate (spike E4: without it one accepted test loses its witness)
                r = com.legend.compiler.spec.AssertConditions.assertEqualsOf(dual.args().get(1), dual.args().get(2),
                        typed.specs());
            }
            if (unclaimed && SqlTextVerdicts.readsSqlText(statement, lets)) {
                // an SQL-text assert the door saw and did not claim: counted by its reason, never silent (the build's
                // audit, 2026-12-04, fix 8); the statement stays the program's own comparison (a dual golden the
                // function's own assertEquals, above)
                // where no route named its reason, the assert's own name is the bucket's, so no reason hides in one
                // count (a measurement: nothing reads it but the corpus's report)
                String why = claim.why();
                com.legend.diagnostics.Census.incKeyed(UNCLAIMED_CENSUS, why != null ? why : noShape(statement));
            }
            changed |= r != null;
            out.add(r == null ? statement : r);
        }
        if (!changed) {
            return typed;
        }
        List<TypedSpec> kept = withoutUnreadLets(body, out, typed);
        carriedSidesBound(kept);
        return typed.withBody(kept);
    }

    /** {@code rewritten} (the door's rewrite of {@code original}) without each let whose readers the rewrite took
     *  away: a let a statement after it READ in {@code original} that nothing after it reads in {@code rewritten} any
     *  more, whose value has no database effect, to a fixed point (a let only such a let read goes too). A let NO
     *  statement read in {@code original} stays whatever it is: it runs, and what it raises fails the test (the ruling
     *  of 2026-11-02, {@code LetPlanner.unreadAsStatements}); so does a let with an effect, which is the body's (the
     *  build's audit, 2026-12-04: every unread let was dropped).
     *
     *  <p>"Read" is asked the same two ways on both sides of the rewrite (the build's third audit, 2026-12-04: "still
     *  read after" asked the typed tree alone, so a let a statement the door left alone read only in the source was
     *  dropped). The typed tree's reads, as the planner reads them ({@code FreeVars.ofBodyReadingTrees}: a graph tree's
     *  qualifier arguments are reads; after the rewrite, a node's compared sides, message, carried sides and their
     *  lets); and the SOURCE's, because the typer substitutes a let into the lambdas that read it, so the typed tree
     *  alone can miss a read (the corpus's {@code testCrossDbPlanGenerationWithRelationFromWithOnlyRuntimes}, whose
     *  runtimes the plan's lambda reads in the source alone). The source's readers are {@link #sourceReaders}: read
     *  before, a let has one; still read after, one of them is a statement the door did not replace and has not
     *  dropped. Unlike the planner, a let the source does not hold is not assumed read: the door drops only what a read
     *  shows it may. */
    private static List<TypedSpec> withoutUnreadLets(List<TypedSpec> original, List<TypedSpec> rewritten,
            TypedQuery typed) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        Map<TypedSpec, SourceReads> source = sourceReaders(typed.resolved(), original);
        Map<TypedSpec, Boolean> readBefore = new java.util.IdentityHashMap<>();
        for (int i = 0; i < original.size(); i++) {
            if (original.get(i) instanceof TypedLet let) {
                SourceReads inSource = source.get(let);
                readBefore.put(let, inSource != null && inSource.any()
                        || com.legend.compiler.spec.typed.FreeVars.ofBodyReadingTrees(
                                original.subList(i + 1, original.size())).contains(let.name()));
            }
        }
        Map<com.legend.model.FunctionId, Boolean> memo = new java.util.HashMap<>();
        List<TypedSpec> kept = new ArrayList<>(rewritten);
        // the statements still in the body, by identity: a statement the door replaced, or a let dropped, is not
        Set<TypedSpec> live = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        live.addAll(kept);
        boolean again = true;
        while (again) {
            again = false;
            for (int i = kept.size() - 2; i >= 0; i--) {
                if (kept.get(i) instanceof TypedLet let && Boolean.TRUE.equals(readBefore.get(let))
                        && !readAfter(kept, i).contains(let.name())
                        && !(source.get(let) instanceof SourceReads inSource && inSource.anyOf(live))
                        && !com.legend.compiler.spec.StatementEffects.containsEffect(let.value(), specs, memo)) {
                    kept.remove(i);
                    live.remove(let);
                    again = true;
                }
            }
        }
        return kept;
    }

    /** The statements after a let whose SOURCE reads it, each as the typed statement it stands for, and whether one
     *  of them stands for none the door can name (a let the typer parks; every reader where the source's statements do
     *  not pair with the typed ones). */
    private record SourceReads(List<TypedSpec> readers, boolean unnamed) {

        /** Whether the source reads the let at all. */
        boolean any() {
            return unnamed || !readers.isEmpty();
        }

        /** Whether one of the statements still in the body reads it in the source (an unnamed one always may). */
        boolean anyOf(Set<TypedSpec> live) {
            return unnamed || readers.stream().anyMatch(live::contains);
        }
    }

    /** For each let of {@code original} with a source let ({@code source} a parameterless lambda's statements; the let
     *  of its name and occurrence, as the planner pairs them), the source statements after it that read it until a
     *  source let binds its name again ({@code SourceSubst.freeVarsOfBody} of each one statement, scoping respected: a
     *  reader's lambdas and a let's value count), each as the typed statement it stands for: a let by its name and
     *  occurrence, the other statements one for one in order (the typer parks a deferred let and lifts an island's
     *  lets, so only lets can be missing or added). A let with no source let has no entry; no source, no entries.
     *  Whether a let has a reader is exactly the planner's "read in the source" ({@code LetPlanner.readInSource}): this
     *  is its per-reader form, a restatement the planner's javadoc names, so a change to one is a change to the other
     *  (the build's third audit, 2026-12-04: the door kept a verbatim copy of the planner's private one for one half
     *  of its rule and asked the typed tree alone for the other). */
    private static Map<TypedSpec, SourceReads> sourceReaders(
            com.legend.protocol.spec.@Nullable ValueSpecification source, List<TypedSpec> original) {
        Map<TypedSpec, SourceReads> out = new java.util.IdentityHashMap<>();
        if (!(source instanceof com.legend.protocol.spec.LambdaFunction lf)) {
            return out;
        }
        List<com.legend.protocol.spec.ValueSpecification> src = lf.body();
        Map<String, List<TypedSpec>> typedLets = new java.util.HashMap<>();
        List<TypedSpec> typedOthers = new ArrayList<>();
        for (TypedSpec t : original) {
            if (t instanceof TypedLet l) {
                typedLets.computeIfAbsent(l.name(), k -> new ArrayList<>()).add(l);
            } else {
                typedOthers.add(t);
            }
        }
        boolean paired = src.stream().filter(st -> com.legend.compiler.spec.SourceSubst.letName(st) == null).count()
                == typedOthers.size();
        // the typed statement each source statement stands for; none for a parked let, or a statement that does not pair
        Map<Integer, TypedSpec> standsFor = new java.util.HashMap<>();
        Map<String, Integer> seen = new java.util.HashMap<>();
        int other = 0;
        for (int k = 0; k < src.size(); k++) {
            com.legend.protocol.spec.CString name = com.legend.compiler.spec.SourceSubst.letName(src.get(k));
            if (name == null) {
                if (paired) {
                    standsFor.put(k, typedOthers.get(other));
                }
                other++;
                continue;
            }
            int occurrence = seen.merge(name.value(), 1, Integer::sum) - 1;
            List<TypedSpec> same = typedLets.getOrDefault(name.value(), List.of());
            if (occurrence < same.size()) {
                standsFor.put(k, same.get(occurrence));
            }
        }
        for (int j = 0; j < src.size(); j++) {
            com.legend.protocol.spec.CString name = com.legend.compiler.spec.SourceSubst.letName(src.get(j));
            TypedSpec let = standsFor.get(j);
            if (name == null || let == null) {
                continue;
            }
            List<TypedSpec> readers = new ArrayList<>();
            boolean unnamed = false;
            for (int k = j + 1; k < src.size(); k++) {
                if (com.legend.compiler.spec.SourceSubst.freeVarsOfBody(List.of(src.get(k))).contains(name.value())) {
                    TypedSpec reader = standsFor.get(k);
                    if (reader == null) {
                        unnamed = true;
                    } else {
                        readers.add(reader);
                    }
                }
                com.legend.protocol.spec.CString again = com.legend.compiler.spec.SourceSubst.letName(src.get(k));
                if (again != null && again.value().equals(name.value())) {
                    break;
                }
            }
            out.put(let, new SourceReads(readers, unnamed));
        }
        return out;
    }

    /** Each node's carried sides read only names the lets before it bind (the body's, the lets of the query each
     *  frame before it runs, then the node's carried lets): a defect of the door's let dropping or of its node fails
     *  loudly here, never as a planning failure the edge would take for underivable rows (the build's audit,
     *  2026-12-04, fix 9: spike E's F4 and F6). A frame's query's lets are in scope after the frame as the planner
     *  scopes them (the inliner's consumed lets, which a later planning of the body reads by name): a statement let of
     *  a frame's query, read as our rows, reads the lets before it there (the corpus's
     *  {@code testGroupByWithFilterFunction_noDatePath}, its {@code $endDate}). */
    private static void carriedSidesBound(List<TypedSpec> body) {
        Set<String> bound = new java.util.HashSet<>();
        for (int i = 0; i < body.size(); i++) {
            TypedSpec st = body.get(i);
            if (st instanceof TypedJudgedAtEdge j) {
                List<TypedSpec> carried = new ArrayList<>(j.carriedLets());
                carried.addAll(j.carried());
                Set<String> free = new java.util.TreeSet<>(
                        com.legend.compiler.spec.typed.FreeVars.ofBodyReadingTrees(carried));
                free.removeAll(bound);
                if (!free.isEmpty()) {
                    throw new IllegalStateException(j.name() + ": the rows the door carries read " + free
                            + ", which no let before the assert binds");
                }
            }
            if (st instanceof TypedLet let) {
                bound.add(let.name());
                bound.addAll(frameQueryLets(let, body.subList(0, i)));
            }
        }
    }

    /** The names the lets of the query {@code let} runs as a frame bind ({@code let r = execute({|let x = ...; ...},
     *  ...)}, its query written or bound by a let before it); none where {@code let} runs no frame. */
    private static Set<String> frameQueryLets(TypedLet let, List<TypedSpec> before) {
        if (!(rhs(let) instanceof TypedNativeCall nc
                && com.legend.builtin.NativeFn.Handle.runsAFrame(nc.callee().id()) && !nc.args().isEmpty()
                && com.legend.compiler.spec.typed.Lets.bound(nc.args().get(0), before) instanceof TypedLambda q)) {
            return Set.of();
        }
        Set<String> out = new java.util.HashSet<>();
        for (TypedSpec s : q.body()) {
            if (s instanceof TypedLet l) {
                out.add(l.name());
            }
        }
        return out;
    }

    /** The names the statements of {@code body} after {@code i} read, as the planner reads them, with each node's
     *  carried sides after their lets. */
    private static Set<String> readAfter(List<TypedSpec> body, int i) {
        List<TypedSpec> after = body.subList(i + 1, body.size());
        Set<String> out = new java.util.HashSet<>(com.legend.compiler.spec.typed.FreeVars.ofBodyReadingTrees(after));
        for (TypedSpec st : after) {
            if (st instanceof TypedJudgedAtEdge j) {
                List<TypedSpec> carried = new ArrayList<>(j.carriedLets());
                carried.addAll(j.carried());
                out.addAll(com.legend.compiler.spec.typed.FreeVars.ofBodyReadingTrees(carried));
            }
        }
        return out;
    }

    /** The census's bucket for an SQL-text assert no route named a reason for: the statement's own name, so no reason
     *  hides in one count (a measurement: nothing reads it but the corpus's report). The top level's and the unroll's. */
    private static String noShape(TypedSpec statement) {
        return "no shape the door claims: " + com.legend.compiler.spec.typed.Calls.calleeOf(
                com.legend.compiler.spec.typed.Lets.bare(statement));
    }

    /** The lets a statement's planning reads as its prefix: the frame lets ({@code execute(...)}'s results) are the
     *  planner's frames, never its let prefix. */
    private static List<TypedSpec> prefixOf(List<TypedSpec> lets) {
        List<TypedSpec> out = new ArrayList<>(lets.size());
        for (TypedSpec s : lets) {
            TypedSpec rhs = rhs((TypedLet) s);
            if (rhs instanceof TypedNativeCall nc && com.legend.builtin.NativeFn.Handle.runsAFrame(nc.callee().id())) {
                continue;
            }
            out.add(s);
        }
        return out;
    }

    /** {@code let}'s right-hand side under its execution contexts, each {@code from} looked through (as the planner reads
     *  it, {@code planner.LetPlanner.rhs}: the typed tree's own shape, read here so the door reaches no planner). */
    private static TypedSpec rhs(TypedLet let) {
        TypedSpec rhs = let.value();
        while (rhs instanceof com.legend.compiler.spec.typed.TypedFrom rf) {
            rhs = rf.source();
        }
        return rhs;
    }

    /**
     * {@code statement} a {@code map} over a list the program WRITES (through the lets; {@code ->distinct() == [true]}
     * around it or not), its lambda lets and then an SQL-text assert: one node per element, in the list's order (spike
     * E4's group (a)). Each element is reduced as the planner's own unroll reduces it, by the core's two functions
     * ({@code AssertConditions.unrollElements}, {@code unrolledElement}): every element of the corpus reduces to one
     * closed assert. Where it writes none it says why, but only for an assert that reads SQL text (the build's third
     * audit, 2026-12-04: a map over asserts with lambda lets was counted whether or not they read any): an element whose
     * reduction leaves a let of its own, or whose assert the door does not claim (its route's reason, else the top
     * level's bucket, {@link #noShape}); a lambda the door cannot unroll (a statement before its last that is no let)
     * or a list it cannot (no literal elements), the top level's bucket for the map. Neither (no nodes, no reason)
     * where the statement is no such map or its assert reads no SQL text; an empty list runs no assert and is not
     * counted. The statement is then left whole.
     */
    private static Unroll unrolledOrNull(TypedSpec statement, List<TypedSpec> lets,
            TypedQuery typed) {
        TypedSpec inner = com.legend.compiler.spec.AssertConditions.distinctTrueWrapper(statement);
        if (!(inner instanceof com.legend.compiler.spec.typed.TypedMap qm) || qm.mapper().parameters().size() != 1
                || qm.mapper().body().isEmpty()) {
            return Unroll.NONE;
        }
        List<TypedSpec> lamBody = qm.mapper().body();
        // (the reads below look a variable up among the lets alone, Lets.binding: the lambda's other statements are
        // passed over)
        List<TypedSpec> lamLets = java.util.stream.Stream.concat(lets.stream(),
                lamBody.subList(0, lamBody.size() - 1).stream()).toList();
        // whether the lambda's assert reads SQL text, as the top level asks it of a statement: what the counts below ask
        boolean readsText = SqlTextVerdicts.readsSqlText(lamBody.get(lamBody.size() - 1), lamLets);
        for (int i = 0; i < lamBody.size() - 1; i++) {
            if (!(lamBody.get(i) instanceof TypedLet)) {
                return readsText ? new Unroll(null, noShape(statement)) : Unroll.NONE;
            }
        }
        List<TypedSpec> elements = com.legend.compiler.spec.AssertConditions.unrollElements(
                com.legend.compiler.spec.typed.Lets.bound(qm.source(), lets), lets, typed.context());
        if (elements == null) {
            return readsText ? new Unroll(null, noShape(statement)) : Unroll.NONE;
        }
        if (elements.isEmpty()) {
            return Unroll.NONE;
        }
        Set<String> bodyNames = new LinkedHashSet<>();
        for (TypedSpec l : lets) {
            bodyNames.add(((TypedLet) l).name());
        }
        List<TypedSpec> out = new ArrayList<>(elements.size());
        for (TypedSpec element : elements) {
            List<TypedSpec> reduced = com.legend.compiler.spec.AssertConditions.unrolledElement(typed.specs(), lets,
                    qm.mapper(), element, null);
            TypedSpec elementAssert = reduced.get(reduced.size() - 1);
            List<TypedSpec> elementLets = java.util.stream.Stream.concat(lets.stream(),
                    reduced.subList(0, reduced.size() - 1).stream()).toList();
            for (TypedSpec r : reduced.subList(0, reduced.size() - 1)) {
                if (!(r instanceof TypedLet rl) || !bodyNames.contains(rl.name())) {
                    // a let of the element's own the reduction left: not a closed assert, counted where it reads SQL
                    // text
                    return SqlTextVerdicts.readsSqlText(elementAssert, elementLets)
                            ? new Unroll(null, "an unrolled element with a let of its own") : Unroll.NONE;
                }
            }
            Claim judged = judgedOrNull(elementAssert, lets, typed);
            if (judged.node() == null) {
                // an element the door does not claim leaves the statement whole, counted where it reads SQL text: by
                // its route's reason, else the top level's bucket for the element
                String why = judged.why();
                return !SqlTextVerdicts.readsSqlText(elementAssert, elementLets) ? Unroll.NONE
                        : new Unroll(null, why != null ? why : noShape(elementAssert));
            }
            out.add(judged.node());
        }
        return new Unroll(out, null);
    }

    /** {@code statement}'s claim: its node where it is one of the claimed shapes; where a route reads the shape and
     *  claims none, why ({@link Claim#declined}); {@link Claim#NONE} where no route reads it. */
    private static Claim judgedOrNull(TypedSpec statement, List<TypedSpec> lets, TypedQuery typed) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        List<TypedSpec> prefix = prefixOf(lets);
        if (statement instanceof TypedNativeCall call
                && com.legend.builtin.NativeFn.Verdict.of(com.legend.compiler.spec.typed.Calls.calleeIdOf(call))
                        .orElse(null) == com.legend.builtin.NativeFn.Verdict.ASSERT_EQUALS) {
            if (call.args().size() == 2) {
                Claim n = execRead(call.args(), true, "assertEquals", listenerOf(call), lets,
                        prefix, typed, call.info());
                return n.node() != null ? n : producerOver(call.args(), true, listenerOf(call), "assertEquals",
                        prefix, typed, call.info()).after(n);
            }
            // a caller's message: the base overload's node, the message the node states, as any assert's (the
            // planner reads it only where the assert fails)
            com.legend.compiler.spec.AssertMessages.Split split = com.legend.compiler.spec.AssertMessages.split(call,
                    specs);
            if (split == null) {
                return Claim.NONE;
            }
            Claim base = judgedOrNull(split.base(), lets, typed);
            return base.node() instanceof TypedJudgedAtEdge j ? Claim.of(messaged(j, split.message())) : base;
        }
        if (statement instanceof TypedUserCall root) {
            String fqn = root.callee().qualifiedName();
            if (com.legend.compiler.element.type.PlatformTypes.ASSERT_SAME_SQL.equals(fqn)) {
                return sameSql(root, lets, prefix, typed);
            }
            if (com.legend.compiler.element.type.PlatformTypes.ASSERT_EQUALS_DUAL_GOLDEN.equals(fqn)) {
                return dualGolden(root, lets, prefix, typed);
            }
        }
        return Claim.NONE;
    }

    /** {@code n} with the caller's {@code message}: the message the node states, which the planner plans as any
     *  assert's caller's message (read only where the assert fails; its failure is the message alone). */
    private static TypedJudgedAtEdge messaged(TypedJudgedAtEdge n, TypedSpec message) {
        if (n.message() != null) {
            throw new IllegalStateException(n.name() + ": a node with a caller's message already");
        }
        return new TypedJudgedAtEdge(n.name(), n.compared(), n.carried(), n.carriedLets(), message, n.context(),
                n.judgment(), n.info());
    }

    /** {@code assertEquals(golden, sqlRemoveFormatting($result))} (or {@code sql($result)}, or a plan text, or a text
     *  producer's equality): the frame's routes (the old arm's {@code tryArmExecRead}). */
    private static Claim execRead(List<TypedSpec> raw, boolean narrow, String name,
            String listenerName, List<TypedSpec> lets, List<TypedSpec> prefix,
            TypedQuery typed, com.legend.compiler.element.type.ExprType info) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        List<TypedSpec> args = narrow ? com.legend.compiler.spec.ExecuteChainAssembly.narrowSideStamps(raw, prefix,
                specs) : raw;
        if (SqlTextVerdicts.findProducer(args.get(0), prefix) != null
                || SqlTextVerdicts.findProducer(args.get(1), prefix) != null) {
            // a text producer's equality (assertSameSQL's String overload over a producer among them)
            return producerOver(raw, narrow, listenerName, name, prefix, typed, info);
        }
        TypedUserCall r0 = SqlTextVerdicts.findSqlRead(args.get(0), prefix);
        TypedUserCall r1 = SqlTextVerdicts.findSqlRead(args.get(1), prefix);
        if (r0 == null && r1 == null) {
            return planText(args, name, listenerName, prefix, typed, info);
        }
        if (r0 != null && r1 != null) {
            return Claim.declined("both sides read an execute's SQL");
        }
        TypedSpec oursSide = r0 != null ? args.get(0) : args.get(1);
        TypedSpec goldenSide = r0 != null ? args.get(1) : args.get(0);
        TypedUserCall read = java.util.Objects.requireNonNull(r0 != null ? r0 : r1);
        if (!aText(oursSide, true) || !aText(goldenSide, false)) {
            return Claim.declined("a side that is no text");
        }
        return routed(listenerName, name, goldenSide, read, false, lets, prefix, typed, info);
    }

    /**
     * An exec read's statement routes, as the old arm routed them ({@code SqlTextVerdicts.statementRoute}, the exec-read
     * and dual-golden tails): golden(k) for k below the frame query's statement lets is let k's own rows (but a
     * population golden at 0), golden(#lets) the main statement, a golden naming an in-list temp the main statement with
     * its population temp, a population golden over a to-many let that let's rows. The golden decides the route, so a
     * golden the program does not write as a literal is claimed only where no route depends on it. {@code stripFirst}:
     * the dual golden routes by its stripped golden.
     */
    private static Claim routed(String listenerName, String name,
            TypedSpec goldenSide, TypedUserCall read, boolean stripFirst, List<TypedSpec> lets,
            List<TypedSpec> prefix, TypedQuery typed, com.legend.compiler.element.type.ExprType info) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        TypedSpec resultArg = read.args().get(0);
        FrameRead found = frameOf(resultArg, lets, specs);
        TypedNativeCall ec = found.ec();
        if (ec == null) {
            // the reason the frame could not be read where one was named (a helper the inliner refuses), never
            // replaced by this more general one
            String why = found.why();
            return Claim.declined(why != null ? why : "an execute's SQL whose frame the door does not find");
        }
        Frame fm = frame(ec, prefix, specs);
        TypedPackageableRef mappingRef = ec.args().get(1) instanceof TypedPackageableRef mr ? mr : null;
        String golden = literal(goldenSide, prefix);
        int k = SqlTextVerdicts.readIndex(read);
        List<TypedLet> stmtLets = SqlTextVerdicts.statementLets(fm.query());
        boolean routeOnGolden = k > 0 || !stmtLets.isEmpty()
                || fm.query() instanceof TypedLambda ql && ql.body().size() >= 2;
        if (golden == null && routeOnGolden) {
            return Claim.declined("a golden that chooses the route, which the door does not read");
        }
        String g = golden == null ? null : stripFirst ? SqlTextReferee.stripChainedPlanWarning(golden) : golden;
        TypedLet let = null;
        if (g != null && SqlTextVerdicts.NAMED_IN_TEMP.matcher(g).find()) {
            let = null;
        } else if (k < stmtLets.size()) {
            if (!(k == 0 && g != null && SqlTextReferee.isPopulationGolden(g))) {
                let = stmtLets.get(k);
            }
        } else if (k != stmtLets.size()) {
            return Claim.NONE;
        }
        if (let != null) {
            if (mappingRef == null) {
                return Claim.NONE;
            }
            TypedSpec rows = SqlTextReferee.fromWrapped(let.value(), mappingRef, fm.context());
            Frame lf = new Frame(fm.mapping(), let.value().info().type()
                    instanceof com.legend.compiler.element.type.Type.ClassType ct ? ct.fqn() : null,
                    ReplayGates.of(let.value(), prefix), SqlTextReads.unpagedRead(rows),
                    fm.query(), fm.context());
            return node(listenerName, name, golden, goldenSide, true, rows, lf, prefix, List.of(), List.of(),
                    null, null, List.of(), typed, info);
        }
        SqlTextVerdicts.PopulationShape pop = g == null ? null
                : SqlTextVerdicts.populationShape(SqlTextReferee.stripChainedPlanWarning(g), fm.query());
        if (pop != null && pop.rowsRead() != null) {
            if (mappingRef == null) {
                return Claim.NONE;
            }
            TypedSpec rows = SqlTextReferee.fromWrapped(pop.rowsRead(), mappingRef, fm.context());
            Frame pf = new Frame(fm.mapping(), null, ReplayGates.of(pop.rowsRead(), prefix),
                    SqlTextReads.unpagedRead(rows), fm.query(), fm.context());
            return node(listenerName, name, golden, goldenSide, true, rows, pf, prefix, List.of(), List.of(),
                    null, null, List.of(), typed, info);
        }
        return node(listenerName, name, golden, goldenSide, true,
                com.legend.compiler.spec.AssertConditions.valuesRead(resultArg), fm, prefix, List.of(), List.of(),
                null, null, pop == null ? List.of() : pop.temps(), typed, info);
    }

    /** A plan's SQL text against its golden ({@code $plan.rootExecutionNode...sqlQuery}, the producer
     *  {@code executionPlan(...)} where the side stands or behind a helper the side calls; the old arm's
     *  {@code tryArmPlanText}): our rows the plan lambda's last statement under the referee's parameter bindings and its
     *  leading lets, which the node carries as the rows' lets; what the golden replays is derived from its text at the
     *  verdict. */
    private static Claim planText(List<TypedSpec> args, String name,
            String listenerName, List<TypedSpec> prefix, TypedQuery typed,
            com.legend.compiler.element.type.ExprType info) {
        TypedNativeCall q0 = SqlTextVerdicts.findPlanProducer(args.get(0), prefix);
        TypedNativeCall q1 = SqlTextVerdicts.findPlanProducer(args.get(1), prefix);
        List<TypedSpec> scope = prefix;
        String refused = null;
        if (q0 == null && q1 == null && "assertEquals".equals(name)) {
            SqlTextVerdicts.LookThrough l0 = SqlTextVerdicts.lookThrough(args.get(0), prefix, typed.specs());
            SqlTextVerdicts.LookThrough l1 = SqlTextVerdicts.lookThrough(args.get(1), prefix, typed.specs());
            q0 = l0 == null ? null : l0.producer();
            q1 = l1 == null ? null : l1.producer();
            refused = l0 != null && l0.why() != null ? l0.why() : l1 != null ? l1.why() : null;
        }
        if ((q0 == null) == (q1 == null)) {
            return q0 != null ? Claim.declined("both sides read a plan's text")
                    : refused != null ? Claim.declined(refused) : Claim.NONE;
        }
        TypedSpec actualSide = q0 != null ? args.get(0) : args.get(1);
        TypedSpec goldenSide = q0 != null ? args.get(1) : args.get(0);
        TypedNativeCall producer = SqlTextVerdicts.findPlanProducer(actualSide, prefix);
        if (producer == null) {
            SqlTextVerdicts.LookThrough lt = SqlTextVerdicts.lookThrough(actualSide, prefix, typed.specs());
            if (lt == null) {
                return Claim.NONE;
            }
            TypedNativeCall through = lt.producer();
            if (through == null) {
                return Claim.declined(java.util.Objects.requireNonNull(lt.why()));
            }
            producer = through;
            scope = lt.scope();
        }
        if (producer.args().isEmpty() || !aText(goldenSide, false) || !aText(actualSide, true)) {
            return Claim.declined("a plan's text against a side that is no text");
        }
        TypedSpec lamArg = producer.args().get(0);
        if (lamArg instanceof com.legend.compiler.spec.typed.TypedVariable lv) {
            TypedLet tl = com.legend.compiler.spec.typed.Lets.binding(scope, lv.name());
            if (tl != null) {
                lamArg = tl.value();
            }
        }
        if (!(lamArg instanceof TypedLambda lam) || lam.body().isEmpty()) {
            return Claim.declined("a plan of no written lambda");
        }
        SqlTextReferee.PlanBindings bindings = SqlTextReferee.refereeBindings(lam);
        if (bindings == null) {
            return Claim.declined("a plan whose parameters the referee cannot bind");
        }
        TypedPackageableRef mapping = producer.args().size() >= 2
                && producer.args().get(1) instanceof TypedPackageableRef m ? m : null;
        com.legend.compiler.spec.typed.ExecutionContext planCtx = producer.args().size() >= 3
                ? com.legend.edge.RuntimeContexts.boundContext(producer.args().get(2), scope, typed.specs())
                : com.legend.compiler.spec.typed.ExecutionContext.NONE;
        // the rows' lets: the scope's own where a helper was read through (its lets substituted forward), the
        // referee's bindings, the plan lambda's leading statements
        List<TypedSpec> carriedLets = new ArrayList<>();
        if (scope != prefix) {
            carriedLets.addAll(scope);
        }
        carriedLets.addAll(bindings.lets());
        carriedLets.addAll(lam.body().subList(0, lam.body().size() - 1));
        List<TypedSpec> bound = new ArrayList<>(scope);
        bound.addAll(bindings.lets());
        bound.addAll(lam.body().subList(0, lam.body().size() - 1));
        TypedSpec last = lam.body().get(lam.body().size() - 1);
        TypedSpec read = mapping == null ? last : SqlTextReferee.fromWrapped(last, mapping, planCtx);
        Frame fm = new Frame(mapping == null ? null : mapping.fullPath(), SqlTextVerdicts.rootClassFqn(lam),
                ReplayGates.of(last, bound), SqlTextReads.unpagedRead(read), lam,
                frameContext(read));
        return node(listenerName, name, literal(goldenSide, prefix), goldenSide, false, read, fm, scope,
                carriedLets.subList(scope != prefix ? scope.size() : 0, carriedLets.size()), carriedLets, bindings,
                null, List.of(), typed, info);
    }

    /** The context of a read's outermost {@code from} (the old arm's {@code frameZone}'s carrier), or none. */
    private static com.legend.compiler.spec.typed.ExecutionContext frameContext(TypedSpec read) {
        var froms = com.legend.compiler.spec.typed.ExecutionContext.froms(read);
        return froms.isEmpty() ? com.legend.compiler.spec.typed.ExecutionContext.NONE : froms.get(0).context();
    }

    private static String listenerOf(TypedSpec call) {
        return com.legend.builtin.Comparisons.name(
                java.util.Objects.requireNonNull(com.legend.compiler.spec.typed.Calls.calleeOf(call)));
    }

    /**
     * A text producer's equality ({@code toSQLString} and its kin; the old arm's {@code tryArm}) over {@code raw}: the
     * dialect written as an enumeration's value, or read off a runtime as the old arm read it -- the node's sides then
     * planned under that runtime's frame ({@link TypedJudgedAtEdge#context}); the query of one statement or of several,
     * its leading statements the rows' lets and, where one of them is a store-backed let, the first such let's rows (the
     * old arm's let0 route); a dialect the reference cannot replay the old arm's foreign-dialect residue: no rows read.
     */
    private static Claim producerOver(List<TypedSpec> raw, boolean narrow, String listenerName,
            String name, List<TypedSpec> prefix, TypedQuery typed,
            com.legend.compiler.element.type.ExprType info) {
        com.legend.compiler.spec.SpecCompiler specs = typed.specs();
        List<TypedSpec> args = narrow ? com.legend.compiler.spec.ExecuteChainAssembly.narrowSideStamps(raw, prefix,
                specs) : raw;
        if (args.size() != 2) {
            return Claim.NONE;
        }
        com.legend.compiler.spec.NativeDispatch.RoutineCall p0 = SqlTextVerdicts.findProducer(args.get(0), prefix);
        com.legend.compiler.spec.NativeDispatch.RoutineCall p1 = SqlTextVerdicts.findProducer(args.get(1), prefix);
        if ((p0 == null) == (p1 == null)) {
            return Claim.NONE;
        }
        TypedSpec oursSide = p0 != null ? args.get(0) : args.get(1);
        TypedSpec goldenSide = p0 != null ? args.get(1) : args.get(0);
        com.legend.compiler.spec.NativeDispatch.RoutineCall producer = p0 != null ? p0 : p1;
        com.legend.edge.SqlTextInputs in = com.legend.edge.SqlTextInputs.of(producer, prefix);
        TypedSpec lamArg = in == null ? null : com.legend.compiler.spec.typed.Lets.bound(in.query(), prefix);
        if (in == null || !(lamArg instanceof TypedLambda lam) || lam.body().isEmpty()
                || !(in.mapping() instanceof TypedPackageableRef mapping)
                || !aText(goldenSide, false) || !aText(oursSide, true)) {
            return Claim.NONE;
        }
        String dialect;
        com.legend.compiler.spec.typed.ExecutionContext frame = null;
        if (in.dialect() instanceof com.legend.compiler.spec.typed.TypedEnumValue db) {
            dialect = db.value();
        } else {
            // the runtime overload: the dialect and the frame read off the runtime, as the old arm read them
            if (in.runtime() == null) {
                return Claim.NONE;
            }
            TypedSpec rt = com.legend.compiler.spec.typed.Lets.bound(in.runtime(), prefix);
            rt = new com.legend.compiler.spec.UserCallInliner(specs).inlineBody(List.of(rt)).get(0);
            frame = com.legend.compiler.spec.typed.ExecutionContext.reader()
                    .bind(v -> com.legend.compiler.spec.typed.Lets.bound(v, prefix))
                    .read(java.util.Optional.empty(), rt);
            dialect = frame.databaseType() == null ? "unresolved" : frame.databaseType();
        }
        // the referee's database named by its owner, the test runner's referee copy (public; the dialect-leak guard
        // keeps a database's name with its owners)
        String contract = com.legend.testplan.RefereeCopy.DATABASE.name().equals(dialect) ? null : dialect;
        com.legend.compiler.spec.typed.ExecutionContext base = frame == null
                ? com.legend.compiler.spec.typed.ExecutionContext.NONE : frame;
        com.legend.compiler.spec.typed.ExecutionContext legCtx =
                SqlTextVerdicts.TO_NON_EXECUTABLE_SQL_STRING.equals(producer.fqn()) ? nonExecutable(base) : base;
        List<TypedSpec> lamLets = lam.body().subList(0, lam.body().size() - 1);
        List<TypedLet> stmtLets = SqlTextVerdicts.statementLets(lam);
        String golden = literal(goldenSide, prefix);
        TypedSpec rowsQuery;
        String cls;
        if (!stmtLets.isEmpty()) {
            if (golden == null || SqlTextReferee.isPopulationGolden(SqlTextReferee.stripChainedPlanWarning(golden))) {
                return Claim.NONE;
            }
            TypedLet let0 = stmtLets.get(0);
            rowsQuery = let0.value();
            cls = let0.value().info().type() instanceof com.legend.compiler.element.type.Type.ClassType ct
                    ? ct.fqn() : null;
        } else {
            rowsQuery = lam.body().get(lam.body().size() - 1);
            cls = SqlTextVerdicts.rootClassFqn(lam);
        }
        List<TypedSpec> lamPrefix = new ArrayList<>(prefix);
        lamPrefix.addAll(lamLets);
        TypedSpec rowsRead = SqlTextReferee.fromWrapped(rowsQuery, mapping, legCtx);
        Frame fm = new Frame(mapping.fullPath(), cls, ReplayGates.of(rowsQuery, lamPrefix),
                SqlTextReads.unpagedRead(rowsRead), lam, legCtx);
        return node(listenerName, name, golden, goldenSide, true, rowsRead, fm, prefix, lamLets, lamLets,
                null, contract, List.of(), typed, info, frame);
    }

    /** {@code base} with legend-engine's nonExecutable post-processor installed (the old arm's {@code legContext}).
     *  NOT A FLAG BY WHO IS ASKING (the orchestrator's ruling on the build's item 7, 2026-12-04): legend-engine DEFINES
     *  {@code toNonExecutableSQLString} as {@code toSQLString} under the program-level post-processor
     *  {@code nonExecutable} ({@code toSQLString.pure:83-86}). The door's rewrite writes the program that definition
     *  denotes -- its rows under that post-processor: none -- on the typed tree's own context, exactly as the
     *  type-checker writes it for a program whose own connection installs the post-processor
     *  ({@code ContextReading.postProcessors}); the planner's pass ({@code SqlPostProcessors.nonExecutable}) is the
     *  product's, for any such program, and knows no door. One corpus test reaches it,
     *  {@code testNonExecutableSQLString}, an empty-against-empty match, reported apart; without it that test fails on
     *  both lanes and nothing else moves (measured). The purer home, the type-checker writing the function as its
     *  definition, is a recorded follow-up, not built: after build 3 {@code toSQLString} has no value in any edition,
     *  so the definition has nothing to stand on outside an assert the door claims. */
    private static com.legend.compiler.spec.typed.ExecutionContext nonExecutable(
            com.legend.compiler.spec.typed.ExecutionContext base) {
        return base.postProcessors().nonExecutable() ? base : new com.legend.compiler.spec.typed.ExecutionContext(
                base.mapping(), base.runtime(), base.chainMappings(), base.jsonSources(), base.sqlSetups(),
                base.csvSetups(), base.timeZone(), base.databaseType(), base.driverTablePk(), base.importDataFlowColumns(),
                new com.legend.compiler.spec.typed.ExecutionContext.PostProcessors(base.postProcessors().tableReplace(),
                        base.postProcessors().extractCtes(), true), base.features());
    }

    /** {@code assertSameSQL(golden, $result)}, its Result actual read as {@code sqlRemoveFormatting($result)} (the old
     *  arm's {@code tryArmSameSql}; its golden not stripped); the String overload the exec read's routes. */
    private static Claim sameSql(TypedUserCall root, List<TypedSpec> lets, List<TypedSpec> prefix,
            TypedQuery typed) {
        if (root.args().size() != 2) {
            return Claim.NONE;
        }
        TypedSpec goldenSide = root.args().get(0);
        TypedSpec resultArg = root.args().get(1);
        if (resultArg.info().type() == com.legend.compiler.element.type.Type.Primitive.STRING) {
            return execRead(root.args(), false, "assertSameSQL",
                    com.legend.builtin.Comparisons.name(root.callee().qualifiedName()), lets, prefix, typed, root.info());
        }
        if (!aText(goldenSide, false)) {
            return Claim.NONE;
        }
        TypedSpec strip = SqlTextReferee.sqlStripRead(resultArg, typed.context());
        FrameRead found = frameOf(resultArg, lets, typed.specs());
        TypedNativeCall ec = found.ec();
        if (strip == null || !aText(strip, true) || ec == null) {
            String why = found.why();
            return why != null ? Claim.declined(why) : Claim.NONE;
        }
        Frame fm = frame(ec, prefix, typed.specs());
        return node(com.legend.builtin.Comparisons.name(root.callee().qualifiedName()), "assertSameSQL",
                literal(goldenSide, prefix), goldenSide, false,
                com.legend.compiler.spec.AssertConditions.valuesRead(resultArg), fm, prefix, List.of(), List.of(),
                null, null, List.of(), typed, root.info());
    }

    /** {@code assertEqualsH2Compatible(legacy, upgraded, actual)} (the old arm's {@code tryArmDualGolden}: the upgraded
     *  golden): over an exec read, every route the old arm's dual golden took (routed by the stripped golden); over a
     *  text producer, the function's own meaning {@code assertEquals(upgraded, actual)}, whose node is the producer's,
     *  reported under the call written. */
    private static Claim dualGolden(TypedUserCall root, List<TypedSpec> lets, List<TypedSpec> prefix,
            TypedQuery typed) {
        if (root.args().size() != 3) {
            return Claim.NONE;
        }
        TypedSpec goldenSide = root.args().get(1);
        TypedSpec actualSide = root.args().get(2);
        if (actualSide.info().type() != com.legend.compiler.element.type.Type.Primitive.STRING
                || !aText(goldenSide, false) || !aText(actualSide, true)) {
            return Claim.declined("a dual golden against a side that is no text");
        }
        String listenerName = com.legend.builtin.Comparisons.name(root.callee().qualifiedName());
        TypedUserCall read = SqlTextVerdicts.findSqlRead(actualSide, prefix);
        if (read == null && SqlTextVerdicts.findProducer(actualSide, prefix) != null) {
            return producerOver(List.of(goldenSide, actualSide), true, listenerName, "assertEquals",
                    prefix, typed, root.info());
        }
        if (read == null) {
            // a plan handle's SQL bound by a let, or any text the door reads no rows of (the orchestrator's ruling,
            // 2026-12-04: stays unclaimed, counted by its reason)
            return Claim.declined("a dual golden over a text the door reads no rows of");
        }
        return routed(listenerName, "assertEqualsH2Compatible", goldenSide, read, true, lets, prefix, typed,
                root.info());
    }

    /** Whether {@code side} is a text the old arm read: a String to one, or for our text an Any to one. */
    private static boolean aText(TypedSpec side, boolean ours) {
        com.legend.compiler.element.type.Type t = side.info().type();
        return (t == com.legend.compiler.element.type.Type.Primitive.STRING
                || ours && com.legend.compiler.element.type.PlatformTypes.isAny(t))
                && side.info().multiplicity() instanceof com.legend.compiler.element.type.Multiplicity.Bounded b
                && b.isToOne();
    }

    /** The golden where the program writes it as a literal, or a let of one; null otherwise. */
    private static @Nullable String literal(TypedSpec goldenSide, List<TypedSpec> prefix) {
        TypedSpec g = goldenSide instanceof com.legend.compiler.spec.typed.TypedVariable
                ? com.legend.compiler.spec.typed.Lets.bound(goldenSide, prefix) : goldenSide;
        return g instanceof TypedCString gs ? gs.value() : null;
    }

    /** The {@code execute(...)} a frame variable names: the frame let as the program writes it, through another let
     *  (a helper the body holds inlined: its own frame let), or through a helper's call read by the product's inliner
     *  (as the print door reads a helper, B8); where the inliner refuses that helper by name, why; {@link
     *  FrameRead#NONE} where the variable names no {@code execute(...)}. */
    private static FrameRead frameOf(TypedSpec resultArg, List<TypedSpec> lets,
            com.legend.compiler.spec.SpecCompiler specs) {
        if (!(resultArg instanceof com.legend.compiler.spec.typed.TypedVariable rv)) {
            return FrameRead.NONE;
        }
        TypedLet frameLet = com.legend.compiler.spec.typed.Lets.binding(lets, rv.name());
        TypedSpec rhs = frameLet == null ? null : rhs(frameLet);
        if (rhs instanceof com.legend.compiler.spec.typed.TypedVariable) {
            TypedSpec b = com.legend.compiler.spec.typed.Lets.bound(rhs, lets);
            if (b instanceof TypedNativeCall) {
                rhs = b;
            }
        }
        if (rhs instanceof TypedUserCall helper) {
            Claim read = helperFrame(helper, lets, specs);
            String why = read.why();
            if (why != null) {
                return new FrameRead(null, why);
            }
            rhs = read.node();
        }
        return rhs instanceof TypedNativeCall ec
                && com.legend.builtin.NativeFn.Handle.isExecute(ec.callee().id()) && ec.args().size() >= 2
                ? new FrameRead(ec, null) : FrameRead.NONE;
    }

    /** The value a helper's call answers, read through the product's inliner, as the claim's node (its caller,
     *  {@link #frameOf}, asks whether it is an {@code execute(...)}); where the inliner refuses the helper by name, why
     *  ({@link Claim#declined}). */
    private static Claim helperFrame(TypedUserCall helper, List<TypedSpec> lets,
            com.legend.compiler.spec.SpecCompiler specs) {
        List<TypedSpec> inlined;
        try {
            List<TypedSpec> program = new ArrayList<>(lets);
            program.add(helper);
            inlined = new com.legend.compiler.spec.UserCallInliner(specs).inlineBody(program);
        } catch (com.legend.error.LegendCompileException | com.legend.error.NotImplementedException refused) {
            // the inliner refused the helper by name: the assert unclaimed for that reason, counted (fix 8)
            return Claim.declined("a helper the inliner refuses (" + refused.getClass().getSimpleName() + ")");
        }
        TypedSpec last = inlined.get(inlined.size() - 1);
        TypedSpec v = com.legend.compiler.spec.typed.Lets.bound(last, inlined.subList(0, inlined.size() - 1));
        while (v instanceof com.legend.compiler.spec.typed.TypedFrom f) {
            v = f.source();
        }
        return v == null ? Claim.NONE : Claim.of(v);
    }

    /** The node: the golden compared (its literal where the door read one, stripped where the old arm stripped it); our
     *  rows and a paged chain's population carried, after {@code carriedLets}; the door's record. */
    private static Claim node(String listenerName, String name, @Nullable String golden,
            TypedSpec goldenSide, boolean strip, TypedSpec rowsRead, Frame fm, List<TypedSpec> prefix,
            List<TypedSpec> seedLetsAfter, List<TypedSpec> carriedLets, SqlTextReferee.@Nullable PlanBindings plan,
            @Nullable String contract, List<Appeal.TempTable> temps, TypedQuery typed,
            com.legend.compiler.element.type.ExprType info) {
        return node(listenerName, name, golden, goldenSide, strip, rowsRead, fm, prefix, seedLetsAfter,
                carriedLets, plan, contract, temps, typed, info, null);
    }

    private static Claim node(String listenerName, String name, @Nullable String golden,
            TypedSpec goldenSide, boolean strip, TypedSpec rowsRead, Frame fm, List<TypedSpec> prefix,
            List<TypedSpec> seedLetsAfter, List<TypedSpec> carriedLets, SqlTextReferee.@Nullable PlanBindings plan,
            @Nullable String contract, List<Appeal.TempTable> temps, TypedQuery typed,
            com.legend.compiler.element.type.ExprType info,
            com.legend.compiler.spec.typed.@Nullable ExecutionContext context) {
        String g = golden == null ? null : strip ? SqlTextReferee.stripChainedPlanWarning(golden) : golden;
        List<TypedSpec> carried = new ArrayList<>(2);
        boolean population = false;
        if (contract == null) {
            // a dialect the reference cannot replay reads no rows: nothing to compare them with
            carried.add(rowsRead);
            if (fm.populationRead() != null) {
                carried.add(fm.populationRead());
                population = true;
            }
        }
        List<TypedSpec> seedLets = new ArrayList<>(prefix);
        seedLets.addAll(seedLetsAfter);
        SqlTextVerdicts.InListSeed seed = fm.query() == null ? null
                : SqlTextVerdicts.inListSeed(fm.query(), seedLets, fm.context().timeZone());
        Judged judged = new Judged(name, g, strip, population, fm.mapping(), fm.cls(),
                fm.gates().extentSubset(), fm.gates().ordered(), fm.gates().sortKeys(),
                seed == null ? null : new Appeal.InListSeed(seed.kind(), seed.values(), seed.zone()),
                Appeal.Enums.of(enumsOf(typed.context(), fm.mapping(), fm.cls(), fm.query())),
                propertyTypesOf(typed.context(), fm.cls(), fm.query(), rowsRead),
                plan == null ? null : plan.spellings(), plan == null ? null : plan.lists(), contract, temps);
        TypedSpec goldenOf = g == null ? goldenSide : SqlTextReferee.text(g);
        return Claim.of(new TypedJudgedAtEdge(listenerName, List.of(goldenOf), carried,
                contract == null ? carriedLets : List.of(), null, context, judged, info));
    }

    /** The frame facts the old arm read off the frame's {@code execute(...)} ({@code
     *  SqlTextVerdicts.frameMappingAndClass}), read off the frame let as the program writes it. */
    private record Frame(@Nullable String mapping, @Nullable String cls, ReplayGates gates,
            @Nullable TypedSpec populationRead, @Nullable TypedSpec query,
            com.legend.compiler.spec.typed.ExecutionContext context) {
    }

    private static Frame frame(TypedNativeCall ec, List<TypedSpec> prefix, com.legend.compiler.spec.SpecCompiler specs) {
        String mapping = ec.args().get(1) instanceof TypedPackageableRef m ? m.fullPath() : null;
        TypedSpec lamArg = com.legend.compiler.spec.typed.Lets.bound(ec.args().get(0), prefix);
        String cls = lamArg instanceof TypedLambda lam && !lam.body().isEmpty()
                ? SqlTextVerdicts.rootClassFqn(lam) : null;
        TypedPackageableRef mappingRef = ec.args().get(1) instanceof TypedPackageableRef mr ? mr : null;
        com.legend.compiler.spec.typed.ExecutionContext context = ec.args().size() >= 3
                ? com.legend.edge.RuntimeContexts.boundContext(ec.args().get(2), prefix, specs)
                : com.legend.compiler.spec.typed.ExecutionContext.NONE;
        TypedSpec chain = lamArg instanceof TypedLambda lam2 && !lam2.body().isEmpty()
                ? lam2.body().get(lam2.body().size() - 1) : null;
        ReplayGates gates = chain != null ? ReplayGates.of(chain, prefix) : ReplayGates.NONE;
        TypedSpec populationRead = chain != null && mappingRef != null
                ? SqlTextReads.unpagedRead(SqlTextReferee.fromWrapped(chain, mappingRef,
                        context))
                : null;
        return new Frame(mapping, cls, gates, populationRead, lamArg, context);
    }

    /** The enumerations our rows may hold, decoded under {@code mapping}: every enumeration type the frame's query
     *  names, and the root class's enumeration properties ({@code JudgmentFacts.enumsOf} over those types). */
    private static com.legend.testexecutionplan.EnumFacts enumsOf(com.legend.compiler.element.ModelContext ctx,
            @Nullable String mapping, @Nullable String cls, @Nullable TypedSpec query) {
        Set<String> types = new LinkedHashSet<>();
        if (query != null) {
            java.util.ArrayDeque<TypedSpec> work = new java.util.ArrayDeque<>();
            work.add(query);
            while (!work.isEmpty()) {
                TypedSpec n = work.poll();
                collectEnums(n.info().type(), types);
                work.addAll(n.children());
            }
        }
        return SqlTextReads.enumsOf(ctx, mapping, cls, types);
    }

    /** The declared property types ({@link Appeal.PropertyTypes}) of every class the frame's query and our rows read
     *  name -- an object graph's rows are instances of one of them, which the referee finds by the graph's own type --
     *  each class's own properties, then each superclass's, a derived class's name winning, and the milestoning dates
     *  Pure generates on a temporal class. A class the model does not hold fails by name. With them, the columns that
     *  read a String-declared stored property straight from the store: an object graph's such properties, and a
     *  projection's column whose lambda ends in such a read. */
    private static Appeal.PropertyTypes propertyTypesOf(com.legend.compiler.element.ModelContext ctx,
            @Nullable String frameClass, @Nullable TypedSpec query, TypedSpec rowsRead) {
        Set<String> named = new LinkedHashSet<>();
        if (frameClass != null) {
            named.add(frameClass);
        }
        List<String> storedReads = new ArrayList<>();
        java.util.ArrayDeque<TypedSpec> nodes = new java.util.ArrayDeque<>();
        nodes.add(rowsRead);
        if (query != null) {
            nodes.add(query);
        }
        while (!nodes.isEmpty()) {
            TypedSpec n = nodes.poll();
            classesOf(n.info().type(), named);
            if (n instanceof com.legend.compiler.spec.typed.TypedProject tp) {
                // a projection's column whose lambda reads a String-declared stored property straight from the store
                for (com.legend.compiler.spec.typed.TypedFuncCol col : tp.columns()) {
                    List<TypedSpec> body = col.fn().body();
                    if (!body.isEmpty() && body.get(body.size() - 1)
                            instanceof com.legend.compiler.spec.typed.TypedPropertyAccess pa
                            && pa.source().info().type()
                                    instanceof com.legend.compiler.element.type.Type.ClassType owner
                            && ctx.findProperty(owner.fqn(), pa.property()).filter(
                                    SqlTextAtTheDoor::stringStored).isPresent()) {
                        storedReads.add(col.name());
                    }
                }
            }
            nodes.addAll(n.children());
        }
        Map<String, Map<String, String>> classes = new java.util.LinkedHashMap<>();
        for (String cls : named) {
            Map<String, String> out = new java.util.LinkedHashMap<>();
            java.util.ArrayDeque<String> work = new java.util.ArrayDeque<>(List.of(cls));
            Set<String> seen = new java.util.HashSet<>();
            while (!work.isEmpty()) {
                String fqn = work.poll();
                if (!seen.add(fqn)) {
                    continue;
                }
                com.legend.compiler.element.TypedClass c = ctx.findClass(fqn).orElseThrow(() ->
                        new IllegalStateException("the door's class '" + fqn + "' is not in the model"));
                for (com.legend.compiler.element.Property p : c.properties()) {
                    if (out.putIfAbsent(p.name(), p.type().typeName()) == null && stringStored(p)
                            && !storedReads.contains(p.name())) {
                        storedReads.add(p.name());   // an object graph's property, read straight from the store
                    }
                }
                work.addAll(c.superClassFqns());
            }
            // the milestoning dates Pure generates on a temporal class (businessDate, processingDate): its members too
            for (String generated : List.of("businessDate", "processingDate")) {
                com.legend.compiler.element.type.ExprType member =
                        com.legend.compiler.element.Temporal.generatedMember(ctx, cls, generated);
                if (member != null) {
                    out.putIfAbsent(generated, member.type().typeName());
                }
            }
            classes.put(cls, out);
        }
        return new Appeal.PropertyTypes(classes, storedReads);
    }

    /** Each class {@code t} names, through a generic's arguments, a function's parameters and result, and a relation's
     *  columns. */
    private static void classesOf(com.legend.compiler.element.type.@Nullable Type t, Set<String> out) {
        switch (t) {
            case com.legend.compiler.element.type.Type.ClassType c -> out.add(c.fqn());
            case com.legend.compiler.element.type.Type.GenericType g -> g.arguments().forEach(a -> classesOf(a, out));
            case com.legend.compiler.element.type.Type.FunctionType f -> {
                f.params().forEach(p -> classesOf(p.type(), out));
                classesOf(f.result().type(), out);
            }
            case com.legend.compiler.element.type.Type.RelationType r -> r.columns().forEach(c -> classesOf(c.type(), out));
            case null, default -> {
                // a primitive, an enumeration, a type variable: no class
            }
        }
    }

    /** Whether {@code p} is a stored property declared a String: its read is a column's value. */
    private static boolean stringStored(com.legend.compiler.element.Property p) {
        return p instanceof com.legend.compiler.element.Property.Stored
                && p.type() == com.legend.compiler.element.type.Type.Primitive.STRING;
    }

    private static void collectEnums(com.legend.compiler.element.type.@Nullable Type t, Set<String> out) {
        if (t instanceof com.legend.compiler.element.type.Type.EnumType e) {
            out.add(e.fqn());
        } else if (t instanceof com.legend.compiler.element.type.Type.RelationType r) {
            for (var c : r.columns()) {
                collectEnums(c.type(), out);
            }
        }
    }

    /**
     * THE VERDICT OF A DOOR'S SQL-TEXT ASSERT, at its step, over its typed sides -- the golden, the caller's message
     * where the assert carries one, our rows, and the page population where the chain is paged: the rows always decide
     * (the user's ruling of 2026-12-04: "Even if the texts are equal, I don't mind always running the sql for row match
     * no matter if equal or not"); no text of ours is written (the user's ruling of the same day), so a replay the
     * referee declines, rows that cannot be planned and a dialect the reference cannot replay each fail the assert in
     * the harness's words. (A messaged assert's failure is the caller's message alone: the planner's wrapper.)
     */
    static com.legend.testexecutionplan.TypedSide judged(Judged d, HostJudgment.EdgeJudged j,
            List<com.legend.testexecutionplan.TypedSide> sides, @Nullable SqlReplayReferee referee,
            com.legend.testexecutionplan.@Nullable AssertListener listener) {
        int carried = d.contract() != null ? 0 : d.population() ? 2 : 1;
        if (j.reads().size() != carried) {
            throw new IllegalStateException(d.name() + ": the plan carries " + j.reads().size() + " of the assert's "
                    + carried + " rows sides");
        }
        for (HostJudgment.CarriedRead r : j.reads()) {
            // each carried side's index names a side of this verdict after the golden, never the golden itself or past
            // the verdict's sides (the build's audit, 2026-12-04: the count alone was checked)
            if (r.side() != null && (r.side() < 1 || r.side() >= sides.size())) {
                throw new IllegalStateException(d.name() + ": a carried side at " + r.side() + ", outside the verdict's "
                        + sides.size() + " sides after the golden");
            }
        }
        String read = SqlTextReferee.scalarString(sides.get(0));
        if (read == null || d.golden() != null && !d.golden().equals(read)) {
            throw new IllegalStateException(d.name() + ": the verdict step's golden is not the golden the door read");
        }
        String golden = d.strip() ? SqlTextReferee.stripChainedPlanWarning(read) : read;
        String failure = failure(d, j, sides, golden, referee, listener);
        // (a caller's message is the planner's own lazy wrapper around this judgment: where the assert fails, its
        // failure is the caller's message alone, as upstream raises it -- the build's audit, 2026-12-04)
        return failure == null ? com.legend.testexecutionplan.Verdicts.ok() : SqlTextReferee.fail(failure);
    }

    /** Why the door's assert {@code d} fails, or null where it holds. */
    private static @Nullable String failure(Judged d, HostJudgment.EdgeJudged j,
            List<com.legend.testexecutionplan.TypedSide> sides, String golden, @Nullable SqlReplayReferee referee,
            com.legend.testexecutionplan.@Nullable AssertListener listener) {
        if (d.contract() != null) {
            // the old arm's foreign-dialect residue (its "foreign-dialect:" decline): no reference database replays
            // the dialect, and no text of ours is written
            SqlTextRuns.declinedTo(listener, d.name(), "foreign-dialect:" + d.contract());
            return d.name() + " (sql-text, " + d.contract() + " — no reference database replays this dialect, and no"
                    + " text of ours is written)";
        }
        HostJudgment.CarriedRead rows = j.reads().get(0);
        if (rows.side() == null) {
            // our rows could not be planned, by an error of a listed class: handed over as its record, the old arm's
            // rows-underivable decline
            RuntimeException e = com.legend.testexecutionplan.Failures.raised(
                    java.util.Objects.requireNonNull(rows.failure(), "a carried side planned or failed"));
            SqlTextRuns.declinedTo(listener, d.name(), "rows-underivable");
            return d.name() + " (sql-text, rows underivable — " + e.getClass().getSimpleName() + ": "
                    + com.legend.edge.PureMessages.compile(e) + ")";
        }
        com.legend.testexecutionplan.TypedSide population = null;
        if (d.population()) {
            HostJudgment.CarriedRead p = j.reads().get(1);
            if (p.side() == null) {
                // the population's planning failed: a fault, as the old arm read it
                throw com.legend.testexecutionplan.Failures.raised(
                        java.util.Objects.requireNonNull(p.failure(), "a carried side planned or failed"));
            }
            population = sides.get(p.side());
        }
        com.legend.testexecutionplan.TypedSide ourRows = sides.get(rows.side());
        enumsHeld(d, ourRows);
        // what the golden replays, for a plan's text: its holes filled with the referee's bindings, in the holes' names'
        // order whatever map holds them -- one SQL node replays itself, a plan of several or a template operation is the
        // referee's plan replay
        String replaySql = null;
        String goldenPlan = null;
        if (d.spellings() != null) {
            String filled = golden;
            for (var e : new java.util.TreeMap<>(d.spellings()).entrySet()) {
                filled = filled.replace("${" + e.getKey() + "}", e.getValue());
            }
            replaySql = filled.contains("${") ? null : SqlTextVerdicts.planReplaySql(filled);
            goldenPlan = replaySql == null ? golden : null;
        }
        return SqlTextRuns.rowsAtTheDoor(d, j.on(), golden, replaySql, goldenPlan, referee, listener, ourRows,
                population);
    }

    /** The referee reads a column as an enumeration only where its type is in the door's set, so a column of our rows
     *  typed by a qualified name the set does not hold (an enumeration the door's superset missed, or a class) fails by
     *  name here, never read as no enumeration (the audit of spike E). A graph's rows carry no columns to decode. */
    private static void enumsHeld(Judged d, com.legend.testexecutionplan.TypedSide ourRows) {
        if (ourRows instanceof com.legend.testexecutionplan.TypedSide.Graph) {
            return;
        }
        for (var c : ourRows.columns()) {
            String type = c.pureType();
            if (type != null && type.contains("::") && !d.enums().enums().contains(type)) {
                throw new IllegalStateException(d.name() + " (sql-text): our rows' column '" + c.name() + "' is typed by '"
                        + type + "', which the door's enumerations do not hold (an enumeration the door missed, or a"
                        + " class): the referee would read it as no enumeration");
            }
        }
    }
}
