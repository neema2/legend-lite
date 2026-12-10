package com.legend.compiler;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaConstructorCall;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * THE REBUILDERS KEEP EVERY COMPONENT (the NameResolver drops, 2026-12-10, after heavy failures A3): a class or method
 * listed in {@link #REBUILDERS} rebuilds a record only to change some of its components (a resolved name, substituted
 * children), so every record it makes is made by that record's CANONICAL constructor, each component passed. A
 * convenience constructor defaults the components it does not take -- the shape of every drop found (a primitive's and
 * a class's type variables, a constraint's externalId, owner and span, an embedded mapping's primary key, the parsed
 * model's unclaimed sections and spans, a node's span) -- so it is refused here, for every record type a listed
 * rebuilder constructs DIRECTLY ({@code new X(...)}, in the class, its nested classes and its lambdas), a new record
 * type included: the calls are read from the bytecode, never kept by hand.
 *
 * <p><b>A NEW REBUILDER IS ADDED TO {@link #REBUILDERS}</b>, with a line saying why it rebuilds. The list is the
 * classes and methods that rebuild trees, not every class that constructs a record: a fresh construction (synthesis,
 * a parser's output) defaults what it has no value for, and a whole-core rule cannot tell the two apart from the
 * bytecode (core's product classes make some 8,700 convenience-constructor calls, measured 2026-12-10).
 *
 * <p>What it cannot see, held by behavioural tests instead (NameResolverTest, RebuildersKeepEveryComponentTest): a
 * canonical call passed a literal default in place of the old component (a {@code null} span), a record another
 * class's with...() method rebuilds, a constructor reference ({@code X::new}), and a component passed through
 * unresolved (a class's own type variables were).
 */
class RebuildGuardTest {

    /** A rebuilder: a class (all its methods, its nested classes and lambdas) or the named methods of one. */
    private record Rebuilder(String ownerName, Set<String> methods, String why) {
        Class<?> owner() {
            try {
                return Class.forName(ownerName, false, RebuildGuardTest.class.getClassLoader());
            } catch (ClassNotFoundException e) {
                throw new AssertionError("a listed rebuilder exists: " + ownerName, e);
            }
        }

        boolean covers(JavaConstructorCall call) {
            String origin = call.getOriginOwner().getName();
            if (!origin.equals(ownerName) && !origin.startsWith(ownerName + "$")) {
                return false;
            }
            String m = call.getOrigin().getName();
            return methods.isEmpty() || methods.stream().anyMatch(x -> m.equals(x) || m.startsWith("lambda$" + x + "$"));
        }
    }

    private static final List<Rebuilder> REBUILDERS = List.of(
            new Rebuilder("com.legend.compiler.NameResolver", Set.of(),
                    "phase D: every element and expression, rebuilt with its names resolved"),
            new Rebuilder("com.legend.compiler.spec.SourceSubst", Set.of(),
                    "a body with its parameters and lets substituted (inlining, validate's desugar)"),
            new Rebuilder("com.legend.protocol.spec.ValueSpecification", Set.of("withChildren"),
                    "a node with new children, every other component kept"),
            new Rebuilder("com.legend.normalizer.StoreSubstitutionRewrite", Set.of(),
                    "an included mapping with its stores substituted (include M[DB1->DB2])"),
            new Rebuilder("com.legend.normalizer.AssociationSynthesis", Set.of("withInjectedPMs"),
                    "a set's property mappings with an association's injected"),
            new Rebuilder("com.legend.Compiler",
                    Set.of("parseSources", "boot", "withoutPreludeShadows", "normalizeWithSystem"),
                    "a parsed model rebuilt with merged, adopted or filtered elements"),
            new Rebuilder("com.legend.compiler.KnowledgeLayer", Set.of(),
                    "a parsed model rebuilt with an association's qualified properties adopted"));

    private static final JavaClasses CLASSES = new ClassFileImporter()
            .importPackagesOf(REBUILDERS.stream().map(Rebuilder::owner).toArray(Class<?>[]::new));

    @Test
    void everyRecordARebuilderMakesIsBuiltWhole() throws Exception {
        TreeSet<String> partial = new TreeSet<>();
        int records = 0;
        for (var c : CLASSES) {
            for (JavaConstructorCall call : c.getConstructorCallsFromSelf()) {
                if (REBUILDERS.stream().noneMatch(r -> r.covers(call))) {
                    continue;
                }
                Class<?> owner = Class.forName(call.getTargetOwner().getName(), false, getClass().getClassLoader());
                if (!owner.isRecord()) {
                    continue;
                }
                records++;
                List<String> whole = Arrays.stream(owner.getRecordComponents()).map(RecordComponent::getType)
                        .map(Class::getName).toList();
                List<String> called = new ArrayList<>();
                call.getTarget().getRawParameterTypes().forEach(t -> called.add(t.getName()));
                if (!called.equals(whole)) {
                    partial.add(owner.getName() + " (" + called.size() + " of " + whole.size() + " components) at "
                            + call.getSourceCodeLocation() + " in " + call.getOrigin().getName());
                }
            }
        }
        assertTrue(records > 0, "the rebuilders' bytecode was read: they rebuild records");
        assertEquals("", String.join("\n", partial),
                "a rebuild made by a convenience constructor drops the components it defaults");
    }

    /** Every listed rebuilder is real: its class has its named methods, and each rebuilds at least one record. */
    @Test
    void everyListedRebuilderRebuilds() throws Exception {
        for (Rebuilder r : REBUILDERS) {
            for (String m : r.methods()) {
                assertTrue(Arrays.stream(r.owner().getDeclaredMethods()).anyMatch(x -> x.getName().equals(m)),
                        r.owner().getSimpleName() + " has a method " + m);
            }
            boolean rebuilds = false;
            for (var c : CLASSES) {
                for (JavaConstructorCall call : c.getConstructorCallsFromSelf()) {
                    if (r.covers(call) && Class.forName(call.getTargetOwner().getName(), false,
                            getClass().getClassLoader()).isRecord()) {
                        rebuilds = true;
                    }
                }
            }
            assertTrue(rebuilds, r.owner().getSimpleName() + r.methods() + " rebuilds a record: " + r.why());
        }
    }
}
