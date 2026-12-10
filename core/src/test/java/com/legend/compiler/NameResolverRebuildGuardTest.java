package com.legend.compiler;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaConstructorCall;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * NameResolver's rebuilds keep every component (the NameResolver drops, 2026-12-10, after heavy failures A3): phase D
 * rebuilds a record only to put resolved names in it, so every record it makes is made by that record's CANONICAL
 * constructor, each component passed. A convenience constructor defaults the components it does not take -- the
 * shape of every drop found (a primitive extension's type variables, a constraint's externalId, owner and span, a
 * parameter's span, the parsed model's unclaimed sections and spans) -- so it is refused here by construction, for
 * every record type NameResolver constructs DIRECTLY ({@code new X(...)} in it or its nested classes and lambdas), a
 * new one included: the list is read from NameResolver's own bytecode, never kept by hand. What it cannot see: a
 * record another class's with...() method rebuilds, a canonical call passed a literal default in place of the old
 * component, and a constructor reference ({@code X::new}); and a component passed through unresolved, as a class's own
 * type variables were. NameResolverTest holds each rebuild's and item 7's behaviour; the with...() methods NameResolver
 * calls were checked by hand (2026-12-10) and keep every component.
 */
class NameResolverRebuildGuardTest {

    private static final JavaClasses RESOLVER = new ClassFileImporter().importPackagesOf(NameResolver.class);

    /** Every record constructor NameResolver (its nested classes and lambdas included) calls that is not canonical. */
    @Test
    void everyRecordTheResolverRebuildsIsBuiltWhole() throws Exception {
        TreeSet<String> partial = new TreeSet<>();
        int records = 0;
        for (JavaConstructorCall call : RESOLVER.stream()
                .filter(c -> c.getName().equals(NameResolver.class.getName())
                        || c.getName().startsWith(NameResolver.class.getName() + "$"))
                .flatMap(c -> c.getConstructorCallsFromSelf().stream()).toList()) {
            Class<?> owner = Class.forName(call.getTargetOwner().getName(), false, getClass().getClassLoader());
            if (!owner.isRecord()) {
                continue;
            }
            records++;
            Class<?>[] canonical = Arrays.stream(owner.getRecordComponents()).map(RecordComponent::getType)
                    .toArray(Class<?>[]::new);
            List<String> called = new ArrayList<>();
            call.getTarget().getRawParameterTypes().forEach(t -> called.add(t.getName()));
            List<String> whole = Arrays.stream(canonical).map(Class::getName).toList();
            if (!called.equals(whole)) {
                partial.add(owner.getName() + " (" + called.size() + " of " + whole.size() + " components) at "
                        + call.getSourceCodeLocation());
            }
        }
        assertTrue(records > 0, "the resolver's bytecode was read: it rebuilds records");
        assertEquals("", String.join("\n", partial),
                "a NameResolver rebuild made by a convenience constructor drops the components it defaults");
    }
}
