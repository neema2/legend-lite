// Copyright 2026 Legend Contributors
// SPDX-License-Identifier: Apache-2.0

package com.legend.compiler.spec.edition;

import java.util.Map;

/**
 * P4 (the one-edition program's proof, 2026-12-02): WHOSE EDITION EACH PIECE OF CODE IS, where code of more than one
 * edition is typed together (the user, 2026-12-01: "Will this way work when we want to mix project editions"). The
 * edition is a property of the code: a query, or a test body, is the edition its door admits it in ({@code admitted});
 * a function's body, a derived property's and a mapping's code are their package's project's, named here by package,
 * and any code no package names is the admitted edition's (until projects declare one, the door that admits the code
 * sets it: the edition design, section 3). The type-checker reads it where it types a body; nothing after it can.
 *
 * @param admitted the edition the door admits the query in
 * @param byPackage each package's edition (a package and every package under it), where it is not {@code admitted}
 */
public record Editions(Edition admitted, Map<String, Edition> byPackage) {

    public Editions {
        java.util.Objects.requireNonNull(admitted);
        byPackage = java.util.Collections.unmodifiableMap(new java.util.TreeMap<>(byPackage));
    }

    /** Every piece of code in one edition. */
    public static Editions all(Edition edition) {
        return new Editions(edition, Map.of());
    }

    /** The edition of the element named {@code fqn}: its package's, the nearest package named, else the admitted. */
    public Edition of(String fqn) {
        // the nearest package named: the longest that holds the element (never a cut of its name)
        Edition found = admitted;
        int longest = -1;
        for (Map.Entry<String, Edition> e : byPackage.entrySet()) {
            if (fqn.startsWith(e.getKey() + "::") && e.getKey().length() > longest) {
                found = e.getValue();
                longest = e.getKey().length();
            }
        }
        return found;
    }
}
