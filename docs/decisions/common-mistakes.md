# Common mistakes (don't repeat), in full

*Moved word for word from `AGENTS.md` on 2026-12-10, when AGENTS.md was made terse (the user, 2026-12-10: "Let's
rewrite agents.MD to be clean and terse if you think that is better for agents/context"). `AGENTS.md` keeps the list in
brief, with the same numbers (javadoc and records cite them by number); this file is the text as it was written. A new
mistake is appended at the end of both, never renumbered.*

## Common mistakes (don't repeat)

1. **`(int) longValue`** — boxed `Long` cannot raw-cast to `int`. Use `.intValue()`.
2. **Hardcoding SQL in lowering** — emit a typed MIR variant; the dialect renders it.
3. **Naming SQL functions in lowering** — no `FunctionCall("name", args)`.
4. **`String mapXxxName(String pureName)` helpers in lowering** — the smoking
   gun of stringly-typed dispatch leaking SQL into the wrong layer.
5. **Adding a normalization instead of fixing the root cause.**
6. **Adding fallbacks or defaults** — fail loudly; fix the compiler.
7. **"Fixing" a fallback by changing what it defaults to** — if a default
   branch is being hit: (a) make it throw, (b) find why the upstream layer
   produced nothing, (c) fix that layer. The fallback existing is the bug.
8. **`default ->` in a render method** — add the missing arm.
9. **Type inference in the Lowerer** — it reads types, never infers them.
10. **Making the compiler lenient on missing model elements** — it MUST throw
    if a referenced class, property or type is absent. If a test fails because
    a class is not found, **fix the test's model setup**. Never degrade silently.
11. **(Retired with Maven, 2026-09-22 — kept so the numbering holds.)** Under
    Maven, `mvn -pl <module> test` resolved `legend-lite-core` from `~/.m2`, not
    the reactor, and silently tested a stale jar. Bazel builds every dependency
    from source on every `bazel test`; there is no installed jar to go stale. The
    lesson that remains: a gate result is only about the target that produced it
    — `bazel test //...` for the whole chain (docs/GATES.md).
12. **"H2 has no lists" (the user, 2026-11-28: "h2 can do lists, we have to change wherever it says it can't bc
    every single session keeps getting this wrong").** H2 2.5 HAS arrays: a literal, an element by position, its
    size, membership, concatenation, a slice, `ARRAY_AGG` with an order and a filter, `UNNEST` of a constant array
    (with its ordinal), arrays of rows and of arrays (run: `docs/records/database-recheck-2026-11-26/h2-arrays-run-2026-11-28.md`).
    What H2 lacks is `LATERAL` and an `UNNEST` of ANOTHER table's column; a row's array is still read by position
    over `SYSTEM_RANGE`. The refusal `... reached a dialect without a list encoding` on H2 is LITE'S dialect not
    writing the operation yet (`sql/dialect/H2.java`, `listCall`; the fix is researched as D7 of
    `docs/records/database-recheck-2026-11-26/START_HERE.md`). Never write "H2 cannot" for a list: write "lite's H2
    dialect does not write it yet", and never design around it as if it were H2's limit.
