# Audit of the join-path fold, typeAsDeclared(value):String[0..1], on 0f9c6bd6

**Verdict: LAND.** No blocking finding. Three things the condensed diff does not show must be true before it lands (checks, not findings): C1 to C3 below.

The fetched branch head is 0f9c6bd6 itself, so I audited the diff in the brief against the code at 0f9c6bd6.

## Correctness
- **doorsOwn (read, Typer.java:395-445).** In legend-engine's edition the one-argument call becomes a call of the generic overload with ONE argument, typed String at the value's multiplicity, carrying `Written(1-arg, 1)`. `Written` is left out of `equals` (TypedNativeCall.java:91-97), and nothing reads it by typeAsDeclared's name. So the node equals main's two-argument result exactly (Typer.java:1155-1159 also built a one-argument generic call).
- **Lowering (read, Scalars.java:661-663).** The rule is `args.get(0)` for every id in AT_LEGEND_LITE_TYPE_AS_DECLARED. No resolver or other main class reads typeAsDeclared by id or name. One argument is handled. **legend-engine's SQL and answer = main's.**
- **`ta.chosen()` (read).** A two-argument call resolves only to the generic overload. `callees.get(0)` would have become order-dependent once a second overload existed, so the change is required.
- **Widening to `size()==1` (read).** The arm serves only CoreFn TYPE_AS_DECLARED and CAST_AS_DECLARED, and their only one-argument overloads are the two String targets. It cannot catch another call.
- **Lite and legend-pure (read).** The call becomes `TypedCast(..., fn = 1-arg id)`. TypedCast.function is read only through `wire()` (false here), so it behaves exactly as `castAsDeclared(value)` does. The only change from main is the intended text.

## BIT and binary through a join
Both follow the plain-column path: `declaredText` on the read's type. The join read is `AppliedProperty(joinSlot, COL)` (RelOpTranslator.java:223-236), the same shape as a plain read. BIT becomes `toString`; binary is refused by name (inferred). **No join-path test for either.** The risk is a spelling at worst (H2's CAST of a Boolean is 'TRUE' if the slot's type were not Boolean), not a crash. Follow-up.

## Rules
- No new edition read outside the type-checker, no new hook or flag. CastChecker compares the function the edition chose, as `TypedCast.wire()` does at base. EditionRules and EditionRows have no new caller, so EditionReads and OneSeam are unchanged.
- No fallback or default.
- `"String".equals(declared)` reads the property's declared type, never an edition (read).

## Pins
- NOT_UPSTREAM_MAX 182->183: RULINGS item 17 (read).
- Form 229->230: an exact generated count (ImplementationTableTest:142), same precedent as fa558586 228->229 (read).
- Parser floor: standing word "parser bumps are always okay" (PeRatchets HISTORY, read).
- No other pin should move (read): OneEquality lists none of the touched files; JavaEval, FallbackLedger and INTERNAL_DESUGAR (bare names, <=41) unaffected; CoreContract not reached.

## Checks before landing
- **C1.** CatalogUpstreamDiffTest's 183 carries a dated line citing item 17 (item 17 requires it), and PeRatchets gets a dated HISTORY line for 3426->3439. Without them, a pin moves without its justification.
- **C2.** native-claims.tsv must be regenerated after the final Typer edit. Read at 0f9c6bd6: `//:generated` is red there (TO_STRING__ANY_1 lacks CastChecker; both castAsDeclared rows list Typer, which names neither). The fold deletes Typer's only mention of typeAsDeclared (Typer.java:1156), so the generic row's `also` must also drop Typer and gain EngineEditionRows: four changed cells, not three.
- **C3.** TYPE_AS_DECLARED__ANY_01 is declared after the generic overload, as `ofAll(T_1, ANY_01)` requires (NativesGenerator: the list follows the order of the lines).

S481 is referenced only in docs (register:337, BUILD.md:297,311). No guard reads register ids.

## Follow-ups
1. **puresOwn now inverts the new row** (EditionRules.java:188-207; EditionRowsTest:65-71 asserts exactly this). OutsideAStoreQuery rewrites every generic typeAsDeclared call placed outside a store query, in every edition and numeric assertions included, into a call of the String-returning one-argument overload with its type kept. Today the SQL is the same only because Scalars gives both ids the same rule. Pin it with a test, or comment at Scalars:661 that it is load-bearing.
2. Stale docs: DeclaredCoercions.declaredAssertion's javadoc (:96-103, "stays the type alone in every edition"), the Typer arm's comment, CastChecker's javadoc, Pure.java:2045-2047, and the new EngineEditionRows row, which has no comment citing item 17. BUILD.md and REGISTER-NUMBERS.md still list S481 as open.
3. Add join-path BIT and binary tests.
4. `TYPE_AS_DECLARED_ALONE` reads like "the one-argument form" but names the generic overload.
5. GraphToOneJsonTest is outside this fold's subject. It closes BUILD.md's untested arrayWrap note and pins main's output.
6. The binary refusal is new on join paths in lite and legend-pure (item 17's "as castAsDeclared(value) is"). It is not run.
