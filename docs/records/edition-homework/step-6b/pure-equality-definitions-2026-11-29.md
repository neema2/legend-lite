# What legend-pure defines: eq, equal and the functions over them (read from the pinned sources, 2026-11-29)

*Read by a lane from the pinned archives the PCT runs build from: legend-pure 5.99.0 (commit `7fbc7d6e`) and
legend-engine 4.145.0 (commit `230c1591`). Nothing was run; every line below was quoted from source with its path
and lines in the lane's report (interpreted: `EqualityUtilities.java`; compiled: `CompiledSupport.java`,
`ClassImplProcessor.buildEquality`, `Pure.java`, `CoreHelper.java`).*

| Function | What it compares by |
|---|---|
| `eq` | IDENTITY for instances (it never reads keys: two separate instances with equal keys are not `eq`); for primitives the same primitive type and the same value -- so `eq(1, 1.0)` and `eq(1, 1D)` are false in both runtimes |
| `equal` (`==`) | the identical class (a subclass is not equal), then every `equality.Key` property by `equal`, in order; a class with NO keys is equal only to the identical instance; a Map by its entries |
| `removeDuplicates(col)`, `removeDuplicatesBy(col, key)` | `equal`, through a hash set whose hash reads the equality keys; the keys of `removeDuplicatesBy` by `equal` too |
| `removeDuplicates(col, eql)` | the function given, in a linear scan |
| `distinct`, `isDistinct`, `union` (legend-engine's, in Pure) | defined over `removeDuplicates`: `equal` |
| `contains`, `in` | `exists(x \| $value == $x)`: `equal` |
| `indexOf` | `equal` in both runtimes |
| A Map's keys (`newMap`, `get`, `put`, `keys`) | `equal` and its hash: two separate instances of a keyed class with equal keys are ONE key; of a keyless class, two keys; 1 and 1.0 are two keys |

**The one place the two runtimes disagree:** an Integer and a Decimal of one value under `equal`. Interpreted: false
(the type names differ). Compiled: true (`CompiledSupport.eq(Number, Number)` falls back to comparing the two
`toString()`s, "1" and "1"); `1 == 1.0D` is false there too ("1" against "1.0"). Lite's rule (the user, 2026-11-27)
is true for both: exact with exact by value.

**What this settles for lite.** `eq` over two keyed objects is identity: lite answers so already, and the grid's
expected answer for the `eq` place over objects was wrong. `removeDuplicatesBy`, `removeDuplicates` with a function
of `==`, and a map's keys must compare a keyed object by its keys: lite compares every field there today, which is
wrong. **Ruled by the user, 2026-11-29 ("Yes to all decision", to both put that day with a recommendation each):**
`eq(1, 1D)` is false in lite as in Pure -- `eq` is the same type and the same value (`lowering/EqSame.eq`; `1 == 1D`
stays true, exact with exact by value). `eq` over two written Pairs or Lists built apart stays by their values in
lite, which holds no identity for a written value (Pure: identity, false): register S436.
