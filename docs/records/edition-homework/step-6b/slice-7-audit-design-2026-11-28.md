# Slice 7: the adversarial review of the design (2026-11-28)

*The report of an independent reviewer told to break the design of the plan's section 10 (a subagent, read-only; nothing built or run by it). Findings are leads; the plan's section 11 says which were checked. Its first finding was then proven by a run (section 12).*

ADVERSARIAL REVIEW — slice 7 design (plan §10, reference 75acc7e4 vs 4be6626b). Read-only; nothing built or run.

FINDINGS (most dangerous first)

1. "The store's own" lumps in comparisons the program wrote, and these lose the door's meaning in ways the plan does not admit. Confidence: medium-high from reading the code; I could not build a corpus witness.
   - Claim attacked: 10.5 says lite's rule and the door's rule "write the same SQL" for every resolver comparison, and that the only corner is the empty side.
   - Where it breaks: the resolver builds equalities *derived from the user's own* `contains`/`in`/`tdsContains`/`objectReferenceIn`, with lite's `equal`:
     - in-query EXISTS: `Substitution.java:1109`
     - `rewriteMembershipExists`: `Substitution.java:2864`
     - `rewriteTdsContains`: `Substitution.java:595`
     - `pkMembership`: `Substitution.java:1829`
   - At the doors these used to go through `threeNumberTypesAndWrittenDatePrecision` (`Scalars.java:3922-3931`). That rule's first step is `Equalities.upstreamsPartialDateTime` (`Equalities.java:658-674`): a date built to the hour or minute is never equal to a held date-time. Lite's rule instead compares by instant (`Equalities.equal` → `asInstants`, line 331).
   - Concrete failing case, at legend-pure's door (and legend-engine's): `Person.all()->filter(p | $p.events.at->contains(date(2015,4,16,14)))` over a to-many DateTime property. The call is typed as `containsAsWritten`, then rewritten to `EXISTS(... equal(col, date(...)))` with lite's `equal`. Before the change: no rows. After: rows where `at = 14:00`.
   - Smaller divergences of the same kind:
     - A tagged Integer/Decimal needle now follows lite's two number families (it followed the door's three types before).
     - Exactly one side possibly empty, in a value or negated position, now gets `COALESCE(l = r, FALSE)` (`Equalities.java:75-78`). Example: a multi-key `objectReferenceIn` under `!` with a nullable key. The admitted corner in 10.5 names only the both-sides-empty case.
     - Resolver orderings over a Tagged operand now get the comparables step (`Scalars.lower` ORDERINGS). The old door path skipped it through the `NamedRules` early return.
   - Worse for slice R: at lite's own door these derived equalities currently get lite's full rule. R's "plain `=`" would hand text vs TIMESTAMP to the database — the pre-step-6 database error noted at `Equalities.java:322-325` — and would drop Pure's empty side.
   - Recommended fix, which needs no door knowledge: a derived equality takes the equality of the family it comes from, through the registry (`containsAsWritten` → `equalAsWritten`). In positive EXISTS contexts `equalAsWritten` and `equalAsWrittenInPlace` write the same SQL, so no new functions are needed.
   - Plan status: partly admitted (8.1 Q2/Q15 recommended "carry the reading"; 10.5 dropped it). The date-precision and one-side-empty divergences are not admitted.

2. R's proposed meaning is not what the code does today, and as a single meaning it would break union join-backs. Confidence: medium-high.
   - Resolver-built join conditions (`Lowerer.java:3167-3179`) and CORRELATION filters (`Lowerer.java:2408-2409`) are lowered verbatim. `NullSemantics.verbatim` turns `NULL_SAFE_EQUAL` back into a plain `=`, even between two nullable columns.
   - `AssociationJoins.pkEqualityCond` with `orCombine` depends on this. Its comment says "NULL=NULL is not true in SQL, so exactly the member's own pair matches".
   - Elsewhere — the EXISTS memberships, milestoning filters, `ElementReferences.elementRowByKey` — two nullable columns are written null-safe (`nullArms`), and other shapes get lite's full equality.
   - So "the store's own" already has two meanings, decided by position. If R's function writes null-safe for two nullable columns and stops reading the verbatim flag ("never told"), union join-backs match across members and return duplicate rows. If it keeps the flag, the "one meaning" claim is false.
   - Plan status: not admitted. 10.5's "what the lowering writes today for a mapping's own join" is wrong for the verbatim case.

3. The door still reaches the planner. The three-way split in §6 and the last bullet of 10.5 does not work for the rows as they exist. Confidence: high for the PCT/API point, medium for the rest.
   - One setting, three stamping policies: `EngineComparisons.RULE` is shared by three legend-engine doors (`EngineTable.DOOR`, `TESTS`, `PCT`), which stamp differently. What `equalAsWrittenInPlace` means is completed by the planner's `Edition` (`ProductStatements.prepared:146`, `stampedCode:194`, `BodyPlanner:202`). "No stage asks the door" is false now and stays false.
   - Placement is decided by the inliner (`ProductStatements.inline`, before the resolver) and by `ClassSources` (during resolution). The resolver does not "settle placement".
   - Blocker, the max/min row: `EngineTable.lowersAs` has `stamps && !call.outsideStore() && OF_TWO_NUMBERS`. At PCT an unstamped call means "do not apply"; at the API it means "inside a store, apply". A function plus a two-valued placement cannot express this. It needs a typer choice that tells PCT from API (they share a setting), a third placement value, or a change to PCT's answers.
   - Substring's flag: `CORRECT_SQL_SUBSTRING_INDEXING` can arrive in the caller's features at plan time (`executionPlan(runtime, features, style)`). The typer cannot see it.
   - Rows only some databases answer (`WHERE_WRITTEN`: splitPart, toDecimal, parse*): on other databases they fall back to the product's own lowering, raise checks included. A dialect cannot produce that, so the lowering would have to write a two-branch SQL-tree node.
   - Raise checks (`checks(kind, call)`): `PureText.ENGINE_UNCHECKED` lists 11 kinds. Moving them would need door twins for divide, sqrt, asin/acos, shifts, slice, range, casts and parse*, and each twin must join the family registry in every pass that recognises it. That is a scale problem for "one mechanism".
   - `equalAsWrittenInPlace` itself reads the stamp at lowering (`Lowerer.written:458`). It does not follow the proposed split, so it gets redone when substring moves, or two patterns coexist.
   - Plan status: partly admitted ("until that move the table stays"; checks with no call are "their own small design"). The PCT/API conflict and the feature input are not admitted.

4. A query typed under one door's setting and planned in another's style is now a silent change of meaning, not just a compile-check difference. Confidence: medium.
   - `TypedQuery(ctx, resolved)` defaults to lite (`TypedQuery.java:39`). Before, a door's style still supplied the door's rule at lowering. Now any path that forgets `.comparing(...)` gets lite's empty side, two number families and instant dates.
   - Guards: only legend-engine's door is guarded, and only within the edge (`EngineComparisons` javadoc / `ArchitectureTest`). legend-pure's door relies on its harnesses (`PctPlanRoute:147`, `UpstreamTestBodies`).
   - The reverse mismatch: a door-typed query lowered in PRODUCT style (`PctPlanRoute.onePlan` G3 measure, `SeedableLets`, `PlanMaker.copyInto`/`count`). The G3 "product" plan silently stops being the product's.
   - No production path with the mismatch was found today.
   - Plan status: admitted (8.1 Q4; 10.4 "Last"). Recommend moving the planning-time refusal into T2.

5. The family registry is fragile. Confidence: medium-low.
   - `Comparisons` pairs lite's overload ids with the doors' by list position (static init, lines 78-95).
   - A reordering of `AT_COLLECTION_IN` passes the size check and silently swaps the `[1]` and `[0..1]` `inAsWritten` overloads. The rule then dispatches on `lites(id)` and picks `inOfOptionalRule` vs `inRule` wrongly.
   - A mispairing of `contains` gives a 2-argument call a 3-parameter callee, and `containsRule` reads the callee's parameter multiplicity.
   - Pair by signature, and have T2's generator assert that the signatures match.
   - `lites()` maps every ordering to the Date overload. Any later consumer that keys on a specific overload silently gets Date.
   - Naming hazard: `CrossTypeRule.AS_WRITTEN` (`comparing()` = LITES) next to `Comparing.AS_WRITTEN` (legend-pure's functions).

6. Internal names leak into users' errors. Confidence: medium.
   - `Lowerer.java:4733` ("… over objects of") and the negated to-many crossing refusal in `Substitution.java` (around line 1198) print `callee().qualifiedName()`. At a door that is `meta::legend::lite::equalAsWritten` or `containsAsWritten`, which the user never wrote.

7. One mint path bypasses the swap. Confidence: low.
   - `EvalChecker.referenceEval`'s fallback (`EvalChecker.java:100`) mints a referenced comparison through `CallNodes.mint` without `doorsOwn`. It is reached only on `TypeInferenceException`.

ATTACKS THE DESIGN SURVIVED
- Caches shared across doors: the `SpecCompiler` memo is per instance, and `TypedQuery.comparing` makes a new one. No typed-body cache lives in `ModelContext`; `derivedCache` holds seeds, project plans and island words, and the `ClassSources` memo is per resolver. HeldModels shares only contexts.
- All 5 `SpecCompiler`/`Typer` constructions were enumerated. The default-lite ones serve lite's own routes or product-styled seeds and lineage, consistent before and after.
- Typing twice: `doorsOwn` is idempotent because `readByADoor` matches only lite's ids.
- After the swap, cross-type logic still uses `chosen`. `EqualityClasses`' compares/crossing/heldCrossing/notTheQuerys/atRunTime all go through `lites()`, so `PureComparisons.atTheCall` still recognises the door's call. `litesOwn` covers only hasSameElements.
- The Any-typed orderings: the lowering reads the arguments, not the callee (`optionalOperandGuards`, `dateArg`). The Any check in `redispatch` cannot be reached with primitive receivers. `containsRule`/`indexOfRule` read callee multiplicities, but those signatures are mirrored. `VariantEquality.carried` is unaffected.
- The stamp: `doorsOwn`, `notTheQuerys` and `withChildren` keep it. At the PCT engine door `equalAsWrittenInPlace` answers what the old `EngineTable.emptySideIsFalse` (= `outsideStore`) answered.
- Verbatim contexts return before the empty-side step, old and new alike.
- `HeldKinds`/`heldApart`/`member` are gated on source position, and the resolver's calls have none.
- `RootComparison` excludes door functions before and after. For the resolver's lite `==`, `insideAnExpression` returns null for non-whole sides without side effects.
- Mapping code is typed through the query's own `SpecCompiler`, so the design is not blind to mapping Pure.

MOST LIKELY WAY THIS GOES WRONG IN PRODUCTION
Slice R, built as specified ("the store's own comparisons, one meaning, a plain `=`"), takes in the equalities the resolver derives from users' own `contains`/`in`/`objectReferenceIn`/`tdsContains`. That quietly changes answers the user wrote — at lite's own door too: date-times compared as text instead of by instant, Pure's empty side dropped in value positions. If R also drops the dependence on the verbatim flag, it breaks union join-backs that rely on `NULL = NULL` being false. The corpus will not catch it: the 119 derived calls measured were all plain scalars in positive EXISTS conditions, so the digests stay green while the meaning drifts. Fix it before R: separate "derived from a program comparison", which takes the family equality of its source function, from "the store's own", and state R's meaning by position (verbatim join vs filter) explicitly.
