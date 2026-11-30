# Slice 7: the comparisons built after the type-checker (research, 2026-11-28)

*The report of a read-only research pass asked for by the slice 7 research session (a subagent; nothing was built or run by it). It is a reading of the code on `4be6626b` and on the reference `e103afb2`, not a measurement: each "identical" and "differs" below is from the rule code. The plan's section 12 says which of it was then checked or run. Paths under `/tmp` are the research container's.*

## Research report: comparisons built after the type-checker (slice 7)

Everything here comes from reading the code. Nothing was built or run. "Old" means `git show 4be6626b:…`; "new" means `/home/user/ll-e3` at e103afb26. I copied a few old sources, unchanged, into the scratchpad as `/tmp/claude-0/-home-user-legend-lite/f511dc83-ba98-5612-8dbd-4de13605e643/scratchpad/{Scalars,Lowerer,Equalities,NullSemantics,HeldKinds,EngineTable,UpstreamTies,PureTable,EditionTable}_old.java`. That folder also holds other sessions' files. The repository was not touched.

**The short answer:**
- The resolver builds about 15 kinds of comparison.
- Only the three EXISTS rewrites can differ between doors (old code): a date built to the hour, a nullable computed side, or a mixed-number needle. Two own-comparison shapes and objectReferenceIn's multi-key equality under `!` can differ too.
- The five tests' SQL moved because the removed pass rebuilt shared subtrees. That broke node identity, which is what decides `__let<n>`. Changing a function was not the cause.
- I recommend option A (a derived comparison takes the program call's function) together with option B (the store's own comparisons keep lite's), set when each call is built.

**Facts every row below relies on (both versions):**
- Every resolver construction uses the 3-argument `TypedNativeCall` constructor, so `pos == null` and `outsideStore == false` (`compiler/spec/typed/TypedNativeCall.java`).
  - `pos == null` switches off `HeldKinds.refuseAcrossKinds` (HeldKinds.java:90), `Equalities.heldApart` (old Equalities.java, "if (n.pos() == null) return null") and the kind arm of `Equalities.member` (`n.pos() != null`).
- The callees are lite's: `Callees.equal()` (Callees.java:80-85, `findFunction("meta::pure::functions::boolean::equal").get(0)`), `Callees.in()` (Callees.java:71-77, the first 2-argument `collection::in`), and `TemporalFrame.cmpCall`/`dateCmpCall` (TemporalFrame.java:2799-2831).
  - The door's functions live under another package (`meta::legend::lite::…AsWritten`), so name lookups never return them.
  - `Substitution`'s `eqCallee()`/`inCallee` come from `Registries` filled with `callees.equal()` and `callees.in()` (StoreResolver.java:3593-3599, 3648-3651).
- The planner and testplan packages construct no `TypedNativeCall` at all. The testplan only calls `ChainNormalizer.identityCondition` and the `VerdictQueries` builders.

---

## Part 1: Inventory

Where each call is lowered:
- **Verbatim** means `Lowerer.verbatimEquality` is set. That happens in `Lowerer.join` when `!j.userCondition()` (Lowerer.java:3176-3184), and in `Lowerer.filter` when `stamp == CORRELATION` (Lowerer.java:2413-2414).
  - The flag is inherited by everything lowered while it is set, including EXISTS subqueries nested inside such a predicate.
  - A filter's source is lowered *before* the flag is set (Lowerer.java:2407 before 2413).
- **Positive** means `Lowerer.asCondition`. A filter's predicate gets it through `tryPredicate(…, true)` → `predicate(…, positive)` (Lowerer.java:2560-2576, 425-428). A join ON gets it through `sideCondition` (Lowerer.java:3459).
- `Lowerer.written` (Lowerer.java:437-466) returns early on verbatim, so `emptySidesAsPure` never runs there.

| # | Site (file, method, line) | Function built; how the callee is found | Why (construct) | Derived or own | Operands as built (type, multiplicity) | pos | Where it is lowered |
|---|---|---|---|---|---|---|---|
| 1 | resolver/Substitution.java `rewriteTdsContains` L595 (eqT) | lite `equal` via `eqCallee()` (L1910 → `target.equalCallee()` → `Callees.equal()`) | `tdsContains(obj, [fn], tds)` in a predicate → `isNotEmpty(filter(tds, {_tc \| fn(obj) == _tc.col}))`, i.e. EXISTS | **Derived** from the program's `tdsContains`, not a comparison family. Its call is in scope as `call` (recognised at L1050 by `ResolverForm.TDS_CONTAINS`). The 5-argument cross form (`rewriteTdsContainsCross`, L626) builds no comparison: it reuses the program's cross lambda | arg0 = `rewrite(fn body)`: a column of the outer row or a computed expression, typed as written ([1] or [0..1]). arg1 = the TDS column with its own type and multiplicity (often [0..1]) | null | `TypedFilter` with `Stamp.NONE` (L615) under `isNotEmpty` → the EXISTS's WHERE. **Positive**, not verbatim, unless the whole EXISTS is lowered while the flag is already set |
| 2 | Substitution.java, in-query membership arm, L1109 | lite `equal` via `eqCallee()` | `contains(coll, v)` / `in(v, coll)` whose collection is an in-query relation read (`InQueryRead`) → `EXISTS(SELECT 1 FROM rel WHERE col = needle)` | **Derived** from the program's `contains`/`in`. The test also admits string `contains` and relation `in`. The program call is in scope as `mc` (L1086) | arg0 = the relation's column `_iq.<col>` (its declared type and multiplicity). arg1 = `rewrite(singletonNeedle(needle))`: a literal, a parameter, an outer-row column or a computed value, [1] or [0..1] (the `in` overload `IN__ANY_0_1` exists) | null | `TypedFilter NONE` (L1128) under `isNotEmpty` → EXISTS. **Positive** |
| 3 | Substitution.java `rewriteMembershipExists` L2864 | lite `equal` via `eqCallee()` | `contains($p.head.leaf, v)` / `in(v, $p.head.leaf)` over a to-many association crossing → `EXISTS(child WHERE corr AND leaf = v)` | **Derived** from `contains`/`in`. The program call `mc` is in scope at the caller (L1137) but is **not passed in** | arg0 = `leafBinding`: the mapping's binding for the leaf on the target row (a column, or a computed binding), typed as mapped. arg1 = the rewritten needle | null | Outer `TypedFilter NONE` "member predicate" (L2875): **positive, not verbatim**. Its source is the CORRELATION filter `corr` (L2871-2874, verbatim), lowered before the flag is set |
| 4 | Substitution.java `pkMembership`, one key, L1809 | lite `in` via `target.regs().inCallee()` = `Callees.in()`. Which overload: the first 2-argument `in` that `findFunction` returns (not verified; probably `IN__ANY_1__ANY_MANY` by declaration order, Pure.java:1456) | `objectReferenceIn(obj, refs)` with literal or generated refs → `in(pkCol, [pk literals])` | **Derived** from `objectReferenceIn`, not a comparison family. In scope as `oc` | `pkColRead` (L1861-1884: the row column's type and multiplicity) against a `TypedCollection` of Integer or String literals, typed [*] by the first literal's type | null | Replaces the program's `objectReferenceIn` call in place: wherever it stood (a filter is positive; under `!`; a projected value) |
| 5 | Substitution.java `pkMembership`, several keys, L1829 (with `and`/`or` at L1833/1835) | lite `equal` via `eqCallee()` | Same construct. One equality per pk column per ref, ANDed, then ORed across refs | **Derived** from `objectReferenceIn` (`oc`) | `pkColRead` (column type and multiplicity) against `pkLiteral` (Integer or String [1]) | null | In place of `objectReferenceIn`. Positive in a filter (`countPositive` passes through `and`/`or`); **not positive under `!` or as a kept value** |
| 6 | resolver/ObjectReferenceArms.java `runtimeRefMembership` L58 | lite `in`, passed from Substitution L1760 (`regs().inCallee()`) | `objectReferenceIn` over references computed at run time → `in(pk, refs->map(r \| asorPkValue(r, 0)))` | **Derived** from `objectReferenceIn` (`oc`) | pk column against a `TypedMap` typed `pkType[*]` | null | In place |
| 7a | resolver/TemporalFrame.java `windowPair` L866-879, used by `outerBiDatedJoinCond` L835-844 (called from AssociationJoins L540, TemporalFrame L1704) | lite `lessThan`/`lessThanEqual`/`greaterThan`/`greaterThanEqual` via `dateCmpCall` (the first overload with two Date parameters), `and` via `cmpCall` | Bitemporal outer-dated association join: both windows (`from <(=) d AND thru >(=) d`) ANDed onto the join condition | **Own** (milestoning) | Target milestone columns, built [1] (L823-826), against d = an outer column ([1]) or the program's date literal (`unwrapToOne`), through `stampTemporalAdjust` | null | Join condition: the resolver's `TypedJoin` (userCondition=false) is **verbatim**. A rebuilt join keeps its own flag (L1704) |
| 7b | TemporalFrame.java `applyOuterNavDateFilters` L1143-1160 | lite orderings via `dateCmpCall` | Outer-navigation milestoning date: the hop's window against the outer frame's date column | **Own** | Window columns (the row's multiplicity) against the outer column read | null | `TypedFilter Stamp.NONE` (L1167-1168): **positive**, not verbatim |
| 7c | TemporalFrame.java `outerDatedWindowCond` L1272-1326 (via `outerDatedJoinCond`, AssociationJoins L536; TemporalFrame L583, L661, L1221, L1233) | lite orderings; `or` with `isEmpty` when nullTolerant | Single-date outer-dated join window ANDed onto the join condition | **Own** | Target from/thru columns (their multiplicity) against `dExpr` (the outer column, possibly wrapped by `wrapOuterDate(specDate)`, the program's date expression) | null | Join ON: **verbatim** on resolver joins |
| 7d | TemporalFrame.java `stampWithBlock` (method at L1373): snapshot `equal` L1535, latest `equal` L1551, window L1569-1580 | `equal` via `cmpCall` (the one 2-argument overload, `EQUAL__ANY_MANY__ANY_MANY`); orderings via `dateCmpCall` | Milestoning fetch filter on every milestoned table alias | **Own** | Columns of `STAMP_ROW_VAR` built **[1]** ("MACHINE columns window UNGUARDED", L1455-1460). Against: the program's fetch date (literal, parameter, let); a truncated literal or `datePart(date)` when the snapshot column is a DATE; or the INFINITY_DATE literal (DateTime [1]) | null | `TypedFilter Stamp.TEMPORAL` (L1593): positive, non-verbatim. **`StoreResolver.onFormPass` (L271-288) hoists it into the ON of a LEFT/INNER join on the right side.** That join keeps its `userCondition`, so the result is verbatim on a resolver join and positive non-verbatim on a user join |
| 7e | TemporalFrame.java `rangeScanPipe` (L1885/1890), L1963-1981 | lite orderings via `dateCmpCall` | `allVersionsInRange` | **Own** | [1] columns against the program's start and end dates | null | `TypedFilter TEMPORAL` (L1998), as 7d |
| 8 | resolver/AssociationJoins.java `pkEqualityCond` L2093-2131 (callers: CorrelatedSubselects.java:433 via `ExplodingSub`, and StoreResolver.java:2373) | lite `equal`: `findFunction(equal)`, exactly one 2-argument overload | Parent-key join-back of a correlated aggregate or exploding subselect. `orCombine` for union-split keys | **Own** | `s.k` against `t.sk`, **both typed with the source column's type and multiplicity** (L2116-2128) | null | `TypedJoin(… false /* resolver-synth */)` (NavMaterializer.java:519-528, StoreResolver.java:2376-2383): **verbatim** |
| 9 | resolver/CastReRoot.java `reRoot` L109 | `callees.equal()` | `->cast(@Sub)` below a flatten hop: re-root by joining the subtype's extent on its primary key | **Own** (the program wrote a cast, not a comparison) | Left composed key column (or the union's shared-key thread) against the right subtype key column, each with its own type and multiplicity | null | `TypedJoin(… false)` (L134-137): **verbatim** |
| 10 | resolver/ClassWrites.java `held` L217 | `callees.equal()` | `deleteInstances`: the table row is held where `rows->filter(r \| r.key == t.pk)->isNotEmpty()` | **Own** (the write's key match) | The program relation's key column (as typed) against the table's pk column | null | `TypedFilter Stamp.CORRELATION` (L226) inside the DELETE predicate (`Lowerer` L794-798, `overRow`): **verbatim** |
| 11 | resolver/ClassSources.java `wholeSourceStep` L1107-1129 (two calls) | `new Callees(ctx).equal()` | Whole-source child of an M2M or JSON source: the route condition is parent frame ordinal == child frame ordinal; the step predicate is parent ordinal == the union key | **Own** | Frame-ordinal columns (each row's type); the union key `uk` is [0..1] | null | The route condition goes through StackBuilder's routed-union predicates (`orOverRoutes` / `strictPredicate` / `plainPredicate`, StackBuilder.java:1448-1550) into an association join (`UnionHeads.java:127`) → **verbatim**. The navigate's `predicate` is not read when there are routes (StackBuilder L1105-1124). These conditions also feed the structural dedups `seen.add(re)` and `condShape` (L1700-1726) |
| 12 | resolver/ElementReferences.java `elementRowByKey` L112 | `equalCallee` supplier = `callees::equal` (StoreResolver.java:1600-1601) | An element reference (tracked metamodel element, or a constructed instance's content id) as a chain head → `C.all()->filter(v \| v.<pk binding> == 'path')` | **Own** (identity by key) | String [1] key against a String literal | null | `TypedFilter NONE` (L120): **positive** |
| 13 | resolver/SyntheticHeads.java `positionalRows` L177 | `findFunction(equal).findFirst()` | `at(k)` / `first()` over an ordered navigation (the metamodel store's ordinal) → `filter(_pos \| _pos.ORDINAL == k)` | **Own** (derived from a positional pick, not a comparison) | Integer [0..1] column against an Integer [1] literal | null | `TypedFilter NONE` (L186): **positive** |
| 14 | resolver/ChainNormalizer.java `identityEquality` L144, `keyIdentity` L186 | **`eq.callee()`**: the program's own equality, rebuilt with new arguments. pos is dropped to null; `outsideStore` is copied | `$x.cls == SomeElement` → key against path literal | **Derived**, and its callee *is* the program's (since the spike, the door's function) | String [1] key read (or `toOne(map(keys))`) against a String literal | null | Wherever the program's `==` stood |
| 15 | ChainNormalizer.java `identityCondition` L194-201, called from testplan/HostJudge.java:191 (`planIs`) and testplan/DatabaseJudge.java:1018 (`is`) | lite `equal`: `findFunction`, one 2-argument overload, **not passed through the typer** (unlike `VerdictQueries.sameValue`/`sameSides`/`containsOf`, which call `comparedAsInAQuery`) | `assertIs` over two tracked elements; ChainNormalizer row 14 then turns it into a key compare | **Derived** from an assert (not a comparison family) | Two element-typed sides as typed. After normalisation: String against a String literal | null | A test plan's condition query |
| 16 | compiler/spec/VerdictQueries.java `assertAsPredicate` → `native2` L482, L489 (`equal`, `lessThanEqual`); `sameValue`/`sameSides`/`sameElements`/`containsOf` | Since the spike: `specs.asThisQueryCompares` / `comparedAsInAQuery`, i.e. the door's function | Asserts as predicates (called from testplan AssertVerdicts.java:1299 and DatabaseJudge.java:218/219/509/616) | Derived from asserts | As typed | null | Listed for completeness: these already go through the typer |
| 17 | compiler/spec/UserCallInliner.java `inlineCall` L797-799 | `call.callee()` re-minted as a `TypedNativeCall`; pos is null and **`outsideStore` is not copied** | A native reached as a `TypedUserCall` (Intrinsic or Form row; "only through a program hand-off") | Keeps the typer's callee, but never passes `doorsOwn`: lite's at a door if it ever is a comparison | — | null | Where it stands. Whether a comparison reaches here: not determined |
| 18 | compiler/spec/EvalChecker.java `referenceEval` fallback L100 | `CallNodes.mint` without `doorsOwn` | `fnRef->eval(args)` when the normal synth throws | Type-checker phase, but bypasses the hook (the spike fixed only Typer's eta mint, Typer.java:1353) | — | — | — |

**Rebuilds that keep an existing callee (not new comparisons):**
- Substitution L802-803 (`isEmpty`), SubQueryLift L97, GraphEmission L2782, SyntheticHeads L1648 (`toOne`), TemporalFrame L859 (`adjust`).
- StackBuilder `erase` L1724 rebuilds a condition's shape with `nc.callee()` for grouping only.
- `AssociationJoins.boolCall` (L515) is used only for `and`; GraphEmission builds only `and` and `exists`.

**Typed mapping code is not resolver-built.** The resolver compiles it with the query's own `SpecCompiler` (`specs.compile`, e.g. AssociationJoins.java:1223; StoreResolver.java:86/150), so in the spike its comparisons are already the door's functions. lite's Any-typed orderings (`meta::legend::lite::lessThan`…) are produced only by the normalizer (RelOpTranslator.java:703-706, DynaFnDecisions.java:115-141), never after the typer. They were never door rows (old UpstreamTies lists only `AT_BOOLEAN_*`).

---

## Part 2: What each site writes, by door

**Old pipeline for a call `c` (4be6626b)**

1. **`Scalars.lower`** (old Scalars.java:2343-2396): `named = styled.edition().lowersAs(c)`.
   - Lite's door: no row.
   - legend-pure's door (`PureTable.lowersAs` → `UpstreamTies.rule`): `THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION` for lite's ids of equal, eq, contains, removeDuplicates, in, indexOf and the four `AT_BOOLEAN_*` orderings (old UpstreamTies.java:62-75).
   - legend-engine's door (`EngineTable.lowersAs`): the same `UpstreamTies` rule, asked *before* the stamp, for all three variants. The variants are `DOOR` (API: stamps outside-store code), `TESTS` (relational corpus: stamps, plus test bodies) and `PCT` (stamps nothing) (old EngineTable.java, the constants and `lowersAs`).
2. **With a row**, `NamedRules.lower` → `threeNumberTypesAndWrittenDatePrecision` (old Scalars.java:3901-3931):
   - equal/eq: `Equalities.upstreamsPartialDateTime`, else `Equalities.equal(…, THREE_TYPES)`.
   - orderings: `ownRule` applied directly.
   - contains/in/indexOf/removeDuplicates: their rule with THREE_TYPES.
   - **Skipped:** `HeldKinds.refuseAcrossKinds`, `FeatureRules`, and the `ORDERINGS` Tagged-comparables step.
   - **Without a row:** HeldKinds (gated on pos), then `RULES` (TWO_FAMILIES), then the comparables step for a Tagged argument of an ordering.
3. **`Lowerer.written`** (old Lowerer.java:437-460):
   - verbatim → `NullSemantics.verbatim` (turns a top-level `NULL_SAFE_EQUAL` into `EQUAL`) and return;
   - `asSameValues` only for lite's `==` with no door row;
   - `amongRows` only when `boundSides` (test asserts) and no row;
   - `emptySidesAsPure` when `edition.emptySideIsFalse(c)`: lite's door true; legend-pure's door true (the `EditionTable` default); legend-engine's door `c.outsideStore()` (old EngineTable).
   - `wholeSides` is skipped when there is a door row.

**What this means for resolver-built calls (pos null, never stamped):**
- At all three doors HeldKinds, heldApart and the kind arm of `member` are off.
- At legend-engine's door (all three variants) `emptySidesAsPure` is **never** applied.

**Where THREE_TYPES and TWO_FAMILIES write differently** (old Equalities.java:226-360; `member` 471-524; `inRule` old Scalars 3716-3771):
- `upstreamsPartialDateTime`, doors only (L658-680);
- `nilList`, TWO only;
- `writtenEmpty` of `[]->cast(@X)`, TWO only;
- the `le/re` list arm;
- the number family inside `taggedEquality`;
- the partial-date and date-text **list** arms (`asInstants(…, TWO)`), TWO only;
- `heldApart` (pos-gated);
- `member`'s date-time text arms, TWO only.

**The new code (spike):** every resolver-built call is lite's at every door, so every door now takes the old lite's-door path for them. `asSameValues` and `wholeSides` are now asked at doors too.

### Per site

**Verbatim sites (rows 7a, 7c, 8, 9, 10, 11; 7d/7e when hoisted onto a resolver join; anything lowered inside a CORRELATION predicate):** identical at all doors, old and new.
- Orderings: `ownRule` equals `RULES.get(id)`.
- Equalities: column against column. None of the differing arms can fire: they need a `date()` call of 4 or 5 parts, a Nil list, a `[]` cast, a list-carried side, or a Tagged side.
- `NULL_SAFE_EQUAL` → `=` everywhere.

**Row 7b, and 7d/7e as filters (orderings):** identical.

**Row 7d, snapshot equality:**
- Lite's door: by instant.
- legend-pure and legend-engine doors (old): **never equal, both sides evaluated**.
- They differ only when `snapDate` is the program's `date(y,m,d,h[,mi])` and the snapshot column is not a DATE (the path at L1501-1508 keeps `date` as written). Both sides [1] and positive, so no empty-side effect.
- Latest equality: identical.

**Rows 12 and 13:** identical. Same types, and positive, so one optional side writes no `COALESCE`.

**Rows 4 and 6 (`in`):** identical. `member`'s arms need pos or TEMPORAL_TEXT carriers, and `pkLiteral` is only Integer or String. A mixed list would need refs whose pk JSON kinds differ (not verified).

**Row 5 (multi-key pk equality):** same rule.
- Positive: identical.
- **Under `!` or as a kept value, with a pk column typed [0..1]:** lite's and legend-pure's doors write `COALESCE(col = lit, FALSE)`; legend-engine's (old) writes bare `col = lit`. New: the `COALESCE` at legend-engine's door as well.

**Rows 1, 2, 3 (derived EXISTS equalities, positive):**
- (i) **A side that is a date built to the hour or minute** (`date(y,m,d,h[,mi])`, carried as TEMPORAL_TEXT) against a TIMESTAMP-held column. Old at legend-pure and legend-engine: `upstreamsPartialDateTime` → never equal (the other side is a column, never a literal of the same precision). Lite's door: by instant. New: by instant at all doors.
  - Reachable as: row 2's needle against a DateTime column of the in-query relation; row 3's needle against a DateTime leaf binding; row 1's `tdsContains` function body against a DateTime TDS column.
  - **This is fact (a), confirmed.**
- (ii) **Both sides may hold no value, and they are not two `SqlExpr.Column`s, a `NullLit`, or an optional `PlanParam`.** Old at lite's and legend-pure's doors: `NULL_SAFE_EQUAL` (the first arm of `emptySidesAsPure` fires even in a positive position). Old at legend-engine's door: plain `=`. New: `NULL_SAFE_EQUAL` at all doors.
  - Reachable as: row 1 with a computed [0..1] outer expression against a [0..1] TDS column; row 2 with a computed [0..1] needle (the `IN__ANY_0_1` overload) against an optional relation column; row 3 with a computed leaf binding [0..1] against an optional needle.
  - Two plain optional columns are already null-safe at every door (`nullArms`, old Equalities L932-L975), so they do not differ.
- (iii) **A Tagged (mixed-selection winner) needle holding an exact number.** Integer against Decimal of one value: legend-pure and legend-engine false, lite true. Rare.
- (iv) The TWO-only list arms: unreachable by types (the needle is [1] or [0..1]; `singletonNeedle` unwraps written one-element lists).
- If the EXISTS sits inside a verbatim region, (ii) disappears at all doors; (i) and (iii) remain.

**Row 14:** identical old and new. The callee is the program's.

**Row 15:** after normalisation, String against a String literal, so identical. If it cannot be normalised (no `PackageableRef` side), it becomes an equality of two class instances. Whether the old door row affected that `InstanceEquality` path: not determined.

**Summary of what the change moved:**
- legend-pure's door: (i) and (iii) on rows 1-3, and the snapshot equality of 7d.
- legend-engine's door (all three variants): (i), (ii) and (iii) on rows 1-3, row 5 under `!`, and the snapshot equality of 7d.
- Lite's door: nothing.

---

## Part 3: The let that stopped being shared

**What decides `__let<n>`.** `lowering/SharedRelations.of` (SharedRelations.java:46-67) walks the statement and counts how often each node is reached **by identity** (`IdentityHashMap`, through `children()`). A relation node reached two or more times, worth sharing and reading only statement-level names, becomes shared.
- `Lowerer.sharedLower` (Lowerer.java:755-766) and `relation` (Lowerer.java:1396-1400) → `sharedRead` (Lowerer.java:324-340) write it once as `__let<n>` (`SqlWith.SHARED_PREFIX = "__let"`, SqlWith.java:38). Each read then names it.
- `frame.read` is also an `IdentityHashMap`.
- The name is the lowering's own: any relation node reached twice gets it, not only a Pure `let`. The javadoc says one source of such sharing is the inliner splicing a let's value by reference.

**What the experiment did.** The pass in `0348da22:StoreResolver.java` (added at the end of `resolve`) was `n.mapChildren(this::asTheQueryCompares)` followed by `specs.asThisQueryCompares(walked)` on every native call, with no memo.
- `TypedSpec.mapChildren` (TypedSpec.java:122-132) returns `this` when nothing changes, and a **new** node otherwise.
- So a node reached twice whose subtree contains a resolver-built comparison is rewritten once per reach, giving two equal but **non-identical** copies.
- `SharedRelations` then sees each copy reached once, nothing is shared, and the relation is written in place.

**Why these five tests.** The baseline CTE body is `… FROM Person AS t0 WHERE t0.in_z <= … AND t0.out_z > …`. That is exactly `TemporalFrame.stampWithBlock`'s window (`lessThanEqual`/`greaterThan` from `dateCmpCall`, `TypedFilter TEMPORAL`, L1569-1593). So the shared node contains a comparison the pass rewrote at a door. Nodes with no resolver comparison kept their identity, which is why only milestoned graph fetches and the objectReferenceIn embedded test moved.

**Corroboration.**
- At a door, a callee change on these calls cannot change any comparison's text: verbatim or orderings, both identical (Part 2). The reported change was the whole statement being 96 characters shorter, which fits losing the `WITH __let0 AS (…)` wrapper and nothing else.
- Graph-fetch embedded children reuse the parent's pipeline and row ("the embedded node shares the PARENT's row", GraphEmission.java:1968-1980, `embeddedChild` with `parentPipeline`). `ClassSources` memoises `ClassSource`s per (mapping, class) (ClassSources.java:64, 283-301). Either can produce the double reach.
- One of the reaches may not even be lowered into this SQL, since the count is over `children()`. That fits the single `FROM __let0` read seen in the output.

**Other identity- and equality-sensitive consumers the same pass would disturb:**
- `Lowerer.asCondition` counts a node's places by identity (Lowerer.java:375-399).
- `TypedNativeCall.equals`/`hashCode`/`toString` include the callee (`plan:<hash>:<length>` handles are made from tree text).
- `StackBuilder`'s `seen` sets and `condShape` grouping (L1448-1550, L1700-1726).

**Confidence.** High that the mechanism is the identity break in `SharedRelations`; the code is unambiguous. Medium-high that the shared node is the `TemporalFrame` window (from the SQL text). Which reach duplicated it (the parent pipeline under an embedded child, the memoised source, or a let) was not determined.

Unrelated but seen: the baseline's `StoreResolver.onFormPass` (L271-288) is the same kind of `mapChildren` rebuild. It is identity-safe only where it changes nothing.

---

## Part 4: Design options and recommendation

### (A) A derived comparison takes the function of the call it came from
Map lite→lite and AsWritten→AsWritten through `builtin.Comparisons`, setting the callee **when the call is built** (rows 1-6), never by a later pass (Part 3).
- **What it needs:**
  - The program's callee must reach the construction site. It is in scope at rows 1, 2, 4, 5 and 6; row 3 needs `mc.callee()` passed into `rewriteMembershipExists`.
  - For a total map that reproduces legend-engine's door: **legend-engine twins of `contains` and `in`** (`…AsWrittenInPlace`, 2+2 overloads), so a derived equality there is `equalAsWrittenInPlace`. With `outsideStore` false it then skips `emptySidesAsPure`, as before. Without twins, legend-engine's derived equalities become `equalAsWritten` and shape (ii) changes.
  - `tdsContains` and `objectReferenceIn` are not comparison families. To carry the door they need door twins swapped by `Typer.compared` (`tdsContains` has 3- and 5-argument forms). Alternatively, treat `objectReferenceIn` as own (its `in` shows no difference; only row 5 under `!` with an optional pk differs at legend-engine's door).
- **Lite's door:** no change (lite→lite).
- **Could change silently:** plan-text hashes and pure/v1 plan goldens where derived calls are printed; anything comparing trees structurally (none found mixing derived and own conditions); keep pos null.
- **Measure:** the count of derived constructions per door, and that each derived callee is the map's image of its source call's callee.

### (B) The store's own comparisons keep lite's functions
- **Lite's door:** no change.
- **At the doors:** the only differences from the old answers are row 5 under `!` or as a value with a [0..1] pk column (legend-engine), and the 7d snapshot equality with a fetch date built to the hour or minute on a non-DATE snapshot column (legend-pure and legend-engine).
- Every verbatim site and every ordering is identical.
- **Measure:** whether those two shapes occur at all.

### (C) The store's own comparisons get functions of their own
There are really only two meanings: "the database's `=`" (verbatim joins and CORRELATION filters) and lite's rule in positive filters (key lookups write the same as lite's). Orderings have one meaning.
- Verbatim cannot simply become part of a function:
  - It also applies to **typed mapping code** placed in joins and CORRELATION filters.
  - It is **inherited** by nested subqueries.
  - Moving it into the function would mean rebuilding typed calls after the typer, with the identity hazard from Part 3, or rewriting every nested call.
- So the flag stays, and C adds declarations that change no answer today.
- **Measure:** none needed for answers; it is a clarity cost only.

### (D) The resolver builds no comparisons
Take them from typed platform templates or typed mapping code.
- It is feasible for the own comparisons (windows, pk joins). But those are already identical at every door, so the gain is nil, and the cost is a large refactor with templates instantiated per query.
- It cannot cover the derived ones: whether a membership becomes an EXISTS is decided only after store resolution (`InQueryRead`, `existsSubs`), which the typer does not know.

### Recommendation: A for derived comparisons plus B for the store's own, set at construction
This meets all three conditions:
- (i) The resolver learns only what the program's call already carries, so no stage after the typer is told the door.
- (ii) It reproduces the old answers, given legend-engine twins for `contains`/`in`/`tdsContains` (and for `objectReferenceIn` only if M2 finds row 5 under `!` at legend-engine's door).
- (iii) The function on the call is visible data, not a hidden signal.

The 7d snapshot shape, if it occurs, needs either a register row or the user's ruling.

**Measurements** (temporary probes, never committed; base 4be6626b against the candidate, same suites: the relational corpus on DuckDB and H2 (legend-engine `TESTS`), PCT channels A and B at legend-pure's door and at legend-engine's (`PCT`), and pure/v1 server tests (legend-engine `DOOR`)):
- **M1.** At `Lowerer.written` log, per comparison call: test, door variant, construction site (an identity side-map filled at each site in the probe build), callee id, verbatim flag, positive flag, argument shapes (TypedSpec class, type, multiplicity; SqlExpr kind and type) and the produced SqlExpr. Join base and candidate on (test, statement, path), then list every pair whose SqlExpr differs. Expect zero, or exactly the M2-predicted shapes.
- **M2.** On the base, count for resolver-built calls at each door:
  - (i) an equality with a `date()` side of 4 or 5 parts;
  - (ii) both sides "may hold no value" and not both Column, NullLit or optional PlanParam, non-verbatim;
  - (iii) a Tagged or TaggedList argument;
  - the `COALESCE` arm (one optional side, not positive), especially row 5;
  - 7d with a `date()` fetch date of 4 or 5 parts.
- **M3.** A full SQL-text diff of every statement, base against candidate: zero at lite's door; at the doors only what M2 predicts.
- **M4.** Identity invariants per statement: `|SharedRelations.of(root)|` and the number of `positiveConditions` marks are equal between base and candidate. This catches any rebuild pass.
- **M5.** Structural consumers: `StackBuilder` `seen` dedup hits and `condShape` group counts are equal; the `plan:<hash>:<length>` handles in pure/v1 goldens are equal.
- **M6.** Totality: at each derived site, assert the callee equals the map of the source call's callee. Count the store's own constructions by family and door to confirm they are all lite's.

---

## What I did not or could not check
- Nothing was run. Every "identical" or "differs" above is from reading the rule code; M1-M3 are what would confirm it.
- Which `in` overload `Callees.in()` returns (it depends on `findFunction` order).
- Which reach duplicates the shared node in the five tests: an embedded child's parent pipeline, the memoised `ClassSource`, or a let.
- Whether an `identityCondition` that is not normalised goes through a path the old door row affected (`InstanceEquality`).
- Whether a comparison ever reaches `UserCallInliner.inlineCall` L799 or the `EvalChecker.referenceEval` fallback at a door.
- Whether the risky shapes (i), (ii), (iii), row 5 under `!`, and the 7d date built to the hour actually occur in any suite (M2).
- Whether pure/v1 plan goldens print derived calls (`PurePrint` was changed by the spike; not read in detail).
- Side finding: `TemporalFrame.outerDatedWindowCond` has the `if (nullTolerant)` block twice (around L1286-1321), so it writes `(win OR isEmpty(from)) OR isEmpty(from)`. Harmless, but the SQL is longer.
