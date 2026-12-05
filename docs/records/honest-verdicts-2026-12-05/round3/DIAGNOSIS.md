# item 7: two seeded tests that disagree

Both were replayed on H2 2.1.214 using the item7 seeds (scripts: probe/t1.sql, probe/t2.sql in this directory). The replay gave the same rows as the referee: test 1 gives golden 3 rows and lite 4; test 2 gives golden 2 rows and lite 0. **Both are PRODUCT DEFECTS. In both, the golden SQL gives the answer Pure's meaning gives. The seeds are consistent.**

## 1. aggregationAware ... objectGroupBy::testRewriteWithMilestonedDescriptionPropertyAccess

(a) Query: `Wholesales.all()->groupBy([x|$x.product.productId, x|$x.product.productDescription($date).description->toOne() + ':' + $str], [agg(revenue.price, sum)], ...)`, with `$date = %2021-01-01` (a `let`).
The mapping is aggregationAware/test/mapping.pure:19-28. `Product` is a set on base_view.Product. `productDescription` is an EMBEDDED block in it: `productDescription ( description: @Product_To_Description | base_view.ProductDescription.prod_description )`. The `ProductDescription` class is `<<temporal.businesstemporal>>`. The table ProductDescription declares `milestoning(business(BUS_FROM=from_z, BUS_THRU=thru_z))` (store.pure:37-43).

(b) The golden SQL left-joins `(select ... from base_view.ProductDescription where from_z <= '2021-01-01' and thru_z > '2021-01-01')`.
Lite's SQL builds the subselect t3 = `Product t1 LEFT JOIN ProductDescription t2 ON t1.prod_id = t2.prod_id`. It has **no business-date predicate at all**. The `($date)` argument of the qualified property is dropped.

(c) Replay:
- Golden: 901|Widget v2:abc|150, 902|Gadget:abc|70, 2238011724|:abc|40.
- Lite: the same 3 rows plus 901|Widget v1:abc|150. The 'Widget v1' row (thru 2020-01-01) passes because nothing filters it.

(d) Pure: `productDescription(%2021-01-01)` is the version valid on that date. For 901 that is 'Widget v2' only, so Pure gives the golden's 3 rows.

(e) PRODUCT DEFECT. The path is: navigation (`$x.product`) to a set, then a DATED EMBEDDED property of that set, whose embedded join reaches a milestoned table. The embedded join is hoisted into the navigated set's subselect as a plain join, with no temporal stamp.
Places to look:
- `core/.../resolver/TemporalFrame.datedEmbeddedMidSlots` (around line 2195). It only walks the root ClassSource's bindings (`cs.bindings()`), so a dated embedded property one navigation deep (`product.productDescription(d)`) is probably never stamped.
- The caller, `resolver/StoreResolver` (around line 2165), and `applyJoinTemporalFilters`.
- `normalizer/JoinChainEmission` (`case PropertyMapping.Embedded`, around line 96: "sub-PM join chains hoist into the TOP pipeline").
- The aggregation-aware rewrite route, in case it rebuilds the Product navigation without the TemporalSpec.

Probe first: the same query without aggregationAware (plain `Product.all()->project(p|p.productDescription($date).description)`). That shows whether the defect is in the dated embedded nav or in the aggregation-aware rewrite.

## 2. milestoning::businessdate::testMilestonedThisBusinessDateUsedAsParameterToFunctionInMilestoningQualifiedPropertyMappedToView

(a) `validate(|OrderPnlWithConstraint.all(%2015-10-16), ViewChainMapping, ...)`. The constraint is CST: `$this.product($this.businessDate->adjust(-1, DAYS)).id > 0`, with `product: Product[0..1]` (milestoningModel.pure:60-70). The mapping is `product: @OrderPnl_inter>(INNER)@Inter_Inter`, and Product is mapped on interTwoView / ProductTableView, views with no milestoning filter (businessDateMilestoningSetUp.pure:443-473).

(b) The golden's violation filter is `where not ("intermediate_0".link is not null and "producttableview_1".link > 0)`. That is Pure's `greaterThan(Number[0..1], Number[1])`, whose body is `$left->isNotEmpty() && ... > ...` (legend-pure greaterThan.pure:65).
Lite writes `WHERE NOT t5.InterTwo_Product_link > 0`. For an empty product, `NOT (NULL > 0)` is NULL, so the row is dropped. Neither side filters by milestoning (the target is a view), so this is not a milestoning issue.
A secondary, harmless difference: lite flattens `intermediate INNER JOIN interTwo` into two left joins. It gives the same rows here.

(c) Replay:
- Golden: violations for 902 (no intermediate) and 903 (link 999, no product).
- Lite: 0 rows.

(d) Pure: for 901, product id 3 > 0, so no violation. For 902 and 903 the product is empty, so `[] > 0` is false and the constraint fails. That is 2 violations, which agrees with the golden.

(e) PRODUCT DEFECT, a three-valued-logic leak. A `[0..1]` comparison under negation (here the `!` that validate wraps around a constraint) must answer for its empty side as Pure does. AGENTS.md's empty-side rule already covers `==` "under `!`" (`Lowerer.written`, `lowering.Equalities.emptySidesAsPure`). The ordering comparisons (`>`, `<`, `>=`, `<=`) on a `[0..1]` operand are evidently not covered, or validate's negation is built outside `Lowerer.written`. Places to look:
- `lowering/Equalities.emptySidesAsPure` and `Lowerer.asCondition` / `Lowerer.written`, for the inequality operators.
- Where `validate` builds the `NOT constraint` filter: grep `validate` / `CONSTRAINT_ID` under core/src/main/java/com/legend.
