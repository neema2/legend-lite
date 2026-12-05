# legend-engine's own answers for toOne() of an empty value (asked 2026-12-05)

**Asked because** the user asked: "Wow you're sure that's what engine does? It doesn't then check in java or something?
What if you turn try to do something after the toone in engine".

**How.** A measure-only session ran legend-engine 4.145.0 itself, the pinned engine runner, by the recipe in
`docs/result-boundary-homework/README.md` section 7: `PlanGenerator.generateExecutionPlan`, then `PlanExecutor`,
serialized with DEFAULT. It ran on H2 and on DuckDB. The probe sources, models, queries, raw outputs and plans stayed
in that session's scratchpad: session_0195rQEkV238KsiKTuWDtPH2, `/tmp/claude-0/s/929413990743/scratchpad/`.

**In one line.** Inside a store query, legend-engine's `toOne()` does nothing:
- the SQL is the bare column;
- an empty value comes back as NULL;
- whatever comes after `toOne()` gets the database's answer for NULL;
- no Java check runs, not even at the root: a root `toOne()` over 0 rows answers `[]`, over 2 rows both rows.

Only outside a store query, on the Java platform node, does `toOne()` raise, at execution: "Cannot cast a collection of
size 0 to multiplicity [1]".

## The model

- `test::Order {id:Integer[1]; qty:Integer[0..1]; note:String[0..1]; price:Float[0..1]; name:String[1]}`.
- `test::Product {id; pname}`.
- The association `product: Product[0..1]`, on `ORDERS.PRODUCT_ID = PRODUCTS.ID`, planned as a LEFT OUTER JOIN.
- ORDERS has two rows: `(1, 5, 'a', 1.5, 'n1', 10)` and `(2, NULL, NULL, NULL, NULL, 99)`. Row 2's join finds no
  product.
- PRODUCTS has one row: `(10, 'p10')`.

## The answers

H2 and DuckDB answered the same rows in every case; only the SQL spelling differs.

| # | Shape | Answer (row 1; row 2, the empty one) | Raised | SQL (H2) |
|---|---|---|---|---|
| 1 | project `$x.qty->toOne()` | [1,5] [2,null] | no | `"root".QTY` |
| 1 | project `$x.note->toOne()` | [1,"a"] [2,null] | no | `"root".NOTE` |
| 1 | relation API `project(~[q:x\|$x.qty->toOne()])` | [1,5] [2,null] | no | the same |
| 1 | `#>{DB.ORDERS}#->extend(~o: r\|$r.QTY->toOne())` | [1,5] [2,null] | no | `"orders_0".QTY` |
| 2 | `->toOne() + 1` | [1,6] [2,null] | no | `"root".QTY + 1` |
| 2 | `->toOne()->toString()` | [1,"5"] [2,null] | no | `cast("root".QTY as varchar)` |
| 2 | `->toOne()->abs()` | [1,5] [2,null] | no | `abs("root".QTY)` |
| 2 | `note->toOne()->toUpper()` | [1,"A"] [2,null] | no | `upper("root".NOTE)` |
| 2 | `note->toOne()->length()` | [1,1] [2,null] | no | `char_length("root".NOTE)` |
| 2 | `price->toOne() * 2.0` | [1,3.0] [2,null] | no | `"root".PRICE * cast(2.0 as float)` |
| 2 | `note->toOne() + '!'` | [1,"a!"] **[2,"!"]** | no | `concat("root".NOTE, '!')`; concat skips a NULL |
| 2 | `qty->toOne()->isEmpty()` | [1,false] [2,true] | no | `"root".QTY is null` |
| 2 | relation extend `$r.QTY->toOne() + 1` | [1,6] [2,null] | no | `"orders_0".QTY + 1` |
| 3 | filter `qty->toOne() == 5` | [1] | no | `where "root".QTY = 5` |
| 3 | filter `qty->toOne() != 5` | **[2]**: the empty row is kept | no | `where "root".QTY is distinct from 5` |
| 3 | control: filter `qty != 5`, no toOne() | [2] | no | the same |
| 3 | filter `qty->toOne() > 0` | [1] | no | `where "root".QTY > 0` |
| 3 | filter `!(qty->toOne() > 0)` | **[]**: the empty row is dropped | no | `where not "root".QTY > 0` |
| 4 | `$x.product.id->toOne()` | [1,10] [2,null] | no | `left outer join PRODUCTS ...`, `"products_0".ID` |
| 4 | `$x.product->toOne().id` | [1,10] [2,null] | no | identical |
| 4 | `$x.product->toOne().id + 1` | [1,11] [2,null] | no | `"products_0".ID + 1` |
| 4 | filter `$x.product->toOne().id != 10` | [2] | no | `"products_0".ID is distinct from 10` |
| 5 | `Order.all()->filter(x\|false)->toOne()` | classBuilder, `objects: []` | no | `... where false` |
| 5 | `...->filter(x\|false)->toOne().id` | rows [] | no | `select "root".ID ... where false` |
| 5 | `(...->toOne().id + 1)` | rows [] | no | `select "root".ID + 1 ... where false` |
| 5 | `...->toOne().id->toString()` | rows [] | no | `cast("root".ID as varchar) ... where false` |
| 5 | `...->filter(x\|false)->map(x\|$x.id)->toOne()` | rows [] | no | `where false` |
| 5 | `#>{DB.ORDERS}#->filter(r\|false)->toOne()` | rows [] | no | `where false` |
| 5 | control: `Order.all()->toOne().id` over 2 rows | **rows [1], [2]**: "too many" is not checked either | no | `select "root".ID from ORDERS as "root"` |
| 5 | `...->filter(x\|false)->toOne()->graphFetch(#{Order{id}}#)->serialize(...)` | `values: []` | no | a platform node over a graph-fetch node |
| 5 | `...->graphFetch(...)->serialize(...)->toOne()` | refused: "Match failure: PlatformClusteredValueSpecificationObject instanceOf PlatformClusteredValueSpecification" | PLANNING | none |
| 6 | graphFetch `Order{id,name}`, name NULL in row 2 | "Error reading in property 'name'. Property of multiplicity [1] can not be null" | EXECUTION, in Java | graph-fetch node |
| 6 | graphFetchChecked, the same tree | the same RuntimeException, not a defect in the checked result | EXECUTION | |
| 6 | `Order.all()->toOne()`, 2 rows | the same, "PKs: 2": the [1] property's check, not toOne()'s | EXECUTION | |
| 6 | control: project `$x.name` | [1,"n1"] [2,null] | no | |
| 6 | graphFetch `Order{id,product{id}}` | `[{"id":1,"product":{"id":10}},{"id":2,"product":null}]` | no | |
| 7 | `\|[]->cast(@Integer)->toOne()` | "Failed in node: root", caused by "Cannot cast a collection of size 0 to multiplicity [1]" | EXECUTION, Java platform node | no SQL |
| 7 | the same, then `+ 1` | the same error | EXECUTION | |
| 7 | the same, then `->toString()` | the same error | EXECUTION | |
| 7 | `let x = []->cast(@Integer); $x->toOne();` | `JavaCompileException`: legend-engine's own code generation fails | EXECUTION | |
| 7 | control: `[1,2]->toOne()` | "Cannot cast a collection of size 2 to multiplicity [1]" | EXECUTION | |

## Notes

- **The empty row.** In every store answer, the empty row's cell is JSON null. There are two exceptions: `+ '!'`
  answers "!", because concat skips NULL, and `isEmpty()` answers true.
- **Filters.** `!=` becomes `is distinct from` whether or not `toOne()` is written, so `toOne() != 5` keeps the empty
  row. `!(toOne() > 0)` drops it, because SQL's NOT over NULL is NULL.
- **Why `raise.toOneOverMany` was refused at planning** (2026-11-20): its `toOne()` was over a literal list, which
  legend-engine's SQL generator evaluates while it plans (`pureToSQLQuery.pure:3136`). A column's empty value never
  reaches that check.
- **Where legend-engine checks in Java.** Only in two places:
  - outside any store query, where its platform node runs Pure;
  - reading an object whose `[1]` property is NULL, a graph fetch or a class result. That is the property's check, not
    `toOne()`'s.
