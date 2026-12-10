# What moving each test-only core file out of the core would force open (2026-11-30, PR #141's head 8a2c6641e)

Run: `java -cp <Dep.class>:<archunit-1.3.0.jar>:<slf4j-api> Dep <the 60 jars, kind=path per line> <class>...`
(`Dep.java.txt`). For each class: the members of OTHER core classes it reaches that are not public, or whose class
is not public. Those are what would become public entries if the class left its package.

```
=== com.legend.lowering.VerdictSql: non-public members of other classes reached: 21 (in 5 classes); public members reached: 132
    lowering.CollectionRelations: [rows(5) [class not public]]
    lowering.SideEqualities: [carriesCells(1), cross(2), cteRows(2), documentTexts(1), jsonDocuments(2), kindedRows(3), kindsOf(3), listed(2), nullOf(1), plainProjection(1), rowStructs(3), single(2), structRows(1), unprintedGrid(1), valueCells(3), valueRows(1)]
    lowering.SideOrdinal: [defined(1) [class not public], inBranchOrder(1) [class not public]]
    lowering.TaggedLists: [root(3) [class not public]]
    lowering.ValueCollections: [rowMajorTaggedList(3) [class not public]]
=== com.legend.compiler.spec.VerdictQueries: non-public members of other classes reached: 0 (in 0 classes); public members reached: 113
=== com.legend.planner.SidePlanner: non-public members of other classes reached: 3 (in 1 classes); public members reached: 43
    planner.BodyPlanner: [lowerAndPrepare(5), lowererFor(4), prepare(2)]
=== com.legend.lowering.CanonRider: non-public members of other classes reached: 0 (in 0 classes); public members reached: 0
=== com.legend.lowering.HostSideBatch: non-public members of other classes reached: 1 (in 1 classes); public members reached: 47
    lowering.SideOrdinal: [defined(1) [class not public]]
=== com.legend.compiler.spec.LineageTreeLines: non-public members of other classes reached: 0 (in 0 classes); public members reached: 29
=== com.legend.sql.JsonKeyOrder: non-public members of other classes reached: 0 (in 0 classes); public members reached: 8
=== com.legend.compiler.spec.AssertMessages: non-public members of other classes reached: 0 (in 0 classes); public members reached: 42
=== com.legend.compiler.spec.AssertLift: non-public members of other classes reached: 0 (in 0 classes); public members reached: 11
=== com.legend.compiler.spec.RelationCountAsserts: non-public members of other classes reached: 0 (in 0 classes); public members reached: 14
=== com.legend.compiler.spec.SeededStores: non-public members of other classes reached: 0 (in 0 classes); public members reached: 13
=== com.legend.compiler.spec.VerdictRoutes: non-public members of other classes reached: 0 (in 0 classes); public members reached: 9
=== com.legend.sql.ScanOrder: non-public members of other classes reached: 0 (in 0 classes); public members reached: 23
=== com.legend.planner.ConnectionLets: non-public members of other classes reached: 0 (in 0 classes); public members reached: 9
=== com.legend.planner.ProgramFacts: non-public members of other classes reached: 0 (in 0 classes); public members reached: 15
=== com.legend.planner.PlanningObserver: non-public members of other classes reached: 0 (in 0 classes); public members reached: 0
=== com.legend.result.Collector: non-public members of other classes reached: 0 (in 0 classes); public members reached: 2
=== com.legend.diagnostics.VerdictCensus: non-public members of other classes reached: 0 (in 0 classes); public members reached: 1
=== com.legend.probe.Shadow: non-public members of other classes reached: 0 (in 0 classes); public members reached: 22
=== com.legend.lowering.CanonicalRenderSql: non-public members of other classes reached: 6 (in 5 classes); public members reached: 108
    lowering.Fold: [conformValueEgress(2) [class not public]]
    lowering.LiteralSpelling: [declaredDouble(1)]
    lowering.LiteralSpelling$ValueLane: [GRID_FETCH [class not public]]
    lowering.MixedEncoding: [kindType(1) [class not public], writtenDigits(1) [class not public]]
    lowering.SideOrdinal: [withOrdinal(1) [class not public]]
```

Of VerdictSql's 21 (the probe's product-unreached.tsv on this head): 9 are themselves test-only and would move
with it (SideEqualities documentTexts, jsonDocuments, kindedRows, kindsOf, nullOf, single, unprintedGrid,
valueCells; SideOrdinal.inBranchOrder); 12 are product code and would become listed entries of the lowering
(SideEqualities carriesCells, cross, cteRows, listed, plainProjection, rowStructs, structRows, valueRows;
CollectionRelations.rows, SideOrdinal.defined, TaggedLists.root, ValueCollections.rowMajorTaggedList).
SidePlanner's 3 (BodyPlanner lowerAndPrepare, lowererFor, prepare) are product code.

The product calls four members of the two big files: VerdictQueries.valuesRead (compiler/spec/OrderView) and
wireDecidedKinds (planner/RootComparison), VerdictSql.falseWhereNoValue (lowering/SideEqualities) and
classExtentRows (planner/FramePlanner). They stay in the core when the files move.
