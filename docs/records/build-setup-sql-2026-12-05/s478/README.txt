S478's evidence (the confirming audit's note, 2026-12-05).

DuckDB's label for count(*), probed: Label.java, run with the product's DuckDB JDBC jar (duckdb_jdbc-1.5.6.0, the one
//spec:corpus_on_postgres carries):
    java -cp duckdb_jdbc-1.5.6.0.jar Label.java
printed:
    DuckDB v1.5.6: label=count_star() value=1

Postgres's move, from //spec:corpus_on_postgres on b68fc349 (logs/final/corpus_on_postgres.log, line 3560):
    [corpus2] FAIL meta::relational::tests::ddl::dropAndCreateTable :: DataError: ERROR: column t1.COUNT(*) does not exist | Position: 16

The source, read in the pinned legend-engine archive (+http_archive+legend_engine_src), testDdlGeneration.pure:
    :54  function <<test.Test>> meta::relational::tests::ddl::dropAndCreateTable():Boolean[1]
    :60  let result = executeInDb('select count(*) from bar_t', $c);
    :62  assertEquals(1, $result.rows->at(0).value('COUNT(*)'));
    :66  assertEquals(0, executeInDb('select count(*) from bar_t', $c).rows->at(0).value('COUNT(*)'));
