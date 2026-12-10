# ingest-function-dataset

| id | kind | legend-pure / legend-engine | lite | why, decided by | evidence | owner |
|---|---|---|---|---|---|---|
| ingest-function-dataset | scope | an ingest dataset made by a Pure function is a materialized view, typed by its function | lite types a dataset made by a plain read of another store's table (`\|#>{db.table}#`): its columns are that table's; any other function is refused by name until materialized views land | docs/DESK_DATA_ROADMAP_2026_10_29.md A1 and stage F | `model/IngestDefinition.java` `database` | roadmap stage F |
