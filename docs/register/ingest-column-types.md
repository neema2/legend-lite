# ingest-column-types

| id | kind | legend-pure / legend-engine | lite | why, decided by | evidence | owner |
|---|---|---|---|---|---|---|
| ingest-column-types | outcome | a written ingest column's type is a relation type's (`Int`, `Varchar(200)`, Pure types); how each lands in a table is the lakehouse's, unseen | lite's table type: the precise primitives as their relational types, `Boolean` a BIT, `StrictDate` a DATE, `DateTime` a TIMESTAMP, `String` an unbounded VARCHAR; a type naming no width (`Integer`, `Float`, `Number`) refused by name | invariant 4, 2026-10-29 | `model/IngestDefinition.java` `columnType` | — |
