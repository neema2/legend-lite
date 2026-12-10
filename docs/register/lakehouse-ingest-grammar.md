# lakehouse-ingest-grammar

| id | kind | legend-pure / legend-engine | lite | why, decided by | evidence | owner |
|---|---|---|---|---|---|---|
| lakehouse-ingest-grammar | representation | Legend's `###Lakehouse` `Ingest` grammar is closed: legend-engine's public history never held a parser for it; Studio sends its text to the engine and shows one written form | lite's own grammar for it: Studio's written form kept exactly (`Ingest x Snapshot<CSV> owner=AppDir(production='297484') [ T( c: Int ) pk=[ c ]; ]`), every other field spelled `key=value` with the wire's field name; the JSON is Legend's, held to legend-studio's round-trip fixtures | LITE-DESIGN-lakehouse, the user, 2026-10-29 (docs/DEEPHAVEN_TABLES_AND_SOURCES_2026_10_29.md §3a, §A.4) | `parser/section/LakehouseSectionGrammar.java`; `protocol/TailEmitter.java` `ingest`, `TailReader.java` `ingest`; `core/src/test/resources/lakehouse/` (legend-studio `18a8f8f`) | replaced when Legend's grammar is seen |
