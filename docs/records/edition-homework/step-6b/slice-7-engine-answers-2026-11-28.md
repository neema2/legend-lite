# Slice 7: what legend-engine answers for the leftover shapes (run 2026-11-28)

*Every row below was RUN on legend-engine 4.145.0 (`PlanGenerator`, `PlanExecutor`) over its H2 2.2.224, with no
server: the engine runner's jars (`bazel build //tools/engine-runner:testable`), the probe program of the step-6
homework (`docs/records/edition-homework/upstream-step6/EngineProbe.java.txt`, unchanged) and plain `java`, by the
recipe of `docs/result-boundary-homework/README.md` section 7. Beside this file: the model
(`slice-7-engine-model-2026-11-28.pure.txt`), the questions (`slice-7-engine-queries-2026-11-28.tsv.txt`) and the
probe's whole output (`slice-7-engine-raw-2026-11-28.txt`). One line was READ in the pinned source and is marked so.*

## The answer first

1. **`objectReferenceIn` under `!`, where a key column can be empty: legend-engine KEEPS the rows whose key is
   empty.** By the research's reading of lite's code (`slice-7-resolver-research-2026-11-28.md`, row 5; **read, not
   run**): the base's legend-engine door wrote a bare `=` a key column, which under `!` drops a row whose one key is
   empty and whose other key matches; after slice 7 every door writes `COALESCE(... , FALSE)` and keeps it. So for
   this shape slice 7 moves lite to legend-engine's answer. Nothing to preserve.
2. **A milestoning snapshot fetched with a date built to the hour: legend-engine drops the hour and compares with
   midnight of that day.** The base answered "never equal" at the doors; after slice 7 lite compares by the instant
   at every door. None of the three is another's answer. **Ruled by the user, 2026-11-28 ("Yes"): recorded as a register row,
   not built.**
3. **A membership over a mapped date-time column with a date built to the hour** (what slice 2's fix is about):
   legend-engine refuses `date(...)` in a store query, and for an hour LITERAL it again compares with midnight. So
   the base's "never equal" there was never legend-engine's answer; the fix keeps the base's answer, which is the
   same meaning the door gives the comparison outside a store.

## The data

`E` and `PROD` each hold three rows whose date-time is `2015-04-16 14:00:00` (named `at14`), `2015-04-16 00:00:00`
(`midnight`) and `2015-04-16 15:30:00` (`at1530`). `TH (K1, K2, LABEL)` holds `(1, 2)`, `(1, 3)`, `(NULL, 2)` and
`(5, NULL)`; its mapping's primary key is `(K1, K2)`.

## A. A membership over a to-many property mapped through a join to a TIMESTAMP column

`p::Person.all()->filter(p | $p.events.at->contains(<date>))->project([p | $p.name], ['name'])`

| Id | `<date>` | The comparison legend-engine writes inside its `exists (...)` | Rows |
|---|---|---|---|
| A1 | `%2015-04-16T14:00:00` | `"e_0".AT = TIMESTAMP'2015-04-16 14:00:00'` | `at14` |
| A2 | `%2015-04-16T14` (to the hour) | `"e_0".AT = TIMESTAMP'2015-04-16'` | `midnight` |
| A3 | `date(2015,4,16,14)` | **refused**: "No SQL translation exists for the PURE function `date_Integer_1__Integer_1__Integer_1__Integer_1__DateTime_1_`" | none |
| A4 | `%2015-04-16T14:00:00.000+0000` | `"e_0".AT = TIMESTAMP'2015-04-16 14:00:00.000'` | `at14` |
| A5 | `%2015-04-16` (a day) | `"e_0".AT = DATE'2015-04-16'` | `midnight` |
| A6 | `%2015-04-16T14->in($p.events.at)` | as A2 | `midnight` |

## D. A table milestoned by a business snapshot date held in a TIMESTAMP column

`p::Prod.all(<date>)->project([p | $p.name], ['name'])`

| Id | `<date>` | The filter legend-engine writes | Rows |
|---|---|---|---|
| D1 | `%2015-04-16T14:00:00` | `"root".SNAP = TIMESTAMP'2015-04-16 14:00:00'` | `at14` |
| D2 | `%2015-04-16T14` (to the hour) | `"root".SNAP = TIMESTAMP'2015-04-16'` | `midnight` |
| D3 | `date(2015,4,16,14)` written inside `all(...)` | **refused when compiled**: "Can't find property 'all' in class 'meta::pure::metamodel::type::Class'" | none |
| D4 | `%2015-04-16T14:00:00.000+0000` | `"root".SNAP = TIMESTAMP'2015-04-16 14:00:00.000'` | `at14` |
| D5 | `%2015-04-16` (a day) | `"root".SNAP = DATE'2015-04-16'` | `midnight` |
| D6 | `let d = date(2015,4,16,14); ... all($d)` | `"root".SNAP = TIMESTAMP'2015-04-16'` | `midnight` |
| D7 | `let d = %2015-04-16T14; ... all($d)` | `"root".SNAP = TIMESTAMP'2015-04-16'` | `midnight` |

So legend-engine has no "never equal" in a store query. A date-time to the second compares by its instant; a date
to the hour, a literal or one built by `date(...)` and held in a variable, is written without its hour and so
compares with midnight (the same was run for a plain `$r.TS == %2015-04-16T14` on 2026-11-27,
`upstream-step6/answers-request-3-2026-11-27.md`, "not traced in source").

## C. `objectReferenceIn` over a mapping whose primary key is two columns that may be empty

The reference names the key `(1, 2)`.

| Id | Written | The statement legend-engine writes | Rows |
|---|---|---|---|
| C1 | `filter(t \| $t->objectReferenceIn(ref))` | `where concat("root".K1, ',', "root".K2) in ('1,2')` | `(1, 2)` |
| C2 | `filter(t \| !$t->objectReferenceIn(ref))` | `where not concat("root".K1, ',', "root".K2) in ('1,2') or concat("root".K1, ',', "root".K2) is null` | `(1, 3)`, `(NULL, 2)`, `(5, NULL)` |
| C3 | kept as a column, `project([..., t \| $t->objectReferenceIn(ref)], ...)` | `('ASOR:<the reference's own text>') in ('1,2') as "isIn"` | `false` for all four rows, the row `(1, 2)` included |

**read** (`core_relational/relational/pureToSQLQuery/pureToSQLQuery.pure`, `processObjectReferenceIn`): for more
than one key column legend-engine writes no equality a column; it concatenates the key columns with commas and asks
whether that text is in the list of the references' key texts. C3 is legend-engine's own defect outside a filter:
it compares the reference's text, not the row's key.

## What follows for slice 7

| Shape | Base, at the doors | After slice 7 | Legend-engine | What it needs |
|---|---|---|---|---|
| `objectReferenceIn` under `!`, a key column empty | **read, not run:** legend-engine's door could drop the row (a bare `=`); lite's and legend-pure's kept it | **read, not run:** every door keeps it | keeps it (C2, run) | nothing: the new answer is legend-engine's |
| The same kept as a value | not run here | not run here | `false` for every row (C3), its defect | not slice 7's; lite's answer there was not examined |
| A snapshot fetched with `date(y,m,d,h)`, the column a TIMESTAMP | never equal: no row | by the instant: the row at that hour | compares with midnight (D6) | a register row, no code (ruled by the user, 2026-11-28) |
| A membership (`contains`, `in`) with `date(y,m,d,h)` | never equal | never equal, with the fix of the build specification's rule 6 | refuses `date(...)` (A3); an hour literal compares with midnight (A2) | the fix; the difference from legend-engine is older than slice 7 |
| `tdsContains` with `date(y,m,d,h)` | never equal | by the instant, unless it gets the same fix | not run (the same generator as A) | the same fix (ruled by the user, 2026-11-28: fixed now) |

**Not run:** `tdsContains`; any database but H2; legend-pure (it has no store execution of its own to ask); what
lite's doors answer for an hour LITERAL (`%2015-04-16T14`) inside a store query, which the record of 2026-11-27
already lists as to be checked.
