# Slice 7: the door shapes nobody had run, run on lite (2026-11-28)

*Each row is lite's PLANNED STATEMENT for the query, read at the landed base (`bc114f81e`) and on slice 7's head, at
lite's own door, legend-pure's (`PureText.UPSTREAM`) and legend-engine's API door (`PureText.PURE_V1`), on the
platform's database. Run with a scratch probe test (branches `claude/one-equality-probe` and
`claude/one-equality-probe-on-base`, never to land); "the same" means the two statements are equal to the letter.
The model is the one legend-engine was asked the same questions over
(`slice-7-engine-answers-2026-11-28.md` on the research's branch), its key membership over ONE key column: lite refuses
a key of two columns by name at every door ("objectReferenceIn needs a single-pk set"), before and after.*

## The answer first

- **One statement moved at a door: a milestoning snapshot fetched with a date built to the hour** (`date(2015, 4,
  16, 14)` held in a variable). At legend-pure's and legend-engine's doors it was "never equal" and is now compared
  by the instant, as at lite's own door. Register S434; held by
  `UpstreamTiesTest.aSnapshotFetchedWithADateBuiltToTheHourIsComparedByItsInstantAtEveryDoor`.
- **The key membership (`objectReferenceIn`) did not move**, under `!`, as a filter or kept as a value: one
  statement at every door, before and after. The research's reading that legend-engine's door could drop a row with
  an empty key did not hold for a key of one column, and lite plans no key of two.
- **The memberships with a built date are "never equal" at the two compatibility doors, before and after** (the
  fix of the plan's sections 11 and 12, and `tdsContains`'s).
- **An hour LITERAL is compared by its instant at every door, before and after** (listed since 2026-11-27 as to be
  checked): legend-engine compares it with midnight.
- **`relation::in` inside a class filter is refused at every door, before and after** ("store resolution left
  getAll unresolved"): no shape was found that reaches the code the second audit's H-B names, so that fix is held by
  the registry's test alone (`UpstreamTiesTest.theEqualityAMembershipIsDefinedByIsItsOwnFunctions`).

## Every row

| The query's comparison | Door | The landed base | Slice 7 | |
|---|---|---|---|---|
| `$p.events.at->contains(%2015-04-16T14)` | lite | `EXISTS (SELECT * FROM E AS t1 WHERE t0.ID = t1.PID AND t1."AT" = TIMESTAMP '2015-04-16T14:00:00` | `EXISTS (SELECT * FROM E AS t1 WHERE t0.ID = t1.PID AND t1."AT" = TIMESTAMP '2015-04-16T14:00:00` | the same |
| `$p.events.at->contains(%2015-04-16T14)` | legend pure | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | the same |
| `$p.events.at->contains(%2015-04-16T14)` | legend engine | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | the same |
| `$p.events.at->contains(date(2015, 4, 16, 14))` | lite | by the instant (the built date read as the instant it names) | by the instant (the built date read as the instant it names) | the same |
| `$p.events.at->contains(date(2015, 4, 16, 14))` | legend pure | never equal, both sides read | never equal, both sides read | the same |
| `$p.events.at->contains(date(2015, 4, 16, 14))` | legend engine | never equal, both sides read | never equal, both sides read | the same |
| `%2015-04-16T14->in($p.events.at)` | lite | `EXISTS (SELECT * FROM E AS t1 WHERE t0.ID = t1.PID AND t1."AT" = TIMESTAMP '2015-04-16T14:00:00` | `EXISTS (SELECT * FROM E AS t1 WHERE t0.ID = t1.PID AND t1."AT" = TIMESTAMP '2015-04-16T14:00:00` | the same |
| `%2015-04-16T14->in($p.events.at)` | legend pure | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | the same |
| `%2015-04-16T14->in($p.events.at)` | legend engine | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | `t1."AT" = TIMESTAMP '2015-04-16T14:00:00' ) AS t2 ON t0.ID = t2.PID WHERE t2.PID IS NOT NULL` | the same |
| `$e->tdsContains([e / date(2015, 4, 16, 14)], <the events' at column>)` | lite | by the instant (the built date read as the instant it names) | by the instant (the built date read as the instant it names) | the same |
| `$e->tdsContains([e / date(2015, 4, 16, 14)], <the events' at column>)` | legend pure | never equal, both sides read | never equal, both sides read | the same |
| `$e->tdsContains([e / date(2015, 4, 16, 14)], <the events' at column>)` | legend engine | never equal, both sides read | never equal, both sides read | the same |
| `date(2015, 4, 16, 14)->in(<a relation of the events' at>)` in a class filter | lite | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | the same |
| `date(2015, 4, 16, 14)->in(<a relation of the events' at>)` in a class filter | legend pure | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | the same |
| `date(2015, 4, 16, 14)->in(<a relation of the events' at>)` in a class filter | legend engine | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | the same |
| the same, filtering another class | lite | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | the same |
| the same, filtering another class | legend pure | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | the same |
| the same, filtering another class | legend engine | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | REFUSED: NotImplementedException: store resolution left getAll(m::Event) unresolved — the query shape around it is not supp | the same |
| `let d = date(2015, 4, 16, 14); Prod.all($d)` | lite | by the instant (the built date read as the instant it names) | by the instant (the built date read as the instant it names) | the same |
| `let d = date(2015, 4, 16, 14); Prod.all($d)` | legend pure | never equal, both sides read | by the instant (the built date read as the instant it names) | **MOVED** |
| `let d = date(2015, 4, 16, 14); Prod.all($d)` | legend engine | never equal, both sides read | by the instant (the built date read as the instant it names) | **MOVED** |
| `Prod.all(%2015-04-16T14)` | lite | `t0.SNAP = TIMESTAMP '2015-04-16T14:00:00'` | `t0.SNAP = TIMESTAMP '2015-04-16T14:00:00'` | the same |
| `Prod.all(%2015-04-16T14)` | legend pure | `t0.SNAP = TIMESTAMP '2015-04-16T14:00:00'` | `t0.SNAP = TIMESTAMP '2015-04-16T14:00:00'` | the same |
| `Prod.all(%2015-04-16T14)` | legend engine | `t0.SNAP = TIMESTAMP '2015-04-16T14:00:00'` | `t0.SNAP = TIMESTAMP '2015-04-16T14:00:00'` | the same |
| `!$t->objectReferenceIn(ref)`, one key column that may be empty | lite | `NOT coalesce(t0.K1 IN (1), FALSE)` | `NOT coalesce(t0.K1 IN (1), FALSE)` | the same |
| `!$t->objectReferenceIn(ref)`, one key column that may be empty | legend pure | `NOT coalesce(t0.K1 IN (1), FALSE)` | `NOT coalesce(t0.K1 IN (1), FALSE)` | the same |
| `!$t->objectReferenceIn(ref)`, one key column that may be empty | legend engine | `NOT coalesce(t0.K1 IN (1), FALSE)` | `NOT coalesce(t0.K1 IN (1), FALSE)` | the same |
| the same kept as a column | lite | `SELECT t0.LABEL AS label, coalesce(t0.K1 IN (1), FALSE) AS isIn FROM TH AS t0` | `SELECT t0.LABEL AS label, coalesce(t0.K1 IN (1), FALSE) AS isIn FROM TH AS t0` | the same |
| the same kept as a column | legend pure | `SELECT t0.LABEL AS label, coalesce(t0.K1 IN (1), FALSE) AS isIn FROM TH AS t0` | `SELECT t0.LABEL AS label, coalesce(t0.K1 IN (1), FALSE) AS isIn FROM TH AS t0` | the same |
| the same kept as a column | legend engine | `SELECT t0.LABEL AS label, coalesce(t0.K1 IN (1), FALSE) AS isIn FROM TH AS t0` | `SELECT t0.LABEL AS label, coalesce(t0.K1 IN (1), FALSE) AS isIn FROM TH AS t0` | the same |
| the same as a filter | lite | `coalesce(t0.K1 IN (1), FALSE)` | `coalesce(t0.K1 IN (1), FALSE)` | the same |
| the same as a filter | legend pure | `coalesce(t0.K1 IN (1), FALSE)` | `coalesce(t0.K1 IN (1), FALSE)` | the same |
| the same as a filter | legend engine | `coalesce(t0.K1 IN (1), FALSE)` | `coalesce(t0.K1 IN (1), FALSE)` | the same |
