# 2026-10-23 — a mixed selection's winner as a tag plus typed slots: the spelling carrier leaves max, min, greatest, least and mode

The user, on `[1, 2.5]->max()`: "is there really no way to do mixed lists without casting to string?", then "do the
right design and fixes now towards the correct architecture". The design is `docs/RESULTS_AND_RENDERERS_2026_10_22.md`
§5a (ratified that day). Every candidate's kind is static; only the choice is dynamic. So the database returns the
choice -- a tag -- and each kind present has a slot of its own type. Nothing is spelled unless a query asks for text.

- **MIR.** `SqlExpr.Tagged(tag, comparable, candidates)` and `SqlType.Tagged(slots)`, the distinct (kind, SQL type)
  pairs. No dialect renders the value: `AnsiSqlRenderer` and `MongoDb` refuse it by name; a cast to the tagged type
  is the identity (the column holds the tag; the label says what it indexes, as a LITERAL label rides on text).
- **Lowering.** `MixedEncoding.MixedElems` carries a third channel, the candidates, beside the spellings (the lists'
  still: the mixed `sort` rides them, step B) and the comparables. The five selection rules return `tagged(winner)`;
  `mode` its last position. A comparison, an equality or `compare` over a tagged value reads its comparable
  (`Scalars.COMPARISONS`); `toString` prints each candidate by its own static kind (a Decimal with its D, as the
  spelling carrier's print form kept it); any other consumer meets the renderer's refusal.
- **Egress.** `Lowerer.taggedRoot`: the tag and each candidate computed once in an inner select; the root projects
  `value`, the slot index, typed as the carrier, and `value__i` per slot, the candidate cast to the slot where its own
  type differs (`SqlType.Tagged.slotColumn`, the one owner of the name). A many-valued tagged root is refused by name
  (step B). `Fold.conformValueEgress` leaves the tag and its slots as built.
- **Plan.** The column's slot is `TAGGED<Integer BIGINT, Float DOUBLE, Decimal DECIMAL(2,1)>` (`ColumnFacts`);
  `MirJson` writes and reads the type; plan JSON format 10.
- **Decode.** `JdbcDecode.row` and `RowDecode.cells` read the tag, then that slot's column with its own type
  (`RowDecode.taggedSlot`); `JdbcStatements` counts the slots among the answered columns; the legacy `Executor` reads
  the same way until step 11 deletes it.
- **Text.** `Render.tdsTextCell`, `jsonCell` and the CSV `cell` spell `CASE tag WHEN i THEN <slot i as its kind>`
  (`Render.perSlot`); the wires present the logical columns alone (`Render.presented`: `TdsTextWrap`, `WireRender`).
  The judges' canon is the same CASE over the tag (`CanonicalRenderSql.taggedCanon`).

Measured, the plain statement: `[1, 2.5, 3.0D]->max()` on the platform's engine 462 characters (4,290 before), on
Snowflake 674 (21,257); `mode` over `[1, 2, 2.5, 2.5]` 617 and 3,232 (8,380 and 53,427). The typed seam reads 3.0D
as a Decimal at scale 1, 2.5 as a Float, 3 as an Integer (`TaggedSelectionTest`); the TDS text prints `3.0D`, `2.5`,
`3`. A dialect with no list encoding (H2) refuses the tag's `LIST_POSITION` by name, as it refused the spelling
carrier's `LIST_GET` with a computed index; its PCT lane runs the relation suite alone.

The Snowflake lane at 1963bfbc: channel A 5 of 5 exact, standard 325 s against a same-hour BASE 269 s (the
statements over 20K characters gone: none in the window, the largest 14,554), the five suites 1,237 s against BASE's
1,236; channel B lost five date winners, every one a StrictDate beside a DateTime: the host judge read the DateTime
back from its TIMESTAMP slot at nine digits where the literal was written to the second. A DateTime's written
precision is part of the value and no TIMESTAMP keeps it, so the slot's kind carries it as a fact ({@code DateTime},
or {@code DateTime(n)} for a subsecond literal's n digits) and the reader presents the instant at it
(`PureDateLiteral.presentedAt`, `RowDecode.presented`; the follow-up commit). A list of one date kind is not tagged
and reads as before. At 31b55fa3 the Snowflake lane's channel B standard and essential are back at 205 and 335, zero
verdict or message changes against 1f7cd064 over 550 outcomes. The BigQuery lane at 1963bfbc: channel A exact on
BigQuery and Databricks, slightly faster than 1f7cd064 (974 s and 1,596 s against 1,053 and 1,669); channel B lost
the same five date winners on both, and BigQuery GAINED its Decimal pair (`testLeast_Number`, `testMin_NumbersArray`:
the Decimal travels in a DECIMAL(p,s) slot, which its BIGNUMERIC cannot shorten), so against the merge-base BigQuery
now loses `testFilterInstance` alone, which main loses too. At 31b55fa3 both clouds' channel B standard and essential
are green (BigQuery 205 and 330, Databricks 205 and 334: the five date winners back, nothing lost), the BigQuery
standard ratchet clean for the first time on this branch. Step A stands on every measured lane.

Not in this landing (step B): the mixed `sort`, the Any-kind list carrier and a mixed collection at a root keep the
spellings; the `LITERAL` slot, `LiteralText.parse` and the dialects' physical types for it go with them.

Local, at 8159fbec and 860c41d2: the core suite's 26 packages green (`PlanJsonTest`'s format pin moved to 10); the
platform's five PCT suites exact (`//pct:pct_duckdb`, no item removed, replaced or added), MongoDB's five exact
(`//pct:pct_mongodb`) with `//core:mongodb_plan_test`; channel B on SQLite (standard, essential) and H2 (relation)
unchanged; `//gates:local` green but the known root-container `initdb` refusals (the Postgres targets, datacube's
`verify_app`), after four guard findings fixed where the guards point (860c41d2: the runner names a slot column
through `ExecutionPlan.Column.taggedSlotColumn`, the tag read through existing JDBC accessor sites so the ratchet
stays at 21, the comparison set in declaration order, the dead `kindName` deleted); the guardrails rerun green once the JSON-row path guarded a null tag as the JDBC path does (this commit). The lanes re-measure
channels A and B against the merged head next, Snowflake's standard suite timing first.
