# C2: `//pct:pct_channel_b_bigquery` red on `coalesce*_AllEmpty` (root cause, 2026-12-10)

Worker C of the heavy-failures program (`ORCHESTRATE.md` on `claude/heavy-failures-brief`, section 4, C2).

**Landed (2026-12-10) as PR #187 (merged `2f1ab3bc`), wider than section 3 proposed.** Three xhigh landing audits
shaped it. Below the root, a NULL-shaped value is `CAST(NULL AS <its own declared type>)` (`ownNulls`): in a union
branch, the union's column (`unionDeclared`); in a CTE body or a derived table, its own declared type. Numeric and JSON
types are left as written. The root rule, renamed `labeledNulls`, is unchanged. The text below is the report as it was
put to the user, so its line references (`rootNulls`, `BigQuery.java:473`) are main's before #187.

## 1. Root cause

`assertEquals([], coalesce([], []))` (and its 3- and 4-argument forms): the host judge batches the two sides into one
`UNION ALL` (`testplan.HostSideBatch.batch`). The actual side is inline: its value is
`Call[COALESCE, [NullLit[Bottom], NullLit[Bottom]]]`, of type Bottom, under an output column labelled `VARCHAR`. The
other branch's slot for it is `CAST(NULL AS STRING)`, typed by that label. BigQuery types a bare `NULL`, and so
`COALESCE(NULL, NULL)`, as INT64, so the union's column 4 is STRING in one branch and INT64 in the other.

**The BigQuery dialect already knows this case.** `BigQuery.rootNulls` writes a value that is NULL by its shape
(`nullValued`: "a COALESCE of NULLs (a bare NULL is an INT64 here: COALESCE(NULL, NULL) is an INT64 column under a
VARCHAR label, measured)") as `CAST(NULL AS <its label>)`. It does so **only at the root select** (`depth == 0`, with the
statement's root labels). In the batch the `COALESCE` sits in a union branch inside the derived table `__u`, at depth 1,
so it is written bare. The expected side's `NULL` sits in the CTE `__bs0`, rendered at depth 0 under the same labels,
and is written `CAST(NULL AS STRING)`. Hence the mismatch.

**The brief's two other readings, corrected:**
- **Jaro-Winkler is already ledgered** for BigQuery (`ledger.tsv:225-226`, `DialectCapability: JARO_WINKLER reached
  BigQuery`). The two cases print as ERROR but match their rows. The gate's mismatch is the three `coalesce` cases
  alone (`does not match its ledger (3)`). Nothing more is needed for them.
- **"The other 14 of the 19":** none is missing. The 19 of 2026-12-04 were 16 essential tests (the date constructors,
  `datePart`, `adjust`, `parseDate`) and these 3. PR #152 (2026-12-06) moved the 16 from FAIL to PASS: its description's
  first row, "PCT channel B, BigQuery (essential): 16 date and parseDate tests: FAIL ('UNION ALL has incompatible
  types', red on main) → PASS". 16 + 3 = 19.
- `[pct] bigquery: expected failures match by containing their text, NOT PINNED WHOLE YET` is information, not a
  failure: BigQuery is on `NotPinnedYet.LANES` (the honest-verdicts build, 2026-12-05), whose rows match by `contains`
  until the lane's whole texts are pinned.

## 2. Evidence

- One run of the suite on the account (`tools/cloud-lane-credentials.sh bigquery`, then
  `bazel test //pct:pct_channel_b_bigquery_unclassified --test_env=JAVA_TOOL_OPTIONS`, the test JVM given the proxy's
  truststore), with a temporary debug line in `JdbcStatements.send` printing a refused statement (not committed):
  `channel B bigquery Unclassified does not match its ledger (3)`, the three `coalesce*_AllEmpty`, and 88 PASS. The
  refused statement:

  ```sql
  WITH __bs0 AS (SELECT 0 AS `__ix`, 1 AS `__rn`, CAST(NULL AS STRING) AS `__h0_0`, CAST(NULL AS STRING) AS `__h1_0`)
  SELECT `__u`.`__ix` AS `__ix`, `__u`.`__rn` AS `__rn`, `__u`.`__h0_0` AS `__h0_0`, `__u`.`__h1_0` AS `__h1_0`
  FROM (
    SELECT `__bs0`.`__ix` AS `__ix`, ... FROM __bs0 AS `__bs0`
    UNION ALL
    SELECT 1 AS `__ix`, 1 AS `__rn`, CAST(NULL AS STRING) AS `__h0_0`, COALESCE(NULL, NULL) AS `__h1_0`
    FROM (SELECT COUNT(1) AS `__n` FROM __bs0 AS `__bs0`) AS `__g0`
  ) AS `__u`
  -- Column 4 in UNION ALL has incompatible types: STRING, INT64 at [7:3]
  ```

- The same batch's MIR (DuckDB's channel B, a temporary debug line in `HostSideBatching`):
  `Projection[expr=Call[fn=COALESCE, args=[NullLit[type=Bottom[]], NullLit[type=Bottom[]]], type=Bottom[]],
  alias=__h1_0, out=OutputCol[name=__h1_0, type=VARCHAR, ...]]`. The expected side is
  `Projection[expr=NullLit[type=Bottom[]], alias=__h0_0, out=OutputCol[... type=VARCHAR ...]]`.
- `BigQuery.java:473` `rootNulls`: `if (depth != 0 || labels == null ...) return s;`.

## 3. Proposed fix

In the BigQuery dialect, type a NULL-shaped value by its label in **every branch of a `UNION ALL`**, not only at the
root. A union's output columns are the labels its branches must share, so each branch's select is written with the
union's outputs as its labels, as `rootNulls` already does for the root. This is the dialect's own existing rule (a bare
NULL is INT64 on BigQuery), applied where BigQuery needs it, from the MIR's own labels. No test-runner change. A dialect
unit test renders this batch's shape and checks for `CAST(NULL AS STRING)` in the second branch.

Not recommended: casting inline values in `HostSideBatch` (the runner would be typing SQL, which is the dialect's job,
invariant 3).

**Observed, not this item's cause:** a Bottom-typed value (an empty `[]`) is labelled `VARCHAR` in the planned side. I
have not traced where that label is chosen. If it is a default, it is an invariant-4 question for the core, separate
from this fix.

## 4. What moves

- `coalesce_AllEmpty`, `coalesce2_AllEmpty`, `coalesce3_AllEmpty` on BigQuery's channel B: ERROR → PASS. They are not
  ledgered, so the lane goes green. Every other lane already passes them.
- BigQuery's SQL: a NULL-shaped projection in a non-root union branch is written `CAST(NULL AS <label>)`. No other
  dialect changes. No register row: lite's answer becomes Pure's, the empty list.
- The known-red entry `//pct:pct_channel_b_bigquery` can come off once a cloud run passes it.

## 5. Needs the user's ruling

None on semantics. The fix needs one cloud run (`run-cloud` once on the final commit, or the suite run by hand from the
session as here).
