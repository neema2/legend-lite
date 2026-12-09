# 2026-10-18 — The pivot homework against upstream's real code: the generated name as the engine labels it on every wire

The note: `docs/PIVOT_UPSTREAM_HOMEWORK_2026_10_18.md` (the user's question after step 7's first landing: "do we
need more homework for pivot on upstream real code?"; "do the homework"). The reading is its §1, with every citation
into the pinned engine checkout (spec input only); the findings its §2; the register rows S106 to S108.

**What was found.** The engine's generated column name carries the single quotes everywhere (`'2000__|__newCol'`:
DuckDB's `concat('''', year, '''')` and the static form's aliases, the interpreter's `PivotColumnInfo`, the PCT's
expected text and casts, the serializers' headers and keys); only a cast pivot executes there (every `pivot` is
`Relation<Any>`, and the executor refuses a label absent from the plan's columns); H2 refuses every pivot; the group
rule, the absent cast key and the composite key hold as lite has them. Lite's physical and typed name is bare,
presented quoted by one rule on the TDS text, the legacy route's columns and a cast's label -- but the CSV wire's
header and the JSON wires' keys printed the bare name (static and dynamic): one result named two ways across its
carriers, and not the engine's way. The static-pivot probe that failed to type in the first pass used a form the
engine does not have either (`~[year]` with values); the engine's form types and runs.

**What landed.**
1. `lowering/Render`: `csvWire`'s header and the JSON row's keys (`jsonMembers`, factored from `jsonRowOf`) through
   `Type.RelationType.presentPivotName`; the dynamic pivot's CSV header through `generatedName` (the key's text, the
   separator and the alias between literal quotes); the dynamic pivot's JSON wire built from its cells as its CSV
   and TDS text are (`jsonWireOfDynamicPivot`, replacing `jsonWireOfRows`: the keys subquery, each member read from
   the row's own JSON and tokenised by its template's type), which retires step 4's named residue (the database's
   own tokens on that one wire); `PivotKeys` (the three dynamic builders' one keys subquery), `generatedCell`.
2. `lowering/WireRender.wrap`: the dynamic road dispatches both wires from the one pivot, its static columns and
   templates (a switch over the format, no default).
3. `PlanMakerTest.aDynamicPivotsTextIsBuiltByTheDatabase_asTheLegacyProbeBuildsIt`: the CSV and JSON pins moved to
   the engine's names with the reason; a static pivot's CSV and JSON added.
4. `docs/SEMANTICS_REGISTER.md`: S106 (an uncast pivot answers here, not in the engine), S107 (the name's physical
   spelling bare, presented as the engine's), S108 (H2: a static pivot answers, a dynamic one is refused by the
   row-JSON capability).

**Verdicts (this tree).** `//core:core_tests_root` (54.8s) and `//core:core_tests_lowering` (22.4s) pass -- the pivot cases of
`PlanMakerTest` on DuckDB among them (the dynamic pivot's TDS text, CSV and JSON; the static pivot's CSV and JSON; the
cast cases). The chain on this tree (the commit that follows, 2026-10-18 20:50 to 21:20 in the cloud container, root behind
the proxy): `//gates:core` under the unprivileged Postgres wrapper 45 of 45 (the integration lane 218s, the Cypher
parity lanes 224s and 165s); `//pct:pct_duckdb` and `//gates:pct_channel_b` 11 of 11 (the discipline guard cached;
the DuckDB relation suite 150s); `//spec:corpus_h2` 6 of 6 and `//spec:corpus_duckdb` 6 of 6 -- all four judges
ran (their verdict files written 21:08 to 21:20), each verdict 0, and every measured roster byte-identical to its
committed one (the five roster diff-tests of each lane reported cached on identical inputs: exact, the host
engine-order register included). Not run: the manual MongoDB plan test (no pivot among its cases). The corpus holds no
pivot, so the wires' change there is the name rule's identity on every separator-free name and the JSON members'
equal-output factoring.

**Not changed, recorded.** The physical and typed spelling (the homework note's §5); the H2 dynamic refusal's wording
(S108).
