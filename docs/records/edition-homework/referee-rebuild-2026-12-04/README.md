# The referee rebuild: research, homework and spike (2026-12-04)

Asked by the user ("kick off the research and homework and spike piece of referee rebuild so we get a deep
understanding and real spike code that proves it out"); the queue of record's row 3
(`one-edition-CLOSE-OUT-PLAN-2026-12-04.md` section 6). Branch `claude/spike-referee-f4703r` (from `ceaeacbdc`); nothing
merged anywhere; no pin moved on any other branch.

| File | What |
|---|---|
| `1-HOMEWORK.md` | the referee today, class by class and measured over the corpus per lane |
| `2-DESIGN.md` | the program the door writes; setup; the H2 mode; declines; forks; deletions; the checklist |
| `3-SPIKE.md` | the spike's steps and every number they measured |
| `appendix-A-classes.md`, `-B-compare-and-db.md`, `-C-product.md` | the research, with file:line citations |

## The verdict

**Does it work?** The answers: largely yes. Of the flat-golden matches today, **1,047 of 1,188 (88%) on DuckDB and 1,025
of 1,167 on H2 still match** when the golden is read by the product on the product's own H2 and judged by the product's
comparison; **1,102 (93%) and 1,081** with the door's one cast per column to our declared type. The rest: 44 a golden
Decimal against our `Number` (a ruling), 33 paged chains and 5 multi-node plans declined, 2 row counts the referee's
leniency hid, 2 NULL-typed columns. The H2 version (legend-engine's 2.1.214 to the product's 2.5.252) moves 6: 4 gained,
2 declined.

**The plumbing: not yet.** The spike proved the golden can only be read as a step of the body's own plan: the runtime
wall refused a read at the verdict (a run plans nothing, a run starts no run). And the product cannot yet put that
step on a second database: the probe's golden, written `->from(<reference runtime>)`, ran on the lane's DuckDB with no
refusal ("h2version does not exist"), and a body naming two runtimes is refused. One program over two connections needs
exec's sessions per target, a raw read placed on its connection's target, and the host judge's sides on two targets.

**What it costs in passing tests** (the spike's numbers, both lanes about the same): about 141 of today's flat matches
strictly, 86 with the cast (44 `Number`, 38 declined, 2 row counts, 2 NULL columns), plus the 419 graph-fetch matches
unless the door projects our side (unmeasured); 6 from the H2 version (4 of them gains).

**What it deletes:** about 4,170 lines of whole classes (the replay referee, its comparison, its plan replay, its ledger,
its record, its hook, its H2 2.1.214 and its jar) and about 550 in part. **The real build:** plumbing in the product (600
to 1,000 lines), the door's rewrite (about 300), build 8's two parts, the graph-fetch projection; three to four builds'
worth.

**Timings, each corpus pass alone:** base DuckDB 87 s, H2 55 s; the spike's measuring pass 88 s and 61 s (a measurement
that reads each golden twice, not the program form, whose cost was not measurable without its plumbing).

## The user's questions (one line each)

1. The reference H2: the product's own 2.5.252 (6 asserts move) or legend-engine's 2.1.214 (a second H2 in exec)?
2. A golden Decimal against our `Number` column (44): compare both as Float, or let them diverge?
3. Graph fetches (419 matches): our side projected flat by the door, or declined?
4. Paged chains (33): declined, or a page-membership comparison added to the product?
5. The plumbing: one program with a session per target (exec's "one session per program" loosened), or two programs
   compared by the test runner?
