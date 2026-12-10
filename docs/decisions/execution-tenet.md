# The execution tenet: Java orchestrates, the database executes

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 32-77 at `ca100650`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**Execution tenet — an INVARIANT, not an aspiration (eviction program
closed 2026-08-18; claim recalibrated by
docs/ADVERSARIAL_TENET_AUDIT_2026_08_18.md):** *Java orchestrates, the
DATABASE executes.* The honest, measurable form: NO host interpreter
remains; the QUERY COMPILER executes no values; the egress boundary is
a small set of irreducible carriage sites plus a NAMED, SHRINKING
residue (the register in `JavaEvalLedgerTest`). Enforcement is
mechanical, with known limits (guards catch drift, not adversaries —
the audit's §3): `JavaEvalLedgerTest` (shrink-only pins on the
registered residue), `ArchitectureTest.javaSqlIsFunnelledToTheCharteredSeam`
(JDBC and the drivers only in the JDBC census's registered classes: one
list with `JdbcSurfaceCensusTest.REGISTER`, each class pinned to the acts
it may perform -- opens, checks, sends, loads, decodes, transacts, closes
-- and no `java.sql` or driver type in a public signature outside `exec`,
`noJdbcTypeInAPublicSignatureOutsideTheSeam`; D69, 2026-10-30; a session
is made by `exec` alone -- its connection the seam's, its state its own --
`onlyTheSeamMakesSessions`, D70, 2026-10-30; the judges and the
probes are planning-side work the runtime does not carry --
`com.legend.judge` and the driver (the root until step C), D71,
2026-10-30 -- and THE WALL:
`exec` depends on no planning library: `//core:exec`'s deps are base,
json, the records (model, execution_plan, sql, values, result) and the
switchboards (cache, diagnostics, error), pinned by
`tools/deps/core-layers.txt`, and the class-level rule
`ArchitectureTest.execReachesNoPlanning` allows an exec class those
packages and no other of `com.legend` -- D72, 2026-10-30),
`ArchitectureTest.theRunnerIsTheOneCallerOfTheSessionsStatements` (every
statement a session runs is the plan runner's: the probes, the seeds,
the system store's rows, the plan path's and the server's held database's
seeds are plan setup steps it sends -- "the doors", 2026-10-29, and the
three routings, D65; a raise a MariaDB or MySQL session holds is read
back by the seam from the two statements the plan's target declares (C2,
2026-11-12; the charter's A3(c)); in core's
main sources the seam `JdbcStatements` is the only JDBC sender (its
DuckDB bulk loader went with A2, 2026-11-10), the census's SENDS act -- the warehouse's server
and client, the datacube's Postgres tool and the test harnesses send
their own) and
`ArchitectureTest.theInterpreterPerformsNoJdbc` (the metamodel channel
cannot reach a connection — grid chains COMPILE to SQL at the exec
seam, `GridReads.tryLower`, scheduled for deletion by the
relation-typed `fetchDb` leg). The adjudication authority is `docs/TENET_CHARTER.md`
(clauses C1-C5) plus `docs/JAVA_EVICTION_PLAN.md` §1's decision rule
(query-time values → the DB; build-time model text → typed constants;
engine-exact text → a render TARGET of the one compiler). Consult them
before any "may Java compute this?" decision.
