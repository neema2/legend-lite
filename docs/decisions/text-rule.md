# The text rule: which texts the database writes and which the edge writes

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 359-382 at `ca100650`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**The text rule — which texts the database writes and which the edge writes (the user, 2026-11-29: "pure functions
that print well specified things that are cheap in SQL are fine, it's the whole 'try to print a float like java in
SQL' that I'm really trying to get rid of - the rule could even be 'things that java prints like floats that are
expensive to replicate in SQL should be pushed to the edge in JAVA' what do you think the rule should be"; the wording
below was put back to them and ruled the same day: "Yes") `[CONVENTION]`.** The line is drawn at WHO DEFINES THE
FORMAT, with cost as the second test ("expensive" drifts: a cheap-enough CASE tree on one database is how Java's
print got imitated per dialect).
1. **The function defines the format** (pad to a width, wrap in quotes and escape, a fixed prefix or suffix, join
   with a separator): the database writes it, on every door, where it costs a cast or one native function a value.
   A format of this kind that would need a CASE tree per dialect goes to the edge or is refused.
2. **Upstream's Java runtime defines the format** (a value's own spelling: a Float's digits, a Decimal's scale, a
   date-time's precision): never imitated in SQL. The product has one spelling a type, the database's cheapest;
   upstream's spelling is written in Java at the edge where the print is at the end (the print rule), and in the
   middle of a computation it is lite's spelling, a row of the register.
3. *Test:* can the format be said in one line without "as Java prints it"? Then SQL. Otherwise the edge.

Applied 2026-11-29: `format`'s zero padding, `%r` and `toRepresentation`'s quotes, `%` and `D` are formats the
function defines and stay in SQL (`lowering/PureTexts`, the functions legend-pure's and legend-engine's editions
call and lite's edition refuses where it is typed, since the one-edition program's L4, 2026-12-03, amended under the
plan of record's item 22 (4): `edge/EdgePureOnlyTexts` until then; an instance's `toString` stays there too,
legend-pure's own name for an instance, compatibility only); each row's text in test code (`$r.values->makeString(',')`, a cell's
`toString()` joined to literals) is a value's own spelling, the edge's (`edge/PureRelationText.rowTexts`). Measured:
`docs/records/edition-homework/step8/print-census-2026-11-29.md`.
