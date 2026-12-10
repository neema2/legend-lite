# The six tenets, and the one exception: the edition

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 132-188 at `a3152dc6`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**The six tenets (adopted by the user, 2026-11-19: "Adopt tenets yes";
`docs/records/compat-rules-of-record-2026-11-19.md`) `[CONVENTION until B5's
guards]`.** Each has a test, so it cannot quietly erode. The tests are
questions a reviewer asks; nothing turns red until B5's guards land. Cite
them as "tenet N of the six", never as "invariant N": the invariants below [now `AGENTS.md`, "Invariants", and `docs/decisions/the-invariants.md`]
and `core/README.md`'s are separate lists.
1. **The database computes.** In the PRODUCT, every value a program produces
   is computed by the database: numbers, `toString()` and `format()` text, an
   error's values, product verdicts. *Test:* could this value differ from one
   row to the next? Then the database computes it. In COMPATIBILITY, how a
   value is written for legend-pure or legend-engine is presentation, done in
   Java at the edge from the typed value the database computed, wherever it
   can be; the database writes lite's own text only where the program goes on
   computing with it (a `toString()` in the middle of a chain). A mode changes
   the SQL only where the answer itself differs (rule zero of the edition
   design v3). Amended by the user, 2026-11-25: "Tenet 1 should say for the PRODUCT, database computes every value in database including toString(), for compatibility everything presentation that can be should be done at the edge as much as possible (excluding toString in middle of chain for example)".
2. **Java orchestrates and decides nothing about a value.** It plans, sends
   the statements, carries typed results and serializes them; product
   presentation never chooses, rounds, reorders or rewords. *Test:* does
   this Java change what a value is, or only how it is written on the wire?
3. **Compatibility re-spells, never re-computes.** At the edge, Java may
   change how lite's typed output is written to match legend-pure or
   legend-engine. If upstream's value differs, that is a meaning difference:
   answered Pure's way and recorded. *Test:* would this fix change the answer
   for some input, not just its spelling?
4. **Upstream is the spec of the answer, never the design.** *Test:* is the
   reason for a design "upstream does it that way"? Then stop. Where a tenet
   and upstream fidelity conflict, the tenet wins and the difference is
   recorded.
5. **Two judges in the product, one in compatibility.** In the product the
   database judge and the host judge implement the same rules independently
   and must agree; the host judge is the one Java comparison allowed, because
   its independence catches bugs. Compatibility uses the host judge alone.
6. **No modes in the core.** The core never branches on who is asking;
   differences between audiences live only at the door (input) and in the
   presenters (output).
   Made precise by the switch rule (the user, 2026-11-19 ~20:35, "Agree with
   the decision 2 and 3"): only door switches, read in one place and turned
   into a rewrite or a refusal before the planner; one closed registry; a
   ceiling of 5; guarded (`docs/records/compat-rules-of-record-2026-11-19.md`).
   The registry is empty: its first entry, `LEGEND_LITE_PURE_MEANING`, was
   deleted by the user's ruling of 2026-11-20 ~07:55 ("Delete the settings,
   make engine only mode for engine for everything"); legend-engine's door
   always answers legend-engine's meaning, with no setting.
   **One exception, the edition** (the user, 2026-11-25: "Edition seems best
   of all options", "Yes to all the amendments";
   `docs/records/edition-design-2026-11-25.md`): every piece of code has an
   edition, `lite`, `pure` (legend-pure's meaning) or `engine` (legend-engine's),
   a property of the code (per project; until projects declare one, the door
   that admits the code sets it). Only the typer reads it, in one package
   (`compiler.spec.edition`), which turns each edition-dependent construct into
   ordinary typed calls that mean the same in every edition; nothing after the
   typer can see it (an architecture test, and no edition field in the plan).
   Meaning follows the code; format follows the door. It is the registry's one
   permanent entry, and B5's goal is "the switch counts read one". `[CONVENTION
   until the edition's guards land, phase E1]`
