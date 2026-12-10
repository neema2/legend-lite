# The reference-checkout tenet

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 78-97 at `ca100650`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**Reference-checkout tenet — an INVARIANT (V7 correction 2026-08-28,
user catch):** legend-lite exists to REPLACE legend-pure and
legend-engine. The reference checkouts (`-Dlegend.engine.root` /
`-Dlegend.pure.root`) are SPEC and TEST INPUT only — corpus test
sources, PCT trees, parity fixtures, signature verification. They are
NEVER runtime components: no platform behavior (resolution, typing,
stdlib bodies) may depend on files from those checkouts. The platform
stdlib (`meta::pure::functions::*`) is OURS — registry natives with
signatures verified verbatim against the real `.pure` sources
(spec by VERIFICATION, never by LOADING), platform-owned so parsed
twins suppress. The line to draw: does the checkout feed the thing
UNDER TEST (fixture — fine) or the thing DOING THE JUDGING/RUNNING
(violation)? Mechanical guard: the corpus harness's loading refuses
`meta::pure::functions::` elements (`MinimalCorpus.refusePlatformNamespace`,
held by `LibraryPlatformNamespaceGuardTest`); it guards the corpus
harness's library sources, not a product road (the method was
`Runner.registerLibrarySource` until it moved; corrected 2026-12-04, the
user's "Okay" to piece 1's batch 3, row 5, and to D6 of
`docs/records/edition-homework/builds-2026-12-04/FOR-THE-USER.md`).
