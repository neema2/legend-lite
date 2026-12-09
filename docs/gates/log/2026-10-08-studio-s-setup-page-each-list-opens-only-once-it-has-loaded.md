# 2026-10-08 — Studio's setup page: each list opens only once it has loaded

`//studio:verify_test` failed at its server level on loaded runs, in two places, and passed alone: the project menu
did not offer `trading` after the demo projects were published, and the workspace menu did not offer `exec` after a
review was committed (the page drawn again). One cause, `studio/src/ui/setup.ts`'s: both lists were drawn enabled and
empty and filled when their requests answered; a list opened in between showed "No match found", and the reset that
brought its options (or the "Loading workspaces..." before it) closed it, so the option never appeared until the list
was opened again. And "Demo projects published." was said before the project list had been read again. Now each list
is drawn disabled with its own words until its options are in, and the publish is said once the list shows it; a list
whose request fails says "Could not load ..." (and the reason as a toast) instead of loading for good; and the
workspace list keeps the answer for the project chosen last.

Tests: `//studio:verify_test` three times and `//site:verify_test` (which publishes through Studio too), green on a
machine at load 50 to 110; `//studio:tests` green (`//studio:demo_test` took 58.6 s of its 60 s at that load: its size
is the next thing to measure). The failure paths have no automated test (Studio has no DOM test setup). The audit (the
auditor agent, 2026-10-08): no blockers; a failed project request left "Loading projects..." for good, and the commit
message called both lists' words upstream's (only the workspace list's are); both fixed, with the nits and the
workspace list's older two (late answers, a failed request).
