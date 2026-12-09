# Asserts are a product feature, run by the test runner

*Moved word for word from `AGENTS.md` on 2026-12-09 (its lines 294-305 at `a3152dc6`), when AGENTS.md became a
short briefing and the rulings their own files (the user, 2026-12-09: "What's the right expert industry practice",
then "Yes"). `AGENTS.md` states the rule in brief and links here; this file is the ruling as made. A later ruling is
added below as a dated "Amended" section, or as a new file that names this one.*

**Asserts are a product feature, run by the test runner** (the user, 2026-11-30: "Yes love it", to the wording below;
before it, "I think the tenet is that asserts are a product feature executed by test-runner - bc we will want users
to write their own tests too and those tests would also run through the test-runner") `[CONVENTION]`. An assert is a
platform function: the core defines what it computes, a typed condition and message over the product's own
comparison, planned and computed like any query (the entry is part of the core's contract with the test runner, the
step-9 plan's D7: the user, the same day, "I think this matches"). Running a test is the test runner's, a product
feature above the core that runs every Pure test (users' own, PCT, the corpus): it reads the typed answer, decides
pass or fail, words the failure and throws, in Java, the way a writer formats output -- never in SQL (the text rule:
a failure's sentence is the values' own spelling). Compatibility only adapts legend-engine's tests at its door. Not
decided by this tenet: shipping the test runner (a user-test door is its own ruling, adding that artifact by name),
and whether a product query may call an assert (the query door refuses one today).
