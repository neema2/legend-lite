# The core's contract with the test runner, measured and read (2026-11-30)

Step 9's last evening: counts 5 and 9 of the plan (`../../step-9-PLAN-2026-11-28.md`, section 3) re-measured by the
plan's probe (`Probe.java.txt`: the plan's `../Probe.java.txt` with the test door's and the decision probe's packages
added to the machinery, and a direct-call view of count 5) at `b014747715`, then read by two outside reads, every unit
and member classified. Nothing here is product code. The reports name scratchpad paths of the session that wrote them;
their files are these.

| File | What it is |
|---|---|
| `count5-report.md` | Count 5 (769 test-only code units), every class in a category: asserts and other ruled-product code with no shipped caller, the generator's in-body half, the edge's printers, the frames, real test-only code, artefacts |
| `count5-unit-categories.tsv`, `count5-per-class.tsv` | Each unit with its category; the per-class counts |
| `count9-report.md` | Count 9 (1,125 members the test runner calls directly; about 1,290 with compatibility counted): genuine, data, accidental, compatibility-only; the accidental clusters and a fix for each; a sketch of the real contract (about 360) |
| `count9-members-classified.tsv`, `count9-classify.py.txt` | Each member with its class; the rules that sorted them |
| `core-public-api-proposal.md` | The proposal drawn from both: one entry per feature the test runner uses, the decisions A to H with recommendations, the order of work -- the follow-up step's input, for the user to rule |

The two numbers are held from here by `compatibility/test-runner/src/test/java/com/legend/CoreContractLedgerTest.java`
(count 9 and count 5's directly-called units, shrink-only), which ports the probe.
