# Landing the Deephaven line on `main` in six slices, each resting on a ruling already made (2026-12-10)

**Signed off:** Not yet signed off.

## The problem

About 20,000 hand-written lines of work the user ruled on between 2026-10-22 and 2026-11-16 (the Deephaven backend,
EMA, the Lakehouse ingest, the deployment, the data product, lite's own connections) are on `claude/deephaven-3-browser`,
not on `main`. That branch holds `main` (8348b1f9) merged in, and PR #204 checks it: its CI was green on ccfe39db and
2398efac, and its by-hand Deephaven tests answer right (`deephaven_test` 78 of 78). It cannot land as one PR: about
53,000 lines in one review, against the dev loop. None of its rulings has a page in the merge flow's form, so no slice
could name a signed-off design.

## The rulings it rests on

- **D1** of `docs/DEEPHAVEN_END_TO_END_PLAN_2026_12_10.md` (the user, 2026-12-10: "D1 okay"): small PRs off `main`, in
  that plan's §4 order; the merged branch stays the source and the end-to-end witness. **D12** (the user, 2026-12-10):
  the four moved answers and the bundle budgets; the site token on Deephaven, no second log.
- **Slice 1, EMA:** register `ema-moving-average` (the user, 2026-10-25: a name of its own, not an `average` overload).
- **Slice 2, connections:** `drop-location-connection` (2026-11-15, "A lite `Files` type only if nothing upstream
  fits"), `simulated-source-connection` (2026-11-15, "Keep simulated"), `check-on-connect` (2026-11-15, "Why not B?"),
  lite's Kafka connection (`docs/OWN_CORPUS_DECISIONS.md` §16, DECIDED: KEEP, 2026-10-29).
- **Slice 3, data product:** `data-product-shape` (2026-11-15, "Yes to all": the small form).
- **Slice 4, ingest:** `lakehouse-ingest-grammar` (2026-10-29) and the rows beside it (ingest-read-modes,
  ingest-function-dataset, batch-milestoned-columns, ingest-column-types, batch-milestoned-digest).
- **Slice 5, deployment:** `deployment-element` (2026-11-15, "Deployment in lakehouse yes";
  `docs/DEPLOYMENT_DESIGN_2026_11_14.md` §13).
- **Slice 6, the Deephaven dialect and wire:** the backend (`docs/OWN_CORPUS_DECISIONS.md` §15, 2026-10-22, "Deephaven
  is just another backend"); the run side (`docs/DEEPHAVEN_RUN_SIDE_2026_11_16.md`, RULED 2026-11-16, "Let's go"), whose
  §2 sentence ("every request a runtime sends is one the plan declares; the runtime chooses only when") it adds to
  `docs/TENET_CHARTER.md` A3 and AGENTS.md invariant 3.

## The approach

Each slice is a branch off the latest `main`, holding only its part of the merged branch's code, tests, register rows
and guard notes, as PR #204 proved them; a pin or test shared by two slices moves in the first that needs it, with a
dated note. Nothing is written new, except what a slice needs in order to build alone on `main` (an import, a refusal
by name where a later slice's code is not there yet), named as such in its PR. Slices 1, 2 and 3 are independent, so
they run in parallel. Slice 4 needs 2, slice 5 needs 2 and 4, and slice 6 needs 1. Each names this design.

## What it will not do

- No slice beyond 6: slices 7 to 12 wait for their decisions (D2, D4, D5, D7, D11), each its own design or ruling.
- No new behaviour, no new difference from upstream, and no answer that moved beyond what PR #204 reported and D12
  ruled. A slice whose answer differs from the branch's is an escalation, never a quiet change.
- No EMA on other databases (the plan's follow-up), no change to the CodeQL setup, no change to the merge flow.
- PR #204 is never merged. It closes when slice 12 lands.

## The proof

For each slice: its focused tests on `main` (slice 1: `EmaTest`, the native catalog's guards; slice 2: the
connections' parser tests, parser equivalence; slice 3: `DataProductTest`; slice 4: `LakehouseIngestTest`, the stress
suites; slice 5: `DeploymentPlannerTest`; slice 6: `DeephavenDialectTest`, `DeephavenWireTest`, the message test).
Then `gates green`, and `run-heavy` once on its final commit. After slice 6: the two by-hand Deephaven browser tests
against `main`.

## Tier and landing

This design is tier 2 (`docs/designs/`): an xhigh audit, and it lands on the user's word. Each slice is tier 2
(`core/`): an xhigh audit from `tools/ci/AUDIT_BRIEF.md` and `run-heavy` once. Slices 1 to 5 are merged by their
agent when the merge flow's §3 holds. Slice 6 amends A3 and invariant 3, the text of rulings, so it lands on the
user's word.
