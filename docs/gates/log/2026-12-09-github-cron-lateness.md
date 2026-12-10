# 2026-12-09 — GitHub's cron starts this repository's schedules hours late, and has never started the nightly

Measured 2026-12-09 from GitHub's API (`repos/neems2/legend-lite/actions/runs?event=schedule`) and the workflows' cron
lines in git history.

- **`gate.yml`'s old schedule** (`23 6 * * *`, 06:23 UTC, unchanged from 2026-10-06 until 2026-12-07): its 61 scheduled
  runs since 2026-10-07 started 1.5 to 20.8 hours late; 37 of the 61 between 7 and 13 hours, median 8.1. (The
  1.5-hour run, 2026-12-03 07:54, may instead be 2026-12-02's slot 25.5 hours late, with 2026-12-03's dropped: 2026-12-01's
  slot ran at 2026-12-02 03:09.) The
  CI clean sheet's plan says the same: "8-13 hours late" (`docs/records/ci-clean-sheet-2026-12-07/PLAN.md`).
- **`nightly.yml`'s schedule** (`41 6 * * *` and `47 9 * * *`, on `main` since 2026-12-07 20:01 UTC): GitHub has
  started none of its runs. All of its runs to date were started by hand (`workflow_dispatch`). No scheduled run came on
  2026-12-08; the 2026-12-09 slots had not produced one by 13:40 UTC.
- **What it broke:** the PR plan reads the newest finished nightly, and with no scheduled nights it read runs started by
  hand; one of those, cancelled, could not have its jobs listed, and every PR took every platform for a morning (fixed on
  the branch `claude/contrib-friction`, not yet on `main`: a cancelled night is skipped, job lists are read fifty a page). The known-red list's three-nights rule counts only
  scheduled nights, so no entry can leave it.
- **Proposed, not yet ruled:** start the nightly from a clock outside GitHub with a dispatch (which starts a run at
  once), marking the run as a night; GitHub's cron stays as the backup.
