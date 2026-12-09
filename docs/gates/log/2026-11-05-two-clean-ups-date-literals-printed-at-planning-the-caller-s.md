# 2026-11-05 — Two clean-ups: date literals printed at planning; the caller's message an explicit reader

The user (2026-11-05): "Should we have clean datetime for the clean plan?" and the lazy-list trick "instead of the
param". (1) A date literal's failure-message text is spelled once at planning by the host's own printer and carried as
a constant (`VerdictSql.Message.literal`); `Repr`'s SQL string-length rule is deleted; a timestamp keeps the one
timestamp printer. (2) The host judgment takes the caller's message as an explicit reader (`HostJudge.judge(...,
message)`, `HostSides.Fetched`, `HostSides.message`); the lazily filled list is deleted.

**The database judge's declines on PCT, re-measured at `9b5ea3c3`** (`-Dlegend.diagnostics=judge-declines`, BOTH):
34 `assertError` bodies and one mixed-kind collection (`testMixedSortNoComparator`: no one kind the database
compares), each handed to the host; the 2,551 other lines are the host's parallel byte channel noting the database
judge is the referee, not declines. The count is incomplete: `DatabaseAsserts.planEach` drops a body's database half
without a count, which BOTH hides (the independent audit of 2026-11-05).

**The user's rulings (2026-11-05), correcting this program's records:** "The database judge should not have a fallback
mode at all, it should hard fail if cannot judge something and then we need to fix"; and "I didn't rule that
assertError should fall back to host, I said that if there is some part that needs to be in java bc java needs to
orchestrate the catch part that is okay". The records' "N3: assertError is host-judged in every mode" misstated the
ruling: Java may orchestrate assertError's catch; the database judge judges the caught error as any assert. Every
hand-off to the host under the database judge above is a fallback to remove, next.
