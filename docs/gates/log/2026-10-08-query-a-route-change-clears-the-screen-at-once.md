# 2026-10-08 — Query: a route change clears the screen at once

`//site:verify_test` failed on loaded runs (twice here, and on CI run 37798368585 on another line's branch) and passed
alone: DataCube showed the saved query "Parties at 1.0.0" with one column, Country, where Name and Country were
expected. The cause was Query's: switching to version 1.0.0 disposed the old editor but left its screen up, clickable,
while 1.0.0 loaded (by name, with its test data); the harness's double-click on Name landed on the dead editor and was
dropped, the one on Country on the new editor, and the query was saved with Country alone. Now `#navigate`
(`query/src/app/app.ts`) puts "Opening…" in place of the old screen as it leaves it. And, found by its audit, a
navigation overtaken by a later one (a version still loading when the person moves on) drew over the later screen and
left a second editor listening for Ctrl+S: each navigation is now counted and `#render` stops where a later one has
begun; loading a project and making its test data the tab's rows are two steps (`AppContext.load`, `activate`), and only
the current navigation activates, so a late load cannot swap the rows under another screen. Tests: `//site:verify_test`
three times, `//query:verify_test`, `//query:tests` and `//studio:verify_test`, green.

The run, for this entry and the one before: 37814120542 on `studio-races-2` (a05026d1a: both fixes, rebased onto the
setup move 847b41df4), lanes checks, ui and datacube on every platform, green on every job; local gate 315/317, the two
others each the known case of another line or this one (`//datacube:live_snap_test`'s sign-in reset, whose cause the
DataCube + Python line has found: a pooled keep-alive socket left dead while DuckDB-WASM's blocking build holds Node's
main thread; and `//studio:verify_test`'s Problems panel, whose click a status-bar redraw can swallow, the Studio line's
next fix), `//studio:verify_test` green on its rerun. PUSHED WRONGLY: the landing's rebase over one `IN_FLIGHT`-only
commit (d1345d07b) stopped on a conflict in this file, and the push that followed in the same command sent the
rebase's state as it was -- main 609fae95e, the two code commits as tested, without this documentation commit, whose
`[skip ci]` would have kept main's CI from running on it. The code is the tested code; main's own run judges it once
more. This commit is the documentation, landed after.
