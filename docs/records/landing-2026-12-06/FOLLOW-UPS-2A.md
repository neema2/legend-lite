# Piece 2A's follow-ups beyond its own BUILD.md list (PR #152)

PR #152's `docs/records/build-piece2a-2026-12-05/BUILD.md` carries follow-ups 1 to 19. Two more come from the landing.

1. **Lite refuses a read by place of raw SQL rows; the upstream editions run it as upstream does** (RULINGS item 22, the user, 2026-12-06).
   - Add a lite-edition refusal at the type-checker for `executeInDb`, `executeInDbToTDS` and `fetchDb*MetaData` rows read by `at(n)`, `first()`, `head()` or `last()`.
   - Change `TaggedListProgramTest`'s read to `toOne()`.
   - Reword S131 (ii).
   - Estimate: about half a day. Check it with core, PCT and the corpus; no database lane is needed, since no SQL changes.
2. **The door's exists-form rewrite writes a mixed-case column of a raw TDS unquoted** (`"t0".Count`, which H2 upper-cases).
   - Found by the raw-grid measurement on `testExecuteInDbToTDS`.
   - It is unreachable today because of the exemption. Fix it before any rewrite reaches raw grids.
