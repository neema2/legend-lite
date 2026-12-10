# 2026-10-31 — The test-is-the-product plan's M0: the measurements (no product change)

The plan `docs/TEST_IS_THE_PRODUCT_PLAN_2026_10_31.md` §7 (M0). The results are in
`docs/test-is-product-homework/C_M0_MEASUREMENTS.md`.

1. **How:** a research patch, never committed (saved as text in `docs/test-is-product-homework/probes/`). It counts
   at the test road's lowering, the segment walk, the judges' arms, `assertError` and `ScanOrder`. It also plans each
   statement and side the product way and compares the SQL. The patch ran on S4a's code (8a842acb), with no
   change to the code since.
2. **Outcomes under the patch:** identical to the baseline (DuckDB host 2,471/108, database 2,473/108; H2 host
   2,289/295, database 2,233/353; channel B 5 of 5), and the statement-origins census is identical. The DuckDB
   engine-order registers moved only because the probe's own renders count as firings of the engine-compatibility
   order key. The source tree was restored after the runs.
3. **The MV1 experiment** (a verdict group closed before every non-verdict step): no outcome or message moved on
   either corpus (only the random trace ids differ). Fused groups went 2,521 -> 2,545 (DuckDB) and 2,520 -> 2,529
   (H2). The outside-body register moved by construction: 14 DuckDB and 7 H2 pure bodies became more than one send.
4. **Not measured:** the lanes (no product change; they are asked on this checkpoint's head).
