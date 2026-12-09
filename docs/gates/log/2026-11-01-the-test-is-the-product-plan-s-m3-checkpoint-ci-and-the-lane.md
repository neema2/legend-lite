# 2026-11-01 — The test-is-the-product plan's M3 checkpoint: CI and the lane sessions' round 9

CI on 90ea4e5c: 52 of 52 checks green on Linux, Windows, macOS and arm, `gates green` included. The lane sessions'
round 9 (90ea4e5c against round 8's 5befecda): every outcome identical on every lane; channel B and the test road
byte-identical everywhere ('__id' literals included); no savepoint statement on any lane (Postgres channel B's verdict
groups run outside a transaction); channel A's one movement M2's literal answers (MV12): 207 expressions per lane (148
on SQLite, MariaDB, MySQL and ClickHouse), their statements and, on MariaDB and MySQL, their session statements no
longer sent -- the compile-time unroll (ratified 2026-09-03) folded them before M2, M2 only stopped sending the
literal. Pure-side text moved too (an anonymous name's counter, the logged let order), no SQL with it.
