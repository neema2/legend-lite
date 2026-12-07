# Roadmap: the one-edition structure (goal 2) and tests that test the product (goal 3), 2026-12-06

The user's three goals (2026-12-06):
1. land the product fixes and the landing queue;
2. finish the one-edition pieces that matter, their structure and mechanisms;
3. remove the places where a test and the product diverge.

This page is the order of work for goals 2 and 3. They share most of their road: a step of one is usually a step of the other. It gathers the sources and replaces none of them:
- the census's order (`docs/records/test-vs-product-census-2026-12-06/CENSUS.md`, "A proposed order of work", on `claude/census-test-product-f4703r`);
- the one-edition queue of record (`edition-homework/one-edition-CLOSE-OUT-PLAN-2026-12-04.md` section 6);
- the list of record (`edition-homework/one-edition-COMPREHENSIVE-LIST-2026-12-04.md`);
- `landing-2026-12-06/FOLLOW-UPS-ALL.md` part 1.

The orchestrator keeps it. A step's state changes here in the commit that changes it.

## The user's restatement of the goals (2026-12-07 ~01:40-02:05Z)

- **Goal 1, tests that test the product** (the user: "I want the tests to actually test the product, that means comparisons, that means no fallbacks, no duplication of logic etc"; then "100% agree with everything you said on Goal 1 - including the rules and the work"): a verdict is the product's own answer; the host judge is the one named independent Java check; no fallbacks (refused by name); the referee is outside QA machinery that shapes neither the product nor the test runner.
- **Goal 2, editions as wrappers around a lean core** (the user: "I would like editions to be mostly wrappers around the core product, so the product is mostly lean, returns lean and fast sql quickly and typed results fast and optimized"): the core never branches on who is asking. Context-free differences and refusals are the type-checker's; decisions that need facts known only after inlining and store resolution are made in ONE place after both (the user: "I would be fine with adding another place after inline and resolution that does the right thing if we need it and it helps - but it should be one place not 20 different ifs and checks - I'm also okay to reverse the code to do it that one place instead of pretending we can do it in compiler"). Speed budgets (SQL size, typing time, run time) to be added.
- **Order:** structure, layers and invariants first; then hill-climb on wrong answers, features and tests (the user: "once the right structure and design and architecture is in place, we can hill climb ... So I would love to spend time fixing structure and architecture and layers and invariants now first"). Nothing is moved for the sake of moving it ("I don't want to move things for the sake of moving them"); the one-seam count is a proxy, not the goal.
- **B1b HELD; the spike runs** (the user, ~02:05Z: "yes hold B1b and run the spike"): a marked call for each placement-dependent construct, one pass after inlining and store resolution, an escape check, measured against B1b; on `claude/spike-venue-pass-f4703r`, one day.

- **Goal 1 put to full speed** (the user, ~02:10Z: "In the meantime, are we going full speed with goal 1 that we 100% agreed on together?" It was not: no session was on it). Started ~02:15Z, in code the goal-2 work does not touch:
  - **spike, instances as product sides** (`claude/spike-g1-instances-f4703r`, from main): the largest cause `HostSides.writable` keeps on the judge's road outside the print rule (447 corpus bodies, 172 PCT channel B), and the `zip` computed in Java (B4's core);
  - **spike, the referee out of the test runner** (`claude/spike-g1-referee-out-f4703r`, on PlanStyle's head 888435c868): 15 classes, 1,328 lines, the "do you record?" branches, the DDL rendered twice, the referee fields in product types (B5's rest), with the map's rulings 3 and 4 answered by evidence;
  - **build, the last fallbacks refused by name** (`claude/build-g1-fallbacks-f4703r`, from main): F10a as ruled, F11 and F3 if they move nothing, F10b measured;
  - F9a and F9b asked of the venue-pass spike: does its one pass decide "reads a store?" on what runs?

- **The measure of the two goals RULED** (the user, ~02:45Z, "Yes those look exactly like what I want"): the twelve
  invariants of `docs/records/ARCHITECTURE-TARGET-2026-12-07.md` (v2), each with an exact target. Goal 1: 1.1 every
  value a test checks computed by the product, 0 off the product's road; 1.2 one comparison in the product plus the host
  judge; 1.3 no fallbacks, 0 open; 1.4 one planner for a test side, 0 Java computing on the test road; 1.5 the referee
  inside the core and the test runner, 0. Goal 2: 2.1 the edition read once; 2.2 set once; 2.3 one row table per
  edition; 2.4 one placement pass; 2.5 0 calls from outside a hook's place and 0 flags; 2.6 no SQL pin rises; 2.7 no
  build slower than main beyond the measured noise. Every report leads with these.
- **Two more rulings** (the user, ~02:55Z, "Yes to both"): 2.5 is always reported as "deleted N, reclassified M"; and
  invariant **1.6, the same answer on every run** (answers whose order Pure defines have an order in our SQL; target 0
  undefined), MariaDB's `zip` order its first case. A measure-only spike started for it.

- **PR #159 (B1a) MERGED as 836bd31e** at the user's word (~03:00Z, "Merge it, agree with the 4"), pinned to its head
  2eeb4f90: CI 56/56 green; every database lane and the heavy round clean on 442f2348 (the last commit only regenerates
  the parser ratchet, +1). Its four items ruled: (1) the four edition-reads pins up by counting existing reads (64->70,
  35->39, 29->31, 52->53); (2) N6's wording "execute: ..."; (3) the message form of `toOne` over a `[0..1]` operand
  inside a store query at legend-engine's door answers NULL where legend-engine refuses: a FOLLOW-UP, to refuse by name;
  (4) S384's wording accepted (applied in PlanStyle's PR).
- **The venue-pass spike reported** (520d361a): one picking pass at the end of store resolution works (rosters, door
  parity, PCT exact), but as built it reads the edition (breaks 2.1); the type facts must be recorded before store
  resolution; a pick that deletes code must come before what refuses it. Recommendation: B1b's design with its six
  picking sites replaced by one pass reading only the call's answers. F9a/F9b: not the pass's (untypeable callees, before
  inlining). Put to the user as decision 11.
- **PR #160 opened** (the Postgres fix, follow-ups 5c3 and 5c4), its lane round on its merge with main started.
  PlanStyle: a fresh session merges main, applies S384, runs the final round; then its PR.

- **Decision 11 ruled: the one placement pass, keyed by function; B1b CLOSED** (the user, ~03:20Z: "if you are confident
  it will work and confident that it's better design/architecture let's go for it", after asking "How much should we care
  if edition is read once or twice? I'd much rather not try to compute every possible path? With a clear rule that after
  store/inline can only make single decision?"). The type-checker names the function (no answers computed ahead: B1b's
  extra typing pass cost +13.5% CPU, +14.5% bytes, confirmed by the speed measurement); after inlining and store
  resolution ONE pass keeps each placement-dependent call's body by where it ran, reading the function's own facts by its
  id, never the code's edition (the spike's pass already does). Invariant 2.1's measure made precise: nothing after the
  type-checker holds or is handed the edition. Build: `claude/build-placement-pass-f4703r`, from the spike's 520d361a;
  accept only with typing +0% within noise and the prepare stage at most +3% (allocated bytes).
- **The speed measurement reported** (301f3dd2 on `claude/measure-speed-f4703r`): guards proposed on allocated bytes per
  stage and on statements per corpus run (110,430), no wall-clock gate yet; with the user as decision 17.

- **The determinism spike (invariant 1.6) reported** (`claude/spike-g1-determinism-f4703r` 61b48bd9, from main 3b336f7c;
  measure only, no PR). The MariaDB zip flake's cause: a written list's explode had no positions (`SideOrdinal`), so a
  side was numbered `ROW_NUMBER() OVER ()` over a UNION ALL, which MariaDB returns permuted (main failed 3 of 5 runs;
  the fix 8 of 8 clean). Fixed by giving a written list's rows their written positions; `zipRows` ordered too (no suite
  reaches it: keep with a test or drop). Main code +100/-46; product SQL unchanged; three ladder pins of the database
  judge's DuckDB SQL rise +89 each (r06, r11, r12; not re-pinned). Found by reading, beyond the zip: F1-F8, lists and
  texts gathered with no ORDER BY (seen varying only on Trino, ClickHouse, Databricks, BigQuery, Snowflake by the
  vendors' documents; stable by accident on DuckDB, H2, Postgres). The order census (channel A, per database) needs
  rulings first: a written `#TDS` under `limit` without a sort, a join's row order, group aggregates into lists (S446).
  Guard proposed: count `ROW_NUMBER() OVER ()` in channel B DuckDB's planned statements, shrink-only, 8 -> 0. To the
  user as decisions 18-22.

- **The one-road spike reported** (`claude/spike-g1-one-road-f4703r` ee0a75e9, from main 3b336f7c; record
  `docs/records/spike-g1-one-road-2026-12-07/REPORT.md`). One statement an assert under both judges, the fused
  verdict road deleted: main code +206/-1,157 (18 files; HostSideBatching and HostSideBatch deleted). The one-seam
  guard unchanged (166 / 4 / 22); the core's contract 1,400/255 -> 1,371/252; the equality ledger 13,857 -> 13,691. No
  corpus verdict or message moved (both per-assert ledgers byte-identical); PCT channel B lite: no verdict moved; one
  runner test FIXED on H2 (a list compare the host's batched statement broke). Cost: PCT B's judge statements 1,427 ->
  2,636 (+85%; wall time flat), a ratchet up. Not run: PCT B in legend-pure's edition. To the user as decisions 23-27:
  un-fuse (a pin up); an assert answers Boolean true as a planned constant; H3 recorded as a raise; a branch side's
  lets as program lets; the per-assert verdict road the next spike.

- **The user's rulings of 2026-12-07 ~03:45Z** (on the plain-English list, by its sections):
  - #161, PlanStyle deleted: "I'm good with PlanStyle delete". Its six items are ruled, S362's wording and the
    two-connection refusal included. The merge itself still waits for the user's word once CI, the lanes and the heavy
    round are clean.
  - F3: "yes, but first any downside?" Option (c), once its downsides are answered.
  - The referee: "1/2/3 accepted, 4/5 don't fully understand". Items 4 and 5 are re-explained.
  - PCT 6-10: "good with all, but first any downside?"
  - Instances: 13 "okay", 14 "yes", 15 "okay", 16 "okay". 12 asked: "I thought we generated an id for objects in
    the db?" Answered: lite mints an id for objects the program builds (S111), never for objects a mapping builds
    from a store's rows.
  - 17, the speed guards: "okay if useful".
  - Still open: F3's and PCT's downsides, referee 4-5, 12, and 18-28.

- **Audit coverage of the merged PRs, measured (the user, ~04:00Z: "Before we land anything else we need to understand
  why PRs are not getting audits, that's not acceptable - what about all the earlier ones that we merged today starting
  from like around 150ish").** Every merged PR from #150 to #159 had an independent audit of its build. But main code
  written AFTER that audit (the audit's own fixes, late fixes from CI or the lanes) landed with no independent audit in
  five of them:
  - #150: e454fa58, +35/-15;
  - #155: efca720e, +14/-3;
  - #157: c5bd99ff, 760f9513 and 3c8d3dcd (B2 reverted), +116/-93;
  - #158: 3d62f39f, +13/-11 (a design change: a door's one allowed judge is its mode);
  - #159: 3e634e78 and 442f2348 (the door-parity fix), +53/-21.

  #151, #152, #153 and #156 were covered to their final code: after the last audit only records, pins, goldens, or one
  line. #160 was opened with NO audit (it is done now, at the user's question). #161's fixes were unaudited until the
  narrow audit of ~03:35Z.

  Why:
  1. The orchestrator read "a lot less audits" as one audit per build and checked an audit's fixes itself. That is the
     author-side check the rule says is not enough.
  2. Late fixes from CI and the lanes were treated as covered by green checks.
  3. #160 came from a spike that became a build inside a lane session, and skipped the audit step.
  4. Nothing checks coverage before the merge word is asked for.

  The backfill audits of the five deltas are running (two auditors). **New rule, from now on:** before the merge word is
  asked for, an independent audit covers every main-code line of the PR's final diff. Code after an audit gets a narrow
  audit of that delta alone. Commits that touch only records, pins, goldens or comments are named and need none. Each
  PR body has an "Audits" section: the commits audited, and the delta since. **No merge until the backfill is in.**

- **The user's rulings of 2026-12-07 ~04:10Z:**
  - F3: "f3 okay". Option (c): the product's planner plans an assert-less frame program as an answer. It is its own
    small build, or part of the one-road build; until then, main's behaviour stays.
  - The referee: item 4, "whatever is simple and makes sense with I'm fine" (the referee reports to its own harness);
    item 5, "okay" (one hook per test; no harness record in the plan; a follow-up spike for the print and SQL-text
    records).
  - PCT 6-10: "as long as not losing PCT tests then I'm okay". The route change lands only after 6 and 7, with no PCT
    test lost. pct_types.pure holds no test: it declares the old JSON route's classes.
  - Instances: 12 "okay". A store object's identity is its mapping's primary key, as a register row; with no key, an
    identity read is refused by name.
  - 17, the speed guards: "okay".
  - **"You can only merge with proof of audit."** The proof is `docs/records/audits/README.md`: every audit report filed
    verbatim, and `audit_coverage.py` passing on the PR's final head. #161's proof: 8 main-code commits, 0 uncovered.
  - Still open: 18-28.

- **The backfill audits are in (2026-12-07 ~04:25Z):** `docs/records/audits/BACKFILL-*.md`. They found no blocker and,
  by reading, no wrong product answer. The SHOULD-FIXes, for one fix-forward build with its own audit:
  - #157: a pin went up, 1,399 to 1,400 (`CoreContractLedgerTest`), without the user's word. It paid for a new reach,
    the test runner calling `ProductStatements.handleRefused`. The count is 1,398 since #159, but the reach is still
    there. Remove it or have the user rule it.
  - #157: a moved answer, false to true, for `...->from(m::M, m::RT.runtimeValue)->toOne().id == 1.0` in a test body,
    was credited to legend-engine without support. Read Pure's and legend-engine's answers, then bring it to the user.
  - #157: a wrong refusal is pinned. A relation query's whole Result is refused when the mapping is empty
    (`PlanAllocations:99`). Fix it in the product; the answer moves.
  - #157: for a keyed region, the activity text shows the template. Fail loudly or add it to S486.
  - #158: a silent override. A judge asked for explicitly is replaced by the door's one judge, depending on call order.
    Refuse a mismatch by name.
  - #159: legend-engine's `toOne(values, message)` on `[0..1]` in a store query answers NULL where Pure raises. That
    is never accepted. Make it raise; the answer moves.
  - #159: `ServiceTestRunner`'s catch now covers session and seed failures. Let them propagate.
  - #155: the referee passes a sorted, limited page on membership alone when its keys do not map to output columns.
    Refuse it as N1 does.
  - NITs: false comments, a dead constructor and a tautological assertion.
- **The user, ~04:30Z: "Yes to all three".**
  - #162's narrow audit of 9469f085 is restarted.
  - #160's fixes (25bc7d96 and merge a44c86b6) get a narrow audit.
  - The fix-forward build runs on `claude/build-audit-backfill-f4703r`, worker session_0195rQEk2YLGAqgt29pEKtF3. It gets its own audit before a PR. Its moved answers go to the user: F (the whole Result with an empty mapping), G (toOne raises) and H (the `from()` body, reading only).

- **A process gap found by CI (2026-12-07 ~04:50Z).** #161's CI on 96987833 failed in `//core:core_edge_tests_integration_h2`:
  three `PureRelationTextParityTest` tests ran on a session with legend-engine's H2 settings, but the plan's target now
  declares lite's. The worker's final round, the lanes and the heavy round did not run that target; only CI's core lane
  does. From now on, a build's final round runs every target of CI's core lane (`gates/BUILD.bazel`), not a chosen
  list. #161's fix goes back to its builder; if main code changes, it gets a narrow audit.

- **The placement pass's build audit (2026-12-07 ~05:25Z):** "land after fixes", with one blocker
  (`docs/records/audits/PLACEMENT-PASS-build-audit-d00e9322.md`).
  - The blocker: two membership rewrites drop the outside mark, so a model-to-model membership across types gets the
    database's answer, true, at legend-engine's door, where main answered false.
  - It also found that the two red pin rises are mostly duplicated code. **Decision 28 is withdrawn**: the fixes delete
    the duplication instead of asking the user to raise pins.
  - The fixes are on a fresh session, session_0195rQEoPFMXDhMizsRMzgyW; the builder was at 541K context.

- **2026-12-07 ~08:00-09:00Z.**
  - **PR #160 MERGED as 606bfe42** at the user's "Merge yes", pinned to 8288d1d0. CI was 55 of 55 after the user
    reran macOS warehouse, a stalled native-image runner. Main's CI on 606bfe42 is watched; revert on red.
  - **Stacking, the user's catch ("You didn't stack the PRs? What a disaster").** #160, #161 and #162 were built in
    parallel from main and each was tested alone. They merge without conflict in every order, but #161 and #162 edit
    one product file (`PlanAllocations.java`) in different places and no run has seen them together.
    - **New rule:** every PR is based on the one before it in landing order, decided when it opens. CI and the lanes
      on the top of the stack then test the combination.
  - **The placement pass's last edition read: option 2 ruled** (the user, "Okay").
    - The user's test: "Does lite use that same code? Would be okay to move if it did? If not then not sure that's
      defensible?" Option (b) as built moved legend-pure's cross-type rule into the core (`CrossTypesAsPure`), which
      no lite code calls. The count fell 162 -> 139 by 1 deletion and 22 relocations. It is withdrawn.
    - Option 2: the move undone, the rule back at the edge. Outside a store query the pass answers legend-engine's
      comparison by lite's own rule (`EqualityClasses.neverEqual`; otherwise lite's run-time comparison, each value
      with its type beside it). No edition, no exception.
    - Moved answer 1: an Integer and a Decimal of one value compare equal there, where legend-pure answers not equal.
      It is a register row, its wording for the user.
    - Moves 2 and 3 go toward legend-pure: a side that raises is evaluated; containers differing inside are false.
  - **The orchestrator's lapses, recorded:**
    - The narrow audit was started while a design question was open.
    - Option (a), an exception to a ruled invariant, was offered to the user at all.
    - The five ruled builds (instances, the referee out, F3, the speed guards, 2.2/2.3) were not started.

## What "done" means for each goal


- **The user's ruling of 2026-12-07 ~12:50Z, on the placement pass's `==` row:** "Legend-pure we should only care
  about compiled". legend-pure's meaning is compiled legend-pure's (`CompiledSupport`), never the interpreter's. So
  `1 == 1D` outside a store query is true in compiled legend-pure (`CompiledSupport.eq(Number,Number)`, lines
  994-1011), legend-engine 4.145.0 (asked of the engine runner) and lite alike: no register row. A follow-up, for a
  later train: every row, edition row and register entry that took legend-pure's answer from its interpreter (for
  one, `EqualityUtilities.eq`; S460's `eq(1, 1D)`; legend-pure's door's cross-type `==`) is read again against compiled
  legend-pure, and what moves is measured before anything is built.
- **The user's rulings of 2026-12-07 ~10:20Z, on the six questions of the map of the 140** ("Okay on the 6", to the
  orchestrator's answers to the user's questions on each):
  1. The result writer: its plumbing (columns, batch, end) is the product's, the same for every asker; each door's
     CHOICE of writer becomes ONE presenter decision per door (legend-engine's 4 choices in `PureV1Routes` and
     `TestDataRoutes` to 1). A real change, folded into the goal-2 deletions build (its item 7).
  2. The cross-type rule as edition rows: "yes ... if that actually works? Are we guessing or we know?" -- not known; a
     one-day spike first (held: the user interrupted its start, ~10:22Z).
  3. The harness's one entry is the Pure test runner; the test door takes nothing harness-specific (a build; the
     service tests need an entry that takes a program).
  4. No harness record in the test plan: its two records (`EffectTexts`, `RefereeLoad`) are the referee's, deleted
     with the referee's rebuild (invariant 1.5).
  5. No verdict row for a body ending in an assert ("hopefully just not needed"), with B4.
  6. "Which doors a server serves" is an allowed place, and its 6 calls become ONE at startup (the provider asked once
     for the mounted modules, each with its prefix and routes as data). Folded into the deletions build (its item 8).
- **Spike 27 reported** (`claude/spike-g1-assert-as-product-f4703r` 32e8782f; its REPORT.md): every assert's condition
  a product statement under both judges; main code -5,082 net (VerdictSql, DatabaseJudge, DatabaseAsserts,
  VerdictBatch deleted); the equality ledger 13,691 -> 10,783; no PCT B or corpus verdict moved; 113 PCT B tests
  refused by name (TdsEquivalent 89, AssertError 22, InstanceOf 2) -- the user: "We can't have that right?": it lands
  only at 0 refused; three product defects exposed. Judge statements 2,636 -> 6,016; measuring next: the values read
  only when the condition fails or raises (exec's planned branches). Asked of the user: one core-contract member,
  `tdsEquivalentOf`, for the 89.
- **The user's rulings of 2026-12-07 ~09:40Z:**
  - 20: "Yes on 20". F1, F2 and F4 carry the query's sort into the list or text they gather; the lean-SQL size pins
    rise by what that costs (about 15-25 characters a sorted list), in the build that lands it.
  - 23: "why isn't batching the right product fix? Anyway we need to measure remote databases before we delete not
    after". Batching is the product's fix where a round trip costs (invariant 2.7: no build slower than main). The
    one-road spike is timed against its base (3b336f7c) on PCT channel B on Snowflake, Databricks, BigQuery, MariaDB,
    MySQL, ClickHouse, Postgres and Trino (and the corpus on Postgres), BEFORE anything is deleted. If a database is
    slower, the deletion ships with that database's batching.
- **The user's rulings of 2026-12-07 ~09:30Z:**
  - G: "Okay so throw on message form in engine mode? I'm okay with that". The backfill build writes its register row.
  - H: "From() okay". A test body's top-level `from()` runs as a query at every door; the backfill build writes its row.
  - 19: "it should let users write those but assert should not be allowed on those ... Isn't that what we did for
    others? ... Tests for 19 and 20 can use hassameelement". The equality rule of 2026-11-27 applied to (a) a written
    table under limit (defined: written order), a limit without a sort over a database table (which rows, not only
    their order, is undefined: a sort is the only fix), (b) a join (undefined), (c) a group's list (undefined) and a
    group's joined text (refused unless sorted). Lite's edition only. Measured first: session_0195rQEkNqDta8MPMS5YcFPF,
    `claude/spike-g1-order-rule-f4703r`.
  - 20: asked "Same for 20?". Answered: no, 20 is a query that asks for an order and lite's SQL drops it (a wrong
    answer); the size pins rise. Open.
  - 21: asked "are these our own tests?". Answered: yes, the combined assert statement's; deleted with 23.
  - 23: asked "why not fix product?". Answered: deleting the test-only shortcut is the product side; product batching
    (per database, days) only if the cloud lanes slow. Open.
  - 24: asked "we can just hardcode true? What if assert doesn't pass". Answered: an assert raises or answers true; the
    constant follows the check. Goes into the build.
  - 26: "26 okay".
- **The user's rulings of 2026-12-07 ~09:20Z, on decisions 18-27** (the user's words in quotes):
  - 18: "18 okay". The three ladder pins of the database judge's DuckDB SQL (r06, r11, r12) rise +89 each.
  - 19a: "I thought in lite we refuse with no order". Answered: lite refuses a `limit` with no sort only for a shared
    relation re-read (S360), and refuses `==` of tables whose order the query does not define. The orchestrator offered
    one rule for lite mode (a result whose order the query never defined is refused when cut by `limit` or gathered into
    a group's list), to be measured before it is built. Open.
  - 19b: "yes in lite mode". A join's row order is not promised, in lite's edition. legend-pure's and legend-engine's
    editions are read before anything is built for them.
  - 19c: "not plain English". Re-explained (S446, a group's list or joined text in the database's order); folded into
    19a's one rule. Open.
  - 20: asked "in our own tests? Or something else". Answered: product queries (F1, F2, F4). Open.
  - 21: asked where `ROW_NUMBER() OVER ()` still is. Answered: 8 in the database judge's combined statement (deleted
    by 23), plus product sites F5-F7 the order census counts. Open.
  - 22 and 25: "why asking if no downside". Done in the builds, no ruling needed.
  - 23: asked "why delete? Teach why". Explained. Open.
  - 24 and 26: explained in plain English; they go into the builds (Pure's meaning, and invariant 1.4).
  - 27: "yes why didn't you do this already". Started: session_0195rQEnj9QA3DV45fXWDW1n, scratch branch
    `claude/spike-g1-assert-as-product-f4703r`, from the one-road spike merged with main 808d54e6.
  - G (`toOne(values, message)`): the user asked why legend-engine's NULL changed. Answered: the 12-05 probe (asked of
    legend-engine 4.145.0) was `toOne()` WITHOUT a message, a no-op inside a store query, NULL; unchanged, and its row
    is untouched by the backfill. G is the message form, which legend-engine refuses at plan time (read from its
    source, not run); lite answered NULL there. The orchestrator's summary had dropped "the message form".
  - H (`from()` in a test body): the user asked "only in lite or all modes". Answered: the test runs at legend-engine's
    door; lite's own mode has no question; the question is legend-engine's and legend-pure's modes. Open.
- **Goal 2 is done** when behaviour differs by who is asking (lite, legend-pure, legend-engine, a door, a harness) only at the allowed places, ruled once by the user, and nowhere else. The allowed places are the close-out plan's section 3:
  1. the type-checker reading the code's edition;
  2. a door rewriting or refusing a program before planning;
  3. a door writing the answer in its format;
  4. the test run's one conversation with the harness at an assert;
  5. which doors a server serves.

  The proof is a number: a guard that reads the compiled classes (piece 5) and shows calls from outside a hook's place at 0 and flags at 0.
- **Goal 3 is done** when four things hold:
  - a test's verdict is the product's own answer;
  - the only Java comparison on the test road is the host judge (tenet 5 of the six);
  - the planner asks nothing about whether a program is a test;
  - every leniency the test road keeps is a register row the user ruled.

  Each section of the census then reads zero or ruled.

## How we work it (the user, 2026-12-06: "go at maximum dev loop speed safely"; the lessons of PR #154)

1. Every build starts with its scope, its "done means" and a time-box, written in its brief. When it grows past them, it is cut at once, never after the fact.
2. "Nothing moved" is claimed only from the corpus roster suites (`//spec:corpus_duckdb`, `//spec:corpus_h2`, with their `update_rcorpus_*` diff tests), and the orchestrator reads the roster diff itself. A `_verdict` target alone proves nothing (PR #154 was lost to this).
3. At most three builds are in flight, each in code the others do not touch. One audit per build (high effort), its fixes, then the PR and CI. A PR merges on the user's word, one at a time.
   - With CI, on the PR's final commit: the database lanes and the heavy round (AGENTS.md, "every database lane, every major change"). Their result is read before the merge is asked for.
   - The lapse that made this rule explicit: #155, #156 and #157 landed with their audits but no lane or heavy round (the last was #153's). A round on main bd53fe44 and on #158 started 2026-12-06 ~22:35Z.
   - Main bd53fe44, finished ~23:00Z: every lane is clean against #153's round (beb80345), with no test's verdict or message moved. The lanes: MongoDB; MariaDB, MySQL and ClickHouse; Postgres and Trino (PCT's 20 targets and the 2,611-test Postgres corpus); Databricks, Snowflake and BigQuery (30 suites, BigQuery's 3 known channel-B failures unchanged); the heavy round's 10 targets. SQLite was skipped, as ruled.
4. A design question goes to the user as a spike's result, before the build: never discovered halfway.
5. The user hears from the orchestrator when a step changes state or a decision is theirs, and every message names the steps it moves.
6. Every step deletes the leniencies it touches, or writes each one's register row for the user to rule (the user, 2026-12-06, "Great do it": no separate "write down every leniency" step).
7. Every report on goal 2 leads with the guard's numbers, from step 0 on.

## The order

**The user's focus (2026-12-06 ~20:45Z): "Really want to focus on getting test and product untangled and editions untangled".** So: no step adds a mechanism by who is asking to get its work done (B1a deletes `SpecCompiler.unchecked` by moving the test runner's effect scan after the door admits the code, rather than raising the contract's pin; A1 derives the judge from the door's allowed judges, rather than adding a flag-door row); the contribution builds N and C are parked; when a slot frees, B5 (the referee out of the product and the test runner, `PlanStyle` deleted) goes ahead of B3 and B4, which wait on a model question and on B5's deletions.

Sizes are the census's: S is a day or less, M a few days, L a week or more. Every step is one PR with one audit (the final one at high effort), CI, and lands on the user's word.

Reordered 2026-12-06 (the user, "Great do it, keep going don't stop"): the guard is pinned first (step 0, was C3); theme E, the edition confined to the type-checker, comes forward with S482 inside it (B1, was part of C2); the separate leniency step (was B2) is folded into every step (rule 6 above).

### Step 0: the guard, pinned now

| # | Step | Goal | Done means | Size |
|---|---|---|---|---|
| 0 | **(ON MAIN: PR #156 merged as 0d595e79 at the user's word, 2026-12-06 ~19:50Z, "I guess land the PRs"; on main's e515db55: calls from outside a hook's place 166, flags 4, hook types 22)** **Piece 5's guard brought onto `main` and pinned at what it measures today**, shrink-only | 2 | The guard reads the compiled classes and pins three numbers: calls from outside a hook's place, flags, and hook types (each listed). A new call or flag fails the build; a pin moves up only on the user's word. A first pin at the measured value is not a raise. Every later step reports "N -> M" from it | S |

### The user's ruling of 2026-12-06 ~22:00Z: PlanStyle deleted now

"agree on b - lets delete the code and remove that  from going through all the pipleine at all!" (to the orchestrator's (b), B1a's audit N7: no relabel of the 20 `PlanStyle` reads, the edition-reads ledger counting them, about 70, until the code is deleted). So:
- B1a drops the relabel. Its pin moves to the honest count, on these words, in a dated note.
- `PlanStyle`'s deletion is pulled out of B5 as its own build, starting now: `claude/build-planstyle-delete-f4703r`, on B1a's head, A1's worker. Done means:
  - `PlanStyle` gone, and no planner, lowering, exec or test signature takes a style;
  - connection data (the dialect's settings, the object reference's connection) enters with the connection alone;
  - the ledgers fall by deletion.

  The build's two design decisions, ruled the same evening:
  - **The settings live on the connection** (the user, ~22:10Z: "yes put settings on the connection"). A door's connection data is an overlay made where the door makes its model.
  - **An object reference names its connection: a product feature, cheap and safe.** The user, ~22:20Z: "no we should not delete it, im not saying lite should match engine but if there is a feature in engine that people use - why dont we have a cheap version of that in the product too - unless you think the feature itself is not useful feature".
    - The product's reference names its connection by the connection's model name, never its details.
    - Legend-engine's door overlays its test connection's JSON as that connection's data.
    - S362 is amended to match, its wording proposed by the build for the user.

B1b's one new chain end, ruled ~22:20Z: "yes okay to pin moving to type checker".
- `OutsideAStoreQuery#written` is pinned as a chain end. The B1b commit 03ca23dc marked it PENDING.
- With it, the count of calls from outside a hook's place falls from 166 to 141 at B1b's step 1, through code moved into the type-checker.
- It covers that one chain end alone.

PR #157 (A2, piece 2(b)) merged as bd53fe44 at ~22:18Z on the user's word, with 56 of 56 checks green.
- Main's CI at 0d595e79 had one red: on Windows, `//projects:timeseries_adversarial_fixture_test` timed out at 60 s with no output. #156 touched nothing under `projects/`, so this is read as a slow-runner flake.
- If it recurs on bd53fe44, it gets root-caused.
- Main's CI at bd53fe44 (checked 23:34Z): 54 green, 2 skipped, no red. The Windows timeout did not recur: a flake.

### Stage A: building now

| # | Step | Goal | Done means | Size | Where |
|---|---|---|---|---|---|
| A1 | **Two judges for lite's own tests, fallbacks into refusals** (ON MAIN: PR #158 merged as 3b336f7c at the user's word, 2026-12-07 ~00:35Z, on head 8ea1b8ca: CI 56 green, every database lane and the heavy round clean; F9a, F9b and F10a still the user's to rule) (census steps 2 and 3) | 3 | All five of: <br>(1) lite's own tests run under BOTH judges by default; <br>(2) `//core:core_tests_judges` deleted; <br>(3) the fallbacks F9, F10a, F7, F14, F2 each refuse by name; <br>(4) channel B on H2 and Postgres held inside existing CI jobs (no new job); <br>(5) every moved answer brought to the user | S-M | `claude/build-both-judges-f4703r` |
| A2 | **Piece 2(b): the planner stops asking "is this a test?"** (census step 4) (PR #157; the user's word to land it, ~19:50Z; its rows ruled and numbered S486, then CI, then merge) | 2 and 3 | The planner's test questions (`answersAsATest` and the rest) are deleted, each replaced by one rule for every program (the user's decisions 1, 1b, 3); the target reads (`ownsItsTarget`, `catalogPreloaded`) move to B3 with the preload's product caller (scope cut, 2026-12-06). `execute()` returns Pure's whole Result: values and activities (decision 2). A print's answer is refused where it is read, with the corpus unchanged (decision 4). The moved answers go to the user; one of them is item 28, already ruled (S462, 2026-12-03: Pure's false) | L | `claude/build-piece2b-f4703r` |
| A3 | **The referee's first leniencies** (ON MAIN: PR #155 merged as 99f02ac7 at the user's word, 2026-12-06 ~19:50Z) (census step 6, first part; piece 3(b) begins) | 3 | L4 is compared by type inside the referee. L4n is final: S484, with legend-engine asked about the three text Booleans. L9 follows the sort rule. L3 and the dead code are deleted. Nothing changes in the product for the referee | M | `claude/build-referee-f4703r` |

### Stage B: next, in this order

| # | Step | Goal | Done means | Size |
|---|---|---|---|---|
| B1 | **(BUILDING as two PRs: B1a `claude/build-theme-e-a-f4703r` -- S482's real fix, `unchecked()` deleted, the ledger widened, PlanStyle's reads RELABELLED; B1b `claude/build-theme-e-b-f4703r` -- the edition's reads moved into the type-checker, `Feature` settled there, the zero rule) (spike done, `claude/spike-theme-e-f4703r` a2704eba: S482's diagnosis corrected -- model code IS typed in the door's edition; the cause is a resolver step that makes a `[*]` or `[1]` read `[0..1]` after the type-checker, fixed in 2 files; PR #154 plus the fix moves no corpus roster; B1 priced M, 4-6 days; its finish line and the PlanStyle reclassification to the user)** **Theme E: the edition confined to the type-checker (37 core sites), with S482 inside it.** Model code (qualified properties, constraints, milestoning filters, `tdsContains`) is typed after the type-checker today, so it misses the door's edition (S482). The design is the ruled one: the edition is the code's, set by the door until projects declare one. A spike first (measure only) answers the one open question, a model held once and queried through two doors, and counts what moves | 2 | Every one of the 37 sites is gone or inside the type-checker's one reader; model code is typed in its code's edition; a test at legend-engine's door pins legend-engine's answer; S482 is deleted from the register ("we do have to actually fix it later or backwards compatible projects will break"); the guard's numbers go down. Then PR #154 is picked up again | M-L |
| B2 | (folded into every step by rule 6, 2026-12-06. Its candidates stay listed so no step loses them: the referee's 2-ULP floor, micro-floor, fan-out and stitch keys; `inZone`; `norm`'s graph path; `ValueBridge`'s NULL drop and its json-simple Float; `EqualToJson`; S132 and S118 re-pointed; the 42 lines folded into the equality pin) | | | |
| B3 | **Piece 2's remaining product features** | 2 and 3 | Four parts: <br>• **The planner's two target reads** (`ownsItsTarget`, `catalogPreloaded`, moved here from A2) go with the preload's product caller. <br>• **The corpus's preload gets a product caller:** a long-running holder of a model loads its catalog once at start. It is the same mechanism, and the corpus's own preload stays as it is (the user, 2026-12-04). <br>• **Branches, `assertError` and the database judge** are planned as product statements, so no test-only road remains for them. <br>• **The user's open question is answered:** a second model set later, or a changed one | M-L |
| B4 | **The judge's road moved onto the product's** (census step 5): `HostSides.writable`'s causes, the `zip` in Java, the literal folds | 3 | Each cause gets a product meaning or a ruled refusal; the host judge then compares only what the product computed | L |
| B5 | **Piece 3(b), the rest: the referee's leaks out of the product and the test runner** (list of record 4.1-4.3), and `PlanStyle` deleted whole | 2 and 3 | Gone: <br>• the compatibility classes inside the test runner; <br>• every DDL rendered a second time for the reference H2; <br>• the "do you record?" branches; <br>• the referee's fields in the run's result types; <br>• `PlanStyle`. <br>The referee stays QA machinery (the user: "what i dont want though is a bunch of hacks bleeding into the product bc of it") | M-L |
| B6 | **PCT channel A's route** (census step 7; the PCT-on-DuckDB goal's step 2) | 3 | The route hands typed rows to the bridge, not legend-engine's JSON. Its 17 OTHER failures pass or are ruled. The harness's 45 active deviation sites shrink to the ruled ones | M-L |
| B7 | **One equality** (census step 8; theme Q). Research and spikes 0, 1, 4, 6, 7 are done | 2 and 3 | The product's two comparison codes are one, and `OneEqualityLedgerTest` goes down by deletion. It comes last because A1, B4 and B5 delete the checker's own comparisons first | L |

### Stage C: closing the program

| # | Step | Goal | Done means | Size |
|---|---|---|---|---|
| C1 | **Piece 4: the WebAssembly edge** (build 7 (a), parked) | 2 | A finish that deletes the hook, not one that moves it. Any moved route answer goes to the user | M |
| C2 | **Piece 6: the list of record**, about 60 items in seven themes, walked with the user one theme at a time | 2 | Each theme ordered with the user, then each item takes its turn. The seven themes: <br>• E: the edition confined to the type-checker (moved to B1, 2026-12-06); <br>• L: a library per edition (its design ruled first); <br>• F: flags and side channels; <br>• Q: one equality (B7); <br>• X: the edge's own debt; <br>• T: tests and documents; <br>• D: database-specific | L |
| C3 | (moved to step 0, 2026-12-06) | | | |

## The contribution question (the user, 2026-12-06 ~19:40Z: "What do you think we should focus on if I really want people to be able to contribute to the core product and separately others contribute scaling more tests especially for backwards compatibility")

The orchestrator's proposal: two tracks, one per kind of contributor, each with a boundary, a one-page guide and guards that point to it. Track 1, the core: nothing after the type-checker knows legend-engine or legend-pure (B1 theme E, then theme L's library per edition, then B7 one equality). Track 2, tests and backwards compatibility: a suite or a compatibility case is data, never core or test-runner code (B5, every failing test with a recorded reason, B6, the engine runner as a one-command tool). Paused until ruled: B3, B4, C1.

**The two newcomer spikes (measure only, 2026-12-06, done).** Each played an engineer new to the repository and did one task end to end from the repository's own documents. Reports: `docs/records/newcomer-spike-2026-12-06/NATIVE.md` on `claude/newcomer-native-f4703r`, `COMPAT.md` on `claude/newcomer-compat-f4703r` (scratch branches, nothing to land).

| | Add a platform function (`lastIndexOf`) | Add a compatibility case (`mod`/`rem` with a negative operand) |
|---|---|---|
| Finished | yes: 20 hand-edited files, +200/-20 | yes: 9 hand-written data lines, the rest generated |
| Agent's time / a person's estimate | 35 minutes / 1.5 to 3 days | 10 minutes / 2 to 3 hours |
| Where the time goes | finding things: no "how to add a function" page; the generator needs two passes (written nowhere); stale pointers (Maven, a file that does not exist, the deleted engine's docs); no list of the functions lite lacks; two guards only found by the 6.5-minute system target, one whose message does not say how to move it | finding things: the right tool (the engine runner's batteries: one data line, two commands, about 2 minutes) is named nowhere a newcomer reads; AGENTS.md points to a retired hand-written probe; "the corpus" names two things; nothing says what to do about a DIFFER |
| Process gaps | whether a contributor may move the spec ratchets, grow `SqlFn`, leave nine dialects unrun | a DIFFER is pinned silently with no register row; a newcomer cannot get a register id |
| Noise | about 90% of AGENTS.md (the maintainers' programs in their history's vocabulary) | the same, plus a 562 KB register and 464 files in `docs/` |

What it says: both tasks are small once found. The structural tracks above are what keeps a contribution small as it grows, but the first cost is the front door. So each track gets one small build first, beside B1:
- **N, the core's front door:** a page on adding a platform function (the recipe, what is generated, the guards to expect and how each moves); the generator in one pass; a generated list of the upstream functions lite lacks; guard messages that name the file and the command; the stale pointers fixed; a first screen in AGENTS.md saying which parts bind a small change.
- **C, compatibility's front door:** a page on adding a compatibility case (the batteries, the map of the test homes, what to do about a DIFFER); AGENTS.md's "asked of the engine runner" pointed at the engine runner, "read for Pure's meaning, ask for legend-engine's answer"; any `batteries/*.tsv` read; a guard that every DIFFER pin names a register row or an open ruling, and one place that hands out the next register id.

What the spikes found in the product (to `FOLLOW-UPS-ALL.md`; each posted to the user before anything lands):
- `mod` with a divisor of zero or less: Pure raises (`BigInteger.mod`), lite answers a number. A defect: a value where Pure raises.
- `mod` with a negative dividend on H2: legend-engine answers the database's truncated `MOD` (`mod(-7, 3)` is -1); Pure and lite answer 2. Which one lite's legend-engine door answers is the rule the compatibility page must state (below).
- `lastIndexOf` in a store query at legend-engine's door: legend-engine has no SQL for it; lite answers Pure's.
- The native spike's `lastIndexOf` is not landed as built: it added a `SqlFn` only to route around lite's H2 dialect writing `reverse()`, which H2 lacks (PCT already pins it). Its first proper landing is the core page's own test, after that dialect gap is fixed.

**PARKED (the user, 2026-12-06 ~20:45Z: "Really want to focus on getting test and product untangled and editions untangled"):** builds N and C, and one rule the compatibility page needs: when legend-engine departs from Pure inside a store query, does lite's legend-engine door answer legend-engine's answer (the user, 2026-12-05, of another case: "In compatibility modes should do what each engine does, in lite can be pure") or Pure's (AGENTS.md's upstream-fidelity tenet: "lite answers Pure's way", the departure posted and a register row)? The written rules disagree.

## Done so far (on `main`)

- Piece 1: the four seams; the second plan generator and the step after inlining deleted (PR #148).
- Step 1: honest verdicts (PR #151).
- Lean SQL on DuckDB (PR #150).
- 2A: plain asserts planned as product statements (PR #152).
- 2B: a connection's H2 setup text written by the product's own dialects (PR #153).
- A3: the referee's first leniencies (PR #155, 99f02ac7; main's CI at 99f02ac7 55/55 green, read 21:51Z).
- Step 0: the one-seam guard pinned (PR #156, 0d595e79): calls from outside a hook's place 166, flags 4, hook types 22.
- A2: the planner stops asking "is this a test?" (PR #157, bd53fe44; every lane and the heavy round on main bd53fe44 clean).
- A1: two judges for lite's own tests, fallbacks into refusals (PR #158, 3b336f7c; every lane and the heavy round on its head 8ea1b8ca clean; main's CI at 3b336f7c 58/58 green, read 01:53Z on 2026-12-07).

## Not in these goals, and parked

- **PARKED, the product fixes (PR #154, a draft):** picked up after B1 (theme E and S482); the record is `landing-2026-12-06/FOLLOW-UPS-ALL.md`.
- **Off the plan unless the user brings them back:** rule 3 (the 75 unwitnessed tests), the let-order fix, date precision.
- **Parked by the user:** SQLite, all of it (2026-12-06).
- **In no queue yet:** a wrong answer found by the lane round of 2026-12-06 (~23:00Z), present before #158 (it fails on main bd53fe44 in 3 of 4 runs). On MariaDB, PCT channel B's `zip` tests (`testZipBothListsSameLength`, `...AreOfPairs`, `...FirstListsIsOfPairs`, `...SecondListsIsOfPairs`, `...FirstListLonger`) answer the right Pairs in a varying order. A zip's order is its lists' positions, so this is the product's MariaDB SQL leaving an order undefined (the "MariaDB order flake" the lanes rerun past), not a test flake. Its logs are in the MariaDB lane session's `rerun/` folder. Also: the corpus's product themes H, I, K, L and M (57 tests, `FOLLOW-UPS-ALL.md` part 1 C); the corpus's seed-once saving; every database to PCT-on-DuckDB's finish line.

## What the user is asked, and when

- **A2:** the moved answers (item 28 is already ruled, S462), and the wording of S128, R21 and the new row.
- **A3:** legend-engine's answer for the three text Booleans, asked of the engine runner before L4n is final.
- **Step 0:** nothing; a first pin at the measured value is not a raise. The headline number is "calls from outside a hook's place", as ruled 2026-12-03.
- **B1:** the spike's answer to the held-model, two-doors question, before the build.
- **B3:** the open model question.
- **C2:** each theme's order, and the library design.
- **Theme L, the library design.** The spike is done (2026-12-06 ~22:45Z). Its record is `claude/spike-library-edition-f4703r` 14db6a1f, `docs/records/spike-library-edition-2026-12-06/DESIGN.md`. The user had said keeping one library is acceptable ("i also dont think it is crazy if turns out to be too expensive to too complex to leave single library").
  - The spike recommends (c): one library, frozen and guarded so its upstream-only set can only shrink, plus a register row.
  - Two cheap additions: a guard that the generator never reads the edge's Java (the leak is 0 today, measured: the generated library is byte-identical), and D3, the seven plan tables nothing writes, deleted.
  - (b), tagging the library for functions, is a later option, after the 36 unsure types are ruled.
  - (a), the split, is not recommended: L, 15-25 days, and a mixed-edition graph needs the union library anyway.
  - The four questions are in its section 1.
  - **PARKED by the user, all of it, D3 included** (~22:55Z): "i think maybe we do nothing with the library until we go back and revisit holstically about how we can do automated upgrades of upstream dependencies - unless you think that the system metamodel stuff is orthogonal to that - last time we looked at removing that it broke a bunch of tests that somehow depended on them i think".
  - The orchestrator's answer: D3 is not orthogonal. The seven plan tables map legend-engine's plan node classes, which the library generates from the pinned checkout. Deleting them also removes those declarations, and nine failing tests change from a refusal by name to "unknown function" (D3 of 2026-12-04, the earlier attempt the user remembers).
  - A freeze guard (option c) would also trip on every upstream bump that adds a declaration. So the library waits for the upgrade revisit.
- **Every step:** each leniency it touches that is not deleted, as a row.
- **Every step:** every pin that would move up.

## The numbers

Goal 2, the one-seam guard (calls from outside a hook's place / flags / hook types; target 0 / 0 / listed), measured by each build on its own base (2026-12-07 ~01:15Z):

| Where | Calls | Flags | Hook types | Core edition reads (all / outside the compiler) |
|---|---|---|---|---|
| `main` (3b336f7c) | 166 | 4 | 22 | 64 / 35 (8 existing reads not counted) |
| + B1a (#159, open) | 166 | 4 | 22 | 70 / 39 (the 8 counted, 1 deleted) |
| + PlanStyle (built, on B1a) | 164 | 4 | 22 | 48 / 17 |
| B1b (built, on B1a, without PlanStyle) | 140 | 4 | 22 | 64 / 34 (20 of them PlanStyle's) |

**The 140, site by site (2026-12-07, measure only; the user: "How are we doing any real work to burn down the 140/4/22 if we don't know what they even are?"):** `docs/records/one-seam-map-2026-12-07/MAP.md` on `claude/map-one-seam-f4703r` (770808e4), every call from outside a hook's place on B1b's head, read at its caller. DELETE 49, MOVE 22, a RULING 69 (six questions); 64 sites no roadmap step covered. Goal 2's builds are picked from its groups from here on, each with the number the guard reads after it. The orchestrator's lapse: until then goal 2's builds were chosen from the list of record's themes, and the guard was read as a scoreboard only.

The three together are measured once B1b merges PlanStyle's head. Expected from the ledgers' rows: 12 edition reads left outside the compiler, every one a door or its rows naming the code's edition (`Compiler` and `server.LiteV1Planning` lite's, `edge.*` legend-engine's and legend-pure's) -- nothing after the type-checker reads the edition. The 140 left are not yet mapped to roadmap steps (a gap: the guard's own report gives the list).

Goal 3, the census's eight steps: 2, 3 (but F9a, F9b, F10a), 4 and 6's first part are on `main`; 1 is folded into every step; 5, 6's rest, 7 and 8 remain, with B3.

**F10a ruled (the user, 2026-12-07 ~01:20Z: "Agree, we should add to the catalog"):** a class that does not compile in a tolerant model is LISTED in the catalog, and a query that reads what did not compile is refused by name ("poison, don't drop", the model loader's own rule), never left out. A small build when a slot frees.

**The Postgres defects (5c3, 5c4) are being priced by a spike** (the user, the same minute: "Size the postgres things up as a spike"), on the Postgres lane session after B1a's round.
