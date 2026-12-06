# The plan for the two goals, in plain English (2026-12-06)

The user asked (2026-12-06 ~21:00Z): "Give me the clearly laid out plan in detail in English for each of our two goals",
after "Really want to focus on getting test and product untangled and editions untangled". This page is the roadmap
(`ROADMAP-goals-2-and-3-2026-12-06.md`) in plain words. Where they differ, the roadmap is the record. Items marked
**proposed** are the orchestrator's, not yet ruled.

---

## The editions untangled (the roadmap's goal 2)

### What "done" means

The same Pure program can be asked by three audiences: lite, legend-pure and legend-engine. Behaviour may differ by who
is asking in four places only:
1. the type-checker reading the code's edition (lite, pure or engine);
2. a door rewriting or refusing a program on its way in;
3. a door writing the answer in its own format on its way out;
4. the test harness's one table of doors.

Everywhere else (the planner, the SQL writers, exec, the test runner) is one road that cannot tell who is asking.

### How we will know: two numbers, read from the compiled code by guards

**The one-seam guard** (on `main` since PR #156). Two of its numbers must reach 0:
- **calls into a "who is asking" hook from outside its place: 166 today;**
- **flags (code asking "what am I"): 4 today.**

**The edition-reads ledger:** places that read the edition after the type-checker. Outside the compiler: 35 today; B1a
counts it as 19 and B1b brings it to 14, which are the seams themselves and stay.

Where the 166 are:

| Calls | What | Which step takes them |
|---|---|---|
| 40 | the type-checker's cross-type comparison rule (`CrossTypeRule`), which differs per edition | step 3 |
| 44 | the result writer (`ResultSink`), which every door's answer streams through | step 7 (a ruling) |
| 15 | error wording (`ErrorRecord$Words`) | step 7 (a ruling) |
| 29 | the test runner calling into compatibility (`EdgeHearing` 7, `EdgeRun` 4, the test plan's `Edge` 14, `UpstreamPlans` 4) | step 4 (B5) |
| 16 | the server's door mechanics (mounts, routes, models) | step 7 |
| 14 | the harness's record reader (`ExtensionCodec`), open for the user | step 4 (B5) or a ruling |
| 8 | small ones (`AtAssert` 4, the test-data planner 4) | step 6 |

The 4 flags:
- two are in `CrossTypeRule`;
- one is the server's `rawPath`;
- one is the test plan's "do you record?" (`Edge#records`).

### The steps, in order

1. **B1a: building; its audit is in and its fixes are underway** (`claude/build-theme-e-a-f4703r`).
   - Fixes S482 for real: model code (qualified properties, constraints, milestoning filters) is now typed in the door's
     edition, so legend-engine's `toOne` answers as legend-engine does.
   - Deletes the reading of a query that belongs to no edition (`TypedQuery.unchecked`, then `SpecCompiler.unchecked`).
     To do so, the test runner's scan of a test's setup moves to after the door admits the code.
   - Widens the ledger so it counts the reads it missed.
   - The guard does not move (166 / 4 / 22).
   - No relabel (the user, ~22:00Z: "agree on b - lets delete the code and remove that  from going through all the
     pipleine at all!"). The 20 `PlanStyle` reads stay counted, and the ledger's pin moves to the honest count with that
     quote, until step 3 deletes the code.
2. **B1b: the edition's last reads move into the type-checker.** The questions still asked after it are answered inside
   it: "is this outside a store query?", "the database's own function", and `Feature`. Then a guard: nothing after the
   type-checker imports the edition package (the zero rule). After it, the parked product fixes (PR #154) are picked
   up again.
   - Its first step is built (`claude/build-theme-e-b-f4703r`): calls from outside a hook's place go from 166 to 141.
   - Its one new chain end, `OutsideAStoreQuery#written`, was ruled by the user at ~22:20Z: "yes okay to pin moving
     to type checker".
3. **`PlanStyle` deleted: building now, beside B1, serving both goals** (`claude/build-planstyle-delete-f4703r`).
   - Today the style object rides through the planner, the lowering, exec and the tests (28 main files).
   - The user ruled at ~22:00Z: "agree on b - lets delete the code and remove that  from going through all the pipleine
     at all!"
   - The settings move onto the connection: "yes put settings on the connection".
   - An object reference names its connection by the connection's model name, as a cheap product feature. legend-engine's
     door adds its own test connection's details.
   - Register row S362 gets new wording, which goes to the user.
4. **The comparison rule becomes edition rows** (proposed). `CrossTypeRule`'s per-edition implementations become rows
   the type-checker reads, and the hook is deleted. That removes 40 calls and 2 flags. A spike first. The alternative,
   ruling it part of the edition's seam, only relabels (166 to 139); the guard reports that figure beside the count.
5. **B5 (shared with the other goal): compatibility out of the test runner.**
   - The referee's "do you record?" branches go (8 sites and a flag).
   - The test runner's calls into compatibility shrink to one call at the harness's entry.
   - (`PlanStyle` left B5 as step 3, building now.)
6. **A library per edition (theme L): PARKED by the user (~22:55Z) until upstream upgrades are revisited as a whole.** The spike (2026-12-06) recommended keeping one library. The user: "i think maybe we do nothing with the library until we go back and revisit holstically about how we can do automated upgrades of upstream dependencies". What was planned: Today legend-engine's vocabulary sits in the core's one library. That is about 41
   function names, its plan, SQL and DDL text functions, and about 240 declarations. It moves into legend-engine's
   edition, and lite's edition no longer has those names. One mechanism refuses an unknown name. The design goes to the
   user first, as a spike's result.
7. **Flags and side channels (theme F).** Each is deleted, moved into the type-checker, or ruled:
   - the grammar level;
   - the composer's layout;
   - the session policy;
   - the test-data constant;
   - `nonExecutable` and `catalogPreloaded`;
   - the remaining "what am I" methods;
   - the debug switches that turn the product tolerant.
8. **What is left needs rulings, not code.** Every door implements the result writer (44) and error wording (15): they
   are the product's own layers, and the call sites do not ask who is asking. Counting them as layers is a relabel, not
   a deletion, and the user rules it. The server's door mechanics (16, and the `rawPath` flag) are consolidated into
   "which doors a server serves".
9. **The WebAssembly edge (C1, parked):** finished by deleting its hook, not moving it.

**Done:**
- the guard reads 0 calls from outside a place and 0 flags;
- nothing after the type-checker reads the edition;
- AGENTS.md's table of seams matches the code.

### What the user will be asked, and when

| When | The question |
|---|---|
| Step 3 | Fold `CrossTypeRule` into rows (recommended), or rule it part of the edition's seam |
| Step 5 | The library-per-edition design |
| Step 7 | Whether the result writer and error wording count as layers |
| Step 4 | The harness's record reader: deleted with B5, or ruled |

---

## Test and product untangled (the roadmap's goal 3)

### What "done" means

1. A test's verdict is the product's own answer.
2. The only Java comparison on the test road is the host judge, kept on purpose as an independent check (tenet 5).
3. The planner never asks whether a program is a test.
4. Every leniency the test road keeps is a register row the user ruled.

### How we will know

- The test-vs-product census: each of its sections reads zero, or ruled.
- `OneEqualityLedgerTest` goes down by deletion.
- The core's contract with the test runner shrinks: 1,400 members called directly and 255 test-only entries today.

### Done already (on `main`)

- honest verdicts (#151);
- plain asserts answered by product statements (#152);
- lean SQL on DuckDB (#150);
- a connection's H2 setup text written by the product's own SQL (#153);
- the referee's first leniencies (#155);
- the guard (#156);
- the planner's "is this a test?" questions deleted (#157, merged as bd53fe44 at ~22:18Z).

### The steps, in order

1. **A2, PR #157: ON MAIN** (bd53fe44, the user's word, 56 of 56 checks green).
   - The planner's "is this a test?" questions are deleted. Each is replaced by one rule for every program.
   - `execute()` returns Pure's whole Result: values and activities.
2. **A1, PR #158: fixing its CI; merging needs the user's word.**
   - One exact count moved: lite's own corpus matches upstream on 3,451 snippets, not 3,445, because A1's new test
     files added six. The pin is regenerated with that reason.
   - A Windows Arrow test's helper program crashed. A1 touches no Arrow code, so this is read as a flake.
   - Lite's own tests run under both judges by default, and the judge-matrix lane is deleted.
   - Four fallbacks now refuse by name.
   - Three others stay for a ruling: F9a and F9b would fail 30 passing corpus tests; F10a would fail the whole corpus.
   - Channel B at lite's door runs in CI on H2.
3. **B1a's part of this goal:** the test runner stops using a reading of no edition (see the editions' step 1).
4. **B5: the referee and compatibility out of the product and the test runner.**
   - 15 compatibility classes (about 1,330 lines) leave the test runner for compatibility.
   - Every DDL rendered a second time for a reference H2 on every session is deleted.
   - The "do you record?" branches go.
   - The referee's fields leave the product's result types.
   - (`PlanStyle`'s deletion left B5 and is building now: the editions' step 3.)
   - The referee stays, as compatibility's QA machinery. The user's rule: "what i dont want though is a bunch of hacks
     bleeding into the product bc of it".
5. **B3: the last test-only features become product features.**
   - The corpus's catalog preload gets a product caller: a long-running server loads its catalog once. The planner's two
     target reads (`ownsItsTarget`, `catalogPreloaded`) then go.
   - Branches, `assertError` and the database judge are planned as product statements.
   - The user's model question is answered first: a second model set later, or a changed one.
6. **B4: the host judge compares only what the product computed.** Today it still computes some sides itself (the
   causes of `HostSides.writable`, a `zip` in Java, literal folds). Each gets a product meaning, or a ruled refusal.
7. **B6: PCT's route hands typed rows to the bridge, not legend-engine's JSON.** Its 17 other failures pass or are ruled,
   and the harness's 45 deviation sites shrink to the ruled ones.
8. **B7: one equality.** The product's two comparison codes become one, and the test checker's own comparisons are gone.
   It comes last because steps 2, 4 and 6 delete the checker's comparisons first.

**Done:** the four sentences above hold, with the census, the equality ledger and the contract count to prove it.

### What the user will be asked, and when

| When | The question |
|---|---|
| Now | Merge #158 once its CI is green |
| Later | The three fallbacks A1 kept |
| Step 5 | B3's model question |
| Every step | Each answer that moves, and each leniency kept, as a register row |

---

## How the work runs

- **At most three builds at once.** Each goes: a brief with its scope and time-box, the build, one audit, a PR, CI, then
  a merge on the user's word.
- **Both goals run in parallel**, three builds at a time, each in its own worker session.
- **In flight (~22:30Z):**
  - B1a, then B1b, one worker in order (the editions);
  - `PlanStyle`'s deletion (both goals);
  - #158's CI fix (test and product).
- **Next as slots free:** B5 (both goals), then the comparison rule as edition rows (the editions) and B3 (test and
  product).
- **No step adds a mechanism by who is asking to get its work done; each deletes one.** Today's example: B1a moves the
  scan instead of raising a pin, and A1 takes the judge from the door's allowed judges instead of adding a flag.
- **Parked:**
  - the product fixes (#154, after B1);
  - the contribution front doors (N and C);
  - SQLite;
  - rule 3;
  - let-order;
  - date precision;
  - the WebAssembly edge.
