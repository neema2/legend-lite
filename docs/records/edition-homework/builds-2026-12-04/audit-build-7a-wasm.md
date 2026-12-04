# Independent audit: build 7's (a), the WebAssembly edge's lite paths (d127059e, ab462c42)

Base: merge base a6e0cfd5 (the working branch `claude/c07-wip-z7trsb` has not touched the files in this diff since then, so they
merge without conflict). Read-only. Nothing was built or run. Every claim below comes from `git show` / `git grep` at
a6e0cfd5 and ab462c42, plus one sha256 I recomputed by hand.

## Numbers first (the old measure, OneSeamLedgerTest's pins)

- Hooks: 2 rows removed (`server.LiteV1Api$Models` 6, `server.LiteV1Planning$Runner` 2). That is **8 call sites, not
  the "nine" the commit message and the record claim.**
- Hook types the edge implements: Models 1 -> 0, Runner 1 -> 0.
- Product implementations of the two types (main code): Models **3 -> 2** (the edge's wrapper is really deleted);
  Runner **2 -> 2** (the edge's refusing lambda moved into `planner.Boundary`, unchanged).
- Product public members that only the edge calls, in `planner.Boundary`: **1 -> 2** (`withModelText` went;
  `heldModels` and `liteV1` came). EdgeOnlyMembersTest does not read the `planner` package, so it counts none of them.
- Guard lists: PlannerSurfaceTest.BOUNDARY loses 1 row and gains 2 (net +1); CLOSED_ROUTE_FILES gains 1.

## Q1. Who implements the two types after ab462c42

- `LiteV1Api.Models`: `LiteV1Api.Models.COMPILED` (core/src/main/java/com/legend/server/LiteV1Api.java:100, the server's,
  and the core edge's EdgeServer:64) and `planner.Boundary.HELD` (wasm/src/main/java/planner/Boundary.java:92, which
  already existed at the base). Tests add an anonymous one (PureV1ApiTest:791).
- `LiteV1Planning.Runner`: `ConnectionResolver.liteRunner` (core server, :48) and the refusing lambda in
  `planner.Boundary.liteV1` (Boundary.java:116-121). Test lambdas: CreateClassTest, LiteV1PlanningTest and others.
- No class or lambda in `com.legend.edge.*` or `com.legend.compat.*` implements either type now. I confirmed this by
  grep: at the base, `EdgeBoundary` was the only edge implementer of both. So the guard's claim holds by its own measure.
- They are not "one implementer again". Each type has two product implementations, and each pair differs by **host**:
  the server compiles every request and runs its queries; the tab and Python hold models and refuse to run. Models'
  javadoc says the answer is the same either way and only the time differs. I read both as product types, not hooks
  in AGENTS.md's sense of "who is asking". Runner is the exception, below.

## Q2. How the edge reaches the product now

The edge makes two plain static calls: `planner.Boundary.heldModels()` (it returns the existing `static final HELD`)
and `planner.Boundary.liteV1(path, body)`. I found none of these:
- a new field;
- a static mutable;
- a boolean or enum;
- a branch in Boundary;
- a parameter that says who is asking.

`liteV1`'s parameters are the request's path and body. The only branch is the edge's existing
`path.startsWith(PureV1Routes.PREFIX)` (EdgeBoundary.java:39). The new lambda in Boundary is the moved refusing runner:
the message text is identical, which I checked.

## Q3. Models: one copy or two

There was one store before and there is one after: `Boundary.MODELS` (a single `HeldModels`). Before, the edge's `HELD`
was a second *wrapper* that called `Boundary.withModelText` and then `MODELS.withText`. It was not a second copy of
the data, so a stale copy was never possible. "Copy" in the brief and in the record means a second implementation.
Ownership is clearer now: `MODELS` is private, and the only way to it is the product's `HELD`. What the edge can do is
the same as before: compile any model text and run a function over it.

## Q4. The pinned answer, and whether lite's paths answer as before

- The pin is real. `wasm/engine_routes.mjs` runs as `//wasm:engine_routes_test` (wasm/BUILD.bazel:260), which is in the
  `//gates` DataCube suite (gates/BUILD.bazel:418), so CI runs it. The test fails on a missing pin and on any hash that
  differs (engine_routes.mjs, around line 190).
- I recomputed the pin. `sha256("OK\n500\napplication/json\n{\"kind\":\"internal\",\"message\":\"IllegalArgumentException:
  this engine runs no query itself: the host runs the plan (query/plan) with its own runner\"}")` =
  `fc21dab4...4978f`, exactly the value pinned. The pin therefore holds the claimed refusal.
- At a6e0cfd5 the code throws the same message through the same classifier (`LiteV1Api.refusal`, which takes the class's
  simple name; `MalformedRequest` is a subclass of IllegalArgumentException, but the plain IAE is not one, so the kind
  is INTERNAL). The pin is the pre-move answer, which I confirmed by reading the code.
- Every lite path answers as before, by construction. Before: `LiteV1Api.route(path, body, <refusing lambda>,
  <wrapper calling MODELS.withText>)`. After: `LiteV1Api.route(path, body, <the same refusing lambda>,
  <HELD calling MODELS.withText>)`. The legend-engine routes get a Models with the same behaviour.
- engine-routes.json: the note is extended, one pin is added, and no existing pin moved (the diff only adds a comma
  and a new entry). engine_routes.mjs: one new request, plus one setup call (lite's query/parse, which must answer 200
  through okBody but is not hashed).
- Of lite's paths, only model/check (twice) and query/run are pinned. query/parse, print, type, plan, the model
  actions and the ts paths are not, so "no route's answer moved" rests on reading the code. My reading confirms it.

## Q5. Guard pins and lists changed

| Guard | Before -> after | Direction | Justified by a deletion here? |
|---|---|---|---|
| OneSeamLedgerTest `LiteV1Api$Models` | 6 -> row removed | down | Yes: the edge's wrapper is deleted. The guard's exact-equality rule forces the row out ("gone (unpin it)"). |
| OneSeamLedgerTest `LiteV1Planning$Runner` | 2 -> row removed | down | Partly. The edge's lambda is **moved** into `planner` (outside the guard's packages), not deleted. |
| PlannerSurfaceTest.BOUNDARY | `withModelText(text MODEL_TEXT, use CALLBACK)` removed; `heldModels()` and `liteV1(path ROUTE, body ROUTE_BODY)` added | **up, net +1** | withModelText's removal is; the two additions are new public members. |
| PlannerSurfaceTest.CLOSED_ROUTE_FILES | +`"liteV1(body)"` | **up** | No deletion. It is a new classification. |

## Q6. The hidden-switch checklist (section 1a)

1. *New interface, abstract class or function-typed field or parameter:* no new type. There is one new implementation
   of `LiteV1Planning.Runner` in product code (Boundary.java:117, the refusing lambda moved from the edge). It is
   passed differently by host: the server passes ConnectionResolver.liteRunner, and the embedded host's path refuses.
   `heldModels()` hands the product's `LiteV1Api.Models` to the edge, which passes it to `PureV1Routes.route`; the
   server's edge passes `COMPILED` instead. The difference is by host. See F1.
2. *New boolean, enum, nullable or branched-on value:* none.
3. *New instanceof or cast of a compatibility-only type:* none.
4. *"What am I" methods, comparisons with a named door, do-nothing objects:* none new. The refusing runner is a refusing
   object standing where the server's running runner stands. It existed before (in the edge); it now lives in product
   code reached only from the edge. See F1.
5. *Edition reads:* none.
6. *Name comparisons that select behaviour:* none new. The prefix test (EdgeBoundary.java:39) and `LiteV1Api.route`'s
   path switch existed before and did not change.
7. *New catch, default arm, "if absent, assume":* none.
8. *Guard rows that grew, rules that read looser:* PlannerSurfaceTest.BOUNDARY net +1 and CLOSED_ROUTE_FILES +1 (F2).
   It reads looser in two ways (F2): the closed-file check does not apply to the `liteV1(body)` entry, and the
   `heldModels` row declares no input although a model text and a callback enter through the object it returns.

So the checklist does not come out "none" on lines 1, 4 and 8. Each finding has to be removed or put to the owner by name.

## Q7. The record's claims against the code

- "Two types were hooks for ONE reason: EdgeBoundary#pureV1": **true** (grep at the base).
- "liteV1 = LiteV1Api.route with the refusing runner, its words moved verbatim, on the boundary's own held models;
  heldModels(); withModelText deleted": **true.**
- "withModelText, which only the edge's copy called": **true** (base grep: EdgeBoundary:50 is its only caller).
- "No edge class implements either type any more": **true.**
- "Pinned BEFORE the move ... checked on this base before the move, and holds after it": the pinned content is
  **true** (I recomputed the hash and read the pre-move code). But the capture commit the json note cites,
  **`f783691b8d`, does not exist in this repository** (`git cat-file` fails), so the claim as written cannot be
  checked. That the pin still holds after the move is **not verified** by a run; by reading the code it must.
- "PlannerSurfaceTest ... liteV1's body named closed": **true as a row.** Its closure is enforced by LITE_ROUTES over
  LiteV1Api's switch, not by the closed-file scan (F2).
- "OneSeamLedgerTest: its two rows unpinned by its own shrink rule": **true.**
- "Two hook types and nine calls go": **false on the count**: the removed pins are 6 + 2 = 8.
- "Hidden switches added: none": **not accurate as stated** (F1, F2, F3). Nothing new of the forbidden kinds was
  added, but the checklist's lines 1, 4 and 8 each have an answer that is not "none".
- "Members only the edge calls ... no row added; the blind spot is on the program's list": **true**, and disclosed.
- "The moved route plans with projectPlan, as the edge's did; the tab's exports plan with executionPlan": **true** (F3).
- Run claims (engine_routes_test, the guardrails and others PASSED): **not verified**; I ran nothing. The commit itself
  says `//compatibility/test-runner:guardrails` is red on OneEqualityLedgerTest ("by design on the working branch").

## Findings

**F1 (SHOULD-FIX). Runner's second implementation was moved, not removed. The guard stopped seeing it because of
which package it now sits in.** The refusing `LiteV1Planning.Runner` went verbatim from `com.legend.edge.wasm` to
`planner.Boundary.liteV1` (Boundary.java:116-121). The only caller of that member is `EdgeBoundary.pureV1`
(EdgeBoundary.java:42; the tab's exports never call it, and Python's native library reaches it only through
EdgeBoundary). OneSeamLedgerTest counts implementers only in `com.legend.edge.`/`com.legend.compat.`, so the row
disappeared. The type still has two product implementations, one running and one refusing, and the refusing one
answers only when the legend-engine module asks.

I accept the case that this is a host difference (a browser cannot run a query, so refusing query/run is that host's
product answer) and not an audience difference. But by AGENTS.md's own warnings ("a do-nothing object ... is a hook
implementation"; moving a decision is not progress), this is the kind of change that has to be put to the owner by
name, not reported as "no hooks any more". Two ways to settle it:
- the owner rules that `liteV1` is a product entry of the embedded hosts (and, ideally, a product export uses it); or
- record that Runner's row left the ledger by relocation.

Models, by contrast, is a real deletion (3 -> 2 implementations).

**F2 (SHOULD-FIX). Two guard lists grew without the owner's word recorded, and one rule reads looser.**
- PlannerSurfaceTest.BOUNDARY: net +1 row (`heldModels`, `liteV1` replace `withModelText`). CLOSED_ROUTE_FILES: +1
  (`"liteV1(body)"`). The owner's rule is that a list moves up only on their word. The record calls these changes
  "each by its own rule" and does not say that two lists grew, or that the owner's word is pending.
- `"liteV1(body)"` is a door name placed in a set of **file names**. The set's own closure scan (serverViolations, the
  `CLOSED_ROUTE_FILES.contains(file)` loops) applies only to route files, so this entry only satisfies
  `openViolations`. The body's real closure comes from LITE_ROUTES over LiteV1Api's switch. That is sound in substance,
  but the row claims more than its own check holds.
- `door("heldModels")` declares no input. Before, `withModelText` declared MODEL_TEXT and CALLBACK. Both still enter,
  through `Models.with` on the returned object. The underlying `HeldModels#withText` is still registered as a root door,
  so nothing escapes the registry entirely, but the boundary's own row now reads looser.

Fix: mark both list growths as pending the owner's word, and say so in the record.

**F3 (SHOULD-FIX). The product's tab boundary now answers lite's `query/plan` two ways, chosen by the caller.**
`Boundary.queryPlan` (the tab's export) plans with `TypedQuery::executionPlan`. `Boundary.liteV1` goes through
`LiteV1Api.route`, which plans with `TypedQuery::projectPlan`, and only the legend-engine module calls it. Before,
this difference lived in the edge; now it is two entries of one product class for one operation. The record discloses
it as "kept, unchanged", but it has not been put to the owner as a difference, and no pin covers lite's query/plan on
the engine module. Either put it to the owner, or pin it before any later change aligns it, since aligning it would
move a route's answer.

**F4 (NOTE). The record and commit message say "nine calls"; the pins removed total 8 (6 + 2).**

**F5 (NOTE). The json note cites a capture commit `f783691b8d` that is not in the repository.** The pin is still
correct: the recomputed hash matches the claimed answer, and the pre-move code yields it.

**F6 (NOTE). Python's native library reaches the moved code too** (native/src/edge/.../EngineEntries.java:31 calls
`EdgeBoundary.pureV1`). Same code, so the same answers, but nothing pins lite's paths on the native road and the
record does not mention it.

**F7 (NOTE). Only model/check and query/run of lite's paths are pinned on the engine module.** "No route's answer
moved" for the others rests on reading the code. My reading confirms it: identical `LiteV1Api.route` arguments, with
Models behaviour identical through the single `MODELS` store.

**F8 (NOTE). I could not verify the run claims** (I ran no Bazel). By the commit's own words the compatibility guard
target is not green (OneEqualityLedgerTest red "by design").

Nothing in the diff adds a boolean, an enum, a "what am I" method, an edition read, a name comparison, a catch or a
default arm. No answer moved, as far as the code and the recomputed pin show.
