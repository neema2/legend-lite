# Honest verdicts (step 1): the independent pre-landing audit of the build

2026-12-05. Auditor: an independent subagent at the highest effort, given the diff and the rules, not the author's
conclusion. It read the code only; nothing was built or run.
Subject: `claude/honest-verdicts-build-f4703r` at `4a6ac4e0` against `main` at `837c14a5`. All 28 files were read; the
last two commits touch docs only.

**Verdict: land after fixes.** M1 is a question for the user; S1 to S3 are small.

**Numbers:**
- paths looser than main: 0;
- places a wrong answer can still pass: 7, each the same on main;
- product regression risks: 1;
- findings: 1 MUST-FIX, 5 SHOULD-FIX, 9 NOTE.

## 1. Nothing looser than main: PARTIAL

Every change is a replacement or a stricter check:
- `ours` returns main's `norm(v)` or a mismatch spelling (`RefereeVerify.java:420-461`, used at `:872`).
- An accepted failure needs its whole normalized message, by equality (`MinimalCorpusTest.java:255, :947`).
- A sorted chain whose keys cannot be mapped fails by name (`:755, :912`).
- UNWITNESSED takes only a PASS (`MinimalCorpus.java:700-708`).

Places a wrong answer still passes, each the same on main:
- (a) **Paged queries.** `pageMembership` counts our page's cells against a population spelled by `norm`
  (`:894, :1204-1221`), so T1 has no effect there.
- (b) **The graph path** is still compared by `norm` (`:1194`). This is documented as the open audit M2.
- (c) **The test-data-generator replay.** `transcriptRows` uses `norm` (`:1351`).
- (d) **Truncated witnesses.** `diffRows`/`head` shows at most 5 rows (`:1241`). testHashFunctions and
  testToSQLStringForTDSStringJoin, on both lanes, pin only 5 of their 7 differing rows of ours.
- (e) **Whitespace.** `pinnedMessage` turns a run of whitespace into one space, so two answers that differ only in
  whitespace inside a value are equal.
- (f) **The strength ladder.** A test whose only refereed legs matched empty against empty, but which has another
  verdict, is still labelled DIFFERENTIAL (`refereeMatched`, `:703/:728`). This is a label, not a verdict.
- (g) **Other fragment pins.** These still match by fragment:
  - PCT channel A's other expected failures (testComplexClassToString pins only `actual:   '@_o1'`);
  - the identity tests on the other lanes;
  - channel B's `ChannelBLedger` (`contains`).

  The spike's item 4 said "all three places"; BUILD.md does not mention this.

## 2. T1 is one comparison: PASS

- `ours` replaces `norm` in the one rows comparison. `compatibility/` is untouched: no door data and no SPI change.
- The String rule is in the SQL-text referee, whose only callers are the rcorpus classes.
  - It reads the golden's JDBC column type (`:814-818`, `delivered` `:463-471`) and applies to number kinds only.
  - It still compares the value: a VARCHAR golden rejects our integer (`RefereeVerifyNormTest`).
  - It cannot let a wrong value pass.

## 3. Part 2 against invariants 1-2 and the edition rule: PASS, with a note

- `Typer.java:1131-1148` never reads the edition. It reads `doorsOwn`'s result and sets `TypedCast.wire` true when the
  edition chose the generic `castAsDeclared`. The new row (`EngineEditionRows.java:87`) is data.
- `cellRootUnwrapWire` is unchanged (`CastPolicy.java:279-283`) and decides by the typed node.
- Note: the boolean is worked out in `compiler.spec`, not `compiler.spec.edition`, from the swapped id.
  - `nothingDecidesByWhatAnEditionSwapped` cannot see it, because it watches `written()`, not `callee().id()`.
  - The precedent, `SlicingChecker:43-46`, carries a `FunctionId`, not a boolean.
- **The overload against the ruling.** It matches in substance:
  - one count;
  - the normalizer writes it for a String target;
  - a real cast in lite and legend-pure;
  - the wire cast in legend-engine.

  The ruled `(value, type:String[1])` is the generic signature with T=String. As a second overload it would compete
  with `<T>(Any[0..1],T[1])` on `castAsDeclared(x, @String)`: it needs a most-specific rule, or the Typer keying on
  `ta.chosen()`. It also carries a redundant argument. Neither the count nor the meaning changes.

## 4. Register rows S471-S477: PASS

- Each states upstream's answer, lite's answer (Pure's), the evidence (the case sheet's sections 1-7, the H2 2.1.214
  probes, GATES.md batches 93 and 96) and "Yes on the 7".
- All 7 match the case sheet. None hides a lite defect: lite answers Pure in every one.
- Notes:
  - S472's upstream answer is unsettled. The sheet says UNSURE and the engine runner was not asked. legend-engine's own
    SQL returns 1 row on its H2, so this may be a test defect rather than a departure.
  - S474-S476 leave out the sheet's UNSURE about the server's half.
  - `DIFFERENCES_FROM_LEGEND_ENGINE.md` is not updated.

## 5. The graph-fetch product fix: PASS (by reading; two shapes are tested)

- The code is at `StoreResolver.java:3158-3163` and `:3370`.
- A union merges by `cs.classFqn` (`ClassConcatenates.java:48`), so it is unaffected.
- Cast, subtype and qualified-property chains now declare the chain's class, which is correct.
- Readers that now see it:
  - the plan's objects column type and multiplicity (`PlanMaker.java:988-1001`);
  - PlanJson and HostAnswers;
  - SideWrap's canon keys.
- Untested: a chain ending in `toOne` or `first` now declares `[1]` or `[0..1]` while `arrayWrap` stays true.

## 6. Pins: PARTIAL

- The CoreContract, JavaEval and OneEquality ledger files are untouched.
- 181 -> 182 has a dated comment and a ruling (`CatalogUpstreamDiffTest.java:322-327`), but see M1.
- Form 228 -> 229 is in a generated, measured file.
- `own_corpus.matched` 3416 -> 3417 is a floor rising under the standing "parser bumps are always okay". It has no
  dated comment line, unlike every earlier move in that file (`ratchets.tsv:69-71`).
- Nothing was raised to make the build green.

## 7. Anything else against AGENTS.md: PARTIAL

- (a) **Product risk.** In lite's and legend-pure's editions, a String property over a BIT (Boolean) or binary column
  now becomes a non-wire `TypedCast`.
  - That lowers to the cast-impossible raise (`CastPolicy.java:63-67`; `Type.java:422-433`: text and boolean never
    convert).
  - The new arm also skips CastChecker's edition rule (`EditionRules.java:146-152`).
  - On main the wire cast answered.
  - This contradicts the ruling's "the property holds the text", and no test covers it.
- (b) **SQL text pinned.** The 19 test-data-generator rows (S193) per lane now pin lite's generated SQL verbatim
  ("WITH tdg_0 AS (SELECT root.ID..."). Any SQL change will need 38 rows re-pinned, though AGENTS.md says SQL text
  staying the same is not a goal.
- (c) **Stale comments.** `Pure.java:2062-2063` still says "pending the user's word". `DeclaredCoercions.java:176`
  still says "String/Boolean... WIRE coercion".
- (d) **Unbounded list.** `ReturnedInstances` records every PCT answer but is cleared only before the 8 identity
  tests, so its per-thread list grows without bound.
- (e) **Ruling 2 half done.** The user's "seed the easy-and-useful of the 37" was parked by the orchestrator, not by
  the user.
- (f) **Part 2b.** It changes legend-engine-edition SQL for join-path String reads inside expressions: a type-only
  assertion becomes a wire CAST. 0 movers; not ruled on its own.

## MUST-FIX

- **M1.** Before landing, get the user's word on the one-argument `castAsDeclared(value)`, or build the two-argument
  form they ruled. The 181 -> 182 pin cites a ruling that names a different signature.

## SHOULD-FIX

- **S1.** Add a core test for a String property over a BIT column in lite's edition. Then either cast to text or
  refuse it by name in the type-checker (7a).
- **S2.** Apply T1 on the paged path: spell the population with `ours` (1a).
- **S3.** Add the dated comment for `own_corpus.matched` 3416 -> 3417.
- **S4.** Pin the truncated divergences whole (4 rows): every row of ours, or a digest of them (1d).
- **S5.** The S193 test-data-generator rows: take our SQL out of the witness, or have the user accept the churn (7b).

## NOTE

- 1b, 1c, 1e, 1f and 1g.
- The boolean from the swap (3).
- S472 and the differences page (4).
- The to-one chain's multiplicity (5).
- 7c to 7f.
- Part 5 can fail a correct tie order when the keys cannot be mapped (0 cases measured).

## What the orchestrator did with it

- **M1** is put to the user, with a recommendation to accept the one-argument form. The meaning and the count are the
  same, and the two-argument form would compete with the generic overload.
- **S1** is decided by the user's ruling 1 ("declared String, so it holds the text, by a cast in the SQL").
  - A Boolean column gets a to-text cast in lite's and legend-pure's editions, through CastChecker's edition rule.
  - A kind with no one-cast text (binary) is refused by name.
  - Both are tested.
- **S2 to S5, 1e, 1g and 7c-7f** were sent to the worker. 1g is done as the spike's item 4 said: all three places
  pin whole messages.
- **7e:** the user's later question about the unwitnessed tests started the private-seeds spike, which is the answer
  to ruling 2's seeding.
