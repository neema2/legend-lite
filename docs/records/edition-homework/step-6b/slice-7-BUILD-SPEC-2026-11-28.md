# Slice 7, the doors: the build specification (2026-11-28)

*For whoever builds or checks slice 7 (T1, T2, T3). It stands alone: it replaces sections 10 to 12 of
`slice-7-PLAN-2026-11-28.md` for that reader, and where the two disagree this file is right. The plan is the
evidence. Each claim is marked **read** (the file and the function) or **run** (the command and its result). Paths
are under `core/src/main/java/com/legend/` unless they start with another folder. Written by a research session that
built nothing in the product; its code is on scratch branches that are never to land.*

## 1. What slice 7 does

Today the code that turns a comparison into SQL asks which door the query came through (`lowering/Scalars.doorsRule`
reading `EditionTable.lowersAs`, and `EditionTable.emptySideIsFalse`). After slice 7 it does not. **A door's
comparison is a function of its own**, chosen by the type-checker where it types the comparison; the lowering has one
rule a function and is told no door. The three pins of `ComparisonDoorReadsRatchetTest` go from 6, 1, 22 to 2, 0, 0
(the 2 that stay are the lookup for the rest of the door's table, which is not a comparison's and is its own design).

## 2. The rulings, and what still waits

**Ruled by the user (verbatim):**

| On | The user's words |
|---|---|
| The choice leaves the lowering | "Yeah I think we have to move the only question is are we hacking/being lazy with the mark or is it principled" |
| What judges it | "I care less about exact sql vs lean fast sql that gives the right answer": the answers do not change and the SQL does not get larger; its text may move |
| The carrier | "Yes to carrier" (a function of its own, no mark on the call); "You pick the names"; "As many functions as needed to make it correct and exact is fine"; "Catalog pins are fine" |
| A pass after the resolver | "Both of these options seem like very bad hacks": never built into a slice (section 7, trap 1) |
| A query typed under one door's setting and planned in another's style | "Slice 2 yes refuse" |
| The registry and the line ledger | "Registry we just bumped pin" (on `claude/one-equality`: 13,470 to 13,517, "Bump the pin for registry") |
| The order | T1, T2, T3 ("What's the real decision about order? Like why asking if obvious?") |
| The base | "Other account says they going to roll back all their changes so we can start on whatever PR head you did measurements on": `4be6626b`, whose product sources `claude/one-equality` has file for file |

**Ruled by the user on 2026-11-28, night: "Yes"**, to these five as they were put to them one by one:

1. **The door functions the fix needs: 19, plus `tdsContains`'s.** Legend-engine's memberships are functions of
   their own (`containsAsWrittenInPlace`, `inAsWrittenInPlace`; two overloads each).
2. **The line ledger's pin goes up for the registry's growth from the fix.** **run** (line counts of
   `OneEqualityLedgerTest.COMPARISON_CODE`'s 17 files): 13,470 on `4be6626b`, 13,517 on `claude/one-equality` at T1.
   On `claude/one-equality` at `343d95eaf` the registry is 143 lines; the membership half of the fix written onto it
   (unbuilt, `claude/slice7-research-on-one-equality-fix`) makes it 197. `tdsContains` adds more.
3. **The resolver slice (R) is dropped** (section 8).
4. **`tdsContains` is fixed now,** in the same change as the memberships: door functions for it, its derived
   equality from the registry.
5. **The milestoning snapshot shape is recorded, not built** (section 8): a register row, no code.

## 3. The design, as rules

1. **The functions.** In lite's package (`meta::legend::lite::`), named for what they compare by. Suffix
   `AsWritten`: legend-pure's meaning (a number by its written type, a date by its written precision). Suffix
   `AsWrittenInPlace`: legend-engine's equality and the memberships defined by it (the same, and an empty side
   answered by where the call runs). The 19: `equalAsWritten`, `equalAsWrittenInPlace`, `eqAsWritten`,
   `containsAsWritten` (2 overloads), `containsAsWrittenInPlace` (2), `inAsWritten` (2), `inAsWrittenInPlace` (2),
   `indexOfAsWritten`, `removeDuplicatesAsWritten` (3), and one function typed `Any` for each of `lessThanAsWritten`,
   `lessThanEqualAsWritten`, `greaterThanAsWritten`, `greaterThanEqualAsWritten`. Each is declared from lite's
   overload, so it has lite's signature and the type-checker's typing of the call is unchanged.
2. **Who chooses.** The type-checker, in three places, by swapping the callee of the call it has just typed:
   `compiler/spec/Typer.compared` (every comparison in a query, a body, a generic body, mapping code and a planner's
   own call; the swap comes right after `ruleFor(chosen)` and BEFORE the early return for unread code),
   `Typer.classReference` (a comparison named as a value), and `compiler/spec/VerdictQueries.assertAsPredicate`
   through `SpecCompiler.asThisQueryCompares` (the callee only: the cross-type setting is NOT asked there, as it was
   not before). The setting says which functions: `CrossTypeRule.comparing()` returns `LITES`, `AS_WRITTEN`
   (`edge/PureComparisons`) or `AS_WRITTEN_IN_PLACE` (`edge/EngineComparisons`). Also
   `compiler/spec/EvalChecker.referenceEval`'s fallback mint (**read** by an auditor, not built in the reference).
3. **Who recognises.** A pass that asks "is this an equality, a membership, an ordering, a de-duplication" asks a
   family of `builtin/Comparisons`, never lite's id list (`Pure.AT_...`) or a name. A pass that reads a name reads
   `Comparisons.name(...)`. The type-checker's own table (`EqualityClasses.COMPARISONS`) and the door's rule read
   `Comparisons.lites(id)`, the lite overload a door's function stands beside.
4. **What is lite's alone.** The "same values" instruction, a membership's bound rows and the plan of two whole
   sides (`lowering/Lowerer.written`, `wholeSides`, the `==` arm; `Equalities.membershipList`;
   `planner/RootComparison.plan`) test "not a door's function" (`Comparisons.aDoors`). **Never "is lite's `==`":**
   that refuses `hasSameElements` inside an expression (**run**: `RootComparisonTest
   #aComparisonAnswersTheSameInsideAnExpression` failed on the first cut).
5. **The lowering.** One rule a function: one loop in `lowering/Scalars.RULES` registers
   `Scalars::threeNumberTypesAndWrittenDatePrecision` for every door function. The empty side
   (`Lowerer.written`): every equality answers as Pure does (`Equalities.emptySidesAsPure`), except
   `equalAsWrittenInPlace` where the call is not stamped as outside a store
   (`!Comparisons.inPlace(id) || call.outsideStore()`). Deleted: the comparisons' rows of `edge/UpstreamTies.RULES`,
   `EditionTable.emptySideIsFalse` and `EngineTable.emptySideIsFalse`, the four `doorsRule(...) == null` tests in
   `Lowerer`, and `NamedRule.THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION` with its arm.
6. **What the resolver derives from a program's membership takes the membership's own equality.** The resolver
   rewrites `contains(list, x)` over a mapped to-many property into "some row's value equals x"
   (`resolver/Substitution`: the in-query membership, and `rewriteMembershipExists`). The equality in that sentence
   is the membership's: `Comparisons.equalityOf(membership)` gives lite's `equal` for lite's `contains` and `in`,
   `equalAsWritten` for the `AsWritten` ones, `equalAsWrittenInPlace` for the `AsWrittenInPlace` ones, and throws
   for a door's function it does not know. The resolver maps a function to a function **where it builds the call**;
   it is told no door. This is why legend-engine's memberships are functions of their own: its membership is
   defined by its equality, which differs from legend-pure's.
7. **What the store builds for itself stays lite's functions** (a join's condition, a milestoning range, a key
   lookup, a correlation filter): 18 construction sites, the same at every door today (section 8).
8. **A door's function is the compiler's own.** A query or a model cannot name it: `Pure.COMPILER_OWN` (by name)
   and `COMPILER_OWN_IDS` (by id; it passes `Map.of`'s ten entries, so `Map.ofEntries`).

## 4. Where things are

| What | Branch | Commit |
|---|---|---|
| The base (product sources) | `claude/one-equality`, from the landed `bc114f81e` | identical under `core/src/main`, `spec`, `pct` to `4be6626b` (**run**: `git diff --name-only`, no file) |
| **The reference to read** (rules 1 to 8, complete, on `4be6626b`) | `claude/slice7-research-functions` | **`0064e9e8`** |
| The same with the SQL recorder and the origin probe, to measure with | `claude/slice7-research-functions-measured` | `44024290` |
| T1 alone, as a reading aid (**never built**) | `claude/slice7-research-t1` | `ae72dc4c` |
| The SQL recorder alone (one file, one line) | any measured branch | `5eb918dc` |
| The research's baseline digests (TEMPORARY: delete when slice 7 has landed) | `claude/slice7-research-baseline-digests` | `8d3c3d3b` |
| The plan, its evidence, the audits, the scripts | `claude/slice-7-doors-research-bufdvi` | this commit |

`75acc7e4` on the reference's branch is the version first handed over. **It has the hole of section 5; do not build
from it.**

The reference is a spike. Its shortcuts, each of which a real slice does properly: the door functions' id lists
(`AT_..._AS_WRITTEN...`) are hand-written where `spec/.../NativesGenerator.withOverloadGroups` generates them, and
the declarations sit after the generator's marker; `Comparisons` pairs a door's function with lite's by position in
two lists (pair by signature) and writes ten qualified names as string literals (read them off the declarations);
the door functions are in `COMPILER_OWN` by name only; `Substitution.eqCalleeOf` makes the door's callee from lite's
and the door's declaration (take it from the model, through the registries that class is given);
`NamedRule.THREE_NUMBER_TYPES_AND_WRITTEN_DATE_PRECISION` is left unused; `NumberFamilies` is still threaded (T3).

## 5. The slices

### T1: the families; no answer and no SQL changes

- **What:** `builtin/Comparisons` with ten family lists that hold lite's overloads (and `lites`, `name` as
  identities); every recogniser asks a family: about 52 lines in 23 files (**run**: `git diff --stat 4be6626b
  ae72dc4c`, 52 lines added and 51 removed outside the registry).
- **The files:** `compiler/spec/` `LiteralUnroll`, `NormalizeFolds`,
  `OrderedAsserts`, `VerdictQueries`, `typed/HeldValues`; `edge/` `AggAwareActivities`, `EnginePlans`,
  `SqlTextVerdicts`; `lowering/` `Dedup`, `InstanceEquality`, `LambdaBinding`, **`Lowerer`**, `Scalars`,
  `ValueCollectionOps`; `resolver/` `ChainNormalizer`, `ClassWrites`, `CorrelatedSubselects`, `ForeignKeyIdentity`,
  `InnerDemand`, `LiteralFolds`, `Pipelines`, `Substitution`; `testplan/AssertVerdicts`.
- **`Lowerer`'s three sites are part of T1:** `countPositive`, the family test on the last line of `written` (the
  empty side), and the arm for two sides that can never be the same instance (`InstanceEquality.staticallyDisjoint`).
  **read:** T1 as committed on `claude/one-equality` (`568d2a66`) does not change `Lowerer`, because the script
  this research first gave left it out. With a door's function in the tree and those three unchanged, a door's
  equality is not counted a positive condition and is not answered for its empty side.
- **The guard that moves with T1:** `LiteralUnrollLedgerTest#foldSetIsCompareOnly` reads `Pure.AT_...` in
  `LiteralUnroll`'s source (**run**: it fails on every tree with the family step).
- **Done when:** every suite's SQL digests are the baseline's row for row (section 6), and the guards pass.

### T2: the doors' functions

Everything in section 3. Beyond the reference, by the user's rulings and the audits:

- the refusal of a query typed under one door's setting and planned in another's style, where the query is planned;
- the registry paired by signature; the two messages that print a callee's name (`Lowerer`'s "... over objects of
  ...", `Substitution`'s refusal of a negated to-many crossing) print the family's;
- `EvalChecker.referenceEval`'s fallback mint calls the door's function;
- a positive test for each place a door's function must appear: the query, a body, a generic body, mapping code, a
  comparison named as a value, an assert's condition, and the derived membership (below).

**The test that decides whether T2 has the hole:** `edge/UpstreamTiesTest
#aMembershipOverAMappedColumnKeepsItsDoorsEquality` on the reference (`core/src/test/java/com/legend/edge/
UpstreamTiesTest.java` at `0064e9e8`, with its `MAPPED` model): a class whose to-many property is mapped through a
join to a `TIMESTAMP` column, and `Person.all()->filter(p | $p.events.at->contains(date(2015, 4, 16, 14)))` at each
door. **run** (`bazel test //core:core_edge_tests --test_filter=UpstreamTiesTest`):

| Tree | Result |
|---|---|
| the base `4be6626b` | passes: at both doors the membership compares "never equal" (a date built to the hour against a full date-time) |
| `75acc7e4` (rule 6 missing) | **fails**: the doors compare by the instant, so rows at 14:00 are returned that the base did not return |
| the corrected reference `0064e9e8` | passes |

**Guards and pins that move with T2**, each with its dated note (**run** on `0064e9e8`: `//core:guardrails`,
`//core:guardrails_edge`, `//core:census`, `//core:core_edge_tests`; these six fail and no other):

| Guard | Why | What the slice does |
|---|---|---|
| `ComparisonDoorReadsRatchetTest` | the reads fell | pins 6 to 2 and 1 to 0 |
| `ArchitectureTest#thePlannerEntriesAreTheMeasuredOnesExactly` | the named rule is no longer reached | its entry leaves with the rule |
| `UpstreamTiesTest#everyFunctionTheProductsRefusalReadsHasARowAtTheDoors` | it asserts the deleted rows | rewritten: every function `lowering/HeldKinds` reads has a door's function beside it |
| `LiteralUnrollLedgerTest#foldSetIsCompareOnly` | T1's (above) | its reading follows the family |
| `IdentityGuardrailTest`, `PlatformNamesGuardrailTest` | the spike's string names in `Comparisons` | no pin moves: read the names off the declarations |

and, in `//core:core_tests` (**run** on `75acc7e4`: 25 of 28 targets, these and `UpstreamTiesTest` the only
failures): `NativeCatalogGovernanceTest#everyLiteInternalNativeIsNamedAndVerified` (a named set for the doors'
comparisons) and `InternalNativeCallTest#everyCompilerOwnNativeIsRefusedByItsOverloadsIds` (the ids). By count, not
run: `CatalogUpstreamDiffTest.NOT_UPSTREAM_MAX` 77 to 96, and `native-claims.tsv` regenerated (`//spec:gen_claims`).
`OneEqualityLedgerTest`: section 2, item 4.

**Done when:** the answers are the baseline's; the SQL is no larger; the only text that moves is section 6's; the
membership test passes; the guards pass with the moves above and no other.

### T3: the flag deleted

`NumberFamilies` (22 reads in `lowering/Scalars`, `Equalities`, `SideEqualities`, `HeldKinds`, `TaggedLists`)
becomes two whole rules; the third pin goes to zero. After T2. Not built by this research; the plan's section 5,
slice A1, has the reading of it, written before T2's design (its "probe's difference column" check no longer
applies once the doors' tables have no comparison row: use the digests).

## 6. What was measured, and what movement to expect

On `4be6626b` with the recorder, against the baseline (**run**; the plan's 9.4 and 11.4 have the tables):

| Suite | Result on the design (`7a7934c4`, then `75acc7e4`: the same) |
|---|---|
| Relational corpus, DuckDB and H2 | passes; SQL text differs from the baseline in 20 and 19 tests; 37 and 45 characters fewer in all |
| PCT, both channels, legend-pure's door and lite's lanes; `//core:equality_positions_pin_test` | 27 of 27 targets; every digest the baseline's |
| `//gates:edge_net` and the engine lane | 50 of 50 |
| `//core:core_tests` (lite's main suite) | 25 of 28: the three guards of section 5 |

**The movement to expect at T2, and no other:** one test's table aliases renumbered
(`meta::pure::tds::tests::extensions::iqrClassifyTest`, DuckDB), and 19 `testAutoInferPK*` tests whose statements
hold a content id (`fn:<hash>:<length>`, from `resolver/FunctionBodyRows.scopeId`) that hashes the typed body and so
changes with the callee's name. Anything else is a finding to bring to the user, not a reason to add a pass.

**The corrected reference `0064e9e8`:** the guards and the edge tests are run (section 5). Every suite with the
recorder was NOT run on it: that run was stopped when the program's own T2 and T3 arrived, to check those instead.

**The program's branch, `claude/one-equality` at `343d95eaf` (T1 to T3 as its author built them; run here with the
recorder on it, `claude/slice7-research-on-one-equality-measured`):** the membership test of section 5 **fails** (18
pass, 1 fails: 15 functions, and `resolver/Substitution` still builds the derived equality with lite's function).
Both corpora pass; against the baseline the SQL differs in 20 of 2,433 tests on DuckDB and 19 of 2,305 on H2, the
tests named above and no other, 119 and 127 characters fewer. PCT, the edge tests, the edge net, the guards and
lite's main suite were not run there by this research.

**Mapping code is reached by the swap** (**run**, the origin probe, DuckDB corpus, legend-engine's door): of 23,212
comparisons in relational mapping code, 22,659 are a door's function; the other 553 are the mapping language's own
orderings, lite's `Any`-typed functions at every door by design.

**Never run by this research:** the stress corpus, any server or cloud database lane, `//gates:local` as a whole,
the new 1,648-row equality grid of `claude/one-equality`, T1 alone.

## 7. How to check a build, and the traps

**In this order:**

1. `bazel test //core:core_edge_tests --test_filter=UpstreamTiesTest` with the membership test in the tree (minutes).
2. The guards, which `//core:core_tests` does NOT include: `bazel test --keep_going //core:guardrails
   //core:guardrails_edge //core:census`.
3. `bazel test --keep_going //core:core_tests` (28 targets; about half an hour on 4 cores).
4. Every suite with the SQL recorder, compared with a baseline taken on the commit you build from (`measure.sh` and
   `cmp_digests.py` in `slice-7-probe-scripts-2026-11-28.txt`, under "USE THESE": `measure.sh` runs in the tree it
   is started in and writes only under the directory it is given; about 45 minutes; the older scripts in that file
   check out and clean the tree and must not be used). Cherry-pick `5eb918dc` to measure; never land it. The digests
   find a surprise; the tests' answers and the SQL size pins are the judge.

**Traps:**

1. **Never add a pass that rebuilds a resolved tree.** `lowering/SharedRelations.of` writes a relation node the
   statement reaches twice **by identity** once, as `__let<n>`. A pass that rebuilds nodes above a comparison
   (`mapChildren`) turns one shared node into two equal ones and un-shares the sub-query. **run:** the dropped pass
   passed every test and moved five tests' SQL. A comparison's function is set where the call is built.
2. **`//core:core_tests` passing says nothing about the guards** (the guard targets carry their own tag).
3. **A test can pass while a door's meaning is lost.** The 119 derived equalities of the corpus all compare plain
   values, where lite's rule and the door's write the same SQL; "the same in every run" was true and was not a
   proof. The hole was found by reading and proven by one written test.
4. **The door functions must be the compiler's own by id as well as by name,** or a model can call one.
5. **The orderings typed `Any`:** a door's ordering is one function for all 16 of lite's overloads; the rule reads
   the operands' types from the call, not from the callee.

## 8. The store's own comparisons, and what is still open

**read** (the research, `slice-7-resolver-research-2026-11-28.md`; checked here where the plan's 12.2 says): the
resolver builds comparisons at 18 sites after the type-checker, all with lite's functions, no source position and no
stamp. They have two meanings by position and need both: a join's condition and a correlation filter are written
verbatim, a plain `=` (`lowering/NullSemantics.verbatim`; a union's join-back depends on `NULL = NULL` not being
true); elsewhere they take lite's rule (null-safe between two nullable columns). So one function with one meaning
cannot replace them, and a function of their own would change no answer. **Recommendation: do not build slice R.**

After slice 7 with rule 6, three shapes could answer differently at a door from the base. Legend-engine was asked
(**run**, 4.145.0 over H2, `slice-7-engine-answers-2026-11-28.md` beside this file) and the user ruled (section 2):

| Shape | The base, at the doors | After slice 7 | Legend-engine | Closed by |
|---|---|---|---|---|
| The equality derived from `tdsContains` | the door's rule | lite's, unless fixed | not run (the same generator as a membership) | **the fix:** door functions for `tdsContains` (ruling 4) |
| `objectReferenceIn` over several key columns, under `!`, a key column empty | legend-engine's door could drop the row (**read**) | every door keeps it (**read**) | keeps it (**run**) | nothing: the new answer is legend-engine's |
| A milestoning snapshot (`resolver/TemporalFrame.stampWithBlock`) fetched with a date built to the hour, the column a date-time | never equal | by the instant | drops the hour and compares with midnight (**run**) | **a register row, no code** (ruling 5) |

For a membership with `date(y,m,d,h)` legend-engine refuses `date(...)` inside a store query and compares an hour
literal with midnight (**run**). The fix keeps the base's "never equal", the meaning the door gives the comparison
outside a store; that difference from legend-engine is older than slice 7 and needs its register row if it has none.
