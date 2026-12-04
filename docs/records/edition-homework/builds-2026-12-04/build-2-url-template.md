# The URL template rule: a JSON connection's URL read as legend-engine reads it (2026-12-04)

The second of build 2's two commits (`claude/build-one-prep-f4703r`), split from the first on the orchestrator's word of
2026-12-04: a `${name}` in a JSON connection's URL is a product answer on two roads where lite differs from
legend-engine, so it needs the user's ruling on a register row and does not ride inside build 2's one preparation.
**It waits for the user's word.** One revert takes it out; build 2's own tests then pin the base's behaviour, each case.

## What lite answers

A JSON connection's URL is read where the query is planned:

| The template | A connection built in the query (`^JsonModelConnection(...)`) | A runtime element's `JsonModelConnection` |
|---|---|---|
| `${name}` (spaces about the name allowed), a top-level let bound to a String literal | the String's text | refused by name |
| the same, a let bound to an Integer literal | its digits | refused by name |
| a let bound to a Boolean, a Float, a Decimal, a date or a computed value | refused by name | refused by name |
| a name no let binds (a query's parameter, legend-engine's own names among them) | refused by name | refused by name |
| `${a.b}`, `${x!'d'}`, an unclosed `${`, `#{...}`, `<#...>`, `</#...>`, `<@...>` | refused by name | refused by name |
| a `$` that opens no `${` (`$5`; `$${x}` is `$` then the value) | text | text |

- **The scope** (build 2's, unchanged here): the query's top-level lets, whatever lambda the template stands in, for the
  scan of what a statement reads and for the substitution.
- **Where the refusals stand:** a query-built connection's, where the resolver reads the connection
  (`JsonSourceFrame.fromContext`, the base's own place for the URL); a runtime element's, where the mappings it lists
  are written (`MappingNormalizer.synthJsonSourceMapping`, which poisons that class alone: the model compiles, and a
  query that reaches the class is refused with the sentence). Both are before the runtime is decided
  (`Compiler.executesOn`) and the cross-store check, as the base's URL handling was.
- **One reading of a template** for its three readers: `model.JsonModelConnection.NAME` and `firstNotAName`.
- **Why a runtime element's template is refused even when a let binds it:** its URL is written into the mappings it
  lists when the model is compiled (`MappingClosures.withJsonIdentitySets`), before any query exists, so no query's
  let reaches it. Reaching it would need the let rule to read the model's runtimes, a mechanism of its own; the refusal
  is the smallest true answer.

**Open, for when build 2 resumes:** a let whose String holds a `${...}` itself is written in as its text, where
legend-engine processes such a value as a template in turn (`FreeMarkerExecutor.java:107-118`, below). A refusal by
name for it was written after the measured code and never compiled when build 2 was parked, so it is not in this commit:
it is the first thing to build, with its test (`substituteUrlParams` refusing a String value that holds `${...}`).

## What legend-engine answers, read in the pinned sources (4.145.0) and asked of its FreeMarker

Both roads reach the same reader: a JSON connection, built in the query or a runtime element's, is read by the
graph-fetch store-stream-reading node's generated reader, which opens the connection's URL through the node's context:

- `legend-engine-xts-java/legend-engine-xt-javaPlatformBinding-pure/src/main/resources/core_java_platform_binding/legendJavaPlatformBinding/store/m2m/m2mLegendJavaPlatformBindingExtension.pure:157`:
  `$storeStreamReadingContext->j_invoke('createUrl', j_string($json.url))`; the context is the store-stream-reading
  node's (`.../executionPlanNodes/graphFetch/inMemory/graphFetchStoreStreamReading.pure:110`).
- `legend-engine-core/legend-engine-core-base/legend-engine-core-executionPlan-execution/legend-engine-executionPlan-execution-store-inMemory/src/main/java/org/finos/legend/engine/plan/execution/stores/inMemory/plugin/StoreStreamReadingExecutionNodeContext.java:66-69`:
  `UrlFactory.create(FreeMarkerExecutor.process(url, this.state))` -- the whole URL, a `data:` payload included, is a
  FreeMarker template processed where the query runs.
- `legend-engine-core/legend-engine-core-base/legend-engine-core-executionPlan-execution/legend-engine-executionPlan-execution/src/main/java/org/finos/legend/engine/plan/execution/nodes/helpers/freemarker/FreeMarkerExecutor.java`:
  - `:40`, `:48`: FreeMarker configured at 2.3.30's improvements, numbers in the "computer" format;
  - `:61-88`: the names are the execution state's results whose value is a constant (and streaming results, for
    conditions only);
  - `:107-118`: a String value that holds a `${...}` is processed as a template in turn;
  - `:147-161`: the text is read with each `\"` as `"`, dates in legend-engine's `@alloyDate` format, and any error
    raised as "Issue processing freemarker function".
- The state's names: a top-level let, an allocation node, adds its result under its name
  (`.../legend-engine-executionPlan-execution/src/main/java/org/finos/legend/engine/plan/execution/nodes/ExecutionNodeExecutor.java:223-232`);
  the plan's parameters are constants (`.../plan/execution/PlanExecutor.java:195`, `:216`); and legend-engine adds its
  own `userId`, `execID` and `referer` (`PlanExecutor.java:312-320`). A lambda's parameter or a let nested in one is not
  in the state.
- FreeMarker's own answers, asked of FreeMarker 2.3.34 (legend-engine's pin, `pom.xml:187`) configured as
  `FreeMarkerExecutor` configures it (the probe and its output: `build-2-url-template-probe/`):

  | Template, with | Answer |
  |---|---|
  | `${who}`, `${ who }`, `who = 'Ann'` | `Ann` |
  | `${n}`, `n = 12345` (a Long) | `12345` |
  | `${f}`, `f = 1.5` (a Double); `1e20` | `1.5`; `100000000000000000000` |
  | `${dec}`, `dec = 1.50` (a BigDecimal) | `1.5` |
  | `${b}`, `b = true` | raises ("Can't convert boolean to string automatically") |
  | `${missing}` | raises (InvalidReferenceException) |
  | `${who.size}` | raises (NonHashException) |
  | `${missing!'d'}` | `d` |
  | `$5`; `$${who}` | `$5`; `$Ann` |
  | `#{n}`; `<#if true>x</#if>` | `12345`; `x` |

**legend-pure's answer:** none. legend-pure's checkout holds no `JsonModelConnection` and no FreeMarker (searched
2026-12-04): a JSON connection's URL is read only where legend-engine runs a plan.

## The proposed register row (unnumbered: the user rules it and its number)

| Expression | legend-engine | lite |
|---|---|---|
| A JSON connection's URL template: `^JsonModelConnection(class = C, url = 'data:application/json,[{"name":"${firmName}"}]')` built in a query that binds `let firmName = 'Apple'`; a runtime element's `JsonModelConnection { url: 'data:application/json,${input}'; }` run with a parameter `input` | FreeMarker over the whole URL where the query runs, with the query's top-level lets, its parameters, `userId`, `execID`, `referer`: a String as it is (a String holding `${...}` processed in turn), an Integer's digits, a Float or a Decimal in the computer format (`1.5`; `1.50D` as `1.5`), a date in `@alloyDate`; `${x!'d'}`, `#{...}` and the directives evaluated; a Boolean, an unbound name and `${a.b}` raise | A connection built in the query: a top-level let bound to a String or Integer literal written in where the query is planned (the same text; a String holding `${...}` written as its text, open above); refused by name: a query's parameter, legend-engine's own names, a let bound to a Float, Decimal, date or computed value, a default, a directive, and a Boolean, an unbound name and `${a.b}` (which legend-engine raises too, in its own words). A runtime element's: every template refused by name |

The difference is where lite refuses and legend-engine answers: a parameter, a non-literal value or a Float, Decimal or
date in the URL, a String that is a template itself (open above), FreeMarker's defaults and directives, legend-engine's own names,
and any template in a runtime element's URL.

Found while reading, moved by neither commit: legend-engine reads each `\"` in the URL as `"` before the template is
processed (`FreeMarkerExecutor.java:152`); lite keeps the URL's text.

## The answers it moves (against build 2's first commit, `178122d14c`)

Measured, each on lite's own query door and run on the base `bb6eb29c` (build 2's first commit answers as the base
here: it sends every one of these as written):

| Query | Base and `178122d14c` | This commit |
|---|---|---|
| a connection built in the query, its URL reading `${who}`, no let `who` | a row `${who} Smith` | refused by name (`${who}`) |
| a runtime element's URL reading `${who}`, with `let who = 'Ann'` and without | a row `${who} Smith` | refused by name, the class poisoned |
| the first, under a runtime that is not defined | "runtime 'test::NoSuchRuntime' is not defined" | the `${who}` refusal (the order of two refusals) |
| a side's frame reading `${m}`, no let `m` (`BodyRouterParityTest`) | the URL sent as written: no row, the assert fails | refused by name |

On the corpus (both lanes) and PCT: NOT measured on this commit -- build 2 was parked before its round. What is known:
the pre-audit build 2 (`dfe748c969`) already refused an unbound name and a let bound to no String literal, and its
round moved no answer on either corpus lane or PCT (identical rosters, failure messages, host judge ledgers and
statement origins); the cases this commit adds beyond those (an Integer written in, spaces about a name, the other
templates refused, a runtime element's template refused) were never run on the corpus or PCT. Both are measured when
build 2 resumes.

## Tests

- `JsonSourceUrlTemplateTest`: every case of the table above at the substitution (the open case excepted).
- `JsonM2MIntegrationTest#aUrlTemplateOnLitesQueryDoorReadsTheQuerysLetAndARuntimeElementsIsRefused` (lite's query door:
  the let written in, an unbound name refused, a runtime element's template refused bound or not) and
  `#anUnboundTemplateIsRefusedBeforeTheRuntimeIsDecided` (the order of two refusals).
- `BodyRouterParityTest#aJsonSourcesUrlTemplateIsBoundOnASideAndAnUnboundNameRefused` (a side).
- Each shown to fail with its rule removed: on `6b3a6de187` (the same URL code as this commit), each a temporary mutation in the build tree only,
  reverted after its run: every other template sent as written (no `refuseWhatIsNotAName`) --
  `everyOtherTemplateIsRefusedByName` fails; an Integer refused (its branch removed) -- `anIntegerIsItsDigits` fails; a
  runtime element's template sent as written (the normalizer's refusal off) -- the lite-door test fails (no refusal
  thrown). The order test answers the base's sentence on `bb6eb29c` (above).

## Hidden switches added

None: no interface, no function-typed field or parameter, no flag, no "what am I" method, no do-nothing object, no
name comparison that selects behaviour, no catch that continues. `instanceof TypedCString` and `TypedCInteger` read
what text a let's literal writes, not who is asking.

## Checked on this commit's code

The URL code is byte for byte `29737c237f`'s (the audit's fixes before the split), on which these passed:
`JsonSourceUrlTemplateTest`, `JsonM2MIntegrationTest`, `OnePreparationTest`, `BodyRouterParityTest` (the URL, literal
side, quantified let, nested plan text and graph frame tests) and `TestDoorTest`. Not run on this commit's own tree
(build 1's commit `178122d14c` beneath it; nothing of it touches these files): a compile and every round.

## Pins

Measured against build 2's first commit (`178122d14c`), stripped code lines; none of the four files is pinned:
`JsonSourceFrame` 148 -> 171 (+23: the substitution's every case and its refusals), `model.JsonModelConnection` 8 -> 26
(+18: the one reading of a template), `MappingNormalizer` 2,000 -> 2,007 (+7: a runtime element's template refused),
`TypedFrom` 83 -> 82 (-1: its pattern moved to the connection). +47 in all; 4 files, +107 -25 with comments. No guard row
moves; the parser ratchet and the contract ledger were not re-measured on this commit (parked).
