# Stepping back: what we're building and how it fits together

*The one-edition program's holistic design, for iteration with the user (written 2026-12-01; saved as written at the
user's request, 2026-12-02: "This is a very fantastic write up - we should save this as a doc exactly as written - that
we can iterate on together"). The evidence behind it: `one-edition-census-2026-12-01.md` (the count, the defects, E-1
and E-2) and `one-edition-spikes-2026-12-01.md` (the spikes). The questions raised on it and the amendments proposed are
at the end, under "Discussion"; the body above them changes only as amendments are agreed.*

## What we want

1. **One way to pick.** A piece of code has an edition (`lite`, `pure` or `engine`), and that one value decides what the code means. Nothing else carries that choice.
2. **One place to change each kind of behaviour,** written as data with a register row, so a difference can't hide in a stray `if`.
3. **Mixing works.** A lite project can use a legend-engine library, and each piece of code means what its own edition says.
4. **The core stays the product.** legend-pure's and legend-engine's quirks are contained, and the compatibility edge depends on the core, never the other way round (G5).
5. **Tests test the product.** A test runs the same meaning a query would, and only the formatting of what's printed differs by door.

## The lesson from every attempt so far

The records list five designs, and each failed the same way: it gave one place every decision.
- The door rewrite ran too early to see function bodies.
- v1 put everything in the type-checker, which can't know where code runs.
- v3 and v4 decided after store resolution, where the `let`s are already gone.

Today's spikes show why: the differences aren't one kind of thing. They are several kinds, and each kind has a natural home, the one place where the information it needs exists.

## The kinds of difference, and one home for each

| Kind | Example | Its one home | Why there |
|---|---|---|---|
| **The language accepted** | lite's extensions, platform-only syntax | the front end, by the code's edition | it's a property of the code |
| **What code means** | `1 == 1.0`, `substring`'s indexes, a check legend-engine leaves out, tie order | the type-checker, from the code's edition: each call gets an explicit meaning | it sees every body and mapping as it types them; meaning is per code |
| **Where legend-engine runs code** | a `let` on the host, a test's own code around `execute()` | the planner, as a fact, marked only on calls whose meaning reads it | only the planner sees the `let`s and `execute()` boundaries |
| **Which database a statement runs on** | legend-engine's `trim` is the database's on some databases | the planner, per statement, handed to the lowering as a fact | only the planner knows the runtime |
| **How an answer is written for an audience** | result envelopes, a Float printed at the end, error words, graph-key spelling | the door's presenters | format follows the door, not the code |
| **The connection an audience uses** | H2's `MODE=LEGACY` | the door, as connection data | it describes a database, not a program |
| **SQL shape only, same answer** | EXISTS as a join, WHERE order | nowhere: one shape for everyone | not a difference at all (your 11-19 rule); the EXISTS measurement confirms it |
| **Upstream's text used as a value** | `planToString`, activities | the test harness only, refused elsewhere | lite never promises upstream's text |
| **How a test is judged** | host judge or database judge | the test runner | it's a judge, not a meaning |

Today's 21 mechanisms each mix several of these kinds. That mixing is why they multiplied: the plan style alone carries meaning, format, connection data, SQL shape and test hooks.

## How a request flows

1. **The door** reads the request in its audience's format. It supplies the default edition for undeclared code, and the connection description. A compatibility test door may also reshape upstream's test idioms, such as stripping a print at the end.
2. **The front end** parses the code with the grammar its edition allows. It then types each piece of code in its own edition, so every call leaves with an explicit meaning.
3. **The planner, resolver and lowering** read only facts (where a call runs, which database, a column's real type, a comparison's position), together with the meaning each call carries. Nothing here asks who is asking.
4. **The dialect, execution and result writer** produce the product's typed answer, the same for every edition.
5. **The door's presenter** writes that answer the way its audience expects.

## Where legend-pure's and legend-engine's knowledge lives

This is the piece we haven't discussed, and I think it matters most.

- **The core owns the mechanism:**
  - the edition value;
  - the type-checker's hook;
  - the facts;
  - a closed list of meanings, each named by what it does, like `NamedRule` today ("SQL's SUBSTRING as given", "no check inside a store query", "ties as written").

  Some neutral functions of that kind already exist: `sqlSubstring`, `sqlPosition` and `sqlTrim`, which the SQL islands use.
- **The edge contributes the `pure` and `engine` editions as data:** for each function, which named meaning applies, and for `engine`, on which databases. The core loads the editions it finds, much as the server already finds legend-engine's door.
- **Lite's own edition** is just the core's defaults.

That keeps the dependency pointing one way (G5). A product build without the edge simply has only `lite`. It also puts the whole description of an edition in one table per edition, which is the "one place to change behaviour" you asked for.

## How you pick, and how you change behaviour

- **Pick:** the project declares its edition. Until projects do, the door that admits the code supplies it.
- **Change what an edition means:** edit that edition's row (a function, a named meaning, the databases) and add its register row. A genuinely new kind of meaning is a new named rule in the core, named by what it does.
- **Change how answers look to an audience:** that door's presenter.
- **Nothing else.** The guard counts every read outside these homes.

## Mixing editions

Meaning is attached to each call when its body is typed, and the facts are neutral. So a mixed query needs nothing special: the library's calls carry `engine`'s meanings and the query's calls carry `lite`'s. Two things must hold:
- the type-checker takes the edition from each function's project;
- nothing after the type-checker makes a choice for the whole plan.

The second is exactly what deleting the plan style and the edition table achieves.

## Tests

- **A test run is a door, an edition and a judge.** That replaces today's three audience bundles and four harness properties.
- **Asserts mean what the edition says.** An assert compares with its edition's comparison, which the type-checker already picks. So the host judge reads the meaning from the assert itself, not from an audience setting (today's `HostForms`).
- **The print rule stays exactly as you ruled it,** at the door.

## Where today's mechanisms end up

| Today | Becomes |
|---|---|
| The comparison setting (now the one value) | the edition; its rows move to the edge's edition data |
| The planner's `Edition` (5 variants) | deleted: its placement questions become a fact, its table becomes meaning |
| The edition table and its 20 named rules | the named rules stay, as the core's list of meanings; the selection moves to the type-checker |
| The "where it runs" mark | a fact, marked only where read |
| `PlanStyle` | split by kind: formats to presenters, H2 settings to connection data, SQL-shape forms deleted, plan-text hooks to the harness, meaning parts to the editions; then deleted |
| Feature flags | inputs to `engine`'s rows, refused in lite; the plan-text one goes to the presenter |
| `GrammarLevel` | chosen by the code's edition (open question) |
| The test runner's audiences, host forms and edge hooks | door + edition + judge |
| The harness properties | one property naming the door, so its edition follows; the dead ones deleted |
| The door's test-body rewrites, the print rule, the server's mounts | stay at the door, where tenet 6 puts input and output |

## What this settles, and what it leaves open

- **It reframes A versus B.** If an edition is data naming the core's meanings, the natural carrier is "this call's named meaning", which is B. Twins (A) would have the edge declaring functions in the core's catalog. So with this framing I'd go back to B, and eventually move the comparisons onto it too, so there's one mechanism. Last time I leaned A because the comparisons are twins today. The framing matters more than that precedent. I'd rather we agree the framing first and let the carrier follow from it.
- **Questions for you:**
  1. Should the `pure` and `engine` editions be data the edge contributes (my recommendation), or code in the core's edition package (what AGENTS.md says today)?
  2. Should the edition also decide the grammar a piece of code is parsed with?
  3. Where does a project declare its edition?
  4. The policy for answers that move. The impossible cast in a host-run `let` is the first; each needs a register row and your word.

## Order of work

1. Agree this design.
2. **The meaning home:** the carrier, the editions as data, and the two facts (where it runs, which database). Move the table's rows family by family, then delete the edition table.
3. **The other homes:** formats to presenters, connection data, SQL shapes, flags, harness-only text, grammar. Then delete `PlanStyle`.
4. **Tests:** door + edition + judge.
5. **Mixing:** per-project editions.
6. **The guards.**

E-1 and E-2 already fit this design; the steps after them get reorganised by home.

---

## Discussion

### D1. Do we need a hook or a door entry point in store resolution, for mapping code? (the user, 2026-12-02)

**Answer: store resolution needs a hook for one fact, and no door entry point.**

- **The Pure written inside a mapping** (model-to-model transforms, `~func`, cross-store expressions, derived and
  qualified properties, constraints) is not typed by the store resolver. The resolver asks the same per-query
  type-checker the query uses (`specs.compile`, `specs.typeExpression`; for example `AssociationJoins`,
  `AggregationAwareRouting`). So mapping code gets its meaning from its edition there, through the type-checker, with no
  separate hook. Under mixing, that is the mapping's own project's edition, which is right: a mapping belongs to a
  project, not to the door a query came through.
- **The relational mapping language** (joins, filters, its own functions, enumeration matches) is another language with
  SQL's rules (ruling 1 of the edition design). The normalizer writes it with lite's own functions, so no edition
  touches it.
- **What the store resolver does own is a fact: where legend-engine runs mapping code.** legend-engine runs a
  model-to-model mapping's transforms in its own Java under a graph fetch or over a model connection, pushes them into
  the SQL when they are chained over a store, and checks a checked graph fetch's constraints in Java. Only the resolver
  knows how mappings compose, so only it can decide this; it does so today (`ClassSources`, `StampedCode`).
- **No door entry point is needed, and one would be wrong:** a door sees only the request, and mapping code is reached
  long after it. That is exactly why the old door rewrites never reached mapping code.

**Amendment proposed:** in "The kinds of difference", the home of "Where legend-engine runs code" is the planner for the
query's own code (its `let`s, a test's code around `execute()`) **and the store resolver for mapping code**.

### D2. Is the "where it runs" mark only a property of store resolution? Should it be a function change, like `substring` to `substringAsWritten`, instead of a mark? (the user, 2026-12-02)

**Where it is decided today:** in two places, both after the type-checker and before the lowering. The inliner decides it
for the query's own code: a `let`, and a test's own code around `execute()`. That is the last moment those boundaries
can still be seen. The store resolver decides it for mapping code (D1). The lowering only reads it.

**A function change instead of a mark: yes, and it is better.** At the moment the inliner or the resolver learns where a
call runs, it replaces legend-engine's "depends where it runs" function with one of two plain functions:
- inside a store query, SQL's own (`sqlSubstring`, which already exists for the SQL islands);
- outside one, Pure's own (`substring`).

Once the runtime is decided, a function whose answer also depends on the database is settled the same way: `sqlTrim` on
the databases where legend-engine writes it, `trim` elsewhere, or refused by name.

What it gains:
- **No mark on calls.** So none of spike 6's equality problem, none of the 22 places that copy the mark, no guard for it.
- **The lowering sees only plain functions.** It knows nothing of editions, placement or legend-engine.
- **One family of "SQL's own" functions,** shared by the islands and legend-engine's inside-a-store-query meaning, one
  rule each.
- **A guard like invariant 7:** no "depends where it runs" function survives the planner.

What it costs:
- **A short-lived function from the type-checker.** The type-checker still writes "`substring`, depending where it
  runs", because it can't know where. That function lives only between typing and planning; the passes in that window
  (the type-checker's own folds, the inliner, the resolver) must carry it. That is few passes for most functions, more
  for `toOne`.
- **New "SQL's own" functions** where none exist yet: an unchecked division, square root, the parses, `round`, `dateDiff`
  and others, about 10 to 15. Each is a plain product rule, and the islands may want them anyway.
- **Every path must settle them.** A path that misses one fails loudly at the lowering, never falls back.
- **Two moments.** Where code runs is known in the inliner and the resolver; the database only once the runtime is
  decided. So there are two settling steps: placement, and then a small planner step before the lowering for the
  database.

**It also settles the carrier question (A or B above):** functions throughout. The lasting functions are plain, neutral
ones, and an edition's row names them ("`engine`: `substring` is `sqlSubstring` inside a store query, `substring`
outside"). The short-lived functions exist only between the type-checker and the planner. B, a rule on the call, is no
longer needed.

**Amendments proposed:**
- In "The kinds of difference", "Where legend-engine runs code": not a mark but a choice of function, made by the inliner
  and the resolver.
- In "Where today's mechanisms end up", "The 'where it runs' mark": deleted; placement settled into plain functions by
  the planner.
- In "What this settles", the carrier: functions, the lasting ones plain and neutral.

**To prove it before agreeing:** spike 1 again, the inliner and the resolver turning legend-engine's `substring` into
`sqlSubstring` or `substring` with no mark read by the lowering; and spike 4, a planner step settling `trim` by the
database. Measured as the first spikes were.
