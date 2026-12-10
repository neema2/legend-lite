# 2026-10-21 — the independent audit of `studio-program` (leg 8 and the reference checks), and its fixes (the Studio / SDLC / Depot line)

The user asked, before a pull request: "did we do our own independent audit?" It had not been done. Three reviewers,
each with no part in the work and reading the code against the pinned legend-engine and legend-pure trees, audited the
branch's 21 commits against main adcb420b7: leg 8 (the parser returning records, the doors, rule A, the routes), the
compiler's reference checks, and the evidence (every pin, fixture, test and claim). Their findings were verified one by
one against the code and the references before anything changed; what follows is what was real. Fixed on
`reference-checks`, then squashed onto `studio-program`.

1. **Where the reference checks were stricter than both references** (each now follows them; a case each in
   `ReferenceIntegrityTest`):
   - a relational connection naming a database the model has not: the engine gives it an empty one
     (`HelperRelationalDatabaseConnectionBuilder.addDatabaseConnectionProperties`) -- no longer refused; a runtime
     binding a store it has not still is ("The store 'x' can't be found.");
   - a bare generic supertype (`extends Pair` -- every engine-dialect and engine-JSON supertype, its grammar dropping
     the arguments): the engine resolves a supertype by its path alone -- its arity is checked only where written;
   - a bare `Result`: the engine's `Result<Any|1..*>` (S95);
   - a mapping include's substitution: any store, as the engine resolves it (`resolveStore`), in its words;
   - the engine's own profiles (`meta::pure::profiles::enterprise`, `cipher`, the data space's, java generation's, ...):
     the prelude declares every profile the engine's main sources ship outside a test package (13 -> 43);
   - a default's new instance without its required properties (the engine's own `State.debug = ^DebugContext()`):
     legend-pure checks a default's type and multiplicity alone, so lite no longer checks more (S90 corrected).
2. **Defects found and fixed:**
   - a post-condition's JSON was written over no parameter, so the engine could not compile its `$return`: each
     condition's lambda is now over the function's parameters (and `return`), legend-pure's own lambda, and the reader
     reads that shape and refuses a `$this` (S89);
   - at the engine's dialect, `^P(b = $x == 1)` bound `$x`: the walker's first expression keeps its own `==` -- read as
     parsed now (`SpecParser.parseKeyValue`), not cut from the finished tree;
   - ModelStore data: `+=` was written as `=` (refused at every dialect now); a dotted key, an operator or a call were
     accepted at the engine's dialect, whose data grammar reads none (refused); `+1` is one literal, as `-1` was;
   - the JSON door dropped an unrepresentable element's position and changed its kind: the text door's error now,
     word for word, at the same place;
   - a model sent as data was refused past 1,024 levels of JSON where its text compiled (the request bound is now the
     model reader's 4,096);
   - `Class a::B<T> extends T` crashed (no type of that name): "Invalid supertype ... not a class";
   - an association mapping of a missing association crashed in `ImplicitInheritance` (a "never fired" default):
     "Can't find association 'x'" (FallbackLedger floor 6 -> 5);
   - two conditions of one name, or two overloads differing in their return alone, lifted to one name: lifted by the
     function's id and the condition's place now;
   - messages: the engine's arity words ("Wrong type arguments count (N) for type: G<T>", `CompileContext`) and its
     supertype wording (the class by its name); a default's or a condition's error names what was written, not a
     synthesized function;
   - the PCT packer dropped a precise primitive's values (`Varchar(200)` injected as `Varchar`): rendered, or refused
     loudly (JavaEvalLedger 261 -> 281); the standard suite's model gains its other dependency (the variant functions);
   - `NativeFn.OperatorRun` claimed the family contract it is not (a classification, not an implementer).
3. **Evidence made honest:**
   - the JSON door's rule A counted any difference: its texts are now listed one by one, each with the field its
     dialects differ at (`json-door-rule-a.tsv`, 126 rows: 116 written, 10 refused), so one text swapped for another
     fails;
   - `ReferenceIntegrityTest.refused` skipped the JSON door silently when the engine's grammar refused the text: it
     now asserts the grammar reads it, and a lite-dialect case says so by name (`refusedAsText`);
   - the stress fixture loosened to `Any` (a function returning legend-pure's `Path`, which lite does not declare)
     is restored and moved to its own file, `74-path-surface.pure`, excluded with a `LegendLiteGapTest` case (S92) --
     the earlier "none by loosening" was not true of it; `94-canonical-services.pure`'s exclusion is tied to 55's;
   - registered: S94 (a function's conditions are typed, never evaluated when it runs, as on the engine's query path),
     S95, S96; S89, S90 and S93 corrected; `docs/PROTOCOL_PROGRAM_2026_10_05.md` no longer calls leg 8's oracle done
     (its 4 failures and rule A's texts are named).
   - corrections to the earlier entries: the reference checks' "379 of 388" was `//gates:local` and
     `//gates:parser_equivalence` together; b3f8ef3d6, 2cfb820bf and b56d9b04b are on `reference-checks` (or were
     amended away) with trees equal to the branch's commits; the landing on `studio-program` was a squash.
4. **Not fixed, recorded:** `mentionsReturn` splits by the variable where legend-pure reads the text (S89's note);
   profile resolution takes the first hit where the engine refuses an ambiguous name (lenient only); a user name
   containing `$` cannot lift a default or a condition (the synthesized names' sigil, as before).
5. **Measured on fbcc2bfe9** (on `reference-checks`; its tree is `studio-program`'s code commit) against main adcb420b7:
   - `bazel test //gates:local`: 376 of 385 pass (1 skipped); the eight Postgres targets pass unprivileged (8 of 8).
   - the six corpus passes: no result file differs from main's; `//spec:corpus_duckdb` and `//spec:corpus_h2` (their
     verdicts and roster diffs) green.
   - PCT: DuckDB, H2 and channel B 12 of 12 -- `//pct:pct_duckdb_relation` killed once by the container's memory
     cgroup (exit 137, a JVM at 4.4 GB beside the other lanes; `dmesg`) and green alone (65.8 s); Postgres
     unprivileged 5 of 5.
   - the stress suites: 4,705 of 4,733 on DuckDB and 4,676 on H2, each its pin.
   - the reference lane: 6 lines from main's own build -- 50 more functions and 50 more bodies typed (the lifted
     defaults of the engine's own classes); the failing bodies as main's (State.debug compiles again).
   - `//gates:parser_equivalence`: 3 of 3. The JSON door: the engine collection 7,085 matched and the same 4 failed,
     rule A 116 written and the same 10 refused, now listed text by text (126 rows); lite's projects 167 of 167; the
     showcase 123 of 123. Own corpus 2,976 matched (the new tests' models).
