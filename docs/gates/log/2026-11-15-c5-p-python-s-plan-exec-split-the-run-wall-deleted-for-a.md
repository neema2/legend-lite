# 2026-11-15 — C5-P: Python's plan/exec split; the run wall deleted for a plain dependency rule

The total wall's C5, its Python third (`docs/TOTAL_WALL_START_HERE_2026_11_11.md` §6.1, C5's list, first item; the
user: "let's finish all the other workarounds that make sense to fix in java and python/TS, let's lock this down").
Python's half of C4 was fenced and frozen, not split: an interim wall read the code, and 12 `UNFRAMED_SENDERS` sent
outside a run. It is now SPLIT, as Java's is. Branch `claude/c5-python` off cf865632c, PR #103.

- **What it proves:**
  - **The run side imports no planner, by the build:** `//python:run` (`_runs.py`, `_reads.py`, the type facts) has no
    planner and no package `__init__` in its deps. `//python:run_closure_test` depends on it alone and imports every run
    module, so one that imports the planner fails to load. It reads the package's sources from a copy outside its
    import path (`:run_closure_sources`), and each library's modules by the BUILD's own lists (`_SEAM_SRCS`,
    `_RUN_SRCS`, `_COMPILER_SRCS`, handed in by name).
  - **And by the sources, both ways, every import read (a function's own too):** run modules import run and seam
    modules alone, never the package itself (its `__init__` imports the compiler); seam modules seam modules alone;
    every module of `:compiler` imports no run module and no door -- neither the package itself (`import legend_lite`,
    its `__init__` alone excepted, the facade) -- the facade and the timeseries builder taking only the door names
    `PLANNER_DOORS` pins for each, and takes no sending name from `_planned`; a module outside the run side takes the
    one send, a run's opener or a sending helper from no module, by name, alias, attribute (`x.name`, or
    `legend_lite.x.name` through the package) or star; a star import is one `STAR_IMPORTS` lists; a remote plane's send
    (`arrow_chunks`) and a sending helper are called by run modules alone. **These static rules catch drift, not a
    determined adversary** (C5-P's final round, 2026-11-15: no further form-hunting): the run-time checks -- the one
    send's frame, the loader's planning check, the warehouse's request check, the transaction acts -- are the
    backstop. What the rule cannot read is refused: importlib under any
    name but the `importlib.util.find_spec` chain, any reference to `__import__` or `import_module`.
  - **A run is opened on the run side alone, spelled one way:** `runs`, `in_run` and `exempt` are imported from
    `_runframe` by run modules alone, by their own names, and used only as `@runs(...)` on a function or `with
    in_run(...)` -- so no door opens a run in which it could plan (`runs(...)(f)`, `ExitStack().enter_context(...)`
    refused).
  - **Every send of the run side is framed, read:** each call of the one send, a sending method (a read's `execute`, a
    plane's `arrow_chunks`, a stream's `import_stream`, a transaction's bounds, the warehouse's HTTP) or a sending helper
    (`_stream`, `_reach`, `arrow_chunks`, named) is in an `@runs` function or a `with in_run(...)` block, or in a helper.
  - **A frame wraps every send, at run time:** `_planned.send` refuses a plan's statement outside a run (`Unframed`), and
    so does the warehouse's send (`Warehouse.arrow_chunks`, before anything is submitted, however it is reached).
    Each of the 12 senders plans first in its door, then sends in a framed run function. The warehouse's two sends in
    the engine are framed too (`_reads.read_plane`, `run_on_plane`).
  - **The witness covers what the build cannot:** a planner entry reached through a plane handed into a run is refused
    by name, on the caller's thread and through the compiler's pool. The warehouse binding's library calls are services
    and see the frame across the pool. `EXEMPTIONS` stays empty.
  - **No change to a name, an answer or an error text:** every moved name is re-exported where it was (`except
    projects.LoadRefused` still catches). A moved class keeps its true module, so the module path a traceback prints for
    it changes (`legend_lite._reads.UntypedColumn`, `legend_lite._runs.LoadRefused`); no answer, error text or wire
    payload prints one (read 2026-11-15). The read's PIN is now planned once per Frames (the session setup already
    was), so a planner failure planning it surfaces at `Frames()`, not at a read; a test pins that a read's setup and
    pin are the same statements after a register and a change of the connection's settings.
- **The libraries:** `:seam` (`_planned`, `_runframe`, `_plans`, `_json`: the records both sides depend on); `:loader`
  (`_loader.py`: the native library's one isolate, deps `:seam`); `:run` (`_runs`, `_reads`, `_services` -- the service
  key -- `warehouse`, the type facts; deps `:seam`, `:loader`); `:compiler` (the planner, with `_library` -- the planning
  key; deps `:seam`, `:loader`); `:host` (`_host.py`, `projects.py`: doors); `:headless`, `:legend_lite`, `:notebook`
  (doors).
- **Red on revert, each measured under Bazel:**

  | Reverted | Red |
  |---|---|
  | the send's frame check | `//python:planned_test`, `//python:run_closure_test` |
  | a function-level `from . import compiler` in `_runs.py` | `run_closure_test` (the static rule) |
  | a top-level import of compiler in `_runs.py` | `run_closure_test` (fails to load, and the static rule) |
  | the warehouse count sent from `engine.py` again | `run_closure_test` (`PLANE_SENDS`) |
  | `@runs` off `_reads.read_plane` | `planned_test` (both plane tests) |
  | `@runs` off `_reads.count_of` | `run_closure_test` (every send framed, read) |
  | the warehouse send's own frame check | `planned_test` (`test_the_warehouse_is_sent_a_plans_statement_only_inside_a_run`) |
  | each rule of the closure test (the package import, the BUILD's planner set, the framed sends, importlib's name, `__import__`, the openers' import, their spelling) | `run_closure_test`'s planted cases, each |

- **What ran, green under Bazel in the worker's session at dd04bf7f1 (the final audit round's code; the docs after it), and again at the final round's commit, the same counts:**
  run_closure 4, planned 56, planned_guard 7, frames 41, headless 73, notebook 31, engine 345 (test_warehouse in it),
  model 19 (1 skipped), bindings 29, ts_builder 7, markets 3, host_sql 3.
  `//gates:local` was not run there: it did not fit the session's disk allowance (453 targets failed to build, "No space
  left on device"), and deleting the repository cache's archives to make room was refused by a safety check; PR #103's
  CI runs the gate. jupyterlab_test and marimo_test not attempted there.
- **The last round (the user's go of 2026-11-15, A1-A6), closing what the audit had held out:**
  - **A1, the native library by two keys:** `_loader.py` (`//python:loader`) loads the one library and its one isolate,
    and calls by name for its two keys alone (one package, so the closure test holds that, not Bazel's visibility). The
    PLANNING key (`_library.py`, `:compiler`) carries every entry but the warehouse's wire, as before; the SERVICE key
    (`_services.py`, `:run`) carries `lite_warehouse_call` and `lite_warehouse_read` alone. `warehouse.py` is a run
    module over the service key; the `:compiler` carve-out is gone. The run side's closure reaches the planning key
    never, and the loader through the service key alone.
  - **A2:** every call of the warehouse's SQL API (`warehouse._exchange`: a sign-in, a listing, a poll, a close) is a
    run; its HTTP is a send the closure test holds framed.
  - **A3:** a transaction's bounds (`Database.begin/commit/rollback`) refuse outside a run; a read's end is a run
    (`_reads.end_read`).
  - **A4, DuckDB's own threads -- a hole, closed:** DuckDB pulls a stream's batches on a thread of its own (measured
    2026-11-15: duckdb 1.5.5 and pyarrow 23.0.1, every pull of a `RecordBatchReader` made from a Python generator on one
    foreign thread, `Dummy-1`, at 10 rows to 12M and 1 to 16 threads), where the run's frame was not set: a plane's
    later chunks were fetched in no run. `_runs._stream` runs each pull in the run's context.
  - **A5:** a run function takes and answers no planner (the wall's L2, restored), quoted annotations included.
  - **A6, the hole check -- a fixed list of routes, each answered:**

    | Route | Answer |
    |---|---|
    | a planner entry called from run code | closed: the build (`run_closure_test`'s load with `:run` alone), the import rule, the witness (`_runframe.planning`, in the loader itself since the final audit's M1) |
    | the planner reached through the warehouse object | closed by A1: the service key refuses every name but the wire (`test_the_two_keys_carry_their_own_names_alone`) |
    | a planner handed in as a value at run time | closed by the witness alone, shown firing: `test_a_planner_entry_reached_through_a_plane_inside_its_run_is_refused_by_name` |
    | the compiler's worker pool | closed: the pool's `submit` copies the caller's context for every caller (C4's M4, widened by the final audit's S4), `test_the_pool_carries_the_callers_run_for_every_caller` |
    | DuckDB's own threads | a hole, fixed (A4), `test_a_streams_every_pull_is_in_its_run_on_duckdbs_own_thread` |
    | renamed or late imports | closed against drift, not a determined adversary: the closure test reads every import, a function's own and renamed ones, re-exports and stars; refuses importlib but `find_spec` (its answer used only as `is None`), `__import__`, `import_module`, the package itself; and in a run or seam module `sys.modules` under any name, `pkgutil.resolve_name`, `exec`, `eval` |
    | an exemption | closed: `EXEMPTIONS` empty, `test_no_crossing_is_known_and_none_is_exempt` |
    | a finalizer firing in a run | closed: a held model let go is a service (`lite_release_model` in `_NOT_PLANNING`, pinned by `PlannerSurfaceTest`); a gone session's frames queued and dropped outside any run (C4's D2 tests) |
    | the hosted DataCube calling the planner during a bridged send | closed: the bridged runs' bodies call no V8 (`_reads.run_bridged_query`/`statement`); the planner answers on DataCube's calls outside them |

- **The final audit of #103 (two read-only reviewers, 2026-11-15; no runtime bug in the moved or new code, two guard
  holes), each fixed, red on revert:**
  - **M1:** the loader checks `planning()` itself, for every name but `NOT_PLANNING` (`_library`'s `_NOT_PLANNING` held
    equal to it at load), so a module reaching the loader past the keys is refused all the same; the closure test
    refuses the loader's names (`loaded`, `Loaded`, `_loader`) taken or read off a module outside the loader and its keys.
  - **M2:** the run side's names (the send, the openers, the sending helpers) taken by no module outside it, by any
    form; star imports default-deny (`STAR_IMPORTS`); a planner module imports no door. `execute_redacted` (re-exported
    as `frames.execute_redacted`) is a run of its own.
  - **S1:** the signature rule reads type aliases, a Protocol's `__call__`, renamed imports; an annotation it cannot
    parse is refused. **S2:** the late-import forms above. **S3:** `Database.import_stream` refuses outside a run, and so
    does a request to the warehouse outside one -- a statement's chunk fetched in no run is refused (`_urlopen`, where
    every request goes out, since the final round's item 4); the SQL API's calls are runs of their own (`_exchange`).
    **S4:** the pool's `submit` carries the caller's context.
  - **The final round (four forms, 2026-11-15; the last static-form round):** a planner module importing the package
    itself; a door reading a run module's names through `legend_lite.x.name`; the facade's and the timeseries builder's
    door imports pinned to their names; the warehouse's HTTP checked where every request goes out (`_urlopen`), and
    `.open(` / `urlopen` read as sends in run modules. Each red on revert.
- **Held out (start-here §6.1's C5 list, the final audit's):** `_stream`'s one copied context re-entered at each pull
  (two DuckDB threads pulling at once would raise "cannot enter context"; measured on one); `_reads.end_read`'s
  `suppress(duckdb.Error)`, moved unchanged; `_stream`'s begin before its `try` (pre-existing); the closure test's
  static half gated by `target_compatible_with`. A6 found one hole (A4), fixed.
