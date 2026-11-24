# legend_lite

The Legend compiler in Python: legend-lite's compiler as a native library (`//native:compiler`),
with bindings on Python's standard library alone (ctypes, json, decimal).

```python
import legend_lite as ll

tree = ll.parse("|#>{trades::DB.TRADES}#->groupBy(~[desk], ~[q: x|$x.qty : y|$y->sum()])")
ll.relation_type(model_text, tree)  # the compiler's columns and types
ll.plan(model_text, tree, "trades::RT").sql  # the compiler's SQL
ll.print_tree(tree)  # back to Pure text
```

It works on **protocol trees** (upstream's V1 lambda JSON as Python dicts), the way DataCube builds
its queries; Pure text is one way to make one. Numbers stay exact: decimals as `Decimal`, integers
as `int`. A refusal is a `LegendError` (`.kind`, `.message`), its kind by one rule for every call: legend-engine's
`errorType` when the text is refused (`PARSER` when it does not parse, `COMPILATION` when it does not compile), else
the status legend-lite's server answers (`'500'`), the message then led by the failure's class.

The installed package carries the library in `legend_lite/_native/`, where the bindings look; `LEGEND_LITE_LIBRARY`
points them elsewhere (a build of this repository: `bazel build //native:compiler` makes
`bazel-bin/native/libcompiler.dylib` or `.so`).

One isolate per process. Each thread attaches itself on first use and stays attached (a few
kilobytes once it has exited), so call from a thread pool rather than a thread per request. Not
across `os.fork`: start child processes with multiprocessing's `spawn` method.

## Dataframes as Legend tables

```python
frames = ll.Frames()  # one duckdb-python database
trades = frames.register("trades", df)  # a pandas or polars frame, an Arrow table, ...
trades.execute("->filter(x|$x.desk == 'FX')->groupBy(~[desk], ~[q: x|$x.qty : y|$y->sum()])")  # pyarrow.Table
trades.model, trades.runtime, trades.accessor  # the model the compiler plans it against
```

A frame is anything Arrow reads, or a function returning one. It is handed to duckdb-python as Arrow,
and becomes an ordinary DuckDB table or view named as registered. The compiler reads its catalog and
writes its model with the same writer DataCube uses for a table (`table_model`), so a frame and a
DataCube table are planned alike.

Every query reads the frame as it is then, including changes made in place; if its columns changed,
its model is written again. Re-reading is a conversion to Arrow at each query: a few milliseconds per
million rows of a pandas or polars frame (pandas text kept as Python objects, `dtype=object`, costs
about ten times more), nothing for an Arrow table. A stream (`pyarrow.RecordBatchReader`) can be read
only once, so it is read into a table of its own when it is registered. To keep a grid's rows as they
are at a moment, Snap the grid: its query's result is copied, and the grid reads the copy.

A frame's name is a plain identifier, one name whatever its case (as in DuckDB). Registering it again
replaces its table, and the old handle stops working; `unregister(name)` and `close()` take tables
out. Frames never replaces a table it did not make, and it sets the connection's session as the
planner's SQL expects (UTC), on a connection it opens or one it is given. A pandas frame's index is
not a column (`reset_index()` keeps it as one).

### The dataframe API

A registered table is a dataframe too: a query can be built from operations instead of written as text.

```python
big = trades.filter(trades.qty > 5).order_by(trades.qty.desc()).select("id", "desk").limit(10)
big.execute()  # the same pyarrow.Table, typed by the plan, that trades.execute(text) answers

by_desk = trades.group_by("desk").aggregate(total=trades.qty.sum(), rows=trades.count())
by_desk.execute()

print(ll.compiler.print_tree(big.compile()))  # the query the compiler is given
```

The operations and their names are [Ibis](https://ibis-project.org/reference/expression-tables)'s (installed by
the `datacube` extra), so its reference describes them. legend-lite uses no Ibis backend: Ibis writes the
expression as Postgres SQL, and that SQL is given to legend-lite's compiler as a `#SQL{...}#` query, which it
reads and plans as it plans Pure. The SQL a database runs is still the planner's, and the database computes
every value.

What works is what the compiler's `#SQL{...}#` reads: filters, computed columns, `group_by` and aggregates,
`order_by` and `limit`, window functions, and a table joined, stacked or compared with itself. What it does not
read yet is the compiler's refusal, by name and with the SQL it was given. Today that includes `strip`, a float
rounded to decimal places (`round(2)`), `%` of a float, a float as text, `re_search`, `truncate` of a date and
`sample`; the list the tests hold is `UNREAD` in `tests/test_dataframe.py`.

A few expressions are refused before any SQL is written, because they would be, or may be, answered wrongly
(`REFUSED` in the same file):

- a filter on a window function: name it as a column first (`mutate`), then filter on that column;
- three that wait on corrections in the compiler:
  - `identical_to`, and `intersect` or `difference` where a column of either table is computed (both lean on
    an equality in which two missing values are the same, which the compiler has only between stored columns);
  - `isin` over a list that mixes kinds of number (`[1, 2.0]`);
  - `-0.0` written in a query, which would be answered `0.0`.

- **An operation means what Postgres means by it**, on every database: that is the rule of the compiler's
  `#SQL{...}#`, which answers it. A comparison that reads a missing value is neither true nor false, so `filter`
  drops the row, and `~` of it drops the row too (`== None` is Ibis's `isnull()`). Sorting puts missing values
  last, ascending or descending, unless asked first (`trades.qty.desc(nulls_first=True)`). A float's tie rounds
  to the even number (`round()` of 10.5 is 10), and a date plus an interval is a moment.
- **One registered table per query, for now.** A table joined with itself runs; a join of two registered
  tables is refused by name. Another registered table is given to an operation as itself
  (`trades.join(desks, ...)`), or as `desks.as_table()` inside a longer chain.
- **The table's own names come first.** `trades.name`, `trades.columns`, `trades.model`, `trades.source`,
  `trades.execute(query)` and its other names are the table's, as before. A column named as one of them is
  read `trades["name"]`. Written `trades.name`, it is the table's own value: `trades.name == "x"` is Python's
  `False` before any query is built. Where a condition chooses rows (`filter`, a join's condition, an
  aggregate's `where=`) such a constant is refused. In a computed column, a sort or a group it cannot be told
  from a constant that was meant, and neither can a join's only condition that is `True` (Ibis's own way of
  writing a join with no condition), so read such a column in brackets. The whole table as a dataframe is
  `trades.to_pyarrow()`.
- **Answers are Arrow, typed by the plan.** `execute()` answers a `pyarrow.Table`, for a column or a single
  value too (one column; one row). `to_pyarrow()` answers as Ibis's does: a table, a column's array, a single
  value's scalar. An expression's `to_pandas()` answers the Arrow table too; pandas is Arrow's own conversion
  of it, `big.execute().to_pandas()`. An expression's `schema()` is Ibis's reading of its types, and a few
  answers differ from it (a decimal times a float, and the mean of a decimal, are floats). An operation for
  which Ibis runs a query of its own and expects pandas back does not work: `pivot_wider` needs its `names`.
- **Values written in a query** are Python's: a whole number, a float (a float to the database too, so
  `trades.id * 0.1` is float arithmetic, and the float written is the float the database is given), text,
  `True`, a `datetime.date`, a `datetime.datetime` without a time zone, a `Decimal`. A value given at the run
  is Ibis's parameter: `p = ibis.param("float64")`, then
  `trades.filter(trades.qty > p).execute(params={p: 5.0})`.
- **An expression runs through the table it starts from.** It reads the frame's rows as they are when it runs.
  Once a table's name is registered again, an expression that names the old table anywhere is refused as the
  old table is.
- **A frame read at each query** (`live`) is a dataframe of its columns as they were last read, which is at its
  last query. A column it has gained since is found when it is first asked for (`trades.new`,
  `trades.select("new")`); `trades.schema()` and `"new" in trades` show it after that. An expression reads the
  frame's rows as they are when it runs, over the columns the frame had when it was built: once a column is
  gained, lost, renamed, moved or of another type, the expression is refused by name and is built again. (A
  type here is the dataframe's: a column that goes from 64 bits to 8 is a whole number still, and the
  expression runs as one built again would.)

## DataCube on a dataframe

```python
import legend_lite as ll

cube = ll.show(df)  # DataCube in a browser tab (under the cell in a notebook); show() returns at once
df.loc[0, "qty"] = 5  # the cube's next query sees it (in a notebook, it re-queries after the cell)
cube.update(new_df)  # a new frame: the open cube shows it by itself
cube.close()
```

One engine per process. A tab reaches it over HTTP, through a web server started by the first tab and stopped when
the last tab's cube closes. In IPython and notebooks
each cube is told to query again after every cell; at a plain `>>>` prompt the next click shows a change in the
rows (or `cube.refresh()`), and a frame given new columns is noticed at its next query and the page opens the cube
again over them. A plain script that opened a cube in the browser waits at its end, saying so, until Ctrl-C (or an
IDE's Stop); one that opened none (`browser=False`, or no browser to open: a test, a CI job) ends, and says so. `show(df, browser=False)` opens nothing: the link is `cube.url`, which
`show` also prints (it carries the engine's token).

**Install it** (into PyCharm's environment, a virtualenv, anywhere; Python 3.12 and up, on macOS 14 and up, Linux, or
Windows on x86-64). One package, two things: the wheel alone is **the compiler**, on Python's standard library; its
`datacube` extra is **DataCube**, with everything DataCube needs -- duckdb and pyarrow for the frames, Ibis for their
dataframe API, and mini-racer's
V8, which runs DataCube's own code (its rules, a chart's among them, are asked of it, never copied into Python). Without
the extra, `show`, `Page`, `Frames` and the engine each say, in one sentence, to install it.
`bazel build //python:wheel`, then `pip install 'bazel-bin/python/legend_lite-0.1.0-<platform>.whl[datacube,pandas]'`
(`[polars]` for polars). On Linux DataCube needs glibc 2.27 (mini-racer's wheels), where the compiler alone needs 2.17.
Or take it from CI without building: each run's `legend-lite-wheel-<platform>` download (macOS, Linux, Linux ARM,
Windows), kept once the warehouse lane that tests it is green. The wheel carries the compiler's library and DataCube's
page; `//python:wheel_test` installs it into a fresh environment, offline, and runs `show()` and a query from it alone.

**In a notebook** (Jupyter, VS Code, Colab; `pip install '...whl[notebook,pandas]'`, DataCube's packages and anywidget):
the same `ll.show(df)` puts the cube under the cell, once, and returns its handle; `ll.DataCube(df)` is that cube as a
widget object, for an ipywidgets layout; `cube.height = 700` resizes it; `cube.close()` takes it out of the output. The
cube reaches Python over the notebook's own widget channel, not HTTP, so it works where the browser cannot reach the
kernel's machine (a remote JupyterHub). While a cell runs, the cube waits for it, as any notebook widget does.
`ll.show(df, inline=False)` opens a tab from a kernel instead (Spyder's console, qtconsole: they show no widgets).

**DataCube in code, headless** (the `datacube` extra's mini-racer V8): a page's grid
computed by DataCube's own code, in the same process, with no browser -- `grid.view()` is what the grid shows (its
groups, totals, pivot and what its row cap cut, as DataCube computes them), `grid.relation` its rows at their finest
level as Pure (the relation Create a Class makes a class of), and `grid.to_pandas()` every one of those rows, from the
frames' own database. DataCube plans through the compiler's library and queries Python's DuckDB; nothing runs as
WebAssembly. Safe inside a notebook's running loop: the engine runs on a thread of its own. A chart written in Python
(`grid.chart(...)`) is judged by DataCube's own rules the same way, before it is kept, and refused in DataCube's words.

**In a marimo notebook** (`pip install '...whl[notebook,pandas]' marimo`): `ll.show(df)` is the cube for the cell to
show, marimo's way -- as the cell's last expression (`ll.show(df)`, or `cube = ll.show(df)` then `cube`). When the cell
that makes `df` runs again, the cube's cell runs again and shows the new frame, the old cube closed with its run; an
in-place change (`df.loc[...] = ...`) shows at the cube's next query or `cube.refresh()`.

To try it with nothing installed: `bazel run //python:repl` -- the repository's Python and pinned packages, the
compiler's library and DataCube's site, with `ll`, `pd` and a sample `trades` DataFrame ready.

## An engine for DataCube

```python
from legend_lite.engine import Engine, WebServer

engine = Engine(frames)  # legend-engine's pure/v1 API over the frames: engine.answer(method, path, query, body)
server = WebServer(engine)  # over HTTP at server.url, from a background thread
server.authorization  # "Bearer <token>": every call for the engine's data carries it
server.close()
```

The engine has no transport: a tab reaches it over HTTP (`WebServer`), a notebook's cube over its widget's channel
(`legend_lite.notebook`); both send it the same calls. It answers the calls DataCube's remote client makes, as legend-engine answers them: parse, print and a
query's types by legend-lite's own server code (`PureV1Api`, through the native library), and execute in
upstream's Arrow format (`?serializationFormat=ARROW_IPC`: one zstd frame around an Arrow IPC stream, its schema
carrying the builder, the SQL that ran and the columns) with the rows DuckDB computes over the frames, each
read as it is then. Only queries over the models the frames' tables were written with are run, and only SQL
the compiler wrote. The web server listens on 127.0.0.1 alone and answers only requests that carry its token and name
this machine as their Host; it sends no cross-origin header. Design: `docs/DATACUBE_PYTHON_SHOW_DESIGN_2026_10_08.md`.

`Engine(frames, site=...)` also answers a site's files (DataCube's built pages, `//datacube:dist`), and
`cube.json?table=<name>` (over HTTP, with the token): a frame's model, runtime and source as they are now, which
DataCube's `engine.html` opens a page's grid over (`<url>/engine.html?page=<key>#token=<token>`: `ll.show(df)` shows a
page of one grid over the frame, kept as every Python page is).

Frames and the engine are DataCube's (the `datacube` extra); the compiler itself needs none of its packages, and
`import legend_lite` loads them only when `Frames` or `Engine` is first used.

Tests: `//python:bindings_test` (the compiler, on Python's standard library alone), `//python:frames_test`
(the frames, against pandas), `//python:engine_test` (the engine over HTTP, and `show()`) and
`//python:notebook_test` (a notebook's cube: its calls, its version, `show()` in a kernel and in marimo), on the
repository's own Python (3.12); `//datacube:python_engine_test`, DataCube itself against the engine in the pinned
Chromium, in a tab and as notebook cubes; and `//datacube:jupyterlab_test` and `//datacube:marimo_test`, the wheel and
a real JupyterLab or marimo installed into a fresh environment as a developer installs them, a notebook run in the
pinned Chromium.

## Working on the package

The package is formatted and linted by [Ruff](https://docs.astral.sh/ruff/) (its default rules) and type-checked by
[ty](https://docs.astral.sh/ty/), all through Bazel, on Linux and macOS; their settings are the repository's
`pyproject.toml`, and the gate holds all three (`//tools/format:format_test`, `//python:ruff_test`, `//python:ty_test`).

```sh
bazel run //tools/format                      # format, in place
bazel build --config=lint //python/...        # Ruff's findings, each with its fix where it has one
bazel build --config=typecheck //python/...   # ty's findings
bazel test //tools/format:format_test //python:ruff_test //python:ty_test
```

The packages the repository's Python uses are `pyproject.toml`'s `dependencies`, each pinned; `uv.lock` holds every one
they bring, with hashes, and Bazel's pip hub reads it. After changing a dependency: `bazel run //:uv_lock.update`
(Bazel's own uv; the network). `uv sync` makes an editor the same environment from the same lock.
