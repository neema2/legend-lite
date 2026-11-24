"""THE DATAFRAME API ON A FRAME'S TABLE: a registered frame is a dataframe. ``Table`` (frames.py) hands a
name it does not define -- ``filter``, ``select``, ``order_by``, a column -- to this module, which answers with Ibis's:
the expression a query is built as. Running one (``.execute()``) hands it to the compiler as its SQL island
(``_dataframe_sql.py``: Ibis writes the expression as Postgres SQL, which the compiler reads and plans as it plans
Pure) and makes the two calls ``Table.execute`` makes, so the one compiler plans it and Python's one executor runs the
plan (``Frames.run``). No Ibis backend is used, and no SQL of Ibis's reaches a database.

    trades = frames.register("trades", df)
    trades.filter(trades.qty > 5).order_by("id").select("id", "desk").execute()  # pyarrow.Table

- A TABLE'S OWN NAMES ARE AS THEY WERE (``name``, ``columns``, ``execute(query)``, ``plan``, ...): only a name it does
  not define comes here, and a column named as one of them is read ``table["name"]``, as Ibis reads a column named as
  one of its own methods.
- ITS COLUMNS AS THEY WERE LAST READ: the Ibis table is made at each ask from ``Table.columns``, which a frame read at
  each query refreshes when a query runs. A name or an operation Ibis refuses over them is asked once more of the
  frame read again (``_asked``), so a column the frame has gained is a dataframe's without a query between; what
  refuses nothing (``schema()``, ``dir``, ``in``) answers of the columns as last read. An expression is over the
  columns of its day: one made before the frame's columns changed does not combine with one made after.
- AN EXPRESSION RUNS THROUGH THE TABLE IT WAS BUILT FROM: over the frame's rows as they are when it runs. It is refused,
  as that Table is, once the Table's name is registered again or unregistered -- an expression that names such a Table
  anywhere is -- and refused by name once the frame's columns are no longer the ones it was built over (``_changed``).
- THE ANSWER IS ``Table.execute``'s: an Arrow table typed by its plan (``_reads.typed_by_plan``), untouched. Ibis's own
  types build the expression and convert nothing, so an expression's ``schema()`` is Ibis's reading of its types and
  the answer's are the plan's (a decimal times a float is a float to the plan). ``to_pandas()``, which Ibis writes as
  ``execute()``, answers so too.
- WHAT IBIS ASKS OF A BACKEND AND THIS DOES NOT DO IS REFUSED BY NAME (``_REFUSED``), as an operation the compiler does
  not read is. An expression over the tables of two ``Frames`` is Ibis's own to refuse, as one of two backends.

Imported when a dataframe operation is first asked for, never with frames.py: Ibis is the datacube extra's
(``_extra.py``)."""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import Any

import ibis
import ibis.common.exceptions as ibis_exceptions
import ibis.expr.datatypes as dt
import ibis.expr.operations as ops
import ibis.expr.types as ir
import pyarrow as pa

from . import _dataframe_sql, _types, compiler, frames

# A column's type as Ibis names it, by the reader of _types that knows it: the compiler's type decides (a frame's int32
# column is an Integer, and answers as one). Every column of a frame may be absent, which is Ibis's own default.
_IBIS_TYPES: tuple[tuple[Callable[[str], bool], dt.DataType], ...] = (
    (_types.is_integer, dt.Int64()),
    (_types.is_float, dt.Float64()),
    # of no stated precision or scale: the compiler reports a Decimal's kind alone (``_ibis_type`` reads the frame's)
    (_types.is_decimal, dt.Decimal()),
    (_types.is_boolean, dt.Boolean()),
    (_types.is_string, dt.String()),
    (_types.is_strict_date, dt.Date()),
    (_types.is_date_time, dt.Timestamp()),
    (_types.is_variant, dt.JSON()),
)

# WHAT IBIS'S EXPRESSIONS ASK OF A BACKEND BESIDE compile, execute AND to_pyarrow (ibis 12.0.0, expr/types: every
# ``_find_backend()`` there), by the name Ibis asks for and what is refused of it: a file written or another library's
# frame made of the answer, a query given as SQL text, and a table kept in the database -- none this API's to do.
_ARROW = "execute() and to_pyarrow() answer an Arrow table"
_NO_SQL = "sql: a query written as SQL is the compiler's own to read, given to Table.execute as '#SQL{...}#'"
_REFUSED = {
    "to_csv": f"to_csv: {_ARROW}",
    "to_delta": f"to_delta: {_ARROW}",
    "to_json": f"to_json: {_ARROW}",
    "to_pandas_batches": f"to_pandas_batches: {_ARROW}",
    "to_parquet": f"to_parquet: {_ARROW}",
    "to_parquet_dir": f"to_parquet_dir: {_ARROW}",
    "to_polars": f"to_polars: {_ARROW}",
    "to_pyarrow_batches": f"to_pyarrow_batches: {_ARROW}",
    "to_torch": f"to_torch: {_ARROW}",
    "to_xlsx": f"to_xlsx: {_ARROW}",
    # Table.sql()
    "_get_sql_string_view_schema": _NO_SQL,
    "_transpile_sql": _NO_SQL,
    # Table.cache()
    "_cached_table": "cache: a frame is registered, and read at each query or once, by Frames.register",
}


def _ibis_type(table: frames.Table, column: Any) -> dt.DataType:
    for reads, ibis_type in _IBIS_TYPES:
        if reads(column.type):
            # a Decimal's precision and scale are the frame's own, as its model declared the column from them: Ibis
            # writes them into a cast (``px.round(1)`` is a cast to the precision with one decimal place)
            schema = table._schema
            if ibis_type.is_decimal() and schema is not None and column.name in schema.names:
                held = schema.field(column.name).type
                if pa.types.is_decimal(held):
                    return dt.Decimal(held.precision, held.scale)
            return ibis_type
    raise _dataframe_sql.unsupported(
        f"the column '{column.name}' of the frame '{table.name}', whose type is {column.type}"
    )


class Dataframe:
    """Where a Table's dataframe expressions run: the ``source`` of its Ibis table, which is where Ibis sends an
    expression's ``compile``, ``execute`` and ``to_pyarrow``."""

    # how Ibis names where an expression runs
    name = "legend_lite"

    def __init__(self, table: frames.Table) -> None:
        self.table = table

    # One Frames' tables are of one source, as Ibis asks (an expression over two of them is not "of two backends"): it
    # comes here whole, and is run or refused by name here. So a table registered again under its name, its columns
    # the same, is to Ibis the table it replaced: ``_run`` reads each table of an expression as the object it is.
    def __eq__(self, other: object) -> bool:
        return isinstance(other, Dataframe) and other.table._frames is self.table._frames

    def __hash__(self) -> int:
        return id(self.table._frames)

    # how Ibis names it in its own words (``ibis.to_sql``: "... is not a SQL backend")
    def __repr__(self) -> str:
        return "legend-lite's dataframe API"

    def _written(self, expr: ir.Expr, limit: Any, params: Any) -> str:
        """The expression as the SQL the compiler reads."""

        def path(op: ops.DatabaseTable) -> str:
            # a frame's table as the island names it: the path of the Table's own ``source``
            if not isinstance(op.source, Dataframe):
                raise _dataframe_sql.unsupported(f"the table '{op.name}', which is no frame's")
            return ".".join(op.source.table.source["value"]["path"])

        return _dataframe_sql.written(expr, path, limit=limit, params=params)

    def compile(self, expr: ir.Expr, *, limit: Any = None, params: Any = None, pretty: bool = False) -> dict[str, Any]:
        """The expression as the query the compiler takes: the protocol tree of its SQL island, which
        ``Table.execute`` runs and ``compiler.print_tree`` writes as text. ``pretty`` is Ibis's word for the SQL's
        layout, which is always the readable one here."""
        return _dataframe_sql.island(self._written(expr, limit, params))

    def _run(self, expr: ir.Expr, limit: Any, params: Any, more: dict[str, Any]) -> pa.Table:
        if more:
            raise _dataframe_sql.unsupported(f"the option{'s' if len(more) > 1 else ''} {', '.join(sorted(more))}")
        text = self._written(expr, limit, params)
        built = _tables(expr.as_table().op())
        # a Table whose name was registered again refuses what names it, in its own words (its plan, below)
        table = next((op.source.table for op in built if op.source.table._closed), None)
        if table is None:
            # a name is one registration, by whichever Table names it (a copy of a Table is the Table)
            registered = {op.source.table.name: op.source.table for op in built}
            if not registered:
                raise _dataframe_sql.unsupported("an expression that reads no frame's table")
            if len(registered) != 1:
                raise _dataframe_sql.unsupported(
                    f"an expression over the frames {', '.join(sorted(registered))} yet: one frame"
                )
            (table,) = registered.values()
        # as Table.execute, in its two calls: the table's own plan of the query -- which reads the frame as it is now,
        # and refuses a table registered again -- run by the frames' executor, the frames held still between them
        with table._frames._lock:
            try:
                plan = table.plan(_dataframe_sql.island(text))
            except compiler.LegendError as refused:
                _changed(built)
                raise _dataframe_sql.as_written(refused, text) from None
            _changed(built)
            return table._frames.run(plan)

    def execute(self, expr: ir.Expr, *, limit: Any = "default", params: Any = None, **more: Any) -> pa.Table:
        """The expression's rows, as ``Table.execute`` answers: an Arrow table typed by its plan -- a column's or a
        single value's too, as a table of the one column."""
        return self._run(expr, limit, params, more)

    def to_pyarrow(self, expr: ir.Expr, *, params: Any = None, limit: Any = None, **more: Any) -> Any:
        """As Ibis's ``to_pyarrow`` answers: a table's rows as an Arrow table, a column's as its Arrow array, and a
        single value as its Arrow scalar."""
        rows = self._run(expr, limit, params, more)
        if isinstance(expr, ir.Scalar):
            return rows.column(0)[0]
        return rows.column(0) if isinstance(expr, ir.Column) else rows


def _refuser(name: str, what: str) -> Callable[..., Any]:
    def refuse(self: Dataframe, *args: Any, **more: Any) -> Any:
        raise _dataframe_sql.unsupported(what)

    refuse.__name__ = name
    return refuse


for _name, _what in _REFUSED.items():
    setattr(Dataframe, _name, _refuser(_name, _what))


def table_of(table: frames.Table) -> ir.Table:
    """``table`` as Ibis's table: its name, its columns as the compiler types them now, and where it runs."""
    schema = ibis.schema({column.name: _ibis_type(table, column) for column in table.columns})
    return ops.DatabaseTable(table.name, schema, Dataframe(table)).to_expr()


def _tables(asked: ops.Node) -> list[ops.DatabaseTable]:
    """Each frame's table in what was asked, as the object it is: Ibis holds two tables of one name, columns and
    source to be one table, which a Table and the one registered over it are."""
    seen: set[int] = set()
    found: list[ops.DatabaseTable] = []
    held: list[Any] = [asked]
    while held:
        node = held.pop()
        if id(node) not in seen:
            seen.add(id(node))
            if isinstance(node, ops.DatabaseTable) and isinstance(node.source, Dataframe):
                found.append(node)
            held.extend(node.__children__)
    return found


def _changed(built: list[ops.DatabaseTable]) -> None:
    """Refused, by name, when a frame's columns are no longer the ones the expression was built over: their names,
    their order and their types. A frame read at each query may change them, and the expression's meaning was fixed by
    them: Ibis writes "these columns" as every column where they were every column, a union pairs columns by their
    places, and a sort of numbers would sort text -- each another answer without a word. A type is the dataframe's
    (``_types.py``): a column of another width alone is the same expression, which runs as one built again would.
    Asked once the query's own plan has read the frame."""
    for op in built:
        table = op.source.table
        was, now = op.schema, table_of(table).schema()
        if was != now:
            names = {name for name in (*was, *now) if was.get(name) != now.get(name)}
            raise _dataframe_sql.unsupported(
                f"an expression built before the frame '{table.name}' changed its columns "
                f"({', '.join(sorted(names)) or 'their order'}): build it again"
            )


def _own(held: Any) -> Any:
    """An argument as Ibis takes it: a frame's Table as its Ibis table (a list's or a tuple's, each)."""
    if isinstance(held, frames.Table):
        return table_of(held)
    if isinstance(held, list):
        return [_own(each) for each in held]
    if isinstance(held, tuple):
        return tuple(_own(each) for each in held)
    return held


def _asked(table: frames.Table, ask: Callable[[ir.Table], Any]) -> Any:
    """What ``ask`` answers of ``table``'s Ibis table. What Ibis refuses as no name or no column of it may be a column
    the frame has gained since it was last read: the frame is read as it is now and, its columns changed, asked once
    more. (A frame read at each query alone, and only at a refusal: a name that is nothing costs such a frame one
    read.)"""
    try:
        return ask(table_of(table))
    except (AttributeError, ibis_exceptions.IbisTypeError) as refused:
        try:
            changed = table._reread()
        except Exception as unread:
            # the frame's own function failed, as it may with anything: the frame cannot be read now, and the name is
            # none of its columns as last read, which is what was asked
            raise refused from unread
        if not changed:
            raise
    return ask(table_of(table))


def attribute(table: frames.Table, name: str) -> Any:
    """A name ``table`` does not define, asked of its Ibis table: a column, or a dataframe operation -- which takes
    another frame's Table where Ibis takes a table (``trades.join(desks, ...)``)."""
    found = _asked(table, lambda ibis_table: getattr(ibis_table, name))
    if not callable(found):
        return found

    @functools.wraps(found)
    def operation(*args: Any, **more: Any) -> Any:
        # of the table as it is when the operation is called: its arguments, read since the operation was asked for,
        # may have read the frame again (`table.filter(table.gained > 1)`), and a column they name may be one the frame
        # has gained (`table.select("gained")`)
        def call(ibis_table: ir.Table) -> Any:
            now = getattr(ibis_table, name)
            return now(*(_own(a) for a in args), **{key: _own(held) for key, held in more.items()})

        return _asked(table, call)

    return operation


def item(table: frames.Table, key: Any) -> Any:
    """``table[key]``, as Ibis reads it: a column by its name."""
    return _asked(table, lambda ibis_table: ibis_table[_own(key)])


def holds(table: frames.Table, name: Any) -> bool:
    """``name in table``, as Ibis reads it: whether it is one of the columns, as they were last read."""
    return name in table_of(table)


def names(table: frames.Table) -> list[str]:
    """The names ``table`` answers as a dataframe: Ibis's operations and its columns."""
    return dir(table_of(table))
