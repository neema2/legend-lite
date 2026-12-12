"""A DATAFRAME EXPRESSION AS THE SQL THE COMPILER READS. A dataframe operation on a
frame's Table is an Ibis expression (``_dataframe.py``). This module has Ibis write that expression as Postgres SQL and
hands it to the compiler as its SQL island (``#SQL{...}#``: core's ``protocol/sql``, docs/
LEGEND_SQL_STUDY_2026_10_11.md), which is a query ``Table.execute`` already takes. The compiler reads the island as
Postgres means it and plans it as it plans Pure, so the one compiler still plans every query, the SQL a database runs
is still the planner's alone, and the database computes every value.

- NOTHING HERE TRANSLATES AN OPERATION. Ibis's own Postgres compiler writes the SQL, and the island reads it. An
  operation Ibis writes no Postgres for, and SQL the island does not read, are each REFUSED BY NAME (AGENTS.md
  invariant 4: no fallbacks, no guessing): the first here, the second by the compiler, in its own words and with the
  SQL it read (``as_written``). There is no second road: what the island refuses stays refused until the island reads
  it.
- A DATAFRAME OPERATION MEANS WHAT THE ISLAND ANSWERS FOR THE SQL IBIS WRITES FOR IT, and the island's rule is
  Postgres's ("Postgres is the spec"). A missing value is SQL's NULL, in SQL's three-valued logic, as the island
  writes it out.
- THE WRITER'S OWN RULES MAKE THE SQL SAY WHAT THE EXPRESSION SAYS (``_Writer``, ``_parenthesized``), where Ibis
  12.0.0's text, with the sqlglot it allows, does not, or the island reads another spelling of it:
    * a frame's table is the island's source function, ``tb('pkg::Database.table')``;
    * ``notnull()``: Ibis writes ``x IS (NOT NULL)``, which is not SQL;
    * ``date()`` of a moment: Ibis writes ``DATE(x)``, Postgres's other name for the cast the island reads;
    * a substring from a constant position: Ibis writes a ``CASE`` over the constant, which is one position;
    * a JSON column is answered as it is: Ibis's Postgres backend casts each to text for its driver's sake;
    * a float is written as a float: Ibis writes ``0.1``, which Postgres reads as a NUMERIC, so ``id * 0.1`` was a
      decimal (a quantile's fraction stays the constant the island reads);
    * a condition that is an operand of a comparison, ``IN``, ``BETWEEN`` or ``IS`` is in parentheses: Ibis writes
      ``a OR b IN (c)`` for ``(a | b).isin([c])``, which SQL reads ``a OR (b IN (c))``;
    * one or the other and not both (``^``) is ``<>``: Postgres has no word for it, and the text written in its
      place holds each side twice, without the parentheses a side that is a condition needs;
    * an offset over an offset reads the query below: Ibis writes the second in the first's place.
- WHAT WOULD BE, OR MAY BE, ANSWERED WRONGLY, OR AS SQL NOTHING READS, IS REFUSED HERE, BEFORE ANY SQL IS WRITTEN
  (``_refuse``). Each says why where it is refused. Three are the compiler's to correct (its issues 136, 137 and
  138), refused until they are corrected there, never written around here: its equality of two missing values, where
  the island leans on it (``identical_to``, and the rows two tables share where a column of either is computed); a
  value sought among numbers of more than one kind; and a zero written with a minus, which is answered without it
  (among 138's related shapes). Every other float written that is a number is the float answered, bit for bit; a
  decimal the database makes a float of (a Decimal compared with a float column, a decimal column cast to one) is
  the database's own arithmetic, a neighbour as often.
"""

from __future__ import annotations

import math
import numbers
from collections.abc import Callable, Iterator, Mapping
from typing import Any

import ibis.common.exceptions as ibis_exceptions
import ibis.expr.datatypes as dt
import ibis.expr.operations as ops
import ibis.expr.types as ir
import sqlglot as sg
import sqlglot.expressions as sge
from ibis.backends.sql.compilers.base import SQLGlotCompiler
from ibis.backends.sql.compilers.postgres import PostgresCompiler

from . import compiler

Tree = dict[str, Any]

# the island's source function: a table of a ``###Relational`` database, by its path
_SOURCE = "tb"


def unsupported(what: str) -> compiler.LegendError:
    """The refusal of something the dataframe API does not do, by name: the product's ``unsupported`` kind."""
    return compiler.LegendError(f"the dataframe API does not support {what}", compiler.error_kind("UNSUPPORTED"))


class _Writer(PostgresCompiler):
    """Ibis's Postgres compiler, writing a frame's table as the island names one. Its other rules here make the SQL say
    what the expression says (the module's note)."""

    def __init__(self, path: Callable[[ops.DatabaseTable], str]) -> None:
        super().__init__()
        self._path = path

    def to_sqlglot(self, expr: ir.Expr, *, limit: Any = None, params: Any = None) -> Any:
        # Ibis's Postgres backend asks for each JSON column cast to text, which is how its driver reads one, and no
        # part of what was asked: the island answers a JSON value as its text already (a Variant), and reads no such
        # cast. So the expression is written as it stands, by the rule Ibis's compilers share
        return SQLGlotCompiler.to_sqlglot(self, expr, limit=limit, params=params)

    def visit_DatabaseTable(self, op: ops.DatabaseTable, **_: Any) -> sge.Table:
        return sge.Table(this=sge.Anonymous(this=_SOURCE, expressions=[sge.Literal.string(self._path(op))]))

    def visit_UnboundTable(self, op: ops.UnboundTable, **_: Any) -> sge.Table:
        raise unsupported(f"the table '{op.name}', which is no frame's")

    def visit_NotNull(self, op: ops.NotNull, *, arg: sge.Expression) -> sge.Expression:
        # sqlglot writes it ``NOT x IS NULL``; where it is an operand, ``_parenthesized`` puts it in parentheses
        return sge.Not(this=arg.is_(sge.Null()))

    def visit_Xor(self, op: ops.Xor, *, left: sge.Expression, right: sge.Expression) -> sge.Expression:
        # of two conditions ``<>`` is true where one is and the other is not, and missing where either is: what the
        # text sqlglot writes for Postgres says, ``(a AND (NOT b)) OR ((NOT a) AND b)``, with each side pasted in bare
        # (``NOT b OR c`` for a side ``b OR c``). Its sides are put in parentheses by ``_parenthesized``
        return sge.NEQ(this=left, expression=right)

    def visit_Date(self, op: ops.Date, *, arg: sge.Expression) -> sge.Expression:
        return self.cast(arg, dt.date)

    def visit_NonNullLiteral(self, op: ops.Literal, *, value: Any, dtype: dt.DataType) -> Any:
        if dtype.is_floating() and math.isfinite(value):
            # a number written with a point is a NUMERIC to Postgres, and the expression's is a float: the island
            # reads the cast of a constant as the float nearest its digits, which is the float written
            return self.cast(sge.convert(value), dtype)
        return super().visit_NonNullLiteral(op, value=value, dtype=dtype)

    def visit_Substring(self, op: ops.Substring, *, arg: Any, start: Any, length: Any) -> Any:
        first, count = op.start, op.length
        constant = isinstance(first, ops.Literal) and isinstance(first.value, int) and first.value >= 0
        negative = isinstance(count, ops.Literal) and isinstance(count.value, int) and count.value < 0
        if constant and not negative:
            # Ibis counts a position from 0 and SQL from 1. (One below 0 counts from the end, and a length below 0 is
            # an error: both are Ibis's own rule's to write.)
            position = sge.convert(first.value + 1)
            return self.f.substring(arg, position) if length is None else self.f.substring(arg, position, length)
        return super().visit_Substring(op, arg=arg, start=start, length=length)

    def visit_Quantile(self, op: Any, *, arg: Any, quantile: Any, where: Any) -> Any:
        fraction = getattr(op, "quantile", None)
        if isinstance(fraction, ops.Literal) and isinstance(fraction.value, float):
            # the island reads a quantile's fraction as the constant it is written as, never as a cast of one, and
            # Postgres takes it as a float either way
            quantile = sge.convert(fraction.value)
        return super().visit_Quantile(op, arg=arg, quantile=quantile, where=where)

    visit_ApproxQuantile = visit_Quantile

    def visit_Limit(self, op: ops.Limit, *, parent: Any, n: Any, offset: Any) -> Any:
        below = parent.this if isinstance(parent, sge.Subquery) else None
        skips = not (isinstance(offset, int) and not offset)
        if skips and below is not None and not below.args.get("limit") and below.args.get("offset"):
            # Ibis writes a limit into the query below when that has no limit of its own, and so this offset in the
            # place of that query's own: rows skipped, then skipped again, were skipped once. This one reads the query
            # below instead, as Ibis has a limit read a query that has one
            parent = sg.select(sge.Star()).from_(parent).subquery()
        return super().visit_Limit(op, parent=parent, n=n, offset=offset)


# what tests a value (a comparison, IN, BETWEEN, IS, LIKE), and what joins conditions
_TESTS = (
    sge.EQ,
    sge.NEQ,
    sge.GT,
    sge.GTE,
    sge.LT,
    sge.LTE,
    sge.Is,
    sge.NullSafeEQ,
    sge.NullSafeNEQ,
    sge.Like,
    sge.ILike,
    sge.In,
    sge.Between,
)
_CONDITIONS = (*_TESTS, sge.And, sge.Or, sge.Not)


def _parenthesized(query: sge.Expression) -> sge.Expression:
    """The query, each condition that is an operand of a test in parentheses. The tree Ibis makes says whose operand
    it is; sqlglot's text has no parentheses of its own, and SQL reads a test before the ``NOT``, ``AND`` or ``OR``
    beside it (``a = NOT b`` is no SQL to the island, and ``a OR b IN (c)`` another condition)."""
    # every node, by a walk of its own: sqlglot's passes by what is held in a tuple, as Ibis holds a window's
    # PARTITION BY and ORDER BY
    found: list[sge.Expression] = []
    held: list[Any] = [query]
    while held:
        each = held.pop()
        if isinstance(each, sge.Expression):
            found.append(each)
            held.extend(each.args.values())
        elif isinstance(each, (list, tuple)):
            held.extend(each)
    for test in found:
        if isinstance(test, _TESTS):
            for name in ("this", "expression", "low", "high"):
                operand = test.args.get(name)
                if isinstance(operand, _CONDITIONS):
                    test.set(name, sge.Paren(this=operand))
    return query


def _found[Kind: ops.Node](asked: ops.Node, kind: type[Kind]) -> list[Kind]:
    """Each operation of ``kind`` in what was asked."""
    return [node for node in asked.find(kind) if isinstance(node, kind)]


def _parts(predicate: ops.Value) -> Iterator[ops.Value]:
    """What a condition is made of, through its ``&``, ``|`` and ``~``."""
    if isinstance(predicate, (ops.And, ops.Or)):
        yield from _parts(predicate.left)
        yield from _parts(predicate.right)
    elif isinstance(predicate, ops.Not):
        yield from _parts(predicate.arg)
    else:
        yield predicate


def _conditions(asked: ops.Node) -> Iterator[ops.Value]:
    """Each condition that chooses rows in what was asked: a filter's, a join's, and an aggregate's ``where=``."""
    for chosen in _found(asked, ops.Filter):
        yield from chosen.predicates
    for joined in _found(asked, ops.JoinChain):
        for link in joined.rest:
            # a join with no condition is, to Ibis, one whose only condition is True
            only = link.predicates[0] if len(link.predicates) == 1 else None
            if not (isinstance(only, ops.Literal) and only.value is True):
                yield from link.predicates
    for reduced in _found(asked, ops.Reduction):
        where = getattr(reduced, "where", None)
        if where is not None:
            yield where


def _minus_zero(value: float, where: str = "") -> compiler.LegendError:
    return unsupported(f"a zero written with a minus ({value!r}{where}) yet: the compiler's SQL answers it without one")


def _floats(held: Any) -> Iterator[float]:
    """Each number that is no whole number among what an operation holds as plain values."""
    if isinstance(held, numbers.Real) and not isinstance(held, numbers.Integral):
        yield float(held)
    elif isinstance(held, Mapping):
        yield from _floats(tuple(held.values()))
    elif isinstance(held, (tuple, list, frozenset)):
        for each in held:
            yield from _floats(each)


def _columns(relation: ops.Relation) -> tuple[ops.Field, ...]:
    return tuple(ops.Field(relation, name) for name in relation.schema)


def _stored(value: Any) -> bool:
    """Whether a column is one a frame's table holds, under whatever name it has been given since."""
    while isinstance(value, (ops.Field, ops.Alias)):
        if isinstance(value, ops.Alias):
            value = value.arg
            continue
        relation = value.rel
        while isinstance(relation, (ops.Reference, ops.AliasedRelation)):
            relation = relation.parent
        if isinstance(relation, ops.DatabaseTable):
            return True
        value = relation.values.get(value.name)
    return False


def _number(dtype: dt.DataType) -> str | None:
    """Which kind of number a type is, in words."""
    if dtype.is_integer():
        return "an integer"
    if dtype.is_floating():
        return "a float"
    return "a decimal" if dtype.is_decimal() else None


def _refuse(asked: ops.Node) -> None:
    """What is refused before any SQL is written (the module's note)."""
    for condition in _conditions(asked):
        for part in _parts(condition):
            # a Table's own names win over its columns' (frames.py), so ``table.name == "x"`` is Python's False and
            # the condition would choose no row, or every row, without a word
            if isinstance(part, ops.Literal):
                raise unsupported(
                    f"a condition that is the constant {part.value!r} (a column named as one of the Table's "
                    "own names, such as 'name', is read table['name'])"
                )
    for chosen in _found(asked, ops.Filter):
        for predicate in chosen.predicates:
            # Ibis writes it as a QUALIFY, which Postgres has not, for sqlglot to take apart; and sqlglot's outer
            # condition still names the inner query's table, which is SQL nothing reads
            if predicate.find(ops.WindowFunction, filter=ops.Value):
                raise unsupported(
                    "a filter on a window function yet: name it as a column first (mutate), then filter on that column"
                )
    # THE COMPILER'S FAULTS, each refused until it is corrected in the compiler
    for holder in _found(asked, ops.Node):
        # a float written: a literal's, and what an operation holds as a plain number (a table's fill_null, a bucket's
        # edges), which Ibis writes as a literal too. The island answers each as the float it is, but a zero with a
        # minus: every spelling of that one is answered 0.0. (A zero the database computes -- ``-x``, text cast to a
        # float -- is the compiler's arithmetic, and not this module's to refuse.)
        where = "" if isinstance(holder, ops.Literal) else f" in {type(holder).__name__}"
        for number in _floats(holder.args):
            if number == 0 and math.copysign(1.0, number) < 0:
                raise _minus_zero(number, where)
    if _found(asked, ops.IdenticalTo):
        # the island answers ``IS NOT DISTINCT FROM`` as ``=`` where an operand is computed or a Boolean, so two
        # missing values are not identical there. Which operands it reads rightly is the compiler's to know: refused
        # whole
        raise unsupported("identical_to yet")
    for shared in (*_found(asked, ops.Intersection), *_found(asked, ops.Difference)):
        # the same equality finds the rows two tables share: the compiler's ``==``, in which two missing values are the
        # same only where both sides are columns as a table holds them (lowering/NullSemantics' equalNullArms goes by
        # the shape of what it compares). Over a computed column the row of a missing value is lost from an
        # intersection and kept by a difference
        for column in (*_columns(shared.left), *_columns(shared.right)):
            if not _stored(column):
                raise unsupported(
                    f"{type(shared).__name__} over a computed column ('{column.name}') yet: over columns as the "
                    "table holds them"
                )
    for among in _found(asked, ops.InValues):
        # the island compares a value with those of the list that are of one kind of number with it (``id IN (1, 2.0)``
        # finds no 2), where Postgres reads the list as one kind
        kinds = sorted({kind for option in among.options if (kind := _number(option.dtype)) is not None})
        if len(kinds) > 1:
            raise unsupported(f"isin over numbers of more than one kind ({' and '.join(kinds)}) yet: one kind")


def _unvalued(asked: ops.Node, params: Any) -> None:
    """A parameter (``ibis.param``) is written as its value, so each needs one, given to the parameter itself."""
    valued = set()
    for parameter, value in (params or {}).items():
        if not isinstance(parameter, ir.Expr):
            raise compiler.parameters_refused(
                f"{parameter!r} is no parameter: a value is given to the parameter itself, "
                "execute(params={parameter: value})"
            )
        valued.add(parameter.op())
        # written as its literal, so a float's value is a float written (``_refuse``): the float Ibis makes of it
        if parameter.op().dtype.is_floating():
            try:
                given = float(value)
            except (TypeError, ValueError):
                continue  # Ibis's to refuse, in its words
            if given == 0 and math.copysign(1.0, given) < 0:
                raise _minus_zero(given)
        else:
            # ... and the floats a list or a structure given holds
            for number in _floats(value):
                if number == 0 and math.copysign(1.0, number) < 0:
                    raise _minus_zero(number)
    for parameter in _found(asked, ops.ScalarParameter):
        if parameter not in valued:
            raise compiler.parameters_refused(
                f"the parameter {parameter.name} ({parameter.dtype}) has no value: execute(params={{parameter: value}})"
            )


def written(expr: ir.Expr, path: Callable[[ops.DatabaseTable], str], *, limit: Any, params: Any) -> str:
    """The expression as the Postgres SQL the island reads: Ibis's, each frame's table named by ``path``. ``limit``
    and ``params`` are Ibis's own (a row limit; a value for each ``ibis.param``, written as its literal)."""
    asked = expr.as_table().op()
    _refuse(asked)
    _unvalued(asked, params)
    writer = _Writer(path)
    try:
        query = writer.to_sqlglot(expr, limit=limit, params=params)
    except (ibis_exceptions.OperationNotDefinedError, ibis_exceptions.UnsupportedOperationError) as unwritten:
        raise unsupported(f"an operation Ibis writes no Postgres SQL for: {unwritten}") from unwritten
    return writer.dialect().generate(_parenthesized(query), pretty=True)


def island(text: str) -> Tree:
    """The SQL as the query the compiler takes: the tree its parser makes of ``#SQL{...}#`` (the SQL inside one
    node, so no character of it is read as Pure)."""
    return {
        "_type": "lambda",
        "body": [{"_type": "classInstance", "type": "SQL", "value": {"sql": text}}],
        "parameters": [],
    }


def as_written(refused: compiler.LegendError, text: str) -> compiler.LegendError:
    """The compiler's refusal of the island, with the SQL it read: its positions are that text's, which the caller
    never wrote."""
    message = f"{refused.message}\nThe dataframe expression, as the SQL the compiler read:\n{text}"
    return compiler.LegendError(message, refused.kind, refused.where, refused.raise_)
